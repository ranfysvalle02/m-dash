use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use bson::{Bson, DateTime as BsonDateTime, Document, doc};
use dashmap::DashMap;
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    auth::{AuthedUser, PlayerProfile, VerifiedPlayer},
    config::{AppState, MAX_ROOM_PLAYERS, MAX_ROOM_STATE_BYTES, bson_after, bson_now},
    db::{extract_member_uids, sanitize_doc_for_wire},
    error::ApiError,
    projection::{PRIVATE_KEY, SECRET_KEY, room_doc_for_viewer, state_for_viewer},
    routing, rules,
    wasm::{self, ActionExecContext},
};

const ROOM_LANE_TIMEOUT: Duration = Duration::from_secs(10);

/// Per-room FIFO lanes that serialize authoritative actions within one process.
#[derive(Default)]
pub struct RoomLanes {
    lanes: DashMap<(String, String), Arc<Mutex<()>>>,
}

pub struct RoomLaneGuard<'a> {
    lanes: &'a RoomLanes,
    key: (String, String),
    lock: Option<OwnedMutexGuard<()>>,
}

impl RoomLanes {
    pub async fn acquire(&self, app_id: &str, code: &str) -> Result<RoomLaneGuard<'_>, ApiError> {
        let key = (app_id.to_string(), code.to_string());
        let lane = self.lanes.entry(key.clone()).or_default().clone();
        let lock = tokio::time::timeout(ROOM_LANE_TIMEOUT, lane.lock_owned())
            .await
            .map_err(|_| {
                ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "room_busy",
                    "Room has too many pending actions; retry shortly",
                )
            })?;
        Ok(RoomLaneGuard {
            lanes: self,
            key,
            lock: Some(lock),
        })
    }

    pub fn len(&self) -> usize {
        self.lanes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }
}

impl Drop for RoomLaneGuard<'_> {
    fn drop(&mut self) {
        drop(self.lock.take());
        // Remove idle lanes so the map tracks only rooms with in-flight actions.
        self.lanes
            .lanes
            .remove_if(&self.key, |_, lane| Arc::strong_count(lane) == 1);
    }
}

fn generate_room_code() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut rng = rand::thread_rng();
    (0..5)
        .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
        .collect()
}

fn member_bson(player: &VerifiedPlayer, profile: &PlayerProfile, now: BsonDateTime) -> Document {
    doc! {
        "userId": &player.uid,
        "username": &profile.username,
        "displayName": &profile.display_name,
        "avatar": &profile.avatar,
        "joinedAt": now,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateRoomReq {
    pub mode: Option<String>,
    pub visibility: Option<String>,
    pub max_players: Option<i32>,
    pub write_policy: Option<String>,
    pub state: Option<Value>,
    /// A built-in rulebook id (e.g. "tic-tac-toe"). Rules deployed to the mode win.
    pub rules: Option<String>,
}

/// How a new room in `mode` is governed: rules deployed to the mode, then an
/// enforced WASM referee, then built-in rules the client asked for.
async fn governance_for_new_room(
    state: &AppState,
    app_id: &str,
    mode: &str,
    requested_rules: Option<&str>,
) -> Result<
    (
        Option<(String, Arc<rules::Rulebook>)>,
        Option<wasm::ActiveHookMeta>,
    ),
    ApiError,
> {
    if let Some(book) = rules::deployed(state, app_id, mode).await? {
        return Ok((Some((rules::DEPLOYED.to_string(), book)), None));
    }
    let hook = wasm::get_active_hook_meta(state, app_id, mode).await?;
    if hook.as_ref().is_some_and(|h| h.enforce_policy) {
        return Ok((None, hook));
    }
    let chosen = rules::for_new_room(state, app_id, mode, requested_rules).await?;
    Ok((chosen, hook))
}

pub async fn post_create_room(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<CreateRoomReq>,
) -> Result<Json<Value>, ApiError> {
    let mode = req.mode.unwrap_or_else(|| "default".into());
    let visibility = req.visibility.unwrap_or_else(|| "public".into());
    let mut write_policy = req.write_policy.unwrap_or_else(|| "any".into());
    let max_players = req.max_players.unwrap_or(8).clamp(2, MAX_ROOM_PLAYERS);

    if !matches!(visibility.as_str(), "public" | "private") {
        return Err(ApiError::bad_request(
            "visibility must be 'public' or 'private'",
        ));
    }
    if !matches!(write_policy.as_str(), "any" | "host" | "wasm" | "rules") {
        return Err(ApiError::bad_request(
            "writePolicy must be 'any', 'host', 'wasm', or 'rules'",
        ));
    }

    let (room_rules, active_hook) =
        governance_for_new_room(&state, &player.app_id, &mode, req.rules.as_deref()).await?;
    let enforced = active_hook.as_ref().is_some_and(|h| h.enforce_policy);
    if room_rules.is_some() {
        write_policy = "rules".into();
    } else if enforced {
        write_policy = "wasm".into();
    } else if write_policy == "rules" {
        return Err(ApiError::bad_request(format!(
            "writePolicy 'rules' needs rules: pass rules: \"tic-tac-toe\" (or another built-in), or deploy rules to mode '{mode}'"
        )));
    } else if write_policy == "wasm" && active_hook.is_none() {
        return Err(ApiError::bad_request(format!(
            "writePolicy 'wasm' requires a WASM referee for mode '{mode}'"
        )));
    }

    // Under rules or an enforced referee the server alone decides the starting
    // state; accepting a client blob would let a player open a room they've already won.
    let init_state = match (&room_rules, &active_hook) {
        (Some((_, book)), _) => book.state.clone(),
        (None, Some(hook)) if hook.enforce_policy => {
            hook.initial_state.clone().unwrap_or_else(|| json!({}))
        }
        (None, Some(hook)) => req
            .state
            .or_else(|| hook.initial_state.clone())
            .unwrap_or_else(|| json!({})),
        (None, None) => req.state.unwrap_or_else(|| json!({})),
    };
    if serde_json::to_vec(&init_state)
        .map(|v| v.len())
        .unwrap_or(0)
        > MAX_ROOM_STATE_BYTES
    {
        return Err(ApiError::bad_request("Room state exceeds 32 KB limit"));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    for _ in 0..5 {
        let code = generate_room_code();
        let mut room_doc = doc! {
            "_id": routing::room_id(&player.app_id, &code),
            "appId": &player.app_id,
            "code": &code,
            "mode": &mode,
            "visibility": &visibility,
            "status": "open",
            "hostId": &player.uid,
            "maxPlayers": max_players,
            "memberCount": 1_i32,
            "members": [member_bson(&player, &profile, now)],
            "writePolicy": &write_policy,
            "state": bson::to_bson(&init_state).unwrap_or(Bson::Document(doc! {})),
            "stateVersion": 1_i64,
            "createdAt": now,
            "updatedAt": now,
            "expiresAt": exp,
        };
        if let Some((reference, book)) = &room_rules {
            room_doc.insert("rules", reference);
            room_doc.insert("seatCap", book.seat_cap());
        }

        match rooms.insert_one(room_doc.clone()).await {
            Ok(_) => return Ok(Json(room_doc_for_viewer(&room_doc, &player.uid))),
            Err(e) if e.to_string().contains("E11000") => continue,
            Err(e) => return Err(ApiError::internal(e.to_string())),
        }
    }

    Err(ApiError::internal("Failed to allocate unique room code"))
}

#[derive(Deserialize)]
pub struct ListRoomsQuery {
    mode: Option<String>,
    limit: Option<i64>,
}

pub async fn get_rooms(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Query(q): Query<ListRoomsQuery>,
) -> Result<Json<Value>, ApiError> {
    let rooms: Collection<Document> = state.db.collection("rooms");
    let limit = q.limit.unwrap_or(20).clamp(1, 50);
    let mut filter = doc! {
        "appId": &player.app_id,
        "visibility": "public",
        "status": "open",
    };
    if let Some(m) = q.mode.filter(|s| !s.is_empty()) {
        filter.insert("mode", m);
    }

    let mut cursor = rooms
        .find(filter)
        .sort(doc! { "createdAt": -1 })
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut items = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        let mut wire = sanitize_doc_for_wire(&doc);
        if let Some(obj) = wire.as_object_mut() {
            obj.remove("state");
        }
        items.push(wire);
    }
    Ok(Json(json!({ "rooms": items })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuickMatchReq {
    mode: Option<String>,
    max_players: Option<i32>,
    write_policy: Option<String>,
    initial_state: Option<Value>,
    rules: Option<String>,
}

pub async fn post_quick_match(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<QuickMatchReq>,
) -> Result<Json<Value>, ApiError> {
    let mode = req.mode.unwrap_or_else(|| "default".into());
    let max_players = req.max_players.unwrap_or(2).clamp(2, MAX_ROOM_PLAYERS);
    let requested_policy = req.write_policy.as_deref().unwrap_or("any");
    let (room_rules, active_hook) =
        governance_for_new_room(&state, &player.app_id, &mode, req.rules.as_deref()).await?;
    if room_rules.is_none() && !matches!(requested_policy, "any" | "host") {
        return Err(ApiError::bad_request(
            "quickMatch writePolicy must be 'any' or 'host' (pass rules: \"…\" for authoritative rules)",
        ));
    }
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let mut filter = doc! {
        "appId": &player.app_id,
        "visibility": "public",
        "status": "open",
        "mode": &mode,
        "maxPlayers": max_players,
        "members.userId": { "$ne": &player.uid },
        "$expr": { "$lt": ["$memberCount", "$maxPlayers"] }
    };
    // Never match across governance: a rules room only takes players asking for
    // the same rules, and rooms opened before a referee was enforced are unrefereed.
    if let Some((reference, _)) = &room_rules {
        filter.insert("writePolicy", "rules");
        filter.insert("rules", reference);
    } else if active_hook.as_ref().is_some_and(|h| h.enforce_policy) {
        filter.insert("writePolicy", "wasm");
    } else if req.write_policy.is_some() {
        filter.insert("writePolicy", requested_policy);
    } else {
        filter.insert("writePolicy", doc! { "$ne": "rules" });
    }
    let update = doc! {
        "$push": { "members": member_bson(&player, &profile, now) },
        "$inc": { "memberCount": 1_i32 },
        "$set": { "updatedAt": now, "expiresAt": exp }
    };
    let opts = FindOneAndUpdateOptions::builder()
        .sort(doc! { "createdAt": 1 })
        .return_document(ReturnDocument::After)
        .build();

    if let Some(joined) = rooms
        .find_one_and_update(filter, update)
        .with_options(opts)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        return Ok(Json(
            json!({ "matched": true, "room": room_doc_for_viewer(&joined, &player.uid) }),
        ));
    }

    let created = post_create_room(
        State(state),
        AuthedUser { player, profile },
        Json(CreateRoomReq {
            mode: Some(mode),
            visibility: Some("public".into()),
            max_players: Some(max_players),
            write_policy: Some(requested_policy.into()),
            state: req.initial_state,
            rules: req.rules,
        }),
    )
    .await?;

    Ok(Json(json!({ "matched": false, "room": created.0 })))
}

pub async fn get_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let rooms: Collection<Document> = state.db.collection("rooms");
    let doc = rooms
        .find_one(doc! { "_id": routing::room_id(&player.app_id, &code) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found("Room not found"))?;

    let is_member = extract_member_uids(&doc).contains(&player.uid);
    let is_public = doc.get_str("visibility").unwrap_or("private") == "public";
    if !is_member && !is_public {
        return Err(ApiError::forbidden("Private room"));
    }

    let mut wire = room_doc_for_viewer(&doc, &player.uid);
    if !is_member && let Some(obj) = wire.as_object_mut() {
        obj.remove("state");
    }
    Ok(Json(wire))
}

pub async fn post_join_room(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let filter = doc! {
        "_id": routing::room_id(&player.app_id, &code),
        "status": { "$ne": "closed" },
        "members.userId": { "$ne": &player.uid },
        "$expr": { "$lt": ["$memberCount", "$maxPlayers"] }
    };
    let update = doc! {
        "$push": { "members": member_bson(&player, &profile, now) },
        "$inc": { "memberCount": 1_i32 },
        "$set": { "updatedAt": now, "expiresAt": exp }
    };

    let updated = rooms
        .find_one_and_update(filter, update)
        .with_options(
            FindOneAndUpdateOptions::builder()
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match updated {
        Some(doc) => Ok(Json(room_doc_for_viewer(&doc, &player.uid))),
        None => {
            if let Some(existing) = rooms
                .find_one(doc! {
                    "_id": routing::room_id(&player.app_id, &code),
                    "status": { "$ne": "closed" },
                    "members.userId": &player.uid
                })
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?
            {
                return Ok(Json(room_doc_for_viewer(&existing, &player.uid)));
            }
            Err(ApiError::conflict(
                "room_full_or_closed",
                "Cannot join room",
                json!({}),
            ))
        }
    }
}

/// Atomic pipeline removal: removes target user, recalculates memberCount, promotes new host if needed,
/// and closes the room if empty — eliminating concurrent leave/kick races.
async fn remove_member_atomic(
    state: &AppState,
    app_id: &str,
    code: &str,
    target_uid: &str,
    require_host_uid: Option<&str>,
) -> Result<Document, ApiError> {
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let active_exp = bson_after(state.cfg.room_ttl);
    let closed_exp = bson_after(Duration::from_secs(60));

    let mut filter = doc! {
        "_id": routing::room_id(app_id, code),
        "members.userId": target_uid,
    };
    if let Some(host_uid) = require_host_uid {
        filter.insert("hostId", host_uid);
    }

    let pipeline = vec![
        doc! {
            "$set": {
                "members": {
                    "$filter": {
                        "input": "$members",
                        "as": "m",
                        "cond": { "$ne": ["$$m.userId", target_uid] }
                    }
                },
                "updatedAt": now,
            }
        },
        doc! {
            "$set": {
                "memberCount": { "$size": "$members" },
                "hostId": {
                    "$cond": [
                        { "$eq": ["$hostId", target_uid] },
                        { "$ifNull": [{ "$arrayElemAt": ["$members.userId", 0] }, ""] },
                        "$hostId"
                    ]
                },
                "status": {
                    "$cond": [
                        { "$eq": [{ "$size": "$members" }, 0] },
                        "closed",
                        "$status"
                    ]
                },
                "expiresAt": {
                    "$cond": [
                        { "$eq": [{ "$size": "$members" }, 0] },
                        closed_exp,
                        active_exp
                    ]
                }
            }
        },
    ];

    rooms
        .find_one_and_update(filter, pipeline)
        .with_options(
            FindOneAndUpdateOptions::builder()
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| {
            ApiError::forbidden("Not a member, room missing, or host permission required")
        })
}

pub async fn post_leave_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let updated = remove_member_atomic(&state, &player.app_id, &code, &player.uid, None).await?;
    Ok(Json(room_doc_for_viewer(&updated, &player.uid)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KickReq {
    user_id: String,
}

pub async fn post_kick_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<KickReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    if req.user_id == player.uid {
        return Err(ApiError::bad_request(
            "Use /leave to leave the room yourself",
        ));
    }
    let updated = remove_member_atomic(
        &state,
        &player.app_id,
        &code,
        &req.user_id,
        Some(&player.uid),
    )
    .await?;
    Ok(Json(room_doc_for_viewer(&updated, &player.uid)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRoomStateReq {
    state: Value,
    if_version: i64,
}

/// Aggregation expression for the state a client CAS write produces.
///
/// - `host` rooms follow a listen-server model: the host is the game's authority
///   and writes the full state, including `secret` and every player's `private` slot.
/// - `any` rooms: a member writes public state plus only their own `private` slot.
///   `secret` and other players' slots are carried over server-side, because the
///   writer never received them and would otherwise erase them.
///
/// Client values are wrapped in `$literal` so strings such as `"$state.secret"` can
/// never be evaluated as field paths to copy hidden data into public state.
fn cas_state_expr(new_state: &Value, uid: &str) -> Bson {
    let literal = |v: &Value| doc! { "$literal": bson::to_bson(v).unwrap_or(Bson::Null) };
    let Some(obj) = new_state.as_object() else {
        return Bson::Document(literal(new_state));
    };

    let mut public = obj.clone();
    public.remove(SECRET_KEY);
    let mine = public.remove(PRIVATE_KEY).and_then(|p| p.get(uid).cloned());

    let existing_private = doc! {
        "$cond": [
            { "$eq": [{ "$type": "$state.private" }, "object"] },
            "$state.private",
            {}
        ]
    };
    let private_expr = match mine {
        Some(entry) => {
            let mut slot = Document::new();
            slot.insert(uid, literal(&entry));
            Bson::Document(doc! { "$mergeObjects": [existing_private, slot] })
        }
        // Expressions that resolve to a missing field are omitted from the object.
        None => Bson::String("$state.private".into()),
    };

    let member_write = doc! {
        "$mergeObjects": [
            literal(&Value::Object(public)),
            { "secret": "$state.secret", "private": private_expr }
        ]
    };
    Bson::Document(doc! {
        "$cond": [{ "$eq": ["$writePolicy", "host"] }, literal(new_state), member_write]
    })
}

fn room_state_value(doc: &Document) -> Value {
    bson::from_bson::<Value>(doc.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null)
}

/// A room's state as `viewer_uid` may see it.
pub fn room_state_for_viewer(doc: &Document, viewer_uid: &str) -> Value {
    state_for_viewer(
        doc.get_str("writePolicy").unwrap_or("any"),
        doc.get_str("hostId").unwrap_or(""),
        &room_state_value(doc),
        viewer_uid,
    )
}

pub async fn apply_room_state_cas(
    state: &AppState,
    player: &VerifiedPlayer,
    code: &str,
    new_state: Value,
    if_version: i64,
) -> Result<Document, ApiError> {
    let serialized_len = serde_json::to_vec(&new_state).map(|v| v.len()).unwrap_or(0);
    if serialized_len > MAX_ROOM_STATE_BYTES {
        return Err(ApiError::bad_request("Room state exceeds 32 KB limit"));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let filter = doc! {
        "_id": routing::room_id(&player.app_id, code),
        "status": { "$ne": "closed" },
        "members.userId": &player.uid,
        "stateVersion": if_version,
        "writePolicy": { "$nin": ["wasm", "rules"] },
        "$or": [
            { "writePolicy": { "$ne": "host" } },
            { "hostId": &player.uid }
        ]
    };

    let pipeline = vec![doc! {
        "$set": {
            "state": cas_state_expr(&new_state, &player.uid),
            "lastUpdatedBy": { "$literal": &player.uid },
            "updatedAt": now,
            "expiresAt": exp,
            "stateVersion": { "$add": ["$stateVersion", 1_i64] },
        }
    }];

    let updated = rooms
        .find_one_and_update(filter, pipeline)
        .with_options(
            FindOneAndUpdateOptions::builder()
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match updated {
        Some(doc) => Ok(doc),
        None => {
            let current = rooms
                .find_one(
                    doc! { "_id": routing::room_id(&player.app_id, code), "members.userId": &player.uid },
                )
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?;

            match current {
                Some(cur) => {
                    let wp = cur.get_str("writePolicy").unwrap_or("any");
                    if wp == "wasm" {
                        return Err(ApiError::forbidden(
                            "Room is governed by an authoritative WASM referee; submit actions via /action instead of overwriting state",
                        ));
                    }
                    if wp == "rules" {
                        return Err(ApiError::forbidden(
                            "Room is governed by rules that run in MongoDB; send moves with room.act(\"action\", {…}) instead of writing state",
                        ));
                    }
                    if wp == "host" && cur.get_str("hostId").unwrap_or("") != player.uid {
                        return Err(ApiError::forbidden("Only the room host can update state"));
                    }
                    Err(ApiError::conflict(
                        "version_conflict",
                        "Room state changed concurrently",
                        json!({
                            "stateVersion": cur.get_i64("stateVersion").unwrap_or(0),
                            "state": room_state_for_viewer(&cur, &player.uid),
                        }),
                    ))
                }
                None => Err(ApiError::forbidden("Not a member of this room")),
            }
        }
    }
}

pub async fn put_room_state(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<UpdateRoomStateReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let doc = apply_room_state_cas(&state, &player, &code, req.state, req.if_version).await?;
    Ok(Json(json!({
        "state": room_state_for_viewer(&doc, &player.uid),
        "stateVersion": doc.get_i64("stateVersion").unwrap_or(0),
    })))
}

#[derive(Deserialize)]
pub struct UpdateRoomStatusReq {
    status: String,
}

pub async fn post_room_status(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<UpdateRoomStatusReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    if !matches!(req.status.as_str(), "open" | "playing" | "closed") {
        return Err(ApiError::bad_request(
            "status must be 'open', 'playing', or 'closed'",
        ));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = if req.status == "closed" {
        bson_after(Duration::from_secs(60))
    } else {
        bson_after(state.cfg.room_ttl)
    };

    let updated = rooms
        .find_one_and_update(
            doc! { "_id": routing::room_id(&player.app_id, &code), "hostId": &player.uid },
            doc! { "$set": { "status": &req.status, "updatedAt": now, "expiresAt": exp } },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::forbidden("Host permission required or room not found"))?;

    Ok(Json(room_doc_for_viewer(&updated, &player.uid)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomActionReq {
    pub action: Value,
    pub if_version: Option<i64>,
}

pub async fn apply_room_action(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    code: &str,
    action: Value,
    if_version: Option<i64>,
) -> Result<Value, ApiError> {
    let rl_key = format!("act:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 40.0, 4.0) {
        state
            .metrics
            .rate_limited
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(ApiError::too_many("Action rate limit exceeded"));
    }

    if serde_json::to_vec(&action).map(|b| b.len()).unwrap_or(0) > 8 * 1024 {
        return Err(ApiError::bad_request("Action payload exceeds 8 KB limit"));
    }

    // Same-room actions queue on an in-process lane instead of racing: losers of a
    // CAS race would otherwise re-run the referee for nothing. Cross-node races are
    // still settled by the stateVersion CAS below.
    let _lane = state.room_lanes.acquire(&player.app_id, code).await?;

    let rooms: Collection<Document> = state.db.collection("rooms");
    let max_attempts = if if_version.is_some() { 1 } else { 3 };

    for attempt in 0..max_attempts {
        let cur = rooms
            .find_one(doc! {
                "_id": routing::room_id(&player.app_id, code),
                "status": { "$ne": "closed" },
                "members.userId": &player.uid,
            })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .ok_or_else(|| ApiError::forbidden("Not a member of an open/playing room"))?;

        let write_policy = cur.get_str("writePolicy").unwrap_or("any").to_string();
        let current_ver = cur.get_i64("stateVersion").unwrap_or(1);
        if let Some(expected) = if_version
            && expected != current_ver
        {
            return Err(ApiError::conflict(
                "version_conflict",
                "Room state changed concurrently",
                json!({
                    "stateVersion": current_ver,
                    "state": room_state_for_viewer(&cur, &player.uid),
                }),
            ));
        }

        if write_policy == "rules" {
            match rules::try_apply(state, player, code, &cur, &action).await? {
                Some(result) => return Ok(result),
                None if attempt + 1 < max_attempts => continue,
                None => {
                    return Err(ApiError::conflict(
                        "version_conflict",
                        "Room state changed concurrently",
                        json!({}),
                    ));
                }
            }
        }

        let mode = cur.get_str("mode").unwrap_or("default").to_string();
        if rules::deployed(state, &player.app_id, &mode)
            .await?
            .is_some()
        {
            return Err(ApiError::forbidden(
                "Room was opened before this mode's rules were deployed; start a new room",
            ));
        }
        let hook = wasm::get_active_hook_meta(state, &player.app_id, &mode).await?;
        if write_policy != "wasm" && hook.as_ref().is_some_and(|h| h.enforce_policy) {
            return Err(ApiError::forbidden(
                "Room was opened before this mode's referee was enforced; start a new room",
            ));
        }
        if hook.is_none() {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "no_rules",
                format!(
                    "This room has no rules, so there is nothing for room.act to check. Open it with rules (rules: \"tic-tac-toe\", or rules deployed to mode '{mode}'), or write state with room.update()"
                ),
            ));
        }
        let host_id = cur.get_str("hostId").unwrap_or("").to_string();
        let host_for_view = host_id.clone();
        let members: Vec<String> = cur
            .get_array("members")
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|m| m.as_document()?.get_str("userId").ok().map(String::from))
            .collect();

        let current_state = cur
            .get("state")
            .and_then(|b| bson::from_bson::<Value>(b.clone()).ok())
            .unwrap_or_else(|| json!({}));

        let ctx = ActionExecContext {
            room_code: code.to_string(),
            mode: mode.clone(),
            host_id,
            caller_id: player.uid.clone(),
            caller_username: profile.username.clone(),
            members,
            state_version: current_ver,
            current_state,
            action: action.clone(),
            seed: rand::random(),
        };

        let verdict = wasm::execute_mode_hook(state, &player.app_id, &mode, ctx).await?;

        let now = bson_now();
        let exp = if verdict.next_status.as_deref() == Some("closed") {
            bson_after(Duration::from_secs(60))
        } else {
            bson_after(state.cfg.room_ttl)
        };

        let mut set_doc = doc! {
            "state": bson::to_bson(&verdict.next_state).unwrap_or(Bson::Document(doc! {})),
            "lastUpdatedBy": &player.uid,
            "updatedAt": now,
            "expiresAt": exp,
        };
        if let Some(next_status) = &verdict.next_status {
            set_doc.insert("status", next_status);
        }

        let updated = rooms
            .find_one_and_update(
                doc! {
                    "_id": routing::room_id(&player.app_id, code),
                    "status": { "$ne": "closed" },
                    "members.userId": &player.uid,
                    "stateVersion": current_ver,
                },
                doc! {
                    "$set": set_doc,
                    "$inc": { "stateVersion": 1_i64 },
                },
            )
            .with_options(
                FindOneAndUpdateOptions::builder()
                    .return_document(ReturnDocument::After)
                    .build(),
            )
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;

        if let Some(saved) = updated {
            return Ok(json!({
                "state": state_for_viewer(&write_policy, &host_for_view, &verdict.next_state, &player.uid),
                "stateVersion": saved.get_i64("stateVersion").unwrap_or(current_ver + 1),
                "status": saved.get_str("status").unwrap_or("open"),
                "fuelUsed": verdict.fuel_used,
                "durationUs": verdict.duration_us,
            }));
        }

        if attempt + 1 == max_attempts {
            return Err(ApiError::conflict(
                "version_conflict",
                "Room state changed concurrently during action execution",
                json!({}),
            ));
        }
    }

    Err(ApiError::internal("Action execution retry loop exhausted"))
}

pub async fn post_room_action(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<RoomActionReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let result =
        apply_room_action(&state, &player, &profile, &code, req.action, req.if_version).await?;
    Ok(Json(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn room_lanes_serialize_per_room_and_clean_up() {
        let lanes = Arc::new(RoomLanes::default());
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let (lanes, active, max_seen) = (lanes.clone(), active.clone(), max_seen.clone());
            tasks.push(tokio::spawn(async move {
                let _g = lanes.acquire("app", "ROOM1").await.unwrap();
                let now = active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                max_seen.fetch_max(now, std::sync::atomic::Ordering::SeqCst);
                tokio::task::yield_now().await;
                active.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(max_seen.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(lanes.is_empty());

        // Different rooms never wait on each other.
        let _a = lanes.acquire("app", "A").await.unwrap();
        let _b = lanes.acquire("app", "B").await.unwrap();
        assert_eq!(lanes.len(), 2);
    }
}
