use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
};
use bson::{Bson, DateTime as BsonDateTime, Document, doc};
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    auth::{AuthedUser, PlayerProfile, VerifiedPlayer},
    config::{AppState, MAX_ROOM_PLAYERS, MAX_ROOM_STATE_BYTES, bson_after, bson_now},
    db::{extract_member_uids, sanitize_doc_for_wire},
    error::ApiError,
    wasm::{self, ActionExecContext},
};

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
    if !matches!(write_policy.as_str(), "any" | "host" | "wasm") {
        return Err(ApiError::bad_request(
            "writePolicy must be 'any', 'host', or 'wasm'",
        ));
    }

    let active_hook = wasm::get_active_hook_meta(&state, &player.app_id, &mode).await?;
    if let Some(hook) = &active_hook
        && hook.enforce_policy
    {
        write_policy = "wasm".into();
    }

    let init_state = match (&active_hook, req.state) {
        (Some(hook), _) if hook.enforce_policy && hook.initial_state.is_some() => {
            hook.initial_state.clone().unwrap_or_else(|| json!({}))
        }
        (Some(hook), None) if hook.initial_state.is_some() => {
            hook.initial_state.clone().unwrap_or_else(|| json!({}))
        }
        (_, Some(s)) => s,
        (_, None) => json!({}),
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
        let room_doc = doc! {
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

        match rooms.insert_one(room_doc.clone()).await {
            Ok(_) => return Ok(Json(sanitize_doc_for_wire(&room_doc))),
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
    initial_state: Option<Value>,
}

pub async fn post_quick_match(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<QuickMatchReq>,
) -> Result<Json<Value>, ApiError> {
    let mode = req.mode.unwrap_or_else(|| "default".into());
    let max_players = req.max_players.unwrap_or(2).clamp(2, MAX_ROOM_PLAYERS);
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let filter = doc! {
        "appId": &player.app_id,
        "visibility": "public",
        "status": "open",
        "mode": &mode,
        "maxPlayers": max_players,
        "members.userId": { "$ne": &player.uid },
        "$expr": { "$lt": ["$memberCount", "$maxPlayers"] }
    };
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
            json!({ "matched": true, "room": sanitize_doc_for_wire(&joined) }),
        ));
    }

    let created = post_create_room(
        State(state),
        AuthedUser { player, profile },
        Json(CreateRoomReq {
            mode: Some(mode),
            visibility: Some("public".into()),
            max_players: Some(max_players),
            write_policy: Some("any".into()),
            state: req.initial_state,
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
        .find_one(doc! { "appId": &player.app_id, "code": &code })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found("Room not found"))?;

    let is_member = extract_member_uids(&doc).contains(&player.uid);
    let is_public = doc.get_str("visibility").unwrap_or("private") == "public";
    if !is_member && !is_public {
        return Err(ApiError::forbidden("Private room"));
    }

    let mut wire = sanitize_doc_for_wire(&doc);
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
        "appId": &player.app_id,
        "code": &code,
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
        Some(doc) => Ok(Json(sanitize_doc_for_wire(&doc))),
        None => {
            if let Some(existing) = rooms
                .find_one(doc! {
                    "appId": &player.app_id,
                    "code": &code,
                    "status": { "$ne": "closed" },
                    "members.userId": &player.uid
                })
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?
            {
                return Ok(Json(sanitize_doc_for_wire(&existing)));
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
        "appId": app_id,
        "code": code,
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
    Ok(Json(sanitize_doc_for_wire(&updated)))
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
    Ok(Json(sanitize_doc_for_wire(&updated)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRoomStateReq {
    state: Value,
    if_version: i64,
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
        "appId": &player.app_id,
        "code": code,
        "status": { "$ne": "closed" },
        "members.userId": &player.uid,
        "stateVersion": if_version,
        "writePolicy": { "$ne": "wasm" },
        "$or": [
            { "writePolicy": { "$ne": "host" } },
            { "hostId": &player.uid }
        ]
    };

    let update = doc! {
        "$set": {
            "state": bson::to_bson(&new_state).unwrap_or(Bson::Document(doc! {})),
            "lastUpdatedBy": &player.uid,
            "updatedAt": now,
            "expiresAt": exp,
        },
        "$inc": { "stateVersion": 1_i64 }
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
        Some(doc) => Ok(doc),
        None => {
            let current = rooms
                .find_one(
                    doc! { "appId": &player.app_id, "code": code, "members.userId": &player.uid },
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
                    if wp == "host" && cur.get_str("hostId").unwrap_or("") != player.uid {
                        return Err(ApiError::forbidden("Only the room host can update state"));
                    }
                    Err(ApiError::conflict(
                        "version_conflict",
                        "Room state changed concurrently",
                        json!({
                            "stateVersion": cur.get_i64("stateVersion").unwrap_or(0),
                            "state": bson::from_bson::<Value>(cur.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null),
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
        "state": bson::from_bson::<Value>(doc.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null),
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
            doc! { "appId": &player.app_id, "code": &code, "hostId": &player.uid },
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

    Ok(Json(sanitize_doc_for_wire(&updated)))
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

    let rooms: Collection<Document> = state.db.collection("rooms");
    let max_attempts = if if_version.is_some() { 1 } else { 3 };

    for attempt in 0..max_attempts {
        let cur = rooms
            .find_one(doc! {
                "appId": &player.app_id,
                "code": code,
                "status": { "$ne": "closed" },
                "members.userId": &player.uid,
            })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .ok_or_else(|| ApiError::forbidden("Not a member of an open/playing room"))?;

        let current_ver = cur.get_i64("stateVersion").unwrap_or(1);
        if let Some(expected) = if_version
            && expected != current_ver
        {
            return Err(ApiError::conflict(
                "version_conflict",
                "Room state changed concurrently",
                json!({
                    "stateVersion": current_ver,
                    "state": bson::from_bson::<Value>(cur.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null),
                }),
            ));
        }

        let mode = cur.get_str("mode").unwrap_or("default").to_string();
        let host_id = cur.get_str("hostId").unwrap_or("").to_string();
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
                    "appId": &player.app_id,
                    "code": code,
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
                "state": verdict.next_state,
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
