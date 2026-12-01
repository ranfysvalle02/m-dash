//! Host authority that survives the host: heartbeats with automatic takeover,
//! and a durable intent queue for `room.dispatch` / `room.host`.
//!
//! - **Takeover.** The host's tab pulses `POST /v1/rooms/{code}/pulse` every few
//!   seconds. When the heartbeat is older than `MDASH_HOST_STALE`, a member's
//!   pulse atomically makes them host (a `hostId` compare-and-swap on `rooms`),
//!   and the change shows up as an ordinary `room.updated`. Hosts that never
//!   pulsed are never replaced, so rooms that don't use the SDK keep today's
//!   behavior.
//! - **Intents.** A player's action is stored in `room_intents` before anyone is
//!   told about it, then the host is nudged with only its id. The host claims
//!   intents in arrival order, runs its game code, and records the result; the
//!   sender is nudged and reads it back. Intents claimed by a host that vanished
//!   are re-claimed by the next host, so an action survives a takeover
//!   (at-least-once across takeovers; turn checks in game code absorb a replay).
//!
//! Heartbeats and intents live in collections the change streams never watch,
//! and nudges reuse the `ephemeral` relay, so none of this adds fan-out.

use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State},
};
use bson::{Bson, DateTime as BsonDateTime, Document, doc};
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument, UpdateOptions},
};
use rand::{Rng, distributions::Alphanumeric};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    auth::{AuthedUser, VerifiedPlayer},
    config::{AppState, bson_after, bson_now},
    db::extract_member_uids,
    error::ApiError,
    routing,
};

const MAX_INTENT_BYTES: usize = 8 * 1024;
const MAX_RESULT_BYTES: usize = 8 * 1024;
const MAX_PENDING_PER_ROOM: u64 = 64;
const DEFAULT_INTENT_TIMEOUT_MS: u64 = 30_000;
const HEARTBEAT_TTL: Duration = Duration::from_secs(3600);

fn heartbeats(state: &AppState) -> Collection<Document> {
    state.db.collection("room_heartbeats")
}

fn intents(state: &AppState) -> Collection<Document> {
    state.db.collection("room_intents")
}

fn bson_before(ago: Duration) -> BsonDateTime {
    BsonDateTime::from_millis(bson_now().timestamp_millis() - ago.as_millis() as i64)
}

/// Loads a room the caller belongs to.
async fn member_room(
    state: &AppState,
    app_id: &str,
    code: &str,
    uid: &str,
) -> Result<Document, ApiError> {
    let room = state
        .db
        .collection::<Document>("rooms")
        .find_one(doc! { "_id": routing::room_id(app_id, code) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found("Room not found"))?;
    if !extract_member_uids(&room).contains(uid) {
        return Err(ApiError::forbidden("Not a member of this room"));
    }
    Ok(room)
}

fn is_closed(room: &Document) -> bool {
    room.get_str("status").unwrap_or("open") == "closed"
}

async fn beat(state: &AppState, app_id: &str, code: &str, host_uid: &str) -> Result<(), ApiError> {
    let now = bson_now();
    heartbeats(state)
        .update_one(
            doc! { "_id": routing::room_id(app_id, code) },
            doc! { "$set": { "hostId": host_uid, "seenAt": now, "expiresAt": bson_after(HEARTBEAT_TTL) } },
        )
        .with_options(UpdateOptions::builder().upsert(true).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(())
}

/// Relays a tiny `{ id }` nudge to everyone watching the room (never a payload).
async fn nudge(state: &AppState, app_id: &str, code: &str, from: &str, event: &str, id: &str) {
    let _ = state
        .db
        .collection::<Document>("ephemeral")
        .insert_one(doc! {
            "appId": app_id,
            "roomCode": code,
            "from": from,
            "event": event,
            "data": { "id": id },
            "createdAt": bson_now(),
            "expiresAt": bson_after(Duration::from_secs(5)),
        })
        .await;
}

/// Intents the host may claim: pending ones, plus ones a previous host claimed
/// and never finished.
fn claimable_filter(app_id: &str, code: &str, host_uid: &str, stale: Duration) -> Document {
    doc! {
        "appId": app_id,
        "roomCode": code,
        "deadline": { "$gt": bson_now() },
        "$or": [
            { "status": "pending" },
            { "status": "processing", "claimedBy": { "$ne": host_uid } },
            { "status": "processing", "claimedAt": { "$lt": bson_before(stale * 2) } },
        ],
    }
}

async fn claimable_count(
    state: &AppState,
    app_id: &str,
    code: &str,
    host_uid: &str,
) -> Result<u64, ApiError> {
    intents(state)
        .count_documents(claimable_filter(
            app_id,
            code,
            host_uid,
            state.cfg.host_stale,
        ))
        .limit(MAX_PENDING_PER_ROOM)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))
}

/// `POST /v1/rooms/{code}/pulse`: the host's heartbeat, and every other
/// member's takeover check. Returns who hosts now and how many intents wait.
pub async fn post_pulse(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        pulse_room(&state, &player, &code.to_uppercase()).await?,
    ))
}

/// Keeps the heartbeats of rooms a live WebSocket hosts fresh. Browsers answer
/// WebSocket pings even while a background tab's timers are throttled, so a
/// host that merely switched tabs is never replaced; a closed tab or a dead
/// connection stops the beat and the takeover follows.
pub async fn beat_hosted_rooms(state: &AppState, app_id: &str, host_uid: &str, codes: &[String]) {
    if codes.is_empty() {
        return;
    }
    let ids: Vec<String> = codes.iter().map(|c| routing::room_id(app_id, c)).collect();
    let _ = heartbeats(state)
        .update_many(
            doc! { "_id": { "$in": ids }, "hostId": host_uid },
            doc! { "$set": { "seenAt": bson_now(), "expiresAt": bson_after(HEARTBEAT_TTL) } },
        )
        .await;
}

/// One pulse (HTTP or WebSocket): beats for the host, takeover check for others.
pub async fn pulse_room(
    state: &AppState,
    player: &VerifiedPlayer,
    code: &str,
) -> Result<Value, ApiError> {
    let rl_key = format!("pulse:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 10.0, 1.0) {
        return Err(ApiError::too_many("Pulse rate limit exceeded"));
    }
    let room = member_room(state, &player.app_id, code, &player.uid).await?;
    let host = room.get_str("hostId").unwrap_or("").to_string();
    if is_closed(&room) {
        return Ok(
            json!({ "hostId": host, "isHost": host == player.uid, "tookOver": false, "pending": 0 }),
        );
    }

    if host == player.uid {
        beat(state, &player.app_id, code, &player.uid).await?;
        let pending = claimable_count(state, &player.app_id, code, &player.uid).await?;
        return Ok(
            json!({ "hostId": host, "isHost": true, "tookOver": false, "pending": pending }),
        );
    }

    // Only a host that has been pulsing can go stale; one that never pulsed
    // (a client not using the SDK's host loop) is never replaced.
    let hb = heartbeats(state)
        .find_one(doc! { "_id": routing::room_id(&player.app_id, code) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let stale = hb.is_some_and(|hb| {
        hb.get_str("hostId").is_ok_and(|h| h == host)
            && hb
                .get_datetime("seenAt")
                .is_ok_and(|t| *t < bson_before(state.cfg.host_stale))
    });
    if !stale {
        return Ok(json!({ "hostId": host, "isHost": false, "tookOver": false, "pending": 0 }));
    }

    let took = state
        .db
        .collection::<Document>("rooms")
        .find_one_and_update(
            doc! {
                "_id": routing::room_id(&player.app_id, code),
                "hostId": &host,
                "members.userId": &player.uid,
                "status": { "$ne": "closed" },
            },
            doc! { "$set": {
                "hostId": &player.uid,
                "updatedAt": bson_now(),
                "expiresAt": bson_after(state.cfg.room_ttl),
            } },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match took {
        Some(_) => {
            beat(state, &player.app_id, code, &player.uid).await?;
            let pending = claimable_count(state, &player.app_id, code, &player.uid).await?;
            Ok(json!({
                "hostId": player.uid,
                "isHost": true,
                "tookOver": true,
                "previousHostId": host,
                "pending": pending,
            }))
        }
        // Another member won the race; report whoever hosts now.
        None => {
            let now_host = member_room(state, &player.app_id, code, &player.uid)
                .await?
                .get_str("hostId")
                .unwrap_or("")
                .to_string();
            Ok(json!({
                "hostId": now_host,
                "isHost": now_host == player.uid,
                "tookOver": false,
                "pending": 0,
            }))
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntentReq {
    action: Value,
    timeout_ms: Option<u64>,
}

/// `POST /v1/rooms/{code}/intents`: stores a player's action for the host.
pub async fn post_intent(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<IntentReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let rl_key = format!("intent:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 40.0, 4.0) {
        state
            .metrics
            .rate_limited
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(ApiError::too_many("Action rate limit exceeded"));
    }
    if serde_json::to_vec(&req.action)
        .map(|b| b.len())
        .unwrap_or(usize::MAX)
        > MAX_INTENT_BYTES
    {
        return Err(ApiError::bad_request("Action payload exceeds 8 KB limit"));
    }
    let room = member_room(&state, &player.app_id, &code, &player.uid).await?;
    if is_closed(&room) {
        return Err(ApiError::conflict(
            "room_closed",
            "Room is closed",
            json!({}),
        ));
    }
    if matches!(
        room.get_str("writePolicy").unwrap_or("any"),
        "wasm" | "rules"
    ) {
        return Err(ApiError::forbidden(
            "Room is governed on the server (rules or a WASM referee); use room.act instead",
        ));
    }

    let queued = intents(&state)
        .count_documents(doc! {
            "appId": &player.app_id,
            "roomCode": &code,
            "status": { "$in": ["pending", "processing"] },
            "deadline": { "$gt": bson_now() },
        })
        .limit(MAX_PENDING_PER_ROOM)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    if queued >= MAX_PENDING_PER_ROOM {
        return Err(ApiError::too_many("Too many actions waiting for the host"));
    }

    let timeout = Duration::from_millis(
        req.timeout_ms
            .unwrap_or(DEFAULT_INTENT_TIMEOUT_MS)
            .clamp(2_000, 120_000),
    );
    let id: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(20)
        .map(char::from)
        .collect();
    let deadline = bson_after(timeout);
    intents(&state)
        .insert_one(doc! {
            "_id": &id,
            "appId": &player.app_id,
            "roomCode": &code,
            "from": &player.uid,
            "action": bson::to_bson(&req.action).unwrap_or(Bson::Null),
            "status": "pending",
            "createdAt": bson_now(),
            "deadline": deadline,
            "expiresAt": bson_after(timeout + Duration::from_secs(120)),
        })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    nudge(
        &state,
        &player.app_id,
        &code,
        &player.uid,
        "mdash.intent",
        &id,
    )
    .await;

    Ok(Json(
        json!({ "id": id, "deadline": deadline.timestamp_millis() }),
    ))
}

/// `POST /v1/rooms/{code}/intents/next`: the host claims the oldest waiting intent.
pub async fn post_next_intent(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let room = member_room(&state, &player.app_id, &code, &player.uid).await?;
    if room.get_str("hostId").unwrap_or("") != player.uid {
        return Err(ApiError::forbidden("Only the room host handles actions"));
    }
    let claimed = intents(&state)
        .find_one_and_update(
            claimable_filter(&player.app_id, &code, &player.uid, state.cfg.host_stale),
            doc! { "$set": { "status": "processing", "claimedBy": &player.uid, "claimedAt": bson_now() } },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .sort(doc! { "createdAt": 1 })
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let intent = claimed.map(|d| {
        json!({
            "id": d.get_str("_id").unwrap_or(""),
            "from": d.get_str("from").unwrap_or(""),
            "action": d.get("action").cloned().and_then(|b| bson::from_bson::<Value>(b).ok()).unwrap_or(Value::Null),
            "createdAt": d.get_datetime("createdAt").map(|t| t.timestamp_millis()).unwrap_or(0),
        })
    });
    Ok(Json(json!({ "intent": intent })))
}

#[derive(Deserialize)]
pub struct DoneReq {
    ok: bool,
    result: Option<Value>,
    error: Option<String>,
    code: Option<String>,
}

fn clean_code(code: Option<&str>) -> String {
    code.map(|c| {
        c.chars()
            .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
            .take(64)
            .collect::<String>()
    })
    .filter(|c| !c.is_empty())
    .unwrap_or_else(|| "rule_rejected".into())
}

/// `POST /v1/rooms/{code}/intents/{id}/done`: the host records the outcome.
pub async fn post_intent_done(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path((code, id)): Path<(String, String)>,
    Json(req): Json<DoneReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let room = member_room(&state, &player.app_id, &code, &player.uid).await?;
    if room.get_str("hostId").unwrap_or("") != player.uid {
        return Err(ApiError::forbidden("Only the room host handles actions"));
    }
    let result = req.result.unwrap_or(Value::Null);
    if serde_json::to_vec(&result)
        .map(|b| b.len())
        .unwrap_or(usize::MAX)
        > MAX_RESULT_BYTES
    {
        return Err(ApiError::bad_request("Result exceeds 8 KB limit"));
    }
    let mut set = doc! { "status": "done", "ok": req.ok, "doneAt": bson_now() };
    if req.ok {
        set.insert("result", bson::to_bson(&result).unwrap_or(Bson::Null));
    } else {
        let error: String = req
            .error
            .as_deref()
            .map(str::trim)
            .filter(|e| !e.is_empty())
            .unwrap_or("Action rejected")
            .chars()
            .take(256)
            .collect();
        set.insert("error", error);
        set.insert("code", clean_code(req.code.as_deref()));
    }
    let updated = intents(&state)
        .find_one_and_update(
            doc! {
                "_id": &id,
                "appId": &player.app_id,
                "roomCode": &code,
                "status": "processing",
                "claimedBy": &player.uid,
            },
            doc! { "$set": set },
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| {
            ApiError::conflict(
                "intent_not_claimed",
                "This action is not claimed by you",
                json!({}),
            )
        })?;
    let from = updated.get_str("from").unwrap_or("");
    nudge(
        &state,
        &player.app_id,
        &code,
        from,
        "mdash.intent_done",
        &id,
    )
    .await;
    Ok(Json(json!({ "id": id })))
}

/// `GET /v1/rooms/{code}/intents/{id}`: the sender (or host) reads an outcome.
pub async fn get_intent(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path((code, id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let doc = intents(&state)
        .find_one(doc! { "_id": &id, "appId": &player.app_id, "roomCode": &code })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found("Unknown action"))?;
    if doc.get_str("from").unwrap_or("") != player.uid {
        let room = member_room(&state, &player.app_id, &code, &player.uid).await?;
        if room.get_str("hostId").unwrap_or("") != player.uid {
            return Err(ApiError::forbidden(
                "Only the sender or the host can read this action",
            ));
        }
    }
    let mut status = doc.get_str("status").unwrap_or("pending").to_string();
    let past_deadline = doc.get_datetime("deadline").is_ok_and(|d| *d <= bson_now());
    if status != "done" && past_deadline {
        status = "expired".into();
    }
    let to_json = |key: &str| {
        doc.get(key)
            .cloned()
            .and_then(|b| bson::from_bson::<Value>(b).ok())
            .unwrap_or(Value::Null)
    };
    Ok(Json(json!({
        "id": id,
        "status": status,
        "ok": doc.get_bool("ok").ok(),
        "result": to_json("result"),
        "error": to_json("error"),
        "code": to_json("code"),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_are_sanitized() {
        assert_eq!(clean_code(Some("not_your_turn")), "not_your_turn");
        assert_eq!(clean_code(Some("<script>")), "script");
        assert_eq!(clean_code(Some("")), "rule_rejected");
        assert_eq!(clean_code(None), "rule_rejected");
        assert_eq!(clean_code(Some(&"x".repeat(200))).len(), 64);
    }
}
