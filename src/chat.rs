use std::sync::atomic::Ordering;

use axum::{
    Json,
    extract::{Path, Query, State},
};
use bson::{Document, doc, oid::ObjectId};
use futures_util::StreamExt;
use mongodb::{Collection, Database};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    auth::{AuthedUser, PlayerProfile, VerifiedPlayer},
    config::{AppState, MAX_CHAT_CHARS, bson_after, bson_now},
    db::sanitize_doc_for_wire,
    error::ApiError,
    routing,
};

pub fn canonical_dm_channel(a: &str, b: &str) -> String {
    if a <= b {
        format!("dm:{a}:{b}")
    } else {
        format!("dm:{b}:{a}")
    }
}

pub async fn authorize_channel(
    db: &Database,
    player: &VerifiedPlayer,
    channel: &str,
) -> Result<bool, ApiError> {
    if matches!(channel, "global" | "presence" | "profiles") {
        return Ok(true);
    }
    if let Some(mode) = channel.strip_prefix("lobby:") {
        return Ok(!mode.is_empty() && mode.len() <= 64);
    }
    if let Some(board) = channel.strip_prefix("board:") {
        return Ok(!board.is_empty() && board.len() <= 64);
    }
    if let Some(uid) = channel.strip_prefix("user:") {
        return Ok(uid == player.uid);
    }
    if let Some(rest) = channel.strip_prefix("dm:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
            return Ok(false);
        }
        return Ok(parts[0] == player.uid || parts[1] == player.uid);
    }
    if let Some(code) = channel.strip_prefix("room:") {
        let code = code.to_uppercase();
        let rooms: Collection<Document> = db.collection("rooms");
        let is_member = rooms
            .find_one(doc! {
                "_id": routing::room_id(&player.app_id, &code),
                "status": { "$ne": "closed" },
                "members.userId": &player.uid,
            })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .is_some();
        return Ok(is_member);
    }
    Ok(false)
}

pub fn normalize_chat_channel(raw: &str, caller_uid: &str) -> Result<String, ApiError> {
    if raw == "global" || raw.starts_with("lobby:") {
        return Ok(raw.to_string());
    }
    if let Some(code) = raw.strip_prefix("room:") {
        return Ok(format!("room:{}", code.to_uppercase()));
    }
    if let Some(rest) = raw.strip_prefix("dm:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() == 2 && (parts[0] == caller_uid || parts[1] == caller_uid) {
            return Ok(canonical_dm_channel(parts[0], parts[1]));
        }
    }
    Err(ApiError::bad_request(
        "Unsupported or unauthorized chat channel",
    ))
}

#[derive(Deserialize)]
pub struct ChatHistoryQuery {
    limit: Option<i64>,
    before: Option<String>,
}

pub async fn get_chat_messages(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(channel): Path<String>,
    Query(q): Query<ChatHistoryQuery>,
) -> Result<Json<Value>, ApiError> {
    let channel = normalize_chat_channel(&channel, &player.uid)?;
    if !authorize_channel(&state.db, &player, &channel).await? {
        return Err(ApiError::forbidden("Not authorized for this chat channel"));
    }

    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    let mut filter = doc! { "appId": &player.app_id, "channel": &channel };
    if let Some(before_hex) = q.before.filter(|s| !s.is_empty()) {
        let oid = ObjectId::parse_str(&before_hex)
            .map_err(|_| ApiError::bad_request("Invalid 'before' ObjectId cursor"))?;
        filter.insert("_id", doc! { "$lt": oid });
    }

    let msgs: Collection<Document> = state.db.collection("messages");
    let mut cursor = msgs
        .find(filter)
        .sort(doc! { "_id": -1 })
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&doc));
    }
    out.reverse();
    Ok(Json(json!({ "channel": channel, "messages": out })))
}

#[derive(Deserialize)]
pub struct SendChatReq {
    text: String,
}

pub async fn insert_chat_message(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    raw_channel: &str,
    raw_text: &str,
) -> Result<Value, ApiError> {
    let channel = normalize_chat_channel(raw_channel, &player.uid)?;
    if !authorize_channel(&state.db, player, &channel).await? {
        return Err(ApiError::forbidden(
            "Not authorized to post in this channel",
        ));
    }

    let text = raw_text.trim();
    if text.is_empty() || text.chars().count() > MAX_CHAT_CHARS {
        return Err(ApiError::bad_request(
            "Chat message must be 1..500 characters",
        ));
    }

    let rl_key = format!("chat:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 10.0, 1.0) {
        state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
        return Err(ApiError::too_many(
            "Chat rate limit exceeded (10 msgs / 10s)",
        ));
    }

    let ttl = if channel.starts_with("room:") {
        state.cfg.chat_room_ttl
    } else {
        state.cfg.chat_global_ttl
    };
    let now = bson_now();
    let msg_doc = doc! {
        "appId": &player.app_id,
        "channel": &channel,
        "senderId": &player.uid,
        "senderName": &profile.username,
        "senderDisplayName": &profile.display_name,
        "senderAvatar": &profile.avatar,
        "kind": "chat",
        "text": text,
        "createdAt": now,
        "expiresAt": bson_after(ttl),
    };

    let msgs: Collection<Document> = state.db.collection("messages");
    let inserted = msgs
        .insert_one(msg_doc.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut wire = sanitize_doc_for_wire(&msg_doc);
    if let Some(oid) = inserted.inserted_id.as_object_id() {
        wire["_id"] = Value::String(oid.to_hex());
    }
    Ok(wire)
}

pub async fn post_chat_message(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(channel): Path<String>,
    Json(req): Json<SendChatReq>,
) -> Result<Json<Value>, ApiError> {
    let msg = insert_chat_message(&state, &player, &profile, &channel, &req.text).await?;
    Ok(Json(json!({ "message": msg })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_dm_and_normalizes_room_channels() {
        assert_eq!(canonical_dm_channel("u2", "u1"), "dm:u1:u2");
        assert_eq!(canonical_dm_channel("u1", "u2"), "dm:u1:u2");

        assert_eq!(
            normalize_chat_channel("room:abcd", "u1").unwrap(),
            "room:ABCD"
        );
        assert_eq!(
            normalize_chat_channel("dm:u2:u1", "u1").unwrap(),
            "dm:u1:u2"
        );
        assert!(normalize_chat_channel("dm:u2:u3", "u1").is_err());
        assert!(normalize_chat_channel("user:u1", "u1").is_err());
    }
}
