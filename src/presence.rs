use std::time::Duration;

use axum::{
    extract::{Query, State},
    Json,
};
use bson::{doc, Bson, Document};
use futures_util::StreamExt;
use mongodb::{
    options::{FindOneAndUpdateOptions, ReturnDocument},
    Collection,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    auth::{AuthedUser, PlayerProfile, VerifiedPlayer},
    config::{bson_after, bson_now, AppState, MAX_PRESENCE_META_BYTES},
    db::sanitize_doc_for_wire,
    error::ApiError,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutPresenceReq {
    status: String,
    room_code: Option<String>,
    meta: Option<Value>,
}

pub async fn upsert_presence(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    status: &str,
    room_code: Option<&str>,
    meta: Option<Value>,
) -> Result<Value, ApiError> {
    if !matches!(status, "online" | "away" | "in_game") {
        return Err(ApiError::bad_request(
            "status must be 'online', 'away', or 'in_game'",
        ));
    }
    if let Some(ref m) = meta {
        if serde_json::to_vec(m).map(|v| v.len()).unwrap_or(0) > MAX_PRESENCE_META_BYTES {
            return Err(ApiError::bad_request("Presence meta exceeds 256 bytes"));
        }
    }

    let now = bson_now();
    let exp = bson_after(Duration::from_secs(45));
    let mut set_doc = doc! {
        "username": &profile.username,
        "status": status,
        "instanceId": &state.cfg.instance_id,
        "updatedAt": now,
        "expiresAt": exp,
    };
    let mut unset_doc = doc! {};

    if let Some(rc) = room_code.filter(|s| !s.trim().is_empty()) {
        set_doc.insert("roomCode", rc.trim().to_uppercase());
    } else {
        unset_doc.insert("roomCode", "");
    }
    if let Some(m) = meta {
        set_doc.insert("meta", bson::to_bson(&m).unwrap_or(Bson::Null));
    }

    let mut update = doc! {
        "$set": set_doc,
        "$setOnInsert": { "appId": &player.app_id, "userId": &player.uid }
    };
    if !unset_doc.is_empty() {
        update.insert("$unset", unset_doc);
    }

    let coll: Collection<Document> = state.db.collection("presence");
    let doc = coll
        .find_one_and_update(
            doc! { "appId": &player.app_id, "userId": &player.uid },
            update,
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .upsert(true)
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::internal("Presence upsert failed"))?;

    Ok(sanitize_doc_for_wire(&doc))
}

pub async fn put_presence(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<PutPresenceReq>,
) -> Result<Json<Value>, ApiError> {
    let doc = upsert_presence(
        &state,
        &player,
        &profile,
        &req.status,
        req.room_code.as_deref(),
        req.meta,
    )
    .await?;
    Ok(Json(doc))
}

#[derive(Deserialize)]
pub struct PresenceBatchQuery {
    users: Option<String>,
}

pub async fn get_presence_batch(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Query(q): Query<PresenceBatchQuery>,
) -> Result<Json<Value>, ApiError> {
    let uids: Vec<String> = q
        .users
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .take(100)
        .collect();

    if uids.is_empty() {
        return Ok(Json(json!({ "presence": [] })));
    }

    let coll: Collection<Document> = state.db.collection("presence");
    let mut cursor = coll
        .find(doc! { "appId": &player.app_id, "userId": { "$in": uids } })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&doc));
    }
    Ok(Json(json!({ "presence": out })))
}
