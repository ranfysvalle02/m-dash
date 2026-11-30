use std::time::Duration;

use axum::{
    Json,
    extract::{Query, State},
};
use bson::{Bson, Document, doc};
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    auth::{AuthedUser, PlayerProfile, VerifiedPlayer},
    config::{AppState, MAX_PRESENCE_META_BYTES, bson_after, bson_now},
    db::sanitize_doc_for_wire,
    error::ApiError,
    routing,
};

const PRESENCE_LEASE: Duration = Duration::from_secs(45);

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
    if let Some(ref m) = meta
        && serde_json::to_vec(m).map(|v| v.len()).unwrap_or(0) > MAX_PRESENCE_META_BYTES
    {
        return Err(ApiError::bad_request("Presence meta exceeds 256 bytes"));
    }

    let lit = |v: Bson| Bson::Document(doc! { "$literal": v });
    let room_code = room_code
        .map(|rc| rc.trim().to_uppercase())
        .filter(|rc| !rc.is_empty());
    let meta = meta.map(|m| bson::to_bson(&m).unwrap_or(Bson::Null));

    // `rev` moves only when something players can see changes. Heartbeats that
    // just extend the lease leave it untouched, and the change-stream filter
    // drops them inside MongoDB, so lease renewals cost no fan-out anywhere.
    let mut unchanged = vec![
        Bson::Document(doc! { "$eq": ["$status", lit(status.into())] }),
        Bson::Document(doc! { "$eq": ["$username", lit(profile.username.clone().into())] }),
        Bson::Document(doc! { "$eq": ["$displayName", lit(profile.display_name.clone().into())] }),
        Bson::Document(doc! { "$eq": ["$avatar", lit(profile.avatar.clone().into())] }),
        Bson::Document(doc! { "$eq": [
            { "$ifNull": ["$roomCode", Bson::Null] },
            lit(room_code.clone().map_or(Bson::Null, Bson::String)),
        ] }),
    ];
    let mut set = doc! {
        "appId": lit(player.app_id.clone().into()),
        "userId": lit(player.uid.clone().into()),
        "username": lit(profile.username.clone().into()),
        "displayName": lit(profile.display_name.clone().into()),
        "avatar": lit(profile.avatar.clone().into()),
        "status": lit(status.into()),
        "roomCode": room_code.map_or(Bson::String("$$REMOVE".into()), |rc| lit(rc.into())),
        "instanceId": lit(state.cfg.instance_id.clone().into()),
        "updatedAt": bson_now(),
        "expiresAt": bson_after(PRESENCE_LEASE),
    };
    if let Some(meta) = meta {
        unchanged.push(Bson::Document(doc! { "$eq": ["$meta", lit(meta.clone())] }));
        set.insert("meta", lit(meta));
    }
    set.insert(
        "rev",
        doc! { "$cond": [
            { "$and": unchanged },
            "$rev",
            { "$add": [{ "$ifNull": ["$rev", 0] }, 1] },
        ] },
    );

    let coll: Collection<Document> = state.db.collection(routing::PRESENCE);
    let doc = coll
        .find_one_and_update(
            doc! { "_id": routing::presence_id(&player.app_id, &player.uid) },
            vec![doc! { "$set": set }],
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

    let ids: Vec<String> = uids
        .iter()
        .map(|uid| routing::presence_id(&player.app_id, uid))
        .collect();
    let coll: Collection<Document> = state.db.collection(routing::PRESENCE);
    let mut cursor = coll
        .find(doc! { "_id": { "$in": ids } })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&doc));
    }
    Ok(Json(json!({ "presence": out })))
}
