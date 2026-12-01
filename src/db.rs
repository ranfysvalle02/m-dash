use std::{collections::HashSet, time::Duration};

use bson::{Bson, Document, doc};
use mongodb::{Database, IndexModel, options::IndexOptions};
use serde_json::Value;

pub fn sanitize_doc_for_wire(doc: &Document) -> Value {
    let mut val: Value = bson::from_document(doc.clone()).unwrap_or(Value::Null);
    if let Some(obj) = val.as_object_mut() {
        obj.remove("expiresAt");
        obj.remove("instanceId");
        obj.remove("appPk");
        obj.remove("vault");
        if let Some(Bson::ObjectId(oid)) = doc.get("_id") {
            obj.insert("_id".into(), Value::String(oid.to_hex()));
        }
    }
    val
}

pub fn extract_member_uids(room_doc: &Document) -> HashSet<String> {
    let mut set = HashSet::new();
    if let Ok(members) = room_doc.get_array("members") {
        for m in members {
            if let Some(d) = m.as_document()
                && let Ok(uid) = d.get_str("userId")
            {
                set.insert(uid.to_string());
            }
        }
    }
    set
}

pub async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    // Room events need images: pre-images for kick/leave diffs, and exact
    // per-event post-images so every `room.updated` carries its own version.
    let _ = db.create_collection("rooms").await;
    db.run_command(doc! {
        "collMod": "rooms",
        "changeStreamPreAndPostImages": { "enabled": true }
    })
    .await?;

    // board_configs
    let board_configs = db.collection::<Document>("board_configs");
    board_configs
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    board_configs
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appPk": 1, "board": 1, "publicRead": 1 })
                .build(),
        )
        .await?;

    // Fan-out collections are channel-addressed: `_id` is the route (see
    // routing.rs), so it doubles as the natural-key unique index.

    // scores
    let scores = db.collection::<Document>("scores");
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1, "period": 1, "score": -1, "updatedAt": 1 })
                .build(),
        )
        .await?;
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1, "period": 1, "score": 1, "updatedAt": 1 })
                .build(),
        )
        .await?;
    // A player's rows across boards, for profile changes (see profiles.rs).
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "userId": 1 })
                .build(),
        )
        .await?;
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(
                    IndexOptions::builder()
                        .expire_after(Duration::from_secs(0))
                        .build(),
                )
                .build(),
        )
        .await?;

    // rooms
    let rooms = db.collection::<Document>("rooms");
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "visibility": 1, "status": 1, "mode": 1, "memberCount": 1, "createdAt": 1 })
                .build(),
        )
        .await?;
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "members.userId": 1 })
                .build(),
        )
        .await?;
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(
                    IndexOptions::builder()
                        .expire_after(Duration::from_secs(0))
                        .build(),
                )
                .build(),
        )
        .await?;

    // messages
    let messages = db.collection::<Document>("messages");
    messages
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "channel": 1, "_id": -1 })
                .build(),
        )
        .await?;
    messages
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(
                    IndexOptions::builder()
                        .expire_after(Duration::from_secs(0))
                        .build(),
                )
                .build(),
        )
        .await?;

    // presence
    let presence = db.collection::<Document>("presence");
    presence
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "status": 1, "updatedAt": -1 })
                .build(),
        )
        .await?;
    presence
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(
                    IndexOptions::builder()
                        .expire_after(Duration::from_secs(0))
                        .build(),
                )
                .build(),
        )
        .await?;

    // room_hooks (authoritative sandboxed WASM referees per app + room mode)
    let room_hooks = db.collection::<Document>("room_hooks");
    room_hooks
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "mode": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;

    // room_rules (authoritative MongoDB rulebooks per app + room mode)
    db.collection::<Document>(crate::rules::COLLECTION)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "mode": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;

    // Server functions: their source, their logs, and the data they keep. Every
    // fn_data document is one game's (`a`) collection (`c`) entry (`d`); MongoDB
    // itself rejects any write that grows one past the size cap.
    db.collection::<Document>(crate::functions::FUNCTIONS)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "name": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    db.collection::<Document>(crate::functions::FUNCTIONS)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "on": 1 })
                .build(),
        )
        .await?;
    // Queued event runs: workers claim the oldest due record; finished ones are
    // deleted, and the TTL only sweeps records for deleted games.
    let queued = db.collection::<Document>(crate::events::EVENTS);
    queued
        .create_index(IndexModel::builder().keys(doc! { "due": 1 }).build())
        .await?;
    for coll in [crate::events::EVENTS, crate::functions::ONCE] {
        db.collection::<Document>(coll)
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "expiresAt": 1 })
                    .options(
                        IndexOptions::builder()
                            .expire_after(std::time::Duration::from_secs(0))
                            .build(),
                    )
                    .build(),
            )
            .await?;
    }
    let logs = db.collection::<Document>(crate::functions::LOGS);
    logs.create_index(
        IndexModel::builder()
            .keys(doc! { "appId": 1, "at": -1 })
            .build(),
    )
    .await?;
    logs.create_index(
        IndexModel::builder()
            .keys(doc! { "expiresAt": 1 })
            .options(
                IndexOptions::builder()
                    .expire_after(std::time::Duration::from_secs(0))
                    .build(),
            )
            .build(),
    )
    .await?;
    let _ = db.create_collection(crate::functions::DATA).await;
    db.run_command(doc! {
        "collMod": crate::functions::DATA,
        "validator": { "$expr": { "$lte": [{ "$bsonSize": "$$ROOT" }, crate::functions::MAX_DOC_BYTES + 1024] } },
        "validationLevel": "strict",
        "validationAction": "error",
    })
    .await?;
    db.collection::<Document>(crate::functions::DATA)
        .create_index(
            IndexModel::builder()
                .keys(doc! { "a": 1, "c": 1, "d._id": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;

    // sites: hosted game HTML, one per (app, name), deleted 5 days after the last deploy
    let sites = db.collection::<Document>("sites");
    sites
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "name": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    sites
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(
                    IndexOptions::builder()
                        .expire_after(Duration::from_secs(0))
                        .build(),
                )
                .build(),
        )
        .await?;

    // Host-authority intents, drained by the room host in arrival order.
    db.collection::<Document>("room_intents")
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "roomCode": 1, "status": 1, "createdAt": 1 })
                .build(),
        )
        .await?;

    // TTL-only collections: signal and broadcast buses, host heartbeats and
    // intents (never change-streamed), vibe-coding jobs (24 h, they hold
    // prompts and generated HTML), and daily quota counters.
    for coll_name in [
        "signals",
        "ephemeral",
        "room_heartbeats",
        "room_intents",
        "vibe_jobs",
        "vibe_usage",
    ] {
        db.collection::<Document>(coll_name)
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "expiresAt": 1 })
                    .options(
                        IndexOptions::builder()
                            .expire_after(Duration::from_secs(0))
                            .build(),
                    )
                    .build(),
            )
            .await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use bson::oid::ObjectId;

    use super::*;

    #[test]
    fn sanitizes_internal_fields_from_wire_doc() {
        let oid = ObjectId::new();
        let doc = doc! {
            "_id": oid,
            "appId": "6749",
            "appPk": "pk_secret_public_mapping",
            "instanceId": "dash-01",
            "expiresAt": bson::DateTime::now(),
            "score": 100.0,
        };
        let wire = sanitize_doc_for_wire(&doc);
        assert_eq!(wire["_id"], Value::String(oid.to_hex()));
        assert!(wire.get("expiresAt").is_none());
        assert!(wire.get("instanceId").is_none());
        assert!(wire.get("appPk").is_none());
        assert_eq!(wire["score"], Value::from(100.0));
    }

    #[test]
    fn extracts_member_uids() {
        let doc = doc! {
            "members": [
                { "userId": "u1", "username": "ada" },
                { "userId": "u2", "username": "bob" },
            ]
        };
        let uids = extract_member_uids(&doc);
        assert!(uids.contains("u1"));
        assert!(uids.contains("u2"));
        assert_eq!(uids.len(), 2);
    }
}
