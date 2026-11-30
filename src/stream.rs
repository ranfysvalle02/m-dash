use std::{collections::HashSet, sync::atomic::Ordering, time::Duration};

use bson::{Document, doc};
use futures_util::StreamExt;
use mongodb::{
    change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken},
    options::{ChangeStreamOptions, FullDocumentBeforeChangeType, FullDocumentType},
};
use serde_json::json;
use tracing::{error, info, warn};

use crate::{
    config::AppState,
    db::{extract_member_uids, sanitize_doc_for_wire},
    hub::Hub,
    wasm::WasmRuntime,
};

pub async fn run_change_stream(state: AppState) {
    let mut resume_token: Option<ResumeToken> = None;
    let mut backoff = Duration::from_millis(250);
    let mut shutdown_rx = state.shutdown_tx.subscribe();

    loop {
        if shutdown_rx.try_recv().is_ok() {
            break;
        }

        let pipeline = vec![doc! {
            "$match": {
                "ns.coll": { "$in": ["rooms", "scores", "messages", "presence", "signals", "ephemeral", "room_hooks"] },
                "operationType": { "$in": ["insert", "update", "replace", "delete", "invalidate"] }
            }
        }];

        let opts = ChangeStreamOptions::builder()
            .full_document(Some(FullDocumentType::UpdateLookup))
            .full_document_before_change(Some(FullDocumentBeforeChangeType::WhenAvailable))
            .resume_after(resume_token.clone())
            .build();

        let stream_res = state.db.watch().pipeline(pipeline).with_options(opts).await;

        let mut stream = match stream_res {
            Ok(s) => {
                state.stream_healthy.store(true, Ordering::SeqCst);
                backoff = Duration::from_millis(250);
                info!("MongoDB Change Stream active");
                s
            }
            Err(e) => {
                state.stream_healthy.store(false, Ordering::SeqCst);
                error!("Failed to open Change Stream (will retry): {e}");
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.recv() => break,
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };

        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    info!("Shutting down Change Stream watcher");
                    return;
                }
                next_ev = stream.next() => {
                    match next_ev {
                        Some(Ok(ev)) => {
                            resume_token = Some(ev.id.clone());
                            state.metrics.stream_events.fetch_add(1, Ordering::Relaxed);
                            let event_id = bson::to_bson(&ev.id)
                                .ok()
                                .and_then(|b| serde_json::to_string(&b).ok());
                            dispatch_change_event(&state.hub, &state.wasm, ev, event_id.as_deref());
                        }
                        Some(Err(e)) => {
                            state.stream_healthy.store(false, Ordering::SeqCst);
                            state.metrics.stream_resets.fetch_add(1, Ordering::Relaxed);
                            warn!("Change Stream error, resetting: {e}");
                            resume_token = None;
                            state.hub.broadcast_control("resync", json!({ "reason": "stream_reset" }));
                            break;
                        }
                        None => {
                            state.stream_healthy.store(false, Ordering::SeqCst);
                            warn!("Change Stream ended unexpectedly");
                            break;
                        }
                    }
                }
            }
        }
    }
}

pub fn dispatch_change_event(
    hub: &Hub,
    wasm: &WasmRuntime,
    ev: ChangeStreamEvent<Document>,
    event_id: Option<&str>,
) {
    if ev.operation_type == OperationType::Invalidate {
        hub.broadcast_control("resync", json!({ "reason": "stream_invalidated" }));
        return;
    }

    let Some(coll) = ev.ns.as_ref().and_then(|n| n.coll.as_deref()) else {
        return;
    };
    if coll == "room_hooks" {
        if let Some(doc) = ev
            .full_document
            .as_ref()
            .or(ev.full_document_before_change.as_ref())
            && let (Ok(app_id), Ok(mode)) = (doc.get_str("appId"), doc.get_str("mode"))
        {
            wasm.invalidate_hook(app_id, mode);
        } else {
            wasm.invalidate_all_meta();
        }
        return;
    }
    let doc_opt = ev
        .full_document
        .as_ref()
        .or(ev.full_document_before_change.as_ref());
    let Some(doc) = doc_opt else { return };
    let Ok(app_id) = doc.get_str("appId") else {
        return;
    };
    let wire = sanitize_doc_for_wire(doc);

    match coll {
        "rooms" => {
            let Ok(code) = doc.get_str("code") else {
                return;
            };
            let visibility = doc.get_str("visibility").unwrap_or("public");
            let mode = doc.get_str("mode").unwrap_or("default");
            let room_ch = format!("room:{code}");
            let lobby_ch = format!("lobby:{mode}");

            // Auto-evict kicked/departed users from room:{code} subscription
            if let (Some(before), Some(after)) =
                (&ev.full_document_before_change, &ev.full_document)
            {
                let after_uids: HashSet<String> = extract_member_uids(after);
                for uid in extract_member_uids(before) {
                    if !after_uids.contains(&uid) {
                        if let Some(conns) = hub.user_conns.get(&(app_id.to_string(), uid.clone()))
                        {
                            for c in conns.iter() {
                                hub.unsubscribe(app_id, &room_ch, *c.key());
                            }
                        }
                        hub.publish(
                            app_id,
                            &format!("user:{uid}"),
                            "room.removed",
                            json!({ "code": code }),
                            event_id,
                        );
                    }
                }
            }

            let event_name = match ev.operation_type {
                OperationType::Insert => "room.created",
                OperationType::Delete => "room.closed",
                _ => {
                    if doc.get_str("status").unwrap_or("open") == "closed" {
                        "room.closed"
                    } else {
                        "room.updated"
                    }
                }
            };

            hub.publish(app_id, &room_ch, event_name, wire, event_id);
            if visibility == "public" {
                let summary = json!({
                    "code": code,
                    "mode": mode,
                    "status": doc.get_str("status").unwrap_or("open"),
                    "memberCount": doc.get_i32("memberCount").unwrap_or(0),
                    "maxPlayers": doc.get_i32("maxPlayers").unwrap_or(4),
                });
                hub.publish(app_id, &lobby_ch, event_name, summary, event_id);
            }
        }
        "scores" => {
            if let Ok(board) = doc.get_str("board") {
                hub.publish(
                    app_id,
                    &format!("board:{board}"),
                    "board.score",
                    wire,
                    event_id,
                );
            }
        }
        "messages" => {
            if let Ok(channel) = doc.get_str("channel") {
                hub.publish(app_id, channel, "chat.message", wire, event_id);
            }
        }
        "presence" => {
            hub.publish(
                app_id,
                "presence",
                "presence.update",
                wire.clone(),
                event_id,
            );
            if let Ok(code) = doc.get_str("roomCode")
                && !code.is_empty()
            {
                hub.publish(
                    app_id,
                    &format!("room:{code}"),
                    "presence.update",
                    wire,
                    event_id,
                );
            }
        }
        "signals" => {
            if ev.operation_type == OperationType::Insert
                && let Ok(to_uid) = doc.get_str("to")
            {
                hub.publish(
                    app_id,
                    &format!("user:{to_uid}"),
                    "rtc.signal",
                    wire,
                    event_id,
                );
            }
        }
        "ephemeral" => {
            if ev.operation_type == OperationType::Insert
                && let Ok(code) = doc.get_str("roomCode")
            {
                let event_name = doc.get_str("event").unwrap_or("room.broadcast");
                hub.publish(app_id, &format!("room:{code}"), event_name, wire, event_id);
            }
        }
        _ => {}
    }
}
