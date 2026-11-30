use std::{
    collections::{HashSet, VecDeque},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use bson::Document;
use mongodb::{
    change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken},
    options::{ChangeStreamOptions, FullDocumentBeforeChangeType, FullDocumentType},
};
use serde_json::json;
use tokio::sync::broadcast;
use tracing::{error, info, warn};

use crate::{
    config::AppState,
    db::{extract_member_uids, sanitize_doc_for_wire},
    hub::Hub,
    projection::split_room_wire,
    routing::{self, Anchor, Feed, StreamCursor, StreamFilter},
    wasm::WasmRuntime,
};

/// Dispatched event ids remembered for dedupe when a filter rebuild replays history.
const RECENT_EVENTS: usize = 8192;
/// How long `getMore` waits on an idle stream; bounds rebuild latency.
const MAX_AWAIT: Duration = Duration::from_millis(100);
/// Narrowing the filter is never urgent; do it at most this often.
const COMPACT_EVERY: Duration = Duration::from_secs(60);
/// Replayed duplicates arrive within one rebuild window; anything older is stale.
const DEDUPE_WINDOW: Duration = Duration::from_secs(30);

/// Runs this node's change-stream feeds (see [`Feed`]) until shutdown.
pub async fn run_change_stream(state: AppState) {
    tokio::join!(
        watch_feed(state.clone(), Feed::Rooms),
        watch_feed(state, Feed::Activity),
    );
}

/// Runs one feed. In `interest` mode its filter is the set of apps, rooms,
/// boards, and channels local players watch. When a channel becomes newly
/// interesting, the watcher reopens the stream with the widened filter, resuming
/// from the position recorded at subscribe time; events the old stream already
/// delivered are skipped by id, so the handover has no gaps and no duplicates.
async fn watch_feed(state: AppState, feed: Feed) {
    let hub = state.hub.clone();
    let tracker = hub.interest(feed);
    let healthy = &state.stream_healthy[feed.index()];
    let interest_mode = state.cfg.stream_filter_interest;
    let max_keys = state.cfg.stream_filter_max_keys;
    let rebuild_every = state.cfg.stream_rebuild_interval;
    let desired = || {
        let keys = hub.interest_keys();
        StreamFilter::from_channels(keys.iter().map(|(a, c)| (a.as_str(), c.as_str())), max_keys)
            .for_feed(feed)
    };

    let mut shutdown_rx = state.shutdown_tx.subscribe();
    let mut start: Option<StreamCursor> = None;
    let mut active: Option<StreamFilter> = None;
    let mut recent: VecDeque<(u64, String)> = VecDeque::with_capacity(RECENT_EVENTS);
    let mut skip: HashSet<String> = HashSet::new();
    let mut skip_until = Instant::now();
    let mut seq: u64 = 0;
    let mut backoff = Duration::from_millis(250);
    let mut failed_opens = 0u32;
    let mut last_compact = Instant::now();

    'open: loop {
        if shutdown_requested(&mut shutdown_rx) {
            break;
        }
        let filter = active.get_or_insert_with(|| {
            if interest_mode {
                tracker.take_pending();
                desired()
            } else {
                StreamFilter::All
            }
        });
        let anchor = start.as_ref().and_then(|c| c.anchor.as_ref());
        let (full_document, before_change) = match feed {
            Feed::Rooms => (
                FullDocumentType::Required,
                Some(FullDocumentBeforeChangeType::WhenAvailable),
            ),
            Feed::Activity => (FullDocumentType::UpdateLookup, None),
        };
        let opts = ChangeStreamOptions::builder()
            .full_document(Some(full_document))
            .full_document_before_change(before_change)
            .resume_after(start.as_ref().and_then(|c| c.pos.clone()))
            .max_await_time(Some(MAX_AWAIT))
            .build();

        let mut stream = match state
            .db
            .watch()
            .pipeline(filter.pipeline(feed, anchor))
            .with_options(opts)
            .await
        {
            Ok(s) => {
                healthy.store(true, Ordering::SeqCst);
                state
                    .metrics
                    .stream_rebuilds
                    .fetch_add(1, Ordering::Relaxed);
                state.metrics.stream_filter_keys[feed.index()]
                    .store(filter.key_count() as u64, Ordering::Relaxed);
                backoff = Duration::from_millis(250);
                failed_opens = 0;
                s
            }
            Err(e) => {
                healthy.store(false, Ordering::SeqCst);
                failed_opens += 1;
                error!(
                    feed = feed.name(),
                    "Failed to open change stream (will retry): {e}"
                );
                // A resume point that keeps failing has likely aged out of the oplog.
                if failed_opens >= 3 && start.is_some() {
                    reset_stream(&state, &mut start, &mut active, &mut skip, "stream_reset");
                }
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.recv() => break,
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        let opened_at = Instant::now();

        loop {
            if shutdown_requested(&mut shutdown_rx) {
                info!(feed = feed.name(), "Shutting down change stream");
                return;
            }
            let current = active.as_ref().unwrap_or(&StreamFilter::All);

            if interest_mode && tracker.is_dirty() && opened_at.elapsed() >= rebuild_every {
                let pending = tracker.take_pending();
                let wanted = desired();
                if !current.covers(&wanted) {
                    let resume = match pending {
                        Some(p) if recent.front().is_none_or(|(s, _)| *s <= p.seq + 1) => {
                            skip.extend(
                                recent
                                    .iter()
                                    .filter(|(s, _)| *s > p.seq)
                                    .map(|(_, id)| id.clone()),
                            );
                            skip_until = Instant::now() + DEDUPE_WINDOW;
                            p
                        }
                        // The dedupe window overflowed: resume here and let clients refetch.
                        _ => {
                            hub.broadcast_control(
                                "resync",
                                json!({ "reason": "stream_rebalance" }),
                            );
                            tracker.cursor()
                        }
                    };
                    start = Some(resume);
                    active = Some(current.union(&wanted, max_keys));
                    continue 'open;
                }
            }

            if interest_mode
                && skip.is_empty()
                && !tracker.is_dirty()
                && last_compact.elapsed() >= COMPACT_EVERY
            {
                last_compact = Instant::now();
                let wanted = desired();
                if wanted != *current {
                    start = Some(tracker.cursor());
                    active = Some(wanted);
                    continue 'open;
                }
            }
            if !skip.is_empty() && Instant::now() >= skip_until {
                skip.clear();
            }

            match stream.next_if_any().await {
                Ok(Some(ev)) => {
                    let id = event_id(&ev.id);
                    let pos = stream.resume_token();
                    let anchor = (pos.as_ref() == Some(&ev.id))
                        .then(|| anchor_of(&ev))
                        .flatten();
                    if skip.remove(&id) {
                        state
                            .metrics
                            .stream_replay_skips
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        seq += 1;
                        if recent.len() == RECENT_EVENTS {
                            recent.pop_front();
                        }
                        recent.push_back((seq, id.clone()));
                        state.metrics.stream_events.fetch_add(1, Ordering::Relaxed);
                        dispatch_change_event(&hub, &state.wasm, ev, Some(&id));
                    }
                    tracker.set_cursor(StreamCursor { pos, anchor, seq });
                }
                Ok(None) => {
                    // An empty batch carries a post-batch token: a position with no event to anchor.
                    if let Some(pos) = stream.resume_token() {
                        tracker.set_cursor(StreamCursor {
                            pos: Some(pos),
                            anchor: None,
                            seq,
                        });
                    }
                    if !stream.is_alive() {
                        warn!(feed = feed.name(), "Change stream ended unexpectedly");
                        start = Some(tracker.cursor());
                        continue 'open;
                    }
                }
                Err(e) => {
                    healthy.store(false, Ordering::SeqCst);
                    warn!(feed = feed.name(), "Change stream error, resetting: {e}");
                    reset_stream(&state, &mut start, &mut active, &mut skip, "stream_reset");
                    continue 'open;
                }
            }
        }
    }
}

fn shutdown_requested(rx: &mut broadcast::Receiver<()>) -> bool {
    !matches!(rx.try_recv(), Err(broadcast::error::TryRecvError::Empty))
}

/// Starts over at the present: clients are told to refetch whatever they missed.
fn reset_stream(
    state: &AppState,
    start: &mut Option<StreamCursor>,
    active: &mut Option<StreamFilter>,
    skip: &mut HashSet<String>,
    reason: &str,
) {
    state.metrics.stream_resets.fetch_add(1, Ordering::Relaxed);
    *start = None;
    *active = None;
    skip.clear();
    state
        .hub
        .broadcast_control("resync", json!({ "reason": reason }));
}

fn event_id(token: &ResumeToken) -> String {
    bson::to_bson(token)
        .ok()
        .and_then(|b| serde_json::to_string(&b).ok())
        .unwrap_or_default()
}

fn anchor_of(ev: &ChangeStreamEvent<Document>) -> Option<Anchor> {
    Some(Anchor {
        coll: ev.ns.as_ref()?.coll.clone()?,
        id: ev.document_key.as_ref()?.get("_id")?.clone(),
    })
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
    // Presence leases expire by TTL delete, which carries no document; the
    // channel-addressed `_id` alone says whose presence ended.
    if coll == routing::PRESENCE && ev.operation_type == OperationType::Delete {
        if let Some((app_id, uid)) = ev
            .document_key
            .as_ref()
            .and_then(|k| k.get_str("_id").ok())
            .and_then(routing::parse_presence_id)
        {
            hub.publish(
                &app_id,
                "presence",
                "presence.update",
                json!({ "userId": uid, "status": "offline" }),
                event_id,
            );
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
    // Converting a document to wire JSON is the dominant per-event cost, so only
    // pay it for channels this process actually serves. A node's work then scales
    // with its own subscribers rather than with global event volume.
    let interested = |ch: &str| hub.has_interest(app_id, ch);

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

            if interested(&room_ch) {
                match split_room_wire(sanitize_doc_for_wire(doc)) {
                    Ok(split) => hub.publish_spliced(app_id, &room_ch, event_name, split, event_id),
                    Err(wire) => hub.publish(app_id, &room_ch, event_name, wire, event_id),
                }
            }
            if visibility == "public" && interested(&lobby_ch) {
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
                let ch = format!("board:{board}");
                if interested(&ch) {
                    hub.publish(
                        app_id,
                        &ch,
                        "board.score",
                        sanitize_doc_for_wire(doc),
                        event_id,
                    );
                }
            }
        }
        "messages" => {
            if let Ok(channel) = doc.get_str("channel")
                && interested(channel)
            {
                hub.publish(
                    app_id,
                    channel,
                    "chat.message",
                    sanitize_doc_for_wire(doc),
                    event_id,
                );
            }
        }
        "presence" => {
            let room_ch = doc
                .get_str("roomCode")
                .ok()
                .filter(|c| !c.is_empty())
                .map(|c| format!("room:{c}"))
                .filter(|ch| interested(ch));
            let global = interested("presence");
            if global || room_ch.is_some() {
                let wire = sanitize_doc_for_wire(doc);
                if let Some(ch) = room_ch {
                    hub.publish(app_id, &ch, "presence.update", wire.clone(), event_id);
                }
                if global {
                    hub.publish(app_id, "presence", "presence.update", wire, event_id);
                }
            }
        }
        "signals" => {
            if ev.operation_type == OperationType::Insert
                && let Ok(to_uid) = doc.get_str("to")
            {
                let ch = format!("user:{to_uid}");
                if interested(&ch) {
                    hub.publish(
                        app_id,
                        &ch,
                        "rtc.signal",
                        sanitize_doc_for_wire(doc),
                        event_id,
                    );
                }
            }
        }
        "ephemeral" => {
            if ev.operation_type == OperationType::Insert
                && let Ok(code) = doc.get_str("roomCode")
            {
                let ch = format!("room:{code}");
                if interested(&ch) {
                    let event_name = doc.get_str("event").unwrap_or("room.broadcast");
                    hub.publish(
                        app_id,
                        &ch,
                        event_name,
                        sanitize_doc_for_wire(doc),
                        event_id,
                    );
                }
            }
        }
        _ => {}
    }
}
