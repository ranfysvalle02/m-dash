use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::extract::ws::Utf8Bytes;
use dashmap::DashMap;
use serde_json::{Value, json};
use tokio::sync::mpsc::{self, error::TrySendError};

use crate::{
    config::MAX_CONNS_PER_USER,
    projection::HiddenSplit,
    routing::{Feed, InterestTracker},
};

pub type ConnId = u64;

const MAX_REPLAY_PER_CHANNEL: usize = 128;

/// One serialized outbound message. Cloning is a refcount bump, so fanning an
/// event out to N subscribers shares a single allocation instead of copying it
/// N times. `event`/`event_id` travel alongside so SSE never re-parses JSON.
#[derive(Clone, Debug)]
pub struct Frame {
    pub event: Option<Arc<str>>,
    pub event_id: Option<Arc<str>>,
    pub json: Utf8Bytes,
}

impl Frame {
    /// A direct reply (ack/err/pong) rather than a hub event.
    pub fn control(json: String) -> Self {
        Self {
            event: None,
            event_id: None,
            json: Utf8Bytes::from(json),
        }
    }

    fn event(event: &str, event_id: Option<&str>, json: String) -> Self {
        Self {
            event: Some(Arc::from(event)),
            event_id: event_id.map(Arc::from),
            json: Utf8Bytes::from(json),
        }
    }
}

pub type FrameSender = mpsc::Sender<Frame>;

#[derive(Clone, Debug)]
struct HubSubscriber {
    tx: FrameSender,
    uid: Arc<str>,
}

/// A hidden-state event rendered once: viewers differ only in one spliced slot.
struct SplicedEvent {
    event: String,
    event_id: Option<String>,
    prefix: String,
    suffix: String,
    default_frame: Frame,
    slots: HashMap<String, String>,
    overrides: HashMap<String, Frame>,
    vault_needle: Option<String>,
    vault_slots: HashMap<String, String>,
}

impl SplicedEvent {
    fn build(channel: &str, event: &str, event_id: Option<&str>, split: HiddenSplit) -> Self {
        let vault_needle = split.vault_sentinel.as_ref().map(|s| format!("\"{s}\""));
        let rendered = render_event(channel, event, split.public, event_id);
        let (prefix, suffix, spliced_ok) = if split.sentinel.is_empty() {
            (rendered.clone(), String::new(), false)
        } else {
            let needle = format!("\"{}\"", split.sentinel);
            // The sentinel is a fresh 128-bit nonce, so it cannot collide with game data.
            match rendered.find(&needle) {
                Some(i) => (
                    rendered[..i].to_string(),
                    rendered[i + needle.len()..].to_string(),
                    true,
                ),
                // Fail closed: without a slot nobody receives private data.
                None => (rendered, String::new(), false),
            }
        };
        let default_json = if spliced_ok {
            format!("{prefix}{{}}{suffix}")
        } else {
            prefix.clone()
        };
        let default_final = match &vault_needle {
            Some(vn) => default_json.replace(vn, "{}"),
            None => default_json,
        };
        let overrides = split
            .overrides
            .into_iter()
            .map(|(uid, data)| {
                let json = render_event(channel, event, data, event_id);
                (uid, Frame::event(event, event_id, json))
            })
            .collect();
        Self {
            event: event.to_string(),
            event_id: event_id.map(str::to_string),
            default_frame: Frame::event(event, event_id, default_final),
            slots: if spliced_ok {
                split.slots
            } else {
                HashMap::new()
            },
            prefix,
            suffix,
            overrides,
            vault_needle,
            vault_slots: split.vault_slots,
        }
    }

    fn frame_for(&self, uid: &str) -> Frame {
        if let Some(frame) = self.overrides.get(uid) {
            return frame.clone();
        }
        let has_private_slot = self.slots.contains_key(uid);
        let has_vault_slot = self.vault_needle.is_some() && self.vault_slots.contains_key(uid);
        if !has_private_slot && !has_vault_slot {
            return self.default_frame.clone();
        }
        let mut json = if let Some(slot) = self.slots.get(uid) {
            let mut s = String::with_capacity(self.prefix.len() + slot.len() + self.suffix.len());
            s.push_str(&self.prefix);
            s.push_str(slot);
            s.push_str(&self.suffix);
            s
        } else {
            format!(
                "{}{}{}",
                self.prefix,
                if self.suffix.is_empty() { "" } else { "{}" },
                self.suffix
            )
        };
        if let Some(vn) = &self.vault_needle {
            let v_rep = self
                .vault_slots
                .get(uid)
                .map(String::as_str)
                .unwrap_or("{}");
            json = json.replace(vn, v_rep);
        }
        Frame::event(&self.event, self.event_id.as_deref(), json)
    }
}

enum BufferedPayload {
    Shared(Frame),
    Spliced(Arc<SplicedEvent>),
}

struct BufferedEvent {
    id: Arc<str>,
    payload: BufferedPayload,
}

#[derive(Default)]
struct ReplayRing {
    events: VecDeque<BufferedEvent>,
    /// Set when the channel's last local subscriber leaves; rings are kept for a
    /// reconnect window and then evicted so memory tracks live interest.
    idle_since: Option<Instant>,
}

pub enum ReplayOutcome {
    Replayed(Vec<Frame>),
    NotFound,
}

pub struct Hub {
    // (appId, channel) -> (connId -> subscriber)
    channels: DashMap<(String, String), DashMap<ConnId, HubSubscriber>>,
    // (appId, userId) -> active connIds
    pub user_conns: DashMap<(String, String), DashMap<ConnId, ()>>,
    // (appId, channel) -> bounded ring of recent events, only for channels with local interest
    replay: DashMap<(String, String), ReplayRing>,
    /// Tells each change-stream feed when this node starts caring about a channel.
    interest: [InterestTracker; 2],
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    pub fn new() -> Self {
        Self {
            channels: DashMap::new(),
            user_conns: DashMap::new(),
            replay: DashMap::new(),
            interest: Default::default(),
        }
    }

    pub fn register_conn(&self, app_id: &str, uid: &str, conn_id: ConnId) -> bool {
        let key = (app_id.to_string(), uid.to_string());
        let set = self.user_conns.entry(key).or_default();
        if set.len() >= MAX_CONNS_PER_USER {
            return false;
        }
        set.insert(conn_id, ());
        true
    }

    pub fn unregister_conn(
        &self,
        app_id: &str,
        uid: &str,
        conn_id: ConnId,
        subs: &HashSet<String>,
    ) {
        for ch in subs {
            self.unsubscribe(app_id, ch, conn_id);
        }
        let key = (app_id.to_string(), uid.to_string());
        if let Some(set) = self.user_conns.get(&key) {
            set.remove(&conn_id);
            if set.is_empty() {
                drop(set);
                self.user_conns.remove_if(&key, |_, s| s.is_empty());
            }
        }
    }

    pub fn subscribe(
        &self,
        app_id: &str,
        channel: &str,
        conn_id: ConnId,
        uid: &str,
        tx: FrameSender,
    ) {
        let key = (app_id.to_string(), channel.to_string());
        let newly_interesting = !self.has_interest(app_id, channel);
        self.channels.entry(key.clone()).or_default().insert(
            conn_id,
            HubSubscriber {
                tx,
                uid: Arc::from(uid),
            },
        );
        self.replay.entry(key).or_default().idle_since = None;
        if newly_interesting {
            for tracker in &self.interest {
                tracker.note_added();
            }
        }
    }

    pub fn interest(&self, feed: Feed) -> &InterestTracker {
        &self.interest[feed.index()]
    }

    /// Every `(appId, channel)` this node must receive events for: live
    /// subscriptions plus replay rings kept for reconnecting clients.
    pub fn interest_keys(&self) -> Vec<(String, String)> {
        let mut keys: HashSet<(String, String)> =
            self.channels.iter().map(|e| e.key().clone()).collect();
        keys.extend(self.replay.iter().map(|e| e.key().clone()));
        keys.into_iter().collect()
    }

    pub fn unsubscribe(&self, app_id: &str, channel: &str, conn_id: ConnId) {
        let key = (app_id.to_string(), channel.to_string());
        let now_empty = match self.channels.get(&key) {
            Some(subs) => {
                subs.remove(&conn_id);
                subs.is_empty()
            }
            None => false,
        };
        if now_empty {
            self.channels.remove_if(&key, |_, subs| subs.is_empty());
            if !self.channels.contains_key(&key)
                && let Some(mut ring) = self.replay.get_mut(&key)
            {
                ring.idle_since = Some(Instant::now());
            }
        }
    }

    pub fn is_subscribed(&self, app_id: &str, channel: &str, conn_id: ConnId) -> bool {
        let key = (app_id.to_string(), channel.to_string());
        self.channels
            .get(&key)
            .is_some_and(|subs| subs.contains_key(&conn_id))
    }

    /// Whether this process has any reason to render events for a channel: a local
    /// subscriber, or a replay ring kept for a recently disconnected one. Lets each
    /// node skip work for the (usually vast) majority of channels nobody on it watches.
    pub fn has_interest(&self, app_id: &str, channel: &str) -> bool {
        let key = (app_id.to_string(), channel.to_string());
        self.channels.contains_key(&key) || self.replay.contains_key(&key)
    }

    pub fn publish(
        &self,
        app_id: &str,
        channel: &str,
        event: &str,
        data: Value,
        event_id: Option<&str>,
    ) {
        let key = (app_id.to_string(), channel.to_string());
        let has_subs = self.channels.contains_key(&key);
        let has_ring = event_id.is_some() && self.replay.contains_key(&key);
        if !has_subs && !has_ring {
            return;
        }

        let frame = Frame::event(
            event,
            event_id,
            render_event(channel, event, data, event_id),
        );
        if let Some(id) = event_id {
            self.buffer(&key, id, BufferedPayload::Shared(frame.clone()));
        }
        if has_subs {
            self.deliver(&key, |_| frame.clone());
        }
    }

    /// Publishes a room event whose state holds hidden keys. The public part is
    /// serialized once; each viewer gets it with only their own private slice
    /// spliced in, and viewers with no private entry share one frame.
    pub fn publish_spliced(
        &self,
        app_id: &str,
        channel: &str,
        event: &str,
        split: HiddenSplit,
        event_id: Option<&str>,
    ) {
        let key = (app_id.to_string(), channel.to_string());
        let has_subs = self.channels.contains_key(&key);
        let has_ring = event_id.is_some() && self.replay.contains_key(&key);
        if !has_subs && !has_ring {
            return;
        }

        let spliced = Arc::new(SplicedEvent::build(channel, event, event_id, split));
        if has_subs {
            let mut per_viewer: HashMap<Arc<str>, Frame> = HashMap::new();
            self.deliver(&key, |uid| {
                per_viewer
                    .entry(uid.clone())
                    .or_insert_with(|| spliced.frame_for(uid))
                    .clone()
            });
        }
        if let Some(id) = event_id {
            self.buffer(&key, id, BufferedPayload::Spliced(spliced));
        }
    }

    fn deliver(&self, key: &(String, String), mut frame_for: impl FnMut(&Arc<str>) -> Frame) {
        let mut closed = Vec::new();
        if let Some(subs) = self.channels.get(key) {
            for entry in subs.iter() {
                let sub = entry.value();
                // Bounded backpressure: a full queue drops this frame for that one
                // client and never stalls the change-stream reader.
                if let Err(TrySendError::Closed(_)) = sub.tx.try_send(frame_for(&sub.uid)) {
                    closed.push(*entry.key());
                }
            }
        }
        for conn_id in closed {
            self.unsubscribe(&key.0, &key.1, conn_id);
        }
    }

    fn buffer(&self, key: &(String, String), id: &str, payload: BufferedPayload) {
        if let Some(mut ring) = self.replay.get_mut(key) {
            ring.events.push_back(BufferedEvent {
                id: Arc::from(id),
                payload,
            });
            while ring.events.len() > MAX_REPLAY_PER_CHANNEL {
                ring.events.pop_front();
            }
        }
    }

    pub fn replay_since(
        &self,
        app_id: &str,
        channel: &str,
        last_event_id: &str,
        viewer_uid: &str,
    ) -> ReplayOutcome {
        let key = (app_id.to_string(), channel.to_string());
        let Some(ring) = self.replay.get(&key) else {
            return ReplayOutcome::NotFound;
        };
        let Some(pos) = ring.events.iter().position(|ev| &*ev.id == last_event_id) else {
            return ReplayOutcome::NotFound;
        };

        let frames = ring
            .events
            .iter()
            .skip(pos + 1)
            .map(|ev| match &ev.payload {
                BufferedPayload::Shared(frame) => frame.clone(),
                BufferedPayload::Spliced(spliced) => spliced.frame_for(viewer_uid),
            })
            .collect();
        ReplayOutcome::Replayed(frames)
    }

    /// Drops replay rings whose channel has had no local subscriber for `idle`.
    pub fn sweep_idle_replay(&self, idle: Duration) -> usize {
        let now = Instant::now();
        let before = self.replay.len();
        self.replay.retain(|key, ring| {
            self.channels.contains_key(key)
                || ring
                    .idle_since
                    .is_none_or(|since| now.duration_since(since) < idle)
        });
        before - self.replay.len()
    }

    pub fn broadcast_control(&self, event: &str, data: Value) {
        let frame = Frame::event(
            event,
            None,
            json!({
                "op": "event",
                "channel": "system",
                "event": event,
                "data": data,
            })
            .to_string(),
        );

        for ch_entry in self.channels.iter() {
            if ch_entry.key().1.starts_with("user:") {
                for sub in ch_entry.value().iter() {
                    let _ = sub.value().tx.try_send(frame.clone());
                }
            }
        }
    }
}

fn render_event(channel: &str, event: &str, data: Value, event_id: Option<&str>) -> String {
    let mut payload = json!({
        "op": "event",
        "channel": channel,
        "event": event,
        "data": data,
    });
    if let Some(id) = event_id {
        payload["eventId"] = Value::String(id.to_string());
    }
    payload.to_string()
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::projection::split_room_wire;

    #[test]
    fn only_a_channel_s_first_subscriber_wakes_the_stream_feeds() {
        let hub = Hub::new();
        let (tx, _rx) = mpsc::channel(4);
        hub.subscribe("a", "room:X", 1, "u1", tx.clone());
        for feed in Feed::ALL {
            assert!(hub.interest(feed).take_pending().is_some());
        }
        hub.subscribe("a", "room:X", 2, "u2", tx);
        for feed in Feed::ALL {
            assert!(!hub.interest(feed).is_dirty());
        }
        assert_eq!(hub.interest_keys(), vec![("a".into(), "room:X".into())]);
    }

    fn spliced(room: Value) -> HiddenSplit {
        split_room_wire(room).unwrap_or_else(|_| panic!("expected hidden state"))
    }

    #[tokio::test]
    async fn enforces_max_conns_and_tracks_subscriptions() {
        let hub = Hub::new();
        for i in 0..MAX_CONNS_PER_USER {
            assert!(hub.register_conn("app1", "u1", i as ConnId));
        }
        assert!(!hub.register_conn("app1", "u1", 999));

        let (tx, mut rx) = mpsc::channel(4);
        hub.subscribe("app1", "room:ABCD", 0, "u1", tx);
        assert!(hub.is_subscribed("app1", "room:ABCD", 0));

        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({"v": 1}),
            Some("e1"),
        );
        let frame = rx.recv().await.expect("expected event");
        assert!(frame.json.contains("room.updated"));
        assert_eq!(frame.event_id.as_deref(), Some("e1"));

        hub.unsubscribe("app1", "room:ABCD", 0);
        assert!(!hub.is_subscribed("app1", "room:ABCD", 0));
    }

    #[test]
    fn replays_events_after_last_event_id_and_detects_gaps() {
        let hub = Hub::new();
        let (tx, _rx) = mpsc::channel(16);
        hub.subscribe("app1", "room:ABCD", 0, "u1", tx);
        for n in 1..=3 {
            hub.publish(
                "app1",
                "room:ABCD",
                "room.updated",
                json!({ "v": n }),
                Some(&format!("e{n}")),
            );
        }

        match hub.replay_since("app1", "room:ABCD", "e1", "u1") {
            ReplayOutcome::Replayed(frames) => {
                let ids: Vec<_> = frames
                    .iter()
                    .map(|f| f.event_id.as_deref().unwrap())
                    .collect();
                assert_eq!(ids, vec!["e2", "e3"]);
            }
            ReplayOutcome::NotFound => panic!("expected replay match"),
        }

        assert!(matches!(
            hub.replay_since("app1", "room:ABCD", "missing", "u1"),
            ReplayOutcome::NotFound
        ));
    }

    #[test]
    fn channels_without_local_interest_cost_nothing_and_idle_rings_are_evicted() {
        let hub = Hub::new();
        hub.publish(
            "app1",
            "board:unwatched",
            "board.score",
            json!({}),
            Some("e1"),
        );
        assert!(!hub.has_interest("app1", "board:unwatched"));

        let (tx, _rx) = mpsc::channel(4);
        hub.subscribe("app1", "room:ABCD", 7, "u1", tx);
        hub.unsubscribe("app1", "room:ABCD", 7);
        // The ring survives the reconnect window so a returning client can replay...
        hub.publish("app1", "room:ABCD", "room.updated", json!({}), Some("e1"));
        assert_eq!(hub.sweep_idle_replay(Duration::from_secs(300)), 0);
        assert!(hub.has_interest("app1", "room:ABCD"));
        // ...and is evicted once that window passes.
        assert_eq!(hub.sweep_idle_replay(Duration::ZERO), 1);
        assert!(!hub.has_interest("app1", "room:ABCD"));
    }

    #[tokio::test]
    async fn closed_subscribers_are_pruned_on_delivery() {
        let hub = Hub::new();
        let (tx, rx) = mpsc::channel(4);
        hub.subscribe("app1", "global", 1, "u1", tx);
        drop(rx);
        hub.publish("app1", "global", "chat.message", json!({}), None);
        assert!(!hub.is_subscribed("app1", "global", 1));
    }

    #[tokio::test]
    async fn hidden_events_are_rendered_per_viewer_live_and_on_replay() {
        let hub = Hub::new();
        let (alice_tx, mut alice_rx) = mpsc::channel(4);
        let (bob_tx, mut bob_rx) = mpsc::channel(4);
        let (carol_tx, mut carol_rx) = mpsc::channel(4);
        hub.subscribe("app1", "room:ABCD", 1, "alice", alice_tx);
        hub.subscribe("app1", "room:ABCD", 2, "bob", bob_tx);
        hub.subscribe("app1", "room:ABCD", 3, "carol", carol_tx);

        let room = json!({
            "writePolicy": "wasm",
            "state": {
                "turn": 1,
                "secret": { "deck": [7, 8] },
                "private": { "alice": { "hand": [1] }, "bob": { "hand": [2] } }
            }
        });
        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({ "v": 0 }),
            Some("e0"),
        );
        hub.publish_spliced(
            "app1",
            "room:ABCD",
            "room.updated",
            spliced(room),
            Some("e1"),
        );

        let _ = alice_rx.recv().await;
        let alice: Value = serde_json::from_str(&alice_rx.recv().await.unwrap().json).unwrap();
        assert_eq!(
            alice["data"]["state"]["private"],
            json!({ "alice": { "hand": [1] } })
        );
        assert_eq!(alice["data"]["state"]["turn"], 1);
        assert!(alice["data"]["state"].get("secret").is_none());

        let _ = bob_rx.recv().await;
        let bob: Value = serde_json::from_str(&bob_rx.recv().await.unwrap().json).unwrap();
        assert_eq!(
            bob["data"]["state"]["private"],
            json!({ "bob": { "hand": [2] } })
        );

        let _ = carol_rx.recv().await;
        let carol: Value = serde_json::from_str(&carol_rx.recv().await.unwrap().json).unwrap();
        assert_eq!(carol["data"]["state"]["private"], json!({}));

        match hub.replay_since("app1", "room:ABCD", "e0", "bob") {
            ReplayOutcome::Replayed(frames) => {
                assert_eq!(frames.len(), 1);
                let replayed: Value = serde_json::from_str(&frames[0].json).unwrap();
                assert_eq!(
                    replayed["data"]["state"]["private"],
                    json!({ "bob": { "hand": [2] } })
                );
                assert!(!frames[0].json.contains("deck"));
            }
            ReplayOutcome::NotFound => panic!("expected replay match"),
        }
    }

    #[tokio::test]
    #[ignore = "benchmark: cargo test --release --lib -- --ignored bench_ --nocapture"]
    async fn bench_fanout_shared_and_hidden_state() {
        const SUBS: u64 = 64;
        let hub = Hub::new();
        let mut rxs = Vec::new();
        for i in 0..SUBS {
            let (tx, rx) = mpsc::channel(4096);
            hub.subscribe("app1", "board:weekly", i, &format!("u{i}"), tx.clone());
            hub.subscribe("app1", "room:ABCD", i, &format!("u{i}"), tx);
            rxs.push(rx);
        }

        let filler: Vec<u32> = (0..2_000).collect();
        let board_doc = json!({ "board": "weekly", "entries": filler });
        let private: serde_json::Map<String, Value> = (0..SUBS)
            .map(|i| (format!("u{i}"), json!({ "hand": [i, i + 1, i + 2] })))
            .collect();
        let room_doc = json!({
            "writePolicy": "wasm",
            "hostId": "u0",
            "state": { "board": filler, "secret": { "deck": [1, 2, 3] }, "private": private }
        });

        let iters = 500;
        let started = Instant::now();
        for n in 0..iters {
            hub.publish(
                "app1",
                "board:weekly",
                "board.score",
                board_doc.clone(),
                Some(&format!("b{n}")),
            );
        }
        let shared = started.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

        let started = Instant::now();
        for n in 0..iters {
            let split = spliced(room_doc.clone());
            hub.publish_spliced(
                "app1",
                "room:ABCD",
                "room.updated",
                split,
                Some(&format!("r{n}")),
            );
        }
        let hidden = started.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
        println!(
            "BENCH fan-out to {SUBS} subs, ~9 KB frame: shared {shared:.1} µs/event, hidden-state {hidden:.1} µs/event"
        );
        drop(rxs);
    }
}
