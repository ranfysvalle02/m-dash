use std::collections::{HashSet, VecDeque};

use dashmap::DashMap;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::config::MAX_CONNS_PER_USER;

pub type ConnId = u64;

const MAX_REPLAY_PER_CHANNEL: usize = 128;

#[derive(Clone, Debug)]
struct HubSubscriber {
    tx: mpsc::Sender<String>,
}

#[derive(Clone, Debug)]
struct BufferedEvent {
    id: String,
    payload: String,
}

pub enum ReplayOutcome {
    Replayed(Vec<(String, String)>),
    NotFound,
}

pub struct Hub {
    // (appId, channel) -> (connId -> sender)
    channels: DashMap<(String, String), DashMap<ConnId, HubSubscriber>>,
    // (appId, userId) -> active connIds
    pub user_conns: DashMap<(String, String), DashMap<ConnId, ()>>,
    // (appId, channel) -> bounded ring buffer of recent events with eventId
    replay: DashMap<(String, String), VecDeque<BufferedEvent>>,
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
                self.user_conns.remove(&key);
            }
        }
    }

    pub fn subscribe(
        &self,
        app_id: &str,
        channel: &str,
        conn_id: ConnId,
        tx: mpsc::Sender<String>,
    ) {
        self.channels
            .entry((app_id.to_string(), channel.to_string()))
            .or_default()
            .insert(conn_id, HubSubscriber { tx });
    }

    pub fn unsubscribe(&self, app_id: &str, channel: &str, conn_id: ConnId) {
        let key = (app_id.to_string(), channel.to_string());
        if let Some(subs) = self.channels.get(&key) {
            subs.remove(&conn_id);
            if subs.is_empty() {
                drop(subs);
                self.channels.remove(&key);
            }
        }
    }

    pub fn is_subscribed(&self, app_id: &str, channel: &str, conn_id: ConnId) -> bool {
        let key = (app_id.to_string(), channel.to_string());
        self.channels
            .get(&key)
            .is_some_and(|subs| subs.contains_key(&conn_id))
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
        let subs = self.channels.get(&key);
        if subs.is_none() && event_id.is_none() {
            return;
        }

        let mut payload = json!({
            "op": "event",
            "channel": channel,
            "event": event,
            "data": data,
        });
        if let Some(id) = event_id {
            payload["eventId"] = Value::String(id.to_string());
        }
        let serialized = payload.to_string();

        if let Some(id) = event_id {
            let mut ring = self.replay.entry(key.clone()).or_default();
            ring.push_back(BufferedEvent {
                id: id.to_string(),
                payload: serialized.clone(),
            });
            while ring.len() > MAX_REPLAY_PER_CHANNEL {
                ring.pop_front();
            }
        }

        if let Some(subs) = subs {
            for entry in subs.iter() {
                // Bounded backpressure: never stall the change-stream reader
                let _ = entry.value().tx.try_send(serialized.clone());
            }
        }
    }

    pub fn replay_since(&self, app_id: &str, channel: &str, last_event_id: &str) -> ReplayOutcome {
        let key = (app_id.to_string(), channel.to_string());
        let Some(ring) = self.replay.get(&key) else {
            return ReplayOutcome::NotFound;
        };

        let Some(pos) = ring.iter().position(|ev| ev.id == last_event_id) else {
            return ReplayOutcome::NotFound;
        };

        let events = ring
            .iter()
            .skip(pos + 1)
            .map(|ev| (ev.id.clone(), ev.payload.clone()))
            .collect();
        ReplayOutcome::Replayed(events)
    }

    pub fn broadcast_control(&self, event: &str, data: Value) {
        let serialized = json!({
            "op": "event",
            "channel": "system",
            "event": event,
            "data": data,
        })
        .to_string();

        for ch_entry in self.channels.iter() {
            if ch_entry.key().1.starts_with("user:") {
                for sub in ch_entry.value().iter() {
                    let _ = sub.value().tx.try_send(serialized.clone());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enforces_max_conns_and_tracks_subscriptions() {
        let hub = Hub::new();
        for i in 0..MAX_CONNS_PER_USER {
            assert!(hub.register_conn("app1", "u1", i as ConnId));
        }
        assert!(!hub.register_conn("app1", "u1", 999));

        let (tx, mut rx) = mpsc::channel(4);
        hub.subscribe("app1", "room:ABCD", 0, tx);
        assert!(hub.is_subscribed("app1", "room:ABCD", 0));

        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({"v": 1}),
            Some("e1"),
        );
        let frame = rx.recv().await.expect("expected event");
        assert!(frame.contains("room.updated"));

        hub.unsubscribe("app1", "room:ABCD", 0);
        assert!(!hub.is_subscribed("app1", "room:ABCD", 0));
    }

    #[test]
    fn replays_events_after_last_event_id_and_detects_gaps() {
        let hub = Hub::new();
        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({"v": 1}),
            Some("e1"),
        );
        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({"v": 2}),
            Some("e2"),
        );
        hub.publish(
            "app1",
            "room:ABCD",
            "room.updated",
            json!({"v": 3}),
            Some("e3"),
        );

        match hub.replay_since("app1", "room:ABCD", "e1") {
            ReplayOutcome::Replayed(evs) => {
                assert_eq!(evs.len(), 2);
                assert_eq!(evs[0].0, "e2");
                assert_eq!(evs[1].0, "e3");
            }
            ReplayOutcome::NotFound => panic!("expected replay match"),
        }

        assert!(matches!(
            hub.replay_since("app1", "room:ABCD", "missing"),
            ReplayOutcome::NotFound
        ));
    }
}
