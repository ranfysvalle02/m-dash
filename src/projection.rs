//! Hidden-information projection for room state.
//!
//! Two reserved top-level state keys are filtered before room state leaves the
//! server on any path (HTTP responses, WebSocket/SSE fan-out, and SSE replay):
//!
//! - `state.secret` — never sent to players. In WASM rooms only the referee sees
//!   it; in `host` rooms only the host (the game's authority) sees it.
//! - `state.private` — an object keyed by player `uid`. Each viewer receives only
//!   their own entry.
//!
//! Private data is keyed by `uid` rather than seat index on purpose: seat indices
//! shift when a player leaves, which would silently hand one player's hand to
//! another. Rooms whose state holds neither key skip projection entirely and
//! share one frame across all viewers.

use std::collections::HashMap;

use bson::Document;
use serde_json::{Map, Value};

use crate::db::sanitize_doc_for_wire;

pub const SECRET_KEY: &str = "secret";
pub const PRIVATE_KEY: &str = "private";

pub fn has_hidden_state(state: &Value) -> bool {
    state
        .as_object()
        .is_some_and(|o| o.contains_key(SECRET_KEY) || o.contains_key(PRIVATE_KEY))
}

/// The uid allowed to see a room's full state: the host of a `host` room.
fn full_state_viewer<'a>(write_policy: &str, host_id: &'a str) -> Option<&'a str> {
    (write_policy == "host" && !host_id.is_empty()).then_some(host_id)
}

/// Returns `state` as `viewer_uid` may see it. An empty `viewer_uid` sees no private data.
pub fn project_state(state: &Value, viewer_uid: &str) -> Value {
    let Some(obj) = state.as_object() else {
        return state.clone();
    };
    let mut out = Map::with_capacity(obj.len());
    for (key, val) in obj {
        match key.as_str() {
            SECRET_KEY => {}
            PRIVATE_KEY => {
                let mut mine = Map::new();
                if !viewer_uid.is_empty()
                    && let Some(entry) = val.as_object().and_then(|m| m.get(viewer_uid))
                {
                    mine.insert(viewer_uid.to_string(), entry.clone());
                }
                out.insert(key.clone(), Value::Object(mine));
            }
            _ => {
                out.insert(key.clone(), val.clone());
            }
        }
    }
    Value::Object(out)
}

/// Projects bare state for one viewer given the room's policy and host.
pub fn state_for_viewer(
    write_policy: &str,
    host_id: &str,
    state: &Value,
    viewer_uid: &str,
) -> Value {
    if !has_hidden_state(state) || full_state_viewer(write_policy, host_id) == Some(viewer_uid) {
        return state.clone();
    }
    project_state(state, viewer_uid)
}

/// Projects a sanitized room wire document for one viewer.
pub fn project_room_wire(room_wire: &Value, viewer_uid: &str) -> Value {
    let Some(obj) = room_wire.as_object() else {
        return room_wire.clone();
    };
    let policy = obj
        .get("writePolicy")
        .and_then(Value::as_str)
        .unwrap_or("any");
    let host = obj.get("hostId").and_then(Value::as_str).unwrap_or("");
    let mut out = Map::with_capacity(obj.len());
    for (key, val) in obj {
        if key == "state" {
            out.insert(key.clone(), state_for_viewer(policy, host, val, viewer_uid));
        } else {
            out.insert(key.clone(), val.clone());
        }
    }
    Value::Object(out)
}

/// Sanitizes a raw room document and projects it for `viewer_uid`.
pub fn room_doc_for_viewer(doc: &Document, viewer_uid: &str) -> Value {
    project_room_wire(&sanitize_doc_for_wire(doc), viewer_uid)
}

/// A room event pre-split for fan-out: one public rendering plus small per-viewer
/// slices, so N viewers cost one serialization and N short concatenations.
pub struct HiddenSplit {
    /// Room wire with `secret` removed and `state.private` replaced by `sentinel`.
    pub public: Value,
    pub sentinel: String,
    /// uid -> serialized `{"<uid>": <entry>}` to splice in place of the sentinel.
    pub slots: HashMap<String, String>,
    /// uid -> complete wire (the host of a `host` room sees everything).
    pub overrides: HashMap<String, Value>,
}

/// Splits a room wire for per-viewer fan-out. Returns the wire unchanged in `Err`
/// when nothing is hidden, so callers can publish one shared frame instead.
pub fn split_room_wire(mut wire: Value) -> Result<HiddenSplit, Value> {
    let hidden = wire.get("state").is_some_and(has_hidden_state);
    if !hidden {
        return Err(wire);
    }

    let mut overrides = HashMap::new();
    {
        let policy = wire
            .get("writePolicy")
            .and_then(Value::as_str)
            .unwrap_or("any");
        let host = wire.get("hostId").and_then(Value::as_str).unwrap_or("");
        if let Some(uid) = full_state_viewer(policy, host) {
            overrides.insert(uid.to_string(), wire.clone());
        }
    }

    let sentinel = format!("__mdash_slot_{:032x}__", rand::random::<u128>());
    let mut slots = HashMap::new();
    if let Some(state) = wire.get_mut("state").and_then(Value::as_object_mut) {
        state.remove(SECRET_KEY);
        if let Some(Value::Object(private)) = state.remove(PRIVATE_KEY) {
            for (uid, entry) in private {
                let key = serde_json::to_string(&uid).unwrap_or_default();
                let val = serde_json::to_string(&entry).unwrap_or_else(|_| "null".into());
                slots.insert(uid, format!("{{{key}:{val}}}"));
            }
        }
        state.insert(PRIVATE_KEY.into(), Value::String(sentinel.clone()));
    }

    Ok(HiddenSplit {
        public: wire,
        sentinel,
        slots,
        overrides,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn strips_secret_and_other_players_private_entries() {
        let state = json!({
            "turn": 1,
            "secret": { "deck": [5, 9, 12] },
            "private": { "alice": { "hand": [1, 2] }, "bob": { "hand": [3, 4] } }
        });
        let alice = project_state(&state, "alice");
        assert!(alice.get("secret").is_none());
        assert_eq!(alice["private"], json!({ "alice": { "hand": [1, 2] } }));
        assert_eq!(alice["turn"], 1);

        let outsider = project_state(&state, "");
        assert_eq!(outsider["private"], json!({}));
    }

    #[test]
    fn host_rooms_reveal_everything_to_the_host_only() {
        let room = json!({
            "writePolicy": "host",
            "hostId": "alice",
            "state": { "secret": { "deck": [1] }, "private": { "bob": { "hand": [2] } } }
        });
        assert_eq!(
            project_room_wire(&room, "alice")["state"]["secret"]["deck"][0],
            1
        );
        let bob = project_room_wire(&room, "bob");
        assert!(bob["state"].get("secret").is_none());
        assert_eq!(bob["state"]["private"]["bob"]["hand"][0], 2);
    }

    #[test]
    fn rooms_without_hidden_keys_skip_projection() {
        let room = json!({ "writePolicy": "wasm", "state": { "x": 2 } });
        assert!(split_room_wire(room.clone()).is_err());
        assert_eq!(project_room_wire(&room, "u"), room);
    }
}
