//! Server-blind vault operations (`room.vault` / `room.deck` / `room.seal` / `room.roll`).
//!
//! Lets browser-authored games (`writePolicy: "host"` or `"any"`) keep shuffled
//! decks, face-down hole cards, sealed player picks, and dice rolls on the
//! server in `rooms.vault`—invisible to *every* player (including the room host)—
//! while still running all game rules in ordinary front-end JavaScript.
//!
//! `rooms.vault` is stripped in `db::sanitize_doc_for_wire` so it never leaves
//! the server on any HTTP, WebSocket, SSE, or replay path. Every mutation runs
//! inside the room's per-node lane and settles across nodes via `stateVersion` CAS.

use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State},
};
use bson::{Bson, Document, doc};
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use rand::{Rng, seq::SliceRandom};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{
    auth::AuthedUser,
    config::{AppState, bson_after, bson_now},
    db::extract_member_uids,
    error::ApiError,
    projection::{PRIVATE_KEY, SECRET_KEY},
    rooms::room_state_for_viewer,
    routing,
    wasm::validate_state_value,
};

const MAX_VAULT_BYTES: usize = 64 * 1024;
const MAX_VAULT_STEPS: usize = 25;
const MAX_DECK_CARDS: usize = 520;
const MAX_SEAL_VALUE_BYTES: usize = 4 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VaultRequest {
    pub steps: Vec<VaultStep>,
    pub if_version: Option<i64>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum VaultStep {
    /// Shuffles `cards` (or a standard 52-card deck when omitted) into `vault.decks[deck]`.
    Shuffle {
        deck: String,
        cards: Option<Vec<Value>>,
    },
    /// Deals `count` cards from `vault.decks[deck]` into `state.private[uid][key]` (or `*` for every member).
    Deal {
        deck: String,
        to: String,
        #[serde(default = "default_one")]
        count: usize,
        #[serde(default = "default_cards_key")]
        key: String,
        #[serde(default)]
        append: bool,
    },
    /// Draws `count` public cards from `vault.decks[deck]` into `state.<to>`.
    Draw {
        deck: String,
        to: String,
        #[serde(default = "default_one")]
        count: usize,
        #[serde(default)]
        append: bool,
    },
    /// Draws `count` face-down cards from `vault.decks[deck]` into `vault.sealed[key]` (blind even to the host).
    DrawHidden {
        deck: String,
        key: String,
        #[serde(default = "default_one")]
        count: usize,
    },
    /// Moves a blind `vault.sealed[key]` entry into public `state.<to>`.
    Reveal {
        key: String,
        to: String,
        #[serde(default)]
        append: bool,
    },
    /// Seals a player's own secret value into `vault.sealedByUser[uid][key]` and `state.private[uid][key]`.
    Seal { key: String, value: Value },
    /// Moves all players' `vault.sealedByUser[*][key]` picks into public `state.<to>`.
    RevealSealed { key: String, to: String },
    /// Rolls `count` fair dice (`1..=sides`) and writes `{ dice, total, sides, by }` to `state.<to>`.
    Roll {
        #[serde(default = "default_six")]
        sides: u32,
        #[serde(default = "default_one")]
        count: usize,
        #[serde(default = "default_roll_to")]
        to: String,
    },
    /// Applies public key updates and/or room status atomically alongside deck/reveal steps.
    Patch {
        #[serde(default)]
        set: Map<String, Value>,
        status: Option<String>,
    },
}

fn default_one() -> usize {
    1
}
fn default_six() -> u32 {
    6
}
fn default_cards_key() -> String {
    "cards".to_string()
}
fn default_roll_to() -> String {
    "lastRoll".to_string()
}

fn standard_deck_52() -> Vec<Value> {
    const SUITS: [&str; 4] = ["S", "H", "D", "C"];
    const RANKS: [&str; 13] = [
        "A", "2", "3", "4", "5", "6", "7", "8", "9", "10", "J", "Q", "K",
    ];
    let mut cards = Vec::with_capacity(52);
    for suit in SUITS {
        for rank in RANKS {
            cards.push(Value::String(format!("{rank}{suit}")));
        }
    }
    cards
}

fn validate_key(key: &str, label: &str) -> Result<(), ApiError> {
    if key.is_empty()
        || key.len() > 32
        || key.starts_with('$')
        || !key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(ApiError::bad_request(format!(
            "{label} must be 1..32 ASCII letters, digits, '-' or '_'"
        )));
    }
    Ok(())
}

fn parse_public_path(path: &str) -> Result<Vec<&str>, ApiError> {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed.len() > 96 {
        return Err(ApiError::bad_request(
            "Target path must be 1..96 characters",
        ));
    }
    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() > 8 {
        return Err(ApiError::bad_request("Target path exceeds 8 segments"));
    }
    if matches!(parts.first().copied(), Some(SECRET_KEY | PRIVATE_KEY)) {
        return Err(ApiError::bad_request(
            "Target path cannot write directly to reserved 'secret' or 'private' namespaces",
        ));
    }
    for seg in &parts {
        if seg.is_empty() || seg.starts_with('$') || seg.contains('\0') {
            return Err(ApiError::bad_request(format!(
                "Invalid path segment: '{seg}'"
            )));
        }
    }
    Ok(parts)
}

fn ensure_object_mut(val: &mut Value) -> &mut Map<String, Value> {
    if !val.is_object() {
        *val = Value::Object(Map::new());
    }
    match val {
        Value::Object(map) => map,
        _ => unreachable!(),
    }
}

fn set_path(root: &mut Value, path: &[&str], value: Value) -> Result<(), ApiError> {
    let mut cur = ensure_object_mut(root);
    for seg in &path[..path.len() - 1] {
        let next = cur
            .entry((*seg).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !next.is_object() {
            *next = Value::Object(Map::new());
        }
        cur = match next {
            Value::Object(m) => m,
            _ => unreachable!(),
        };
    }
    cur.insert(path[path.len() - 1].to_string(), value);
    Ok(())
}

fn append_or_set_path(
    root: &mut Value,
    path: &[&str],
    items: Vec<Value>,
    append: bool,
) -> Result<(), ApiError> {
    if !append {
        return set_path(root, path, Value::Array(items));
    }
    let mut cur = ensure_object_mut(root);
    for seg in &path[..path.len() - 1] {
        let next = cur
            .entry((*seg).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !next.is_object() {
            *next = Value::Object(Map::new());
        }
        cur = match next {
            Value::Object(m) => m,
            _ => unreachable!(),
        };
    }
    let leaf = cur
        .entry(path[path.len() - 1].to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    if !leaf.is_array() {
        *leaf = Value::Array(Vec::new());
    }
    if let Some(arr) = leaf.as_array_mut() {
        arr.extend(items);
    }
    Ok(())
}

fn remove_path(root: &mut Value, path: &[&str]) {
    let Some(mut cur) = root.as_object_mut() else {
        return;
    };
    for seg in &path[..path.len() - 1] {
        let Some(next) = cur.get_mut(*seg).and_then(Value::as_object_mut) else {
            return;
        };
        cur = next;
    }
    cur.remove(path[path.len() - 1]);
}

fn pop_cards(
    vault: &mut Value,
    deck_name: &str,
    count: usize,
) -> Result<(Vec<Value>, usize), ApiError> {
    if count == 0 || count > 52 {
        return Err(ApiError::bad_request("Card count must be between 1 and 52"));
    }
    let v_map = ensure_object_mut(vault);
    let decks = v_map
        .entry("decks".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    let deck_arr = ensure_object_mut(decks)
        .get_mut(deck_name)
        .and_then(Value::as_array_mut)
        .ok_or_else(|| {
            ApiError::bad_request(format!("Deck '{deck_name}' has not been shuffled"))
        })?;
    if deck_arr.len() < count {
        return Err(ApiError::unprocessable(
            "insufficient_cards",
            format!(
                "Deck '{deck_name}' has {} card(s) left, need {count}",
                deck_arr.len()
            ),
        ));
    }
    let mut popped = Vec::with_capacity(count);
    for _ in 0..count {
        if let Some(c) = deck_arr.pop() {
            popped.push(c);
        }
    }
    Ok((popped, deck_arr.len()))
}

struct AppliedVault {
    next_state: Value,
    next_vault: Value,
    next_status: Option<String>,
    drawn: Map<String, Value>,
    rolls: Map<String, Value>,
}

fn apply_steps_in_memory(
    state_in: &Value,
    vault_in: &Value,
    caller_uid: &str,
    member_uids: &[String],
    steps: &[VaultStep],
) -> Result<AppliedVault, ApiError> {
    let mut state = if state_in.is_object() {
        state_in.clone()
    } else {
        Value::Object(Map::new())
    };
    let mut vault = if vault_in.is_object() {
        vault_in.clone()
    } else {
        Value::Object(Map::new())
    };
    let mut next_status: Option<String> = None;
    let mut drawn = Map::new();
    let mut rolls = Map::new();

    for step in steps {
        match step {
            VaultStep::Shuffle { deck, cards } => {
                validate_key(deck, "deck")?;
                let mut items = match cards {
                    Some(c) if !c.is_empty() && c.len() <= MAX_DECK_CARDS => c.clone(),
                    Some(_) => {
                        return Err(ApiError::bad_request(format!(
                            "Deck cards must contain 1..={MAX_DECK_CARDS} items"
                        )));
                    }
                    None => standard_deck_52(),
                };
                {
                    let mut rng = rand::thread_rng();
                    items.shuffle(&mut rng);
                }
                let remaining = items.len();
                let decks = ensure_object_mut(&mut vault)
                    .entry("decks".to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                ensure_object_mut(decks).insert(deck.clone(), Value::Array(items));
                set_path(&mut state, &["deckCounts", deck.as_str()], json!(remaining))?;
            }

            VaultStep::Draw {
                deck,
                to,
                count,
                append,
            } => {
                validate_key(deck, "deck")?;
                let path = parse_public_path(to)?;
                let (popped, remaining) = pop_cards(&mut vault, deck, *count)?;
                drawn.insert(to.clone(), Value::Array(popped.clone()));
                append_or_set_path(&mut state, &path, popped, *append)?;
                set_path(&mut state, &["deckCounts", deck.as_str()], json!(remaining))?;
            }

            VaultStep::Deal {
                deck,
                to,
                count,
                key,
                append,
            } => {
                validate_key(deck, "deck")?;
                validate_key(key, "key")?;
                let targets: Vec<&str> = if to == "*" {
                    member_uids.iter().map(String::as_str).collect()
                } else {
                    if !member_uids.iter().any(|u| u == to) {
                        return Err(ApiError::bad_request(format!(
                            "Player '{to}' is not a member of this room"
                        )));
                    }
                    vec![to.as_str()]
                };
                if targets.is_empty() {
                    return Err(ApiError::bad_request("No target players to deal to"));
                }
                for uid in targets {
                    let (popped, remaining) = pop_cards(&mut vault, deck, *count)?;
                    append_or_set_path(
                        &mut vault,
                        &["byUser", uid, key.as_str()],
                        popped,
                        *append,
                    )?;
                    set_path(&mut state, &["deckCounts", deck.as_str()], json!(remaining))?;
                }
            }

            VaultStep::DrawHidden { deck, key, count } => {
                validate_key(deck, "deck")?;
                validate_key(key, "key")?;
                let (popped, remaining) = pop_cards(&mut vault, deck, *count)?;
                let sealed = ensure_object_mut(&mut vault)
                    .entry("sealed".to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                ensure_object_mut(sealed).insert(key.clone(), Value::Array(popped));
                set_path(&mut state, &["hidden", key.as_str()], json!(true))?;
                set_path(&mut state, &["deckCounts", deck.as_str()], json!(remaining))?;
            }

            VaultStep::Reveal { key, to, append } => {
                validate_key(key, "key")?;
                let path = parse_public_path(to)?;
                let revealed = ensure_object_mut(&mut vault)
                    .get_mut("sealed")
                    .and_then(Value::as_object_mut)
                    .and_then(|s| s.remove(key))
                    .ok_or_else(|| {
                        ApiError::bad_request(format!("No hidden value stored under '{key}'"))
                    })?;
                let items = match revealed {
                    Value::Array(arr) => arr,
                    other => vec![other],
                };
                drawn.insert(to.clone(), Value::Array(items.clone()));
                append_or_set_path(&mut state, &path, items, *append)?;
                remove_path(&mut state, &["hidden", key.as_str()]);
            }

            VaultStep::Seal { key, value } => {
                validate_key(key, "key")?;
                let bytes = serde_json::to_vec(value).map(|v| v.len()).unwrap_or(0);
                if bytes > MAX_SEAL_VALUE_BYTES {
                    return Err(ApiError::bad_request("Sealed value exceeds 4 KB limit"));
                }
                set_path(
                    &mut vault,
                    &["byUser", caller_uid, "sealed", key.as_str()],
                    value.clone(),
                )?;
                set_path(
                    &mut state,
                    &["sealed", key.as_str(), caller_uid],
                    json!(true),
                )?;
            }

            VaultStep::RevealSealed { key, to } => {
                validate_key(key, "key")?;
                let path = parse_public_path(to)?;
                let mut revealed = Map::new();
                if let Some(by_user) = ensure_object_mut(&mut vault)
                    .get_mut("byUser")
                    .and_then(Value::as_object_mut)
                {
                    for (uid, slot) in by_user.iter_mut() {
                        if let Some(sealed_map) = slot
                            .as_object_mut()
                            .and_then(|s| s.get_mut("sealed"))
                            .and_then(Value::as_object_mut)
                            && let Some(val) = sealed_map.remove(key)
                        {
                            revealed.insert(uid.clone(), val);
                        }
                    }
                }
                set_path(&mut state, &path, Value::Object(revealed))?;
                remove_path(&mut state, &["sealed", key.as_str()]);
            }

            VaultStep::Roll { sides, count, to } => {
                if !(2..=10_000).contains(sides) {
                    return Err(ApiError::bad_request("Dice sides must be 2..=10000"));
                }
                if !(1..=50).contains(count) {
                    return Err(ApiError::bad_request("Dice count must be 1..=50"));
                }
                let path = parse_public_path(to)?;
                let mut dice = Vec::with_capacity(*count);
                let mut total: u64 = 0;
                {
                    let mut rng = rand::thread_rng();
                    for _ in 0..*count {
                        let d = rng.gen_range(1..=*sides);
                        total += u64::from(d);
                        dice.push(json!(d));
                    }
                }
                let roll_val = json!({
                    "dice": dice,
                    "total": total,
                    "sides": sides,
                    "by": caller_uid,
                });
                rolls.insert(to.clone(), roll_val.clone());
                set_path(&mut state, &path, roll_val)?;
            }

            VaultStep::Patch { set, status } => {
                for (k, v) in set {
                    let path = parse_public_path(k)?;
                    set_path(&mut state, &path, v.clone())?;
                }
                if let Some(st) = status {
                    if !matches!(st.as_str(), "open" | "playing" | "closed") {
                        return Err(ApiError::bad_request(
                            "status must be 'open', 'playing', or 'closed'",
                        ));
                    }
                    next_status = Some(st.clone());
                }
            }
        }
    }

    validate_state_value(&state).map_err(ApiError::bad_request)?;
    let vault_bytes = serde_json::to_vec(&vault).map(|v| v.len()).unwrap_or(0);
    if vault_bytes > MAX_VAULT_BYTES {
        return Err(ApiError::bad_request("Room vault exceeds 64 KB limit"));
    }

    Ok(AppliedVault {
        next_state: state,
        next_vault: vault,
        next_status,
        drawn,
        rolls,
    })
}

pub async fn post_room_vault(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<VaultRequest>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    if req.steps.is_empty() || req.steps.len() > MAX_VAULT_STEPS {
        return Err(ApiError::bad_request(format!(
            "steps must contain 1..={MAX_VAULT_STEPS} operations"
        )));
    }

    let rl_key = format!("vault:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 40.0, 6.0) {
        state
            .metrics
            .rate_limited
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(ApiError::too_many("Vault rate limit exceeded"));
    }

    let seal_only = req
        .steps
        .iter()
        .all(|s| matches!(s, VaultStep::Seal { .. }));

    let _lane = state.room_lanes.acquire(&player.app_id, &code).await?;
    let rooms: Collection<Document> = state.db.collection("rooms");
    let max_attempts = if req.if_version.is_some() { 1 } else { 3 };

    for attempt in 0..max_attempts {
        let room = rooms
            .find_one(doc! { "_id": routing::room_id(&player.app_id, &code) })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .ok_or_else(|| ApiError::not_found("Room not found"))?;

        let member_uids: Vec<String> = extract_member_uids(&room).into_iter().collect();
        if !member_uids.iter().any(|u| u == &player.uid) {
            return Err(ApiError::forbidden("Not a member of this room"));
        }

        let status = room.get_str("status").unwrap_or("open");
        if status == "closed" {
            return Err(ApiError::conflict(
                "room_closed",
                "Room is closed",
                json!({}),
            ));
        }

        let write_policy = room.get_str("writePolicy").unwrap_or("any");
        if write_policy == "wasm" {
            return Err(ApiError::forbidden(
                "Room is governed by a WASM referee; use /action instead",
            ));
        }
        if write_policy == "rules" {
            return Err(ApiError::forbidden(
                "Room is governed by rules that run in MongoDB; shuffle and roll inside the rules ($shuffle, $roll) and send moves with room.act",
            ));
        }
        let host_id = room.get_str("hostId").unwrap_or("");
        if !seal_only && write_policy == "host" && host_id != player.uid {
            return Err(ApiError::forbidden(
                "Only the room host can run deck, roll, or reveal operations",
            ));
        }

        let current_version = room.get_i64("stateVersion").unwrap_or(1);
        if let Some(expected) = req.if_version
            && expected != current_version
        {
            return Err(ApiError::conflict(
                "version_conflict",
                "Room state changed concurrently",
                json!({
                    "stateVersion": current_version,
                    "state": room_state_for_viewer(&room, &player.uid),
                }),
            ));
        }

        let current_state = bson::from_bson::<Value>(
            room.get("state")
                .cloned()
                .unwrap_or(Bson::Document(doc! {})),
        )
        .unwrap_or_else(|_| json!({}));
        let current_vault = bson::from_bson::<Value>(
            room.get("vault")
                .cloned()
                .unwrap_or(Bson::Document(doc! {})),
        )
        .unwrap_or_else(|_| json!({}));

        // Preserve original member join order for deterministic dealing.
        let ordered_members: Vec<String> = room
            .get_array("members")
            .ok()
            .map(|arr| {
                arr.iter()
                    .filter_map(|m| m.as_document()?.get_str("userId").ok().map(str::to_string))
                    .collect()
            })
            .unwrap_or(member_uids);

        let applied = apply_steps_in_memory(
            &current_state,
            &current_vault,
            &player.uid,
            &ordered_members,
            &req.steps,
        )?;

        let final_status = applied
            .next_status
            .clone()
            .unwrap_or_else(|| status.to_string());
        let now = bson_now();
        let exp = if final_status == "closed" {
            bson_after(Duration::from_secs(60))
        } else {
            bson_after(state.cfg.room_ttl)
        };

        let mut set_doc = doc! {
            "state": bson::to_bson(&applied.next_state).map_err(|e| ApiError::internal(e.to_string()))?,
            "vault": bson::to_bson(&applied.next_vault).map_err(|e| ApiError::internal(e.to_string()))?,
            "lastUpdatedBy": &player.uid,
            "updatedAt": now,
            "expiresAt": exp,
        };
        if let Some(st) = &applied.next_status {
            set_doc.insert("status", st);
        }

        let updated = rooms
            .find_one_and_update(
                doc! {
                    "_id": routing::room_id(&player.app_id, &code),
                    "status": { "$ne": "closed" },
                    "members.userId": &player.uid,
                    "stateVersion": current_version,
                },
                doc! {
                    "$set": set_doc,
                    "$inc": { "stateVersion": 1_i64 },
                },
            )
            .with_options(
                FindOneAndUpdateOptions::builder()
                    .return_document(ReturnDocument::After)
                    .build(),
            )
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;

        match updated {
            Some(doc) => {
                let my_vault = crate::projection::extract_my_vault(&doc, &player.uid)
                    .unwrap_or_else(|| json!({}));
                let mut resp = json!({
                    "state": room_state_for_viewer(&doc, &player.uid),
                    "myVault": my_vault,
                    "stateVersion": doc.get_i64("stateVersion").unwrap_or(current_version + 1),
                    "status": doc.get_str("status").unwrap_or(&final_status),
                });
                if !applied.drawn.is_empty() {
                    resp["drawn"] = Value::Object(applied.drawn);
                }
                if !applied.rolls.is_empty() {
                    resp["rolls"] = Value::Object(applied.rolls);
                }
                return Ok(Json(resp));
            }
            None if attempt + 1 == max_attempts => {
                let latest = rooms
                    .find_one(doc! { "_id": routing::room_id(&player.app_id, &code) })
                    .await
                    .map_err(|e| ApiError::internal(e.to_string()))?;
                let (ver, st) = latest
                    .as_ref()
                    .map(|d| {
                        (
                            d.get_i64("stateVersion").unwrap_or(0),
                            room_state_for_viewer(d, &player.uid),
                        )
                    })
                    .unwrap_or((0, json!({})));
                return Err(ApiError::conflict(
                    "version_conflict",
                    "Room state changed concurrently",
                    json!({ "stateVersion": ver, "state": st }),
                ));
            }
            None => continue,
        }
    }

    unreachable!("vault loop always returns on final attempt")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::sanitize_doc_for_wire;

    #[test]
    fn shuffle_draw_hidden_and_reveal_keep_vault_blind() {
        let state = json!({});
        let vault = json!({});
        let members = vec!["host".to_string(), "guest".to_string()];

        let dealt = apply_steps_in_memory(
            &state,
            &vault,
            "host",
            &members,
            &[
                VaultStep::Shuffle {
                    deck: "shoe".into(),
                    cards: None,
                },
                VaultStep::Deal {
                    deck: "shoe".into(),
                    to: "guest".into(),
                    count: 2,
                    key: "cards".into(),
                    append: false,
                },
                VaultStep::Draw {
                    deck: "shoe".into(),
                    to: "dealer.cards".into(),
                    count: 1,
                    append: true,
                },
                VaultStep::DrawHidden {
                    deck: "shoe".into(),
                    key: "dealerHole".into(),
                    count: 1,
                },
            ],
        )
        .unwrap();

        assert_eq!(dealt.next_state["deckCounts"]["shoe"], 48);
        assert_eq!(dealt.next_state["hidden"]["dealerHole"], true);
        assert_eq!(
            dealt.next_state["dealer"]["cards"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            dealt.next_vault["byUser"]["guest"]["cards"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        // Even the wire-sanitized document strips `vault` completely.
        let doc = doc! {
            "code": "ABCD",
            "writePolicy": "host",
            "hostId": "host",
            "state": bson::to_bson(&dealt.next_state).unwrap(),
            "vault": bson::to_bson(&dealt.next_vault).unwrap(),
        };
        let wire = sanitize_doc_for_wire(&doc);
        assert!(wire.get("vault").is_none());
        // Host sees only empty myVault; guest sees their own dealt cards in myVault.
        let host_view = crate::projection::room_doc_for_viewer(&doc, "host");
        assert!(host_view.get("myVault").is_none());
        let guest_view = crate::projection::room_doc_for_viewer(&doc, "guest");
        assert_eq!(guest_view["myVault"]["cards"].as_array().unwrap().len(), 2);

        // Reveal moves the hole card into dealer.cards and clears hidden flag.
        let revealed = apply_steps_in_memory(
            &dealt.next_state,
            &dealt.next_vault,
            "host",
            &members,
            &[VaultStep::Reveal {
                key: "dealerHole".into(),
                to: "dealer.cards".into(),
                append: true,
            }],
        )
        .unwrap();
        assert_eq!(
            revealed.next_state["dealer"]["cards"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert!(revealed.next_state["hidden"].get("dealerHole").is_none());
    }

    #[test]
    fn seal_and_reveal_sealed_hide_picks_until_revealed() {
        let members = vec!["alice".to_string(), "bob".to_string()];
        let s1 = apply_steps_in_memory(
            &json!({}),
            &json!({}),
            "alice",
            &members,
            &[VaultStep::Seal {
                key: "throw".into(),
                value: json!("rock"),
            }],
        )
        .unwrap();
        assert_eq!(s1.next_vault["byUser"]["alice"]["sealed"]["throw"], "rock");
        assert_eq!(s1.next_state["sealed"]["throw"]["alice"], true);

        let s2 = apply_steps_in_memory(
            &s1.next_state,
            &s1.next_vault,
            "bob",
            &members,
            &[VaultStep::Seal {
                key: "throw".into(),
                value: json!("paper"),
            }],
        )
        .unwrap();
        assert_eq!(s2.next_vault["byUser"]["bob"]["sealed"]["throw"], "paper");

        let revealed = apply_steps_in_memory(
            &s2.next_state,
            &s2.next_vault,
            "alice",
            &members,
            &[VaultStep::RevealSealed {
                key: "throw".into(),
                to: "revealed.throw".into(),
            }],
        )
        .unwrap();
        assert_eq!(
            revealed.next_state["revealed"]["throw"],
            json!({ "alice": "rock", "bob": "paper" })
        );
        assert!(revealed.next_state["sealed"].get("throw").is_none());
    }

    #[test]
    fn roll_produces_valid_dice_totals() {
        let members = vec!["alice".to_string()];
        let rolled = apply_steps_in_memory(
            &json!({}),
            &json!({}),
            "alice",
            &members,
            &[VaultStep::Roll {
                sides: 6,
                count: 2,
                to: "lastRoll".into(),
            }],
        )
        .unwrap();
        let dice = rolled.next_state["lastRoll"]["dice"].as_array().unwrap();
        assert_eq!(dice.len(), 2);
        let sum: i64 = dice.iter().map(|d| d.as_i64().unwrap()).sum();
        assert_eq!(rolled.next_state["lastRoll"]["total"], sum);
    }

    #[test]
    fn cannot_write_directly_to_reserved_namespaces() {
        let members = vec!["alice".to_string()];
        let mut set = Map::new();
        set.insert("secret.cheat".into(), json!(1));
        let err = apply_steps_in_memory(
            &json!({}),
            &json!({}),
            "alice",
            &members,
            &[VaultStep::Patch { set, status: None }],
        );
        assert!(err.is_err());
    }
}
