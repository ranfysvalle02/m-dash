//! Player profiles: one card per player per game, shown on every live surface.
//!
//! Identity stays in m-stash: a player's `username` is their m-stash handle and
//! never changes here. Presentation lives in m-dash: a display name, a
//! generated avatar (see `avatars.rs`), and a short bio, scoped to one game.
//!
//! A card is created the first time m-dash sees a verified player, seeded from
//! their m-stash display name and a default avatar, so every player always has
//! one. Cards are channel-addressed like the other fan-out documents
//! (`{appId}:u:{uid}`). When a player changes theirs:
//!
//! 1. The card is written once (`PATCH /v1/profiles/me`).
//! 2. The new name and avatar are copied onto the player's open rooms, presence
//!    lease, and leaderboard rows. Each of those writes is an ordinary change
//!    event, so everyone already watching that room, lobby, or board sees the
//!    new look through the subscriptions they already have.
//! 3. Every node's activity feed watches `profiles` (it is low volume), so each
//!    node refreshes its cached card and publishes `profile.updated` on the
//!    app's `profiles` channel to local subscribers.
//!
//! Chat history is a record of what was said, so old messages keep the name and
//! avatar they were sent with.

use std::{future::IntoFuture, sync::atomic::Ordering, time::Duration};

use axum::{
    Json,
    extract::{Query, State},
};
use bson::{Document, doc};
use futures_util::StreamExt;
use moka::sync::Cache;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::warn;

use crate::{
    auth::{AuthedUser, Identity, PlayerProfile, VerifiedPlayer},
    avatars,
    config::{AppState, bson_now},
    db::sanitize_doc_for_wire,
    error::ApiError,
    routing,
};

pub const MAX_DISPLAY_NAME_CHARS: usize = 24;
pub const MAX_BIO_CHARS: usize = 140;
const MAX_LOOKUP: usize = 50;
const CARD_TTL: Duration = Duration::from_secs(600);

/// Names a player may not pick, because they read as the platform or its staff.
/// Compared after lowercasing and dropping everything but letters and digits.
const RESERVED_NAMES: &[&str] = &[
    "admin",
    "administrator",
    "moderator",
    "mod",
    "system",
    "server",
    "staff",
    "support",
    "official",
    "mdash",
    "mstash",
    "referee",
];

/// This node's cache of recently used cards. Entries are refreshed from the
/// change stream when any node writes a card, so a TTL only bounds memory.
pub struct ProfileCards {
    cache: Cache<(String, String), PlayerProfile>,
}

impl Default for ProfileCards {
    fn default() -> Self {
        Self {
            cache: Cache::builder()
                .max_capacity(100_000)
                .time_to_live(CARD_TTL)
                .build(),
        }
    }
}

impl ProfileCards {
    fn get(&self, app_id: &str, uid: &str) -> Option<PlayerProfile> {
        self.cache.get(&(app_id.to_string(), uid.to_string()))
    }

    fn put(&self, app_id: &str, uid: &str, profile: PlayerProfile) {
        self.cache
            .insert((app_id.to_string(), uid.to_string()), profile);
    }

    /// Applies a card written on any node. Cards this node has never used are
    /// not cached, so one node's cache tracks its own players only.
    pub fn refresh(&self, card: &Document) {
        let (Ok(app_id), Ok(uid)) = (card.get_str("appId"), card.get_str("userId")) else {
            return;
        };
        let key = (app_id.to_string(), uid.to_string());
        if self.cache.contains_key(&key) {
            self.cache.insert(key, profile_from_card(card, uid));
        }
    }
}

fn cards(state: &AppState) -> Collection<Document> {
    state.db.collection(routing::PROFILES)
}

fn profile_from_card(card: &Document, uid: &str) -> PlayerProfile {
    let username = card.get_str("username").unwrap_or("player").to_string();
    PlayerProfile {
        display_name: card
            .get_str("displayName")
            .map(str::to_string)
            .unwrap_or_else(|_| username.clone()),
        avatar: card
            .get_str("avatar")
            .ok()
            .filter(|a| avatars::is_valid(a))
            .map_or_else(|| avatars::default_for(uid), str::to_string),
        username,
    }
}

/// Removes characters that hide, reorder, or fake text (controls, bidi
/// overrides, zero-width and blank fillers) and collapses whitespace.
fn clean_text(raw: &str) -> String {
    let hidden = |c: char| {
        c.is_control()
            || matches!(c,
                '\u{00AD}' | '\u{034F}' | '\u{061C}' | '\u{115F}' | '\u{1160}' | '\u{17B4}'
                | '\u{17B5}' | '\u{180E}' | '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{2064}' | '\u{2066}'..='\u{2069}' | '\u{3164}' | '\u{FEFF}'
                | '\u{FFA0}')
    };
    let visible: String = raw.chars().filter(|c| !hidden(*c)).collect();
    visible.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn clean_display_name(raw: &str) -> Result<String, ApiError> {
    let name = clean_text(raw);
    if !name.chars().any(char::is_alphanumeric) {
        return Err(ApiError::bad_request(
            "displayName needs at least one letter or digit",
        ));
    }
    if name.chars().count() > MAX_DISPLAY_NAME_CHARS {
        return Err(ApiError::bad_request(format!(
            "displayName is limited to {MAX_DISPLAY_NAME_CHARS} characters"
        )));
    }
    let folded: String = name
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    if RESERVED_NAMES.contains(&folded.as_str()) {
        return Err(ApiError::bad_request(
            "That displayName is reserved; pick another",
        ));
    }
    Ok(name)
}

/// `None` means "no bio".
fn clean_bio(raw: &str) -> Result<Option<String>, ApiError> {
    let bio = clean_text(raw);
    if bio.chars().count() > MAX_BIO_CHARS {
        return Err(ApiError::bad_request(format!(
            "bio is limited to {MAX_BIO_CHARS} characters"
        )));
    }
    Ok((!bio.is_empty()).then_some(bio))
}

/// The name a new card starts with: the m-stash display name when it is a
/// usable display name, else the username.
fn seed_name(identity: &Identity) -> String {
    let name = clean_text(&identity.display_name);
    let usable =
        name.chars().any(char::is_alphanumeric) && name.chars().count() <= MAX_DISPLAY_NAME_CHARS;
    if usable {
        name
    } else {
        identity.username.clone()
    }
}

/// The profile to stamp on whatever this player does next. Never fails: if the
/// database is unreachable, the player still plays under their m-stash name.
pub async fn resolve(
    state: &AppState,
    player: &VerifiedPlayer,
    identity: &Identity,
) -> PlayerProfile {
    let fallback = || PlayerProfile {
        username: identity.username.clone(),
        display_name: seed_name(identity),
        avatar: avatars::default_for(&player.uid),
    };
    // Server roles (score workers, owners) act on behalf of players; they get no card.
    if player.is_privileged() {
        return fallback();
    }
    if let Some(profile) = state.profile_cards.get(&player.app_id, &player.uid) {
        return profile;
    }
    match load_or_seed(state, player, identity).await {
        Ok(Some(card)) => {
            let profile = profile_from_card(&card, &player.uid);
            state
                .profile_cards
                .put(&player.app_id, &player.uid, profile.clone());
            profile
        }
        Ok(None) => fallback(),
        Err(e) => {
            warn!(app = %player.app_id, "profile lookup failed: {e}");
            fallback()
        }
    }
}

async fn load_or_seed(
    state: &AppState,
    player: &VerifiedPlayer,
    identity: &Identity,
) -> mongodb::error::Result<Option<Document>> {
    let id = routing::profile_id(&player.app_id, &player.uid);
    if let Some(card) = cards(state).find_one(doc! { "_id": &id }).await? {
        return Ok(Some(card));
    }
    // A stand-in identity (m-stash unreachable) must not become a permanent card.
    if !identity.verified {
        return Ok(None);
    }
    let now = bson_now();
    cards(state)
        .find_one_and_update(
            doc! { "_id": &id },
            doc! { "$setOnInsert": {
                "appId": &player.app_id,
                "userId": &player.uid,
                "username": &identity.username,
                "displayName": seed_name(identity),
                "avatar": avatars::default_for(&player.uid),
                "createdAt": now,
                "updatedAt": now,
            } },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .upsert(true)
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
}

/// Another player's profile, for writes made on their behalf (server-written
/// scores). Uses the cache, then the database; never creates a card.
pub async fn lookup(state: &AppState, app_id: &str, uid: &str) -> Option<PlayerProfile> {
    if let Some(profile) = state.profile_cards.get(app_id, uid) {
        return Some(profile);
    }
    let card = cards(state)
        .find_one(doc! { "_id": routing::profile_id(app_id, uid) })
        .await
        .ok()??;
    Some(profile_from_card(&card, uid))
}

/// XP per level grows with the square: level 2 at 50 XP, 3 at 200, 4 at 450.
pub const XP_PER_LEVEL: i64 = 50;

pub fn level_for(xp: i64) -> i64 {
    ((xp.max(0) as f64 / XP_PER_LEVEL as f64).sqrt().floor() as i64) + 1
}

/// A player's card as players see it, or `None` if the game has never seen them.
pub async fn card(
    state: &AppState,
    app_id: &str,
    uid: &str,
) -> mongodb::error::Result<Option<Value>> {
    Ok(cards(state)
        .find_one(doc! { "_id": routing::profile_id(app_id, uid) })
        .await?
        .map(|c| sanitize_doc_for_wire(&c)))
}

/// Adds XP to a card in one update; MongoDB recomputes the level from the new
/// total in the same write. Returns `(xp, level, level before)`, or `None` when
/// the player has no card in this game. Only server functions call this.
pub async fn add_xp(
    state: &AppState,
    app_id: &str,
    uid: &str,
    amount: i64,
    session: Option<&mut mongodb::ClientSession>,
) -> mongodb::error::Result<Option<(i64, i64, i64)>> {
    let total = doc! { "$add": [{ "$ifNull": ["$xp", 0_i64] }, amount] };
    let coll = cards(state);
    let write = coll
        .find_one_and_update(
            doc! { "_id": routing::profile_id(app_id, uid) },
            vec![
                doc! { "$set": { "xp": { "$toLong": total }, "updatedAt": bson_now() } },
                doc! { "$set": { "level": { "$toLong": { "$add": [
                    { "$floor": { "$sqrt": { "$divide": ["$xp", XP_PER_LEVEL] } } },
                    1_i64,
                ] } } } },
            ],
        )
        .return_document(ReturnDocument::After);
    let updated = match session {
        Some(s) => write.session(s).await?,
        None => write.await?,
    };
    Ok(updated.map(|c| {
        let xp = c.get_i64("xp").unwrap_or(amount);
        (
            xp,
            c.get_i64("level").unwrap_or_else(|_| level_for(xp)),
            level_for(xp - amount),
        )
    }))
}

fn no_profile_for_server_roles(player: &VerifiedPlayer) -> Result<(), ApiError> {
    if player.is_privileged() {
        return Err(ApiError::forbidden(
            "Server and owner roles have no player profile",
        ));
    }
    Ok(())
}

/// `GET /v1/profiles/me`
pub async fn get_my_profile(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
) -> Result<Json<Value>, ApiError> {
    no_profile_for_server_roles(&player)?;
    let card = cards(&state)
        .find_one(doc! { "_id": routing::profile_id(&player.app_id, &player.uid) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let wire = match card {
        Some(card) => sanitize_doc_for_wire(&card),
        // Not stored yet (m-stash was briefly unreachable): show what others see.
        None => json!({
            "appId": player.app_id,
            "userId": player.uid,
            "username": profile.username,
            "displayName": profile.display_name,
            "avatar": profile.avatar,
        }),
    };
    Ok(Json(json!({ "profile": wire })))
}

/// Validated `$set` / `$unset` for a profile patch. `null` resets a field:
/// `displayName` to the username, `avatar` to the player's default, `bio` to none.
fn parse_patch(
    body: &Value,
    player: &VerifiedPlayer,
    username: &str,
) -> Result<(Document, Document), ApiError> {
    let fields = body
        .as_object()
        .ok_or_else(|| ApiError::bad_request("Body must be a JSON object"))?;
    let (mut set, mut unset) = (Document::new(), Document::new());
    for (key, value) in fields {
        match (key.as_str(), value) {
            ("displayName", Value::Null) => {
                set.insert("displayName", username);
            }
            ("displayName", Value::String(raw)) => {
                set.insert("displayName", clean_display_name(raw)?);
            }
            ("avatar", Value::Null) => {
                set.insert("avatar", avatars::default_for(&player.uid));
            }
            ("avatar", Value::String(id)) if avatars::is_valid(id) => {
                set.insert("avatar", id.as_str());
            }
            ("avatar", _) => {
                return Err(ApiError::bad_request(
                    "avatar must be a code like \"pixels:3f9a1c2b\" (see GET /v1/avatars), or null for the default",
                ));
            }
            ("bio", Value::Null) => {
                unset.insert("bio", "");
            }
            ("bio", Value::String(raw)) => match clean_bio(raw)? {
                Some(bio) => {
                    set.insert("bio", bio);
                }
                None => {
                    unset.insert("bio", "");
                }
            },
            ("displayName" | "bio", _) => {
                return Err(ApiError::bad_request(format!(
                    "{key} must be a string or null"
                )));
            }
            _ => {
                return Err(ApiError::bad_request(format!(
                    "Unknown profile field '{key}' (allowed: displayName, avatar, bio)"
                )));
            }
        }
    }
    Ok((set, unset))
}

/// `PATCH /v1/profiles/me`: change any of `displayName`, `avatar`, `bio`.
pub async fn patch_my_profile(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    no_profile_for_server_roles(&player)?;
    let (mut set, unset) = parse_patch(&body, &player, &profile.username)?;

    let rl_key = format!("profile:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 6.0, 0.1) {
        state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
        return Err(ApiError::too_many(
            "Profile update limit reached (6 per minute)",
        ));
    }

    let now = bson_now();
    set.insert("updatedAt", now);
    let mut on_insert = doc! {
        "appId": &player.app_id,
        "userId": &player.uid,
        "username": &profile.username,
        "createdAt": now,
    };
    for (field, current) in [
        ("displayName", &profile.display_name),
        ("avatar", &profile.avatar),
    ] {
        if !set.contains_key(field) {
            on_insert.insert(field, current.as_str());
        }
    }
    let mut update = doc! { "$set": set, "$setOnInsert": on_insert };
    if !unset.is_empty() {
        update.insert("$unset", unset);
    }

    let card = cards(&state)
        .find_one_and_update(
            doc! { "_id": routing::profile_id(&player.app_id, &player.uid) },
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
        .ok_or_else(|| ApiError::internal("Profile update failed"))?;

    let updated = profile_from_card(&card, &player.uid);
    state
        .profile_cards
        .put(&player.app_id, &player.uid, updated.clone());
    if updated.display_name != profile.display_name || updated.avatar != profile.avatar {
        propagate(&state, &player, &updated).await;
    }
    Ok(Json(json!({ "profile": sanitize_doc_for_wire(&card) })))
}

/// Copies a new name and avatar onto the documents that show them. Each write
/// fans out through the change stream like any other change to that document.
/// Best effort: the card is the source of truth, and new rooms, scores, and
/// presence leases pick it up anyway.
async fn propagate(state: &AppState, player: &VerifiedPlayer, profile: &PlayerProfile) {
    let lit = |v: &str| doc! { "$literal": v };
    let (rooms_coll, presence_coll, scores_coll): (
        Collection<Document>,
        Collection<Document>,
        Collection<Document>,
    ) = (
        state.db.collection(routing::ROOMS),
        state.db.collection(routing::PRESENCE),
        state.db.collection(routing::SCORES),
    );
    let rooms = rooms_coll
        .update_many(
            doc! {
                "appId": &player.app_id,
                "status": { "$ne": "closed" },
                "members.userId": &player.uid,
            },
            doc! { "$set": {
                "members.$[m].displayName": &profile.display_name,
                "members.$[m].avatar": &profile.avatar,
            } },
        )
        .array_filters(vec![doc! { "m.userId": &player.uid }])
        .into_future();
    // A pipeline update, so `rev` bumps and the change reaches presence watchers.
    let presence = presence_coll
        .update_one(
            doc! { "_id": routing::presence_id(&player.app_id, &player.uid) },
            vec![doc! { "$set": {
                "displayName": lit(&profile.display_name),
                "avatar": lit(&profile.avatar),
                "rev": { "$add": [{ "$ifNull": ["$rev", 0] }, 1] },
            } }],
        )
        .into_future();
    let scores = scores_coll
        .update_many(
            doc! { "appId": &player.app_id, "userId": &player.uid },
            doc! { "$set": {
                "displayName": &profile.display_name,
                "avatar": &profile.avatar,
            } },
        )
        .into_future();
    let (rooms, presence, scores) = tokio::join!(rooms, presence, scores);
    for (what, result) in [
        ("rooms", rooms.map(|_| ())),
        ("presence", presence.map(|_| ())),
        ("scores", scores.map(|_| ())),
    ] {
        if let Err(e) = result {
            warn!(app = %player.app_id, "profile propagation to {what} failed: {e}");
        }
    }
}

#[derive(Deserialize)]
pub struct ProfilesQuery {
    ids: Option<String>,
    usernames: Option<String>,
}

fn split_list(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// `GET /v1/profiles?ids=uid,…&usernames=name,…`: other players' cards in this game.
pub async fn get_profiles(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Query(q): Query<ProfilesQuery>,
) -> Result<Json<Value>, ApiError> {
    let ids: Vec<String> = split_list(q.ids.as_deref())
        .iter()
        .map(|uid| routing::profile_id(&player.app_id, uid))
        .collect();
    let usernames = split_list(q.usernames.as_deref());
    if ids.is_empty() && usernames.is_empty() {
        return Err(ApiError::bad_request("Pass ids or usernames"));
    }
    if ids.len() + usernames.len() > MAX_LOOKUP {
        return Err(ApiError::bad_request(format!(
            "At most {MAX_LOOKUP} profiles per request"
        )));
    }
    let mut any_of = Vec::new();
    if !ids.is_empty() {
        any_of.push(doc! { "_id": { "$in": ids } });
    }
    if !usernames.is_empty() {
        any_of.push(doc! { "appId": &player.app_id, "username": { "$in": usernames } });
    }
    let mut cursor = cards(&state)
        .find(doc! { "$or": any_of })
        .limit(MAX_LOOKUP as i64)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(Ok(card)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&card));
    }
    Ok(Json(json!({ "profiles": out })))
}

/// Indexes for `profiles` (the `_id` is the per-player route).
pub async fn ensure_indexes(db: &mongodb::Database) -> mongodb::error::Result<()> {
    db.collection::<Document>(routing::PROFILES)
        .create_index(
            mongodb::IndexModel::builder()
                .keys(doc! { "appId": 1, "username": 1 })
                .build(),
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_grow_with_the_square_of_xp() {
        let levels: Vec<i64> = [0, 49, 50, 199, 200, 450, -5].map(level_for).to_vec();
        assert_eq!(levels, [1, 1, 2, 2, 3, 4, 1]);
    }

    fn player(uid: &str) -> VerifiedPlayer {
        VerifiedPlayer {
            app_id: "app".into(),
            app_pk: "pk_test".into(),
            uid: uid.into(),
            role: "user".into(),
            expires_at: 0,
        }
    }

    #[test]
    fn display_names_are_cleaned_bounded_and_not_impersonating() {
        assert_eq!(
            clean_display_name("  Ace   ✨  Pilot ").unwrap(),
            "Ace ✨ Pilot"
        );
        // Bidi overrides and zero-width characters can disguise a name; they go.
        assert_eq!(
            clean_display_name("\u{202E}evil\u{200B}name").unwrap(),
            "evilname"
        );
        assert_eq!(clean_display_name("Zoë 日本").unwrap(), "Zoë 日本");
        assert!(clean_display_name("").is_err());
        assert!(clean_display_name("\u{3164}\u{200B}").is_err());
        assert!(clean_display_name("✨✨").is_err());
        assert!(clean_display_name(&"x".repeat(MAX_DISPLAY_NAME_CHARS + 1)).is_err());
        for reserved in ["Admin", "a.d.m.i.n", "M-Dash", "SYSTEM", "Moderator!"] {
            assert!(clean_display_name(reserved).is_err(), "{reserved}");
        }
        assert!(clean_display_name("Admiral").is_ok());
    }

    #[test]
    fn patches_validate_every_field_and_null_resets() {
        let p = player("u1");
        let (set, unset) = parse_patch(
            &json!({ "displayName": null, "avatar": null, "bio": null }),
            &p,
            "ace",
        )
        .unwrap();
        assert_eq!(set.get_str("displayName").unwrap(), "ace");
        assert_eq!(set.get_str("avatar").unwrap(), avatars::default_for("u1"));
        assert!(unset.contains_key("bio"));

        let (set, _) = parse_patch(
            &json!({ "avatar": "orbit:0badc0de", "bio": "  gg  wp " }),
            &p,
            "ace",
        )
        .unwrap();
        assert_eq!(set.get_str("avatar").unwrap(), "orbit:0badc0de");
        assert_eq!(set.get_str("bio").unwrap(), "gg wp");

        for bad in [
            json!({ "avatar": "https://evil.example/x.png" }),
            json!({ "avatar": "pixels:../../x" }),
            json!({ "displayName": 7 }),
            json!({ "role": "admin" }),
            json!({ "bio": "x".repeat(MAX_BIO_CHARS + 1) }),
            json!(["displayName"]),
        ] {
            assert!(parse_patch(&bad, &p, "ace").is_err(), "{bad}");
        }
    }

    #[test]
    fn seed_name_falls_back_to_the_username() {
        let identity = |display: &str| Identity {
            username: "ace".into(),
            display_name: display.into(),
            verified: true,
        };
        assert_eq!(seed_name(&identity("Ace Pilot")), "Ace Pilot");
        assert_eq!(seed_name(&identity("\u{200B}")), "ace");
        assert_eq!(seed_name(&identity(&"y".repeat(40))), "ace");
    }
}
