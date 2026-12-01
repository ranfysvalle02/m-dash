use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
};
use bson::{Bson, DateTime as BsonDateTime, Document, doc};
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument, UpdateOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    auth::{AuthedUser, PlayerProfile},
    avatars,
    config::{AppState, MAX_BOARD_META_BYTES, bson_after, bson_now, now_unix_secs},
    db::sanitize_doc_for_wire,
    error::ApiError,
    events, profiles, routing,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardConfig {
    pub board: String,
    pub order: String,
    pub mode: String,
    pub writer: String,
    pub reset: String,
    pub retain_periods: i32,
    pub min_score: Option<f64>,
    pub max_score: Option<f64>,
    #[serde(default)]
    pub public_read: bool,
}

impl BoardConfig {
    fn default_for(board: &str) -> Self {
        Self {
            board: board.to_string(),
            order: "desc".into(),
            mode: "best".into(),
            writer: "client".into(),
            reset: "never".into(),
            retain_periods: 4,
            min_score: None,
            max_score: None,
            public_read: false,
        }
    }
}

async fn load_board_config(
    state: &AppState,
    app_id: &str,
    board: &str,
) -> Result<BoardConfig, ApiError> {
    let coll: Collection<Document> = state.db.collection("board_configs");
    let found = coll
        .find_one(doc! { "appId": app_id, "board": board })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match found {
        Some(doc) => Ok(BoardConfig {
            board: board.to_string(),
            order: doc.get_str("order").unwrap_or("desc").to_string(),
            mode: doc.get_str("mode").unwrap_or("best").to_string(),
            writer: doc.get_str("writer").unwrap_or("client").to_string(),
            reset: doc.get_str("reset").unwrap_or("never").to_string(),
            retain_periods: doc.get_i32("retainPeriods").unwrap_or(4),
            min_score: doc.get_f64("minScore").ok(),
            max_score: doc.get_f64("maxScore").ok(),
            public_read: doc.get_bool("publicRead").unwrap_or(false),
        }),
        None if state.cfg.require_board_config => Err(ApiError::not_found(
            "Board configuration required and not found",
        )),
        None => Ok(BoardConfig::default_for(board)),
    }
}

pub fn resolve_period_and_expiry(
    reset: &str,
    retain_periods: i32,
    requested: Option<&str>,
) -> (String, Option<BsonDateTime>) {
    if let Some(p) = requested.filter(|s| !s.is_empty() && *s != "current") {
        return (p.to_string(), None);
    }
    period_for_unix_secs(now_unix_secs(), reset, retain_periods)
}

fn period_for_unix_secs(
    secs: u64,
    reset: &str,
    retain_periods: i32,
) -> (String, Option<BsonDateTime>) {
    let days_since_epoch = (secs / 86_400) as i64;
    let (year, month, day, _) = civil_from_days(days_since_epoch);
    let retain = retain_periods.max(1) as u64;

    match reset {
        "daily" => {
            let period = format!("{year:04}-{month:02}-{day:02}");
            let exp = bson_after(Duration::from_secs(86_400 * (retain + 1)));
            (period, Some(exp))
        }
        "weekly" => {
            let (iso_year, iso_week) = iso_week_from_days(days_since_epoch);
            let period = format!("{iso_year:04}-W{iso_week:02}");
            let exp = bson_after(Duration::from_secs(7 * 86_400 * (retain + 1)));
            (period, Some(exp))
        }
        "monthly" => {
            let period = format!("{year:04}-{month:02}");
            let exp = bson_after(Duration::from_secs(31 * 86_400 * (retain + 1)));
            (period, Some(exp))
        }
        _ => ("all".to_string(), None),
    }
}

/// Howard Hinnant's civil-from-days algorithm (UTC).
/// Returns (year, month 1..12, day 1..31, weekday 0=Sun..6=Sat).
fn civil_from_days(z: i64) -> (i64, u32, u32, u32) {
    let weekday = ((z + 4).rem_euclid(7)) as u32;
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32, weekday)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = m as u64;
    let d = d as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Computes ISO-8601 (week_year, week_number 1..=53) from days since Unix epoch.
fn iso_week_from_days(days_since_epoch: i64) -> (i64, u32) {
    // 0=Mon..6=Sun
    let iso_weekday = (days_since_epoch + 3).rem_euclid(7);
    let thursday_days = days_since_epoch + (3 - iso_weekday);
    let (iso_year, _, _, _) = civil_from_days(thursday_days);
    let jan4_days = days_from_civil(iso_year, 1, 4);
    let jan4_iso_weekday = (jan4_days + 3).rem_euclid(7);
    let week1_mon_days = jan4_days - jan4_iso_weekday;
    let week = ((days_since_epoch - week1_mon_days) / 7 + 1) as u32;
    (iso_year, week)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertBoardConfigReq {
    order: Option<String>,
    mode: Option<String>,
    writer: Option<String>,
    reset: Option<String>,
    retain_periods: Option<i32>,
    min_score: Option<f64>,
    max_score: Option<f64>,
    public_read: Option<bool>,
}

pub async fn put_board_config(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Json(req): Json<UpsertBoardConfigReq>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden(
            "Admin or service role required to configure boards",
        ));
    }
    let order = req.order.unwrap_or_else(|| "desc".into());
    let mode = req.mode.unwrap_or_else(|| "best".into());
    let writer = req.writer.unwrap_or_else(|| "client".into());
    let reset = req.reset.unwrap_or_else(|| "never".into());
    if !matches!(order.as_str(), "desc" | "asc")
        || !matches!(mode.as_str(), "best" | "sum" | "latest")
        || !matches!(writer.as_str(), "client" | "server")
        || !matches!(reset.as_str(), "never" | "daily" | "weekly" | "monthly")
    {
        return Err(ApiError::bad_request("Invalid board config enum value"));
    }

    let retain = req.retain_periods.unwrap_or(4).clamp(1, 52);
    let public_read = req.public_read.unwrap_or(false);
    let now = bson_now();

    let mut set_doc = doc! {
        "appPk": &player.app_pk,
        "order": &order,
        "mode": &mode,
        "writer": &writer,
        "reset": &reset,
        "retainPeriods": retain,
        "publicRead": public_read,
        "updatedAt": now,
    };
    if let Some(min) = req.min_score {
        set_doc.insert("minScore", min);
    }
    if let Some(max) = req.max_score {
        set_doc.insert("maxScore", max);
    }

    let coll: Collection<Document> = state.db.collection("board_configs");
    coll.update_one(
        doc! { "appId": &player.app_id, "board": &board },
        doc! { "$set": set_doc, "$setOnInsert": { "appId": &player.app_id, "board": &board } },
    )
    .with_options(UpdateOptions::builder().upsert(true).build())
    .await
    .map_err(|e| ApiError::internal(e.to_string()))?;

    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    Ok(Json(json!(cfg)))
}

/// Studio: sets only who may write `board` (other settings keep their values, or
/// their defaults for a new board). Never touches `appPk`, which public reads key on.
pub(crate) async fn set_board_writer(
    state: &AppState,
    app_id: &str,
    board: &str,
    writer: &str,
) -> Result<Value, ApiError> {
    let valid_board = !board.is_empty()
        && board.len() <= 64
        && board
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if !valid_board || !matches!(writer, "client" | "server") {
        return Err(ApiError::bad_request(
            "Board names are 1..64 letters, digits, '-' or '_', and writer is 'client' or 'server'",
        ));
    }
    let coll: Collection<Document> = state.db.collection("board_configs");
    coll.update_one(
        doc! { "appId": app_id, "board": board },
        doc! { "$set": { "writer": writer, "updatedAt": bson_now() } },
    )
    .with_options(UpdateOptions::builder().upsert(true).build())
    .await
    .map_err(|e| ApiError::internal(e.to_string()))?;
    let cfg = load_board_config(state, app_id, board).await?;
    Ok(json!(cfg))
}

pub async fn get_board_config(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    Ok(Json(json!(cfg)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitScoreReq {
    pub(crate) score: f64,
    pub(crate) meta: Option<Value>,
    pub(crate) user_id: Option<String>,
    pub(crate) username: Option<String>,
    pub(crate) display_name: Option<String>,
}

pub async fn post_board_score(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(board): Path<String>,
    Json(req): Json<SubmitScoreReq>,
) -> Result<Json<Value>, ApiError> {
    let out = submit_score(
        &state,
        &player.app_id,
        player.is_privileged(),
        true,
        &player.uid,
        &profile,
        &board,
        req,
    )
    .await?;
    Ok(Json(out))
}

/// Records a score as `self_uid`. On `writer: "server"` boards only a privileged
/// caller may write, and it names the player in `req.user_id`. With `emit`, an
/// improved entry on a server-written board raises `board.best` for the game's
/// functions that listen.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn submit_score(
    state: &AppState,
    app_id: &str,
    privileged: bool,
    emit: bool,
    self_uid: &str,
    self_profile: &PlayerProfile,
    board: &str,
    req: SubmitScoreReq,
) -> Result<Value, ApiError> {
    if !req.score.is_finite() {
        return Err(ApiError::bad_request("Score must be a finite number"));
    }
    if let Some(ref m) = req.meta
        && serde_json::to_vec(m).map(|v| v.len()).unwrap_or(0) > MAX_BOARD_META_BYTES
    {
        return Err(ApiError::bad_request("Score meta exceeds 512 bytes"));
    }

    let cfg = load_board_config(state, app_id, board).await?;
    if let Some(min) = cfg.min_score
        && req.score < min
    {
        return Err(ApiError::bad_request(format!(
            "Score below minScore ({min})"
        )));
    }
    if let Some(max) = cfg.max_score
        && req.score > max
    {
        return Err(ApiError::bad_request(format!(
            "Score above maxScore ({max})"
        )));
    }

    let (target_uid, target_username, target_display, target_avatar) = if cfg.writer == "server" {
        if !privileged {
            return Err(ApiError::forbidden(
                "This leaderboard requires server/admin writes",
            ));
        }
        let uid = req
            .user_id
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ApiError::bad_request("userId required for server-written board"))?;
        // The player's own profile wins over names the server passes along.
        let card = profiles::lookup(state, app_id, &uid).await;
        let uname = card
            .as_ref()
            .map(|c| c.username.clone())
            .or(req.username)
            .unwrap_or_else(|| format!("player-{}", &uid[..4.min(uid.len())]));
        let dname = card
            .as_ref()
            .map(|c| c.display_name.clone())
            .or(req.display_name)
            .unwrap_or_else(|| uname.clone());
        let avatar = card.map_or_else(|| avatars::default_for(&uid), |c| c.avatar);
        (uid, uname, dname, avatar)
    } else {
        // Strictly ignore client-supplied userId
        (
            self_uid.to_string(),
            self_profile.username.clone(),
            self_profile.display_name.clone(),
            self_profile.avatar.clone(),
        )
    };

    let (period, expires_at) = resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, None);
    let scores: Collection<Document> = state.db.collection(routing::SCORES);
    let filter = doc! { "_id": routing::score_id(app_id, board, &period, &target_uid) };

    let now = bson_now();
    let mut set_doc = doc! {
        "username": &target_username,
        "displayName": &target_display,
        "avatar": &target_avatar,
        "updatedAt": now,
    };
    if let Some(m) = req.meta {
        set_doc.insert("meta", bson::to_bson(&m).unwrap_or(Bson::Null));
    }
    if let Some(exp) = expires_at {
        set_doc.insert("expiresAt", exp);
    }

    let mut update = doc! {
        "$set": set_doc,
        "$setOnInsert": {
            "appId": app_id,
            "board": board,
            "period": &period,
            "userId": &target_uid,
        }
    };

    match cfg.mode.as_str() {
        "sum" => {
            update.insert("$inc", doc! { "score": req.score });
        }
        "latest" => {
            update
                .get_document_mut("$set")
                .unwrap()
                .insert("score", req.score);
        }
        _ => {
            if cfg.order == "asc" {
                update.insert("$min", doc! { "score": req.score });
            } else {
                update.insert("$max", doc! { "score": req.score });
            }
        }
    }

    let improved_of = |prev: &Option<Document>, updated: &Document| {
        let new_score = updated.get_f64("score").unwrap_or(req.score);
        match prev.as_ref().and_then(|d| d.get_f64("score").ok()) {
            None => true,
            Some(old) if cfg.order == "asc" => new_score < old,
            Some(old) => new_score > old,
        }
    };
    let opts = FindOneAndUpdateOptions::builder()
        .upsert(true)
        .return_document(ReturnDocument::Before)
        .build();
    // Only scores a function or the server wrote raise board.best: on a client
    // board any player could post new bests at will.
    let listeners = if emit && cfg.writer == "server" {
        events::handlers(state, app_id, events::BOARD_BEST).await?
    } else {
        Default::default()
    };
    let (prev_doc, updated) = if listeners.is_empty() {
        // ReturnDocument::Before tells whether the score improved.
        let prev_doc = scores
            .find_one_and_update(filter.clone(), update)
            .with_options(opts)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        let updated = scores
            .find_one(filter)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .ok_or_else(|| ApiError::internal("Failed to read updated score"))?;
        (prev_doc, updated)
    } else {
        // The score and its board.best records commit together.
        let mut tries = 0;
        loop {
            tries += 1;
            let attempt: Result<(Option<Document>, Document), mongodb::error::Error> = async {
                let mut session = state.db.client().start_session().await?;
                session.start_transaction().await?;
                let prev_doc = scores
                    .find_one_and_update(filter.clone(), update.clone())
                    .with_options(opts.clone())
                    .session(&mut session)
                    .await?;
                let updated = scores
                    .find_one(filter.clone())
                    .session(&mut session)
                    .await?
                    .unwrap_or_default();
                if improved_of(&prev_doc, &updated) {
                    let at = updated
                        .get_datetime("updatedAt")
                        .map(|d| d.timestamp_millis())
                        .unwrap_or_default();
                    let new_score = updated.get_f64("score").unwrap_or(req.score);
                    let event = doc! {
                        "board": board,
                        "period": &period,
                        "userId": &target_uid,
                        "username": &target_username,
                        "displayName": &target_display,
                        "avatar": &target_avatar,
                        "score": new_score,
                        "previous": prev_doc.as_ref().and_then(|d| d.get_f64("score").ok()),
                    };
                    let key = format!("{board}:{period}:{target_uid}:{at}:{new_score}");
                    let records =
                        events::records(app_id, events::BOARD_BEST, &key, &listeners, event);
                    events::queue(state, &mut session, records).await?;
                }
                events::commit(&mut session).await?;
                Ok((prev_doc, updated))
            }
            .await;
            match attempt {
                Err(e) if events::is_transient(&e) && tries < 4 => continue,
                Err(e) => return Err(ApiError::internal(e.to_string())),
                Ok(done) => {
                    events::wake(state);
                    break done;
                }
            }
        }
    };

    let improved = improved_of(&prev_doc, &updated);
    let new_score = updated.get_f64("score").unwrap_or(req.score);
    let updated_at = updated.get_datetime("updatedAt").copied().unwrap_or(now);
    let rank = compute_rank(
        &scores, app_id, board, &period, &cfg.order, new_score, updated_at,
    )
    .await?;

    Ok(json!({
        "entry": sanitize_doc_for_wire(&updated),
        "rank": rank,
        "improved": improved,
    }))
}

async fn compute_rank(
    scores: &Collection<Document>,
    app_id: &str,
    board: &str,
    period: &str,
    order: &str,
    my_score: f64,
    my_updated_at: BsonDateTime,
) -> Result<u64, ApiError> {
    let cmp_op = if order == "asc" { "$lt" } else { "$gt" };
    let ahead = scores
        .count_documents(doc! {
            "appId": app_id,
            "board": board,
            "period": period,
            "$or": [
                { "score": { cmp_op: my_score } },
                { "score": my_score, "updatedAt": { "$lt": my_updated_at } }
            ]
        })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(ahead + 1)
}

#[derive(Deserialize)]
pub struct BoardQuery {
    period: Option<String>,
    limit: Option<i64>,
    offset: Option<u64>,
    radius: Option<i64>,
}

pub async fn get_board_top(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    fetch_board_top_internal(&state, &player.app_id, &board, q).await
}

async fn fetch_board_top_internal(
    state: &AppState,
    app_id: &str,
    board: &str,
    q: BoardQuery,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(state, app_id, board).await?;
    let (period, _) =
        resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    let offset = q.offset.unwrap_or(0);
    let sort_dir = if cfg.order == "asc" { 1 } else { -1 };

    let scores: Collection<Document> = state.db.collection(routing::SCORES);
    let mut cursor = scores
        .find(doc! { "appId": app_id, "board": board, "period": &period })
        .sort(doc! { "score": sort_dir, "updatedAt": 1 })
        .skip(offset)
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut entries = Vec::new();
    let mut idx = offset;
    while let Some(Ok(doc)) = cursor.next().await {
        idx += 1;
        let mut item = sanitize_doc_for_wire(&doc);
        item["rank"] = json!(idx);
        entries.push(item);
    }

    Ok(Json(json!({
        "board": board,
        "period": period,
        "entries": entries,
    })))
}

pub async fn get_board_me(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    let (period, _) =
        resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let scores: Collection<Document> = state.db.collection(routing::SCORES);

    let total = scores
        .count_documents(doc! { "appId": &player.app_id, "board": &board, "period": &period })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let entry_doc = scores
        .find_one(doc! { "_id": routing::score_id(&player.app_id, &board, &period, &player.uid) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match entry_doc {
        Some(doc) => {
            let my_score = doc.get_f64("score").unwrap_or(0.0);
            let my_updated = doc
                .get_datetime("updatedAt")
                .copied()
                .unwrap_or_else(|_| bson_now());
            let rank = compute_rank(
                &scores,
                &player.app_id,
                &board,
                &period,
                &cfg.order,
                my_score,
                my_updated,
            )
            .await?;
            Ok(Json(json!({
                "entry": sanitize_doc_for_wire(&doc),
                "rank": rank,
                "totalEntries": total,
            })))
        }
        None => Ok(Json(json!({
            "entry": Value::Null,
            "rank": Value::Null,
            "totalEntries": total,
        }))),
    }
}

pub async fn get_board_around(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    let (period, _) =
        resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let radius = q.radius.unwrap_or(5).clamp(1, 25) as u64;
    let sort_dir = if cfg.order == "asc" { 1 } else { -1 };
    let scores: Collection<Document> = state.db.collection(routing::SCORES);

    let Some(me_doc) = scores
        .find_one(doc! { "_id": routing::score_id(&player.app_id, &board, &period, &player.uid) })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    else {
        return Ok(Json(json!({ "entries": [] })));
    };

    let my_score = me_doc.get_f64("score").unwrap_or(0.0);
    let my_updated = me_doc
        .get_datetime("updatedAt")
        .copied()
        .unwrap_or_else(|_| bson_now());
    let my_rank = compute_rank(
        &scores,
        &player.app_id,
        &board,
        &period,
        &cfg.order,
        my_score,
        my_updated,
    )
    .await?;

    let start_offset = my_rank.saturating_sub(1 + radius);
    let window_len = (radius * 2 + 1) as i64;

    let mut cursor = scores
        .find(doc! { "appId": &player.app_id, "board": &board, "period": &period })
        .sort(doc! { "score": sort_dir, "updatedAt": 1 })
        .skip(start_offset)
        .limit(window_len)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut entries = Vec::new();
    let mut r = start_offset;
    while let Some(Ok(doc)) = cursor.next().await {
        r += 1;
        let mut item = sanitize_doc_for_wire(&doc);
        item["rank"] = json!(r);
        entries.push(item);
    }

    Ok(Json(json!({
        "board": board,
        "period": period,
        "entries": entries,
    })))
}

#[derive(Deserialize)]
pub struct PublicBoardQuery {
    app: String,
    period: Option<String>,
    limit: Option<i64>,
    offset: Option<u64>,
}

pub async fn get_public_board_top(
    State(state): State<AppState>,
    Path(board): Path<String>,
    Query(q): Query<PublicBoardQuery>,
) -> Result<Json<Value>, ApiError> {
    if !q.app.starts_with("pk_") {
        return Err(ApiError::bad_request("Valid ?app=pk_... required"));
    }

    // Strictly scope public board lookup by appPk so tenants never collide on board name
    let configs: Collection<Document> = state.db.collection("board_configs");
    let cfg_doc = configs
        .find_one(doc! { "appPk": &q.app, "board": &board, "publicRead": true })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::forbidden("Public read not enabled for this app/board"))?;

    let app_id = cfg_doc
        .get_str("appId")
        .map_err(|_| ApiError::internal("Malformed board config"))?;

    fetch_board_top_internal(
        &state,
        app_id,
        &board,
        BoardQuery {
            period: q.period,
            limit: q.limit,
            offset: q.offset,
            radius: None,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_iso_weeks_accurately_across_year_boundary() {
        // 2025-01-01 (Wednesday) is ISO 2025-W01
        let d_2025_01_01 = days_from_civil(2025, 1, 1);
        assert_eq!(iso_week_from_days(d_2025_01_01), (2025, 1));

        // 2024-12-30 (Monday) is also ISO 2025-W01
        let d_2024_12_30 = days_from_civil(2024, 12, 30);
        assert_eq!(iso_week_from_days(d_2024_12_30), (2025, 1));

        // 2023-01-01 (Sunday) is ISO 2022-W52
        let d_2023_01_01 = days_from_civil(2023, 1, 1);
        assert_eq!(iso_week_from_days(d_2023_01_01), (2022, 52));
    }

    #[test]
    fn resolves_period_formats() {
        // 2026-11-30T00:00:00Z
        let ts = (days_from_civil(2026, 11, 30) as u64) * 86_400;
        assert_eq!(period_for_unix_secs(ts, "daily", 4).0, "2026-11-30");
        assert_eq!(period_for_unix_secs(ts, "monthly", 4).0, "2026-11");
        assert_eq!(period_for_unix_secs(ts, "weekly", 4).0, "2026-W49");
        assert_eq!(period_for_unix_secs(ts, "never", 4).0, "all");
    }
}
