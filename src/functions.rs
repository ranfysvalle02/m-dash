//! Server functions: small JavaScript functions a game's creator deploys in
//! Studio and players call with `mDash.fn(name, args)`.
//!
//! Each call gets a brand-new QuickJS runtime on a blocking thread, with a memory
//! cap, a stack cap, and an interrupt deadline, and nothing in it but standard
//! JavaScript plus the `ctx` the function receives. There is no `fetch`, no
//! filesystem, no timers, and no raw database handle: every `ctx.db` call is a
//! JSON message to the host, which validates it and runs it against the game's
//! own slice of one shared collection (`fn_data`), adding the game id to every
//! filter itself. Calls are budgeted (wall time, database operations, result size)
//! and every invocation is logged for Studio.
//!
//! A function that exports `on` (for example `export const on = "room.end"`) runs
//! when that event happens instead of when a player calls it; see `events.rs`.

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::{Duration, Instant},
};

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use bson::{Bson, Document, doc, oid::ObjectId};
use futures_util::TryStreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument, UpdateModifications},
};
use rquickjs::{CatchResultExt, CaughtError, Context, Function, Module, Promise, Runtime};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    auth::{AuthedUser, PlayerProfile},
    avatars, boards,
    config::{AppState, bson_after, bson_now},
    error::ApiError,
    events, mql, profiles, routing,
    rules::json_to_bson,
    vibe::take_daily_quota,
};

pub const FUNCTIONS: &str = "functions";
pub const DATA: &str = "fn_data";
pub const LOGS: &str = "function_logs";
const QUOTA: &str = "fn_quota";

const MAX_SOURCE_BYTES: usize = 64 * 1024;
const MAX_FUNCTIONS: u64 = 50;
const MAX_ARGS_BYTES: usize = 8 * 1024;
const MAX_RESULT_BYTES: usize = 256 * 1024;
pub const MAX_DOC_BYTES: i64 = 16 * 1024;
const MAX_DOCS_PER_GAME: i64 = 25_000;
const MAX_OPS: u32 = 50;
const MAX_FIND: i64 = 100;
const MAX_SKIP: u64 = 10_000;
/// Stages an `aggregate` pipeline may use, and how many it may have.
const MAX_PIPELINE_STAGES: usize = 40;
const ALLOWED_STAGES: [&str; 20] = [
    "$match",
    "$project",
    "$set",
    "$addFields",
    "$unset",
    "$group",
    "$sort",
    "$limit",
    "$skip",
    "$unwind",
    "$count",
    "$facet",
    "$bucket",
    "$bucketAuto",
    "$sortByCount",
    "$sample",
    "$setWindowFields",
    "$fill",
    "$replaceWith",
    "$replaceRoot",
];
/// Stages in an update pipeline (`[ { $set: … } ]`).
const UPDATE_PIPELINE_OPS: [&str; 3] = ["$set", "$addFields", "$unset"];
const MAX_UPDATE_STAGES: usize = 16;
const MAX_LOG_LINES: usize = 50;
const MAX_LOG_LINE: usize = 500;
const MEMORY_LIMIT: usize = 32 * 1024 * 1024;
const STACK_LIMIT: usize = 512 * 1024;
const LOG_TTL: Duration = Duration::from_secs(3 * 86_400);
const MAX_FILTER_DEPTH: usize = 12;
const DEPLOY_CHECK_TIME: Duration = Duration::from_secs(1);
/// Model calls per function call, and the most a function may wait on them in
/// total. Time spent waiting on the model doesn't count against `fn_timeout`.
const MAX_AI_CALLS: u32 = 2;
const MAX_AI_WAIT: Duration = Duration::from_secs(30);
/// XP a single `players.addXp` call can award.
const MAX_XP_PER_CALL: i64 = 1000;
/// Remembers which event already paid which player, so retries don't pay twice.
pub const ONCE: &str = "fn_once";

/// Operators that would run code or escape the document being matched.
const FORBIDDEN_OPS: [&str; 6] = [
    "$where",
    "$function",
    "$accumulator",
    "$expr",
    "$jsonSchema",
    "$text",
];
const UPDATE_OPS: [&str; 14] = [
    "$set",
    "$unset",
    "$inc",
    "$mul",
    "$min",
    "$max",
    "$push",
    "$addToSet",
    "$pull",
    "$pullAll",
    "$pop",
    "$rename",
    "$setOnInsert",
    "$currentDate",
];

/// Starter functions Studio offers: (name, access, what it shows, sample args, source).
pub const TEMPLATES: &[(&str, &str, &str, &str, &str)] = &[
    (
        "dailyReward",
        "player",
        "50 coins once a day per player, in one atomic write",
        "null",
        include_str!("../functions/daily-reward.js"),
    ),
    (
        "buyItem",
        "player",
        "Spend coins on an item; coins can never go negative",
        r#"{ "item": "sword" }"#,
        include_str!("../functions/buy-item.js"),
    ),
    (
        "submitRun",
        "player",
        "Validate a result before it reaches a writer: \"server\" leaderboard",
        r#"{ "ms": 312 }"#,
        include_str!("../functions/submit-run.js"),
    ),
    (
        "trivia",
        "player",
        "AI writes the question on the server; the answer never reaches the page",
        "null",
        include_str!("../functions/trivia.js"),
    ),
    (
        "payWinner",
        "player",
        "Runs on room.end: pays the winners of every finished rules game, once",
        r#"{ "type": "room.end", "id": "room.end:sample", "room": { "code": "ABCDE", "rules": "tic-tac-toe" }, "players": [], "winners": [] }"#,
        include_str!("../functions/pay-winner.js"),
    ),
    (
        "awardXp",
        "player",
        "Runs on room.end and board.best: XP on every player's card, in every game",
        r#"{ "type": "room.end", "id": "room.end:sample", "room": { "code": "ABCDE", "rules": "tic-tac-toe" }, "players": [], "winners": [] }"#,
        include_str!("../functions/award-xp.js"),
    ),
];

pub async fn get_templates() -> Json<Value> {
    let data: Vec<Value> = TEMPLATES
        .iter()
        .map(|(name, access, description, args, source)| {
            json!({ "name": name, "access": access, "description": description, "sampleArgs": args, "source": source })
        })
        .collect();
    Json(json!({ "data": data }))
}

const PRELUDE: &str = r#"
"use strict";
(() => {
  const host = globalThis.__mdash_host;
  const writeLog = globalThis.__mdash_log;
  delete globalThis.__mdash_host;
  delete globalThis.__mdash_log;
  const call = (op, body) => {
    const res = JSON.parse(host(JSON.stringify({ ...body, op })));
    if (res.ok) return res.value;
    const err = new Error(res.error);
    err.code = res.code;
    throw err;
  };
  const collection = (name) => {
    if (typeof name !== "string") throw new TypeError("db.collection(name) takes a string");
    const coll = name;
    return Object.freeze({
      findOne: (filter = {}, options = {}) => call("findOne", { coll, filter, options }),
      find: (filter = {}, options = {}) => call("find", { coll, filter, options }),
      aggregate: (pipeline = []) => call("aggregate", { coll, pipeline }),
      countDocuments: (filter = {}, options = {}) => call("countDocuments", { coll, filter, options }),
      insertOne: (doc) => call("insertOne", { coll, doc }),
      updateOne: (filter, update, options = {}) => call("updateOne", { coll, filter, update, options }),
      updateMany: (filter, update, options = {}) => call("updateMany", { coll, filter, update, options }),
      findOneAndUpdate: (filter, update, options = {}) => call("findOneAndUpdate", { coll, filter, update, options }),
      deleteOne: (filter) => call("deleteOne", { coll, filter }),
      deleteMany: (filter) => call("deleteMany", { coll, filter }),
    });
  };
  const text = (v) => {
    if (typeof v === "string") return v;
    if (v instanceof Error) return `${v.name}: ${v.message}`;
    try { return JSON.stringify(v); } catch { return String(v); }
  };
  const log = (...parts) => writeLog(parts.map(text).join(" "));
  globalThis.console = Object.freeze({ log, info: log, warn: log, error: log, debug: log });
  globalThis.__mdash_run = async (fn, input) => {
    const { user, args, game, event } = JSON.parse(input);
    const ctx = Object.freeze({
      user,
      args,
      game,
      event,
      log,
      db: Object.freeze({ collection }),
      rooms: Object.freeze({ get: (code) => call("rooms.get", { code: String(code ?? "") }) }),
      players: Object.freeze({
        get: (userId) => call("players.get", { userId }),
        addXp: (userId, amount) => call("players.addXp", { userId, amount }),
      }),
      ai: Object.freeze({
        ask: (prompt, opts = {}) => call("ai.ask", { ...opts, prompt }),
      }),
      boards: Object.freeze({
        submit: (board, score, opts = {}) => call("boards.submit", { board, score, meta: opts.meta, for: opts.for }),
      }),
    });
    const out = await fn(ctx);
    return JSON.stringify(out === undefined ? null : out);
  };
})();
"#;

// ---------------------------------------------------------------------------
// Names and validation
// ---------------------------------------------------------------------------

fn valid_name(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.len() <= max
        && s.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub fn validate_fn_name(name: &str) -> Result<String, ApiError> {
    let name = name.trim();
    if !valid_name(name, 48) {
        return Err(ApiError::bad_request(
            "Function names are 1..48 letters, digits, '_' or '-', starting with a letter",
        ));
    }
    Ok(name.to_string())
}

fn check_path(path: &str, update: bool) -> Result<(), String> {
    if path.is_empty() || path.len() > 200 {
        return Err(format!("Field path '{path}' is empty or too long"));
    }
    for seg in path.split('.') {
        let positional = update && (seg == "$" || seg == "$[]");
        if seg.is_empty() || seg.contains('\0') || (seg.starts_with('$') && !positional) {
            return Err(format!("'{path}' isn't a field path"));
        }
    }
    Ok(())
}

fn reject_forbidden(v: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_FILTER_DEPTH {
        return Err("Query nests too deeply".into());
    }
    match v {
        Value::Object(map) => {
            for (k, child) in map {
                if FORBIDDEN_OPS.contains(&k.as_str()) {
                    return Err(format!("{k} isn't allowed in functions"));
                }
                reject_forbidden(child, depth + 1)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                reject_forbidden(item, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A function's filter with every field moved under `d.`. Values are matched as
/// data (query values never evaluate field paths), and code-running operators
/// are refused.
pub(crate) fn translate_filter(v: &Value, depth: usize) -> Result<Document, String> {
    if depth > MAX_FILTER_DEPTH {
        return Err("Query nests too deeply".into());
    }
    let obj = v
        .as_object()
        .ok_or("A filter is an object like { coins: { $gte: 10 } }")?;
    let mut out = Document::new();
    for (k, val) in obj {
        if k.starts_with('$') {
            match k.as_str() {
                "$and" | "$or" | "$nor" => {
                    let list = val
                        .as_array()
                        .filter(|l| !l.is_empty() && l.len() <= 50)
                        .ok_or_else(|| format!("{k} takes a list of 1..50 filters"))?;
                    let parts = list
                        .iter()
                        .map(|f| translate_filter(f, depth + 1).map(Bson::Document))
                        .collect::<Result<Vec<_>, _>>()?;
                    out.insert(k.clone(), parts);
                }
                "$expr" => {
                    // An aggregation expression over this game's own fields: guard
                    // it, then move every field path under `d.` so it reads the
                    // stored document, never the envelope (`a`, `c`).
                    mql::guard_expr(val)?;
                    let rewritten = mql::rewrite_paths(val, "d");
                    out.insert("$expr", json_to_bson(&rewritten));
                }
                "$comment" => {}
                _ => return Err(format!("{k} isn't allowed at the top of a filter")),
            }
        } else {
            check_path(k, false)?;
            reject_forbidden(val, depth + 1)?;
            out.insert(format!("d.{k}"), json_to_bson(val));
        }
    }
    Ok(out)
}

/// The full filter for one game's collection: the game and collection are fixed
/// at the top; the function's own conditions can only narrow them.
pub(crate) fn scope_filter(app_id: &str, coll: &str, filter: &Value) -> Result<Document, String> {
    let mut out = doc! { "a": app_id, "c": coll };
    if !filter.is_null() {
        let inner = translate_filter(filter, 0)?;
        if !inner.is_empty() {
            out.insert("$and", vec![Bson::Document(inner)]);
        }
    }
    Ok(out)
}

/// A translated update: either operators (`{ $inc: … }`) or an aggregation
/// pipeline (`[ { $set: … } ]`). Both keep every path under `d.`.
pub(crate) enum UpdateSpec {
    Doc(Document),
    Pipeline(Vec<Document>),
}

impl UpdateSpec {
    /// On an upsert with no `_id` in the filter, give the new document an id, the
    /// way `insertOne` does. For a pipeline, fill it only when it's missing.
    fn ensure_insert_id(&mut self, inject: bool) {
        if !inject {
            return;
        }
        match self {
            UpdateSpec::Doc(d) => {
                let mut on_insert = d.get_document("$setOnInsert").cloned().unwrap_or_default();
                on_insert.insert("d._id", ObjectId::new().to_hex());
                d.insert("$setOnInsert", on_insert);
            }
            UpdateSpec::Pipeline(stages) => {
                stages.insert(
                    0,
                    doc! { "$set": { "d._id": { "$ifNull": ["$d._id", ObjectId::new().to_hex()] } } },
                );
            }
        }
    }

    /// The update as JSON, for Studio's query trace.
    fn to_trace(&self) -> Value {
        match self {
            UpdateSpec::Doc(d) => bson_to_json(&Bson::Document(d.clone())),
            UpdateSpec::Pipeline(stages) => Value::Array(
                stages
                    .iter()
                    .map(|d| bson_to_json(&Bson::Document(d.clone())))
                    .collect(),
            ),
        }
    }
}

impl From<UpdateSpec> for UpdateModifications {
    fn from(u: UpdateSpec) -> Self {
        match u {
            UpdateSpec::Doc(d) => UpdateModifications::from(d),
            UpdateSpec::Pipeline(s) => UpdateModifications::from(s),
        }
    }
}

/// An update, with every field path moved under `d.`. Operators or a pipeline.
pub(crate) fn translate_update(v: &Value) -> Result<UpdateSpec, String> {
    match v {
        Value::Array(stages) => translate_update_pipeline(stages).map(UpdateSpec::Pipeline),
        Value::Object(_) => translate_update_doc(v).map(UpdateSpec::Doc),
        _ => Err(
            "An update is an object of operators like { $inc: { coins: 1 } } or a pipeline like [ { $set: … } ]"
                .into(),
        ),
    }
}

/// Classic update operators (`$set`, `$inc`, …).
fn translate_update_doc(v: &Value) -> Result<Document, String> {
    let obj = v
        .as_object()
        .filter(|o| !o.is_empty())
        .ok_or("An update is an object of operators like { $inc: { coins: 1 } }")?;
    let mut out = Document::new();
    for (op, fields) in obj {
        if !UPDATE_OPS.contains(&op.as_str()) {
            return Err(format!(
                "'{op}' isn't a supported update operator (use {}, or a pipeline like [ {{ $set: … }} ])",
                UPDATE_OPS.join(", ")
            ));
        }
        let fields = fields
            .as_object()
            .filter(|f| !f.is_empty())
            .ok_or_else(|| format!("{op} takes an object of field paths"))?;
        let mut inner = Document::new();
        for (path, val) in fields {
            check_path(path, true)?;
            if path == "_id" || path.starts_with("_id.") {
                return Err("_id can't change; to upsert by id, put _id in the filter".into());
            }
            reject_forbidden(val, 0)?;
            let val = if op == "$rename" {
                let to = val.as_str().ok_or("$rename values are field paths")?;
                check_path(to, false)?;
                if to == "_id" || to.starts_with("_id.") {
                    return Err("_id can't change".into());
                }
                Bson::String(format!("d.{to}"))
            } else {
                json_to_bson(val)
            };
            inner.insert(format!("d.{path}"), val);
        }
        out.insert(op.clone(), inner);
    }
    Ok(out)
}

/// An update written as an aggregation pipeline, so a new value can be computed
/// from the document's other fields in one atomic write. Each stage's field
/// paths (both the keys it writes and the paths its expressions read) move under
/// `d.`, so the stage can only touch this game's own document.
fn translate_update_pipeline(stages: &[Value]) -> Result<Vec<Document>, String> {
    if stages.is_empty() || stages.len() > MAX_UPDATE_STAGES {
        return Err(format!(
            "An update pipeline has 1 to {MAX_UPDATE_STAGES} stages"
        ));
    }
    let mut out = Vec::with_capacity(stages.len());
    for stage in stages {
        let obj = stage
            .as_object()
            .filter(|o| o.len() == 1)
            .ok_or("Each update-pipeline stage is one operator like { $set: { … } }")?;
        let (op, body) = obj.iter().next().expect("one key");
        if !UPDATE_PIPELINE_OPS.contains(&op.as_str()) {
            return Err(format!(
                "'{op}' isn't allowed in an update pipeline (use {})",
                UPDATE_PIPELINE_OPS.join(", ")
            ));
        }
        if op == "$unset" {
            let paths: Vec<Bson> = match body {
                Value::String(s) => vec![unset_path(s)?],
                Value::Array(items) => items
                    .iter()
                    .map(|i| {
                        i.as_str()
                            .ok_or("$unset takes a field path or a list of them".to_string())
                            .and_then(unset_path)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                _ => return Err("$unset takes a field path or a list of them".into()),
            };
            out.push(doc! { "$unset": paths });
            continue;
        }
        // $set / $addFields: { path: expression }. Normalize both to $set.
        let fields = body
            .as_object()
            .filter(|f| !f.is_empty())
            .ok_or_else(|| format!("{op} takes an object of field paths"))?;
        let mut inner = Document::new();
        for (path, expr) in fields {
            check_path(path, false)?;
            if path == "_id" || path.starts_with("_id.") {
                return Err("_id can't change in an update pipeline".into());
            }
            mql::guard_expr(expr)?;
            let rewritten = mql::rewrite_paths(expr, "d");
            inner.insert(format!("d.{path}"), json_to_bson(&rewritten));
        }
        out.push(doc! { "$set": inner });
    }
    Ok(out)
}

fn unset_path(path: &str) -> Result<Bson, String> {
    check_path(path, false)?;
    if path == "_id" || path.starts_with("_id.") {
        return Err("_id can't be unset".into());
    }
    Ok(Bson::String(format!("d.{path}")))
}

/// Validates every stage of an author's aggregation pipeline: only known,
/// single-collection stages, and no code or context-escaping anywhere (including
/// inside `$facet` sub-pipelines). Cross-collection stages (`$lookup`,
/// `$unionWith`, `$out`, `$merge`, …) are absent from the allowlist, so a
/// function's aggregation can only ever read its own game's documents.
fn validate_agg_stages(stages: &[Value]) -> Result<(), String> {
    if stages.len() > MAX_PIPELINE_STAGES {
        return Err(format!(
            "An aggregation has at most {MAX_PIPELINE_STAGES} stages"
        ));
    }
    for stage in stages {
        let obj = stage
            .as_object()
            .filter(|o| o.len() == 1)
            .ok_or("Each pipeline stage is one operator like { $match: { … } }")?;
        let (name, body) = obj.iter().next().expect("one key");
        if !ALLOWED_STAGES.contains(&name.as_str()) {
            return Err(format!(
                "Stage '{name}' isn't available in functions (supported: {})",
                ALLOWED_STAGES.join(", ")
            ));
        }
        // After `$replaceWith: "$d"` the stream is the bare document, so `$$ROOT`
        // is safe; only code-running operators are refused.
        mql::guard_no_code(body)?;
        if name == "$facet" {
            let facets = body.as_object().ok_or("$facet takes named sub-pipelines")?;
            for sub in facets.values() {
                let sub = sub
                    .as_array()
                    .ok_or("Each $facet value is a pipeline (an array of stages)")?;
                validate_agg_stages(sub)?;
            }
        }
    }
    Ok(())
}

/// A query-trace entry for a `find`/`findOne`, as Studio shows it.
#[allow(clippy::too_many_arguments)]
fn trace_find(
    op: &str,
    coll: &str,
    filter: &Document,
    projection: &Document,
    sort: &Document,
    limit: Option<i64>,
    skip: Option<u64>,
    explain: Option<Value>,
) -> Value {
    let mut entry = json!({
        "op": op,
        "collection": coll,
        "filter": bson_to_json(&Bson::Document(filter.clone())),
        "projection": bson_to_json(&Bson::Document(projection.clone())),
        "explain": explain,
    });
    if !sort.is_empty() {
        entry["sort"] = bson_to_json(&Bson::Document(sort.clone()));
    }
    if let Some(l) = limit {
        entry["limit"] = json!(l);
    }
    if let Some(s) = skip.filter(|s| *s > 0) {
        entry["skip"] = json!(s);
    }
    entry
}

/// Pulls the numbers builders care about out of an `explain` document: how many
/// documents and index keys MongoDB examined, how many it returned, how long it
/// took, and which index (if any) it used.
fn summarize_explain(res: &Document) -> Value {
    // A `find` carries execution stats at the top level; an `aggregate` nests
    // them inside its first `$cursor` stage. Find whichever is present.
    let stats = find_exec_stats(res);
    let n = |key: &str| {
        stats.and_then(|s| {
            s.get(key)
                .and_then(Bson::as_i64)
                .or_else(|| s.get(key).and_then(|b| b.as_i32().map(i64::from)))
        })
    };
    json!({
        "returned": n("nReturned"),
        "docsExamined": n("totalDocsExamined"),
        "keysExamined": n("totalKeysExamined"),
        "ms": n("executionTimeMillis").or_else(|| n("executionTimeMillisEstimate")),
        "index": find_index_name(&Bson::Document(res.clone())),
    })
}

/// Finds the first embedded `executionStats`-shaped document anywhere in an
/// `explain` tree — the one carrying `totalDocsExamined`. For a `find` that's
/// the top-level `executionStats`; for an `aggregate` it lives under the first
/// `$cursor` stage.
fn find_exec_stats(b: &Document) -> Option<&Document> {
    fn walk(b: &Bson) -> Option<&Document> {
        match b {
            Bson::Document(d) => {
                if d.contains_key("totalDocsExamined") {
                    return Some(d);
                }
                d.iter().find_map(|(_, v)| walk(v))
            }
            Bson::Array(items) => items.iter().find_map(walk),
            _ => None,
        }
    }
    b.iter().find_map(|(_, v)| walk(v))
}

/// Searches an `explain` tree for the name of the index the winning plan used.
fn find_index_name(b: &Bson) -> Option<String> {
    match b {
        Bson::Document(d) => {
            if let Ok(name) = d.get_str("indexName") {
                return Some(name.to_string());
            }
            d.iter().find_map(|(_, v)| find_index_name(v))
        }
        Bson::Array(items) => items.iter().find_map(find_index_name),
        _ => None,
    }
}

fn check_doc_keys(v: &Value, depth: usize) -> Result<(), String> {
    if depth > 16 {
        return Err("Documents nest at most 16 levels".into());
    }
    match v {
        Value::Object(map) => {
            for (k, child) in map {
                if k.is_empty() || k.starts_with('$') || k.contains('.') || k.contains('\0') {
                    return Err(format!(
                        "Field name '{k}' can't be empty, start with '$', or contain '.'"
                    ));
                }
                check_doc_keys(child, depth + 1)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                check_doc_keys(item, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A new document's body and id. Missing ids become ObjectId hex strings.
pub(crate) fn prepare_insert(v: &Value) -> Result<(Bson, Document), String> {
    let obj = v
        .as_object()
        .ok_or("insertOne takes an object like { name: \"sword\" }")?;
    check_doc_keys(v, 0)?;
    let mut d = Document::new();
    let id = match obj.get("_id") {
        None | Some(Value::Null) => Bson::String(ObjectId::new().to_hex()),
        Some(Value::String(s)) if !s.is_empty() && s.len() <= 200 => Bson::String(s.clone()),
        Some(Value::Number(n)) => json_to_bson(&Value::Number(n.clone())),
        Some(_) => return Err("_id must be a string or a number".into()),
    };
    d.insert("_id", id.clone());
    for (k, val) in obj {
        if k != "_id" {
            d.insert(k.clone(), json_to_bson(val));
        }
    }
    Ok((id, d))
}

fn translate_projection(v: &Value) -> Result<Option<Document>, String> {
    let Some(obj) = v.as_object().filter(|o| !o.is_empty()) else {
        return Ok(None);
    };
    let mut out = doc! { "_id": 0 };
    let mut includes = false;
    for (k, val) in obj {
        check_path(k, false)?;
        let on = match val {
            Value::Bool(b) => *b,
            Value::Number(n) => n.as_f64() != Some(0.0),
            _ => return Err("Projection values are 1 or 0".into()),
        };
        includes |= on;
        out.insert(format!("d.{k}"), if on { 1 } else { 0 });
    }
    if includes && !obj.contains_key("_id") {
        out.insert("d._id", 1);
    }
    Ok(Some(out))
}

fn translate_sort(v: &Value) -> Result<Option<Document>, String> {
    let Some(obj) = v.as_object().filter(|o| !o.is_empty()) else {
        return Ok(None);
    };
    let mut out = Document::new();
    for (k, val) in obj {
        check_path(k, false)?;
        let dir = match val.as_i64() {
            Some(1) => 1,
            Some(-1) => -1,
            _ => return Err("Sort values are 1 or -1".into()),
        };
        out.insert(format!("d.{k}"), dir);
    }
    Ok(Some(out))
}

/// BSON as plain JSON for JavaScript: dates become ISO strings, ids hex strings.
pub(crate) fn bson_to_json(b: &Bson) -> Value {
    match b {
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Boolean(v) => json!(v),
        Bson::Int32(v) => json!(v),
        Bson::Int64(v) => json!(v),
        Bson::Double(v) => json!(v),
        Bson::String(v) => json!(v),
        Bson::DateTime(v) => json!(v.try_to_rfc3339_string().unwrap_or_default()),
        Bson::ObjectId(v) => json!(v.to_hex()),
        Bson::Decimal128(v) => json!(v.to_string()),
        Bson::Array(items) => Value::Array(items.iter().map(bson_to_json).collect()),
        Bson::Document(d) => Value::Object(
            d.iter()
                .map(|(k, v)| (k.clone(), bson_to_json(v)))
                .collect(),
        ),
        other => json!(other.to_string()),
    }
}

fn unwrap_data(doc: Option<Document>) -> Value {
    doc.and_then(|d| d.get("d").cloned())
        .map(|d| bson_to_json(&d))
        .unwrap_or(Value::Null)
}

// ---------------------------------------------------------------------------
// The host side of ctx: database, rooms, and boards
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Caller {
    pub uid: String,
    pub username: String,
    pub display_name: String,
    pub avatar: String,
    pub admin: bool,
    /// "player", "admin", or "studio" (for logs).
    pub via: &'static str,
}

impl Caller {
    pub fn player(uid: &str, profile: &PlayerProfile, admin: bool) -> Self {
        Self {
            uid: uid.to_string(),
            username: profile.username.clone(),
            display_name: profile.display_name.clone(),
            avatar: profile.avatar.clone(),
            admin,
            via: if admin { "admin" } else { "player" },
        }
    }

    pub fn studio() -> Self {
        Self {
            uid: "studio-test".into(),
            username: "studio-test".into(),
            display_name: "Studio test".into(),
            avatar: avatars::default_for("studio-test"),
            admin: true,
            via: "studio",
        }
    }

    /// The caller for a function an event started: no player, game-level trust.
    pub fn event(kind: &str) -> Self {
        Self {
            uid: format!("event:{kind}"),
            username: "event".into(),
            display_name: "Event".into(),
            avatar: avatars::default_for("event"),
            admin: true,
            via: "event",
        }
    }

    fn profile(&self) -> PlayerProfile {
        PlayerProfile {
            username: self.username.clone(),
            display_name: self.display_name.clone(),
            avatar: self.avatar.clone(),
        }
    }
}

#[derive(Debug)]
struct HostError {
    code: &'static str,
    message: String,
}

fn host_err(code: &'static str, message: impl Into<String>) -> HostError {
    HostError {
        code,
        message: message.into(),
    }
}

fn bad(message: impl Into<String>) -> HostError {
    host_err("bad_request", message)
}

fn mongo_err(e: mongodb::error::Error) -> HostError {
    use mongodb::error::{ErrorKind, WriteFailure};
    let code = match e.kind.as_ref() {
        ErrorKind::Write(WriteFailure::WriteError(w)) => Some(w.code),
        ErrorKind::Command(c) => Some(c.code),
        ErrorKind::InsertMany(m) => m
            .write_errors
            .as_ref()
            .and_then(|w| w.first())
            .map(|w| w.code),
        _ => None,
    };
    match code {
        Some(11000) => host_err(
            "duplicate_key",
            "A document with this _id already exists in this collection",
        ),
        Some(121) => host_err(
            "doc_too_large",
            format!("Documents are limited to {} KB", MAX_DOC_BYTES / 1024),
        ),
        _ => {
            let msg = match e.kind.as_ref() {
                ErrorKind::Command(c) => c.message.clone(),
                ErrorKind::Write(WriteFailure::WriteError(w)) => w.message.clone(),
                _ => "Database error".into(),
            };
            host_err("db_error", msg)
        }
    }
}

struct Host {
    state: AppState,
    app_id: String,
    caller: Caller,
    /// Set when an event started this call (`{eventId}:{function}`): XP this run
    /// awards is recorded under it, so a retried event pays each award once.
    once_scope: Option<String>,
    /// How many `players.addXp` calls this run made per player, so every award in
    /// a run has its own once-key and a retry, making the same calls, matches them.
    xp_calls: std::sync::Mutex<std::collections::HashMap<String, u32>>,
    /// Studio-only: the MongoDB query (and `explain`) behind each `ctx.db` call,
    /// so builders can see exactly what their code runs. Empty for players.
    trace: std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
}

impl Host {
    fn data(&self) -> Collection<Document> {
        self.state.db.collection(DATA)
    }

    fn quota(&self) -> Collection<Document> {
        self.state.db.collection(QUOTA)
    }

    async fn check_storage(&self) -> Result<(), HostError> {
        let used = self
            .quota()
            .find_one(doc! { "_id": &self.app_id })
            .await
            .map_err(mongo_err)?
            .and_then(|d| d.get_i64("docs").ok())
            .unwrap_or(0);
        if used >= MAX_DOCS_PER_GAME {
            return Err(host_err(
                "storage_full",
                format!(
                    "This game stores the maximum of {MAX_DOCS_PER_GAME} documents; delete some first"
                ),
            ));
        }
        Ok(())
    }

    async fn count_docs(&self, delta: i64) {
        if delta != 0 {
            let _ = self
                .quota()
                .update_one(
                    doc! { "_id": &self.app_id },
                    doc! { "$inc": { "docs": delta } },
                )
                .upsert(true)
                .await;
        }
    }

    /// Whether this run should capture the query trace (Studio only).
    fn tracing(&self) -> bool {
        self.caller.via == "studio"
    }

    /// Records the MongoDB behind one `ctx.db` call so Studio can show it.
    fn trace(&self, entry: Value) {
        if self.tracing()
            && let Ok(mut t) = self.trace.lock()
            && t.len() < MAX_OPS as usize
        {
            t.push(entry);
        }
    }

    /// `explain` for a `find`, summarized. Best-effort: `None` on any error, so a
    /// trace never fails a run.
    async fn explain_find(
        &self,
        filter: &Document,
        projection: &Option<Document>,
        sort: &Option<Document>,
        limit: Option<i64>,
        skip: Option<u64>,
    ) -> Option<Value> {
        if !self.tracing() {
            return None;
        }
        let mut find_cmd = doc! { "find": DATA, "filter": filter.clone() };
        if let Some(p) = projection {
            find_cmd.insert("projection", p.clone());
        }
        if let Some(s) = sort {
            find_cmd.insert("sort", s.clone());
        }
        if let Some(l) = limit {
            find_cmd.insert("limit", l);
        }
        if let Some(s) = skip {
            find_cmd.insert("skip", s as i64);
        }
        self.run_explain(doc! { "explain": find_cmd, "verbosity": "executionStats" })
            .await
    }

    /// `explain` for an aggregation pipeline, summarized. Best-effort.
    async fn explain_pipeline(&self, pipeline: &[Document]) -> Option<Value> {
        if !self.tracing() {
            return None;
        }
        let cmd = doc! {
            "explain": { "aggregate": DATA, "pipeline": pipeline.to_vec(), "cursor": {} },
            "verbosity": "executionStats",
        };
        self.run_explain(cmd).await
    }

    async fn run_explain(&self, cmd: Document) -> Option<Value> {
        let res = self.state.db.run_command(cmd).await.ok()?;
        Some(summarize_explain(&res))
    }

    async fn run(&self, req: Value) -> Result<Value, HostError> {
        let op = req
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        match op.as_str() {
            "rooms.get" => self.room(&req).await,
            "boards.submit" => self.submit_score(&req).await,
            "ai.ask" => self.ask_ai(req).await,
            "players.get" => self.player_card(&req).await,
            "players.addXp" => self.add_xp(&req).await,
            "aggregate" => self.aggregate(&req).await,
            _ => self.collection_op(&op, &req).await,
        }
    }

    async fn collection_op(&self, op: &str, req: &Value) -> Result<Value, HostError> {
        let coll = req.get("coll").and_then(Value::as_str).unwrap_or_default();
        if !valid_name(coll, 64) {
            return Err(bad(
                "Collection names are 1..64 letters, digits, '_' or '-', starting with a letter",
            ));
        }
        let empty = json!({});
        let filter_src = req.get("filter").unwrap_or(&empty);
        let options = req
            .get("options")
            .filter(|o| o.is_object())
            .unwrap_or(&empty);
        let filter = scope_filter(&self.app_id, coll, filter_src).map_err(bad)?;
        let projection =
            translate_projection(options.get("projection").unwrap_or(&Value::Null)).map_err(bad)?;
        let sort = translate_sort(options.get("sort").unwrap_or(&Value::Null)).map_err(bad)?;
        let upsert = options
            .get("upsert")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let data = self.data();

        match op {
            "findOne" => {
                let proj = projection.unwrap_or_else(|| doc! { "d": 1 });
                let sort_doc = sort.unwrap_or_default();
                if self.tracing() {
                    let explain = self
                        .explain_find(
                            &filter,
                            &Some(proj.clone()),
                            &Some(sort_doc.clone()),
                            Some(1),
                            None,
                        )
                        .await;
                    self.trace(trace_find(
                        "findOne", coll, &filter, &proj, &sort_doc, None, None, explain,
                    ));
                }
                let found = data
                    .find_one(filter)
                    .projection(proj)
                    .sort(sort_doc)
                    .await
                    .map_err(mongo_err)?;
                Ok(unwrap_data(found))
            }
            "find" => {
                let limit = options
                    .get("limit")
                    .and_then(Value::as_i64)
                    .unwrap_or(MAX_FIND)
                    .clamp(1, MAX_FIND);
                let skip = options
                    .get("skip")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    .min(MAX_SKIP);
                let proj = projection.unwrap_or_else(|| doc! { "d": 1 });
                let sort_doc = sort.unwrap_or_default();
                if self.tracing() {
                    let explain = self
                        .explain_find(
                            &filter,
                            &Some(proj.clone()),
                            &Some(sort_doc.clone()),
                            Some(limit),
                            Some(skip),
                        )
                        .await;
                    self.trace(trace_find(
                        "find",
                        coll,
                        &filter,
                        &proj,
                        &sort_doc,
                        Some(limit),
                        Some(skip),
                        explain,
                    ));
                }
                let mut cursor = data
                    .find(filter)
                    .projection(proj)
                    .sort(sort_doc)
                    .limit(limit)
                    .skip(skip)
                    .await
                    .map_err(mongo_err)?;
                let mut out = Vec::new();
                while let Some(d) = cursor.try_next().await.map_err(mongo_err)? {
                    out.push(unwrap_data(Some(d)));
                }
                Ok(Value::Array(out))
            }
            "countDocuments" => {
                let limit = options
                    .get("limit")
                    .and_then(Value::as_u64)
                    .unwrap_or(10_000)
                    .clamp(1, 10_000);
                if self.tracing() {
                    self.trace(json!({
                        "op": "countDocuments",
                        "collection": coll,
                        "filter": bson_to_json(&Bson::Document(filter.clone())),
                        "limit": limit,
                    }));
                }
                let n = data
                    .count_documents(filter)
                    .limit(limit)
                    .await
                    .map_err(mongo_err)?;
                Ok(json!(n))
            }
            "insertOne" => {
                let (id, body) =
                    prepare_insert(req.get("doc").unwrap_or(&Value::Null)).map_err(bad)?;
                if self.tracing() {
                    self.trace(json!({
                        "op": "insertOne",
                        "collection": coll,
                        "document": bson_to_json(&Bson::Document(body.clone())),
                    }));
                }
                self.check_storage().await?;
                data.insert_one(doc! {
                    "a": &self.app_id,
                    "c": coll,
                    "d": body,
                    "at": bson_now(),
                })
                .await
                .map_err(mongo_err)?;
                self.count_docs(1).await;
                Ok(json!({ "insertedId": bson_to_json(&id) }))
            }
            "updateOne" | "updateMany" | "findOneAndUpdate" => {
                let mut update =
                    translate_update(req.get("update").unwrap_or(&Value::Null)).map_err(bad)?;
                if upsert {
                    self.check_storage().await?;
                    // An upsert without an _id in the filter would create a document
                    // with no id; give it one, as insertOne does.
                    update.ensure_insert_id(filter_src.get("_id").is_none());
                }
                if self.tracing() {
                    self.trace(json!({
                        "op": op,
                        "collection": coll,
                        "filter": bson_to_json(&Bson::Document(filter.clone())),
                        "update": update.to_trace(),
                        "upsert": upsert,
                    }));
                }
                if op == "findOneAndUpdate" {
                    let before =
                        options.get("returnDocument").and_then(Value::as_str) == Some("before");
                    let existed = if upsert {
                        data.count_documents(filter.clone())
                            .limit(1)
                            .await
                            .map_err(mongo_err)?
                            > 0
                    } else {
                        true
                    };
                    let found = data
                        .find_one_and_update(filter, update)
                        .with_options(
                            FindOneAndUpdateOptions::builder()
                                .upsert(upsert)
                                .sort(sort)
                                .projection(projection.unwrap_or_else(|| doc! { "d": 1 }))
                                .return_document(if before {
                                    ReturnDocument::Before
                                } else {
                                    ReturnDocument::After
                                })
                                .build(),
                        )
                        .await
                        .map_err(mongo_err)?;
                    if !existed {
                        self.count_docs(1).await;
                    }
                    return Ok(unwrap_data(found));
                }
                let res = if op == "updateOne" {
                    data.update_one(filter, update).upsert(upsert).await
                } else {
                    data.update_many(filter, update).upsert(upsert).await
                }
                .map_err(mongo_err)?;
                if res.upserted_id.is_some() {
                    self.count_docs(1).await;
                }
                Ok(json!({
                    "matchedCount": res.matched_count,
                    "modifiedCount": res.modified_count,
                    "upserted": res.upserted_id.is_some(),
                }))
            }
            "deleteOne" | "deleteMany" => {
                if self.tracing() {
                    self.trace(json!({
                        "op": op,
                        "collection": coll,
                        "filter": bson_to_json(&Bson::Document(filter.clone())),
                    }));
                }
                let res = if op == "deleteOne" {
                    data.delete_one(filter).await
                } else {
                    data.delete_many(filter).await
                }
                .map_err(mongo_err)?;
                self.count_docs(-(res.deleted_count as i64)).await;
                Ok(json!({ "deletedCount": res.deleted_count }))
            }
            other => Err(bad(format!("Unknown database operation '{other}'"))),
        }
    }

    /// `db.collection(c).aggregate(pipeline)`: the full aggregation framework over
    /// this game's own documents. The author's stages run against the unwrapped
    /// document (after a scoped `$match` and `$replaceWith: "$d"`), so they write
    /// ordinary MongoDB with no envelope to think about, and can never reach
    /// another game's data or any collection outside `fn_data`.
    async fn aggregate(&self, req: &Value) -> Result<Value, HostError> {
        let coll = req.get("coll").and_then(Value::as_str).unwrap_or_default();
        if !valid_name(coll, 64) {
            return Err(bad(
                "Collection names are 1..64 letters, digits, '_' or '-', starting with a letter",
            ));
        }
        let stages = req
            .get("pipeline")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("aggregate(pipeline) takes an array of stages"))?;
        if stages.len() > MAX_PIPELINE_STAGES {
            return Err(bad(format!(
                "An aggregation has at most {MAX_PIPELINE_STAGES} stages"
            )));
        }
        validate_agg_stages(stages).map_err(bad)?;
        let mut pipeline = vec![
            doc! { "$match": { "a": &self.app_id, "c": coll } },
            doc! { "$replaceWith": "$d" },
        ];
        for stage in stages {
            pipeline.push(
                json_to_bson(stage)
                    .as_document()
                    .cloned()
                    .ok_or_else(|| bad("Each pipeline stage is an object"))?,
            );
        }
        pipeline.push(doc! { "$limit": MAX_FIND });

        if self.tracing() {
            let explain = self.explain_pipeline(&pipeline).await;
            // Show the builder their own stages; the `$match`/`$replaceWith`/
            // `$limit` wrapper that scopes the pipeline to this game is noise
            // (and leaks the storage envelope), so flag it instead of printing it.
            self.trace(json!({
                "op": "aggregate",
                "collection": coll,
                "pipeline": stages,
                "scoped": true,
                "explain": explain,
            }));
        }
        let mut cursor = self
            .data()
            .aggregate(pipeline)
            .max_time(self.state.cfg.fn_timeout)
            .allow_disk_use(false)
            .await
            .map_err(mongo_err)?;
        let mut out = Vec::new();
        while let Some(d) = cursor.try_next().await.map_err(mongo_err)? {
            out.push(bson_to_json(&Bson::Document(d)));
        }
        Ok(Value::Array(out))
    }

    /// A room in this game, with its full state (functions are the game's own code).
    async fn room(&self, req: &Value) -> Result<Value, HostError> {
        let code = req
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_uppercase();
        if code.is_empty() || code.len() > 16 {
            return Err(bad("rooms.get(code) takes a room code"));
        }
        let found = self
            .state
            .db
            .collection::<Document>(routing::ROOMS)
            .find_one(doc! { "_id": routing::room_id(&self.app_id, &code) })
            .await
            .map_err(mongo_err)?;
        Ok(found.map_or(Value::Null, |mut d| {
            for key in ["_id", "vault", "expiresAt", "appPk", "instanceId"] {
                d.remove(key);
            }
            bson_to_json(&Bson::Document(d))
        }))
    }

    fn target_player(&self, req: &Value, what: &str) -> Result<String, HostError> {
        req.get("userId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|u| !u.is_empty() && u.len() <= 128)
            .map(str::to_string)
            .ok_or_else(|| bad(format!("{what} takes a player's userId")))
    }

    /// A player's card in this game (name, avatar, xp, level), or null.
    async fn player_card(&self, req: &Value) -> Result<Value, HostError> {
        let uid = self.target_player(req, "players.get(userId)")?;
        Ok(profiles::card(&self.state, &self.app_id, &uid)
            .await
            .map_err(mongo_err)?
            .unwrap_or(Value::Null))
    }

    /// Adds XP to a player's card; their level follows. Everyone watching the
    /// game's profiles (the drop-in profile chip does) sees it live.
    async fn add_xp(&self, req: &Value) -> Result<Value, HostError> {
        let uid = self.target_player(req, "players.addXp(userId, amount)")?;
        let amount = req
            .get("amount")
            .and_then(Value::as_f64)
            .filter(|a| a.fract() == 0.0 && *a >= 1.0 && *a <= MAX_XP_PER_CALL as f64)
            .ok_or_else(|| {
                bad(format!(
                    "XP must be a whole number from 1 to {MAX_XP_PER_CALL}"
                ))
            })? as i64;
        let no_player = || host_err("no_player", format!("No player '{uid}' in this game"));
        let Some(scope) = &self.once_scope else {
            let (xp, level, before) =
                profiles::add_xp(&self.state, &self.app_id, &uid, amount, None)
                    .await
                    .map_err(mongo_err)?
                    .ok_or_else(no_player)?;
            return Ok(json!({
                "userId": uid, "xp": xp, "level": level, "gained": amount, "leveledUp": level > before,
            }));
        };
        let n = {
            let mut calls = self.xp_calls.lock().unwrap_or_else(|e| e.into_inner());
            let count = calls.entry(uid.clone()).or_insert(0);
            *count += 1;
            *count
        };
        let marker = format!("{}:{scope}:xp:{uid}:{n}", self.app_id);
        // The once-marker and the XP commit together: a retry either finds both
        // (and pays nothing) or neither (and pays).
        let mut tries = 0;
        let (xp, level, before) = loop {
            tries += 1;
            let attempt: Result<Option<(i64, i64, i64)>, mongodb::error::Error> = async {
                let mut session = self.state.db.client().start_session().await?;
                session.start_transaction().await?;
                self.state
                    .db
                    .collection::<Document>(ONCE)
                    .insert_one(doc! {
                        "_id": &marker,
                        "expiresAt": bson_after(Duration::from_secs(3 * 86_400)),
                    })
                    .session(&mut session)
                    .await?;
                let paid =
                    profiles::add_xp(&self.state, &self.app_id, &uid, amount, Some(&mut session))
                        .await?;
                if paid.is_none() {
                    session.abort_transaction().await?;
                    return Ok(None);
                }
                events::commit(&mut session).await?;
                Ok(paid)
            }
            .await;
            match attempt {
                Err(e) if events::is_transient(&e) && tries < 4 => continue,
                Err(e) => {
                    let e = mongo_err(e);
                    if e.code != "duplicate_key" {
                        return Err(e);
                    }
                    // An earlier try of this event already paid this award.
                    let card = profiles::card(&self.state, &self.app_id, &uid)
                        .await
                        .map_err(mongo_err)?
                        .unwrap_or(Value::Null);
                    return Ok(json!({
                        "userId": uid, "xp": card["xp"], "level": card["level"],
                        "gained": 0, "leveledUp": false, "repeat": true,
                    }));
                }
                Ok(None) => return Err(no_player()),
                Ok(Some(paid)) => break paid,
            }
        };
        Ok(json!({
            "userId": uid, "xp": xp, "level": level, "gained": amount, "leveledUp": level > before,
        }))
    }

    /// A model call billed to this game and the calling player, like `mDash.ai.ask`.
    async fn ask_ai(&self, mut req: Value) -> Result<Value, HostError> {
        if let Some(obj) = req.as_object_mut() {
            obj.remove("op");
        }
        let ask: crate::ai::AskReq = serde_json::from_value(req).map_err(|e| {
            bad(format!(
                "ai.ask(prompt, {{ system, schema, json, temperature, maxTokens }}): {e}"
            ))
        })?;
        crate::ai::ask(&self.state, &self.app_id, &self.caller.uid, &ask)
            .await
            .map_err(|e| HostError {
                code: e.code,
                message: e.message,
            })
    }

    /// Records a score as a trusted server write, so `writer: "server"` boards
    /// accept it. Defaults to the caller; `for` names another player.
    async fn submit_score(&self, req: &Value) -> Result<Value, HostError> {
        let board = req.get("board").and_then(Value::as_str).unwrap_or_default();
        if !valid_name(board, 64) {
            return Err(bad(
                "boards.submit(board, score) takes a board name of letters, digits, '_' or '-'",
            ));
        }
        let score = req
            .get("score")
            .and_then(Value::as_f64)
            .ok_or_else(|| bad("Score must be a number"))?;
        let target = match req.get("for").and_then(Value::as_str) {
            Some(uid) if !uid.trim().is_empty() => uid.trim().to_string(),
            _ if matches!(self.caller.via, "studio" | "event") => {
                return Err(bad(
                    "This call has no player: pass { for: userId } to boards.submit",
                ));
            }
            _ => self.caller.uid.clone(),
        };
        let profile = if target == self.caller.uid {
            self.caller.profile()
        } else {
            let card = profiles::lookup(&self.state, &self.app_id, &target)
                .await
                .ok_or_else(|| bad(format!("No player '{target}' in this game")))?;
            PlayerProfile {
                username: card.username,
                display_name: card.display_name,
                avatar: card.avatar,
            }
        };
        // Scores posted by an event's function raise no events of their own.
        let out = boards::submit_score(
            &self.state,
            &self.app_id,
            true,
            self.caller.via != "event",
            &target,
            &profile,
            board,
            boards::SubmitScoreReq {
                score,
                meta: req.get("meta").filter(|m| !m.is_null()).cloned(),
                user_id: Some(target.clone()),
                username: None,
                display_name: None,
            },
        )
        .await
        .map_err(|e| host_err("board_error", e.message))?;
        Ok(json!({
            "rank": out["rank"],
            "improved": out["improved"],
            "score": out["entry"]["score"],
        }))
    }
}

// ---------------------------------------------------------------------------
// The JavaScript sandbox
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum Failure {
    /// The function threw (or a ctx call failed and it didn't catch it).
    Thrown {
        message: String,
        code: Option<String>,
    },
    Timeout,
    Limit(String),
    /// The source doesn't compile or doesn't export a function.
    Invalid(String),
}

pub struct Outcome {
    pub result: Result<Value, Failure>,
    pub logs: Vec<String>,
    pub ops: u32,
    pub ms: u64,
    /// The MongoDB queries this run made, captured for Studio only.
    pub queries: Vec<Value>,
}

impl Outcome {
    /// A call that was refused before it ran.
    pub fn failed(f: Failure) -> Self {
        Self {
            result: Err(f),
            logs: Vec::new(),
            ops: 0,
            ms: 0,
            queries: Vec::new(),
        }
    }
}

/// What `ctx.db` and friends call into; `None` while not armed (module top level).
type HostFn = Box<dyn FnMut(&str) -> String>;

fn caught_to_failure(e: CaughtError<'_>, timed_out: bool) -> Failure {
    if timed_out {
        return Failure::Timeout;
    }
    let (message, code) = match &e {
        CaughtError::Exception(ex) => (
            ex.message().unwrap_or_else(|| "Error".into()),
            ex.as_object()
                .get::<_, Option<String>>("code")
                .ok()
                .flatten(),
        ),
        CaughtError::Value(v) => (
            v.as_string()
                .and_then(|s| s.to_string().ok())
                .unwrap_or_else(|| "The function threw a non-Error value".into()),
            None,
        ),
        CaughtError::Error(rquickjs::Error::WouldBlock) => {
            return Failure::Invalid(
                "The function's promise never settled (functions have no timers or network to wait on)"
                    .into(),
            );
        }
        CaughtError::Error(err) => (err.to_string(), None),
    };
    let lower = message.to_ascii_lowercase();
    if lower.contains("out of memory") {
        return Failure::Limit(format!(
            "The function ran out of memory ({} MB)",
            MEMORY_LIMIT / (1024 * 1024)
        ));
    }
    if lower.contains("interrupted") {
        return Failure::Timeout;
    }
    if lower.contains("stack overflow") || lower.contains("maximum call stack") {
        return Failure::Limit("The function recursed too deeply".into());
    }
    Failure::Thrown { message, code }
}

/// Runs `source`'s default export with `input` (JSON) in a fresh sandbox.
/// `host` is None for deploy checks, which only evaluate the module.
fn run_js(
    source: &str,
    input: &str,
    deadline: Rc<Cell<Instant>>,
    host: Option<HostFn>,
) -> (Result<Value, Failure>, Vec<String>) {
    let logs = Rc::new(RefCell::new(Vec::<String>::new()));
    let result = run_js_inner(source, input, deadline, host, logs.clone());
    let logs = logs.borrow().clone();
    (result, logs)
}

fn run_js_inner(
    source: &str,
    input: &str,
    deadline: Rc<Cell<Instant>>,
    host: Option<HostFn>,
    logs: Rc<RefCell<Vec<String>>>,
) -> Result<Value, Failure> {
    let internal = |e: rquickjs::Error| Failure::Invalid(format!("Sandbox error: {e}"));
    let rt = Runtime::new().map_err(internal)?;
    rt.set_memory_limit(MEMORY_LIMIT);
    rt.set_max_stack_size(STACK_LIMIT);
    let timed_out = Rc::new(Cell::new(false));
    let flag = timed_out.clone();
    rt.set_interrupt_handler(Some(Box::new(move || {
        let over = Instant::now() >= deadline.get();
        if over {
            flag.set(true);
        }
        over
    })));
    let context = Context::full(&rt).map_err(internal)?;
    let run_host = host.is_some();
    let host = Rc::new(RefCell::new(host));
    let armed = Rc::new(Cell::new(false));

    context.with(|ctx| -> Result<Value, Failure> {
        let globals = ctx.globals();
        let (h, a) = (host.clone(), armed.clone());
        let host_fn = Function::new(ctx.clone(), move |req: String| -> String {
            if !a.get() {
                return json!({ "ok": false, "code": "not_ready", "error": "ctx is only usable inside the function" }).to_string();
            }
            match h.borrow_mut().as_mut() {
                Some(f) => f(&req),
                None => json!({ "ok": false, "code": "not_ready", "error": "No host" }).to_string(),
            }
        })
        .map_err(internal)?;
        let sink = logs.clone();
        let log_fn = Function::new(ctx.clone(), move |line: String| {
            let mut logs = sink.borrow_mut();
            if logs.len() < MAX_LOG_LINES {
                logs.push(line.chars().take(MAX_LOG_LINE).collect());
            }
        })
        .map_err(internal)?;
        globals.set("__mdash_host", host_fn).map_err(internal)?;
        globals.set("__mdash_log", log_fn).map_err(internal)?;
        ctx.eval::<(), _>(PRELUDE).map_err(internal)?;
        let runner: Function = globals.get("__mdash_run").map_err(internal)?;
        globals.remove("__mdash_run").map_err(internal)?;

        let failed = |e: CaughtError<'_>| caught_to_failure(e, timed_out.get());
        let declared = Module::declare(ctx.clone(), "function.js", source)
            .catch(&ctx)
            .map_err(|e| match failed(e) {
                Failure::Thrown { message, .. } => Failure::Invalid(message),
                other => other,
            })?;
        let (module, done) = declared.eval().catch(&ctx).map_err(failed)?;
        done.finish::<()>().catch(&ctx).map_err(failed)?;
        let main: Option<Function> = module.get("default").catch(&ctx).map_err(failed)?;
        let main = main.ok_or_else(|| {
            Failure::Invalid(
                "Export your function: export default async function ({ user, args, db }) { … }"
                    .into(),
            )
        })?;
        if !run_host {
            let on: Option<rquickjs::Value> = module.get("on").catch(&ctx).map_err(failed)?;
            let on = match on {
                None => Value::Null,
                Some(v) if v.is_undefined() => Value::Null,
                Some(v) => match ctx.json_stringify(v).catch(&ctx).map_err(failed)? {
                    Some(text) => serde_json::from_str(&text.to_string().map_err(internal)?)
                        .unwrap_or(Value::Null),
                    None => Value::Null,
                },
            };
            return Ok(on);
        }

        armed.set(true);
        let promise: Promise = runner
            .call((main, input.to_string()))
            .catch(&ctx)
            .map_err(failed)?;
        let out: String = promise.finish().catch(&ctx).map_err(failed)?;
        armed.set(false);
        if out.len() > MAX_RESULT_BYTES {
            return Err(Failure::Limit(format!(
                "The function's result is larger than {} KB",
                MAX_RESULT_BYTES / 1024
            )));
        }
        serde_json::from_str(&out).map_err(|e| Failure::Invalid(format!("Bad result: {e}")))
    })
}

/// Compiles and evaluates a function's module (without calling it) so syntax
/// errors and a missing default export fail at deploy time. Returns the events
/// the module's `on` export subscribes to.
pub async fn check_source(source: String) -> Result<Vec<String>, String> {
    let checked = tokio::task::spawn_blocking(move || {
        run_js(
            &source,
            "null",
            Rc::new(Cell::new(Instant::now() + DEPLOY_CHECK_TIME)),
            None,
        )
        .0
    })
    .await
    .map_err(|e| format!("Check failed: {e}"))?;
    match checked {
        Ok(on) => parse_on(&on),
        Err(Failure::Invalid(m)) | Err(Failure::Limit(m)) => Err(m),
        Err(Failure::Thrown { message, .. }) => {
            Err(format!("The module threw while loading: {message}"))
        }
        Err(Failure::Timeout) => Err("The module's top-level code never finished".into()),
    }
}

/// `export const on = "room.end"` or an array of event types.
fn parse_on(on: &Value) -> Result<Vec<String>, String> {
    let list: Vec<&Value> = match on {
        Value::Null => return Ok(Vec::new()),
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    let mut out = Vec::new();
    for item in list {
        match item.as_str() {
            Some(t) if events::TYPES.contains(&t) => {
                if !out.iter().any(|o| o == t) {
                    out.push(t.to_string());
                }
            }
            _ => {
                return Err(format!(
                    "export const on = … must name events: {}",
                    events::TYPES.join(", ")
                ));
            }
        }
    }
    Ok(out)
}

/// The event an event-triggered run receives, and the scope its once-only
/// writes (`players.addXp`) are recorded under: `{event.id}:{function}`.
pub struct EventRun {
    pub event: Value,
    pub scope: String,
}

/// Runs `source` for `caller` with the game's ctx. Budget, deadline, and the
/// database bridge are enforced here, on a blocking thread.
pub async fn execute(
    state: &AppState,
    app_id: &str,
    source: String,
    caller: Caller,
    args: Value,
    event: Option<EventRun>,
) -> Result<Outcome, ApiError> {
    if serde_json::to_vec(&args).map(|b| b.len()).unwrap_or(0) > MAX_ARGS_BYTES {
        return Err(ApiError::bad_request("Function args exceed 8 KB"));
    }
    let permit = tokio::time::timeout(
        Duration::from_secs(3),
        state.fn_permits.clone().acquire_owned(),
    )
    .await
    .map_err(|_| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "fn_busy",
            "Server functions are busy; retry shortly",
        )
    })?
    .map_err(|_| ApiError::internal("Function executor unavailable"))?;

    let user = if caller.via == "event" {
        Value::Null
    } else {
        json!({
            "id": caller.uid,
            "username": caller.username,
            "displayName": caller.display_name,
            "avatar": caller.avatar,
        })
    };
    let (event, once_scope) = match event {
        Some(run) => (run.event, Some(run.scope)),
        None => (Value::Null, None),
    };
    let input = json!({
        "user": user,
        "args": args,
        "game": { "id": app_id },
        "event": event,
    })
    .to_string();
    let started = Instant::now();
    let first_deadline = started + state.cfg.fn_timeout;
    let handle = tokio::runtime::Handle::current();
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let host = Host {
        state: state.clone(),
        app_id: app_id.to_string(),
        caller,
        once_scope,
        xp_calls: Default::default(),
        trace: std::sync::Arc::clone(&trace),
    };
    let ops = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let counter = ops.clone();

    let (result, logs) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let deadline = Rc::new(Cell::new(first_deadline));
        let clock = deadline.clone();
        let mut ai_calls = 0u32;
        let mut ai_waited = Duration::ZERO;
        let bridge: HostFn = Box::new(move |req: &str| {
            let reply = |r: Result<Value, HostError>| match r {
                Ok(value) => json!({ "ok": true, "value": value }).to_string(),
                Err(e) => json!({ "ok": false, "code": e.code, "error": e.message }).to_string(),
            };
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            if n > MAX_OPS {
                return reply(Err(host_err(
                    "fn_limit",
                    format!("A function call can make at most {MAX_OPS} ctx calls"),
                )));
            }
            let remaining = clock.get().saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return reply(Err(host_err("fn_timeout", "Out of time")));
            }
            let parsed: Value = match serde_json::from_str(req) {
                Ok(v) => v,
                Err(_) => return reply(Err(bad("Malformed request"))),
            };
            if parsed.get("op").and_then(Value::as_str) == Some("ai.ask") {
                ai_calls += 1;
                let budget = MAX_AI_WAIT.saturating_sub(ai_waited);
                if ai_calls > MAX_AI_CALLS || budget.is_zero() {
                    return reply(Err(host_err(
                        "fn_limit",
                        format!("A function call can make at most {MAX_AI_CALLS} ai.ask calls"),
                    )));
                }
                // The model's thinking time is added back to the function's clock.
                let asked = Instant::now();
                let out = handle
                    .block_on(tokio::time::timeout(budget, host.run(parsed)))
                    .unwrap_or_else(|_| Err(host_err("ai_unavailable", "The AI took too long")));
                let waited = asked.elapsed();
                ai_waited += waited;
                clock.set(clock.get() + waited);
                return reply(out);
            }
            let out = handle
                .block_on(tokio::time::timeout(remaining, host.run(parsed)))
                .unwrap_or_else(|_| Err(host_err("fn_timeout", "Out of time")));
            reply(out)
        });
        run_js(&source, &input, deadline, Some(bridge))
    })
    .await
    .map_err(|e| ApiError::internal(format!("Function executor failed: {e}")))?;

    let queries = trace.lock().map(|t| t.clone()).unwrap_or_default();
    Ok(Outcome {
        result,
        logs,
        ops: ops.load(std::sync::atomic::Ordering::Relaxed).min(MAX_OPS),
        ms: started.elapsed().as_millis() as u64,
        queries,
    })
}

// ---------------------------------------------------------------------------
// Storage, logs, and invocation
// ---------------------------------------------------------------------------

fn functions(state: &AppState) -> Collection<Document> {
    state.db.collection(FUNCTIONS)
}

fn fn_wire(d: &Document, with_source: bool) -> Value {
    let mut out = json!({
        "name": d.get_str("name").unwrap_or_default(),
        "access": d.get_str("access").unwrap_or("player"),
        "sha256": d.get_str("sha256").unwrap_or_default(),
        "bytes": d.get_str("source").map(str::len).unwrap_or(0),
        "updatedAt": d.get_datetime("updatedAt").ok().and_then(|t| t.try_to_rfc3339_string().ok()),
    });
    let on = stored_on(d);
    if let Some(first) = on.first() {
        out["sampleEvent"] = events::sample(first);
    }
    out["on"] = json!(on);
    if with_source {
        out["source"] = json!(d.get_str("source").unwrap_or_default());
    }
    out
}

fn stored_on(d: &Document) -> Vec<String> {
    d.get_array("on")
        .map(|a| {
            a.iter()
                .filter_map(|t| t.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

pub async fn deploy(
    state: &AppState,
    app_id: &str,
    name: &str,
    source: String,
    access: Option<String>,
) -> Result<Value, ApiError> {
    let name = validate_fn_name(name)?;
    let access = access.unwrap_or_else(|| "player".into());
    if !matches!(access.as_str(), "player" | "admin") {
        return Err(ApiError::bad_request(
            "access must be 'player' (players can call it) or 'admin'",
        ));
    }
    if source.trim().is_empty() || source.len() > MAX_SOURCE_BYTES {
        return Err(ApiError::bad_request(
            "Function source must be 1 byte to 64 KB",
        ));
    }
    let on = check_source(source.clone())
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, "invalid_function", e))?;
    let coll = functions(state);
    let exists = coll
        .count_documents(doc! { "appId": app_id, "name": &name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        > 0;
    if !exists
        && coll
            .count_documents(doc! { "appId": app_id })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            >= MAX_FUNCTIONS
    {
        return Err(ApiError::bad_request(format!(
            "A game can have at most {MAX_FUNCTIONS} functions"
        )));
    }
    let now = bson_now();
    let sha = hex::encode(Sha256::digest(source.as_bytes()));
    let saved = coll
        .find_one_and_update(
            doc! { "appId": app_id, "name": &name },
            doc! {
                "$set": { "source": &source, "access": &access, "on": &on, "sha256": &sha, "updatedAt": now },
                "$setOnInsert": { "createdAt": now },
            },
        )
        .upsert(true)
        .return_document(ReturnDocument::After)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::internal("Function was not saved"))?;
    events::forget(state, app_id).await;
    Ok(fn_wire(&saved, true))
}

/// Installs a template under its own name unless the game already has a
/// function by that name (the game's own version always wins). Returns whether
/// it was installed. One upsert, so two servers racing install it once.
pub async fn install_template(
    state: &AppState,
    app_id: &str,
    name: &str,
) -> Result<bool, ApiError> {
    let (_, access, _, _, source) = TEMPLATES
        .iter()
        .find(|t| t.0 == name)
        .ok_or_else(|| ApiError::internal(format!("No function template '{name}'")))?;
    let on = check_source(source.to_string())
        .await
        .map_err(|e| ApiError::internal(format!("Template {name}: {e}")))?;
    let coll = functions(state);
    if coll
        .count_documents(doc! { "appId": app_id })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        >= MAX_FUNCTIONS
    {
        return Ok(false);
    }
    let now = bson_now();
    let res = coll
        .update_one(
            doc! { "appId": app_id, "name": name },
            doc! { "$setOnInsert": {
                "source": *source,
                "access": *access,
                "on": &on,
                "sha256": hex::encode(Sha256::digest(source.as_bytes())),
                "createdAt": now,
                "updatedAt": now,
            } },
        )
        .upsert(true)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    events::forget(state, app_id).await;
    Ok(res.upserted_id.is_some())
}

pub async fn list(state: &AppState, app_id: &str) -> Result<Vec<Value>, ApiError> {
    let mut cursor = functions(state)
        .find(doc! { "appId": app_id })
        .sort(doc! { "name": 1 })
        .limit(MAX_FUNCTIONS as i64)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(d) = cursor
        .try_next()
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        out.push(fn_wire(&d, true));
    }
    Ok(out)
}

pub async fn remove(state: &AppState, app_id: &str, name: &str) -> Result<bool, ApiError> {
    let name = validate_fn_name(name)?;
    let res = functions(state)
        .delete_one(doc! { "appId": app_id, "name": &name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    events::forget(state, app_id).await;
    Ok(res.deleted_count > 0)
}

/// A deployed function's source and the events it listens for, for the event worker.
/// `Ok(None)` means the function no longer exists.
pub async fn load_source(
    state: &AppState,
    app_id: &str,
    name: &str,
) -> mongodb::error::Result<Option<(String, Vec<String>)>> {
    Ok(functions(state)
        .find_one(doc! { "appId": app_id, "name": name })
        .await?
        .map(|found| {
            (
                found.get_str("source").unwrap_or_default().to_string(),
                stored_on(&found),
            )
        }))
}

async fn load(
    state: &AppState,
    app_id: &str,
    name: &str,
) -> Result<(String, String, Vec<String>), ApiError> {
    let name = validate_fn_name(name)?;
    let found = functions(state)
        .find_one(doc! { "appId": app_id, "name": &name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::NOT_FOUND,
                "fn_not_found",
                format!("No function named '{name}' (deploy it in Studio → ⚡ Functions)"),
            )
        })?;
    Ok((
        found.get_str("source").unwrap_or_default().to_string(),
        found.get_str("access").unwrap_or("player").to_string(),
        stored_on(&found),
    ))
}

fn failure_wire(f: &Failure) -> (&'static str, String, Option<String>) {
    match f {
        Failure::Thrown { message, code } => ("fn_error", message.clone(), code.clone()),
        Failure::Timeout => ("fn_timeout", "The function ran out of time".into(), None),
        Failure::Limit(m) => ("fn_limit", m.clone(), None),
        Failure::Invalid(m) => ("fn_invalid", m.clone(), None),
    }
}

/// The outcome as Studio shows it.
pub fn outcome_wire(o: &Outcome) -> Value {
    match &o.result {
        Ok(v) => {
            json!({ "ok": true, "result": v, "logs": o.logs, "ops": o.ops, "ms": o.ms, "queries": o.queries })
        }
        Err(f) => {
            let (kind, message, code) = failure_wire(f);
            json!({ "ok": false, "kind": kind, "error": message, "code": code, "logs": o.logs, "ops": o.ops, "ms": o.ms, "queries": o.queries })
        }
    }
}

pub fn record(state: &AppState, app_id: &str, name: &str, caller: &Caller, o: &Outcome) {
    let (ok, error, code) = match &o.result {
        Ok(_) => (true, None, None),
        Err(f) => {
            let (kind, message, code) = failure_wire(f);
            (
                false,
                Some(message),
                Some(code.unwrap_or_else(|| kind.into())),
            )
        }
    };
    let entry = doc! {
        "appId": app_id,
        "name": name,
        "at": bson_now(),
        "ms": o.ms as i64,
        "ops": o.ops as i32,
        "ok": ok,
        "error": error,
        "code": code,
        "logs": o.logs.clone(),
        "caller": &caller.uid,
        "via": caller.via,
        "expiresAt": bson_after(LOG_TTL),
    };
    let coll: Collection<Document> = state.db.collection(LOGS);
    tokio::spawn(async move {
        let _ = coll.insert_one(entry).await;
    });
}

pub async fn recent_logs(
    state: &AppState,
    app_id: &str,
    name: Option<&str>,
) -> Result<Vec<Value>, ApiError> {
    let mut filter = doc! { "appId": app_id };
    if let Some(n) = name.filter(|n| !n.is_empty()) {
        filter.insert("name", validate_fn_name(n)?);
    }
    let mut cursor = state
        .db
        .collection::<Document>(LOGS)
        .find(filter)
        .sort(doc! { "at": -1 })
        .limit(50)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(mut d) = cursor
        .try_next()
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        for key in ["_id", "appId", "expiresAt"] {
            d.remove(key);
        }
        out.push(bson_to_json(&Bson::Document(d)));
    }
    Ok(out)
}

/// A player (or game admin) calling a deployed function.
pub async fn invoke(
    state: &AppState,
    app_id: &str,
    name: &str,
    caller: Caller,
    args: Value,
) -> Result<Value, ApiError> {
    if !state
        .limiter
        .allow(&format!("fn:{app_id}:{}", caller.uid), 20.0, 5.0)
    {
        return Err(ApiError::too_many("Function rate limit exceeded"));
    }
    let (source, access, on) = load(state, app_id, name).await?;
    if !on.is_empty() {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "fn_event_only",
            format!(
                "'{name}' runs on {} events; it can't be called directly",
                on.join(" and ")
            ),
        ));
    }
    if access == "admin" && !caller.admin {
        return Err(ApiError::forbidden(format!(
            "'{name}' is admin-only; players can't call it"
        )));
    }
    if take_daily_quota(state, &format!("fn:{app_id}"), state.cfg.fn_app_daily_cap)
        .await?
        .is_none()
    {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "fn_quota",
            "This game has used today's server function calls",
        ));
    }
    let outcome = execute(state, app_id, source, caller.clone(), args, None).await?;
    record(state, app_id, name, &caller, &outcome);
    match outcome.result {
        Ok(result) => Ok(result),
        Err(f) => {
            let (kind, message, code) = failure_wire(&f);
            let status = match f {
                Failure::Thrown { .. } | Failure::Limit(_) => StatusCode::UNPROCESSABLE_ENTITY,
                Failure::Timeout => StatusCode::GATEWAY_TIMEOUT,
                Failure::Invalid(_) => StatusCode::INTERNAL_SERVER_ERROR,
            };
            Err(ApiError::new(status, kind, message).with_data(json!({ "code": code })))
        }
    }
}

#[derive(Deserialize)]
pub struct InvokeReq {
    #[serde(default)]
    pub args: Value,
}

pub async fn post_invoke(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(name): Path<String>,
    Json(req): Json<InvokeReq>,
) -> Result<Json<Value>, ApiError> {
    let caller = Caller::player(&player.uid, &profile, player.is_privileged());
    let result = invoke(&state, &player.app_id, &name, caller, req.args).await?;
    Ok(Json(json!({ "result": result })))
}

fn require_admin(admin: bool) -> Result<(), ApiError> {
    if admin {
        Ok(())
    } else {
        Err(ApiError::forbidden(
            "Only game admin/owner roles can manage functions",
        ))
    }
}

pub async fn put_function(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(name): Path<String>,
    Json(req): Json<DeployReq>,
) -> Result<Json<Value>, ApiError> {
    require_admin(player.is_privileged())?;
    Ok(Json(
        deploy(&state, &player.app_id, &name, req.source, req.access).await?,
    ))
}

pub async fn get_function(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(player.is_privileged())?;
    let name = validate_fn_name(&name)?;
    let found = functions(&state)
        .find_one(doc! { "appId": &player.app_id, "name": &name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found(format!("No function named '{name}'")))?;
    Ok(Json(fn_wire(&found, true)))
}

pub async fn delete_function(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    require_admin(player.is_privileged())?;
    let deleted = remove(&state, &player.app_id, &name).await?;
    Ok(Json(json!({ "deleted": deleted })))
}

#[derive(Deserialize)]
pub struct DeployReq {
    pub source: String,
    pub access: Option<String>,
}

#[derive(Deserialize)]
pub struct StudioRunReq {
    #[serde(default)]
    pub args: Value,
    /// Run this draft instead of the deployed source.
    pub source: Option<String>,
}

/// Studio's Run button: the deployed function or an unsaved draft, as a test
/// player, against the game's real data. Returns the outcome with its logs.
pub async fn studio_run(
    state: &AppState,
    app_id: &str,
    name: &str,
    req: StudioRunReq,
) -> Result<Value, ApiError> {
    let name = validate_fn_name(name)?;
    let (source, on) = match req.source {
        Some(s) if !s.trim().is_empty() => {
            if s.len() > MAX_SOURCE_BYTES {
                return Err(ApiError::bad_request("Function source exceeds 64 KB"));
            }
            // A draft that doesn't load fails in execute with the same message.
            let on = check_source(s.clone()).await.unwrap_or_default();
            (s, on)
        }
        _ => {
            let (source, _, on) = load(state, app_id, &name).await?;
            (source, on)
        }
    };
    let caller = Caller::studio();
    // An event function's Run box holds the event to replay.
    let (args, event) = match on.first() {
        None => (req.args, None),
        Some(kind) => {
            let mut event = match req.args {
                Value::Object(o) => Value::Object(o),
                _ => events::sample(kind),
            };
            if event.get("id").and_then(Value::as_str).is_none() {
                event["id"] = json!(format!("studio:{}", ObjectId::new().to_hex()));
            }
            if event.get("type").and_then(Value::as_str).is_none() {
                event["type"] = json!(kind);
            }
            let scope = format!("{}:{name}", event["id"].as_str().unwrap_or_default());
            (Value::Null, Some(EventRun { event, scope }))
        }
    };
    let outcome = execute(state, app_id, source, caller.clone(), args, event).await?;
    record(state, app_id, &name, &caller, &outcome);
    Ok(outcome_wire(&outcome))
}

#[derive(Deserialize)]
pub struct StudioQueryReq {
    pub collection: String,
    /// "find" (default), "findOne", "countDocuments", or "aggregate".
    pub op: Option<String>,
    #[serde(default)]
    pub filter: Value,
    #[serde(default)]
    pub pipeline: Value,
    #[serde(default)]
    pub options: Value,
}

/// Studio's MongoDB playground: runs one read-only query against the game's data
/// and returns the result together with the exact MongoDB it ran and its
/// `explain` summary, so builders can see and learn the query language. Writes
/// are not possible here; it only reads.
pub async fn studio_query(
    state: &AppState,
    app_id: &str,
    req: StudioQueryReq,
) -> Result<Value, ApiError> {
    let op = req.op.as_deref().unwrap_or("find");
    if !matches!(op, "find" | "findOne" | "countDocuments" | "aggregate") {
        return Err(ApiError::bad_request(
            "op must be find, findOne, countDocuments, or aggregate",
        ));
    }
    if !valid_name(req.collection.trim(), 64) {
        return Err(ApiError::bad_request(
            "collection is 1..64 letters, digits, '_' or '-', starting with a letter",
        ));
    }
    let trace = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let host = Host {
        state: state.clone(),
        app_id: app_id.to_string(),
        caller: Caller::studio(),
        once_scope: None,
        xp_calls: Default::default(),
        trace: std::sync::Arc::clone(&trace),
    };
    let msg = if op == "aggregate" {
        json!({ "op": "aggregate", "coll": req.collection, "pipeline": req.pipeline })
    } else {
        json!({ "op": op, "coll": req.collection, "filter": req.filter, "options": req.options })
    };
    let started = Instant::now();
    let out = host.run(msg).await;
    let ms = started.elapsed().as_millis() as u64;
    let queries = trace.lock().map(|t| t.clone()).unwrap_or_default();
    Ok(match out {
        Ok(result) => json!({ "ok": true, "result": result, "ms": ms, "queries": queries }),
        Err(e) => {
            json!({ "ok": false, "error": e.message, "code": e.code, "ms": ms, "queries": queries })
        }
    })
}

/// Lists the collection names this game has actually written to, so the Studio
/// playground can offer a real dropdown instead of a blank text box. Backed by
/// `db.fn_data.distinct("c", { a: <appId> })`.
pub async fn studio_collections(state: &AppState, app_id: &str) -> Result<Value, ApiError> {
    let values = state
        .db
        .collection::<Document>(DATA)
        .distinct("c", doc! { "a": app_id })
        .await
        .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, "mongo_error", e.to_string()))?;
    let mut names: Vec<String> = values
        .into_iter()
        .filter_map(|b| b.as_str().map(str::to_string))
        .collect();
    names.sort();
    names.dedup();
    Ok(json!({ "collections": names }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(source: &str, ms: u64) -> Result<Value, Failure> {
        let host: HostFn = Box::new(|req: &str| {
            let v: Value = serde_json::from_str(req).unwrap();
            json!({ "ok": true, "value": { "echo": v } }).to_string()
        });
        run_js(
            source,
            r#"{"user":{"id":"u1"},"args":{"n":2},"game":{"id":"g"}}"#,
            Rc::new(Cell::new(Instant::now() + Duration::from_millis(ms))),
            Some(host),
        )
        .0
    }

    #[test]
    fn runs_the_default_export_with_ctx() {
        let out = run(
            "export default async function ({ user, args, db, log }) {
               log('hi', { n: args.n });
               const r = await db.collection('wallets').findOne({ _id: user.id });
               return { who: user.id, twice: args.n * 2, op: r.echo.op, coll: r.echo.coll };
             }",
            1000,
        )
        .unwrap();
        assert_eq!(
            out,
            json!({ "who": "u1", "twice": 4, "op": "findOne", "coll": "wallets" })
        );
    }

    #[test]
    fn thrown_errors_keep_their_message_and_code() {
        let err = run(
            "export default () => { const e = new Error('Already claimed today'); e.code = 'claimed'; throw e; }",
            1000,
        )
        .unwrap_err();
        assert_eq!(
            err,
            Failure::Thrown {
                message: "Already claimed today".into(),
                code: Some("claimed".into())
            }
        );
    }

    #[test]
    fn infinite_loops_and_memory_bombs_are_stopped() {
        let started = Instant::now();
        assert_eq!(
            run("export default () => { while (true) {} }", 200).unwrap_err(),
            Failure::Timeout
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        let err = run(
            "export default () => { const a = []; while (true) a.push('x'.repeat(1 << 20)); }",
            5000,
        )
        .unwrap_err();
        assert!(matches!(err, Failure::Limit(_)), "{err:?}");
        let err = run("const f = () => f(); export default () => f();", 2000).unwrap_err();
        assert!(matches!(err, Failure::Limit(_)), "{err:?}");
    }

    #[test]
    fn no_escape_hatches_exist() {
        let out = run(
            "export default () => ({
               fetch: typeof fetch, require: typeof require, process: typeof process,
               timer: typeof setTimeout, host: typeof __mdash_host, run: typeof __mdash_run,
             })",
            1000,
        )
        .unwrap();
        for v in out.as_object().unwrap().values() {
            assert_eq!(v, "undefined", "{out}");
        }
        let err = run("export default () => new Promise(() => {})", 1000).unwrap_err();
        assert!(matches!(err, Failure::Invalid(_)), "{err:?}");
    }

    #[test]
    fn deploy_check_catches_syntax_errors_and_missing_exports() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        for (name, .., source) in TEMPLATES {
            assert!(
                rt.block_on(check_source(source.to_string())).is_ok(),
                "{name}"
            );
        }
        assert!(
            rt.block_on(check_source("export default async () => 1".into()))
                .is_ok()
        );
        assert!(
            rt.block_on(check_source("export default (".into()))
                .is_err()
        );
        let err = rt
            .block_on(check_source("function main() {}".into()))
            .unwrap_err();
        assert!(err.contains("export default"), "{err}");
    }

    #[test]
    fn filters_are_scoped_and_code_is_refused() {
        let f = scope_filter(
            "app",
            "wallets",
            &json!({ "coins": { "$gte": 10 }, "$or": [{ "_id": "u1" }, { "a": "other" }] }),
        )
        .unwrap();
        assert_eq!(f.get_str("a").unwrap(), "app");
        assert_eq!(f.get_str("c").unwrap(), "wallets");
        let inner = f.get_array("$and").unwrap()[0].as_document().unwrap();
        assert!(inner.contains_key("d.coins"));
        let ors = inner.get_array("$or").unwrap();
        assert!(ors[0].as_document().unwrap().contains_key("d._id"));
        assert!(ors[1].as_document().unwrap().contains_key("d.a"));

        for bad in [
            json!({ "$where": "true" }),
            json!({ "x": { "$elemMatch": { "$where": "1" } } }),
            json!({ "$set": 1 }),
            json!({ "x.$y": 1 }),
            json!([1]),
        ] {
            assert!(scope_filter("app", "c", &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn expr_filters_are_scoped_to_the_document() {
        let f = scope_filter(
            "app",
            "runs",
            &json!({ "$expr": { "$lt": ["$at", "$cutoff"] } }),
        )
        .unwrap();
        let inner = f.get_array("$and").unwrap()[0].as_document().unwrap();
        let lt = inner
            .get_document("$expr")
            .unwrap()
            .get_array("$lt")
            .unwrap();
        assert_eq!(lt[0].as_str().unwrap(), "$d.at");
        assert_eq!(lt[1].as_str().unwrap(), "$d.cutoff");
        // Code and context escapes are still refused inside $expr.
        assert!(
            scope_filter(
                "app",
                "c",
                &json!({ "$expr": { "$function": { "body": "1" } } })
            )
            .is_err()
        );
        assert!(scope_filter("app", "c", &json!({ "$expr": { "$eq": ["$$ROOT", 1] } })).is_err());
    }

    #[test]
    fn updates_only_touch_the_document_body() {
        let UpdateSpec::Doc(u) = translate_update(&json!({
            "$inc": { "coins": -5, "items.sword": 1 },
            "$rename": { "old": "new" },
            "$push": { "log": { "$each": [1], "$slice": -10 } },
        }))
        .unwrap() else {
            panic!("expected an operator update");
        };
        let inc = u.get_document("$inc").unwrap();
        assert!(inc.contains_key("d.coins") && inc.contains_key("d.items.sword"));
        assert_eq!(
            u.get_document("$rename").unwrap().get_str("d.old").unwrap(),
            "d.new"
        );
        for bad in [
            json!({ "coins": 5 }),
            json!({ "$set": { "_id": "x" } }),
            json!({ "$rename": { "x": "_id" } }),
            json!({ "$set": { "$where": 1 } }),
            json!({ "$out": "x" }),
        ] {
            assert!(translate_update(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn pipeline_updates_rewrite_paths_and_refuse_code() {
        let UpdateSpec::Pipeline(stages) = translate_update(&json!([
            { "$set": { "total": { "$add": ["$coins", "$bonus"] } } },
            { "$unset": "bonus" },
        ]))
        .unwrap() else {
            panic!("expected a pipeline update");
        };
        let add = stages[0]
            .get_document("$set")
            .unwrap()
            .get_document("d.total")
            .unwrap()
            .get_array("$add")
            .unwrap();
        assert_eq!(add[0].as_str().unwrap(), "$d.coins");
        assert_eq!(add[1].as_str().unwrap(), "$d.bonus");
        assert_eq!(
            stages[1].get_array("$unset").unwrap()[0].as_str().unwrap(),
            "d.bonus"
        );
        for bad in [
            json!([]),
            json!([{ "$set": { "_id": 1 } }]),
            json!([{ "$where": {} }]),
            json!([{ "$set": { "x": { "$function": { "body": "1" } } } }]),
            json!([{ "$replaceWith": "$$ROOT" }]),
        ] {
            assert!(translate_update(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn aggregate_stays_in_one_game_and_refuses_code() {
        assert!(
            validate_agg_stages(&[json!({ "$group": { "_id": "$tier", "n": { "$sum": 1 } } })])
                .is_ok()
        );
        assert!(
            validate_agg_stages(&[
                json!({ "$match": { "coins": { "$gt": 0 } } }),
                json!({ "$sort": { "coins": -1 } }),
            ])
            .is_ok()
        );
        // A join hidden inside a $facet sub-pipeline is still refused.
        assert!(validate_agg_stages(&[json!({ "$facet": { "a": [{ "$lookup": {} }] } })]).is_err());
        for bad in [
            json!({ "$lookup": { "from": "other" } }),
            json!({ "$unionWith": "c" }),
            json!({ "$out": "x" }),
            json!({ "$merge": {} }),
            json!({ "$match": { "$expr": { "$where": "1" } } }),
        ] {
            assert!(
                validate_agg_stages(std::slice::from_ref(&bad)).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn inserts_get_ids_and_clean_keys() {
        let (id, d) = prepare_insert(&json!({ "coins": 1 })).unwrap();
        assert_eq!(id.as_str().unwrap().len(), 24);
        assert_eq!(d.get_str("_id").unwrap(), id.as_str().unwrap());
        assert!(prepare_insert(&json!({ "$set": 1 })).is_err());
        assert!(prepare_insert(&json!({ "a.b": 1 })).is_err());
        assert!(prepare_insert(&json!({ "_id": { "x": 1 } })).is_err());
    }
}
