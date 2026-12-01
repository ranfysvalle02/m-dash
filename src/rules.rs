//! Rules: authoritative game logic that runs inside MongoDB.
//!
//! A rulebook is JSON: per-action parameter schemas, `require` guards, and `set`
//! steps written as MongoDB aggregation expressions over `$state`. Each player
//! action compiles to ONE `findOneAndUpdate`: the guards go in the filter's
//! `$expr`, the steps become an update pipeline. MongoDB evaluates the guards
//! and writes the next state atomically, so no browser (not even the host's)
//! decides anything, and there is no game server to run.
//!
//! Client input never becomes code: action parameters are validated against
//! their declared schema and enter expressions only through `{ $literal }`
//! bindings (`$$action.<name>`). Randomness (`$roll`, `$shuffle`) is `$rand`,
//! evaluated by MongoDB; hidden information lives in `state.secret` and
//! `state.private`, which the projection layer never sends to the wrong player.

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::Duration,
};

use axum::{
    Json,
    extract::{Path, State},
};
use bson::{Bson, DateTime as BsonDateTime, Document, doc};
use futures_util::TryStreamExt;
use moka::sync::Cache as SyncCache;
use mongodb::{
    Collection, Database,
    options::{FindOneAndUpdateOptions, ReturnDocument, UpdateOptions},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::{
    auth::{AuthedUser, VerifiedPlayer},
    config::{AppState, MAX_ROOM_PLAYERS, MAX_ROOM_STATE_BYTES, bson_after, bson_now},
    error::ApiError,
    events,
    projection::project_state,
    rooms::room_state_for_viewer,
    routing, wasm,
};

pub const COLLECTION: &str = "room_rules";
/// The room `rules` value for rules deployed to the room's mode.
pub const DEPLOYED: &str = "deployed";

const MAX_SOURCE_BYTES: usize = 64 * 1024;
const MAX_ACTIONS: usize = 32;
const MAX_REQUIRES: usize = 32;
const MAX_STEPS: usize = 16;
const MAX_PARAMS: usize = 16;
const MAX_DEFINES: usize = 32;
const MAX_DEPTH: usize = 64;
/// Bounds expansion of nested `$call`s so a rulebook can't compile to megabytes.
const MAX_NODES: usize = 200_000;
const MAX_LINES: usize = 256;

const TEMPLATES: &[(&str, &str)] = &[
    ("tic-tac-toe", include_str!("../rules/tic-tac-toe.json")),
    ("sealed-rps", include_str!("../rules/sealed-rps.json")),
    ("blackjack", include_str!("../rules/blackjack.json")),
    ("dice-race", include_str!("../rules/dice-race.json")),
];

#[derive(Clone, Debug)]
pub struct Rulebook {
    pub name: String,
    pub description: String,
    pub seats: Option<i32>,
    pub state: Value,
    pub actions: BTreeMap<String, CompiledAction>,
    /// Evaluated after every accepted move: "open", "playing", or "closed" sets
    /// the room status; anything else leaves it alone.
    pub status: Option<Bson>,
    /// When the game (or a round) is over, and who won: raises `room.end`.
    pub end: Option<EndSpec>,
    pub source: Value,
}

/// The rulebook's `end`: `when` is true once the game or round is over; `key`
/// tells one round from the next (default: one end per game); `winners` and
/// `players` are uid lists (default: no winners, every seated player).
#[derive(Clone, Debug)]
pub struct EndSpec {
    pub when: Bson,
    pub key: Option<Bson>,
    pub winners: Option<Bson>,
    pub players: Option<Bson>,
}

#[derive(Clone, Debug)]
pub struct CompiledAction {
    pub params: BTreeMap<String, Param>,
    /// Guard expressions (unbound) with their rejection messages, in order.
    pub requires: Vec<(Bson, String)>,
    /// The action's own steps followed by the rulebook's `after` steps.
    pub steps: Vec<Step>,
}

#[derive(Clone, Debug)]
pub struct Step {
    pub when: Option<Bson>,
    pub set: Vec<(String, Bson)>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ParamKind {
    Int,
    Number,
    Text,
    Bool,
}

#[derive(Clone, Debug)]
pub struct Param {
    pub kind: ParamKind,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub max_len: usize,
    pub one_of: Option<Vec<Value>>,
    pub optional: bool,
}

// ---------------------------------------------------------------------------
// Compilation
// ---------------------------------------------------------------------------

struct Define {
    params: Vec<String>,
    body: Value,
}

struct Expander<'a> {
    defines: &'a BTreeMap<String, Define>,
    stack: Vec<String>,
    nodes: usize,
}

fn is_ident(s: &str) -> bool {
    let mut chars = s.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_var_name(s: &str) -> bool {
    s.chars().next().is_some_and(|c| c.is_ascii_lowercase()) && is_ident(s)
}

/// Built-in variables every expression can read.
const BUILTIN_VARS: [&str; 5] = ["me", "seat", "seats", "players", "action"];

/// A rules room's seats: one uid per chair, `null` where a player left.
///
/// Recomputed from the stored `rulesSeats` and the current members inside every
/// move (and persisted by it), so seats never shift: a leaver's chair stays empty
/// until the next newcomer, in join order, takes the first empty chair. Members
/// beyond `seatCap` have no seat and only watch. The embed computes the same
/// function for `room.seats`.
fn seats_expr() -> Bson {
    let fill = set_at(
        Bson::String("$$value".into()),
        Bson::String("$$md_hole".into()),
        Bson::String("$$this".into()),
    );
    Bson::Document(doc! { "$let": {
        "vars": {
            "md_ids": "$members.userId",
            "md_cap": { "$ifNull": ["$seatCap", MAX_ROOM_PLAYERS] },
            "md_prev": { "$ifNull": ["$rulesSeats", []] },
        },
        "in": { "$let": {
            "vars": { "md_kept": { "$map": {
                "input": "$$md_prev",
                "as": "md_u",
                "in": { "$cond": [{ "$in": ["$$md_u", "$$md_ids"] }, "$$md_u", null] },
            } } },
            "in": { "$reduce": {
                "input": { "$filter": {
                    "input": "$$md_ids",
                    "as": "md_u",
                    "cond": { "$not": [{ "$in": ["$$md_u", "$$md_kept"] }] },
                } },
                "initialValue": "$$md_kept",
                "in": { "$let": {
                    "vars": { "md_hole": { "$indexOfArray": ["$$value", null] } },
                    "in": { "$switch": {
                        "branches": [
                            { "case": { "$gte": ["$$md_hole", 0] }, "then": fill },
                            {
                                "case": { "$lt": [{ "$size": "$$value" }, "$$md_cap"] },
                                "then": { "$concatArrays": ["$$value", ["$$this"]] },
                            },
                        ],
                        "default": "$$value",
                    } },
                } },
            } },
        } },
    } })
}

pub fn json_to_bson(v: &Value) -> Bson {
    match v {
        Value::Null => Bson::Null,
        Value::Bool(b) => Bson::Boolean(*b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => i32::try_from(i).map_or(Bson::Int64(i), Bson::Int32),
            None => Bson::Double(n.as_f64().unwrap_or(0.0)),
        },
        Value::String(s) => Bson::String(s.clone()),
        Value::Array(items) => Bson::Array(items.iter().map(json_to_bson).collect()),
        Value::Object(map) => Bson::Document(
            map.iter()
                .map(|(k, v)| (k.clone(), json_to_bson(v)))
                .collect(),
        ),
    }
}

fn check_reference(s: &str) -> Result<(), String> {
    if let Some(var) = s.strip_prefix("$$") {
        let name = var.split('.').next().unwrap_or("");
        if matches!(
            name,
            "ROOT" | "CURRENT" | "USER_ROLES" | "CLUSTER_TIME" | "SEARCH_META"
        ) {
            return Err(format!(
                "'$${name}' isn't available in rules; read the room with $state… and $members…"
            ));
        }
        return Ok(());
    }
    if let Some(path) = s.strip_prefix('$') {
        let root = path.split('.').next().unwrap_or("");
        if !matches!(root, "state" | "members") {
            return Err(format!(
                "Field path '{s}' isn't allowed: rules read the game as '$state.…' (and players as '$members.…'). Did you mean '$state.{path}'?"
            ));
        }
    }
    Ok(())
}

impl Expander<'_> {
    fn expand(&mut self, v: &Value, depth: usize) -> Result<Bson, String> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err("Rules expand to too large an expression; simplify your defines".into());
        }
        if depth > MAX_DEPTH {
            return Err(format!("Expressions nest deeper than {MAX_DEPTH} levels"));
        }
        match v {
            Value::String(s) => {
                check_reference(s)?;
                Ok(Bson::String(s.clone()))
            }
            Value::Array(items) => items
                .iter()
                .map(|item| self.expand(item, depth + 1))
                .collect::<Result<Vec<_>, _>>()
                .map(Bson::Array),
            Value::Object(map) => {
                let ops: Vec<&String> = map.keys().filter(|k| k.starts_with('$')).collect();
                if ops.is_empty() {
                    let mut out = Document::new();
                    for (k, child) in map {
                        if k.is_empty() || k.contains('.') {
                            return Err(format!("Object key '{k}' can't be empty or contain '.'"));
                        }
                        out.insert(k.clone(), self.expand(child, depth + 1)?);
                    }
                    return Ok(Bson::Document(out));
                }
                if map.len() != 1 {
                    return Err(format!("'{}' must be the only key in its object", ops[0]));
                }
                let (op, arg) = map.iter().next().expect("one key");
                self.operator(op, arg, depth)
            }
            other => Ok(json_to_bson(other)),
        }
    }

    fn args(&mut self, op: &str, arg: &Value, n: usize, depth: usize) -> Result<Vec<Bson>, String> {
        match arg {
            Value::Array(items) if items.len() == n => items
                .iter()
                .map(|item| self.expand(item, depth + 1))
                .collect(),
            _ => Err(format!("{op} takes [{}]", arg_names(op))),
        }
    }

    fn operator(&mut self, op: &str, arg: &Value, depth: usize) -> Result<Bson, String> {
        match op {
            "$literal" => Ok(Bson::Document(doc! { "$literal": json_to_bson(arg) })),
            "$function" | "$accumulator" | "$where" => Err(format!(
                "{op} runs JavaScript inside MongoDB and isn't allowed in rules"
            )),
            "$setAt" => {
                let a = self.args(op, arg, 3, depth)?;
                Ok(set_at(a[0].clone(), a[1].clone(), a[2].clone()))
            }
            "$setKey" => {
                let a = self.args(op, arg, 3, depth)?;
                Ok(Bson::Document(doc! { "$let": {
                    "vars": { "md_o": { "$ifNull": [a[0].clone(), { "$literal": {} }] }, "md_k": a[1].clone(), "md_v": a[2].clone() },
                    "in": { "$mergeObjects": ["$$md_o", { "$arrayToObject": [[{ "k": "$$md_k", "v": "$$md_v" }]] }] },
                } }))
            }
            "$getKey" => {
                let a = self.args(op, arg, 2, depth)?;
                Ok(Bson::Document(doc! { "$let": {
                    "vars": { "md_o": { "$objectToArray": { "$ifNull": [a[0].clone(), { "$literal": {} }] } }, "md_k": a[1].clone() },
                    "in": { "$ifNull": [
                        { "$arrayElemAt": [
                            { "$map": {
                                "input": { "$filter": { "input": "$$md_o", "as": "md_e", "cond": { "$eq": ["$$md_e.k", "$$md_k"] } } },
                                "as": "md_e",
                                "in": "$$md_e.v",
                            } },
                            0,
                        ] },
                        null,
                    ] },
                } }))
            }
            "$roll" => {
                let sides = match arg {
                    Value::Array(items) if items.len() == 1 => self.expand(&items[0], depth + 1)?,
                    other => self.expand(other, depth + 1)?,
                };
                Ok(Bson::Document(doc! {
                    "$add": [1, { "$toInt": { "$floor": { "$multiply": [{ "$rand": {} }, sides] } } }]
                }))
            }
            "$shuffle" => {
                let input = self.expand(arg, depth + 1)?;
                Ok(Bson::Document(doc! { "$map": {
                    "input": { "$sortArray": {
                        "input": { "$map": {
                            "input": { "$ifNull": [input, []] },
                            "as": "md_c",
                            "in": { "r": { "$rand": {} }, "v": "$$md_c" },
                        } },
                        "sortBy": { "r": 1 },
                    } },
                    "as": "md_s",
                    "in": "$$md_s.v",
                } }))
            }
            "$lineWinner" => self.line_winner(arg, depth),
            "$call" => self.call(arg, depth),
            _ => {
                if op.len() < 2 || !op[1..].chars().all(|c| c.is_ascii_alphanumeric()) {
                    return Err(format!("'{op}' isn't a MongoDB operator"));
                }
                Ok(Bson::Document(doc! { op: self.expand(arg, depth + 1)? }))
            }
        }
    }

    fn line_winner(&mut self, arg: &Value, depth: usize) -> Result<Bson, String> {
        let usage = "$lineWinner takes { board, lines: [[0,1,2], …], empty? }";
        let obj = arg.as_object().ok_or(usage)?;
        if obj
            .keys()
            .any(|k| !matches!(k.as_str(), "board" | "lines" | "empty"))
        {
            return Err(usage.into());
        }
        let board = self.expand(obj.get("board").ok_or(usage)?, depth + 1)?;
        let empty = match obj.get("empty") {
            Some(v) => self.expand(v, depth + 1)?,
            None => Bson::Null,
        };
        let lines = obj
            .get("lines")
            .and_then(Value::as_array)
            .filter(|l| !l.is_empty() && l.len() <= MAX_LINES)
            .ok_or("$lineWinner needs 1..256 lines")?;
        let cell = |i: u64| doc! { "$arrayElemAt": ["$$md_b", i as i64] };
        let mut candidates = Vec::with_capacity(lines.len() + 1);
        for line in lines {
            let idx: Vec<u64> = line
                .as_array()
                .filter(|l| (2..=16).contains(&l.len()))
                .and_then(|l| l.iter().map(Value::as_u64).collect::<Option<Vec<_>>>())
                .ok_or("Each $lineWinner line is a list of 2..16 board indexes")?;
            let first = cell(idx[0]);
            let mut conds = vec![
                Bson::Document(doc! { "$gt": [first.clone(), null] }),
                Bson::Document(doc! { "$ne": [first.clone(), "$$md_e"] }),
            ];
            for &i in &idx[1..] {
                conds.push(Bson::Document(doc! { "$eq": [first.clone(), cell(i)] }));
            }
            candidates.push(Bson::Document(
                doc! { "$cond": [{ "$and": conds }, first, null] },
            ));
        }
        candidates.push(Bson::Null);
        Ok(Bson::Document(doc! { "$let": {
            "vars": { "md_b": board, "md_e": empty },
            "in": { "$ifNull": candidates },
        } }))
    }

    fn call(&mut self, arg: &Value, depth: usize) -> Result<Bson, String> {
        let (name, args): (&str, &[Value]) = match arg {
            Value::String(s) => (s.as_str(), &[]),
            Value::Array(items) => match items.first() {
                Some(Value::String(s)) => (s.as_str(), &items[1..]),
                _ => return Err("$call takes \"name\" or [\"name\", arg, …]".into()),
            },
            _ => return Err("$call takes \"name\" or [\"name\", arg, …]".into()),
        };
        let def = self
            .defines
            .get(name)
            .ok_or_else(|| format!("$call: no define named '{name}'"))?;
        if def.params.len() != args.len() {
            return Err(format!(
                "$call '{name}' takes {} argument(s), got {}",
                def.params.len(),
                args.len()
            ));
        }
        if self.stack.iter().any(|s| s == name) {
            return Err(format!("define '{name}' calls itself; rules can't recurse"));
        }
        let mut vars = Document::new();
        for (p, a) in def.params.iter().zip(args) {
            vars.insert(p.clone(), self.expand(a, depth + 1)?);
        }
        self.stack.push(name.to_string());
        let body = self.expand(&def.body.clone(), depth + 1);
        self.stack.pop();
        let body = body?;
        Ok(if vars.is_empty() {
            body
        } else {
            Bson::Document(doc! { "$let": { "vars": vars, "in": body } })
        })
    }
}

fn arg_names(op: &str) -> &'static str {
    match op {
        "$setAt" => "array, index, value",
        "$setKey" => "object, key, value",
        "$getKey" => "object, key",
        _ => "…",
    }
}

fn set_at(array: Bson, index: Bson, value: Bson) -> Bson {
    Bson::Document(doc! { "$let": {
        "vars": { "md_a": { "$ifNull": [array, []] }, "md_i": index, "md_v": value },
        "in": { "$map": {
            "input": { "$range": [0, { "$size": "$$md_a" }] },
            "as": "md_k",
            "in": { "$cond": [{ "$eq": ["$$md_k", "$$md_i"] }, "$$md_v", { "$arrayElemAt": ["$$md_a", "$$md_k"] }] },
        } },
    } })
}

fn parse_param(name: &str, spec: &Value) -> Result<Param, String> {
    let obj = spec
        .as_object()
        .ok_or_else(|| format!("param '{name}' must be an object like {{ \"type\": \"int\" }}"))?;
    for k in obj.keys() {
        if !matches!(
            k.as_str(),
            "type" | "min" | "max" | "maxLength" | "oneOf" | "optional"
        ) {
            return Err(format!("param '{name}': unknown key '{k}'"));
        }
    }
    let one_of = match obj.get("oneOf") {
        None => None,
        Some(Value::Array(list)) if !list.is_empty() && list.len() <= 64 => Some(list.clone()),
        Some(_) => return Err(format!("param '{name}': oneOf must list 1..64 values")),
    };
    let kind = match obj.get("type").and_then(Value::as_str) {
        Some("int") => ParamKind::Int,
        Some("number") => ParamKind::Number,
        Some("string") => ParamKind::Text,
        Some("bool") => ParamKind::Bool,
        Some(other) => {
            return Err(format!(
                "param '{name}': type '{other}' must be int, number, string, or bool"
            ));
        }
        None => match one_of.as_ref().and_then(|l| l.first()) {
            Some(Value::String(_)) => ParamKind::Text,
            Some(Value::Number(n)) if n.is_i64() => ParamKind::Int,
            Some(Value::Number(_)) => ParamKind::Number,
            Some(Value::Bool(_)) => ParamKind::Bool,
            _ => return Err(format!("param '{name}' needs a type")),
        },
    };
    let num = |k: &str| -> Result<Option<f64>, String> {
        match obj.get(k) {
            None => Ok(None),
            Some(v) => v
                .as_f64()
                .map(Some)
                .ok_or_else(|| format!("param '{name}': {k} must be a number")),
        }
    };
    let max_len = match obj.get("maxLength") {
        None => 64,
        Some(v) => v
            .as_u64()
            .filter(|n| (1..=1024).contains(n))
            .ok_or_else(|| format!("param '{name}': maxLength must be 1..1024"))?
            as usize,
    };
    let param = Param {
        kind,
        min: num("min")?,
        max: num("max")?,
        max_len,
        one_of,
        optional: obj
            .get("optional")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    if let Some(list) = &param.one_of {
        for v in list {
            param
                .check(v)
                .map_err(|e| format!("param '{name}': oneOf value {v} — {e}"))?;
        }
    }
    Ok(param)
}

impl Param {
    fn check(&self, v: &Value) -> Result<(), String> {
        let n = match (self.kind, v) {
            (ParamKind::Int, Value::Number(n)) if n.as_i64().is_some() => n.as_f64(),
            (ParamKind::Int, Value::Number(n))
                if n.as_f64()
                    .is_some_and(|f| f.fract() == 0.0 && f.abs() < 9e15) =>
            {
                n.as_f64()
            }
            (ParamKind::Int, _) => return Err("must be a whole number".into()),
            (ParamKind::Number, Value::Number(n)) => n.as_f64(),
            (ParamKind::Number, _) => return Err("must be a number".into()),
            (ParamKind::Text, Value::String(s)) => {
                if s.chars().count() > self.max_len {
                    return Err(format!("must be at most {} characters", self.max_len));
                }
                None
            }
            (ParamKind::Text, _) => return Err("must be a string".into()),
            (ParamKind::Bool, Value::Bool(_)) => None,
            (ParamKind::Bool, _) => return Err("must be true or false".into()),
        };
        if let Some(n) = n
            && (self.min.is_some_and(|m| n < m) || self.max.is_some_and(|m| n > m))
        {
            return Err(match (self.min, self.max) {
                (Some(lo), Some(hi)) => format!("must be between {lo} and {hi}"),
                (Some(lo), None) => format!("must be at least {lo}"),
                (None, Some(hi)) => format!("must be at most {hi}"),
                _ => unreachable!(),
            });
        }
        if let Some(list) = &self.one_of {
            let hit = list.iter().any(|allowed| match (allowed, v) {
                (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
                _ => allowed == v,
            });
            if !hit {
                let options: Vec<String> = list.iter().map(Value::to_string).collect();
                return Err(format!("must be one of {}", options.join(", ")));
            }
        }
        Ok(())
    }

    fn describe(&self) -> Value {
        let mut out = Map::new();
        out.insert(
            "type".into(),
            json!(match self.kind {
                ParamKind::Int => "int",
                ParamKind::Number => "number",
                ParamKind::Text => "string",
                ParamKind::Bool => "bool",
            }),
        );
        if let Some(m) = self.min {
            out.insert("min".into(), json!(m));
        }
        if let Some(m) = self.max {
            out.insert("max".into(), json!(m));
        }
        if let Some(list) = &self.one_of {
            out.insert("oneOf".into(), json!(list));
        }
        if self.optional {
            out.insert("optional".into(), json!(true));
        }
        Value::Object(out)
    }
}

fn valid_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('.').collect();
    parts.len() <= 6 && parts.iter().all(|p| is_ident(p))
}

fn parse_steps(ex: &mut Expander, v: &Value, ctx: &str) -> Result<Vec<Step>, String> {
    let items: Vec<&Value> = match v {
        Value::Array(items) => items.iter().collect(),
        Value::Object(_) => vec![v],
        _ => return Err(format!("{ctx}: set must be an object or a list of steps")),
    };
    let mut steps = Vec::with_capacity(items.len());
    for item in items {
        let obj = item
            .as_object()
            .ok_or_else(|| format!("{ctx}: each step is an object of state paths"))?;
        let conditional = obj.len() == 2 && obj.contains_key("if") && obj.contains_key("set");
        let (when, fields) = if conditional {
            let fields = obj["set"]
                .as_object()
                .ok_or_else(|| format!("{ctx}: a conditional step's set must be an object"))?;
            (Some(ex.expand(&obj["if"], 0)?), fields)
        } else {
            (None, obj)
        };
        if fields.is_empty() {
            return Err(format!("{ctx}: empty step"));
        }
        let mut set = Vec::with_capacity(fields.len());
        for (path, expr) in fields {
            if !valid_path(path) {
                return Err(format!(
                    "{ctx}: '{path}' isn't a state path (use names like \"board\" or \"secret.deck\"; change array items with $setAt)"
                ));
            }
            set.push((
                path.clone(),
                ex.expand(expr, 0)
                    .map_err(|e| format!("{ctx} → {path}: {e}"))?,
            ));
        }
        let paths: Vec<&String> = set.iter().map(|(p, _)| p).collect();
        for a in &paths {
            for b in &paths {
                if a != b && b.starts_with(&format!("{a}.")) {
                    return Err(format!(
                        "{ctx}: '{a}' and '{b}' overlap in one step; split them into two steps"
                    ));
                }
            }
        }
        steps.push(Step { when, set });
    }
    if steps.len() > MAX_STEPS {
        return Err(format!("{ctx}: at most {MAX_STEPS} steps"));
    }
    Ok(steps)
}

/// MongoDB creates missing parents for a nested `$set` even when a conditional
/// step keeps the old value, so such a step's parents must already be objects.
fn check_conditional_parents(state: &Value, steps: &[Step], ctx: &str) -> Result<(), String> {
    for step in steps.iter().filter(|s| s.when.is_some()) {
        for (path, _) in &step.set {
            let parts: Vec<&str> = path.split('.').collect();
            let mut node = state;
            for (i, part) in parts[..parts.len() - 1].iter().enumerate() {
                match node.get(part) {
                    Some(next) if next.is_object() => node = next,
                    _ => {
                        return Err(format!(
                            "{ctx}: a conditional step sets '{path}', so declare '{}' as an object in state (otherwise MongoDB creates it even when the step is skipped)",
                            parts[..=i].join(".")
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Validates and compiles a rulebook. Errors are short, player-facing sentences.
pub fn compile(source: &Value) -> Result<Rulebook, String> {
    let encoded = serde_json::to_vec(source).map_err(|e| e.to_string())?;
    if encoded.len() > MAX_SOURCE_BYTES {
        return Err("Rules exceed 64 KB".into());
    }
    let top = source.as_object().ok_or("Rules must be a JSON object")?;
    for k in top.keys() {
        if !matches!(
            k.as_str(),
            "name"
                | "description"
                | "seats"
                | "state"
                | "define"
                | "actions"
                | "after"
                | "status"
                | "end"
        ) {
            return Err(format!(
                "Unknown top-level key '{k}' (expected name, description, seats, state, define, actions, after, status, end)"
            ));
        }
    }
    let name = match top.get("name") {
        None => "Rules".to_string(),
        Some(Value::String(s)) if !s.trim().is_empty() && s.len() <= 80 => s.trim().to_string(),
        Some(_) => return Err("name must be 1..80 characters".into()),
    };
    let description = match top.get("description") {
        None => String::new(),
        Some(Value::String(s)) if s.len() <= 500 => s.clone(),
        Some(_) => return Err("description must be at most 500 characters".into()),
    };
    let seats = match top.get("seats") {
        None => None,
        Some(v) => Some(
            v.as_i64()
                .filter(|n| (1..=MAX_ROOM_PLAYERS as i64).contains(n))
                .ok_or_else(|| format!("seats must be 1..{MAX_ROOM_PLAYERS}"))? as i32,
        ),
    };
    let state = top.get("state").cloned().unwrap_or_else(|| json!({}));
    if !state.is_object() {
        return Err("state must be an object".into());
    }
    wasm::validate_state_value(&state).map_err(|e| format!("state: {e}"))?;

    let mut defines = BTreeMap::new();
    if let Some(d) = top.get("define") {
        let d = d.as_object().ok_or("define must be an object")?;
        if d.len() > MAX_DEFINES {
            return Err(format!("At most {MAX_DEFINES} defines"));
        }
        for (dname, body) in d {
            if !is_ident(dname) {
                return Err(format!(
                    "define name '{dname}' must be letters, digits, or _"
                ));
            }
            let function = body
                .as_object()
                .filter(|o| o.contains_key("in") && o.keys().all(|k| k == "in" || k == "params"));
            let def = match function {
                Some(o) => {
                    let params = match o.get("params") {
                        None => Vec::new(),
                        Some(Value::Array(ps)) => ps
                            .iter()
                            .map(|p| {
                                p.as_str()
                                    .filter(|p| is_var_name(p) && !BUILTIN_VARS.contains(p))
                                    .map(String::from)
                                    .ok_or_else(|| format!(
                                        "define '{dname}': params are lowercase names (not me, seat, players, action)"
                                    ))
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                        Some(_) => return Err(format!("define '{dname}': params must be a list")),
                    };
                    Define {
                        params,
                        body: o["in"].clone(),
                    }
                }
                None => Define {
                    params: Vec::new(),
                    body: body.clone(),
                },
            };
            defines.insert(dname.clone(), def);
        }
    }
    let mut ex = Expander {
        defines: &defines,
        stack: Vec::new(),
        nodes: 0,
    };
    // Expand every define once so unused ones still report their mistakes.
    for dname in defines.keys() {
        let call = if defines[dname].params.is_empty() {
            json!({ "$call": dname })
        } else {
            let mut args = vec![json!(dname)];
            args.extend(defines[dname].params.iter().map(|_| Value::Null));
            json!({ "$call": args })
        };
        ex.expand(&call, 0)
            .map_err(|e| format!("define '{dname}': {e}"))?;
    }

    let after = match top.get("after") {
        None => Vec::new(),
        Some(v) => parse_steps(&mut ex, v, "after")?,
    };
    check_conditional_parents(&state, &after, "after")?;
    let status = top
        .get("status")
        .map(|v| ex.expand(v, 0).map_err(|e| format!("status: {e}")))
        .transpose()?;
    let end = match top.get("end") {
        None => None,
        Some(Value::Object(spec)) => {
            for k in spec.keys() {
                if !matches!(k.as_str(), "when" | "key" | "winners" | "players") {
                    return Err(format!(
                        "end: unknown key '{k}' (expected when, key, winners, players)"
                    ));
                }
            }
            let mut field = |name: &str| {
                spec.get(name)
                    .map(|v| ex.expand(v, 0).map_err(|e| format!("end.{name}: {e}")))
                    .transpose()
            };
            Some(EndSpec {
                when: field("when")?.ok_or("end needs a \"when\" expression")?,
                key: field("key")?,
                winners: field("winners")?,
                players: field("players")?,
            })
        }
        Some(_) => return Err("end must be an object: { when, key, winners, players }".into()),
    };

    let actions_src = top
        .get("actions")
        .and_then(Value::as_object)
        .filter(|a| !a.is_empty())
        .ok_or("Rules need at least one action under \"actions\"")?;
    if actions_src.len() > MAX_ACTIONS {
        return Err(format!("At most {MAX_ACTIONS} actions"));
    }
    let mut actions = BTreeMap::new();
    for (aname, spec) in actions_src {
        if aname.is_empty()
            || aname.len() > 32
            || !aname
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic())
            || !aname
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(format!(
                "Action name '{aname}' must start with a letter and use letters, digits, _ or -"
            ));
        }
        let ctx = format!("action '{aname}'");
        let spec = spec
            .as_object()
            .ok_or_else(|| format!("{ctx} must be an object"))?;
        for k in spec.keys() {
            if !matches!(k.as_str(), "params" | "require" | "set" | "description") {
                return Err(format!(
                    "{ctx}: unknown key '{k}' (expected params, require, set)"
                ));
            }
        }
        let mut params = BTreeMap::new();
        if let Some(p) = spec.get("params") {
            let p = p
                .as_object()
                .ok_or_else(|| format!("{ctx}: params must be an object"))?;
            if p.len() > MAX_PARAMS {
                return Err(format!("{ctx}: at most {MAX_PARAMS} params"));
            }
            for (pname, pspec) in p {
                if !is_ident(pname) || pname == "type" {
                    return Err(format!(
                        "{ctx}: param name '{pname}' must be letters, digits, or _ (and not 'type')"
                    ));
                }
                params.insert(pname.clone(), parse_param(pname, pspec)?);
            }
        }
        let mut requires = Vec::new();
        if let Some(seats) = seats {
            requires.push((
                Bson::Document(doc! { "$gte": ["$$seat", 0] }),
                format!("You're watching: all {seats} seats are taken"),
            ));
        }
        if let Some(r) = spec.get("require") {
            let list = r
                .as_array()
                .ok_or_else(|| format!("{ctx}: require must be a list"))?;
            if list.len() > MAX_REQUIRES {
                return Err(format!("{ctx}: at most {MAX_REQUIRES} requirements"));
            }
            for (i, item) in list.iter().enumerate() {
                let obj = item
                    .as_object()
                    .filter(|o| o.len() == 2 && o.contains_key("if"))
                    .ok_or_else(|| {
                        format!("{ctx}: require[{i}] must be {{ \"if\": <expression>, \"else\": \"message\" }}")
                    })?;
                let msg = obj
                    .get("else")
                    .and_then(Value::as_str)
                    .filter(|m| !m.trim().is_empty() && m.len() <= 200)
                    .ok_or_else(|| {
                        format!("{ctx}: require[{i}].else must be a 1..200 character message")
                    })?;
                let expr = ex
                    .expand(&obj["if"], 0)
                    .map_err(|e| format!("{ctx} → require[{i}]: {e}"))?;
                requires.push((expr, msg.to_string()));
            }
        }
        let mut steps = match spec.get("set") {
            None => Vec::new(),
            Some(v) => parse_steps(&mut ex, v, &ctx)?,
        };
        check_conditional_parents(&state, &steps, &ctx)?;
        steps.extend(after.iter().cloned());
        if steps.is_empty() {
            return Err(format!("{ctx} changes nothing: add a set"));
        }
        if steps.len() > MAX_STEPS * 2 {
            return Err(format!("{ctx}: too many steps"));
        }
        actions.insert(
            aname.clone(),
            CompiledAction {
                params,
                requires,
                steps,
            },
        );
    }

    Ok(Rulebook {
        name,
        description,
        seats,
        state,
        actions,
        status,
        end,
        source: source.clone(),
    })
}

// ---------------------------------------------------------------------------
// Binding and pipelines
// ---------------------------------------------------------------------------

/// What an action's expressions see as `$$me` and `$$action`.
pub struct Bindings {
    pub me: String,
    pub action: Document,
}

impl Rulebook {
    /// Chairs at the table: the rulebook's `seats`, or one per possible member.
    pub fn seat_cap(&self) -> i32 {
        self.seats.unwrap_or(MAX_ROOM_PLAYERS)
    }

    /// Binds `$$me`, `$$action`, `$$seats`, `$$seat`, and `$$players` around an expression.
    fn bind(&self, expr: &Bson, b: &Bindings) -> Bson {
        Bson::Document(doc! { "$let": {
            "vars": {
                "me": { "$literal": &b.me },
                "action": { "$literal": b.action.clone() },
                "seats": seats_expr(),
            },
            "in": { "$let": {
                "vars": {
                    "seat": { "$indexOfArray": ["$$seats", "$$me"] },
                    "players": { "$size": { "$filter": {
                        "input": "$$seats", "as": "md_s", "cond": { "$ne": ["$$md_s", null] },
                    } } },
                },
                "in": expr.clone(),
            } },
        } })
    }

    /// The `$expr` every guard must pass, or `None` when the action has no guards.
    pub fn guard(&self, act: &CompiledAction, b: &Bindings) -> Option<Bson> {
        if act.requires.is_empty() {
            return None;
        }
        let all: Vec<Bson> = act.requires.iter().map(|(e, _)| self.bind(e, b)).collect();
        Some(Bson::Document(doc! { "$and": all }))
    }

    /// Index of the first failing guard (or -1). `$switch` stops at the first
    /// match, so later guards never run on input an earlier one rejected.
    pub fn first_failure(&self, act: &CompiledAction, b: &Bindings) -> Bson {
        if act.requires.is_empty() {
            return Bson::Int32(-1);
        }
        let branches: Vec<Bson> = act
            .requires
            .iter()
            .enumerate()
            .map(|(i, (e, _))| {
                Bson::Document(doc! { "case": { "$not": [self.bind(e, b)] }, "then": i as i32 })
            })
            .collect();
        Bson::Document(doc! { "$switch": { "branches": branches, "default": -1 } })
    }

    /// State-changing stages: one `$set` per step. Each `set` reads the state as
    /// it was before that step, so a list of steps runs in order.
    pub fn step_stages(&self, act: &CompiledAction, b: &Bindings) -> Vec<Document> {
        act.steps
            .iter()
            .map(|step| {
                let when = step.when.as_ref().map(|w| self.bind(w, b));
                let mut set = Document::new();
                for (path, expr) in &step.set {
                    let value = self.bind(expr, b);
                    let value = match &when {
                        Some(w) => Bson::Document(
                            doc! { "$cond": [w.clone(), value, format!("$state.{path}")] },
                        ),
                        None => value,
                    };
                    set.insert(format!("state.{path}"), value);
                }
                doc! { "$set": set }
            })
            .collect()
    }

    /// The full update pipeline. If the new state outgrows the room limit, the
    /// state and version are restored instead, which the caller detects.
    pub fn update_pipeline(
        &self,
        act: &CompiledAction,
        b: &Bindings,
        now: BsonDateTime,
        expires: BsonDateTime,
        closed_expires: BsonDateTime,
    ) -> Vec<Document> {
        let mut stages =
            vec![doc! { "$set": { "__rulesPrev": "$state", "rulesSeats": seats_expr() } }];
        stages.extend(self.step_stages(act, b));
        let status = match &self.status {
            Some(expr) => self.bind(expr, b),
            None => Bson::String("$status".into()),
        };
        let ended = match &self.end {
            None => Bson::Null,
            Some(end) => {
                let seated = Bson::Document(doc! { "$filter": {
                    "input": "$$seats", "as": "md_s", "cond": { "$ne": ["$$md_s", null] },
                } });
                let pick = |e: &Option<Bson>, default: Bson| match e {
                    Some(x) => self.bind(x, b),
                    None => self.bind(&default, b),
                };
                Bson::Document(doc! { "$cond": [
                    { "$toBool": self.bind(&end.when, b) },
                    {
                        "key": pick(&end.key, Bson::Boolean(true)),
                        "winners": pick(&end.winners, Bson::Array(vec![])),
                        "players": pick(&end.players, seated),
                    },
                    null,
                ] })
            }
        };
        stages.push(doc! { "$set": {
            "__rulesOver": {
                "$gt": [{ "$bsonSize": { "$ifNull": ["$state", { "$literal": {} }] } }, MAX_ROOM_STATE_BYTES as i64]
            },
            "__rulesStatus": status,
            "__rulesEnd": ended,
        } });
        let next_status = doc! { "$cond": [
            { "$and": [
                { "$not": ["$__rulesOver"] },
                { "$in": ["$__rulesStatus", ["open", "playing", "closed"]] },
            ] },
            "$__rulesStatus",
            "$status",
        ] };
        stages.push(doc! { "$set": {
            "state": { "$cond": ["$__rulesOver", "$__rulesPrev", "$state"] },
            "stateVersion": { "$cond": ["$__rulesOver", "$stateVersion", { "$add": ["$stateVersion", 1_i64] }] },
            "status": next_status.clone(),
            "lastUpdatedBy": { "$literal": &b.me },
            "updatedAt": now,
            "expiresAt": { "$cond": [{ "$eq": [next_status, "closed"] }, closed_expires, expires] },
            "rulesEnd": { "$cond": ["$__rulesOver", { "$ifNull": ["$rulesEnd", null] }, "$__rulesEnd"] },
        } });
        stages
            .push(doc! { "$unset": ["__rulesPrev", "__rulesOver", "__rulesStatus", "__rulesEnd"] });
        stages
    }

    /// Validates an action payload: `{ type, ...params }`, or bare params when the
    /// rulebook has exactly one action.
    pub fn parse_action<'a>(
        &'a self,
        action: &Value,
    ) -> Result<(String, &'a CompiledAction, Document), ApiError> {
        let available = || self.actions.keys().cloned().collect::<Vec<_>>().join(", ");
        let empty = Map::new();
        let (kind, fields) = match action {
            Value::String(s) => (s.clone(), &empty),
            Value::Object(obj) => match obj.get("type") {
                Some(Value::String(t)) => (t.clone(), obj),
                Some(_) => return Err(ApiError::bad_request("action.type must be a string")),
                None if self.actions.len() == 1 => {
                    (self.actions.keys().next().cloned().unwrap_or_default(), obj)
                }
                None => {
                    return Err(ApiError::bad_request(format!(
                        "Say which action: room.act(\"name\", {{…}}). This room's actions: {}",
                        available()
                    )));
                }
            },
            _ => {
                return Err(ApiError::bad_request(
                    "An action is { type: \"name\", ...params }",
                ));
            }
        };
        let (name, act) = self.actions.get_key_value(&kind).ok_or_else(|| {
            ApiError::new(
                axum::http::StatusCode::BAD_REQUEST,
                "unknown_action",
                format!(
                    "Unknown action '{kind}'. This room's actions: {}",
                    available()
                ),
            )
        })?;
        for key in fields.keys() {
            if key != "type" && !act.params.contains_key(key) {
                return Err(ApiError::bad_request(format!(
                    "Action '{name}' has no parameter '{key}'"
                )));
            }
        }
        let mut params = Document::new();
        for (pname, spec) in &act.params {
            match fields.get(pname) {
                None | Some(Value::Null) if spec.optional => {
                    params.insert(pname.clone(), Bson::Null);
                }
                None | Some(Value::Null) => {
                    return Err(ApiError::bad_request(format!(
                        "Action '{name}' needs '{pname}'"
                    )));
                }
                Some(v) => {
                    spec.check(v)
                        .map_err(|e| ApiError::bad_request(format!("'{pname}' {e}")))?;
                    let bson = match (spec.kind, v.as_f64()) {
                        (ParamKind::Int, Some(f)) if v.as_i64().is_none() => {
                            json_to_bson(&json!(f as i64))
                        }
                        _ => json_to_bson(v),
                    };
                    params.insert(pname.clone(), bson);
                }
            }
        }
        Ok((name.clone(), act, params))
    }

    pub fn summary(&self, include_source: bool) -> Value {
        let actions: Map<String, Value> = self
            .actions
            .iter()
            .map(|(name, act)| {
                let params: Map<String, Value> = act
                    .params
                    .iter()
                    .map(|(p, spec)| (p.clone(), spec.describe()))
                    .collect();
                (name.clone(), json!({ "params": params }))
            })
            .collect();
        let mut out = json!({
            "name": self.name,
            "description": self.description,
            "seats": self.seats,
            "actions": actions,
        });
        if include_source {
            out["source"] = self.source.clone();
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Built-in rulebooks and the deployed-rules cache
// ---------------------------------------------------------------------------

fn builtins() -> &'static BTreeMap<&'static str, Arc<Rulebook>> {
    static BUILTINS: OnceLock<BTreeMap<&'static str, Arc<Rulebook>>> = OnceLock::new();
    BUILTINS.get_or_init(|| {
        TEMPLATES
            .iter()
            .map(|(id, src)| {
                let source: Value = serde_json::from_str(src).expect("built-in rules are JSON");
                let book = compile(&source)
                    .unwrap_or_else(|e| panic!("built-in rules '{id}' don't compile: {e}"));
                (*id, Arc::new(book))
            })
            .collect()
    })
}

pub fn builtin(id: &str) -> Option<Arc<Rulebook>> {
    builtins().get(id).cloned()
}

pub fn builtin_ids() -> Vec<&'static str> {
    TEMPLATES.iter().map(|(id, _)| *id).collect()
}

pub fn templates() -> Vec<Value> {
    TEMPLATES
        .iter()
        .filter_map(|(id, _)| {
            let book = builtin(id)?;
            let mut out = book.summary(true);
            out["id"] = json!(id);
            Some(out)
        })
        .collect()
}

pub struct RulesCache {
    deployed: SyncCache<(String, String), Option<Arc<Rulebook>>>,
}

impl Default for RulesCache {
    fn default() -> Self {
        Self {
            deployed: SyncCache::builder()
                .max_capacity(10_000)
                .time_to_live(Duration::from_secs(30))
                .build(),
        }
    }
}

impl RulesCache {
    pub fn invalidate(&self, app_id: &str, mode: &str) {
        self.deployed
            .invalidate(&(app_id.to_string(), mode.to_string()));
    }

    pub fn invalidate_all(&self) {
        self.deployed.invalidate_all();
    }
}

fn rules_coll(state: &AppState) -> Collection<Document> {
    state.db.collection(COLLECTION)
}

fn book_from_doc(doc: &Document) -> Option<Rulebook> {
    let source: Value = serde_json::from_str(doc.get_str("source").ok()?).ok()?;
    compile(&source).ok()
}

/// Rules deployed to `mode`, cached and kept fresh by the change stream.
pub async fn deployed(
    state: &AppState,
    app_id: &str,
    mode: &str,
) -> Result<Option<Arc<Rulebook>>, ApiError> {
    let key = (app_id.to_string(), mode.to_string());
    if let Some(hit) = state.rules.deployed.get(&key) {
        return Ok(hit);
    }
    let found = rules_coll(state)
        .find_one(doc! { "appId": app_id, "mode": mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let book = found.as_ref().and_then(book_from_doc).map(Arc::new);
    state.rules.deployed.insert(key, book.clone());
    Ok(book)
}

/// The rulebook governing an existing `rules` room.
pub async fn for_room(
    state: &AppState,
    app_id: &str,
    room: &Document,
) -> Result<Arc<Rulebook>, ApiError> {
    let reference = room.get_str("rules").unwrap_or(DEPLOYED);
    if reference == DEPLOYED {
        let mode = room.get_str("mode").unwrap_or("default");
        return deployed(state, app_id, mode).await?.ok_or_else(|| {
            ApiError::conflict(
                "rules_missing",
                format!("No rules are deployed for mode '{mode}' anymore; start a new room"),
                json!({}),
            )
        });
    }
    builtin(reference).ok_or_else(|| {
        ApiError::conflict(
            "rules_missing",
            format!("Built-in rules '{reference}' no longer exist; start a new room"),
            json!({}),
        )
    })
}

/// Rules for a new room: rules deployed to the mode always win; otherwise the
/// built-in rulebook the client asked for, if any.
pub async fn for_new_room(
    state: &AppState,
    app_id: &str,
    mode: &str,
    requested: Option<&str>,
) -> Result<Option<(String, Arc<Rulebook>)>, ApiError> {
    if let Some(book) = deployed(state, app_id, mode).await? {
        return Ok(Some((DEPLOYED.to_string(), book)));
    }
    match requested.map(str::trim).filter(|r| !r.is_empty()) {
        None => Ok(None),
        Some(id) => builtin(id).map(|b| Some((id.to_string(), b))).ok_or_else(|| {
            ApiError::bad_request(format!(
                "Unknown rules '{id}'. Built-in rules: {}. Deploy your own rules to mode '{mode}' in Studio → Game Rules.",
                builtin_ids().join(", ")
            ))
        }),
    }
}

// ---------------------------------------------------------------------------
// Executing actions
// ---------------------------------------------------------------------------

fn rule_error(action: &str, e: mongodb::error::Error) -> ApiError {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => ApiError::new(
            axum::http::StatusCode::BAD_REQUEST,
            "rule_error",
            format!("Rules for '{action}' failed inside MongoDB: {}", c.message),
        ),
        _ => ApiError::internal(e.to_string()),
    }
}

/// Applies one action to a `rules` room in a single atomic MongoDB write.
/// Returns `Ok(None)` when the room changed underneath us and the caller should
/// re-read and retry.
pub async fn try_apply(
    state: &AppState,
    player: &VerifiedPlayer,
    code: &str,
    room: &Document,
    action: &Value,
) -> Result<Option<Value>, ApiError> {
    let book = for_room(state, &player.app_id, room).await?;
    let (name, act, params) = book.parse_action(action)?;
    let b = Bindings {
        me: player.uid.clone(),
        action: params,
    };
    let version = room.get_i64("stateVersion").unwrap_or(1);
    let id = routing::room_id(&player.app_id, code);
    let rooms: Collection<Document> = state.db.collection(routing::ROOMS);

    let mut filter = doc! {
        "_id": &id,
        "status": { "$ne": "closed" },
        "members.userId": &player.uid,
        "writePolicy": "rules",
        "stateVersion": version,
    };
    if let Some(guard) = book.guard(act, &b) {
        filter.insert("$expr", guard);
    }
    let pipeline = book.update_pipeline(
        act,
        &b,
        bson_now(),
        bson_after(state.cfg.room_ttl),
        bson_after(Duration::from_secs(60)),
    );
    let opts = FindOneAndUpdateOptions::builder()
        .return_document(ReturnDocument::After)
        .build();
    let listeners = match &book.end {
        Some(_) => events::handlers(state, &player.app_id, events::ROOM_END).await?,
        None => Default::default(),
    };
    let updated = if listeners.is_empty() {
        rooms
            .find_one_and_update(filter, pipeline)
            .with_options(opts)
            .await
            .map_err(|e| rule_error(&name, e))?
    } else {
        // The move and its room.end records commit together, so an ended game
        // always reaches its functions, and a failed move never does.
        let mut tries = 0;
        loop {
            tries += 1;
            let attempt: Result<Option<Document>, mongodb::error::Error> = async {
                let mut session = state.db.client().start_session().await?;
                session.start_transaction().await?;
                let saved = rooms
                    .find_one_and_update(filter.clone(), pipeline.clone())
                    .with_options(opts.clone())
                    .session(&mut session)
                    .await?;
                let Some(saved) = saved else {
                    session.abort_transaction().await?;
                    return Ok(None);
                };
                if let Some(event) = ended_event(room, &saved, code) {
                    let (key, event) = event;
                    let records =
                        events::records(&player.app_id, events::ROOM_END, &key, &listeners, event);
                    events::queue(state, &mut session, records).await?;
                }
                events::commit(&mut session).await?;
                Ok(Some(saved))
            }
            .await;
            match attempt {
                Err(e) if events::is_transient(&e) && tries < 4 => continue,
                Err(e) => return Err(rule_error(&name, e)),
                Ok(saved) => {
                    if saved.is_some() {
                        events::wake(state);
                    }
                    break saved;
                }
            }
        }
    };

    if let Some(saved) = updated {
        let saved_version = saved.get_i64("stateVersion").unwrap_or(version);
        if saved_version == version {
            return Err(ApiError::bad_request(format!(
                "'{name}' would grow the room state past {} KB",
                MAX_ROOM_STATE_BYTES / 1024
            )));
        }
        return Ok(Some(json!({
            "state": room_state_for_viewer(&saved, &player.uid),
            "stateVersion": saved_version,
            "status": saved.get_str("status").unwrap_or("open"),
            "action": name,
        })));
    }

    // Nothing matched: explain which rule said no, or report a lost race.
    let diag = rooms
        .aggregate(vec![
            doc! { "$match": { "_id": &id } },
            doc! { "$project": {
                "_id": 0,
                "status": 1,
                "member": { "$in": [&player.uid, "$members.userId"] },
                "failed": book.first_failure(act, &b),
            } },
        ])
        .await
        .map_err(|e| rule_error(&name, e))?
        .try_next()
        .await
        .map_err(|e| rule_error(&name, e))?
        .ok_or_else(|| ApiError::not_found("Room not found"))?;

    if !diag.get_bool("member").unwrap_or(false) {
        return Err(ApiError::forbidden("Not a member of this room"));
    }
    if diag.get_str("status").unwrap_or("") == "closed" {
        return Err(ApiError::conflict(
            "room_closed",
            "Room is closed",
            json!({}),
        ));
    }
    let failed = match diag.get("failed") {
        Some(Bson::Int32(i)) => *i as i64,
        Some(Bson::Int64(i)) => *i,
        _ => -1,
    };
    if failed >= 0
        && let Some((_, msg)) = act.requires.get(failed as usize)
    {
        return Err(ApiError::unprocessable("rule_rejected", msg.clone())
            .with_data(json!({ "action": name, "rule": failed })));
    }
    Ok(None)
}

/// The `room.end` event a move raised, if its `end.key` changed from the
/// room's previous one (a game ending, or a new round settling), with the
/// event's unique key.
fn ended_event(before: &Document, after: &Document, code: &str) -> Option<(String, Document)> {
    let end = after.get_document("rulesEnd").ok()?;
    let previous = before
        .get_document("rulesEnd")
        .ok()
        .and_then(|d| d.get("key"));
    if previous.is_some() && previous == end.get("key") {
        return None;
    }
    let uids = |field: &str| -> Vec<Bson> {
        end.get_array(field)
            .map(|a| {
                a.iter()
                    .filter(|v| matches!(v, Bson::String(_)))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    };
    let created = after
        .get_datetime("createdAt")
        .map(|d| d.timestamp_millis())
        .unwrap_or_default();
    let version = after.get_i64("stateVersion").unwrap_or_default();
    let members: Vec<Bson> = after
        .get_array("members")
        .map(|a| {
            a.iter()
                .filter_map(Bson::as_document)
                .map(|m| {
                    let mut out = Document::new();
                    for k in ["userId", "username", "displayName", "avatar"] {
                        if let Some(v) = m.get(k) {
                            out.insert(k, v.clone());
                        }
                    }
                    Bson::Document(out)
                })
                .collect()
        })
        .unwrap_or_default();
    let room = doc! {
        "code": code,
        "mode": after.get_str("mode").unwrap_or_default(),
        "rules": after.get("rules").cloned().unwrap_or(Bson::Null),
        "state": after.get("state").cloned().unwrap_or(Bson::Null),
        "seats": after.get("rulesSeats").cloned().unwrap_or(Bson::Array(vec![])),
        "members": members,
        "stateVersion": version,
        "createdAt": after.get("createdAt").cloned().unwrap_or(Bson::Null),
    };
    Some((
        format!("{code}:{created}:{version}"),
        doc! {
            "key": end.get("key").cloned().unwrap_or(Bson::Null),
            "room": room,
            "players": uids("players"),
            "winners": uids("winners"),
        },
    ))
}

// ---------------------------------------------------------------------------
// Deploying, validating, and simulating
// ---------------------------------------------------------------------------

fn sample_room(state: &Value, players: i32, seat_cap: i32) -> Document {
    let members: Vec<Bson> = (0..players)
        .map(|i| {
            Bson::Document(doc! {
                "userId": format!("player-{i}"),
                "username": format!("player{i}"),
                "displayName": format!("Player {}", i + 1),
                "avatar": "",
            })
        })
        .collect();
    doc! {
        "_id": "simulated",
        "members": members,
        "memberCount": players,
        "seatCap": seat_cap,
        "state": bson::to_bson(state).unwrap_or(Bson::Document(doc! {})),
        "stateVersion": 1_i64,
    }
}

/// Asks MongoDB to parse every action without running it, so unknown operators,
/// wrong argument counts, and undefined variables fail at deploy time.
pub async fn check_with_mongo(db: &Database, book: &Rulebook) -> Result<(), String> {
    let room = sample_room(&book.state, 1, book.seat_cap());
    for (name, act) in &book.actions {
        let b = Bindings {
            me: "player-0".into(),
            action: act.params.keys().map(|k| (k.clone(), Bson::Null)).collect(),
        };
        let mut pipeline = vec![
            doc! { "$documents": [room.clone()] },
            doc! { "$match": { "$expr": false } },
        ];
        if let Some(guard) = book.guard(act, &b) {
            pipeline.push(doc! { "$match": { "$expr": guard } });
        }
        pipeline.push(doc! { "$project": { "failed": book.first_failure(act, &b), "state": 1, "members": 1, "stateVersion": 1 } });
        pipeline.extend(book.update_pipeline(act, &b, bson_now(), bson_now(), bson_now()));
        let mut cursor = db
            .aggregate(pipeline)
            .await
            .map_err(|e| format!("action '{name}': {}", mongo_message(&e)))?;
        while cursor
            .try_next()
            .await
            .map_err(|e| format!("action '{name}': {}", mongo_message(&e)))?
            .is_some()
        {}
    }
    Ok(())
}

fn mongo_message(e: &mongodb::error::Error) -> String {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => c.message.clone(),
        _ => e.to_string(),
    }
}

pub async fn upsert_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
    source: Value,
) -> Result<Value, ApiError> {
    let mode = wasm::validate_mode_slug(mode)?;
    let book = compile(&source)
        .map_err(|e| ApiError::new(axum::http::StatusCode::BAD_REQUEST, "invalid_rules", e))?;
    check_with_mongo(&state.db, &book).await.map_err(|e| {
        ApiError::new(
            axum::http::StatusCode::BAD_REQUEST,
            "invalid_rules",
            format!("MongoDB rejected these rules: {e}"),
        )
    })?;
    if wasm::get_mode_hook_internal(state, app_id, &mode)
        .await?
        .is_some()
    {
        return Err(ApiError::conflict(
            "mode_has_referee",
            format!(
                "Mode '{mode}' already has a WASM referee. Remove it first (Studio → Advanced: WASM); a mode uses one or the other."
            ),
            json!({}),
        ));
    }
    let text = serde_json::to_string(&source).map_err(|e| ApiError::internal(e.to_string()))?;
    let sha = hex::encode(Sha256::digest(text.as_bytes()));
    let now = bson_now();
    rules_coll(state)
        .update_one(
            doc! { "appId": app_id, "mode": &mode },
            doc! {
                "$set": { "name": &book.name, "source": &text, "sha256": &sha, "updatedAt": now },
                "$setOnInsert": { "createdAt": now },
            },
        )
        .with_options(UpdateOptions::builder().upsert(true).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    state.rules.invalidate(app_id, &mode);
    let mut out = book.summary(true);
    out["mode"] = json!(mode);
    out["sha256"] = json!(sha);
    Ok(out)
}

pub async fn get_internal(
    state: &AppState,
    app_id: &str,
    mode: &str,
    include_source: bool,
) -> Result<Option<Value>, ApiError> {
    let mode = wasm::validate_mode_slug(mode)?;
    let found = rules_coll(state)
        .find_one(doc! { "appId": app_id, "mode": &mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(found.and_then(|d| wire(&d, include_source)))
}

fn wire(doc: &Document, include_source: bool) -> Option<Value> {
    let book = book_from_doc(doc)?;
    let mut out = book.summary(include_source);
    out["mode"] = json!(doc.get_str("mode").unwrap_or_default());
    out["sha256"] = json!(doc.get_str("sha256").unwrap_or_default());
    if let Ok(at) = doc.get_datetime("updatedAt") {
        out["updatedAt"] = json!(at.try_to_rfc3339_string().unwrap_or_default());
    }
    Some(out)
}

pub async fn list_internal(state: &AppState, app_id: &str) -> Result<Vec<Value>, ApiError> {
    let mut cursor = rules_coll(state)
        .find(doc! { "appId": app_id })
        .sort(doc! { "mode": 1 })
        .limit(100)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(d) = cursor
        .try_next()
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        if let Some(w) = wire(&d, true) {
            out.push(w);
        }
    }
    Ok(out)
}

pub async fn delete_internal(state: &AppState, app_id: &str, mode: &str) -> Result<bool, ApiError> {
    let mode = wasm::validate_mode_slug(mode)?;
    let res = rules_coll(state)
        .delete_one(doc! { "appId": app_id, "mode": &mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    state.rules.invalidate(app_id, &mode);
    Ok(res.deleted_count > 0)
}

pub async fn exists_for_mode(state: &AppState, app_id: &str, mode: &str) -> Result<bool, ApiError> {
    Ok(rules_coll(state)
        .find_one(doc! { "appId": app_id, "mode": mode })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .is_some())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimulateReq {
    /// Rules to try (unsaved). Defaults to `template`, then to the mode's deployed rules.
    pub rules: Option<Value>,
    pub template: Option<String>,
    pub mode: Option<String>,
    pub state: Option<Value>,
    pub players: Option<i32>,
    pub seat: Option<i32>,
    pub action: Value,
}

/// Runs one action against a scratch room inside MongoDB (`$documents`), with the
/// exact pipeline a live room would use. Nothing is written.
pub async fn simulate_internal(
    state: &AppState,
    app_id: &str,
    req: SimulateReq,
) -> Result<Value, ApiError> {
    let book: Arc<Rulebook> = match (&req.rules, &req.template, &req.mode) {
        (Some(src), _, _) => {
            Arc::new(compile(src).map_err(|e| {
                ApiError::new(axum::http::StatusCode::BAD_REQUEST, "invalid_rules", e)
            })?)
        }
        (None, Some(id), _) => {
            builtin(id).ok_or_else(|| ApiError::bad_request(format!("Unknown template '{id}'")))?
        }
        (None, None, Some(mode)) => deployed(state, app_id, &wasm::validate_mode_slug(mode)?)
            .await?
            .ok_or_else(|| ApiError::not_found(format!("No rules deployed for mode '{mode}'")))?,
        _ => return Err(ApiError::bad_request("Pass rules, template, or mode")),
    };
    let players = req.players.unwrap_or(2).clamp(1, 16);
    let seat = req.seat.unwrap_or(0).clamp(0, players - 1);
    let start = req.state.unwrap_or_else(|| book.state.clone());
    if !start.is_object() {
        return Err(ApiError::bad_request("state must be an object"));
    }
    let (name, act, params) = book.parse_action(&req.action)?;
    let me = format!("player-{seat}");
    let b = Bindings {
        me: me.clone(),
        action: params,
    };
    let room = sample_room(&start, players, book.seat_cap());
    let fail = |e: mongodb::error::Error| json!({ "ok": false, "action": name, "error": format!("MongoDB: {}", mongo_message(&e)) });

    let first = state
        .db
        .aggregate(vec![
            doc! { "$documents": [room.clone()] },
            doc! { "$project": { "_id": 0, "failed": book.first_failure(act, &b) } },
        ])
        .await;
    let failed = match first {
        Ok(mut c) => match c.try_next().await {
            Ok(Some(d)) => match d.get("failed") {
                Some(Bson::Int32(i)) => *i as i64,
                Some(Bson::Int64(i)) => *i,
                _ => -1,
            },
            Ok(None) => -1,
            Err(e) => return Ok(fail(e)),
        },
        Err(e) => return Ok(fail(e)),
    };
    if failed >= 0 {
        let msg = act.requires.get(failed as usize).map(|(_, m)| m.clone());
        return Ok(
            json!({ "ok": false, "action": name, "rejected": true, "error": msg, "rule": failed }),
        );
    }

    let mut pipeline = vec![doc! { "$documents": [room] }];
    pipeline.extend(book.update_pipeline(act, &b, bson_now(), bson_now(), bson_now()));
    let out = match state.db.aggregate(pipeline).await {
        Ok(mut c) => match c.try_next().await {
            Ok(d) => d,
            Err(e) => return Ok(fail(e)),
        },
        Err(e) => return Ok(fail(e)),
    };
    let out = out.ok_or_else(|| ApiError::internal("Simulation produced no document"))?;
    if out.get_i64("stateVersion").unwrap_or(1) == 1 {
        return Ok(
            json!({ "ok": false, "action": name, "error": format!("State would grow past {} KB", MAX_ROOM_STATE_BYTES / 1024) }),
        );
    }
    let next = out
        .get("state")
        .and_then(|s| bson::from_bson::<Value>(s.clone()).ok())
        .unwrap_or_else(|| json!({}));
    let views: Map<String, Value> = (0..players)
        .map(|i| {
            let uid = format!("player-{i}");
            let view = project_state(&next, &uid);
            (uid, view)
        })
        .collect();
    Ok(json!({ "ok": true, "action": name, "as": me, "state": next, "views": views }))
}

// ---------------------------------------------------------------------------
// HTTP: game admins deploy with their own token; everyone can read the shape.
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct PutRulesReq {
    pub rules: Value,
}

pub async fn put_mode_rules(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
    Json(req): Json<PutRulesReq>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden(
            "Only game admin/owner roles can deploy rules",
        ));
    }
    Ok(Json(
        upsert_internal(&state, &player.app_id, &mode, req.rules).await?,
    ))
}

pub async fn get_mode_rules(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
) -> Result<Json<Value>, ApiError> {
    get_internal(&state, &player.app_id, &mode, player.is_privileged())
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::not_found("No rules deployed for this mode"))
}

pub async fn delete_mode_rules(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(mode): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden(
            "Only game admin/owner roles can remove rules",
        ));
    }
    let deleted = delete_internal(&state, &player.app_id, &mode).await?;
    Ok(Json(json!({ "deleted": deleted })))
}

pub async fn get_templates() -> Json<Value> {
    Json(json!({ "data": templates() }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn written_roots(book: &Rulebook) -> BTreeSet<String> {
        book.actions
            .values()
            .flat_map(|a| a.steps.iter())
            .flat_map(|s| s.set.iter())
            .map(|(p, _)| p.split('.').next().unwrap_or("").to_string())
            .collect()
    }

    fn book(v: Value) -> Result<Rulebook, String> {
        compile(&v)
    }

    #[test]
    fn builtins_compile() {
        for id in builtin_ids() {
            assert!(builtin(id).is_some(), "{id}");
        }
        let bj = builtin("blackjack").unwrap();
        assert!(bj.actions.contains_key("deal"));
        assert!(written_roots(&bj).contains("secret"));
    }

    #[test]
    fn rejects_bad_field_paths_and_javascript() {
        let err = book(json!({ "actions": { "go": { "set": { "x": "$board" } } } })).unwrap_err();
        assert!(err.contains("$state.board"), "{err}");
        let err =
            book(json!({ "actions": { "go": { "set": { "x": "$$ROOT.vault" } } } })).unwrap_err();
        assert!(err.contains("ROOT"), "{err}");
        let err = book(
            json!({ "actions": { "go": { "set": { "x": { "$function": { "body": "1" } } } } } }),
        )
        .unwrap_err();
        assert!(err.contains("JavaScript"), "{err}");
        let err =
            book(json!({ "actions": { "go": { "set": { "a": 1, "a.b": 2 } } } })).unwrap_err();
        assert!(err.contains("overlap"), "{err}");
        let err = book(json!({ "actions": { "go": { "set": { "board.0": 1 } } } })).unwrap_err();
        assert!(err.contains("$setAt"), "{err}");
        let err = book(json!({ "action": {} })).unwrap_err();
        assert!(err.contains("Unknown top-level key"), "{err}");
    }

    #[test]
    fn end_needs_when_and_gets_the_same_checks_as_moves() {
        let go = json!({ "go": { "set": { "x": 1 } } });
        let err = book(json!({ "actions": go, "end": { "winners": [] } })).unwrap_err();
        assert!(err.contains("when"), "{err}");
        let err = book(json!({ "actions": go, "end": { "when": true, "loser": 1 } })).unwrap_err();
        assert!(err.contains("unknown key 'loser'"), "{err}");
        let err = book(json!({
            "actions": go,
            "end": { "when": { "$function": { "body": "1" } } },
        }))
        .unwrap_err();
        assert!(err.contains("JavaScript"), "{err}");
        for id in builtin_ids() {
            assert!(
                builtin(id).unwrap().end.is_some(),
                "{id} declares when it ends"
            );
        }
    }

    #[test]
    fn conditional_nested_sets_need_declared_parents() {
        let err = book(json!({
            "actions": { "go": { "set": [{ "if": true, "set": { "x.y": 1 } }] } }
        }))
        .unwrap_err();
        assert!(err.contains("declare 'x'"), "{err}");
        assert!(
            book(json!({
                "state": { "x": {} },
                "actions": { "go": { "set": [{ "if": true, "set": { "x.y": 1 } }] } }
            }))
            .is_ok()
        );
    }

    #[test]
    fn defines_cannot_recurse() {
        let err = book(json!({
            "define": { "a": { "$call": "b" }, "b": { "$call": "a" } },
            "actions": { "go": { "set": { "x": { "$call": "a" } } } }
        }))
        .unwrap_err();
        assert!(err.contains("recurse"), "{err}");
    }

    #[test]
    fn params_are_validated_and_only_reach_mongo_as_literals() {
        let b = book(json!({
            "actions": { "move": {
                "params": { "cell": { "type": "int", "min": 0, "max": 8 }, "note": { "type": "string", "optional": true } },
                "set": { "last": "$$action.cell" }
            } }
        }))
        .unwrap();
        assert!(
            b.parse_action(&json!({ "type": "move", "cell": 9 }))
                .is_err()
        );
        assert!(
            b.parse_action(&json!({ "type": "move", "cell": 1.5 }))
                .is_err()
        );
        assert!(
            b.parse_action(&json!({ "type": "move", "cell": 1, "extra": 1 }))
                .is_err()
        );
        assert!(b.parse_action(&json!({ "type": "jump" })).is_err());
        // One action: the type may be omitted.
        let (name, _, params) = b.parse_action(&json!({ "cell": 4 })).unwrap();
        assert_eq!(name, "move");
        assert_eq!(params.get_i32("cell").unwrap(), 4);
        assert_eq!(params.get("note"), Some(&Bson::Null));

        // A hostile string param stays inert: it is wrapped in $literal.
        let s = book(json!({
            "actions": { "say": { "params": { "t": { "type": "string" } }, "set": { "t": "$$action.t" } } }
        }))
        .unwrap();
        let (_, act2, params2) = s
            .parse_action(&json!({ "type": "say", "t": "$state.secret" }))
            .unwrap();
        let bound = s.step_stages(
            act2,
            &Bindings {
                me: "u".into(),
                action: params2,
            },
        );
        let text = format!("{bound:?}");
        assert!(text.contains("$literal"), "{text}");
    }

    #[test]
    fn seats_add_a_guard_first() {
        let b = book(json!({ "seats": 2, "actions": { "go": { "set": { "x": 1 } } } })).unwrap();
        let act = &b.actions["go"];
        assert_eq!(act.requires.len(), 1);
        assert!(act.requires[0].1.contains("all 2 seats"));
    }

    #[test]
    fn after_steps_run_after_every_action() {
        let b = book(json!({
            "actions": { "a": { "set": { "x": 1 } }, "b": { "set": { "y": 1 } } },
            "after": [{ "if": true, "set": { "z": 2 } }]
        }))
        .unwrap();
        assert_eq!(b.actions["a"].steps.len(), 2);
        assert!(b.actions["b"].steps[1].when.is_some());
    }
}
