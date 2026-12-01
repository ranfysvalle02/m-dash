//! Functions that run when something happens in a game, instead of when a
//! player calls them.
//!
//! A function opts in with `export const on = "room.end"` (or an array of event
//! types). Two events exist:
//!
//! - `room.end`: a rules room reached its rulebook's `end` (a winner, a draw, a
//!   settled Blackjack round). MongoDB decided the outcome, so it can be trusted.
//! - `board.best`: a player's entry on a `writer: "server"` board improved. Only
//!   server-written boards raise it; on a client board any player could post
//!   new "bests" at will.
//!
//! Delivery is at least once and never lost: the write that causes an event (the
//! move, the score) and one `fn_events` record per subscribed function commit in
//! the same MongoDB transaction. A worker on every m-dash node claims due records
//! with a lease (`due` moves into the future), runs the function, and deletes the
//! record. A node that dies mid-run leaves the lease to expire, and another node
//! picks the record up. Failures retry twice with backoff, then give up (the
//! function's logs keep every attempt). Writes made by an event-run function do
//! not raise new events, so handlers can't trigger each other in a loop.

use std::{sync::Arc, time::Duration};

use bson::{Bson, Document, doc};
use futures_util::TryStreamExt;
use mongodb::{
    ClientSession, Collection,
    error::{Error as MongoError, TRANSIENT_TRANSACTION_ERROR, UNKNOWN_TRANSACTION_COMMIT_RESULT},
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use serde_json::{Value, json};
use tracing::warn;

use crate::{
    config::{AppState, bson_after, bson_now},
    error::ApiError,
    functions::{self, Caller, EventRun, Failure},
    vibe::{give_back_daily_quota, take_daily_quota},
};

pub const EVENTS: &str = "fn_events";
pub const ROOM_END: &str = "room.end";
pub const BOARD_BEST: &str = "board.best";
pub const TYPES: [&str; 2] = [ROOM_END, BOARD_BEST];

const LEASE: Duration = Duration::from_secs(90);
const MAX_ATTEMPTS: i32 = 3;
const POLL: Duration = Duration::from_secs(1);
const MAX_IN_FLIGHT: usize = 8;
const RECORD_TTL: Duration = Duration::from_secs(3 * 86_400);

fn events(state: &AppState) -> Collection<Document> {
    state.db.collection(EVENTS)
}

/// Names of this game's functions subscribed to `kind`. Cached for 2 s per node;
/// a deploy on this node takes effect at once, elsewhere within the TTL.
pub async fn handlers(
    state: &AppState,
    app_id: &str,
    kind: &str,
) -> Result<Arc<Vec<String>>, ApiError> {
    let key = (app_id.to_string(), kind.to_string());
    if let Some(hit) = state.fn_listeners.get(&key).await {
        return Ok(hit);
    }
    let found = Arc::new(lookup(state, app_id, kind).await?);
    state.fn_listeners.insert(key, found.clone()).await;
    Ok(found)
}

/// Drops this game's cached listeners after a deploy or delete.
pub async fn forget(state: &AppState, app_id: &str) {
    for kind in TYPES {
        state
            .fn_listeners
            .invalidate(&(app_id.to_string(), kind.to_string()))
            .await;
    }
}

async fn lookup(state: &AppState, app_id: &str, kind: &str) -> Result<Vec<String>, ApiError> {
    let mut cursor = state
        .db
        .collection::<Document>(functions::FUNCTIONS)
        .find(doc! { "appId": app_id, "on": kind })
        .projection(doc! { "name": 1 })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut out = Vec::new();
    while let Some(d) = cursor
        .try_next()
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        if let Ok(name) = d.get_str("name") {
            out.push(name.to_string());
        }
    }
    Ok(out)
}

/// One record per handler. `key` makes the event unique in this game, so the
/// same event can never be queued twice for a function; `event.id` is what the
/// function sees (handy as an idempotency key).
pub fn records(
    app_id: &str,
    kind: &str,
    key: &str,
    handlers: &[String],
    mut event: Document,
) -> Vec<Document> {
    let id = format!("{kind}:{key}");
    event.insert("type", kind);
    event.insert("id", &id);
    let now = bson_now();
    handlers
        .iter()
        .map(|name| {
            doc! {
                "_id": format!("{app_id}:{id}:{name}"),
                "appId": app_id,
                "fn": name,
                "type": kind,
                "event": event.clone(),
                "due": now,
                "attempts": 0_i32,
                "createdAt": now,
                "expiresAt": bson_after(RECORD_TTL),
            }
        })
        .collect()
}

/// Queues `records` inside the caller's transaction.
pub async fn queue(
    state: &AppState,
    session: &mut ClientSession,
    records: Vec<Document>,
) -> Result<(), MongoError> {
    if records.is_empty() {
        return Ok(());
    }
    events(state)
        .insert_many(records)
        .session(session)
        .await
        .map(|_| ())
}

/// Starts this node's worker right away instead of at its next poll.
pub fn wake(state: &AppState) {
    state.fn_wake.notify_one();
}

pub fn is_transient(e: &MongoError) -> bool {
    e.contains_label(TRANSIENT_TRANSACTION_ERROR)
}

/// Commits, retrying the commit itself when its outcome is unknown.
pub async fn commit(session: &mut ClientSession) -> Result<(), MongoError> {
    let mut tries = 0;
    loop {
        match session.commit_transaction().await {
            Err(e) if e.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT) && tries < 3 => {
                tries += 1;
            }
            other => return other,
        }
    }
}

// ---------------------------------------------------------------------------
// The worker
// ---------------------------------------------------------------------------

/// Claims due records on this node until shutdown. Runs on every node; leases
/// keep two nodes from running the same record at once.
pub async fn run_worker(state: AppState) {
    let mut shutdown = state.shutdown_tx.subscribe();
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT));
    loop {
        loop {
            let Ok(permit) = slots.clone().acquire_owned().await else {
                return;
            };
            match claim(&state).await {
                Ok(Some(record)) => {
                    let state = state.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        process(&state, record).await;
                    });
                }
                Ok(None) => break,
                Err(e) => {
                    warn!("fn_events claim failed: {e}");
                    break;
                }
            }
        }
        tokio::select! {
            _ = shutdown.recv() => return,
            _ = state.fn_wake.notified() => {}
            _ = tokio::time::sleep(POLL) => {}
        }
    }
}

/// Takes the oldest due record and pushes its `due` past the lease.
async fn claim(state: &AppState) -> Result<Option<Document>, MongoError> {
    let now = bson_now();
    events(state)
        .find_one_and_update(
            doc! { "due": { "$lte": now } },
            doc! { "$set": { "due": bson_after(LEASE) }, "$inc": { "attempts": 1 } },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .sort(doc! { "due": 1 })
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
}

async fn finish(state: &AppState, record: &Document) {
    let _ = events(state)
        .delete_one(doc! { "_id": record.get("_id"), "attempts": record.get("attempts") })
        .await;
}

async fn retry_in(state: &AppState, record: &Document, delay: Duration, refund: bool) {
    let mut update = doc! { "$set": { "due": bson_after(delay) } };
    if refund {
        update.insert("$inc", doc! { "attempts": -1 });
    }
    let _ = events(state)
        .update_one(
            doc! { "_id": record.get("_id"), "attempts": record.get("attempts") },
            update,
        )
        .await;
}

async fn process(state: &AppState, record: Document) {
    let app_id = record.get_str("appId").unwrap_or_default().to_string();
    let name = record.get_str("fn").unwrap_or_default().to_string();
    let kind = record.get_str("type").unwrap_or_default().to_string();
    let attempts = record.get_i32("attempts").unwrap_or(1);
    let event = record
        .get_document("event")
        .map(|d| functions::bson_to_json(&Bson::Document(d.clone())))
        .unwrap_or(Value::Null);

    // The function was deleted or no longer listens for this event.
    let (source, on) = match functions::load_source(state, &app_id, &name).await {
        Ok(Some(found)) => found,
        Ok(None) => {
            finish(state, &record).await;
            return;
        }
        Err(_) => {
            retry_in(state, &record, Duration::from_secs(5), true).await;
            return;
        }
    };
    if !on.iter().any(|t| t == &kind) {
        finish(state, &record).await;
        return;
    }
    let caller = Caller::event(&kind);
    let quota = format!("fn:{app_id}");
    match take_daily_quota(state, &quota, state.cfg.fn_app_daily_cap).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            let outcome = functions::Outcome::failed(Failure::Limit(
                "This game has used today's server function calls".into(),
            ));
            functions::record(state, &app_id, &name, &caller, &outcome);
            finish(state, &record).await;
            return;
        }
        Err(_) => {
            retry_in(state, &record, Duration::from_secs(5), true).await;
            return;
        }
    }

    let event_id = event.get("id").and_then(Value::as_str).unwrap_or_default();
    let run = EventRun {
        scope: format!("{event_id}:{name}"),
        event: event.clone(),
    };
    let outcome = match functions::execute(
        state,
        &app_id,
        source,
        caller.clone(),
        Value::Null,
        Some(run),
    )
    .await
    {
        Ok(o) => o,
        // Busy executors aren't the function's fault: try again soon, uncounted.
        Err(_) => {
            give_back_daily_quota(state, &quota).await;
            retry_in(state, &record, Duration::from_secs(2), true).await;
            return;
        }
    };
    functions::record(state, &app_id, &name, &caller, &outcome);
    match &outcome.result {
        Ok(_) | Err(Failure::Invalid(_)) => finish(state, &record).await,
        Err(_) if attempts >= MAX_ATTEMPTS => finish(state, &record).await,
        Err(_) => {
            let backoff = Duration::from_secs(5 * 4u64.pow((attempts - 1).max(0) as u32));
            retry_in(state, &record, backoff, false).await;
        }
    }
}

/// A sample event for Studio's Run box. Player lists start empty: Studio's
/// hint asks for real player ids to see writes like XP land.
pub fn sample(kind: &str) -> Value {
    match kind {
        BOARD_BEST => json!({
            "type": BOARD_BEST, "id": "board.best:sample", "board": "reaction", "period": "all",
            "userId": "PLAYER_ID", "username": "ace", "displayName": "Ace", "score": 750, "previous": 700,
        }),
        _ => json!({
            "type": ROOM_END, "id": "room.end:sample", "key": true,
            "room": { "code": "ABCDE", "mode": "ttt", "rules": "tic-tac-toe", "state": {}, "seats": [], "members": [] },
            "players": [], "winners": [],
        }),
    }
}
