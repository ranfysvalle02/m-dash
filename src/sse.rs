use std::{collections::HashSet, sync::atomic::Ordering, time::Duration};

use axum::{
    Json,
    extract::{Query, State},
    http::HeaderMap,
    response::sse::{Event as SseEvent, KeepAlive, Sse},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    auth::{AuthedUser, VerifiedPlayer},
    chat::authorize_channel,
    config::{AppState, MAX_SUBS_PER_CONN},
    error::ApiError,
    hub::{ConnId, ReplayOutcome},
};

#[derive(Clone, Debug)]
pub struct SseTicket {
    pub player: VerifiedPlayer,
    pub channels: Vec<String>,
}

#[derive(Deserialize)]
pub struct LiveTicketReq {
    channels: Option<Vec<String>>,
}

pub async fn post_live_ticket(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Json(req): Json<LiveTicketReq>,
) -> Result<Json<Value>, ApiError> {
    let requested = req.channels.unwrap_or_default();
    if requested.len() > MAX_SUBS_PER_CONN {
        return Err(ApiError::bad_request("Too many channels requested"));
    }

    let mut allowed_channels = vec![format!("user:{}", player.uid)];
    for ch in requested {
        if authorize_channel(&state.db, &player, &ch).await? && !allowed_channels.contains(&ch) {
            allowed_channels.push(ch);
        }
    }

    let rand_bytes: [u8; 16] = rand::random();
    let ticket_id = format!("sse_{}", hex::encode(rand_bytes));
    state
        .sse_tickets
        .insert(
            ticket_id.clone(),
            SseTicket {
                player,
                channels: allowed_channels.clone(),
            },
        )
        .await;

    Ok(Json(json!({
        "ticket": ticket_id,
        "expiresIn": 30,
        "channels": allowed_channels,
    })))
}

#[derive(Deserialize)]
pub struct LiveQuery {
    app: Option<String>,
    ticket: Option<String>,
}

pub async fn get_live_sse(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<LiveQuery>,
) -> Result<
    Sse<impl futures_util::Stream<Item = Result<SseEvent, std::convert::Infallible>>>,
    ApiError,
> {
    let app = q
        .app
        .filter(|a| a.starts_with("pk_"))
        .ok_or_else(|| ApiError::bad_request("Missing ?app=pk_..."))?;
    let ticket_key = q
        .ticket
        .filter(|t| t.starts_with("sse_"))
        .ok_or_else(|| ApiError::unauthorized("Missing ?ticket=sse_..."))?;

    // Single-use ticket redemption
    let ticket = state
        .sse_tickets
        .remove(&ticket_key)
        .await
        .ok_or_else(|| ApiError::unauthorized("Invalid or expired SSE ticket"))?;

    if ticket.player.app_pk != app {
        return Err(ApiError::unauthorized("SSE ticket does not match ?app="));
    }

    let last_event_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let conn_id: ConnId = rand::random();
    if !state
        .hub
        .register_conn(&ticket.player.app_id, &ticket.player.uid, conn_id)
    {
        return Err(ApiError::too_many(
            "Max concurrent live connections exceeded",
        ));
    }

    let (tx, mut rx) = mpsc::channel::<String>(256);
    let mut subs = HashSet::new();
    for ch in &ticket.channels {
        state
            .hub
            .subscribe(&ticket.player.app_id, ch, conn_id, tx.clone());
        subs.insert(ch.clone());
    }

    let mut replayed: Vec<(String, String)> = Vec::new();
    let mut replay_gap = false;
    if let Some(ref last_id) = last_event_id {
        let mut matched_any = false;
        for ch in &ticket.channels {
            if let ReplayOutcome::Replayed(evs) =
                state.hub.replay_since(&ticket.player.app_id, ch, last_id)
            {
                matched_any = true;
                replayed.extend(evs);
            }
        }
        if !matched_any {
            replay_gap = true;
        }
        // MongoDB resume-token `_data` strings sort monotonically, so ordering by
        // eventId restores chronological order across channels before replay.
        replayed.sort_by(|a, b| a.0.cmp(&b.0));
    }

    state.metrics.active_sse.fetch_add(1, Ordering::Relaxed);
    let cleanup_state = state.clone();
    let player = ticket.player.clone();

    let stream = async_stream::stream! {
        let ready = json!({ "op": "ack", "ok": true, "channels": ticket.channels }).to_string();
        yield Ok(SseEvent::default().event("ready").data(ready));

        let mut seen_ids = HashSet::new();
        if replay_gap {
            if let Some(ref last_id) = last_event_id {
                let resync = json!({
                    "op": "event",
                    "channel": "system",
                    "event": "resync",
                    "data": { "reason": "last_event_id_expired", "lastEventId": last_id },
                })
                .to_string();
                yield Ok(SseEvent::default().event("resync").data(resync));
            }
        } else {
            for (eid, msg) in replayed {
                seen_ids.insert(eid.clone());
                let parsed: Value = serde_json::from_str(&msg).unwrap_or(Value::Null);
                let ev_name = parsed["event"].as_str().unwrap_or("event");
                yield Ok(SseEvent::default().event(ev_name).id(eid).data(msg));
            }
        }

        while let Some(msg) = rx.recv().await {
            let parsed: Value = serde_json::from_str(&msg).unwrap_or(Value::Null);
            if let Some(eid) = parsed["eventId"].as_str() {
                if seen_ids.remove(eid) {
                    continue;
                }
                let ev_name = parsed["event"].as_str().unwrap_or("event");
                yield Ok(SseEvent::default().event(ev_name).id(eid).data(msg));
            } else {
                let ev_name = parsed["event"].as_str().unwrap_or("event");
                yield Ok(SseEvent::default().event(ev_name).data(msg));
            }
        }

        cleanup_state.hub.unregister_conn(&player.app_id, &player.uid, conn_id, &subs);
        cleanup_state.metrics.active_sse.fetch_sub(1, Ordering::Relaxed);
    };

    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}
