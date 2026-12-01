use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{
        Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::IntoResponse,
};
use bson::{Bson, Document, doc};
use futures_util::{SinkExt, StreamExt};
use mongodb::Collection;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};

use crate::{
    auth::{Identity, VerifiedPlayer, verify_token_with_mstash},
    chat::{authorize_channel, insert_chat_message},
    config::{
        AppState, MAX_SIGNAL_BYTES, MAX_SUBS_PER_CONN, MAX_WS_FRAME_BYTES, bson_after, bson_now,
    },
    error::ApiError,
    host,
    hub::{ConnId, Frame, FrameSender},
    presence::upsert_presence,
    profiles,
    rooms::{apply_room_action, apply_room_state_cas},
    routing,
};

#[derive(Deserialize)]
pub struct WsQuery {
    app: Option<String>,
}

pub async fn get_ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    Query(q): Query<WsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let query_app = q.app.unwrap_or_default();
    if !query_app.is_empty() && !query_app.starts_with("pk_") {
        return Err(ApiError::bad_request("Malformed ?app= parameter"));
    }
    Ok(ws
        .max_message_size(MAX_WS_FRAME_BYTES)
        .on_upgrade(move |socket| handle_ws_connection(socket, state, query_app)))
}

fn is_valid_broadcast_event(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && !matches!(
            name,
            "room.created"
                | "room.updated"
                | "room.closed"
                | "room.removed"
                | "chat.message"
                | "rtc.signal"
                | "presence.update"
                | "board.score"
                | "resync"
        )
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

async fn handle_ws_connection(socket: WebSocket, state: AppState, query_app: String) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let conn_id: ConnId = rand::random();

    // 1. Require initial auth frame within 5s
    let first_frame = tokio::time::timeout(Duration::from_secs(5), ws_rx.next()).await;
    let Ok(Some(Ok(Message::Text(raw_auth)))) = first_frame else {
        let _ = ws_tx
            .send(Message::Text(
                json!({ "op": "err", "code": "auth_timeout", "error": "Expected auth frame within 5s" })
                    .to_string()
                    .into(),
            ))
            .await;
        return;
    };

    let Ok(auth_msg) = serde_json::from_str::<Value>(&raw_auth) else {
        return;
    };
    if auth_msg["op"] != "auth" {
        let _ = ws_tx
            .send(Message::Text(
                json!({ "op": "err", "code": "auth_required", "error": "First frame must be op=auth" })
                    .to_string()
                    .into(),
            ))
            .await;
        return;
    }

    let app_pk = auth_msg["app"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(&query_app);
    let token = auth_msg["token"].as_str().unwrap_or("");
    let auth_id = auth_msg.get("id").cloned().unwrap_or(Value::Null);

    let (player, identity) = match verify_token_with_mstash(&state, app_pk, token).await {
        Ok(res) => res,
        Err(err) => {
            let _ = ws_tx
                .send(Message::Text(
                    json!({ "op": "err", "id": auth_id, "code": err.code, "error": err.message })
                        .to_string()
                        .into(),
                ))
                .await;
            return;
        }
    };

    if !state
        .hub
        .register_conn(&player.app_id, &player.uid, conn_id)
    {
        let _ = ws_tx
            .send(Message::Text(
                json!({ "op": "err", "id": auth_id, "code": "too_many_connections", "error": "Max 5 WS connections per user" })
                    .to_string()
                    .into(),
            ))
            .await;
        return;
    }

    state.metrics.active_ws.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel::<Frame>(256);
    let subs = Arc::new(Mutex::new(HashSet::<String>::new()));
    // Rooms this connection hosts (learned from its pulses), kept alive by the
    // beat task below for as long as the browser keeps answering pings.
    let hosted = Arc::new(Mutex::new(HashSet::<String>::new()));
    let last_seen = Arc::new(AtomicU64::new(now_ms()));

    // Auto-subscribe user inbox for direct signaling and kicks
    let user_ch = format!("user:{}", player.uid);
    state
        .hub
        .subscribe(&player.app_id, &user_ch, conn_id, &player.uid, tx.clone());
    subs.lock().await.insert(user_ch);

    let profile = profiles::resolve(&state, &player, &identity).await;
    let _ = tx
        .send(Frame::control(
            json!({
                "op": "ack",
                "id": auth_id,
                "ok": true,
                "data": {
                    "uid": player.uid,
                    "username": profile.username,
                    "displayName": profile.display_name,
                    "avatar": profile.avatar,
                }
            })
            .to_string(),
        ))
        .await;

    let mut shutdown_rx = state.shutdown_tx.subscribe();
    let ping_every = state.cfg.ws_ping_every.max(Duration::from_millis(200));
    // Beat often enough to stay well inside the stale threshold; dead after two missed pings.
    let beat_every =
        (state.cfg.host_stale / 3).clamp(Duration::from_millis(200), Duration::from_secs(5));
    let alive_within = ping_every * 2 + Duration::from_secs(5);
    let writer = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(ping_every);
        loop {
            tokio::select! {
                Some(frame) = rx.recv() => {
                    if ws_tx.send(Message::Text(frame.json)).await.is_err() {
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
                _ = shutdown_rx.recv() => {
                    let _ = ws_tx.send(Message::Close(None)).await;
                    break;
                }
            }
        }
    });

    let beater = {
        let (state, hosted, last_seen) = (state.clone(), hosted.clone(), last_seen.clone());
        let (app_id, uid) = (player.app_id.clone(), player.uid.clone());
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(beat_every);
            loop {
                tick.tick().await;
                let codes: Vec<String> = hosted.lock().await.iter().cloned().collect();
                let alive = now_ms().saturating_sub(last_seen.load(Ordering::Relaxed))
                    < alive_within.as_millis() as u64;
                if alive && !codes.is_empty() {
                    host::beat_hosted_rooms(&state, &app_id, &uid, &codes).await;
                }
            }
        })
    };

    while let Some(Ok(frame)) = ws_rx.next().await {
        last_seen.store(now_ms(), Ordering::Relaxed);
        match frame {
            Message::Text(text) => {
                if player.is_expired() {
                    send_ws_err(
                        &tx,
                        Value::Null,
                        "token_expired",
                        "Session token expired",
                        None,
                    );
                    break;
                }
                let Ok(msg) = serde_json::from_str::<Value>(&text) else {
                    send_ws_err(&tx, Value::Null, "bad_json", "Invalid JSON frame", None);
                    continue;
                };
                dispatch_ws_frame(
                    &state,
                    &player,
                    &identity,
                    conn_id,
                    &tx,
                    (&subs, &hosted),
                    msg,
                )
                .await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    let final_subs = subs.lock().await.clone();
    state
        .hub
        .unregister_conn(&player.app_id, &player.uid, conn_id, &final_subs);
    state.metrics.active_ws.fetch_sub(1, Ordering::Relaxed);
    beater.abort();
    writer.abort();
}

type SharedSet = Arc<Mutex<HashSet<String>>>;

// Server pings (MDASH_WS_PING) are answered by the browser itself, without
// running page JavaScript, so they prove a host's tab is alive even while its
// timers are throttled in the background.

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn send_ws_err(tx: &FrameSender, id: Value, code: &str, error: &str, data: Option<Value>) {
    let mut payload = json!({
        "op": "err",
        "id": id,
        "code": code,
        "error": error,
    });
    if let Some(d) = data {
        payload["data"] = d;
    }
    let _ = tx.try_send(Frame::control(payload.to_string()));
}

fn send_ws_ack(tx: &FrameSender, id: Value, data: Value) {
    let _ = tx.try_send(Frame::control(
        json!({
            "op": "ack",
            "id": id,
            "ok": true,
            "data": data,
        })
        .to_string(),
    ));
}

async fn dispatch_ws_frame(
    state: &AppState,
    player: &VerifiedPlayer,
    identity: &Identity,
    conn_id: ConnId,
    tx: &FrameSender,
    // This connection's channel subscriptions and the rooms it hosts.
    (subs, hosted): (&SharedSet, &SharedSet),
    msg: Value,
) {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let op = msg["op"].as_str().unwrap_or("");

    match op {
        "ping" => {
            let _ = tx.try_send(Frame::control(json!({ "op": "pong" }).to_string()));
        }
        "sub" => {
            let Some(arr) = msg["channels"].as_array() else {
                send_ws_err(tx, id, "bad_request", "channels array required", None);
                return;
            };
            let mut subscribed = Vec::new();
            let mut guard = subs.lock().await;
            for item in arr {
                if guard.len() >= MAX_SUBS_PER_CONN {
                    break;
                }
                let Some(ch) = item.as_str() else { continue };
                match authorize_channel(&state.db, player, ch).await {
                    Ok(true) => {
                        state
                            .hub
                            .subscribe(&player.app_id, ch, conn_id, &player.uid, tx.clone());
                        guard.insert(ch.to_string());
                        subscribed.push(ch.to_string());
                    }
                    _ => {
                        send_ws_err(
                            tx,
                            id.clone(),
                            "forbidden",
                            &format!("Cannot subscribe to {ch}"),
                            None,
                        );
                        return;
                    }
                }
            }
            send_ws_ack(tx, id, json!({ "channels": subscribed }));
        }
        "unsub" => {
            if let Some(arr) = msg["channels"].as_array() {
                let mut guard = subs.lock().await;
                for item in arr {
                    if let Some(ch) = item.as_str()
                        && !ch.starts_with("user:")
                    {
                        state.hub.unsubscribe(&player.app_id, ch, conn_id);
                        guard.remove(ch);
                    }
                }
            }
            send_ws_ack(tx, id, json!({}));
        }
        "room.state" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let Some(if_version) = msg["ifVersion"].as_i64() else {
                send_ws_err(tx, id, "bad_request", "ifVersion required", None);
                return;
            };
            let new_state = msg.get("state").cloned().unwrap_or(Value::Null);
            match apply_room_state_cas(state, player, &code, new_state, if_version).await {
                Ok(doc) => send_ws_ack(
                    tx,
                    id,
                    json!({ "stateVersion": doc.get_i64("stateVersion").unwrap_or(0) }),
                ),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        "room.pulse" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            match host::pulse_room(state, player, &code).await {
                Ok(res) => {
                    let mut set = hosted.lock().await;
                    if res["isHost"] == true {
                        set.insert(code);
                    } else {
                        set.remove(&code);
                    }
                    drop(set);
                    send_ws_ack(tx, id, res);
                }
                Err(err) => {
                    hosted.lock().await.remove(&code);
                    send_ws_err(tx, id, err.code, &err.message, err.data);
                }
            }
        }
        "room.unhost" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            hosted.lock().await.remove(&code);
            send_ws_ack(tx, id, json!({}));
        }
        "room.action" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let action = msg.get("action").cloned().unwrap_or_else(|| json!({}));
            let if_version = msg.get("ifVersion").and_then(|v| v.as_i64());
            let profile = profiles::resolve(state, player, identity).await;
            match apply_room_action(state, player, &profile, &code, action, if_version).await {
                Ok(res) => send_ws_ack(tx, id, res),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        "room.broadcast" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let event_name = msg["event"].as_str().unwrap_or("cursor");
            if !is_valid_broadcast_event(event_name) {
                send_ws_err(tx, id, "bad_request", "Invalid broadcast event name", None);
                return;
            }
            let rl_key = format!("bcast:{}:{}", player.app_id, player.uid);
            if !state.limiter.allow(&rl_key, 20.0, 20.0) {
                state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
                send_ws_err(
                    tx,
                    id,
                    "rate_limited",
                    "Broadcast rate limit exceeded",
                    None,
                );
                return;
            }
            let room_ch = format!("room:{code}");
            // Check Hub directly so kicked/evicted connections are immediately blocked
            if !state.hub.is_subscribed(&player.app_id, &room_ch, conn_id) {
                subs.lock().await.remove(&room_ch);
                send_ws_err(
                    tx,
                    id,
                    "forbidden",
                    "Must be subscribed to room channel before broadcasting",
                    None,
                );
                return;
            }
            let eph: Collection<Document> = state.db.collection("ephemeral");
            let _ = eph
                .insert_one(doc! {
                    "appId": &player.app_id,
                    "roomCode": &code,
                    "from": &player.uid,
                    "event": event_name,
                    "data": bson::to_bson(&msg["data"]).unwrap_or(Bson::Null),
                    "createdAt": bson_now(),
                    "expiresAt": bson_after(Duration::from_secs(5)),
                })
                .await;
            send_ws_ack(tx, id, json!({}));
        }
        "chat.send" => {
            let channel = msg["channel"].as_str().unwrap_or("");
            let text = msg["text"].as_str().unwrap_or("");
            let profile = profiles::resolve(state, player, identity).await;
            match insert_chat_message(state, player, &profile, channel, text).await {
                Ok(saved) => send_ws_ack(tx, id, json!({ "message": saved })),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        "rtc.signal" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let to = msg["to"].as_str().unwrap_or("");
            let payload = msg.get("payload").cloned().unwrap_or(Value::Null);

            if serde_json::to_vec(&payload).map(|v| v.len()).unwrap_or(0) > MAX_SIGNAL_BYTES {
                send_ws_err(
                    tx,
                    id,
                    "bad_request",
                    "WebRTC signal payload exceeds 16 KB",
                    None,
                );
                return;
            }
            let rl_key = format!("rtc:{}:{}", player.app_id, player.uid);
            if !state.limiter.allow(&rl_key, 30.0, 3.0) {
                state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
                send_ws_err(
                    tx,
                    id,
                    "rate_limited",
                    "WebRTC signaling rate limit exceeded",
                    None,
                );
                return;
            }

            let rooms: Collection<Document> = state.db.collection("rooms");
            let peers_in_room = rooms
                .find_one(doc! {
                    "_id": routing::room_id(&player.app_id, &code),
                    "status": { "$ne": "closed" },
                    "members.userId": { "$all": [&player.uid, to] }
                })
                .await
                .ok()
                .flatten()
                .is_some();

            if !peers_in_room {
                send_ws_err(
                    tx,
                    id,
                    "forbidden",
                    "Both peers must be active members of the room",
                    None,
                );
                return;
            }

            let signals: Collection<Document> = state.db.collection("signals");
            let _ = signals
                .insert_one(doc! {
                    "appId": &player.app_id,
                    "roomCode": &code,
                    "from": &player.uid,
                    "to": to,
                    "payload": bson::to_bson(&payload).unwrap_or(Bson::Null),
                    "createdAt": bson_now(),
                    "expiresAt": bson_after(Duration::from_secs(15)),
                })
                .await;

            send_ws_ack(tx, id, json!({}));
        }
        "presence.set" => {
            let status = msg["status"].as_str().unwrap_or("online");
            let room_code = msg["roomCode"].as_str();
            let meta = msg.get("meta").cloned();
            let profile = profiles::resolve(state, player, identity).await;
            match upsert_presence(state, player, &profile, status, room_code, meta).await {
                Ok(p) => send_ws_ack(tx, id, p),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        _ => send_ws_err(tx, id, "unknown_op", &format!("Unsupported op: {op}"), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_broadcast_event_names() {
        assert!(is_valid_broadcast_event("cursor"));
        assert!(is_valid_broadcast_event("emote.wave-1"));
        assert!(!is_valid_broadcast_event(""));
        assert!(!is_valid_broadcast_event("room.closed"));
        assert!(!is_valid_broadcast_event("room.updated"));
        assert!(!is_valid_broadcast_event("rtc.signal"));
        assert!(!is_valid_broadcast_event("bad event!"));
    }
}
