//! Multi-node load test: N m-dash nodes on one replica set, many rooms, many
//! WebSocket players, sustained room-state writes.
//!
//! ```bash
//! MDASH_TEST_MONGO_URI='mongodb://127.0.0.1:27017/?directConnection=true' \
//!   cargo test --release --test load -- --ignored --nocapture
//! ```
//!
//! Knobs: LOAD_NODES (3), LOAD_ROOMS (60), LOAD_PLAYERS (4), LOAD_WRITES (40),
//! LOAD_REBUILD_MS (150, the minimum time between change-stream filter rebuilds).
//!
//! It measures end-to-end latency (HTTP write → MongoDB commit → change stream
//! → WebSocket frame on every subscriber), write throughput, and how many change
//! events each node had to read, and it asserts exactly-once, in-order delivery
//! to every socket, including late joiners whose subscriptions force live
//! filter rebuilds in the middle of the burst.

mod common;

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use common::{TestCtx, add_node, req, setup_with};
use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

const APP: &str = "pk_app_load";

fn knob(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx]
}

/// One subscriber's view: every room.updated it received, in order, as
/// (stateVersion, member count, latency µs). A join re-sends the current version
/// with one more member; an exact repeat of (version, members) is a duplicate.
type Inbox = Arc<Mutex<Vec<(i64, usize, i64)>>>;

/// Distinct versions in arrival order (joins collapse into the version they carry).
fn versions(seen: &[(i64, usize, i64)]) -> Vec<i64> {
    let mut out: Vec<i64> = Vec::new();
    for (v, _, _) in seen.iter().filter(|(v, _, _)| *v > 1) {
        if out.last() != Some(v) {
            out.push(*v);
        }
    }
    out
}

fn assert_no_duplicates(seen: &[(i64, usize, i64)], who: &str) {
    let mut keys: Vec<(i64, usize)> = seen.iter().map(|(v, m, _)| (*v, *m)).collect();
    let before = keys.len();
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(keys.len(), before, "{who} received a duplicate event");
}

async fn subscribe(base: &str, token: &str, code: &str) -> Inbox {
    let url = format!("{}/v1/ws?app={APP}", base.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    for frame in [
        json!({ "id": "a", "op": "auth", "app": APP, "token": token }),
        json!({ "id": "s", "op": "sub", "channels": [format!("room:{code}")] }),
    ] {
        ws.send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        let id = frame["id"].clone();
        loop {
            let msg = ws.next().await.unwrap().unwrap();
            if let Message::Text(t) = msg
                && let Ok(v) = serde_json::from_str::<Value>(t.as_str())
                && v["id"] == id
            {
                assert_eq!(v["op"], "ack", "{v}");
                break;
            }
        }
    }
    let inbox: Inbox = Arc::default();
    let sink = inbox.clone();
    tokio::spawn(async move {
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(t) = msg else { continue };
            let Ok(v) = serde_json::from_str::<Value>(t.as_str()) else {
                continue;
            };
            if v["event"] != "room.updated" {
                continue;
            }
            let (Some(version), Some(sent)) = (
                v["data"]["stateVersion"].as_i64(),
                v["data"]["state"]["t"].as_i64(),
            ) else {
                continue;
            };
            let members = v["data"]["members"].as_array().map_or(0, Vec::len);
            sink.lock().await.push((version, members, now_us() - sent));
        }
    });
    inbox
}

struct Room {
    code: String,
    host: String,
}

struct Outcome {
    label: &'static str,
    writes: usize,
    seconds: f64,
    write_ms: Vec<f64>,
    fanout_ms: Vec<f64>,
    deliveries: usize,
    stream_events: Vec<u64>,
}

/// Runs one burst. `place(room, player)` picks the node for each player.
async fn scenario(
    label: &'static str,
    nodes: &[TestCtx],
    rooms_n: usize,
    players: usize,
    writes: usize,
    place: impl Fn(usize, usize) -> usize,
) -> Outcome {
    let client = reqwest::Client::new();
    let tag = format!("{label}{}", now_us() % 100_000);

    // Rooms: created and joined over HTTP on each player's node.
    let mut rooms = Vec::new();
    for r in 0..rooms_n {
        let host = format!("{tag}-h{r}");
        let created: Value = req(&client, Method::POST, &nodes[place(r, 0)].base, "/v1/rooms", APP, &host)
            .json(&json!({ "mode": "load", "visibility": "private", "maxPlayers": players + 1, "state": { "n": 0, "t": 0 } }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let code = created["code"].as_str().unwrap().to_string();
        for p in 1..players {
            let status = req(
                &client,
                Method::POST,
                &nodes[place(r, p)].base,
                &format!("/v1/rooms/{code}/join"),
                APP,
                &format!("{tag}-p{r}-{p}"),
            )
            .send()
            .await
            .unwrap()
            .status();
            assert_eq!(status, 200);
        }
        rooms.push(Room { code, host });
    }

    // Every player watches its room over WebSocket on its own node.
    let mut inboxes: Vec<Vec<Inbox>> = Vec::new();
    for (r, room) in rooms.iter().enumerate() {
        let mut per_room = Vec::new();
        for p in 0..players {
            let token = if p == 0 {
                room.host.clone()
            } else {
                format!("{tag}-p{r}-{p}")
            };
            per_room.push(subscribe(&nodes[place(r, p)].base, &token, &room.code).await);
        }
        inboxes.push(per_room);
    }
    tokio::time::sleep(Duration::from_millis(800)).await;
    let before: Vec<u64> = nodes
        .iter()
        .map(|n| n.state.metrics.stream_events.load(Ordering::Relaxed))
        .collect();

    // Burst: each room's host writes `writes` versions back to back while, halfway
    // through, a late joiner subscribes on a different node (forcing a rebuild).
    let started = Instant::now();
    let mut tasks = Vec::new();
    let late: Arc<Mutex<Vec<Inbox>>> = Arc::default();
    for (r, room) in rooms.iter().enumerate() {
        let (client, code, host) = (client.clone(), room.code.clone(), room.host.clone());
        let base = nodes[place(r, 0)].base.clone();
        let late_base = nodes[(place(r, 0) + 1) % nodes.len()].base.clone();
        let late_token = format!("{tag}-late{r}");
        let late = late.clone();
        tasks.push(tokio::spawn(async move {
            let mut write_ms = Vec::with_capacity(writes);
            for v in 1..=writes as i64 {
                if v == writes as i64 / 2 {
                    let join = req(
                        &client,
                        Method::POST,
                        &late_base,
                        &format!("/v1/rooms/{code}/join"),
                        APP,
                        &late_token,
                    )
                    .send()
                    .await
                    .unwrap();
                    assert_eq!(join.status(), 200);
                    late.lock()
                        .await
                        .push(subscribe(&late_base, &late_token, &code).await);
                }
                let sent = now_us();
                let res = req(
                    &client,
                    Method::PUT,
                    &base,
                    &format!("/v1/rooms/{code}/state"),
                    APP,
                    &host,
                )
                .json(&json!({ "state": { "n": v, "t": sent }, "ifVersion": v }))
                .send()
                .await
                .unwrap();
                assert_eq!(res.status(), 200, "write {v} to {code}");
                write_ms.push((now_us() - sent) as f64 / 1000.0);
            }
            write_ms
        }));
    }
    let mut write_ms = Vec::new();
    for t in tasks {
        write_ms.extend(t.await.unwrap());
    }
    let seconds = started.elapsed().as_secs_f64();

    // Every original subscriber must see versions 2..=writes+1 exactly once, in order.
    // Fan-out latency counts the first frame of each version (the write itself).
    let expected: Vec<i64> = (2..=writes as i64 + 1).collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut complete = true;
        for per_room in &inboxes {
            for inbox in per_room {
                complete &= versions(&inbox.lock().await).len() >= writes;
            }
        }
        if complete || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut fanout_ms = Vec::new();
    for (r, per_room) in inboxes.iter().enumerate() {
        for (p, inbox) in per_room.iter().enumerate() {
            let seen = inbox.lock().await;
            let who = format!("{label}: room {r} player {p}");
            assert_no_duplicates(&seen, &who);
            assert_eq!(versions(&seen), expected, "{who} lost or reordered events");
            let mut last = 1;
            for (v, _, us) in seen.iter() {
                if *v > last {
                    fanout_ms.push(*us as f64 / 1000.0);
                    last = *v;
                }
            }
        }
    }
    // Late joiners: whatever they saw first, everything after it arrives exactly once, in order.
    for inbox in late.lock().await.iter() {
        let seen = inbox.lock().await;
        assert_no_duplicates(&seen, "late joiner");
        let got = versions(&seen);
        let last = *expected.last().unwrap();
        let first = *got.first().expect("late joiner received nothing");
        assert_eq!(
            got,
            (first..=last).collect::<Vec<_>>(),
            "{label}: late joiner saw a gap"
        );
    }

    let stream_events = nodes
        .iter()
        .zip(before)
        .map(|(n, b)| n.state.metrics.stream_events.load(Ordering::Relaxed) - b)
        .collect();
    write_ms.sort_by(f64::total_cmp);
    fanout_ms.sort_by(f64::total_cmp);
    Outcome {
        label,
        writes: rooms_n * writes,
        seconds,
        write_ms,
        deliveries: fanout_ms.len(),
        fanout_ms,
        stream_events,
    }
}

/// `count` nodes sharing one database, rebuilding filters at most every `rebuild_ms`.
async fn cluster(count: usize, rebuild_ms: u64) -> Option<Vec<TestCtx>> {
    let first = setup_with(|cfg| {
        cfg.stream_rebuild_interval = Duration::from_millis(rebuild_ms);
    })
    .await?;
    let mut nodes = vec![first];
    for i in 1..count {
        let extra = add_node(&nodes[0], &format!("dash-{i}")).await;
        nodes.push(extra);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    Some(nodes)
}

/// Small enough for every CI run: two nodes with a tight rebuild throttle, so
/// rebuilds stack up while earlier ones are still replaying.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interest_churn_keeps_delivery_exactly_once() {
    let Some(nodes) = cluster(2, 25).await else {
        eprintln!("skipping: MDASH_TEST_MONGO_URI unset");
        return;
    };
    scenario("churn-spread", &nodes, 16, 3, 30, |r, p| (r + p) % 2).await;
    scenario("churn-affinity", &nodes, 16, 3, 30, |r, _| r % 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "load test: cargo test --release --test load -- --ignored --nocapture"]
async fn nodes_fan_out_room_writes_exactly_once_under_load() {
    let rebuild_ms = knob("LOAD_REBUILD_MS", 150) as u64;
    let node_count = knob("LOAD_NODES", 3).max(1);
    let rooms = knob("LOAD_ROOMS", 60);
    let players = knob("LOAD_PLAYERS", 4).max(2);
    let writes = knob("LOAD_WRITES", 40).max(4);
    let Some(nodes) = cluster(node_count, rebuild_ms).await else {
        eprintln!("skipping: MDASH_TEST_MONGO_URI unset");
        return;
    };

    let n = nodes.len();
    let spread = scenario("spread", &nodes, rooms, players, writes, |r, p| (r + p) % n).await;
    let affinity = scenario("affinity", &nodes, rooms, players, writes, |r, _| r % n).await;

    println!(
        "\n{n} nodes · {rooms} rooms · {players} players/room (+1 late joiner) · {writes} writes/room · {} sockets · rebuild ≥{rebuild_ms} ms",
        rooms * (players + 1)
    );
    println!(
        "| Placement | Writes/s | Write p50 / p99 | Fan-out p50 / p95 / p99 / max | Deliveries | Change events read per node |"
    );
    println!("| --- | --- | --- | --- | --- | --- |");
    for o in [&spread, &affinity] {
        println!(
            "| {} | {:.0} | {:.1} / {:.1} ms | {:.1} / {:.1} / {:.1} / {:.1} ms | {} | {:?} (of {} writes) |",
            o.label,
            o.writes as f64 / o.seconds,
            percentile(&o.write_ms, 0.5),
            percentile(&o.write_ms, 0.99),
            percentile(&o.fanout_ms, 0.5),
            percentile(&o.fanout_ms, 0.95),
            percentile(&o.fanout_ms, 0.99),
            o.fanout_ms.last().copied().unwrap_or(f64::NAN),
            o.deliveries,
            o.stream_events,
            o.writes,
        );
    }

    // With room affinity, a node reads its own rooms plus the second half of the
    // rooms whose late joiner it hosts: about 1.5× its share, far below "everything".
    if n > 1 {
        let bound = affinity.writes as f64 * 1.5 / n as f64 + rooms as f64 * 4.0;
        for (i, events) in affinity.stream_events.iter().enumerate() {
            assert!(
                (*events as f64) <= bound,
                "node {i} read {events} change events; interest filtering should keep it under {bound:.0}"
            );
        }
    }
}
