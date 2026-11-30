mod common;

use std::time::Duration;

use common::{req, setup};
use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

const APP_A: &str = "pk_app_alpha";
const APP_B: &str = "pk_app_beta";

macro_rules! ctx_or_skip {
    () => {
        match setup().await {
            Some(c) => c,
            None => {
                eprintln!("skipping: MDASH_TEST_MONGO_URI unset");
                return;
            }
        }
    };
}

// ---------------------------------------------------------------------------
// 1. Concurrent quick-match pairs players exactly, with zero overfill.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn concurrent_quick_match_pairs_without_overfill() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let n = 20;

    let mut handles = Vec::new();
    for i in 0..n {
        let client = client.clone();
        let base = ctx.base.clone();
        handles.push(tokio::spawn(async move {
            let token = format!("quicker{i}");
            let resp = req(
                &client,
                Method::POST,
                &base,
                "/v1/rooms/quick-match",
                APP_A,
                &token,
            )
            .json(&json!({ "mode": "duel", "maxPlayers": 2 }))
            .send()
            .await
            .unwrap();
            assert_eq!(resp.status(), 200);
            let body: Value = resp.json().await.unwrap();
            body["room"]["code"].as_str().unwrap().to_string()
        }));
    }

    let mut codes = std::collections::HashSet::new();
    for h in handles {
        codes.insert(h.await.unwrap());
    }

    // Inspect every distinct room: none may exceed capacity, and each player must
    // appear in exactly one room.
    let mut all_members = Vec::new();
    for code in &codes {
        let room: Value = req(
            &client,
            Method::GET,
            &ctx.base,
            &format!("/v1/rooms/{code}"),
            APP_A,
            "quicker0",
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        let members = room["members"].as_array().unwrap();
        assert!(
            members.len() <= 2,
            "room {code} overfilled: {}",
            members.len()
        );
        assert!(room["memberCount"].as_i64().unwrap() <= 2);
        for m in members {
            all_members.push(m["userId"].as_str().unwrap().to_string());
        }
    }

    let unique: std::collections::HashSet<_> = all_members.iter().collect();
    assert_eq!(
        unique.len(),
        all_members.len(),
        "a player appeared in more than one room"
    );
    assert_eq!(
        unique.len(),
        n,
        "expected all {n} players placed exactly once"
    );
}

// ---------------------------------------------------------------------------
// 2. Optimistic CAS on room state returns 409 with current version.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn room_state_cas_conflict_returns_409() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    let room: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/rooms",
        APP_A,
        "casper",
    )
    .json(&json!({ "mode": "duel", "maxPlayers": 2, "state": { "turn": 0 } }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let code = room["code"].as_str().unwrap().to_string();
    assert_eq!(room["stateVersion"].as_i64().unwrap(), 1);

    // First write at version 1 succeeds -> version 2.
    let r1 = req(
        &client,
        Method::PUT,
        &ctx.base,
        &format!("/v1/rooms/{code}/state"),
        APP_A,
        "casper",
    )
    .json(&json!({ "state": { "turn": 1 }, "ifVersion": 1 }))
    .send()
    .await
    .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.json::<Value>().await.unwrap()["stateVersion"]
            .as_i64()
            .unwrap(),
        2
    );

    // Stale write at version 1 conflicts.
    let r2 = req(
        &client,
        Method::PUT,
        &ctx.base,
        &format!("/v1/rooms/{code}/state"),
        APP_A,
        "casper",
    )
    .json(&json!({ "state": { "turn": 99 }, "ifVersion": 1 }))
    .send()
    .await
    .unwrap();
    assert_eq!(r2.status(), 409);
    let body: Value = r2.json().await.unwrap();
    assert_eq!(body["code"], "version_conflict");
    assert_eq!(body["data"]["stateVersion"].as_i64().unwrap(), 2);
}

// ---------------------------------------------------------------------------
// 3. Leaderboards are isolated across apps (tenants).
// ---------------------------------------------------------------------------
#[tokio::test]
async fn leaderboards_are_isolated_across_apps() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // App A writes a score.
    let r = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/weekly/scores",
        APP_A,
        "ada",
    )
    .json(&json!({ "score": 1840 }))
    .send()
    .await
    .unwrap();
    assert_eq!(r.status(), 200);

    // App B sees an empty board for the same board name.
    let top_b: Value = req(
        &client,
        Method::GET,
        &ctx.base,
        "/v1/boards/weekly/top",
        APP_B,
        "bob",
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(
        top_b["entries"].as_array().unwrap().len(),
        0,
        "app B leaked app A scores"
    );

    // App A sees its own score.
    let top_a: Value = req(
        &client,
        Method::GET,
        &ctx.base,
        "/v1/boards/weekly/top",
        APP_A,
        "ada",
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(top_a["entries"].as_array().unwrap().len(), 1);
    assert_eq!(top_a["entries"][0]["score"].as_f64().unwrap(), 1840.0);
}

// ---------------------------------------------------------------------------
// 4. Server-writer boards reject normal users and accept admins.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn server_writer_board_enforces_privilege() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // Admin configures a server-written board.
    let cfg = req(
        &client,
        Method::PUT,
        &ctx.base,
        "/v1/boards/anti/config",
        APP_A,
        "admin:ops",
    )
    .json(&json!({ "writer": "server" }))
    .send()
    .await
    .unwrap();
    assert_eq!(cfg.status(), 200);

    // Normal user is forbidden.
    let denied = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/anti/scores",
        APP_A,
        "ada",
    )
    .json(&json!({ "score": 500 }))
    .send()
    .await
    .unwrap();
    assert_eq!(denied.status(), 403);

    // Admin may write with an explicit userId.
    let ok = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/anti/scores",
        APP_A,
        "admin:ops",
    )
    .json(&json!({ "score": 500, "userId": "aaaaaaaaaaaaaaaaaaaaaaaa" }))
    .send()
    .await
    .unwrap();
    assert_eq!(ok.status(), 200);
}

// ---------------------------------------------------------------------------
// 5. A kicked member is evicted from the room channel and cannot broadcast.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn kicked_member_is_evicted_from_room_channel() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // Host creates a room; victim joins.
    let room: Value = req(&client, Method::POST, &ctx.base, "/v1/rooms", APP_A, "host")
        .json(&json!({ "mode": "duel", "maxPlayers": 4 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let code = room["code"].as_str().unwrap().to_string();

    let joined: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/join"),
        APP_A,
        "victim",
    )
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let victim_uid = joined["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["username"] == "victim")
        .and_then(|m| m["userId"].as_str())
        .unwrap()
        .to_string();

    // Victim opens a WebSocket, authenticates, and subscribes to the room channel.
    let ws_url = format!("{}/v1/ws?app={APP_A}", ctx.base.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws.send(Message::Text(
        json!({ "id": "1", "op": "auth", "app": APP_A, "token": "victim" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    expect_ws_ack(&mut ws, "1").await;

    ws.send(Message::Text(
        json!({ "id": "2", "op": "sub", "channels": [format!("room:{code}")] })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    expect_ws_ack(&mut ws, "2").await;

    // Broadcast works while subscribed.
    ws.send(Message::Text(
        json!({ "id": "3", "op": "room.broadcast", "code": code, "event": "cursor", "data": { "x": 1 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    assert!(
        expect_ws_reply(&mut ws, "3").await["ok"]
            .as_bool()
            .unwrap_or(false)
    );

    // Host kicks the victim.
    let kick = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/kick"),
        APP_A,
        "host",
    )
    .json(&json!({ "userId": victim_uid }))
    .send()
    .await
    .unwrap();
    assert_eq!(kick.status(), 200);

    // The change stream should deliver a room.removed event on the victim's inbox.
    let removed = wait_for_event(&mut ws, "room.removed", Duration::from_secs(8)).await;
    assert!(removed, "victim never received room.removed after kick");

    // Subsequent broadcast is rejected because the server unsubscribed the victim.
    ws.send(Message::Text(
        json!({ "id": "9", "op": "room.broadcast", "code": code, "event": "cursor", "data": { "x": 2 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let reply = expect_ws_reply(&mut ws, "9").await;
    assert_eq!(reply["op"], "err");
    assert_eq!(reply["code"], "forbidden");
}

// ---------------------------------------------------------------------------
// 6. SSE replays events missed while disconnected via Last-Event-ID.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn sse_replays_missed_events_via_last_event_id() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // Open an SSE stream subscribed to a board channel.
    let ticket: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/live/ticket",
        APP_A,
        "watcher",
    )
    .json(&json!({ "channels": ["board:ladder"] }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let t1 = ticket["ticket"].as_str().unwrap();

    let resp1 = client
        .get(format!("{}/v1/live?app={APP_A}&ticket={t1}", ctx.base))
        .send()
        .await
        .unwrap();
    let mut stream1 = resp1.bytes_stream();

    // Submit the first score; capture its event id from the SSE `id:` line.
    req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/ladder/scores",
        APP_A,
        "p1",
    )
    .json(&json!({ "score": 100 }))
    .send()
    .await
    .unwrap();

    let first = read_until_event(&mut stream1, "board.score", Duration::from_secs(8))
        .await
        .expect("did not receive first board.score over SSE");
    let last_event_id = first.0.expect("first event missing id");

    // Disconnect, then submit a second score while offline.
    drop(stream1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/ladder/scores",
        APP_A,
        "p2",
    )
    .json(&json!({ "score": 200 }))
    .send()
    .await
    .unwrap();
    // Let the change stream buffer the second event.
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Reconnect with Last-Event-ID; the missed event must be replayed.
    let ticket2: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/live/ticket",
        APP_A,
        "watcher",
    )
    .json(&json!({ "channels": ["board:ladder"] }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let t2 = ticket2["ticket"].as_str().unwrap();

    let resp2 = client
        .get(format!("{}/v1/live?app={APP_A}&ticket={t2}", ctx.base))
        .header("Last-Event-ID", &last_event_id)
        .send()
        .await
        .unwrap();
    let mut stream2 = resp2.bytes_stream();

    let replayed = read_until_event(&mut stream2, "board.score", Duration::from_secs(8))
        .await
        .expect("missed board.score was not replayed after reconnect");
    assert!(
        replayed.1.contains("\"score\":200") || replayed.1.contains("\"score\":200.0"),
        "replayed event did not carry the missed score: {}",
        replayed.1
    );
}

// ---------------------------------------------------------------------------
// 7. Upstream 5xx from m-stash maps to 502 Bad Gateway, while 401 stays 401.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn upstream_5xx_maps_to_502_while_invalid_token_is_401() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    let upstream_fail = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/weekly/scores",
        APP_A,
        "trigger-500",
    )
    .json(&json!({ "score": 100 }))
    .send()
    .await
    .unwrap();
    assert_eq!(upstream_fail.status(), 502);
    let body: Value = upstream_fail.json().await.unwrap();
    assert_eq!(body["code"], "auth_upstream_error");

    let unauthorized = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/weekly/scores",
        APP_A,
        "invalid-token",
    )
    .json(&json!({ "score": 100 }))
    .send()
    .await
    .unwrap();
    assert_eq!(unauthorized.status(), 401);
}

// ---------------------------------------------------------------------------
// 8. Studio control plane provisions isolated games, serves 1-tag embed, and
//    scopes live pulse telemetry strictly to the owning builder.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn studio_provisions_game_serves_embed_and_scopes_pulse() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // Studio UI & one-tag embed script serve cleanly.
    let ui_resp = client
        .get(format!("{}/studio", ctx.base))
        .send()
        .await
        .unwrap();
    assert_eq!(ui_resp.status(), 200);
    let ui_html = ui_resp.text().await.unwrap();
    assert!(ui_html.contains("m-dash Studio"));

    let embed_resp = client
        .get(format!("{}/mdash-embed.js", ctx.base))
        .send()
        .await
        .unwrap();
    assert_eq!(embed_resp.status(), 200);
    let embed_js = embed_resp.text().await.unwrap();
    assert!(embed_js.contains(&ctx.state.cfg.mstash_api_url));
    assert!(embed_js.contains("global.mStash = bundle.stash;"));
    assert!(embed_js.contains("global.mDash = bundle.dash;"));

    // Creator signs up in Studio and provisions a game.
    let signup: Value = client
        .post(format!("{}/v1/studio/auth/signup", ctx.base))
        .json(&json!({ "email": "creator@miami.dev", "password": "miami-nights-password" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let builder_token = signup["token"].as_str().unwrap();

    let created_resp = client
        .post(format!("{}/v1/studio/apps", ctx.base))
        .bearer_auth(builder_token)
        .json(&json!({
            "slug": "vice-drift",
            "displayName": "Vice Drift",
            "allowedOrigins": ["http://localhost:5173"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created_resp.status(), 201);
    let created: Value = created_resp.json().await.unwrap();
    let game_id = created["data"]["id"].as_str().unwrap();
    let game_pk = created["data"]["publishableKey"].as_str().unwrap();
    assert!(game_pk.starts_with("pk_"));
    assert!(created["secretKey"].as_str().unwrap().starts_with("sk_"));

    // Creator updates allowed browser origins through Studio.
    let patched: Value = client
        .patch(format!("{}/v1/studio/apps/{game_id}", ctx.base))
        .bearer_auth(builder_token)
        .json(&json!({ "allowedOrigins": ["http://localhost:5173", "https://vicedrift.gg"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        patched["data"]["allowedOrigins"].as_array().unwrap().len(),
        2
    );

    // Player submits a score on that game's pk_; Studio pulse reflects both layers.
    let score_resp = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/boards/weekly/scores",
        game_pk,
        "racer1",
    )
    .json(&json!({ "score": 4200 }))
    .send()
    .await
    .unwrap();
    assert_eq!(score_resp.status(), 200);

    let pulse: Value = client
        .get(format!("{}/v1/studio/apps/{game_id}/pulse", ctx.base))
        .bearer_auth(builder_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pulse["data"]["durable"]["users"].as_i64().unwrap(), 3);
    assert_eq!(pulse["data"]["live"]["rankedScores"].as_i64().unwrap(), 1);

    // A different builder cannot read this game's pulse.
    let stranger: Value = client
        .post(format!("{}/v1/studio/auth/signup", ctx.base))
        .json(&json!({ "email": "stranger@miami.dev", "password": "another-long-password" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let forbidden = client
        .get(format!("{}/v1/studio/apps/{game_id}/pulse", ctx.base))
        .bearer_auth(stranger["token"].as_str().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 404);

    // Tailored integration.md downloads cleanly for AI agents.
    let guide_resp = client
        .get(format!(
            "{}/v1/studio/integration.md?app={game_pk}&name=Vice%20Drift",
            ctx.base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(guide_resp.status(), 200);
    let guide_md = guide_resp.text().await.unwrap();
    assert!(guide_md.contains(game_pk));
    assert!(guide_md.contains("mdash-embed.js"));
}

// ---------------------------------------------------------------------------
// 9. Sandboxed WASM referee enforces turn rules, blocks direct state forgery,
//    and drives authoritative room updates over HTTP and WebSocket.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn wasm_room_referee_enforces_rules_and_blocks_client_forgery() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    // Non-admin players cannot upload WASM hooks.
    let unpriv = req(
        &client,
        Method::PUT,
        &ctx.base,
        "/v1/rooms/modes/ttt/hook",
        APP_A,
        "alice",
    )
    .json(&json!({ "wat": m_dash::wasm::WAT_TIC_TAC_TOE }))
    .send()
    .await
    .unwrap();
    assert_eq!(unpriv.status(), 403);

    // Admin deploys the authoritative Tic-Tac-Toe referee with enforcePolicy=true.
    let deploy = req(
        &client,
        Method::PUT,
        &ctx.base,
        "/v1/rooms/modes/ttt/hook",
        APP_A,
        "admin:ops",
    )
    .json(&json!({
        "name": "Tic-Tac-Toe Referee",
        "wat": m_dash::wasm::WAT_TIC_TAC_TOE,
        "enforcePolicy": true,
        "initialState": {
            "turn": 0,
            "winner": 0,
            "moves": 0,
            "board": [0, 0, 0, 0, 0, 0, 0, 0, 0]
        }
    }))
    .send()
    .await
    .unwrap();
    assert_eq!(deploy.status(), 200);

    // Alice tries to create a room with forged writePolicy="any" and winner=1;
    // mode enforcement overrides both to writePolicy="wasm" and clean initialState.
    let room: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/rooms",
        APP_A,
        "alice",
    )
    .json(&json!({
        "mode": "ttt",
        "maxPlayers": 2,
        "writePolicy": "any",
        "state": { "winner": 1 }
    }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let code = room["code"].as_str().unwrap().to_string();
    assert_eq!(room["writePolicy"], "wasm");
    assert_eq!(room["state"]["winner"], 0);

    // Bob joins as seat 1.
    let joined = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/join"),
        APP_A,
        "bob",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(joined.status(), 200);

    // Direct PUT /state is blocked on WASM-governed rooms.
    let bypass = req(
        &client,
        Method::PUT,
        &ctx.base,
        &format!("/v1/rooms/{code}/state"),
        APP_A,
        "alice",
    )
    .json(&json!({ "state": { "winner": 1 }, "ifVersion": 1 }))
    .send()
    .await
    .unwrap();
    assert_eq!(bypass.status(), 403);

    // Bob moving out of turn (turn == 0, Bob is seat 1) is rejected with 422.
    let out_of_turn = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/action"),
        APP_A,
        "bob",
    )
    .json(&json!({ "action": { "cell": 4 } }))
    .send()
    .await
    .unwrap();
    assert_eq!(out_of_turn.status(), 422);
    let err_body: Value = out_of_turn.json().await.unwrap();
    assert_eq!(err_body["code"], "rule_rejected");
    assert_eq!(err_body["error"], "Not your turn");

    // Alice plays center square (cell 4) over HTTP -> accepted, turn becomes 1.
    let move1: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/action"),
        APP_A,
        "alice",
    )
    .json(&json!({ "action": { "cell": 4 } }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(move1["state"]["board"][4], 1);
    assert_eq!(move1["state"]["turn"], 1);
    assert!(move1["fuelUsed"].as_u64().unwrap() > 0);

    // Bob plays cell 0 over WebSocket `room.action` -> accepted, board[0] == 2, turn == 0.
    let ws_url = format!("{}/v1/ws?app={APP_A}", ctx.base.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws.send(Message::Text(
        json!({ "id": "1", "op": "auth", "app": APP_A, "token": "bob" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    expect_ws_ack(&mut ws, "1").await;

    ws.send(Message::Text(
        json!({ "id": "2", "op": "room.action", "code": code, "action": { "cell": 0 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let ws_reply = expect_ws_reply(&mut ws, "2").await;
    assert_eq!(ws_reply["ok"], true);
    assert_eq!(ws_reply["data"]["state"]["board"][0], 2);
    assert_eq!(ws_reply["data"]["state"]["turn"], 0);
}

// ---------------------------------------------------------------------------
// 10. Infinite-loop WASM module traps on fuel budget without stalling server.
// ---------------------------------------------------------------------------
#[tokio::test]
async fn wasm_infinite_loop_hook_traps_on_fuel_without_wedging_server() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();

    let spin_wat = r#"(module
      (func (export "on_action") (result i32)
        (loop $spin (br $spin))
        (i32.const 0)
      )
    )"#;

    let deploy = req(
        &client,
        Method::PUT,
        &ctx.base,
        "/v1/rooms/modes/spin/hook",
        APP_A,
        "admin:ops",
    )
    .json(&json!({ "wat": spin_wat, "enforcePolicy": true }))
    .send()
    .await
    .unwrap();
    assert_eq!(deploy.status(), 200);

    let room: Value = req(
        &client,
        Method::POST,
        &ctx.base,
        "/v1/rooms",
        APP_A,
        "alice",
    )
    .json(&json!({ "mode": "spin", "maxPlayers": 2 }))
    .send()
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let code = room["code"].as_str().unwrap();

    let trapped = req(
        &client,
        Method::POST,
        &ctx.base,
        &format!("/v1/rooms/{code}/action"),
        APP_A,
        "alice",
    )
    .json(&json!({ "action": {} }))
    .send()
    .await
    .unwrap();
    assert_eq!(trapped.status(), 422);
    let body: Value = trapped.json().await.unwrap();
    assert_eq!(body["code"], "wasm_fuel_exhausted");

    // Server remains healthy immediately after trapping.
    let health = client
        .get(format!("{}/healthz", ctx.base))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
}

// --------------------------- WebSocket helpers -----------------------------

async fn next_ws_json(
    ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    timeout: Duration,
) -> Option<Value> {
    loop {
        let item = tokio::time::timeout(timeout, ws.next()).await.ok()??;
        if let Ok(Message::Text(t)) = item
            && let Ok(v) = serde_json::from_str::<Value>(t.as_str())
        {
            return Some(v);
        }
    }
}

async fn expect_ws_reply(
    ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    id: &str,
) -> Value {
    for _ in 0..50 {
        if let Some(v) = next_ws_json(ws, Duration::from_secs(5)).await {
            if v["id"] == id {
                return v;
            }
        } else {
            break;
        }
    }
    panic!("did not receive reply for id={id}");
}

async fn expect_ws_ack(
    ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    id: &str,
) {
    let v = expect_ws_reply(ws, id).await;
    assert_eq!(v["op"], "ack", "expected ack for id={id}, got {v}");
}

async fn wait_for_event(
    ws: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
    event: &str,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline - tokio::time::Instant::now();
        match next_ws_json(ws, remaining).await {
            Some(v) if v["op"] == "event" && v["event"] == event => return true,
            Some(_) => continue,
            None => break,
        }
    }
    false
}

// ------------------------------ SSE helpers --------------------------------

/// Reads from an SSE byte stream until an event with the given name appears.
/// Returns `(id, data)` for the matching event.
async fn read_until_event(
    stream: &mut (impl StreamExt<Item = reqwest::Result<bytes::Bytes>> + Unpin),
    event: &str,
    timeout: Duration,
) -> Option<(Option<String>, String)> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = String::new();

    while tokio::time::Instant::now() < deadline {
        let remaining = deadline - tokio::time::Instant::now();
        let chunk = match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            _ => break,
        };
        buf.push_str(&String::from_utf8_lossy(&chunk));

        while let Some(idx) = buf.find("\n\n") {
            let block: String = buf.drain(..idx + 2).collect();
            let (mut ev_name, mut id, mut data) = (String::new(), None, String::new());
            for line in block.lines() {
                if let Some(v) = line.strip_prefix("event:") {
                    ev_name = v.trim().to_string();
                } else if let Some(v) = line.strip_prefix("id:") {
                    id = Some(v.trim().to_string());
                } else if let Some(v) = line.strip_prefix("data:") {
                    data.push_str(v.trim());
                }
            }
            if ev_name == event {
                return Some((id, data));
            }
        }
    }
    None
}
