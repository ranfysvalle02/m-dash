//! Rules that run inside MongoDB: guards, atomic state changes, hidden state,
//! server-side randomness, deploys, and simulation, against a real replica set.

mod common;

use std::collections::HashSet;

use bson::{Document, doc};
use common::{add_node, req, setup};
use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

const APP: &str = "pk_app_rules";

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

async fn call(
    client: &reqwest::Client,
    base: &str,
    method: Method,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let mut r = req(client, method, base, path, APP, token);
    if let Some(b) = body {
        r = r.json(&b);
    }
    let res = r.send().await.unwrap();
    let status = res.status().as_u16();
    (status, res.json().await.unwrap_or(Value::Null))
}

async fn act(
    client: &reqwest::Client,
    base: &str,
    code: &str,
    token: &str,
    action: Value,
) -> (u16, Value) {
    call(
        client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/action"),
        token,
        Some(json!({ "action": action })),
    )
    .await
}

async fn raw_room(ctx: &common::TestCtx, code: &str) -> Document {
    ctx.state
        .db
        .collection::<Document>("rooms")
        .find_one(doc! { "code": code })
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn builtin_rules_referee_tic_tac_toe_inside_mongodb() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    // A forged policy and a pre-won state are both ignored: the rulebook decides.
    let (status, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "ttt", "maxPlayers": 2, "rules": "tic-tac-toe", "writePolicy": "any", "state": { "winner": 1 } })),
    )
    .await;
    assert_eq!(status, 200, "{room}");
    assert_eq!(room["writePolicy"], "rules");
    assert_eq!(room["rules"], "tic-tac-toe");
    assert_eq!(room["state"]["winner"], 0);
    let code = room["code"].as_str().unwrap().to_string();

    let (status, body) = act(
        &client,
        base,
        &code,
        "alice",
        json!({ "type": "move", "cell": 4 }),
    )
    .await;
    assert_eq!(status, 422);
    assert_eq!(body["code"], "rule_rejected");
    assert_eq!(body["error"], "Waiting for an opponent");

    let (status, _) = call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "bob",
        None,
    )
    .await;
    assert_eq!(status, 200);

    let (status, body) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "move", "cell": 4 }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("Not your turn"))
    );

    // No path around the rules: state writes, the vault, and host intents are closed.
    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        &format!("/v1/rooms/{code}/state"),
        "alice",
        Some(json!({ "state": { "winner": 1 }, "ifVersion": 1 })),
    )
    .await;
    assert_eq!(status, 403);
    let (status, _) = call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/vault"),
        "alice",
        Some(json!({ "steps": [{ "op": "roll", "sides": 6, "to": "d" }] })),
    )
    .await;
    assert_eq!(status, 403);
    let (status, _) = call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/intents"),
        "bob",
        Some(json!({ "action": { "cell": 0 } })),
    )
    .await;
    assert_eq!(status, 403);

    // Bad parameters never reach MongoDB.
    for bad in [
        json!({ "type": "move", "cell": 9 }),
        json!({ "type": "move", "cell": "$state.board" }),
        json!({ "type": "move" }),
        json!({ "type": "move", "cell": 1, "winner": 1 }),
    ] {
        let (status, body) = act(&client, base, &code, "alice", bad.clone()).await;
        assert_eq!(status, 400, "{bad} → {body}");
    }
    let (status, body) = act(&client, base, &code, "alice", json!({ "type": "teleport" })).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (400, Some("unknown_action"))
    );

    let (status, body) = act(
        &client,
        base,
        &code,
        "alice",
        json!({ "type": "move", "cell": 4 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["status"], "playing",
        "a started game leaves quick match"
    );
    assert_eq!(body["state"]["board"][4], 1);
    assert_eq!(body["state"]["turn"], 1);
    assert_eq!(body["stateVersion"], 2);
    assert_eq!(body["action"], "move");

    let (status, body) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "move", "cell": 4 }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("That square is taken"))
    );

    // Bob plays over the WebSocket; a rulebook with one action needs no type.
    let ws_url = format!("{}/v1/ws?app={APP}", base.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws.send(Message::Text(
        json!({ "id": "1", "op": "auth", "app": APP, "token": "bob" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws_reply(&mut ws, "1").await;
    ws.send(Message::Text(
        json!({ "id": "2", "op": "room.action", "code": code, "action": { "cell": 0 } })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let reply = ws_reply(&mut ws, "2").await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["data"]["state"]["board"][0], 2);

    // Alice completes the middle column; MongoDB calls the winner.
    for (who, cell) in [("alice", 1), ("bob", 2), ("alice", 7)] {
        let (status, body) = act(
            &client,
            base,
            &code,
            who,
            json!({ "type": "move", "cell": cell }),
        )
        .await;
        assert_eq!(status, 200, "{who} {cell}: {body}");
    }
    let (_, body) = call(
        &client,
        base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "bob",
        None,
    )
    .await;
    assert_eq!(body["state"]["winner"], 1);
    assert_eq!(body["state"]["moves"], 5);
    let (status, body) = act(&client, base, &code, "bob", json!({ "cell": 8 })).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("The game is over"))
    );
}

#[tokio::test]
async fn sealed_throws_never_reach_the_other_player() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "rps", "maxPlayers": 2, "visibility": "private", "rules": "sealed-rps" })),
    )
    .await;
    let code = room["code"].as_str().unwrap().to_string();
    call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "bob",
        None,
    )
    .await;

    // Bob listens on the live channel while Alice throws rock.
    let ws_url = format!("{}/v1/ws?app={APP}", base.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    ws.send(Message::Text(
        json!({ "id": "1", "op": "auth", "app": APP, "token": "bob" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws_reply(&mut ws, "1").await;
    ws.send(Message::Text(
        json!({ "id": "2", "op": "sub", "channels": [format!("room:{code}")] })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    ws_reply(&mut ws, "2").await;

    let (status, mine) = act(
        &client,
        base,
        &code,
        "alice",
        json!({ "type": "throw", "move": 1 }),
    )
    .await;
    assert_eq!(status, 200, "{mine}");
    assert!(mine["state"].get("secret").is_none());
    let private = mine["state"]["private"].as_object().unwrap();
    assert_eq!(private.len(), 1);
    assert_eq!(private.values().next().unwrap()["move"], 1);

    let frame = next_room_update(&mut ws).await;
    assert!(!frame.contains("secret"), "{frame}");
    assert!(
        !frame.contains("\"move\""),
        "Bob's live frame leaked Alice's throw: {frame}"
    );

    let (_, theirs) = call(
        &client,
        base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "bob",
        None,
    )
    .await;
    assert_eq!(theirs["state"]["locked"], 1);
    assert_eq!(theirs["state"]["private"], json!({}));
    assert!(theirs["state"].get("secret").is_none());

    let (status, body) = act(
        &client,
        base,
        &code,
        "alice",
        json!({ "type": "throw", "move": 2 }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("You already threw"))
    );
    let (status, _) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "throw", "move": 4 }),
    )
    .await;
    assert_eq!(status, 400);

    let (status, done) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "throw", "move": 2 }),
    )
    .await;
    assert_eq!(status, 200, "{done}");
    assert_eq!(done["state"]["winner"], 2, "paper beats rock");
    assert_eq!(done["state"]["reveal0"], 1);
    assert_eq!(done["state"]["reveal1"], 2);
}

#[tokio::test]
async fn mongodb_deals_and_plays_the_blackjack_dealer() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "blackjack", "maxPlayers": 4, "visibility": "private", "rules": "blackjack" })),
    )
    .await;
    let code = room["code"].as_str().unwrap().to_string();
    call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "bob",
        None,
    )
    .await;
    let uid_of = |r: &Value, i: usize| r["members"][i]["userId"].as_str().unwrap().to_string();
    let (_, room) = call(
        &client,
        base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "alice",
        None,
    )
    .await;
    let (alice, bob) = (uid_of(&room, 0), uid_of(&room, 1));

    let (status, body) = act(&client, base, &code, "bob", json!({ "type": "hit" })).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("Click Deal to start a hand"))
    );

    let (status, dealt) = act(&client, base, &code, "alice", json!("deal")).await;
    assert_eq!(status, 200, "{dealt}");
    let s = &dealt["state"];
    assert!(
        s.get("secret").is_none(),
        "the shoe never leaves the server"
    );
    let seats = s["seats"].as_array().unwrap();
    assert_eq!(seats.len(), 2);
    assert_eq!(seats[0]["uid"], alice.as_str());
    assert_eq!(seats[1]["uid"], bob.as_str());
    for seat in seats {
        assert_eq!(seat["cards"].as_array().unwrap().len(), 2);
        assert_eq!(seat["chips"], 90);
    }

    // The database holds a real 52-card shoe: no duplicates across every zone.
    let raw = raw_room(&ctx, &code).await;
    let state: Value = bson::from_bson(raw.get("state").unwrap().clone()).unwrap();
    let mut all: Vec<String> = Vec::new();
    for seat in state["seats"].as_array().unwrap() {
        all.extend(
            seat["cards"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c.as_str().unwrap().to_string()),
        );
    }
    all.extend(
        state["dealer"]["cards"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c.as_str().unwrap().to_string()),
    );
    if state["phase"] == "playing" {
        assert_eq!(s["dealer"]["hidden"], 1);
        assert_eq!(s["dealer"]["cards"].as_array().unwrap().len(), 1);
        all.push(state["secret"]["hole"].as_str().unwrap().to_string());
    }
    all.extend(
        state["secret"]["shoe"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c.as_str().unwrap().to_string()),
    );
    let unique: HashSet<&String> = all.iter().collect();
    assert_eq!(all.len(), 52, "{all:?}");
    assert_eq!(unique.len(), 52);

    // Whoever's turn it is stands, until MongoDB plays the dealer and settles.
    let mut guard = 0;
    loop {
        let (_, room) = call(
            &client,
            base,
            Method::GET,
            &format!("/v1/rooms/{code}"),
            "alice",
            None,
        )
        .await;
        let s = room["state"].clone();
        if s["phase"] == "settled" {
            break;
        }
        let turn = s["turn"].as_i64().unwrap() as usize;
        let up = s["seats"][turn]["uid"].as_str().unwrap();
        let (me, other) = if up == alice {
            ("alice", "bob")
        } else {
            ("bob", "alice")
        };
        let (status, body) = act(&client, base, &code, other, json!("hit")).await;
        assert_eq!(
            (status, body["error"].as_str()),
            (422, Some("Wait for your turn"))
        );
        let value = s["seats"][turn]["value"].as_i64().unwrap();
        let mv = if value < 15 { "hit" } else { "stand" };
        let (status, body) = act(&client, base, &code, me, json!(mv)).await;
        assert_eq!(status, 200, "{body}");
        guard += 1;
        assert!(guard < 20);
    }

    let (_, room) = call(
        &client,
        base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "bob",
        None,
    )
    .await;
    let s = &room["state"];
    let dealer = &s["dealer"];
    assert_eq!(dealer["hidden"], 0);
    assert!(dealer["cards"].as_array().unwrap().len() >= 2);
    let stood = s["seats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["status"] == "stand");
    if stood {
        assert!(
            dealer["value"].as_i64().unwrap() >= 17,
            "dealer draws to 17: {dealer}"
        );
    }
    let d = dealer["value"].as_i64().unwrap();
    let dealer_blackjack = d == 21 && dealer["cards"].as_array().unwrap().len() == 2;
    for seat in s["seats"].as_array().unwrap() {
        let chips = seat["chips"].as_i64().unwrap();
        let v = seat["value"].as_i64().unwrap();
        let expected = match seat["status"].as_str().unwrap() {
            "bust" => "bust",
            "blackjack" if dealer_blackjack => "push",
            "blackjack" => "blackjack",
            _ if d > 21 || v > d => "win",
            _ if v == d => "push",
            _ => "lose",
        };
        assert_eq!(seat["outcome"], expected, "{seat} vs dealer {dealer}");
        assert!(v <= 21 || seat["status"] == "bust", "{seat}");
        match seat["outcome"].as_str().unwrap() {
            "win" => assert_eq!(chips, 110),
            "blackjack" => assert_eq!(chips, 115),
            "push" => assert_eq!(chips, 100),
            "lose" | "bust" => assert_eq!(chips, 90),
            other => panic!("unexpected outcome {other}"),
        }
    }
    let raw = raw_room(&ctx, &code).await;
    let secret = raw
        .get_document("state")
        .unwrap()
        .get_document("secret")
        .unwrap();
    assert!(!secret.contains_key("run"));
    assert_eq!(secret.get("hole"), Some(&bson::Bson::Null));
    assert!(!raw.contains_key("__rulesPrev") && !raw.contains_key("__rulesOver"));

    let (status, body) = act(&client, base, &code, "alice", json!("rebuy")).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("You still have chips"))
    );
}

#[tokio::test]
async fn racing_moves_across_nodes_apply_exactly_once() {
    let ctx = ctx_or_skip!();
    let node_b = add_node(&ctx, "node-b").await;
    let client = reqwest::Client::new();

    let (_, room) = call(
        &client,
        &ctx.base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "dice", "maxPlayers": 2, "visibility": "private", "rules": "dice-race" })),
    )
    .await;
    let code = room["code"].as_str().unwrap().to_string();
    call(
        &client,
        &ctx.base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "bob",
        None,
    )
    .await;

    // Alice fires her one roll eight times at two servers; MongoDB lets one through.
    let mut tasks = Vec::new();
    for i in 0..8 {
        let base = if i % 2 == 0 {
            ctx.base.clone()
        } else {
            node_b.base.clone()
        };
        let (client, code) = (client.clone(), code.clone());
        tasks.push(tokio::spawn(async move {
            act(&client, &base, &code, "alice", json!({ "type": "roll" })).await
        }));
    }
    let mut ok = 0;
    for t in tasks {
        let (status, body) = t.await.unwrap();
        match status {
            200 => ok += 1,
            422 => assert_eq!(body["error"], "Not your turn"),
            409 => assert_eq!(body["code"], "version_conflict"),
            other => panic!("unexpected {other}: {body}"),
        }
    }
    assert_eq!(ok, 1);

    let (_, room) = call(
        &client,
        &ctx.base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "bob",
        None,
    )
    .await;
    let s = &room["state"];
    let alice = room["members"][0]["userId"].as_str().unwrap();
    let bob = room["members"][1]["userId"].as_str().unwrap();
    assert_eq!(room["stateVersion"], 2);
    assert_eq!(
        room["status"], "playing",
        "a started race leaves quick match"
    );
    assert_eq!(s["turn"], bob);
    let roll = s["lastRoll"]["value"].as_i64().unwrap();
    assert!((1..=6).contains(&roll));
    assert_eq!(s["scores"], json!({ alice: roll }));
}

#[tokio::test]
async fn seats_stay_put_when_players_leave() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "rps", "maxPlayers": 2, "visibility": "private", "rules": "sealed-rps" })),
    )
    .await;
    let code = room["code"].as_str().unwrap().to_string();
    call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "bob",
        None,
    )
    .await;

    // Bob (seat 1) throws paper, then Alice (seat 0) leaves before throwing.
    let (status, _) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "throw", "move": 2 }),
    )
    .await;
    assert_eq!(status, 200);
    call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/leave"),
        "alice",
        None,
    )
    .await;
    let (status, _) = call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        "carol",
        None,
    )
    .await;
    assert_eq!(status, 200);

    // Bob keeps seat 1; Carol takes the empty seat 0 instead of everyone shifting.
    let (status, body) = act(
        &client,
        base,
        &code,
        "bob",
        json!({ "type": "throw", "move": 3 }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("You already threw"))
    );
    let (status, done) = act(
        &client,
        base,
        &code,
        "carol",
        json!({ "type": "throw", "move": 1 }),
    )
    .await;
    assert_eq!(status, 200, "{done}");
    assert_eq!(done["state"]["reveal0"], 1, "Carol's rock is seat 0");
    assert_eq!(done["state"]["reveal1"], 2, "Bob's paper stays seat 1");
    assert_eq!(done["state"]["winner"], 2);

    let (_, room) = call(
        &client,
        base,
        Method::GET,
        &format!("/v1/rooms/{code}"),
        "bob",
        None,
    )
    .await;
    let members = room["members"].as_array().unwrap();
    let (bob, carol) = (members[0]["userId"].clone(), members[1]["userId"].clone());
    assert_eq!(room["rulesSeats"], json!([carol, bob]));
    assert_eq!(room["seatCap"], 2);
}

#[tokio::test]
async fn quick_match_only_pairs_players_under_the_same_rules() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();
    let qm = |token: &'static str, body: Value| {
        let client = client.clone();
        async move {
            call(
                &client,
                base,
                Method::POST,
                "/v1/rooms/quick-match",
                token,
                Some(body),
            )
            .await
        }
    };

    let (_, first) = qm("alice", json!({ "mode": "duel", "rules": "dice-race" })).await;
    assert_eq!(first["matched"], false);
    assert_eq!(first["room"]["rules"], "dice-race");

    // A player without rules (or with other rules) never lands in that room.
    let (_, plain) = qm("bob", json!({ "mode": "duel" })).await;
    assert_eq!(plain["matched"], false);
    assert_ne!(plain["room"]["writePolicy"], "rules");
    let (_, other) = qm("carol", json!({ "mode": "duel", "rules": "tic-tac-toe" })).await;
    assert_eq!(other["matched"], false);

    let (_, same) = qm("dave", json!({ "mode": "duel", "rules": "dice-race" })).await;
    assert_eq!(same["matched"], true);
    assert_eq!(same["room"]["code"], first["room"]["code"]);

    let (status, body) = qm("erin", json!({ "mode": "duel", "rules": "chess" })).await;
    assert_eq!(status, 400);
    assert!(body["error"].as_str().unwrap().contains("tic-tac-toe"));
}

#[tokio::test]
async fn deployed_rules_govern_a_mode_and_hot_reload() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    // A room opened before rules exist for the mode.
    let (_, before) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "clicker" })),
    )
    .await;
    let before_code = before["code"].as_str().unwrap().to_string();
    let (status, body) = act(&client, base, &before_code, "alice", json!({ "by": 1 })).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (409, Some("no_rules")),
        "{body}"
    );

    let counter = json!({
        "name": "Clicker",
        "state": { "clicks": 0, "byUser": {} },
        "actions": {
            "click": {
                "params": { "by": { "type": "int", "min": 1, "max": 5 } },
                "require": [{ "if": { "$lt": ["$state.clicks", 10] }, "else": "Board is full" }],
                "set": {
                    "clicks": { "$add": ["$state.clicks", "$$action.by"] },
                    "byUser": { "$setKey": ["$state.byUser", "$$me", { "$add": [{ "$ifNull": [{ "$getKey": ["$state.byUser", "$$me"] }, 0] }, "$$action.by"] }] }
                }
            }
        }
    });

    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/rules",
        "alice",
        Some(json!({ "rules": counter })),
    )
    .await;
    assert_eq!(status, 403, "players can't deploy rules");

    // MongoDB itself validates operators at deploy time.
    let mut broken = counter.clone();
    broken["actions"]["click"]["set"]["clicks"] = json!({ "$addd": ["$state.clicks", 1] });
    let (status, body) = call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/rules",
        "admin:ops",
        Some(json!({ "rules": broken })),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["code"], "invalid_rules");
    assert!(body["error"].as_str().unwrap().contains("$addd"), "{body}");

    let (status, saved) = call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/rules",
        "admin:ops",
        Some(json!({ "rules": counter })),
    )
    .await;
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["actions"]["click"]["params"]["by"]["max"], 5.0);

    let (status, seen) = call(
        &client,
        base,
        Method::GET,
        "/v1/rooms/modes/clicker/rules",
        "bob",
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert!(seen.get("source").is_none());

    // A WASM referee can't be stacked on a mode with rules.
    let (status, body) = call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/hook",
        "admin:ops",
        Some(json!({ "wat": m_dash::wasm::WAT_TIC_TAC_TOE })),
    )
    .await;
    assert_eq!(
        (status, body["code"].as_str()),
        (409, Some("mode_has_rules"))
    );

    let (status, body) = act(&client, base, &before_code, "alice", json!({ "by": 1 })).await;
    assert_eq!(status, 403, "{body}");

    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        "alice",
        Some(json!({ "mode": "clicker", "rules": "dice-race" })),
    )
    .await;
    assert_eq!(room["writePolicy"], "rules");
    assert_eq!(
        room["rules"], "deployed",
        "deployed rules beat a requested built-in"
    );
    let code = room["code"].as_str().unwrap().to_string();

    let (status, body) = act(&client, base, &code, "alice", json!({ "by": 4 })).await;
    assert_eq!(status, 200, "{body}");
    let (_, body) = act(&client, base, &code, "alice", json!({ "by": 5 })).await;
    let me = body["state"]["byUser"].as_object().unwrap();
    assert_eq!(me.values().next().unwrap(), 9);
    let (_, body) = act(&client, base, &code, "alice", json!({ "by": 2 })).await;
    assert_eq!(body["state"]["clicks"], 11);
    let (status, body) = act(&client, base, &code, "alice", json!({ "by": 1 })).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("Board is full"))
    );

    // Redeploying changes live rooms immediately.
    let mut v2 = counter.clone();
    v2["actions"]["click"]["require"][0]["if"] = json!({ "$lt": ["$state.clicks", 100] });
    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/rules",
        "admin:ops",
        Some(json!({ "rules": v2 })),
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = act(&client, base, &code, "alice", json!({ "by": 1 })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["state"]["clicks"], 12);

    // Runtime errors inside MongoDB come back as a readable 400.
    let mut v3 = counter.clone();
    v3["actions"]["click"]["require"] = json!([]);
    v3["actions"]["click"]["set"]["clicks"] = json!({ "$arrayElemAt": ["$state.clicks", 0] });
    call(
        &client,
        base,
        Method::PUT,
        "/v1/rooms/modes/clicker/rules",
        "admin:ops",
        Some(json!({ "rules": v3 })),
    )
    .await;
    let (status, body) = act(&client, base, &code, "alice", json!({ "by": 1 })).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (400, Some("rule_error")),
        "{body}"
    );
    let after = raw_room(&ctx, &code).await;
    assert_eq!(
        after.get_i64("stateVersion").unwrap(),
        5,
        "a failed rule writes nothing"
    );

    let (status, _) = call(
        &client,
        base,
        Method::DELETE,
        "/v1/rooms/modes/clicker/rules",
        "admin:ops",
        None,
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = act(&client, base, &code, "alice", json!({ "by": 1 })).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (409, Some("rules_missing"))
    );
}

#[tokio::test]
async fn studio_simulates_rules_in_mongodb_without_writing() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let signup: Value = client
        .post(format!("{base}/v1/studio/auth/signup"))
        .json(&json!({ "email": "rules@miami.dev", "password": "miami-nights-password" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = signup["token"].as_str().unwrap();
    let created: Value = client
        .post(format!("{base}/v1/studio/apps"))
        .bearer_auth(token)
        .json(&json!({ "slug": "rule-lab", "displayName": "Rule Lab" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["data"]["id"].as_str().unwrap();

    let templates: Value = client
        .get(format!("{base}/v1/studio/rules-templates"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = templates["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"blackjack") && ids.contains(&"tic-tac-toe"));

    let simulate = |body: Value| {
        let client = client.clone();
        async move {
            client
                .post(format!("{base}/v1/studio/apps/{id}/rules/simulate"))
                .bearer_auth(token)
                .json(&body)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };

    let out = simulate(
        json!({ "template": "blackjack", "players": 2, "seat": 0, "action": { "type": "deal" } }),
    )
    .await;
    let data = &out["data"];
    assert_eq!(data["ok"], true, "{out}");
    assert_eq!(
        data["state"]["secret"]["shoe"].as_array().unwrap().len(),
        46
    );
    assert!(data["views"]["player-1"].get("secret").is_none());

    // The turn clock is checked with MongoDB's $$NOW: anyone may stand for an overdue seat.
    let mid_hand = |deadline: i64| {
        json!({
            "phase": "playing", "round": 1, "turn": 0, "deadline": deadline,
            "dealer": { "cards": ["5H"], "value": 5, "busted": false, "hidden": 1 },
            "seats": [
                { "uid": "player-0", "chips": 90, "bet": 10, "cards": ["10S", "6D"], "value": 16, "status": "playing", "outcome": null },
                { "uid": "player-1", "chips": 90, "bet": 10, "cards": ["9S", "8D"], "value": 17, "status": "playing", "outcome": null }
            ],
            "secret": { "shoe": ["2C", "3C", "4C", "KC", "QC"], "hole": "9C" }
        })
    };
    let out = simulate(json!({ "template": "blackjack", "players": 2, "seat": 1, "state": mid_hand(i64::MAX / 2), "action": "stand" })).await;
    assert_eq!(out["data"]["error"], "Wait for your turn", "{out}");
    let out = simulate(json!({ "template": "blackjack", "players": 2, "seat": 1, "state": mid_hand(0), "action": "stand" })).await;
    assert_eq!(out["data"]["ok"], true, "{out}");
    assert_eq!(out["data"]["state"]["seats"][0]["status"], "stand");
    assert_eq!(out["data"]["state"]["turn"], 1);
    assert!(out["data"]["state"]["deadline"].as_i64().unwrap() > 1_700_000_000_000);

    // A dealer natural beats a player's three-card 21.
    let mut natural = mid_hand(i64::MAX / 2);
    natural["seats"] = json!([{ "uid": "player-0", "chips": 90, "bet": 10, "cards": ["7S", "7D", "7C"], "value": 21, "status": "playing", "outcome": null }]);
    natural["dealer"] = json!({ "cards": ["AS"], "value": 11, "busted": false, "hidden": 1 });
    natural["secret"]["hole"] = json!("KH");
    let out = simulate(
        json!({ "template": "blackjack", "players": 1, "state": natural, "action": "stand" }),
    )
    .await;
    assert_eq!(out["data"]["state"]["dealer"]["value"], 21, "{out}");
    assert_eq!(out["data"]["state"]["seats"][0]["outcome"], "lose");

    // A set replaces the value at its path, objects and arrays alike.
    let out = simulate(json!({
        "rules": {
            "state": { "obj": { "a": 0, "b": 2 }, "list": [{ "a": 1 }, { "a": 2 }] },
            "actions": { "go": { "set": [{ "obj": { "a": 1 }, "list": { "b": "x" } }, { "if": true, "set": { "obj2": { "c": 1 } } }] } }
        },
        "action": "go"
    }))
    .await;
    assert_eq!(out["data"]["state"]["obj"], json!({ "a": 1 }), "{out}");
    assert_eq!(out["data"]["state"]["list"], json!({ "b": "x" }));
    assert_eq!(out["data"]["state"]["obj2"], json!({ "c": 1 }));

    let out =
        simulate(json!({ "template": "tic-tac-toe", "seat": 1, "action": { "cell": 0 } })).await;
    assert_eq!(out["data"]["rejected"], true);
    assert_eq!(out["data"]["error"], "Not your turn");

    let out = simulate(json!({
        "rules": { "actions": { "go": { "set": { "x": { "$toInt": { "$concat": ["$$me", "!"] } } } } } },
        "action": "go"
    }))
    .await;
    assert_eq!(out["data"]["ok"], false);
    assert!(
        out["data"]["error"]
            .as_str()
            .unwrap()
            .starts_with("MongoDB:")
    );

    let saved = client
        .put(format!("{base}/v1/studio/apps/{id}/rules/ttt"))
        .bearer_auth(token)
        .json(&json!({ "rules": templates["data"][0]["source"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(saved.status(), 200);
    let list: Value = client
        .get(format!("{base}/v1/studio/apps/{id}/rules"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["data"][0]["mode"], "ttt");
    assert!(list["data"][0]["source"].is_object());
}

async fn ws_reply(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    id: &str,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("ws reply timed out")
            .unwrap()
            .unwrap();
        if let Message::Text(t) = msg {
            let v: Value = serde_json::from_str(&t).unwrap();
            if v["id"] == id {
                return v;
            }
        }
    }
}

async fn next_room_update(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> String {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let msg = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("room update timed out")
            .unwrap()
            .unwrap();
        if let Message::Text(t) = msg
            && t.contains("\"locked\"")
        {
            return t.to_string();
        }
    }
}
