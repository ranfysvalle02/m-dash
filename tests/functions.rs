//! Server functions against a real replica set: atomic rewards and inventories,
//! validated leaderboard writes, paying a rules-room winner, isolation between
//! games, and every limit a function can hit.

mod common;

use axum::{Json, Router, routing::post};
use bson::{Document, doc};
use common::{req, setup_with};
use reqwest::Method;
use serde_json::{Value, json};

const APP: &str = "pk_app_functions";
const OTHER: &str = "pk_app_functions_other";

macro_rules! ctx_or_skip {
    () => {
        match setup_with(|cfg| cfg.fn_timeout = std::time::Duration::from_millis(800)).await {
            Some(c) => c,
            None => {
                eprintln!("skipping: MDASH_TEST_MONGO_URI unset");
                return;
            }
        }
    };
}

fn template(name: &str) -> &'static str {
    m_dash::functions::TEMPLATES
        .iter()
        .find(|t| t.0 == name)
        .map(|t| t.4)
        .unwrap()
}

async fn call(
    client: &reqwest::Client,
    base: &str,
    method: Method,
    path: &str,
    app: &str,
    token: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let mut r = req(client, method, base, path, app, token);
    if let Some(b) = body {
        r = r.json(&b);
    }
    let res = r.send().await.unwrap();
    let status = res.status().as_u16();
    (status, res.json().await.unwrap_or(Value::Null))
}

async fn deploy(client: &reqwest::Client, base: &str, app: &str, name: &str, source: &str) {
    let (status, body) = call(
        client,
        base,
        Method::PUT,
        &format!("/v1/fn/{name}"),
        app,
        "admin:ops",
        Some(json!({ "source": source })),
    )
    .await;
    assert_eq!(status, 200, "deploy {name}: {body}");
}

async fn invoke(
    client: &reqwest::Client,
    base: &str,
    app: &str,
    token: &str,
    name: &str,
    args: Value,
) -> (u16, Value) {
    call(
        client,
        base,
        Method::POST,
        &format!("/v1/fn/{name}"),
        app,
        token,
        Some(json!({ "args": args })),
    )
    .await
}

#[tokio::test]
async fn rewards_and_inventories_are_atomic_and_scoped_to_the_game() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        "/v1/fn/dailyReward",
        APP,
        "alice",
        Some(json!({ "source": template("dailyReward") })),
    )
    .await;
    assert_eq!(status, 403, "players can't deploy");
    deploy(&client, base, APP, "dailyReward", template("dailyReward")).await;
    deploy(&client, base, APP, "buyItem", template("buyItem")).await;

    let (status, body) = invoke(&client, base, APP, "alice", "dailyReward", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"], json!({ "coins": 50, "claimed": 50 }));
    let (status, body) = invoke(&client, base, APP, "alice", "dailyReward", Value::Null).await;
    assert_eq!(status, 422);
    assert_eq!(body["code"], "fn_error");
    assert_eq!(body["data"]["code"], "already_claimed");

    // Bob claims six times at once: exactly one pays out.
    let mut tasks = Vec::new();
    for _ in 0..6 {
        let (client, base) = (client.clone(), ctx.base.clone());
        tasks.push(tokio::spawn(async move {
            invoke(&client, &base, APP, "bob", "dailyReward", Value::Null)
                .await
                .0
        }));
    }
    let mut paid = 0;
    for t in tasks {
        paid += (t.await.unwrap() == 200) as u32;
    }
    assert_eq!(paid, 1);

    // The shop: 50 coins buys one sword (30), not two.
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "buyItem",
        json!({ "item": "sword" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["result"],
        json!({ "coins": 20, "items": { "sword": 1 } })
    );
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "buyItem",
        json!({ "item": "sword" }),
    )
    .await;
    assert_eq!(
        (status, body["data"]["code"].as_str()),
        (422, Some("insufficient_funds"))
    );

    // Another game can't see these functions or this data.
    let (status, body) = invoke(&client, base, OTHER, "alice", "dailyReward", Value::Null).await;
    assert_eq!((status, body["code"].as_str()), (404, Some("fn_not_found")));
    deploy(
        &client,
        base,
        OTHER,
        "peek",
        "export default async ({ db }) => ({ wallets: await db.collection('wallets').countDocuments() })",
    )
    .await;
    let (_, body) = invoke(&client, base, OTHER, "alice", "peek", Value::Null).await;
    assert_eq!(body["result"]["wallets"], 0);

    // Stored shape: the game and collection are fixed by the host, not the function.
    let raw = ctx
        .state
        .db
        .collection::<Document>("fn_data")
        .find_one(doc! { "c": "wallets", "d.coins": 20 })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw.get_document("d").unwrap().get_i32("coins").unwrap(), 20);
    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        APP,
        "alice",
        Some(json!({})),
    )
    .await;
    assert_eq!(raw.get_str("a").unwrap(), room["appId"].as_str().unwrap());
}

#[tokio::test]
async fn functions_cannot_escape_their_game_or_their_budget() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    // A function trying to move its document into another game is refused.
    deploy(
        &client,
        base,
        APP,
        "hijack",
        "export default async ({ db }) => {
           await db.collection('x').insertOne({ _id: 'k', v: 1 });
           const out = {};
           for (const [name, run] of Object.entries({
             setA: () => db.collection('x').updateOne({ _id: 'k' }, { $set: { a: 'other' } }),
             where: () => db.collection('x').findOne({ $where: 'true' }),
             expr: () => db.collection('x').findOne({ $expr: { $eq: ['$a', 'x'] } }),
             pipeline: () => db.collection('x').updateOne({ _id: 'k' }, [{ $set: { a: 'y' } }]),
             replace: () => db.collection('x').updateOne({ _id: 'k' }, { v: 2 }),
             renameId: () => db.collection('x').updateOne({ _id: 'k' }, { $rename: { v: '_id' } }),
             badColl: () => db.collection('../rooms').findOne({}),
           })) {
             try { await run(); out[name] = 'allowed'; } catch (e) { out[name] = e.code; }
           }
           out.doc = await db.collection('x').findOne({ _id: 'k' });
           return out;
         }",
    )
    .await;
    let (status, body) = invoke(&client, base, APP, "alice", "hijack", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    let r = &body["result"];
    assert_eq!(
        r["setA"], "allowed",
        "a top-level 'a' lands inside the body"
    );
    assert_eq!(r["doc"], json!({ "_id": "k", "v": 1, "a": "other" }));
    for key in [
        "where", "expr", "pipeline", "replace", "renameId", "badColl",
    ] {
        assert_eq!(r[key], "bad_request", "{key}: {r}");
    }
    let raw = ctx
        .state
        .db
        .collection::<Document>("fn_data")
        .find_one(doc! { "c": "x", "d._id": "k" })
        .await
        .unwrap()
        .unwrap();
    assert_ne!(raw.get_str("a").unwrap(), "other");

    // Documents are capped by MongoDB itself, even when grown by updates.
    deploy(
        &client,
        base,
        APP,
        "grow",
        "export default async ({ db }) => {
           const big = 'x'.repeat(6000);
           await db.collection('g').insertOne({ _id: 'g' });
           for (let i = 0; i < 4; i++) await db.collection('g').updateOne({ _id: 'g' }, { $push: { parts: big } });
         }",
    )
    .await;
    let (status, body) = invoke(&client, base, APP, "alice", "grow", Value::Null).await;
    assert_eq!(
        (status, body["data"]["code"].as_str()),
        (422, Some("doc_too_large")),
        "{body}"
    );

    // At most 50 ctx calls per invocation.
    deploy(
        &client,
        base,
        APP,
        "chatty",
        "export default async ({ db }) => { for (let i = 0; i < 60; i++) await db.collection('c').countDocuments(); }",
    )
    .await;
    let (status, body) = invoke(&client, base, APP, "alice", "chatty", Value::Null).await;
    assert_eq!(
        (status, body["data"]["code"].as_str()),
        (422, Some("fn_limit")),
        "{body}"
    );

    // Infinite loops end at the deadline, and the server keeps serving.
    deploy(
        &client,
        base,
        APP,
        "spin",
        "export default () => { for (;;) {} }",
    )
    .await;
    let started = std::time::Instant::now();
    let (status, body) = invoke(&client, base, APP, "alice", "spin", Value::Null).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (504, Some("fn_timeout")),
        "{body}"
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    let (status, _) = call(
        &client,
        base,
        Method::GET,
        "/v1/profiles/me",
        APP,
        "alice",
        None,
    )
    .await;
    assert_eq!(status, 200);

    // Deploys reject broken code; admin-only functions refuse players.
    let (status, body) = call(
        &client,
        base,
        Method::PUT,
        "/v1/fn/broken",
        APP,
        "admin:ops",
        Some(json!({ "source": "export default async ( => 1" })),
    )
    .await;
    assert_eq!(
        (status, body["code"].as_str()),
        (400, Some("invalid_function")),
        "{body}"
    );
    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        "/v1/fn/reset",
        APP,
        "admin:ops",
        Some(json!({ "source": "export default () => 'reset'", "access": "admin" })),
    )
    .await;
    assert_eq!(status, 200);
    let (status, _) = invoke(&client, base, APP, "alice", "reset", Value::Null).await;
    assert_eq!(status, 403);
    let (status, body) = invoke(&client, base, APP, "admin:ops", "reset", Value::Null).await;
    assert_eq!((status, body["result"].as_str()), (200, Some("reset")));

    // Every invocation is logged.
    let logs = ctx
        .state
        .db
        .collection::<Document>("function_logs")
        .count_documents(doc! { "name": "spin", "code": "fn_timeout" })
        .await
        .unwrap();
    assert_eq!(logs, 1);
}

#[tokio::test]
async fn functions_validate_results_and_pay_rules_winners() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    for (board, mode) in [("reaction", "best"), ("wins", "sum")] {
        let (status, body) = call(
            &client,
            base,
            Method::PUT,
            &format!("/v1/boards/{board}/config"),
            APP,
            "admin:ops",
            Some(json!({ "writer": "server", "mode": mode })),
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }
    deploy(&client, base, APP, "submitRun", template("submitRun")).await;
    deploy(&client, base, APP, "payWinner", template("payWinner")).await;

    // Players can't post to a server-written board; the function can, after checking.
    let (status, _) = call(
        &client,
        base,
        Method::POST,
        "/v1/boards/reaction/scores",
        APP,
        "alice",
        Some(json!({ "score": 999 })),
    )
    .await;
    assert_eq!(status, 403);
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "submitRun",
        json!({ "ms": 40 }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("That time doesn't look human"))
    );
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "submitRun",
        json!({ "ms": 250 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"]["rank"], 1);
    assert_eq!(body["result"]["score"], 750.0);

    // Alice beats Bob at Tic-Tac-Toe under rules MongoDB enforces.
    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        APP,
        "alice",
        Some(json!({ "mode": "ttt", "visibility": "private", "maxPlayers": 2, "rules": "tic-tac-toe" })),
    )
    .await;
    let code = room["code"].as_str().unwrap().to_string();
    call(
        &client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/join"),
        APP,
        "bob",
        None,
    )
    .await;
    for (who, cell) in [
        ("alice", 0),
        ("bob", 3),
        ("alice", 1),
        ("bob", 4),
        ("alice", 2),
    ] {
        let (status, body) = call(
            &client,
            base,
            Method::POST,
            &format!("/v1/rooms/{code}/action"),
            APP,
            who,
            Some(json!({ "action": { "type": "move", "cell": cell } })),
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }

    let (status, body) = invoke(
        &client,
        base,
        APP,
        "bob",
        "payWinner",
        json!({ "code": code }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("You didn't win that game"))
    );
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "payWinner",
        json!({ "code": code }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"], json!({ "coins": 25, "prize": 25 }));
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "payWinner",
        json!({ "code": code }),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (422, Some("Already paid for that game"))
    );

    let (_, top) = call(
        &client,
        base,
        Method::GET,
        "/v1/boards/wins/top",
        APP,
        "bob",
        None,
    )
    .await;
    assert_eq!(top["entries"][0]["score"], 1.0, "{top}");
}

#[tokio::test]
async fn studio_deploys_runs_drafts_and_shows_logs() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let signup: Value = client
        .post(format!("{base}/v1/studio/auth/signup"))
        .json(&json!({ "email": "fn@miami.dev", "password": "miami-nights-password" }))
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
        .json(&json!({ "slug": "fn-lab", "displayName": "Fn Lab" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = created["data"]["id"].as_str().unwrap();
    let studio = |method: Method, path: String, body: Option<Value>| {
        let client = client.clone();
        async move {
            let mut r = client
                .request(method, format!("{base}{path}"))
                .bearer_auth(token);
            if let Some(b) = body {
                r = r.json(&b);
            }
            let res = r.send().await.unwrap();
            (res.status().as_u16(), res.json::<Value>().await.unwrap())
        }
    };

    let (_, templates) = studio(Method::GET, "/v1/studio/function-templates".into(), None).await;
    assert_eq!(templates["data"].as_array().unwrap().len(), 5);

    let (status, saved) = studio(
        Method::PUT,
        format!("/v1/studio/apps/{id}/functions/hello"),
        Some(json!({ "source": "export default ({ user, args, log }) => { log('hi', args); return `hello ${args.name} from ${user.id}`; }" })),
    )
    .await;
    assert_eq!(status, 200, "{saved}");
    assert_eq!(saved["data"]["access"], "player");

    let (_, run) = studio(
        Method::POST,
        format!("/v1/studio/apps/{id}/functions/hello/run"),
        Some(json!({ "args": { "name": "Ada" } })),
    )
    .await;
    assert_eq!(run["data"]["ok"], true, "{run}");
    assert_eq!(run["data"]["result"], "hello Ada from studio-test");
    assert_eq!(run["data"]["logs"], json!(["hi {\"name\":\"Ada\"}"]));

    // A draft runs without deploying, and failures come back as data, with logs.
    let (_, run) = studio(
        Method::POST,
        format!("/v1/studio/apps/{id}/functions/hello/run"),
        Some(json!({ "source": "export default ({ log }) => { log('before'); throw new Error('nope'); }" })),
    )
    .await;
    assert_eq!(run["data"]["ok"], false);
    assert_eq!(run["data"]["error"], "nope");
    assert_eq!(run["data"]["logs"], json!(["before"]));

    let (_, list) = studio(Method::GET, format!("/v1/studio/apps/{id}/functions"), None).await;
    assert!(
        list["data"][0]["source"]
            .as_str()
            .unwrap()
            .contains("hello")
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (_, logs) = studio(
        Method::GET,
        format!("/v1/studio/apps/{id}/functions/logs?name=hello"),
        None,
    )
    .await;
    let logs = logs["data"].as_array().unwrap();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0]["ok"], false);
    assert_eq!(logs[0]["via"], "studio");

    // Studio's starter setup: make a board server-written without touching its other settings.
    let pk = created["data"]["publishableKey"].as_str().unwrap();
    let (status, _) = call(
        &client,
        base,
        Method::PUT,
        "/v1/boards/reaction/config",
        pk,
        "admin:ops",
        Some(json!({ "reset": "weekly" })),
    )
    .await;
    assert_eq!(status, 200);
    let (status, cfg) = studio(
        Method::PUT,
        format!("/v1/studio/apps/{id}/boards/reaction/writer"),
        Some(json!({ "writer": "server" })),
    )
    .await;
    assert_eq!(status, 200, "{cfg}");
    assert_eq!(cfg["data"]["writer"], "server");
    assert_eq!(cfg["data"]["reset"], "weekly", "other settings are kept");
    let (status, _) = studio(
        Method::PUT,
        format!("/v1/studio/apps/{id}/boards/bad.name/writer"),
        Some(json!({ "writer": "server" })),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = call(
        &client,
        base,
        Method::POST,
        "/v1/boards/reaction/scores",
        pk,
        "alice",
        Some(json!({ "score": 900 })),
    )
    .await;
    assert_eq!(status, 403, "players can't post to a server-written board");
    studio(
        Method::PUT,
        format!("/v1/studio/apps/{id}/functions/submitRun"),
        Some(json!({ "source": template("submitRun") })),
    )
    .await;
    let (status, body) = invoke(
        &client,
        base,
        pk,
        "alice",
        "submitRun",
        json!({ "ms": 210 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["result"]["score"], 790.0);

    let (status, del) = studio(
        Method::DELETE,
        format!("/v1/studio/apps/{id}/functions/hello"),
        None,
    )
    .await;
    assert_eq!((status, del["deleted"].as_bool()), (200, Some(true)));
}

#[tokio::test]
async fn functions_ask_ai_on_the_server_and_keep_answers_hidden() {
    // AI off: the trivia template falls back to its built-in questions.
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    deploy(&client, &ctx.base, APP, "trivia", template("trivia")).await;
    let (status, body) = invoke(&client, &ctx.base, APP, "alice", "trivia", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    let q = &body["result"];
    assert_eq!(q["options"].as_array().unwrap().len(), 4);
    assert!(
        q.get("answer").is_none(),
        "the answer stays on the server: {q}"
    );

    // A fake model that takes longer than the function's whole 800 ms budget.
    let gemini = Router::new().route(
        "/models/{call}",
        post(|| async {
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            Json(json!({ "candidates": [{ "finishReason": "STOP", "content": { "parts": [{ "text":
                "{\"question\":\"Deepest ocean trench?\",\"options\":[\"Mariana\",\"Tonga\",\"Java\",\"Puerto Rico\"],\"answer\":0}"
            }] } }] }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gemini_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gemini).await.unwrap() });
    let Some(ctx) = setup_with(|cfg| {
        cfg.fn_timeout = std::time::Duration::from_millis(800);
        cfg.gemini_api_key = Some(m_dash::config::SecretString("test-gemini-key".into()));
        cfg.gemini_api_url = gemini_url;
    })
    .await
    else {
        return;
    };
    let base = ctx.base.as_str();
    deploy(&client, base, APP, "trivia", template("trivia")).await;

    let (status, body) = invoke(&client, base, APP, "alice", "trivia", Value::Null).await;
    assert_eq!(
        status, 200,
        "the model's time doesn't count against the budget: {body}"
    );
    let q = body["result"].clone();
    assert_eq!(q["question"], "Deepest ocean trench?");
    assert!(q.get("answer").is_none());
    let id = q["id"].as_str().unwrap();

    // Bob can't answer Alice's question; Alice answers once.
    let (status, _) = invoke(
        &client,
        base,
        APP,
        "bob",
        "trivia",
        json!({ "id": id, "pick": 0 }),
    )
    .await;
    assert_eq!(status, 422);
    let (status, body) = invoke(
        &client,
        base,
        APP,
        "alice",
        "trivia",
        json!({ "id": id, "pick": 0 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["result"],
        json!({ "correct": true, "answer": 0, "score": 1 })
    );
    let (status, _) = invoke(
        &client,
        base,
        APP,
        "alice",
        "trivia",
        json!({ "id": id, "pick": 0 }),
    )
    .await;
    assert_eq!(status, 422);

    // At most two model calls per function call.
    deploy(
        &client,
        base,
        APP,
        "greedy",
        "export default async ({ ai }) => {
           for (let i = 0; i < 3; i++) {
             try { await ai.ask('hi'); } catch (e) { return { stoppedAt: i, code: e.code }; }
           }
         }",
    )
    .await;
    let (status, body) = invoke(&client, base, APP, "carol", "greedy", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["result"],
        json!({ "stoppedAt": 2, "code": "fn_limit" })
    );
}
