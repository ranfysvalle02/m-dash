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

const WALLET: &str =
    "export default async ({ user, db }) => db.collection('wallets').findOne({ _id: user.id });";

/// Polls until `check` yields a value (events run a moment after the move).
async fn wait_for<T, F, Fut>(mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    for _ in 0..150 {
        if let Some(v) = check().await {
            return v;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for an event to run");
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

    // A function can write any user field, run `$expr` filters, and use pipeline
    // updates — but it can never move its document into another game, reach for
    // code operators, replace the whole document, rename over `_id`, or escape
    // its collection. The envelope's `a`/`c` stay host-controlled.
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
        "a top-level 'a' lands inside the body, not on the envelope"
    );
    // `$expr` filters and pipeline updates are first-class now — scoped to this
    // game's documents, not refused. The pipeline runs after `setA`, so the
    // user field `a` ends up 'y', still inside the body.
    assert_eq!(r["expr"], "allowed", "{r}");
    assert_eq!(r["pipeline"], "allowed", "{r}");
    assert_eq!(r["doc"], json!({ "_id": "k", "v": 1, "a": "y" }));
    for key in ["where", "replace", "renameId", "badColl"] {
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
    // Neither the `$set` nor the pipeline update escaped to the envelope's `a`.
    assert_ne!(raw.get_str("a").unwrap(), "other");
    assert_ne!(raw.get_str("a").unwrap(), "y");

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
    deploy(&client, base, APP, "wallet", WALLET).await;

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

    // payWinner runs on room.end by itself: nobody calls it, so nobody can claim a win.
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
        (status, body["code"].as_str()),
        (403, Some("fn_event_only")),
        "{body}"
    );
    let alice = wait_for(|| async {
        let (_, w) = invoke(&client, base, APP, "alice", "wallet", Value::Null).await;
        (w["result"]["coins"] == 25).then_some(w)
    })
    .await;
    assert_eq!(alice["result"]["coins"], 25);
    let (_, bob) = invoke(&client, base, APP, "bob", "wallet", Value::Null).await;
    assert_eq!(bob["result"], Value::Null, "only the winner is paid");
    let paid = wait_for(|| async {
        let n = ctx
            .state
            .db
            .collection::<Document>("function_logs")
            .count_documents(doc! { "name": "payWinner", "via": "event", "ok": true })
            .await
            .unwrap();
        (n >= 1).then_some(n)
    })
    .await;
    assert_eq!(paid, 1);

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
    assert_eq!(templates["data"].as_array().unwrap().len(), 6);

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
async fn studio_runs_the_full_mql_surface_and_shows_the_query_trace() {
    let ctx = ctx_or_skip!();
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    let signup: Value = client
        .post(format!("{base}/v1/studio/auth/signup"))
        .json(&json!({ "email": "mql@miami.dev", "password": "miami-nights-password" }))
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
        .json(&json!({ "slug": "mql-lab", "displayName": "MQL Lab" }))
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

    // One draft exercises aggregate, an `$expr` filter, and a pipeline update.
    let source = r#"export default async ({ db }) => {
        const w = db.collection('wallets');
        await w.insertOne({ _id: 'a', coins: 30, spent: 10 });
        await w.insertOne({ _id: 'b', coins: 70, spent: 80 });
        const [totals] = await w.aggregate([
          { $group: { _id: null, coins: { $sum: '$coins' }, players: { $sum: 1 } } },
          { $project: { _id: 0, coins: 1, players: 1 } },
        ]);
        const overspent = (await w.find({ $expr: { $gt: ['$spent', '$coins'] } }))
          .map((d) => d._id)
          .sort();
        await w.updateOne({ _id: 'a' }, [{ $set: { coins: { $multiply: ['$coins', 2] } } }]);
        const a = await w.findOne({ _id: 'a' });
        return { totals, overspent, aCoins: a.coins };
      }"#;
    let (status, run) = studio(
        Method::POST,
        format!("/v1/studio/apps/{id}/functions/mqlDraft/run"),
        Some(json!({ "source": source })),
    )
    .await;
    assert_eq!(status, 200, "{run}");
    assert_eq!(run["data"]["ok"], true, "{run}");
    assert_eq!(
        run["data"]["result"]["totals"],
        json!({ "coins": 100, "players": 2 })
    );
    assert_eq!(run["data"]["result"]["overspent"], json!(["b"]));
    assert_eq!(run["data"]["result"]["aCoins"], 60);

    // The query trace shows the real MongoDB each op ran, with explain numbers.
    let queries = run["data"]["queries"].as_array().unwrap();
    let agg = queries.iter().find(|q| q["op"] == "aggregate").unwrap();
    assert!(
        agg["pipeline"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s.get("$group").is_some()),
        "the aggregate trace keeps the $group stage: {agg}"
    );
    // The trace shows the builder's own stages, not the m-dash scoping wrapper.
    assert_eq!(
        agg["scoped"], true,
        "the aggregate trace is flagged scoped: {agg}"
    );
    assert!(
        !agg["pipeline"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s.get("$replaceWith").is_some() || s.get("$limit").is_some()),
        "the aggregate trace hides the $replaceWith/$limit wrapper: {agg}"
    );
    // Aggregate explain is now summarized from the $cursor stage's executionStats.
    assert!(
        agg["explain"]["docsExamined"].is_number(),
        "the aggregate explain reports docsExamined: {agg}"
    );
    // The scoped filter pins the game (`a`/`c`) and wraps the builder's filter
    // in `$and`, so the `$expr` lives at `filter.$and[0].$expr`, not the top.
    let expr = queries
        .iter()
        .find(|q| q["op"] == "find" && q["filter"].to_string().contains("$expr"))
        .expect("the $expr find is in the trace");
    assert!(
        expr["explain"]["docsExamined"].is_number(),
        "the find has an explain summary: {expr}"
    );

    // The read-only MongoDB playground returns data, its MongoDB, and explain.
    let (status, q) = studio(
        Method::POST,
        format!("/v1/studio/apps/{id}/fn-query"),
        Some(json!({
            "collection": "wallets",
            "op": "aggregate",
            "pipeline": [
                { "$sort": { "coins": -1 } },
                { "$limit": 1 },
                { "$project": { "_id": 1, "coins": 1 } },
            ],
        })),
    )
    .await;
    assert_eq!(status, 200, "{q}");
    assert_eq!(q["data"]["ok"], true, "{q}");
    assert_eq!(q["data"]["result"], json!([{ "_id": "b", "coins": 70 }]));
    assert_eq!(q["data"]["queries"][0]["op"], "aggregate");
    assert_eq!(q["data"]["queries"][0]["scoped"], true, "{q}");
    assert!(
        q["data"]["queries"][0]["explain"]["docsExamined"].is_number(),
        "aggregate explain is populated in the playground: {q}"
    );

    // The playground's collection picker is fed by the game's real data.
    let (status, cols) = studio(
        Method::GET,
        format!("/v1/studio/apps/{id}/fn-collections"),
        None,
    )
    .await;
    assert_eq!(status, 200, "{cols}");
    assert!(
        cols["data"]["collections"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "wallets"),
        "fn-collections lists the game's real collections: {cols}"
    );

    // A find in the playground, with an explain summary.
    let (_, q) = studio(
        Method::POST,
        format!("/v1/studio/apps/{id}/fn-query"),
        Some(
            json!({ "collection": "wallets", "op": "find", "filter": { "coins": { "$gte": 60 } } }),
        ),
    )
    .await;
    assert_eq!(q["data"]["ok"], true, "{q}");
    assert_eq!(q["data"]["result"].as_array().unwrap().len(), 2);
    assert!(
        q["data"]["queries"][0]["explain"]["docsExamined"].is_number(),
        "{q}"
    );

    // The playground cannot write or reach other games' data.
    for pipeline in [
        json!([{ "$merge": "wallets" }]),
        json!([{ "$lookup": { "from": "fn_data", "localField": "_id", "foreignField": "_id", "as": "x" } }]),
        json!([{ "$group": { "_id": { "$function": { "body": "function(){return 1}", "args": [], "lang": "js" } } } }]),
    ] {
        let (status, q) = studio(
            Method::POST,
            format!("/v1/studio/apps/{id}/fn-query"),
            Some(json!({ "collection": "wallets", "op": "aggregate", "pipeline": pipeline })),
        )
        .await;
        assert_eq!(status, 200, "{q}");
        assert_eq!(q["data"]["ok"], false, "refused: {q}");
        assert_eq!(q["data"]["code"], "bad_request", "{q}");
    }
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

async fn xp_of(client: &reqwest::Client, base: &str, who: &str) -> (i64, i64) {
    let (_, me) = call(client, base, Method::GET, "/v1/profiles/me", APP, who, None).await;
    (
        me["profile"]["xp"].as_i64().unwrap_or(0),
        me["profile"]["level"].as_i64().unwrap_or(1),
    )
}

async fn act(
    client: &reqwest::Client,
    base: &str,
    code: &str,
    who: &str,
    action: Value,
) -> (u16, Value) {
    call(
        client,
        base,
        Method::POST,
        &format!("/v1/rooms/{code}/action"),
        APP,
        who,
        Some(json!({ "action": action })),
    )
    .await
}

#[tokio::test]
async fn game_events_run_functions_once_and_put_xp_on_player_cards() {
    let ctx = ctx_or_skip!();
    // A second node, so two event workers race for every record.
    let _other_node = common::add_node(&ctx, "dash-events-b").await;
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();
    let db = &ctx.state.db;

    call(
        &client,
        base,
        Method::PUT,
        "/v1/boards/reaction/config",
        APP,
        "admin:ops",
        Some(json!({ "writer": "server" })),
    )
    .await;
    deploy(&client, base, APP, "submitRun", template("submitRun")).await;
    deploy(&client, base, APP, "awardXp", template("awardXp")).await;
    // Pays two awards per winner, then fails its first run, so the event is
    // retried: both awards count, once, next to awardXp's on the same event.
    deploy(
        &client,
        base,
        APP,
        "flaky",
        r#"export const on = "room.end";
           export default async ({ event, db, players }) => {
             for (const uid of event.winners) { await players.addXp(uid, 1); await players.addXp(uid, 1); }
             const n = await db.collection("tries").findOneAndUpdate({ _id: event.id }, { $inc: { n: 1 } }, { upsert: true });
             if (n.n === 1) throw new Error("first try fails");
             return n.n;
           };"#,
    )
    .await;
    // Scores posted by an event's function must not raise events of their own.
    deploy(
        &client,
        base,
        APP,
        "echo",
        r#"export const on = "board.best";
           export default async ({ event, boards }) => boards.submit("echo", event.score + 1, { for: event.userId });"#,
    )
    .await;
    let (status, body) = call(
        &client,
        base,
        Method::PUT,
        "/v1/fn/badEvent",
        APP,
        "admin:ops",
        Some(json!({ "source": "export const on = 'room.start'; export default () => 1;" })),
    )
    .await;
    assert_eq!(
        (status, body["code"].as_str()),
        (400, Some("invalid_function")),
        "{body}"
    );
    let (status, body) = invoke(&client, base, APP, "alice", "awardXp", Value::Null).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (403, Some("fn_event_only")),
        "{body}"
    );

    let (alice0, _) = xp_of(&client, base, "alice").await;
    let (bob0, _) = xp_of(&client, base, "bob").await;

    // Alice beats Bob at Tic-Tac-Toe: the winning move and the room.end records
    // commit together, then a worker runs awardXp, payWinner-style.
    let (_, room) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        APP,
        "alice",
        Some(json!({ "mode": "xp-ttt", "visibility": "private", "maxPlayers": 2, "rules": "tic-tac-toe" })),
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
        let (status, body) = act(
            &client,
            base,
            &code,
            who,
            json!({ "type": "move", "cell": cell }),
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }
    let alice = wait_for(|| async {
        let (xp, level) = xp_of(&client, base, "alice").await;
        (xp == alice0 + 27).then_some((xp, level))
    })
    .await;
    assert_eq!(alice.1, m_dash::profiles::level_for(alice.0));
    assert_eq!(xp_of(&client, base, "bob").await.0, bob0 + 10);

    // The retried handler ran twice for one event; awardXp still paid once.
    let tries = wait_for(|| async {
        let n = db
            .collection::<Document>("function_logs")
            .count_documents(doc! { "name": "flaky", "via": "event" })
            .await
            .unwrap();
        (n >= 2).then_some(n)
    })
    .await;
    assert_eq!(tries, 2);
    let ok = db
        .collection::<Document>("function_logs")
        .count_documents(doc! { "name": "flaky", "ok": true })
        .await
        .unwrap();
    assert_eq!(ok, 1);
    assert_eq!(
        xp_of(&client, base, "alice").await.0,
        alice0 + 27,
        "two workers, one payout"
    );
    assert_eq!(xp_of(&client, base, "bob").await.0, bob0 + 10);

    // A new personal best raises board.best (+5); a worse time doesn't.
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
    wait_for(|| async { (xp_of(&client, base, "alice").await.0 == alice0 + 32).then_some(()) })
        .await;
    let (status, _) = invoke(
        &client,
        base,
        APP,
        "alice",
        "submitRun",
        json!({ "ms": 400 }),
    )
    .await;
    assert_eq!(status, 200);
    // Players can post new "bests" to client boards at will, so those raise nothing.
    for score in [1, 2, 3] {
        let (status, _) = call(
            &client,
            base,
            Method::POST,
            "/v1/boards/free-for-all/scores",
            APP,
            "alice",
            Some(json!({ "score": score })),
        )
        .await;
        assert_eq!(status, 200);
    }
    // echo saw exactly the one best; its own write raised nothing.
    let echoes = wait_for(|| async {
        let n = db
            .collection::<Document>("function_logs")
            .count_documents(doc! { "name": "echo", "ok": true })
            .await
            .unwrap();
        (n >= 1).then_some(n)
    })
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(echoes, 1);
    assert_eq!(
        db.collection::<Document>("function_logs")
            .count_documents(doc! { "name": "echo" })
            .await
            .unwrap(),
        1,
        "no event loops"
    );
    assert_eq!(xp_of(&client, base, "alice").await.0, alice0 + 32);

    // A node died mid-run: its claimed record's lease ran out. Another node finishes it.
    let app_id = db
        .collection::<Document>("functions")
        .find_one(doc! { "name": "awardXp" })
        .await
        .unwrap()
        .unwrap()
        .get_str("appId")
        .unwrap()
        .to_string();
    let bob_uid = call(
        &client,
        base,
        Method::GET,
        "/v1/profiles/me",
        APP,
        "bob",
        None,
    )
    .await
    .1["profile"]["userId"]
        .as_str()
        .unwrap()
        .to_string();
    let mut stranded = m_dash::events::records(
        &app_id,
        "board.best",
        "crashed-node",
        &["awardXp".to_string()],
        doc! { "board": "reaction", "userId": &bob_uid, "displayName": "Bob", "score": 1.0 },
    )
    .remove(0);
    stranded.insert("attempts", 1_i32);
    db.collection::<Document>(m_dash::events::EVENTS)
        .insert_one(stranded)
        .await
        .unwrap();
    wait_for(|| async { (xp_of(&client, base, "bob").await.0 == bob0 + 15).then_some(()) }).await;

    // Blackjack: every settled round is its own room.end (the rulebook's end.key
    // is the round), including rounds that settle on the deal.
    let (_, table) = call(
        &client,
        base,
        Method::POST,
        "/v1/rooms",
        APP,
        "bob",
        Some(json!({ "mode": "xp-bj", "visibility": "private", "maxPlayers": 1, "rules": "blackjack" })),
    )
    .await;
    let table = table["code"].as_str().unwrap().to_string();
    let before = xp_of(&client, base, "bob").await.0;
    let blackjack_runs = || async {
        db.collection::<Document>("function_logs")
            .count_documents(
                doc! { "name": "awardXp", "ok": true, "logs": { "$regex": "^blackjack" } },
            )
            .await
            .unwrap()
    };
    for round in 1..=2u64 {
        let (status, body) = act(&client, base, &table, "bob", json!("deal")).await;
        assert_eq!(status, 200, "{body}");
        if body["state"]["phase"] == "playing" {
            let (status, body) = act(&client, base, &table, "bob", json!("stand")).await;
            assert_eq!(status, 200, "{body}");
        }
        wait_for(|| async { (blackjack_runs().await >= round).then_some(()) }).await;
    }
    let gained = xp_of(&client, base, "bob").await.0 - before;
    // Each round pays 10, or 25 for a win plus flaky's 2 to winners.
    assert!([20, 37, 54].contains(&gained), "{gained}");
    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
    let runs = blackjack_runs().await;
    assert_eq!(runs, 2, "one room.end per settled round");
}

#[tokio::test]
async fn the_demo_game_sets_itself_up_and_never_replaces_your_functions() {
    let Some(ctx) = setup_with(|cfg| cfg.demo_app_key = Some(APP.to_string())).await else {
        eprintln!("skipping: MDASH_TEST_MONGO_URI unset");
        return;
    };
    let client = reqwest::Client::new();
    let base = ctx.base.as_str();

    // A demo player signs in: the demo game gets the Blackjack starter's awardXp.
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
    let installed = wait_for(|| async {
        let (status, body) = call(
            &client,
            base,
            Method::GET,
            "/v1/fn/awardXp",
            APP,
            "admin:ops",
            None,
        )
        .await;
        (status == 200).then_some(body)
    })
    .await;
    assert_eq!(installed["on"], json!(["room.end", "board.best"]));
    assert_eq!(installed["source"], template("awardXp"));

    // A game's own version always wins over the template.
    let mine = "export const on = 'room.end'; export default () => 'mine';";
    deploy(&client, base, APP, "awardXp", mine).await;
    let n = m_dash::starters::ensure_functions(&ctx.state, "unused-other-game", "blackjack")
        .await
        .unwrap();
    assert_eq!(
        n,
        vec!["awardXp".to_string()],
        "other games install their own copy"
    );
    let app_id = ctx
        .state
        .db
        .collection::<Document>("functions")
        .find_one(doc! { "name": "awardXp", "source": mine })
        .await
        .unwrap()
        .unwrap()
        .get_str("appId")
        .unwrap()
        .to_string();
    let again = m_dash::starters::ensure_functions(&ctx.state, &app_id, "blackjack")
        .await
        .unwrap();
    assert!(again.is_empty());
    let (_, body) = call(
        &client,
        base,
        Method::GET,
        "/v1/fn/awardXp",
        APP,
        "admin:ops",
        None,
    )
    .await;
    assert_eq!(body["source"], mine);

    // A Studio tab can tell it's running an old build.
    let page = client
        .get(format!("{base}/studio"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let (_, cfg) = call(
        &client,
        base,
        Method::GET,
        "/v1/studio/config",
        APP,
        "alice",
        None,
    )
    .await;
    let build = cfg["studioBuild"].as_str().unwrap();
    assert_eq!(build.len(), 12);
    assert!(page.contains(&format!("const STUDIO_BUILD = \"{build}\";")));
}
