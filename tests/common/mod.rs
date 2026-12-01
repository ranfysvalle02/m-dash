//! Shared integration-test harness: an in-process mock `m-stash` plus a full
//! `m-dash` server booted against a real MongoDB replica set.
//!
//! Set `MDASH_TEST_MONGO_URI` to a replica-set connection string to enable these
//! tests (e.g. `mongodb://localhost:37017/?directConnection=true`). When it is
//! unset, the harness returns `None` and tests no-op so the suite stays green in
//! environments without MongoDB.

#![allow(dead_code)]

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, patch, post},
};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use m_dash::{
    app,
    config::{AppState, Config},
    stream,
};

static DB_SEQ: AtomicU64 = AtomicU64::new(0);

pub struct TestCtx {
    pub base: String,
    pub state: AppState,
    _shutdown_tx: broadcast::Sender<()>,
}

/// Boots a mock m-stash + a full m-dash server. Returns `None` when
/// `MDASH_TEST_MONGO_URI` is unset so tests can skip gracefully.
pub async fn setup() -> Option<TestCtx> {
    setup_with(|_| {}).await
}

/// Like [`setup`], with a hook to adjust the node's config before boot.
pub async fn setup_with(tweak: impl FnOnce(&mut Config)) -> Option<TestCtx> {
    let mongo_uri = std::env::var("MDASH_TEST_MONGO_URI").ok()?;

    let mstash_addr = spawn_mock_mstash().await;
    let mstash_url = format!("http://{mstash_addr}");

    let unique = format!(
        "m_dash_test_{}_{}",
        std::process::id(),
        DB_SEQ.fetch_add(1, Ordering::SeqCst)
    );

    let mut cfg = Config {
        port: 0,
        mongo_uri,
        mongo_db: unique,
        mstash_api_url: mstash_url.clone(),
        mstash_public_url: mstash_url,
        allowed_origins: "*".into(),
        verify_cache_ttl: Duration::from_secs(1),
        admin_cache_ttl: Duration::from_secs(1),
        room_ttl: Duration::from_secs(1800),
        host_stale: Duration::from_secs(15),
        ws_ping_every: Duration::from_secs(15),
        chat_room_ttl: Duration::from_secs(3600),
        chat_global_ttl: Duration::from_secs(3600),
        metrics_token: String::new(),
        require_board_config: false,
        wasm_fuel: 1_000_000,
        wasm_concurrency: 4,
        stream_filter_interest: true,
        stream_rebuild_interval: Duration::from_millis(150),
        stream_filter_max_keys: 5_000,
        public_url: None,
        sites: None,
        gemini_api_key: None,
        gemini_api_url: String::new(),
        vibe_model: "test-model".into(),
        vibe_judge_model: "test-judge".into(),
        vibe_daily_cap: 500,
        vibe_app_daily_cap: 40,
        assistant_model: "test-assistant".into(),
        assistant_daily_cap: 500,
        assistant_app_daily_cap: 40,
        ai_model: "test-ai".into(),
        ai_daily_cap: 5_000,
        ai_app_daily_cap: 300,
        fn_timeout: Duration::from_secs(2),
        fn_concurrency: 8,
        fn_app_daily_cap: 20_000,
        demo_app_key: None,
        instance_id: "dash-test".into(),
    };
    tweak(&mut cfg);
    Some(boot(Arc::new(cfg)).await)
}

/// Boots another m-dash node on the same database and m-stash, like a second
/// replica behind a load balancer.
pub async fn add_node(ctx: &TestCtx, instance_id: &str) -> TestCtx {
    let mut cfg = (*ctx.state.cfg).clone();
    cfg.instance_id = instance_id.into();
    boot(Arc::new(cfg)).await
}

async fn boot(cfg: Arc<Config>) -> TestCtx {
    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let state = app::init_state(cfg.clone(), shutdown_tx.clone())
        .await
        .expect("init_state failed");

    tokio::spawn(stream::run_change_stream(state.clone()));
    tokio::spawn(m_dash::events::run_worker(state.clone()));

    let router = app::build_router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    // Give the change stream a moment to open before tests publish events.
    tokio::time::sleep(Duration::from_millis(500)).await;

    TestCtx {
        base: format!("http://{addr}"),
        state,
        _shutdown_tx: shutdown_tx,
    }
}

#[derive(Clone, Default)]
struct MockMStashState {
    apps: Arc<Mutex<HashMap<String, (String, Value)>>>,
}

/// Minimal mock of m-stash player verification + builder control-plane endpoints.
async fn spawn_mock_mstash() -> SocketAddr {
    async fn verify(
        State(mock): State<MockMStashState>,
        headers: HeaderMap,
    ) -> (StatusCode, Json<Value>) {
        let token = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if token == "trigger-500" {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "simulated upstream outage" })),
            );
        }
        if token == "invalid-token" {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "invalid token" })),
            );
        }

        let (uid, mut app_id, role, _slug) = identity(&headers);
        let app_pk = headers
            .get("X-M-Stash-App")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if let Ok(guard) = mock.apps.lock() {
            for (id, (_owner, rec)) in guard.iter() {
                if rec["publishableKey"].as_str() == Some(app_pk) {
                    app_id = id.clone();
                    break;
                }
            }
        }
        (
            StatusCode::OK,
            Json(json!({
                "active": true,
                "claims": {
                    "sub": uid,
                    "uid": uid,
                    "appId": app_id,
                    "role": role,
                    "iss": "m-stash-mock",
                    "aud": ["m-stash"],
                    "expiresAt": now_secs() + 3600,
                }
            })),
        )
    }

    async fn namespace(headers: HeaderMap) -> Json<Value> {
        let (_, _, _, slug) = identity(&headers);
        Json(json!({ "data": { "slug": slug, "displayName": slug, "avatarURL": null } }))
    }

    async fn manifest() -> Json<Value> {
        Json(json!({
            "apiVersion": "v1",
            "service": "m-stash",
            "capabilities": {
                "builderSignup": { "enabled": true, "endpoint": "/v1/builder/auth/signup" },
                "trySandbox": { "enabled": false, "endpoint": "/v1/try" }
            }
        }))
    }

    async fn builder_signup(Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
        let email = body["email"].as_str().unwrap_or("creator@example.com");
        let id = hex24(email);
        (
            StatusCode::CREATED,
            Json(json!({
                "token": format!("builder:{email}"),
                "builder": { "id": id, "email": email, "plan": "free", "operator": false }
            })),
        )
    }

    async fn create_app(
        State(mock): State<MockMStashState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let Some(owner) = builder_owner(&headers) else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Builder credentials required" })),
            );
        };
        let slug = body["slug"].as_str().unwrap_or("my-game");
        let display_name = body["displayName"].as_str().unwrap_or(slug);
        let app_id = hex24(&format!("{owner}:{slug}"));
        let pk = format!("pk_studio_{}", &app_id[..12]);
        let sk = format!("sk_studio_{}", &app_id[..16]);
        let record = json!({
            "id": app_id,
            "slug": slug,
            "displayName": display_name,
            "publishableKey": pk,
            "active": true,
            "allowedOrigins": body.get("allowedOrigins").cloned().unwrap_or_else(|| json!([]))
        });
        mock.apps
            .lock()
            .unwrap()
            .insert(app_id, (owner, record.clone()));
        (
            StatusCode::CREATED,
            Json(json!({ "data": record, "secretKey": sk, "admin": null })),
        )
    }

    async fn list_apps(
        State(mock): State<MockMStashState>,
        headers: HeaderMap,
    ) -> (StatusCode, Json<Value>) {
        let Some(owner) = builder_owner(&headers) else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Builder credentials required" })),
            );
        };
        let list: Vec<Value> = mock
            .apps
            .lock()
            .unwrap()
            .values()
            .filter(|(o, _)| o == &owner)
            .map(|(_, r)| r.clone())
            .collect();
        (StatusCode::OK, Json(json!({ "data": list })))
    }

    async fn patch_app(
        State(mock): State<MockMStashState>,
        headers: HeaderMap,
        Path(id): Path<String>,
        Json(body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let Some(owner) = builder_owner(&headers) else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Builder credentials required" })),
            );
        };
        let mut guard = mock.apps.lock().unwrap();
        let Some((app_owner, rec)) = guard.get_mut(&id) else {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Application not found" })),
            );
        };
        if app_owner != &owner {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Application not found" })),
            );
        }
        if let Some(origins) = body.get("allowedOrigins") {
            rec["allowedOrigins"] = origins.clone();
        }
        (StatusCode::OK, Json(json!({ "data": rec.clone() })))
    }

    async fn app_usage(
        State(mock): State<MockMStashState>,
        headers: HeaderMap,
        Path(id): Path<String>,
    ) -> (StatusCode, Json<Value>) {
        let Some(owner) = builder_owner(&headers) else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Builder credentials required" })),
            );
        };
        let guard = mock.apps.lock().unwrap();
        match guard.get(&id) {
            Some((app_owner, _)) if app_owner == &owner => (
                StatusCode::OK,
                Json(json!({
                    "data": {
                        "users": 3,
                        "records": 7,
                        "limits": { "maxUsers": 1000, "maxRecords": 2000, "maxRecordBytes": 65536 }
                    }
                })),
            ),
            _ => (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "Application not found" })),
            ),
        }
    }

    async fn healthz() -> &'static str {
        "ok"
    }

    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/.well-known/m-stash.json", get(manifest))
        .route("/v1/auth/verify", get(verify))
        .route("/v1/me/namespace", get(namespace))
        .route("/v1/builder/auth/signup", post(builder_signup))
        .route("/v1/builder/apps", get(list_apps).post(create_app))
        .route("/v1/builder/apps/{id}", patch(patch_app))
        .route("/v1/builder/apps/{id}/usage", get(app_usage))
        .with_state(MockMStashState::default());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

fn builder_owner(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer builder:"))
        .map(|email| hex24(email.trim()))
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Derives a deterministic (uid, appId, role, slug) from the request headers.
/// appId comes from the `X-M-Stash-App` pk; uid/role/slug come from the token,
/// where `admin:<name>` grants the admin role and `<name>` is a normal user.
fn identity(headers: &HeaderMap) -> (String, String, String, String) {
    let app_pk = headers
        .get("X-M-Stash-App")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("pk_unknown");
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("")
        .to_string();

    let (role, raw) = if let Some(rest) = token.strip_prefix("admin:") {
        ("admin".to_string(), rest.to_string())
    } else {
        ("user".to_string(), token.clone())
    };

    let app_id = hex24(app_pk);
    let uid = hex24(&format!("{app_pk}:{raw}"));
    let slug: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(24)
        .collect();
    let slug = if slug.is_empty() {
        "player".into()
    } else {
        slug
    };
    (uid, app_id, role, slug)
}

/// A cheap deterministic 24-hex-char id derived from the input (not cryptographic;
/// only needs to be stable and ObjectId-shaped for the mock).
fn hex24(input: &str) -> String {
    let mut h1: u64 = 0xcbf29ce484222325;
    for b in input.bytes() {
        h1 ^= b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
    }
    let mut h2: u64 = h1 ^ 0x9e3779b97f4a7c15;
    h2 = h2.wrapping_mul(0xff51afd7ed558ccd);
    format!("{h1:016x}{h2:016x}")[..24].to_string()
}

/// Convenience builder for authenticated requests against the m-dash server.
pub fn req(
    client: &reqwest::Client,
    method: reqwest::Method,
    base: &str,
    path: &str,
    app_pk: &str,
    token: &str,
) -> reqwest::RequestBuilder {
    client
        .request(method, format!("{base}{path}"))
        .header("X-M-Stash-App", app_pk)
        .header("Authorization", format!("Bearer {token}"))
}
