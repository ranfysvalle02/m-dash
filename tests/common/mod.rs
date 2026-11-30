//! Shared integration-test harness: an in-process mock `m-stash` plus a full
//! `m-dash` server booted against a real MongoDB replica set.
//!
//! Set `MDASH_TEST_MONGO_URI` to a replica-set connection string to enable these
//! tests (e.g. `mongodb://localhost:37017/?directConnection=true`). When it is
//! unset, the harness returns `None` and tests no-op so the suite stays green in
//! environments without MongoDB.

#![allow(dead_code)]

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{Json, Router, http::HeaderMap, routing::get};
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
    let mongo_uri = std::env::var("MDASH_TEST_MONGO_URI").ok()?;

    let mstash_addr = spawn_mock_mstash().await;
    let mstash_url = format!("http://{mstash_addr}");

    let unique = format!(
        "m_dash_test_{}_{}",
        std::process::id(),
        DB_SEQ.fetch_add(1, Ordering::SeqCst)
    );

    let cfg = Arc::new(Config {
        port: 0,
        mongo_uri,
        mongo_db: unique,
        mstash_api_url: mstash_url,
        allowed_origins: "*".into(),
        verify_cache_ttl: Duration::from_secs(1),
        admin_cache_ttl: Duration::from_secs(1),
        room_ttl: Duration::from_secs(1800),
        chat_room_ttl: Duration::from_secs(3600),
        chat_global_ttl: Duration::from_secs(3600),
        metrics_token: String::new(),
        require_board_config: false,
        instance_id: "dash-test".into(),
    });

    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let state = app::init_state(cfg.clone(), shutdown_tx.clone())
        .await
        .expect("init_state failed");

    tokio::spawn(stream::run_change_stream(state.clone()));

    let router = app::build_router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    // Give the change stream a moment to open before tests publish events.
    tokio::time::sleep(Duration::from_millis(500)).await;

    Some(TestCtx {
        base: format!("http://{addr}"),
        state,
        _shutdown_tx: shutdown_tx,
    })
}

/// Minimal mock of the two m-stash endpoints m-dash calls, plus /healthz.
async fn spawn_mock_mstash() -> SocketAddr {
    async fn verify(headers: HeaderMap) -> Json<Value> {
        let (uid, app_id, role, _slug) = identity(&headers);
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
        }))
    }

    async fn namespace(headers: HeaderMap) -> Json<Value> {
        let (_, _, _, slug) = identity(&headers);
        Json(json!({ "data": { "slug": slug, "displayName": slug, "avatarURL": null } }))
    }

    async fn healthz() -> &'static str {
        "ok"
    }

    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/auth/verify", get(verify))
        .route("/v1/me/namespace", get(namespace));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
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
