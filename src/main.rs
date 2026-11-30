mod auth;
mod boards;
mod chat;
mod client;
mod config;
mod db;
mod error;
mod hub;
mod limits;
mod metrics;
mod presence;
mod rooms;
mod sse;
mod stream;
mod ws;

use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode},
    routing::{get, post, put},
    Json, Router,
};
use bson::doc;
use moka::future::Cache;
use mongodb::Client;
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tower_http::{
    cors::{Any, CorsLayer},
    limit::RequestBodyLimitLayer,
    trace::TraceLayer,
};
use tracing::{info, info_span, warn};

const MAX_HTTP_BODY_BYTES: usize = 128 * 1024;

use crate::{
    config::{AppState, Config},
    error::ApiError,
    hub::Hub,
    limits::RateLimiter,
    metrics::Metrics,
};

async fn get_healthz() -> &'static str {
    "ok"
}

async fn get_readyz(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    state
        .db
        .run_command(doc! { "ping": 1 })
        .await
        .map_err(|e| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "mongo_down", e.to_string()))?;

    if !state.stream_healthy.load(Ordering::SeqCst) {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "changestream_down",
            "Change stream watcher not active",
        ));
    }

    let mstash_ok = state
        .http
        .get(format!("{}/healthz", state.cfg.mstash_api_url))
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .is_ok_and(|r| r.status().is_success());

    if !mstash_ok {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "mstash_unreachable",
            "m-stash upstream health check failed",
        ));
    }

    Ok(Json(json!({
        "status": "ready",
        "instanceId": state.cfg.instance_id,
    })))
}

async fn get_metrics(State(state): State<AppState>, headers: HeaderMap) -> Result<String, ApiError> {
    if !state.cfg.metrics_token.is_empty() {
        let provided = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if provided != state.cfg.metrics_token {
            return Err(ApiError::unauthorized("Invalid metrics bearer token"));
        }
    }
    Ok(state.metrics.render_prometheus())
}

fn build_cors(allowed_origins: &str) -> CorsLayer {
    let base = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::HeaderName::from_static("x-m-stash-app"),
        ]);

    if allowed_origins.trim() == "*" {
        warn!("MDASH_ALLOWED_ORIGINS is '*' — restrict in production");
        base.allow_origin(Any)
    } else {
        let origins: Vec<HeaderValue> = allowed_origins
            .split(',')
            .filter_map(|o| HeaderValue::from_str(o.trim()).ok())
            .collect();
        base.allow_origin(origins)
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = Arc::new(Config::from_env());
    let client = Client::with_uri_str(&cfg.mongo_uri)
        .await
        .expect("Failed to connect to MongoDB");
    let db = client.database(&cfg.mongo_db);

    db::ensure_indexes(&db)
        .await
        .expect("Failed to create MongoDB indexes");

    let (shutdown_tx, _) = broadcast::channel::<()>(1);

    let state = AppState {
        cfg: cfg.clone(),
        db,
        http: reqwest::Client::new(),
        user_auth_cache: Cache::builder()
            .time_to_live(cfg.verify_cache_ttl)
            .max_capacity(50_000)
            .build(),
        admin_auth_cache: Cache::builder()
            .time_to_live(cfg.admin_cache_ttl)
            .max_capacity(5_000)
            .build(),
        profile_cache: Cache::builder()
            .time_to_live(Duration::from_secs(300))
            .max_capacity(50_000)
            .build(),
        sse_tickets: Cache::builder()
            .time_to_live(Duration::from_secs(30))
            .max_capacity(20_000)
            .build(),
        hub: Arc::new(Hub::new()),
        limiter: Arc::new(RateLimiter::new()),
        metrics: Arc::new(Metrics::new()),
        stream_healthy: Arc::new(AtomicBool::new(false)),
        shutdown_tx: shutdown_tx.clone(),
    };

    tokio::spawn(stream::run_change_stream(state.clone()));

    let app = Router::new()
        // Operations & SDK
        .route("/healthz", get(get_healthz))
        .route("/readyz", get(get_readyz))
        .route("/metrics", get(get_metrics))
        .route("/mdash.js", get(client::get_mdash_js))
        .route("/mdash.d.ts", get(client::get_mdash_dts))
        // Leaderboards
        .route(
            "/v1/boards/{board}/config",
            put(boards::put_board_config).get(boards::get_board_config),
        )
        .route("/v1/boards/{board}/scores", post(boards::post_board_score))
        .route("/v1/boards/{board}/top", get(boards::get_board_top))
        .route("/v1/boards/{board}/me", get(boards::get_board_me))
        .route("/v1/boards/{board}/around", get(boards::get_board_around))
        .route(
            "/v1/public/boards/{board}/top",
            get(boards::get_public_board_top),
        )
        // Rooms & Matchmaking
        .route(
            "/v1/rooms",
            post(rooms::post_create_room).get(rooms::get_rooms),
        )
        .route("/v1/rooms/quick-match", post(rooms::post_quick_match))
        .route("/v1/rooms/{code}", get(rooms::get_room))
        .route("/v1/rooms/{code}/join", post(rooms::post_join_room))
        .route("/v1/rooms/{code}/leave", post(rooms::post_leave_room))
        .route("/v1/rooms/{code}/kick", post(rooms::post_kick_room))
        .route("/v1/rooms/{code}/state", put(rooms::put_room_state))
        .route("/v1/rooms/{code}/status", post(rooms::post_room_status))
        // Chat
        .route(
            "/v1/chat/{channel}/messages",
            get(chat::get_chat_messages).post(chat::post_chat_message),
        )
        // Presence & Real-Time
        .route(
            "/v1/presence",
            put(presence::put_presence).get(presence::get_presence_batch),
        )
        .route("/v1/live/ticket", post(sse::post_live_ticket))
        .route("/v1/live", get(sse::get_live_sse))
        .route("/v1/ws", get(ws::get_ws))
        .layer(RequestBodyLimitLayer::new(MAX_HTTP_BODY_BYTES))
        .layer(
            TraceLayer::new_for_http().make_span_with(|req: &Request<_>| {
                info_span!(
                    "http_request",
                    method = %req.method(),
                    path = %req.uri().path()
                )
            }),
        )
        .layer(build_cors(&cfg.allowed_origins))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], cfg.port));
    info!(instance = %cfg.instance_id, %addr, "m-dash listening");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            info!("Shutdown signal received");
            let _ = shutdown_tx.send(());
        })
        .await
        .unwrap();
}
