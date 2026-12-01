use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
    routing::{get, patch, post, put},
};
use bson::doc;
use moka::future::Cache;
use mongodb::Client;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tower_http::{
    cors::{Any, CorsLayer},
    limit::RequestBodyLimitLayer,
    trace::TraceLayer,
};
use tracing::{info_span, warn};

use crate::{
    ai, avatars, boards, chat,
    config::{AppState, Config},
    db,
    error::ApiError,
    functions, host,
    hub::Hub,
    limits::RateLimiter,
    metrics::Metrics,
    presence, profiles,
    rooms::{self, RoomLanes},
    rules, sites, sse, starters, studio, vault, vibe,
    wasm::{self, WasmRuntime},
    ws,
};

pub const MAX_HTTP_BODY_BYTES: usize = 512 * 1024;

async fn get_healthz() -> &'static str {
    "ok"
}

async fn get_readyz(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    state
        .db
        .run_command(doc! { "ping": 1 })
        .await
        .map_err(|e| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "mongo_down", e.to_string()))?;

    if !state
        .stream_healthy
        .iter()
        .all(|healthy| healthy.load(Ordering::SeqCst))
    {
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

async fn get_metrics(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<String, ApiError> {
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
            Method::PATCH,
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

/// Connects to MongoDB, ensures indexes, and assembles shared application state.
pub async fn init_state(
    cfg: Arc<Config>,
    shutdown_tx: broadcast::Sender<()>,
) -> Result<AppState, Box<dyn std::error::Error + Send + Sync>> {
    let client = Client::with_uri_str(&cfg.mongo_uri).await?;
    let db = client.database(&cfg.mongo_db);

    db::ensure_indexes(&db).await?;
    profiles::ensure_indexes(&db).await?;

    Ok(AppState {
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
        profile_cards: Default::default(),
        identity_cache: Cache::builder()
            .time_to_live(Duration::from_secs(300))
            .max_capacity(50_000)
            .build(),
        sse_tickets: Cache::builder()
            .time_to_live(Duration::from_secs(30))
            .max_capacity(20_000)
            .build(),
        hub: Arc::new(Hub::new()),
        room_lanes: Arc::new(RoomLanes::default()),
        wasm: Arc::new(WasmRuntime::with_concurrency(cfg.wasm_concurrency)?),
        rules: Default::default(),
        fn_permits: Arc::new(tokio::sync::Semaphore::new(cfg.fn_concurrency)),
        fn_wake: Default::default(),
        demo_ready: Default::default(),
        fn_listeners: Cache::builder()
            .time_to_live(Duration::from_secs(2))
            .max_capacity(20_000)
            .build(),
        limiter: Arc::new(RateLimiter::new()),
        metrics: Arc::new(Metrics::new()),
        stream_healthy: Arc::new(Default::default()),
        shutdown_tx,
    })
}

/// Builds the full Axum router with all routes and middleware layers.
pub fn build_router(state: AppState) -> Router {
    let allowed_origins = state.cfg.allowed_origins.clone();
    Router::new()
        // Studio UI, Discovery & One-Tag SDK
        .route("/", get(studio::get_studio_ui))
        .route("/studio", get(studio::get_studio_ui))
        .route("/.well-known/m-dash.json", get(studio::get_studio_config))
        .route("/healthz", get(get_healthz))
        .route("/readyz", get(get_readyz))
        .route("/metrics", get(get_metrics))
        .route("/mdash.js", get(crate::client::get_mdash_js))
        .route("/mdash-embed.js", get(crate::client::get_mdash_embed_js))
        .route("/mdash.d.ts", get(crate::client::get_mdash_dts))
        // Stateless Studio Control-Plane Bridge (relays to m-stash /v1/builder/*)
        .route("/play/{id}", get(starters::get_play_starter))
        .route("/demo", get(starters::get_demo))
        .route("/v1/studio/apps/{id}/sites", get(sites::get_studio_sites))
        .route("/v1/studio/apps/{id}/vibe", post(vibe::post_studio_vibe))
        .route(
            "/v1/studio/apps/{id}/vibe/jobs/{job}",
            get(vibe::get_studio_vibe_job),
        )
        .route(
            "/v1/studio/apps/{id}/sites/{name}",
            put(sites::put_studio_site).delete(sites::delete_studio_site),
        )
        .route("/v1/studio/starters", get(starters::get_starters))
        .route("/v1/studio/config", get(studio::get_studio_config))
        .route("/v1/studio/integration.md", get(studio::get_integration_md))
        .route("/v1/studio/auth/signup", post(studio::post_studio_signup))
        .route("/v1/studio/auth/login", post(studio::post_studio_login))
        .route("/v1/studio/me", get(studio::get_studio_me))
        .route(
            "/v1/studio/apps",
            get(studio::get_studio_apps).post(studio::post_studio_apps),
        )
        .route("/v1/studio/apps/claim", post(studio::post_studio_claim))
        .route(
            "/v1/studio/apps/{id}",
            patch(studio::patch_studio_app).delete(studio::delete_studio_app),
        )
        .route(
            "/v1/studio/apps/{id}/owner",
            get(studio::get_studio_app_owner).put(studio::put_studio_app_owner),
        )
        .route(
            "/v1/studio/apps/{id}/rotate-secret",
            post(studio::post_studio_rotate_secret),
        )
        .route(
            "/v1/studio/apps/{id}/pulse",
            get(studio::get_studio_app_pulse),
        )
        .route(
            "/v1/studio/wasm-templates",
            get(studio::get_studio_wasm_templates),
        )
        .route("/v1/studio/rules-templates", get(rules::get_templates))
        .route(
            "/v1/studio/function-templates",
            get(functions::get_templates),
        )
        .route(
            "/v1/studio/apps/{id}/boards/{board}/writer",
            put(studio::put_studio_board_writer),
        )
        .route(
            "/v1/studio/apps/{id}/functions",
            get(studio::get_studio_functions),
        )
        .route(
            "/v1/studio/apps/{id}/functions/logs",
            get(studio::get_studio_function_logs),
        )
        .route(
            "/v1/studio/apps/{id}/functions/{name}",
            put(studio::put_studio_function).delete(studio::delete_studio_function),
        )
        .route(
            "/v1/studio/apps/{id}/functions/{name}/run",
            post(studio::post_studio_run_function),
        )
        .route(
            "/v1/studio/apps/{id}/fn-query",
            post(studio::post_studio_fn_query),
        )
        .route(
            "/v1/studio/apps/{id}/fn-collections",
            get(studio::get_studio_fn_collections),
        )
        .route(
            "/v1/studio/apps/{id}/assistant",
            post(crate::assistant::post_studio_assistant),
        )
        .route(
            "/v1/studio/apps/{id}/rules",
            get(studio::get_studio_app_rules),
        )
        .route(
            "/v1/studio/apps/{id}/rules/simulate",
            post(studio::post_studio_simulate_rules),
        )
        .route(
            "/v1/studio/apps/{id}/rules/{mode}",
            put(studio::put_studio_app_rules).delete(studio::delete_studio_app_rules),
        )
        .route(
            "/v1/studio/apps/{id}/hooks",
            get(studio::get_studio_app_hooks),
        )
        .route(
            "/v1/studio/apps/{id}/hooks/{mode}",
            put(studio::put_studio_app_hook).delete(studio::delete_studio_app_hook),
        )
        .route(
            "/v1/studio/apps/{id}/hooks/{mode}/simulate",
            post(studio::post_studio_simulate_hook),
        )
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
        // Rooms, Matchmaking & Sandboxed WASM Referees
        .route(
            "/v1/rooms",
            post(rooms::post_create_room).get(rooms::get_rooms),
        )
        .route("/v1/rooms/quick-match", post(rooms::post_quick_match))
        .route(
            "/v1/rooms/modes/{mode}/rules",
            put(rules::put_mode_rules)
                .get(rules::get_mode_rules)
                .delete(rules::delete_mode_rules),
        )
        .route(
            "/v1/rooms/modes/{mode}/hook",
            put(wasm::put_mode_hook)
                .get(wasm::get_mode_hook)
                .delete(wasm::delete_mode_hook),
        )
        .route("/v1/rooms/{code}", get(rooms::get_room))
        .route("/v1/rooms/{code}/join", post(rooms::post_join_room))
        .route("/v1/rooms/{code}/leave", post(rooms::post_leave_room))
        .route("/v1/rooms/{code}/kick", post(rooms::post_kick_room))
        .route("/v1/rooms/{code}/state", put(rooms::put_room_state))
        .route("/v1/rooms/{code}/vault", post(vault::post_room_vault))
        // Host authority: heartbeats with takeover, and a durable intent queue
        .route("/v1/rooms/{code}/pulse", post(host::post_pulse))
        .route("/v1/rooms/{code}/intents", post(host::post_intent))
        .route(
            "/v1/rooms/{code}/intents/next",
            post(host::post_next_intent),
        )
        .route("/v1/rooms/{code}/intents/{id}", get(host::get_intent))
        .route(
            "/v1/rooms/{code}/intents/{id}/done",
            post(host::post_intent_done),
        )
        .route("/v1/rooms/{code}/action", post(rooms::post_room_action))
        .route("/v1/rooms/{code}/status", post(rooms::post_room_status))
        // Chat
        .route(
            "/v1/chat/{channel}/messages",
            get(chat::get_chat_messages).post(chat::post_chat_message),
        )
        // Player profiles & pre-baked avatars
        .route("/v1/avatars", get(avatars::get_avatars))
        .route(
            "/v1/profiles/me",
            get(profiles::get_my_profile).patch(profiles::patch_my_profile),
        )
        .route("/v1/profiles", get(profiles::get_profiles))
        // Presence & Real-Time
        .route(
            "/v1/presence",
            put(presence::put_presence).get(presence::get_presence_batch),
        )
        // In-game generative AI (server-held model key, per-game quotas)
        .route("/v1/ai/ask", post(ai::post_ai_ask))
        // Server functions
        .route(
            "/v1/fn/{name}",
            post(functions::post_invoke)
                .put(functions::put_function)
                .get(functions::get_function)
                .delete(functions::delete_function),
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
        .layer(build_cors(&allowed_origins))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            sites::sites_origin_guard,
        ))
        .with_state(state)
}
