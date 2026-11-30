// ============================================================================
// m-dash — Single-File Production-Grade Prototype (`demo.rs`)
// Companion to `m-stash` (Go + MongoDB)
//
// Cargo.toml dependencies:
//   axum = { version = "0.8", features = ["ws", "macros"] }
//   tokio = { version = "1", features = ["full"] }
//   futures-util = "0.3"
//   mongodb = "3"
//   bson = "2"
//   serde = { version = "1", features = ["derive"] }
//   serde_json = "1"
//   reqwest = { version = "0.12", default-features = false, features = ["json", "rustls-tls"] }
//   dashmap = "6"
//   moka = { version = "0.12", features = ["future"] }
//   sha2 = "0.10"
//   hex = "0.4"
//   rand = "0.8"
//   tower-http = { version = "0.6", features = ["cors", "trace", "limit"] }
//   tracing = "0.1"
//   tracing-subscriber = { version = "0.3", features = ["env-filter"] }
// ============================================================================

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        FromRequestParts, Path, Query, State,
    },
    http::{header, request::Parts, HeaderMap, HeaderValue, Method, StatusCode},
    response::{
        sse::{Event as SseEvent, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post, put},
    Json, Router,
};
use bson::{doc, oid::ObjectId, Bson, DateTime as BsonDateTime, Document};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use moka::future::Cache;
use mongodb::{
    change_stream::event::{OperationType, ResumeToken},
    options::{
        ChangeStreamOptions, FindOneAndUpdateOptions, FullDocumentBeforeChangeType,
        FullDocumentType, IndexOptions, ReturnDocument, UpdateOptions,
    },
    Client, Collection, Database, IndexModel,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, mpsc, Mutex};
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};

// ============================================================================
// 1. Constants & Hard Safety Caps
// ============================================================================

const MAX_WS_FRAME_BYTES: usize = 64 * 1024;
const MAX_ROOM_STATE_BYTES: usize = 32 * 1024;
const MAX_CHAT_CHARS: usize = 500;
const MAX_SIGNAL_BYTES: usize = 16 * 1024;
const MAX_BOARD_META_BYTES: usize = 512;
const MAX_PRESENCE_META_BYTES: usize = 256;
const MAX_ROOM_PLAYERS: i32 = 64;
const MAX_CONNS_PER_USER: usize = 5;
const MAX_SUBS_PER_CONN: usize = 20;

// ============================================================================
// 2. Configuration & Shared State
// ============================================================================

#[derive(Clone, Debug)]
struct Config {
    port: u16,
    mongo_uri: String,
    mongo_db: String,
    mstash_api_url: String,
    allowed_origins: String,
    verify_cache_ttl: Duration,
    admin_cache_ttl: Duration,
    room_ttl: Duration,
    chat_room_ttl: Duration,
    chat_global_ttl: Duration,
    metrics_token: String,
    require_board_config: bool,
    instance_id: String,
}

impl Config {
    fn from_env() -> Self {
        let port = std::env::var("MDASH_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8090);
        let mongo_uri = std::env::var("MDASH_MONGO_URI")
            .unwrap_or_else(|_| "mongodb://localhost:27017/?replicaSet=rs0".into());
        let mongo_db = std::env::var("MDASH_MONGO_DB").unwrap_or_else(|_| "m_dash".into());
        let mstash_api_url = std::env::var("MSTASH_API_URL")
            .unwrap_or_else(|_| "http://localhost:8080".into())
            .trim_end_matches('/')
            .to_string();
        let allowed_origins = std::env::var("MDASH_ALLOWED_ORIGINS").unwrap_or_else(|_| "*".into());
        let verify_cache_ttl = parse_duration_env("MDASH_VERIFY_CACHE_TTL", 60);
        let admin_cache_ttl = parse_duration_env("MDASH_ADMIN_CACHE_TTL", 10);
        let room_ttl = parse_duration_env("MDASH_ROOM_TTL", 30 * 60);
        let chat_room_ttl = parse_duration_env("MDASH_CHAT_ROOM_TTL", 24 * 3600);
        let chat_global_ttl = parse_duration_env("MDASH_CHAT_GLOBAL_TTL", 168 * 3600);
        let metrics_token = std::env::var("MDASH_METRICS_TOKEN").unwrap_or_default();
        let require_board_config = std::env::var("MDASH_REQUIRE_BOARD_CONFIG")
            .map(|v| v == "true" || v == "1")
            .unwrap_or(false);
        let instance_id = format!("dash-{:04x}", rand::thread_rng().gen::<u16>());

        Self {
            port,
            mongo_uri,
            mongo_db,
            mstash_api_url,
            allowed_origins,
            verify_cache_ttl,
            admin_cache_ttl,
            room_ttl,
            chat_room_ttl,
            chat_global_ttl,
            metrics_token,
            require_board_config,
            instance_id,
        }
    }
}

fn parse_duration_env(key: &str, default_secs: u64) -> Duration {
    let raw = match std::env::var(key) {
        Ok(v) if !v.trim().is_empty() => v.trim().to_string(),
        _ => return Duration::from_secs(default_secs),
    };
    if let Some(s) = raw.strip_suffix('s') {
        s.parse::<u64>().map(Duration::from_secs).unwrap_or(Duration::from_secs(default_secs))
    } else if let Some(m) = raw.strip_suffix('m') {
        m.parse::<u64>().map(|v| Duration::from_secs(v * 60)).unwrap_or(Duration::from_secs(default_secs))
    } else if let Some(h) = raw.strip_suffix('h') {
        h.parse::<u64>().map(|v| Duration::from_secs(v * 3600)).unwrap_or(Duration::from_secs(default_secs))
    } else {
        raw.parse::<u64>().map(Duration::from_secs).unwrap_or(Duration::from_secs(default_secs))
    }
}

#[derive(Clone)]
struct AppState {
    cfg: Arc<Config>,
    db: Database,
    http: reqwest::Client,
    user_auth_cache: Cache<String, CachedAuth>,
    admin_auth_cache: Cache<String, CachedAuth>,
    profile_cache: Cache<(String, String), PlayerProfile>,
    sse_tickets: Cache<String, SseTicket>,
    hub: Arc<Hub>,
    limiter: Arc<RateLimiter>,
    metrics: Arc<Metrics>,
    stream_healthy: Arc<AtomicBool>,
    shutdown_tx: broadcast::Sender<()>,
}

#[derive(Clone, Debug)]
struct CachedAuth {
    player: VerifiedPlayer,
    expires_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct VerifiedPlayer {
    app_id: String,
    uid: String,
    role: String,
}

impl VerifiedPlayer {
    fn is_privileged(&self) -> bool {
        matches!(self.role.as_str(), "admin" | "service" | "builder" | "operator")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PlayerProfile {
    username: String,
    display_name: String,
    avatar_url: Option<String>,
}

#[derive(Clone, Debug)]
struct SseTicket {
    player: VerifiedPlayer,
    channels: Vec<String>,
}

// ============================================================================
// 3. Metrics & Token-Bucket Rate Limiter
// ============================================================================

struct Metrics {
    active_ws: AtomicU64,
    active_sse: AtomicU64,
    verify_hits: AtomicU64,
    verify_misses: AtomicU64,
    stream_events: AtomicU64,
    stream_resets: AtomicU64,
    rate_limited: AtomicU64,
}

impl Metrics {
    fn new() -> Self {
        Self {
            active_ws: AtomicU64::new(0),
            active_sse: AtomicU64::new(0),
            verify_hits: AtomicU64::new(0),
            verify_misses: AtomicU64::new(0),
            stream_events: AtomicU64::new(0),
            stream_resets: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
        }
    }

    fn render_prometheus(&self) -> String {
        format!(
            "# HELP mdash_active_ws_connections Active WebSocket connections\n\
             # TYPE mdash_active_ws_connections gauge\n\
             mdash_active_ws_connections {}\n\
             # HELP mdash_active_sse_connections Active SSE connections\n\
             # TYPE mdash_active_sse_connections gauge\n\
             mdash_active_sse_connections {}\n\
             # HELP mdash_auth_verify_cache_hits Auth verification cache hits\n\
             # TYPE mdash_auth_verify_cache_hits counter\n\
             mdash_auth_verify_cache_hits {}\n\
             # HELP mdash_auth_verify_cache_misses Auth verification cache misses\n\
             # TYPE mdash_auth_verify_cache_misses counter\n\
             mdash_auth_verify_cache_misses {}\n\
             # HELP mdash_changestream_events_total MongoDB change stream events processed\n\
             # TYPE mdash_changestream_events_total counter\n\
             mdash_changestream_events_total {}\n\
             # HELP mdash_changestream_resets_total MongoDB change stream resets\n\
             # TYPE mdash_changestream_resets_total counter\n\
             mdash_changestream_resets_total {}\n\
             # HELP mdash_rate_limited_total Requests or frames rejected due to rate limit\n\
             # TYPE mdash_rate_limited_total counter\n\
             mdash_rate_limited_total {}\n",
            self.active_ws.load(Ordering::Relaxed),
            self.active_sse.load(Ordering::Relaxed),
            self.verify_hits.load(Ordering::Relaxed),
            self.verify_misses.load(Ordering::Relaxed),
            self.stream_events.load(Ordering::Relaxed),
            self.stream_resets.load(Ordering::Relaxed),
            self.rate_limited.load(Ordering::Relaxed),
        )
    }
}

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

struct RateLimiter {
    buckets: DashMap<String, Bucket>,
}

impl RateLimiter {
    fn new() -> Self {
        Self { buckets: DashMap::new() }
    }

    fn allow(&self, key: &str, capacity: f64, refill_per_sec: f64) -> bool {
        let now = Instant::now();
        let mut entry = self.buckets.entry(key.to_string()).or_insert_with(|| Bucket {
            tokens: capacity,
            last_refill: now,
        });
        let elapsed = now.duration_since(entry.last_refill).as_secs_f64();
        entry.tokens = (entry.tokens + elapsed * refill_per_sec).min(capacity);
        entry.last_refill = now;
        if entry.tokens >= 1.0 {
            entry.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

// ============================================================================
// 4. Unified Error Handling
// ============================================================================

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    data: Option<Value>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, msg: impl Into<String>) -> Self {
        Self { status, code, message: msg.into(), data: None }
    }

    fn with_data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    fn unauthorized(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthorized", msg)
    }

    fn forbidden(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "forbidden", msg)
    }

    fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", msg)
    }

    fn not_found(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", msg)
    }

    fn conflict(code: &'static str, msg: impl Into<String>, data: Value) -> Self {
        Self::new(StatusCode::CONFLICT, code, msg).with_data(data)
    }

    fn too_many(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, "rate_limited", msg)
    }

    fn internal(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", msg)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut body = json!({
            "code": self.code,
            "error": self.message,
        });
        if let Some(d) = self.data {
            body["data"] = d;
        }
        (self.status, Json(body)).into_response()
    }
}

// ============================================================================
// 5. Authentication & Identity Bridge (`m-stash`)
// ============================================================================

fn now_unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn bson_now() -> BsonDateTime {
    BsonDateTime::now()
}

fn bson_after(dur: Duration) -> BsonDateTime {
    let millis = BsonDateTime::now().timestamp_millis().saturating_add(dur.as_millis() as i64);
    BsonDateTime::from_millis(millis)
}

async fn verify_token_with_mstash(
    state: &AppState,
    app_pk: &str,
    token: &str,
) -> Result<(VerifiedPlayer, PlayerProfile), ApiError> {
    if !app_pk.starts_with("pk_") || token.is_empty() {
        return Err(ApiError::unauthorized("Missing or malformed X-M-Stash-App / Bearer token"));
    }

    let mut hasher = Sha256::new();
    hasher.update(app_pk.as_bytes());
    hasher.update(b"\0");
    hasher.update(token.as_bytes());
    let cache_key = hex::encode(hasher.finalize());
    let now = now_unix_secs();

    let cached_hit = if let Some(c) = state.user_auth_cache.get(&cache_key).await {
        Some(c)
    } else {
        state.admin_auth_cache.get(&cache_key).await
    };

    let player = if let Some(entry) = cached_hit.filter(|e| e.expires_at == 0 || now < e.expires_at) {
        state.metrics.verify_hits.fetch_add(1, Ordering::Relaxed);
        entry.player
    } else {
        state.metrics.verify_misses.fetch_add(1, Ordering::Relaxed);

        #[derive(Deserialize)]
        struct VerifyResponse {
            active: bool,
            claims: Option<VerifyClaims>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct VerifyClaims {
            uid: String,
            app_id: String,
            role: String,
            #[serde(default)]
            expires_at: u64,
        }

        let resp = state
            .http
            .get(format!("{}/v1/auth/verify", state.cfg.mstash_api_url))
            .header("X-M-Stash-App", app_pk)
            .bearer_auth(token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|e| ApiError::new(StatusCode::BAD_GATEWAY, "auth_upstream_error", e.to_string()))?;

        if !resp.status().is_success() {
            return Err(ApiError::unauthorized("Credentials rejected by m-stash"));
        }

        let payload: VerifyResponse = resp
            .json()
            .await
            .map_err(|_| ApiError::new(StatusCode::BAD_GATEWAY, "auth_invalid_json", "Invalid verify response"))?;

        let claims = payload
            .claims
            .filter(|_| payload.active)
            .ok_or_else(|| ApiError::unauthorized("Token is inactive"))?;

        if claims.expires_at > 0 && now >= claims.expires_at {
            return Err(ApiError::unauthorized("Token expired"));
        }

        let vp = VerifiedPlayer {
            app_id: claims.app_id,
            uid: claims.uid,
            role: claims.role,
        };

        let cached = CachedAuth {
            player: vp.clone(),
            expires_at: claims.expires_at,
        };
        if vp.is_privileged() {
            state.admin_auth_cache.insert(cache_key, cached).await;
        } else {
            state.user_auth_cache.insert(cache_key, cached).await;
        }
        vp
    };

    let prof_key = (player.app_id.clone(), player.uid.clone());
    let profile = if let Some(prof) = state.profile_cache.get(&prof_key).await {
        prof
    } else {
        let ns_resp = state
            .http
            .get(format!("{}/v1/me/namespace", state.cfg.mstash_api_url))
            .header("X-M-Stash-App", app_pk)
            .bearer_auth(token)
            .timeout(Duration::from_secs(3))
            .send()
            .await;

        let prof = match ns_resp {
            Ok(r) if r.status().is_success() => {
                let v: Value = r.json().await.unwrap_or_default();
                let data = v.get("data").unwrap_or(&v);
                let slug = data
                    .get("slug")
                    .and_then(|s| s.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("player")
                    .to_string();
                let display_name = data
                    .get("displayName")
                    .and_then(|s| s.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&slug)
                    .to_string();
                let avatar_url = data
                    .get("avatarURL")
                    .and_then(|s| s.as_str())
                    .map(|s| s.to_string());
                PlayerProfile { username: slug, display_name, avatar_url }
            }
            _ if player.is_privileged() => PlayerProfile {
                username: "admin".into(),
                display_name: "Admin".into(),
                avatar_url: None,
            },
            _ => {
                let short = &player.uid[..4.min(player.uid.len())];
                PlayerProfile {
                    username: format!("player-{short}"),
                    display_name: format!("Player {short}"),
                    avatar_url: None,
                }
            }
        };

        state.profile_cache.insert(prof_key, prof.clone()).await;
        prof
    };

    Ok((player, profile))
}

struct AuthedUser {
    player: VerifiedPlayer,
    profile: PlayerProfile,
}

impl FromRequestParts<AppState> for AuthedUser {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let app_pk = parts
            .headers
            .get("X-M-Stash-App")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let bearer = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");

        let (player, profile) = verify_token_with_mstash(state, app_pk, bearer).await?;
        Ok(AuthedUser { player, profile })
    }
}

// ============================================================================
// 6. Channel Authorization & Helpers
// ============================================================================

fn canonical_dm_channel(a: &str, b: &str) -> String {
    if a <= b {
        format!("dm:{a}:{b}")
    } else {
        format!("dm:{b}:{a}")
    }
}

async fn authorize_channel(
    db: &Database,
    player: &VerifiedPlayer,
    channel: &str,
) -> Result<bool, ApiError> {
    if channel == "global" || channel == "presence" {
        return Ok(true);
    }
    if let Some(mode) = channel.strip_prefix("lobby:") {
        return Ok(!mode.is_empty() && mode.len() <= 64);
    }
    if let Some(board) = channel.strip_prefix("board:") {
        return Ok(!board.is_empty() && board.len() <= 64);
    }
    if let Some(uid) = channel.strip_prefix("user:") {
        return Ok(uid == player.uid);
    }
    if let Some(rest) = channel.strip_prefix("dm:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
            return Ok(false);
        }
        return Ok(parts[0] == player.uid || parts[1] == player.uid);
    }
    if let Some(code) = channel.strip_prefix("room:") {
        let code = code.to_uppercase();
        let rooms: Collection<Document> = db.collection("rooms");
        let is_member = rooms
            .find_one(doc! {
                "appId": &player.app_id,
                "code": &code,
                "status": { "$ne": "closed" },
                "members.userId": &player.uid,
            })
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .is_some();
        return Ok(is_member);
    }
    Ok(false)
}

// ============================================================================
// 7. Real-Time Hub & Single MongoDB Change Stream Fan-Out
// ============================================================================

type ConnId = u64;

#[derive(Clone, Debug)]
struct HubSubscriber {
    tx: mpsc::Sender<String>,
}

struct Hub {
    // (appId, channel) -> (connId -> sender)
    channels: DashMap<(String, String), DashMap<ConnId, HubSubscriber>>,
    // (appId, userId) -> active connIds
    user_conns: DashMap<(String, String), DashMap<ConnId, ()>>,
}

impl Hub {
    fn new() -> Self {
        Self {
            channels: DashMap::new(),
            user_conns: DashMap::new(),
        }
    }

    fn register_conn(&self, app_id: &str, uid: &str, conn_id: ConnId) -> bool {
        let key = (app_id.to_string(), uid.to_string());
        let set = self.user_conns.entry(key).or_default();
        if set.len() >= MAX_CONNS_PER_USER {
            return false;
        }
        set.insert(conn_id, ());
        true
    }

    fn unregister_conn(&self, app_id: &str, uid: &str, conn_id: ConnId, subs: &HashSet<String>) {
        for ch in subs {
            self.unsubscribe(app_id, ch, conn_id);
        }
        let key = (app_id.to_string(), uid.to_string());
        if let Some(set) = self.user_conns.get(&key) {
            set.remove(&conn_id);
            if set.is_empty() {
                drop(set);
                self.user_conns.remove(&key);
            }
        }
    }

    fn subscribe(&self, app_id: &str, channel: &str, conn_id: ConnId, tx: mpsc::Sender<String>) {
        self.channels
            .entry((app_id.to_string(), channel.to_string()))
            .or_default()
            .insert(conn_id, HubSubscriber { tx });
    }

    fn unsubscribe(&self, app_id: &str, channel: &str, conn_id: ConnId) {
        let key = (app_id.to_string(), channel.to_string());
        if let Some(subs) = self.channels.get(&key) {
            subs.remove(&conn_id);
            if subs.is_empty() {
                drop(subs);
                self.channels.remove(&key);
            }
        }
    }

    fn publish(&self, app_id: &str, channel: &str, event: &str, data: Value, event_id: Option<&str>) {
        let key = (app_id.to_string(), channel.to_string());
        let Some(subs) = self.channels.get(&key) else { return };

        let mut payload = json!({
            "op": "event",
            "channel": channel,
            "event": event,
            "data": data,
        });
        if let Some(id) = event_id {
            payload["eventId"] = Value::String(id.to_string());
        }
        let serialized = payload.to_string();

        for entry in subs.iter() {
            // Bounded backpressure: never stall the change-stream reader
            let _ = entry.value().tx.try_send(serialized.clone());
        }
    }

    fn broadcast_control(&self, event: &str, data: Value) {
        let serialized = json!({
            "op": "event",
            "channel": "system",
            "event": event,
            "data": data,
        })
        .to_string();

        for ch_entry in self.channels.iter() {
            if ch_entry.key().1.starts_with("user:") {
                for sub in ch_entry.value().iter() {
                    let _ = sub.value().tx.try_send(serialized.clone());
                }
            }
        }
    }
}

fn sanitize_doc_for_wire(doc: &Document) -> Value {
    let mut val: Value = bson::from_document(doc.clone()).unwrap_or(Value::Null);
    if let Some(obj) = val.as_object_mut() {
        obj.remove("expiresAt");
        obj.remove("instanceId");
        if let Some(Bson::ObjectId(oid)) = doc.get("_id") {
            obj.insert("_id".into(), Value::String(oid.to_hex()));
        }
    }
    val
}

async fn run_change_stream(state: AppState) {
    let mut resume_token: Option<ResumeToken> = None;
    let mut backoff = Duration::from_millis(250);
    let mut shutdown_rx = state.shutdown_tx.subscribe();

    loop {
        if shutdown_rx.try_recv().is_ok() {
            break;
        }

        let pipeline = vec![doc! {
            "$match": {
                "ns.coll": { "$in": ["rooms", "scores", "messages", "presence", "signals", "ephemeral"] },
                "operationType": { "$in": ["insert", "update", "replace", "delete", "invalidate"] }
            }
        }];

        let mut opts_builder = ChangeStreamOptions::builder()
            .full_document(Some(FullDocumentType::UpdateLookup))
            .full_document_before_change(Some(FullDocumentBeforeChangeType::WhenAvailable));

        if let Some(ref rt) = resume_token {
            opts_builder = opts_builder.resume_after(Some(rt.clone()));
        }

        let stream_res = state
            .db
            .watch()
            .pipeline(pipeline)
            .with_options(opts_builder.build())
            .await;

        let mut stream = match stream_res {
            Ok(s) => {
                state.stream_healthy.store(true, Ordering::SeqCst);
                backoff = Duration::from_millis(250);
                info!("MongoDB Change Stream active");
                s
            }
            Err(e) => {
                state.stream_healthy.store(false, Ordering::SeqCst);
                error!("Failed to open Change Stream (will retry): {e}");
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.recv() => break,
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };

        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    info!("Shutting down Change Stream watcher");
                    return;
                }
                next_ev = stream.next() => {
                    match next_ev {
                        Some(Ok(ev)) => {
                            resume_token = Some(ev.id.clone());
                            state.metrics.stream_events.fetch_add(1, Ordering::Relaxed);
                            let event_id = bson::to_bson(&ev.id)
                                .ok()
                                .and_then(|b| serde_json::to_string(&b).ok());
                            dispatch_change_event(&state.hub, ev, event_id.as_deref());
                        }
                        Some(Err(e)) => {
                            state.stream_healthy.store(false, Ordering::SeqCst);
                            state.metrics.stream_resets.fetch_add(1, Ordering::Relaxed);
                            warn!("Change Stream error, resetting: {e}");
                            resume_token = None;
                            state.hub.broadcast_control("resync", json!({ "reason": "stream_reset" }));
                            break;
                        }
                        None => {
                            state.stream_healthy.store(false, Ordering::SeqCst);
                            warn!("Change Stream ended unexpectedly");
                            break;
                        }
                    }
                }
            }
        }
    }
}

fn dispatch_change_event(
    hub: &Hub,
    ev: mongodb::change_stream::event::ChangeStreamEvent<Document>,
    event_id: Option<&str>,
) {
    if ev.operation_type == OperationType::Invalidate {
        hub.broadcast_control("resync", json!({ "reason": "stream_invalidated" }));
        return;
    }

    let Some(coll) = ev.ns.as_ref().and_then(|n| n.coll.as_deref()) else { return };
    let doc_opt = ev.full_document.as_ref().or(ev.full_document_before_change.as_ref());
    let Some(doc) = doc_opt else { return };
    let Ok(app_id) = doc.get_str("appId") else { return };
    let wire = sanitize_doc_for_wire(doc);

    match coll {
        "rooms" => {
            let Ok(code) = doc.get_str("code") else { return };
            let visibility = doc.get_str("visibility").unwrap_or("public");
            let mode = doc.get_str("mode").unwrap_or("default");
            let room_ch = format!("room:{code}");
            let lobby_ch = format!("lobby:{mode}");

            // Auto-evict kicked/departed users from room:{code} subscription
            if let (Some(before), Some(after)) = (&ev.full_document_before_change, &ev.full_document) {
                let after_uids: HashSet<String> = extract_member_uids(after);
                for uid in extract_member_uids(before) {
                    if !after_uids.contains(&uid) {
                        if let Some(conns) = hub.user_conns.get(&(app_id.to_string(), uid.clone())) {
                            for c in conns.iter() {
                                hub.unsubscribe(app_id, &room_ch, *c.key());
                            }
                        }
                        hub.publish(
                            app_id,
                            &format!("user:{uid}"),
                            "room.removed",
                            json!({ "code": code }),
                            event_id,
                        );
                    }
                }
            }

            let event_name = match ev.operation_type {
                OperationType::Insert => "room.created",
                OperationType::Delete => "room.closed",
                _ => {
                    if doc.get_str("status").unwrap_or("open") == "closed" {
                        "room.closed"
                    } else {
                        "room.updated"
                    }
                }
            };

            hub.publish(app_id, &room_ch, event_name, wire.clone(), event_id);
            if visibility == "public" {
                let summary = json!({
                    "code": code,
                    "mode": mode,
                    "status": doc.get_str("status").unwrap_or("open"),
                    "memberCount": doc.get_i32("memberCount").unwrap_or(0),
                    "maxPlayers": doc.get_i32("maxPlayers").unwrap_or(4),
                });
                hub.publish(app_id, &lobby_ch, event_name, summary, event_id);
            }
        }
        "scores" => {
            if let Ok(board) = doc.get_str("board") {
                hub.publish(app_id, &format!("board:{board}"), "board.score", wire, event_id);
            }
        }
        "messages" => {
            if let Ok(channel) = doc.get_str("channel") {
                hub.publish(app_id, channel, "chat.message", wire, event_id);
            }
        }
        "presence" => {
            hub.publish(app_id, "presence", "presence.update", wire.clone(), event_id);
            if let Ok(code) = doc.get_str("roomCode") {
                if !code.is_empty() {
                    hub.publish(app_id, &format!("room:{code}"), "presence.update", wire, event_id);
                }
            }
        }
        "signals" => {
            if ev.operation_type == OperationType::Insert {
                if let Ok(to_uid) = doc.get_str("to") {
                    hub.publish(app_id, &format!("user:{to_uid}"), "rtc.signal", wire, event_id);
                }
            }
        }
        "ephemeral" => {
            if ev.operation_type == OperationType::Insert {
                if let Ok(code) = doc.get_str("roomCode") {
                    let event_name = doc.get_str("event").unwrap_or("room.broadcast");
                    hub.publish(app_id, &format!("room:{code}"), event_name, wire, event_id);
                }
            }
        }
        _ => {}
    }
}

fn extract_member_uids(room_doc: &Document) -> HashSet<String> {
    let mut set = HashSet::new();
    if let Ok(members) = room_doc.get_array("members") {
        for m in members {
            if let Some(d) = m.as_document() {
                if let Ok(uid) = d.get_str("userId") {
                    set.insert(uid.to_string());
                }
            }
        }
    }
    set
}

// ============================================================================
// 8. Leaderboards (`boards`)
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BoardConfig {
    board: String,
    order: String,  // "desc" | "asc"
    mode: String,   // "best" | "sum" | "latest"
    writer: String, // "client" | "server"
    reset: String,  // "never" | "daily" | "weekly" | "monthly"
    retain_periods: i32,
    min_score: Option<f64>,
    max_score: Option<f64>,
    #[serde(default)]
    public_read: bool,
}

impl BoardConfig {
    fn default_for(board: &str) -> Self {
        Self {
            board: board.to_string(),
            order: "desc".into(),
            mode: "best".into(),
            writer: "client".into(),
            reset: "never".into(),
            retain_periods: 4,
            min_score: None,
            max_score: None,
            public_read: false,
        }
    }
}

async fn load_board_config(state: &AppState, app_id: &str, board: &str) -> Result<BoardConfig, ApiError> {
    let coll: Collection<Document> = state.db.collection("board_configs");
    let found = coll
        .find_one(doc! { "appId": app_id, "board": board })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match found {
        Some(doc) => Ok(BoardConfig {
            board: board.to_string(),
            order: doc.get_str("order").unwrap_or("desc").to_string(),
            mode: doc.get_str("mode").unwrap_or("best").to_string(),
            writer: doc.get_str("writer").unwrap_or("client").to_string(),
            reset: doc.get_str("reset").unwrap_or("never").to_string(),
            retain_periods: doc.get_i32("retainPeriods").unwrap_or(4),
            min_score: doc.get_f64("minScore").ok(),
            max_score: doc.get_f64("maxScore").ok(),
            public_read: doc.get_bool("publicRead").unwrap_or(false),
        }),
        None if state.cfg.require_board_config => {
            Err(ApiError::not_found("Board configuration required and not found"))
        }
        None => Ok(BoardConfig::default_for(board)),
    }
}

/// Computes UTC period key and optional expiration timestamp without external date crates.
fn resolve_period_and_expiry(reset: &str, retain_periods: i32, requested: Option<&str>) -> (String, Option<BsonDateTime>) {
    if let Some(p) = requested.filter(|s| !s.is_empty() && *s != "current") {
        return (p.to_string(), None);
    }

    let secs = now_unix_secs();
    let days_since_epoch = (secs / 86_400) as i64;
    let (year, month, day, weekday_sun0) = civil_from_days(days_since_epoch);
    let retain = retain_periods.max(1) as u64;

    match reset {
        "daily" => {
            let period = format!("{year:04}-{month:02}-{day:02}");
            let exp = bson_after(Duration::from_secs(86_400 * (retain + 1)));
            (period, Some(exp))
        }
        "weekly" => {
            // ISO-ish week number anchored to Monday
            let mon_offset = if weekday_sun0 == 0 { 6 } else { weekday_sun0 - 1 };
            let doy = day_of_year(year, month, day);
            let week = ((doy + 6 - mon_offset) / 7).max(1);
            let period = format!("{year:04}-W{week:02}");
            let exp = bson_after(Duration::from_secs(7 * 86_400 * (retain + 1)));
            (period, Some(exp))
        }
        "monthly" => {
            let period = format!("{year:04}-{month:02}");
            let exp = bson_after(Duration::from_secs(31 * 86_400 * (retain + 1)));
            (period, Some(exp))
        }
        _ => ("all".to_string(), None),
    }
}

/// Howard Hinnant's civil-from-days algorithm (UTC). Returns (year, month 1..12, day 1..31, weekday 0=Sun..6=Sat).
fn civil_from_days(z: i64) -> (i64, u32, u32, u32) {
    let weekday = ((z + 4).rem_euclid(7)) as u32;
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32, weekday)
}

fn day_of_year(year: i64, month: u32, day: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let cum = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    cum[(month.saturating_sub(1) as usize).min(11)] + day + if leap && month > 2 { 1 } else { 0 }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertBoardConfigReq {
    order: Option<String>,
    mode: Option<String>,
    writer: Option<String>,
    reset: Option<String>,
    retain_periods: Option<i32>,
    min_score: Option<f64>,
    max_score: Option<f64>,
    public_read: Option<bool>,
}

async fn put_board_config(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Json(req): Json<UpsertBoardConfigReq>,
) -> Result<Json<Value>, ApiError> {
    if !player.is_privileged() {
        return Err(ApiError::forbidden("Admin or service role required to configure boards"));
    }
    let order = req.order.unwrap_or_else(|| "desc".into());
    let mode = req.mode.unwrap_or_else(|| "best".into());
    let writer = req.writer.unwrap_or_else(|| "client".into());
    let reset = req.reset.unwrap_or_else(|| "never".into());
    if !matches!(order.as_str(), "desc" | "asc")
        || !matches!(mode.as_str(), "best" | "sum" | "latest")
        || !matches!(writer.as_str(), "client" | "server")
        || !matches!(reset.as_str(), "never" | "daily" | "weekly" | "monthly")
    {
        return Err(ApiError::bad_request("Invalid board config enum value"));
    }

    let retain = req.retain_periods.unwrap_or(4).clamp(1, 52);
    let public_read = req.public_read.unwrap_or(false);
    let now = bson_now();

    let mut set_doc = doc! {
        "order": &order,
        "mode": &mode,
        "writer": &writer,
        "reset": &reset,
        "retainPeriods": retain,
        "publicRead": public_read,
        "updatedAt": now,
    };
    if let Some(min) = req.min_score {
        set_doc.insert("minScore", min);
    }
    if let Some(max) = req.max_score {
        set_doc.insert("maxScore", max);
    }

    let coll: Collection<Document> = state.db.collection("board_configs");
    coll.update_one(
        doc! { "appId": &player.app_id, "board": &board },
        doc! { "$set": set_doc, "$setOnInsert": { "appId": &player.app_id, "board": &board } },
    )
    .with_options(UpdateOptions::builder().upsert(true).build())
    .await
    .map_err(|e| ApiError::internal(e.to_string()))?;

    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    Ok(Json(json!(cfg)))
}

async fn get_board_config(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    Ok(Json(json!(cfg)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubmitScoreReq {
    score: f64,
    meta: Option<Value>,
    user_id: Option<String>,
    username: Option<String>,
    display_name: Option<String>,
}

async fn post_board_score(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(board): Path<String>,
    Json(req): Json<SubmitScoreReq>,
) -> Result<Json<Value>, ApiError> {
    if !req.score.is_finite() {
        return Err(ApiError::bad_request("Score must be a finite number"));
    }
    if let Some(ref m) = req.meta {
        if serde_json::to_vec(m).map(|v| v.len()).unwrap_or(0) > MAX_BOARD_META_BYTES {
            return Err(ApiError::bad_request("Score meta exceeds 512 bytes"));
        }
    }

    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    if let Some(min) = cfg.min_score {
        if req.score < min {
            return Err(ApiError::bad_request(format!("Score below minScore ({min})")));
        }
    }
    if let Some(max) = cfg.max_score {
        if req.score > max {
            return Err(ApiError::bad_request(format!("Score above maxScore ({max})")));
        }
    }

    let (target_uid, target_username, target_display) = if cfg.writer == "server" {
        if !player.is_privileged() {
            return Err(ApiError::forbidden("This leaderboard requires server/admin writes"));
        }
        let uid = req
            .user_id
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| ApiError::bad_request("userId required for server-written board"))?;
        let uname = req.username.unwrap_or_else(|| format!("player-{}", &uid[..4.min(uid.len())]));
        let dname = req.display_name.unwrap_or_else(|| uname.clone());
        (uid, uname, dname)
    } else {
        // Strictly ignore client-supplied userId
        (player.uid.clone(), profile.username.clone(), profile.display_name.clone())
    };

    let (period, expires_at) = resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, None);
    let scores: Collection<Document> = state.db.collection("scores");
    let filter = doc! {
        "appId": &player.app_id,
        "board": &board,
        "period": &period,
        "userId": &target_uid,
    };

    let prev_score = scores
        .find_one(filter.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .and_then(|d| d.get_f64("score").ok());

    let now = bson_now();
    let mut set_doc = doc! {
        "username": &target_username,
        "displayName": &target_display,
        "updatedAt": now,
    };
    if let Some(m) = req.meta {
        set_doc.insert("meta", bson::to_bson(&m).unwrap_or(Bson::Null));
    }
    if let Some(exp) = expires_at {
        set_doc.insert("expiresAt", exp);
    }

    let mut update = doc! {
        "$set": set_doc,
        "$setOnInsert": {
            "appId": &player.app_id,
            "board": &board,
            "period": &period,
            "userId": &target_uid,
        }
    };

    match cfg.mode.as_str() {
        "sum" => {
            update.insert("$inc", doc! { "score": req.score });
        }
        "latest" => {
            update.get_document_mut("$set").unwrap().insert("score", req.score);
        }
        _ => {
            if cfg.order == "asc" {
                update.insert("$min", doc! { "score": req.score });
            } else {
                update.insert("$max", doc! { "score": req.score });
            }
        }
    }

    let updated = scores
        .find_one_and_update(filter, update)
        .with_options(
            FindOneAndUpdateOptions::builder()
                .upsert(true)
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::internal("Failed to upsert score"))?;

    let new_score = updated.get_f64("score").unwrap_or(req.score);
    let updated_at = updated.get_datetime("updatedAt").copied().unwrap_or(now);
    let rank = compute_rank(&scores, &player.app_id, &board, &period, &cfg.order, new_score, updated_at).await?;

    let improved = match prev_score {
        None => true,
        Some(old) if cfg.order == "asc" => new_score < old,
        Some(old) => new_score > old,
    };

    Ok(Json(json!({
        "entry": sanitize_doc_for_wire(&updated),
        "rank": rank,
        "improved": improved,
    })))
}

async fn compute_rank(
    scores: &Collection<Document>,
    app_id: &str,
    board: &str,
    period: &str,
    order: &str,
    my_score: f64,
    my_updated_at: BsonDateTime,
) -> Result<u64, ApiError> {
    let cmp_op = if order == "asc" { "$lt" } else { "$gt" };
    let ahead = scores
        .count_documents(doc! {
            "appId": app_id,
            "board": board,
            "period": period,
            "$or": [
                { "score": { cmp_op: my_score } },
                { "score": my_score, "updatedAt": { "$lt": my_updated_at } }
            ]
        })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(ahead + 1)
}

#[derive(Deserialize)]
struct BoardQuery {
    period: Option<String>,
    limit: Option<i64>,
    offset: Option<u64>,
    radius: Option<i64>,
}

async fn get_board_top(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    fetch_board_top_internal(&state, &player.app_id, &board, q).await
}

async fn fetch_board_top_internal(
    state: &AppState,
    app_id: &str,
    board: &str,
    q: BoardQuery,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(state, app_id, board).await?;
    let (period, _) = resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    let offset = q.offset.unwrap_or(0);
    let sort_dir = if cfg.order == "asc" { 1 } else { -1 };

    let scores: Collection<Document> = state.db.collection("scores");
    let mut cursor = scores
        .find(doc! { "appId": app_id, "board": board, "period": &period })
        .sort(doc! { "score": sort_dir, "updatedAt": 1 })
        .skip(offset)
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut entries = Vec::new();
    let mut idx = offset;
    while let Some(Ok(doc)) = cursor.next().await {
        idx += 1;
        let mut item = sanitize_doc_for_wire(&doc);
        item["rank"] = json!(idx);
        entries.push(item);
    }

    Ok(Json(json!({
        "board": board,
        "period": period,
        "entries": entries,
    })))
}

async fn get_board_me(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    let (period, _) = resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let scores: Collection<Document> = state.db.collection("scores");

    let total = scores
        .count_documents(doc! { "appId": &player.app_id, "board": &board, "period": &period })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let entry_doc = scores
        .find_one(doc! {
            "appId": &player.app_id,
            "board": &board,
            "period": &period,
            "userId": &player.uid,
        })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match entry_doc {
        Some(doc) => {
            let my_score = doc.get_f64("score").unwrap_or(0.0);
            let my_updated = doc.get_datetime("updatedAt").copied().unwrap_or_else(|_| bson_now());
            let rank = compute_rank(&scores, &player.app_id, &board, &period, &cfg.order, my_score, my_updated).await?;
            Ok(Json(json!({
                "entry": sanitize_doc_for_wire(&doc),
                "rank": rank,
                "totalEntries": total,
            })))
        }
        None => Ok(Json(json!({
            "entry": Value::Null,
            "rank": Value::Null,
            "totalEntries": total,
        }))),
    }
}

async fn get_board_around(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(board): Path<String>,
    Query(q): Query<BoardQuery>,
) -> Result<Json<Value>, ApiError> {
    let cfg = load_board_config(&state, &player.app_id, &board).await?;
    let (period, _) = resolve_period_and_expiry(&cfg.reset, cfg.retain_periods, q.period.as_deref());
    let radius = q.radius.unwrap_or(5).clamp(1, 25) as u64;
    let sort_dir = if cfg.order == "asc" { 1 } else { -1 };
    let scores: Collection<Document> = state.db.collection("scores");

    let Some(me_doc) = scores
        .find_one(doc! {
            "appId": &player.app_id,
            "board": &board,
            "period": &period,
            "userId": &player.uid,
        })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    else {
        return Ok(Json(json!({ "entries": [] })));
    };

    let my_score = me_doc.get_f64("score").unwrap_or(0.0);
    let my_updated = me_doc.get_datetime("updatedAt").copied().unwrap_or_else(|_| bson_now());
    let my_rank = compute_rank(&scores, &player.app_id, &board, &period, &cfg.order, my_score, my_updated).await?;

    let start_offset = my_rank.saturating_sub(1 + radius);
    let window_len = (radius * 2 + 1) as i64;

    let mut cursor = scores
        .find(doc! { "appId": &player.app_id, "board": &board, "period": &period })
        .sort(doc! { "score": sort_dir, "updatedAt": 1 })
        .skip(start_offset)
        .limit(window_len)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut entries = Vec::new();
    let mut r = start_offset;
    while let Some(Ok(doc)) = cursor.next().await {
        r += 1;
        let mut item = sanitize_doc_for_wire(&doc);
        item["rank"] = json!(r);
        entries.push(item);
    }

    Ok(Json(json!({ "board": board, "period": period, "entries": entries })))
}

#[derive(Deserialize)]
struct PublicBoardQuery {
    app: String,
    period: Option<String>,
    limit: Option<i64>,
    offset: Option<u64>,
}

async fn get_public_board_top(
    State(state): State<AppState>,
    Path(board): Path<String>,
    Query(q): Query<PublicBoardQuery>,
) -> Result<Json<Value>, ApiError> {
    if !q.app.starts_with("pk_") {
        return Err(ApiError::bad_request("Valid ?app=pk_... required"));
    }
    // Resolve appId via m-stash apps lookup or existing board_configs with publicRead
    let configs: Collection<Document> = state.db.collection("board_configs");
    let cfg_doc = configs
        .find_one(doc! { "board": &board, "publicRead": true })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::forbidden("Public read not enabled for this board"))?;

    let app_id = cfg_doc
        .get_str("appId")
        .map_err(|_| ApiError::internal("Malformed board config"))?;

    fetch_board_top_internal(
        &state,
        app_id,
        &board,
        BoardQuery {
            period: q.period,
            limit: q.limit,
            offset: q.offset,
            radius: None,
        },
    )
    .await
}

// ============================================================================
// 9. Rooms, Matchmaking, & Optimistic CAS State (`rooms`)
// ============================================================================

fn generate_room_code() -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut rng = rand::thread_rng();
    (0..5)
        .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
        .collect()
}

fn member_bson(player: &VerifiedPlayer, profile: &PlayerProfile, now: BsonDateTime) -> Document {
    doc! {
        "userId": &player.uid,
        "username": &profile.username,
        "displayName": &profile.display_name,
        "joinedAt": now,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateRoomReq {
    mode: Option<String>,
    visibility: Option<String>,
    max_players: Option<i32>,
    write_policy: Option<String>,
    state: Option<Value>,
}

async fn post_create_room(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<CreateRoomReq>,
) -> Result<Json<Value>, ApiError> {
    let mode = req.mode.unwrap_or_else(|| "default".into());
    let visibility = req.visibility.unwrap_or_else(|| "public".into());
    let write_policy = req.write_policy.unwrap_or_else(|| "any".into());
    let max_players = req.max_players.unwrap_or(8).clamp(2, MAX_ROOM_PLAYERS);

    if !matches!(visibility.as_str(), "public" | "private") {
        return Err(ApiError::bad_request("visibility must be 'public' or 'private'"));
    }
    if !matches!(write_policy.as_str(), "any" | "host") {
        return Err(ApiError::bad_request("writePolicy must be 'any' or 'host'"));
    }

    let init_state = req.state.unwrap_or_else(|| json!({}));
    if serde_json::to_vec(&init_state).map(|v| v.len()).unwrap_or(0) > MAX_ROOM_STATE_BYTES {
        return Err(ApiError::bad_request("Room state exceeds 32 KB limit"));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    for _ in 0..5 {
        let code = generate_room_code();
        let room_doc = doc! {
            "appId": &player.app_id,
            "code": &code,
            "mode": &mode,
            "visibility": &visibility,
            "status": "open",
            "hostId": &player.uid,
            "maxPlayers": max_players,
            "memberCount": 1_i32,
            "members": [member_bson(&player, &profile, now)],
            "writePolicy": &write_policy,
            "state": bson::to_bson(&init_state).unwrap_or(Bson::Document(doc! {})),
            "stateVersion": 1_i64,
            "createdAt": now,
            "updatedAt": now,
            "expiresAt": exp,
        };

        match rooms.insert_one(room_doc.clone()).await {
            Ok(_) => return Ok(Json(sanitize_doc_for_wire(&room_doc))),
            Err(e) if e.to_string().contains("E11000") => continue,
            Err(e) => return Err(ApiError::internal(e.to_string())),
        }
    }

    Err(ApiError::internal("Failed to allocate unique room code"))
}

#[derive(Deserialize)]
struct ListRoomsQuery {
    mode: Option<String>,
    limit: Option<i64>,
}

async fn get_rooms(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Query(q): Query<ListRoomsQuery>,
) -> Result<Json<Value>, ApiError> {
    let rooms: Collection<Document> = state.db.collection("rooms");
    let limit = q.limit.unwrap_or(20).clamp(1, 50);
    let mut filter = doc! {
        "appId": &player.app_id,
        "visibility": "public",
        "status": "open",
    };
    if let Some(m) = q.mode.filter(|s| !s.is_empty()) {
        filter.insert("mode", m);
    }

    let mut cursor = rooms
        .find(filter)
        .sort(doc! { "createdAt": -1 })
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut items = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        let mut wire = sanitize_doc_for_wire(&doc);
        // Strip full state in lobby listing for bandwidth hygiene
        if let Some(obj) = wire.as_object_mut() {
            obj.remove("state");
        }
        items.push(wire);
    }
    Ok(Json(json!({ "rooms": items })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QuickMatchReq {
    mode: Option<String>,
    max_players: Option<i32>,
    initial_state: Option<Value>,
}

async fn post_quick_match(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<QuickMatchReq>,
) -> Result<Json<Value>, ApiError> {
    let mode = req.mode.unwrap_or_else(|| "default".into());
    let max_players = req.max_players.unwrap_or(2).clamp(2, MAX_ROOM_PLAYERS);
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    // 1. Try joining the oldest matching open public room atomically
    let filter = doc! {
        "appId": &player.app_id,
        "visibility": "public",
        "status": "open",
        "mode": &mode,
        "maxPlayers": max_players,
        "members.userId": { "$ne": &player.uid },
        "$expr": { "$lt": ["$memberCount", "$maxPlayers"] }
    };
    let update = doc! {
        "$push": { "members": member_bson(&player, &profile, now) },
        "$inc": { "memberCount": 1_i32 },
        "$set": { "updatedAt": now, "expiresAt": exp }
    };
    let opts = FindOneAndUpdateOptions::builder()
        .sort(doc! { "createdAt": 1 })
        .return_document(ReturnDocument::After)
        .build();

    if let Some(joined) = rooms
        .find_one_and_update(filter, update)
        .with_options(opts)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        return Ok(Json(json!({ "matched": true, "room": sanitize_doc_for_wire(&joined) })));
    }

    // 2. Otherwise create a fresh open public room
    let created = post_create_room(
        State(state),
        AuthedUser { player, profile },
        Json(CreateRoomReq {
            mode: Some(mode),
            visibility: Some("public".into()),
            max_players: Some(max_players),
            write_policy: Some("any".into()),
            state: req.initial_state,
        }),
    )
    .await?;

    Ok(Json(json!({ "matched": false, "room": created.0 })))
}

async fn get_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let rooms: Collection<Document> = state.db.collection("rooms");
    let doc = rooms
        .find_one(doc! { "appId": &player.app_id, "code": &code })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found("Room not found"))?;

    let is_member = extract_member_uids(&doc).contains(&player.uid);
    let is_public = doc.get_str("visibility").unwrap_or("private") == "public";
    if !is_member && !is_public {
        return Err(ApiError::forbidden("Private room"));
    }

    let mut wire = sanitize_doc_for_wire(&doc);
    if !is_member {
        if let Some(obj) = wire.as_object_mut() {
            obj.remove("state");
        }
    }
    Ok(Json(wire))
}

async fn post_join_room(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let filter = doc! {
        "appId": &player.app_id,
        "code": &code,
        "status": { "$ne": "closed" },
        "members.userId": { "$ne": &player.uid },
        "$expr": { "$lt": ["$memberCount", "$maxPlayers"] }
    };
    let update = doc! {
        "$push": { "members": member_bson(&player, &profile, now) },
        "$inc": { "memberCount": 1_i32 },
        "$set": { "updatedAt": now, "expiresAt": exp }
    };

    let updated = rooms
        .find_one_and_update(filter, update)
        .with_options(FindOneAndUpdateOptions::builder().return_document(ReturnDocument::After).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match updated {
        Some(doc) => Ok(Json(sanitize_doc_for_wire(&doc))),
        None => {
            // Idempotent return if already inside room
            if let Some(existing) = rooms
                .find_one(doc! {
                    "appId": &player.app_id,
                    "code": &code,
                    "status": { "$ne": "closed" },
                    "members.userId": &player.uid
                })
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?
            {
                return Ok(Json(sanitize_doc_for_wire(&existing)));
            }
            Err(ApiError::conflict("room_full_or_closed", "Cannot join room", json!({})))
        }
    }
}

/// Atomic pipeline removal: removes target user, recalculates memberCount, promotes new host if needed,
/// and closes the room if empty — eliminating concurrent leave/kick races.
async fn remove_member_atomic(
    state: &AppState,
    app_id: &str,
    code: &str,
    target_uid: &str,
    require_host_uid: Option<&str>,
) -> Result<Document, ApiError> {
    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let active_exp = bson_after(state.cfg.room_ttl);
    let closed_exp = bson_after(Duration::from_secs(60));

    let mut filter = doc! {
        "appId": app_id,
        "code": code,
        "members.userId": target_uid,
    };
    if let Some(host_uid) = require_host_uid {
        filter.insert("hostId", host_uid);
    }

    let pipeline = vec![
        doc! {
            "$set": {
                "members": {
                    "$filter": {
                        "input": "$members",
                        "as": "m",
                        "cond": { "$ne": ["$$m.userId", target_uid] }
                    }
                },
                "updatedAt": now,
            }
        },
        doc! {
            "$set": {
                "memberCount": { "$size": "$members" },
                "hostId": {
                    "$cond": [
                        { "$eq": ["$hostId", target_uid] },
                        { "$ifNull": [{ "$arrayElemAt": ["$members.userId", 0] }, ""] },
                        "$hostId"
                    ]
                },
                "status": {
                    "$cond": [
                        { "$eq": [{ "$size": "$members" }, 0] },
                        "closed",
                        "$status"
                    ]
                },
                "expiresAt": {
                    "$cond": [
                        { "$eq": [{ "$size": "$members" }, 0] },
                        closed_exp,
                        active_exp
                    ]
                }
            }
        },
    ];

    rooms
        .find_one_and_update(filter, pipeline)
        .with_options(FindOneAndUpdateOptions::builder().return_document(ReturnDocument::After).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::forbidden("Not a member, room missing, or host permission required"))
}

async fn post_leave_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let updated = remove_member_atomic(&state, &player.app_id, &code, &player.uid, None).await?;
    Ok(Json(sanitize_doc_for_wire(&updated)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KickReq {
    user_id: String,
}

async fn post_kick_room(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<KickReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    if req.user_id == player.uid {
        return Err(ApiError::bad_request("Use /leave to leave the room yourself"));
    }
    let updated = remove_member_atomic(&state, &player.app_id, &code, &req.user_id, Some(&player.uid)).await?;
    Ok(Json(sanitize_doc_for_wire(&updated)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpdateRoomStateReq {
    state: Value,
    if_version: i64,
}

async fn apply_room_state_cas(
    state: &AppState,
    player: &VerifiedPlayer,
    code: &str,
    new_state: Value,
    if_version: i64,
) -> Result<Document, ApiError> {
    let serialized_len = serde_json::to_vec(&new_state).map(|v| v.len()).unwrap_or(0);
    if serialized_len > MAX_ROOM_STATE_BYTES {
        return Err(ApiError::bad_request("Room state exceeds 32 KB limit"));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = bson_after(state.cfg.room_ttl);

    let filter = doc! {
        "appId": &player.app_id,
        "code": code,
        "status": { "$ne": "closed" },
        "members.userId": &player.uid,
        "stateVersion": if_version,
        "$or": [
            { "writePolicy": { "$ne": "host" } },
            { "hostId": &player.uid }
        ]
    };

    let update = doc! {
        "$set": {
            "state": bson::to_bson(&new_state).unwrap_or(Bson::Document(doc! {})),
            "lastUpdatedBy": &player.uid,
            "updatedAt": now,
            "expiresAt": exp,
        },
        "$inc": { "stateVersion": 1_i64 }
    };

    let updated = rooms
        .find_one_and_update(filter, update)
        .with_options(FindOneAndUpdateOptions::builder().return_document(ReturnDocument::After).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    match updated {
        Some(doc) => Ok(doc),
        None => {
            let current = rooms
                .find_one(doc! { "appId": &player.app_id, "code": code, "members.userId": &player.uid })
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?;

            match current {
                Some(cur) => {
                    if cur.get_str("writePolicy").unwrap_or("any") == "host"
                        && cur.get_str("hostId").unwrap_or("") != player.uid
                    {
                        return Err(ApiError::forbidden("Only the room host can update state"));
                    }
                    Err(ApiError::conflict(
                        "version_conflict",
                        "Room state changed concurrently",
                        json!({
                            "stateVersion": cur.get_i64("stateVersion").unwrap_or(0),
                            "state": bson::from_bson::<Value>(cur.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null),
                        }),
                    ))
                }
                None => Err(ApiError::forbidden("Not a member of this room")),
            }
        }
    }
}

async fn put_room_state(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<UpdateRoomStateReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    let doc = apply_room_state_cas(&state, &player, &code, req.state, req.if_version).await?;
    Ok(Json(json!({
        "state": bson::from_bson::<Value>(doc.get("state").cloned().unwrap_or(Bson::Null)).unwrap_or(Value::Null),
        "stateVersion": doc.get_i64("stateVersion").unwrap_or(0),
    })))
}

#[derive(Deserialize)]
struct UpdateRoomStatusReq {
    status: String,
}

async fn post_room_status(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(code): Path<String>,
    Json(req): Json<UpdateRoomStatusReq>,
) -> Result<Json<Value>, ApiError> {
    let code = code.to_uppercase();
    if !matches!(req.status.as_str(), "open" | "playing" | "closed") {
        return Err(ApiError::bad_request("status must be 'open', 'playing', or 'closed'"));
    }

    let rooms: Collection<Document> = state.db.collection("rooms");
    let now = bson_now();
    let exp = if req.status == "closed" {
        bson_after(Duration::from_secs(60))
    } else {
        bson_after(state.cfg.room_ttl)
    };

    let updated = rooms
        .find_one_and_update(
            doc! { "appId": &player.app_id, "code": &code, "hostId": &player.uid },
            doc! { "$set": { "status": &req.status, "updatedAt": now, "expiresAt": exp } },
        )
        .with_options(FindOneAndUpdateOptions::builder().return_document(ReturnDocument::After).build())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::forbidden("Host permission required or room not found"))?;

    Ok(Json(sanitize_doc_for_wire(&updated)))
}

// ============================================================================
// 10. Chat (`chat`)
// ============================================================================

fn normalize_chat_channel(raw: &str, caller_uid: &str) -> Result<String, ApiError> {
    if raw == "global" || raw.starts_with("lobby:") || raw.starts_with("room:") {
        return Ok(raw.to_string());
    }
    if let Some(rest) = raw.strip_prefix("dm:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() == 2 && (parts[0] == caller_uid || parts[1] == caller_uid) {
            return Ok(canonical_dm_channel(parts[0], parts[1]));
        }
    }
    Err(ApiError::bad_request("Unsupported or unauthorized chat channel"))
}

#[derive(Deserialize)]
struct ChatHistoryQuery {
    limit: Option<i64>,
    before: Option<String>,
}

async fn get_chat_messages(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Path(channel): Path<String>,
    Query(q): Query<ChatHistoryQuery>,
) -> Result<Json<Value>, ApiError> {
    let channel = normalize_chat_channel(&channel, &player.uid)?;
    if !authorize_channel(&state.db, &player, &channel).await? {
        return Err(ApiError::forbidden("Not authorized for this chat channel"));
    }

    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    let mut filter = doc! { "appId": &player.app_id, "channel": &channel };
    if let Some(before_hex) = q.before.filter(|s| !s.is_empty()) {
        let oid = ObjectId::parse_str(&before_hex)
            .map_err(|_| ApiError::bad_request("Invalid 'before' ObjectId cursor"))?;
        filter.insert("_id", doc! { "$lt": oid });
    }

    let msgs: Collection<Document> = state.db.collection("messages");
    let mut cursor = msgs
        .find(filter)
        .sort(doc! { "_id": -1 })
        .limit(limit)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&doc));
    }
    out.reverse();
    Ok(Json(json!({ "channel": channel, "messages": out })))
}

#[derive(Deserialize)]
struct SendChatReq {
    text: String,
}

async fn insert_chat_message(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    raw_channel: &str,
    raw_text: &str,
) -> Result<Value, ApiError> {
    let channel = normalize_chat_channel(raw_channel, &player.uid)?;
    if !authorize_channel(&state.db, player, &channel).await? {
        return Err(ApiError::forbidden("Not authorized to post in this channel"));
    }

    let text = raw_text.trim();
    if text.is_empty() || text.chars().count() > MAX_CHAT_CHARS {
        return Err(ApiError::bad_request("Chat message must be 1..500 characters"));
    }

    let rl_key = format!("chat:{}:{}", player.app_id, player.uid);
    if !state.limiter.allow(&rl_key, 10.0, 1.0) {
        state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
        return Err(ApiError::too_many("Chat rate limit exceeded (10 msgs / 10s)"));
    }

    let ttl = if channel.starts_with("room:") {
        state.cfg.chat_room_ttl
    } else {
        state.cfg.chat_global_ttl
    };
    let now = bson_now();
    let msg_doc = doc! {
        "appId": &player.app_id,
        "channel": &channel,
        "senderId": &player.uid,
        "senderName": &profile.username,
        "kind": "chat",
        "text": text,
        "createdAt": now,
        "expiresAt": bson_after(ttl),
    };

    let msgs: Collection<Document> = state.db.collection("messages");
    let inserted = msgs
        .insert_one(msg_doc.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut wire = sanitize_doc_for_wire(&msg_doc);
    if let Some(oid) = inserted.inserted_id.as_object_id() {
        wire["_id"] = Value::String(oid.to_hex());
    }
    Ok(wire)
}

async fn post_chat_message(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Path(channel): Path<String>,
    Json(req): Json<SendChatReq>,
) -> Result<Json<Value>, ApiError> {
    let msg = insert_chat_message(&state, &player, &profile, &channel, &req.text).await?;
    Ok(Json(json!({ "message": msg })))
}

// ============================================================================
// 11. Presence & SSE Live Stream (`presence` & `live`)
// ============================================================================

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PutPresenceReq {
    status: String,
    room_code: Option<String>,
    meta: Option<Value>,
}

async fn upsert_presence(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    status: &str,
    room_code: Option<&str>,
    meta: Option<Value>,
) -> Result<Value, ApiError> {
    if !matches!(status, "online" | "away" | "in_game") {
        return Err(ApiError::bad_request("status must be 'online', 'away', or 'in_game'"));
    }
    if let Some(ref m) = meta {
        if serde_json::to_vec(m).map(|v| v.len()).unwrap_or(0) > MAX_PRESENCE_META_BYTES {
            return Err(ApiError::bad_request("Presence meta exceeds 256 bytes"));
        }
    }

    let now = bson_now();
    let exp = bson_after(Duration::from_secs(45));
    let mut set_doc = doc! {
        "username": &profile.username,
        "status": status,
        "instanceId": &state.cfg.instance_id,
        "updatedAt": now,
        "expiresAt": exp,
    };
    if let Some(rc) = room_code.filter(|s| !s.is_empty()) {
        set_doc.insert("roomCode", rc.to_uppercase());
    }
    if let Some(m) = meta {
        set_doc.insert("meta", bson::to_bson(&m).unwrap_or(Bson::Null));
    }

    let coll: Collection<Document> = state.db.collection("presence");
    let doc = coll
        .find_one_and_update(
            doc! { "appId": &player.app_id, "userId": &player.uid },
            doc! {
                "$set": set_doc,
                "$setOnInsert": { "appId": &player.app_id, "userId": &player.uid }
            },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .upsert(true)
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::internal("Presence upsert failed"))?;

    Ok(sanitize_doc_for_wire(&doc))
}

async fn put_presence(
    State(state): State<AppState>,
    AuthedUser { player, profile }: AuthedUser,
    Json(req): Json<PutPresenceReq>,
) -> Result<Json<Value>, ApiError> {
    let doc = upsert_presence(&state, &player, &profile, &req.status, req.room_code.as_deref(), req.meta).await?;
    Ok(Json(doc))
}

#[derive(Deserialize)]
struct PresenceBatchQuery {
    users: Option<String>,
}

async fn get_presence_batch(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Query(q): Query<PresenceBatchQuery>,
) -> Result<Json<Value>, ApiError> {
    let uids: Vec<String> = q
        .users
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .take(100)
        .collect();

    if uids.is_empty() {
        return Ok(Json(json!({ "presence": [] })));
    }

    let coll: Collection<Document> = state.db.collection("presence");
    let mut cursor = coll
        .find(doc! { "appId": &player.app_id, "userId": { "$in": uids } })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut out = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        out.push(sanitize_doc_for_wire(&doc));
    }
    Ok(Json(json!({ "presence": out })))
}

#[derive(Deserialize)]
struct LiveTicketReq {
    channels: Option<Vec<String>>,
}

async fn post_live_ticket(
    State(state): State<AppState>,
    AuthedUser { player, .. }: AuthedUser,
    Json(req): Json<LiveTicketReq>,
) -> Result<Json<Value>, ApiError> {
    let requested = req.channels.unwrap_or_default();
    if requested.len() > MAX_SUBS_PER_CONN {
        return Err(ApiError::bad_request("Too many channels requested"));
    }

    let mut allowed_channels = vec![format!("user:{}", player.uid)];
    for ch in requested {
        if authorize_channel(&state.db, &player, &ch).await? && !allowed_channels.contains(&ch) {
            allowed_channels.push(ch);
        }
    }

    let rand_bytes: [u8; 16] = rand::thread_rng().gen();
    let ticket_id = format!("sse_{}", hex::encode(rand_bytes));
    state
        .sse_tickets
        .insert(
            ticket_id.clone(),
            SseTicket {
                player,
                channels: allowed_channels.clone(),
            },
        )
        .await;

    Ok(Json(json!({
        "ticket": ticket_id,
        "expiresIn": 30,
        "channels": allowed_channels,
    })))
}

#[derive(Deserialize)]
struct LiveQuery {
    app: Option<String>,
    ticket: Option<String>,
}

async fn get_live_sse(
    State(state): State<AppState>,
    Query(q): Query<LiveQuery>,
) -> Result<Sse<impl futures_util::Stream<Item = Result<SseEvent, std::convert::Infallible>>>, ApiError> {
    let _app = q
        .app
        .filter(|a| a.starts_with("pk_"))
        .ok_or_else(|| ApiError::bad_request("Missing ?app=pk_..."))?;
    let ticket_key = q
        .ticket
        .filter(|t| t.starts_with("sse_"))
        .ok_or_else(|| ApiError::unauthorized("Missing ?ticket=sse_..."))?;

    // Single-use ticket redemption
    let ticket = state
        .sse_tickets
        .remove(&ticket_key)
        .await
        .ok_or_else(|| ApiError::unauthorized("Invalid or expired SSE ticket"))?;

    let conn_id: ConnId = rand::random();
    if !state.hub.register_conn(&ticket.player.app_id, &ticket.player.uid, conn_id) {
        return Err(ApiError::too_many("Max concurrent live connections exceeded"));
    }

    let (tx, mut rx) = mpsc::channel::<String>(256);
    let mut subs = HashSet::new();
    for ch in &ticket.channels {
        state.hub.subscribe(&ticket.player.app_id, ch, conn_id, tx.clone());
        subs.insert(ch.clone());
    }

    state.metrics.active_sse.fetch_add(1, Ordering::Relaxed);
    let cleanup_state = state.clone();
    let player = ticket.player.clone();

    let stream = async_stream::stream! {
        let ready = json!({ "op": "ack", "ok": true, "channels": ticket.channels }).to_string();
        yield Ok(SseEvent::default().event("ready").data(ready));

        while let Some(msg) = rx.recv().await {
            let parsed: Value = serde_json::from_str(&msg).unwrap_or(Value::Null);
            let ev_name = parsed["event"].as_str().unwrap_or("event");
            let mut ev = SseEvent::default().event(ev_name).data(msg);
            if let Some(eid) = parsed["eventId"].as_str() {
                ev = ev.id(eid);
            }
            yield Ok(ev);
        }

        cleanup_state.hub.unregister_conn(&player.app_id, &player.uid, conn_id, &subs);
        cleanup_state.metrics.active_sse.fetch_sub(1, Ordering::Relaxed);
    };

    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

// ============================================================================
// 12. WebSocket Wire Protocol (`ws`)
// ============================================================================

#[derive(Deserialize)]
struct WsQuery {
    app: Option<String>,
}

async fn get_ws(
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

    let Ok(auth_msg) = serde_json::from_str::<Value>(&raw_auth) else { return };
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

    let (player, profile) = match verify_token_with_mstash(&state, app_pk, token).await {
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

    if !state.hub.register_conn(&player.app_id, &player.uid, conn_id) {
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
    let (tx, mut rx) = mpsc::channel::<String>(256);
    let subs = Arc::new(Mutex::new(HashSet::<String>::new()));

    // Auto-subscribe user inbox for direct signaling and kicks
    let user_ch = format!("user:{}", player.uid);
    state.hub.subscribe(&player.app_id, &user_ch, conn_id, tx.clone());
    subs.lock().await.insert(user_ch);

    let _ = tx
        .send(
            json!({
                "op": "ack",
                "id": auth_id,
                "ok": true,
                "data": {
                    "uid": player.uid,
                    "username": profile.username,
                    "displayName": profile.display_name,
                }
            })
            .to_string(),
        )
        .await;

    let mut shutdown_rx = state.shutdown_tx.subscribe();
    let writer = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(Duration::from_secs(25));
        loop {
            tokio::select! {
                Some(frame) = rx.recv() => {
                    if ws_tx.send(Message::Text(frame.into())).await.is_err() {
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

    while let Some(Ok(frame)) = ws_rx.next().await {
        match frame {
            Message::Text(text) => {
                let Ok(msg) = serde_json::from_str::<Value>(&text) else {
                    send_ws_err(&tx, Value::Null, "bad_json", "Invalid JSON frame", None);
                    continue;
                };
                dispatch_ws_frame(&state, &player, &profile, conn_id, &tx, &subs, msg).await;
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
    writer.abort();
}

fn send_ws_err(tx: &mpsc::Sender<String>, id: Value, code: &str, error: &str, data: Option<Value>) {
    let mut payload = json!({
        "op": "err",
        "id": id,
        "code": code,
        "error": error,
    });
    if let Some(d) = data {
        payload["data"] = d;
    }
    let _ = tx.try_send(payload.to_string());
}

fn send_ws_ack(tx: &mpsc::Sender<String>, id: Value, data: Value) {
    let _ = tx.try_send(
        json!({
            "op": "ack",
            "id": id,
            "ok": true,
            "data": data,
        })
        .to_string(),
    );
}

async fn dispatch_ws_frame(
    state: &AppState,
    player: &VerifiedPlayer,
    profile: &PlayerProfile,
    conn_id: ConnId,
    tx: &mpsc::Sender<String>,
    subs: &Arc<Mutex<HashSet<String>>>,
    msg: Value,
) {
    let id = msg.get("id").cloned().unwrap_or(Value::Null);
    let op = msg["op"].as_str().unwrap_or("");

    match op {
        "ping" => {
            let _ = tx.try_send(json!({ "op": "pong" }).to_string());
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
                        state.hub.subscribe(&player.app_id, ch, conn_id, tx.clone());
                        guard.insert(ch.to_string());
                        subscribed.push(ch.to_string());
                    }
                    _ => {
                        send_ws_err(tx, id.clone(), "forbidden", &format!("Cannot subscribe to {ch}"), None);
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
                    if let Some(ch) = item.as_str() {
                        if !ch.starts_with("user:") {
                            state.hub.unsubscribe(&player.app_id, ch, conn_id);
                            guard.remove(ch);
                        }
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
        "room.broadcast" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let event_name = msg["event"].as_str().unwrap_or("cursor");
            let rl_key = format!("bcast:{}:{}", player.app_id, player.uid);
            if !state.limiter.allow(&rl_key, 20.0, 20.0) {
                state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
                send_ws_err(tx, id, "rate_limited", "Broadcast rate limit exceeded", None);
                return;
            }
            let room_ch = format!("room:{code}");
            if !subs.lock().await.contains(&room_ch) {
                send_ws_err(tx, id, "forbidden", "Must subscribe to room channel before broadcasting", None);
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
            match insert_chat_message(state, player, profile, channel, text).await {
                Ok(saved) => send_ws_ack(tx, id, json!({ "message": saved })),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        "rtc.signal" => {
            let code = msg["code"].as_str().unwrap_or("").to_uppercase();
            let to = msg["to"].as_str().unwrap_or("");
            let payload = msg.get("payload").cloned().unwrap_or(Value::Null);

            if serde_json::to_vec(&payload).map(|v| v.len()).unwrap_or(0) > MAX_SIGNAL_BYTES {
                send_ws_err(tx, id, "bad_request", "WebRTC signal payload exceeds 16 KB", None);
                return;
            }
            let rl_key = format!("rtc:{}:{}", player.app_id, player.uid);
            if !state.limiter.allow(&rl_key, 30.0, 3.0) {
                state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
                send_ws_err(tx, id, "rate_limited", "WebRTC signaling rate limit exceeded", None);
                return;
            }

            let rooms: Collection<Document> = state.db.collection("rooms");
            let peers_in_room = rooms
                .find_one(doc! {
                    "appId": &player.app_id,
                    "code": &code,
                    "status": { "$ne": "closed" },
                    "members.userId": { "$all": [&player.uid, to] }
                })
                .await
                .ok()
                .flatten()
                .is_some();

            if !peers_in_room {
                send_ws_err(tx, id, "forbidden", "Both peers must be active members of the room", None);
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
            match upsert_presence(state, player, profile, status, room_code, meta).await {
                Ok(p) => send_ws_ack(tx, id, p),
                Err(err) => send_ws_err(tx, id, err.code, &err.message, err.data),
            }
        }
        _ => send_ws_err(tx, id, "unknown_op", &format!("Unsupported op: {op}"), None),
    }
}

// ============================================================================
// 13. Operations & Embedded Client SDK (`/healthz`, `/readyz`, `/metrics`, `/mdash.js`)
// ============================================================================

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

const MDASH_JS: &str = r#"// @ts-self-types="./mdash.d.ts"
export function createDash({ url, app, stash }) {
  const base = url.replace(/\/+$/, "");
  let ws = null;
  let wsReady = null;
  let reqId = 0;
  const pending = new Map();
  const listeners = new Map();
  const activeSubs = new Set();

  function headers() {
    return {
      "Content-Type": "application/json",
      "X-M-Stash-App": app,
      ...(stash?.token ? { Authorization: `Bearer ${stash.token}` } : {}),
    };
  }

  async function request(method, path, body) {
    const res = await fetch(`${base}${path}`, {
      method,
      headers: headers(),
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      const err = new Error(data.error || `HTTP ${res.status}`);
      err.code = data.code;
      err.status = res.status;
      err.data = data.data;
      throw err;
    }
    return data;
  }

  function emit(key, payload) {
    const set = listeners.get(key);
    if (set) for (const fn of set) fn(payload);
  }

  function on(key, fn) {
    if (!listeners.has(key)) listeners.set(key, new Set());
    listeners.get(key).add(fn);
    return () => listeners.get(key)?.delete(fn);
  }

  function connect() {
    if (wsReady) return wsReady;
    wsReady = new Promise((resolve, reject) => {
      const wsUrl = base.replace(/^http/, "ws") + `/v1/ws?app=${encodeURIComponent(app)}`;
      ws = new WebSocket(wsUrl);
      ws.onopen = () => {
        const id = String(++reqId);
        pending.set(id, {
          resolve: (info) => {
            if (activeSubs.size > 0) {
              send({ op: "sub", channels: [...activeSubs] }).catch(() => {});
            }
            resolve(info);
          },
          reject,
        });
        ws.send(JSON.stringify({ id, op: "auth", app, token: stash.token }));
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.id && pending.has(msg.id)) {
          const p = pending.get(msg.id);
          pending.delete(msg.id);
          if (msg.op === "err") {
            const e = new Error(msg.error || msg.code);
            e.code = msg.code;
            e.data = msg.data;
            p.reject(e);
          } else {
            p.resolve(msg.data);
          }
          return;
        }
        if (msg.op === "event") {
          emit(`${msg.channel}:${msg.event}`, msg.data);
          emit(msg.event, msg.data);
        }
      };
      ws.onclose = () => {
        ws = null;
        wsReady = null;
        setTimeout(() => { if (activeSubs.size > 0) connect(); }, 1000);
      };
    });
    return wsReady;
  }

  async function send(frame) {
    await connect();
    const id = String(++reqId);
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ ...frame, id }));
    });
  }

  async function subscribe(channel) {
    activeSubs.add(channel);
    await send({ op: "sub", channels: [channel] });
  }

  function wrapRoom(roomData) {
    const code = roomData.code;
    const ch = `room:${code}`;
    subscribe(ch).catch(() => {});
    return {
      ...roomData,
      on(ev, fn) {
        if (ev === "state") return on(`${ch}:room.updated`, fn);
        if (ev === "chat") return on(`${ch}:chat.message`, fn);
        if (ev === "signal") return on("rtc.signal", fn);
        return on(`${ch}:${ev}`, fn);
      },
      async setState(state, { ifVersion } = {}) {
        const res = await request("PUT", `/v1/rooms/${code}/state`, { state, ifVersion });
        this.state = res.state;
        this.stateVersion = res.stateVersion;
        return res;
      },
      chat(text) {
        return request("POST", `/v1/chat/${encodeURIComponent(ch)}/messages`, { text });
      },
      signal(to, payload) {
        return send({ op: "rtc.signal", code, to, payload });
      },
      leave() {
        activeSubs.delete(ch);
        return request("POST", `/v1/rooms/${code}/leave`);
      },
    };
  }

  return {
    connect,
    subscribe,
    on,
    boards: {
      submit: (board, score, meta) => request("POST", `/v1/boards/${board}/scores`, { score, meta }),
      top: (board, { period = "current", limit = 20 } = {}) =>
        request("GET", `/v1/boards/${board}/top?period=${encodeURIComponent(period)}&limit=${limit}`),
      me: (board, { period = "current" } = {}) =>
        request("GET", `/v1/boards/${board}/me?period=${encodeURIComponent(period)}`),
      around: (board, { period = "current", radius = 5 } = {}) =>
        request("GET", `/v1/boards/${board}/around?period=${encodeURIComponent(period)}&radius=${radius}`),
    },
    rooms: {
      create: async (opts) => wrapRoom(await request("POST", "/v1/rooms", opts)),
      join: async (code) => wrapRoom(await request("POST", `/v1/rooms/${code}/join`)),
      quickMatch: async (opts) => {
        const res = await request("POST", "/v1/rooms/quick-match", opts);
        return wrapRoom(res.room);
      },
      list: (mode) => request("GET", `/v1/rooms${mode ? `?mode=${encodeURIComponent(mode)}` : ""}`),
    },
    chat: {
      history: (channel, limit = 50) =>
        request("GET", `/v1/chat/${encodeURIComponent(channel)}/messages?limit=${limit}`),
      send: (channel, text) =>
        request("POST", `/v1/chat/${encodeURIComponent(channel)}/messages`, { text }),
    },
    presence: {
      set: (status, roomCode, meta) => request("PUT", "/v1/presence", { status, roomCode, meta }),
      get: (users) => request("GET", `/v1/presence?users=${encodeURIComponent(users.join(","))}`),
    },
  };
}
"#;

const MDASH_DTS: &str = r#"export interface DashOptions {
  url: string;
  app: string;
  stash: { token: string | null };
}
export function createDash(opts: DashOptions): any;
"#;

async fn get_mdash_js() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/javascript; charset=utf-8"),
            (header::HeaderName::from_static("x-typescript-types"), "./mdash.d.ts"),
        ],
        MDASH_JS,
    )
}

async fn get_mdash_dts() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/typescript; charset=utf-8")], MDASH_DTS)
}

// ============================================================================
// 14. MongoDB Indexes & Entrypoint
// ============================================================================

async fn ensure_indexes(db: &Database) -> mongodb::error::Result<()> {
    // board_configs
    db.collection::<Document>("board_configs")
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;

    // scores
    let scores = db.collection::<Document>("scores");
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1, "period": 1, "userId": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1, "period": 1, "score": -1, "updatedAt": 1 })
                .build(),
        )
        .await?;
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "board": 1, "period": 1, "score": 1, "updatedAt": 1 })
                .build(),
        )
        .await?;
    scores
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(IndexOptions::builder().expire_after(Duration::from_secs(0)).build())
                .build(),
        )
        .await?;

    // rooms
    let rooms = db.collection::<Document>("rooms");
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "code": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "visibility": 1, "status": 1, "mode": 1, "memberCount": 1, "createdAt": 1 })
                .build(),
        )
        .await?;
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "members.userId": 1 })
                .build(),
        )
        .await?;
    rooms
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(IndexOptions::builder().expire_after(Duration::from_secs(0)).build())
                .build(),
        )
        .await?;

    // messages
    let messages = db.collection::<Document>("messages");
    messages
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "channel": 1, "_id": -1 })
                .build(),
        )
        .await?;
    messages
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(IndexOptions::builder().expire_after(Duration::from_secs(0)).build())
                .build(),
        )
        .await?;

    // presence
    let presence = db.collection::<Document>("presence");
    presence
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "userId": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await?;
    presence
        .create_index(
            IndexModel::builder()
                .keys(doc! { "appId": 1, "status": 1, "updatedAt": -1 })
                .build(),
        )
        .await?;
    presence
        .create_index(
            IndexModel::builder()
                .keys(doc! { "expiresAt": 1 })
                .options(IndexOptions::builder().expire_after(Duration::from_secs(0)).build())
                .build(),
        )
        .await?;

    // signals & ephemeral TTL buses
    for coll_name in ["signals", "ephemeral"] {
        db.collection::<Document>(coll_name)
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "expiresAt": 1 })
                    .options(IndexOptions::builder().expire_after(Duration::from_secs(0)).build())
                    .build(),
            )
            .await?;
    }

    Ok(())
}

fn build_cors(allowed_origins: &str) -> CorsLayer {
    let base = CorsLayer::new()
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE, Method::OPTIONS])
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

    ensure_indexes(&db)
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

    tokio::spawn(run_change_stream(state.clone()));

    let app = Router::new()
        // Operations & SDK
        .route("/healthz", get(get_healthz))
        .route("/readyz", get(get_readyz))
        .route("/metrics", get(get_metrics))
        .route("/mdash.js", get(get_mdash_js))
        .route("/mdash.d.ts", get(get_mdash_dts))
        // Leaderboards
        .route("/v1/boards/{board}/config", put(put_board_config).get(get_board_config))
        .route("/v1/boards/{board}/scores", post(post_board_score))
        .route("/v1/boards/{board}/top", get(get_board_top))
        .route("/v1/boards/{board}/me", get(get_board_me))
        .route("/v1/boards/{board}/around", get(get_board_around))
        .route("/v1/public/boards/{board}/top", get(get_public_board_top))
        // Rooms & Matchmaking
        .route("/v1/rooms", post(post_create_room).get(get_rooms))
        .route("/v1/rooms/quick-match", post(post_quick_match))
        .route("/v1/rooms/{code}", get(get_room))
        .route("/v1/rooms/{code}/join", post(post_join_room))
        .route("/v1/rooms/{code}/leave", post(post_leave_room))
        .route("/v1/rooms/{code}/kick", post(post_kick_room))
        .route("/v1/rooms/{code}/state", put(put_room_state))
        .route("/v1/rooms/{code}/status", post(post_room_status))
        // Chat
        .route("/v1/chat/{channel}/messages", get(get_chat_messages).post(post_chat_message))
        // Presence & Real-Time
        .route("/v1/presence", put(put_presence).get(get_presence_batch))
        .route("/v1/live/ticket", post(post_live_ticket))
        .route("/v1/live", get(get_live_sse))
        .route("/v1/ws", get(get_ws))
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
