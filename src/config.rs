use std::{
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bson::DateTime as BsonDateTime;
use moka::future::Cache;
use mongodb::Database;
use tokio::sync::broadcast;

use crate::{
    auth::{CachedAuth, PlayerProfile},
    hub::Hub,
    limits::RateLimiter,
    metrics::Metrics,
    rooms::RoomLanes,
    sse::SseTicket,
    wasm::{DEFAULT_WASM_FUEL, WasmRuntime, default_wasm_concurrency},
};

pub const MAX_WS_FRAME_BYTES: usize = 64 * 1024;
pub const MAX_ROOM_STATE_BYTES: usize = 32 * 1024;
pub const MAX_CHAT_CHARS: usize = 500;
pub const MAX_SIGNAL_BYTES: usize = 16 * 1024;
pub const MAX_BOARD_META_BYTES: usize = 512;
pub const MAX_PRESENCE_META_BYTES: usize = 256;
pub const MAX_ROOM_PLAYERS: i32 = 64;
pub const MAX_CONNS_PER_USER: usize = 5;
pub const MAX_SUBS_PER_CONN: usize = 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub mongo_uri: String,
    pub mongo_db: String,
    pub mstash_api_url: String,
    pub mstash_public_url: String,
    pub allowed_origins: String,
    pub verify_cache_ttl: Duration,
    pub admin_cache_ttl: Duration,
    pub room_ttl: Duration,
    pub chat_room_ttl: Duration,
    pub chat_global_ttl: Duration,
    pub metrics_token: String,
    pub require_board_config: bool,
    pub wasm_fuel: u64,
    pub wasm_concurrency: usize,
    pub stream_filter_interest: bool,
    pub stream_rebuild_interval: Duration,
    pub stream_filter_max_keys: usize,
    /// Public base URL of this m-dash (the Studio/API origin). Hosted pages may
    /// only load the embed from, and talk to, this origin and m-stash.
    pub public_url: Option<String>,
    /// Public base URL of the separate origin that serves hosted games.
    pub sites_url: Option<String>,
    /// Lowercase hostname of `sites_url`.
    pub sites_host: Option<String>,
    /// Enables Studio's vibe coding (AI game generation) when set.
    pub gemini_api_key: Option<SecretString>,
    pub gemini_api_url: String,
    pub vibe_model: String,
    /// Model that reviews generated games before they deploy.
    pub vibe_judge_model: String,
    /// Generations per day across all games / per game.
    pub vibe_daily_cap: u32,
    pub vibe_app_daily_cap: u32,
    pub instance_id: String,
}

impl Config {
    pub fn from_env() -> Self {
        let port = std::env::var("MDASH_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8090);
        let mongo_uri = std::env::var("MDASH_MONGO_URI")
            .unwrap_or_else(|_| "mongodb://localhost:27017/?replicaSet=rs0".into());
        let mongo_db = std::env::var("MDASH_MONGO_DB").unwrap_or_else(|_| "m_dash".into());
        let mstash_api_url = std::env::var("MSTASH_API_URL")
            .unwrap_or_else(|_| "http://localhost:4000".into())
            .trim_end_matches('/')
            .to_string();
        let mstash_public_url = std::env::var("MSTASH_PUBLIC_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| mstash_api_url.clone());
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
        let wasm_fuel = std::env::var("MDASH_WASM_FUEL")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&f| (1_000..=50_000_000).contains(&f))
            .unwrap_or(DEFAULT_WASM_FUEL);
        let wasm_concurrency = std::env::var("MDASH_WASM_CONCURRENCY")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| (1..=1024).contains(&n))
            .unwrap_or_else(default_wasm_concurrency);
        let stream_filter_interest = !matches!(
            std::env::var("MDASH_STREAM_FILTER")
                .as_deref()
                .map(str::trim),
            Ok("all")
        );
        let stream_rebuild_interval = Duration::from_millis(
            std::env::var("MDASH_STREAM_REBUILD_MS")
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|&ms| (10..=10_000).contains(&ms))
                .unwrap_or(150),
        );
        let stream_filter_max_keys = std::env::var("MDASH_STREAM_FILTER_MAX_KEYS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| (1..=100_000).contains(&n))
            .unwrap_or(5_000);
        let public_url = std::env::var("MDASH_PUBLIC_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_string())
            .filter(|v| !v.is_empty());
        let sites_url = std::env::var("MDASH_SITES_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_string())
            .filter(|v| !v.is_empty());
        let sites_host = sites_url.as_deref().and_then(url_host);
        let gemini_api_key = std::env::var("GEMINI_API_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(SecretString);
        let gemini_api_url = std::env::var("MDASH_GEMINI_API_URL")
            .ok()
            .map(|v| v.trim().trim_end_matches('/').to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "https://generativelanguage.googleapis.com/v1beta".into());
        let vibe_model = std::env::var("MDASH_VIBE_MODEL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "gemini-flash-latest".into());
        let vibe_judge_model = std::env::var("MDASH_VIBE_JUDGE_MODEL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| vibe_model.clone());
        let cap = |name: &str, default: u32| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<u32>().ok())
                .unwrap_or(default)
        };
        let vibe_daily_cap = cap("MDASH_VIBE_DAILY_CAP", 500);
        let vibe_app_daily_cap = cap("MDASH_VIBE_APP_DAILY_CAP", 40);
        let instance_id = format!("dash-{:04x}", rand::random::<u16>());

        Self {
            port,
            mongo_uri,
            mongo_db,
            mstash_api_url,
            mstash_public_url,
            allowed_origins,
            verify_cache_ttl,
            admin_cache_ttl,
            room_ttl,
            chat_room_ttl,
            chat_global_ttl,
            metrics_token,
            require_board_config,
            wasm_fuel,
            wasm_concurrency,
            stream_filter_interest,
            stream_rebuild_interval,
            stream_filter_max_keys,
            public_url,
            sites_url,
            sites_host,
            gemini_api_key,
            gemini_api_url,
            vibe_model,
            vibe_judge_model,
            vibe_daily_cap,
            vibe_app_daily_cap,
            instance_id,
        }
    }
}

/// A credential whose `Debug` output is redacted, so config dumps never leak it.
#[derive(Clone)]
pub struct SecretString(pub String);

impl SecretString {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretString(<redacted>)")
    }
}

impl Config {
    /// Hosting needs both origins: the sites origin to serve on, and the
    /// public origin that hosted pages are allowed to reach.
    pub fn hosting_enabled(&self) -> bool {
        self.sites_url.is_some() && self.public_url.is_some()
    }
}

/// `scheme://host[:port]` of an absolute URL.
pub fn url_origin(url: &str) -> Option<String> {
    reqwest::Url::parse(url)
        .ok()
        .map(|u| u.origin().ascii_serialization())
        .filter(|o| o != "null")
}

/// Lowercase hostname of an absolute URL.
pub fn url_host(url: &str) -> Option<String> {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
}

pub fn parse_duration_str(raw: &str, default_secs: u64) -> Duration {
    let raw = raw.trim();
    if raw.is_empty() {
        return Duration::from_secs(default_secs);
    }
    if let Some(s) = raw.strip_suffix('s') {
        s.parse::<u64>()
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(default_secs))
    } else if let Some(m) = raw.strip_suffix('m') {
        m.parse::<u64>()
            .map(|v| Duration::from_secs(v * 60))
            .unwrap_or(Duration::from_secs(default_secs))
    } else if let Some(h) = raw.strip_suffix('h') {
        h.parse::<u64>()
            .map(|v| Duration::from_secs(v * 3600))
            .unwrap_or(Duration::from_secs(default_secs))
    } else {
        raw.parse::<u64>()
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(default_secs))
    }
}

fn parse_duration_env(key: &str, default_secs: u64) -> Duration {
    match std::env::var(key) {
        Ok(v) => parse_duration_str(&v, default_secs),
        Err(_) => Duration::from_secs(default_secs),
    }
}

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub db: Database,
    pub http: reqwest::Client,
    pub user_auth_cache: Cache<String, CachedAuth>,
    pub admin_auth_cache: Cache<String, CachedAuth>,
    pub profile_cache: Cache<(String, String), PlayerProfile>,
    pub sse_tickets: Cache<String, SseTicket>,
    pub hub: Arc<Hub>,
    pub room_lanes: Arc<RoomLanes>,
    pub wasm: Arc<WasmRuntime>,
    pub limiter: Arc<RateLimiter>,
    pub metrics: Arc<Metrics>,
    /// One flag per change-stream feed (`routing::Feed`).
    pub stream_healthy: Arc<[AtomicBool; 2]>,
    pub shutdown_tx: broadcast::Sender<()>,
}

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn bson_now() -> BsonDateTime {
    BsonDateTime::now()
}

pub fn bson_after(dur: Duration) -> BsonDateTime {
    let millis = BsonDateTime::now()
        .timestamp_millis()
        .saturating_add(dur.as_millis() as i64);
    BsonDateTime::from_millis(millis)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_duration_units() {
        assert_eq!(parse_duration_str("45s", 10), Duration::from_secs(45));
        assert_eq!(parse_duration_str("5m", 10), Duration::from_secs(300));
        assert_eq!(parse_duration_str("2h", 10), Duration::from_secs(7200));
        assert_eq!(parse_duration_str("30", 10), Duration::from_secs(30));
        assert_eq!(parse_duration_str("", 10), Duration::from_secs(10));
        assert_eq!(parse_duration_str("invalid", 10), Duration::from_secs(10));
    }
}
