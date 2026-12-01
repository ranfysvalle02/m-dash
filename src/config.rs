use std::{
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bson::DateTime as BsonDateTime;
use moka::future::Cache;
use mongodb::Database;
use tokio::sync::broadcast;

use crate::{
    auth::{CachedAuth, Identity},
    hub::Hub,
    limits::RateLimiter,
    metrics::Metrics,
    profiles::ProfileCards,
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
    /// A host whose heartbeat is older than this can be replaced by another member.
    pub host_stale: Duration,
    /// WebSocket ping cadence; a socket silent for two pings plus 5 s is dead.
    pub ws_ping_every: Duration,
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
    /// Where hosted games live: every site gets its own origin under this
    /// wildcard (`https://*.play.example.com`), so their storage is isolated.
    pub sites: Option<SitesPattern>,
    /// Enables Studio's vibe coding (AI game generation) when set.
    pub gemini_api_key: Option<SecretString>,
    pub gemini_api_url: String,
    pub vibe_model: String,
    /// Model that reviews generated games before they deploy.
    pub vibe_judge_model: String,
    /// Generations per day across all games / per game.
    pub vibe_daily_cap: u32,
    pub vibe_app_daily_cap: u32,
    /// Model behind in-game `mDash.ai.ask` (needs GEMINI_API_KEY).
    pub ai_model: String,
    /// In-game AI calls per day across all games / per game.
    pub ai_daily_cap: u32,
    pub ai_app_daily_cap: u32,
    /// Model behind Studio's rule/function builder assistant.
    pub assistant_model: String,
    /// Assistant turns per day across all games / per game.
    pub assistant_daily_cap: u32,
    pub assistant_app_daily_cap: u32,
    /// Wall-clock limit for one server function call.
    pub fn_timeout: Duration,
    /// Server function calls running at once per process.
    pub fn_concurrency: usize,
    /// Server function calls per game per day.
    pub fn_app_daily_cap: u32,
    /// Publishable key of the game behind the public `/demo` page (off when unset).
    pub demo_app_key: Option<String>,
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
        let host_stale = parse_duration_env("MDASH_HOST_STALE", 15);
        let ws_ping_every = parse_duration_env("MDASH_WS_PING", 15);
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
        let sites = std::env::var("MDASH_SITES_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .and_then(|v| match SitesPattern::parse(&v) {
                Some(pattern) => Some(pattern),
                None => {
                    tracing::error!(
                        "MDASH_SITES_URL must be a wildcard like https://*.play.example.com; hosting is off"
                    );
                    None
                }
            })
            .filter(|pattern| {
                // The sites zone only ever serves hosted games, so Studio must live outside it.
                let clash = public_url
                    .as_deref()
                    .and_then(url_host)
                    .is_some_and(|host| pattern.covers_host(&host));
                if clash {
                    tracing::error!("MDASH_PUBLIC_URL is inside the MDASH_SITES_URL zone; hosting is off");
                }
                !clash
            });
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
        let ai_model = std::env::var("MDASH_AI_MODEL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| vibe_model.clone());
        let ai_daily_cap = cap("MDASH_AI_DAILY_CAP", 5_000);
        let ai_app_daily_cap = cap("MDASH_AI_APP_DAILY_CAP", 300);
        let assistant_model = std::env::var("MDASH_ASSISTANT_MODEL")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| vibe_model.clone());
        let assistant_daily_cap = cap("MDASH_ASSISTANT_DAILY_CAP", vibe_daily_cap);
        let assistant_app_daily_cap = cap("MDASH_ASSISTANT_APP_DAILY_CAP", vibe_app_daily_cap);
        let fn_timeout = parse_duration_env("MDASH_FN_TIMEOUT", 2)
            .clamp(Duration::from_millis(100), Duration::from_secs(30));
        let fn_concurrency = std::env::var("MDASH_FN_CONCURRENCY")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or_else(|| crate::wasm::default_wasm_concurrency() * 2)
            .clamp(1, 256);
        let fn_app_daily_cap = cap("MDASH_FN_APP_DAILY_CAP", 20_000);
        let demo_app_key = std::env::var("MDASH_DEMO_APP_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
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
            host_stale,
            ws_ping_every,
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
            sites,
            gemini_api_key,
            gemini_api_url,
            vibe_model,
            vibe_judge_model,
            vibe_daily_cap,
            vibe_app_daily_cap,
            ai_model,
            ai_daily_cap,
            ai_app_daily_cap,
            assistant_model,
            assistant_daily_cap,
            assistant_app_daily_cap,
            fn_timeout,
            fn_concurrency,
            fn_app_daily_cap,
            demo_app_key,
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
    /// Hosting needs both: the sites zone to serve on, and the public origin
    /// that hosted pages are allowed to reach.
    pub fn hosting_enabled(&self) -> bool {
        self.sites.is_some() && self.public_url.is_some()
    }
}

/// Length of a hosted site id: one lowercase DNS label of `[a-z0-9]`.
pub const SITE_ID_LEN: usize = 12;

/// A wildcard origin such as `https://*.play.example.com` or `http://*.localhost:8090`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SitesPattern {
    scheme: String,
    /// The part after `*`, including the leading dot (`.play.example.com`).
    suffix: String,
    port: Option<u16>,
}

impl SitesPattern {
    pub fn parse(raw: &str) -> Option<Self> {
        let raw = raw.trim().trim_end_matches('/');
        let (scheme, rest) = raw.split_once("://")?;
        if !matches!(scheme, "http" | "https") || rest.contains('/') {
            return None;
        }
        let (host, port) = match rest.rsplit_once(':') {
            Some((host, port)) => (host, Some(port.parse::<u16>().ok()?)),
            None => (rest, None),
        };
        let suffix = host.strip_prefix('*')?.to_ascii_lowercase();
        let valid = suffix.len() > 1
            && suffix.starts_with('.')
            && suffix[1..].split('.').all(|label| {
                !label.is_empty()
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            });
        valid.then(|| Self {
            scheme: scheme.to_string(),
            suffix,
            port,
        })
    }

    /// The origin (and URL) of site `id`.
    pub fn origin_for(&self, id: &str) -> String {
        let port = self.port.map(|p| format!(":{p}")).unwrap_or_default();
        format!("{}://{id}{}{port}", self.scheme, self.suffix)
    }

    /// Whether `host` (no port) is inside the sites zone.
    pub fn covers_host(&self, host: &str) -> bool {
        host.to_ascii_lowercase().ends_with(&self.suffix)
    }

    /// For a request `Host` header: `None` outside the sites zone, otherwise
    /// `Some(site id)`, where an empty id means "in the zone but not a site".
    pub fn site_in_host(&self, host_header: &str) -> Option<String> {
        let host = host_header
            .rsplit_once(':')
            .map_or(host_header, |(name, _)| name)
            .to_ascii_lowercase();
        let label = host.strip_suffix(&self.suffix)?;
        let is_site = label.len() == SITE_ID_LEN
            && label
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        Some(if is_site {
            label.to_string()
        } else {
            String::new()
        })
    }
}

impl std::fmt::Display for SitesPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.origin_for("*"))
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
    /// m-stash identities by `(appId, uid)`.
    pub identity_cache: Cache<(String, String), Identity>,
    /// Player profile cards by `(appId, uid)`, kept fresh by the change stream.
    pub profile_cards: Arc<ProfileCards>,
    pub sse_tickets: Cache<String, SseTicket>,
    pub hub: Arc<Hub>,
    pub room_lanes: Arc<RoomLanes>,
    pub wasm: Arc<WasmRuntime>,
    /// Caps server function calls running at once (each holds a blocking thread).
    pub fn_permits: Arc<tokio::sync::Semaphore>,
    /// Wakes this node's event worker when a move or score queues events.
    pub fn_wake: Arc<tokio::sync::Notify>,
    /// `(appId, event)` → the functions listening, briefly cached so a move
    /// doesn't query `functions` every time. Deploys clear it on this node.
    pub fn_listeners: Cache<(String, String), Arc<Vec<String>>>,
    /// Set once this server has made sure the `MDASH_DEMO_APP_KEY` game has its
    /// starter functions.
    pub demo_ready: Arc<AtomicBool>,
    /// Deployed MongoDB rulebooks by `(appId, mode)`, kept fresh by the change stream.
    pub rules: Arc<crate::rules::RulesCache>,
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
    fn sites_pattern_gives_every_site_its_own_origin() {
        let p = SitesPattern::parse("https://*.play.example.com/").unwrap();
        assert_eq!(
            p.origin_for("abc123def456"),
            "https://abc123def456.play.example.com"
        );
        assert_eq!(p.to_string(), "https://*.play.example.com");
        assert_eq!(
            p.site_in_host("ABC123DEF456.play.example.com").as_deref(),
            Some("abc123def456")
        );
        // In the zone but not a site: the zone still refuses to serve anything else.
        assert_eq!(p.site_in_host("www.play.example.com").as_deref(), Some(""));
        assert_eq!(p.site_in_host("dash.example.com"), None);
        assert_eq!(p.site_in_host("play.example.com"), None);

        let local = SitesPattern::parse("http://*.localhost:8090").unwrap();
        assert_eq!(local.origin_for("x"), "http://x.localhost:8090");
        assert_eq!(
            local.site_in_host("abc123def456.localhost:8090").as_deref(),
            Some("abc123def456")
        );
        assert_eq!(local.site_in_host("localhost:8090"), None);

        for bad in [
            "https://play.example.com",
            "ftp://*.x.com",
            "https://*.x.com/path",
            "https://*x.com",
            "https://*.",
        ] {
            assert!(SitesPattern::parse(bad).is_none(), "{bad}");
        }
    }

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
