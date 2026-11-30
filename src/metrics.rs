use std::sync::atomic::{AtomicU64, Ordering};

pub struct Metrics {
    pub active_ws: AtomicU64,
    pub active_sse: AtomicU64,
    pub verify_hits: AtomicU64,
    pub verify_misses: AtomicU64,
    pub stream_events: AtomicU64,
    pub stream_resets: AtomicU64,
    pub stream_rebuilds: AtomicU64,
    pub stream_replay_skips: AtomicU64,
    pub stream_filter_keys: [AtomicU64; 2],
    pub rate_limited: AtomicU64,
    pub wasm_executions: AtomicU64,
    pub wasm_rejections: AtomicU64,
    pub wasm_traps: AtomicU64,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            active_ws: AtomicU64::new(0),
            active_sse: AtomicU64::new(0),
            verify_hits: AtomicU64::new(0),
            verify_misses: AtomicU64::new(0),
            stream_events: AtomicU64::new(0),
            stream_resets: AtomicU64::new(0),
            stream_rebuilds: AtomicU64::new(0),
            stream_replay_skips: AtomicU64::new(0),
            stream_filter_keys: Default::default(),
            rate_limited: AtomicU64::new(0),
            wasm_executions: AtomicU64::new(0),
            wasm_rejections: AtomicU64::new(0),
            wasm_traps: AtomicU64::new(0),
        }
    }

    pub fn render_prometheus(&self) -> String {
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
             # HELP mdash_changestream_rebuilds_total Change stream (re)opens, including interest-filter rebuilds\n\
             # TYPE mdash_changestream_rebuilds_total counter\n\
             mdash_changestream_rebuilds_total {}\n\
             # HELP mdash_changestream_replay_skips_total Duplicate events skipped after a filter rebuild\n\
             # TYPE mdash_changestream_replay_skips_total counter\n\
             mdash_changestream_replay_skips_total {}\n\
             # HELP mdash_changestream_filter_keys Exact rooms, boards, and channels in this node's stream filter\n\
             # TYPE mdash_changestream_filter_keys gauge\n\
             mdash_changestream_filter_keys{{feed=\"rooms\"}} {}\n\
             mdash_changestream_filter_keys{{feed=\"activity\"}} {}\n\
             # HELP mdash_rate_limited_total Requests or frames rejected due to rate limit\n\
             # TYPE mdash_rate_limited_total counter\n\
             mdash_rate_limited_total {}\n\
             # HELP mdash_wasm_executions_total Authoritative WASM room hook executions accepted\n\
             # TYPE mdash_wasm_executions_total counter\n\
             mdash_wasm_executions_total {}\n\
             # HELP mdash_wasm_rejections_total Room actions rejected by WASM referee rules\n\
             # TYPE mdash_wasm_rejections_total counter\n\
             mdash_wasm_rejections_total {}\n\
             # HELP mdash_wasm_traps_total WASM room hook traps (fuel or memory bounds)\n\
             # TYPE mdash_wasm_traps_total counter\n\
             mdash_wasm_traps_total {}\n",
            self.active_ws.load(Ordering::Relaxed),
            self.active_sse.load(Ordering::Relaxed),
            self.verify_hits.load(Ordering::Relaxed),
            self.verify_misses.load(Ordering::Relaxed),
            self.stream_events.load(Ordering::Relaxed),
            self.stream_resets.load(Ordering::Relaxed),
            self.stream_rebuilds.load(Ordering::Relaxed),
            self.stream_replay_skips.load(Ordering::Relaxed),
            self.stream_filter_keys[0].load(Ordering::Relaxed),
            self.stream_filter_keys[1].load(Ordering::Relaxed),
            self.rate_limited.load(Ordering::Relaxed),
            self.wasm_executions.load(Ordering::Relaxed),
            self.wasm_rejections.load(Ordering::Relaxed),
            self.wasm_traps.load(Ordering::Relaxed),
        )
    }
}
