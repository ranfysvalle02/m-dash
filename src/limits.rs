use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use moka::sync::Cache;

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

pub struct RateLimiter {
    buckets: Cache<String, Arc<Mutex<Bucket>>>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            buckets: Cache::builder()
                .max_capacity(100_000)
                .time_to_idle(Duration::from_secs(120))
                .build(),
        }
    }

    pub fn allow(&self, key: &str, capacity: f64, refill_per_sec: f64) -> bool {
        let now = Instant::now();
        let entry = self.buckets.get_with(key.to_string(), || {
            Arc::new(Mutex::new(Bucket {
                tokens: capacity,
                last_refill: now,
            }))
        });

        let mut bucket = entry.lock().unwrap_or_else(|e| e.into_inner());
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * refill_per_sec).min(capacity);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_capacity_and_isolates_keys() {
        let rl = RateLimiter::new();
        assert!(rl.allow("u1", 2.0, 0.0));
        assert!(rl.allow("u1", 2.0, 0.0));
        assert!(!rl.allow("u1", 2.0, 0.0));
        assert!(rl.allow("u2", 2.0, 0.0));
    }
}
