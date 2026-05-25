//! Per-host token bucket with jitter.
//!
//! Independent of the HTTP client so it can be exercised under
//! `tokio::test` with `time::pause()`. Hosts are keyed by the `host`
//! component of the URL (no port).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Per-host token bucket. Cheap to clone (Arc internally).
#[derive(Clone)]
pub struct RateLimiter {
    inner: Arc<Mutex<HashMap<String, Bucket>>>,
    /// Tokens added per second, per host.
    refill_per_sec: f64,
    /// Bucket capacity, per host.
    capacity: f64,
    /// Maximum random delay added on every acquire. 0 disables jitter.
    jitter_max: Duration,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl RateLimiter {
    /// Default polite limits: 30 req/min, burst 5, jitter ≤ 250 ms.
    pub fn polite_default() -> Self {
        Self::new(30.0 / 60.0, 5.0, Duration::from_millis(250))
    }

    pub fn new(refill_per_sec: f64, capacity: f64, jitter_max: Duration) -> Self {
        assert!(refill_per_sec > 0.0);
        assert!(capacity >= 1.0);
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            refill_per_sec,
            capacity,
            jitter_max,
        }
    }

    /// Block until a token is available for `host`. Adds a random
    /// jitter delay after acquisition.
    pub async fn acquire(&self, host: &str) {
        loop {
            let wait = {
                let mut map = self.inner.lock().await;
                let bucket = map.entry(host.to_string()).or_insert(Bucket {
                    tokens: self.capacity,
                    last: Instant::now(),
                });
                let now = Instant::now();
                let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
                bucket.tokens = (bucket.tokens + elapsed * self.refill_per_sec).min(self.capacity);
                bucket.last = now;
                if bucket.tokens >= 1.0 {
                    bucket.tokens -= 1.0;
                    None
                } else {
                    let needed = 1.0 - bucket.tokens;
                    Some(Duration::from_secs_f64(needed / self.refill_per_sec))
                }
            };
            match wait {
                None => break,
                Some(d) => tokio::time::sleep(d).await,
            }
        }
        if !self.jitter_max.is_zero() {
            // Cheap deterministic-ish jitter using nanos; not cryptographic.
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0);
            let frac = (nanos % 1000) as f64 / 1000.0;
            let jitter = self.jitter_max.mul_f64(frac);
            tokio::time::sleep(jitter).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn first_token_is_free() {
        let rl = RateLimiter::new(1.0, 5.0, Duration::ZERO);
        let t0 = Instant::now();
        rl.acquire("a.example").await;
        assert!(Instant::now().saturating_duration_since(t0) < Duration::from_millis(10));
    }

    #[tokio::test(start_paused = true)]
    async fn refill_after_burst() {
        let rl = RateLimiter::new(2.0, 2.0, Duration::ZERO);
        // Burn through the burst.
        rl.acquire("a.example").await;
        rl.acquire("a.example").await;
        let t0 = Instant::now();
        // Next acquire must wait ~0.5s for one token.
        rl.acquire("a.example").await;
        let waited = Instant::now().saturating_duration_since(t0);
        assert!(waited >= Duration::from_millis(400), "waited {waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn hosts_are_independent() {
        let rl = RateLimiter::new(0.1, 1.0, Duration::ZERO);
        rl.acquire("a").await; // burns a's only token
        let t0 = Instant::now();
        rl.acquire("b").await; // b is untouched, free
        assert!(Instant::now().saturating_duration_since(t0) < Duration::from_millis(10));
    }
}
