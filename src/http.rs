//! Polite HTTP client: rate-limited, robots-checked, retrying with
//! jittered exponential backoff.
//!
//! The client carries a fixed `User-Agent` (no per-request override),
//! reuses a single `reqwest::Client`, and never spoofs identity.
//! Concurrency-per-host is bounded via a `tokio::sync::Semaphore` map.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, Semaphore};
use tracing::{debug, info, warn};
use url::Url;

use crate::ratelimit::RateLimiter;
use crate::robots::{RobotsCache, RobotsError};

pub const DEFAULT_USER_AGENT: &str =
    "MusanifCrawler/0.1 (+https://github.com/Musanif-E-Rekhta)";

#[derive(Debug, Error)]
pub enum HttpError {
    #[error("transport: {0}")]
    Transport(String),
    #[error("non-success status: {0}")]
    Status(u16),
    #[error("malformed url: {0}")]
    BadUrl(String),
    #[error("read body: {0}")]
    Body(String),
    #[error("retries exhausted after {0} attempts")]
    RetriesExhausted(u32),
    #[error("robots: {0}")]
    Robots(#[from] RobotsError),
}

#[derive(Clone)]
pub struct HttpClient {
    inner: reqwest::Client,
    pub robots: RobotsCache,
    pub limiter: RateLimiter,
    concurrency: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    max_concurrency_per_host: usize,
    max_attempts: u32,
}

pub struct Fetched {
    pub bytes: Vec<u8>,
    pub sha256: String,
    pub etag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

impl HttpClient {
    pub fn new() -> Result<Self, HttpError> {
        Self::with_user_agent(DEFAULT_USER_AGENT)
    }

    pub fn with_user_agent(ua: &str) -> Result<Self, HttpError> {
        let inner = reqwest::Client::builder()
            .user_agent(ua)
            .timeout(Duration::from_secs(60))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .map_err(|e| HttpError::Transport(e.to_string()))?;
        Ok(Self {
            inner,
            robots: RobotsCache::new(ua),
            limiter: RateLimiter::polite_default(),
            concurrency: Arc::new(Mutex::new(HashMap::new())),
            max_concurrency_per_host: 2,
            max_attempts: 6,
        })
    }

    /// Resolve `robots.txt` for `url`'s host (fetching + caching on
    /// miss) and check the path against the cached rules.
    pub async fn robots_allows(&self, url: &str) -> Result<bool, HttpError> {
        let url: Url = url
            .parse()
            .map_err(|_| HttpError::BadUrl(url.to_string()))?;
        // Cache key = host[:port] so a wiremock on localhost:54321
        // doesn't share rules with a real localhost service.
        let host = match url.port() {
            Some(p) => format!("{}:{p}", url.host_str().unwrap_or_default()),
            None => url
                .host_str()
                .ok_or_else(|| HttpError::BadUrl(url.to_string()))?
                .to_string(),
        };
        if !self.robots.is_fresh(&host).await {
            let mut robots_url = url.clone();
            robots_url.set_path("/robots.txt");
            robots_url.set_query(None);
            robots_url.set_fragment(None);
            match self.raw_fetch(robots_url.as_str()).await {
                Ok(bytes) => {
                    let body = String::from_utf8_lossy(&bytes.bytes).into_owned();
                    self.robots.put(&host, &body).await;
                }
                Err(e) => {
                    debug!(?e, host = %host, "robots fetch failed — treating as allowed");
                    self.robots.put(&host, "").await; // empty == allow-all
                }
            }
        }
        Ok(self.robots.allows_for_host(&host, &url).await?)
    }

    /// Fetch a URL with retries + politeness. Caller is responsible
    /// for `robots_allows` first.
    pub async fn fetch(&self, url: &str) -> Result<Fetched, HttpError> {
        let url_p: Url = url.parse().map_err(|_| HttpError::BadUrl(url.into()))?;
        let host = url_p
            .host_str()
            .ok_or_else(|| HttpError::BadUrl(url.into()))?
            .to_string();
        self.limiter.acquire(&host).await;

        let sem = {
            let mut map = self.concurrency.lock().await;
            map.entry(host.clone())
                .or_insert_with(|| Arc::new(Semaphore::new(self.max_concurrency_per_host)))
                .clone()
        };
        let _permit = sem.acquire().await.expect("semaphore not closed");

        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match self.raw_fetch(url).await {
                Ok(fetched) => return Ok(fetched),
                Err(HttpError::Status(s)) if !is_retryable(s) => {
                    warn!(status = s, %url, "non-retryable status");
                    return Err(HttpError::Status(s));
                }
                Err(e) if attempt >= self.max_attempts => {
                    warn!(?e, attempts = attempt, "retries exhausted");
                    return Err(HttpError::RetriesExhausted(attempt));
                }
                Err(e) => {
                    let delay = backoff(attempt);
                    info!(?e, attempt, delay_ms = delay.as_millis() as u64, "retrying");
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    async fn raw_fetch(&self, url: &str) -> Result<Fetched, HttpError> {
        let resp = self
            .inner
            .get(url)
            .send()
            .await
            .map_err(|e| HttpError::Transport(e.to_string()))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(HttpError::Status(status.as_u16()));
        }
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let last_modified = resp
            .headers()
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                chrono::DateTime::parse_from_rfc2822(s)
                    .ok()
                    .map(|d| d.with_timezone(&Utc))
            });
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| HttpError::Body(e.to_string()))?
            .to_vec();
        let sha256 = {
            let mut h = Sha256::new();
            h.update(&bytes);
            hex_lower(&h.finalize())
        };
        Ok(Fetched {
            bytes,
            sha256,
            etag,
            last_modified,
        })
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(nibble(b >> 4));
        out.push(nibble(b & 0x0f));
    }
    out
}

fn nibble(n: u8) -> char {
    match n {
        0..=9 => (b'0' + n) as char,
        10..=15 => (b'a' + (n - 10)) as char,
        _ => unreachable!(),
    }
}

fn is_retryable(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500..=599)
}

fn backoff(attempt: u32) -> Duration {
    // Full-jitter exponential: 0..min(cap, base * 2^attempt).
    let base = 500u64;
    let cap_ms = 5 * 60 * 1000u64;
    let exp = base.saturating_mul(1u64 << attempt.min(10));
    let bound = exp.min(cap_ms);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let frac = (nanos % 1_000_000) as f64 / 1_000_000.0;
    Duration::from_millis((bound as f64 * frac) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_codes() {
        assert!(is_retryable(429));
        assert!(is_retryable(500));
        assert!(is_retryable(503));
        assert!(!is_retryable(404));
        assert!(!is_retryable(403));
        assert!(!is_retryable(401));
    }

    #[test]
    fn hex_lower_is_correct() {
        assert_eq!(hex_lower(&[0xde, 0xad, 0xbe, 0xef]), "deadbeef");
        assert_eq!(hex_lower(&[0x00, 0x0f, 0xff]), "000fff");
    }

    #[test]
    fn backoff_within_cap() {
        for a in 1..15 {
            let d = backoff(a);
            assert!(d <= Duration::from_secs(5 * 60));
        }
    }
}
