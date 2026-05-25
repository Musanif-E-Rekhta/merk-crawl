//! Minimal `/robots.txt` parser + per-host cache.
//!
//! Implements the common subset of the protocol: `User-agent`, `Allow`,
//! `Disallow`. Longest-match wins; `Allow` beats `Disallow` at equal
//! length (this matches Google's interpretation and is the practical
//! norm). No `Sitemap`, no `Crawl-delay` (we manage rate ourselves).
//!
//! Lookup is **fail-open on transport error**: if we can't fetch the
//! file, we cache the failure briefly and proceed. Lookup is
//! **fail-closed** when we can fetch the file and it explicitly
//! disallows the path.

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;
use url::Url;

#[derive(Debug, Error)]
pub enum RobotsError {
    #[error("malformed url: {0}")]
    BadUrl(String),
}

/// Parsed `robots.txt` body keyed by host.
#[derive(Clone)]
pub struct RobotsCache {
    user_agent: String,
    inner: Arc<Mutex<HashMap<String, Entry>>>,
    ttl: ChronoDuration,
}

#[derive(Clone)]
struct Entry {
    rules: Vec<Rule>,
    fetched_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
struct Rule {
    allow: bool,
    path: String,
}

impl RobotsCache {
    pub fn new(user_agent: impl Into<String>) -> Self {
        Self {
            user_agent: user_agent.into(),
            inner: Arc::new(Mutex::new(HashMap::new())),
            ttl: ChronoDuration::hours(24),
        }
    }

    /// True iff we have a non-stale cache entry for `host`. Callers
    /// who hit `false` should fetch + `put` before calling `allows`.
    pub async fn is_fresh(&self, host: &str) -> bool {
        let map = self.inner.lock().await;
        match map.get(host) {
            Some(e) => Utc::now() - e.fetched_at <= self.ttl,
            None => false,
        }
    }

    /// Internal lookup. Returns cached rules iff fresh.
    async fn get(&self, host: &str) -> Option<Vec<Rule>> {
        let map = self.inner.lock().await;
        let entry = map.get(host)?;
        if Utc::now() - entry.fetched_at > self.ttl {
            return None;
        }
        Some(entry.rules.clone())
    }

    /// Replace cached rules for `host`. Pass an empty `body` to record
    /// "no robots.txt or fetch failed — treat as fully allowed".
    pub async fn put(&self, host: &str, body: &str) {
        let rules = parse(body, &self.user_agent);
        let mut map = self.inner.lock().await;
        map.insert(
            host.to_string(),
            Entry {
                rules,
                fetched_at: Utc::now(),
            },
        );
    }

    /// True iff `url` is permitted under the host's cached rules. If
    /// the host has no cached entry returns `Ok(true)` (caller must
    /// `put` after fetching; until then, treat as allowed).
    pub async fn allows(&self, url: &Url) -> Result<bool, RobotsError> {
        let host = url
            .host_str()
            .ok_or_else(|| RobotsError::BadUrl(url.to_string()))?;
        self.allows_for_host(host, url).await
    }

    /// Like [`RobotsCache::allows`] but uses an explicit cache key.
    /// Pass the same string you used with [`RobotsCache::put`]. This
    /// matters when the key needs a port (e.g. mock servers on
    /// localhost:54321) — keying on bare host would collide.
    pub async fn allows_for_host(
        &self,
        host: &str,
        url: &Url,
    ) -> Result<bool, RobotsError> {
        let rules = match self.get(host).await {
            Some(r) => r,
            None => return Ok(true),
        };
        Ok(check(&rules, url.path()))
    }
}

fn parse(body: &str, our_ua: &str) -> Vec<Rule> {
    // Walk groups. Each group starts with one or more User-agent lines
    // and runs until the next group. A group matches us if any of its
    // UAs matches our_ua (substring, case-insensitive) or is "*".
    let mut groups: Vec<(Vec<String>, Vec<Rule>)> = Vec::new();
    let mut cur_uas: Vec<String> = Vec::new();
    let mut cur_rules: Vec<Rule> = Vec::new();
    let mut last_was_ua = false;

    for line in body.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let (k, v) = match line.split_once(':') {
            Some((k, v)) => (k.trim().to_ascii_lowercase(), v.trim()),
            None => continue,
        };
        match k.as_str() {
            "user-agent" => {
                if !last_was_ua && !cur_rules.is_empty() {
                    groups.push((std::mem::take(&mut cur_uas), std::mem::take(&mut cur_rules)));
                }
                cur_uas.push(v.to_string());
                last_was_ua = true;
            }
            "allow" => {
                cur_rules.push(Rule {
                    allow: true,
                    path: v.to_string(),
                });
                last_was_ua = false;
            }
            "disallow" => {
                cur_rules.push(Rule {
                    allow: false,
                    path: v.to_string(),
                });
                last_was_ua = false;
            }
            _ => {
                last_was_ua = false;
            }
        }
    }
    if !cur_uas.is_empty() || !cur_rules.is_empty() {
        groups.push((cur_uas, cur_rules));
    }

    let our_lc = our_ua.to_ascii_lowercase();
    let mut specific: Option<Vec<Rule>> = None;
    let mut wildcard: Option<Vec<Rule>> = None;
    for (uas, rules) in groups {
        if uas.iter().any(|ua| {
            let ua = ua.to_ascii_lowercase();
            ua != "*" && our_lc.contains(&ua)
        }) {
            specific = Some(match specific {
                Some(mut s) => {
                    s.extend(rules.clone());
                    s
                }
                None => rules.clone(),
            });
        }
        if uas.iter().any(|ua| ua == "*") {
            wildcard = Some(match wildcard {
                Some(mut w) => {
                    w.extend(rules.clone());
                    w
                }
                None => rules.clone(),
            });
        }
    }
    specific.or(wildcard).unwrap_or_default()
}

fn check(rules: &[Rule], path: &str) -> bool {
    // Longest-match wins; on tie, Allow beats Disallow.
    let mut best: Option<&Rule> = None;
    for rule in rules {
        if rule.path.is_empty() {
            // `Disallow:` (empty) means "nothing disallowed" → ignore for
            // matching purposes (longest-match), but a global Allow.
            if !rule.allow {
                continue;
            }
        }
        if path_matches(&rule.path, path) {
            best = Some(match best {
                None => rule,
                Some(prev) => {
                    if rule.path.len() > prev.path.len()
                        || (rule.path.len() == prev.path.len() && rule.allow && !prev.allow)
                    {
                        rule
                    } else {
                        prev
                    }
                }
            });
        }
    }
    match best {
        None => true,
        Some(r) => r.allow,
    }
}

fn path_matches(pattern: &str, path: &str) -> bool {
    // Support `*` (any run) and `$` (end-of-path). Both are very common.
    let anchored_end = pattern.ends_with('$');
    let pat = if anchored_end {
        &pattern[..pattern.len() - 1]
    } else {
        pattern
    };
    let parts: Vec<&str> = pat.split('*').collect();
    let mut cursor = 0usize;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if i == 0 {
            if !path[cursor..].starts_with(part) {
                return false;
            }
            cursor += part.len();
        } else {
            match path[cursor..].find(part) {
                Some(off) => cursor += off + part.len(),
                None => return false,
            }
        }
    }
    if anchored_end {
        cursor == path.len()
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_body_is_fully_allowed() {
        let cache = RobotsCache::new("MusanifCrawler");
        cache.put("example.com", "").await;
        let url: Url = "https://example.com/anything".parse().unwrap();
        assert!(cache.allows(&url).await.unwrap());
    }

    #[tokio::test]
    async fn wildcard_disallow_blocks() {
        let cache = RobotsCache::new("MusanifCrawler");
        cache
            .put(
                "example.com",
                "User-agent: *\nDisallow: /private/\n",
            )
            .await;
        assert!(
            !cache
                .allows(&"https://example.com/private/x".parse().unwrap())
                .await
                .unwrap()
        );
        assert!(
            cache
                .allows(&"https://example.com/public".parse().unwrap())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn specific_ua_beats_wildcard() {
        let cache = RobotsCache::new("MusanifCrawler");
        cache
            .put(
                "example.com",
                "User-agent: *\nDisallow: /\n\nUser-agent: MusanifCrawler\nAllow: /\n",
            )
            .await;
        assert!(
            cache
                .allows(&"https://example.com/x".parse().unwrap())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn longest_match_wins() {
        let cache = RobotsCache::new("MusanifCrawler");
        cache
            .put(
                "example.com",
                "User-agent: *\nDisallow: /a/\nAllow: /a/b/\n",
            )
            .await;
        assert!(
            !cache
                .allows(&"https://example.com/a/x".parse().unwrap())
                .await
                .unwrap()
        );
        assert!(
            cache
                .allows(&"https://example.com/a/b/x".parse().unwrap())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn end_anchor_works() {
        let cache = RobotsCache::new("MusanifCrawler");
        cache
            .put("example.com", "User-agent: *\nDisallow: /a$\n")
            .await;
        assert!(
            !cache
                .allows(&"https://example.com/a".parse().unwrap())
                .await
                .unwrap()
        );
        assert!(
            cache
                .allows(&"https://example.com/a/b".parse().unwrap())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn stale_entry_is_a_miss() {
        let mut cache = RobotsCache::new("MusanifCrawler");
        cache.ttl = ChronoDuration::zero();
        cache.put("example.com", "User-agent: *\nDisallow: /\n").await;
        // Fully allowed because the entry is stale and we treat
        // "no rules" as allowed (caller must re-fetch).
        assert!(
            cache
                .allows(&"https://example.com/x".parse().unwrap())
                .await
                .unwrap()
        );
    }
}
