//! Persistence interface for the crawler.
//!
//! Implementors back the `crawl_source` / `crawl_run` / `crawl_target`
//! tables. An in-memory `MemoryStore` is provided for tests so the
//! orchestrator can be exercised without a database.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;
use tokio::sync::Mutex;

use crate::{Candidate, CrawlRunSummary, Query, ResolveSkip, Resolved};

pub type CrawlRunId = String;
pub type CrawlTargetId = String;

#[derive(Debug, Error)]
pub enum CrawlStoreError {
    #[error("storage: {0}")]
    Storage(String),
    #[error("not found: {0}")]
    NotFound(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrawlSourceRow {
    pub id: String,
    pub kind: String,
    pub base_url: String,
    pub enabled: bool,
    pub paused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrawlTargetRow {
    pub id: CrawlTargetId,
    pub source_id: String,
    pub source_url: String,
    pub pdf_url: Option<String>,
    pub pdf_sha256: Option<String>,
    pub title_raw: Option<String>,
    pub author_name_raw: Option<String>,
    pub status: String,
    pub skip_reason: Option<String>,
    pub ingest_job: Option<String>,
    pub book: Option<String>,
    pub takedown_at: Option<DateTime<Utc>>,
    pub attempts: i64,
}

pub struct RecordSkippedDto {
    pub source_id: String,
    pub candidate: Candidate,
    pub reason: ResolveSkip,
}

pub struct RecordDownloadedDto {
    pub source_id: String,
    pub candidate: Candidate,
    pub resolved: Resolved,
    pub sha256: String,
    pub etag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
    pub size_bytes: i64,
}

#[async_trait]
pub trait CrawlStore: Send + Sync {
    async fn find_source_by_kind(
        &self,
        kind: &str,
    ) -> Result<Option<CrawlSourceRow>, CrawlStoreError>;

    /// Insert a new run row; return its id.
    async fn start_run(
        &self,
        source_id: &str,
        query: &Query,
    ) -> Result<CrawlRunId, CrawlStoreError>;

    /// Mark a run finished. Returns `finished_at`.
    async fn finish_run(
        &self,
        run_id: &str,
        status: &str,
    ) -> Result<DateTime<Utc>, CrawlStoreError>;

    /// Persist run progress + an opaque resume cursor (the last
    /// `source_url` seen).
    async fn checkpoint_run(
        &self,
        run_id: &str,
        summary: &CrawlRunSummary,
        last_source_url: &str,
    ) -> Result<(), CrawlStoreError>;

    /// Dedup key 1.
    async fn find_target_by_source_url(
        &self,
        source_id: &str,
        source_url: &str,
    ) -> Result<Option<CrawlTargetRow>, CrawlStoreError>;

    /// Dedup key 2 (cross-source — sha is globally unique).
    async fn find_target_by_sha256(
        &self,
        sha: &str,
    ) -> Result<Option<CrawlTargetRow>, CrawlStoreError>;

    async fn record_skipped(
        &self,
        dto: RecordSkippedDto,
    ) -> Result<CrawlTargetId, CrawlStoreError>;

    async fn record_downloaded(
        &self,
        dto: RecordDownloadedDto,
    ) -> Result<CrawlTargetId, CrawlStoreError>;

    async fn record_handed_off(
        &self,
        target_id: &str,
        job_id: &str,
    ) -> Result<(), CrawlStoreError>;
}

// ── In-memory test impl ─────────────────────────────────────────────────────

/// Volatile, in-memory store for tests + the fixture source. Not durable.
#[derive(Default)]
pub struct MemoryStore {
    inner: Mutex<MemoryInner>,
}

#[derive(Default)]
struct MemoryInner {
    sources: HashMap<String, CrawlSourceRow>,
    runs: HashMap<String, MemoryRun>,
    targets: Vec<CrawlTargetRow>,
    next_id: u64,
}

struct MemoryRun {
    #[allow(dead_code)]
    source_id: String,
    started_at: DateTime<Utc>,
    status: String,
    last_summary: Option<CrawlRunSummary>,
    last_cursor: Option<String>,
    finished_at: Option<DateTime<Utc>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seed a source row; the orchestrator's first action is to look one up.
    pub async fn upsert_source(&self, row: CrawlSourceRow) {
        let mut inner = self.inner.lock().await;
        inner.sources.insert(row.kind.clone(), row);
    }

    pub async fn set_paused(&self, kind: &str, paused: bool) {
        let mut inner = self.inner.lock().await;
        if let Some(row) = inner.sources.get_mut(kind) {
            row.paused = paused;
        }
    }

    pub async fn list_targets(&self) -> Vec<CrawlTargetRow> {
        self.inner.lock().await.targets.clone()
    }
}

impl MemoryInner {
    fn fresh_id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}_{}", self.next_id)
    }
}

#[async_trait]
impl CrawlStore for MemoryStore {
    async fn find_source_by_kind(
        &self,
        kind: &str,
    ) -> Result<Option<CrawlSourceRow>, CrawlStoreError> {
        Ok(self.inner.lock().await.sources.get(kind).cloned())
    }

    async fn start_run(
        &self,
        source_id: &str,
        _query: &Query,
    ) -> Result<CrawlRunId, CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let id = inner.fresh_id("run");
        inner.runs.insert(
            id.clone(),
            MemoryRun {
                source_id: source_id.into(),
                started_at: Utc::now(),
                status: "running".into(),
                last_summary: None,
                last_cursor: None,
                finished_at: None,
            },
        );
        Ok(id)
    }

    async fn finish_run(
        &self,
        run_id: &str,
        status: &str,
    ) -> Result<DateTime<Utc>, CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let run = inner
            .runs
            .get_mut(run_id)
            .ok_or_else(|| CrawlStoreError::NotFound(run_id.into()))?;
        run.status = status.into();
        let now = Utc::now();
        run.finished_at = Some(now);
        let _ = run.started_at; // suppress unused warning in tests
        Ok(now)
    }

    async fn checkpoint_run(
        &self,
        run_id: &str,
        summary: &CrawlRunSummary,
        last_source_url: &str,
    ) -> Result<(), CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let run = inner
            .runs
            .get_mut(run_id)
            .ok_or_else(|| CrawlStoreError::NotFound(run_id.into()))?;
        run.last_summary = Some(summary.clone());
        run.last_cursor = Some(last_source_url.into());
        Ok(())
    }

    async fn find_target_by_source_url(
        &self,
        source_id: &str,
        source_url: &str,
    ) -> Result<Option<CrawlTargetRow>, CrawlStoreError> {
        Ok(self
            .inner
            .lock()
            .await
            .targets
            .iter()
            .find(|t| t.source_id == source_id && t.source_url == source_url)
            .cloned())
    }

    async fn find_target_by_sha256(
        &self,
        sha: &str,
    ) -> Result<Option<CrawlTargetRow>, CrawlStoreError> {
        Ok(self
            .inner
            .lock()
            .await
            .targets
            .iter()
            .find(|t| t.pdf_sha256.as_deref() == Some(sha))
            .cloned())
    }

    async fn record_skipped(
        &self,
        dto: RecordSkippedDto,
    ) -> Result<CrawlTargetId, CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let id = inner.fresh_id("target");
        inner.targets.push(CrawlTargetRow {
            id: id.clone(),
            source_id: dto.source_id,
            source_url: dto.candidate.source_url,
            pdf_url: None,
            pdf_sha256: None,
            title_raw: dto.candidate.title_raw,
            author_name_raw: dto.candidate.author_name_raw,
            status: "skipped".into(),
            skip_reason: Some(dto.reason.as_str().into()),
            ingest_job: None,
            book: None,
            takedown_at: None,
            attempts: 1,
        });
        Ok(id)
    }

    async fn record_downloaded(
        &self,
        dto: RecordDownloadedDto,
    ) -> Result<CrawlTargetId, CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let id = inner.fresh_id("target");
        inner.targets.push(CrawlTargetRow {
            id: id.clone(),
            source_id: dto.source_id,
            source_url: dto.resolved.source_url,
            pdf_url: Some(dto.resolved.pdf_url),
            pdf_sha256: Some(dto.sha256),
            title_raw: dto.resolved.title_raw,
            author_name_raw: dto.resolved.author_name_raw,
            status: "downloaded".into(),
            skip_reason: None,
            ingest_job: None,
            book: None,
            takedown_at: None,
            attempts: 1,
        });
        Ok(id)
    }

    async fn record_handed_off(
        &self,
        target_id: &str,
        job_id: &str,
    ) -> Result<(), CrawlStoreError> {
        let mut inner = self.inner.lock().await;
        let row = inner
            .targets
            .iter_mut()
            .find(|t| t.id == target_id)
            .ok_or_else(|| CrawlStoreError::NotFound(target_id.into()))?;
        row.status = "handed_off".into();
        row.ingest_job = Some(job_id.into());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_store_seeds_and_finds_source() {
        let store = MemoryStore::new();
        store
            .upsert_source(CrawlSourceRow {
                id: "src_1".into(),
                kind: "rekhta".into(),
                base_url: "https://rekhta.org".into(),
                enabled: true,
                paused: false,
            })
            .await;
        let got = store.find_source_by_kind("rekhta").await.unwrap();
        assert!(got.is_some());
        assert_eq!(got.unwrap().base_url, "https://rekhta.org");
    }

    #[tokio::test]
    async fn dedup_lookups_work() {
        let store = MemoryStore::new();
        let _id = store
            .record_downloaded(RecordDownloadedDto {
                source_id: "src_1".into(),
                candidate: Candidate {
                    source_url: "https://rekhta.org/books/1".into(),
                    title_raw: Some("Diwan".into()),
                    author_name_raw: Some("Ghalib".into()),
                },
                resolved: Resolved {
                    source_url: "https://rekhta.org/books/1".into(),
                    pdf_url: "https://cdn.rekhta.org/1.pdf".into(),
                    title_raw: Some("Diwan".into()),
                    author_name_raw: Some("Ghalib".into()),
                    language_hint: Some("ur".into()),
                    year_hint: None,
                    isbn_hint: None,
                    cover_url: None,
                    hints_json: serde_json::Value::Null,
                },
                sha256: "deadbeef".into(),
                etag: None,
                last_modified: None,
                size_bytes: 12,
            })
            .await
            .unwrap();
        assert!(
            store
                .find_target_by_source_url("src_1", "https://rekhta.org/books/1")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .find_target_by_sha256("deadbeef")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .find_target_by_sha256("missing")
                .await
                .unwrap()
                .is_none()
        );
    }
}
