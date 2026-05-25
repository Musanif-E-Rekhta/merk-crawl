//! Polite, pluggable crawler that feeds external PDFs into the merk
//! admin ingestion pipeline.
//!
//! The crawler is a **source**, not a stage. It walks an external site,
//! deduplicates against `crawl_target`, downloads each PDF through a
//! polite HTTP client, then hands the bytes off to a `Handoff` impl
//! that creates the same `uploaded_asset` + `ingestion_job` rows a
//! human upload would have produced.
//!
//! Nothing in this crate writes to `book` / `chapter` / `author` —
//! those are populated by the existing `merk-ingest` pipeline once a
//! human reviewer approves the resulting drafts.

pub mod handoff;
pub mod http;
pub mod ratelimit;
pub mod robots;
pub mod sources;
pub mod store;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use thiserror::Error;
use tracing::{info, instrument, warn};

pub use handoff::{Handoff, HandoffAccept, HandoffError, JobId};
pub use http::HttpClient;
pub use store::{
    CrawlRunId, CrawlSourceRow, CrawlStore, CrawlStoreError, CrawlTargetId, CrawlTargetRow,
    RecordDownloadedDto, RecordSkippedDto,
};

/// Stable, source-agnostic filter the operator hands to a crawl run.
/// Each `Source` interprets the fields it cares about and ignores the
/// rest. Stored verbatim into `crawl_run.query` so re-running is
/// reproducible.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Query {
    /// Free-text search; passed to the source's listing endpoint.
    pub q: Option<String>,
    /// Restrict to one or more author slugs/names (post-source-normalised).
    pub author_allow: Vec<String>,
    /// Restrict to one of the source's category labels.
    pub category: Option<String>,
    /// Maximum candidates to yield. `None` = walk to completion.
    pub max: Option<u32>,
    /// Optional opaque cursor — sources that resume from a checkpoint
    /// honour this; sources that don't ignore it.
    pub cursor: Option<String>,
}

/// Cheapest unit a listing page can yield. Resolved into a full
/// `Resolved` later (a separate HTTP roundtrip).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Candidate {
    /// Canonical URL of the source's detail page.
    pub source_url: String,
    /// Raw title from the listing — pre-normalisation.
    pub title_raw: Option<String>,
    /// Raw author name from the listing.
    pub author_name_raw: Option<String>,
}

/// Everything the orchestrator needs to actually download + hand off.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Resolved {
    pub source_url: String,
    pub pdf_url: String,
    pub title_raw: Option<String>,
    pub author_name_raw: Option<String>,
    pub language_hint: Option<String>,
    pub year_hint: Option<i32>,
    pub isbn_hint: Option<String>,
    pub cover_url: Option<String>,
    /// Anything else the source wants to preserve — written into
    /// `crawl_target.hints_json` verbatim.
    pub hints_json: serde_json::Value,
}

/// Why a candidate was skipped. Enumerated for skip-rate metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolveSkip {
    NoPdf,
    Paywall,
    NotPublicDomain,
    RobotsDisallowed,
    AlreadyImported,
    Drm,
    UnsupportedFormat,
    Other,
}

impl ResolveSkip {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoPdf => "no_pdf",
            Self::Paywall => "paywall",
            Self::NotPublicDomain => "not_public_domain",
            Self::RobotsDisallowed => "robots_disallowed",
            Self::AlreadyImported => "already_imported",
            Self::Drm => "drm",
            Self::UnsupportedFormat => "unsupported_format",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Error)]
pub enum CrawlError {
    #[error("source returned no row for kind {0}")]
    UnknownSource(String),
    #[error("source is paused")]
    SourcePaused,
    #[error("store: {0}")]
    Store(#[from] CrawlStoreError),
    #[error("handoff: {0}")]
    Handoff(#[from] HandoffError),
    #[error("http: {0}")]
    Http(#[from] crate::http::HttpError),
    #[error("robots: {0}")]
    Robots(#[from] crate::robots::RobotsError),
    #[error("source error: {0}")]
    Source(String),
}

/// One row of provenance for a finished run.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct CrawlRunSummary {
    pub run_id: CrawlRunId,
    pub candidates_seen: u32,
    pub candidates_skipped: u32,
    pub targets_downloaded: u32,
    pub targets_handed_off: u32,
    pub finished_at: Option<DateTime<Utc>>,
}

/// A source — the only thing that varies between sites.
#[async_trait]
pub trait Source: Send + Sync {
    /// Stable identifier — written into `crawl_source.kind`. Never changes.
    fn id(&self) -> &'static str;

    /// Yield candidates for the given query. Sources paginate
    /// internally; the stream ends when the source is exhausted.
    async fn discover<'a>(&'a self, q: &'a Query) -> BoxStream<'a, Candidate>;

    /// Resolve one candidate. Returns `Err(ResolveSkip)` if the
    /// candidate is not eligible (paywalled, no PDF, non-PD).
    async fn resolve(&self, c: &Candidate) -> Result<Resolved, ResolveSkip>;
}

/// The orchestrator. Wires a `Source` together with a polite HTTP
/// client, the dedup store, and a handoff. One instance per
/// (source × store) — the binary builds several when it has several
/// sources configured. Cheap to clone (all fields are `Arc`).
#[derive(Clone)]
pub struct Crawler {
    pub source: Arc<dyn Source>,
    pub store: Arc<dyn CrawlStore>,
    pub http: Arc<HttpClient>,
    pub handoff: Arc<dyn Handoff>,
}

impl Crawler {
    pub fn new(
        source: Arc<dyn Source>,
        store: Arc<dyn CrawlStore>,
        http: Arc<HttpClient>,
        handoff: Arc<dyn Handoff>,
    ) -> Self {
        Self {
            source,
            store,
            http,
            handoff,
        }
    }

    /// Walk `source` with `query` to completion. Records a `crawl_run`
    /// row, downloads + hands off each eligible PDF, returns the
    /// summary. Errors per-candidate are recorded and skipped; one
    /// bad book never kills the run.
    ///
    /// Use this from tests and the CLI when you want a synchronous
    /// result. For the GraphQL `startCrawlRun` mutation (which has to
    /// return the run id immediately and let the rest happen in the
    /// background), use [`Crawler::launch`].
    #[instrument(skip(self, query), fields(source = %self.source.id()))]
    pub async fn run(&self, query: Query) -> Result<CrawlRunSummary, CrawlError> {
        let source_row = self
            .store
            .find_source_by_kind(self.source.id())
            .await?
            .ok_or_else(|| CrawlError::UnknownSource(self.source.id().to_string()))?;

        if source_row.paused {
            info!("source paused; nothing to do");
            return Ok(CrawlRunSummary::default());
        }

        let run_id = self.store.start_run(&source_row.id, &query).await?;
        info!(%run_id, "crawl run started");
        self.walk(&source_row.id, &run_id, query).await
    }

    /// Start a run and return its id immediately; do the rest of the
    /// work in a background `tokio` task. Errors during the
    /// background walk are recorded on the `crawl_run` row but never
    /// bubble up here.
    ///
    /// Returns `Err(CrawlError::SourcePaused)` if the source is paused
    /// — caller's intent was to start a run, so failing loudly beats
    /// silently no-opping.
    pub async fn launch(&self, query: Query) -> Result<CrawlRunId, CrawlError> {
        let source_row = self
            .store
            .find_source_by_kind(self.source.id())
            .await?
            .ok_or_else(|| CrawlError::UnknownSource(self.source.id().to_string()))?;
        if source_row.paused {
            return Err(CrawlError::SourcePaused);
        }
        let run_id = self.store.start_run(&source_row.id, &query).await?;
        info!(%run_id, "crawl run launched");

        let me = self.clone();
        let rid = run_id.clone();
        let sid = source_row.id.clone();
        tokio::spawn(async move {
            if let Err(e) = me.walk(&sid, &rid, query).await {
                warn!(?e, run_id = %rid, "crawl walk failed");
                let _ = me.store.finish_run(&rid, "failed").await;
            }
        });
        Ok(run_id)
    }

    /// Internal walk over the candidate stream. Both `run` and
    /// `launch` route through here once the `crawl_run` row exists.
    async fn walk(
        &self,
        source_id: &str,
        run_id: &str,
        query: Query,
    ) -> Result<CrawlRunSummary, CrawlError> {
        let mut summary = CrawlRunSummary {
            run_id: run_id.to_string(),
            ..Default::default()
        };

        let mut stream = self.source.discover(&query).await;
        use futures::StreamExt;
        while let Some(candidate) = stream.next().await {
            summary.candidates_seen += 1;

            // Honour pause flag at every iteration so admin pause
            // drains in-flight work without race.
            if self
                .store
                .find_source_by_kind(self.source.id())
                .await?
                .map(|s| s.paused)
                .unwrap_or(false)
            {
                info!("source paused mid-run; draining");
                break;
            }

            if let Some(cap) = query.max
                && summary.candidates_seen > cap
            {
                break;
            }

            match self.process_one(source_id, &candidate).await {
                Ok(ProcessOutcome::Skipped(_)) => summary.candidates_skipped += 1,
                Ok(ProcessOutcome::Downloaded) => summary.targets_downloaded += 1,
                Ok(ProcessOutcome::HandedOff) => {
                    summary.targets_downloaded += 1;
                    summary.targets_handed_off += 1;
                }
                Err(e) => {
                    warn!(?e, source_url = %candidate.source_url, "candidate failed");
                    summary.candidates_skipped += 1;
                }
            }

            self.store
                .checkpoint_run(run_id, &summary, &candidate.source_url)
                .await?;
        }

        let finished_at = self.store.finish_run(run_id, "completed").await?;
        summary.finished_at = Some(finished_at);
        info!(
            seen = summary.candidates_seen,
            skipped = summary.candidates_skipped,
            handed_off = summary.targets_handed_off,
            "crawl run completed"
        );
        Ok(summary)
    }

    async fn process_one(
        &self,
        source_id: &str,
        candidate: &Candidate,
    ) -> Result<ProcessOutcome, CrawlError> {
        // Dedup-1: source_url
        if let Some(existing) = self
            .store
            .find_target_by_source_url(source_id, &candidate.source_url)
            .await?
            && matches!(existing.status.as_str(), "downloaded" | "handed_off")
        {
            return Ok(ProcessOutcome::Skipped(ResolveSkip::AlreadyImported));
        }

        // Resolve
        let resolved = match self.source.resolve(candidate).await {
            Ok(r) => r,
            Err(skip) => {
                self.store
                    .record_skipped(RecordSkippedDto {
                        source_id: source_id.into(),
                        candidate: candidate.clone(),
                        reason: skip,
                    })
                    .await?;
                return Ok(ProcessOutcome::Skipped(skip));
            }
        };

        // Robots
        if !self.http.robots_allows(&resolved.pdf_url).await? {
            self.store
                .record_skipped(RecordSkippedDto {
                    source_id: source_id.into(),
                    candidate: candidate.clone(),
                    reason: ResolveSkip::RobotsDisallowed,
                })
                .await?;
            return Ok(ProcessOutcome::Skipped(ResolveSkip::RobotsDisallowed));
        }

        // Fetch
        let fetched = self.http.fetch(&resolved.pdf_url).await?;

        // Dedup-2: sha
        if let Some(existing) = self.store.find_target_by_sha256(&fetched.sha256).await?
            && matches!(existing.status.as_str(), "downloaded" | "handed_off")
        {
            self.store
                .record_skipped(RecordSkippedDto {
                    source_id: source_id.into(),
                    candidate: candidate.clone(),
                    reason: ResolveSkip::AlreadyImported,
                })
                .await?;
            return Ok(ProcessOutcome::Skipped(ResolveSkip::AlreadyImported));
        }

        let target_id = self
            .store
            .record_downloaded(RecordDownloadedDto {
                source_id: source_id.into(),
                candidate: candidate.clone(),
                resolved: resolved.clone(),
                sha256: fetched.sha256.clone(),
                etag: fetched.etag.clone(),
                last_modified: fetched.last_modified,
                size_bytes: fetched.bytes.len() as i64,
            })
            .await?;

        // Handoff. If this fails we leave the target in `downloaded`
        // status and an admin must `requeueCrawlTarget` it.
        let accept = HandoffAccept {
            target_id: target_id.clone(),
            title_hint: resolved.title_raw.clone(),
            author_hint: resolved.author_name_raw.clone(),
            language_hint: resolved.language_hint.clone(),
            filename: pdf_filename_for(&resolved),
            pdf_bytes: fetched.bytes,
            sha256: fetched.sha256,
        };
        let job_id = self.handoff.accept(accept).await?;

        self.store
            .record_handed_off(&target_id, &job_id)
            .await?;

        Ok(ProcessOutcome::HandedOff)
    }
}

enum ProcessOutcome {
    #[allow(dead_code)]
    Skipped(ResolveSkip),
    #[allow(dead_code)]
    Downloaded,
    HandedOff,
}

fn pdf_filename_for(r: &Resolved) -> String {
    // Author + title → safe filename; fall back to the URL tail.
    let stem: String = match (&r.author_name_raw, &r.title_raw) {
        (Some(a), Some(t)) => format!("{a} — {t}"),
        (None, Some(t)) => t.clone(),
        (Some(a), None) => a.clone(),
        (None, None) => r
            .pdf_url
            .rsplit('/')
            .next()
            .unwrap_or("download")
            .trim_end_matches(".pdf")
            .to_string(),
    };
    let safe: String = stem
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, ' ' | '-' | '_' | '—') {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{}.pdf", safe.trim())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pdf_filename_for_handles_unicode() {
        let r = Resolved {
            source_url: "https://x".into(),
            pdf_url: "https://x/a.pdf".into(),
            title_raw: Some("دیوانِ غالب".into()),
            author_name_raw: Some("Mirza Ghalib".into()),
            language_hint: None,
            year_hint: None,
            isbn_hint: None,
            cover_url: None,
            hints_json: serde_json::Value::Null,
        };
        // Unicode letters are alphanumeric, so the diwan stays.
        let name = pdf_filename_for(&r);
        assert!(name.contains("Mirza Ghalib"));
        assert!(name.ends_with(".pdf"));
    }

    #[test]
    fn pdf_filename_for_falls_back_to_url_tail() {
        let r = Resolved {
            source_url: "https://x/page".into(),
            pdf_url: "https://x/files/abc123.pdf".into(),
            title_raw: None,
            author_name_raw: None,
            language_hint: None,
            year_hint: None,
            isbn_hint: None,
            cover_url: None,
            hints_json: serde_json::Value::Null,
        };
        assert_eq!(pdf_filename_for(&r), "abc123.pdf");
    }

    #[test]
    fn resolve_skip_strings_are_stable() {
        assert_eq!(ResolveSkip::NoPdf.as_str(), "no_pdf");
        assert_eq!(ResolveSkip::AlreadyImported.as_str(), "already_imported");
    }
}
