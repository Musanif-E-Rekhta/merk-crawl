//! Hand a downloaded PDF off to the existing merk ingestion pipeline.
//!
//! The crawler doesn't know how merk stores assets or creates jobs —
//! that's the merk service's business. Implementors here wrap the
//! existing `uploaded_asset` + `create_ingestion_job` flow so the
//! crawler stays a thin non-browser client of the same API a human
//! upload triggers.
//!
//! A `MemoryHandoff` is provided for tests.

use async_trait::async_trait;
use std::sync::Mutex;
use thiserror::Error;

pub type JobId = String;

#[derive(Debug, Error)]
pub enum HandoffError {
    #[error("blob store: {0}")]
    Blob(String),
    #[error("storage: {0}")]
    Storage(String),
    #[error("rejected by ingest: {0}")]
    Rejected(String),
}

pub struct HandoffAccept {
    pub target_id: String,
    pub title_hint: Option<String>,
    pub author_hint: Option<String>,
    pub language_hint: Option<String>,
    pub filename: String,
    pub pdf_bytes: Vec<u8>,
    pub sha256: String,
}

#[async_trait]
pub trait Handoff: Send + Sync {
    /// Persist the PDF to the configured blob store, create the
    /// `uploaded_asset` row, then create the `ingestion_job`. Returns
    /// the new `ingestion_job` id.
    async fn accept(&self, dto: HandoffAccept) -> Result<JobId, HandoffError>;
}

// ── In-memory test impl ─────────────────────────────────────────────────────

/// Records what was handed off, without writing anywhere. Returns
/// monotonically increasing job ids.
#[derive(Default)]
pub struct MemoryHandoff {
    inner: Mutex<MemoryHandoffState>,
}

#[derive(Default)]
struct MemoryHandoffState {
    next: u64,
    accepted: Vec<AcceptRecord>,
}

#[derive(Debug, Clone)]
pub struct AcceptRecord {
    pub job_id: JobId,
    pub target_id: String,
    pub filename: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub title_hint: Option<String>,
    pub author_hint: Option<String>,
}

impl MemoryHandoff {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn accepted(&self) -> Vec<AcceptRecord> {
        self.inner.lock().unwrap().accepted.clone()
    }
}

#[async_trait]
impl Handoff for MemoryHandoff {
    async fn accept(&self, dto: HandoffAccept) -> Result<JobId, HandoffError> {
        let mut state = self.inner.lock().unwrap();
        state.next += 1;
        let job_id = format!("job_{}", state.next);
        state.accepted.push(AcceptRecord {
            job_id: job_id.clone(),
            target_id: dto.target_id,
            filename: dto.filename,
            size_bytes: dto.pdf_bytes.len() as u64,
            sha256: dto.sha256,
            title_hint: dto.title_hint,
            author_hint: dto.author_hint,
        });
        Ok(job_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memory_handoff_assigns_ids() {
        let h = MemoryHandoff::new();
        let a = h
            .accept(HandoffAccept {
                target_id: "t1".into(),
                title_hint: Some("Diwan".into()),
                author_hint: Some("Ghalib".into()),
                language_hint: None,
                filename: "diwan.pdf".into(),
                pdf_bytes: b"%PDF-1.4\n".to_vec(),
                sha256: "abc".into(),
            })
            .await
            .unwrap();
        let b = h
            .accept(HandoffAccept {
                target_id: "t2".into(),
                title_hint: None,
                author_hint: None,
                language_hint: None,
                filename: "x.pdf".into(),
                pdf_bytes: vec![],
                sha256: "def".into(),
            })
            .await
            .unwrap();
        assert_ne!(a, b);
        assert_eq!(h.accepted().len(), 2);
    }
}
