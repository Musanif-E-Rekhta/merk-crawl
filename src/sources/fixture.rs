//! Filesystem-backed `Source` for tests + offline development.
//!
//! Reads a JSON manifest and serves its rows as candidates / resolves.
//! No network. Exists so the orchestrator can be exercised end-to-end
//! before any real source is wired up.
//!
//! Manifest shape:
//!
//! ```json
//! {
//!   "books": [
//!     {
//!       "source_url": "fixture://books/1",
//!       "title": "Diwan-e-Ghalib",
//!       "author": "Mirza Ghalib",
//!       "pdf_path": "books/diwan.pdf",
//!       "language": "ur",
//!       "year": 1869,
//!       "skip": null
//!     },
//!     {
//!       "source_url": "fixture://books/2",
//!       "title": "Encrypted Book",
//!       "skip": "drm"
//!     }
//!   ]
//! }
//! ```

use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::fs;

use crate::{Candidate, Query, ResolveSkip, Resolved, Source};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct FixtureManifest {
    pub books: Vec<FixtureBook>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct FixtureBook {
    pub source_url: String,
    pub title: Option<String>,
    pub author: Option<String>,
    /// Relative path under the manifest's parent dir. Treated as a
    /// fake "PDF URL"; the source's `resolve` returns this rewritten
    /// into a `file://` URL so the crawler's `HttpClient` can fetch it.
    /// `HttpClient::fetch` does not accept file:// — the test wires a
    /// custom client. See the `tests/end_to_end.rs` integration test.
    pub pdf_path: Option<String>,
    pub language: Option<String>,
    pub year: Option<i32>,
    /// If set, `resolve` returns this skip reason instead of a Resolved.
    pub skip: Option<String>,
}

pub struct FixtureSource {
    pub root: PathBuf,
    pub manifest: FixtureManifest,
    /// Base URL prepended to each book's `pdf_path`. End-to-end tests
    /// set this to a local mock HTTP server; offline tests can leave
    /// it `None` and skip the fetch phase entirely.
    pub pdf_base_url: Option<String>,
}

impl FixtureSource {
    pub async fn load(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        let root = root.into();
        let manifest_path = root.join("manifest.json");
        let body = fs::read_to_string(&manifest_path).await?;
        let manifest: FixtureManifest = serde_json::from_str(&body)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(Self {
            root,
            manifest,
            pdf_base_url: None,
        })
    }

    pub fn with_pdf_base_url(mut self, url: impl Into<String>) -> Self {
        self.pdf_base_url = Some(url.into());
        self
    }

    fn pdf_url_for(&self, rel: &str) -> String {
        match &self.pdf_base_url {
            Some(base) => format!("{}/{}", base.trim_end_matches('/'), rel.trim_start_matches('/')),
            None => format!("file://{}", self.root.join(rel).display()),
        }
    }
}

#[async_trait]
impl Source for FixtureSource {
    fn id(&self) -> &'static str {
        "fixture"
    }

    async fn discover<'a>(&'a self, _q: &'a Query) -> BoxStream<'a, Candidate> {
        let candidates: Vec<Candidate> = self
            .manifest
            .books
            .iter()
            .map(|b| Candidate {
                source_url: b.source_url.clone(),
                title_raw: b.title.clone(),
                author_name_raw: b.author.clone(),
            })
            .collect();
        Box::pin(stream::iter(candidates))
    }

    async fn resolve(&self, c: &Candidate) -> Result<Resolved, ResolveSkip> {
        let book = self
            .manifest
            .books
            .iter()
            .find(|b| b.source_url == c.source_url)
            .ok_or(ResolveSkip::Other)?;
        if let Some(reason) = &book.skip {
            return Err(parse_skip(reason));
        }
        let pdf_url = match &book.pdf_path {
            Some(p) => self.pdf_url_for(p),
            None => return Err(ResolveSkip::NoPdf),
        };
        Ok(Resolved {
            source_url: book.source_url.clone(),
            pdf_url,
            title_raw: book.title.clone(),
            author_name_raw: book.author.clone(),
            language_hint: book.language.clone(),
            year_hint: book.year,
            isbn_hint: None,
            cover_url: None,
            hints_json: serde_json::json!({"source": "fixture"}),
        })
    }
}

fn parse_skip(s: &str) -> ResolveSkip {
    match s {
        "no_pdf" => ResolveSkip::NoPdf,
        "paywall" => ResolveSkip::Paywall,
        "not_public_domain" => ResolveSkip::NotPublicDomain,
        "robots_disallowed" => ResolveSkip::RobotsDisallowed,
        "already_imported" => ResolveSkip::AlreadyImported,
        "drm" => ResolveSkip::Drm,
        "unsupported_format" => ResolveSkip::UnsupportedFormat,
        _ => ResolveSkip::Other,
    }
}

/// Helper used by tests that don't want to write a real manifest file.
pub fn manifest_in_memory(root: impl Into<PathBuf>, books: Vec<FixtureBook>) -> FixtureSource {
    FixtureSource {
        root: root.into(),
        manifest: FixtureManifest { books },
        pdf_base_url: None,
    }
}

/// File-relative path resolver — exposed so test fixtures can be built
/// without re-parsing URLs.
pub fn pdf_path_in(root: &Path, rel: &str) -> PathBuf {
    root.join(rel)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use tempfile::TempDir;

    #[tokio::test]
    async fn load_and_discover() {
        let dir = TempDir::new().unwrap();
        let manifest = serde_json::json!({
            "books": [
                {"source_url": "fixture://1", "title": "A", "author": "X", "pdf_path": "a.pdf"},
                {"source_url": "fixture://2", "skip": "paywall"}
            ]
        });
        tokio::fs::write(dir.path().join("manifest.json"), manifest.to_string())
            .await
            .unwrap();
        let src = FixtureSource::load(dir.path()).await.unwrap();
        let q = Query::default();
        let cands: Vec<_> = src.discover(&q).await.collect().await;
        assert_eq!(cands.len(), 2);
        let r = src.resolve(&cands[0]).await.unwrap();
        assert_eq!(r.title_raw.as_deref(), Some("A"));
        assert!(matches!(
            src.resolve(&cands[1]).await,
            Err(ResolveSkip::Paywall)
        ));
    }
}
