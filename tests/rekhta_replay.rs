//! End-to-end replay of the rekhta `Source` against a mock HTTP
//! server. Exercises the full pipeline: listing → resolve → robots →
//! fetch → handoff, plus the PD allow-list gate.
//!
//! Requires the `rekhta` feature.

#![cfg(feature = "rekhta")]

use std::sync::Arc;
use std::time::Duration;

use merk_crawl::handoff::MemoryHandoff;
use merk_crawl::ratelimit::RateLimiter;
use merk_crawl::sources::rekhta::{PdAllowList, RekhtaSource};
use merk_crawl::store::{CrawlSourceRow, MemoryStore};
use merk_crawl::{Crawler, HttpClient, Query};

use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn fast_http() -> Arc<HttpClient> {
    let mut h = HttpClient::new().unwrap();
    h.limiter = RateLimiter::new(1000.0, 100.0, Duration::ZERO);
    Arc::new(h)
}

const LISTING: &str = r##"
<html><body>
<article class="book-card">
  <a class="book-link" href="/ebooks/diwan-e-ghalib">Open</a>
  <h3 class="book-title">Diwan-e-Ghalib</h3>
  <span class="book-author">Mirza Ghalib</span>
</article>
<article class="book-card">
  <a class="book-link" href="/ebooks/some-modern-book">Open</a>
  <h3 class="book-title">Modern Book</h3>
  <span class="book-author">Some Living Poet</span>
</article>
</body></html>
"##;

const DETAIL_GHALIB: &str = r##"
<html><body>
  <h1 class="book-title">Diwan-e-Ghalib</h1>
  <a class="author-link">Mirza Ghalib</a>
  <span class="book-year">Published in 1869</span>
  <img class="book-cover" src="/img/ghalib.jpg">
  <a class="download-pdf" href="/files/ghalib.pdf">Download</a>
</body></html>
"##;

#[tokio::test]
async fn ghalib_passes_modern_skipped() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/ebooks"))
        .respond_with(ResponseTemplate::new(200).set_body_string(LISTING))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/ebooks/diwan-e-ghalib"))
        .respond_with(ResponseTemplate::new(200).set_body_string(DETAIL_GHALIB))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/files/ghalib.pdf"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"%PDF-1.4\nfake".to_vec()))
        .mount(&server)
        .await;

    let http = fast_http();
    let src = Arc::new(
        RekhtaSource::new(http.clone())
            .with_base_url(server.uri())
            .with_listing_url(format!("{}/ebooks", server.uri()))
            .with_allow_list(PdAllowList::classic_urdu_default()),
    );

    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_rekhta".into(),
            kind: "rekhta".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;
    let handoff = Arc::new(MemoryHandoff::new());

    let crawler = Crawler::new(src, store.clone(), http, handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();

    assert_eq!(summary.candidates_seen, 2);
    assert_eq!(summary.targets_handed_off, 1);
    assert_eq!(summary.candidates_skipped, 1);

    let targets = store.list_targets().await;
    // One handed off (Ghalib), one skipped (modern living poet).
    let handed_off: Vec<_> = targets.iter().filter(|t| t.status == "handed_off").collect();
    let skipped: Vec<_> = targets.iter().filter(|t| t.status == "skipped").collect();
    assert_eq!(handed_off.len(), 1);
    assert_eq!(skipped.len(), 1);
    assert_eq!(handed_off[0].author_name_raw.as_deref(), Some("Mirza Ghalib"));
    assert_eq!(skipped[0].skip_reason.as_deref(), Some("not_public_domain"));

    let accepted = handoff.accepted();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].title_hint.as_deref(), Some("Diwan-e-Ghalib"));
    assert_eq!(accepted[0].author_hint.as_deref(), Some("Mirza Ghalib"));
}

#[tokio::test]
async fn detail_without_pdf_skips_with_no_pdf_reason() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/ebooks"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            r##"
            <article class="book-card">
              <a class="book-link" href="/ebooks/no-pdf">Open</a>
              <h3 class="book-title">PDFless</h3>
              <span class="book-author">Mirza Ghalib</span>
            </article>
            "##,
        ))
        .mount(&server)
        .await;
    // Detail page exists but has no .pdf link.
    Mock::given(method("GET"))
        .and(path("/ebooks/no-pdf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(
            r#"<html><body><h1 class="book-title">PDFless</h1><a class="author-link">Mirza Ghalib</a></body></html>"#,
        ))
        .mount(&server)
        .await;

    let http = fast_http();
    let src = Arc::new(
        RekhtaSource::new(http.clone())
            .with_base_url(server.uri())
            .with_listing_url(format!("{}/ebooks", server.uri())),
    );

    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_rekhta".into(),
            kind: "rekhta".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;
    let handoff = Arc::new(MemoryHandoff::new());
    let crawler = Crawler::new(src, store.clone(), http, handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();

    assert_eq!(summary.targets_handed_off, 0);
    assert_eq!(summary.candidates_skipped, 1);
    let t = &store.list_targets().await[0];
    assert_eq!(t.status, "skipped");
    assert_eq!(t.skip_reason.as_deref(), Some("no_pdf"));
}

#[tokio::test]
async fn robots_disallowed_listing_yields_zero_candidates() {
    let server = MockServer::start().await;
    // robots.txt explicitly forbids /ebooks.
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(
            ResponseTemplate::new(200).set_body_string("User-agent: *\nDisallow: /ebooks\n"),
        )
        .mount(&server)
        .await;
    // Wire the listing endpoint anyway — if our robots check fails to
    // honour the rule, we'd hit this and the test would notice via
    // the assertion below.
    Mock::given(method("GET"))
        .and(path("/ebooks"))
        .respond_with(ResponseTemplate::new(200).set_body_string(LISTING))
        .mount(&server)
        .await;

    let http = fast_http();
    let src = Arc::new(
        RekhtaSource::new(http.clone())
            .with_base_url(server.uri())
            .with_listing_url(format!("{}/ebooks", server.uri())),
    );
    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_rekhta".into(),
            kind: "rekhta".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;
    let handoff = Arc::new(MemoryHandoff::new());
    let crawler = Crawler::new(src, store, http, handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();
    assert_eq!(summary.candidates_seen, 0);
    assert_eq!(handoff.accepted().len(), 0);
}
