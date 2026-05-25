//! Exercises the orchestrator against a mock HTTP server + in-memory
//! store and handoff. Proves Phase 1 wiring works without touching
//! a real database or external site.

use std::sync::Arc;
use std::time::Duration;

use merk_crawl::handoff::MemoryHandoff;
use merk_crawl::ratelimit::RateLimiter;
use merk_crawl::sources::fixture::{FixtureBook, manifest_in_memory};
use merk_crawl::store::{CrawlSourceRow, MemoryStore};
use merk_crawl::{Crawler, HttpClient, Query};

use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn loose_http_client() -> Arc<HttpClient> {
    // Speed the limiter way up so the test isn't slow. Politeness is
    // a production concern; this verifies *wiring*, not budgets.
    let mut http = HttpClient::new().unwrap();
    http.limiter = RateLimiter::new(1000.0, 100.0, Duration::ZERO);
    Arc::new(http)
}

#[tokio::test]
async fn happy_path_handoff() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/books/ghalib.pdf"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"%PDF-1.4\nfake".to_vec()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/books/iqbal.pdf"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"%PDF-1.4\nfake-2".to_vec()))
        .mount(&server)
        .await;

    let source = Arc::new(
        manifest_in_memory(
            ".",
            vec![
                FixtureBook {
                    source_url: "fixture://ghalib".into(),
                    title: Some("Diwan-e-Ghalib".into()),
                    author: Some("Mirza Ghalib".into()),
                    pdf_path: Some("books/ghalib.pdf".into()),
                    language: Some("ur".into()),
                    year: Some(1869),
                    skip: None,
                },
                FixtureBook {
                    source_url: "fixture://iqbal".into(),
                    title: Some("Bang-e-Dara".into()),
                    author: Some("Allama Iqbal".into()),
                    pdf_path: Some("books/iqbal.pdf".into()),
                    language: Some("ur".into()),
                    year: Some(1924),
                    skip: None,
                },
            ],
        )
        .with_pdf_base_url(server.uri()),
    );

    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_fixture".into(),
            kind: "fixture".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;

    let handoff = Arc::new(MemoryHandoff::new());
    let http = loose_http_client();

    let crawler = Crawler::new(source, store.clone(), http, handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();

    assert_eq!(summary.candidates_seen, 2);
    assert_eq!(summary.targets_handed_off, 2);
    assert_eq!(handoff.accepted().len(), 2);

    let targets = store.list_targets().await;
    assert_eq!(targets.len(), 2);
    assert!(targets.iter().all(|t| t.status == "handed_off"));
    assert!(targets[0].pdf_sha256.is_some());
}

#[tokio::test]
async fn skip_reasons_recorded() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .mount(&server)
        .await;

    let source = Arc::new(
        manifest_in_memory(
            ".",
            vec![
                FixtureBook {
                    source_url: "fixture://drm".into(),
                    title: Some("DRM book".into()),
                    author: None,
                    pdf_path: None,
                    language: None,
                    year: None,
                    skip: Some("drm".into()),
                },
                FixtureBook {
                    source_url: "fixture://no-pdf".into(),
                    title: Some("No PDF".into()),
                    author: None,
                    pdf_path: None,
                    language: None,
                    year: None,
                    skip: Some("no_pdf".into()),
                },
            ],
        )
        .with_pdf_base_url(server.uri()),
    );

    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_fixture".into(),
            kind: "fixture".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;

    let handoff = Arc::new(MemoryHandoff::new());
    let http = loose_http_client();
    let crawler = Crawler::new(source, store.clone(), http, handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();

    assert_eq!(summary.candidates_seen, 2);
    assert_eq!(summary.candidates_skipped, 2);
    assert_eq!(summary.targets_handed_off, 0);
    assert_eq!(handoff.accepted().len(), 0);

    let targets = store.list_targets().await;
    let reasons: Vec<_> = targets
        .iter()
        .filter_map(|t| t.skip_reason.clone())
        .collect();
    assert!(reasons.contains(&"drm".to_string()));
    assert!(reasons.contains(&"no_pdf".to_string()));
}

#[tokio::test]
async fn rerun_dedupes_by_source_url() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/robots.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_string(""))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/x.pdf"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"%PDF-1.4".to_vec()))
        .mount(&server)
        .await;

    let books = vec![FixtureBook {
        source_url: "fixture://x".into(),
        title: Some("X".into()),
        author: Some("Y".into()),
        pdf_path: Some("x.pdf".into()),
        language: Some("ur".into()),
        year: None,
        skip: None,
    }];

    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_fixture".into(),
            kind: "fixture".into(),
            base_url: server.uri(),
            enabled: true,
            paused: false,
        })
        .await;
    let handoff = Arc::new(MemoryHandoff::new());

    // First run: handoff happens.
    let src1 = Arc::new(manifest_in_memory(".", books.clone()).with_pdf_base_url(server.uri()));
    let c1 = Crawler::new(src1, store.clone(), loose_http_client(), handoff.clone());
    let s1 = c1.run(Query::default()).await.unwrap();
    assert_eq!(s1.targets_handed_off, 1);

    // Second run: dedup-1 hits; nothing new handed off.
    let src2 = Arc::new(manifest_in_memory(".", books).with_pdf_base_url(server.uri()));
    let c2 = Crawler::new(src2, store.clone(), loose_http_client(), handoff.clone());
    let s2 = c2.run(Query::default()).await.unwrap();
    assert_eq!(s2.targets_handed_off, 0);
    assert_eq!(s2.candidates_skipped, 1);
    assert_eq!(handoff.accepted().len(), 1);
}

#[tokio::test]
async fn paused_source_skips_run() {
    let server = MockServer::start().await;
    let store = Arc::new(MemoryStore::new());
    store
        .upsert_source(CrawlSourceRow {
            id: "src_fixture".into(),
            kind: "fixture".into(),
            base_url: server.uri(),
            enabled: true,
            paused: true,
        })
        .await;
    let source = Arc::new(
        manifest_in_memory(
            ".",
            vec![FixtureBook {
                source_url: "fixture://x".into(),
                title: None,
                author: None,
                pdf_path: None,
                language: None,
                year: None,
                skip: None,
            }],
        )
        .with_pdf_base_url(server.uri()),
    );
    let handoff = Arc::new(MemoryHandoff::new());
    let crawler = Crawler::new(source, store, loose_http_client(), handoff.clone());
    let summary = crawler.run(Query::default()).await.unwrap();
    assert_eq!(summary.candidates_seen, 0);
    assert_eq!(handoff.accepted().len(), 0);
}
