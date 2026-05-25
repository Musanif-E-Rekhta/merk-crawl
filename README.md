# merk-crawl

Politeness-first crawler that discovers PDF books on external sources
(rekhta.org, archive.org, …) and hands them off to the existing
[`merk-ingest`](../merk-ingest) pipeline as if a human had uploaded
them.

The crawler is a **source**, not a stage. It never writes directly into
`book` / `chapter` / `author`. It produces the same artifact a human
dropping a PDF into the admin upload zone would — a stored blob plus a
created ingestion `job` row — and the existing 5-stage pipeline
(Upload → Process → Review → Edit → Publish) takes it from there.

See [`../docs/merk/crawler_rekhta_plan.md`](../docs/merk/crawler_rekhta_plan.md)
for the full design.

## Layout

- `lib.rs` — `Source` trait, `Crawler` orchestrator, `CrawlError`.
- `http.rs` — polite `reqwest` client (UA, conditional GET, retries).
- `robots.rs` — minimal `/robots.txt` parser + per-host cache.
- `ratelimit.rs` — per-host token bucket with jitter.
- `store.rs` — `CrawlStore` trait. Concrete SurrealDB impl lives in merk.
- `handoff.rs` — `Handoff` trait. Concrete impl in merk wraps the
  existing `uploaded_asset` + `create_ingestion_job` flow.
- `sources/fixture.rs` — filesystem-backed test source. Proves the
  orchestrator works end-to-end without ever touching the network.
- `sources/rekhta.rs` — the real one (Phase 3).
- `bin/merk_crawl.rs` — CLI behind the `cli` feature.

## Politeness defaults

These are baked into `HttpClient::new()` and not loosenable via config:

- `User-Agent: MusanifCrawler/0.1 (+https://github.com/Musanif-E-Rekhta)`
- Per-host concurrency cap: 2
- Per-host rate: 30 req/min, jittered
- Backoff: full-jitter exponential, cap 5 min, 6 attempts max
- `robots.txt` honored; cached per-host with a 24h TTL
- Conditional `GET` (`If-None-Match` / `If-Modified-Since`) when an
  existing `crawl_target` has the headers

## License

CC0-1.0
