//! `Source` impl for **rekhta.org**.
//!
//! ⚠️ **Phase 0 gate** (see `docs/merk/crawler_rekhta_plan.md` §0):
//! before running this against the live site, confirm robots.txt
//! posture, ToS compatibility, the PD allow-list for our jurisdiction,
//! and the takedown SLA.
//!
//! ## Pipeline
//!
//! 1. **discover** — walk a listing URL (a poet page, or `/ebooks`),
//!    parse book cards out of the HTML, yield `Candidate`s.
//! 2. **resolve** — fetch the book's detail page, extract a PDF URL,
//!    apply the PD allow-list. Anything not on the allow-list is
//!    rejected with `ResolveSkip::NotPublicDomain`.
//!
//! ## Selectors are versioned
//!
//! Selectors live in `SELECTORS` so HTML drift on rekhta's side is one
//! place to fix. Each parser also runs a sanity check at the end and
//! returns `None` (logged) when its expected selectors match zero
//! elements — these are the signals that the source has reskinned and
//! the parser needs updating.

use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use scraper::{Html, Selector};
use serde::Deserialize;
use std::collections::HashSet;
use std::sync::Arc;
use thiserror::Error;
use tracing::{debug, warn};
use url::Url;

use crate::http::HttpClient;
use crate::{Candidate, Query, ResolveSkip, Resolved, Source};

pub const REKHTA_BASE_URL: &str = "https://www.rekhta.org";

/// Selectors that point at the rekhta DOM. Updating one of these is
/// the maintenance path when rekhta reskins.
struct Selectors {
    listing_card: Selector,
    listing_title: Selector,
    listing_author: Selector,
    listing_link: Selector,
    detail_title: Selector,
    detail_author: Selector,
    detail_pdf_link: Selector,
    detail_year: Selector,
    detail_cover: Selector,
}

impl Selectors {
    fn build() -> Self {
        // `Selector::parse` panics on bad input — but these are
        // literals, so the panic is at compile-time of test-time, not
        // user-time.
        Self {
            listing_card: Selector::parse("article.book-card, li.book-card, div.book-card")
                .unwrap(),
            listing_title: Selector::parse(".book-title, h3.book-title, a.book-title").unwrap(),
            listing_author: Selector::parse(".book-author, .author-name").unwrap(),
            listing_link: Selector::parse("a.book-link, a[href*='/ebooks/']").unwrap(),
            detail_title: Selector::parse("h1.book-title, h1[itemprop='name']").unwrap(),
            detail_author: Selector::parse("a.author-link, [itemprop='author'] a").unwrap(),
            detail_pdf_link: Selector::parse(
                "a.download-pdf, a[href$='.pdf'], a[download][href*='.pdf']",
            )
            .unwrap(),
            detail_year: Selector::parse(".book-year, [itemprop='datePublished']").unwrap(),
            detail_cover: Selector::parse(
                "img.book-cover, img[itemprop='image'], meta[property='og:image']",
            )
            .unwrap(),
        }
    }
}

#[derive(Debug, Error)]
pub enum RekhtaParseError {
    #[error("listing yielded zero cards — selector drift?")]
    EmptyListing,
}

// ── Public-domain allow-list ─────────────────────────────────────────────────

/// Slugified author names that are eligible for download.
///
/// Lookup is by the slugified `author_name_raw` from the listing
/// card. Aliases are listed separately (Ghalib's full name vs.
/// just "ghalib") so the §0 gate doesn't accidentally exclude
/// either form.
#[derive(Clone)]
pub struct PdAllowList {
    slugs: HashSet<String>,
}

impl PdAllowList {
    pub fn from_slugs(slugs: impl IntoIterator<Item = String>) -> Self {
        Self {
            slugs: slugs.into_iter().collect(),
        }
    }

    pub fn contains(&self, slug: &str) -> bool {
        self.slugs.contains(slug)
    }

    /// Default classic Urdu/Hindi public-domain poets shipped in this
    /// crate. Override at construction with `from_slugs(...)` to honour
    /// your jurisdiction's actual PD horizon — see plan §0 and §14.
    pub fn classic_urdu_default() -> Self {
        Self::from_slugs(
            [
                "mirza-ghalib",
                "ghalib",
                "mir-taqi-mir",
                "mir",
                "allama-iqbal",
                "iqbal",
                "muhammad-iqbal",
                "daagh-dehlvi",
                "daagh",
                "ibrahim-zauq",
                "zauq",
                "momin-khan-momin",
                "momin",
                "wali-mohammad-wali",
                "wali",
                "wali-dakhani",
                "mushafi-ghulam-hamdani",
                "mushafi",
                "amir-khusrau",
                "khusrau",
                "khwaja-mir-dard",
                "mir-dard",
                "nazeer-akbarabadi",
                "nazeer",
            ]
            .into_iter()
            .map(String::from),
        )
    }
}

/// Lowercase, strip honorifics, replace runs of non-alphanumeric with
/// '-', trim leading/trailing '-'.
pub fn slugify_author(name: &str) -> String {
    let lc = name.to_lowercase();
    // Strip a small set of common Urdu/Hindi honorifics + titles.
    // This is intentionally conservative — false positives reduce
    // matches, false negatives are corrected by adding aliases.
    let stripped = lc
        .replace("mirza ", "")
        .replace("maulana ", "")
        .replace("maulvi ", "")
        .replace("hakeem ", "")
        .replace("hakim ", "")
        .replace("khwaja ", "")
        .replace("nawab ", "")
        .replace("janab ", "")
        .replace("syed ", "")
        .replace("sayyid ", "")
        .replace("shaikh ", "")
        .replace("sheikh ", "");
    let mut out = String::with_capacity(stripped.len());
    let mut last_dash = true;
    for ch in stripped.chars() {
        if ch.is_alphanumeric() {
            out.push(ch);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

// ── Source impl ──────────────────────────────────────────────────────────────

/// `Source` for rekhta.org. Built once per crawl run; cheap to clone.
#[derive(Clone)]
pub struct RekhtaSource {
    pub http: Arc<HttpClient>,
    pub base_url: String,
    pub allow_list: Arc<PdAllowList>,
    /// Optional starting listing URL. If `None`, `discover` reads
    /// `Query::category` ("books", "poet/<slug>") and falls back to
    /// the e-book index.
    pub listing_url: Option<String>,
}

impl RekhtaSource {
    pub fn new(http: Arc<HttpClient>) -> Self {
        Self {
            http,
            base_url: REKHTA_BASE_URL.into(),
            allow_list: Arc::new(PdAllowList::classic_urdu_default()),
            listing_url: None,
        }
    }

    pub fn with_base_url(mut self, base: impl Into<String>) -> Self {
        self.base_url = base.into();
        self
    }

    pub fn with_allow_list(mut self, list: PdAllowList) -> Self {
        self.allow_list = Arc::new(list);
        self
    }

    pub fn with_listing_url(mut self, url: impl Into<String>) -> Self {
        self.listing_url = Some(url.into());
        self
    }

    fn resolve_listing_url(&self, q: &Query) -> String {
        if let Some(u) = &self.listing_url {
            return u.clone();
        }
        let base = self.base_url.trim_end_matches('/');
        match q.category.as_deref() {
            Some(cat) if !cat.is_empty() => format!("{base}/{}", cat.trim_start_matches('/')),
            _ => format!("{base}/ebooks"),
        }
    }
}

/// Parse a listing page into candidates. Pure function — exposed for
/// unit tests + a future "smoke" CLI subcommand.
pub fn parse_listing(
    base_url: &str,
    html: &str,
) -> Result<Vec<Candidate>, RekhtaParseError> {
    let sels = Selectors::build();
    let doc = Html::parse_document(html);
    let mut out: Vec<Candidate> = Vec::new();
    for card in doc.select(&sels.listing_card) {
        let link = card
            .select(&sels.listing_link)
            .next()
            .and_then(|a| a.value().attr("href"))
            .map(str::to_string);
        let source_url = match link {
            Some(href) => absolutize(base_url, &href),
            None => continue,
        };
        let title = card
            .select(&sels.listing_title)
            .next()
            .map(|n| text_of(&n));
        let author = card
            .select(&sels.listing_author)
            .next()
            .map(|n| text_of(&n));
        out.push(Candidate {
            source_url,
            title_raw: title,
            author_name_raw: author,
        });
    }
    if out.is_empty() {
        return Err(RekhtaParseError::EmptyListing);
    }
    Ok(out)
}

/// Detail-page parser. Returns `None` when the page lacks a PDF link
/// (caller should map to `ResolveSkip::NoPdf`).
pub fn parse_detail(base_url: &str, source_url: &str, html: &str) -> Option<RekhtaDetail> {
    let sels = Selectors::build();
    let doc = Html::parse_document(html);
    let pdf_href = doc
        .select(&sels.detail_pdf_link)
        .find_map(|a| a.value().attr("href").map(str::to_string))?;
    let pdf_url = absolutize(base_url, &pdf_href);

    let title = doc.select(&sels.detail_title).next().map(|n| text_of(&n));
    let author = doc.select(&sels.detail_author).next().map(|n| text_of(&n));
    let year = doc
        .select(&sels.detail_year)
        .next()
        .and_then(|n| {
            let t = text_of(&n);
            // Pull a 4-digit year out of whatever text we got.
            t.split(|c: char| !c.is_ascii_digit())
                .find(|s| s.len() == 4)
                .and_then(|s| s.parse::<i32>().ok())
        });
    let cover = doc.select(&sels.detail_cover).next().and_then(|n| {
        n.value()
            .attr("src")
            .or_else(|| n.value().attr("content"))
            .map(|s| absolutize(base_url, s))
    });

    Some(RekhtaDetail {
        source_url: source_url.to_string(),
        pdf_url,
        title,
        author,
        year,
        cover,
    })
}

/// Output of `parse_detail`. Converted to `Resolved` in `resolve`.
#[derive(Debug, Clone)]
pub struct RekhtaDetail {
    pub source_url: String,
    pub pdf_url: String,
    pub title: Option<String>,
    pub author: Option<String>,
    pub year: Option<i32>,
    pub cover: Option<String>,
}

fn text_of(node: &scraper::ElementRef<'_>) -> String {
    let mut buf = String::new();
    for s in node.text() {
        buf.push_str(s.trim());
        buf.push(' ');
    }
    buf.trim().to_string()
}

fn absolutize(base: &str, href: &str) -> String {
    if let Ok(parsed) = Url::parse(href) {
        return parsed.to_string();
    }
    let base = base.trim_end_matches('/');
    if let Some(stripped) = href.strip_prefix('/') {
        format!("{base}/{stripped}")
    } else {
        format!("{base}/{href}")
    }
}

#[async_trait]
impl Source for RekhtaSource {
    fn id(&self) -> &'static str {
        "rekhta"
    }

    async fn discover<'a>(&'a self, q: &'a Query) -> BoxStream<'a, Candidate> {
        let url = self.resolve_listing_url(q);
        // Robots is the orchestrator's job for the PDF URL; for the
        // listing URL, we duplicate the check here so a disallowed
        // listing produces an empty stream rather than a noisy fetch.
        match self.http.robots_allows(&url).await {
            Ok(true) => {}
            Ok(false) => {
                warn!(%url, "rekhta listing disallowed by robots");
                return Box::pin(stream::iter(Vec::<Candidate>::new()));
            }
            Err(e) => {
                debug!(?e, %url, "rekhta listing robots check failed; proceeding");
            }
        }
        let html = match self.http.fetch(&url).await {
            Ok(b) => String::from_utf8_lossy(&b.bytes).into_owned(),
            Err(e) => {
                warn!(?e, %url, "rekhta listing fetch failed");
                return Box::pin(stream::iter(Vec::<Candidate>::new()));
            }
        };
        let cands = match parse_listing(&self.base_url, &html) {
            Ok(c) => c,
            Err(e) => {
                warn!(?e, %url, "rekhta listing parse failed");
                Vec::new()
            }
        };
        Box::pin(stream::iter(cands))
    }

    async fn resolve(&self, c: &Candidate) -> Result<Resolved, ResolveSkip> {
        // Quick filter on author allow-list using the listing's raw name.
        // We still re-check after fetching the detail page because the
        // detail-page author is canonical.
        if let Some(raw) = &c.author_name_raw
            && !self.allow_list.contains(&slugify_author(raw))
        {
            return Err(ResolveSkip::NotPublicDomain);
        }

        // Fetch the detail page.
        let html = match self.http.fetch(&c.source_url).await {
            Ok(b) => String::from_utf8_lossy(&b.bytes).into_owned(),
            Err(e) => {
                warn!(?e, source_url = %c.source_url, "rekhta detail fetch failed");
                return Err(ResolveSkip::Other);
            }
        };
        let detail = parse_detail(&self.base_url, &c.source_url, &html)
            .ok_or(ResolveSkip::NoPdf)?;

        // Canonical author check.
        if let Some(name) = &detail.author
            && !self.allow_list.contains(&slugify_author(name))
        {
            return Err(ResolveSkip::NotPublicDomain);
        }

        Ok(Resolved {
            source_url: detail.source_url,
            pdf_url: detail.pdf_url,
            title_raw: detail.title.or_else(|| c.title_raw.clone()),
            author_name_raw: detail.author.or_else(|| c.author_name_raw.clone()),
            language_hint: Some("ur".into()),
            year_hint: detail.year,
            isbn_hint: None,
            cover_url: detail.cover,
            hints_json: serde_json::json!({"source": "rekhta"}),
        })
    }
}

// ── Optional config helper ───────────────────────────────────────────────────

/// Deserializable form of the allow-list so callers can ship one as
/// JSON/TOML next to their deployment config.
#[derive(Debug, Deserialize)]
pub struct PdAllowListConfig {
    pub slugs: Vec<String>,
}

impl From<PdAllowListConfig> for PdAllowList {
    fn from(c: PdAllowListConfig) -> Self {
        Self::from_slugs(c.slugs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugify_strips_honorifics() {
        assert_eq!(slugify_author("Mirza Ghalib"), "ghalib");
        assert_eq!(slugify_author("Maulana Allama Iqbal"), "allama-iqbal");
        assert_eq!(slugify_author("Khwaja Mir Dard"), "mir-dard");
        assert_eq!(slugify_author("MIRZA GHALIB"), "ghalib");
    }

    #[test]
    fn slugify_handles_unicode() {
        // Latinized name normalized fine; original-script names produce
        // their own slug. The allow-list keys on the slug, not the
        // alphabet — callers add Urdu-script aliases as needed.
        let s = slugify_author("Ghalib   ");
        assert_eq!(s, "ghalib");
    }

    #[test]
    fn allow_list_default_includes_ghalib_and_iqbal() {
        let l = PdAllowList::classic_urdu_default();
        assert!(l.contains("ghalib"));
        assert!(l.contains("iqbal"));
        assert!(!l.contains("modern-living-poet"));
    }

    #[test]
    fn parse_listing_extracts_cards() {
        let html = r##"
            <html><body>
            <article class="book-card">
              <a class="book-link" href="/ebooks/diwan-e-ghalib">Open</a>
              <h3 class="book-title">Diwan-e-Ghalib</h3>
              <span class="book-author">Mirza Ghalib</span>
            </article>
            <article class="book-card">
              <a class="book-link" href="https://www.rekhta.org/ebooks/bang-e-dara">Open</a>
              <h3 class="book-title">Bang-e-Dara</h3>
              <span class="book-author">Allama Iqbal</span>
            </article>
            </body></html>
        "##;
        let cands = parse_listing("https://www.rekhta.org", html).unwrap();
        assert_eq!(cands.len(), 2);
        assert_eq!(cands[0].title_raw.as_deref(), Some("Diwan-e-Ghalib"));
        assert_eq!(cands[0].author_name_raw.as_deref(), Some("Mirza Ghalib"));
        assert_eq!(
            cands[0].source_url,
            "https://www.rekhta.org/ebooks/diwan-e-ghalib"
        );
        assert_eq!(
            cands[1].source_url,
            "https://www.rekhta.org/ebooks/bang-e-dara"
        );
    }

    #[test]
    fn parse_listing_empty_is_error() {
        let html = "<html><body><h1>No books</h1></body></html>";
        assert!(parse_listing("https://www.rekhta.org", html).is_err());
    }

    #[test]
    fn parse_detail_finds_pdf_and_metadata() {
        let html = r##"
            <html><body>
              <h1 class="book-title">Diwan-e-Ghalib</h1>
              <a class="author-link">Mirza Ghalib</a>
              <span class="book-year">Published in 1869</span>
              <img class="book-cover" src="/img/ghalib.jpg">
              <a class="download-pdf" href="/files/ghalib.pdf">Download</a>
            </body></html>
        "##;
        let d = parse_detail(
            "https://www.rekhta.org",
            "https://www.rekhta.org/ebooks/diwan-e-ghalib",
            html,
        )
        .unwrap();
        assert_eq!(d.pdf_url, "https://www.rekhta.org/files/ghalib.pdf");
        assert_eq!(d.title.as_deref(), Some("Diwan-e-Ghalib"));
        assert_eq!(d.author.as_deref(), Some("Mirza Ghalib"));
        assert_eq!(d.year, Some(1869));
        assert_eq!(
            d.cover.as_deref(),
            Some("https://www.rekhta.org/img/ghalib.jpg")
        );
    }

    #[test]
    fn parse_detail_no_pdf_returns_none() {
        let html = r#"<html><body><h1 class="book-title">X</h1></body></html>"#;
        assert!(parse_detail("https://www.rekhta.org", "https://x", html).is_none());
    }

    #[test]
    fn parse_detail_absolute_pdf_url_preserved() {
        let html = r##"
            <html><body>
              <h1 class="book-title">X</h1>
              <a class="download-pdf" href="https://cdn.example.com/x.pdf">D</a>
            </body></html>
        "##;
        let d = parse_detail("https://www.rekhta.org", "https://x", html).unwrap();
        assert_eq!(d.pdf_url, "https://cdn.example.com/x.pdf");
    }
}
