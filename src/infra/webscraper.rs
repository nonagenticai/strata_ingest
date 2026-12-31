//! webscraper_service client: `POST {base}/api/scrape/url` with `{url, scraper_type: "auto"}`
//! (plus `download_images: true` and `link_query` / `sort_links_by_score` when asked, see
//! [`ScrapeOpts`]), licence token as `X-Tenant-Id: Bearer <token>` when configured. Response
//! fields used (webscraper_service `src/schemas/scrape.py` `ScrapeResponse`): `url`,
//! `final_url`, `title`, `markdown_content`, `text_content`, `html_content`, `status` (`completed` | `failed` | …), `error`,
//! `links[].url` and `images[]` (`src`, `alt`, `mime_type`, `content_base64`). The answer is
//! read up to `MAX_SCRAPE_RESPONSE_BYTES`; a larger one with images is asked for again without.

use std::fmt;
use std::time::Duration;

use futures::StreamExt;
use reqwest::header::{HeaderName, HeaderValue};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{http_client, snippet, step_err, transport_message};
use crate::config::Secret;
use crate::error::StepError;
use crate::limits::MAX_SCRAPE_RESPONSE_BYTES;
use crate::providers::{ErrorClass, classify};

/// Browser-rendered pages can be slow; the scraper has its own per-page timeout below this.
pub const TIMEOUT: Duration = Duration::from_secs(180);
const SERVICE: &str = "webscraper";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scraped {
    /// After redirects; the requested URL when the scraper did not report one.
    pub final_url: String,
    pub title: Option<String>,
    pub markdown: String,
    /// All visible text, with the navigation the markdown leaves out.
    pub text: Option<String>,
    /// The page has a field to sign in with ([`has_login_field`]).
    pub login_field: bool,
    /// `links[].url`, in the scraper's order (empty ones dropped).
    pub links: Vec<String>,
    /// `images[]` (only with [`ScrapeOpts::download_images`] do they carry content).
    pub images: Vec<PageImage>,
}

/// One `images[]` entry of a scrape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageImage {
    /// The image URL as the scraper resolved it (absolute, or a `data:` URI).
    pub src: String,
    pub alt: String,
    /// The downloaded image's MIME type.
    pub mime: Option<String>,
    /// The downloaded bytes, base64 (standard alphabet).
    pub content_base64: Option<String>,
}

/// What to ask the scraper for besides the markdown.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScrapeOpts {
    /// `download_images: true`: the page's images come back with their bytes. A scraper that
    /// refuses this flag as unsupported is asked once more without it (the page is scraped as
    /// text, no image bytes).
    pub download_images: bool,
    /// `link_query` + `sort_links_by_score: true`: links ranked by relevance to this topic.
    pub link_query: Option<String>,
    /// The header of a signed-in request (`Authorization` or `Cookie`). The scraper's client
    /// drops both when a redirect leaves the host.
    pub header: Option<(HeaderName, Secret)>,
}

pub struct WebscraperClient {
    http: reqwest::Client,
    base: String,
    /// `Bearer <token>`, marked sensitive.
    auth: Option<HeaderValue>,
}

impl fmt::Debug for WebscraperClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebscraperClient")
            .field("base", &crate::config::redact_url(&self.base))
            .field("token", &self.auth.as_ref().map(|_| "***"))
            .finish()
    }
}

#[derive(Deserialize)]
struct ScrapeResponse {
    url: Option<String>,
    final_url: Option<String>,
    title: Option<String>,
    markdown_content: Option<String>,
    #[serde(default)]
    text_content: Option<String>,
    #[serde(default)]
    html_content: Option<String>,
    status: Option<String>,
    error: Option<String>,
    #[serde(default)]
    links: Option<Vec<LinkIn>>,
    #[serde(default)]
    images: Option<Vec<ImageIn>>,
}

#[derive(Deserialize)]
struct LinkIn {
    #[serde(default)]
    url: Option<String>,
}

#[derive(Deserialize)]
struct ImageIn {
    #[serde(default)]
    src: Option<String>,
    #[serde(default)]
    alt: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    content_base64: Option<String>,
}

impl WebscraperClient {
    pub fn new(base_url: &str, token: Option<Secret>) -> crate::Result<Self> {
        let auth = token
            .map(|t| {
                let mut v =
                    HeaderValue::from_str(&format!("Bearer {}", t.expose())).map_err(|_| {
                        crate::error::IngestError::Config(
                            "STRATA_INGEST_WEBSCRAPER_TOKEN is not a valid header value".into(),
                        )
                    })?;
                v.set_sensitive(true);
                Ok::<_, crate::error::IngestError>(v)
            })
            .transpose()?;
        Ok(Self {
            http: http_client(TIMEOUT)?,
            base: base_url.trim().trim_end_matches('/').to_string(),
            auth,
        })
    }

    /// Fetches `url` as markdown. One attempt.
    pub async fn scrape(&self, url: &str) -> Result<Scraped, StepError> {
        self.scrape_with(url, &ScrapeOpts::default()).await
    }

    /// [`scrape`](Self::scrape) with [`ScrapeOpts`]. An answer over `MAX_SCRAPE_RESPONSE_BYTES`
    /// with images asked for is fetched once more without them (the page keeps its links). A
    /// scraper that refuses `download_images` as not served (HTTP 422 naming the flag, as
    /// conveyor-research does since it has no image-byte store) is likewise asked once more
    /// without it, so the page is still ingested as text instead of failing the whole job.
    pub async fn scrape_with(&self, url: &str, opts: &ScrapeOpts) -> Result<Scraped, StepError> {
        let mut req = json!({ "url": url, "scraper_type": "auto" });
        if let Some(q) = &opts.link_query {
            req["link_query"] = json!(q);
            req["sort_links_by_score"] = json!(true);
        }
        if let Some((name, value)) = &opts.header {
            req["headers"] = json!({ name.as_str(): value.expose() });
        }
        let body = if opts.download_images {
            let mut with = req.clone();
            with["download_images"] = json!(true);
            match self.post(&with).await {
                Ok(Some(b)) => b,
                Ok(None) => {
                    tracing::warn!(
                        max = MAX_SCRAPE_RESPONSE_BYTES,
                        "webscraper answer with images is too large; scraping without images"
                    );
                    self.post(&req)
                        .await?
                        .ok_or_else(|| too_large_answer(url))?
                }
                Err(e) if images_not_served(&e) => {
                    tracing::warn!(
                        code = %e.code,
                        "webscraper refuses download_images; scraping without images"
                    );
                    self.post(&req)
                        .await?
                        .ok_or_else(|| too_large_answer(url))?
                }
                Err(e) => return Err(e),
            }
        } else {
            self.post(&req)
                .await?
                .ok_or_else(|| too_large_answer(url))?
        };
        Self::parse(url, &body)
    }

    /// One POST; `Ok(None)` when the answer is larger than `MAX_SCRAPE_RESPONSE_BYTES`.
    async fn post(&self, req_body: &Value) -> Result<Option<String>, StepError> {
        let mut req = self
            .http
            .post(format!("{}/api/scrape/url", self.base))
            .json(req_body);
        if let Some(auth) = &self.auth {
            req = req.header("X-Tenant-Id", auth.clone());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| retryable(transport_message(e)))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp
                .text()
                .await
                .map_err(|e| retryable(transport_message(e)))?;
            let s = status.as_u16();
            let msg = format!("webscraper status {s}: {}", snippet(&body));
            return Err(match classify(s) {
                ErrorClass::Retryable => retryable(msg),
                // Our licence token was refused: not this URL's fault, and usually a licences
                // service blip or a rotation in progress, so retried (R41).
                ErrorClass::Auth => {
                    step_err(ErrorClass::Retryable, "webscraper_auth", SERVICE, msg)
                }
                _ => step_err(ErrorClass::InvalidRequest, "fetch_rejected", SERVICE, msg),
            });
        }
        if resp
            .content_length()
            .is_some_and(|n| n > MAX_SCRAPE_RESPONSE_BYTES)
        {
            return Ok(None);
        }
        let mut buf: Vec<u8> = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| retryable(transport_message(e)))?;
            if (buf.len() + chunk.len()) as u64 > MAX_SCRAPE_RESPONSE_BYTES {
                return Ok(None);
            }
            buf.extend_from_slice(&chunk);
        }
        let body = String::from_utf8_lossy(&buf).into_owned();
        Ok(Some(body))
    }

    fn parse(url: &str, body: &str) -> Result<Scraped, StepError> {
        let r: ScrapeResponse = serde_json::from_str(body)
            .map_err(|e| retryable(format!("webscraper response is not a ScrapeResponse: {e}")))?;
        if r.status.as_deref() == Some("failed") {
            let error = r.error.as_deref().unwrap_or("no error given");
            let (class, code) = failed_page(error);
            return Err(step_err(
                class,
                code,
                SERVICE,
                format!("scrape failed: {}", snippet(error)),
            ));
        }
        let markdown = r.markdown_content.unwrap_or_default();
        if markdown.trim().is_empty() {
            return Err(step_err(
                ErrorClass::InvalidRequest,
                "empty_page",
                SERVICE,
                format!("no markdown content extracted from {url}"),
            ));
        }
        Ok(Scraped {
            final_url: r
                .final_url
                .filter(|u| !u.is_empty())
                .or(r.url)
                .unwrap_or_else(|| url.to_string()),
            title: r.title.filter(|t| !t.trim().is_empty()),
            markdown,
            text: r.text_content,
            login_field: r.html_content.as_deref().is_some_and(has_login_field),
            links: r
                .links
                .unwrap_or_default()
                .into_iter()
                .filter_map(|l| l.url.filter(|u| !u.trim().is_empty()))
                .collect(),
            images: r
                .images
                .unwrap_or_default()
                .into_iter()
                .filter_map(|i| {
                    Some(PageImage {
                        src: i.src.filter(|s| !s.trim().is_empty())?,
                        alt: i.alt.unwrap_or_default(),
                        mime: i.mime_type,
                        content_base64: i.content_base64,
                    })
                })
                .collect(),
        })
    }
}

/// Whether `html` has an input for a password, or for the user name of a sign-in form that asks for
/// the password on its next page.
fn has_login_field(html: &str) -> bool {
    let html = html.to_ascii_lowercase();
    html.split("<input").skip(1).any(|rest| {
        let tag = rest.split('>').next().unwrap_or(rest);
        let tag: String = tag
            .chars()
            .filter(|c| !matches!(c, '"' | '\'') && !c.is_whitespace())
            .collect();
        tag.contains("type=password") || tag.contains("autocomplete=username")
    })
}

/// The page is gone at the origin (404, 410).
pub const PAGE_GONE: &str = "page_gone";
/// The site itself is failing (429, 5xx, a timeout); the page may be fine later.
pub const SITE_UNAVAILABLE: &str = "site_unavailable";

/// The site refuses this reader (401, 403, or a login page instead of the page).
pub const SOURCE_AUTH: &str = "source_auth";

/// What a failed scrape (`HTTP {status}: …`, `Timeout: …`) says about the page.
fn failed_page(error: &str) -> (ErrorClass, &'static str) {
    let status = error
        .strip_prefix("HTTP ")
        .and_then(|e| e.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|s| s.parse::<u16>().ok());
    match status {
        Some(404 | 410) => (ErrorClass::InvalidRequest, PAGE_GONE),
        Some(401 | 403) => (ErrorClass::InvalidRequest, SOURCE_AUTH),
        Some(429 | 500..=599) => (ErrorClass::Retryable, SITE_UNAVAILABLE),
        None if error.starts_with("Timeout:") => (ErrorClass::Retryable, SITE_UNAVAILABLE),
        _ => (ErrorClass::InvalidRequest, "fetch_failed"),
    }
}

/// The scraper's refusal of `download_images` as unsupported: `post` maps the HTTP 422 into
/// `fetch_rejected` with the status and body in the message. Only that refusal earns the
/// text-only retry; every other rejection is the page's own and is returned as it is.
fn images_not_served(e: &StepError) -> bool {
    e.code == "fetch_rejected"
        && e.message.contains("webscraper status 422")
        && e.message.contains("download_images")
}

fn too_large_answer(url: &str) -> StepError {
    step_err(
        ErrorClass::InvalidRequest,
        "fetch_too_large",
        SERVICE,
        format!("the scraped page {url} is larger than {MAX_SCRAPE_RESPONSE_BYTES} bytes"),
    )
}

fn retryable(message: String) -> StepError {
    step_err(ErrorClass::Retryable, "fetch_unavailable", SERVICE, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_login_field_is_an_input_and_not_a_word() {
        for html in [
            r#"<form><INPUT class="x" Type = "password"></form>"#,
            "<input name=p type='password'/>",
            r#"<input type="email" autocomplete="username webauthn">"#,
        ] {
            assert!(has_login_field(html), "{html}");
        }
        for html in [
            r#"<p>Set type="password" on the field.</p>"#,
            r#"<input type="email" name="newsletter"> your password"#,
            "",
        ] {
            assert!(!has_login_field(html), "{html}");
        }
    }
}
