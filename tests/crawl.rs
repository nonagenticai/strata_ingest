//! Discovery sources (`source.kind` = `crawl` | `sitemap`) through `POST /api/ingest/jobs`: the
//! parent's Discover step against a fake webscraper (crawl) or an in-process sitemap server
//! (names pinned to it through `FetchOpts::resolution`), its url children through the real
//! pipeline to a strata mock, on a real Postgres.

mod common;

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde_json::{Value, json};
use sqlx::Row;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use common::{FakeStorage, STORAGE_BUCKET, TestDb};
use strata_ingest::api::source_events::hmac_sha256;
use strata_ingest::config::{Config, Mode, ProvidersFile, Region, Secret};
use strata_ingest::db::source_items::{self, Scope};
use strata_ingest::db::{jobs, source_credentials, source_events, steps};
use strata_ingest::limits::{
    EVENT_MAX_OPEN, EVENT_MAX_PAGES_PER_HOUR, Limits, SITEMAP_MAX_CHILD_SITEMAPS,
};
use strata_ingest::netguard::Resolution;
use strata_ingest::pipeline::{Ctx, discover, run_step};
use strata_ingest::sources::fetch::FetchOpts;
use strata_ingest::testutil::spawn;
use strata_ingest::worker::{WorkerOpts, default_runner, run_workers_with};

const TOKEN: &str = "token-tenant-crawl";
/// 32 zero bytes, base64: what this test's credentials are sealed with.
const TEST_KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
const UNUSED_URL: &str = "http://127.0.0.1:9";
/// Pinned to the sitemap server.
const MAPS: &str = "maps.example.test";
const SITE: &str = "https://site.example.com";

fn tenant() -> Uuid {
    Uuid::parse_str("0199e1a0-0000-7000-8000-0000000000c1").unwrap()
}

fn leaf() -> Uuid {
    Uuid::parse_str("0199e1a0-0000-7000-8000-0000000000c2").unwrap()
}

fn page(path: &str) -> String {
    format!("{SITE}{path}")
}

/// A public address the crawled test hosts resolve to (never connected to: webscraper is faked).
const PUBLIC_IP: &str = "93.184.215.14";

/// Crawl hosts pinned in the test resolution: the site (public) and subdomains of it that
/// resolve to loopback, the cloud metadata address and a private address.
fn crawl_hosts() -> Vec<(&'static str, &'static str)> {
    vec![
        ("site.example.com", PUBLIC_IP),
        ("docs.site.example.com", PUBLIC_IP),
        ("evil.site.example.com", "127.0.0.1"),
        ("meta.site.example.com", "169.254.169.254"),
        ("ten.site.example.com", "10.0.0.7"),
    ]
}

// ---------------------------------------------------------------------------------------------
// The fake webscraper: pages by URL, a hit counter, URLs that answer 503

#[derive(Default)]
struct Scraper {
    /// url → `links` of the page (absolute, as webscraper returns them).
    links: HashMap<String, Vec<String>>,
    /// URLs answered 503.
    down: HashSet<String>,
    /// URLs answered 503 on their first n requests.
    fail_first: HashMap<String, usize>,
    /// url → its `links` from now on, instead of those above.
    relinked: std::sync::Mutex<HashMap<String, Vec<String>>>,
    /// url → its title, instead of the default one.
    title: std::sync::Mutex<HashMap<String, String>>,
    /// url → its text, instead of the default one.
    text: std::sync::Mutex<HashMap<String, String>>,
    /// URLs whose page has a sign-in form.
    form: std::sync::Mutex<HashSet<String>>,
    /// URLs answered 404 to a request without a cookie.
    private: HashSet<String>,
    /// url → the error of a failed scrape (`HTTP 404: Not Found`).
    broken: std::sync::Mutex<HashMap<String, String>>,
    /// url → where the page redirects to.
    lands_on: std::sync::Mutex<HashMap<String, String>>,
    hits: std::sync::Mutex<HashMap<String, usize>>,
    bodies: std::sync::Mutex<Vec<Value>>,
}

async fn scrape(State(s): State<Arc<Scraper>>, axum::Json(body): axum::Json<Value>) -> Response {
    let url = body["url"].as_str().unwrap_or_default().to_string();
    let hit = {
        let mut hits = s.hits.lock().unwrap();
        let n = hits.entry(url.clone()).or_default();
        *n += 1;
        *n
    };
    let denied = s.private.contains(&url) && body["headers"]["cookie"].is_null();
    s.bodies.lock().unwrap().push(body);
    if s.down.contains(&url) || s.fail_first.get(&url).is_some_and(|n| hit <= *n) {
        return (StatusCode::SERVICE_UNAVAILABLE, "busy").into_response();
    }
    let broken = s.broken.lock().unwrap().get(&url).cloned();
    if let Some(error) = broken.or(denied.then(|| "HTTP 404: Not Found".to_string())) {
        return axum::Json(json!({
            "url": url, "final_url": url, "title": null, "markdown_content": "",
            "status": "failed", "error": error, "links": [], "images": [],
        }))
        .into_response();
    }
    let text = s.text.lock().unwrap().get(&url).cloned();
    let text = text.unwrap_or_else(|| format!("The text of {url}."));
    let landed = s.lands_on.lock().unwrap().get(&url).cloned();
    let landed = landed.unwrap_or_else(|| url.clone());
    let title = s.title.lock().unwrap().get(&url).cloned();
    let title = title.unwrap_or_else(|| format!("Title of {url}"));
    let relinked = s.relinked.lock().unwrap().get(&url).cloned();
    let links: Vec<Value> = relinked
        .or_else(|| s.links.get(&url).cloned())
        .unwrap_or_default()
        .into_iter()
        .map(|l| json!({"text": "link", "url": l, "rel": null, "type": "internal", "score": 0.5}))
        .collect();
    let form = s.form.lock().unwrap().contains(&url);
    let html = if form {
        r#"<form><input name="p" type="password"></form>"#
    } else {
        "<p>The text.</p>"
    };
    axum::Json(json!({
        "url": url, "final_url": landed, "title": title, "html_content": html,
        "markdown_content": format!("# Page\n\n{text}\n"),
        "status": "completed", "links": links, "images": [],
    }))
    .into_response()
}

// ---------------------------------------------------------------------------------------------
// The sitemap server

fn urlset(locs: &[String]) -> String {
    let urls: String = locs
        .iter()
        .map(|l| format!("<url><loc>{l}</loc><lastmod>2026-10-01</lastmod></url>"))
        .collect();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{urls}</urlset>"#
    )
}

fn index(port: u16, paths: &[&str]) -> String {
    let maps: String = paths
        .iter()
        .map(|p| format!("<sitemap><loc>http://{MAPS}:{port}/{p}</loc></sitemap>"))
        .collect();
    format!(
        r#"<?xml version="1.0"?><sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{maps}</sitemapindex>"#
    )
}

fn gzip(s: &str) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(s.as_bytes()).unwrap();
    gz.finish().unwrap()
}

/// The sitemap server's state: its own port (index entries name it) and requests per path.
#[derive(Default)]
struct Maps {
    port: std::sync::atomic::AtomicU16,
    /// The `ETag` of `sitemap.xml`, which then answers 304 to whoever has it.
    etag: std::sync::Mutex<Option<String>>,
    /// `sitemap.xml` names one page more than before.
    grown: std::sync::atomic::AtomicBool,
    hits: std::sync::Mutex<HashMap<String, usize>>,
}

/// Child sitemaps `many.xml` names: far more than `SITEMAP_MAX_CHILD_SITEMAPS`.
const MANY: usize = 120;

async fn sitemap_handler(
    State(maps): State<Arc<Maps>>,
    Path(path): Path<String>,
    headers: axum::http::HeaderMap,
) -> Response {
    let port = maps.port.load(std::sync::atomic::Ordering::SeqCst);
    *maps.hits.lock().unwrap().entry(path.clone()).or_default() += 1;
    let xml =
        |s: String| ([(axum::http::header::CONTENT_TYPE, "application/xml")], s).into_response();
    let etag = maps.etag.lock().unwrap().clone();
    match path.as_str() {
        "sitemap.xml" => {
            let has = headers.get("if-none-match").and_then(|v| v.to_str().ok());
            // Its `Last-Modified` never changes, whatever the sitemap names.
            if (etag.is_some() && has == etag.as_deref())
                || headers.contains_key("if-modified-since")
            {
                return StatusCode::NOT_MODIFIED.into_response();
            }
            let mut pages = vec![
                page("/docs/a"),
                page("/docs/b"),
                page("/old/docs/c"),
                page("/blog/d"),
                page("/docs/a#again"),
            ];
            if maps.grown.load(std::sync::atomic::Ordering::SeqCst) {
                pages.push(page("/docs/new"));
            }
            let mut resp = xml(urlset(&pages));
            let stale = "Mon, 05 Oct 2026 08:00:00 GMT";
            resp.headers_mut()
                .insert("last-modified", stale.parse().unwrap());
            if let Some(etag) = etag {
                resp.headers_mut().insert("etag", etag.parse().unwrap());
            }
            resp
        }
        "index.xml" => xml(index(port, &["s1.xml.gz", "nested.xml", "missing.xml"])),
        "s1.xml.gz" => gzip(&urlset(&[page("/g/1"), page("/g/2")])).into_response(),
        "nested.xml" => xml(index(port, &["s2.xml"])),
        "s2.xml" => xml(urlset(&[page("/n/1"), page("/n/2")])),
        "empty.xml" => xml(urlset(&[])),
        "many.xml" => {
            let paths: Vec<String> = (0..MANY).map(|i| format!("m/{i}.xml")).collect();
            let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
            xml(index(port, &paths))
        }
        // Every child sitemap lists the same page: one child job, however many are fetched.
        p if p.starts_with("m/") => xml(urlset(&[page("/m/same")])),
        "big.xml" => xml(urlset(
            &(0..2000)
                .map(|i| page(&format!("/big/{i}")))
                .collect::<Vec<_>>(),
        )),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

// ---------------------------------------------------------------------------------------------
// strata

type Received = Arc<std::sync::Mutex<Vec<Value>>>;

/// What the strata mock holds.
#[derive(Default)]
struct Held {
    /// `(source_id, item_key)` → the document's id and text.
    items: std::sync::Mutex<HashMap<(String, String), (Uuid, Value)>>,
    /// Item keys whose removal is answered 503.
    refuses: std::sync::Mutex<HashSet<String>>,
    /// Item keys whose removal was asked for, in order.
    removals: std::sync::Mutex<Vec<String>>,
    /// Item keys whose delivery is stored, but not answered while they are here.
    slow: std::sync::Mutex<HashSet<String>>,
    /// Item keys whose removal waits while they are here.
    slow_removals: std::sync::Mutex<HashSet<String>>,
    /// Those of both being delivered or removed.
    waiting: std::sync::Mutex<HashSet<String>>,
    /// The store was deleted.
    no_store: std::sync::atomic::AtomicBool,
    /// The store was split: a router now, under the same id.
    split: std::sync::atomic::AtomicBool,
    /// This strata splits no store: it takes and removes documents at a leaf only.
    old: std::sync::atomic::AtomicBool,
    /// The store that replaced this one: strata refuses removals at the old id.
    replaced_by: std::sync::Mutex<Option<Uuid>>,
}

impl Held {
    /// What an old strata answers for a router.
    fn refused_router(&self) -> Option<(StatusCode, axum::Json<Value>)> {
        let on = |b: &std::sync::atomic::AtomicBool| b.load(std::sync::atomic::Ordering::SeqCst);
        (on(&self.split) && on(&self.old)).then(|| {
            let message = format!(
                "store {} is a router; documents can only be added to a leaf",
                leaf()
            );
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                axum::Json(json!({"error": {"code": "invalid_target", "message": message}})),
            )
        })
    }

    async fn answer_slowly(&self, slow: &std::sync::Mutex<HashSet<String>>, key: &str) {
        while slow.lock().unwrap().contains(key) {
            self.waiting.lock().unwrap().insert(key.to_string());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// `DELETE /api/sources/{source_id}/documents?item_key=&store_id=`: 200, also when there is none.
async fn delete_item(
    State(held): State<Arc<Held>>,
    Path(source_id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(q["store_id"], leaf().to_string());
    let key = q["item_key"].clone();
    held.removals.lock().unwrap().push(key.clone());
    if let Some(refused) = held.refused_router() {
        return refused.into_response();
    }
    if let Some(new) = *held.replaced_by.lock().unwrap() {
        let message = format!("store {} was replaced by store {new}", leaf());
        let body = json!({"error": {"code": "conflict", "message": message}});
        return (StatusCode::CONFLICT, axum::Json(body)).into_response();
    }
    if held.refuses.lock().unwrap().contains(&key) {
        return (StatusCode::SERVICE_UNAVAILABLE, "busy").into_response();
    }
    held.answer_slowly(&held.slow_removals, &key).await;
    let gone = held.items.lock().unwrap().remove(&(source_id, key));
    let deleted = u8::from(gone.is_some());
    axum::Json(json!({"deleted": deleted, "kept": 0, "stores": deleted, "refused_stores": []}))
        .into_response()
}

/// `GET /api/stores/{id}/documents?limit=1&source_id=`: whether the source has a document.
async fn list_documents(
    State(held): State<Arc<Held>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    if held.no_store.load(std::sync::atomic::Ordering::SeqCst) {
        let body = json!({"error": {"code": "not_found", "message": "no"}});
        return (StatusCode::NOT_FOUND, axum::Json(body)).into_response();
    }
    let items = held.items.lock().unwrap();
    let first = items.iter().find(|((s, _), _)| *s == q["source_id"]);
    let page: Vec<Value> = first
        .map(|(_, (id, _))| json!({"id": id}))
        .into_iter()
        .collect();
    axum::Json(json!({"items": page, "next": null})).into_response()
}

/// An item (`source_id` + `item_key`) keeps its document id: `existing` for the same text,
/// `replaced` for another. A document without a key is always `created`.
async fn strata_mock() -> (String, Received, Arc<Held>) {
    let received: Received = Arc::default();
    let held: Arc<Held> = Arc::default();
    let (out, held_out) = (received.clone(), held.clone());
    let removals = Router::new()
        .route("/api/sources/{source_id}/documents", delete(delete_item))
        .route("/api/stores/{id}/documents", get(list_documents))
        .with_state(held.clone());
    let seen = held.clone();
    let app = Router::new()
        .route(
            "/api/stores/{id}",
            get(move |Path(id): Path<Uuid>| async move {
                if id == leaf() {
                    let split = seen.split.load(std::sync::atomic::Ordering::SeqCst);
                    let kind = if split { "router" } else { "leaf" };
                    let mut view = json!({"id": id, "kind": kind});
                    if !seen.old.load(std::sync::atomic::Ordering::SeqCst) {
                        view["managed"] = json!(false);
                    }
                    (StatusCode::OK, axum::Json(view))
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        axum::Json(json!({"error": {"code": "not_found", "message": "no"}})),
                    )
                }
            }),
        )
        .route(
            "/api/stores/{id}/documents",
            post(move |axum::Json(body): axum::Json<Value>| {
                let (received, held) = (received.clone(), held.clone());
                async move {
                    // strata's platform-store licence check (strata_rag `check_platform_license`).
                    let refused = body["provenance"]["license"] == "all-rights-reserved";
                    received.lock().unwrap().push(body.clone());
                    if let Some(refused) = held.refused_router() {
                        return refused;
                    }
                    if refused {
                        return (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            axum::Json(json!({"error": {"code": "invalid_input", "message":
                                "licence `all-rights-reserved` is not allowed for platform \
                                 knowledge; allowed (STRATA_PLATFORM_LICENSES): CC-BY-4.0"}})),
                        );
                    }
                    let (status, id) = {
                        let mut items = held.items.lock().unwrap();
                        let known = body.get("item_key").map(|key| {
                            let text = |v: &Value| v.as_str().unwrap().to_string();
                            items
                                .entry((text(&body["source_id"]), text(key)))
                                .or_insert_with(|| (Uuid::now_v7(), Value::Null))
                        });
                        match known {
                            None => ("created", Uuid::now_v7()),
                            Some((id, text)) => {
                                let before = std::mem::replace(text, body["text"].clone());
                                let status = match before {
                                    Value::Null => "created",
                                    b if b == body["text"] => "existing",
                                    _ => "replaced",
                                };
                                (status, *id)
                            }
                        }
                    };
                    if let Some(key) = body["item_key"].as_str() {
                        held.answer_slowly(&held.slow, key).await;
                    }
                    let code = if status == "created" {
                        StatusCode::CREATED
                    } else {
                        StatusCode::OK
                    };
                    (code, axum::Json(json!({"status": status, "id": id})))
                }
            }),
        )
        .merge(removals);
    (spawn(app).await, out, held_out)
}

// ---------------------------------------------------------------------------------------------
// Harness

struct Env {
    db: TestDb,
    storage: FakeStorage,
    ctx: Arc<Ctx>,
    url: String,
    http: reqwest::Client,
    scraper: Arc<Scraper>,
    maps: Arc<Maps>,
    maps_port: u16,
    received: Received,
    held: Arc<Held>,
}

async fn env(scraper: Scraper, max_attempts: i32) -> Env {
    let limits = Limits {
        max_attempts,
        ..Limits::default()
    };
    env_with(scraper, limits).await
}

async fn env_with(scraper: Scraper, limits: Limits) -> Env {
    let (db, storage) = tokio::join!(TestDb::start(), FakeStorage::start());
    let scraper = Arc::new(scraper);
    let scraper_url = spawn(
        Router::new()
            .route("/api/scrape/url", post(scrape))
            .with_state(scraper.clone()),
    )
    .await;
    let maps = Arc::new(Maps::default());
    let maps_url = spawn(
        Router::new()
            .route("/{*path}", get(sitemap_handler))
            .with_state(maps.clone()),
    )
    .await;
    let maps_port: u16 = maps_url.rsplit(':').next().unwrap().parse().unwrap();
    maps.port
        .store(maps_port, std::sync::atomic::Ordering::SeqCst);
    let (strata, received, held) = strata_mock().await;
    let cfg = Config {
        database_url: db.url.clone(),
        bind: "127.0.0.1:0".parse().unwrap(),
        licence: None,
        licence_lookup: None,
        source_events: true,
        tokens: vec![(tenant(), Secret::new(TOKEN))],
        storage_url: storage.url.clone(),
        storage_bucket: STORAGE_BUCKET.to_string(),
        storage_token: None,
        docling_url: UNUSED_URL.to_string(),
        // No VLM host in this test: OCR stays on the in-pod sidecar path.
        docling_vlm_url: None,
        docling_vlm_preset: "granite_docling_v2_500m".to_string(),
        router: None,
        webscraper_url: scraper_url,
        webscraper_token: None,
        strata_url: strata,
        strata_token: Secret::new("strata-token"),
        workers: 2,
        limits,
        providers: ProvidersFile {
            region: Region::Eu,
            mode: Mode::Dev,
            allow_internal_provider_hosts: false,
            policy: Default::default(),
            ocr: None,
            vision: None,
            transcribe: None,
        },
        provider_key: Some(Secret::new(TEST_KEY)),
        metering: None,
    };
    let mut ctx = Ctx::with_pool(db.pool.clone(), cfg).unwrap();
    ctx.source_fetch = FetchOpts {
        timeout: Duration::from_secs(10),
        max_bytes: 1024 * 1024,
        resolution: Resolution {
            hosts: crawl_hosts()
                .into_iter()
                .map(|(h, ip)| (h.to_string(), vec![ip.parse::<IpAddr>().unwrap()]))
                .chain([(MAPS.to_string(), vec![IpAddr::from([127, 0, 0, 1])])])
                .collect(),
            allow: vec![SocketAddr::from(([127, 0, 0, 1], maps_port))],
        },
    };
    let ctx = Arc::new(ctx);
    let url = spawn(strata_ingest::api::router(ctx.clone())).await;
    Env {
        db,
        storage,
        ctx,
        url,
        http: reqwest::Client::new(),
        scraper,
        maps,
        maps_port,
        received,
        held,
    }
}

struct Workers {
    shutdown: CancellationToken,
    h: tokio::task::JoinHandle<()>,
}

impl Workers {
    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(30), self.h)
            .await
            .expect("workers stop")
            .expect("worker pool");
    }
}

impl Env {
    fn map(&self, path: &str) -> String {
        format!("http://{MAPS}:{}/{path}", self.maps_port)
    }

    async fn post(&self, body: &Value) -> (StatusCode, Value) {
        let r = self
            .http
            .post(format!("{}/api/ingest/jobs", self.url))
            .bearer_auth(TOKEN)
            .json(body)
            .send()
            .await
            .unwrap();
        let s = StatusCode::from_u16(r.status().as_u16()).unwrap();
        (s, r.json().await.unwrap())
    }

    /// Posts a discovery body expected to be accepted; returns the parent job id.
    async fn accepted(&self, body: &Value) -> Uuid {
        let (s, v) = self.post(body).await;
        assert_eq!(s, StatusCode::ACCEPTED, "{v}");
        assert_eq!(v["jobs"].as_array().unwrap().len(), 1, "{v}");
        assert_eq!(v["jobs"][0]["status"], "queued", "{v}");
        assert_eq!(v["job_id"], v["jobs"][0]["job_id"], "{v}");
        Uuid::parse_str(v["job_id"].as_str().unwrap()).unwrap()
    }

    async fn job(&self, id: Uuid) -> Value {
        self.http
            .get(format!("{}/api/ingest/jobs/{id}", self.url))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    /// Runs the worker pool until the parent and every child have ended (up to 90 s); returns
    /// the parent's view.
    async fn run_to_end(&self, parent: Uuid) -> Value {
        let workers = self.start_workers();
        let view = self.ended(parent).await;
        workers.stop().await;
        view
    }

    fn start_workers(&self) -> Workers {
        let shutdown = CancellationToken::new();
        let opts = WorkerOpts {
            poll: Duration::from_millis(50),
            heartbeat: Duration::from_secs(60),
            deadline: None,
            ..WorkerOpts::default()
        };
        let h = tokio::spawn(run_workers_with(
            self.ctx.clone(),
            2,
            shutdown.clone(),
            opts,
            default_runner(),
        ));
        Workers { shutdown, h }
    }

    /// Waits until the parent and every child have ended; returns the parent's view.
    async fn ended(&self, parent: Uuid) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            let open: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM ingest_jobs
                 WHERE (id = $1 OR parent_job_id = $1) AND status IN ('queued','running')",
            )
            .bind(parent)
            .fetch_one(&self.db.pool)
            .await
            .unwrap();
            if open == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{open} jobs still open"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.job(parent).await
    }

    /// `(url, status, source)` of the parent's children, oldest first.
    async fn children(&self, parent: Uuid) -> Vec<(String, String, Value)> {
        sqlx::query(
            "SELECT source, status FROM ingest_jobs WHERE parent_job_id = $1
             ORDER BY created_at, id",
        )
        .bind(parent)
        .fetch_all(&self.db.pool)
        .await
        .unwrap()
        .iter()
        .map(|r| {
            let source: Value = r.get("source");
            (
                source["url"].as_str().unwrap().to_string(),
                r.get("status"),
                source,
            )
        })
        .collect()
    }

    fn hits(&self, url: &str) -> usize {
        self.scraper
            .hits
            .lock()
            .unwrap()
            .get(url)
            .copied()
            .unwrap_or(0)
    }

    /// Requests the sitemap server got for paths starting with `prefix`.
    fn map_hits(&self, prefix: &str) -> usize {
        self.maps
            .hits
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.starts_with(prefix))
            .map(|(_, n)| n)
            .sum()
    }

    async fn cancel(&self, id: Uuid) -> (StatusCode, Value) {
        let r = self
            .http
            .post(format!("{}/api/ingest/jobs/{id}/cancel", self.url))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        let s = StatusCode::from_u16(r.status().as_u16()).unwrap();
        (s, r.json().await.unwrap())
    }

    async fn call(&self, method: reqwest::Method, path: &str) -> (StatusCode, Value) {
        let r = self
            .http
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        let s = StatusCode::from_u16(r.status().as_u16()).unwrap();
        (s, r.json().await.unwrap())
    }

    /// The parent's children by URL: the kinds of their steps and their documents.
    async fn delivered(&self, parent: Uuid) -> HashMap<String, (Vec<String>, Vec<Uuid>)> {
        sqlx::query(
            "SELECT j.source->>'url' AS url, j.document_ids,
                    ARRAY(SELECT s.kind::text FROM ingest_steps s WHERE s.job_id = j.id
                          ORDER BY s.kind::text) AS kinds
             FROM ingest_jobs j WHERE j.parent_job_id = $1",
        )
        .bind(parent)
        .fetch_all(&self.db.pool)
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get("url"), (r.get("kinds"), r.get("document_ids"))))
        .collect()
    }

    /// The item keys known for the source, sorted.
    async fn items(&self) -> Vec<String> {
        sqlx::query_scalar("SELECT item_key FROM source_items ORDER BY item_key")
            .fetch_all(&self.db.pool)
            .await
            .unwrap()
    }

    /// The item keys strata holds, sorted: always those of [`Env::items`].
    async fn held(&self) -> Vec<String> {
        let mut keys: Vec<String> = {
            let items = self.held.items.lock().unwrap();
            items.keys().map(|(_, key)| key.clone()).collect()
        };
        keys.sort();
        let mut known = self.items().await;
        known.sort();
        assert_eq!(keys, known);
        keys
    }

    /// The text strata holds for page `url`.
    fn held_text(&self, url: &str) -> Value {
        let items = self.held.items.lock().unwrap();
        let (_, (_, text)) = items.iter().find(|((_, key), _)| key == url).unwrap();
        text.clone()
    }

    /// Page `from` links to `to` from now on.
    fn relink(&self, from: &str, to: &[&str]) {
        let mut relinked = self.scraper.relinked.lock().unwrap();
        relinked.insert(page(from), hub(to));
    }

    /// The scrape of page `path` fails from now on.
    fn fails(&self, path: &str, error: &str) {
        let mut broken = self.scraper.broken.lock().unwrap();
        broken.insert(page(path), error.into());
    }

    async fn sql(&self, sql: &'static str) {
        sqlx::query(sql).execute(&self.db.pool).await.unwrap();
    }

    /// The known pages whose document the run `parent` names nowhere, neither itself nor in a
    /// child: a caller that replaces a source by its last run deletes them.
    async fn unnamed(&self, parent: Uuid) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT item_key FROM source_items i
             WHERE NOT EXISTS (SELECT 1 FROM ingest_jobs j
                               WHERE (j.id = $1 OR j.parent_job_id = $1)
                                 AND i.document_id = ANY(j.document_ids))
             ORDER BY item_key",
        )
        .bind(parent)
        .fetch_all(&self.db.pool)
        .await
        .unwrap()
    }

    /// Runs `body` as a new parent job to its end, which must be `completed`.
    async fn sync(&self, body: &Value) -> (Uuid, Value) {
        let parent = self.accepted(body).await;
        let view = self.run_to_end(parent).await;
        assert_eq!(view["status"], "completed", "{view}");
        (parent, view)
    }

    /// As [`Env::sync`] for a run some of whose pages fail: the parent completes all the same.
    async fn sync_partly(&self, body: &Value) {
        let (parent, view) = self.sync(body).await;
        assert_eq!(view["steps"][0]["output"]["complete"], false, "{view}");
        assert_eq!(self.unnamed(parent).await, Vec::<String>::new());
    }

    async fn job_count(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM ingest_jobs")
            .fetch_one(&self.db.pool)
            .await
            .unwrap()
    }
}

/// The test site: `/` links to /a, /b, /a again (fragment), another site, a subdomain and a
/// PDF; /a links back and to /c; /b to /e; /c (depth 2) to /deep (depth 3).
fn site() -> Scraper {
    let mut links = HashMap::new();
    links.insert(
        page("/"),
        vec![
            page("/a"),
            page("/b"),
            page("/a#section"),
            "https://other.org/x".to_string(),
            "https://docs.site.example.com/d".to_string(),
            page("/file.pdf"),
            "mailto:team@site.example.com".to_string(),
        ],
    );
    links.insert(page("/a"), vec![page("/"), page("/c")]);
    links.insert(page("/b"), vec![page("/e")]);
    links.insert(page("/c"), vec![page("/deep")]);
    Scraper {
        links,
        ..Scraper::default()
    }
}

fn crawl_body(config: Value) -> Value {
    json!({
        "store_id": leaf(), "source_id": "care-bus-crawl-1", "source_run": "run-3",
        "topic_keys": ["site/docs"], "provenance": provenance("CC-BY-4.0"),
        "source": {"kind": "crawl", "config": config},
        "options": {"captions": false},
    })
}

fn provenance(license: &str) -> Value {
    json!({"source_url": page("/"), "license": license, "retrieved_at": "2026-10-21T08:00:00Z"})
}

fn sitemap_body(config: Value) -> Value {
    json!({
        "store_id": leaf(),
        "source": {"kind": "sitemap", "config": config},
    })
}

// ---------------------------------------------------------------------------------------------
// crawl

#[tokio::test]
async fn crawl_creates_one_child_per_page_within_depth_and_domains() {
    let e = env(site(), 10).await;
    let parent = e.accepted(&crawl_body(json!({"url": page("/")}))).await;
    // Nothing is fetched inside the request.
    assert_eq!(e.scraper.hits.lock().unwrap().len(), 0);
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");

    let children = e.children(parent).await;
    let urls: Vec<String> = children.iter().map(|c| c.0.clone()).collect();
    // Breadth first; default depth 2 (/deep is depth 3); the fragment link, another site, the
    // PDF and mailto are not followed; the subdomain is.
    assert_eq!(
        urls,
        vec![
            page("/"),
            page("/a"),
            page("/b"),
            "https://docs.site.example.com/d".to_string(),
            page("/c"),
            page("/e"),
        ]
    );
    for (url, status, source) in &children {
        assert_eq!(status, "completed", "{url}: {source}");
        assert_eq!(source["parent_job_id"], parent.to_string());
        assert_eq!(source["prefetched"]["scan"], "clean", "{source}");
        // Scraped once, by the parent: the child reused the stored page.
        assert_eq!(e.hits(url), 1, "{url}");
    }
    assert_eq!(e.hits(&page("/deep")), 0);
    assert_eq!(e.hits("https://other.org/x"), 0);
    // The crawl asked webscraper for the images too.
    assert!(
        e.scraper
            .bodies
            .lock()
            .unwrap()
            .iter()
            .all(|b| b["download_images"] == true)
    );

    // Children inherit the parent's store, options, source_id and source_run; each delivered
    // its page.
    let received = e.received.lock().unwrap().clone();
    assert_eq!(received.len(), 6);
    for body in &received {
        assert_eq!(body["source_id"], "care-bus-crawl-1", "{body}");
        assert_eq!(body["source_run"], "run-3", "{body}");
        assert_eq!(body["topic_keys"], json!(["site/docs"]), "{body}");
        assert_eq!(body["provenance"], provenance("CC-BY-4.0"), "{body}");
        assert!(body.get("supersedes").is_none(), "{body}");
    }
    let child_view = e
        .job(Uuid::parse_str(view["child_job_ids"][0].as_str().unwrap()).unwrap())
        .await;
    assert_eq!(child_view["options"]["captions"], false);
    assert_eq!(
        child_view["meta"]["title"],
        format!("Title of {}", page("/"))
    );
    let acquire = child_view["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["kind"] == "acquire")
        .unwrap();
    assert_eq!(acquire["output"]["prefetched"], true, "{acquire}");

    // The parent's view summarises its children.
    assert_eq!(view["children"]["total"], 6, "{view}");
    assert_eq!(view["children"]["by_status"]["completed"], 6);
    assert_eq!(view["children"]["by_status"]["failed"], 0);
    assert_eq!(view["child_job_ids"].as_array().unwrap().len(), 6);
    let steps = view["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["kind"], "discover");
    assert_eq!(steps[1]["kind"], "retract");
    assert_eq!(steps[0]["output"]["pages"], 6);
    assert_eq!(steps[0]["output"]["children_created"], 6);
    // A plain url job's view has no children fields.
    assert!(child_view.get("children").is_none());
    assert!(child_view.get("child_job_ids").is_none());
}

#[tokio::test]
async fn crawl_respects_max_pages_depth_and_allowed_domains() {
    let e = env(site(), 10).await;
    let parent = e
        .accepted(&crawl_body(json!({
            "url": page("/"), "max_pages": 3, "link_query": "pricing"
        })))
        .await;
    e.run_to_end(parent).await;
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    assert_eq!(urls, vec![page("/"), page("/a"), page("/b")]);
    let bodies = e.scraper.bodies.lock().unwrap().clone();
    assert_eq!(bodies[0]["link_query"], "pricing");
    assert_eq!(bodies[0]["sort_links_by_score"], true);

    // Depth 1: the start page and its in-scope links only.
    let parent = e
        .accepted(&crawl_body(json!({"url": page("/"), "max_depth": 1})))
        .await;
    e.run_to_end(parent).await;
    assert_eq!(e.children(parent).await.len(), 4);

    // allowed_domains given: the start host is crawled, only listed hosts are followed.
    let parent = e
        .accepted(&crawl_body(json!({
            "url": page("/"), "allowed_domains": ["docs.site.example.com"]
        })))
        .await;
    e.run_to_end(parent).await;
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    assert_eq!(
        urls,
        vec![page("/"), "https://docs.site.example.com/d".to_string()]
    );
}

#[tokio::test]
async fn crawl_discover_failure_is_retried_then_terminal() {
    let mut s = site();
    s.down.insert(page("/"));
    let e = env(s, 2).await;
    let parent = e.accepted(&crawl_body(json!({"url": page("/")}))).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "fetch_unavailable", "{view}");
    assert_eq!(view["error"]["class"], "retryable");
    let step = &view["steps"][0];
    assert_eq!(step["kind"], "discover");
    assert_eq!(step["status"], "failed");
    assert_eq!(step["attempt"], 2, "retried before failing: {step}");
    assert_eq!(e.hits(&page("/")), 2);
    assert_eq!(view["children"]["total"], 0);
    assert!(e.children(parent).await.is_empty());
}

#[tokio::test]
async fn crawl_retry_replays_recorded_pages_without_scraping_them_again() {
    // BFS order: /, /a, /b, docs/d, /c, /e. The last page answers 503 once: the first attempt
    // records five pages (and their children), then fails retryable; the retry replays them.
    let mut s = site();
    s.fail_first.insert(page("/e"), 1);
    let e = env(s, 3).await;
    let parent = e.accepted(&crawl_body(json!({"url": page("/")}))).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");

    let before = [
        page("/"),
        page("/a"),
        page("/b"),
        "https://docs.site.example.com/d".to_string(),
        page("/c"),
    ];
    // Each recorded page was scraped exactly once: not again by the retry, not by its child.
    for url in &before {
        assert_eq!(e.hits(url), 1, "{url}");
    }
    assert_eq!(
        e.hits(&page("/e")),
        2,
        "503 once, then scraped by the retry"
    );

    // No duplicate children: one per page, the retry created only the remaining one.
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    let mut expected = before.to_vec();
    expected.push(page("/e"));
    assert_eq!(urls, expected);
    assert_eq!(view["children"]["total"], 6, "{view}");
    assert_eq!(view["children"]["by_status"]["completed"], 6, "{view}");
    let step = &view["steps"][0];
    assert_eq!(step["kind"], "discover");
    assert_eq!(step["attempt"], 2, "{step}");
    assert_eq!(step["output"]["replayed"], before.len(), "{step}");
    assert_eq!(step["output"]["children_created"], 1, "{step}");
    assert_eq!(step["output"]["pages"], 6, "{step}");
}

#[tokio::test]
async fn crawl_skips_links_whose_host_is_not_public() {
    let mut links = HashMap::new();
    links.insert(
        page("/"),
        vec![
            page("/a"),
            "https://evil.site.example.com/x".to_string(),
            "https://meta.site.example.com/latest/meta-data/".to_string(),
            "https://ten.site.example.com/y".to_string(),
            // Literal non-public IPs never get this far (the url guard drops them).
            "http://127.0.0.1/z".to_string(),
            "http://169.254.169.254/latest/meta-data/".to_string(),
        ],
    );
    let e = env(
        Scraper {
            links,
            ..Scraper::default()
        },
        10,
    )
    .await;
    let parent = e.accepted(&crawl_body(json!({"url": page("/")}))).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    assert_eq!(urls, vec![page("/"), page("/a")]);
    for unsafe_url in [
        "https://evil.site.example.com/x",
        "https://meta.site.example.com/latest/meta-data/",
        "https://ten.site.example.com/y",
        "http://127.0.0.1/z",
        "http://169.254.169.254/latest/meta-data/",
    ] {
        assert_eq!(e.hits(unsafe_url), 0, "{unsafe_url}");
    }
    let out = &view["steps"][0]["output"];
    assert_eq!(out["skipped_unsafe"], 3, "{out}");
    assert_eq!(out["skipped_unresolvable"], 0, "{out}");
    assert_eq!(out["pages"], 2, "{out}");
}

#[tokio::test]
async fn crawl_whose_start_page_is_not_public_fails_with_no_pages() {
    let e = env(site(), 10).await;
    let parent = e
        .accepted(&crawl_body(
            json!({"url": "https://evil.site.example.com/"}),
        ))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "no_pages_discovered", "{view}");
    assert_eq!(view["steps"][0]["attempt"], 1, "not retried: {view}");
    assert_eq!(view["children"]["total"], 0);
    assert!(e.scraper.hits.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------------------------------------
// sitemap

#[tokio::test]
async fn sitemap_urlset_filters_and_dedupes() {
    let e = env(Scraper::default(), 10).await;
    let parent = e
        .accepted(&sitemap_body(json!({
            "url": e.map("sitemap.xml"), "include": ["/docs/"], "exclude": ["/old/"]
        })))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    let children = e.children(parent).await;
    let urls: Vec<String> = children.iter().map(|c| c.0.clone()).collect();
    assert_eq!(urls, vec![page("/docs/a"), page("/docs/b")]);
    // Sitemap children scrape their page themselves.
    for (url, status, source) in &children {
        assert_eq!(status, "completed", "{url}");
        assert!(source.get("prefetched").is_none());
        assert_eq!(e.hits(url), 1);
    }
    assert_eq!(view["children"]["by_status"]["completed"], 2);
    // A parent without source_id / source_run: its children send neither.
    let received = e.received.lock().unwrap().clone();
    assert_eq!(received.len(), 2);
    for body in &received {
        assert!(body.get("source_id").is_none(), "{body}");
        assert!(body.get("source_run").is_none(), "{body}");
        for field in ["topic_keys", "supersedes", "provenance"] {
            assert!(body.get(field).is_none(), "{body}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// url jobs

#[tokio::test]
async fn url_job_forwards_source_id_and_source_run_to_strata() {
    let e = env(site(), 10).await;
    let (s, v) = e
        .post(&json!({
            "store_id": leaf(), "url": page("/a"),
            "source_id": "care-bus-web-1", "source_run": " run-9 ",
        }))
        .await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    let job = Uuid::parse_str(v["jobs"][0]["job_id"].as_str().unwrap()).unwrap();
    let view = e.run_to_end(job).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(
        view["meta"]["source_run"], "run-9",
        "trimmed and kept: {view}"
    );
    let received = e.received.lock().unwrap().clone();
    assert_eq!(received.len(), 1);
    assert_eq!(
        received[0]["source_id"], "care-bus-web-1",
        "{}",
        received[0]
    );
    assert_eq!(received[0]["source_run"], "run-9", "{}", received[0]);
}

#[tokio::test]
async fn url_jobs_forward_topic_keys_supersedes_and_provenance_per_item() {
    let e = env(site(), 10).await;
    let (s, v) = e
        .post(&json!({
            "store_id": leaf(),
            "topic_keys": ["hr/leave", "hr/leave", "hr/a"], "supersedes": ["hr/old"],
            "provenance": provenance(" CC-BY-4.0 "),
            "urls": [
                page("/a"),
                {"url": page("/b"), "topic_keys": ["hr/b"], "provenance": provenance("MIT")},
            ],
        }))
        .await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    let ids: Vec<Uuid> = v["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| Uuid::parse_str(j["job_id"].as_str().unwrap()).unwrap())
        .collect();
    assert_eq!(ids.len(), 2, "{v}");
    for id in &ids {
        assert_eq!(e.run_to_end(*id).await["status"], "completed");
    }
    // Kept in meta (validated: sorted, deduplicated, trimmed), the item's own replacing the
    // request's field by field.
    let a = e.job(ids[0]).await;
    assert_eq!(a["meta"]["topic_keys"], json!(["hr/a", "hr/leave"]), "{a}");
    assert_eq!(a["meta"]["supersedes"], json!(["hr/old"]), "{a}");
    assert_eq!(a["meta"]["provenance"], provenance("CC-BY-4.0"), "{a}");
    let received = e.received.lock().unwrap().clone();
    assert_eq!(received.len(), 2);
    let sent = |path: &str| {
        received
            .iter()
            .find(|b| b["source"] == json!(page(path)))
            .cloned()
            .unwrap_or_else(|| panic!("{path} delivered: {received:?}"))
    };
    let (ba, bb) = (sent("/a"), sent("/b"));
    assert_eq!(ba["topic_keys"], json!(["hr/a", "hr/leave"]), "{ba}");
    assert_eq!(ba["supersedes"], json!(["hr/old"]), "{ba}");
    assert_eq!(ba["provenance"], provenance("CC-BY-4.0"), "{ba}");
    assert_eq!(bb["topic_keys"], json!(["hr/b"]), "{bb}");
    assert_eq!(bb["supersedes"], json!(["hr/old"]), "{bb}");
    assert_eq!(bb["provenance"], provenance("MIT"), "{bb}");
}

#[tokio::test]
async fn strata_licence_refusal_fails_the_job_as_provenance_rejected() {
    let e = env(site(), 10).await;
    let (s, v) = e
        .post(&json!({"store_id": leaf(), "url": page("/a"),
                      "provenance": provenance("all-rights-reserved")}))
        .await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    let job = Uuid::parse_str(v["jobs"][0]["job_id"].as_str().unwrap()).unwrap();
    let view = e.run_to_end(job).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "provenance_rejected", "{view}");
    let msg = view["error"]["message"].as_str().unwrap();
    assert!(msg.contains("all-rights-reserved"), "{view}");
    // Terminal: delivered once, not retried.
    assert_eq!(e.received.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn bad_document_fields_are_refused_before_any_job() {
    let e = env(site(), 10).await;
    let url = page("/a");
    let mut no_licence = provenance("CC-BY-4.0");
    no_licence.as_object_mut().unwrap().remove("license");
    let many: Vec<String> = (0..33).map(|i| format!("k{i}")).collect();
    let bodies = [
        json!({"store_id": leaf(), "url": url, "topic_keys": ["Upper"]}),
        json!({"store_id": leaf(), "url": url, "topic_keys": many}),
        json!({"store_id": leaf(), "url": url, "supersedes": ["x".repeat(129)]}),
        json!({"store_id": leaf(), "url": url, "topic_keys": "hr/leave"}),
        json!({"store_id": leaf(), "url": url, "provenance": no_licence}),
        json!({"store_id": leaf(), "url": url,
               "provenance": {"source_url": url, "license": "MIT", "retrieved_at": "today"}}),
        json!({"store_id": leaf(), "url": url,
               "provenance": {"source_url": " ", "license": "MIT",
                              "retrieved_at": "2026-10-21T08:00:00Z"}}),
        json!({"store_id": leaf(), "url": url, "provenance": {
               "source_url": url, "license": "MIT", "retrieved_at": "2026-10-21T08:00:00Z",
               "extra": 1}}),
        json!({"store_id": leaf(), "urls": [{"url": url, "topic_keys": ["a b"]}]}),
        json!({"store_id": leaf(), "urls": [{"url": url, "title": "x"}]}),
        json!({"store_id": leaf(), "urls": [7]}),
        json!({"store_id": leaf(), "topic_keys": ["Bad"],
               "source": {"kind": "crawl", "config": {"url": page("/")}}}),
        json!({"store_id": leaf(), "provenance": {"license": "MIT"},
               "source": {"kind": "sitemap", "config": {"url": page("/sitemap.xml")}}}),
    ];
    for body in &bodies {
        let (s, v) = e.post(body).await;
        assert!(
            s == StatusCode::BAD_REQUEST || s == StatusCode::UNPROCESSABLE_ENTITY,
            "{body}: {s} {v}"
        );
    }
    assert_eq!(e.job_count().await, 0);
}

#[tokio::test]
async fn source_run_without_source_id_or_malformed_is_refused() {
    let e = env(site(), 10).await;
    let bodies = [
        json!({"store_id": leaf(), "url": page("/a"), "source_run": "run-1"}),
        json!({"store_id": leaf(), "url": page("/a"), "source_id": "s", "source_run": ""}),
        json!({"store_id": leaf(), "url": page("/a"), "source_id": "s",
               "source_run": "x".repeat(201)}),
        json!({"store_id": leaf(), "url": page("/a"), "source_id": "s", "source_run": "a\nb"}),
        json!({"store_id": leaf(), "source_run": "run-1",
               "source": {"kind": "crawl", "config": {"url": page("/")}}}),
    ];
    for body in &bodies {
        let (s, v) = e.post(body).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{body}: {v}");
    }
    assert_eq!(e.job_count().await, 0);
}

#[tokio::test]
async fn sitemap_index_recurses_gunzips_and_caps_max_urls() {
    let e = env(Scraper::default(), 10).await;
    let parent = e
        .accepted(&sitemap_body(json!({"url": e.map("index.xml")})))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    // s1.xml.gz (gzip), nested.xml → s2.xml (level 2); missing.xml (404) is skipped.
    assert_eq!(
        urls,
        vec![page("/g/1"), page("/g/2"), page("/n/1"), page("/n/2")]
    );
    assert_eq!(view["steps"][0]["output"]["sitemaps_skipped"], 1, "{view}");

    let parent = e
        .accepted(&sitemap_body(
            json!({"url": e.map("index.xml"), "max_urls": 3}),
        ))
        .await;
    e.run_to_end(parent).await;
    assert_eq!(e.children(parent).await.len(), 3);
}

#[tokio::test]
async fn sitemap_root_failure_fails_the_parent() {
    let e = env(Scraper::default(), 10).await;
    let parent = e
        .accepted(&sitemap_body(json!({"url": e.map("nope.xml")})))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "source_rejected", "{view}");
    assert_eq!(view["steps"][0]["attempt"], 1, "a 404 is not retried");
    assert_eq!(view["children"]["total"], 0);
}

#[tokio::test]
async fn sitemap_that_yields_no_page_fails_instead_of_completing_empty() {
    let e = env(Scraper::default(), 10).await;
    // An empty urlset, and a urlset the filters reduce to nothing.
    for config in [
        json!({"url": e.map("empty.xml")}),
        json!({"url": e.map("sitemap.xml"), "include": ["/nothing-matches/"]}),
    ] {
        let parent = e.accepted(&sitemap_body(config.clone())).await;
        let view = e.run_to_end(parent).await;
        assert_eq!(view["status"], "failed", "{config}: {view}");
        assert_eq!(
            view["error"]["code"], "no_pages_discovered",
            "{config}: {view}"
        );
        assert_eq!(view["steps"][0]["attempt"], 1, "not retried: {view}");
        assert_eq!(view["children"]["total"], 0, "{view}");
        assert!(e.children(parent).await.is_empty());
    }
    assert!(e.scraper.hits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn sitemap_index_and_urlset_reads_are_bounded() {
    let e = env(Scraper::default(), 10).await;
    // An index naming MANY sitemaps: at most SITEMAP_MAX_CHILD_SITEMAPS are queued (and
    // fetched); the rest are counted as skipped, never held or fetched.
    let parent = e
        .accepted(&sitemap_body(json!({"url": e.map("many.xml")})))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    let out = &view["steps"][0]["output"];
    assert_eq!(out["sitemaps_queued"], SITEMAP_MAX_CHILD_SITEMAPS, "{out}");
    assert_eq!(
        out["sitemaps_fetched"],
        SITEMAP_MAX_CHILD_SITEMAPS + 1,
        "{out}"
    );
    assert_eq!(
        out["sitemaps_skipped"],
        MANY - SITEMAP_MAX_CHILD_SITEMAPS,
        "{out}"
    );
    assert_eq!(e.map_hits("m/"), SITEMAP_MAX_CHILD_SITEMAPS);
    assert_eq!(out["urls"], 1, "{out}");
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    assert_eq!(urls, vec![page("/m/same")]);

    // A urlset far larger than max_urls: reading stops at the max_urls-th accepted URL.
    let parent = e
        .accepted(&sitemap_body(
            json!({"url": e.map("big.xml"), "max_urls": 5}),
        ))
        .await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    let out = &view["steps"][0]["output"];
    assert_eq!(out["locs_read"], 5, "{out}");
    assert_eq!(out["sitemaps_truncated"], 1, "{out}");
    assert_eq!(out["urls"], 5, "{out}");
    let urls: Vec<String> = e.children(parent).await.into_iter().map(|c| c.0).collect();
    assert_eq!(
        urls,
        (0..5)
            .map(|i| page(&format!("/big/{i}")))
            .collect::<Vec<_>>()
    );
}

// ---------------------------------------------------------------------------------------------
// syncing a source again

const UNCHANGED: [&str; 2] = ["acquire", "deliver"];

#[tokio::test]
async fn a_second_crawl_processes_only_the_page_that_changed() {
    let e = env(site(), 10).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    let (first, _) = e.sync(&body).await;
    let before = e.delivered(first).await;
    assert!(
        before
            .values()
            .all(|(kinds, _)| kinds.len() > UNCHANGED.len())
    );

    let changed = "The text is new.".to_string();
    e.scraper.text.lock().unwrap().insert(page("/a"), changed);
    e.received.lock().unwrap().clear();
    let (second, view) = e.sync(&body).await;
    let after = e.delivered(second).await;
    assert_eq!(after.len(), before.len());
    for (url, (kinds, docs)) in &after {
        // The same document, changed or not.
        assert_eq!(docs, &before[url].1, "{url}");
        assert_eq!(*kinds == UNCHANGED, *url != page("/a"), "{url}: {kinds:?}");
    }
    assert_eq!(view["steps"][0]["output"]["complete"], true, "{view}");
    // Every page is delivered under its key; the unchanged text is the text of the first run.
    let received = e.received.lock().unwrap().clone();
    assert_eq!(received.len(), after.len());
    assert!(
        received
            .iter()
            .all(|b| after.contains_key(b["item_key"].as_str().unwrap()))
    );

    // A third run compares with the second.
    let (third, _) = e.sync(&body).await;
    let again = e.delivered(third).await;
    assert!(
        again.values().all(|(kinds, _)| *kinds == UNCHANGED),
        "{again:?}"
    );
}

#[tokio::test]
async fn other_options_build_an_unchanged_page_again() {
    let e = env(site(), 10).await;
    let mut body = crawl_body(json!({"url": page("/"), "max_pages": 1}));
    e.sync(&body).await;
    body["options"] = json!({"captions": true});
    let (second, _) = e.sync(&body).await;
    let kinds = &e.delivered(second).await[&page("/")].0;
    assert!(kinds.len() > UNCHANGED.len(), "{kinds:?}");
}

#[tokio::test]
async fn a_page_with_an_unchanged_lastmod_is_not_read_again() {
    let e = env(Scraper::default(), 10).await;
    let mut body = sitemap_body(json!({"url": e.map("sitemap.xml")}));
    body["source_id"] = json!("map-1");
    let (first, _) = e.sync(&body).await;
    let (second, _) = e.sync(&body).await;
    let (before, after) = (e.delivered(first).await, e.delivered(second).await);
    assert_eq!(after.len(), 4);
    for (url, (kinds, docs)) in &after {
        assert_eq!(e.hits(url), 1, "{url}");
        assert_eq!(*kinds, UNCHANGED, "{url}");
        assert_eq!(docs, &before[url].1, "{url}");
    }

    // Read too long ago: read again, and found unchanged by its content.
    sqlx::query("UPDATE source_items SET fetched_at = fetched_at - interval '8 days'")
        .execute(&e.db.pool)
        .await
        .unwrap();
    let (third, _) = e.sync(&body).await;
    for (url, (kinds, _)) in &e.delivered(third).await {
        assert_eq!(e.hits(url), 2, "{url}");
        assert_eq!(*kinds, UNCHANGED, "{url}");
    }
}

#[tokio::test]
async fn a_page_that_is_gone_completes_without_a_document() {
    let e = env(site(), 10).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    assert!(e.items().await.contains(&page("/a")));
    let gone = "HTTP 404: Not Found".to_string();
    e.scraper.broken.lock().unwrap().insert(page("/a"), gone);
    let (second, view) = e.sync(&body).await;
    assert_eq!(view["children"]["by_status"]["failed"], 0, "{view}");
    assert!(e.delivered(second).await[&page("/a")].1.is_empty());
    assert!(!e.held().await.contains(&page("/a")));
    assert_eq!(view["document_ids"], json!([]), "{view}");
}

/// The caller deletes what a completed run does not name: a run that stopped at its page cap
/// names the documents of the pages it did not reach.
#[tokio::test]
async fn a_capped_crawl_keeps_the_documents_of_pages_it_did_not_reach() {
    let e = env(site(), 10).await;
    let config = json!({"url": page("/"), "max_depth": 1});
    let (first, _) = e.sync(&crawl_body(config)).await;
    let all: HashSet<Uuid> = e
        .delivered(first)
        .await
        .into_values()
        .flat_map(|d| d.1)
        .collect();
    let known = e.items().await;

    // One page short of the whole site: the page left in the queue must count as not reached.
    let short = crawl_body(json!({"url": page("/"), "max_depth": 1, "max_pages": all.len() - 1}));
    let (short, view) = e.sync(&short).await;
    let out = &view["steps"][0]["output"];
    assert_eq!(out["complete"], false, "{view}");
    assert_eq!(out["frontier_left"], 1, "{view}");
    let kept: HashSet<Uuid> = serde_json::from_value(view["document_ids"].clone()).unwrap();
    assert_eq!(kept.len(), 1);
    assert!(kept.is_subset(&all));
    assert_eq!(e.unnamed(short).await, Vec::<String>::new());
    assert_eq!(e.items().await, known);
}

#[tokio::test]
async fn a_page_no_longer_linked_is_forgotten_after_a_complete_crawl() {
    let e = env(site(), 10).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    assert!(e.items().await.contains(&page("/c")));
    e.relink("/a", &[]);
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["complete"], true, "{view}");
    assert!(!e.held().await.contains(&page("/c")));
    assert_eq!(view["document_ids"], json!([]), "{view}");
    assert!(view["meta"].get("kept").is_none(), "{view}");
}

/// The page that links to /c cannot be read: /c is not gone.
#[tokio::test]
async fn a_page_that_cannot_be_read_hides_nothing_it_links_to() {
    let e = env(site(), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    let (first, _) = e.sync(&body).await;
    let before = e.held().await;
    let down = "HTTP 503: Service Unavailable".to_string();
    e.scraper.broken.lock().unwrap().insert(page("/a"), down);
    let (_, view) = e.sync(&body).await;
    let out = &view["steps"][0]["output"];
    assert_eq!(
        (&out["unopened"], &out["complete"]),
        (&json!(1), &json!(false)),
        "{view}"
    );
    assert_eq!(e.held().await, before);
    let kept: Vec<Uuid> = serde_json::from_value(view["document_ids"].clone()).unwrap();
    assert!(kept.contains(&e.delivered(first).await[&page("/c")].1[0]));
}

fn hub(paths: &[&str]) -> Vec<String> {
    paths.iter().map(|p| page(p)).collect()
}

#[tokio::test]
async fn a_run_that_would_remove_most_pages_is_held_until_accepted() {
    let mut s = Scraper::default();
    let all = hub(&["/1", "/2", "/3", "/4", "/5", "/6", "/7", "/8"]);
    s.links.insert(page("/"), all.clone());
    let e = env(s, 10).await;
    let mut body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let before = e.held().await;
    assert_eq!(before.len(), 9);

    let left = hub(&["/1"]);
    e.scraper.relinked.lock().unwrap().insert(page("/"), left);
    let (_, view) = e.sync(&body).await;
    let out = &view["steps"][1]["output"];
    assert_eq!((&out["held"], &out["removed"]), (&json!(true), &json!(0)));
    let counts = json!({"known": 9, "to_remove": 7});
    assert_eq!(view["meta"]["held"], counts, "{view}");
    assert_eq!(e.held().await, before);
    // A caller that deletes what the run does not name deletes nothing either.
    assert_eq!(view["document_ids"].as_array().unwrap().len(), 7, "{view}");

    body["accept_removals"] = json!(true);
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][1]["output"]["removed"], 7, "{view}");
    assert!(view["meta"].get("held").is_none(), "{view}");
    assert_eq!(view["document_ids"], json!([]), "{view}");
    assert_eq!(e.held().await, hub(&["/", "/1"]));
}

#[tokio::test]
async fn two_sitemap_jobs_of_one_source_do_not_erase_each_other() {
    let e = env(Scraper::default(), 10).await;
    let of = |include: &str| {
        let mut body = sitemap_body(json!({"url": e.map("sitemap.xml"), "include": [include]}));
        body["source_id"] = json!("map-1");
        body
    };
    for include in ["/docs/", "/blog/", "/docs/"] {
        let (_, view) = e.sync(&of(include)).await;
        assert_eq!(view["steps"][1]["output"]["to_remove"], 0, "{view}");
    }
    assert_eq!(
        e.held().await,
        hub(&["/blog/d", "/docs/a", "/docs/b", "/old/docs/c"])
    );
}

#[tokio::test]
async fn a_page_stays_while_another_walk_of_the_source_finds_it() {
    let mut s = Scraper::default();
    s.links.insert(page("/"), hub(&["/a", "/b"]));
    s.links.insert(page("/other"), hub(&["/b"]));
    let e = env(s, 10).await;
    let (one, two) = (
        crawl_body(json!({"url": page("/")})),
        crawl_body(json!({"url": page("/other")})),
    );
    e.sync(&one).await;
    e.sync(&two).await;
    e.relink("/", &["/a"]);
    e.sync(&one).await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/b", "/other"]));
    e.relink("/other", &[]);
    e.sync(&two).await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/other"]));
}

const DOWN: &str = "HTTP 503: Service Unavailable";
/// Makes every known page one that was delivered before walks were recorded.
const BEFORE_WALKS: &str = "UPDATE source_items SET walks = '{}'";

fn star(paths: &[&str]) -> Scraper {
    let mut s = Scraper::default();
    s.links.insert(page("/"), hub(paths));
    s
}

/// The start page answers 200 and links to nothing: what was delivered before walks were recorded
/// is asked for page by page, and is named by the run whatever the answer.
#[tokio::test]
async fn pages_from_before_walks_survive_a_crawl_that_finds_one_page() {
    let e = env(star(&["/1", "/2", "/3", "/4", "/5", "/6"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let before = e.held().await;
    e.sql(BEFORE_WALKS).await;
    e.relink("/", &[]);
    // One changed, one signs the reader out, one is down, one redirects.
    let texts = [
        ("/3", "New text. ".repeat(50)),
        ("/4", "Password".to_string()),
    ];
    for (path, text) in texts {
        e.scraper.text.lock().unwrap().insert(page(path), text);
    }
    let login = "Log in".to_string();
    e.scraper.title.lock().unwrap().insert(page("/4"), login);
    e.scraper.form.lock().unwrap().insert(page("/4"));
    e.fails("/5", DOWN);
    let home = page("/");
    e.scraper.lands_on.lock().unwrap().insert(page("/6"), home);
    let documents = e.held.items.lock().unwrap().clone();
    let (run, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["asked"], 6, "{view}");
    // A page that could not be read fails no job: nothing links to it any more.
    assert_eq!(view["children"]["by_status"]["completed"], 7, "{view}");
    assert_eq!(e.held().await, before);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
    assert_eq!(view["document_ids"].as_array().unwrap().len(), 6, "{view}");
    let kept = json!({"unclaimed": 6, "other_walks": 0});
    assert_eq!(view["meta"]["kept"], kept, "{view}");

    // An answer makes none of them a page of this walk, which could then miss it.
    let (run, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["asked"], 0, "{view}");
    assert_eq!(view["steps"][1]["output"]["to_remove"], 0, "{view}");
    assert_eq!(view["meta"]["kept"], kept, "{view}");
    assert_eq!(*e.held.items.lock().unwrap(), documents);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_page_that_was_gone_before_walks_were_recorded_is_removed() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    e.sql(BEFORE_WALKS).await;
    e.relink("/", &["/b"]);
    e.fails("/a", "HTTP 404: Not Found");
    e.sync(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/b"]));
}

/// Pages this run says nothing about do not make its removals look like a small share.
#[tokio::test]
async fn pages_of_no_walk_do_not_dilute_the_held_share() {
    let old = ["/old/1", "/old/2", "/old/3", "/old/4", "/old/5", "/old/6"];
    let old = [&old[..], &["/old/7", "/old/8", "/old/9"]].concat();
    let e = env(star(&[&["/1", "/2", "/3", "/4"][..], &old[..]].concat()), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let before = e.held().await;
    e.sql("UPDATE source_items SET walks = '{}' WHERE item_key LIKE '%/old/%'")
        .await;
    for path in &old {
        e.fails(path, DOWN);
    }
    e.relink("/", &["/1"]);
    let (_, view) = e.sync(&body).await;
    let counts = json!({"known": 5, "to_remove": 3});
    assert_eq!(view["meta"]["held"], counts, "{view}");
    assert_eq!(e.held().await, before);
}

/// Pages the run itself added do not either.
#[tokio::test]
async fn pages_added_by_the_run_do_not_dilute_the_held_share() {
    let e = env(star(&["/1", "/2", "/3", "/4"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let new = [
        "/1", "/n/1", "/n/2", "/n/3", "/n/4", "/n/5", "/n/6", "/n/7", "/n/8",
    ];
    e.relink("/", &new);
    let (_, view) = e.sync(&body).await;
    let counts = json!({"known": 5, "to_remove": 3});
    assert_eq!(view["meta"]["held"], counts, "{view}");
}

#[tokio::test]
async fn unclaimed_pages_are_asked_for_in_turns() {
    let e = env(Scraper::default(), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    e.sql(
        "INSERT INTO source_items (tenant, store_id, source_id, item_key, document_id, url,
                                   fingerprint, options, fetched_at, seen_at, first_seen_at,
                                   signed_in)
         SELECT tenant, store_id, source_id, item_key || 'x/' || n, gen_random_uuid(),
                item_key || 'x/' || n, '', '{}', fetched_at, seen_at, first_seen_at, false
         FROM source_items, generate_series(1, 150) n",
    )
    .await;
    let paths: Vec<String> = (1..=150).map(|n| format!("/x/{n}")).collect();
    for path in &paths {
        e.fails(path, DOWN);
    }
    let asked = || paths.iter().map(|p| e.hits(&page(p))).sum::<usize>();
    let (run, _) = e.sync(&body).await;
    assert_eq!(asked(), 100);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
    // Then the others, and then none until a week has passed.
    for _ in 0..2 {
        e.sync(&body).await;
        assert_eq!(asked(), 150);
    }
    e.sql("UPDATE source_items SET asked_at = asked_at - interval '8 days'")
        .await;
    e.sync(&body).await;
    assert_eq!(asked(), 250);
}

#[tokio::test]
async fn a_changed_start_url_keeps_and_names_the_pages_of_the_old_one() {
    let mut s = star(&["/a", "/b", "/c"]);
    s.links.insert(page("/new"), hub(&["/a"]));
    let e = env(s, 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let changed = crawl_body(json!({"url": page("/new")}));
    let all = hub(&["/", "/a", "/b", "/c", "/new"]);
    let (run, view) = e.sync(&changed).await;
    assert_eq!(e.held().await, all);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
    let kept = json!({"unclaimed": 0, "other_walks": 3});
    assert_eq!(view["meta"]["kept"], kept, "{view}");
    // The other job may still run: they were delivered just now.
    assert_eq!(view["steps"][0]["output"]["asked"], 0, "{view}");

    // It does not. What still answers stays, however often this job runs.
    e.sql("UPDATE source_items SET seen_at = seen_at - interval '8 days'")
        .await;
    e.fails("/b", "HTTP 404: Not Found");
    let (_, view) = e.sync(&changed).await;
    assert_eq!(view["steps"][0]["output"]["asked"], 3, "{view}");
    for _ in 0..2 {
        assert_eq!(e.held().await, hub(&["/", "/a", "/c", "/new"]));
        let (run, view) = e.sync(&changed).await;
        assert_eq!(e.unnamed(run).await, Vec::<String>::new());
        let kept = json!({"unclaimed": 0, "other_walks": 2});
        assert_eq!(view["meta"]["kept"], kept, "{view}");
    }
}

/// Job A runs twice after the upgrade before job B runs at all.
#[tokio::test]
async fn a_job_does_not_adopt_the_pages_of_another_job() {
    let mut s = star(&["/a"]);
    s.links.insert(page("/b"), hub(&["/b/1", "/a"]));
    let e = env(s, 1).await;
    let (a, b) = (
        crawl_body(json!({"url": page("/")})),
        crawl_body(json!({"url": page("/b")})),
    );
    // A page of neither: a url job delivered it.
    let single = json!({
        "store_id": leaf(), "url": page("/u"), "source_id": "care-bus-crawl-1",
        "options": {"captions": false},
    });
    let (_, v) = e.post(&single).await;
    let job = Uuid::parse_str(v["jobs"][0]["job_id"].as_str().unwrap()).unwrap();
    e.run_to_end(job).await;
    e.sync(&b).await;
    e.sync(&a).await;
    let all = hub(&["/", "/a", "/b", "/b/1", "/u"]);
    e.sql(BEFORE_WALKS).await;
    for _ in 0..2 {
        let (run, view) = e.sync(&a).await;
        assert_eq!(view["steps"][1]["output"]["to_remove"], 0, "{view}");
        assert_eq!(e.held().await, all);
        assert_eq!(e.unnamed(run).await, Vec::<String>::new());
    }
    // Nor does it take over the pages it shares with a job that has not run for a long time.
    e.sync(&b).await;
    e.sql("UPDATE source_items SET seen_at = seen_at - interval '200 days'")
        .await;
    e.relink("/", &[]);
    for _ in 0..2 {
        e.sync(&a).await;
        assert_eq!(e.held().await, all);
    }
}

/// To a reader without the credential the site denies that /p and /q exist.
#[tokio::test]
async fn a_job_without_the_credential_does_not_judge_pages_read_with_one() {
    let mut s = star(&["/a", "/p"]);
    s.links.insert(page("/in"), hub(&["/p", "/q"]));
    s.private.extend(hub(&["/in", "/p", "/q"]));
    let e = env(s, 1).await;
    let inside = signed_in(json!({"url": page("/in")}));
    let public = crawl_body(json!({"url": page("/")}));
    let all = hub(&["/", "/a", "/in", "/p", "/q"]);
    e.sync(&inside).await;
    e.sync(&public).await;
    assert_eq!(e.held().await, all);

    // Nor are they asked for, whether they are known to need a credential or that is not known.
    e.sql("UPDATE source_items SET seen_at = seen_at - interval '8 days'")
        .await;
    let (_, view) = e.sync(&public).await;
    assert_eq!(view["steps"][0]["output"]["asked"], 0, "{view}");
    e.sql(BEFORE_WALKS).await;
    e.sql("UPDATE source_items SET signed_in = NULL").await;
    let (run, view) = e.sync(&public).await;
    assert_eq!(view["steps"][0]["output"]["asked"], 0, "{view}");
    assert_eq!(e.held().await, all);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());

    // The job that has it does judge them.
    e.sync(&inside).await;
    e.fails("/q", "HTTP 404: Not Found");
    e.sync(&inside).await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/in", "/p"]));
}

#[tokio::test]
async fn the_same_crawl_without_its_credential_is_another_walk() {
    let e = env(star(&["/a", "/b"]), 1).await;
    e.sync(&signed_in(json!({"url": page("/")}))).await;
    let before = e.held().await;
    // Without a session the start page shows fewer links.
    e.relink("/", &["/a"]);
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    assert_eq!(e.held().await, before);
}

/// /old redirected to /new, and answers 404 now. /new is asked itself.
#[tokio::test]
async fn a_page_whose_redirecting_address_is_gone_goes_only_when_it_is_gone_itself() {
    let e = env(star(&["/old", "/down"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    let new = page("/new");
    e.scraper.lands_on.lock().unwrap().insert(page("/old"), new);
    e.sync(&body).await;
    // The walk is not complete: nothing goes because it is missing.
    e.fails("/down", DOWN);
    e.fails("/old", "HTTP 404: Not Found");
    e.sync_partly(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/down", "/new"]));
    e.sql("UPDATE source_items SET asked_at = NULL").await;
    e.fails("/new", "HTTP 404: Not Found");
    e.sync_partly(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/down"]));
}

/// The caller takes a run without documents for a failed one; the kept documents must not hide it.
#[tokio::test]
async fn a_run_whose_pages_give_no_document_fails_and_removes_nothing() {
    let e = env(Scraper::default(), 1).await;
    let mut body = sitemap_body(json!({"url": e.map("sitemap.xml")}));
    body["source_id"] = json!("map-1");
    body["accept_removals"] = json!(true);
    e.sync(&body).await;
    let before = e.held().await;
    // Past the time a <lastmod> is believed.
    e.sql("UPDATE source_items SET fetched_at = fetched_at - interval '8 days'")
        .await;
    for path in ["/docs/a", "/docs/b", "/old/docs/c", "/blog/d"] {
        e.fails(path, "HTTP 404: Not Found");
    }
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "no_documents", "{view}");
    assert_eq!(e.held().await, before);
}

#[tokio::test]
async fn a_failing_strata_ends_an_attempt_early_and_the_next_starts_elsewhere() {
    let e = env(star(&["/1", "/2", "/3", "/4", "/5", "/6"]), 2).await;
    let mut body = crawl_body(json!({"url": page("/")}));
    body["accept_removals"] = json!(true);
    e.sync(&body).await;
    e.relink("/", &[]);
    let stuck = hub(&["/1", "/2", "/3"]);
    e.held.refuses.lock().unwrap().extend(stuck.clone());
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["error"]["code"], "removal_unavailable", "{view}");
    let order = ["/1", "/2", "/3", "/4", "/5", "/6", "/1", "/2", "/3"];
    assert_eq!(*e.held.removals.lock().unwrap(), hub(&order));
    assert_eq!(e.held().await, hub(&["/", "/1", "/2", "/3"]));
}

#[tokio::test]
async fn many_removals_are_shared_out_over_several_steps() {
    let limits = Limits {
        retract_slice_s: 0,
        ..Limits::default()
    };
    let e = env_with(star(&["/1", "/2", "/3", "/4"]), limits).await;
    let mut body = crawl_body(json!({"url": page("/")}));
    body["accept_removals"] = json!(true);
    e.sync(&body).await;
    e.relink("/", &[]);
    let (_, view) = e.sync(&body).await;
    // One removal per step, and one step that ends the run.
    let steps = view["steps"].as_array().unwrap();
    let retracts = steps.iter().filter(|s| s["kind"] == "retract").count();
    assert_eq!(retracts, 5, "{view}");
    assert_eq!(e.held().await, hub(&["/"]));
}

/// A page at the depth limit with more links than are kept: /b may be among those cut off.
#[tokio::test]
async fn links_cut_off_beyond_the_depth_make_a_crawl_incomplete() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    e.relink("/", &["/a"]);
    let mut links: Vec<String> = (0..1000).map(|i| page(&format!("/x/{i}"))).collect();
    links.push(page("/b"));
    let from = page("/a");
    e.scraper.relinked.lock().unwrap().insert(from, links);
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["complete"], false, "{view}");
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
}

/// Depth 1 opens / and /a and sees the link to /b; it knows nothing about /c.
#[tokio::test]
async fn a_lowered_max_depth_removes_nothing() {
    let mut s = star(&["/a"]);
    s.links.insert(page("/a"), hub(&["/b"]));
    s.links.insert(page("/b"), hub(&["/c"]));
    let e = env(s, 1).await;
    e.sync(&crawl_body(json!({"url": page("/"), "max_depth": 3})))
        .await;
    let before = e.held().await;
    assert_eq!(before.len(), 4);
    let shallow = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    let (run, view) = e.sync(&shallow).await;
    assert_eq!(view["steps"][0]["output"]["complete"], true, "{view}");
    assert_eq!(e.held().await, before);
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_page_still_linked_beyond_the_depth_is_not_absent() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    // /b moves one level down, past the depth.
    e.relink("/", &["/a"]);
    e.relink("/a", &["/b"]);
    let (run, _) = e.sync(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
    assert_eq!(e.unnamed(run).await, Vec::<String>::new());
    // No link is left: a depth does not stop removals.
    e.relink("/a", &[]);
    e.sync(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/a"]));
}

impl Env {
    /// A run of `body` that starts now and discovers nothing before [`Env::resume`].
    async fn paused(&self, body: &Value) -> Uuid {
        let parent = self.accepted(body).await;
        self.run_after(parent, 3600.0).await;
        parent
    }

    async fn resume(&self, parent: Uuid) -> Value {
        self.run_after(parent, 0.0).await;
        self.run_to_end(parent).await
    }

    async fn run_after(&self, parent: Uuid, seconds: f64) {
        sqlx::query(
            "UPDATE ingest_steps SET run_after = now() + make_interval(secs => $2)
             WHERE job_id = $1",
        )
        .bind(parent)
        .bind(seconds)
        .execute(&self.db.pool)
        .await
        .unwrap();
    }
}

/// A run that started first and ends last, and no longer finds /a.
#[tokio::test]
async fn a_page_a_newer_run_delivered_is_not_removed() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let older = e.paused(&body).await;
    e.sync(&body).await;
    e.relink("/", &["/b"]);
    let view = e.resume(older).await;
    assert_eq!(view["steps"][1]["output"]["to_remove"], 0, "{view}");
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
    assert_eq!(e.unnamed(older).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_page_a_newer_run_found_but_did_not_deliver_is_not_removed() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let older = e.paused(&body).await;
    e.fails("/a", DOWN);
    e.sync(&body).await;
    e.relink("/", &["/b"]);
    let view = e.resume(older).await;
    let out = &view["steps"][1]["output"];
    assert_eq!((&out["to_remove"], &out["removed"]), (&json!(1), &json!(0)));
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
    assert_eq!(e.unnamed(older).await, Vec::<String>::new());
}

impl Env {
    /// A url job of page `path`, on running workers, whose delivery of `key` strata has stored and
    /// not answered yet.
    async fn delivering(&self, path: &str, key: &str) -> Uuid {
        self.held.slow.lock().unwrap().insert(page(key));
        let job = self.url_job(path).await;
        self.until_waiting(key).await;
        job
    }

    /// A url job of page `path` that belongs to no run.
    async fn url_job(&self, path: &str) -> Uuid {
        let (_, v) = self
            .post(&json!({
                "store_id": leaf(), "url": page(path), "source_id": "care-bus-crawl-1",
                "options": {"captions": false},
            }))
            .await;
        Uuid::parse_str(v["jobs"][0]["job_id"].as_str().unwrap()).unwrap()
    }

    /// Until strata is at work on the page `key`, one of `Held::slow` or `Held::slow_removals`.
    async fn until_waiting(&self, key: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while !self.held.waiting.lock().unwrap().contains(&page(key)) {
            assert!(tokio::time::Instant::now() < deadline, "{key}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// A run that started before the delivery ends while strata works on it. The delivery is of a page
/// that /alias redirects to, so its job does not name the page.
#[tokio::test]
async fn a_page_being_delivered_is_not_removed() {
    let e = env(star(&["/a", "/b"]), 3).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let older = e.paused(&body).await;
    e.relink("/", &["/b"]);
    let lands = page("/a");
    e.scraper
        .lands_on
        .lock()
        .unwrap()
        .insert(page("/alias"), lands);
    let workers = e.start_workers();
    let job = e.delivering("/alias", "/a").await;
    e.run_after(older, 0.0).await;
    let view = e.ended(older).await;
    assert_eq!(view["steps"][1]["output"]["removed"], 0, "{view}");
    e.held.slow.lock().unwrap().clear();
    assert_eq!(e.ended(job).await["status"], "completed");
    workers.stop().await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
}

/// A run that started after the delivery began removes the page while strata works on it: the
/// document may be gone with it, so the page is delivered again.
#[tokio::test]
async fn a_page_removed_during_its_delivery_is_delivered_again() {
    let e = env(star(&["/a", "/b"]), 3).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    e.relink("/", &["/b"]);
    let workers = e.start_workers();
    let job = e.delivering("/a", "/a").await;
    let run = e.accepted(&body).await;
    let view = e.ended(run).await;
    assert_eq!(view["steps"][1]["output"]["removed"], 1, "{view}");
    e.held.slow.lock().unwrap().clear();
    let view = e.ended(job).await;
    assert_eq!(view["status"], "completed", "{view}");
    workers.stop().await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
}

/// The lock of a removal: a delivery waits for it.
#[tokio::test]
async fn a_delivery_waits_for_the_removal_of_its_page() {
    let e = env(star(&["/a"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let older = e.paused(&body).await;
    let pool = &e.db.pool;
    let parent = jobs::job(pool, tenant(), older).await.unwrap();
    let scope = Scope::of(&parent).unwrap();
    let key = page("/a");
    let lock = source_items::lock_for_removal(pool, scope, &parent, &key)
        .await
        .unwrap()
        .expect("nobody delivered it since the run started");
    let mut touch = Box::pin(source_items::touch(pool, scope, &key));
    let waits = tokio::time::timeout(Duration::from_millis(300), &mut touch).await;
    assert!(waits.is_err(), "a delivery started during the removal");
    drop(lock);
    assert!(touch.await.unwrap());
    // Seen since that run started, after it chose the page.
    let lock = source_items::lock_for_removal(pool, scope, &parent, &key).await;
    assert!(lock.unwrap().is_none());
}

#[tokio::test]
async fn a_page_strata_does_not_remove_blocks_no_other_and_is_tried_again() {
    let e = env(site(), 1).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    for path in ["/a", "/b"] {
        let gone = "HTTP 410: Gone".to_string();
        e.scraper.broken.lock().unwrap().insert(page(path), gone);
    }
    e.held.refuses.lock().unwrap().insert(page("/a"));
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "removal_unavailable", "{view}");
    let left = e.held().await;
    assert!(left.contains(&page("/a")) && !left.contains(&page("/b")));

    e.held.refuses.lock().unwrap().clear();
    let path = format!("/api/ingest/jobs/{parent}/retry");
    let (s, v) = e.call(reqwest::Method::POST, &path).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert!(!e.held().await.contains(&page("/a")));
}

/// A worker that died after strata removed the page and before the page was forgotten.
#[tokio::test]
async fn a_page_strata_already_removed_is_forgotten() {
    let e = env(site(), 1).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    let gone = "HTTP 404: Not Found".to_string();
    e.scraper.broken.lock().unwrap().insert(page("/a"), gone);
    let item = ("care-bus-crawl-1".to_string(), page("/a"));
    assert!(e.held.items.lock().unwrap().remove(&item).is_some());
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][1]["output"]["removed"], 1, "{view}");
    assert!(!e.held().await.contains(&page("/a")));
}

#[tokio::test]
async fn a_login_or_error_page_served_as_the_page_replaces_nothing() {
    let e = env(site(), 1).await;
    let body = crawl_body(json!({"url": page("/"), "max_depth": 1}));
    e.sync(&body).await;
    let (before, text) = (e.held().await, e.held_text(&page("/a")));
    let serve = |url: String, title: &str, text: &str| {
        let (titles, texts) = (&e.scraper.title, &e.scraper.text);
        titles.lock().unwrap().insert(url.clone(), title.into());
        texts.lock().unwrap().insert(url, text.into());
    };
    serve(page("/a"), "Log in | Example", "E-mail and password");
    e.scraper.form.lock().unwrap().extend(hub(&["/", "/a"]));
    serve(
        page("/b"),
        "Site under maintenance",
        "Please come back later.",
    );
    let (second, view) = e.sync(&body).await;
    let out = &view["steps"][0]["output"];
    assert_eq!(
        (&out["skipped_refused"], &out["complete"]),
        (&json!(2), &json!(false)),
        "{view}"
    );
    assert_eq!(e.delivered(second).await.len(), 2);
    assert_eq!(e.held().await, before);
    assert_eq!(e.held_text(&page("/a")), text);

    // A page read by its own job.
    let (_, v) = e
        .post(&json!({"store_id": leaf(), "url": page("/a"), "source_id": "care-bus-crawl-1"}))
        .await;
    let job = Uuid::parse_str(v["jobs"][0]["job_id"].as_str().unwrap()).unwrap();
    let view = e.run_to_end(job).await;
    assert_eq!(view["error"]["code"], "source_auth", "{view}");

    serve(page("/"), "Sign in", "Password");
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["error"]["code"], "source_auth", "{view}");
    assert_eq!(view["children"]["total"], 0, "{view}");
    assert_eq!(e.held().await, before);
    assert_eq!(e.held_text(&page("/a")), text);
}

// ---------------------------------------------------------------------------------------------
// a site behind a login

const SESSION: &str = "session=never-stored-4be1";

fn signed_in(config: Value) -> Value {
    let mut body = crawl_body(config);
    body["source"]["config"]["auth"] = json!({"type": "cookie"});
    body["source"]["credentials"] = json!({"secret": SESSION});
    body
}

#[tokio::test]
async fn a_credential_goes_to_its_origin_only_and_is_removed_with_the_run() {
    let e = env(site(), 10).await;
    let (parent, view) = e
        .sync(&signed_in(json!({"url": page("/"), "max_depth": 1})))
        .await;
    for body in e.scraper.bodies.lock().unwrap().iter() {
        let own = body["url"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{SITE}/"));
        let sent = body["headers"]["cookie"] == SESSION;
        assert_eq!(sent, own, "{}", body["url"]);
    }
    assert!(!view.to_string().contains(SESSION));
    let stored: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ingest_jobs j JOIN ingest_steps s ON s.job_id = j.id
         WHERE strpos(j::text || s::text, $1) > 0",
    )
    .bind(SESSION)
    .fetch_one(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(stored, 0);

    let held = "SELECT count(*) FROM source_credentials WHERE job_id = $1";
    source_credentials::sweep(&e.db.pool).await.unwrap();
    let left: i64 = sqlx::query_scalar(held)
        .bind(parent)
        .fetch_one(&e.db.pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_credential_stays_while_a_child_is_open() {
    let e = env(site(), 10).await;
    let parent = e.accepted(&signed_in(json!({"url": page("/")}))).await;
    let (_, v) = e
        .post(&json!({"store_id": leaf(), "url": page("/a")}))
        .await;
    let child: Uuid = serde_json::from_value(v["jobs"][0]["job_id"].clone()).unwrap();
    let end = "UPDATE ingest_jobs SET status = 'completed' WHERE id = $1";
    let pool = &e.db.pool;
    sqlx::query("UPDATE ingest_jobs SET parent_job_id = $1 WHERE id = $2")
        .bind(parent)
        .bind(child)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(end).bind(parent).execute(pool).await.unwrap();
    assert_eq!(source_credentials::sweep(pool).await.unwrap(), 0);
    // The child reads with its parent's credential.
    let held = source_credentials::of_job(pool, child).await.unwrap();
    assert_eq!(held.expect("still held").0, parent);
    sqlx::query(end).bind(child).execute(pool).await.unwrap();
    assert_eq!(source_credentials::sweep(pool).await.unwrap(), 1);
}

#[tokio::test]
async fn an_expired_session_never_replaces_pages_with_the_login_form() {
    let e = env(site(), 10).await;
    let body = signed_in(json!({"url": page("/"), "max_depth": 1}));
    let (first, _) = e.sync(&body).await;
    let docs = e.delivered(first).await[&page("/a")].1.clone();
    let login = page("/login?next=/a");
    e.scraper
        .lands_on
        .lock()
        .unwrap()
        .insert(page("/a"), login.clone());
    e.received.lock().unwrap().clear();
    let (second, view) = e.sync(&body).await;
    let out = &view["steps"][0]["output"];
    assert_eq!(
        (&out["skipped_refused"], &out["complete"]),
        (&json!(1), &json!(false)),
        "{view}"
    );
    assert!(!e.delivered(second).await.contains_key(&page("/a")));
    let kept: Vec<Uuid> = serde_json::from_value(view["document_ids"].clone()).unwrap();
    assert!(kept.contains(&docs[0]));

    // The start page itself: the run fails, and a failed run replaces nothing.
    e.scraper.lands_on.lock().unwrap().insert(page("/"), login);
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "source_auth", "{view}");
}

#[tokio::test]
async fn a_page_without_the_marker_of_signed_in_pages_is_refused() {
    let e = env(site(), 10).await;
    let mut body = signed_in(json!({"url": page("/"), "max_depth": 1}));
    body["source"]["config"]["auth"]["marker"] = json!("Signed in as Kim");
    let show = |path: &str, text: &str| {
        let mut texts = e.scraper.text.lock().unwrap();
        texts.insert(page(path), text.into());
    };
    for path in ["/", "/a", "/b"] {
        show(path, "Signed in as\nKim. The text.");
    }
    // The session, and so the marker, is not for the page on the other host.
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["complete"], true, "{view}");
    let before = e.held().await;
    assert_eq!(before.len(), 4);

    show("/a", "Welcome. Choose a plan.");
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][0]["output"]["skipped_refused"], 1, "{view}");
    assert_eq!(e.held().await, before);
    show("/", "Welcome. Choose a plan.");
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["error"]["code"], "source_auth", "{view}");
    assert_eq!(e.held().await, before);
}

// ---------------------------------------------------------------------------------------------
// validation

#[tokio::test]
async fn invalid_discovery_configs_are_422_and_store_nothing() {
    let e = env(Scraper::default(), 10).await;
    let url = page("/");
    let mut bodies = vec![
        crawl_body(json!({"url": url, "max_depth": 0})),
        crawl_body(json!({"url": url, "max_depth": 6})),
        crawl_body(json!({"url": url, "max_pages": 0})),
        crawl_body(json!({"url": url, "max_pages": 201})),
        crawl_body(json!({"url": url, "allowed_domains": []})),
        crawl_body(json!({"url": url, "allowed_domains": ["https://site.example.com/"]})),
        crawl_body(json!({"url": url, "link_query": " "})),
        crawl_body(json!({"url": url, "follow": true})),
        crawl_body(json!({"url": "http://10.0.0.1/"})),
        crawl_body(json!({"url": "http://intranet.example.internal/"})),
        crawl_body(json!({"url": "ftp://site.example.com/"})),
        crawl_body(json!({})),
        sitemap_body(json!({"url": url, "max_urls": 0})),
        sitemap_body(json!({"url": url, "max_urls": 1001})),
        sitemap_body(json!({"url": url, "include": []})),
        sitemap_body(json!({"url": url, "exclude": [""]})),
        sitemap_body(json!({"url": url, "max_depth": 2})),
    ];
    let mut with_credentials = crawl_body(json!({"url": url}));
    with_credentials["source"]["credentials"] = json!({"secret": "never-echoed-7c1"});
    bodies.push(with_credentials.clone());
    // `auth` and `credentials` go together, and the type is one of three.
    with_credentials["source"]["config"]["auth"] = json!({"type": "digest"});
    bodies.push(with_credentials.clone());
    with_credentials["source"]["config"]["auth"] = json!("never-echoed-7c1");
    bodies.push(with_credentials);
    bodies.push(crawl_body(json!({"url": url, "auth": {"type": "bearer"}})));
    let mut blank_marker = signed_in(json!({"url": url}));
    blank_marker["source"]["config"]["auth"]["marker"] = json!(" ");
    bodies.push(blank_marker);
    let mut with_mapping = sitemap_body(json!({"url": url}));
    with_mapping["mapping"] = json!([{"source_field": "a", "entity": "E", "attribute": "a"}]);
    bodies.push(with_mapping);
    for body in &bodies {
        let (s, v) = e.post(body).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}: {v}");
        assert_eq!(v["error"]["code"], "invalid_input", "{body}: {v}");
        assert!(v["error"]["message"].is_string());
        assert!(!v.to_string().contains("never-echoed-7c1"));
    }
    assert_eq!(e.job_count().await, 0);
    assert!(e.scraper.hits.lock().unwrap().is_empty());

    // Unknown store: 404 as for every job.
    let mut body = crawl_body(json!({"url": url}));
    body["store_id"] = json!(Uuid::now_v7());
    let (s, _) = e.post(&body).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(e.job_count().await, 0);
}

// ---------------------------------------------------------------------------------------------
// cancel

#[tokio::test]
async fn cancelling_a_parent_cancels_its_open_children_of_the_same_tenant() {
    let e = env(site(), 10).await;
    let parent = e
        .accepted(&crawl_body(json!({"url": page("/"), "max_depth": 1})))
        .await;
    // Run the parent's Discover by hand (no workers): its children are created and queued, the
    // parent stays running.
    let step = steps::claim_next(&e.db.pool, 10)
        .await
        .unwrap()
        .expect("the discover step");
    assert_eq!(step.job_id, parent);
    discover::discover(&e.ctx, &step)
        .await
        .expect("discover runs");
    let children: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM ingest_jobs WHERE parent_job_id = $1 ORDER BY created_at, id",
    )
    .bind(parent)
    .fetch_all(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(children.len(), 4);
    // One child already ended; another tenant's job claims the same parent.
    sqlx::query("UPDATE ingest_jobs SET status = 'completed' WHERE id = $1")
        .bind(children[0])
        .execute(&e.db.pool)
        .await
        .unwrap();
    let foreign = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO ingest_jobs (id, tenant, store_id, source, options, status, parent_job_id)
         VALUES ($1, $2, $3, $4, '{}', 'queued', $5)",
    )
    .bind(foreign)
    .bind(Uuid::now_v7())
    .bind(leaf())
    .bind(json!({"kind": "url", "url": page("/foreign")}))
    .bind(parent)
    .execute(&e.db.pool)
    .await
    .unwrap();

    let (s, view) = e.cancel(parent).await;
    assert_eq!(s, StatusCode::OK, "{view}");
    // Its Discover step is still running (claimed by hand above): cooperative cancellation.
    assert_eq!(view["status"], "cancelling", "{view}");
    assert_eq!(view["children"]["by_status"]["cancelled"], 3, "{view}");
    assert_eq!(view["children"]["by_status"]["completed"], 1, "{view}");
    assert_eq!(view["children"]["by_status"]["queued"], 0, "{view}");
    let status = |id: Uuid| {
        let pool = e.db.pool.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT status FROM ingest_jobs WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(status(children[0]).await, "completed");
    for id in &children[1..] {
        assert_eq!(status(*id).await, "cancelled", "{id}");
    }
    assert_eq!(
        status(foreign).await,
        "queued",
        "another tenant's job is untouched"
    );
    // The cancelled children's steps can no longer be claimed.
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ingest_steps WHERE job_id = ANY($1) AND status = 'pending'",
    )
    .bind(&children[1..])
    .fetch_one(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 0);
    let cancelled: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ingest_steps WHERE job_id = ANY($1) AND status = 'cancelled'",
    )
    .bind(&children[1..])
    .fetch_one(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(cancelled, 3);
    // The running Discover ends: nothing more is enqueued and the parent is cancelled.
    steps::complete_and_enqueue(&e.db.pool, &step, steps::StepOutput::default(), &[])
        .await
        .unwrap();
    assert_eq!(status(parent).await, "cancelled");
    let (s, view) = e.cancel(parent).await;
    assert_eq!(s, StatusCode::OK, "cancel is idempotent: {view}");
    assert_eq!(view["status"], "cancelled", "{view}");
}

// ---------------------------------------------------------------------------------------------
// delete

/// Deleting a crawl parent: refused while a child is open or another tenant's job claims the
/// parent; a storage failure leaves parent and children `deleting` (shown by GET and the list,
/// not retryable or cancellable); deleting again removes them all with every child's original
/// and asset.
#[tokio::test]
async fn deleting_a_parent_cascades_to_its_children_and_their_blobs() {
    use strata_ingest::pipeline::original_key;
    let e = env(site(), 10).await;
    let parent = e
        .accepted(&crawl_body(json!({"url": page("/"), "max_depth": 1})))
        .await;
    let step = steps::claim_next(&e.db.pool, 10)
        .await
        .unwrap()
        .expect("the discover step");
    assert_eq!(step.job_id, parent);
    discover::discover(&e.ctx, &step)
        .await
        .expect("discover runs");
    steps::complete_and_enqueue(&e.db.pool, &step, steps::StepOutput::default(), &[])
        .await
        .unwrap();
    let children: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM ingest_jobs WHERE parent_job_id = $1 ORDER BY created_at, id",
    )
    .bind(parent)
    .fetch_all(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(children.len(), 4);
    let path = format!("/api/ingest/jobs/{parent}");
    let status = |id: Uuid| {
        let pool = e.db.pool.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT status FROM ingest_jobs WHERE id = $1")
                .bind(id)
                .fetch_optional(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(status(parent).await.as_deref(), Some("completed"));
    // Staged blobs of the children: each original, and a figure of the first.
    for c in &children {
        e.storage.put(&original_key(tenant(), *c), &b"page"[..]);
    }
    let figure = format!("{}/{}/figures/{}", tenant(), children[0], Uuid::now_v7());
    e.storage.put(&figure, &b"png"[..]);
    sqlx::query(
        "INSERT INTO ingest_assets (id, job_id, kind, object_key, bytes, mime)
         VALUES ($1, $2, 'figure', $3, 3, 'image/png')",
    )
    .bind(Uuid::now_v7())
    .bind(children[0])
    .bind(&figure)
    .execute(&e.db.pool)
    .await
    .unwrap();

    // The parent ended, its children are still queued: 409, nothing changed.
    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert!(
        v["error"]["message"].as_str().unwrap().contains("child"),
        "{v}"
    );
    assert_eq!(status(parent).await.as_deref(), Some("completed"));
    for c in &children {
        assert_eq!(status(*c).await.as_deref(), Some("queued"), "{c}");
        assert!(e.storage.get(&original_key(tenant(), *c)).is_some());
    }

    // Cancel the open children (an ended parent: its children are cancelled).
    let (s, v) = e.cancel(parent).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["children"]["by_status"]["cancelled"], 4, "{v}");

    // A child (ended now) cannot be deleted alone: 409 `child_of_parent_job` naming the parent;
    // parent and child untouched (the child stays in the parent's `child_job_ids`).
    let (s, v) = e
        .call(
            reqwest::Method::DELETE,
            &format!("/api/ingest/jobs/{}", children[0]),
        )
        .await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["error"]["code"], "child_of_parent_job", "{v}");
    assert_eq!(v["error"]["parent_job_id"], parent.to_string(), "{v}");
    assert_eq!(status(children[0]).await.as_deref(), Some("cancelled"));
    assert_eq!(status(parent).await.as_deref(), Some("completed"));
    assert!(
        e.storage
            .get(&original_key(tenant(), children[0]))
            .is_some()
    );
    assert!(e.storage.get(&figure).is_some());
    let view = e.job(parent).await;
    assert_eq!(view["child_job_ids"].as_array().unwrap().len(), 4, "{view}");

    // Another tenant's job claims the parent: the cascade would reach it, so 409.
    let foreign = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO ingest_jobs (id, tenant, store_id, source, options, status, parent_job_id)
         VALUES ($1, $2, $3, $4, '{}', 'completed', $5)",
    )
    .bind(foreign)
    .bind(Uuid::now_v7())
    .bind(leaf())
    .bind(json!({"kind": "url", "url": page("/foreign")}))
    .bind(parent)
    .execute(&e.db.pool)
    .await
    .unwrap();
    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(status(foreign).await.as_deref(), Some("completed"));
    assert_eq!(status(parent).await.as_deref(), Some("completed"));
    sqlx::query("DELETE FROM ingest_jobs WHERE id = $1")
        .bind(foreign)
        .execute(&e.db.pool)
        .await
        .unwrap();

    // storage_service down: 502; parent and children stay `deleting`.
    e.storage.set_deletes_unavailable(true);
    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::BAD_GATEWAY, "{v}");
    assert_eq!(v["error"]["code"], "upstream_unavailable", "{v}");
    let view = e.job(parent).await;
    assert_eq!(view["status"], "deleting", "{view}");
    assert_eq!(view["children"]["by_status"]["deleting"], 4, "{view}");
    let (s, v) = e
        .call(reqwest::Method::GET, "/api/ingest/jobs?status=deleting")
        .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["jobs"].as_array().unwrap().len(), 5, "{v}");
    for id in [parent, children[1]] {
        for action in ["retry", "cancel"] {
            let (s, v) = e
                .call(
                    reqwest::Method::POST,
                    &format!("/api/ingest/jobs/{id}/{action}"),
                )
                .await;
            assert_eq!(s, StatusCode::CONFLICT, "{action} {id}: {v}");
        }
    }
    e.storage.set_deletes_unavailable(false);

    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["status"], "completed", "the status it had: {v}");
    assert_eq!(v["deleted_jobs"], 5, "{v}");
    assert_eq!(v["deleted_objects"], 6, "5 originals + 1 figure: {v}");
    assert_eq!(e.job_count().await, 0);
    for c in &children {
        assert!(e.storage.get(&original_key(tenant(), *c)).is_none(), "{c}");
    }
    assert!(e.storage.get(&figure).is_none());
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM ingest_steps")
        .fetch_one(&e.db.pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "children's steps cascade");
    let (s, _) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

/// A child still running a step blocks the parent's delete (it is `cancelling` after a cancel).
#[tokio::test]
async fn deleting_a_parent_waits_for_a_running_child() {
    let e = env(site(), 10).await;
    let parent = e
        .accepted(&crawl_body(json!({"url": page("/"), "max_depth": 1})))
        .await;
    let step = steps::claim_next(&e.db.pool, 10)
        .await
        .unwrap()
        .expect("the discover step");
    discover::discover(&e.ctx, &step)
        .await
        .expect("discover runs");
    steps::complete_and_enqueue(&e.db.pool, &step, steps::StepOutput::default(), &[])
        .await
        .unwrap();
    // A worker holds one child's Acquire.
    let held = steps::claim_next(&e.db.pool, 10)
        .await
        .unwrap()
        .expect("a child's acquire step");
    let (s, v) = e.cancel(parent).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["children"]["by_status"]["cancelling"], 1, "{v}");
    let path = format!("/api/ingest/jobs/{parent}");
    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(e.job(parent).await["status"], "completed");
    // The step ends: the child is cancelled and the delete goes through.
    steps::complete_and_enqueue(&e.db.pool, &held, steps::StepOutput::default(), &[])
        .await
        .unwrap();
    let (s, v) = e.call(reqwest::Method::DELETE, &path).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["deleted_jobs"], 5, "{v}");
    assert_eq!(e.job_count().await, 0);
}

// ---------------------------------------------------------------------------------------------
// source events

const SOURCE: &str = "care-bus-crawl-1";

struct Key {
    id: String,
    secret: String,
}

/// An event's headers, signed `age` seconds ago.
fn signed(key: &Key, age: i64, body: &[u8]) -> [(&'static str, String); 3] {
    let at = (chrono::Utc::now().timestamp() - age).to_string();
    let mac = hmac_sha256(key.secret.as_bytes(), &[at.as_bytes(), b".", body]);
    let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
    [
        ("x-strata-key", key.id.clone()),
        ("x-strata-timestamp", at),
        ("x-strata-signature", format!("v1={hex}")),
    ]
}

/// The state of page `path` in an event's answer.
fn state<'a>(answer: &'a Value, path: &str) -> &'a str {
    let items = answer["items"].as_array().unwrap();
    let item = items.iter().find(|i| i["url"] == page(path));
    item.unwrap_or_else(|| panic!("{path} in {answer}"))["status"]
        .as_str()
        .unwrap()
}

impl Env {
    async fn event_key(&self, source: &str) -> Key {
        let r = self
            .http
            .post(format!("{}/api/sources/{source}/event-keys", self.url))
            .bearer_auth(TOKEN)
            .json(&json!({"store_id": leaf()}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 201);
        let v: Value = r.json().await.unwrap();
        Key {
            id: v["key_id"].as_str().unwrap().into(),
            secret: v["secret"].as_str().unwrap().into(),
        }
    }

    async fn send_event(
        &self,
        source: &str,
        headers: &[(&'static str, String)],
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let mut r = self
            .http
            .post(format!("{}/api/sources/{source}/events", self.url))
            .body(body);
        for (name, value) in headers {
            r = r.header(*name, value);
        }
        let r = r.send().await.unwrap();
        let s = StatusCode::from_u16(r.status().as_u16()).unwrap();
        (s, r.json().await.unwrap())
    }

    /// Sends `event` of [`SOURCE`], signed now.
    async fn event(&self, key: &Key, event: &Value) -> (StatusCode, Value) {
        let body = event.to_string().into_bytes();
        let headers = signed(key, 0, &body);
        self.send_event(SOURCE, &headers, body).await
    }

    /// Sends `event`, which must be new, and runs it to its end; returns how it ended.
    async fn handled(&self, key: &Key, event: &Value) -> Value {
        let (s, v) = self.event(key, event).await;
        assert_eq!(s, StatusCode::ACCEPTED, "{v}");
        self.run_to_end(serde_json::from_value(v["job_id"].clone()).unwrap())
            .await;
        let (s, v) = self.event(key, event).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        v
    }

    /// Runs the Discover step of `body` only: its pages are read and wait for their delivery.
    async fn discovered(&self, body: &Value) -> Uuid {
        let parent = self.accepted(body).await;
        let pool = &self.db.pool;
        let step = steps::claim_next(pool, 10).await.unwrap().expect("a step");
        assert_eq!(step.job_id, parent);
        let (out, next) = discover::discover(&self.ctx, &step).await.expect("runs");
        steps::complete_and_enqueue(pool, &step, out, &next)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE ingest_steps SET run_after = now() + interval '1 hour'
             WHERE job_id IN (SELECT id FROM ingest_jobs WHERE id = $1 OR parent_job_id = $1)",
        )
        .bind(parent)
        .execute(pool)
        .await
        .unwrap();
        parent
    }

    fn rewrite(&self, path: &str, text: &str) {
        let mut texts = self.scraper.text.lock().unwrap();
        texts.insert(page(path), text.into());
    }
}

fn changed(id: &str, paths: &[&str]) -> Value {
    json!({"event_id": id, "changed": hub(paths)})
}

fn removed(id: &str, paths: &[&str]) -> Value {
    json!({"event_id": id, "removed": hub(paths)})
}

#[tokio::test]
async fn a_source_has_a_few_event_keys_and_a_deleted_one_signs_nothing() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let old = e.event_key(SOURCE).await;
    assert_eq!(old.secret.len(), 64);
    let new = e.event_key(SOURCE).await;
    // Both work until the old one goes.
    e.handled(&old, &changed("e-1", &["/a"])).await;
    e.handled(&new, &changed("e-2", &["/a"])).await;
    let path = format!("/api/sources/{SOURCE}/event-keys");
    let (s, v) = e.call(reqwest::Method::GET, &path).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["keys"].as_array().unwrap().len(), 2, "{v}");
    assert!(v["keys"][0]["last_used_at"].is_string(), "{v}");
    assert!(!v.to_string().contains(&old.secret));
    let stored: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM source_event_keys k WHERE strpos(k::text, $1) > 0
            OR strpos(encode(ciphertext, 'escape'), $1) > 0",
    )
    .bind(&old.secret)
    .fetch_one(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(stored, 0);

    let gone = e
        .http
        .delete(format!("{}{path}/{}", e.url, old.id))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(gone.status().as_u16(), 204);
    let (s, v) = e.event(&old, &changed("e-3", &["/a"])).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
    e.handled(&new, &changed("e-3", &["/a"])).await;

    for _ in 0..3 {
        e.event_key(SOURCE).await;
    }
    let post = |url: String| e.http.post(url).json(&json!({"store_id": leaf()}));
    let url = format!("{}{path}", e.url);
    let full = post(url.clone()).bearer_auth(TOKEN).send().await.unwrap();
    assert_eq!(full.status().as_u16(), 409);
    // Keys are the tenant's to make, not a signer's.
    assert_eq!(post(url).send().await.unwrap().status().as_u16(), 401);
}

#[tokio::test]
async fn an_event_without_a_right_signature_is_refused() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let jobs = e.job_count().await;
    let body = changed("e-1", &["/a"]).to_string().into_bytes();
    let good = signed(&key, 0, &body);
    let mut wrong_mac = good.clone();
    wrong_mac[2].1 = format!("v1={}", "0".repeat(64));
    let mut unknown_key = good.clone();
    unknown_key[0].1 = Uuid::now_v7().to_string();
    let mut other_time = good.clone();
    other_time[1].1 = (chrono::Utc::now().timestamp() - 1).to_string();
    let other_body = changed("e-1", &["/"]).to_string().into_bytes();
    for (what, source, headers, body) in [
        ("none", SOURCE, &good[..0], &body),
        ("no signature", SOURCE, &good[..2], &body),
        ("another signature", SOURCE, &wrong_mac[..], &body),
        ("an unknown key", SOURCE, &unknown_key[..], &body),
        ("another time", SOURCE, &other_time[..], &body),
        ("another body", SOURCE, &good[..], &other_body),
        ("another source", "care-bus-crawl-2", &good[..], &body),
    ] {
        let (s, v) = e.send_event(source, headers, body.clone()).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{what}: {v}");
        assert_eq!(v["error"]["code"], "unauthorized", "{what}: {v}");
    }
    for age in [400, -400] {
        let (s, v) = e
            .send_event(SOURCE, &signed(&key, age, &body), body.clone())
            .await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
        assert_eq!(v["error"]["code"], "event_expired", "{v}");
    }
    assert_eq!(e.job_count().await, jobs);
    // The other routes still want the bearer token, and an unknown path tells nothing.
    for path in ["/api/ingest/jobs", "/api/sources/x/nothing"] {
        let r = e.http.get(format!("{}{path}", e.url)).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 401, "{path}");
    }
}

#[tokio::test]
async fn an_event_reads_only_the_pages_it_names() {
    let e = env(star(&["/a", "/b", "/c"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    let (first, _) = e.sync(&body).await;
    let before = e.delivered(first).await;
    let key = e.event_key(SOURCE).await;
    e.rewrite("/a", "The text is new.");
    e.received.lock().unwrap().clear();

    let v = e
        .handled(&key, &changed("e-1", &["/a", "/b", "/new"]))
        .await;
    assert_eq!(v["status"], "completed", "{v}");
    for path in ["/a", "/b", "/new"] {
        assert_eq!(state(&v, path), "delivered", "{v}");
    }
    let hits = |p: &str| e.hits(&page(p));
    assert_eq!((hits("/"), hits("/a"), hits("/b")), (1, 2, 2));
    assert_eq!((hits("/c"), hits("/new")), (1, 1));
    assert!(e.held_text(&page("/a")).as_str().unwrap().contains("new"));
    let job: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();
    let after = e.delivered(job).await;
    // The same documents; the unchanged page was not converted again.
    assert_eq!(after[&page("/a")].1, before[&page("/a")].1);
    assert_eq!(after[&page("/b")].1, before[&page("/b")].1);
    assert_eq!(after[&page("/b")].0, UNCHANGED);
    assert!(after[&page("/a")].0.len() > UNCHANGED.len());
    // They stay part of the source's run and keep its document fields.
    for b in e.received.lock().unwrap().iter() {
        assert_eq!(b["source_run"], "run-3", "{b}");
        assert_eq!(b["topic_keys"], json!(["site/docs"]), "{b}");
    }
    // The next sync knows them all; the page no link leads to is only asked for.
    let (second, _) = e.sync(&body).await;
    let mut again = e.delivered(second).await;
    assert_eq!(again.remove(&page("/new")).unwrap().0, ["acquire"]);
    assert!(again.values().all(|(kinds, _)| *kinds == UNCHANGED));
    assert_eq!(e.held().await, hub(&["/", "/a", "/b", "/c", "/new"]));
}

#[tokio::test]
async fn an_event_sent_again_reads_nothing_again() {
    let e = env(star(&["/a", "/b"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let v = e.handled(&key, &changed("e-1", &["/a", "/b"])).await;
    let (jobs, hits) = (e.job_count().await, e.hits(&page("/a")));
    // Also with its pages in another order.
    let (s, again) = e.event(&key, &changed("e-1", &["/b", "/a"])).await;
    assert_eq!((s, &again), (StatusCode::OK, &v));
    let (s, other) = e.event(&key, &changed("e-1", &["/a"])).await;
    assert_eq!(s, StatusCode::CONFLICT, "{other}");
    assert_eq!((e.job_count().await, e.hits(&page("/a"))), (jobs, hits));
}

#[tokio::test]
async fn a_removal_is_checked_at_the_origin() {
    let e = env(star(&["/a", "/b", "/c"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    e.fails("/a", "HTTP 404: Not Found");
    e.fails("/c", "HTTP 403: Forbidden");
    let v = e.handled(&key, &removed("e-1", &["/a", "/b", "/c"])).await;
    assert_eq!(state(&v, "/a"), "gone", "{v}");
    assert_eq!(state(&v, "/b"), "delivered", "{v}");
    assert_eq!(state(&v, "/c"), "failed", "{v}");
    let c = v["items"].as_array().unwrap().last().unwrap();
    assert_eq!(c["error"]["code"], "source_auth", "{v}");
    assert_eq!(e.held().await, hub(&["/", "/b", "/c"]));
    // It is back.
    e.scraper.broken.lock().unwrap().clear();
    e.handled(&key, &changed("e-2", &["/a"])).await;
    assert_eq!(e.held().await, hub(&["/", "/a", "/b", "/c"]));
}

/// A crawl has read its pages; before it delivers them, the origin changes one and removes another.
#[tokio::test]
async fn an_event_during_a_crawl_has_the_last_word() {
    let e = env(star(&["/a", "/b", "/c"]), 3).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    e.rewrite("/a", "The second text.");
    e.rewrite("/b", "The second text.");
    let crawl = e.discovered(&body).await;
    e.rewrite("/a", "The third text.");
    e.fails("/b", "HTTP 410: Gone");
    let key = e.event_key(SOURCE).await;
    let v = json!({"event_id": "e-1", "changed": hub(&["/a"]), "removed": hub(&["/b"])});
    let v = e.handled(&key, &v).await;
    assert_eq!((state(&v, "/a"), state(&v, "/b")), ("delivered", "gone"));

    sqlx::query("UPDATE ingest_steps SET run_after = now() WHERE status = 'pending'")
        .execute(&e.db.pool)
        .await
        .unwrap();
    let view = e.run_to_end(crawl).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert!(e.held_text(&page("/a")).as_str().unwrap().contains("third"));
    assert_eq!(e.held().await, hub(&["/", "/a", "/c"]));
    // The run names the document of the page it did not deliver.
    assert_eq!(e.unnamed(crawl).await, Vec::<String>::new());
}

/// The first event reads a page and is overtaken by the second before it delivers it.
#[tokio::test]
async fn of_two_events_the_later_read_counts_whichever_ends_last() {
    let e = env(star(&["/a"]), 3).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let pool = &e.db.pool;
    e.rewrite("/a", "The second text.");
    let first = changed("e-1", &["/a"]);
    let (_, v) = e.event(&key, &first).await;
    let job: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();
    for kind in [steps::StepKind::Discover, steps::StepKind::Acquire] {
        let step = steps::claim_next_of(pool, 10, true)
            .await
            .unwrap()
            .expect("a step");
        assert_eq!(step.kind, kind);
        let (out, next) = run_step(&e.ctx, &step).await.expect("runs");
        steps::complete_and_enqueue(pool, &step, out, &next)
            .await
            .unwrap();
    }
    e.sql("UPDATE ingest_steps SET run_after = now() + interval '1 hour' WHERE status = 'pending'")
        .await;

    e.rewrite("/a", "The third text.");
    e.handled(&key, &changed("e-2", &["/a"])).await;
    let (_, v) = e.event(&key, &first).await;
    assert_eq!(state(&v, "/a"), "running", "{v}");
    let deliveries = e.received.lock().unwrap().len();

    e.sql("UPDATE ingest_steps SET run_after = now() WHERE status = 'pending'")
        .await;
    e.run_to_end(job).await;
    let (_, v) = e.event(&key, &first).await;
    assert_eq!(v["status"], "completed", "{v}");
    assert_eq!(e.received.lock().unwrap().len(), deliveries);
    assert!(e.held_text(&page("/a")).as_str().unwrap().contains("third"));
    // It names the document all the same.
    assert_eq!(e.delivered(job).await[&page("/a")].1.len(), 1);
}

#[tokio::test]
async fn many_removals_are_held_also_when_they_come_in_small_events() {
    let e = env(star(&["/1", "/2", "/3", "/4", "/5", "/6", "/7"]), 1).await;
    let mut body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let key = e.event_key(SOURCE).await;
    for path in ["/1", "/2", "/3", "/4"] {
        e.fails(path, "HTTP 404: Not Found");
    }
    let v = e.handled(&key, &removed("e-1", &["/1", "/2"])).await;
    assert!(v.get("held").is_none(), "{v}");
    let v = e.handled(&key, &removed("e-2", &["/3"])).await;
    assert_eq!(v["held"], json!({"known": 8, "to_remove": 3}), "{v}");
    assert_eq!(state(&v, "/3"), "kept", "{v}");
    assert_eq!(e.held().await.len(), 6);
    // Those of more than 24 hours ago no longer count.
    e.sql("UPDATE source_events SET received_at = now() - interval '23 hours'")
        .await;
    let v = e.handled(&key, &removed("e-3", &["/3"])).await;
    assert_eq!(v["held"], json!({"known": 8, "to_remove": 3}), "{v}");
    e.sql("UPDATE source_events SET received_at = now() - interval '25 hours'")
        .await;
    let v = e.handled(&key, &removed("e-4", &["/3"])).await;
    assert_eq!(state(&v, "/3"), "gone", "{v}");
    assert_eq!(e.held().await.len(), 5);
    // A sync that accepts removals settles it.
    body["accept_removals"] = json!(true);
    e.relink("/", &["/5", "/6", "/7"]);
    e.sync(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/5", "/6", "/7"]));
}

#[tokio::test]
async fn an_event_reaches_no_page_outside_its_source() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let jobs = e.job_count().await;
    let outside = [
        "https://other.org/x",
        "http://127.0.0.1/admin",
        "http://169.254.169.254/latest",
        "file:///etc/passwd",
        // The crawl's host, in clear text and at another port.
        "http://site.example.com/x",
        "https://site.example.com:8443/x",
    ];
    let (s, v) = e
        .event(&key, &json!({"event_id": "e-1", "changed": outside}))
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["error"]["code"], "out_of_scope", "{v}");
    assert_eq!(e.job_count().await, jobs);

    // Inside the crawl's domain by name, but not public by address.
    let evil = "https://evil.site.example.com/x";
    let v = json!({"event_id": "e-1", "changed": [page("/a"), outside[0], evil]});
    let v = e.handled(&key, &v).await;
    assert_eq!(state(&v, "/a"), "delivered", "{v}");
    assert_eq!(v["items"][1]["error"]["code"], "host_not_public", "{v}");
    assert_eq!(
        v["refused"],
        json!([{"url": outside[0], "reason": "out_of_scope"}])
    );
    assert_eq!((e.hits(evil), e.hits(outside[0])), (0, 0));
}

#[tokio::test]
async fn a_page_behind_a_login_needs_the_credential_with_the_event() {
    let mut s = star(&["/a", "/b"]);
    s.private = hub(&["/", "/a", "/b"]).into_iter().collect();
    let e = env(s, 1).await;
    e.sync(&signed_in(json!({"url": page("/")}))).await;
    source_credentials::sweep(&e.db.pool).await.unwrap();
    let key = e.event_key(SOURCE).await;
    let (jobs, hits) = (e.job_count().await, e.hits(&page("/a")));
    let mut event = changed("e-1", &["/a"]);
    let (s, v) = e.event(&key, &event).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(v["error"]["code"], "credential_required", "{v}");
    let message = v["error"]["message"].as_str().unwrap();
    assert!(message.contains(&page("/a")), "{v}");
    assert_eq!((e.job_count().await, e.hits(&page("/a"))), (jobs, hits));

    // A page by an address in clear text that once led to it: only its own address is asked.
    let clear = "http://site.example.com/b";
    e.sql("UPDATE source_items SET url = 'http://site.example.com/b' WHERE item_key LIKE '%/b'")
        .await;
    let v = json!({
        "event_id": "e-0", "changed": [clear],
        "auth": {"type": "cookie"}, "credentials": {"secret": SESSION},
    });
    let v = e.handled(&key, &v).await;
    assert_eq!(state(&v, "/b"), "delivered", "{v}");
    assert_eq!(e.hits(clear), 0);

    // The same event, now with the credential.
    e.rewrite("/a", "The text is new.");
    event["auth"] = json!({"type": "cookie"});
    event["credentials"] = json!({"secret": SESSION});
    let v = e.handled(&key, &event).await;
    assert_eq!(state(&v, "/a"), "delivered", "{v}");
    assert!(!v.to_string().contains(SESSION));
    assert!(e.held_text(&page("/a")).as_str().unwrap().contains("new"));
    source_credentials::sweep(&e.db.pool).await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM source_credentials")
        .fetch_one(&e.db.pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn an_event_is_limited_in_size_and_shape() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let many: Vec<String> = (0..51).map(|i| page(&format!("/{i}"))).collect();
    for (what, event) in [
        ("no page", json!({"event_id": "e"})),
        ("too many", json!({"event_id": "e", "changed": many})),
        ("no id", json!({"event_id": " ", "changed": [page("/a")]})),
        (
            "a field that is not there",
            json!({"event_id": "e", "changed": [page("/a")], "accept_removals": true}),
        ),
        (
            "a credential without its kind",
            json!({"event_id": "e", "changed": [page("/a")], "credentials": {"secret": SESSION}}),
        ),
    ] {
        let (s, v) = e.event(&key, &event).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{what}: {v}");
        assert!(!v.to_string().contains(SESSION), "{what}: {v}");
    }
    let (s, v) = e
        .event(&key, &json!({"event_id": "x".repeat(262_144)}))
        .await;
    assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE, "{v}");
    assert_eq!(v["error"]["code"], "payload_too_large", "{v}");
}

#[tokio::test]
async fn a_source_has_a_limited_number_of_open_events() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let event = |n: i64| changed(&format!("e-{n}"), &["/a"]);
    for n in 0..EVENT_MAX_OPEN {
        let (s, v) = e.event(&key, &event(n)).await;
        assert_eq!(s, StatusCode::ACCEPTED, "{n}: {v}");
    }
    let jobs = e.job_count().await;
    let one_more = event(EVENT_MAX_OPEN);
    let (s, v) = e.event(&key, &one_more).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert_eq!(v["error"]["code"], "busy", "{v}");
    assert_eq!(e.job_count().await, jobs);
    // One that was accepted still answers.
    assert_eq!(e.event(&key, &event(0)).await.0, StatusCode::OK);
    // The refused one was not recorded: it is new once another has ended.
    e.sql(
        "UPDATE ingest_jobs SET status = 'completed'
         WHERE id = (SELECT job_id FROM source_events WHERE event_id = 'e-0')",
    )
    .await;
    let (s, v) = e.event(&key, &one_more).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
}

#[tokio::test]
async fn an_event_does_not_wait_behind_a_backlog_and_does_not_take_every_worker() {
    let e = env(star(&["/a", "/b"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    let older = e.accepted(&crawl_body(json!({"url": page("/")}))).await;
    let mut events = vec![];
    for id in ["e-1", "e-2"] {
        let (_, v) = e.event(&key, &changed(id, &["/a"])).await;
        let job: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();
        events.push(job);
    }
    let mut order = vec![];
    for _ in 0..3 {
        let step = steps::claim_next_of(&e.db.pool, 10, true).await.unwrap();
        order.push(step.expect("a step").job_id);
    }
    assert_eq!(order, [events[0], older, events[1]]);
}

#[tokio::test]
async fn an_unchanged_sitemap_is_not_downloaded_again() {
    let e = env(Scraper::default(), 10).await;
    let mut body = sitemap_body(json!({"url": e.map("sitemap.xml")}));
    body["source_id"] = json!("map-1");
    *e.maps.etag.lock().unwrap() = Some("\"v1\"".into());
    let unchanged = |view: &Value| view["steps"][0]["output"]["sitemaps_unchanged"].clone();
    let (_, view) = e.sync(&body).await;
    assert_eq!(unchanged(&view), 0, "{view}");
    let (second, view) = e.sync(&body).await;
    assert_eq!(unchanged(&view), 1, "{view}");
    assert_eq!(e.delivered(second).await.len(), 4);
    // Not for ever: a server may be wrong about it.
    e.sql("UPDATE source_sitemaps SET read_at = now() - interval '8 days'")
        .await;
    let (_, view) = e.sync(&body).await;
    assert_eq!(unchanged(&view), 0, "{view}");
    *e.maps.etag.lock().unwrap() = Some("\"v2\"".into());
    let (_, view) = e.sync(&body).await;
    assert_eq!(unchanged(&view), 0, "{view}");
}

/// Its server answers 304 to `If-Modified-Since` although the sitemap names a new page, and one
/// with a weak `ETag` promises no more.
#[tokio::test]
async fn a_sitemap_that_wrongly_seems_unchanged_hides_no_page() {
    for etag in [None, Some("W/\"v1\"".to_string())] {
        let e = env(Scraper::default(), 10).await;
        let mut body = sitemap_body(json!({"url": e.map("sitemap.xml")}));
        body["source_id"] = json!("map-1");
        *e.maps.etag.lock().unwrap() = etag;
        e.sync(&body).await;
        let grown = &e.maps.grown;
        grown.store(true, std::sync::atomic::Ordering::SeqCst);
        let (second, view) = e.sync(&body).await;
        assert_eq!(view["steps"][0]["output"]["sitemaps_unchanged"], 0);
        let pages = e.delivered(second).await;
        assert!(pages.contains_key(&page("/docs/new")), "{view}");
    }
}

impl Env {
    /// Syncs pages, has a crawl read the new page /x and not deliver it yet, and sends an event that
    /// /x and `also` went. Returns the event's answer at its end, and the crawl's end.
    async fn new_page_removed_during_a_crawl(&self, also: &[&str]) -> (Value, Value) {
        let body = crawl_body(json!({"url": page("/")}));
        self.sync(&body).await;
        self.relink("/", &["/1", "/2", "/3", "/4", "/x"]);
        let crawl = self.discovered(&body).await;
        let key = self.event_key(SOURCE).await;
        let mut paths = vec!["/x"];
        paths.extend(also);
        for path in &paths {
            self.fails(path, "HTTP 410: Gone");
        }
        let event = self.handled(&key, &removed("e-1", &paths)).await;
        assert_eq!(state(&event, "/x"), "gone", "{event}");
        self.sql("UPDATE ingest_steps SET run_after = now() WHERE status = 'pending'")
            .await;
        (event, self.run_to_end(crawl).await)
    }
}

const FOUR: [&str; 4] = ["/1", "/2", "/3", "/4"];

#[tokio::test]
async fn a_crawl_does_not_bring_back_a_page_it_had_just_discovered() {
    let e = env(star(&FOUR), 1).await;
    let (_, crawl) = e.new_page_removed_during_a_crawl(&[]).await;
    assert_eq!(crawl["status"], "completed", "{crawl}");
    assert_eq!(e.held().await, hub(&["/", "/1", "/2", "/3", "/4"]));
    // A later read counts again.
    e.scraper.broken.lock().unwrap().clear();
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    assert!(e.held().await.contains(&page("/x")));
}

#[tokio::test]
async fn nor_when_the_removals_of_the_event_are_held() {
    let e = env(star(&FOUR), 1).await;
    let (event, _) = e.new_page_removed_during_a_crawl(&["/1", "/2", "/3"]).await;
    assert!(event["held"].is_object(), "{event}");
    assert_eq!(e.held().await, hub(&["/", "/1", "/2", "/3", "/4"]));
}

#[tokio::test]
async fn nor_when_strata_fails_to_remove_a_page_of_the_event() {
    let e = env(star(&FOUR), 1).await;
    e.held.refuses.lock().unwrap().insert(page("/1"));
    let (event, _) = e.new_page_removed_during_a_crawl(&["/1"]).await;
    assert_eq!(event["error"]["code"], "removal_unavailable", "{event}");
    assert_eq!(e.held().await, hub(&["/", "/1", "/2", "/3", "/4"]));
}

#[tokio::test]
async fn a_page_behind_a_login_goes_when_its_removal_was_announced() {
    let mut s = star(&["/a", "/b"]);
    s.private = hub(&["/", "/a", "/b"]).into_iter().collect();
    let e = env(s, 1).await;
    e.sync(&signed_in(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    // Without the credential every page seems gone: such an event is refused.
    let (s, v) = e.event(&key, &removed("e-1", &["/a"])).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    e.fails("/a", "HTTP 404: Not Found");
    e.fails("/b", "HTTP 404: Not Found");
    let event = json!({
        "event_id": "e-2", "removed": hub(&["/a"]), "changed": hub(&["/b"]),
        "auth": {"type": "cookie"}, "credentials": {"secret": SESSION},
    });
    let v = e.handled(&key, &event).await;
    assert_eq!(state(&v, "/a"), "gone", "{v}");
    assert_eq!(state(&v, "/b"), "kept", "{v}");
    assert_eq!(e.held().await, hub(&["/", "/b"]));
}

#[tokio::test]
async fn an_event_of_a_sitemap_source_reaches_its_pages_and_its_host() {
    let e = env(Scraper::default(), 1).await;
    let mut body = sitemap_body(json!({"url": e.map("sitemap.xml"), "include": ["/docs/"]}));
    body["source_id"] = json!(SOURCE);
    e.sync(&body).await;
    let key = e.event_key(SOURCE).await;
    // The sitemap lists pages of another host: those it listed are of the source, others are not.
    let v = e
        .handled(&key, &changed("e-1", &["/docs/a", "/docs/new"]))
        .await;
    assert_eq!(state(&v, "/docs/a"), "delivered", "{v}");
    let refused = json!([{"url": page("/docs/new"), "reason": "out_of_scope"}]);
    assert_eq!(v["refused"], refused, "{v}");
}

#[tokio::test]
async fn pages_an_event_added_do_not_loosen_the_limit_on_removals() {
    let e = env(star(&["/1", "/2", "/3", "/4", "/5", "/6", "/7"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let key = e.event_key(SOURCE).await;
    let new: Vec<String> = (0..20).map(|n| format!("/new/{n}")).collect();
    let new: Vec<&str> = new.iter().map(String::as_str).collect();
    e.handled(&key, &changed("e-1", &new)).await;
    let gone = ["/1", "/2", "/3"];
    for path in gone {
        e.fails(path, "HTTP 404: Not Found");
    }
    let held = json!({"known": 8, "to_remove": 3});
    let v = e.handled(&key, &removed("e-2", &gone)).await;
    assert_eq!(v["held"], held, "{v}");
    // Nor in the sync that finds them for the first time.
    let mut found = vec!["/4", "/5", "/6", "/7"];
    found.extend(&new);
    e.relink("/", &found);
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["meta"]["held"], held, "{view}");
    // From then on they are pages like any other.
    let (_, view) = e.sync(&body).await;
    assert_eq!(view["steps"][1]["output"]["known"], 28, "{view}");
}

#[tokio::test]
async fn a_page_of_an_event_joins_no_run_that_failed() {
    let e = env(star(&["/a"]), 1).await;
    let mut body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let key = e.event_key(SOURCE).await;
    let run = |text: &str, id: &str| {
        e.rewrite("/a", text);
        e.received.lock().unwrap().clear();
        changed(id, &["/a"])
    };
    body["source_run"] = json!("run-4");
    let cancelled = e.accepted(&body).await;
    assert_eq!(e.cancel(cancelled).await.0, StatusCode::OK);
    e.handled(&key, &run("The second text.", "e-1")).await;
    assert_eq!(e.received.lock().unwrap()[0]["source_run"], "run-3");
    // One under way will be the source's: its caller then deletes the documents of the others.
    body["source_run"] = json!("run-5");
    e.paused(&body).await;
    e.handled(&key, &run("The third text.", "e-2")).await;
    assert_eq!(e.received.lock().unwrap()[0]["source_run"], "run-5");
}

#[tokio::test]
async fn the_keys_of_a_removed_source_or_store_end() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let path = format!("/api/sources/{SOURCE}/event-keys");
    let refused = async |key: &Key, id: &str| {
        let jobs = e.job_count().await;
        let (s, v) = e.event(key, &changed(id, &["/a"])).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
        assert_eq!(e.job_count().await, jobs);
        let (_, v) = e.call(reqwest::Method::GET, &path).await;
        assert_eq!(v["keys"], json!([]), "{v}");
    };
    let key = e.event_key(SOURCE).await;
    let held = std::mem::take(&mut *e.held.items.lock().unwrap());
    refused(&key, "e-1").await;
    // Back again, the source does not know the old key.
    *e.held.items.lock().unwrap() = held;
    let (s, _) = e.event(&key, &changed("e-1", &["/a"])).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);

    let key = e.event_key(SOURCE).await;
    e.handled(&key, &changed("e-2", &["/a"])).await;
    let gone = &e.held.no_store;
    gone.store(true, std::sync::atomic::Ordering::SeqCst);
    refused(&key, "e-3").await;
}

#[tokio::test]
async fn the_events_of_a_source_ask_for_a_limited_number_of_pages_an_hour() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    sqlx::query(
        "INSERT INTO source_events (tenant, store_id, source_id, event_id, digest, key_id, pages)
         VALUES ($1, $2, $3, 'earlier', '', $1, $4)",
    )
    .bind(tenant())
    .bind(leaf())
    .bind(SOURCE)
    .bind(i32::try_from(EVENT_MAX_PAGES_PER_HOUR).unwrap() - 1)
    .execute(&e.db.pool)
    .await
    .unwrap();
    let two = changed("e-1", &["/a", "/"]);
    let (s, v) = e.event(&key, &two).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{v}");
    assert_eq!(v["error"]["code"], "busy", "{v}");
    let (s, v) = e.event(&key, &changed("e-2", &["/a"])).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    e.sql("UPDATE source_events SET received_at = now() - interval '61 minutes'")
        .await;
    assert_eq!(e.event(&key, &two).await.0, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn the_jobs_of_old_events_go_but_for_those_that_hold_a_page() {
    let e = env(star(&["/a", "/b"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let key = e.event_key(SOURCE).await;
    e.rewrite("/a", "The second text.");
    let v = e.handled(&key, &changed("e-1", &["/a", "/b"])).await;
    let job: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();
    let sweep = || jobs::sweep_events(&e.db.pool, &e.ctx.storage);
    let blobs = || e.storage.keys().len();
    assert_eq!(sweep().await.unwrap(), 0);

    e.sql("UPDATE source_events SET received_at = now() - interval '8 days'")
        .await;
    // /b did not change: its bundle is that of the crawl's job.
    assert_eq!(sweep().await.unwrap(), 1);
    assert_eq!(
        e.delivered(job).await.into_keys().collect::<Vec<_>>(),
        hub(&["/a"])
    );
    source_events::prune(&e.db.pool).await.unwrap();
    assert_eq!(
        e.event(&key, &changed("e-1", &["/a", "/b"])).await.0,
        StatusCode::OK
    );

    // Another version of /a, and nobody needs the event any more: first the page's job, then its own.
    e.rewrite("/a", "The third text.");
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    let before = blobs();
    assert_eq!(sweep().await.unwrap(), 1);
    assert!(blobs() < before);
    assert_eq!(sweep().await.unwrap(), 1);
    // The two crawls, each with three pages.
    assert_eq!(e.job_count().await, 8);
    assert_eq!(source_events::prune(&e.db.pool).await.unwrap(), 1);
    assert_eq!(e.held().await, hub(&["/", "/a", "/b"]));
}

/// Switched off, the routes are not there and accepted events wait; everything else goes on.
#[tokio::test]
async fn source_events_can_be_switched_off() {
    let e = env(star(&["/a"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let key = e.event_key(SOURCE).await;
    let (_, v) = e.event(&key, &changed("e-1", &["/a"])).await;
    let event: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();

    let mut cfg = Config::clone(&e.ctx.cfg);
    cfg.source_events = false;
    let mut off = Ctx::with_pool(e.db.pool.clone(), cfg).unwrap();
    off.source_fetch = e.ctx.source_fetch.clone();
    let off = Arc::new(off);
    let url = spawn(strata_ingest::api::router(off.clone())).await;
    let keys = format!("{url}/api/sources/{SOURCE}/event-keys");
    let events = format!("{url}/api/sources/{SOURCE}/events");
    for r in [
        e.http.get(&keys),
        e.http.post(&keys).json(&json!({"store_id": leaf()})),
        e.http.delete(format!("{keys}/{}", key.id)),
        e.http.post(&events),
    ] {
        let unknown = r.try_clone().unwrap().send().await.unwrap();
        assert_eq!(unknown.status().as_u16(), 401);
        let r = r.bearer_auth(TOKEN).send().await.unwrap();
        assert_eq!(r.status().as_u16(), 404);
    }

    let crawl = e.accepted(&body).await;
    let shutdown = CancellationToken::new();
    let opts = WorkerOpts {
        poll: Duration::from_millis(50),
        ..WorkerOpts::default()
    };
    let h = tokio::spawn(run_workers_with(
        off,
        2,
        shutdown.clone(),
        opts,
        default_runner(),
    ));
    assert_eq!(e.ended(crawl).await["status"], "completed");
    Workers { shutdown, h }.stop().await;
    assert_eq!(e.job(event).await["status"], "queued");
    // On again, it goes on.
    assert_eq!(e.run_to_end(event).await["status"], "completed");
}

// ---------------------------------------------------------------------------------------------
// approved removals

impl Env {
    async fn approve(&self, run: Uuid, paths: &[&str]) -> (StatusCode, Value) {
        let r = self
            .http
            .post(format!("{}/api/ingest/jobs/{run}/removals", self.url))
            .bearer_auth(TOKEN)
            .json(&json!({"item_keys": hub(paths)}))
            .send()
            .await
            .unwrap();
        let s = StatusCode::from_u16(r.status().as_u16()).unwrap();
        (s, r.json().await.unwrap())
    }

    /// The list of `run`: `(item_key, reason)`.
    async fn left_by(&self, run: Uuid) -> (Vec<(String, String)>, Value) {
        let path = format!("/api/ingest/jobs/{run}/removals");
        let (s, v) = self.call(reqwest::Method::GET, &path).await;
        assert_eq!(s, StatusCode::OK, "{v}");
        let text = |p: &Value, k: &str| p[k].as_str().unwrap().to_string();
        let pages = v["pages"].as_array().unwrap().iter();
        let pages = pages.map(|p| (text(p, "item_key"), text(p, "reason")));
        (pages.collect(), v)
    }

    /// A crawl that no longer finds /1, /2 and /3, and is held.
    async fn held_run(&self) -> (Value, Uuid) {
        let body = crawl_body(json!({"url": page("/")}));
        self.sync(&body).await;
        self.relink("/", &["/4"]);
        let (run, view) = self.sync(&body).await;
        assert_eq!(view["meta"]["held"]["to_remove"], 3, "{view}");
        (body, run)
    }
}

#[tokio::test]
async fn a_caller_approves_the_removal_of_the_pages_it_names() {
    let e = env(star(&FOUR), 1).await;
    let (body, run) = e.held_run().await;
    let (left, v) = e.left_by(run).await;
    let held = |paths: &[&str]| -> Vec<(String, String)> {
        paths.iter().map(|p| (page(p), "held".into())).collect()
    };
    assert_eq!(left, held(&["/1", "/2", "/3"]));
    assert_eq!(
        (&v["newer_run"], &v["total"], &v["next"]),
        (&json!(false), &json!(3), &Value::Null)
    );
    assert_eq!(v["pages"][0]["title"], format!("Title of {}", page("/1")));

    // The caller has removed /2 from strata itself; it goes here as well.
    let item = (SOURCE.to_string(), page("/2"));
    assert!(e.held.items.lock().unwrap().remove(&item).is_some());
    let (s, v) = e.approve(run, &["/1", "/2"]).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    assert_eq!(
        v,
        json!({"job_id": run, "status": "running", "to_remove": 2})
    );
    // A kind of its own: a replica that does not know approvals leaves it alone.
    let waiting: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM ingest_steps WHERE status = 'pending'")
            .fetch_all(&e.db.pool)
            .await
            .unwrap();
    assert_eq!(waiting, ["remove_approved"]);
    // One at a time.
    let (s, v) = e.approve(run, &["/3"]).await;
    assert_eq!(
        (s, &v["error"]["code"]),
        (StatusCode::CONFLICT, &json!("conflict"))
    );
    let view = e.run_to_end(run).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(e.held().await, hub(&["/", "/3", "/4"]));
    assert_eq!(e.left_by(run).await.0, held(&["/3"]));

    // The next run no longer counts them, and is not held for what is left.
    let (_, view) = e.sync(&body).await;
    assert!(view["meta"].get("held").is_none(), "{view}");
    assert_eq!(e.held().await, hub(&["/", "/4"]));
}

#[tokio::test]
async fn an_approval_names_only_pages_that_the_newest_run_left() {
    let e = env(star(&FOUR), 1).await;
    let (body, run) = e.held_run().await;
    // /4 was found; nothing is removed, not even the page that is held.
    for paths in [&["/1", "/4"][..], &["/nowhere"]] {
        let (s, v) = e.approve(run, paths).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["error"]["code"], "not_held", "{v}");
    }
    assert_eq!(e.approve(run, &[]).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(e.held().await.len(), 5);

    // A newer run is waiting, then ended.
    let mut newer = body.clone();
    newer["source_run"] = json!("run-4");
    let next = e.accepted(&newer).await;
    for _ in 0..2 {
        assert_eq!(e.left_by(run).await.1["newer_run"], true);
        let (s, v) = e.approve(run, &["/1"]).await;
        assert_eq!(s, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["error"]["code"], "newer_run", "{v}");
        e.run_to_end(next).await;
    }
    // That one holds them as well.
    assert_eq!(e.approve(next, &["/1"]).await.0, StatusCode::ACCEPTED);
    e.run_to_end(next).await;
    assert_eq!(e.held().await, hub(&["/", "/2", "/3", "/4"]));
}

/// A page that comes back while the approved removals run, before its own turn, stays.
#[tokio::test]
async fn an_approved_page_that_was_delivered_meanwhile_stays() {
    let e = env(star(&FOUR), 1).await;
    let (_, run) = e.held_run().await;
    assert_eq!(e.approve(run, &["/1", "/2"]).await.0, StatusCode::ACCEPTED);
    e.held.slow_removals.lock().unwrap().insert(page("/1"));
    let workers = e.start_workers();
    e.until_waiting("/1").await;
    // The step has chosen both pages.
    let pool = &e.db.pool;
    let parent = jobs::job(pool, tenant(), run).await.unwrap();
    let scope = Scope::of(&parent).unwrap();
    assert!(source_items::touch(pool, scope, &page("/2")).await.unwrap());
    e.held.slow_removals.lock().unwrap().clear();
    assert_eq!(e.ended(run).await["status"], "completed");
    workers.stop().await;
    assert_eq!(e.held().await, hub(&["/", "/2", "/3", "/4"]));
}

#[tokio::test]
async fn pages_of_an_old_crawl_are_removed_by_name() {
    let e = env(star(&["/a", "/b"]), 1).await;
    e.sync(&crawl_body(json!({"url": page("/")}))).await;
    // Another walk of the source, which finds one page.
    let (run, view) = e.sync(&crawl_body(json!({"url": page("/b")}))).await;
    assert_eq!(view["meta"]["kept"]["other_walks"], 2, "{view}");
    let other = |p: &str| (page(p), "other_walk".to_string());
    assert_eq!(e.left_by(run).await.0, [other("/"), other("/a")]);
    assert_eq!(e.approve(run, &["/a"]).await.0, StatusCode::ACCEPTED);
    e.run_to_end(run).await;
    assert_eq!(e.held().await, hub(&["/", "/b"]));
}

// ---------------------------------------------------------------------------------------------
// A store that strata split

impl Env {
    fn split_store(&self, old_strata: bool) {
        let held = &self.held;
        for (flag, on) in [(&held.split, true), (&held.old, old_strata)] {
            flag.store(on, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[tokio::test]
async fn a_store_that_became_a_router_between_two_syncs_goes_on() {
    let e = env(star(&FOUR), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let before = e.held.items.lock().unwrap().clone();
    e.split_store(false);

    // A new text, a new page, and a page that went.
    e.rewrite("/1", "The second text.");
    e.relink("/", &["/1", "/2", "/3", "/new"]);
    let (run, view) = e.sync(&body).await;
    assert_eq!(view["children"]["by_status"]["completed"], 5, "{view}");
    assert_eq!(e.held().await, hub(&["/", "/1", "/2", "/3", "/new"]));
    assert_eq!(e.items().await, e.held().await);
    let item = (SOURCE.to_string(), page("/1"));
    let (id, text) = e.held.items.lock().unwrap()[&item].clone();
    assert_eq!(id, before[&item].0);
    assert_ne!(text, before[&item].1);
    assert!(e.left_by(run).await.0.is_empty());

    // Events, held removals and their approval.
    let key = e.event_key(SOURCE).await;
    e.rewrite("/2", "The third text.");
    let v = e.handled(&key, &changed("e-1", &["/2"])).await;
    assert_eq!(state(&v, "/2"), "delivered", "{v}");
    e.relink("/", &["/1"]);
    let (run, view) = e.sync(&body).await;
    assert_eq!(view["meta"]["held"]["to_remove"], 3, "{view}");
    let (s, v) = e.approve(run, &["/2"]).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{v}");
    assert_eq!(e.run_to_end(run).await["status"], "completed");
    assert_eq!(e.held().await, hub(&["/", "/1", "/3", "/new"]));
    assert_eq!(e.items().await, e.held().await);

    // An older strata lists nothing at a router: the event is refused, and the key stays.
    e.held.items.lock().unwrap().clear();
    e.split_store(true);
    let jobs = e.job_count().await;
    let (s, v) = e.event(&key, &changed("e-2", &["/1"])).await;
    assert_eq!(s, StatusCode::CONFLICT, "{v}");
    assert_eq!(e.job_count().await, jobs);
    let path = format!("/api/sources/{SOURCE}/event-keys");
    let (_, v) = e.call(reqwest::Method::GET, &path).await;
    assert_eq!(v["keys"].as_array().unwrap().len(), 1, "{v}");
    // One that splits stores lists all there is: the source is gone, and its key ends.
    e.split_store(false);
    let (s, v) = e.event(&key, &changed("e-2", &["/1"])).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
    let (_, v) = e.call(reqwest::Method::GET, &path).await;
    assert_eq!(v["keys"], json!([]), "{v}");
}

/// The store becomes a router after the job was accepted.
#[tokio::test]
async fn an_old_strata_that_refuses_a_router_loses_nothing() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    let before = e.held.items.lock().unwrap().clone();
    e.rewrite("/a", "The second text.");
    e.relink("/", &["/a"]);
    let parent = e.accepted(&body).await;
    e.split_store(true);
    let view = e.run_to_end(parent).await;
    // The next job is refused before any page is read or converted.
    let (s, v) = e.post(&body).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["error"]["code"], "invalid_target", "{v}");
    // Neither the pages nor the removal of /b count as done.
    assert_eq!(view["children"]["by_status"]["failed"], 2, "{view}");
    let errors: Vec<Value> =
        sqlx::query_scalar("SELECT error FROM ingest_jobs WHERE parent_job_id = $1")
            .bind(parent)
            .fetch_all(&e.db.pool)
            .await
            .unwrap();
    for error in errors {
        assert_eq!(error["code"], "invalid_target", "{error}");
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("is a router"), "{message}");
    }
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"]["code"], "removal_refused", "{view}");
    assert_eq!(*e.held.items.lock().unwrap(), before);
    assert_eq!(e.items().await, hub(&["/", "/a", "/b"]));

    // With a newer strata the next sync catches up.
    e.split_store(false);
    e.sync(&body).await;
    assert_eq!(e.held().await, hub(&["/", "/a"]));
    let item = (SOURCE.to_string(), page("/a"));
    assert_ne!(e.held.items.lock().unwrap()[&item], before[&item]);
}

#[tokio::test]
async fn a_removal_at_a_replaced_store_fails_and_names_its_successor() {
    let e = env(star(&["/a", "/b"]), 1).await;
    let body = crawl_body(json!({"url": page("/")}));
    e.sync(&body).await;
    e.relink("/", &["/a"]);
    let new = Uuid::now_v7();
    *e.held.replaced_by.lock().unwrap() = Some(new);
    let parent = e.accepted(&body).await;
    let view = e.run_to_end(parent).await;
    assert_eq!(view["error"]["code"], "removal_refused", "{view}");
    let message = view["error"]["message"].as_str().unwrap();
    assert!(message.contains(&new.to_string()), "{message}");
    assert_eq!(e.items().await, hub(&["/", "/a", "/b"]));

    *e.held.replaced_by.lock().unwrap() = None;
    let path = format!("/api/ingest/jobs/{parent}/retry");
    let (s, v) = e.call(reqwest::Method::POST, &path).await;
    assert!(s.is_success(), "{v}");
    assert_eq!(e.run_to_end(parent).await["status"], "completed");
    assert_eq!(e.items().await, hub(&["/", "/a"]));
}

// ---------------------------------------------------------------------------------------------
// Runs that overlap: the caller of one deletes the documents of all others when it ends

fn run_body(run: &str) -> Value {
    let mut body = crawl_body(json!({"url": page("/")}));
    body["source_run"] = json!(run);
    body
}

impl Env {
    /// The pages that `DELETE ?except_run=<run>` leaves: an item keeps the run it was last given.
    fn left_after(&self, run: &str) -> Vec<String> {
        let mut runs: HashMap<String, Value> = HashMap::new();
        for body in self.received.lock().unwrap().iter() {
            if let Some(run) = body.get("source_run") {
                runs.insert(body["item_key"].as_str().unwrap().into(), run.clone());
            }
        }
        let items = self.held.items.lock().unwrap();
        let mut left: Vec<String> = items
            .keys()
            .map(|(_, key)| key.clone())
            .filter(|key| runs[key] == run)
            .collect();
        left.sort();
        left
    }

    async fn release(&self) {
        self.sql("UPDATE ingest_steps SET run_after = now() WHERE status = 'pending'")
            .await;
    }

    fn says(&self, path: &str, text: &str) -> bool {
        self.held_text(&page(path)).as_str().unwrap().contains(text)
    }
}

/// Another job reads /a after the newest run did, and delivers it first: a slower, older run or a
/// url job without one.
#[tokio::test]
async fn a_run_keeps_the_pages_another_job_delivered_later_states_of() {
    for by_a_run in [true, false] {
        let e = env(star(&["/a", "/b"]), 1).await;
        e.sync(&run_body("run-1")).await;
        let older = e.paused(&run_body("run-2")).await;
        e.rewrite("/a", "The second text.");
        let newest = e.discovered(&run_body("run-3")).await;
        e.rewrite("/a", "The third text.");
        if by_a_run {
            e.resume(older).await;
        } else {
            let job = e.url_job("/a").await;
            assert_eq!(e.run_to_end(job).await["status"], "completed");
        }
        assert!(e.says("/a", "third"));
        e.release().await;
        assert_eq!(e.run_to_end(newest).await["status"], "completed");
        assert!(e.says("/a", "third"), "an older text came back");
        assert_eq!(e.left_after("run-3"), hub(&["/", "/a", "/b"]), "{by_a_run}");
        assert_eq!(e.unnamed(newest).await, Vec::<String>::new());
    }
}

/// The later state cannot be delivered again: its job is gone.
#[tokio::test]
async fn a_run_delivers_its_own_state_when_the_later_one_is_lost() {
    let e = env(star(&["/a"]), 1).await;
    e.sync(&run_body("run-1")).await;
    let older = e.paused(&run_body("run-2")).await;
    e.rewrite("/a", "The second text.");
    let newest = e.discovered(&run_body("run-3")).await;
    e.rewrite("/a", "The third text.");
    e.resume(older).await;
    e.sql("DELETE FROM ingest_artifacts WHERE job_id IN (SELECT job_id FROM source_items)")
        .await;
    e.release().await;
    assert_eq!(e.run_to_end(newest).await["status"], "completed");
    assert!(e.says("/a", "second"));
    assert_eq!(e.left_after("run-3"), hub(&["/", "/a"]));
    // The next run sees what strata has.
    e.sync(&run_body("run-4")).await;
    assert!(e.says("/a", "third"));
}

/// The older run ends last, whether it read the page before the newest one or after it.
#[tokio::test]
async fn an_older_run_takes_no_page_from_a_newer_one() {
    for read_first in [true, false] {
        let e = env(star(&["/a", "/b"]), 1).await;
        e.sync(&run_body("run-1")).await;
        let older = if read_first {
            e.discovered(&run_body("run-2")).await
        } else {
            e.paused(&run_body("run-2")).await
        };
        e.rewrite("/a", "The second text.");
        e.sync(&run_body("run-3")).await;
        if !read_first {
            e.rewrite("/a", "The third text.");
        }
        e.release().await;
        assert_eq!(e.run_to_end(older).await["status"], "completed");
        assert!(e.says("/a", if read_first { "second" } else { "third" }));
        assert_eq!(e.left_after("run-3"), hub(&["/", "/a", "/b"]));
        assert_eq!(e.unnamed(older).await, Vec::<String>::new());
    }
}

/// Nobody takes over the result of a cancelled or deleted run, so a page does not stay with it.
#[tokio::test]
async fn a_page_leaves_a_later_run_that_was_cancelled_or_deleted() {
    for end in [
        "UPDATE ingest_jobs SET status = 'cancelled' WHERE id = $1",
        "UPDATE ingest_jobs SET status = 'deleting', deleting_from = 'failed',
                deleting_since = now() WHERE id = $1",
        "DELETE FROM ingest_jobs WHERE id = $1 OR parent_job_id = $1",
    ] {
        let e = env(star(&["/a"]), 1).await;
        e.sync(&run_body("run-1")).await;
        let older = e.paused(&run_body("run-2")).await;
        let (later, _) = e.sync(&run_body("run-3")).await;
        assert_eq!(e.left_after("run-3"), hub(&["/", "/a"]));
        sqlx::query(end)
            .bind(later)
            .execute(&e.db.pool)
            .await
            .unwrap();
        e.resume(older).await;
        assert_eq!(e.left_after("run-2"), hub(&["/", "/a"]), "{end}");
    }
}

/// The job that built the later state is deleted; one that found it unchanged has a copy.
#[tokio::test]
async fn a_later_text_outlives_the_job_that_built_it() {
    let e = env(star(&["/a"]), 1).await;
    e.rewrite("/a", "The first text.");
    let (built, _) = e.sync(&run_body("run-1")).await;
    let older = e.paused(&run_body("run-2")).await;
    e.rewrite("/a", "The second text.");
    let newest = e.discovered(&run_body("run-3")).await;
    e.rewrite("/a", "The first text.");
    e.resume(older).await;
    sqlx::query("DELETE FROM ingest_jobs WHERE id = $1 OR parent_job_id = $1")
        .bind(built)
        .execute(&e.db.pool)
        .await
        .unwrap();
    e.release().await;
    assert_eq!(e.run_to_end(newest).await["status"], "completed");
    assert!(e.says("/a", "first"), "the older text came back");
    assert_eq!(e.left_after("run-3"), hub(&["/", "/a"]));
}
