//! End to end over the corpus (tests/fixtures/corpus, provenance in its `make-fixtures.sh`): real
//! Postgres and docling-serve-cpu, an in-process storage_service (`FakeStorage`, clean verdicts),
//! the `pcontract fake` for OCR / vision /
//! transcription (or a counting mock OCR), and a strata mock that captures every delivery. The
//! real worker pool runs every job from Acquire to Deliver.
//!
//! Slow by nature (docling on CPU, the fake emulated on arm64): one docling container and one
//! fake are shared by the whole binary, and docling-bound tests run one at a time.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes as AxumBytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use bytes::Bytes;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use common::{FAKE_KEY, FakeStorage, STORAGE_BUCKET, TestDb, docling_url, shared_fake_url};
use strata_ingest::config::{
    Config, Mode, ProviderCfg, ProvidersFile, Region, RouterCfg, Secret, TieBreak,
};
use strata_ingest::db::jobs::{self, NewJob};
use strata_ingest::db::steps::{ClaimedStep, StepKind};
use strata_ingest::limits::Limits;
use strata_ingest::pipeline::{Ctx, original_key};
use strata_ingest::testutil::spawn;
use strata_ingest::worker::{StepRunner, WorkerOpts, default_runner, run_workers_with};

const CORPUS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/corpus");
/// Nothing listens on port 9 (discard).
const UNUSED_URL: &str = "http://127.0.0.1:9";
/// A job's ceiling: docling CPU OCR of three pages on a loaded box takes minutes.
const JOB_DEADLINE: Duration = Duration::from_secs(900);

/// docling-serve converts one document at a time here: concurrent CPU conversions only slow each
/// other down past the step deadlines. Held by every test that reaches docling.
static DOCLING_LANE: Mutex<()> = Mutex::const_new(());

fn tenant() -> Uuid {
    Uuid::parse_str("0199e1a0-0000-7000-8000-0000000000e2").unwrap()
}

// ---------------------------------------------------------------------------------------------
// expected.toml

#[derive(serde::Deserialize)]
struct Expected {
    pages: HashMap<String, Vec<String>>,
    table: Table,
    born_digital: BornDigital,
    scanned: Scanned,
    structure: Structure,
}

#[derive(serde::Deserialize)]
struct Table {
    rows: Vec<Vec<String>>,
}

#[derive(serde::Deserialize)]
struct BornDigital {
    files: Vec<String>,
}

#[derive(serde::Deserialize)]
struct Scanned {
    min_snippet_rate: f64,
}

/// Headings a structure-aware OCR should produce, per page (1-based keys `pageN`).
#[derive(serde::Deserialize)]
struct Structure {
    #[serde(flatten)]
    pages: HashMap<String, Vec<String>>,
}

fn expected() -> Expected {
    let raw = std::fs::read_to_string(format!("{CORPUS}/expected.toml")).expect("expected.toml");
    toml::from_str(&raw).expect("expected.toml parses")
}

impl Expected {
    /// The snippets of page `n` (1-based).
    fn page(&self, n: usize) -> &[String] {
        &self.pages[&format!("page{n}")]
    }

    fn all_snippets(&self) -> Vec<&String> {
        (1..=3).flat_map(|n| self.page(n)).collect()
    }

    /// The headings page `n` (1-based) should contain; empty when the corpus authors none.
    fn headings(&self, n: usize) -> &[String] {
        self.structure
            .pages
            .get(&format!("page{n}"))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

/// Lower-cased, whitespace runs collapsed to one space, markdown escapes (`\_`) undone.
fn norm(s: &str) -> String {
    s.replace('\\', "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn contains(haystack: &str, snippet: &str) -> bool {
    norm(haystack).contains(&norm(snippet))
}

fn missing<'a>(text: &str, snippets: impl IntoIterator<Item = &'a String>) -> Vec<&'a String> {
    snippets
        .into_iter()
        .filter(|s| !contains(text, s))
        .collect()
}

/// Rows of `rows` with no markdown table row (`| … |`) carrying all their cells.
fn missing_rows<'a>(text: &str, rows: &'a [Vec<String>]) -> Vec<&'a Vec<String>> {
    let table_lines: Vec<String> = text
        .lines()
        .filter(|l| l.trim_start().starts_with('|'))
        .map(norm)
        .collect();
    rows.iter()
        .filter(|cells| {
            !table_lines
                .iter()
                .any(|l| cells.iter().all(|c| l.contains(&norm(c))))
        })
        .collect()
}

/// The bundle text under each `<!-- page:N -->` anchor, in order.
fn bundle_pages(text: &str) -> Vec<String> {
    let mut pages = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("<!-- page:") {
        let after = &rest[at..];
        let body_start = after.find("-->").map(|i| i + 3).unwrap_or(after.len());
        let body = &after[body_start..];
        let end = body.find("<!-- page:").unwrap_or(body.len());
        pages.push(body[..end].to_string());
        rest = &body[end..];
    }
    pages
}

// ---------------------------------------------------------------------------------------------
// harness

type Received = Arc<Mutex<Vec<(String, Value)>>>;

/// A strata stand-in that accepts every delivery (`201 created`) and keeps its body.
async fn strata_mock() -> (String, Received) {
    let received: Received = Arc::default();
    let app = Router::new()
        .route(
            "/api/stores/{id}/documents",
            post(
                |State(rec): State<Received>,
                 Path(id): Path<String>,
                 axum::Json(body): axum::Json<Value>| async move {
                    rec.lock().await.push((id, body));
                    (
                        StatusCode::CREATED,
                        axum::Json(json!({"status": "created", "id": Uuid::now_v7(), "chunks": 1})),
                    )
                },
            ),
        )
        .with_state(received.clone());
    (spawn(app).await, received)
}

/// Every OCR request a [`MockOcr`] saw, keyed by its `pages` (JSON), and whether page 2 fails.
#[derive(Default)]
struct MockOcrState {
    calls: Mutex<HashMap<String, usize>>,
    fail_page_2: AtomicBool,
}

/// A Mistral-contract OCR stand-in: answers `mock ocr page {i}` per requested page, or a 400 for
/// a request carrying page 2 while `fail_page_2` is set.
async fn mock_ocr() -> (String, Arc<MockOcrState>) {
    let state = Arc::new(MockOcrState::default());
    let app = Router::new()
        .route(
            "/v1/ocr",
            post(
                |State(st): State<Arc<MockOcrState>>, axum::Json(body): axum::Json<Value>| async move {
                    let pages: Vec<u32> = serde_json::from_value(body["pages"].clone())
                        .unwrap_or_default();
                    *st.calls
                        .lock()
                        .await
                        .entry(json!(pages).to_string())
                        .or_default() += 1;
                    if st.fail_page_2.load(Ordering::SeqCst) && pages.contains(&2) {
                        return (
                            StatusCode::BAD_REQUEST,
                            axum::Json(json!({"error": {"message": "mock refuses page 2",
                                                         "type": "invalid_request_error"}})),
                        );
                    }
                    let out: Vec<Value> = pages
                        .iter()
                        .map(|i| json!({"index": i, "markdown": format!("mock ocr page {i}")}))
                        .collect();
                    (
                        StatusCode::OK,
                        axum::Json(json!({"pages": out,
                                          "usage_info": {"pages_processed": pages.len()}})),
                    )
                },
            ),
        )
        .with_state(state.clone());
    (format!("{}/v1", spawn(app).await), state)
}

/// A granite-docling v2 VLM stand-in: answers every `/v1/convert/file` with `reply` and counts
/// the requests, so a test proves which engine ran and how many attempts it took.
async fn docling_vlm_mock(reply: Value) -> (String, Arc<Mutex<usize>>) {
    let calls = Arc::new(Mutex::new(0usize));
    let app = Router::new()
        .route(
            "/v1/convert/file",
            post(
                |State((calls, reply)): State<(Arc<Mutex<usize>>, Value)>, _body: AxumBytes| async move {
                    *calls.lock().await += 1;
                    axum::Json(reply)
                },
            ),
        )
        .with_state((calls.clone(), reply));
    (spawn(app).await, calls)
}

/// The two 1-based bounds of the multipart `page_range` field, from a raw request body.
fn page_range_from_form(body: &[u8]) -> Option<(u32, u32)> {
    let text = std::str::from_utf8(body).ok()?;
    let mut rest = text;
    let mut vals = Vec::new();
    while let Some(i) = rest.find("name=\"page_range\"") {
        rest = &rest[i + 17..];
        let after = rest.split_once("\r\n\r\n")?.1;
        let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
        vals.push(digits.parse::<u32>().ok()?);
        rest = after;
    }
    match vals.as_slice() {
        [a, b] => Some((*a, *b)),
        _ => None,
    }
}

/// A VLM stand-in that answers the requested `page_range` with exactly that many pages, and
/// records every range it was asked for. The router splits a batch into runs, so the reply must
/// match each run's width.
type Ranges = Arc<Mutex<Vec<(u32, u32)>>>;

async fn docling_vlm_range_mock() -> (String, Ranges) {
    let calls: Ranges = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/v1/convert/file",
            post(|State(calls): State<Ranges>, body: AxumBytes| async move {
                let range = page_range_from_form(&body).unwrap_or((1, 3));
                calls.lock().await.push(range);
                let n = (range.1 - range.0 + 1) as usize;
                let md = (0..n)
                    .map(|i| format!("vlm page {}", range.0 + i as u32))
                    .collect::<Vec<_>>()
                    .join("\n\n<!-- page-break -->\n\n");
                let pages: serde_json::Map<String, Value> = (range.0..=range.1)
                    .map(|p| (p.to_string(), json!({})))
                    .collect();
                let texts: Vec<Value> = (range.0..=range.1)
                    .map(|p| json!({"prov": [{"page_no": p}]}))
                    .collect();
                axum::Json(json!({
                    "document": {
                        "filename": "document.pdf",
                        "md_content": md,
                        "json_content": {"pages": pages, "texts": texts},
                    },
                    "status": "success",
                    "errors": [],
                }))
            }),
        )
        .with_state(calls.clone());
    (spawn(app).await, calls)
}

/// A VLM conversion of the three-page `scanned.pdf` window: page-break markdown and the matching
/// page objects, the shape docling-serve returns.
fn vlm_pages_reply() -> Value {
    json!({
        "document": {
            "filename": "document.pdf",
            "md_content": "vlm page one\n\n<!-- page-break -->\n\nvlm page two\n\n\
                           <!-- page-break -->\n\nvlm page three",
            "json_content": {
                "pages": {"1": {}, "2": {}, "3": {}},
                "texts": [
                    {"prov": [{"page_no": 1}]},
                    {"prov": [{"page_no": 2}]},
                    {"prov": [{"page_no": 3}]}
                ]
            }
        },
        "status": "success", "errors": [], "processing_time": 1.0, "timings": {}
    })
}

/// The live-measured transient failure (P7): docling reports the device out of memory as a plain
/// `status="failure"` body.
fn vlm_metal_failure_reply() -> Value {
    json!({
        "document": null,
        "status": "failure",
        "errors": [{
            "module_name": "preprocessing",
            "error_message": "[METAL] Insufficient Memory. Attempting to allocate 2.00 GiB"
        }],
        "processing_time": 0.1,
        "timings": {}
    })
}

/// A step row's `provider`/`model` columns: what actually ran.
async fn step_provider_model(
    pool: &PgPool,
    job: Uuid,
    key: &str,
) -> (Option<String>, Option<String>) {
    let r = sqlx::query("SELECT provider, model FROM ingest_steps WHERE job_id = $1 AND key = $2")
        .bind(job)
        .bind(key)
        .fetch_one(pool)
        .await
        .unwrap();
    (r.get("provider"), r.get("model"))
}

/// A step row's `error` column.
async fn step_error(pool: &PgPool, job: Uuid, key: &str) -> Value {
    let r = sqlx::query("SELECT error FROM ingest_steps WHERE job_id = $1 AND key = $2")
        .bind(job)
        .bind(key)
        .fetch_one(pool)
        .await
        .unwrap();
    let error: Value = r.get("error");
    error
}

/// A provider at `base` (`…/v1`). The fake runs emulated on arm64 Macs: generous timeout.
fn provider(base: &str, dialect: &str) -> ProviderCfg {
    ProviderCfg {
        base_url: base.to_string(),
        dialect: dialect.to_string(),
        model: "fake-model".to_string(),
        api_key: Secret::new(FAKE_KEY),
        regions: vec![Region::Eu],
        zdr: true,
        timeout_ms: 300_000,
        concurrency: 2,
        rpm: None,
        price_micros_per_unit: Some(10),
    }
}

/// Which providers a test configures.
#[derive(Default, Clone, Copy)]
struct Providers {
    ocr: bool,
    vision: bool,
    transcribe: bool,
}

struct Env {
    db: TestDb,
    _storage: FakeStorage,
    ctx: Arc<Ctx>,
    received: Received,
}

async fn env(p: Providers, ocr_override: Option<&str>) -> Env {
    env_with_vlm(p, ocr_override, None, None).await
}

/// [`env`], with the optional VLM docling-serve engine and a step-attempt cap.
async fn env_with_vlm(
    p: Providers,
    ocr_override: Option<&str>,
    docling_vlm_url: Option<&str>,
    max_attempts: Option<i32>,
) -> Env {
    env_full(p, ocr_override, docling_vlm_url, max_attempts, None).await
}

/// [`env_with_vlm`], with the OCR router configured: `(text engine base URL, vision engine base
/// URL, tie-break)`; both lanes point at the test's fakes.
async fn env_with_router(
    p: Providers,
    docling_vlm_url: &str,
    text_url: &str,
    vision_url: Option<&str>,
    tiebreak: TieBreak,
) -> Env {
    let router = RouterCfg {
        text: provider(text_url, "mistral"),
        vision: vision_url.map(|u| provider(u, "openai")),
        tiebreak,
    };
    env_full(p, None, Some(docling_vlm_url), None, Some(router)).await
}

async fn env_full(
    p: Providers,
    ocr_override: Option<&str>,
    docling_vlm_url: Option<&str>,
    max_attempts: Option<i32>,
    router: Option<RouterCfg>,
) -> Env {
    let (db, storage) = tokio::join!(TestDb::start(), FakeStorage::start());
    let (strata, received) = strata_mock().await;
    let fake = if p.ocr || p.vision || p.transcribe {
        format!("{}/v1", shared_fake_url().await)
    } else {
        String::new()
    };
    let mut limits = Limits::default();
    if let Some(n) = max_attempts {
        limits.max_attempts = n;
    }
    let cfg = Config {
        database_url: db.url.clone(),
        bind: "127.0.0.1:0".parse().unwrap(),
        tokens: vec![(tenant(), Secret::new("api-token"))],
        storage_url: storage.url.clone(),
        storage_bucket: STORAGE_BUCKET.to_string(),
        storage_token: None,
        docling_url: docling_url().await,
        // No VLM host unless a test supplies one: OCR stays on the in-pod sidecar path.
        docling_vlm_url: docling_vlm_url.map(str::to_string),
        docling_vlm_preset: "granite_docling_v2_500m".to_string(),
        router,
        webscraper_url: UNUSED_URL.to_string(),
        webscraper_token: None,
        strata_url: strata,
        strata_token: Secret::new("strata-token"),
        provider_key: None,
        metering: None,
        licence: None,
        licence_lookup: None,
        source_events: false,
        workers: 2,
        // The production defaults: this suite is where they are checked (plan Task 11 Step 5).
        limits,
        providers: ProvidersFile {
            region: Region::Eu,
            // `dev`: the sections below are operator-set defaults for every tenant, which
            // `production` forbids. They are never SSRF-guarded (only tenant registrations are),
            // so the loopback fake needs no `allow_internal_provider_hosts`.
            mode: Mode::Dev,
            allow_internal_provider_hosts: false,
            policy: Default::default(),
            ocr: match ocr_override {
                Some(base) => Some(provider(base, "mistral")),
                None => p.ocr.then(|| provider(&fake, "mistral")),
            },
            vision: p.vision.then(|| provider(&fake, "openai")),
            transcribe: p.transcribe.then(|| provider(&fake, "openai")),
        },
    };
    let ctx = Arc::new(Ctx::with_pool(db.pool.clone(), cfg).unwrap());
    Env {
        db,
        _storage: storage,
        ctx,
        received,
    }
}

fn opts() -> WorkerOpts {
    WorkerOpts {
        poll: Duration::from_millis(100),
        heartbeat: Duration::from_secs(30),
        deadline: None,
        ..WorkerOpts::default()
    }
}

fn mime_of(file: &str) -> &'static str {
    match file.rsplit('.').next().unwrap_or_default() {
        "pdf" => "application/pdf",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "epub" => "application/epub+zip",
        "html" => "text/html",
        "odt" => "application/vnd.oasis.opendocument.text",
        "png" => "image/png",
        "wav" => "audio/wav",
        _ => "application/octet-stream",
    }
}

/// As the API does it: the fixture stored (scanned clean) at the original key, then the job
/// created.
async fn upload(ctx: &Ctx, file: &str, options: Value) -> Uuid {
    let body = std::fs::read(format!("{CORPUS}/{file}")).expect("fixture");
    let id = Uuid::now_v7();
    let len = body.len();
    ctx.storage
        .upload_bytes(
            &original_key(tenant(), id),
            Bytes::from(body),
            mime_of(file),
        )
        .await
        .expect("put original");
    jobs::create_with_id(
        &ctx.pool,
        id,
        NewJob {
            tenant: tenant(),
            store_id: Uuid::now_v7(),
            source: json!({"kind": "upload", "filename": file, "mime": mime_of(file),
                           "bytes": len, "scan": "clean"}),
            options,
        },
    )
    .await
    .expect("create job")
}

fn options(ocr: &str, captions: bool) -> Value {
    json!({"ocr": ocr, "captions": captions, "language": null})
}

async fn job_status(pool: &PgPool, id: Uuid) -> (String, Option<Value>) {
    let r = sqlx::query("SELECT status, error FROM ingest_jobs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();
    (r.get("status"), r.get("error"))
}

/// Polls until every job in `jobs` is completed / failed / rejected; panics past the deadline.
async fn wait_jobs(pool: &PgPool, jobs: &[Uuid]) -> Vec<(String, Option<Value>)> {
    let deadline = tokio::time::Instant::now() + JOB_DEADLINE * jobs.len().max(1) as u32;
    loop {
        let mut out = Vec::new();
        for &job in jobs {
            out.push(job_status(pool, job).await);
        }
        if out
            .iter()
            .all(|(s, _)| matches!(s.as_str(), "completed" | "failed" | "rejected"))
        {
            return out;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "jobs still running: {out:?}\nsteps: {:?}",
            steps_dump(pool, jobs).await
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn steps_dump(pool: &PgPool, jobs: &[Uuid]) -> Vec<(String, String, String, i32)> {
    let mut out = Vec::new();
    for &job in jobs {
        out.extend(
            steps_of(pool, job)
                .await
                .into_iter()
                .map(|s| (s.0, s.1, s.2, s.3)),
        );
    }
    out
}

/// A worker pool over `runner` until `shutdown`.
fn start_pool(
    ctx: &Arc<Ctx>,
    shutdown: &CancellationToken,
    opts: WorkerOpts,
    runner: StepRunner,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_workers_with(
        ctx.clone(),
        2,
        shutdown.clone(),
        opts,
        runner,
    ))
}

/// Runs the real worker pool until every one of `jobs` has ended; returns their statuses.
async fn run_jobs(
    ctx: &Arc<Ctx>,
    jobs: &[Uuid],
    runner: StepRunner,
) -> Vec<(String, Option<Value>)> {
    let shutdown = CancellationToken::new();
    let h = start_pool(ctx, &shutdown, opts(), runner);
    let out = wait_jobs(&ctx.pool, jobs).await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(120), h)
        .await
        .expect("workers stop")
        .expect("worker pool");
    out
}

/// `(kind, key, status, attempt, output)` per step, in queue order.
async fn steps_of(pool: &PgPool, job: Uuid) -> Vec<(String, String, String, i32, Option<Value>)> {
    sqlx::query(
        "SELECT kind, key, status, attempt, output FROM ingest_steps WHERE job_id = $1
         ORDER BY stage, id",
    )
    .bind(job)
    .fetch_all(pool)
    .await
    .unwrap()
    .iter()
    .map(|r| {
        (
            r.get("kind"),
            r.get("key"),
            r.get("status"),
            r.get("attempt"),
            r.get("output"),
        )
    })
    .collect()
}

async fn step_output(pool: &PgPool, job: Uuid, kind: StepKind) -> Value {
    steps_of(pool, job)
        .await
        .into_iter()
        .find(|s| s.0 == kind.as_str())
        .and_then(|s| s.4)
        .unwrap_or(Value::Null)
}

/// The text strata received for `job` (by its source filename and store; one delivery each).
async fn delivered(e: &Env, file: &str) -> String {
    let rec = e.received.lock().await;
    let bodies: Vec<&Value> = rec
        .iter()
        .map(|(_, b)| b)
        .filter(|b| b["source"] == json!(file))
        .collect();
    assert_eq!(bodies.len(), 1, "{file}: one delivery");
    bodies[0]["text"].as_str().expect("text").to_string()
}

fn ocr_steps(steps: &[(String, String, String, i32, Option<Value>)]) -> Vec<String> {
    steps
        .iter()
        .filter(|s| s.0 == StepKind::OcrPages.as_str())
        .map(|s| s.1.clone())
        .collect()
}

// ---------------------------------------------------------------------------------------------
// corpus

#[tokio::test]
async fn corpus_born_digital_formats() {
    let _lane = DOCLING_LANE.lock().await;
    let x = expected();
    // A counting OCR provider is configured: born-digital text must never reach it.
    let (ocr, ocr_state) = mock_ocr().await;
    let e = env(Providers::default(), Some(&ocr)).await;
    let mut jobs = Vec::new();
    for file in &x.born_digital.files {
        jobs.push(upload(&e.ctx, file, options("auto", false)).await);
    }
    let statuses = run_jobs(&e.ctx, &jobs, default_runner()).await;

    let mut problems = Vec::new();
    for ((file, &job), (status, error)) in x.born_digital.files.iter().zip(&jobs).zip(&statuses) {
        if status != "completed" {
            problems.push(format!("{file}: {status} {error:?}"));
            continue;
        }
        let text = delivered(&e, file).await;
        let gone = missing(&text, x.all_snippets());
        let rows = missing_rows(&text, &x.table.rows);
        let steps = steps_of(&e.db.pool, job).await;
        if !gone.is_empty() || !rows.is_empty() || !ocr_steps(&steps).is_empty() {
            problems.push(format!(
                "{file}: missing snippets {gone:?}, table rows {rows:?}, ocr steps {:?}\n{text}",
                ocr_steps(&steps)
            ));
        }
        let convert = step_output(&e.db.pool, job, StepKind::Convert).await;
        eprintln!(
            "{file}: pages {} low_text {} figures {}",
            convert["page_count"], convert["low_text"], convert["figures"]
        );
        // Plan Task 11 Step 5, figure threshold (8 KiB): the ~19 KB chart is kept, the 138-byte
        // icon dropped. Measured 2026-10-16: docling v1.37 exports both from pdf/docx/odt; it
        // exports no images from html/epub at all, and pandoc's pptx carries only the icon.
        let figures = &convert["figures"];
        let links = text.matches("](asset:").count();
        let want = match file.rsplit('.').next() {
            Some("pdf" | "docx" | "odt") => (json!(1), json!(1), 1),
            Some("pptx") => (json!(0), json!(1), 0),
            _ => (json!(0), json!(0), 0),
        };
        assert_eq!(
            (&figures["kept"], &figures["dropped_small"], links),
            (&want.0, &want.1, want.2),
            "{file}: {figures}\n{text}"
        );
        if file.ends_with(".pdf") {
            assert_eq!(convert["page_count"], json!(3), "{file}: {convert}");
            assert_eq!(convert["low_text"], json!([]), "{file}: {convert}");
            let pages = bundle_pages(&text);
            for n in 1..=3 {
                let gone = missing(&pages[n - 1], x.page(n));
                assert!(gone.is_empty(), "{file} page {n}: missing {gone:?}");
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n\n"));
    assert!(
        ocr_state.calls.lock().await.is_empty(),
        "born-digital documents reached the OCR provider"
    );
}

#[tokio::test]
#[ignore = "provider path needs a pcontract fake: set PCONTRACT_FAKE_URL, or PCONTRACT_FAKE_IMAGE=name:tag (estate registry image)"]
async fn corpus_scanned_pdf_with_provider() {
    let _lane = DOCLING_LANE.lock().await;
    let e = env(
        Providers {
            ocr: true,
            ..Providers::default()
        },
        None,
    )
    .await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["p0-2"]);
    let convert = step_output(&e.db.pool, job, StepKind::Convert).await;
    assert_eq!(convert["low_text"], json!([0, 1, 2]), "{convert}");
    // docling's text pass does not export a scanned page as a page-sized picture (measured on
    // v1.37): the one figure it finds is the chart region of page 2 (640x400 drawn, landscape),
    // not a portrait page, so a scan is not OCR'd and captioned twice.
    assert_eq!(convert["figures"]["kept"], json!(1), "{convert}");
    let (key, page): (String, i32) = sqlx::query_as(
        "SELECT object_key, page FROM ingest_assets WHERE job_id = $1 AND kind = 'figure'",
    )
    .bind(job)
    .fetch_one(&e.db.pool)
    .await
    .unwrap();
    assert_eq!(page, 1);
    let png = e
        .ctx
        .storage
        .get_bytes(&key, u64::MAX)
        .await
        .expect("figure object");
    assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n", "a PNG figure");
    let (w, h) = (
        u32::from_be_bytes(png[16..20].try_into().unwrap()),
        u32::from_be_bytes(png[20..24].try_into().unwrap()),
    );
    eprintln!(
        "scanned.pdf figure on page 2: {w}x{h} px, {} bytes",
        png.len()
    );
    assert!(
        w as f64 / h as f64 > 1.2,
        "a landscape chart, not a page: {w}x{h}"
    );
    assert_eq!(convert["page_count"], json!(3), "{convert}");
    let text = delivered(&e, "scanned.pdf").await;
    let pages = bundle_pages(&text);
    assert_eq!(pages.len(), 3, "{text}");
    // The fake's no-text-layer marker, once per page, each under its own anchor.
    assert_eq!(text.matches("has no text layer").count(), 3, "{text}");
    // The fake numbers pages by the 0-based index it was asked for (provider_contracts
    // `fake/ocr.py`): bundle page i+1 must carry exactly the marker of index i.
    for (i, page) in pages.iter().enumerate() {
        assert!(
            page.contains(&format!("[fake-ocr: page {i} has no text layer]")),
            "page {}: {page}",
            i + 1
        );
    }
}

/// scan, text, scan: docling v1.37 returns ONE markdown segment (page 2) for this PDF; the pages
/// are placed by provenance (rulings R30), so each OCR batch lands on its own page.
#[tokio::test]
#[ignore = "provider path needs a pcontract fake: set PCONTRACT_FAKE_URL, or PCONTRACT_FAKE_IMAGE=name:tag (estate registry image)"]
async fn corpus_alternating_pdf_places_ocr_on_the_right_pages() {
    let _lane = DOCLING_LANE.lock().await;
    let x = expected();
    let e = env(
        Providers {
            ocr: true,
            ..Providers::default()
        },
        None,
    )
    .await;
    let job = upload(&e.ctx, "alternating.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let convert = step_output(&e.db.pool, job, StepKind::Convert).await;
    assert_eq!(convert["page_count"], json!(3), "{convert}");
    assert_eq!(convert["low_text"], json!([0, 2]), "{convert}");
    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["p0-0", "p2-2"], "{steps:?}");

    let text = delivered(&e, "alternating.pdf").await;
    let pages = bundle_pages(&text);
    assert_eq!(pages.len(), 3, "{text}");
    assert!(
        pages[0].contains("[fake-ocr: page 0 has no text layer]"),
        "{text}"
    );
    assert!(
        pages[2].contains("[fake-ocr: page 2 has no text layer]"),
        "{text}"
    );
    assert!(!pages[1].contains("fake-ocr"), "{text}");
    let gone = missing(&pages[1], x.page(2));
    assert!(gone.is_empty(), "page 2: missing {gone:?}\n{text}");
}

#[tokio::test]
async fn corpus_scanned_pdf_uses_the_vlm_engine_when_configured() {
    let _lane = DOCLING_LANE.lock().await;
    let (vlm, calls) = docling_vlm_mock(vlm_pages_reply()).await;
    let e = env_with_vlm(Providers::default(), None, Some(&vlm), None).await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["vlm-p0-2"], "{steps:?}");
    let (provider, model) = step_provider_model(&e.db.pool, job, "vlm-p0-2").await;
    assert_eq!(provider.as_deref(), Some("docling-vlm"));
    assert_eq!(model.as_deref(), Some("granite_docling_v2_500m"));
    assert_eq!(*calls.lock().await, 1, "one VLM conversion for the batch");

    let text = delivered(&e, "scanned.pdf").await;
    assert!(text.contains("vlm page one"), "{text}");
}

#[tokio::test]
async fn corpus_scanned_pdf_vlm_failure_does_not_fall_back_to_the_sidecar() {
    let _lane = DOCLING_LANE.lock().await;
    let (vlm, calls) = docling_vlm_mock(vlm_metal_failure_reply()).await;
    // One attempt: the job must fail on the VLM's answer, not be re-run on the in-pod sidecar.
    let e = env_with_vlm(Providers::default(), None, Some(&vlm), Some(1)).await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "failed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(
        ocr_steps(&steps),
        ["vlm-p0-2"],
        "the batch stays on the VLM: {steps:?}"
    );
    let step = steps
        .iter()
        .find(|s| s.1 == "vlm-p0-2")
        .expect("the OCR step");
    assert_eq!(step.2, "failed");
    assert_eq!(*calls.lock().await, 1, "exactly one VLM attempt");

    let err = step_error(&e.db.pool, job, "vlm-p0-2").await;
    assert_eq!(err["class"], "retryable", "{err}");
    assert_eq!(err["code"], "convert_unavailable", "{err}");
    assert!(
        err["message"]
            .as_str()
            .unwrap_or_default()
            .contains("Insufficient Memory"),
        "{err}"
    );
}

#[tokio::test]
async fn corpus_scanned_pdf_without_provider() {
    let _lane = DOCLING_LANE.lock().await;
    let x = expected();
    let e = env(Providers::default(), None).await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    let ocr = ocr_steps(&steps);
    assert!(
        !ocr.is_empty() && ocr.iter().all(|k| k.starts_with("cpu-p")),
        "batched docling-cpu OCR steps: {ocr:?}"
    );
    let text = delivered(&e, "scanned.pdf").await;
    let all = x.all_snippets();
    let found = all.len() - missing(&text, all.iter().copied()).len();
    let rate = found as f64 / all.len() as f64;
    // Measured 2026-10-16 (docling-serve-cpu v1.37.0, easyocr, 150 dpi grey scans): see the
    // RATE line printed below and the task-11 report.
    eprintln!(
        "RATE scanned.pdf docling-cpu snippets {found}/{} = {rate:.2}; missing {:?}",
        all.len(),
        missing(&text, all.iter().copied())
    );
    assert!(
        rate >= x.scanned.min_snippet_rate,
        "docling CPU OCR found {found}/{} snippets\n{text}",
        all.len()
    );
    assert_eq!(bundle_pages(&text).len(), 3, "{text}");
}

#[tokio::test]
#[ignore = "provider path needs a pcontract fake: set PCONTRACT_FAKE_URL, or PCONTRACT_FAKE_IMAGE=name:tag (estate registry image)"]
async fn corpus_mixed_pdf_ocr_only_page_2() {
    let _lane = DOCLING_LANE.lock().await;
    let x = expected();
    let e = env(
        Providers {
            ocr: true,
            ..Providers::default()
        },
        None,
    )
    .await;
    let job = upload(&e.ctx, "mixed.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    // Plan Task 11 Step 5: the low-text threshold puts exactly page 2 in OCR.
    let convert = step_output(&e.db.pool, job, StepKind::Convert).await;
    eprintln!("mixed.pdf convert: {convert}");
    assert_eq!(convert["page_count"], json!(3), "{convert}");
    assert_eq!(convert["low_text"], json!([1]), "{convert}");
    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["p1-1"]);

    let text = delivered(&e, "mixed.pdf").await;
    let pages = bundle_pages(&text);
    assert_eq!(pages.len(), 3, "{text}");
    assert_eq!(text.matches("has no text layer").count(), 1, "{text}");
    assert!(
        pages[1].contains("[fake-ocr: page 1 has no text layer]"),
        "{text}"
    );
    for n in [1, 3] {
        let gone = missing(&pages[n - 1], x.page(n));
        assert!(gone.is_empty(), "page {n}: missing {gone:?}\n{text}");
    }
}

#[tokio::test]
#[ignore = "provider path needs a pcontract fake: set PCONTRACT_FAKE_URL, or PCONTRACT_FAKE_IMAGE=name:tag (estate registry image)"]
async fn corpus_image_ocr_and_caption() {
    let e = env(
        Providers {
            ocr: true,
            vision: true,
            ..Providers::default()
        },
        None,
    )
    .await;
    let job = upload(&e.ctx, "text.png", options("auto", true)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["p0-0"]);
    let captions: Vec<_> = steps
        .iter()
        .filter(|s| s.0 == StepKind::Caption.as_str())
        .collect();
    assert_eq!(captions.len(), 1, "{steps:?}");
    assert_eq!(captions[0].2, "completed", "{steps:?}");

    let text = delivered(&e, "text.png").await;
    assert_eq!(bundle_pages(&text).len(), 1, "{text}");
    assert!(text.contains("[fake-ocr: image sha256:"), "{text}");
    // The caption (the fake's chat answer describing the image) links the original.
    let original: Uuid =
        sqlx::query_scalar("SELECT id FROM ingest_assets WHERE job_id = $1 AND kind = 'original'")
            .bind(job)
            .fetch_one(&e.db.pool)
            .await
            .unwrap();
    let link_end = format!("](asset:{original})");
    let line = text
        .lines()
        .find(|l| l.contains(&link_end))
        .unwrap_or_else(|| panic!("no caption link to {original}\n{text}"));
    assert!(line.starts_with("![fake"), "{line}");
    assert!(line.contains("image sha256:"), "{line}");
}

#[tokio::test]
#[ignore = "provider path needs a pcontract fake: set PCONTRACT_FAKE_URL, or PCONTRACT_FAKE_IMAGE=name:tag (estate registry image)"]
async fn corpus_audio_transcribed() {
    let e = env(
        Providers {
            transcribe: true,
            ..Providers::default()
        },
        None,
    )
    .await;
    let job = upload(&e.ctx, "speech.wav", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let steps = steps_of(&e.db.pool, job).await;
    let segments: Vec<_> = steps
        .iter()
        .filter(|s| s.0 == StepKind::TranscribeSegment.as_str())
        .map(|s| (s.1.as_str(), s.2.as_str()))
        .collect();
    assert_eq!(segments, [("s0000", "completed")], "{steps:?}");
    let text = delivered(&e, "speech.wav").await;
    assert!(text.contains("## 00:00–"), "{text}");
    assert!(text.contains("fake transcript "), "{text}");
    assert!(!text.contains("<!-- page:"), "{text}");
    // Every transcript line sits under a section header.
    let first_header = text.find("## 00:00–").unwrap();
    assert!(
        text.find("fake transcript").unwrap() > first_header,
        "{text}"
    );
}

// ---------------------------------------------------------------------------------------------
// retry and crash

/// Counts runs per `(kind, key)` and hands each to `inner`.
type Runs = Arc<std::sync::Mutex<HashMap<(String, String), usize>>>;

fn counting(runs: Runs, inner: StepRunner) -> StepRunner {
    Arc::new(move |ctx: Arc<Ctx>, step: ClaimedStep| {
        *runs
            .lock()
            .unwrap()
            .entry((step.kind.as_str().to_string(), step.key.clone()))
            .or_default() += 1;
        inner(ctx, step)
    })
}

fn runs_of(runs: &Runs, kind: StepKind) -> HashMap<String, usize> {
    runs.lock()
        .unwrap()
        .iter()
        .filter(|((k, _), _)| k == kind.as_str())
        .map(|((_, key), n)| (key.clone(), *n))
        .collect()
}

#[tokio::test]
async fn retry_does_not_rerun_completed_steps() {
    let _lane = DOCLING_LANE.lock().await;
    let (ocr, state) = mock_ocr().await;
    state.fail_page_2.store(true, Ordering::SeqCst);
    let e = env(Providers::default(), Some(&ocr)).await;
    // Pages 1 and 3 are scans: two OCR batches, p0-0 and p2-2.
    let job = upload(&e.ctx, "alternating.pdf", options("auto", false)).await;
    let runs: Runs = Arc::default();
    let statuses = run_jobs(&e.ctx, &[job], counting(runs.clone(), default_runner())).await;
    assert_eq!(statuses[0].0, "failed", "{:?}", statuses[0].1);
    let steps = steps_of(&e.db.pool, job).await;
    assert_eq!(ocr_steps(&steps), ["p0-0", "p2-2"], "{steps:?}");
    let failed = steps.iter().find(|s| s.1 == "p2-2").unwrap();
    assert_eq!(failed.2, "failed", "{steps:?}");

    // The provider is fixed; the job is retried.
    state.fail_page_2.store(false, Ordering::SeqCst);
    jobs::retry(&e.db.pool, tenant(), job).await.expect("retry");
    let statuses = run_jobs(&e.ctx, &[job], counting(runs.clone(), default_runner())).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    let calls = state.calls.lock().await.clone();
    assert_eq!(calls.get("[0]"), Some(&1), "batch 1 called once: {calls:?}");
    assert_eq!(calls.get("[2]"), Some(&2), "{calls:?}");
    for kind in [
        StepKind::Acquire,
        StepKind::Scan,
        StepKind::Detect,
        StepKind::Convert,
    ] {
        assert_eq!(
            runs_of(&runs, kind).values().sum::<usize>(),
            1,
            "{} re-ran",
            kind.as_str()
        );
    }
    let ocr_runs = runs_of(&runs, StepKind::OcrPages);
    assert_eq!(ocr_runs.get("p0-0"), Some(&1), "{ocr_runs:?}");
    assert_eq!(ocr_runs.get("p2-2"), Some(&2), "{ocr_runs:?}");
    let text = delivered(&e, "alternating.pdf").await;
    let pages = bundle_pages(&text);
    assert!(pages[0].contains("mock ocr page 0"), "{text}");
    assert!(pages[2].contains("mock ocr page 2"), "{text}");
}

#[tokio::test]
async fn crash_mid_step_resumes() {
    let _lane = DOCLING_LANE.lock().await;
    let (ocr, state) = mock_ocr().await;
    let e = env(Providers::default(), Some(&ocr)).await;
    let job = upload(&e.ctx, "mixed.pdf", options("auto", false)).await;

    // First pool: the OcrPages step hangs mid-run, as in a worker that died there.
    let runs: Runs = Arc::default();
    let entered = Arc::new(tokio::sync::Notify::new());
    let hang: StepRunner = {
        let entered = entered.clone();
        Arc::new(move |ctx: Arc<Ctx>, step: ClaimedStep| {
            let entered = entered.clone();
            Box::pin(async move {
                if step.kind == StepKind::OcrPages {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                strata_ingest::pipeline::run_step(&ctx, &step).await
            })
        })
    };
    let shutdown = CancellationToken::new();
    // No heartbeat within the test: a dead worker does not extend its lease.
    let dead = WorkerOpts {
        heartbeat: Duration::from_secs(3600),
        ..opts()
    };
    let h = start_pool(&e.ctx, &shutdown, dead, counting(runs.clone(), hang));
    tokio::time::timeout(JOB_DEADLINE, entered.notified())
        .await
        .expect("OcrPages started");
    h.abort();
    let _ = h.await;

    // The lease runs out; a new pool reclaims the step and finishes the job.
    let expired = sqlx::query(
        "UPDATE ingest_steps SET lease_until = now() - interval '1 second'
         WHERE job_id = $1 AND kind = 'ocr_pages' AND status = 'running'",
    )
    .bind(job)
    .execute(&e.db.pool)
    .await
    .unwrap()
    .rows_affected();
    assert_eq!(expired, 1);
    let statuses = run_jobs(&e.ctx, &[job], counting(runs.clone(), default_runner())).await;
    assert_eq!(statuses[0].0, "completed", "{:?}", statuses[0].1);

    for kind in [
        StepKind::Acquire,
        StepKind::Scan,
        StepKind::Detect,
        StepKind::Convert,
    ] {
        assert_eq!(
            runs_of(&runs, kind).values().sum::<usize>(),
            1,
            "{} re-ran",
            kind.as_str()
        );
    }
    assert_eq!(
        runs_of(&runs, StepKind::OcrPages).get("p1-1"),
        Some(&2),
        "{runs:?}"
    );
    let steps = steps_of(&e.db.pool, job).await;
    for s in &steps {
        let want = if s.0 == StepKind::OcrPages.as_str() {
            2
        } else {
            1
        };
        assert_eq!((s.0.as_str(), s.3), (s.0.as_str(), want), "{steps:?}");
    }
    // The hung first run never reached the provider; the resumed one did, once.
    assert_eq!(
        state.calls.lock().await.get("[1]"),
        Some(&1),
        "{:?}",
        state.calls.lock().await
    );
    let text = delivered(&e, "mixed.pdf").await;
    assert!(bundle_pages(&text)[1].contains("mock ocr page 1"), "{text}");
}

// ---------------------------------------------------------------------------------------------
// OCR engine router

/// The router runs exactly the engines it recorded, and every page is written: the recorded
/// decision and the fake that was called must agree, page by page.
#[tokio::test]
async fn router_runs_the_engine_it_recorded_for_each_page() {
    let _lane = DOCLING_LANE.lock().await;
    let (vlm, vlm_calls) = docling_vlm_range_mock().await;
    let (text, text_state) = mock_ocr().await;
    let e = env_with_router(Providers::default(), &vlm, &text, None, TieBreak::Off).await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{statuses:?}");

    let steps = steps_of(&e.db.pool, job).await;
    let keys = ocr_steps(&steps);
    assert_eq!(keys.len(), 1, "{steps:?}");
    assert!(keys[0].starts_with("rt-"), "{keys:?}");

    let out = step_output(&e.db.pool, job, StepKind::OcrPages).await;
    assert_eq!(out["engine"], "router");
    let routing = &out["routing"];
    assert_eq!(routing["rule_id"], "ocr-router-v2");
    let pages = routing["pages"].as_object().expect("per-page decisions");
    assert_eq!(pages.len(), 3, "{routing}");
    assert_eq!(out["written"], 3);

    let text_calls: Vec<Vec<u32>> = text_state
        .calls
        .lock()
        .await
        .keys()
        .map(|k| serde_json::from_str(k).expect("a pages key is a JSON array"))
        .collect();
    let vlm_ranges = vlm_calls.lock().await.clone();
    for (page, d) in pages {
        let page: u32 = page.parse().expect("page key");
        match d["engine"].as_str().expect("engine") {
            "docling-vlm" => assert!(
                vlm_ranges.iter().any(|(a, b)| page + 1 >= *a && page < *b),
                "page {page} claims the VLM but no VLM call covered it: {vlm_ranges:?}"
            ),
            "text" => assert!(
                text_calls.iter().any(|c| c.contains(&page)),
                "page {page} claims the text engine but no text call covered it: {text_calls:?}"
            ),
            other => panic!("unknown engine {other:?}"),
        }
    }
    let text = delivered(&e, "scanned.pdf").await;
    assert!(
        text.contains("vlm page") || text.contains("mock ocr page"),
        "{text}"
    );
}

/// A routed engine that is unreachable never fails the job: the other engine runs and the
/// recorded decisions name it. Here the VLM host is unreachable, so every page falls to the text
/// engine — the router's only remaining job in the measured table.
#[tokio::test]
async fn router_falls_back_to_the_other_engine_when_one_is_unreachable() {
    let _lane = DOCLING_LANE.lock().await;
    let (text, text_state) = mock_ocr().await;
    // Nothing listens on `UNUSED_URL`: the VLM call is a transport failure (Retryable).
    let e = env_with_router(Providers::default(), UNUSED_URL, &text, None, TieBreak::Off).await;
    let job = upload(&e.ctx, "scanned.pdf", options("auto", false)).await;
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    assert_eq!(statuses[0].0, "completed", "{statuses:?}");

    let out = step_output(&e.db.pool, job, StepKind::OcrPages).await;
    assert_eq!(out["written"], 3);
    for d in out["routing"]["pages"].as_object().expect("pages").values() {
        assert_eq!(
            d["engine"], "text",
            "the record must name the engine that ran"
        );
        assert!(
            d["reason"]
                .as_str()
                .is_some_and(|r| r.starts_with("engine_unavailable:")),
            "{d}"
        );
    }
    assert!(
        text_state.calls.lock().await.values().any(|&n| n >= 1),
        "the text engine must have run every page"
    );
}

// ---------------------------------------------------------------------------------------------
// D: the per-page engine measurement (not in CI; needs the two real engines)

/// A path's bytes uploaded as `name`, with the same job shape [`upload`] creates.
async fn upload_file(ctx: &Ctx, path: &std::path::Path, name: &str, options: Value) -> Uuid {
    let body = std::fs::read(path).expect("bench document");
    let id = Uuid::now_v7();
    let len = body.len();
    ctx.storage
        .upload_bytes(
            &original_key(tenant(), id),
            Bytes::from(body),
            "application/pdf",
        )
        .await
        .expect("put original");
    jobs::create_with_id(
        &ctx.pool,
        id,
        NewJob {
            tenant: tenant(),
            store_id: Uuid::now_v7(),
            source: json!({"kind": "upload", "filename": name, "mime": "application/pdf",
                           "bytes": len, "scan": "clean"}),
            options,
        },
    )
    .await
    .expect("create job")
}

/// One engine's result for one document.
struct EngineRun {
    pages: Vec<String>,
    ms: u128,
    /// The 0-based pages the OcrPages step actually OCR'd (the only pages this engine produced).
    ocr_pages: Vec<u32>,
}

async fn run_one(e: &Env, path: &std::path::Path, name: &str) -> EngineRun {
    let job = upload_file(&e.ctx, path, name, options("auto", false)).await;
    let t0 = std::time::Instant::now();
    let statuses = run_jobs(&e.ctx, &[job], default_runner()).await;
    let ms = t0.elapsed().as_millis();
    assert_eq!(statuses[0].0, "completed", "{name}: {statuses:?}");
    let mut ocr_pages: Vec<u32> = steps_of(&e.db.pool, job)
        .await
        .into_iter()
        .filter(|s| s.0 == StepKind::OcrPages.as_str())
        .flat_map(|s| {
            s.4.as_ref()
                .and_then(|o| o["pages"].as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_u64)
                        .map(|p| p as u32)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        })
        .collect();
    ocr_pages.sort_unstable();
    EngineRun {
        pages: bundle_pages(&delivered(e, name).await),
        ms,
        ocr_pages,
    }
}

/// How many of `wanted` appear (case/whitespace normalised) in `text`.
fn found_in(text: &str, wanted: &[String]) -> usize {
    let t = norm(text);
    wanted.iter().filter(|w| t.contains(&norm(w))).count()
}

/// How many wanted headings this markdown actually carries as markdown headings (`#`/`##`…), not
/// merely as words in a paragraph. This is the structural signal a glyph-only engine loses.
fn markdown_headings(md: &str) -> Vec<String> {
    md.lines()
        .filter_map(|l| {
            let t = l.trim_start();
            let rest = t.strip_prefix('#')?;
            let rest = rest.trim_start_matches('#').trim();
            (!rest.is_empty()).then(|| norm(rest))
        })
        .collect()
}

fn headings_found(md: &str, wanted: &[String]) -> usize {
    let hs = markdown_headings(md);
    wanted
        .iter()
        .filter(|w| {
            let w = norm(w);
            hs.iter().any(|h| h.contains(&w))
        })
        .count()
}

/// How many expected table rows sit on one markdown table row.
fn table_rows_found(md: &str, rows: &[Vec<String>]) -> usize {
    rows.iter()
        .filter(|row| {
            md.lines().any(|line| {
                let line = line.trim();
                if !line.starts_with('|') || line.matches('|').count() < 4 {
                    return false;
                }
                let cells: Vec<String> = line.trim_matches('|').split('|').map(norm).collect();
                row.iter().all(|w| {
                    let w = norm(w);
                    cells.iter().any(|c| *c == w || c.contains(&w))
                })
            })
        })
        .count()
}

/// The D measurement: both engines over the fixtures (+ `OCR_BENCH_SAMPLE_DIR` PDFs), scored per
/// page on snippet recall, markdown heading structure and table rows. Not part of CI. Run it with
/// the deployed engines:
///
/// ```text
/// OCR_BENCH_VLM_URL=… OCR_BENCH_TEXT_URL=… OCR_BENCH_TEXT_KEY=… \
///   cargo test --test e2e -- --ignored --nocapture ocr_engine_benchmark
/// ```
///
/// It asserts nothing about quality — the numbers are the artefact for
/// `docs/ocr-engine-routing.md`.
#[tokio::test]
#[ignore]
async fn ocr_engine_benchmark() {
    let _lane = DOCLING_LANE.lock().await;
    let vlm_url = std::env::var("OCR_BENCH_VLM_URL").expect("OCR_BENCH_VLM_URL");
    let text_url = std::env::var("OCR_BENCH_TEXT_URL").expect("OCR_BENCH_TEXT_URL");
    let text_key = std::env::var("OCR_BENCH_TEXT_KEY").expect("OCR_BENCH_TEXT_KEY");
    let text_model = std::env::var("OCR_BENCH_TEXT_MODEL")
        .unwrap_or_else(|_| "mlx-community/PaddleOCR-VL-1.5-bf16".to_string());

    let text_cfg = ProviderCfg {
        base_url: text_url,
        dialect: "mistral".into(),
        model: text_model,
        api_key: Secret::new(text_key),
        regions: vec![Region::Eu],
        zdr: true,
        timeout_ms: 300_000,
        concurrency: 1,
        rpm: None,
        price_micros_per_unit: None,
    };
    let vlm_env = env_with_vlm(Providers::default(), None, Some(&vlm_url), None).await;
    // The text engine is a real operator default here: its calls need the deployed key.
    let text_env = {
        let base = env(Providers::default(), Some(&text_cfg.base_url)).await;
        let mut cfg = (*base.ctx.cfg).clone();
        cfg.providers.ocr = Some(text_cfg.clone());
        let ctx = Arc::new(Ctx::with_pool(base.db.pool.clone(), cfg).unwrap());
        Env {
            db: base.db,
            _storage: base._storage,
            ctx,
            received: base.received,
        }
    };

    let mut docs: Vec<std::path::PathBuf> = ["scanned.pdf", "mixed.pdf", "alternating.pdf"]
        .iter()
        .map(|f| std::path::PathBuf::from(format!("{CORPUS}/{f}")))
        .collect();
    if let Ok(dir) = std::env::var("OCR_BENCH_SAMPLE_DIR") {
        let mut extra: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
            .expect("OCR_BENCH_SAMPLE_DIR")
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "pdf"))
            .collect();
        extra.sort();
        docs.append(&mut extra);
    }

    let x = expected();
    // Only the fixtures have ground truth. A sample document is measured for latency and OCR'd
    // volume, never scored against `scanned.pdf`'s snippets.
    let fixtures = ["scanned.pdf", "mixed.pdf", "alternating.pdf"];
    // engine → (snippets found, snippets asked, headings found, headings asked, rows found)
    let mut agg: HashMap<&str, (usize, usize, usize, usize, usize)> = HashMap::new();
    let (mut vlm_ms, mut txt_ms, mut vlm_pages, mut txt_pages) = (0u128, 0u128, 0usize, 0usize);
    eprintln!("| doc | page | engine | snippets | headings | table rows | chars |");
    eprintln!("|---|---|---|---|---|---|---|");
    for path in &docs {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let vlm = run_one(&vlm_env, path, &name).await;
        let txt = run_one(&text_env, path, &name).await;
        vlm_ms += vlm.ms;
        txt_ms += txt.ms;
        vlm_pages += vlm.ocr_pages.len();
        txt_pages += txt.ocr_pages.len();
        assert_eq!(
            vlm.ocr_pages, txt.ocr_pages,
            "{name}: the two runs must OCR the same pages to be comparable"
        );
        let scored = fixtures.contains(&name.as_str());
        for &page in &vlm.ocr_pages {
            let known = scored && (page as usize) < 3;
            let want: &[String] = if known {
                x.page(page as usize + 1)
            } else {
                &[]
            };
            let heads: &[String] = if known {
                x.headings(page as usize + 1)
            } else {
                &[]
            };
            let rows: &[Vec<String>] = if scored && page == 1 {
                &x.table.rows
            } else {
                &[]
            };
            let empty = String::new();
            for (engine, md) in [
                (
                    "docling-vlm",
                    vlm.pages.get(page as usize).unwrap_or(&empty),
                ),
                ("text", txt.pages.get(page as usize).unwrap_or(&empty)),
            ] {
                let s = found_in(md, want);
                let h = headings_found(md, heads);
                let r = table_rows_found(md, rows);
                let a = agg.entry(engine).or_default();
                a.0 += s;
                a.1 += want.len();
                a.2 += h;
                a.3 += heads.len();
                a.4 += r;
                let chars = md.chars().filter(|c| !c.is_whitespace()).count();
                eprintln!(
                    "| {name} | {} | {engine} | {s}/{} | {h}/{} | {r}/{} | {chars} |",
                    page + 1,
                    want.len(),
                    heads.len(),
                    rows.len()
                );
            }
        }
    }
    let rate = |found: usize, asked: usize| found as f64 / asked.max(1) as f64;
    eprintln!();
    eprintln!("| engine | snippet recall | heading recall | table rows | latency |");
    eprintln!("|---|---|---|---|---|");
    for (engine, ms, pages) in [
        ("docling-vlm", vlm_ms, vlm_pages),
        ("text", txt_ms, txt_pages),
    ] {
        let (s, st, h, ht, r) = agg[engine];
        eprintln!(
            "| {engine} | {s}/{st} = {:.3} | {h}/{ht} = {:.3} | {r} | {} ms/page |",
            rate(s, st),
            rate(h, ht),
            ms / pages.max(1) as u128
        );
    }
}
