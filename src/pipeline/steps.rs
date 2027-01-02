//! Pipeline steps. [`run_step`] runs one claimed step and returns what to record on it plus the
//! follow-up steps; the worker hands both to `steps::complete_and_enqueue` (or the error to
//! `steps::fail`). Acquire → Scan → Detect → Convert (documents, images, audio/video) →
//! OcrPages / Caption / TranscribeSegment → Bundle → Deliver.
//!
//! Originals and binary artefacts (figures, audio segments) live in storage_service, which
//! virus-scans every upload; textual artefacts (convert, ocr, transcript, bundle) live in
//! `ingest_artifacts` (rulings R25, R26).
//!
//! Step writes made while a step runs (asset rows, artefacts, job meta, rejecting the job) are
//! fenced on the claim; a `LeaseLost` among them becomes a `lease_lost` [`StepError`], whose `fail` is then
//! refused as `LeaseLost` too and dropped by the worker (rulings R12).

use std::time::{Duration, Instant};

use bytes::BytesMut;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::audio;
use super::bundle::{
    BundleInput, MAX_SOURCE_CHARS, Segment, build_bundle, figure_refs, has_content,
};
use super::detect::{self, Detected};
use super::figures::{self, extract_figures, figure_id, placeholder};
use super::page_images::inline_page_images;
use super::site_auth;
use super::triage::{
    OCR_PAGES_PER_STEP, OcrMode, batch_key, low_text_pages, ocr_batches, split_pages,
};
use super::{
    BUNDLE_ARTIFACT, CONVERT_ARTIFACT, CONVERT_FEATURES_ARTIFACT, Ctx, audio_key, figure_key,
    ocr_artifact, original_key, transcript_artifact,
};
use crate::db::artifacts;
use crate::db::assets::{self, AssetKind, NewAsset};
use crate::db::jobs::{self, Job};
use crate::db::source_items::{self, Delivery, Item, Newer, Pending, Run, Scope};
use crate::db::steps::{self, ClaimedStep, StepKind, StepOutput};
use crate::error::{IngestError, StepError};
use crate::infra::docling::{DoclingOpts, PAGE_BREAK, PageStat};
use crate::infra::storage::{ScanVerdict, StorageError};
use crate::infra::strata::Origin;
use crate::infra::webscraper::{PAGE_GONE, SITE_UNAVAILABLE, ScrapeOpts};
use crate::limits::{Limits, MAX_BUNDLE_BYTES};
use crate::metering::Meter;
use crate::providers::ocr::OcrInput;
use crate::providers::registry::Resolved;
use crate::providers::vision;
use crate::providers::{Capability, ErrorClass, Usage};

/// A step's result: what to record on it, and the follow-up steps to enqueue.
pub type StepResult = Result<(StepOutput, Vec<(StepKind, String, Value)>), StepError>;

/// Bytes Detect reads before deciding; only a zip container needs the whole body.
const DETECT_HEAD: usize = 64 * 1024;

/// `ingest_jobs.source`.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Source {
    Upload {
        #[serde(default)]
        filename: Option<String>,
        #[serde(default)]
        mime: Option<String>,
        #[serde(default)]
        bytes: Option<u64>,
        /// The storage_service verdict the API got when it stored the original: `clean` or
        /// `unverified` (an infected upload never becomes a queued job).
        #[serde(default)]
        scan: Option<String>,
    },
    Url {
        url: String,
        /// A crawl child whose page the parent's Discover step already scraped and stored at
        /// the original key (`pipeline::discover`): Acquire records it instead of scraping.
        #[serde(default)]
        prefetched: Option<Box<Prefetched>>,
        /// A sitemap child: the page's `<lastmod>`.
        #[serde(default)]
        lastmod: Option<String>,
        /// The credential kind of a site behind a login (`pipeline::site_auth`).
        #[serde(default)]
        auth: Option<String>,
        /// The text every signed-in page contains.
        #[serde(default)]
        marker: Option<String>,
        /// The crawl / sitemap job that found the page.
        #[serde(default)]
        parent_job_id: Option<uuid::Uuid>,
        /// The page was known, but not found: it is asked for only to learn whether it is gone
        /// (`discover::ask_directly`), and never delivered.
        #[serde(default)]
        asked: bool,
        /// Its origin announced the page (`pipeline::events`).
        #[serde(default)]
        event: bool,
    },
    /// A crawl / sitemap parent: its steps are Discover and Retract (`pipeline::discover`).
    Crawl {
        url: String,
    },
    Sitemap {
        url: String,
    },
    /// A structured source: the API fetched and split it into records and created one Deliver
    /// step per record (`api::sources`); it never has an Acquire step.
    Api {
        url: String,
    },
    Datatable {
        url: String,
    },
}

/// A crawl child's `source.prefetched`: what the parent's Discover step stored for it.
#[derive(Debug, Deserialize)]
struct Prefetched {
    bytes: u64,
    /// storage_service's verdict: `clean`, `unverified` or `infected` (nothing stored).
    scan: String,
    #[serde(default)]
    signature: Option<String>,
    final_url: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    images: Option<Value>,
    /// `source_items::fingerprint` of the page.
    #[serde(default)]
    fingerprint: Option<String>,
    /// When the crawl asked for the page. Unknown for one stored by an earlier version.
    #[serde(default = "Utc::now")]
    fetched_at: DateTime<Utc>,
}

/// What a crawl child's Acquire found of its prefetched original.
enum Reuse {
    /// Recorded; the Acquire output.
    Stored(Value),
    /// The page was refused as infected (signature).
    Infected(String),
    /// Not (fully) there: scrape the page.
    Missing,
}

/// Runs one claimed step.
pub async fn run_step(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    match step.kind {
        StepKind::Discover => super::discover::discover(ctx, step).await,
        StepKind::Acquire => acquire(ctx, step).await,
        StepKind::Scan => scan(ctx, step).await,
        StepKind::Detect => detect(ctx, step).await,
        StepKind::Convert => convert(ctx, step).await,
        StepKind::OcrPages => ocr_pages(ctx, step).await,
        StepKind::Caption => caption(ctx, step).await,
        StepKind::TranscribeSegment => transcribe_segment(ctx, step).await,
        StepKind::Bundle => bundle(ctx, step).await,
        StepKind::Deliver => deliver(ctx, step).await,
        StepKind::Retract => super::retract::retract(ctx, step).await,
        StepKind::RemoveApproved => super::retract::remove_approved(ctx, step).await,
    }
}

// ---------------------------------------------------------------------------------------------
// Acquire

/// Upload: the API already stored the file at the original key (storage_service scanned it);
/// check it is all there, record it and carry the upload's scan verdict into `meta.scan`. URL:
/// scrape the page (with its images, `download_images`), inline the usable images as data URIs
/// (`page_images`: Convert turns them into figures) and store that markdown as the original; the
/// upload's scan decides: infected → the job is `rejected` (`infected`, nothing stored) and
/// nothing follows.
///
/// A page of a source (`meta.source_id`) is compared with what was last delivered
/// (`source_items`): when it is unchanged, by its sitemap `<lastmod>` or by its content, its
/// bundle goes to Deliver again and no page is converted, captioned or embedded
/// ([`redeliver`]). The job of a crawl / sitemap page that is gone (404, 410) completes
/// without a document; the parent's Retract step removes the page.
async fn acquire(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let job = load_job(ctx, step).await?;
    let key = original_key(step.tenant, step.job_id);
    let max = ctx.cfg.limits.max_upload_bytes;
    let output = match source(&job)? {
        Source::Upload {
            mime,
            bytes: declared,
            scan,
            ..
        } => {
            let size = ctx.storage.size(&key).await.map_err(|e| match e {
                StorageError::NotFound => err(
                    ErrorClass::InvalidRequest,
                    "upload_missing",
                    format!("the uploaded original {key} does not exist"),
                ),
                e => e.step_error(&key),
            })?;
            if let Some(declared) = declared
                && declared != size
            {
                return Err(err(
                    ErrorClass::InvalidRequest,
                    "upload_incomplete",
                    format!("the original holds {size} bytes; the upload declared {declared}"),
                ));
            }
            if size > max {
                return Err(too_large(size, max));
            }
            let mime = mime
                .filter(|m| !m.trim().is_empty())
                .unwrap_or_else(|| "application/octet-stream".to_string());
            record_original(ctx, step, &key, size, &mime).await?;
            // Only an explicit `clean` is clean; anything else is unverified (rulings R25).
            let scan = match scan.as_deref() {
                Some("clean") => ScanVerdict::Clean,
                _ => ScanVerdict::Unverified,
            };
            steps::merge_job_meta(&ctx.pool, step, &json!({ "scan": scan.as_str() }))
                .await
                .map_err(internal)?;
            json!({ "key": key, "bytes": size, "mime": mime, "scan": scan.as_str() })
        }
        Source::Url {
            url,
            prefetched,
            lastmod,
            auth,
            marker,
            parent_job_id,
            asked,
            event,
        } => {
            let scope = Scope::of(&job);
            let pending = |final_url: &str, fingerprint: String, fetched_at| {
                Some(Pending {
                    item_key: source_items::item_key(final_url)?,
                    url: url.clone(),
                    fingerprint,
                    lastmod: lastmod.clone(),
                    job_id: job.id,
                    fetched_at,
                    signed_in: Some(auth.is_some()),
                    by_event: event,
                })
            };
            if let (Some(scope), Some(lastmod), None) = (scope, &lastmod, &prefetched)
                && let Some(item) = source_items::by_url(&ctx.pool, scope, &url)
                    .await
                    .map_err(internal)?
                && item.is_current(lastmod, Utc::now())
            {
                let same = Pending {
                    item_key: item.item_key.clone(),
                    url: url.clone(),
                    fingerprint: item.fingerprint.clone(),
                    lastmod: Some(lastmod.clone()),
                    job_id: job.id,
                    fetched_at: item.fetched_at,
                    signed_in: item.signed_in,
                    by_event: event,
                };
                if let Some(out) = redeliver(ctx, step, &job, &item, same, "lastmod").await? {
                    return Ok(out);
                }
            }
            let reuse = match &prefetched {
                Some(p) => reuse_prefetched(ctx, step, &key, p).await?,
                None => Reuse::Missing,
            };
            match reuse {
                Reuse::Stored(output) => {
                    let page = prefetched
                        .as_ref()
                        .and_then(|p| pending(&p.final_url, p.fingerprint.clone()?, p.fetched_at));
                    if let Some(out) = compare(ctx, step, &job, page, event).await? {
                        return Ok(out);
                    }
                    return Ok((
                        done(output),
                        vec![(StepKind::Scan, String::new(), json!({}))],
                    ));
                }
                Reuse::Infected(signature) => return reject_infected(ctx, step, signature).await,
                Reuse::Missing => {}
            }
            let header =
                site_auth::header_for(ctx, job.tenant, job.id, auth.as_deref(), &url).await?;
            let opts = ScrapeOpts {
                download_images: !asked,
                link_query: None,
                header,
            };
            let asked_at = Utc::now();
            let page = match (ctx.webscraper.scrape_with(&url, &opts).await, parent_job_id) {
                // The parent's Retract step reads this output and removes the page.
                (Err(e), Some(_)) if e.code == PAGE_GONE => {
                    return Ok((
                        done(json!({ "gone": true, "url": url, "at": asked_at })),
                        vec![],
                    ));
                }
                // Whatever else the site answers, the page is not known to be gone.
                (Err(e), _)
                    if asked
                        && (e.class != ErrorClass::Retryable || e.code == SITE_UNAVAILABLE) =>
                {
                    return Ok((done(json!({ "gone": false, "url": url })), vec![]));
                }
                (Ok(_), _) if asked => {
                    return Ok((done(json!({ "gone": false, "url": url })), vec![]));
                }
                (page, _) => page?,
            };
            site_auth::check_page(auth.as_deref(), marker.as_deref(), &url, &page)?;
            let images = inline_page_images(
                &page.markdown,
                &page.final_url,
                &page.images,
                ctx.cfg.limits.figure_min_bytes,
                max,
            );
            let images_report = images.report();
            let markdown = images.markdown;
            let size = markdown.len() as u64;
            if size > max {
                return Err(too_large(size, max));
            }
            let print = source_items::fingerprint(page.title.as_deref(), &markdown);
            let read = pending(&page.final_url, print, asked_at);
            if let Some(out) = compare(ctx, step, &job, read, event).await? {
                return Ok(out);
            }
            let mime = Detected::Markdown.mime();
            let scan = match ctx.storage.upload_bytes(&key, markdown, mime).await {
                Ok(up) => up.verdict(),
                Err(StorageError::Infected(signature)) => {
                    return reject_infected(ctx, step, signature).await;
                }
                Err(e) => return Err(e.step_error(&key)),
            };
            record_original(ctx, step, &key, size, mime).await?;
            let mut meta = Map::new();
            if let Some(title) = &page.title {
                meta.insert("title".into(), json!(title));
            }
            meta.insert("final_url".into(), json!(page.final_url));
            meta.insert("mime".into(), json!(mime));
            meta.insert("scan".into(), json!(scan.as_str()));
            steps::merge_job_meta(&ctx.pool, step, &Value::Object(meta))
                .await
                .map_err(internal)?;
            json!({
                "key": key, "bytes": size, "mime": mime, "scan": scan.as_str(),
                "final_url": page.final_url, "title": page.title, "images": images_report,
            })
        }
        Source::Api { .. } | Source::Datatable { .. } => {
            return Err(err(
                ErrorClass::InvalidRequest,
                "invalid_source",
                "a structured source is fetched by the API; it has no Acquire step",
            ));
        }
        Source::Crawl { .. } | Source::Sitemap { .. } => {
            return Err(err(
                ErrorClass::InvalidRequest,
                "invalid_source",
                "a crawl / sitemap parent has no Acquire step",
            ));
        }
    };
    Ok((
        done(output),
        vec![(StepKind::Scan, String::new(), json!({}))],
    ))
}

/// Notes `page` as the page this job delivers (`meta.item`). When it is the page last delivered,
/// with the same options, returns Acquire's result for it ([`redeliver`]). `None`: the page goes
/// through the pipeline. A job without a source, or a page without a key, is never compared.
/// `event`: the page keeps the address and `<lastmod>` a walk found it with, by which the next one
/// knows it.
async fn compare(
    ctx: &Ctx,
    step: &ClaimedStep,
    job: &Job,
    page: Option<Pending>,
    event: bool,
) -> Result<Option<(StepOutput, Vec<(StepKind, String, Value)>)>, StepError> {
    let (Some(scope), Some(mut page)) = (Scope::of(job), page) else {
        return Ok(None);
    };
    let item = source_items::by_key(&ctx.pool, scope, &page.item_key)
        .await
        .map_err(internal)?;
    if let Some(item) = item.as_ref().filter(|_| event) {
        page.url.clone_from(&item.url);
        page.lastmod.clone_from(&item.lastmod);
    }
    if let Some(item) = item
        && item.fingerprint == page.fingerprint
        && let Some(out) = redeliver(ctx, step, job, &item, page.clone(), "content").await?
    {
        return Ok(Some(out));
    }
    steps::merge_job_meta(&ctx.pool, step, &json!({ "item": page }))
        .await
        .map_err(internal)?;
    Ok(None)
}

/// An unchanged page: the bundle of the job that built it goes to Deliver again. strata finds the
/// text unchanged and embeds nothing, takes this run and its document fields, and creates the
/// document again should it have been deleted. `None` when the options differ or that job, which
/// also holds the bundle's figures, is gone.
async fn redeliver(
    ctx: &Ctx,
    step: &ClaimedStep,
    job: &Job,
    item: &Item,
    page: Pending,
    unchanged_by: &str,
) -> Result<Option<(StepOutput, Vec<(StepKind, String, Value)>)>, StepError> {
    let Some(built_by) = item.job_id.filter(|_| item.options == job.options) else {
        return Ok(None);
    };
    let Some(bundle) = artifacts::get(&ctx.pool, built_by, BUNDLE_ARTIFACT)
        .await
        .map_err(internal)?
    else {
        return Ok(None);
    };
    let page = Pending {
        job_id: built_by,
        ..page
    };
    artifacts::put(&ctx.pool, step, BUNDLE_ARTIFACT, &bundle)
        .await
        .map_err(internal)?;
    let meta = json!({
        "title": item.title, "final_url": page.item_key, "mime": Detected::Markdown.mime(),
        "scan": ScanVerdict::Clean.as_str(), "item": page,
    });
    steps::merge_job_meta(&ctx.pool, step, &meta)
        .await
        .map_err(internal)?;
    Ok(Some((
        done(json!({
            "unchanged": unchanged_by, "built_by": built_by, "final_url": page.item_key,
        })),
        vec![(
            StepKind::Deliver,
            String::new(),
            json!({ "bundle_key": BUNDLE_ARTIFACT, "title": item.title }),
        )],
    )))
}

/// A crawl child's prefetched original (module `discover`): infected → the job is rejected like
/// a URL job's; stored with the size Discover recorded → recorded as the original with the
/// page's title, final URL and scan verdict (no scrape); missing or of another size → `Missing`
/// (Acquire scrapes the page itself).
async fn reuse_prefetched(
    ctx: &Ctx,
    step: &ClaimedStep,
    key: &str,
    p: &Prefetched,
) -> Result<Reuse, StepError> {
    if p.scan == "infected" {
        return Ok(Reuse::Infected(
            p.signature.clone().unwrap_or_else(|| "unknown".to_string()),
        ));
    }
    let size = match ctx.storage.size(key).await {
        Ok(size) => size,
        Err(StorageError::NotFound) => return Ok(Reuse::Missing),
        Err(e) => return Err(e.step_error(key)),
    };
    if size != p.bytes {
        tracing::warn!(job = %step.job_id, size, recorded = p.bytes, "prefetched original changed; scraping again");
        return Ok(Reuse::Missing);
    }
    let max = ctx.cfg.limits.max_upload_bytes;
    if size > max {
        return Err(too_large(size, max));
    }
    let mime = Detected::Markdown.mime();
    record_original(ctx, step, key, size, mime).await?;
    // Only an explicit `clean` is clean (rulings R25).
    let scan = if p.scan == "clean" {
        ScanVerdict::Clean
    } else {
        ScanVerdict::Unverified
    };
    let mut meta = Map::new();
    if let Some(title) = p.title.as_ref().filter(|t| !t.trim().is_empty()) {
        meta.insert("title".into(), json!(title));
    }
    meta.insert("final_url".into(), json!(p.final_url));
    meta.insert("mime".into(), json!(mime));
    meta.insert("scan".into(), json!(scan.as_str()));
    steps::merge_job_meta(&ctx.pool, step, &Value::Object(meta))
        .await
        .map_err(internal)?;
    Ok(Reuse::Stored(json!({
        "key": key, "bytes": size, "mime": mime, "scan": scan.as_str(),
        "final_url": p.final_url, "title": p.title, "images": p.images, "prefetched": true,
    })))
}

/// storage_service refused an original as infected (nothing was stored): the verdict goes into
/// `meta` first, then the job is `rejected` with code `infected`; the step completes with no
/// successors (rulings R2).
async fn reject_infected(ctx: &Ctx, step: &ClaimedStep, signature: String) -> StepResult {
    steps::merge_job_meta(
        &ctx.pool,
        step,
        &json!({ "scan": "infected", "signature": signature }),
    )
    .await
    .map_err(internal)?;
    let reason = StepError {
        class: ErrorClass::InvalidRequest,
        code: "infected".into(),
        message: signature.clone(),
        provider: Some("storage".into()),
        retry_after_s: None,
    };
    steps::reject_job(&ctx.pool, step, &reason)
        .await
        .map_err(internal)?;
    tracing::warn!(job = %step.job_id, signature, "original is infected; job rejected");
    Ok((
        done(json!({ "result": "infected", "signature": signature })),
        vec![],
    ))
}

async fn record_original(
    ctx: &Ctx,
    step: &ClaimedStep,
    key: &str,
    bytes: u64,
    mime: &str,
) -> Result<(), StepError> {
    assets::record(
        &ctx.pool,
        step,
        NewAsset {
            id: None,
            kind: AssetKind::Original,
            object_key: key,
            bytes,
            mime,
            page: None,
        },
    )
    .await
    .map(drop)
    .map_err(internal)
}

// ---------------------------------------------------------------------------------------------
// Scan

/// The original was virus-scanned by storage_service when it was stored (the API's upload, or
/// Acquire's for a URL job); this step only enforces the verdict recorded in `meta.scan`
/// (rulings R25): `clean` → Detect; `infected` → the job is `rejected`; anything else (stored
/// with `virus_scanned=false`, or no verdict at all) is Retryable `scan_unavailable`, never clean.
/// A retry cannot change a recorded verdict, so such a job fails once its attempts run out.
async fn scan(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let job = load_job(ctx, step).await?;
    match job.meta.get("scan").and_then(Value::as_str) {
        Some("clean") => Ok((
            done(json!({ "result": "clean" })),
            vec![(StepKind::Detect, String::new(), json!({}))],
        )),
        Some("infected") => {
            let signature = job
                .meta
                .get("signature")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            reject_infected(ctx, step, signature).await
        }
        other => Err(StepError {
            class: ErrorClass::Retryable,
            code: "scan_unavailable".into(),
            message: format!(
                "the original has no clean virus-scan verdict (meta.scan = {other:?}); \
                 storage_service stored it without scanning"
            ),
            provider: Some("storage".into()),
            retry_after_s: None,
        }),
    }
}

// ---------------------------------------------------------------------------------------------
// Detect

/// Classifies the original by its bytes (a URL job's markdown is `Markdown` by construction) and
/// enqueues Convert with `{"detected": ...}`.
async fn detect(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let job = load_job(ctx, step).await?;
    let detected = match source(&job)? {
        Source::Url { .. } => Detected::Markdown,
        Source::Upload { filename, .. } => {
            let key = original_key(step.tenant, step.job_id);
            classify_original(ctx, &key, filename.as_deref()).await?
        }
        Source::Api { .. }
        | Source::Datatable { .. }
        | Source::Crawl { .. }
        | Source::Sitemap { .. } => {
            return Err(err(
                ErrorClass::InvalidRequest,
                "invalid_source",
                "a structured, crawl or sitemap source has no Detect step",
            ));
        }
    };
    if let Detected::Audio(mime) | Detected::Video(mime) = &detected
        && ctx
            .providers
            .transcribe(step.tenant, Some(step.job_id))
            .await
            .map_err(resolve_err)?
            .is_none()
    {
        return Err(err(
            ErrorClass::InvalidRequest,
            "unsupported_no_provider",
            format!("{mime} needs a transcribe provider and none is configured"),
        ));
    }
    let detected_json = serde_json::to_value(&detected)
        .map_err(|e| internal(IngestError::InvalidInput(e.to_string())))?;
    steps::merge_job_meta(&ctx.pool, step, &json!({ "mime": detected.mime() }))
        .await
        .map_err(internal)?;
    Ok((
        done(json!({ "detected": detected_json, "mime": detected.mime() })),
        vec![(
            StepKind::Convert,
            String::new(),
            json!({ "detected": detected_json }),
        )],
    ))
}

/// Classifies the original. Reads the first 64 KiB; a body that ends there, or that is not a
/// zip, is sniffed from those bytes. A larger zip container needs its central directory (at the
/// END) and storage_service has no Range reads (rulings R27): the rest of the same download goes
/// to an anonymous scratch file, bounded by `max_upload_bytes`, and `detect::sniff_zip_file`
/// classifies it from there (never buffered whole in memory).
async fn classify_original(
    ctx: &Ctx,
    key: &str,
    filename: Option<&str>,
) -> Result<Detected, StepError> {
    let unsupported = |e: IngestError| match e {
        IngestError::UnsupportedType(mime) => err(
            ErrorClass::InvalidRequest,
            "unsupported_type",
            format!("unsupported type: {mime}"),
        ),
        e => internal(e),
    };
    let mut stream = ctx
        .storage
        .get_stream(key)
        .await
        .map_err(|e| e.step_error(key))?;
    let mut head = BytesMut::new();
    let mut complete = true;
    while let Some(chunk) = stream.next().await {
        head.extend_from_slice(&chunk.map_err(|e| e.step_error(key))?);
        if head.len() >= DETECT_HEAD {
            complete = false;
            break;
        }
    }
    if complete || !detect::is_zip(&head) {
        drop(stream); // stops the download
        return detect::sniff(&head, filename).map_err(unsupported);
    }
    let max = ctx.cfg.limits.max_upload_bytes;
    let io = |e: std::io::Error| internal(IngestError::Io(e));
    // Unlinked at creation: removed by the OS however this step ends.
    let std_file = tempfile::tempfile().map_err(io)?;
    let mut file = tokio::fs::File::from_std(std_file.try_clone().map_err(io)?);
    let mut total = head.len() as u64;
    {
        use tokio::io::AsyncWriteExt;
        file.write_all(&head).await.map_err(io)?;
        drop(head);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| e.step_error(key))?;
            total += chunk.len() as u64;
            if total > max {
                return Err(too_large(total, max));
            }
            file.write_all(&chunk).await.map_err(io)?;
        }
        file.flush().await.map_err(io)?;
    }
    drop(file);
    tokio::task::spawn_blocking(move || detect::sniff_zip_file(std_file))
        .await
        .map_err(|e| internal(IngestError::Io(std::io::Error::other(e))))?
        .map_err(unsupported)
}

// ---------------------------------------------------------------------------------------------
// Convert

/// `ingest_jobs.options` as Convert reads it; missing fields take their defaults.
#[derive(Debug, Default, Deserialize)]
struct Options {
    #[serde(default)]
    ocr: OcrMode,
    #[serde(default)]
    captions: bool,
}

/// Turns the original into pages of markdown (artefact `convert.json`: `{"pages": [...]}`),
/// stores the figures in storage_service, and enqueues the enrich steps (OcrPages, Caption) plus Bundle:
/// - Text / Markdown: passed through as one page (no docling, no OCR).
/// - Html / Docx / Pptx / Xlsx / Epub / Odt / Pdf: docling with `do_ocr=false` (the text layer),
///   split on its page breaks. A Pdf over `max_pdf_pages` pages fails `too_many_pages` before
///   anything is stored or enqueued. Only a Pdf gets OCR pages.
/// - Image: one page, the placeholder of the original itself; OCR of page 0 and a caption.
///
/// Convert a PDF one window of `limits.convert_pages_per_window` pages per docling request,
/// joining the windows' markdown on [`PAGE_BREAK`].
///
/// Appends `block` as the next page of the joined markdown, one [`PAGE_BREAK`] between pages.
/// `any` must persist across windows: a blank block leaves `markdown` unchanged, so deriving the
/// separator state from the text would collapse a leading run of blank pages into one.
fn append_page(markdown: &mut String, any: &mut bool, block: &str) {
    if *any {
        markdown.push_str(&format!("\n\n{PAGE_BREAK}\n\n"));
    }
    markdown.push_str(block);
    *any = true;
}

/// docling holds every page of the request it converts (layout rasterises all of them), so one
/// request for a whole book outgrows the sidecar and is OOM-killed (measured 2026-12-06: exit
/// 137 three seconds into a 393-page conversion under a 3 GiB limit). A window bounds both that
/// memory and one request's wall time. docling reports whole-document page numbers for a
/// `page_range` and pads each answer to exactly its page count, so the joined pages are the
/// document's pages in order and `missing_pages` are already absolute.
///
/// Stops at the document's last page (reported pages fewer than requested, or none at all) or
/// after asking for `max_pdf_pages + 1` pages — the same one-page-past-the-limit probe the
/// single request made, so `too_many_pages` is still decided by the caller on the joined pages.
async fn convert_pdf_windows(
    ctx: &Ctx,
    original: bytes::Bytes,
    filename: &str,
    limits: &Limits,
) -> Result<(String, Value, Vec<(usize, PageStat)>), StepError> {
    let max = limits.max_pdf_pages.saturating_add(1);
    let width = limits.convert_pages_per_window.max(1);
    let mut first: u32 = 1;
    let mut markdown = String::new();
    let mut status = "success".to_string();
    let mut errors: Vec<String> = Vec::new();
    let mut missing: Vec<usize> = Vec::new();
    let mut page_stats: Vec<(usize, PageStat)> = Vec::new();
    let mut windows = 0usize;
    // Whether any page has been appended yet. It must persist across windows: a leading run of
    // blank pages leaves `markdown` empty, and re-deriving the flag from that would collapse it.
    let mut any = false;
    loop {
        let last = first.saturating_add(width - 1).min(max);
        let r = ctx
            .docling
            .convert(
                original.clone(),
                filename,
                DoclingOpts {
                    do_ocr: false,
                    force_ocr: false,
                    ocr_engine: limits.docling_ocr_engine.clone(),
                    page_range: Some((first, last)),
                    embed_images: true,
                    ..DoclingOpts::default()
                },
            )
            .await?;
        windows += 1;
        // A window that starts past the document's last page contributes nothing. docling
        // labels it `failure` with a range-policy error (see `DoclingClient::convert`), so it
        // must be dropped before the status/errors are folded in: a successful walk that ends
        // on a window boundary must not report the book as failed.
        if r.page_count == 0 && r.markdown.trim().is_empty() && r.status != "partial_success" {
            break;
        }
        if r.status != "success" {
            status = r.status.clone();
        }
        for e in &r.errors {
            errors.push(format!("p{first}-{last}: {e}"));
        }
        missing.extend(r.missing_pages.iter().copied());
        page_stats.extend(r.pages.iter().copied());
        let requested = last - first + 1;
        let got = u32::try_from(r.page_count).unwrap_or(u32::MAX);
        // A `partial_success` whose page count is short of the requested window means docling
        // shrank the range: the window's leading and/or trailing pages failed. Keep the document
        // exactly one segment per requested page (a blank page for each failure) and keep walking
        // from the end of the REQUESTED window — otherwise the failure silently truncates the
        // document and every later page is never requested.
        let (lead, tail) = if r.status == "partial_success" && got < requested {
            let reported_first = r
                .pages
                .iter()
                .map(|(p, _)| *p as u32 + 1)
                .min()
                .unwrap_or(first);
            let reported_last = r
                .pages
                .iter()
                .map(|(p, _)| *p as u32 + 1)
                .max()
                .unwrap_or(last);
            (
                reported_first.saturating_sub(first),
                last.saturating_sub(reported_last),
            )
        } else {
            (0, 0)
        };
        for p in first..first + lead {
            append_page(&mut markdown, &mut any, "");
            missing.push(p as usize);
        }
        // Append the window's pages even when its markdown is empty (a blank page reports
        // `page_count = 1` with `md_content = ""`); skipping it shifts every later page down one
        // against the absolute page numbers in `page_stats` and the OCR batches.
        if r.page_count > 0 || !r.markdown.is_empty() {
            append_page(&mut markdown, &mut any, &r.markdown);
        }
        for p in last.saturating_sub(tail) + 1..=last {
            append_page(&mut markdown, &mut any, "");
            missing.push(p as usize);
        }
        if r.page_count == 0 && r.status == "partial_success" {
            // The whole requested window failed: keep one blank page per requested page and walk
            // on. An empty window with `success` is the document ending, handled just below.
            for p in first..=last {
                append_page(&mut markdown, &mut any, "");
                missing.push(p as usize);
            }
            if last >= max {
                break;
            }
            first = last + 1;
            continue;
        }
        if r.page_count == 0 {
            // A window past the document's last page (no markdown), or a docling answer without
            // page keys — the latter is taken as this window's pages, and the walk stops.
            break;
        }
        if lead > 0 || tail > 0 {
            if last >= max {
                break; // the limit is reached
            }
            first = last + 1; // a damaged window must not end the walk
            continue;
        }
        let last_page = first.saturating_add(got.saturating_sub(1));
        if last_page >= max || got < requested {
            break; // the limit is reached, or the document ended inside this window
        }
        first = last_page + 1;
    }
    missing.sort_unstable();
    missing.dedup();
    // Pages, not text: a one-page scan is blank here (no page break either) and still needs OCR.
    // A document that stays blank after OCR is refused by Bundle (`empty_bundle`).
    if !any {
        return Err(err(
            ErrorClass::InvalidRequest,
            "empty_conversion",
            "docling produced no pages for the PDF",
        ));
    }
    Ok((
        markdown,
        json!({
            "status": status,
            "errors": errors,
            "missing_pages": missing,
            "windows": windows,
        }),
        page_stats,
    ))
}

/// Turns the original into pages of markdown (artefact `convert.json`: `{"pages": [...]}`),
/// stores the figures in storage_service, and enqueues the enrich steps (OcrPages, Caption) plus
/// Bundle:
/// - Text / Markdown: passed through as one page (no docling, no OCR).
/// - Html / Docx / Pptx / Xlsx / Epub / Odt: docling with `do_ocr=false` (the text layer).
/// - Pdf: the same, in windows of `convert_pages_per_window` pages (see
///   [`convert_pdf_windows`]), so docling never holds a whole book. A Pdf over `max_pdf_pages`
///   pages fails `too_many_pages` before anything is stored or enqueued. Only a Pdf gets OCR
///   pages.
///
/// OCR pages by `options.ocr`: `off` none, `force` all, `auto` the low-text ones. With an `ocr`
/// provider: one OcrPages step per contiguous run of at most 8 pages (key `p{first}-{last}`);
/// without one: the same batches as OcrPages steps `cpu-p{first}-{last}` on docling
/// (`do_ocr=true, force_ocr=true`, `page_range` = the batch). The whole step holds the pod's
/// heavy-work slot (`Ctx::heavy_slot`). A Caption step per figure (key = asset id); with
/// captions off or no vision provider it carries `skip` = `disabled` / `no_provider` and ends
/// `skipped`.
async fn convert(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let _slot = ctx.heavy_slot().await;
    let detected: Detected =
        serde_json::from_value(step.input.get("detected").cloned().unwrap_or(Value::Null))
            .map_err(|e| {
                err(
                    ErrorClass::InvalidRequest,
                    "invalid_input",
                    format!("convert input has no valid `detected`: {e}"),
                )
            })?;
    if let Detected::Audio(_) | Detected::Video(_) = &detected {
        return convert_audio(ctx, step, &detected).await;
    }
    let job = load_job(ctx, step).await?;
    let options: Options = serde_json::from_value(job.options.clone()).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_options",
            format!("job options: {e}"),
        )
    })?;
    let limits = &ctx.cfg.limits;
    let (tenant, job_id) = (step.tenant, step.job_id);
    let key = original_key(tenant, job_id);
    let original = ctx
        .storage
        .get_bytes(&key, limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(&key))?;
    let original_len = original.len() as u64;

    let mut docling_report = Value::Null;
    // Per-page layout features from Convert's no-OCR pass (the OCR router's input).
    let mut page_stats: Vec<(usize, PageStat)> = Vec::new();
    // (asset id, blob key, mime) of every image to caption.
    let mut to_caption: Vec<(uuid::Uuid, String, String)> = Vec::new();
    let mut dropped = figures::Dropped::default();
    let (pages, low_text, ocr_eligible) = match &detected {
        Detected::Image(mime) => {
            let id = assets::record(
                &ctx.pool,
                step,
                NewAsset {
                    id: None,
                    kind: AssetKind::Original,
                    object_key: &key,
                    bytes: original.len() as u64,
                    mime,
                    page: None,
                },
            )
            .await
            .map_err(internal)?;
            to_caption.push((id, key.clone(), mime.clone()));
            (vec![placeholder(id)], vec![0], true)
        }
        _ => {
            let (md, split) = match &detected {
                Detected::Text | Detected::Markdown => (text_of(&original), false),
                d => {
                    let filename = docling_filename(d);
                    let markdown = if *d == Detected::Pdf {
                        // Windows of `convert_pages_per_window` pages, never the whole book in
                        // one request: docling's memory grows with the pages it converts.
                        let (md, report, stats) =
                            convert_pdf_windows(ctx, original.clone(), filename, limits).await?;
                        docling_report = report;
                        page_stats = stats;
                        md
                    } else {
                        let r = ctx
                            .docling
                            .convert(
                                original.clone(),
                                filename,
                                DoclingOpts {
                                    do_ocr: false,
                                    force_ocr: false,
                                    ocr_engine: limits.docling_ocr_engine.clone(),
                                    page_range: None,
                                    embed_images: true,
                                    ..DoclingOpts::default()
                                },
                            )
                            .await?;
                        docling_report = json!({
                            "status": r.status, "errors": r.errors, "missing_pages": r.missing_pages,
                        });
                        page_stats = r.pages;
                        r.markdown
                    };
                    (markdown, true)
                }
            };
            drop(original);
            let raw = if split {
                split_pages(&md)
            } else {
                vec![md.clone()]
            };
            if detected == Detected::Pdf && raw.len() > limits.max_pdf_pages as usize {
                return Err(err(
                    ErrorClass::InvalidRequest,
                    "too_many_pages",
                    // docling converted at most one page past the limit (its page_range).
                    format!(
                        "the PDF has more than {} pages (the limit)",
                        limits.max_pdf_pages
                    ),
                ));
            }
            let low_text = low_text_pages(&raw, limits.ocr_min_chars_per_page);
            drop(raw);
            let x = extract_figures(
                &md,
                limits.figure_min_bytes,
                limits.max_figures_per_job,
                |i| figure_id(job_id, i),
            );
            dropped = x.dropped;
            let pages = if split {
                split_pages(&x.markdown)
            } else {
                vec![x.markdown]
            };
            let page_of = figure_pages(&pages);
            // One figure decoded and uploaded at a time, from the docling markdown `md`.
            for fig in x.figures {
                let page = page_of.get(&fig.id).copied().unwrap_or(0);
                let bytes = fig.decode(&md).ok_or_else(|| {
                    internal(IngestError::InvalidInput(format!(
                        "figure {} no longer decodes",
                        fig.idx
                    )))
                })?;
                let fkey = figure_key(tenant, job_id, fig.id);
                let len = bytes.len() as u64;
                put_blob(ctx, &fkey, bytes, fig.mime).await?;
                assets::record(
                    &ctx.pool,
                    step,
                    NewAsset {
                        id: Some(fig.id),
                        kind: AssetKind::Figure,
                        object_key: &fkey,
                        bytes: len,
                        mime: fig.mime,
                        page: Some(page as i32),
                    },
                )
                .await
                .map_err(internal)?;
                to_caption.push((fig.id, fkey, fig.mime.to_string()));
            }
            (pages, low_text, detected == Detected::Pdf)
        }
    };
    let page_count = pages.len();
    // The OCR router's input, persisted beside `convert.json` only when a router is configured
    // (the deployment leaves it off): per page, the text Convert already read plus the layout
    // docling reported without OCR. Written for every document then (an image is one page with
    // no stats), so a router step never has to reconstruct it.
    if ctx.router.is_some() {
        let missing: Vec<usize> = docling_report
            .get("missing_pages")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_u64)
                    .map(|p| p as usize)
                    .collect()
            })
            .unwrap_or_default();
        let features = page_features(&pages, &page_stats, &missing);
        put_json_artifact(
            ctx,
            step,
            CONVERT_FEATURES_ARTIFACT,
            &json!({ "pages": features }),
        )
        .await?;
    }

    let mut next: Vec<(StepKind, String, Value)> = Vec::new();
    let selected = if ocr_eligible {
        options.ocr.select(page_count, &low_text)
    } else {
        vec![]
    };
    // An original over the provider input cap is not sent to an OCR provider.
    let over_cap = original_len > limits.max_ocr_input_bytes;
    // The job's OCR provider: its store's, an ancestor's or its tenant's registration — those win
    // outright — else the deployment default.
    let provider = if selected.is_empty() {
        None
    } else {
        ctx.providers
            .ocr(step.tenant, Some(step.job_id))
            .await
            .map_err(resolve_err)?
    };
    let registered = provider
        .as_ref()
        .is_some_and(|p| p.source != crate::providers::registry::Source::Default);
    let has_ocr = provider.is_some();
    let ocr_reason = (has_ocr && over_cap).then_some("ocr_input_too_large");
    let ocr_engine = if selected.is_empty() {
        None
    } else if ctx.router.is_some() && !registered {
        // The router picks per page inside the step; the batch keeps its ≤8-page shape and the
        // step splits it into contiguous per-engine runs at execution time.
        for batch in ocr_batches(&selected, OCR_PAGES_PER_STEP) {
            next.push((
                StepKind::OcrPages,
                format!("rt-{}", batch_key(&batch)),
                json!({ "pages": batch, "engine": "router", "mime": detected.mime() }),
            ));
        }
        Some("router")
    } else if has_ocr && !over_cap {
        for batch in ocr_batches(&selected, OCR_PAGES_PER_STEP) {
            next.push((
                StepKind::OcrPages,
                batch_key(&batch),
                json!({ "pages": batch, "engine": "provider", "mime": detected.mime() }),
            ));
        }
        Some("provider")
    } else {
        // Batched like the provider path (rulings R37): each step OCRs one contiguous run of
        // at most 8 pages through docling's `page_range`, so one step's OCR time is bounded
        // whatever the document's length. With a VLM docling-serve configured the batch runs on
        // its `vlm` pipeline (granite-docling v2); the in-pod sidecar keeps the standard one.
        let engine = if ctx.docling_vlm.is_some() {
            "docling-vlm"
        } else {
            "docling-cpu"
        };
        let prefix = if engine == "docling-vlm" {
            "vlm"
        } else {
            "cpu"
        };
        for batch in ocr_batches(&selected, OCR_PAGES_PER_STEP) {
            next.push((
                StepKind::OcrPages,
                format!("{prefix}-{}", batch_key(&batch)),
                json!({
                    "pages": batch, "engine": engine, "mime": detected.mime(),
                    "do_ocr": true, "force_ocr": true, "ocr_engine": limits.docling_ocr_engine,
                }),
            ));
        }
        Some(engine)
    };
    let skip = if !options.captions {
        Some("disabled")
    } else if !to_caption.is_empty()
        && ctx
            .providers
            .vision(step.tenant, Some(step.job_id))
            .await
            .map_err(resolve_err)?
            .is_none()
    {
        Some("no_provider")
    } else {
        None
    };
    let kept = to_caption.len();
    for (id, object_key, mime) in to_caption {
        let mut input = json!({ "asset_id": id, "object_key": object_key, "mime": mime });
        if let Some(reason) = skip {
            input["skip"] = json!(reason);
        }
        next.push((StepKind::Caption, id.to_string(), input));
    }
    let ckey = CONVERT_ARTIFACT;
    next.push((
        StepKind::Bundle,
        String::new(),
        json!({ "convert_key": ckey }),
    ));

    put_json_artifact(ctx, step, ckey, &json!({ "pages": pages })).await?;
    steps::merge_job_meta(
        &ctx.pool,
        step,
        &json!({ "mime": detected.mime(), "pages": page_count }),
    )
    .await
    .map_err(internal)?;
    Ok((
        done(json!({
            "convert_key": ckey,
            "page_count": page_count,
            "low_text": low_text,
            "ocr": {
                "mode": options.ocr.as_str(), "engine": ocr_engine, "pages": selected,
                "reason": ocr_reason,
            },
            "figures": {
                "kept": if matches!(detected, Detected::Image(_)) { 0 } else { kept },
                "dropped": dropped.total(),
                "dropped_small": dropped.small,
                "dropped_unsupported": dropped.unsupported,
                "dropped_over_cap": dropped.over_cap,
            },
            "docling": docling_report,
        })),
        next,
    ))
}

/// Per-page rows of `convert/features.json`, the OCR router's input. `stats` are keyed by 0-based
/// page index in the document; `missing` is 1-based as docling reports it.
fn page_features(pages: &[String], stats: &[(usize, PageStat)], missing: &[usize]) -> Vec<Value> {
    let mut by_page: std::collections::HashMap<usize, PageStat> = stats.iter().copied().collect();
    pages
        .iter()
        .enumerate()
        .map(|(i, md)| {
            let s = by_page.remove(&i).unwrap_or_default();
            json!({
                "chars": super::triage::text_chars(md),
                "texts": s.texts,
                "tables": s.tables,
                "pictures": s.pictures,
                "width": s.width,
                "height": s.height,
                "missing": missing.contains(&(i + 1)),
            })
        })
        .collect()
}

/// Page index of every figure placeholder in `pages`, in one pass over the text.
fn figure_pages(pages: &[String]) -> std::collections::HashMap<uuid::Uuid, usize> {
    const MARK: &str = "<!-- figure:";
    let mut out = std::collections::HashMap::new();
    for (i, page) in pages.iter().enumerate() {
        for (at, _) in page.match_indices(MARK) {
            let rest = &page[at + MARK.len()..];
            if let Some(id) = rest.get(..36).and_then(|s| uuid::Uuid::parse_str(s).ok()) {
                out.entry(id).or_insert(i);
            }
        }
    }
    out
}

/// The filename docling sees: docling picks its input format from the extension.
fn docling_filename(d: &Detected) -> &'static str {
    match d {
        Detected::Pdf => "document.pdf",
        Detected::Html => "document.html",
        Detected::Docx => "document.docx",
        Detected::Pptx => "document.pptx",
        Detected::Xlsx => "document.xlsx",
        Detected::Epub => "document.epub",
        Detected::Odt => "document.odt",
        Detected::Markdown => "document.md",
        Detected::Text => "document.txt",
        Detected::Image(_) | Detected::Audio(_) | Detected::Video(_) => "document.bin",
    }
}

/// A text original as a string: UTF-8 (BOM stripped) or UTF-16 with BOM, else lossy UTF-8.
fn text_of(bytes: &[u8]) -> String {
    detect::decode_text(bytes).unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned())
}

/// Stores a binary artefact in storage_service (scanned there like every upload).
async fn put_blob(ctx: &Ctx, key: &str, body: Vec<u8>, mime: &str) -> Result<(), StepError> {
    ctx.storage
        .upload_bytes(key, body, mime)
        .await
        .map(drop)
        .map_err(|e| e.step_error(key))
}

/// Writes a JSON artefact of the step's job to `ingest_artifacts` (fenced).
async fn put_json_artifact(
    ctx: &Ctx,
    step: &ClaimedStep,
    key: &str,
    v: &Value,
) -> Result<(), StepError> {
    let body =
        serde_json::to_string(v).map_err(|e| internal(IngestError::InvalidInput(e.to_string())))?;
    artifacts::put(&ctx.pool, step, key, &body)
        .await
        .map_err(internal)
}

// ---------------------------------------------------------------------------------------------
// Convert: audio / video

/// Audio/video: the original goes to a scratch dir (removed when this returns), ffprobe measures
/// it (over `max_audio_seconds` → `too_long`, nothing stored), ffmpeg cuts it into mono 16 kHz
/// mp3 segments of `audio_segment_s`; each is stored (storage_service) at `audio/{n:04}.mp3` with
/// an `audio_segment` asset row and gets a TranscribeSegment step (key `s{n:04}`, input
/// `{offset_s, end_s, segment_key}`). Then Bundle (`{"transcript_keys": [artefact names]}`). No
/// convert.json.
async fn convert_audio(ctx: &Ctx, step: &ClaimedStep, detected: &Detected) -> StepResult {
    let limits = &ctx.cfg.limits;
    let (tenant, job_id) = (step.tenant, step.job_id);
    let key = original_key(tenant, job_id);
    let dir = tempfile::Builder::new()
        .prefix(audio::SCRATCH_PREFIX)
        .tempdir()
        .map_err(|e| internal(IngestError::Io(e)))?;
    let input = dir.path().join("original");
    ctx.storage
        .get_to_file(&key, &input, limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(&key))?;

    let duration = audio::probe_duration(&input).await?;
    if duration > limits.max_audio_seconds as f64 {
        return Err(err(
            ErrorClass::InvalidRequest,
            "too_long",
            format!(
                "the media runs {duration:.1} s; the limit is {} s",
                limits.max_audio_seconds
            ),
        ));
    }
    let out_dir = dir.path().join("segments");
    tokio::fs::create_dir(&out_dir)
        .await
        .map_err(|e| internal(IngestError::Io(e)))?;
    // The probe above is the container's claim; the decode is bounded and measured again here,
    // before anything is stored or enqueued.
    let segments = audio::segment_audio(
        &input,
        &out_dir,
        limits.audio_segment_s,
        limits.max_audio_seconds,
    )
    .await?;

    let mut next = Vec::with_capacity(segments.len() + 1);
    let mut transcript_keys = Vec::with_capacity(segments.len());
    for (n, seg) in segments.iter().enumerate() {
        let akey = audio_key(tenant, job_id, n);
        // Streamed from the scratch dir.
        let len = ctx
            .storage
            .upload_file(&akey, &seg.path, "audio/mpeg")
            .await
            .map_err(|e| e.step_error(&akey))?
            .size;
        assets::record(
            &ctx.pool,
            step,
            NewAsset {
                id: None,
                kind: AssetKind::AudioSegment,
                object_key: &akey,
                bytes: len,
                mime: "audio/mpeg",
                page: None,
            },
        )
        .await
        .map_err(internal)?;
        let skey = format!("s{n:04}");
        transcript_keys.push(transcript_artifact(&skey));
        next.push((
            StepKind::TranscribeSegment,
            skey,
            json!({ "offset_s": seg.start_s, "end_s": seg.end_s, "segment_key": akey }),
        ));
    }
    next.push((
        StepKind::Bundle,
        String::new(),
        json!({ "transcript_keys": transcript_keys }),
    ));
    steps::merge_job_meta(
        &ctx.pool,
        step,
        &json!({ "mime": detected.mime(), "duration_s": duration }),
    )
    .await
    .map_err(internal)?;
    Ok((
        done(json!({
            "duration_s": duration,
            "segment_s": limits.audio_segment_s,
            "segments": segments.len(),
            "media": if matches!(detected, Detected::Video(_)) { "video" } else { "audio" },
        })),
        next,
    ))
}

// ---------------------------------------------------------------------------------------------
// OcrPages

/// An OcrPages step's input, as Convert enqueues it.
#[derive(Debug, Deserialize)]
struct OcrStep {
    pages: Vec<u32>,
    engine: String,
    mime: String,
    #[serde(default)]
    ocr_engine: Option<String>,
}

/// OCRs the step's pages of the original and writes `{"<page>": markdown}` to the artefact
/// `ocr/{step key}.json` (only the requested pages).
/// - `engine: provider`: the OCR provider, sent the whole original (a PDF with `pages`, an image
///   without). An original over `max_ocr_input_bytes` → `ocr_input_too_large` (no page subset can
///   be cut from a PDF here); a requested page missing from the answer → `ocr_missing_page`.
///   Records provider, model, usage (pages) and cost; usage the provider did not report is null.
/// - `engine: docling-vlm`: the optional VLM docling-serve (`STRATA_INGEST_DOCLING_VLM_URL`) with
///   `pipeline=vlm` and its preset (granite-docling v2); same page contract as `docling-cpu`. A
///   failure is returned to the queue and retried against the VLM: the in-pod sidecar is never a
///   fallback because easyocr there needs ~6-8 GiB and docling-serve stops a synchronized
///   conversion after 120 s. Provider `docling-vlm`, model = the preset.
/// - `engine: docling-cpu`: docling with `do_ocr=true, force_ocr=true`, split on its page
///   breaks; its page count must equal Convert's (`meta.pages`) or the step fails
///   `ocr_page_mismatch` rather than mis-assign pages. Embedded images are dropped from the OCR
///   text. Provider `docling-cpu`, no usage, no cost.
async fn ocr_pages(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let input: OcrStep = step_input(step)?;
    if input.pages.is_empty() {
        return Err(err(
            ErrorClass::InvalidRequest,
            "invalid_input",
            "an OcrPages step needs at least one page",
        ));
    }
    let key = original_key(step.tenant, step.job_id);
    let (pages, mut out) = match input.engine.as_str() {
        "provider" => ocr_with_provider(ctx, step, &input, &key).await?,
        "docling-cpu" | "docling-vlm" => ocr_with_docling(ctx, step, &input, &key).await?,
        "router" => ocr_with_router(ctx, step, &input, &key).await?,
        other => {
            return Err(err(
                ErrorClass::InvalidRequest,
                "invalid_input",
                format!("unknown OCR engine {other:?}"),
            ));
        }
    };
    let okey = ocr_artifact(&step.key);
    let written = pages.len();
    let doc: Map<String, Value> = pages
        .into_iter()
        .map(|(i, md)| (i.to_string(), Value::String(md)))
        .collect();
    put_json_artifact(ctx, step, &okey, &Value::Object(doc)).await?;
    // An engine that records its own decision (the router) leaves it in `out.output`; it becomes
    // the step output's `routing` object. Every other engine leaves it null.
    let routing = std::mem::take(&mut out.output);
    let mut output = json!({
        "ocr_key": okey, "engine": input.engine, "pages": input.pages, "written": written,
    });
    if !routing.is_null() {
        output["routing"] = routing;
    }
    out.output = output;
    Ok((out, vec![]))
}

async fn ocr_with_provider(
    ctx: &Ctx,
    step: &ClaimedStep,
    input: &OcrStep,
    key: &str,
) -> Result<(std::collections::BTreeMap<u32, String>, StepOutput), StepError> {
    let Some(pcfg) = ctx
        .providers
        .ocr(step.tenant, Some(step.job_id))
        .await
        .map_err(resolve_err)?
    else {
        return Err(not_configured(Capability::Ocr, "OcrPages"));
    };
    let max = ctx.cfg.limits.max_ocr_input_bytes;
    let size = ctx.storage.size(key).await.map_err(|e| e.step_error(key))?;
    if size > max {
        return Err(err(
            ErrorClass::InvalidRequest,
            "ocr_input_too_large",
            format!("the original holds {size} bytes; an OCR provider is sent at most {max}"),
        ));
    }
    let bytes = ctx
        .storage
        .get_bytes(key, max)
        .await
        .map_err(|e| e.step_error(key))?;
    // An image is one page: sent whole (`pages` is for documents), answered as index 0.
    let pages = (!input.mime.starts_with("image/")).then(|| input.pages.clone());
    let (result, latency) = {
        let (_permit, client) = pcfg.client.acquire().await;
        let t0 = Instant::now();
        let r = client
            .ocr_for(
                Some(step.tenant),
                OcrInput {
                    bytes,
                    mime: input.mime.clone(),
                    pages,
                },
            )
            .await?;
        (r, t0.elapsed())
    };
    // Paid: recorded now, whatever happens to the step after this.
    record_paid(
        ctx,
        step,
        meter(&pcfg, Capability::Ocr, result.usage, latency),
    )
    .await;
    let mut got: std::collections::BTreeMap<u32, String> = result
        .pages
        .into_iter()
        .map(|p| (p.index, p.markdown))
        .collect();
    let missing: Vec<u32> = input
        .pages
        .iter()
        .copied()
        .filter(|p| !got.contains_key(p))
        .collect();
    if !missing.is_empty() {
        return Err(StepError {
            class: ErrorClass::InvalidRequest,
            code: "ocr_missing_page".into(),
            message: format!(
                "the OCR provider returned no text for requested pages {missing:?} (of {:?})",
                input.pages
            ),
            provider: Some(pcfg.dialect.clone()),
            retry_after_s: None,
        });
    }
    got.retain(|i, _| input.pages.contains(i));
    Ok((got, metered(&pcfg, result.usage)))
}

/// One page's final routing decision: the engine that will run it and why.
struct Plan {
    page: u32,
    engine: crate::pipeline::router::Engine,
    reason: String,
}

/// `convert/features.json`, written by Convert: the router's per-page features.
#[derive(Debug, Default, Deserialize)]
struct FeaturesDoc {
    #[serde(default)]
    pages: Vec<FeatureRow>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct FeatureRow {
    #[serde(default)]
    chars: usize,
    #[serde(default)]
    texts: usize,
    #[serde(default)]
    tables: usize,
    #[serde(default)]
    pictures: usize,
    #[serde(default)]
    width: Option<f32>,
    #[serde(default)]
    height: Option<f32>,
    #[serde(default)]
    missing: bool,
}

/// `engine: router`: the per-page choice. Convert's features decide each page
/// ([`super::router::route`]); contiguous same-engine pages run as one call each. A tenant
/// registration never reaches this step (Convert sends those to `engine: provider`), and the
/// in-pod sidecar is never a fallback (it cannot fit easyocr, measured 2026-12-09): a routed
/// engine that fails Retryable is replaced by the *other router engine*, and the substitution is
/// recorded. The step output carries `routing = {rule_id, pages, runs, tiebreak}`.
async fn ocr_with_router(
    ctx: &Ctx,
    step: &ClaimedStep,
    input: &OcrStep,
    key: &str,
) -> Result<(std::collections::BTreeMap<u32, String>, StepOutput), StepError> {
    use super::router::{self, Decision, Engine};

    let Some(engines) = ctx.router.as_ref() else {
        return Err(router_unavailable(
            "the OCR engine router is not configured",
        ));
    };
    let job = load_job(ctx, step).await?;
    let expected = job
        .meta
        .get("pages")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            err(
                ErrorClass::InvalidRequest,
                "invalid_input",
                "the job has no page count from Convert (meta.pages)",
            )
        })?;
    let features: FeaturesDoc = read_json(ctx, step, CONVERT_FEATURES_ARTIFACT).await?;
    if features.pages.len() as u64 != expected {
        return Err(err(
            ErrorClass::InvalidRequest,
            "invalid_input",
            format!(
                "the OCR router needs Convert's per-page features: {} rows for {expected} pages",
                features.pages.len()
            ),
        ));
    }
    let bytes = ctx
        .storage
        .get_bytes(key, ctx.cfg.limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(key))?;
    let over_cap = bytes.len() as u64 > ctx.cfg.limits.max_ocr_input_bytes;
    let is_image = input.mime.starts_with("image/");

    // 1. The rule table, per page. An image is one picture: no text layer to weigh.
    let mut plans: Vec<Plan> = input
        .pages
        .iter()
        .map(|&page| {
            let d = if is_image {
                Decision {
                    engine: Engine::Vlm,
                    rule: "image",
                    ambiguous: false,
                }
            } else {
                let f = features
                    .pages
                    .get(page as usize)
                    .cloned()
                    .unwrap_or_default();
                router::route(&router::PageFeature {
                    chars: f.chars,
                    texts: f.texts,
                    tables: f.tables,
                    pictures: f.pictures,
                    width: f.width,
                    height: f.height,
                    missing: f.missing,
                })
            };
            if over_cap && d.engine == Engine::Text {
                Plan {
                    page,
                    engine: Engine::Vlm,
                    reason: "text_input_too_large".to_string(),
                }
            } else {
                Plan {
                    page,
                    engine: d.engine,
                    reason: d.rule.to_string(),
                }
            }
        })
        .collect();
    plans.sort_by_key(|p| p.page);

    // 2. The tie-breaker: one sampled page for the whole batch, and only inside the band.
    let mut tiebreak = Value::Null;
    if engines.tiebreak == crate::config::TieBreak::Vision
        && let Some(sample) = plans
            .iter()
            .find(|p| p.reason == "sparse_text")
            .map(|p| p.page)
    {
        match tiebreak_batch(ctx, engines, &bytes, &input.mime, sample).await {
            Ok(Some(t)) => {
                if let Some(engine) = t.engine {
                    for plan in plans.iter_mut().filter(|p| p.reason == "sparse_text") {
                        plan.engine = engine;
                        plan.reason = "tiebreak".to_string();
                    }
                }
                tiebreak = json!({
                    "sampled_page": sample, "label": t.label,
                    "engine": t.engine.map(Engine::as_str),
                });
            }
            Ok(None) => tiebreak = json!({ "skipped": "breaker_open" }),
            Err(e) => {
                tracing::warn!(
                    job = %step.job_id, error = %e.message,
                    "OCR tie-breaker failed; the rule table stands"
                );
                tiebreak = json!({ "skipped": "error", "class": e.class.as_str() });
            }
        }
    }

    // 3. One call per contiguous same-engine run.
    let engine_of: Vec<(u32, Engine)> = plans.iter().map(|p| (p.page, p.engine)).collect();
    let runs = router::runs(&engine_of);
    let filename = ocr_filename(&input.mime);
    let mut pages_out: std::collections::BTreeMap<u32, String> = std::collections::BTreeMap::new();
    let mut recorded: Vec<Value> = Vec::new();
    for run in &runs {
        let mut engine = run.engine;
        let mut outcome = match engine {
            Engine::Vlm => router_vlm_run(ctx, &bytes, filename, &run.pages, expected).await,
            Engine::Text => {
                router_text_run(ctx, step, engines, &bytes, &input.mime, &run.pages).await
            }
        };
        if let Err(e) = &outcome
            && e.class == ErrorClass::Retryable
        {
            let other = match engine {
                Engine::Vlm => Engine::Text,
                Engine::Text => Engine::Vlm,
            };
            let retry = match other {
                Engine::Vlm => router_vlm_run(ctx, &bytes, filename, &run.pages, expected).await,
                Engine::Text => {
                    router_text_run(ctx, step, engines, &bytes, &input.mime, &run.pages).await
                }
            };
            if let Ok(pages) = retry {
                tracing::warn!(
                    job = %step.job_id, from = engine.as_str(), to = other.as_str(),
                    error = %e.message, "a routed OCR engine was unavailable; the other ran"
                );
                engine = other;
                // The record must name the engine that actually ran, never the one that did
                // not: rewrite those pages' decisions and say why.
                for plan in plans.iter_mut().filter(|p| run.pages.contains(&p.page)) {
                    plan.engine = other;
                    plan.reason = format!("engine_unavailable:{}", e.class.as_str());
                }
                outcome = Ok(pages);
            }
        }
        let pages = outcome?;
        let provider = match engine {
            Engine::Vlm => "docling-vlm",
            Engine::Text => engines.text.dialect.as_str(),
        };
        recorded.push(json!({
            "engine": engine.as_str(),
            "pages": run.pages,
            "provider": provider,
            "model": match engine {
                Engine::Vlm => ctx.cfg.docling_vlm_preset.as_str(),
                Engine::Text => engines.text.model.as_str(),
            },
        }));
        pages_out.extend(pages);
    }

    // 4. The record. `provider`/`model` name the single engine that ran, and are null when the
    // batch really did run on two (the `runs` array carries the truth).
    let mut out = StepOutput::default();
    if recorded.len() == 1 {
        out.provider = recorded[0]["provider"].as_str().map(str::to_string);
        out.model = recorded[0]["model"].as_str().map(str::to_string);
    }
    out.output = json!({
        "rule_id": router::RULE_ID,
        "pages": plans.iter().map(|p| (p.page.to_string(), json!({
            "engine": p.engine.as_str(), "reason": p.reason,
        }))).collect::<Map<String, Value>>(),
        "runs": recorded,
        "tiebreak": tiebreak,
    });
    Ok((pages_out, out))
}

/// Runs pages on the VLM docling-serve (`pipeline = vlm`, its preset). Mirrors the page checks of
/// `ocr_with_docling` — a count that does not match the requested window fails
/// `ocr_page_mismatch` rather than mis-assigning pages.
async fn router_vlm_run(
    ctx: &Ctx,
    bytes: &bytes::Bytes,
    filename: &str,
    pages: &[u32],
    expected: u64,
) -> Result<std::collections::BTreeMap<u32, String>, StepError> {
    let Some(client) = ctx.docling_vlm.as_ref() else {
        return Err(router_unavailable(
            "the VLM docling-serve is not configured",
        ));
    };
    let first = *pages.first().expect("a run has pages");
    let last = *pages.last().expect("a run has pages");
    let _slot = ctx.heavy_slot().await;
    let r = client
        .convert(
            bytes.clone(),
            filename,
            DoclingOpts {
                do_ocr: true,
                force_ocr: true,
                ocr_engine: ctx.cfg.limits.docling_ocr_engine.clone(),
                page_range: Some((first + 1, last + 1)),
                embed_images: false,
                pipeline: Some("vlm"),
                vlm_preset: Some(ctx.cfg.docling_vlm_preset.clone()),
                include_page_images: false,
            },
        )
        .await?;
    if r.page_count == 0 && r.markdown.trim().is_empty() {
        return Ok(Default::default());
    }
    let raw = split_pages(&r.markdown);
    let want = (last - first + 1) as usize;
    if raw.len() != want {
        return Err(err(
            ErrorClass::InvalidRequest,
            "ocr_page_mismatch",
            format!(
                "docling OCR returned {} pages for a window of {want}; Convert saw {expected} \
                 (requested {pages:?})",
                raw.len(),
            ),
        ));
    }
    Ok(pages
        .iter()
        .map(|&p| {
            let text = extract_figures(&raw[(p - first) as usize], u64::MAX, 0, |_| {
                uuid::Uuid::nil()
            });
            (p, strip_image_placeholders(&text.markdown))
        })
        .collect())
}

/// Runs pages on the router's text engine (Mistral `/ocr`, whole original + page subset). Local
/// GPU, so no metering event. A page the engine did not answer fails `ocr_missing_page`.
async fn router_text_run(
    ctx: &Ctx,
    step: &ClaimedStep,
    router: &crate::pipeline::Router,
    bytes: &bytes::Bytes,
    mime: &str,
    pages: &[u32],
) -> Result<std::collections::BTreeMap<u32, String>, StepError> {
    let (_permit, client) = router.text.client.acquire().await;
    let t0 = Instant::now();
    let r = client
        .ocr_for(
            Some(step.tenant),
            OcrInput {
                bytes: bytes.clone(),
                mime: mime.to_string(),
                pages: (!mime.starts_with("image/")).then(|| pages.to_vec()),
            },
        )
        .await?;
    let latency = t0.elapsed();
    // The text engine is local GPU, but it is still a provider call with a usage event
    // (`local_gpu`, cost 0) — the same record the provider path makes.
    record_paid(
        ctx,
        step,
        meter(&router.text, Capability::Ocr, r.usage, latency),
    )
    .await;
    let mut got: std::collections::BTreeMap<u32, String> =
        r.pages.into_iter().map(|p| (p.index, p.markdown)).collect();
    let missing: Vec<u32> = pages
        .iter()
        .copied()
        .filter(|p| !got.contains_key(p))
        .collect();
    if !missing.is_empty() {
        return Err(err(
            ErrorClass::InvalidRequest,
            "ocr_missing_page",
            format!("the text OCR engine returned no text for requested pages {missing:?}"),
        ));
    }
    got.retain(|p, _| pages.contains(p));
    Ok(got)
}

/// One closed-set vision question about an ambiguous page of the batch.
struct TieBreakAnswer {
    label: String,
    /// `None` when the answer is outside the closed set (the rule table stands).
    engine: Option<crate::pipeline::router::Engine>,
}

async fn tiebreak_batch(
    ctx: &Ctx,
    router: &crate::pipeline::Router,
    bytes: &bytes::Bytes,
    mime: &str,
    page: u32,
) -> Result<Option<TieBreakAnswer>, StepError> {
    use sha2::{Digest, Sha256};

    let (Some(vision), Some(docling)) = (router.vision.as_ref(), ctx.docling_vlm.as_ref()) else {
        return Ok(None);
    };
    if !router.tiebreak_allowed() {
        return Ok(None);
    }
    let image = {
        let _slot = ctx.heavy_slot().await;
        docling
            .page_image(bytes.clone(), ocr_filename(mime), page + 1)
            .await?
    };
    let key: [u8; 32] = {
        let mut h = Sha256::new();
        h.update(&image.0);
        h.update(super::router::TIEBREAK_PROMPT.as_bytes());
        h.update(vision.model.as_bytes());
        let d = h.finalize();
        let mut k = [0u8; 32];
        k.copy_from_slice(&d);
        k
    };
    if let Some(engine) = router.cached(&key) {
        return Ok(Some(TieBreakAnswer {
            label: "cached".to_string(),
            engine: Some(engine),
        }));
    }
    let (_permit, client) = vision.client.acquire().await;
    let answer = match client
        .ask_for(
            None,
            &image.0,
            &image.1,
            super::router::TIEBREAK_PROMPT,
            super::router::TIEBREAK_MAX_TOKENS,
        )
        .await
    {
        Ok((answer, _usage)) => answer,
        Err(e) => {
            router.tiebreak_failed();
            return Err(e.into());
        }
    };
    router.tiebreak_succeeded();
    let engine = super::router::tiebreak_engine(&answer);
    if let Some(engine) = engine {
        router.remember(key, engine);
    }
    Ok(Some(TieBreakAnswer {
        label: answer,
        engine,
    }))
}

async fn ocr_with_docling(
    ctx: &Ctx,
    step: &ClaimedStep,
    input: &OcrStep,
    key: &str,
) -> Result<(std::collections::BTreeMap<u32, String>, StepOutput), StepError> {
    let job = load_job(ctx, step).await?;
    let expected = job
        .meta
        .get("pages")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            err(
                ErrorClass::InvalidRequest,
                "invalid_input",
                "the job has no page count from Convert (meta.pages)",
            )
        })?;
    // The step's pages as one window (Convert enqueues contiguous batches); an image is a
    // single page, converted whole.
    let first = *input.pages.iter().min().expect("checked non-empty");
    let last = *input.pages.iter().max().expect("checked non-empty");
    let window = (!input.mime.starts_with("image/")).then_some((first + 1, last + 1));
    let _slot = ctx.heavy_slot().await;
    let bytes = ctx
        .storage
        .get_bytes(key, ctx.cfg.limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(key))?;
    let mut opts = DoclingOpts {
        do_ocr: true,
        force_ocr: true,
        ocr_engine: input
            .ocr_engine
            .clone()
            .unwrap_or_else(|| ctx.cfg.limits.docling_ocr_engine.clone()),
        page_range: window,
        // Only the text is wanted: no page scans base64'd into the answer.
        embed_images: false,
        pipeline: None,
        vlm_preset: None,
        include_page_images: false,
    };
    let wants_vlm = input.engine.as_str() == "docling-vlm";
    let vlm = wants_vlm.then_some(ctx.docling_vlm.as_ref()).flatten();
    // A step planned as `docling-vlm` whose VLM client is gone (a rolling deploy, or a config
    // change between Convert and OcrPages) must NOT quietly run easyocr in the sidecar: that is
    // the fallback #26 removed, and it OOM-kills the container that serves Convert for every job.
    // Retryable, so the next pod carrying the VLM config can finish it.
    if wants_vlm && vlm.is_none() {
        return Err(err(
            ErrorClass::Retryable,
            "convert_unavailable",
            "this OcrPages step was planned for the VLM docling-serve, but no \
             STRATA_INGEST_DOCLING_VLM_URL is configured on this pod; it is not re-run on the \
             in-pod sidecar",
        ));
    }
    let mut out = StepOutput {
        provider: Some(
            if vlm.is_some() {
                "docling-vlm"
            } else {
                "docling-cpu"
            }
            .into(),
        ),
        ..StepOutput::default()
    };
    if vlm.is_some() {
        // A granite-docling v2 conversion: docling's `vlm` pipeline with its preset. The pool is
        // already do_ocr/force_ocr by construction; the preset replaces easyocr.
        opts.pipeline = Some("vlm");
        opts.vlm_preset = Some(ctx.cfg.docling_vlm_preset.clone());
        out.model = Some(ctx.cfg.docling_vlm_preset.clone());
    }
    let filename = ocr_filename(&input.mime);
    // A VLM failure stays the VLM's: it is never re-run on the in-pod sidecar. Measured
    // 2026-12-09 on that image: one 3-page force-OCR easyocr conversion peaks at 5.9 GiB
    // (7.8 GiB on a repeat) against the sidecar's 3 Gi limit, and docling-serve abandons a
    // synchronized conversion after 120 s (an 8-page batch never finished). The fallback
    // therefore OOM-killed the sidecar on every attempt - taking Convert for every job down
    // with it. A retryable failure is retried against the VLM by the queue.
    let r = match vlm {
        Some(client) => client.convert(bytes, filename, opts).await,
        None => ctx.docling.convert(bytes, filename, opts).await,
    };
    let r = match r {
        Ok(r) => r,
        // OCR found no text anywhere: nothing overrides Convert's pages.
        Err(e) if e.code == "empty_conversion" => {
            tracing::info!(job = %step.job_id, "docling OCR produced no text");
            return Ok((Default::default(), out));
        }
        Err(e) => return Err(e),
    };
    // A window past the document's last page (or a blank one) converts to zero pages, which is
    // the same outcome as `empty_conversion`: nothing overrides Convert's pages.
    if r.page_count == 0 && r.markdown.trim().is_empty() {
        tracing::info!(job = %step.job_id, "docling OCR produced no text");
        return Ok((Default::default(), out));
    }
    let raw = split_pages(&r.markdown);
    // Pages of the window, or of the whole input (an image).
    let (offset, want) = match window {
        Some((a, b)) => (first, u64::from(b - a + 1)),
        None => (0, expected),
    };
    let in_doc = u64::from(last) < expected;
    let bad = input
        .pages
        .iter()
        .find(|&&p| (p - offset) as usize >= raw.len());
    if raw.len() as u64 != want || bad.is_some() || !in_doc {
        return Err(err(
            ErrorClass::InvalidRequest,
            "ocr_page_mismatch",
            format!(
                "docling OCR returned {} pages for a window of {want}; Convert saw {expected} \
                 (requested {:?})",
                raw.len(),
                input.pages
            ),
        ));
    }
    let pages = input
        .pages
        .iter()
        .map(|&p| {
            // A page scan left in the text (placeholder or image) is not OCR text.
            let text = extract_figures(&raw[(p - offset) as usize], u64::MAX, 0, |_| {
                uuid::Uuid::nil()
            });
            (p, strip_image_placeholders(&text.markdown))
        })
        .collect();
    Ok((pages, out))
}

/// `md` without docling's `<!-- image -->` picture placeholder lines (OCR text only).
fn strip_image_placeholders(md: &str) -> String {
    md.lines()
        .filter(|l| l.trim() != "<!-- image -->")
        .collect::<Vec<_>>()
        .join("\n")
        .trim_end()
        .to_string()
}

/// The filename docling sees for an OCR input (docling picks its format from the extension).
fn ocr_filename(mime: &str) -> &'static str {
    match mime {
        "image/png" => "document.png",
        "image/jpeg" => "document.jpg",
        "image/tiff" => "document.tiff",
        "image/bmp" => "document.bmp",
        "image/webp" => "document.webp",
        "image/gif" => "document.gif",
        _ => "document.pdf",
    }
}

// ---------------------------------------------------------------------------------------------
// Caption

/// A Caption that Convert marked `skip` (captions disabled, or no vision provider) ends
/// `skipped` with `{"skipped": reason}`. A vision call refused with a non-retryable class also
/// ends `skipped`, with `{"skipped": "caption_failed", "asset_id", "error"}`: the job goes on and
/// the figure keeps its bare link (rulings R40). A Retryable failure is returned; once the step's
/// budget is used up `steps::fail` skips it the same way (as it does a step/slot-wait timeout or
/// an expired lease on the last attempt). Otherwise: the asset's bytes (key and mime from its
/// `ingest_assets` row; no row → `asset_missing`) go to the vision provider and the caption is
/// written to `ingest_assets.caption` (fenced). Records provider, model, usage (tokens), cost.
/// An answer that is a refusal ("I'm sorry, but I cannot assist with that.", see
/// [`vision::is_refusal`]) is never stored as the caption: the step ends `skipped` with
/// `{"skipped": "caption_refused", "asset_id"}` (provider, model and usage kept; the call was paid,
/// so it is metered like any other) and
/// the figure keeps its bare link (R40).
async fn caption(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    if let Some(reason) = step.input.get("skip").and_then(Value::as_str) {
        return Ok((
            StepOutput {
                output: json!({ "skipped": reason }),
                skipped: true,
                ..StepOutput::default()
            },
            vec![],
        ));
    }
    #[derive(Deserialize)]
    struct Input {
        asset_id: uuid::Uuid,
    }
    let Input { asset_id } = step_input(step)?;
    let Some(pcfg) = ctx
        .providers
        .vision(step.tenant, Some(step.job_id))
        .await
        .map_err(resolve_err)?
    else {
        return Err(not_configured(Capability::Vision, "Caption"));
    };
    let asset_missing = || {
        err(
            ErrorClass::InvalidRequest,
            "asset_missing",
            format!("the job has no asset {asset_id}"),
        )
    };
    let (key, mime) = assets::key_and_mime(&ctx.pool, step.job_id, asset_id)
        .await
        .map_err(internal)?
        .ok_or_else(asset_missing)?;
    let bytes = ctx
        .storage
        .get_bytes(&key, ctx.cfg.limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(&key))?;
    let (called, latency) = {
        let (_permit, client) = pcfg.client.acquire().await;
        let t0 = Instant::now();
        let r = client.caption_for(Some(step.tenant), &bytes, &mime).await;
        (r, t0.elapsed())
    };
    let (text, usage) = match called {
        Ok(r) => {
            // Paid (a refusal too): recorded now, whatever happens to the step after this.
            record_paid(ctx, step, meter(&pcfg, Capability::Vision, r.1, latency)).await;
            r
        }
        Err(e) => {
            let e = StepError::from(e);
            // A caption is optional enrichment (rulings R40): a provider refusal skips this
            // figure, which keeps its bare `![](asset:…)` link, instead of failing the whole
            // document. A Retryable failure is skipped by `steps::fail` once the budget is used.
            if e.class != ErrorClass::Retryable {
                tracing::warn!(
                    job = %step.job_id,
                    %asset_id,
                    code = %e.code,
                    class = e.class.as_str(),
                    attempt = step.attempt,
                    error = %e.message,
                    "caption failed; figure left uncaptioned"
                );
                return Ok((
                    StepOutput {
                        output: json!({
                            "skipped": "caption_failed", "asset_id": asset_id, "error": e,
                        }),
                        provider: Some(pcfg.dialect.clone()),
                        model: Some(pcfg.model.clone()),
                        skipped: true,
                        ..StepOutput::default()
                    },
                    vec![],
                ));
            }
            return Err(e);
        }
    };
    if vision::is_refusal(&text) {
        tracing::warn!(
            job = %step.job_id,
            %asset_id,
            attempt = step.attempt,
            chars = text.chars().count(),
            "vision provider refused to caption; figure left uncaptioned"
        );
        return Ok((
            StepOutput {
                output: json!({ "skipped": "caption_refused", "asset_id": asset_id }),
                provider: Some(pcfg.dialect.clone()),
                model: Some(pcfg.model.clone()),
                usage: usage
                    .units
                    .is_some()
                    .then(|| serde_json::to_value(usage).expect("Usage serializes")),
                skipped: true,
                ..StepOutput::default()
            },
            vec![],
        ));
    }
    assets::set_caption(&ctx.pool, step, asset_id, &text)
        .await
        .map_err(|e| match e {
            IngestError::NotFound => asset_missing(),
            e => internal(e),
        })?;
    let mut out = metered(&pcfg, usage);
    out.output = json!({ "asset_id": asset_id, "chars": text.chars().count() });
    Ok((out, vec![]))
}

// ---------------------------------------------------------------------------------------------
// TranscribeSegment

/// Transcribes one audio segment (`segment_key`, under the job's `audio/` prefix) with the job's
/// `options.language` hint, shifts every segment by `offset_s` and writes
/// `{"segments": [{start_s, end_s, text}], "duration_s", "offset_s"}` to the artefact
/// `transcript/{step key}.json`. Records provider, model, usage (seconds), cost.
async fn transcribe_segment(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    #[derive(Deserialize)]
    struct Input {
        offset_s: f64,
        segment_key: String,
    }
    let Input {
        offset_s,
        segment_key,
    } = step_input(step)?;
    let prefix = format!("{}/{}/audio/", step.tenant, step.job_id);
    if !segment_key.starts_with(&prefix) || !(offset_s.is_finite() && offset_s >= 0.0) {
        return Err(err(
            ErrorClass::InvalidRequest,
            "invalid_input",
            format!("segment {segment_key:?} at {offset_s} s is not this job's audio"),
        ));
    }
    let Some(pcfg) = ctx
        .providers
        .transcribe(step.tenant, Some(step.job_id))
        .await
        .map_err(resolve_err)?
    else {
        return Err(not_configured(Capability::Transcribe, "TranscribeSegment"));
    };
    let job = load_job(ctx, step).await?;
    let language = job
        .options
        .get("language")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string);
    let bytes = ctx
        .storage
        .get_bytes(&segment_key, ctx.cfg.limits.max_upload_bytes)
        .await
        .map_err(|e| e.step_error(&segment_key))?;
    let filename = segment_key.rsplit('/').next().unwrap_or("segment.mp3");
    let (t, latency) = {
        let (_permit, client) = pcfg.client.acquire().await;
        let t0 = Instant::now();
        let r = client
            .transcribe_for(Some(step.tenant), bytes, filename, language.as_deref())
            .await?;
        (r, t0.elapsed())
    };
    // Paid: recorded now, whatever happens to the step after this.
    record_paid(
        ctx,
        step,
        meter(&pcfg, Capability::Transcribe, t.usage, latency),
    )
    .await;
    let segments: Vec<Value> = t
        .segments
        .iter()
        .map(|s| {
            json!({
                "start_s": s.start_s + offset_s,
                "end_s": s.end_s + offset_s,
                "text": s.text,
            })
        })
        .collect();
    let tkey = transcript_artifact(&step.key);
    put_json_artifact(
        ctx,
        step,
        &tkey,
        &json!({ "segments": segments, "duration_s": t.duration_s, "offset_s": offset_s }),
    )
    .await?;
    let mut out = metered(&pcfg, t.usage);
    out.output = json!({
        "transcript_key": tkey, "segments": segments.len(), "offset_s": offset_s,
        "language": language,
    });
    Ok((out, vec![]))
}

// ---------------------------------------------------------------------------------------------
// Bundle

/// Builds the markdown bundle (`pipeline::bundle`) from the job's artefacts (`ingest_artifacts`)
/// and writes it to the artefact `bundle.md`, then enqueues Deliver with `{bundle_key, title}`:
/// - `{"convert_key"}` (documents, images): `convert.json`'s pages; the OCR text of every
///   completed OcrPages step (`ocr/{key}.json`); the captions of the figures the assembled pages
///   actually reference (`ingest_assets`; a placeholder without a row is dropped as an orphan).
/// - `{"transcript_keys"}` (audio/video): the transcript segments, in key order.
///
/// Title: the scraped page's `meta.title`, else the upload's filename without its extension. A
/// bundle with no content besides anchors/headers/title fails `empty_bundle`, one over
/// `MAX_BUNDLE_BYTES` fails `bundle_too_large` (both terminal; nothing stored or delivered).
async fn bundle(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    #[derive(Deserialize)]
    struct Input {
        #[serde(default)]
        convert_key: Option<String>,
        #[serde(default)]
        transcript_keys: Option<Vec<String>>,
    }
    let input: Input = step_input(step)?;
    let job = load_job(ctx, step).await?;
    let job_id = step.job_id;
    let title = job_title(&job);
    let mut b = BundleInput {
        title: title.clone(),
        ..BundleInput::default()
    };
    let mut ocr_pages: Vec<u32> = Vec::new();
    let mut segments = 0usize;
    match (input.convert_key, input.transcript_keys) {
        (Some(ckey), None) => {
            #[derive(Deserialize)]
            struct Converted {
                pages: Vec<String>,
            }
            let c: Converted = read_json(ctx, step, &ckey).await?;
            b.pages = c.pages;
            for key in steps::completed_keys(&ctx.pool, job_id, StepKind::OcrPages)
                .await
                .map_err(internal)?
            {
                let okey = ocr_artifact(&key);
                let pages: std::collections::BTreeMap<String, String> =
                    read_json(ctx, step, &okey).await?;
                for (page, md) in pages {
                    let page: u32 = page.parse().map_err(|_| {
                        err(
                            ErrorClass::InvalidRequest,
                            "invalid_input",
                            format!("{okey}: page key {page:?} is not a page index"),
                        )
                    })?;
                    b.ocr.insert(page, md);
                }
            }
            ocr_pages = b.ocr.keys().copied().collect();
        }
        (None, Some(keys)) => {
            #[derive(Deserialize)]
            struct Transcribed {
                segments: Vec<Segment>,
            }
            let mut all = Vec::new();
            for key in &keys {
                let t: Transcribed = read_json(ctx, step, key).await?;
                all.extend(t.segments);
            }
            segments = all.len();
            b.transcript = Some(all);
        }
        _ => {
            return Err(err(
                ErrorClass::InvalidRequest,
                "invalid_input",
                "bundle input needs exactly one of `convert_key` and `transcript_keys`",
            ));
        }
    }
    let refs = figure_refs(&b);
    b.captions = assets::captions(&ctx.pool, job_id, &refs)
        .await
        .map_err(internal)?;
    let orphans = refs.len() - b.captions.len();
    if !has_content(&b) {
        return Err(err(
            ErrorClass::InvalidRequest,
            "empty_bundle",
            "the job produced no text and no figures: nothing to deliver",
        ));
    }
    let md = build_bundle(&b);
    let bytes = md.len();
    // This bounds the markdown. Deliver's JSON body (`{text, source, title}`, escaped) can still
    // exceed strata's 16 MiB body cap for a bundle just under it; `StrataClient::deliver`
    // re-checks the serialised body and fails that terminally as `payload_too_large`.
    if bytes as u64 > MAX_BUNDLE_BYTES {
        return Err(err(
            ErrorClass::InvalidRequest,
            "bundle_too_large",
            format!("the bundle is {bytes} bytes; strata accepts at most {MAX_BUNDLE_BYTES}"),
        ));
    }
    let bkey = BUNDLE_ARTIFACT;
    artifacts::put(&ctx.pool, step, bkey, &md)
        .await
        .map_err(internal)?;
    Ok((
        done(json!({
            "bundle_key": bkey,
            "bytes": bytes,
            "pages": b.pages.len(),
            "ocr_pages": ocr_pages,
            "segments": segments,
            "figures": b.captions.len(),
            "orphans": orphans,
        })),
        vec![(
            StepKind::Deliver,
            String::new(),
            json!({ "bundle_key": bkey, "title": title }),
        )],
    ))
}

/// The bundle's title: `meta.title` (a URL job's page title), else the upload's filename without
/// its extension; single-line. `None` when neither gives one.
fn job_title(job: &Job) -> Option<String> {
    let clean = |s: &str| {
        let t = s.split_whitespace().collect::<Vec<_>>().join(" ");
        (!t.is_empty()).then_some(t)
    };
    if let Some(t) = job
        .meta
        .get("title")
        .and_then(Value::as_str)
        .and_then(clean)
    {
        return Some(t);
    }
    match source(job) {
        Ok(Source::Upload {
            filename: Some(f), ..
        }) => {
            let name = f.rsplit(['/', '\\']).next().unwrap_or(&f);
            let stem = match name.rsplit_once('.') {
                Some((stem, _)) if !stem.trim().is_empty() => stem,
                _ => name,
            };
            clean(stem)
        }
        _ => None,
    }
}

/// Artefact `key` of the step's job; never written → terminal `artifact_missing`. Artefacts are
/// read by `(job, key)`, so a step input can never name another job's artefact.
async fn read_artifact(ctx: &Ctx, step: &ClaimedStep, key: &str) -> Result<String, StepError> {
    artifacts::get(&ctx.pool, step.job_id, key)
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            err(
                ErrorClass::InvalidRequest,
                "artifact_missing",
                format!("the job has no artefact {key:?}"),
            )
        })
}

async fn read_json<T: serde::de::DeserializeOwned>(
    ctx: &Ctx,
    step: &ClaimedStep,
    key: &str,
) -> Result<T, StepError> {
    let body = read_artifact(ctx, step, key).await?;
    serde_json::from_str(&body).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_artefact",
            format!("{key}: {e}"),
        )
    })
}

// ---------------------------------------------------------------------------------------------
// Deliver

/// Sends the input's artefact (`bundle.md`, or a structured-source record) to strata (`POST
/// /api/stores/{store}/documents`, one attempt per run) with `source` = the input's own label (a
/// record), else the upload's filename or the URL job's final URL (cut to `MAX_SOURCE_CHARS`), the
/// input's title, the job's `meta.source_id` / `meta.source_run` (a copy's own
/// `knowledge.source_run` first) and the input's metadata (a re-ingest copy's source-document
/// fields — input `knowledge`, else `meta.knowledge` — carried as well), the job's `meta`
/// `topic_keys` / `supersedes` / `provenance` (`crate::doc_fields`; a copy's own win), then appends the returned
/// `document_id` to the job (fenced, once). strata answering `existing` is success: the output says
/// `skipped_duplicate: true` unless this job had already recorded that document (a retry after a
/// delivery that went through). The job then completes through `complete_and_enqueue` (R2).
async fn deliver(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    #[derive(Deserialize)]
    struct Input {
        bundle_key: String,
        #[serde(default)]
        title: Option<String>,
        /// A structured-source record's own `source` label (else [`delivery_source`]).
        #[serde(default)]
        source: Option<String>,
        /// A structured-source record's strata metadata.
        #[serde(default)]
        metadata: Option<Value>,
        /// A structured-source record's name at the source (`source.config.key_field`).
        #[serde(default)]
        item_key: Option<String>,
        /// A re-ingest copy's record: its source document's fields (`reingest`).
        #[serde(default)]
        knowledge: Option<Value>,
    }
    let Input {
        bundle_key,
        title,
        source,
        metadata,
        item_key,
        knowledge,
    } = step_input(step)?;
    let job = load_job(ctx, step).await?;
    let text = read_artifact(ctx, step, &bundle_key).await?;
    let source = match source {
        Some(s) => super::bundle::truncate_chars(&s, MAX_SOURCE_CHARS).to_string(),
        None => delivery_source(&job)?,
    };
    // A re-ingest copy's file job carries its source document's fields in `meta.knowledge`.
    let knowledge = knowledge.or_else(|| job.meta.get(crate::reingest::KNOWLEDGE_META).cloned());
    // The caller's topic_keys / supersedes / provenance (job `meta`); a copy's own win.
    let knowledge = crate::doc_fields::with_job_fields(&job.meta, knowledge);
    // A page of an event joins the source's current run, and never the one its options come from: a
    // caller that deletes the documents of all other runs must not delete it.
    let scope = Scope::of(&job);
    let event = scope.filter(|_| job.source["event"] == true);
    let mut run = match event {
        Some(scope) => jobs::latest_run(&ctx.pool, scope).await,
        None => jobs::run_of(&ctx.pool, &job).await,
    }
    .map_err(internal)?;
    // The page of a url job (`compare`), else a record's own key, else a copied document's.
    let page: Option<Pending> = job
        .meta
        .get("item")
        .and_then(|v| Pending::deserialize(v).ok());
    let item_key = page
        .as_ref()
        .map(|p| p.item_key.as_str())
        .or(item_key.as_deref())
        .or_else(|| knowledge.as_ref()?.get("item_key")?.as_str());
    let sync = scope.zip(page.as_ref());
    // Held until the page is delivered and recorded, or the step ends in an error.
    let _last_word = match sync {
        Some((scope, page)) => Some(
            source_items::lock_page(&ctx.pool, scope, &page.item_key)
                .await
                .map_err(internal)?,
        ),
        None => None,
    };
    if let (Some((scope, page)), None, Some(own)) = (sync, event, &run)
        && let Some(later) = source_items::later_run(&ctx.pool, scope, &page.item_key, own)
            .await
            .map_err(internal)?
    {
        run = Some(later);
    }
    // A copy keeps its source document's run (`knowledge.source_run`), else the job's.
    let copied_run = knowledge
        .as_ref()
        .and_then(|k| k.get("source_run"))
        .and_then(Value::as_str);
    let origin = Origin {
        source_id: job.meta.get("source_id").and_then(Value::as_str),
        source_run: copied_run.or(run.as_ref().map(|r| r.name.as_str())),
        item_key,
        metadata: metadata.as_ref(),
        knowledge: knowledge.as_ref(),
    };
    if let Some((scope, page)) = sync
        && let Some(newer) = source_items::superseded(&ctx.pool, scope, page)
            .await
            .map_err(internal)?
    {
        let document = match newer {
            Newer::Delivered(id) => {
                rejoin(ctx, &job, (scope, page), id, run.as_ref(), &source, &origin).await?
            }
            Newer::Removed => None,
        };
        if let Some(id) = document {
            steps::append_document_id(&ctx.pool, step, id)
                .await
                .map_err(internal)?;
        }
        if document.is_some() || newer == Newer::Removed {
            let out = json!({ "superseded": true, "document_id": document, "source": source });
            return Ok((done(out), vec![]));
        }
    }
    let known = match sync {
        Some((scope, page)) => source_items::touch(&ctx.pool, scope, &page.item_key)
            .await
            .map_err(internal)?,
        None => false,
    };
    let d = ctx
        .strata
        .deliver(
            job.tenant,
            job.store_id,
            &text,
            &source,
            title.as_deref(),
            &origin,
        )
        .await?;
    // Known gap: when an earlier attempt's delivery went through but its lease was lost before
    // `append_document_id` committed, strata now answers `existing` for this job's own document
    // and it is labelled `skipped_duplicate`. The id is still recorded exactly once.
    let ours = job.document_ids.contains(&d.document_id);
    steps::append_document_id(&ctx.pool, step, d.document_id)
        .await
        .map_err(internal)?;
    if let Some((scope, page)) = sync {
        let (title, options) = (title.as_deref(), &job.options);
        let id = d.document_id;
        let delivery = Delivery {
            title,
            options,
            document: id,
            known,
            run: run.as_ref().filter(|_| copied_run.is_none()),
        };
        let stored = source_items::record(&ctx.pool, scope, page, delivery)
            .await
            .map_err(internal)?;
        if !stored {
            return Err(removed_meanwhile(page));
        }
    }
    Ok((
        done(json!({
            "document_id": d.document_id,
            "duplicate": d.duplicate,
            "skipped_duplicate": d.duplicate && !ours,
            "source": source,
            "bytes": text.len(),
        })),
        vec![],
    ))
}

fn removed_meanwhile(page: &Pending) -> StepError {
    err(
        ErrorClass::Retryable,
        "page_removed",
        format!("{} was removed during its delivery", page.item_key),
    )
}

/// Another run delivered a later state of `page` as `document`. The page is of `run` all the same,
/// whose caller may delete every document that does not carry it: the later text is delivered again
/// with this run. Returns its document. `None` when that text is lost (its jobs were deleted): then
/// this run's own state is to be delivered.
async fn rejoin(
    ctx: &Ctx,
    job: &Job,
    (scope, page): (Scope<'_>, &Pending),
    document: uuid::Uuid,
    run: Option<&Run>,
    source: &str,
    origin: &Origin<'_>,
) -> Result<Option<uuid::Uuid>, StepError> {
    let key = &page.item_key;
    let item = source_items::by_key(&ctx.pool, scope, key)
        .await
        .map_err(internal)?
        .ok_or_else(|| removed_meanwhile(page))?;
    let Some(run) = run.filter(|r| item.source_run.as_ref() != Some(&r.name)) else {
        return Ok(Some(document));
    };
    let holder = source_items::holder(&ctx.pool, scope, &item, document, BUNDLE_ARTIFACT)
        .await
        .map_err(internal)?;
    let text = match holder {
        Some(job) => artifacts::get(&ctx.pool, job, BUNDLE_ARTIFACT)
            .await
            .map_err(internal)?,
        None => None,
    };
    let Some(text) = text else {
        source_items::give_way(&ctx.pool, scope, page)
            .await
            .map_err(internal)?;
        return Ok(None);
    };
    if !source_items::touch(&ctx.pool, scope, key)
        .await
        .map_err(internal)?
    {
        return Err(removed_meanwhile(page));
    }
    let title = item.title.as_deref();
    let d = ctx
        .strata
        .deliver(job.tenant, job.store_id, &text, source, title, origin)
        .await?;
    if !source_items::join_run(&ctx.pool, scope, key, d.document_id, run)
        .await
        .map_err(internal)?
    {
        return Err(removed_meanwhile(page));
    }
    Ok(Some(d.document_id))
}

/// strata's `source`: the upload's filename (`upload:{job id}` without one) or the URL job's final
/// URL (its requested URL before Acquire recorded one), at most `MAX_SOURCE_CHARS` chars.
fn delivery_source(job: &Job) -> Result<String, StepError> {
    let nonempty = |s: &str| (!s.trim().is_empty()).then(|| s.trim().to_string());
    let s = match source(job)? {
        Source::Upload { filename, .. } => filename
            .as_deref()
            .and_then(nonempty)
            .unwrap_or_else(|| format!("upload:{}", job.id)),
        Source::Api { url }
        | Source::Datatable { url }
        | Source::Crawl { url }
        | Source::Sitemap { url } => url,
        Source::Url { url, .. } => job
            .meta
            .get("final_url")
            .and_then(Value::as_str)
            .and_then(nonempty)
            .unwrap_or(url),
    };
    Ok(super::bundle::truncate_chars(&s, MAX_SOURCE_CHARS).to_string())
}

/// A provider step's stored metering: provider (dialect) and model always; usage and cost only
/// when the provider reported units (unknown is null, never 0).
fn metered<T>(pcfg: &Resolved<T>, usage: Usage) -> StepOutput {
    StepOutput {
        provider: Some(pcfg.dialect.clone()),
        model: Some(pcfg.model.clone()),
        usage: usage
            .units
            .is_some()
            .then(|| serde_json::to_value(usage).expect("Usage serializes")),
        cost_micros: usage.cost_micros(pcfg.price_micros_per_unit),
        ..StepOutput::default()
    }
}

/// The billing view of a provider call that returned after `latency` (`metering::Meter`); `None`
/// when the endpoint meters the call itself.
fn meter<T>(pcfg: &Resolved<T>, cap: Capability, usage: Usage, latency: Duration) -> Option<Meter> {
    (!pcfg.metered_upstream).then(|| Meter {
        capability: cap,
        provider: pcfg.billing_provider.clone(),
        model: pcfg.model.clone(),
        funding: pcfg.funding,
        usage,
        cost_micros: usage.cost_micros(pcfg.price_micros_per_unit),
        latency_ms: u64::try_from(latency.as_millis()).unwrap_or(u64::MAX),
        at: chrono::Utc::now(),
    })
}

/// Records a paid provider call's cost event (`metering::record_with_retry`: its own
/// transaction, a few tries over about a second). Never fails the step: the provider was already
/// paid, and a retry would call (and pay) it again. The meter is parked in `ctx.unrecorded`
/// BEFORE the first try and taken back only once a try succeeded, so a run aborted mid-retry
/// (shutdown grace, step deadline, lost lease) is still settled by the worker. When every try
/// failed it stays parked: the worker writes it in the completion transaction, or tries once more
/// and logs it as lost when the step does not complete. `None`: nothing to record ([`meter`]).
async fn record_paid(ctx: &Ctx, step: &ClaimedStep, m: Option<Meter>) {
    let Some(m) = m else { return };
    ctx.unrecorded.put(step, m.clone());
    match crate::metering::record_with_retry(&ctx.pool, step, &m).await {
        Ok(()) => {
            ctx.unrecorded.take(step);
        }
        Err(e) => tracing::error!(
            job = %step.job_id,
            step = step.id,
            attempt = step.attempt,
            error = %e,
            "recording a paid provider call failed; it is written with the step's result instead"
        ),
    }
}

fn step_input<T: serde::de::DeserializeOwned>(step: &ClaimedStep) -> Result<T, StepError> {
    serde_json::from_value(step.input.clone()).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_input",
            format!("{} input: {e}", step.kind.as_str()),
        )
    })
}

// ---------------------------------------------------------------------------------------------
// helpers

async fn load_job(ctx: &Ctx, step: &ClaimedStep) -> Result<Job, StepError> {
    jobs::job(&ctx.pool, step.tenant, step.job_id)
        .await
        .map_err(internal)
}

fn source(job: &Job) -> Result<Source, StepError> {
    serde_json::from_value(job.source.clone()).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_source",
            format!(
                "job source is not an upload, url, api, datatable, crawl or sitemap source: {e}"
            ),
        )
    })
}

fn done(output: Value) -> StepOutput {
    StepOutput {
        output,
        ..StepOutput::default()
    }
}

fn err(class: ErrorClass, code: &str, message: impl Into<String>) -> StepError {
    StepError {
        class,
        code: code.to_string(),
        message: message.into(),
        provider: None,
        retry_after_s: None,
    }
}

fn too_large(size: u64, max: u64) -> StepError {
    err(
        ErrorClass::InvalidRequest,
        "too_large",
        format!("the original holds {size}+ bytes; the limit is {max}"),
    )
}

/// A DB (or other internal) failure: retryable. `LeaseLost` keeps its own code so the logs say
/// why; the worker's `fail` is then refused and the result dropped.
/// The step needs `cap` and the job's tenant has none (no registration and no dev default):
/// terminal, the job fails with a code the tenant can act on.
/// A router step reached with no router (or no VLM engine) configured: a deployment bug, terminal.
fn router_unavailable(message: &str) -> StepError {
    err(
        ErrorClass::InvalidRequest,
        "router_unavailable",
        message.to_string(),
    )
}

fn not_configured(cap: Capability, step: &str) -> StepError {
    err(
        ErrorClass::InvalidRequest,
        "provider_not_configured",
        format!(
            "the {step} step needs a {cap} provider and none is configured for this tenant; \
             register one with PUT /api/tenant/providers"
        ),
    )
}

/// A provider resolution failure: a stored registration this deployment refuses (its host, or a
/// missing STRATA_INGEST_PROVIDER_KEY) is terminal with its own code; anything else (the DB) is
/// retried.
fn resolve_err(e: IngestError) -> StepError {
    match e {
        IngestError::ProviderRejected { code, message } => {
            err(ErrorClass::InvalidRequest, code, message)
        }
        e @ IngestError::ProviderKeyUnavailable(_) => {
            err(ErrorClass::InvalidRequest, e.code(), e.to_string())
        }
        e => internal(e),
    }
}

fn internal(e: IngestError) -> StepError {
    let code = match e {
        IngestError::LeaseLost { .. } => "lease_lost",
        _ => "internal",
    };
    err(ErrorClass::Retryable, code, e.to_string())
}
