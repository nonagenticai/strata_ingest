//! `GET|POST /api/ingest/jobs/{id}/removals`: the pages a finished crawl or sitemap left in the
//! source although it did not find them, and the caller's word that some of them go.
//!
//! Unlike `accept_removals`, which lets a new run remove whatever it then misses, an approval names
//! the pages somebody looked at. They are removed by a `remove_approved` step of the same job
//! (`pipeline::retract`), which checks each again. A page the caller has removed from strata itself
//! is approved the same way: strata confirms that it is gone, and it is forgotten here.

use std::collections::BTreeSet;

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::AppState;
use super::auth::Tenant;
use super::handlers::{bad, path_id};
use crate::db::jobs::{self, Job};
use crate::db::source_items::{Outstanding, Scope};
use crate::error::{IngestError, Result};
use crate::limits::REMOVALS_PER_REQUEST;
use crate::pipeline::retract;

/// The job, which must be a crawl or sitemap of a source.
async fn run(s: &AppState, tenant: Uuid, id: Uuid) -> Result<Job> {
    let job = jobs::job(&s.ctx.pool, tenant, id).await?;
    let walk = matches!(job.source["kind"].as_str(), Some("crawl" | "sitemap"));
    if !walk || Scope::of(&job).is_none() {
        return Err(IngestError::InvalidInput(
            "only a crawl or sitemap job with a `source_id` holds or keeps pages".into(),
        ));
    }
    Ok(job)
}

async fn outstanding(s: &AppState, job: &Job) -> Result<Vec<Outstanding>> {
    if job.status != "completed" {
        return Err(IngestError::Conflict(format!(
            "job is {}; it has a result once it is completed",
            job.status
        )));
    }
    retract::outstanding(&s.ctx.pool, job).await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListParams {
    #[serde(default)]
    after: Option<String>,
}

/// `GET /api/ingest/jobs/{id}/removals?after=` → `{job_id, newer_run, total, pages: [{item_key,
/// url, title, document_id, reason}], next}`, by `item_key`; `next` is the `after` of the next page
/// of the list. `reason`: `held`, `unclaimed` or `other_walk`. `newer_run`: an approval would be
/// refused.
pub async fn list(
    State(s): State<AppState>,
    Extension(Tenant(tenant)): Extension<Tenant>,
    id: std::result::Result<Path<Uuid>, PathRejection>,
    params: std::result::Result<Query<ListParams>, QueryRejection>,
) -> Result<Json<Value>> {
    let Query(params) = params.map_err(|e| bad(e.body_text()))?;
    let job = run(&s, tenant, path_id(id)?).await?;
    let mut pages = outstanding(&s, &job).await?;
    let total = pages.len();
    if let Some(after) = params.after {
        pages.retain(|p| p.item_key > after);
    }
    let more = pages.len() > REMOVALS_PER_REQUEST;
    pages.truncate(REMOVALS_PER_REQUEST);
    let next = pages.last().filter(|_| more).map(|p| p.item_key.clone());
    Ok(Json(json!({
        "job_id": job.id,
        "newer_run": jobs::newer_run(&s.ctx.pool, &job).await?,
        "total": total,
        "pages": pages,
        "next": next,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApproveBody {
    item_keys: BTreeSet<String>,
}

/// `POST /api/ingest/jobs/{id}/removals {item_keys}` → 202 `{job_id, status: "running",
/// to_remove}`: the job runs again until the pages are gone. All or nothing: 409 `newer_run` when
/// the source has a newer run or one that has not ended, 409 `not_held` when a page is not (or no
/// longer) held or kept by this one, 409 `conflict` when the job is not `completed`.
pub async fn approve(
    State(s): State<AppState>,
    Extension(Tenant(tenant)): Extension<Tenant>,
    id: std::result::Result<Path<Uuid>, PathRejection>,
    body: std::result::Result<Json<ApproveBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = path_id(id)?;
    let Json(ApproveBody { item_keys }) = body.map_err(|e| bad(e.body_text()))?;
    if !(1..=REMOVALS_PER_REQUEST).contains(&item_keys.len()) {
        return Err(bad(format!(
            "`item_keys` names 1 to {REMOVALS_PER_REQUEST} pages; this names {}",
            item_keys.len()
        )));
    }
    let job = run(&s, tenant, id).await?;
    if jobs::newer_run(&s.ctx.pool, &job).await? {
        return Err(IngestError::NewerRun);
    }
    let pages = outstanding(&s, &job).await?;
    let here: BTreeSet<&str> = pages.iter().map(|p| p.item_key.as_str()).collect();
    let others: Vec<&str> = item_keys
        .iter()
        .map(String::as_str)
        .filter(|k| !here.contains(k))
        .collect();
    if let Some(first) = others.first() {
        return Err(IngestError::NotHeld(format!(
            "{} of the pages are not held or kept by this run (any more), so nothing is removed; \
             the first is {first}",
            others.len()
        )));
    }
    jobs::approve_removals(&s.ctx.pool, &job, &item_keys).await?;
    let body = json!({ "job_id": id, "status": "running", "to_remove": item_keys.len() });
    Ok((StatusCode::ACCEPTED, Json(body)))
}
