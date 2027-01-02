//! A source event (`api::source_events`): the origin named pages that changed or went. Its job has
//! kind `events` and the steps of a crawl's: Discover creates one url child per page, Retract
//! removes the pages that proved to be gone.
//!
//! - The event only says where to look. Every page is read at the origin, whether it was announced
//!   as changed or as removed, and only a 404 / 410 there removes it.
//! - Which of two runs has the newer state of a page is decided by when each asked the origin for
//!   it, not by the order of events or deliveries (`source_items::superseded`).
//! - A 404 is believed from the reader that read the page before: without a credential both times,
//!   or with one both times when the event announced the removal and no second walk claims the page.
//! - Too many removals are held as in a sync, but counted over all recent events of the source
//!   (`source_events::weigh_removals`). An event cannot accept them itself; a sync can.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::Ctx;
use super::discover::{HostCheck, child_id, page_host};
use super::retract::{Removal, remove_pages};
use super::steps::StepResult;
use crate::db::jobs::{self, Job, NewChild};
use crate::db::source_items::{self, Scope};
use crate::db::steps::{self, ClaimedStep, StepKind, StepOutput};
use crate::db::{source_events, source_events::Weighed};
use crate::error::{IngestError, StepError};
use crate::providers::ErrorClass;

/// `source.kind` of an event's job.
pub const KIND: &str = "events";
/// The job's `meta` key of the pages Discover did not ask for.
pub const SKIPPED_META: &str = "skipped";

/// The `source` of an event's job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSource {
    pub kind: String,
    pub event_id: String,
    pub items: Vec<EventItem>,
    /// Named, but not of this source.
    pub refused: Vec<Refused>,
    /// The kind of the credential that came with the event (`pipeline::site_auth`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker: Option<String>,
}

/// A page to ask the origin for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventItem {
    pub url: String,
    /// With the credential.
    pub signed: bool,
    /// Announced as removed.
    pub removed: bool,
}

/// A page the event named that is not asked for, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub url: String,
    pub reason: String,
}

fn source(parent: &Job) -> Result<EventSource, StepError> {
    EventSource::deserialize(&parent.source).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_source",
            format!("not an event: {e}"),
        )
    })
}

fn scope(parent: &Job) -> Result<Scope<'_>, StepError> {
    Scope::of(parent).ok_or_else(|| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_source",
            "an event belongs to a source".into(),
        )
    })
}

/// Discover: one child per page. It takes options and document fields from the page's newest job,
/// so an unchanged page is recognised and a changed one is built the same way; a new page takes
/// those of the source's newest walk.
pub async fn discover(ctx: &Ctx, step: &ClaimedStep, parent: &Job) -> StepResult {
    let event = source(parent)?;
    let scope = scope(parent)?;
    let urls: Vec<String> = event.items.iter().map(|i| i.url.clone()).collect();
    let like = jobs::latest_of_pages(&ctx.pool, scope, &urls)
        .await
        .map_err(internal)?;
    let walk = jobs::latest_walk(&ctx.pool, scope)
        .await
        .map_err(internal)?;
    let (mut children, mut skipped, mut unresolvable) = (vec![], vec![], vec![]);
    for item in &event.items {
        let refused = |reason: &str| Refused {
            url: item.url.clone(),
            reason: reason.into(),
        };
        match page_host(ctx, &item.url).await {
            HostCheck::Public => {}
            HostCheck::Unsafe => {
                skipped.push(refused("host_not_public"));
                continue;
            }
            HostCheck::Unresolvable(why) => {
                tracing::info!(job = %parent.id, url = %item.url, why = %why, "event page: its host does not resolve");
                unresolvable.push(refused("host_unresolvable"));
                continue;
            }
        }
        let like = like.get(&item.url).or(walk.as_ref()).cloned();
        let mut source = json!({
            "kind": "url", "url": item.url, "parent_job_id": parent.id,
            "event": true, "removed": item.removed,
        });
        if item.signed {
            source["auth"] = json!(event.auth);
            let marker = like.as_ref().and_then(|l| l.marker.clone());
            if let Some(marker) = event.marker.clone().or(marker) {
                source["marker"] = json!(marker);
            }
        }
        children.push(NewChild {
            id: child_id(parent.id, &item.url),
            source,
            like,
        });
    }
    let created = jobs::add_children(&ctx.pool, step, parent, &children, None)
        .await
        .map_err(internal)?;
    // The other pages do not wait for a name server.
    if let Some(first) = unresolvable.first()
        && step.attempt < ctx.cfg.limits.max_attempts
    {
        return Err(err(
            ErrorClass::Retryable,
            "fetch_unresolvable",
            format!("the host of {} cannot be resolved", first.url),
        ));
    }
    skipped.append(&mut unresolvable);
    if !skipped.is_empty() {
        steps::merge_job_meta(&ctx.pool, step, &json!({ SKIPPED_META: skipped }))
            .await
            .map_err(internal)?;
    }
    Ok((
        done(json!({
            "kind": KIND, "pages": children.len(), "children_created": created,
            "skipped": skipped.len(),
        })),
        vec![(StepKind::Retract, String::new(), json!({}))],
    ))
}

/// Retract: notes which pages are gone, for runs that read them before, and removes those the source
/// has, once every child has ended.
pub async fn retract(ctx: &Ctx, step: &ClaimedStep, parent: &Job) -> StepResult {
    let scope = scope(parent)?;
    source_items::note_gone(&ctx.pool, scope, parent)
        .await
        .map_err(internal)?;
    let gone = source_items::gone_for_event(&ctx.pool, scope, parent)
        .await
        .map_err(internal)?;
    let unproven = gone.iter().filter(|g| !g.proven).count();
    let observed: HashMap<&str, DateTime<Utc>> = gone
        .iter()
        .filter(|g| g.proven)
        .map(|g| (g.item_key.as_str(), g.observed_at))
        .collect();
    let mut remove: Vec<&str> = observed.keys().copied().collect();
    remove.sort_unstable();
    let max = ctx.cfg.limits.max_removal_percent;
    let Weighed {
        known,
        remove: total,
        allowed,
    } = source_events::weigh_removals(&ctx.pool, scope, parent.id, remove.len(), max)
        .await
        .map_err(internal)?;
    let mut removed = 0;
    if allowed {
        let r = remove_pages(
            ctx,
            step,
            parent,
            scope,
            &mut remove,
            Removal::Observed(&observed),
        )
        .await?;
        removed = r.removed;
        if r.unfinished {
            let next = step.key.parse::<u32>().unwrap_or(0) + 1;
            return Ok((
                done(json!({ "removed": removed, "unfinished": true })),
                vec![(StepKind::Retract, next.to_string(), step.input.clone())],
            ));
        }
    } else {
        tracing::warn!(job = %parent.id, known, remove = total, "removal held");
        let held = json!({ "held": { "known": known, "to_remove": total } });
        steps::merge_job_meta(&ctx.pool, step, &held)
            .await
            .map_err(internal)?;
    }
    Ok((
        done(json!({
            "known": known, "to_remove": remove.len(), "removed": removed,
            "held": !allowed, "unproven": unproven,
        })),
        vec![],
    ))
}

fn done(output: Value) -> StepOutput {
    StepOutput {
        output,
        ..StepOutput::default()
    }
}

fn err(class: ErrorClass, code: &str, message: String) -> StepError {
    StepError {
        class,
        code: code.to_string(),
        message,
        provider: None,
        retry_after_s: None,
    }
}

/// A DB (or other internal) failure: retryable; `LeaseLost` keeps its own code.
fn internal(e: IngestError) -> StepError {
    let code = match e {
        IngestError::LeaseLost { .. } => "lease_lost",
        _ => "internal",
    };
    err(ErrorClass::Retryable, code, e.to_string())
}
