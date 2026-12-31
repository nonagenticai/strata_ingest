//! The Retract step of a crawl / sitemap parent job with a `source_id` (an event's is in
//! `pipeline::events`): the end of a sync, run
//! once every child job has ended (`steps::claim_next`). It decides which known pages are gone and
//! removes them from strata by item key.
//!
//! - Gone: a page whose child was answered 404 / 410, and, after a complete walk, a page that this
//!   walk found before, did not find now, and that no other walk of the source finds.
//! - A page this walk does not claim (another walk's, one of a url job, one delivered before walks
//!   were recorded) is never absent. Discover asks for it directly now and then: 404 / 410 removes
//!   it, anything else leaves it as it is.
//! - A run whose pages gave no document at all fails (`no_documents`) and removes nothing.
//! - A run that would remove too many of the pages it knows (`Limits::max_removal_percent`, more
//!   than [`REMOVAL_ALWAYS_ALLOWED`]) is held: it removes nothing and says so in its output and in
//!   the job's `meta.held`. A run with `accept_removals` is never held.
//! - A page is forgotten only after strata confirmed. A page strata refuses does not stop the
//!   others; the step then fails, and its retry finds only what is left. Repeating it is harmless:
//!   strata answers the same for a document that is already gone.
//! - Each page is checked again, under a lock that its delivery respects, right before its removal:
//!   one that another run delivered or found meanwhile stays.
//! - A caller can approve the removal of pages that the source's newest run held or kept
//!   (`api::removals`): a further step of that run removes those of them that are still held or kept.
//! - The parent has the documents of all known pages its children did not deliver in its
//!   `document_ids`, so a caller that deletes what a run did not name deletes none of them.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use super::Ctx;
use super::events;
use super::steps::StepResult;
use crate::db::jobs::{self, Job};
use crate::db::source_items::{self, Outstanding, Scope};
use crate::db::steps::{self, ClaimedStep, StepKind, StepOutput};
use crate::error::{IngestError, StepError};
use crate::limits::REMOVAL_ALWAYS_ALLOWED;
use crate::providers::ErrorClass;

/// Pages in a row that strata may fail to remove before the step gives up until its next attempt.
const MAX_FAILURES_IN_A_ROW: usize = 3;

/// The parent's `meta` key of a run that may remove any number of pages.
pub const ACCEPT_REMOVALS_META: &str = "accept_removals";

/// The input of a step that removes pages a caller approved: their item keys.
pub const APPROVED_INPUT: &str = "approved";

/// The key of such a step: a job may get several.
pub fn approval_key() -> String {
    format!("{APPROVED_INPUT}-{}", Uuid::now_v7())
}

/// How Discover's walk ended: the step's input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalkEnd {
    /// `Discovery::walk_id`.
    pub walk: String,
    /// Every page was opened, or is in `gone`.
    pub complete: bool,
    /// The URLs found, as asked for and after redirects, and the known pages linked from beyond a
    /// crawl's depth.
    pub found: Vec<String>,
    /// Those that answered 404 / 410 to the walk; their children ask again.
    pub gone: Vec<String>,
    /// The item keys asked for directly (`source_items::to_ask`).
    #[serde(default)]
    pub asked: Vec<String>,
}

/// Whether removing `remove` of `known` pages needs the caller's consent.
pub(crate) fn too_many(remove: usize, known: usize, max_percent: u32) -> bool {
    remove > REMOVAL_ALWAYS_ALLOWED
        && remove.saturating_mul(100) > known.saturating_mul(max_percent as usize)
}

pub async fn retract(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let parent = jobs::job(&ctx.pool, step.tenant, step.job_id)
        .await
        .map_err(internal)?;
    if parent.source["kind"] == events::KIND {
        return events::retract(ctx, step, &parent).await;
    }
    if let Some(approved) = step.input.get(APPROVED_INPUT) {
        return remove_approved(ctx, step, &parent, approved).await;
    }
    let end = WalkEnd::deserialize(&step.input).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_step_input",
            e.to_string(),
        )
    })?;
    let Some(scope) = Scope::of(&parent) else {
        return Ok((StepOutput::default(), vec![]));
    };
    if source_items::delivered_nothing(&ctx.pool, &parent)
        .await
        .map_err(internal)?
    {
        return Err(err(
            ErrorClass::InvalidRequest,
            "no_documents",
            "the pages found produced no document; nothing is removed".into(),
        ));
    }
    let Judged {
        known,
        gone,
        complete,
    } = judge(&ctx.pool, scope, &parent, &end)
        .await
        .map_err(internal)?;
    let mut remove: Vec<&str> = known
        .iter()
        .filter(|k| k.remove)
        .map(|k| k.item_key.as_str())
        .collect();
    let accepted = parent.meta.get(ACCEPT_REMOVALS_META) == Some(&Value::Bool(true));
    let held = !accepted
        && too_many(
            remove.len(),
            known.len(),
            ctx.cfg.limits.max_removal_percent,
        );
    let mut removed = 0usize;
    if held {
        tracing::warn!(job = %parent.id, known = known.len(), remove = remove.len(), "removal held");
        let counts = json!({ "held": { "known": known.len(), "to_remove": remove.len() } });
        steps::merge_job_meta(&ctx.pool, step, &counts)
            .await
            .map_err(internal)?;
    } else {
        let r = remove_pages(ctx, step, &parent, scope, &mut remove, Removal::Walk).await?;
        removed = r.removed;
        // What is left is for a step of its own: this one made progress.
        if r.unfinished {
            let done = json!({
                "complete": complete,
                "known": known.len(),
                "to_remove": remove.len(),
                "removed": removed,
                "unfinished": true,
            });
            let next = step.key.parse::<u32>().unwrap_or(0) + 1;
            return Ok((
                StepOutput {
                    output: done,
                    ..StepOutput::default()
                },
                vec![(StepKind::Retract, next.to_string(), step.input.clone())],
            ));
        }
    }
    let left = source_items::finish_walk(&ctx.pool, scope, &parent, &end, &gone, complete && !held)
        .await
        .map_err(internal)?;
    if left.unclaimed + left.other_walks > 0 {
        let kept = json!({ "kept": {
            "unclaimed": left.unclaimed, "other_walks": left.other_walks,
        }});
        steps::merge_job_meta(&ctx.pool, step, &kept)
            .await
            .map_err(internal)?;
    }
    let output = json!({
        "complete": complete,
        "known": known.len(),
        "to_remove": remove.len(),
        "removed": removed,
        "held": held,
        "kept_documents": left.documents,
    });
    Ok((
        StepOutput {
            output,
            ..StepOutput::default()
        },
        vec![],
    ))
}

/// What a walk says about the pages known before it.
struct Judged {
    known: Vec<source_items::Known>,
    gone: source_items::Gone,
    complete: bool,
}

async fn judge(
    pool: &PgPool,
    scope: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
) -> crate::Result<Judged> {
    let gone = source_items::gone_children(pool, parent).await?;
    // A page gone for the walk that its child did read: its links were never followed.
    let complete = end.complete && end.gone.iter().all(|u| gone.all.contains(u));
    let known = source_items::known(pool, scope, parent, end, &gone, complete).await?;
    Ok(Judged {
        known,
        gone,
        complete,
    })
}

/// The pages that the ended run `parent` held or kept and that nobody delivered or removed since.
pub async fn outstanding(pool: &PgPool, parent: &Job) -> crate::Result<Vec<Outstanding>> {
    let Some(scope) = Scope::of(parent) else {
        return Ok(vec![]);
    };
    let Some(end) = steps::first_input(pool, parent.id, StepKind::Retract).await? else {
        return Ok(vec![]);
    };
    let end = WalkEnd::deserialize(&end)
        .map_err(|e| IngestError::InvalidInput(format!("stored walk: {e}")))?;
    let known = judge(pool, scope, parent, &end).await?.known;
    let held: Vec<String> = known
        .into_iter()
        .filter(|k| k.remove)
        .map(|k| k.item_key)
        .collect();
    source_items::outstanding(pool, scope, parent, &end.walk, &held).await
}

/// Removes the pages a caller approved, as far as they are still held or kept.
async fn remove_approved(
    ctx: &Ctx,
    step: &ClaimedStep,
    parent: &Job,
    approved: &Value,
) -> StepResult {
    let Some(scope) = Scope::of(parent) else {
        return Ok((StepOutput::default(), vec![]));
    };
    let approved = Vec::<String>::deserialize(approved).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_step_input",
            e.to_string(),
        )
    })?;
    let here = outstanding(&ctx.pool, parent).await.map_err(internal)?;
    let here: HashSet<&str> = here.iter().map(|o| o.item_key.as_str()).collect();
    let mut remove: Vec<&str> = approved
        .iter()
        .map(String::as_str)
        .filter(|k| here.contains(k))
        .collect();
    let r = remove_pages(ctx, step, parent, scope, &mut remove, Removal::Walk).await?;
    let mut output = json!({ "approved": approved.len(), "removed": r.removed });
    let mut next = vec![];
    if r.unfinished {
        output["unfinished"] = json!(true);
        next.push((StepKind::Retract, approval_key(), step.input.clone()));
    }
    Ok((
        StepOutput {
            output,
            ..StepOutput::default()
        },
        next,
    ))
}

/// Why pages are removed, and so what keeps one of them after all.
#[derive(Debug, Clone, Copy)]
pub(super) enum Removal<'a> {
    /// A walk judged them: a page that another run delivered or found meanwhile stays.
    Walk,
    /// They answered 404 / 410 at these moments: a page that was read later stays.
    Observed(&'a HashMap<&'a str, DateTime<Utc>>),
}

/// What [`remove_pages`] did.
#[derive(Debug, Clone, Copy)]
pub(super) struct Removed {
    pub removed: usize,
    /// The time slice was over first.
    pub unfinished: bool,
}

/// Removes the pages `remove` from strata, each under its lock, and forgets them. An error when
/// strata failed to remove some; the others are gone then.
pub(super) async fn remove_pages(
    ctx: &Ctx,
    step: &ClaimedStep,
    parent: &Job,
    scope: Scope<'_>,
    remove: &mut [&str],
    why: Removal<'_>,
) -> Result<Removed, StepError> {
    // Each attempt starts with other pages, so those strata fails on do not shield the rest.
    if !remove.is_empty() {
        let tried = usize::try_from(step.attempt - 1).unwrap_or(0) * MAX_FAILURES_IN_A_ROW;
        let start = tried % remove.len();
        remove.rotate_left(start);
    }
    let started = Instant::now();
    let slice = Duration::from_secs(ctx.cfg.limits.retract_slice_s);
    let mut failed: Vec<IngestError> = vec![];
    let (mut removed, mut in_a_row) = (0usize, 0usize);
    for &key in remove.iter() {
        let lock = match why {
            Removal::Walk => source_items::lock_for_removal(&ctx.pool, scope, parent, key).await,
            Removal::Observed(at) => match at.get(key) {
                Some(at) => source_items::lock_if_older(&ctx.pool, scope, key, *at).await,
                None => Ok(None),
            },
        };
        let Some(lock) = lock.map_err(internal)? else {
            tracing::info!(job = %parent.id, item = %key, "page found by a newer run: kept");
            continue;
        };
        match ctx
            .strata
            .delete_item(parent.tenant, parent.store_id, scope.source_id, key)
            .await
        {
            Ok(()) => {
                source_items::forget(lock, scope, key)
                    .await
                    .map_err(internal)?;
                removed += 1;
                in_a_row = 0;
                if started.elapsed() >= slice {
                    return Ok(Removed {
                        removed,
                        unfinished: true,
                    });
                }
            }
            Err(e) => {
                tracing::warn!(job = %parent.id, item = %key, error = %e, "page not removed");
                let passing = matches!(e, IngestError::Upstream { .. });
                in_a_row = if passing { in_a_row + 1 } else { 0 };
                failed.push(e);
                if in_a_row >= MAX_FAILURES_IN_A_ROW {
                    break;
                }
            }
        }
    }
    if !failed.is_empty() {
        return Err(removal_failed(&failed, remove.len()));
    }
    Ok(Removed {
        removed,
        unfinished: false,
    })
}

/// Retried while any of the failures may pass.
fn removal_failed(failed: &[IngestError], of: usize) -> StepError {
    let passing = failed
        .iter()
        .find(|e| matches!(e, IngestError::Upstream { .. }));
    let (class, code) = match passing {
        Some(_) => (ErrorClass::Retryable, "removal_unavailable"),
        None => (ErrorClass::InvalidRequest, "removal_refused"),
    };
    let first = passing
        .or(failed.first())
        .map(ToString::to_string)
        .unwrap_or_default();
    err(
        class,
        code,
        format!("{} of {of} pages not removed: {first}", failed.len()),
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_share_is_held_and_a_tiny_source_is_not() {
        assert!(too_many(595, 600, 25));
        assert!(too_many(3, 4, 25));
        assert!(!too_many(2, 3, 25));
        assert!(!too_many(25, 100, 25));
        assert!(too_many(26, 100, 25));
        assert!(!too_many(100, 100, 100));
    }

    #[test]
    fn a_removal_is_retried_when_any_failure_may_pass() {
        let refused = || IngestError::PackPublished("frozen".into());
        let down = IngestError::Upstream {
            service: "strata",
            message: "503".into(),
        };
        let e = removal_failed(&[refused()], 1);
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::InvalidRequest, "removal_refused")
        );
        let e = removal_failed(&[refused(), down], 3);
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.starts_with("2 of 3"), "{}", e.message);
    }
}
