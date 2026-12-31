//! The Retract step of a crawl / sitemap parent job with a `source_id`: the end of a sync, run
//! once every child job has ended (`steps::claim_next`). It decides which known pages are gone and
//! removes them from strata by item key.
//!
//! - Gone: a page whose child was answered 404 / 410, and, after a complete walk, a page that this
//!   walk found before, did not find now, and that no other walk of the source finds.
//! - A page no active walk claims (delivered before walks were recorded, or found only by a walk
//!   that no longer runs) is never absent. Discover asks for it directly: 404 / 410 removes it, a
//!   good answer makes it a page of this walk, anything else leaves it.
//! - A run that would remove too many of the pages it knows (`Limits::max_removal_percent`, more
//!   than [`REMOVAL_ALWAYS_ALLOWED`]) is held: it removes nothing and says so in its output and in
//!   the job's `meta.held`. A run with `accept_removals` is never held.
//! - A page is forgotten only after strata confirmed. A page strata refuses does not stop the
//!   others; the step then fails, and its retry finds only what is left. Repeating it is harmless:
//!   strata answers the same for a document that is already gone.
//! - Each page is checked again, under a lock that its delivery respects, right before its removal:
//!   one that another run delivered or found meanwhile stays.
//! - The parent has the documents of all known pages its children did not deliver in its
//!   `document_ids`, so a caller that deletes what a run did not name deletes none of them.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::Ctx;
use super::steps::StepResult;
use crate::db::jobs;
use crate::db::source_items::{self, Scope};
use crate::db::steps::{self, ClaimedStep, StepOutput};
use crate::error::{IngestError, StepError};
use crate::limits::REMOVAL_ALWAYS_ALLOWED;
use crate::providers::ErrorClass;

/// The parent's `meta` key of a run that may remove any number of pages.
pub const ACCEPT_REMOVALS_META: &str = "accept_removals";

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
    /// The item keys asked for directly (`source_items::unclaimed`).
    #[serde(default)]
    pub asked: Vec<String>,
}

/// Whether removing `remove` of `known` pages needs the caller's consent.
fn too_many(remove: usize, known: usize, max_percent: u32) -> bool {
    remove > REMOVAL_ALWAYS_ALLOWED
        && remove.saturating_mul(100) > known.saturating_mul(max_percent as usize)
}

pub async fn retract(ctx: &Ctx, step: &ClaimedStep) -> StepResult {
    let end = WalkEnd::deserialize(&step.input).map_err(|e| {
        err(
            ErrorClass::InvalidRequest,
            "invalid_step_input",
            e.to_string(),
        )
    })?;
    let parent = jobs::job(&ctx.pool, step.tenant, step.job_id)
        .await
        .map_err(internal)?;
    let Some(scope) = Scope::of(&parent) else {
        return Ok((StepOutput::default(), vec![]));
    };
    let gone = source_items::gone_children(&ctx.pool, &parent)
        .await
        .map_err(internal)?;
    // A page gone for the walk that its child did read: its links were never followed.
    let complete = end.complete && end.gone.iter().all(|u| gone.contains(u));
    let known = source_items::known(&ctx.pool, scope, &parent, &end, &gone, complete)
        .await
        .map_err(internal)?;
    let remove: Vec<&str> = known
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
        let mut failed: Vec<IngestError> = vec![];
        for key in &remove {
            let Some(lock) = source_items::lock_for_removal(&ctx.pool, scope, &parent, key)
                .await
                .map_err(internal)?
            else {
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
                }
                Err(e) => {
                    tracing::warn!(job = %parent.id, item = %key, error = %e, "page not removed");
                    failed.push(e);
                }
            }
        }
        if !failed.is_empty() {
            return Err(removal_failed(&failed, remove.len()));
        }
    }
    let left = source_items::finish_walk(&ctx.pool, scope, &parent, &end, complete && !held)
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
