//! `source_event_keys` and `source_events`: who may announce changes of a source, and which
//! announcements were accepted.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::db::jobs::{self, NewJob};
use crate::db::source_credentials::Stored;
use crate::db::source_items::Scope;
use crate::error::{IngestError, Result};
use crate::limits::{
    EVENT_MAX_KEYS, EVENT_MAX_OPEN, EVENT_MAX_PAGES_PER_HOUR, EVENT_REMOVALS_HOURS,
    EVENT_REPLAY_DAYS, REMOVAL_NOTE_DAYS, SITEMAP_TRUST_DAYS,
};
use crate::pipeline::retract::too_many;
use crate::providers::crypto::Sealed;

/// A signing key and the source it speaks for.
#[derive(Debug, Clone)]
pub struct Key {
    pub tenant: Uuid,
    pub store_id: Uuid,
    pub source_id: String,
    pub sealed: Sealed,
}

/// A signing key as listed: never its secret.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct KeyView {
    pub key_id: Uuid,
    pub store_id: Uuid,
    pub created_at: DateTime<Utc>,
    /// The last event accepted with it, as far as events are remembered.
    pub last_used_at: Option<DateTime<Utc>>,
}

/// One writer at a time for what is counted per source.
async fn lock_source(tx: &mut PgConnection, s: Scope<'_>) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!(
            "events {} {} {}",
            s.tenant, s.store_id, s.source_id
        ))
        .execute(tx)
        .await?;
    Ok(())
}

pub async fn insert_key(pool: &PgPool, s: Scope<'_>, id: Uuid, sealed: &Sealed) -> Result<()> {
    let mut tx = pool.begin().await?;
    lock_source(&mut tx, s).await?;
    let held: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM source_event_keys
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .fetch_one(&mut *tx)
    .await?;
    if held >= EVENT_MAX_KEYS {
        return Err(IngestError::Conflict(format!(
            "the source has {held} event keys already; delete one first"
        )));
    }
    sqlx::query(
        "INSERT INTO source_event_keys (id, tenant, store_id, source_id, ciphertext, nonce)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(id)
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&sealed.ciphertext)
    .bind(&sealed.nonce)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// The keys of the tenant's source, oldest first, in every store.
pub async fn keys(pool: &PgPool, tenant: Uuid, source_id: &str) -> Result<Vec<KeyView>> {
    Ok(sqlx::query_as(
        "SELECT k.id AS key_id, k.store_id, k.created_at,
                (SELECT max(e.received_at) FROM source_events e
                 WHERE e.tenant = k.tenant AND e.store_id = k.store_id
                   AND e.source_id = k.source_id AND e.key_id = k.id) AS last_used_at
         FROM source_event_keys k WHERE k.tenant = $1 AND k.source_id = $2
         ORDER BY k.created_at, k.id",
    )
    .bind(tenant)
    .bind(source_id)
    .fetch_all(pool)
    .await?)
}

/// Whether there was such a key.
pub async fn delete_key(pool: &PgPool, tenant: Uuid, source_id: &str, id: Uuid) -> Result<bool> {
    let n = sqlx::query(
        "DELETE FROM source_event_keys WHERE id = $1 AND tenant = $2 AND source_id = $3",
    )
    .bind(id)
    .bind(tenant)
    .bind(source_id)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(n > 0)
}

/// Deletes all keys of a source, or, without `source_id`, of the whole store. Returns how many.
pub async fn end_keys(
    pool: &PgPool,
    tenant: Uuid,
    store_id: Uuid,
    source_id: Option<&str>,
) -> Result<u64> {
    Ok(sqlx::query(
        "DELETE FROM source_event_keys
         WHERE tenant = $1 AND store_id = $2 AND ($3::text IS NULL OR source_id = $3)",
    )
    .bind(tenant)
    .bind(store_id)
    .bind(source_id)
    .execute(pool)
    .await?
    .rows_affected())
}

pub async fn key(pool: &PgPool, id: Uuid) -> Result<Option<Key>> {
    let row = sqlx::query(
        "SELECT tenant, store_id, source_id, ciphertext, nonce
         FROM source_event_keys WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.map(|r| {
        Ok(Key {
            tenant: r.try_get("tenant")?,
            store_id: r.try_get("store_id")?,
            source_id: r.try_get("source_id")?,
            sealed: Sealed {
                ciphertext: r.try_get("ciphertext")?,
                nonce: r.try_get("nonce")?,
            },
        })
    })
    .transpose()
}

/// An event accepted before.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Seen {
    pub digest: Vec<u8>,
    pub job_id: Option<Uuid>,
}

pub async fn seen<'e>(
    db: impl sqlx::PgExecutor<'e>,
    s: Scope<'_>,
    event_id: &str,
) -> Result<Option<Seen>> {
    Ok(sqlx::query_as(
        "SELECT digest, job_id FROM source_events
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND event_id = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(event_id)
    .fetch_optional(db)
    .await?)
}

/// An event to accept.
#[derive(Debug)]
pub struct NewEvent<'a> {
    pub event_id: &'a str,
    pub digest: &'a [u8],
    pub key_id: Uuid,
    /// How many pages it asks for.
    pub pages: i32,
    pub job_id: Uuid,
    pub job: NewJob,
    pub meta: Value,
    pub credential: Option<Stored>,
}

/// Remembers the event and creates its job in one transaction. `Some`: the event was accepted
/// meanwhile, and nothing is created. `Busy` when too many events of the source are still open, or
/// its events asked for too many pages within the last hour.
pub async fn accept(pool: &PgPool, s: Scope<'_>, e: &NewEvent<'_>) -> Result<Option<Seen>> {
    let mut tx = pool.begin().await?;
    lock_source(&mut tx, s).await?;
    if let Some(seen) = seen(&mut *tx, s, e.event_id).await? {
        return Ok(Some(seen));
    }
    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM source_events e JOIN ingest_jobs j ON j.id = e.job_id
         WHERE e.tenant = $1 AND e.store_id = $2 AND e.source_id = $3
           AND j.status IN ('queued','running')",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .fetch_one(&mut *tx)
    .await?;
    if open >= EVENT_MAX_OPEN {
        return Err(IngestError::Busy {
            message: format!("{open} events of this source are still being handled"),
            retry_after_s: 30,
        });
    }
    let lately: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(pages), 0) FROM source_events
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND received_at > now() - interval '1 hour'",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .fetch_one(&mut *tx)
    .await?;
    if lately + i64::from(e.pages) > EVENT_MAX_PAGES_PER_HOUR {
        return Err(IngestError::Busy {
            message: format!(
                "events of this source asked for {lately} pages within the last hour, and at most \
                 {EVENT_MAX_PAGES_PER_HOUR} are read; a crawl or sitemap reads more"
            ),
            retry_after_s: 300,
        });
    }
    let credential = e.credential.as_ref();
    jobs::create_discovery_in(&mut tx, e.job_id, &e.job, &e.meta, credential).await?;
    sqlx::query(
        "INSERT INTO source_events
           (tenant, store_id, source_id, event_id, digest, key_id, job_id, pages)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(e.event_id)
    .bind(e.digest)
    .bind(e.key_id)
    .bind(e.job_id)
    .bind(e.pages)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(None)
}

/// Forgets what is too old to matter: events whose jobs are gone (`jobs::sweep_events`), notes of
/// pages that went, and sitemaps that would be read in full anyway. Returns how many rows went.
pub async fn prune(pool: &PgPool) -> Result<u64> {
    let mut gone = 0;
    for (sql, days) in [
        (
            "DELETE FROM source_events
             WHERE received_at < now() - make_interval(days => $1) AND job_id IS NULL",
            EVENT_REPLAY_DAYS,
        ),
        (
            "DELETE FROM source_removals WHERE observed_at < now() - make_interval(days => $1)",
            REMOVAL_NOTE_DAYS,
        ),
        (
            "DELETE FROM source_sitemaps WHERE read_at < now() - make_interval(days => $1)",
            SITEMAP_TRUST_DAYS,
        ),
    ] {
        gone += sqlx::query(sql)
            .bind(days)
            .execute(pool)
            .await?
            .rows_affected();
    }
    Ok(gone)
}

/// What the removal guard weighed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Weighed {
    pub known: usize,
    pub remove: usize,
    pub allowed: bool,
}

/// Whether event job `job` may remove `remove` pages. Unlike a walk, an event sees only the pages
/// it names, so the share is taken of all known pages of the source, and the removals of all recent
/// events count together: a source must not be emptied in small steps. Pages that only events brought
/// do not count among the known ones: an origin could announce new pages to have more old ones
/// removed. What is allowed is noted; asking again for the same job counts once.
pub async fn weigh_removals(
    pool: &PgPool,
    s: Scope<'_>,
    job: Uuid,
    remove: usize,
    max_percent: u32,
) -> Result<Weighed> {
    let count = |n: i64| usize::try_from(n).unwrap_or(0);
    let mut tx = pool.begin().await?;
    lock_source(&mut tx, s).await?;
    let (others, own, held): (i64, i64, i64) = sqlx::query_as(
        "SELECT coalesce(sum(removals) FILTER (WHERE job_id IS DISTINCT FROM $4), 0),
                coalesce(sum(removals) FILTER (WHERE job_id = $4), 0),
                (SELECT count(*) FROM source_items
                 WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND NOT by_event)
         FROM source_events
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (job_id = $4 OR received_at > now() - make_interval(hours => $5))",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(job)
    .bind(EVENT_REMOVALS_HOURS)
    .fetch_one(&mut *tx)
    .await?;
    // A continued or repeated step has removed part of its own already.
    let done = count(own).saturating_sub(remove);
    let known = count(held) + count(others) + done;
    let total = count(others) + remove + done;
    let allowed = remove == 0 || !too_many(total, known, max_percent);
    if allowed {
        sqlx::query(
            "UPDATE source_events SET removals = greatest(removals, $5)
             WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND job_id = $4",
        )
        .bind(s.tenant)
        .bind(s.store_id)
        .bind(s.source_id)
        .bind(job)
        .bind(i32::try_from(remove).unwrap_or(i32::MAX))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    }
    Ok(Weighed {
        known,
        remove: total,
        allowed,
    })
}

/// How far one page of an event is.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Progress {
    pub url: String,
    pub status: String,
    pub error: Option<Value>,
    /// The origin answered 404 / 410.
    pub gone: bool,
    /// The source still has the page.
    pub known: bool,
}

/// The pages of event job `job` that have a job of their own.
pub async fn progress(pool: &PgPool, s: Scope<'_>, job: Uuid) -> Result<Vec<Progress>> {
    Ok(sqlx::query_as(
        "SELECT j.source->>'url' AS url, j.status, j.error,
                EXISTS (SELECT 1 FROM ingest_steps a
                        WHERE a.job_id = j.id AND a.kind = 'acquire'
                          AND a.status = 'completed' AND a.output->>'gone' = 'true') AS gone,
                EXISTS (SELECT 1 FROM source_items i
                        WHERE i.tenant = $1 AND i.store_id = $2 AND i.source_id = $3
                          AND i.item_key = j.source->>'url') AS known
         FROM ingest_jobs j WHERE j.parent_job_id = $4 AND j.tenant = $1
         ORDER BY j.created_at, j.id",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(job)
    .fetch_all(pool)
    .await?)
}
