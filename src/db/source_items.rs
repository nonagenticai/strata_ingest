//! `source_items`: the pages of a source as they were last delivered. A sync compares against
//! them: an unchanged page is not converted, captioned or embedded again, and a page the walk did
//! not reach is told apart from one that is gone.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::db::jobs::Job;
use crate::error::Result;
use crate::limits::REMOVAL_NOTES_MAX;
use crate::pipeline::retract::WalkEnd;

/// Longest item key (strata's limit); a page with a longer URL has no key and is deduplicated on
/// its text only.
pub const MAX_ITEM_KEY_CHARS: usize = 2000;
/// How long a sitemap's unchanged `<lastmod>` is believed before the page is read again.
pub const LASTMOD_TRUST: TimeDelta = TimeDelta::days(7);
/// How long the answer of a page that was asked for directly holds, and how long a page of another
/// walk goes undelivered before it is asked for.
pub const ASK_AGAIN_DAYS: i32 = 7;
/// A date without a time ends at a different moment per time zone.
const DATE_SLACK: TimeDelta = TimeDelta::hours(36);

/// The source a job belongs to, in one store.
#[derive(Debug, Clone, Copy)]
pub struct Scope<'a> {
    pub tenant: Uuid,
    pub store_id: Uuid,
    pub source_id: &'a str,
}

impl<'a> Scope<'a> {
    /// `None` for a job without a `source_id`: nothing to compare the next one with.
    pub fn of(job: &'a Job) -> Option<Self> {
        Some(Self {
            tenant: job.tenant,
            store_id: job.store_id,
            source_id: job.meta.get("source_id")?.as_str()?,
        })
    }
}

/// A page as last delivered.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Item {
    pub item_key: String,
    pub fingerprint: String,
    /// The address it was found at.
    pub url: String,
    pub options: Value,
    pub lastmod: Option<String>,
    pub title: Option<String>,
    pub job_id: Option<Uuid>,
    pub fetched_at: DateTime<Utc>,
    pub signed_in: Option<bool>,
    /// The run its document carries.
    pub source_run: Option<String>,
}

/// A sync run of a source: the caller's name for it, and when its first job was created.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Run {
    pub name: String,
    pub at: DateTime<Utc>,
}

/// What [`record`] stores next to the page itself.
#[derive(Debug, Clone, Copy)]
pub struct Delivery<'a> {
    pub title: Option<&'a str>,
    pub options: &'a Value,
    pub document: Uuid,
    /// What [`touch`] answered before the delivery.
    pub known: bool,
    /// The run given to the document; `None` leaves the one it has.
    pub run: Option<&'a Run>,
}

/// A page being delivered: a url job's `meta.item`, stored by [`record`] once strata has it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub item_key: String,
    pub url: String,
    pub fingerprint: String,
    pub lastmod: Option<String>,
    /// The job holding the bundle and figures (an unchanged page's earlier job).
    pub job_id: Uuid,
    /// When the origin was asked for it: of two reads the later request has the newer state.
    pub fetched_at: DateTime<Utc>,
    /// Read with a credential.
    #[serde(default)]
    pub signed_in: Option<bool>,
    /// Named by an event, not found by a walk.
    #[serde(default)]
    pub by_event: bool,
}

/// A page's item key: its final URL without the fragment.
pub fn item_key(final_url: &str) -> Option<String> {
    let mut u = url::Url::parse(final_url).ok()?;
    u.set_fragment(None);
    let name = String::from(u);
    (name.chars().count() <= MAX_ITEM_KEY_CHARS).then_some(name)
}

/// What decides whether a page changed. The version changes when the pipeline would build a
/// different bundle from the same page.
pub fn fingerprint(title: Option<&str>, markdown: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"v1\0");
    h.update(title.unwrap_or_default().as_bytes());
    h.update(b"\0");
    h.update(markdown.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

impl Item {
    /// Whether the sitemap still names the version already delivered: the same `<lastmod>`, read
    /// after that moment had passed (a page can change twice on one date), and not too long ago
    /// (sites forget to update it).
    pub fn is_current(&self, lastmod: &str, now: DateTime<Utc>) -> bool {
        self.lastmod.as_deref() == Some(lastmod)
            && now - self.fetched_at < LASTMOD_TRUST
            && settled_at(lastmod).is_some_and(|t| t <= self.fetched_at)
    }
}

/// The moment after which a `<lastmod>` covers everything it can cover.
fn settled_at(lastmod: &str) -> Option<DateTime<Utc>> {
    if let Ok(t) = DateTime::parse_from_rfc3339(lastmod) {
        return Some(t.with_timezone(&Utc) + TimeDelta::seconds(1));
    }
    let day = NaiveDate::parse_from_str(lastmod, "%Y-%m-%d").ok()?;
    Some(day.and_hms_opt(0, 0, 0)?.and_utc() + DATE_SLACK)
}

/// The page with this item key.
pub async fn by_key(pool: &PgPool, s: Scope<'_>, item_key: &str) -> Result<Option<Item>> {
    Ok(sqlx::query_as(
        "SELECT item_key, fingerprint, url, options, lastmod, title, job_id, fetched_at,
                signed_in, source_run
         FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .fetch_optional(pool)
    .await?)
}

/// The page last delivered for this requested URL.
pub async fn by_url(pool: &PgPool, s: Scope<'_>, url: &str) -> Result<Option<Item>> {
    Ok(sqlx::query_as(
        "SELECT item_key, fingerprint, url, options, lastmod, title, job_id, fetched_at,
                signed_in, source_run
         FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND url = $4
         ORDER BY fetched_at DESC LIMIT 1",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(url)
    .fetch_optional(pool)
    .await?)
}

/// Marks a page as seen before its delivery, so that no run that started earlier removes it, and
/// waits for a removal that is under way ([`lock_for_removal`]). Whether the page is known.
pub async fn touch(pool: &PgPool, s: Scope<'_>, item_key: &str) -> Result<bool> {
    let n = sqlx::query(
        "UPDATE source_items SET seen_at = now()
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(n > 0)
}

/// Stores page `p` as delivered to `document`. A delivery of older content that finishes late
/// does not overwrite a newer one. `false`,
/// and nothing stored, when a known page was removed since: its document may be gone with it.
pub async fn record(pool: &PgPool, s: Scope<'_>, p: &Pending, d: Delivery<'_>) -> Result<bool> {
    let mut tx = pool.begin().await?;
    if d.known {
        let there: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM source_items
             WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4 FOR UPDATE",
        )
        .bind(s.tenant)
        .bind(s.store_id)
        .bind(s.source_id)
        .bind(&p.item_key)
        .fetch_optional(&mut *tx)
        .await?;
        if there.is_none() {
            return Ok(false);
        }
    }
    sqlx::query(
        "INSERT INTO source_items
           (tenant, store_id, source_id, item_key, document_id, url, fingerprint, options,
            lastmod, title, job_id, fetched_at, signed_in, by_event, source_run, run_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                 (SELECT id FROM ingest_jobs WHERE id = $11), $12, $13, $14, $15, $16)
         ON CONFLICT (tenant, store_id, source_id, item_key) DO UPDATE SET
           document_id = EXCLUDED.document_id, url = EXCLUDED.url,
           fingerprint = EXCLUDED.fingerprint, options = EXCLUDED.options,
           lastmod = EXCLUDED.lastmod, title = EXCLUDED.title, job_id = EXCLUDED.job_id,
           fetched_at = EXCLUDED.fetched_at, signed_in = EXCLUDED.signed_in, seen_at = now(),
           source_run = coalesce(EXCLUDED.source_run, source_items.source_run),
           run_at = coalesce(EXCLUDED.run_at, source_items.run_at)
         WHERE source_items.fetched_at <= EXCLUDED.fetched_at",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&p.item_key)
    .bind(d.document)
    .bind(&p.url)
    .bind(&p.fingerprint)
    .bind(d.options)
    .bind(&p.lastmod)
    .bind(d.title)
    .bind(p.job_id)
    .bind(p.fetched_at)
    .bind(p.signed_in)
    .bind(p.by_event)
    .bind(d.run.map(|r| &r.name))
    .bind(d.run.map(|r| r.at))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// The run a page's document keeps although `run` delivers it: one that started later. The caller
/// may delete the documents of all other runs when that one ends, and this page is one of its own.
/// Not when that run failed or was cancelled: nobody takes over its result. Nor when its job is
/// deleted: whoever did that needs it no more, whatever became of it.
pub async fn later_run(
    pool: &PgPool,
    s: Scope<'_>,
    item_key: &str,
    run: &Run,
) -> Result<Option<Run>> {
    Ok(sqlx::query_as(
        "SELECT i.source_run AS name, i.run_at AS at FROM source_items i
         WHERE i.tenant = $1 AND i.store_id = $2 AND i.source_id = $3 AND i.item_key = $4
           AND i.source_run <> $5 AND i.run_at > $6
           AND EXISTS (
                 SELECT 1 FROM ingest_jobs j
                 WHERE j.tenant = $1 AND j.store_id = $2 AND j.meta->>'source_id' = $3
                   AND j.meta->>'source_run' = i.source_run AND j.parent_job_id IS NULL
                   AND j.status IN ('queued','running','completed'))",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .bind(&run.name)
    .bind(run.at)
    .fetch_optional(pool)
    .await?)
}

/// The job that has the text `item` was last delivered with as artefact `name`: the one that built
/// it or, when that is deleted, one that delivered the page unchanged since and keeps a copy.
pub async fn holder(
    pool: &PgPool,
    s: Scope<'_>,
    item: &Item,
    document: Uuid,
    name: &str,
) -> Result<Option<Uuid>> {
    if item.job_id.is_some() {
        return Ok(item.job_id);
    }
    Ok(sqlx::query_scalar(
        "SELECT j.id FROM ingest_jobs j
         WHERE j.tenant = $1 AND j.store_id = $2 AND j.meta->>'source_id' = $3
           AND j.document_ids @> ARRAY[$4::uuid] AND j.meta->'item'->>'fingerprint' = $5
           AND j.options = $6 AND j.status <> 'deleting'
           AND EXISTS (SELECT 1 FROM ingest_artifacts WHERE job_id = j.id AND key = $7)
         ORDER BY j.created_at DESC LIMIT 1",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(document)
    .bind(&item.fingerprint)
    .bind(&item.options)
    .bind(name)
    .fetch_optional(pool)
    .await?)
}

/// Notes that the page's `document` carries `run` now, its content being what it was. `false`: the
/// page was removed meanwhile.
pub async fn join_run(
    pool: &PgPool,
    s: Scope<'_>,
    item_key: &str,
    document: Uuid,
    run: &Run,
) -> Result<bool> {
    let n = sqlx::query(
        "UPDATE source_items SET document_id = $5, source_run = $6, run_at = $7, seen_at = now()
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .bind(document)
    .bind(&run.name)
    .bind(run.at)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(n > 0)
}

/// Lets page `p` overwrite the newer version that is stored ([`record`]), because the text of that
/// one is lost: the next sync then sees what strata really has.
pub async fn give_way(pool: &PgPool, s: Scope<'_>, p: &Pending) -> Result<()> {
    sqlx::query(
        "UPDATE source_items SET fetched_at = least(fetched_at, $5)
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&p.item_key)
    .bind(p.fetched_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Orders the deliveries and event removals of one page: whoever holds this lock has the last word
/// until the transaction ends. A page strata does not have yet has no row to lock.
pub async fn lock_page(
    pool: &PgPool,
    s: Scope<'_>,
    item_key: &str,
) -> Result<Transaction<'static, Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!(
            "page {} {} {} {item_key}",
            s.tenant, s.store_id, s.source_id
        ))
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// A newer state of a page than the one at hand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Newer {
    Delivered(Uuid),
    Removed,
}

/// Whether the origin was asked for the page later than `p` was read, by a run that is through
/// with it: delivering `p` would bring back an older state. That it was gone counts between two
/// readers with a credential or two without. Ask under [`lock_page`].
pub async fn superseded(pool: &PgPool, s: Scope<'_>, p: &Pending) -> Result<Option<Newer>> {
    let (document, removed): (Option<Uuid>, bool) = sqlx::query_as(
        "SELECT (SELECT document_id FROM source_items
                 WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4
                   AND fetched_at > $5),
                EXISTS (SELECT 1 FROM source_removals
                        WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4
                          AND observed_at > $5 AND signed_in = $6)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&p.item_key)
    .bind(p.fetched_at)
    .bind(p.signed_in)
    .fetch_one(pool)
    .await?;
    Ok(match (document, removed) {
        (Some(id), _) => Some(Newer::Delivered(id)),
        (None, true) => Some(Newer::Removed),
        (None, false) => None,
    })
}

/// The two addresses of a known page.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Address {
    pub item_key: String,
    pub url: String,
    pub signed_in: Option<bool>,
}

/// The known pages that have one of `urls` as an address.
pub async fn addresses(pool: &PgPool, s: Scope<'_>, urls: &[String]) -> Result<Vec<Address>> {
    Ok(sqlx::query_as(
        "SELECT item_key, url, signed_in FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (url = ANY($4) OR item_key = ANY($4))
         ORDER BY item_key",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(urls)
    .fetch_all(pool)
    .await?)
}

/// A known page that answered 404 / 410 to an event's run.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct GoneForEvent {
    pub item_key: String,
    pub observed_at: DateTime<Utc>,
    /// The answer proves it (`pipeline::events`).
    pub proven: bool,
}

/// The known pages that are gone according to event job `parent`, but for those read again since.
pub async fn gone_for_event(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
) -> Result<Vec<GoneForEvent>> {
    Ok(sqlx::query_as(
        "SELECT * FROM (
           SELECT i.item_key, i.fetched_at, (a.output->>'at')::timestamptz AS observed_at,
                  CASE WHEN c.source ? 'auth'
                    THEN i.signed_in IS TRUE AND cardinality(i.walks) <= 1
                         AND c.source->>'removed' = 'true'
                    ELSE i.signed_in IS FALSE END AS proven
           FROM ingest_jobs c
           JOIN ingest_steps a ON a.job_id = c.id AND a.kind = 'acquire'
                AND a.status = 'completed' AND a.output->>'gone' = 'true'
           JOIN source_items i ON i.tenant = $1 AND i.store_id = $2 AND i.source_id = $3
                AND i.item_key = c.source->>'url'
           WHERE c.parent_job_id = $4 AND c.tenant = $1) g
         WHERE fetched_at < observed_at ORDER BY item_key",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(parent.id)
    .fetch_all(pool)
    .await?)
}

/// Whether the source has any page.
pub async fn any(pool: &PgPool, s: Scope<'_>) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM source_items
                        WHERE tenant = $1 AND store_id = $2 AND source_id = $3)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .fetch_one(pool)
    .await?)
}

/// Notes which pages answered 404 / 410 to event job `parent`, and when, for runs that read them
/// before ([`superseded`]): also a page the source does not have (a crawl may have read it and not
/// delivered it yet), and before anything is removed (the removal may be held or fail). An answer to
/// a reader with a credential counts as in [`gone_for_event`]. Waits for deliveries under way, so
/// [`gone_for_event`] afterwards sees the pages they brought.
pub async fn note_gone(pool: &PgPool, s: Scope<'_>, parent: &Job) -> Result<()> {
    let gone: Vec<(String, bool, DateTime<Utc>)> = sqlx::query_as(
        "SELECT c.source->>'url', c.source ? 'auth', (a.output->>'at')::timestamptz
         FROM ingest_jobs c
         JOIN ingest_steps a ON a.job_id = c.id AND a.kind = 'acquire'
              AND a.status = 'completed' AND a.output->>'gone' = 'true'
         WHERE c.parent_job_id = $4 AND c.tenant = $1
           AND (NOT c.source ? 'auth'
                OR (c.source->>'removed' = 'true' AND NOT EXISTS (
                      SELECT 1 FROM source_items i
                      WHERE i.tenant = $1 AND i.store_id = $2 AND i.source_id = $3
                        AND i.item_key = c.source->>'url' AND cardinality(i.walks) > 1)))
         ORDER BY 1",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(parent.id)
    .fetch_all(pool)
    .await?;
    if gone.is_empty() {
        return Ok(());
    }
    for (item_key, signed_in, at) in gone {
        let mut tx = lock_page(pool, s, &item_key).await?;
        sqlx::query(
            "INSERT INTO source_removals
               (tenant, store_id, source_id, item_key, signed_in, observed_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (tenant, store_id, source_id, item_key, signed_in) DO UPDATE SET
               observed_at = greatest(source_removals.observed_at, EXCLUDED.observed_at)",
        )
        .bind(s.tenant)
        .bind(s.store_id)
        .bind(s.source_id)
        .bind(&item_key)
        .bind(signed_in)
        .bind(at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
    }
    // The oldest go first; those too old are swept (`source_events::prune`).
    sqlx::query(
        "DELETE FROM source_removals
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (item_key, signed_in) IN (
             SELECT item_key, signed_in FROM source_removals
             WHERE tenant = $1 AND store_id = $2 AND source_id = $3
             ORDER BY observed_at DESC, item_key, signed_in OFFSET $4)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(REMOVAL_NOTES_MAX)
    .execute(pool)
    .await?;
    Ok(())
}

/// Locks a page that an event found gone at `observed_at` for its removal. `None` when it was read
/// again since.
pub async fn lock_if_older(
    pool: &PgPool,
    s: Scope<'_>,
    item_key: &str,
    observed_at: DateTime<Utc>,
) -> Result<Option<Transaction<'static, Postgres>>> {
    let mut tx = lock_page(pool, s, item_key).await?;
    let there: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4
           AND fetched_at < $5 FOR UPDATE",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .bind(observed_at)
    .fetch_optional(&mut *tx)
    .await?;
    Ok(there.map(|_| tx))
}

/// Which of the pages at `urls` are known: their item keys.
pub async fn known_among(pool: &PgPool, s: Scope<'_>, urls: &[String]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT item_key FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (url = ANY($4) OR item_key = ANY($4))
         ORDER BY item_key",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(urls)
    .fetch_all(pool)
    .await?)
}

/// The item keys of pages that `parent`'s walk did not find and will not judge by their absence, to
/// be asked for directly: no walk claims them, only other walks do and none delivered them lately,
/// or the address they were found at is `gone` (it redirected to them). Only pages last read
/// without a credential: to a reader without the right one, many sites deny that a page exists.
/// None is asked for twice in [`ASK_AGAIN_DAYS`]; at most `limit`, the longest unasked first.
pub async fn to_ask(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
    limit: i64,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT item_key FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND seen_at < $4
           AND signed_in IS FALSE AND item_key <> ALL($5)
           AND (asked_at IS NULL OR asked_at < now() - make_interval(days => $8))
           AND (walks = '{}' OR url = ANY($6)
                OR ($7 <> ALL(walks) AND seen_at < now() - make_interval(days => $8)))
         ORDER BY asked_at NULLS FIRST, item_key
         LIMIT $9",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(parent.created_at)
    .bind(&end.found)
    .bind(&end.gone)
    .bind(&end.walk)
    .bind(ASK_AGAIN_DAYS)
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

/// The addresses of a run that answered 404 / 410.
#[derive(Debug, Default)]
pub struct Gone {
    pub all: HashSet<String>,
    /// Those asked for without a credential.
    pub public: Vec<String>,
}

/// The pages of `parent`'s run whose child was answered 404 / 410.
pub async fn gone_children(pool: &PgPool, parent: &Job) -> Result<Gone> {
    let rows: Vec<(String, bool)> = sqlx::query_as(
        "SELECT j.source->>'url', j.source ? 'auth' FROM ingest_jobs j
         JOIN ingest_steps s ON s.job_id = j.id AND s.kind = 'acquire' AND s.status = 'completed'
         WHERE j.parent_job_id = $1 AND j.tenant = $2 AND s.output->>'gone' = 'true'",
    )
    .bind(parent.id)
    .bind(parent.tenant)
    .fetch_all(pool)
    .await?;
    let mut gone = Gone::default();
    for (url, signed_in) in rows {
        if !signed_in {
            gone.public.push(url.clone());
        }
        gone.all.insert(url);
    }
    Ok(gone)
}

/// The addresses a walk found that are not gone.
fn live<'a>(end: &'a WalkEnd, gone: &Gone) -> Vec<&'a str> {
    let found = end.found.iter().map(String::as_str);
    found.filter(|u| !gone.all.contains(*u)).collect()
}

/// Whether `parent`'s run delivered no document although none of its children failed.
pub async fn delivered_nothing(pool: &PgPool, parent: &Job) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS (
           SELECT 1 FROM ingest_jobs
           WHERE parent_job_id = $1 AND (status <> 'completed' OR cardinality(document_ids) > 0))",
    )
    .bind(parent.id)
    .fetch_one(pool)
    .await?)
}

/// A page known before the run.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Known {
    pub item_key: String,
    /// It is gone (`pipeline::retract`).
    pub remove: bool,
}

/// The pages known when `parent` started that its walk covers (it found them, now or before) or
/// that are gone, and which of them to remove: gone, or missing from a `complete` walk and found by
/// no other. A 404 counts when the page was read without a credential, last time and now, or with
/// one both times and is this walk's alone; any other reader may be refused a page that is there,
/// which is then neither gone nor missing. A page delivered since `parent` started, by any run, is not removed. A page this walk
/// says nothing about is left out, and so is one that only events brought: it must not make a large
/// removal look small.
pub async fn known(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
    gone: &Gone,
    complete: bool,
) -> Result<Vec<Known>> {
    // An address that is gone may have redirected to a page that is still there: only the page's
    // own address is evidence.
    let all: Vec<&str> = gone.all.iter().map(String::as_str).collect();
    Ok(sqlx::query_as(
        "SELECT item_key, seen_at < $5 AND (gone OR ($8 AND missing AND walks = ARRAY[$4])) AS remove
         FROM (SELECT item_key, seen_at, walks, by_event,
                      item_key = ANY($6) AND CASE WHEN item_key = ANY($9)
                        THEN signed_in IS FALSE
                        ELSE signed_in IS TRUE AND walks = ARRAY[$4] END AS gone,
                      url <> ALL($7) AND item_key <> ALL($7) AND item_key <> ALL($6) AS missing
               FROM source_items
               WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND first_seen_at < $5) i
         WHERE gone OR (NOT by_event AND (NOT missing OR $4 = ANY(walks)))
         ORDER BY item_key",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(parent.created_at)
    .bind(all)
    .bind(live(end, gone))
    .bind(complete)
    .bind(&gone.public)
    .fetch_all(pool)
    .await?)
}

/// A page a run left in the source without having found it.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Outstanding {
    pub item_key: String,
    /// The address it was found at.
    pub url: String,
    pub title: Option<String>,
    pub document_id: Uuid,
    /// `held` (the run would have removed it), `unclaimed` (no walk claims it) or `other_walk` (only
    /// others do).
    pub reason: String,
}

/// The pages `held` by `parent`'s run and those its walk does not claim, but for those delivered
/// since it started.
pub async fn outstanding(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    walk: &str,
    held: &[String],
) -> Result<Vec<Outstanding>> {
    Ok(sqlx::query_as(
        "SELECT item_key, url, title, document_id,
                CASE WHEN item_key = ANY($6) THEN 'held'
                     WHEN walks = '{}' THEN 'unclaimed' ELSE 'other_walk' END AS reason
         FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND seen_at < $5
           AND (item_key = ANY($6) OR $4 <> ALL(walks))
         ORDER BY item_key COLLATE \"C\"",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(walk)
    .bind(parent.created_at)
    .bind(held)
    .fetch_all(pool)
    .await?)
}

/// Locks a page for its removal by `parent`'s run: until the transaction ends, no delivery of the
/// page starts ([`touch`]) or is recorded ([`record`]). `None` when it must stay: a run delivered
/// it since `parent` started, or a newer run found it and has not delivered it (yet).
pub async fn lock_for_removal(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    item_key: &str,
) -> Result<Option<Transaction<'static, Postgres>>> {
    let mut tx = pool.begin().await?;
    let locked: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM source_items i
         WHERE i.tenant = $1 AND i.store_id = $2 AND i.source_id = $3 AND i.item_key = $4
           AND i.seen_at < $5
           AND NOT EXISTS (
             SELECT 1 FROM ingest_jobs c
             WHERE c.tenant = $1 AND c.store_id = $2 AND c.created_at > $5
               AND c.status IN ('queued','running','failed','rejected','cancelling','cancelled')
               AND c.meta->>'source_id' = $3 AND c.source->>'kind' = 'url'
               AND c.source->>'url' IN (i.url, i.item_key)
               AND c.parent_job_id IS DISTINCT FROM $6)
         FOR UPDATE OF i",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .bind(parent.created_at)
    .bind(parent.id)
    .fetch_optional(&mut *tx)
    .await?;
    Ok(locked.map(|_| tx))
}

/// Forgets a page strata no longer has and ends its removal.
pub async fn forget(
    mut tx: Transaction<'static, Postgres>,
    s: Scope<'_>,
    item_key: &str,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// What a run leaves in place without having delivered it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct Left {
    /// Documents of known pages that no child of the run delivered.
    pub documents: i64,
    /// Pages no walk claims.
    pub unclaimed: i64,
    /// Pages only other walks claim.
    pub other_walks: i64,
}

/// The end of `parent`'s walk, after its removals. The walk is recorded on the pages it found, and
/// on no other: that a page answers does not make it a page of this walk. It gives up a page that
/// is `gone` for it when others claim it too or it can be asked for without a credential
/// ([`to_ask`]), and, `settled` (complete and not held), a missing page that others claim too. `parent` gets the documents of all known pages its children did not deliver in
/// its `document_ids`: a caller that deletes what a run did not name then deletes none of them.
pub async fn finish_walk(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
    gone: &Gone,
    settled: bool,
) -> Result<Left> {
    let live = live(end, gone);
    let all: Vec<&str> = gone.all.iter().map(String::as_str).collect();
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE source_items SET walks = array_append(walks, $4), by_event = false
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (url = ANY($5) OR item_key = ANY($5)) AND $4 <> ALL(walks)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(&live)
    .execute(&mut *tx)
    .await?;
    // One that is gone but was held is asked for again by the run that accepts the removals.
    sqlx::query(
        "UPDATE source_items SET asked_at = now()
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND item_key = ANY($4) AND item_key <> ALL($5)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.asked)
    .bind(&all)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE source_items SET walks = array_remove(walks, $4)
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND $4 = ANY(walks)
           AND seen_at < $6
           AND ((item_key = ANY($7) AND (cardinality(walks) > 1 OR signed_in IS FALSE))
                OR ($8 AND cardinality(walks) > 1 AND url <> ALL($5) AND item_key <> ALL($5)))",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(&live)
    .bind(parent.created_at)
    .bind(&all)
    .bind(settled)
    .execute(&mut *tx)
    .await?;
    let documents: Vec<Uuid> = sqlx::query_scalar(
        "SELECT DISTINCT document_id FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND document_id NOT IN (
             SELECT unnest(document_ids) FROM ingest_jobs WHERE parent_job_id = $4)
         ORDER BY document_id",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(parent.id)
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE ingest_jobs SET document_ids = $2, updated_at = now()
         WHERE id = $1 AND status IN ('queued','running')",
    )
    .bind(parent.id)
    .bind(&documents)
    .execute(&mut *tx)
    .await?;
    let left: Left = sqlx::query_as(
        "SELECT $5::bigint AS documents,
                count(*) FILTER (WHERE walks = '{}') AS unclaimed,
                count(*) FILTER (WHERE walks <> '{}' AND $4 <> ALL(walks)) AS other_walks
         FROM source_items WHERE tenant = $1 AND store_id = $2 AND source_id = $3",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(documents.len() as i64)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(left)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn item(lastmod: &str, fetched_at: &str) -> Item {
        Item {
            item_key: "https://a.example/".into(),
            fingerprint: String::new(),
            url: "https://a.example/x".into(),
            options: Value::Null,
            lastmod: Some(lastmod.into()),
            title: None,
            job_id: None,
            fetched_at: at(fetched_at),
            signed_in: None,
            source_run: None,
        }
    }

    #[test]
    fn a_lastmod_is_believed_only_once_its_moment_has_passed_and_not_for_ever() {
        let now = at("2026-12-10T12:00:00Z");
        let read_later = item("2026-12-01", "2026-12-08T09:00:00Z");
        assert!(read_later.is_current("2026-12-01", now));
        assert!(!read_later.is_current("2026-12-02", now));
        assert!(!read_later.is_current("2026-12-01", at("2026-12-16T12:00:00Z")));
        // Read on the day itself: the page may have changed again that day.
        assert!(!item("2026-12-08", "2026-12-08T09:00:00Z").is_current("2026-12-08", now));
        let exact = "2026-12-08T08:59:00+01:00";
        assert!(item(exact, "2026-12-08T09:00:00Z").is_current(exact, now));
        assert!(!item("last week", "2026-12-08T09:00:00Z").is_current("last week", now));
    }

    #[test]
    fn an_item_key_is_the_url_without_its_fragment() {
        assert_eq!(
            item_key("https://a.example/x?p=1#top").as_deref(),
            Some("https://a.example/x?p=1")
        );
        assert_eq!(item_key("not a url"), None);
        let long = format!("https://a.example/{}", "x".repeat(2000));
        assert_eq!(item_key(&long), None);
    }

    #[test]
    fn title_and_content_both_count_as_a_change() {
        let a = fingerprint(Some("T"), "text");
        assert_eq!(a, fingerprint(Some("T"), "text"));
        assert_ne!(a, fingerprint(Some("U"), "text"));
        assert_ne!(a, fingerprint(Some("T"), "text."));
    }
}
