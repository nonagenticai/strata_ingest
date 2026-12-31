//! `source_items`: the pages of a source as they were last delivered. A sync compares against
//! them: an unchanged page is not converted, captioned or embedded again, and a page the walk did
//! not reach is told apart from one that is gone.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::db::jobs::Job;
use crate::error::Result;
use crate::pipeline::retract::WalkEnd;

/// Longest item key (strata's limit); a page with a longer URL has no key and is deduplicated on
/// its text only.
pub const MAX_ITEM_KEY_CHARS: usize = 2000;
/// How long a sitemap's unchanged `<lastmod>` is believed before the page is read again.
pub const LASTMOD_TRUST: TimeDelta = TimeDelta::days(7);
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
    pub options: Value,
    pub lastmod: Option<String>,
    pub title: Option<String>,
    pub job_id: Option<Uuid>,
    pub fetched_at: DateTime<Utc>,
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
    pub fetched_at: DateTime<Utc>,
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
        "SELECT item_key, fingerprint, options, lastmod, title, job_id, fetched_at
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
        "SELECT item_key, fingerprint, options, lastmod, title, job_id, fetched_at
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

/// Stores page `p` as delivered to `document`. A delivery of older content that finishes late
/// does not overwrite a newer one.
pub async fn record(
    pool: &PgPool,
    s: Scope<'_>,
    p: &Pending,
    title: Option<&str>,
    options: &Value,
    document: Uuid,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO source_items
           (tenant, store_id, source_id, item_key, document_id, url, fingerprint, options,
            lastmod, title, job_id, fetched_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                 (SELECT id FROM ingest_jobs WHERE id = $11), $12)
         ON CONFLICT (tenant, store_id, source_id, item_key) DO UPDATE SET
           document_id = EXCLUDED.document_id, url = EXCLUDED.url,
           fingerprint = EXCLUDED.fingerprint, options = EXCLUDED.options,
           lastmod = EXCLUDED.lastmod, title = EXCLUDED.title, job_id = EXCLUDED.job_id,
           fetched_at = EXCLUDED.fetched_at, seen_at = now()
         WHERE source_items.fetched_at <= EXCLUDED.fetched_at",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&p.item_key)
    .bind(document)
    .bind(&p.url)
    .bind(&p.fingerprint)
    .bind(options)
    .bind(&p.lastmod)
    .bind(title)
    .bind(p.job_id)
    .bind(p.fetched_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// The pages of `parent`'s run whose child was answered 404 / 410.
pub async fn gone_children(pool: &PgPool, parent: &Job) -> Result<HashSet<String>> {
    let urls: Vec<String> = sqlx::query_scalar(
        "SELECT j.source->>'url' FROM ingest_jobs j
         JOIN ingest_steps s ON s.job_id = j.id AND s.kind = 'acquire' AND s.status = 'completed'
         WHERE j.parent_job_id = $1 AND j.tenant = $2 AND s.output->>'gone' = 'true'",
    )
    .bind(parent.id)
    .bind(parent.tenant)
    .fetch_all(pool)
    .await?;
    Ok(urls.into_iter().collect())
}

/// A page known before the run.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Known {
    pub item_key: String,
    /// It is gone (`pipeline::retract`).
    pub remove: bool,
}

/// The pages this walk (or a run before walks were recorded) knew when `parent` started, and which
/// of them are gone. A page delivered since `parent` started, by any run, is not.
pub async fn known(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
    gone: &HashSet<String>,
    complete: bool,
) -> Result<Vec<Known>> {
    // An address that is gone may have redirected to a page that is still there.
    let found = end.found.iter().map(String::as_str);
    let live: Vec<&str> = found.filter(|u| !gone.contains(*u)).collect();
    let gone: Vec<&str> = gone.iter().map(String::as_str).collect();
    Ok(sqlx::query_as(
        "SELECT item_key, seen_at < $5 AND (gone OR ($8 AND missing AND walks = ARRAY[$4])) AS remove
         FROM (SELECT item_key, seen_at, walks,
                      item_key = ANY($6) OR (url = ANY($6) AND item_key <> ALL($7)) AS gone,
                      url <> ALL($7) AND item_key <> ALL($7) AS missing
               FROM source_items
               WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND first_seen_at < $5) i
         WHERE gone OR walks = '{}' OR $4 = ANY(walks)
         ORDER BY item_key",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(parent.created_at)
    .bind(gone)
    .bind(live)
    .bind(complete)
    .fetch_all(pool)
    .await?)
}

/// Forgets a page strata no longer has, unless it was delivered again since `before`.
pub async fn forget(
    pool: &PgPool,
    s: Scope<'_>,
    item_key: &str,
    before: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM source_items
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND item_key = $4 AND seen_at < $5",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(item_key)
    .bind(before)
    .execute(pool)
    .await?;
    Ok(())
}

/// The end of `parent`'s walk, after its removals: the walk is recorded on the pages it found.
/// `settled` (complete and not held): it no longer finds the others, which other walks still do.
/// Otherwise `parent` keeps the documents of all known pages in its `document_ids`: a caller that
/// deletes what a run did not deliver then deletes none of them. Returns how many were kept that
/// way.
pub async fn finish_walk(
    pool: &PgPool,
    s: Scope<'_>,
    parent: &Job,
    end: &WalkEnd,
    settled: bool,
) -> Result<u64> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE source_items SET walks = array_append(walks, $4)
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND (url = ANY($5) OR item_key = ANY($5)) AND $4 <> ALL(walks)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(&end.walk)
    .bind(&end.found)
    .execute(&mut *tx)
    .await?;
    let kept = if settled {
        sqlx::query(
            "UPDATE source_items SET walks = array_remove(walks, $4)
             WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND $4 = ANY(walks)
               AND cardinality(walks) > 1
               AND url <> ALL($5) AND item_key <> ALL($5) AND seen_at < $6",
        )
        .bind(s.tenant)
        .bind(s.store_id)
        .bind(s.source_id)
        .bind(&end.walk)
        .bind(&end.found)
        .bind(parent.created_at)
        .execute(&mut *tx)
        .await?;
        0
    } else {
        let kept: Vec<Uuid> = sqlx::query_scalar(
            "SELECT DISTINCT document_id FROM source_items
             WHERE tenant = $1 AND store_id = $2 AND source_id = $3 ORDER BY document_id",
        )
        .bind(s.tenant)
        .bind(s.store_id)
        .bind(s.source_id)
        .fetch_all(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE ingest_jobs SET document_ids = $2, updated_at = now()
             WHERE id = $1 AND status IN ('queued','running')",
        )
        .bind(parent.id)
        .bind(&kept)
        .execute(&mut *tx)
        .await?;
        kept.len() as u64
    };
    tx.commit().await?;
    Ok(kept)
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
            options: Value::Null,
            lastmod: Some(lastmod.into()),
            title: None,
            job_id: None,
            fetched_at: at(fetched_at),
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
