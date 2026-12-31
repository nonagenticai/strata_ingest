//! `source_sitemaps`: sitemaps as last read, for conditional requests. Only those read without a
//! credential are kept.

use sqlx::PgPool;

use crate::db::source_items::Scope;
use crate::error::Result;
use crate::limits::SITEMAP_TRUST_DAYS;
use crate::sources::fetch::Known;

/// A sitemap as last read.
#[derive(Debug, Clone)]
pub struct Held {
    pub known: Known,
    pub body: Vec<u8>,
}

/// `None` also for one read so long ago that it is to be read in full again.
pub async fn get(pool: &PgPool, s: Scope<'_>, url: &str) -> Result<Option<Held>> {
    let row: Option<(String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT final_url, etag, body FROM source_sitemaps
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND url = $4
           AND read_at > now() - make_interval(days => $5)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(url)
    .bind(SITEMAP_TRUST_DAYS)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(url, etag, body)| Held {
        known: Known { url, etag },
        body,
    }))
}

/// Keeps what `url` answered in full.
pub async fn put(pool: &PgPool, s: Scope<'_>, url: &str, known: &Known, body: &[u8]) -> Result<()> {
    sqlx::query(
        "INSERT INTO source_sitemaps (tenant, store_id, source_id, url, final_url, etag, body)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (tenant, store_id, source_id, url) DO UPDATE SET
           final_url = EXCLUDED.final_url, etag = EXCLUDED.etag, body = EXCLUDED.body,
           read_at = now()",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(url)
    .bind(&known.url)
    .bind(&known.etag)
    .bind(body)
    .execute(pool)
    .await?;
    Ok(())
}
