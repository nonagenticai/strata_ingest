//! `source_sitemaps`: sitemaps as last read, for conditional requests. Only those read without a
//! credential are kept.

use sqlx::PgPool;
use sqlx::types::Json;

use crate::db::source_items::Scope;
use crate::error::Result;
use crate::sources::fetch::{Fetched, Known, Validators};

/// How long a sitemap that is no longer read is kept.
const UNUSED_DAYS: i32 = 30;

/// A sitemap as last read.
#[derive(Debug, Clone)]
pub struct Held {
    pub known: Known,
    pub body: Vec<u8>,
}

pub async fn get(pool: &PgPool, s: Scope<'_>, url: &str) -> Result<Option<Held>> {
    let row: Option<(String, Json<Validators>, Vec<u8>)> = sqlx::query_as(
        "UPDATE source_sitemaps SET used_at = now()
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3 AND url = $4
         RETURNING final_url, validators, body",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(url)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(url, Json(validators), body)| Held {
        known: Known { url, validators },
        body,
    }))
}

/// Keeps what `url` answered.
pub async fn put(pool: &PgPool, s: Scope<'_>, url: &str, f: &Fetched) -> Result<()> {
    sqlx::query(
        "INSERT INTO source_sitemaps
           (tenant, store_id, source_id, url, final_url, validators, body)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (tenant, store_id, source_id, url) DO UPDATE SET
           final_url = EXCLUDED.final_url, validators = EXCLUDED.validators,
           body = EXCLUDED.body, used_at = now()",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(url)
    .bind(&f.final_url)
    .bind(Json(&f.validators))
    .bind(f.body.as_ref())
    .execute(pool)
    .await?;
    sqlx::query(
        "DELETE FROM source_sitemaps
         WHERE tenant = $1 AND store_id = $2 AND source_id = $3
           AND used_at < now() - make_interval(days => $4)",
    )
    .bind(s.tenant)
    .bind(s.store_id)
    .bind(s.source_id)
    .bind(UNUSED_DAYS)
    .execute(pool)
    .await?;
    Ok(())
}
