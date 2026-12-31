//! `source_credentials`: the sealed credential of a run over a site behind a login. Children find
//! their parent's. It goes only to the origin it was given for, and [`sweep`] removes it once the
//! run has ended.

use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::error::Result;
use crate::providers::crypto::Sealed;

/// A credential as stored: header `header` for requests to `origin`.
#[derive(Debug, Clone)]
pub struct Stored {
    pub origin: String,
    pub header: String,
    pub sealed: Sealed,
}

pub(crate) async fn insert(tx: &mut PgConnection, job: Uuid, c: &Stored) -> Result<()> {
    sqlx::query(
        "INSERT INTO source_credentials (job_id, origin, header, ciphertext, nonce)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(job)
    .bind(&c.origin)
    .bind(&c.header)
    .bind(&c.sealed.ciphertext)
    .bind(&c.sealed.nonce)
    .execute(tx)
    .await?;
    Ok(())
}

/// The credential of `job` or of its parent, with the id of the job it was given to.
pub async fn of_job(pool: &PgPool, job: Uuid) -> Result<Option<(Uuid, Stored)>> {
    let row = sqlx::query(
        "SELECT c.job_id, c.origin, c.header, c.ciphertext, c.nonce
         FROM ingest_jobs j JOIN source_credentials c ON c.job_id IN (j.id, j.parent_job_id)
         WHERE j.id = $1 LIMIT 1",
    )
    .bind(job)
    .fetch_optional(pool)
    .await?;
    row.map(|r| {
        let stored = Stored {
            origin: r.try_get("origin")?,
            header: r.try_get("header")?,
            sealed: Sealed {
                ciphertext: r.try_get("ciphertext")?,
                nonce: r.try_get("nonce")?,
            },
        };
        Ok((r.try_get("job_id")?, stored))
    })
    .transpose()
}

/// Removes the credentials of runs that have ended, children included. Returns how many.
pub async fn sweep(pool: &PgPool) -> Result<u64> {
    Ok(sqlx::query(
        "DELETE FROM source_credentials c USING ingest_jobs j
         WHERE j.id = c.job_id
           AND j.status IN ('completed','failed','rejected','cancelled')
           AND NOT EXISTS (
             SELECT 1 FROM ingest_jobs k WHERE k.parent_job_id = j.id
               AND k.status NOT IN ('completed','failed','rejected','cancelled'))",
    )
    .execute(pool)
    .await?
    .rows_affected())
}
