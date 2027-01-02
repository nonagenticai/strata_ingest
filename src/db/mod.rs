//! Postgres access: jobs (`jobs`), the persisted step queue (`steps`), stored blobs (`assets`)
//! and textual artefacts (`artifacts`), provider registrations per tenant (`providers`) and per
//! store (`store_providers`).

use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgPool};

use crate::error::Result;

pub mod artifacts;
pub mod assets;
pub mod jobs;
pub mod outbox;
pub mod providers;
pub mod source_credentials;
pub mod source_events;
pub mod source_items;
pub mod source_sitemaps;
pub mod steps;
pub mod store_providers;

/// `serve`: how long startup keeps retrying the DB connect + migrations before it gives up and
/// the process exits non-zero (rulings: a Postgres blip during a rollout must not crash-loop
/// the pod; the API answers 503 `not_ready` meanwhile).
pub const STARTUP_DB_DEADLINE: Duration = Duration::from_secs(120);
/// First and largest pause between two startup attempts (doubling in between).
pub const STARTUP_RETRY_MIN: Duration = Duration::from_secs(1);
pub const STARTUP_RETRY_MAX: Duration = Duration::from_secs(10);

/// Connections for `workers` workers. A delivery or a removal keeps one while it waits for strata and
/// needs a second one to finish: with too few, workers that hold the first would wait for each other.
/// The rest is for the API and the lease heartbeats.
fn pool_size(workers: usize) -> u32 {
    u32::try_from(workers.saturating_mul(2).saturating_add(8)).unwrap_or(u32::MAX)
}

/// A pool for `workers` workers that connects on first use (no I/O here). Each acquire gives up
/// after 5 s.
pub fn connect_lazy(url: &str, workers: usize) -> Result<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(pool_size(workers))
        .acquire_timeout(Duration::from_secs(5))
        .connect_lazy(url)?)
}

/// Applies the embedded migrations. sqlx serialises concurrent migrators with an advisory lock,
/// which a failed run leaves on its connection: back in the pool, that connection would keep every
/// other replica from migrating. So it gets one of its own, closed afterwards.
pub async fn migrate(pool: &PgPool) -> Result<()> {
    let mut conn = pool.acquire().await?.detach();
    let migrated = sqlx::migrate!("./migrations")
        .run_direct(None, &mut conn, false)
        .await;
    let _ = conn.close().await;
    Ok(migrated?)
}

/// Open a pool and apply the embedded migrations. If the DB is unreachable this returns
/// `IngestError::Db` (no retry: `migrate` and tests).
pub async fn connect(url: &str) -> Result<PgPool> {
    let pool = connect_lazy(url, 1)?;
    migrate(&pool).await?;
    Ok(pool)
}

/// [`migrate`], retried with a doubling pause (`STARTUP_RETRY_MIN`..`STARTUP_RETRY_MAX`) until it
/// succeeds or `deadline` has passed (then the last error). Every failed attempt is logged.
pub async fn migrate_with_retry(pool: &PgPool, deadline: Duration) -> Result<()> {
    let start = tokio::time::Instant::now();
    let mut pause = STARTUP_RETRY_MIN;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        match migrate(pool).await {
            Ok(()) => {
                if attempt > 1 {
                    tracing::info!(attempt, "database reachable; migrations applied");
                }
                return Ok(());
            }
            Err(e) => {
                let elapsed = start.elapsed();
                if elapsed + pause > deadline {
                    tracing::error!(
                        attempt,
                        error = %e,
                        elapsed_s = elapsed.as_secs(),
                        "database still unreachable at startup; giving up"
                    );
                    return Err(e);
                }
                tracing::warn!(
                    attempt,
                    error = %e,
                    retry_in_s = pause.as_secs_f64(),
                    "database not ready at startup (connect/migrate failed); retrying"
                );
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(STARTUP_RETRY_MAX);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_worker_can_hold_a_page_and_still_finish() {
        for workers in [1, 4, 16, 64] {
            let pool = connect_lazy("postgres://x:y@127.0.0.1:1/none", workers).unwrap();
            let max = pool.options().get_max_connections() as usize;
            assert!(max > 2 * workers, "{workers} workers, {max} connections");
        }
    }
}
