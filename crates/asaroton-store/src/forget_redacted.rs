//! What was deleted before the server forgot it at once (tracker #505).
//!
//! `events.original_json` once held the whole event from before its redaction. Now it holds what
//! [`crate::kept_of_redacted`] leaves of that. The rows of before are done once, a batch at a
//! time, by a job that the migration queues.
use async_trait::async_trait;

#[async_trait]
pub trait ForgetRedactedStore: Send + Sync {
    /// Do at most one batch, with its checkpoint. False when there is nothing left to do.
    async fn forget_redacted_step(&self) -> crate::Result<bool>;
}

pub(crate) const BATCH: i64 = 500;
pub(crate) const PENDING: &str = "SELECT EXISTS(SELECT 1 FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='forget_redacted' AND j.phase IN ('queued','active'))";
pub(crate) const JOB: &str = "SELECT j.cursor_pos,j.end_pos,j.repaired FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='forget_redacted' AND j.phase IN ('queued','active')";

macro_rules! forget_redacted_store {
    ($store:ident,$driver:ident,$read:ident,$write:ident) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::ForgetRedactedStore for $store {
            async fn forget_redacted_step(&self) -> crate::Result<bool> {
                use crate::forget_redacted::{BATCH, JOB, PENDING};
                // No writer lock while idle, including on SQLite.
                let pending: bool = sqlx::query_scalar(PENDING).fetch_one(&self.$read).await?;
                if !pending {
                    return Ok(false);
                }
                let begin = std::time::Instant::now();
                let mut tx = self.$write.begin().await?;
                // One batch at a time, also with two instances of the server.
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let job: Option<(i64, i64, i64)> =
                    sqlx::query_as(JOB).fetch_optional(&mut *tx).await?;
                let Some((cursor, end, before)) = job else {
                    tx.rollback().await?;
                    return Ok(false);
                };
                // By position, whether redacted or not: a table of many events with few that are
                // redacted costs no long read.
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "SELECT stream_ordering,original_json FROM events WHERE stream_ordering>",
                );
                query
                    .push_bind(cursor)
                    .push(" AND stream_ordering<=")
                    .push_bind(end)
                    .push(" ORDER BY stream_ordering LIMIT ")
                    .push_bind(BATCH);
                let rows: Vec<(i64, Option<String>)> =
                    query.build_query_as().fetch_all(&mut *tx).await?;
                let mut forgotten = 0_i64;
                for (position, original) in &rows {
                    let Some(original) = original else { continue };
                    let kept = crate::kept_of_redacted(original);
                    if &kept == original {
                        continue;
                    }
                    let mut write = sqlx::QueryBuilder::<sqlx::$driver>::new(
                        "UPDATE events SET original_json=",
                    );
                    write
                        .push_bind(kept)
                        .push(" WHERE stream_ordering=")
                        .push_bind(position);
                    write.build().execute(&mut *tx).await?;
                    forgotten += 1;
                }
                let read = i64::try_from(rows.len()).unwrap_or(BATCH);
                let last = rows.last().map_or(end, |r| r.0);
                let done = read < BATCH || last >= end;
                let elapsed = i64::try_from(begin.elapsed().as_millis())
                    .unwrap_or(i64::MAX)
                    .max(1);
                let mut record =
                    sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_jobs SET phase=");
                record
                    .push_bind(if done { "complete" } else { "active" })
                    .push(",cursor_pos=")
                    .push_bind(last)
                    .push(",item_count=item_count+")
                    .push_bind(read)
                    .push(",elapsed_ms=elapsed_ms+")
                    .push_bind(elapsed)
                    .push(",repaired=repaired+")
                    .push_bind(forgotten)
                    .push(" WHERE job_name='forget_redacted'");
                record.build().execute(&mut *tx).await?;
                tx.commit().await?;
                if done && before + forgotten > 0 {
                    tracing::info!(
                        events = before + forgotten,
                        "the content of events that were redacted before is no longer stored"
                    );
                }
                Ok(true)
            }
        }
    };
}
pub(crate) use forget_redacted_store;
