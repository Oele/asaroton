//! What was deleted before the server forgot it at once (tracker #505).
//!
//! `events.original_json` once held the whole event from before its redaction. Now it holds what
//! [`crate::kept_of_redacted`] leaves of that. The rows of before are done once, a batch at a
//! time, by a job that the migration queues.
use async_trait::async_trait;

#[async_trait]
pub trait ForgetRedactedStore: Send + Sync {
    /// Do at most one step, with its checkpoint. False when there is nothing left to do.
    async fn forget_redacted_step(&self) -> crate::Result<bool>;
}

pub(crate) const BATCH: i64 = 500;
pub(crate) const JOB: &str = "SELECT j.cursor_pos,j.end_pos,j.repaired FROM background_jobs j
    JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND j.job_name='forget_redacted' AND j.phase IN ('queued','active')";

macro_rules! forget_redacted_store {
    ($store:ident,$driver:ident,$read:ident,$write:ident) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::ForgetRedactedStore for $store {
            async fn forget_redacted_step(&self) -> crate::Result<bool> {
                use crate::forget_redacted::{BATCH, JOB};
                // Read before the transaction: no writer lock while idle or during a long read.
                // What is read stays right, as nothing puts a whole event back.
                let job: Option<(i64, i64, i64)> =
                    sqlx::query_as(JOB).fetch_optional(&self.$read).await?;
                let Some((cursor, end, before)) = job else {
                    return Ok(false);
                };
                let begin = std::time::Instant::now();
                // By position, whether redacted or not: a table of many events with few that are
                // redacted costs no long read. An event can move meanwhile, to a place that was
                // read or that is outside the range. So in the end one read of the whole table
                // has to find nothing.
                let whole_table = cursor >= end;
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "SELECT stream_ordering,original_json FROM events WHERE ",
                );
                if whole_table {
                    query.push("original_json IS NOT NULL AND original_json<>'{}'");
                } else {
                    query
                        .push("stream_ordering>")
                        .push_bind(cursor)
                        .push(" AND stream_ordering<=")
                        .push_bind(end)
                        .push(" ORDER BY stream_ordering LIMIT ")
                        .push_bind(BATCH);
                }
                let rows: Vec<(i64, Option<String>)> =
                    query.build_query_as().fetch_all(&self.$read).await?;
                let mut tx = self.$write.begin().await?;
                // One step at a time, also with two instances of the server.
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let now: Option<(i64, i64, i64)> =
                    sqlx::query_as(JOB).fetch_optional(&mut *tx).await?;
                if now != job {
                    tx.rollback().await?;
                    return Ok(true);
                }
                let (mut whole, mut forgotten) = (0_i64, 0_i64);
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
                        .push(" WHERE original_json IS NOT NULL AND stream_ordering=")
                        .push_bind(position);
                    let written = write.build().execute(&mut *tx).await?.rows_affected();
                    whole += 1;
                    forgotten += i64::try_from(written).unwrap_or(0);
                }
                let read = i64::try_from(rows.len()).unwrap_or(BATCH);
                let reached = match rows.last() {
                    Some((position, _)) if !whole_table && read == BATCH => *position,
                    _ => end,
                };
                let done = whole_table && whole == 0;
                let elapsed = i64::try_from(begin.elapsed().as_millis())
                    .unwrap_or(i64::MAX)
                    .max(1);
                let mut record =
                    sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_jobs SET phase=");
                record
                    .push_bind(if done { "complete" } else { "active" })
                    .push(",cursor_pos=")
                    .push_bind(reached)
                    .push(",item_count=item_count+")
                    .push_bind(if whole_table { 0 } else { read })
                    .push(",elapsed_ms=elapsed_ms+")
                    .push_bind(elapsed)
                    .push(",repaired=repaired+")
                    .push_bind(forgotten)
                    .push(" WHERE job_name='forget_redacted'");
                record.build().execute(&mut *tx).await?;
                tx.commit().await?;
                if done && before > 0 {
                    tracing::info!(
                        events = before,
                        "the content of events that were redacted before is no longer stored"
                    );
                }
                Ok(true)
            }
        }
    };
}
pub(crate) use forget_redacted_store;
