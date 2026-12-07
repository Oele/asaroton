//! Retention applies to outcomes, independently of the sender's event-to-delay mapping.
use std::cmp::Reverse;

use sqlx::types::Json;

use super::MySqlStore;
use crate::{Result, Ts};

pub(super) async fn prune(store: &MySqlStore, before: Ts, keep_per_user: i64) -> Result<u64> {
    let mut tx = store.pool.begin().await?;
    let aged = sqlx::query(
        "DELETE FROM delayed_events WHERE finalised_ts IS NOT NULL AND (finalised_ts<? OR ?<=0)",
    )
    .bind(before)
    .bind(keep_per_user)
    .execute(&mut *tx)
    .await?;
    let mut removed = aged.rows_affected();

    // Only read individual records for users whose retained history exceeds the
    // cap. Keep the row locks until the delete: an unfinalised send is pending again.
    let groups: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT user_hash FROM delayed_events WHERE finalised_ts IS NOT NULL
         GROUP BY user_hash HAVING COUNT(*)>? ORDER BY user_hash",
    )
    .bind(keep_per_user)
    .fetch_all(&mut *tx)
    .await?;
    let keep = usize::try_from(keep_per_user).unwrap_or(usize::MAX);
    for group in groups {
        let mut rows: Vec<(Vec<u8>, Ts, Vec<u8>, i64)> = sqlx::query_as(
            "SELECT user_id,finalised_ts,delay_id,id FROM delayed_events
             WHERE user_hash=? AND finalised_ts IS NOT NULL FOR UPDATE",
        )
        .bind(group)
        .fetch_all(&mut *tx)
        .await?;
        // Rank complete IDs, including suffixes beyond MySQL's BLOB sort prefix.
        rows.sort_unstable_by(|a, b| (&a.0, Reverse(a.1), &a.2).cmp(&(&b.0, Reverse(b.1), &b.2)));
        for user in rows.chunk_by(|a, b| a.0 == b.0) {
            for batch in user.get(keep..).unwrap_or_default().chunks(512) {
                let ids: Vec<_> = batch.iter().map(|row| row.3).collect();
                removed += sqlx::query(
                    "DELETE d FROM delayed_events d
                     JOIN JSON_TABLE(?, '$[*]' COLUMNS (id BIGINT PATH '$')) ids ON d.id=ids.id",
                )
                .bind(Json(ids))
                .execute(&mut *tx)
                .await?
                .rows_affected();
            }
        }
    }
    tx.commit().await?;
    Ok(removed)
}
