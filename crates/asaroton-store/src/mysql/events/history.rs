//! Negative history positions and in-place changes to event placement and rejection.
use ruma::{EventId, OwnedEventId};
use sqlx::{MySql, Transaction};

use super::{MySqlStore, streams};
use crate::{Error, PersistEvent, Result, StateGroupId, StreamOrdering, SyncStream};

async fn backfill_position(tx: &mut Transaction<'_, MySql>) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT position FROM event_backfill_position WHERE singleton=1 FOR UPDATE",
    )
    .fetch_one(&mut **tx)
    .await?)
}

async fn set_backfill_position(tx: &mut Transaction<'_, MySql>, next: i64) -> Result<()> {
    sqlx::query("UPDATE event_backfill_position SET position=? WHERE singleton=1")
        .bind(next)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn next_position(
    tx: &mut Transaction<'_, MySql>,
    ev: &PersistEvent,
) -> Result<i64> {
    if ev.backfilled {
        let previous = backfill_position(tx).await?;
        let next = match ev.stream_ordering {
            Some(n) if n < 0 => n,
            Some(_) => return Err(Error::Refused("backfill position must be negative".into())),
            None => previous
                .checked_sub(1)
                .ok_or_else(|| Error::Refused("backfill stream exhausted".into()))?,
        };
        // A batch can use its already-reserved slots in any order.
        if next < previous {
            set_backfill_position(tx, next).await?;
        }
        return Ok(next);
    }
    if let Some(next) = ev.stream_ordering {
        let changed = sqlx::query(
            "UPDATE sync_stream_positions SET position=? WHERE name='events' AND position<?",
        )
        .bind(next)
        .bind(next)
        .execute(&mut **tx)
        .await?;
        return if changed.rows_affected() == 1 {
            Ok(next)
        } else {
            Err(Error::Refused(
                "live event position has already passed".into(),
            ))
        };
    }
    streams::advance(tx, SyncStream::Events).await
}

impl MySqlStore {
    /// Reserve descending negative positions, independently of the live sync cursor.
    pub async fn reserve_backfill_orderings(&self, n: usize) -> Result<Vec<StreamOrdering>> {
        let mut positions = Vec::new();
        if n == 0 {
            return Ok(positions);
        }
        let count = i64::try_from(n)
            .map_err(|_| Error::Refused("too many backfill positions requested".into()))?;
        positions
            .try_reserve_exact(n)
            .map_err(|_| Error::Refused("too many backfill positions requested".into()))?;
        let mut tx = self.pool.begin().await?;
        let previous = backfill_position(&mut tx).await?;
        let low = previous
            .checked_sub(count)
            .ok_or_else(|| Error::Refused("backfill stream exhausted".into()))?;
        set_backfill_position(&mut tx, low).await?;
        tx.commit().await?;
        positions.extend((low..previous).rev());
        Ok(positions)
    }

    /// Clear the rejection in place, including outliers reconsidered for authorization.
    /// Returns how many there were, and whether one of them is no outlier.
    pub async fn clear_rejected(&self, event_ids: &[OwnedEventId]) -> Result<(u64, bool)> {
        if event_ids.is_empty() {
            return Ok((0, false));
        }
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        let found: Vec<(i64, bool)> = sqlx::query_as(
            "SELECT DISTINCT e.id, e.outlier FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
               JOIN events e ON e.event_hash=UNHEX(SHA2(CAST(ids.id AS BINARY),256)) AND e.event_id=CAST(ids.id AS BINARY)
             WHERE e.rejected"
        ).bind(sqlx::types::Json(event_ids)).fetch_all(&mut *tx).await?;
        let placed = found.iter().any(|(_, outlier)| !outlier);
        let keys: Vec<i64> = found.into_iter().map(|(key, _)| key).collect();
        let result = sqlx::query(
            "UPDATE events e JOIN JSON_TABLE(?, '$[*]' COLUMNS (pk BIGINT PATH '$')) changed ON e.id=changed.pk
             SET e.rejected=FALSE"
        ).bind(sqlx::types::Json(&keys)).execute(&mut *tx).await?;
        super::super::redactions::settle_accepted(&mut tx, event_ids).await?;
        let retain = self.retain_search_plaintext();
        for key in keys {
            super::super::search_index::refresh(&mut tx, key, retain).await?;
        }
        tx.commit().await?;
        Ok((result.rows_affected(), placed))
    }

    /// Attach known room state to an event at its existing ordering.
    pub async fn de_outlier(&self, id: &EventId, group: StateGroupId) -> Result<()> {
        let bytes = id.as_str().as_bytes();
        sqlx::query("UPDATE events SET outlier=FALSE, state_group=? WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=?")
            .bind(group).bind(bytes).bind(bytes).execute(&self.pool).await?;
        Ok(())
    }
}
