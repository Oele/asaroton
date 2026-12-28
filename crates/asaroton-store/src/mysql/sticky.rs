//! Active and soft-failed sticky projections share the event's identity and first receipt time.
use asaroton_core::{Pdu, canonical, sticky::Sticky};
use ruma::{OwnedEventId, RoomId, ServerName};
use sqlx::{MySql, Transaction};

use super::{MySqlStore, events::EVENT_COLUMNS, streams};
use crate::postgres::{EventRow, MAX_SOFT_FAILED_STICKY, MAX_STICKY_PER_SENDER};
use crate::{Result, StoredEvent, StreamOrdering, SyncStream, Ts, now_ts, parse_ids};

#[cfg(test)]
mod tests;

/// The caller holds the event stream lock and has assigned the final position.
/// For a promotion the source is the persisted PDU, which may have since been redacted.
pub(super) async fn record_sticky(
    tx: &mut Transaction<'_, MySql>,
    pk: i64,
    room: i64,
    new: Option<&Pdu>,
    soft_failed: bool,
) -> Result<()> {
    let incoming = new.and_then(|pdu| Sticky::of_canonical(pdu.raw()));
    if new.is_some_and(|pdu| pdu.state_key().is_some() || incoming.is_none()) {
        return Ok(());
    }
    let Some((sent, received, sender, stored)) =
        sqlx::query_as::<_, (Ts, Ts, Vec<u8>, Option<String>)>(
            "SELECT origin_server_ts, received_ts, sender, IF(?, NULL, json) FROM events
         WHERE id=? AND room_pk=? AND state_key IS NULL",
        )
        .bind(new.is_some())
        .bind(pk)
        .bind(room)
        .fetch_optional(&mut **tx)
        .await?
    else {
        return Ok(());
    };
    let marker = match stored {
        Some(json) => Sticky::of_canonical(&canonical::from_stored(&json)?),
        None => incoming,
    };
    let Some(marker) = marker else {
        return Ok(());
    };
    let expires = marker.expires_at(sent, received);
    let now = now_ts();
    if expires <= now {
        return Ok(());
    }
    let insert = if soft_failed {
        "INSERT INTO soft_failed_sticky (event_pk,room_pk,expires_at) VALUES (?,?,?)
         ON DUPLICATE KEY UPDATE event_pk=soft_failed_sticky.event_pk"
    } else {
        "INSERT INTO sticky_events (event_pk,room_pk,expires_at) VALUES (?,?,?)
         ON DUPLICATE KEY UPDATE event_pk=sticky_events.event_pk"
    };
    sqlx::query(insert)
        .bind(pk)
        .bind(room)
        .bind(expires)
        .execute(&mut **tx)
        .await?;
    // LIMIT materializes the subquery before deleting overflow rows from its source.
    let table = if soft_failed {
        "soft_failed_sticky"
    } else {
        "sticky_events"
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {table} WHERE event_pk IN (SELECT event_pk FROM (
            SELECT s.event_pk FROM {table} s JOIN events e ON e.id=s.event_pk AND e.room_pk=s.room_pk
            WHERE s.room_pk=? AND e.sender=? AND s.expires_at>? ORDER BY e.stream_ordering DESC
            LIMIT 18446744073709551615 OFFSET ?
         ) overflow_rows)"
    )))
    .bind(room)
    .bind(sender)
    .bind(now)
    .bind(MAX_STICKY_PER_SENDER)
    .execute(&mut **tx)
    .await?;
    if soft_failed {
        sqlx::query(
            "DELETE FROM soft_failed_sticky WHERE event_pk IN (SELECT event_pk FROM (
                SELECT s.event_pk FROM soft_failed_sticky s JOIN events e ON e.id=s.event_pk AND e.room_pk=s.room_pk
                WHERE s.room_pk=? AND s.expires_at>?
                ORDER BY ROW_NUMBER() OVER (
                        PARTITION BY SUBSTRING(e.sender,LOCATE(0x3a,e.sender)+1)
                        ORDER BY e.stream_ordering DESC),
                    e.stream_ordering DESC LIMIT 18446744073709551615 OFFSET ?
             ) overflow_rows)",
        )
        .bind(room)
        .bind(now)
        .bind(MAX_SOFT_FAILED_STICKY)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

impl MySqlStore {
    pub async fn sticky_events(
        &self,
        room: &RoomId,
        now: Ts,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let room = room.as_str().as_bytes();
        sqlx::query_as::<_,EventRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s JOIN events e ON e.id=s.event_pk AND e.room_pk=s.room_pk
             JOIN rooms r ON r.id=s.room_pk WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
             AND s.expires_at>? AND e.stream_ordering>? AND e.stream_ordering<=?
             AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed ORDER BY e.stream_ordering LIMIT ?"
        ))).bind(room).bind(room).bind(now).bind(after).bind(upto).bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool).await?.into_iter().map(StoredEvent::try_from).collect()
    }

    pub async fn sticky_events_of_server(
        &self,
        room: &RoomId,
        now: Ts,
        server: &ServerName,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let room = room.as_str().as_bytes();
        sqlx::query_as::<_,EventRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s JOIN events e ON e.id=s.event_pk AND e.room_pk=s.room_pk
             JOIN rooms r ON r.id=s.room_pk WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
             AND s.expires_at>? AND SUBSTRING(e.sender,LOCATE(0x3a,e.sender)+1)=?
             AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed ORDER BY e.stream_ordering LIMIT ?"
        ))).bind(room).bind(room).bind(now).bind(server.as_str().as_bytes()).bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool).await?.into_iter().map(StoredEvent::try_from).collect()
    }

    pub async fn soft_failed_sticky_ids(
        &self,
        room: &RoomId,
        now: Ts,
    ) -> Result<Vec<OwnedEventId>> {
        let room = room.as_str().as_bytes();
        let ids = sqlx::query_scalar(
            "SELECT CONVERT(e.event_id USING utf8mb4) FROM soft_failed_sticky s
             JOIN events e ON e.id=s.event_pk AND e.room_pk=s.room_pk
             JOIN rooms r ON r.id=s.room_pk WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
             AND s.expires_at>? AND e.soft_failed ORDER BY e.stream_ordering LIMIT ?",
        )
        .bind(room)
        .bind(room)
        .bind(now)
        .bind(MAX_SOFT_FAILED_STICKY)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn prune_expired_sticky(&self, now: Ts) -> Result<u64> {
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        let mut removed = 0;
        for delete in [
            "DELETE FROM sticky_events WHERE expires_at<=?",
            "DELETE FROM soft_failed_sticky WHERE expires_at<=?",
        ] {
            removed += sqlx::query(delete)
                .bind(now)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        }
        tx.commit().await?;
        Ok(removed)
    }

    pub async fn accept_soft_failed_sticky(
        &self,
        ev: &StoredEvent,
    ) -> Result<Option<StreamOrdering>> {
        let id = ev.event_id().as_str().as_bytes();
        let room = ev.pdu.room_id().as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        let found: Option<(i64, i64, bool)> = sqlx::query_as(
            "SELECT e.id, e.room_pk, e.soft_failed AND NOT e.rejected AND NOT e.outlier
             FROM events e JOIN rooms r ON r.id=e.room_pk
             WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=? AND r.room_id=? FOR UPDATE",
        )
        .bind(id)
        .bind(id)
        .bind(room)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((pk, room, eligible)) = found else {
            tx.commit().await?;
            return Ok(None);
        };
        sqlx::query("DELETE FROM soft_failed_sticky WHERE event_pk=?")
            .bind(pk)
            .execute(&mut *tx)
            .await?;
        let position = if eligible {
            let at = streams::advance(&mut tx, SyncStream::Events).await?;
            sqlx::query("UPDATE events SET soft_failed=FALSE, stream_ordering=? WHERE id=?")
                .bind(at)
                .bind(pk)
                .execute(&mut *tx)
                .await?;
            super::search_index::refresh(&mut tx, pk, self.retain_search_plaintext()).await?;
            record_sticky(&mut tx, pk, room, None, false).await?;
            Some(at)
        } else {
            None
        };
        tx.commit().await?;
        Ok(position)
    }
}
