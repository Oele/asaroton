//! Sticky events stay available to incremental sync until their original expiry.

use asaroton_core::{Pdu, sticky::Sticky};
use ruma::{OwnedEventId, RoomId, ServerName};
use sqlx::{AssertSqlSafe, SqliteConnection};

use super::{SqliteStore, streams};
use crate::postgres::{EVENT_COLUMNS, EventRow, MAX_SOFT_FAILED_STICKY, MAX_STICKY_PER_SENDER};
use crate::{Result, StoredEvent, StreamOrdering, SyncStream, Ts, now_ts, parse_ids, uint_to_i64};

pub(super) async fn record_sticky(
    conn: &mut SqliteConnection,
    pdu: &Pdu,
    ordering: StreamOrdering,
    received_ts: Ts,
    soft_failed: bool,
) -> Result<()> {
    let Some(sticky) = Sticky::of_canonical(pdu.raw()) else {
        return Ok(());
    };
    let now = now_ts();
    let expires_at = sticky.expires_at(uint_to_i64(pdu.origin_server_ts().0), received_ts);
    if pdu.state_key().is_some() || expires_at <= now {
        return Ok(());
    }

    if soft_failed {
        sqlx::query(
            "INSERT INTO soft_failed_sticky (event_id, room_id, expires_at) VALUES (?, ?, ?)
             ON CONFLICT(event_id) DO NOTHING",
        )
        .bind(pdu.event_id().as_str())
        .bind(pdu.room_id().as_str())
        .bind(expires_at)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "DELETE FROM soft_failed_sticky WHERE event_id IN (
                SELECT s.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
                WHERE s.room_id = ? AND s.expires_at > ? AND e.sender = ?
                ORDER BY e.stream_ordering DESC LIMIT -1 OFFSET ?)",
        )
        .bind(pdu.room_id().as_str())
        .bind(now)
        .bind(pdu.sender().as_str())
        .bind(MAX_STICKY_PER_SENDER)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "DELETE FROM soft_failed_sticky WHERE event_id IN (
                SELECT s.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
                WHERE s.room_id = ? AND s.expires_at > ?
                ORDER BY ROW_NUMBER() OVER (
                        PARTITION BY substr(e.sender, instr(e.sender, ':') + 1)
                        ORDER BY e.stream_ordering DESC),
                    e.stream_ordering DESC LIMIT -1 OFFSET ?)",
        )
        .bind(pdu.room_id().as_str())
        .bind(now)
        .bind(MAX_SOFT_FAILED_STICKY)
        .execute(conn)
        .await?;
        return Ok(());
    }

    sqlx::query(
        "INSERT INTO sticky_events (event_id, room_id, sender, stream_ordering, expires_at)
         VALUES (?, ?, ?, ?, ?) ON CONFLICT(event_id) DO UPDATE SET stream_ordering = excluded.stream_ordering",
    )
    .bind(pdu.event_id().as_str())
    .bind(pdu.room_id().as_str())
    .bind(pdu.sender().as_str())
    .bind(ordering)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM sticky_events WHERE event_id IN (
            SELECT event_id FROM sticky_events WHERE room_id = ? AND sender = ? AND expires_at > ?
            ORDER BY stream_ordering DESC LIMIT -1 OFFSET ?)",
    )
    .bind(pdu.room_id().as_str())
    .bind(pdu.sender().as_str())
    .bind(now)
    .bind(MAX_STICKY_PER_SENDER)
    .execute(conn)
    .await?;
    Ok(())
}

impl SqliteStore {
    /// Active sticky events in the room in the stream interval (after, upto].
    pub async fn sticky_events(
        &self,
        room_id: &RoomId,
        now: Ts,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let query = format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s JOIN events e ON e.event_id = s.event_id
             JOIN rooms r ON r.room_id = e.room_id WHERE s.room_id = ? AND s.expires_at > ?
               AND s.stream_ordering > ? AND s.stream_ordering <= ?
               AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed
             ORDER BY s.stream_ordering LIMIT ?"
        );
        sqlx::query_as::<_, EventRow>(AssertSqlSafe(query))
            .bind(room_id.as_str())
            .bind(now)
            .bind(after)
            .bind(upto)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?
            .into_iter()
            .map(StoredEvent::try_from)
            .collect()
    }

    /// The active sticky events that the server's users sent to the room.
    pub async fn sticky_events_of_server(
        &self,
        room_id: &RoomId,
        now: Ts,
        server: &ServerName,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let query = format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s JOIN events e ON e.event_id = s.event_id
             JOIN rooms r ON r.room_id = e.room_id WHERE s.room_id = ? AND s.expires_at > ?
               AND substr(e.sender, instr(e.sender, ':') + 1) = ?
               AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed
             ORDER BY s.stream_ordering LIMIT ?"
        );
        sqlx::query_as::<_, EventRow>(AssertSqlSafe(query))
            .bind(room_id.as_str())
            .bind(now)
            .bind(server.as_str())
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?
            .into_iter()
            .map(StoredEvent::try_from)
            .collect()
    }

    /// Expire sticky events and pending state checks in one transaction.
    pub async fn prune_expired_sticky(&self, now: Ts) -> Result<u64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let mut count = 0;
        for query in [
            "DELETE FROM sticky_events WHERE expires_at <= ?",
            "DELETE FROM soft_failed_sticky WHERE expires_at <= ?",
        ] {
            count += sqlx::query(query)
                .bind(now)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        }
        tx.commit().await?;
        Ok(count)
    }

    /// Unexpired soft-failed sticky events for the next authorization check, oldest first.
    pub async fn soft_failed_sticky_ids(
        &self,
        room_id: &RoomId,
        now: Ts,
    ) -> Result<Vec<OwnedEventId>> {
        let ids = sqlx::query_scalar(
            "SELECT e.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
             WHERE s.room_id = ? AND s.expires_at > ? AND e.soft_failed
             ORDER BY e.stream_ordering LIMIT ?",
        )
        .bind(room_id.as_str())
        .bind(now)
        .bind(MAX_SOFT_FAILED_STICKY)
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(ids))
    }

    /// Place a newly authorized sticky event at a fresh live position, retaining its expiry.
    pub async fn accept_soft_failed_sticky(
        &self,
        ev: &StoredEvent,
    ) -> Result<Option<StreamOrdering>> {
        let id = ev.event_id().as_str();
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let received: Option<Ts> = sqlx::query_scalar(
            "SELECT received_ts FROM events WHERE event_id = ? AND soft_failed AND NOT rejected AND NOT outlier",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM soft_failed_sticky WHERE event_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let Some(received) = received else {
            tx.commit().await?;
            return Ok(None);
        };
        let ordering = streams::advance(&mut tx, SyncStream::Events).await?;
        sqlx::query("UPDATE events SET soft_failed = 0, stream_ordering = ? WHERE event_id = ?")
            .bind(ordering)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        record_sticky(&mut tx, &ev.pdu, ordering, received, false).await?;
        tx.commit().await?;
        Ok(Some(ordering))
    }
}
