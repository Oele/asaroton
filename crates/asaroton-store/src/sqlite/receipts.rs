//! Current receipts, independently keyed by room, user, receipt type and thread.

use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use sqlx::{Row, sqlite::SqliteRow, types::Json};

use super::{SqliteStore, streams};
use crate::{Error, Receipt, Result, StreamOrdering, SyncStream, parse_ids};

fn receipt_from_row(row: &SqliteRow) -> Result<Receipt> {
    let bad_id = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
    let thread: String = row.try_get("thread_id")?;
    Ok(Receipt {
        room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?).map_err(bad_id)?,
        user_id: OwnedUserId::try_from(row.try_get::<String, _>("user_id")?).map_err(bad_id)?,
        receipt_type: row.try_get("receipt_type")?,
        thread_id: (!thread.is_empty()).then_some(thread),
        event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?).map_err(bad_id)?,
        data: row.try_get::<Json<serde_json::Value>, _>("data")?.0,
        stream_id: row.try_get("stream_id")?,
    })
}

impl SqliteStore {
    /// Move the current receipt forward and publish the update at its own stream position.
    pub async fn set_receipt(&self, receipt: Receipt) -> Result<Option<i64>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let far_enough: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM receipts r
             WHERE r.room_id = ?1 AND r.user_id = ?2 AND r.receipt_type = ?3 AND r.thread_id = ?4
               AND (r.event_id = ?5 OR EXISTS (
                 SELECT 1 FROM events here JOIN events later ON later.stream_ordering > here.stream_ordering
                 WHERE here.event_id = ?5 AND here.room_id = ?1 AND NOT here.outlier
                   AND later.event_id = r.event_id AND later.room_id = ?1 AND NOT later.outlier)))",
        )
        .bind(receipt.room_id.as_str())
        .bind(receipt.user_id.as_str())
        .bind(&receipt.receipt_type)
        .bind(receipt.thread_id.as_deref().unwrap_or(""))
        .bind(receipt.event_id.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if far_enough {
            return Ok(None);
        }
        let position = streams::advance(&mut tx, SyncStream::Receipts).await?;
        sqlx::query(
            "INSERT INTO receipts (room_id, user_id, receipt_type, thread_id, event_id, data, stream_id)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (room_id, user_id, receipt_type, thread_id) DO UPDATE SET
                event_id = excluded.event_id, data = excluded.data, stream_id = excluded.stream_id",
        )
        .bind(receipt.room_id.as_str())
        .bind(receipt.user_id.as_str())
        .bind(receipt.receipt_type)
        .bind(receipt.thread_id.unwrap_or_default())
        .bind(receipt.event_id.as_str())
        .bind(Json(receipt.data))
        .bind(position)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(position))
    }

    pub async fn receipts_for_room(&self, room_id: &RoomId, since: i64) -> Result<Vec<Receipt>> {
        let rows = sqlx::query(
            "SELECT * FROM receipts WHERE room_id = ? AND stream_id > ? ORDER BY stream_id",
        )
        .bind(room_id.as_str())
        .bind(since)
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    pub async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<Receipt>> {
        let rows =
            sqlx::query("SELECT * FROM receipts WHERE stream_id > ? ORDER BY stream_id LIMIT ?")
                .bind(since)
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.readers)
                .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    pub async fn rooms_with_receipts_since(
        &self,
        rooms: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        let ids = sqlx::query_scalar(
            "SELECT DISTINCT room_id FROM receipts WHERE room_id IN (SELECT value FROM json_each(?))
             AND stream_id > ?",
        )
        .bind(Json(rooms))
        .bind(since)
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn user_receipts(&self, room_id: &RoomId, user_id: &UserId) -> Result<Vec<Receipt>> {
        let rows = sqlx::query(
            "SELECT * FROM receipts WHERE room_id = ? AND user_id = ? ORDER BY stream_id",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    pub async fn user_read_positions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, StreamOrdering)>> {
        let rows: Vec<(String, Option<String>, i64)> = sqlx::query_as(
            "SELECT r.room_id, NULLIF(r.thread_id, ''), e.stream_ordering FROM receipts r
             JOIN events e ON e.event_id = r.event_id AND e.room_id = r.room_id
             WHERE r.user_id = ? AND r.receipt_type IN ('m.read', 'm.read.private')",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(room, thread, position)| {
                let room =
                    OwnedRoomId::try_from(room).map_err(|e| Error::Corrupt(e.to_string()))?;
                Ok((room, thread, position))
            })
            .collect()
    }

    /// Largest receipt position still present in storage.
    pub async fn max_receipt_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id), 0) FROM receipts")
                .fetch_one(&self.readers)
                .await?,
        )
    }
}
