//! Current Matrix read receipts and their committed incremental stream.

use std::collections::BTreeSet;

use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use sqlx::{MySql, Transaction, types::Json};

use super::{MySqlStore, streams};
use crate::{Error, Receipt, Result, StreamOrdering, SyncStream};

#[cfg(test)]
mod tests;

const SELECT_RECEIPTS: &str =
    "SELECT CONVERT(room_id USING utf8mb4) AS room_id, CONVERT(user_id USING utf8mb4) AS user_id,
            CONVERT(receipt_type USING utf8mb4) AS receipt_type, CONVERT(thread_id USING utf8mb4) AS thread_id,
            CONVERT(event_id USING utf8mb4) AS event_id, data, stream_id FROM receipts";

#[derive(sqlx::FromRow)]
struct ReceiptRow {
    room_id: String,
    user_id: String,
    receipt_type: String,
    thread_id: String,
    event_id: String,
    data: Json<serde_json::Value>,
    stream_id: i64,
}

impl TryFrom<ReceiptRow> for Receipt {
    type Error = Error;

    fn try_from(row: ReceiptRow) -> Result<Self> {
        let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
        Ok(Self {
            room_id: OwnedRoomId::try_from(row.room_id).map_err(corrupt)?,
            user_id: OwnedUserId::try_from(row.user_id).map_err(corrupt)?,
            receipt_type: row.receipt_type,
            thread_id: (!row.thread_id.is_empty()).then_some(row.thread_id),
            event_id: OwnedEventId::try_from(row.event_id).map_err(corrupt)?,
            data: row.data.0,
            stream_id: row.stream_id,
        })
    }
}

/// `None` when the receipt is at this event already, or at one that has a later place here.
async fn write_receipt(tx: &mut Transaction<'_, MySql>, receipt: &Receipt) -> Result<Option<i64>> {
    // The stream lock serializes submissions. It comes before the first read, which fixes what
    // this transaction sees.
    streams::lock(tx, SyncStream::Receipts).await?;
    let room = receipt.room_id.as_str().as_bytes();
    let user = receipt.user_id.as_str().as_bytes();
    let ty = receipt.receipt_type.as_bytes();
    let thread = receipt.thread_id.as_deref().unwrap_or("").as_bytes();
    let event = receipt.event_id.as_str().as_bytes();
    let far_enough: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM receipts r
         WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?
           AND r.user_hash = UNHEX(SHA2(?,256)) AND r.user_id = ?
           AND r.type_hash = UNHEX(SHA2(?,256)) AND r.receipt_type = ?
           AND r.thread_hash = UNHEX(SHA2(?,256)) AND r.thread_id = ?
           AND (r.event_id = ? OR EXISTS (
             SELECT 1 FROM events here
             JOIN events later ON later.room_pk = here.room_pk AND later.stream_ordering > here.stream_ordering
             JOIN rooms k ON k.id = here.room_pk
             WHERE here.event_hash = UNHEX(SHA2(?,256)) AND here.event_id = ? AND NOT here.outlier
               AND later.event_hash = UNHEX(SHA2(r.event_id,256)) AND later.event_id = r.event_id AND NOT later.outlier
               AND k.room_id = r.room_id)))",
    )
    .bind(room)
    .bind(room)
    .bind(user)
    .bind(user)
    .bind(ty)
    .bind(ty)
    .bind(thread)
    .bind(thread)
    .bind(event)
    .bind(event)
    .bind(event)
    .fetch_one(&mut **tx)
    .await?;
    if far_enough {
        return Ok(None);
    }
    let pos = streams::advance(tx, SyncStream::Receipts).await?;
    // Compare all four full values before replacing a row. A digest collision on insert fails
    // the whole transaction.
    let updated = sqlx::query(
        "UPDATE receipts SET event_id = ?, data = ?, stream_id = ?
         WHERE room_hash = UNHEX(SHA2(?,256)) AND room_id = ?
           AND user_hash = UNHEX(SHA2(?,256)) AND user_id = ?
           AND type_hash = UNHEX(SHA2(?,256)) AND receipt_type = ?
           AND thread_hash = UNHEX(SHA2(?,256)) AND thread_id = ?",
    )
    .bind(event)
    .bind(Json(&receipt.data))
    .bind(pos)
    .bind(room)
    .bind(room)
    .bind(user)
    .bind(user)
    .bind(ty)
    .bind(ty)
    .bind(thread)
    .bind(thread)
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() == 0 {
        sqlx::query(
            "INSERT INTO receipts (room_id, user_id, receipt_type, thread_id, event_id, data, stream_id)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(room)
        .bind(user)
        .bind(ty)
        .bind(thread)
        .bind(event)
        .bind(Json(&receipt.data))
        .bind(pos)
        .execute(&mut **tx)
        .await?;
    }
    Ok(Some(pos))
}

impl MySqlStore {
    /// Move this user's receipt for exactly this room, type and thread forward.
    pub async fn set_receipt(&self, receipt: Receipt) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        let pos = write_receipt(&mut tx, &receipt).await?;
        tx.commit().await?;
        Ok(pos)
    }

    pub async fn receipts_for_room(&self, room: &RoomId, since: i64) -> Result<Vec<Receipt>> {
        self.receipts_for_room_through(room, since, i64::MAX).await
    }

    /// The room receipts after a client's cursor, up to and including a captured sync position.
    pub async fn receipts_for_room_through(
        &self,
        room: &RoomId,
        after: i64,
        upto: i64,
    ) -> Result<Vec<Receipt>> {
        let room = room.as_str().as_bytes();
        sqlx::query_as::<_, ReceiptRow>(sqlx::AssertSqlSafe(format!(
            "{SELECT_RECEIPTS} WHERE room_hash = UNHEX(SHA2(?,256)) AND room_id = ?
             AND stream_id > ? AND stream_id <= ? ORDER BY stream_id"
        )))
        .bind(room)
        .bind(room)
        .bind(after)
        .bind(upto)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Receipt::try_from)
        .collect()
    }

    pub async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<Receipt>> {
        sqlx::query_as::<_, ReceiptRow>(sqlx::AssertSqlSafe(format!(
            "{SELECT_RECEIPTS} WHERE stream_id > ? ORDER BY stream_id LIMIT ?"
        )))
        .bind(since)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Receipt::try_from)
        .collect()
    }

    pub async fn rooms_with_receipts_since(
        &self,
        rooms: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        // Deduplicate complete IDs before sending the list. SQL DISTINCT on a
        // BLOB can compare only max_sort_length bytes on a MySQL filesort.
        let rooms: BTreeSet<_> = rooms.iter().collect();
        let result: Vec<String> = sqlx::query_scalar(
            "SELECT wanted.id FROM JSON_TABLE(?, '$[*]' COLUMNS (
                ord FOR ORDINALITY, id LONGTEXT CHARACTER SET utf8mb4 PATH '$'
             )) AS wanted
             WHERE EXISTS (SELECT 1 FROM receipts r
               WHERE r.room_hash = UNHEX(SHA2(CAST(wanted.id AS BINARY), 256))
                 AND r.room_id = CAST(wanted.id AS BINARY) AND r.stream_id > ?)
             ORDER BY wanted.ord",
        )
        .bind(Json(rooms))
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        result
            .into_iter()
            .map(|s| OwnedRoomId::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
            .collect()
    }

    pub async fn user_receipts(&self, room: &RoomId, user: &UserId) -> Result<Vec<Receipt>> {
        let room = room.as_str().as_bytes();
        let user = user.as_str().as_bytes();
        sqlx::query_as::<_, ReceiptRow>(sqlx::AssertSqlSafe(format!(
            "{SELECT_RECEIPTS} WHERE room_hash = UNHEX(SHA2(?,256)) AND room_id = ?
               AND user_hash = UNHEX(SHA2(?,256)) AND user_id = ? ORDER BY stream_id"
        )))
        .bind(room)
        .bind(room)
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Receipt::try_from)
        .collect()
    }

    /// Resolve only read receipts whose exact event belongs to this receipt's room.
    pub async fn user_read_positions(
        &self,
        user: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, StreamOrdering)>> {
        let user = user.as_str().as_bytes();
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT CONVERT(r.room_id USING utf8mb4), CONVERT(r.thread_id USING utf8mb4), e.stream_ordering
             FROM receipts r JOIN rooms k ON k.room_hash = r.room_hash AND k.room_id = r.room_id
             JOIN events e ON e.room_pk = k.id AND e.event_hash = UNHEX(SHA2(r.event_id,256)) AND e.event_id = r.event_id
             WHERE r.user_hash = UNHEX(SHA2(?,256)) AND r.user_id = ?
               AND r.receipt_type IN (_binary'm.read', _binary'm.read.private') ORDER BY r.stream_id",
        )
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(room, thread, pos)| {
                let room =
                    OwnedRoomId::try_from(room).map_err(|e| Error::Corrupt(e.to_string()))?;
                Ok((room, (!thread.is_empty()).then_some(thread), pos))
            })
            .collect()
    }

    pub async fn max_receipt_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id), 0) FROM receipts")
                .fetch_one(&self.pool)
                .await?,
        )
    }
}
