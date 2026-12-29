//! Stored event lookup and the room, application-service and push timelines.

use std::collections::BTreeSet;

use ruma::{EventId, OwnedEventId, OwnedRoomId, ServerName};
use sqlx::{AssertSqlSafe, types::Json};

use super::{MySqlStore, events::EVENT_COLUMNS};
use crate::{Error, Result, StoredEvent, StreamOrdering, Ts, postgres::EventRow, sized};

#[cfg(test)]
mod tests;
mod timeline;

const EVENTS: &str = "FROM events e JOIN rooms r ON r.id = e.room_pk";
const ROOM: &str = "r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?";
const VISIBLE: &str = "NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed";
const BATCH_IDS: &str =
    "FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
     JOIN events e ON e.event_hash = UNHEX(SHA2(CAST(ids.id AS BINARY),256))
         AND e.event_id = CAST(ids.id AS BINARY)";

fn event_query(clause: &str) -> AssertSqlSafe<String> {
    AssertSqlSafe(format!("SELECT {EVENT_COLUMNS} {EVENTS} {clause}"))
}

fn decoded(rows: Vec<EventRow>) -> Result<Vec<StoredEvent>> {
    rows.into_iter().map(StoredEvent::try_from).collect()
}

fn event_id(id: String) -> Result<OwnedEventId> {
    OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

fn room_id(id: String) -> Result<OwnedRoomId> {
    OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

impl MySqlStore {
    pub async fn get_events(&self, ids: &[OwnedEventId]) -> Result<Vec<StoredEvent>> {
        let rows = sqlx::query_as::<_, EventRow>(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} {BATCH_IDS} JOIN rooms r ON r.id = e.room_pk"
        )))
        .bind(Json(ids.iter().collect::<BTreeSet<_>>()))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    pub async fn event_sizes(&self, ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, i64)>> {
        let rows = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT CONVERT(e.event_id USING utf8mb4),
                OCTET_LENGTH(e.json) + COALESCE(OCTET_LENGTH(e.original_json), 0) {BATCH_IDS}"
        )))
        .bind(Json(ids.iter().collect::<BTreeSet<_>>()))
        .fetch_all(&self.pool)
        .await?;
        sized(rows)
    }

    pub async fn have_events(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
            "SELECT CONVERT(e.event_id USING utf8mb4) {BATCH_IDS}"
        )))
        .bind(Json(ids.iter().collect::<BTreeSet<_>>()))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(event_id)
        .collect()
    }

    pub async fn rejected_outliers(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
            "SELECT CONVERT(e.event_id USING utf8mb4) {BATCH_IDS} AND e.rejected AND e.outlier"
        )))
        .bind(Json(ids.iter().collect::<BTreeSet<_>>()))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(event_id)
        .collect()
    }

    pub async fn rooms_of_events(
        &self,
        ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedRoomId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT CONVERT(e.event_id USING utf8mb4), CONVERT(r.room_id USING utf8mb4)
             {BATCH_IDS} JOIN rooms r ON r.id = e.room_pk"
        )))
        .bind(Json(ids.iter().collect::<BTreeSet<_>>()))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(event, room)| Ok((event_id(event)?, room_id(room)?)))
            .collect()
    }

    /// The physical row at a stream position, including hidden events and backfill.
    pub async fn event_at_stream_ordering(&self, at: i64) -> Result<Option<StoredEvent>> {
        sqlx::query_as::<_, EventRow>(event_query("WHERE e.stream_ordering = ?"))
            .bind(at)
            .fetch_optional(&self.pool)
            .await?
            .map(StoredEvent::try_from)
            .transpose()
    }

    pub async fn max_stream_ordering(&self) -> Result<StreamOrdering> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_ordering),0) FROM events")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn stream_to_topological(
        &self,
        id: &EventId,
    ) -> Result<Option<(i64, StreamOrdering)>> {
        // Pagination tokens carry the signed PDU's depth. Initial sync orders the
        // timeline by local graph topology instead.
        let id = id.as_str().as_bytes();
        Ok(sqlx::query_as("SELECT depth, stream_ordering FROM events WHERE event_hash = UNHEX(SHA2(?,256)) AND event_id = ?")
            .bind(id).bind(id).fetch_optional(&self.pool).await?)
    }

    pub async fn events_after(
        &self,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        // InnoDB publishes the stream counter and event together under the same writer lock.
        let rows = sqlx::query_as::<_, EventRow>(event_query(&format!(
            "WHERE e.stream_ordering > ? AND {VISIBLE} ORDER BY e.stream_ordering LIMIT ?"
        )))
        .bind(after.max(0))
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    pub async fn events_of_server(
        &self,
        server: &ServerName,
        after: StreamOrdering,
        received_by: Ts,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let mut rows = sqlx::query_as::<_, EventRow>(event_query(
            "WHERE e.stream_ordering > ? AND e.received_ts <= ?
             AND SUBSTRING(e.sender,LOCATE(0x3a,e.sender)+1) = ?
             AND NOT e.outlier AND NOT e.rejected
             ORDER BY e.stream_ordering DESC LIMIT ?",
        ))
        .bind(after.max(0))
        .bind(received_by)
        .bind(server.as_str().as_bytes())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.reverse();
        decoded(rows)
    }

    pub async fn events_for_appservices(
        &self,
        after: StreamOrdering,
        upto: Option<StreamOrdering>,
        limit: usize,
        server: &ServerName,
    ) -> Result<Vec<StoredEvent>> {
        let rows = sqlx::query_as::<_, EventRow>(event_query(
            "WHERE e.stream_ordering > ? AND e.stream_ordering <= ?
             AND NOT e.rejected AND NOT e.soft_failed
             AND (NOT e.outlier OR (e.event_type = _binary'm.room.member'
                 AND SUBSTRING(e.state_key,LOCATE(0x3a,e.state_key)+1) = ?
                 AND EXISTS (SELECT 1 FROM room_memberships m WHERE m.event_pk = e.id)))
             ORDER BY e.stream_ordering LIMIT ?",
        ))
        .bind(after.max(0))
        .bind(upto.unwrap_or(i64::MAX))
        .bind(server.as_str().as_bytes())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    pub async fn events_for_push(
        &self,
        since: i64,
        upto: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        if limit < 0 {
            return Err(Error::Refused("negative push query limit".into()));
        }
        let rows = sqlx::query_as::<_, EventRow>(event_query(
            "WHERE e.stream_ordering > ? AND e.stream_ordering <= ?
             AND NOT e.rejected AND NOT e.soft_failed AND (NOT e.outlier OR e.event_type = _binary'm.room.member')
             ORDER BY e.stream_ordering LIMIT ?"
        ))
        .bind(since).bind(upto).bind(limit).fetch_all(&self.pool).await?;
        decoded(rows)
    }
}
