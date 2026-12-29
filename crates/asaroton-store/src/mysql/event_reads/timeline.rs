use std::collections::{BTreeSet, HashMap};

use ruma::{OwnedEventId, OwnedRoomId, RoomId};
use sqlx::{AssertSqlSafe, types::Json};

use super::{EVENT_COLUMNS, EVENTS, MySqlStore, ROOM, VISIBLE, decoded, event_query, room_id};
use crate::{
    Direction, Result, StoredEvent, StreamOrdering, history, parse_ids, postgres::EventRow,
};

const REQUESTED_ROOMS: &str =
    "FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
     JOIN rooms r ON r.room_hash = UNHEX(SHA2(CAST(ids.id AS BINARY),256)) AND r.room_id = CAST(ids.id AS BINARY)";

impl MySqlStore {
    pub async fn room_events_in_range(
        &self,
        room: &RoomId,
        from: i64,
        to: Option<i64>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let (range, upper_or_lower) = match direction {
            Direction::Forwards => (
                "e.stream_ordering > ? AND e.stream_ordering <= ? ORDER BY e.stream_ordering",
                to.unwrap_or(i64::MAX),
            ),
            Direction::Backwards => (
                "e.stream_ordering < ? AND e.stream_ordering >= ? ORDER BY e.stream_ordering DESC",
                to.unwrap_or(i64::MIN),
            ),
        };
        let room = room.as_str().as_bytes();
        let rows = sqlx::query_as::<_, EventRow>(event_query(&format!(
            "WHERE {ROOM} AND {VISIBLE} AND {range} LIMIT ?"
        )))
        .bind(room)
        .bind(room)
        .bind(from)
        .bind(upper_or_lower)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    pub async fn room_events_topological(
        &self,
        room: &RoomId,
        upto: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let room = room.as_str().as_bytes();
        let rows = sqlx::query_as::<_, EventRow>(event_query(&format!(
            "WHERE {ROOM} AND {VISIBLE} AND e.stream_ordering <= ?
             ORDER BY e.topo DESC, e.stream_ordering DESC LIMIT ?"
        )))
        .bind(room)
        .bind(room)
        .bind(upto)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    /// Both endpoints are included in this count.
    pub async fn room_event_count_in_range(
        &self,
        room: &RoomId,
        from: i64,
        to: i64,
    ) -> Result<i64> {
        let room = room.as_str().as_bytes();
        Ok(sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) {EVENTS} WHERE {ROOM} AND {VISIBLE} AND e.stream_ordering BETWEEN ? AND ?"
        ))).bind(room).bind(room).bind(from).bind(to).fetch_one(&self.pool).await?)
    }

    pub async fn events_by_time(
        &self,
        room: &RoomId,
        from: (i64, StreamOrdering),
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        // The time stands by itself too: that is where reading the index begins.
        let clause = match direction {
            Direction::Forwards => {
                "e.origin_server_ts >= ? AND (e.origin_server_ts > ? OR e.stream_ordering >= ?)
                ORDER BY e.origin_server_ts, e.stream_ordering"
            }
            Direction::Backwards => {
                "e.origin_server_ts <= ? AND (e.origin_server_ts < ? OR e.stream_ordering <= ?)
                ORDER BY e.origin_server_ts DESC, e.stream_ordering DESC"
            }
        };
        let room = room.as_str().as_bytes();
        let rows = sqlx::query_as::<_, EventRow>(AssertSqlSafe(format!(
            "SELECT STRAIGHT_JOIN {EVENT_COLUMNS}
             FROM rooms r JOIN events e FORCE INDEX (room_time) ON e.room_pk = r.id
             WHERE {ROOM} AND {VISIBLE} AND {clause} LIMIT ?"
        )))
        .bind(room)
        .bind(room)
        .bind(from.0)
        .bind(from.0)
        .bind(from.1)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        decoded(rows)
    }

    pub async fn rooms_once_closed(&self, rooms: &[OwnedRoomId]) -> Result<Vec<OwnedRoomId>> {
        let settings = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT CONVERT(room_id USING utf8mb4), json FROM (
                 SELECT r.room_id, e.json, ROW_NUMBER() OVER (PARTITION BY r.id) AS n
                 {REQUESTED_ROOMS} JOIN events e ON e.room_pk = r.id
                 WHERE e.event_type = 'm.room.history_visibility' AND e.state_key IS NOT NULL
             ) settings WHERE n <= ?"
        )))
        .bind(Json(rooms))
        .bind(history::MOST_SETTINGS + 1)
        .fetch_all(&self.pool)
        .await?;
        history::once_closed(settings)
    }

    pub async fn rejected_timeline_ids(
        &self,
        room: &RoomId,
        received_since: i64,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<OwnedEventId>> {
        let room = room.as_str().as_bytes();
        let ids = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT CONVERT(e.event_id USING utf8mb4) {EVENTS}
             WHERE {ROOM} AND e.rejected AND NOT e.outlier AND e.received_ts >= ?
               AND e.stream_ordering > ?
             ORDER BY e.stream_ordering LIMIT ?"
        )))
        .bind(room)
        .bind(room)
        .bind(received_since)
        .bind(after)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn newest_gap(
        &self,
        room: &RoomId,
        after: i64,
        upto: i64,
    ) -> Result<Option<StreamOrdering>> {
        let room = room.as_str().as_bytes();
        Ok(sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT MAX(e.stream_ordering) {EVENTS} JOIN event_edges g ON g.event_pk = e.id
             LEFT JOIN events p ON p.event_hash = g.prev_hash AND p.event_id = g.prev_event_id
             WHERE {ROOM} AND e.stream_ordering > ? AND e.stream_ordering <= ?
               AND NOT e.rejected AND NOT e.outlier
               -- A redaction may be held back because its target lies in the gap.
               AND (NOT e.soft_failed OR EXISTS (SELECT 1 FROM waiting_redactions w WHERE w.event_pk = e.id))
               AND (p.id IS NULL OR (p.room_pk = e.room_pk AND p.outlier))"
        )))
        .bind(room)
        .bind(room)
        .bind(after)
        .bind(upto)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn rooms_with_events_in_range(
        &self,
        rooms: &[OwnedRoomId],
        from: i64,
        to: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        // This is a room-change index. Any stored event can make a room a candidate;
        // the subsequent timeline query applies visibility.
        sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4) {REQUESTED_ROOMS}
             WHERE EXISTS (SELECT 1 FROM events e WHERE e.room_pk = r.id
               AND e.stream_ordering > ? AND e.stream_ordering <= ?)"
        )))
        .bind(Json(rooms.iter().collect::<BTreeSet<_>>()))
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(room_id)
        .collect()
    }

    pub async fn latest_stream_orderings(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        let rooms = rooms.iter().map(|room| (&**room, i64::MIN)).collect();
        // The type is read although any will do: without a long column in the question InnoDB
        // reads many rows ahead, a millisecond for each room.
        self.newest_events(rooms, "e.event_type >= ''", &[]).await
    }

    pub async fn newest_of_types(
        &self,
        rooms: &[(OwnedRoomId, StreamOrdering)],
        types: &[&str],
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        if types.is_empty() {
            return Ok(HashMap::new());
        }
        let wanted = format!("e.event_type IN ({})", vec!["?"; types.len()].join(","));
        let rooms = rooms.iter().map(|(room, after)| (&**room, *after));
        self.newest_events(rooms.collect(), &wanted, types).await
    }

    /// From the newest event of each known room back to the first that is `wanted`, and no
    /// further than the position that goes with the room.
    async fn newest_events(
        &self,
        rooms: Vec<(&RoomId, StreamOrdering)>,
        wanted: &str,
        types: &[&str],
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        // With another index, or without the room in the order, MySQL reads and sorts all events
        // of the room. The first event that is too old is taken as well, to stop there.
        let mut query = sqlx::query_as::<_, (String, i64)>(AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4), newest.stream_ordering
             FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                                                after BIGINT PATH '$[1]')) ids
             JOIN rooms r ON r.room_hash = UNHEX(SHA2(CAST(ids.id AS BINARY),256)) AND r.room_id = CAST(ids.id AS BINARY)
             JOIN LATERAL (SELECT e.stream_ordering FROM events e FORCE INDEX (timeline)
                  WHERE e.room_pk = r.id
                    AND (e.stream_ordering <= ids.after OR ({VISIBLE} AND {wanted}))
                  ORDER BY e.room_pk DESC, e.stream_ordering DESC LIMIT 1) newest
               ON newest.stream_ordering > ids.after"
        )))
        .bind(Json(rooms));
        for ty in types {
            query = query.bind(ty.as_bytes());
        }
        (query.fetch_all(&self.pool).await?.into_iter())
            .map(|(room, at)| Ok((room_id(room)?, at)))
            .collect()
    }
}
