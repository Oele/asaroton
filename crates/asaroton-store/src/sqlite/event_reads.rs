//! Timeline and federation graph reads. Batch ID lists are a single JSON
//! parameter, so a large room state does not consume one bind slot per event.

use std::collections::HashMap;

use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, ServerName};
use sqlx::{AssertSqlSafe, types::Json};

use super::SqliteStore;
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::{
    AuthCiter, Direction, Error, Result, StoredEvent, StreamOrdering, Ts, history, parse_ids, sized,
};

fn event_select(clause: &'static str) -> AssertSqlSafe<String> {
    AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r USING (room_id) {clause}"
    ))
}

/// The events of room `?1` from `?2` on, up to and with `?3`. Both ends are plain bounds: with
/// `?3 IS NULL OR …` SQLite reads the index on to where the room ends.
pub(super) fn range_query(direction: Direction) -> String {
    let clause = match direction {
        Direction::Forwards => {
            "WHERE e.room_id = ?1 AND e.stream_ordering > ?2 AND e.stream_ordering <= ?3
                AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
              ORDER BY e.stream_ordering ASC LIMIT ?4"
        }
        Direction::Backwards => {
            "WHERE e.room_id = ?1 AND e.stream_ordering < ?2 AND e.stream_ordering >= ?3
                AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
              ORDER BY e.stream_ordering DESC LIMIT ?4"
        }
    };
    format!("SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r USING (room_id) {clause}")
}

fn decoded(rows: Vec<EventRow>) -> Result<Vec<StoredEvent>> {
    rows.into_iter().map(StoredEvent::try_from).collect()
}

fn by_room(rows: Vec<(String, Option<i64>)>) -> Result<HashMap<OwnedRoomId, i64>> {
    rows.into_iter()
        .filter_map(|(room, at)| Some((room, at?)))
        .map(|(room, at)| {
            let room = OwnedRoomId::try_from(room).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((room, at))
        })
        .collect()
}

fn event_id(raw: String) -> Result<OwnedEventId> {
    OwnedEventId::try_from(raw).map_err(|e| Error::Corrupt(e.to_string()))
}

// An unknown referenced ID remains a leaf, so federation can request it.
// Once it has a known room it may only be reached from that room. Keep this
// view inline so both traversal directions can use the appropriate link index.
// CROSS JOIN has SQLite begin at the links. By the statistics of a table where a few events are
// cited by all others it would go through every event of the room for each link.
const AUTH_LINKS: &str = "links AS NOT MATERIALIZED (
    SELECT a.event_id, a.auth_event_id, s.room_id
    FROM event_auth a CROSS JOIN events s ON s.event_id = a.event_id
    LEFT JOIN events t ON t.event_id = a.auth_event_id
    WHERE t.event_id IS NULL OR t.room_id = s.room_id
)";
const REACHABLE_AUTH: &str = "below(room_id, event_id, auth_event_id) AS (
    SELECT room_id, event_id, auth_event_id FROM links
    WHERE event_id IN (SELECT value FROM json_each(?1))
    UNION
    SELECT l.room_id, l.event_id, l.auth_event_id FROM below b JOIN links l
      ON l.event_id = b.auth_event_id AND l.room_id = b.room_id
)";

/// The events that cite `?1`, at most `?2`, and whether they are cited themselves.
fn auth_citers_query() -> String {
    format!(
        "WITH {AUTH_LINKS} SELECT l.event_id, l.auth_event_id,
            EXISTS (SELECT 1 FROM links c WHERE c.auth_event_id = l.event_id AND c.room_id = l.room_id)
         FROM links l WHERE l.auth_event_id IN (SELECT value FROM json_each(?1)) LIMIT ?2"
    )
}

// Only visit predecessors in the requested room. Events can arrive out of order,
// so the room of a previously unknown predecessor is checked at read time too.
fn history_query(seed: &'static str) -> AssertSqlSafe<String> {
    AssertSqlSafe(format!(
        "WITH RECURSIVE requested(id) AS (SELECT value FROM json_each(?2)),
           boundary(id) AS (SELECT value FROM json_each(?3)),
           links(child, parent) AS NOT MATERIALIZED (
               SELECT graph.event_id, graph.prev_event_id
                 FROM event_edges graph
                 JOIN events child ON child.event_id = graph.event_id AND child.room_id = ?1
                 JOIN events parent ON parent.event_id = graph.prev_event_id AND parent.room_id = ?1
           ), walk(id, dist) AS (
               {seed}
               UNION
               SELECT links.parent, walk.dist + 1 FROM walk
                 JOIN links ON links.child = walk.id
                WHERE walk.dist < ?4 AND walk.id NOT IN boundary
           ), nearest(id, dist) AS (SELECT id, MIN(dist) FROM walk GROUP BY id)
           SELECT {EVENT_COLUMNS} FROM nearest
             JOIN events e ON e.event_id = nearest.id JOIN rooms r USING (room_id)
            WHERE NOT e.outlier AND nearest.id NOT IN boundary AND e.depth >= ?5
            ORDER BY nearest.dist, COALESCE(e.topo, e.depth) DESC, e.stream_ordering DESC LIMIT ?4"
    ))
}

impl SqliteStore {
    pub async fn get_events(&self, ids: &[OwnedEventId]) -> Result<Vec<StoredEvent>> {
        decoded(
            sqlx::query_as::<_, EventRow>(event_select(
                "WHERE e.event_id IN (SELECT value FROM json_each(?))",
            ))
            .bind(Json(ids))
            .fetch_all(&self.readers)
            .await?,
        )
    }

    pub async fn event_sizes(&self, ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, i64)>> {
        let rows = sqlx::query_as(
            "SELECT event_id, octet_length(json) + COALESCE(octet_length(original_json), 0)
             FROM events WHERE event_id IN (SELECT value FROM json_each(?))",
        )
        .bind(Json(ids))
        .fetch_all(&self.readers)
        .await?;
        sized(rows)
    }

    pub async fn have_events(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        Ok(parse_ids(
            sqlx::query_scalar(
                "SELECT event_id FROM events WHERE event_id IN (SELECT value FROM json_each(?))",
            )
            .bind(Json(ids))
            .fetch_all(&self.readers)
            .await?,
        ))
    }

    pub async fn rejected_outliers(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let found = sqlx::query_scalar(
            "SELECT event_id FROM events WHERE event_id IN (SELECT value FROM json_each(?))
                AND rejected AND outlier",
        );
        Ok(parse_ids(
            found.bind(Json(ids)).fetch_all(&self.readers).await?,
        ))
    }

    pub async fn rooms_once_closed(&self, rooms: &[OwnedRoomId]) -> Result<Vec<OwnedRoomId>> {
        let settings = sqlx::query_as(
            "SELECT room_id, json FROM (
                 SELECT e.room_id, e.json, ROW_NUMBER() OVER (PARTITION BY e.room_id) AS n
                 FROM json_each(?) asked JOIN events e ON e.room_id = asked.value
                 WHERE e.state_key IS NOT NULL AND e.event_type = 'm.room.history_visibility')
             WHERE n <= ?",
        )
        .bind(Json(rooms))
        .bind(history::MOST_SETTINGS + 1)
        .fetch_all(&self.readers)
        .await?;
        history::once_closed(settings)
    }

    pub async fn rooms_of_events(
        &self,
        ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedRoomId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT event_id, room_id FROM events WHERE event_id IN (SELECT value FROM json_each(?))",
        )
            .bind(Json(ids))
            .fetch_all(&self.readers)
            .await?;
        rows.into_iter()
            .map(|(id, room)| {
                Ok((
                    event_id(id)?,
                    OwnedRoomId::try_from(room).map_err(|e| Error::Corrupt(e.to_string()))?,
                ))
            })
            .collect()
    }

    pub async fn event_at_stream_ordering(&self, at: i64) -> Result<Option<StoredEvent>> {
        sqlx::query_as::<_, EventRow>(event_select("WHERE e.stream_ordering = ?"))
            .bind(at)
            .fetch_optional(&self.readers)
            .await?
            .map(StoredEvent::try_from)
            .transpose()
    }

    pub async fn max_stream_ordering(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_ordering), 0) FROM events")
                .fetch_one(&self.readers)
                .await?,
        )
    }

    pub async fn stream_to_topological(
        &self,
        id: &EventId,
    ) -> Result<Option<(i64, StreamOrdering)>> {
        // Pagination tokens contain wire depth. Initial timelines use local topology below.
        Ok(
            sqlx::query_as("SELECT depth, stream_ordering FROM events WHERE event_id = ?")
                .bind(id.as_str())
                .fetch_optional(&self.readers)
                .await?,
        )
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
                "e.origin_server_ts >= ?2 AND (e.origin_server_ts > ?2 OR e.stream_ordering >= ?3)
                ORDER BY e.origin_server_ts, e.stream_ordering"
            }
            Direction::Backwards => {
                "e.origin_server_ts <= ?2 AND (e.origin_server_ts < ?2 OR e.stream_ordering <= ?3)
                ORDER BY e.origin_server_ts DESC, e.stream_ordering DESC"
            }
        };
        let rows = sqlx::query_as::<_, EventRow>(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e INDEXED BY events_room_time_idx
             JOIN rooms r USING (room_id)
             WHERE e.room_id = ?1 AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
             AND {clause} LIMIT ?4"
        )))
        .bind(room.as_str())
        .bind(from.0)
        .bind(from.1)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
        .await?;
        decoded(rows)
    }

    pub async fn rejected_timeline_ids(
        &self,
        room: &RoomId,
        received_since: i64,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<OwnedEventId>> {
        let ids = sqlx::query_scalar(
            "SELECT event_id FROM events
             WHERE room_id = ? AND rejected AND NOT outlier AND received_ts >= ?
               AND stream_ordering > ?
             ORDER BY stream_ordering LIMIT ?",
        )
        .bind(room.as_str())
        .bind(received_since)
        .bind(after)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn events_after(
        &self,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        // One SELECT sees only committed rows. The event and position are
        // assigned within the same exclusive writer transaction.
        decoded(
            sqlx::query_as::<_, EventRow>(event_select(
                "WHERE e.stream_ordering > ?
                AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                ORDER BY e.stream_ordering LIMIT ?",
            ))
            .bind(after.max(0))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?,
        )
    }

    pub async fn events_of_server(
        &self,
        server: &ServerName,
        after: StreamOrdering,
        received_by: Ts,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let mut rows = sqlx::query_as::<_, EventRow>(event_select(
            "WHERE e.stream_ordering > ? AND e.received_ts <= ?
                AND substr(e.sender, instr(e.sender, ':') + 1) = ?
                AND NOT e.outlier AND NOT e.rejected
                ORDER BY e.stream_ordering DESC LIMIT ?",
        ))
        .bind(after.max(0))
        .bind(received_by)
        .bind(server.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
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
        decoded(
            sqlx::query_as::<_, EventRow>(event_select(
                "WHERE e.stream_ordering > ? AND e.stream_ordering <= ?
                AND NOT e.rejected AND NOT e.soft_failed
                AND (NOT e.outlier OR (e.event_type = 'm.room.member'
                    AND substr(e.state_key, instr(e.state_key, ':') + 1) = ?
                    AND e.event_id = (SELECT m.event_id FROM room_memberships AS m
                                       WHERE m.room_id = e.room_id AND m.user_id = e.state_key)))
                ORDER BY e.stream_ordering LIMIT ?",
            ))
            .bind(after.max(0))
            .bind(upto.unwrap_or(i64::MAX))
            .bind(server.as_str())
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?,
        )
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
        let rows = sqlx::query_as::<_, EventRow>(event_select("WHERE e.stream_ordering > ? AND e.stream_ordering <= ?
            AND NOT e.rejected AND NOT e.soft_failed AND (NOT e.outlier OR e.event_type = 'm.room.member')
            ORDER BY e.stream_ordering LIMIT ?"))
            .bind(since)
            .bind(upto)
            .bind(limit)
            .fetch_all(&self.readers)
            .await?;
        decoded(rows)
    }

    pub async fn room_events_in_range(
        &self,
        room: &RoomId,
        from: i64,
        to: Option<i64>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let last = match direction {
            Direction::Forwards => i64::MAX,
            Direction::Backwards => i64::MIN,
        };
        decoded(
            sqlx::query_as::<_, EventRow>(AssertSqlSafe(range_query(direction)))
                .bind(room.as_str())
                .bind(from)
                .bind(to.unwrap_or(last))
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.readers)
                .await?,
        )
    }

    pub async fn room_events_topological(
        &self,
        room: &RoomId,
        upto: i64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        decoded(
            sqlx::query_as::<_, EventRow>(event_select(
                "WHERE e.room_id = ? AND e.stream_ordering <= ?
            AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
            ORDER BY COALESCE(e.topo, e.depth) DESC, e.stream_ordering DESC LIMIT ?",
            ))
            .bind(room.as_str())
            .bind(upto)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?,
        )
    }

    pub async fn room_event_count_in_range(
        &self,
        room: &RoomId,
        from: i64,
        to: i64,
    ) -> Result<i64> {
        let result = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE room_id = ?
            AND stream_ordering BETWEEN ? AND ? AND NOT rejected AND NOT outlier AND NOT soft_failed")
            .bind(room.as_str())
            .bind(from)
            .bind(to)
            .fetch_one(&self.readers)
            .await?;
        Ok(result)
    }

    pub async fn rooms_with_events_in_range(
        &self,
        rooms: &[OwnedRoomId],
        from: i64,
        to: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query_scalar("SELECT DISTINCT room_id FROM events
            WHERE room_id IN (SELECT value FROM json_each(?)) AND stream_ordering > ? AND stream_ordering <= ?")
            .bind(Json(rooms))
            .bind(from)
            .bind(to)
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rows))
    }

    pub async fn latest_stream_orderings(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<HashMap<OwnedRoomId, i64>> {
        // One indexed descending scan per room. Filtering after aggregating
        // the entire events table makes this sync lookup expensive in large rooms.
        let rows = sqlx::query_as(
            "SELECT room.value, (SELECT stream_ordering FROM events e WHERE e.room_id = room.value
                AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                ORDER BY e.stream_ordering DESC LIMIT 1)
             FROM json_each(?) room",
        )
        .bind(Json(rooms))
        .fetch_all(&self.readers)
        .await?;
        by_room(rows)
    }

    pub async fn newest_of_types(
        &self,
        rooms: &[(OwnedRoomId, i64)],
        types: &[&str],
    ) -> Result<HashMap<OwnedRoomId, i64>> {
        let rows = sqlx::query_as(
            "SELECT room.value->>0, (SELECT stream_ordering FROM events e
                WHERE e.room_id = room.value->>0 AND e.stream_ordering > room.value->>1
                  AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                  AND e.event_type IN (SELECT value FROM json_each(?2))
                ORDER BY e.stream_ordering DESC LIMIT 1)
             FROM json_each(?1) room",
        )
        .bind(Json(rooms))
        .bind(Json(types))
        .fetch_all(&self.readers)
        .await?;
        by_room(rows)
    }

    pub async fn forward_extremities(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query_scalar(
            "SELECT f.event_id FROM forward_extremities f LEFT JOIN events e ON e.event_id = f.event_id
             WHERE f.room_id = ? AND (e.room_id = f.room_id OR e.event_id IS NULL)",
        )
            .bind(room.as_str())
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rows))
    }

    pub async fn has_accepted_child(&self, id: &EventId) -> Result<bool> {
        let result = sqlx::query_scalar("SELECT EXISTS (
            SELECT 1 FROM event_edges g JOIN events c ON c.event_id = g.event_id
            LEFT JOIN events p ON p.event_id = g.prev_event_id WHERE g.prev_event_id = ?
              AND (p.event_id IS NULL OR c.room_id = p.room_id) AND NOT c.rejected AND NOT c.outlier)")
            .bind(id.as_str())
            .fetch_one(&self.readers)
            .await?;
        Ok(result)
    }

    pub async fn missing_prev_events(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query_scalar(
            "SELECT DISTINCT m.event_id FROM missing_events m LEFT JOIN events e ON e.event_id = m.event_id
             WHERE m.room_id = ? AND e.event_id IS NULL",
        )
            .bind(room.as_str())
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rows))
    }

    pub async fn backward_extremities(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        Ok(parse_ids(
            sqlx::query_scalar(
                "SELECT DISTINCT m.referenced_by FROM missing_events m
             JOIN events e ON e.event_id = m.referenced_by AND e.room_id = m.room_id
             LEFT JOIN events p ON p.event_id = m.event_id
             WHERE m.room_id = ? AND NOT e.outlier AND p.event_id IS NULL",
            )
            .bind(room.as_str())
            .fetch_all(&self.readers)
            .await?,
        ))
    }

    pub async fn newest_gap(&self, room: &RoomId, after: i64, upto: i64) -> Result<Option<i64>> {
        let result = sqlx::query_scalar("SELECT MAX(e.stream_ordering) FROM events e
            JOIN event_edges g ON g.event_id = e.event_id LEFT JOIN events p ON p.event_id = g.prev_event_id
            WHERE e.room_id = ? AND e.stream_ordering > ? AND e.stream_ordering <= ? AND NOT e.rejected AND NOT e.outlier
              -- A redaction may be held back because its target lies in the gap.
              AND (NOT e.soft_failed OR EXISTS (SELECT 1 FROM waiting_redactions w WHERE w.event_id = e.event_id))
              AND (p.event_id IS NULL OR (p.room_id = e.room_id AND p.outlier))")
            .bind(room.as_str())
            .bind(after)
            .bind(upto)
            .fetch_one(&self.readers)
            .await?;
        Ok(result)
    }

    pub async fn backfill_points(&self, room: &RoomId, limit: usize) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query_scalar(
            "SELECT event_id FROM (
                SELECT m.event_id, e.stream_ordering FROM missing_events m
                JOIN events e ON e.event_id = m.referenced_by AND e.room_id = m.room_id
                LEFT JOIN events p ON p.event_id = m.event_id
                WHERE m.room_id = ?1 AND (NOT e.outlier OR e.state_key IS NULL) AND p.event_id IS NULL
                UNION ALL
                SELECT p.event_id, e.stream_ordering FROM events p
                JOIN event_edges g ON g.prev_event_id = p.event_id
                JOIN events e ON e.event_id = g.event_id AND e.room_id = p.room_id
                WHERE p.room_id = ?1 AND p.state_key IS NOT NULL AND p.outlier
                  AND (NOT e.outlier OR e.state_key IS NULL)
            ) GROUP BY event_id ORDER BY MIN(stream_ordering), event_id LIMIT ?2",
        )
            .bind(room.as_str())
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rows))
    }

    pub async fn backfill_from(
        &self,
        room: &RoomId,
        latest: &[OwnedEventId],
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let sql = history_query(
            "SELECT event_id, 0 FROM events WHERE room_id = ?1 AND event_id IN requested",
        );
        let rows = sqlx::query_as::<_, EventRow>(sql)
            .bind(room.as_str())
            .bind(Json(latest))
            .bind(Json(&[] as &[OwnedEventId]))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind(i64::MIN)
            .fetch_all(&self.readers)
            .await?;
        decoded(rows)
    }

    pub async fn missing_events_between(
        &self,
        room: &RoomId,
        earliest: &[OwnedEventId],
        latest: &[OwnedEventId],
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>> {
        let sql = history_query("SELECT parent, 1 FROM links WHERE child IN requested");
        let rows = sqlx::query_as::<_, EventRow>(sql)
            .bind(room.as_str())
            .bind(Json(latest))
            .bind(Json(earliest))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind(min_depth)
            .fetch_all(&self.readers)
            .await?;
        decoded(rows)
    }

    pub async fn auth_events_of(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query_scalar(AssertSqlSafe(format!(
            "WITH {AUTH_LINKS} SELECT DISTINCT auth_event_id FROM links WHERE event_id IN (SELECT value FROM json_each(?))"
        )))
            .bind(Json(ids))
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rows))
    }

    pub async fn auth_chain(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query_scalar(AssertSqlSafe(format!(
            "WITH RECURSIVE {AUTH_LINKS}, {REACHABLE_AUTH} SELECT DISTINCT auth_event_id FROM below"
        )))
        .bind(Json(ids))
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(rows))
    }

    pub async fn auth_subgraph(
        &self,
        ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedEventId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "WITH RECURSIVE {AUTH_LINKS}, {REACHABLE_AUTH} SELECT event_id, auth_event_id FROM below"
        )))
            .bind(Json(ids))
            .fetch_all(&self.readers)
            .await?;
        rows.into_iter()
            .map(|(s, t)| Ok((event_id(s)?, event_id(t)?)))
            .collect()
    }

    pub async fn auth_citers(&self, ids: &[OwnedEventId], limit: usize) -> Result<Vec<AuthCiter>> {
        let rows: Vec<(String, String, bool)> = sqlx::query_as(AssertSqlSafe(auth_citers_query()))
            .bind(Json(ids))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?;
        rows.into_iter()
            .map(|(s, t, cited)| {
                Ok(AuthCiter {
                    citer: event_id(s)?,
                    cited: event_id(t)?,
                    citer_is_cited: cited,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn who_cites_an_event_is_found_by_its_links_whatever_the_statistics_say() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("plan.sqlite").display());
        let store = SqliteStore::connect(&url).await?;
        let mut conn = store.writer.acquire().await?;
        // Those of a room of 130,000 members after ANALYZE.
        sqlx::raw_sql(
            "ANALYZE;
             DELETE FROM sqlite_stat1;
             INSERT INTO sqlite_stat1 (tbl, idx, stat) VALUES
                 ('event_auth', 'event_auth_auth_idx', '390024 78005'),
                 ('event_auth', 'event_auth', '390024 3 1'),
                 ('events', 'sqlite_autoindex_events_1', '130010 1'),
                 ('events', 'events_room_stream_idx', '130010 130010 1');
             ANALYZE sqlite_schema;",
        )
        .execute(&mut *conn)
        .await?;
        let explain = format!("EXPLAIN QUERY PLAN {}", auth_citers_query());
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(AssertSqlSafe(explain))
            .bind(Json(["$event"]))
            .bind(10)
            .fetch_all(&mut *conn)
            .await?;
        // Where the citers are looked up, and where theirs are.
        let of_citers: Vec<String> = (plan.into_iter().map(|(.., step)| step))
            .filter(|step| step.split(' ').nth(1) == Some("s"))
            .collect();
        assert_eq!(of_citers.len(), 2, "{of_citers:?}");
        assert!(
            of_citers.iter().all(|step| step.ends_with("(event_id=?)")),
            "{of_citers:?}"
        );
        Ok(())
    }
}
