//! Relation rows used to bundle edits, annotations and threads with their targets.

use std::collections::HashMap;

use ruma::{EventId, OwnedEventId, OwnedUserId, RoomId, UserId};
use sqlx::{AssertSqlSafe, FromRow, Row, types::Json};

use super::SqliteStore;
use crate::postgres::{ANNOTATIONS_READ, EVENT_COLUMNS, EventRow, annotation_keys_in};
use crate::{Direction, Error, RelationRow, Result, StoredEvent, StreamOrdering, ThreadSummary};

const VISIBLE_RELATION: &str = "e.relation_type IS NOT NULL AND e.original_json IS NULL AND NOT e.rejected AND NOT e.soft_failed";

/// The relations of `?2` from `?5` on, up to and with `?6`: both are always given, for SQLite takes
/// only a plain bound into the index.
pub(super) fn relations_query(recurse: bool, direction: Direction) -> String {
    let (cmp_from, cmp_to, order) = match direction {
        Direction::Forwards => (">", "<=", "ASC"),
        Direction::Backwards => ("<", ">=", "DESC"),
    };
    // Type filters and page bounds apply to results. A matching grandchild
    // can be reached through a different relation type or an earlier page.
    // Drive each hop from the matching IDs into the relation-target index.
    // SQLite preserves the order of the inputs to CROSS JOIN.
    let source = if recurse {
        format!(
            "(
            WITH RECURSIVE walk(id, depth) AS (
                VALUES (?2, 0)
                UNION ALL
                SELECT e.event_id, walk.depth + 1 FROM walk CROSS JOIN events e ON e.relation_target = walk.id
                WHERE walk.depth < 3 AND e.room_id = ?1 AND {VISIBLE_RELATION}
            ) SELECT DISTINCT id FROM walk WHERE depth > 0
            ) related CROSS JOIN events e ON e.event_id = related.id"
        )
    } else {
        "(SELECT * FROM events WHERE relation_target = ?2) e".to_owned()
    };
    format!(
        "SELECT {EVENT_COLUMNS} FROM {source} JOIN rooms r ON r.room_id = e.room_id
         WHERE e.room_id = ?1 AND {VISIBLE_RELATION}
           AND NOT EXISTS (SELECT 1 FROM events root WHERE root.event_id = ?2 AND root.room_id <> ?1)
           AND (?3 IS NULL OR e.relation_type = ?3) AND (?4 IS NULL OR e.event_type = ?4)
           AND e.stream_ordering {cmp_from} ?5
           AND e.stream_ordering {cmp_to} ?6
         ORDER BY e.stream_ordering {order} LIMIT ?7"
    )
}

impl SqliteStore {
    #[allow(clippy::too_many_arguments)]
    pub async fn relations(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        rel_type: Option<&str>,
        event_type: Option<&str>,
        recurse: bool,
        from: Option<StreamOrdering>,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let (first, last) = match direction {
            Direction::Forwards => (i64::MIN, i64::MAX),
            Direction::Backwards => (i64::MAX, i64::MIN),
        };
        let rows: Vec<EventRow> =
            sqlx::query_as(AssertSqlSafe(relations_query(recurse, direction)))
                .bind(room_id.as_str())
                .bind(event_id.as_str())
                .bind(rel_type)
                .bind(event_type)
                .bind(from.unwrap_or(first))
                .bind(to.unwrap_or(last))
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.readers)
                .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    pub async fn annotation_keys(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        event_type: &str,
        sender: &UserId,
    ) -> Result<Vec<String>> {
        // By itself SQLite would rather go through all events of the sender, for the order.
        let events: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT e.json FROM events e INDEXED BY event_relations_target_idx
             WHERE e.relation_target = ? AND e.room_id = ? AND e.event_type = ? AND e.sender = ?
               AND {VISIBLE_RELATION} AND e.relation_type = 'm.annotation'
             ORDER BY e.stream_ordering DESC LIMIT {ANNOTATIONS_READ}"
        )))
        .bind(event_id.as_str())
        .bind(room_id.as_str())
        .bind(event_type)
        .bind(sender.as_str())
        .fetch_all(&self.readers)
        .await?;
        Ok(annotation_keys_in(&events))
    }

    pub async fn threads(
        &self,
        room_id: &RoomId,
        participant: Option<&UserId>,
        before: Option<StreamOrdering>,
        limit: usize,
    ) -> Result<Vec<ThreadSummary>> {
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS}, MAX(reply.stream_ordering) AS latest
             FROM events reply JOIN events e ON e.event_id = reply.relation_target AND e.room_id = reply.room_id
             JOIN rooms r ON r.room_id = e.room_id
             WHERE reply.room_id = ?1 AND reply.relation_type = 'm.thread'
               AND reply.original_json IS NULL AND NOT reply.rejected AND NOT reply.soft_failed
               AND NOT e.rejected AND NOT e.soft_failed
             GROUP BY e.event_id
             HAVING (?2 IS NULL OR MAX(reply.stream_ordering) < ?2)
                AND (?3 IS NULL OR e.sender = ?3 OR MAX(reply.sender = ?3))
             ORDER BY latest DESC LIMIT ?4"
        )))
        .bind(room_id.as_str())
        .bind(before)
        .bind(participant.map(UserId::as_str))
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(ThreadSummary {
                    root: EventRow::from_row(row)?.try_into()?,
                    latest_stream_ordering: row.try_get("latest")?,
                })
            })
            .collect()
    }

    /// Relations pointing at one event, oldest stream position first.
    pub async fn relation_summary(&self, event_id: &EventId) -> Result<Vec<RelationRow>> {
        Ok(self
            .relation_summaries(&[event_id.to_owned()])
            .await?
            .remove(event_id)
            .unwrap_or_default())
    }

    /// Group each matching relation under its target, preserving stream order.
    pub async fn relation_summaries(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, Vec<RelationRow>>> {
        let mut summaries: HashMap<_, Vec<_>> = HashMap::new();
        if event_ids.is_empty() {
            return Ok(summaries);
        }
        let rows = sqlx::query(
            "SELECT relation_target, event_id, relation_type, event_type, sender, origin_server_ts, stream_ordering, state_group, depth
             FROM events e WHERE relation_target IN (SELECT value FROM json_each(?))
               AND NOT EXISTS (SELECT 1 FROM events root WHERE root.event_id = e.relation_target AND root.room_id <> e.room_id)
               AND relation_type IS NOT NULL AND original_json IS NULL AND NOT rejected AND NOT soft_failed
             ORDER BY stream_ordering",
        )
        .bind(Json(event_ids))
        .fetch_all(&self.readers)
        .await?;
        let bad_id = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
        for row in rows {
            let target = OwnedEventId::try_from(row.try_get::<String, _>("relation_target")?)
                .map_err(bad_id)?;
            summaries.entry(target).or_default().push(RelationRow {
                event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?)
                    .map_err(bad_id)?,
                rel_type: row.try_get("relation_type")?,
                event_type: row.try_get("event_type")?,
                sender: OwnedUserId::try_from(row.try_get::<String, _>("sender")?)
                    .map_err(bad_id)?,
                origin_server_ts: row.try_get("origin_server_ts")?,
                stream_ordering: row.try_get("stream_ordering")?,
                state_group: row.try_get("state_group")?,
                depth: row.try_get("depth")?,
            });
        }
        Ok(summaries)
    }
}
