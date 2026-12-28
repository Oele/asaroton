//! Room-scoped relations, aggregation rows and thread-root pagination.

use ruma::{EventId, OwnedEventId, OwnedUserId, RoomId, UserId};
use sqlx::{FromRow, Row, types::Json};
use std::collections::{BTreeSet, HashMap};

use super::{MySqlStore, events::EVENT_COLUMNS};
use crate::{
    Direction, Error, RelationRow, Result, StoredEvent, StreamOrdering, ThreadSummary,
    postgres::{ANNOTATIONS_READ, EventRow, annotation_keys_in},
};

mod index;
pub(crate) use index::relation_of_json;
pub(super) use index::{backfill, index_event};
#[cfg(test)]
mod tests;

impl MySqlStore {
    /// Return direct relations or descendants within three hops. Page bounds and
    /// optional filters select results, without cutting off traversal to descendants.
    #[allow(clippy::too_many_arguments)]
    pub async fn relations(
        &self,
        room: &RoomId,
        target: &EventId,
        rel_type: Option<&str>,
        event_type: Option<&str>,
        recurse: bool,
        from: Option<StreamOrdering>,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let (from_op, to_op, order) = match direction {
            Direction::Forwards => (">", "<=", "ASC"),
            Direction::Backwards => ("<", ">=", "DESC"),
        };
        let room = room.as_str().as_bytes();
        let target = target.as_str().as_bytes();
        let sql = format!("WITH RECURSIVE walk(event_pk,level) AS (
            SELECT rel.event_pk,1 FROM event_relations rel JOIN events child ON child.id=rel.event_pk
            JOIN rooms scope ON scope.id=child.room_pk
            WHERE rel.target_hash=UNHEX(SHA2(?,256)) AND rel.target_id=?
              AND scope.room_hash=UNHEX(SHA2(?,256)) AND scope.room_id=?
              AND child.original_json IS NULL AND NOT child.rejected AND NOT child.soft_failed
              AND NOT EXISTS (SELECT 1 FROM events root WHERE root.event_hash=rel.target_hash
                              AND root.event_id=rel.target_id AND root.room_pk<>child.room_pk)
            UNION ALL
            SELECT next.event_pk, walk.level+1 FROM walk
            JOIN events parent ON parent.id=walk.event_pk
            JOIN event_relations next ON next.target_hash=parent.event_hash AND next.target_id=parent.event_id
            JOIN events child ON child.id=next.event_pk AND child.room_pk=parent.room_pk
            WHERE walk.level<? AND child.original_json IS NULL AND NOT child.rejected AND NOT child.soft_failed
         ) SELECT {EVENT_COLUMNS} FROM (SELECT DISTINCT event_pk FROM walk) matched
           JOIN events e ON e.id=matched.event_pk JOIN rooms r ON r.id=e.room_pk
           JOIN event_relations rel ON rel.event_pk=e.id
           WHERE (? IS NULL OR rel.relation_type=?) AND (? IS NULL OR e.event_type=?)
             AND (? IS NULL OR e.stream_ordering {from_op} ?) AND (? IS NULL OR e.stream_ordering {to_op} ?)
           ORDER BY e.stream_ordering {order} LIMIT ?");
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(target)
            .bind(target)
            .bind(room)
            .bind(room)
            .bind(if recurse { 3 } else { 1 })
            .bind(rel_type.map(str::as_bytes))
            .bind(rel_type.map(str::as_bytes))
            .bind(event_type.map(str::as_bytes))
            .bind(event_type.map(str::as_bytes))
            .bind(from)
            .bind(from)
            .bind(to)
            .bind(to)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    pub async fn relation_summary(&self, event: &EventId) -> Result<Vec<RelationRow>> {
        Ok(self
            .relation_summaries(&[event.to_owned()])
            .await?
            .remove(event)
            .unwrap_or_default())
    }

    pub async fn relation_summaries(
        &self,
        events: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, Vec<RelationRow>>> {
        let mut out: HashMap<OwnedEventId, Vec<RelationRow>> = HashMap::new();
        if events.is_empty() {
            return Ok(out);
        }
        let targets: BTreeSet<_> = events.iter().collect();
        let rows = sqlx::query(
            "SELECT w.target,CONVERT(e.event_id USING utf8mb4) AS event_id,
                    CONVERT(rel.relation_type USING utf8mb4) AS rel_type,CONVERT(e.event_type USING utf8mb4) AS event_type,
                    CONVERT(e.sender USING utf8mb4) AS sender,e.origin_server_ts,e.stream_ordering,e.state_group,e.depth
             FROM JSON_TABLE(?, '$[*]' COLUMNS(target LONGTEXT CHARACTER SET utf8mb4 PATH '$')) w
             JOIN event_relations rel ON rel.target_hash=UNHEX(SHA2(CAST(w.target AS BINARY),256))
                                      AND rel.target_id=CAST(w.target AS BINARY)
             JOIN events e ON e.id=rel.event_pk
             LEFT JOIN events root ON root.event_hash=rel.target_hash AND root.event_id=rel.target_id
             WHERE (root.id IS NULL OR root.room_pk=e.room_pk)
               AND e.original_json IS NULL AND NOT e.rejected AND NOT e.soft_failed
             ORDER BY e.stream_ordering",
        )
        .bind(Json(&targets))
        .fetch_all(&self.pool)
        .await?;
        let bad_id = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
        for row in rows {
            let target =
                OwnedEventId::try_from(row.try_get::<String, _>("target")?).map_err(bad_id)?;
            out.entry(target).or_default().push(RelationRow {
                event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?)
                    .map_err(bad_id)?,
                sender: OwnedUserId::try_from(row.try_get::<String, _>("sender")?)
                    .map_err(bad_id)?,
                event_type: row.try_get("event_type")?,
                rel_type: row.try_get("rel_type")?,
                origin_server_ts: row.try_get("origin_server_ts")?,
                stream_ordering: row.try_get("stream_ordering")?,
                state_group: row.try_get("state_group")?,
                depth: row.try_get("depth")?,
            });
        }
        Ok(out)
    }

    pub async fn annotation_keys(
        &self,
        room: &RoomId,
        target: &EventId,
        event_type: &str,
        sender: &UserId,
    ) -> Result<Vec<String>> {
        let room = room.as_str().as_bytes();
        let target = target.as_str().as_bytes();
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT e.json FROM event_relations rel JOIN events e ON e.id=rel.event_pk
             JOIN rooms r ON r.id=e.room_pk
             WHERE rel.target_hash=UNHEX(SHA2(?,256)) AND rel.target_id=? AND rel.relation_type='m.annotation'
               AND r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND e.event_type=? AND e.sender=?
               AND e.original_json IS NULL AND NOT e.rejected AND NOT e.soft_failed
             ORDER BY rel.event_pk DESC LIMIT ?",
        )
        .bind(target)
        .bind(target)
        .bind(room)
        .bind(room)
        .bind(event_type.as_bytes())
        .bind(sender.as_str().as_bytes())
        .bind(ANNOTATIONS_READ)
        .fetch_all(&self.pool)
        .await?;
        Ok(annotation_keys_in(&events))
    }

    pub async fn threads(
        &self,
        room: &RoomId,
        participant: Option<&UserId>,
        before: Option<StreamOrdering>,
        limit: usize,
    ) -> Result<Vec<ThreadSummary>> {
        let name = room.as_str().as_bytes();
        let user = participant.map(|id| id.as_str().as_bytes());
        let sql = format!("WITH matched AS (
            SELECT root.id, MAX(reply.stream_ordering) AS latest FROM rooms scope
            JOIN events reply ON reply.room_pk=scope.id JOIN event_relations rel ON rel.event_pk=reply.id
            JOIN events root ON root.event_hash=rel.target_hash AND root.event_id=rel.target_id AND root.room_pk=scope.id
            WHERE scope.room_hash=UNHEX(SHA2(?,256)) AND scope.room_id=? AND rel.relation_type='m.thread'
              AND reply.original_json IS NULL AND NOT reply.rejected AND NOT reply.soft_failed
              AND NOT root.rejected AND NOT root.soft_failed
            GROUP BY root.id HAVING (? IS NULL OR MAX(reply.stream_ordering)<?)
               AND (? IS NULL OR MAX(root.sender=?) OR MAX(reply.sender=?))
            ORDER BY latest DESC LIMIT ?
         ) SELECT {EVENT_COLUMNS},matched.latest FROM matched JOIN events e ON e.id=matched.id
           JOIN rooms r ON r.id=e.room_pk ORDER BY matched.latest DESC");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(name)
            .bind(name)
            .bind(before)
            .bind(before)
            .bind(user)
            .bind(user)
            .bind(user)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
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
}
