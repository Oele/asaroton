//! Federation reads over the predecessor and authorization graphs.

use std::collections::BTreeSet;

use futures::TryStreamExt;
use ruma::{EventId, OwnedEventId, RoomId};
use sqlx::{AssertSqlSafe, MySqlConnection, SqlSafeStr, types::Json};

use super::MySqlStore;
use crate::{Error, Result};

mod auth;
mod history;
#[cfg(test)]
mod tests;

const BATCH: usize = 256;
const IDS: &str = "JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids";
const KEYS: &str = "JSON_TABLE(?, '$[*]' COLUMNS (pk BIGINT PATH '$')) keys_in";
const REQUESTED: &str =
    "e.event_hash=UNHEX(SHA2(CAST(ids.id AS BINARY),256)) AND e.event_id=CAST(ids.id AS BINARY)";
const ROOM: &str = "r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?";

fn event_id(raw: String) -> Result<OwnedEventId> {
    OwnedEventId::try_from(raw).map_err(|e| Error::Corrupt(e.to_string()))
}

async fn known_keys(
    conn: &mut MySqlConnection,
    ids: &[OwnedEventId],
    room: Option<&RoomId>,
) -> Result<Vec<i64>> {
    let scope = room.map_or(String::new(), |_| {
        format!("JOIN rooms r ON r.id=e.room_pk WHERE {ROOM}")
    });
    let sql = AssertSqlSafe(format!(
        "SELECT STRAIGHT_JOIN e.id FROM {IDS} JOIN events e FORCE INDEX (event_identity) ON {REQUESTED} {scope}"
    ))
    .into_sql_str();
    let mut keys = BTreeSet::new();
    for batch in ids.chunks(BATCH) {
        let mut query = sqlx::query_scalar::<_, i64>(sql.clone()).bind(Json(batch));
        if let Some(room) = room {
            let bytes = room.as_str().as_bytes();
            query = query.bind(bytes).bind(bytes);
        }
        keys.extend(query.fetch_all(&mut *conn).await?);
    }
    Ok(keys.into_iter().collect())
}

impl MySqlStore {
    pub async fn has_accepted_child(&self, id: &EventId) -> Result<bool> {
        let bytes = id.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM event_edges g JOIN events c ON c.id=g.event_pk
             LEFT JOIN events p ON p.event_hash=g.prev_hash AND p.event_id=g.prev_event_id
             WHERE g.prev_hash=UNHEX(SHA2(?,256)) AND g.prev_event_id=?
               AND (p.id IS NULL OR p.room_pk=c.room_pk) AND NOT c.rejected AND NOT c.outlier)",
        )
        .bind(bytes)
        .bind(bytes)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn backward_extremities(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let bytes = room.as_str().as_bytes();
        // DISTINCT on the small surrogate key, even for arbitrarily long event IDs.
        let rows = sqlx::query_scalar::<_, String>(AssertSqlSafe(format!(
            "SELECT CONVERT(c.event_id USING utf8mb4) FROM events c JOIN (
                SELECT DISTINCT m.referenced_by FROM missing_events m JOIN rooms r ON r.id=m.room_pk
                LEFT JOIN events p ON p.event_hash=m.event_hash AND p.event_id=m.event_id
                WHERE {ROOM} AND p.id IS NULL
             ) gaps ON gaps.referenced_by=c.id WHERE NOT c.outlier"
        )))
        .bind(bytes)
        .bind(bytes)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(event_id).collect()
    }

    pub async fn backfill_points(&self, room: &RoomId, limit: usize) -> Result<Vec<OwnedEventId>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let bytes = room.as_str().as_bytes();
        // Keep a gap's earliest reference and break ties on its complete event ID.
        // MySQL's BLOB sort compares only max_sort_length bytes on long inputs.
        let mut rows = sqlx::query_as::<_, (i64, String)>(AssertSqlSafe(format!(
            "SELECT c.stream_ordering AS position, CONVERT(m.event_id USING utf8mb4) AS gap
             FROM missing_events m JOIN rooms r ON r.id=m.room_pk
             JOIN events c ON c.id=m.referenced_by
             LEFT JOIN events p ON p.event_hash=m.event_hash AND p.event_id=m.event_id
             WHERE {ROOM} AND (NOT c.outlier OR c.state_key IS NULL) AND p.id IS NULL
             UNION ALL
             SELECT c.stream_ordering, CONVERT(p.event_id USING utf8mb4)
             FROM rooms r JOIN events p ON p.room_pk=r.id
             JOIN event_edges g ON g.prev_hash=p.event_hash AND g.prev_event_id=p.event_id
             JOIN events c ON c.id=g.event_pk AND c.room_pk=p.room_pk
             WHERE {ROOM} AND p.outlier AND p.state_key IS NOT NULL
               AND (NOT c.outlier OR c.state_key IS NULL)
             ORDER BY position"
        )))
        .bind(bytes)
        .bind(bytes)
        .bind(bytes)
        .bind(bytes)
        .fetch(&self.pool);
        let mut seen = BTreeSet::new();
        let mut points = Vec::new();
        let mut last_position = None;
        while let Some((position, id)) = rows.try_next().await? {
            if Some(position) != last_position && points.len() >= limit {
                break;
            }
            if seen.insert(id.clone()) {
                points.push((position, id));
            }
            last_position = Some(position);
        }
        points.sort_unstable();
        points
            .into_iter()
            .take(limit)
            .map(|(_, id)| event_id(id))
            .collect()
    }
}
