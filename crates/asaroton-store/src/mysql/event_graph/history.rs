use std::collections::HashSet;

use ruma::{OwnedEventId, RoomId};
use sqlx::{AssertSqlSafe, MySqlConnection, SqlSafeStr, types::Json};

use super::{BATCH, KEYS, MySqlStore, known_keys};
use crate::{Result, StoredEvent, mysql::events::EVENT_COLUMNS, postgres::EventRow};

#[derive(sqlx::FromRow)]
struct Node {
    id: i64,
    depth: i64,
    topo: i64,
    stream_ordering: i64,
    outlier: bool,
}

const NODE: &str = "p.id, p.depth, p.topo, p.stream_ordering, p.outlier";

async fn load_nodes(conn: &mut MySqlConnection, keys: &[i64], parents: bool) -> Result<Vec<Node>> {
    let joins = if parents {
        "JOIN event_edges g FORCE INDEX (event_predecessor) ON g.event_pk=keys_in.pk JOIN events c FORCE INDEX (PRIMARY) ON c.id=g.event_pk
         JOIN events p FORCE INDEX (event_identity) ON p.event_hash=g.prev_hash AND p.event_id=g.prev_event_id AND p.room_pk=c.room_pk"
    } else {
        "JOIN events p FORCE INDEX (PRIMARY) ON p.id=keys_in.pk"
    };
    // Immediately after a restore InnoDB can estimate one row for whole graph tables.
    // Start each step from the frontier even before optimizer statistics catch up.
    let sql =
        AssertSqlSafe(format!("SELECT STRAIGHT_JOIN {NODE} FROM {KEYS} {joins}")).into_sql_str();
    let mut nodes = Vec::new();
    for batch in keys.chunks(BATCH) {
        nodes.extend(
            sqlx::query_as::<_, Node>(sql.clone())
                .bind(Json(batch))
                .fetch_all(&mut *conn)
                .await?,
        );
    }
    Ok(nodes)
}

impl MySqlStore {
    pub async fn backfill_from(
        &self,
        room: &RoomId,
        latest: &[OwnedEventId],
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        self.history(room, latest, None, limit, i64::MIN).await
    }

    pub async fn missing_events_between(
        &self,
        room: &RoomId,
        earliest: &[OwnedEventId],
        latest: &[OwnedEventId],
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>> {
        self.history(room, latest, Some(earliest), limit, min_depth)
            .await
    }

    // One breadth-first walk under a consistent snapshot. Cap the distance as
    // well as the result count, and decode signed bodies only for returned rows.
    async fn history(
        &self,
        room: &RoomId,
        latest: &[OwnedEventId],
        earliest: Option<&[OwnedEventId]>,
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>> {
        if limit == 0 || latest.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.pool.begin().await?;
        let seeds = known_keys(&mut tx, latest, Some(room)).await?;
        let mut seen: HashSet<_> = known_keys(&mut tx, earliest.unwrap_or_default(), Some(room))
            .await?
            .into_iter()
            .collect();
        let mut current: Vec<_> = seeds.into_iter().filter(|key| seen.insert(*key)).collect();
        let mut selected = Vec::new();
        // Missing-events starts at the predecessors, with both boundary sets excluded.
        let mut distance = usize::from(earliest.is_some());
        while !current.is_empty() && distance <= limit {
            let parents = distance != 0;
            let mut layer = load_nodes(&mut tx, &current, parents).await?;
            if parents {
                layer.retain(|node| seen.insert(node.id));
            }
            layer.sort_unstable_by_key(|node| std::cmp::Reverse((node.topo, node.stream_ordering)));
            selected.extend(
                layer
                    .iter()
                    .filter(|node| !node.outlier && node.depth >= min_depth)
                    .take(limit - selected.len())
                    .map(|node| node.id),
            );
            if selected.len() == limit || distance == limit {
                break;
            }
            current = layer.into_iter().map(|node| node.id).collect();
            distance += 1;
        }
        let sql = AssertSqlSafe(format!(
            "SELECT STRAIGHT_JOIN {EVENT_COLUMNS} FROM JSON_TABLE(?, '$[*]' COLUMNS (pk BIGINT PATH '$', seq FOR ORDINALITY)) chosen
             JOIN events e FORCE INDEX (PRIMARY) ON e.id=chosen.pk JOIN rooms r ON r.id=e.room_pk ORDER BY chosen.seq"
        )).into_sql_str();
        let mut events = Vec::with_capacity(selected.len());
        for batch in selected.chunks(BATCH) {
            let rows = sqlx::query_as::<_, EventRow>(sql.clone())
                .bind(Json(batch))
                .fetch_all(&mut *tx)
                .await?;
            for row in rows {
                events.push(StoredEvent::try_from(row)?);
            }
        }
        tx.commit().await?;
        Ok(events)
    }
}
