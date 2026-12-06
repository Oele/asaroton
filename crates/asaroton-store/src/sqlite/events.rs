//! Persistence of accepted timeline PDUs in the SQLite pilot. Search, sticky
//! events, outlier promotion and the other sync streams belong to later slices.

use asaroton_core::{Pdu, canonical};
use ruma::{EventId, RoomId};
use sqlx::SqliteConnection;

use super::{
    SqliteStore,
    state::{apply_state_delta, group_for_event},
};
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::{
    Error, EventState, PersistEvent, PersistedEvent, Result, RoomInfo, StoredEvent, StreamOrdering,
    now_ts, uint_to_i64,
};

impl SqliteStore {
    /// Record the room version used to decode this room's federation events.
    pub async fn create_room(&self, room: &RoomInfo) -> Result<bool> {
        let written = sqlx::query(
            "INSERT INTO rooms (room_id, room_version, creator, is_public, created_ts)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (room_id) DO NOTHING",
        )
        .bind(room.room_id.as_str())
        .bind(room.room_version.as_str())
        .bind(room.creator.as_ref().map(|u| u.as_str()))
        .bind(room.is_public)
        .bind(room.created_ts)
        .execute(&self.pool)
        .await?;
        Ok(written.rows_affected() != 0)
    }

    /// Insert an accepted timeline PDU, its edges, room state and extremities
    /// together. A retried insert returns the event's committed position.
    pub async fn persist_timeline_event(&self, ev: &PersistEvent) -> Result<PersistedEvent> {
        let pdu = &ev.pdu;
        if pdu.rejected()
            || ev.soft_failed
            || matches!(ev.state, EventState::Outlier)
            || asaroton_core::sticky::Sticky::of_canonical(pdu.raw()).is_some()
        {
            return Err(Error::Refused(
                "expected an accepted non-sticky timeline event".into(),
            ));
        }
        let room = pdu.room_id().as_str();
        let id = pdu.event_id().as_str();
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if let Some((stream_ordering, state_group)) = sqlx::query_as::<_, (i64, Option<i64>)>(
            "SELECT stream_ordering, state_group FROM events WHERE event_id = ? AND room_id = ?",
        )
        .bind(id)
        .bind(room)
        .fetch_optional(&mut *tx)
        .await?
        {
            tx.commit().await?;
            return Ok(PersistedEvent {
                event_id: pdu.event_id().to_owned(),
                stream_ordering,
                state_group,
            });
        }
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM rooms WHERE room_id = ?)")
                .bind(room)
                .fetch_one(&mut *tx)
                .await?;
        if !exists {
            return Err(Error::NotFound("room"));
        }
        let ordering = next_position(&mut tx, ev).await?;
        let mut signed = pdu.raw().clone();
        signed.remove("unsigned");
        let depth = uint_to_i64(pdu.depth());
        let topo = record_links(&mut tx, pdu).await?.unwrap_or(depth);
        sqlx::query(
            "INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender,
                                 origin_server_ts, depth, json, state_group, received_ts, topo)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)",
        )
        .bind(ordering)
        .bind(id)
        .bind(room)
        .bind(pdu.event_type().to_string())
        .bind(pdu.state_key())
        .bind(pdu.sender().as_str())
        .bind(uint_to_i64(pdu.origin_server_ts().0))
        .bind(depth)
        .bind(canonical::to_string(&signed))
        .bind(now_ts())
        .bind(topo)
        .execute(&mut *tx)
        .await?;
        let state_group = group_for_event(&mut tx, room, &ev.state).await?;
        sqlx::query("UPDATE events SET state_group = ? WHERE event_id = ?")
            .bind(state_group)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM missing_events WHERE event_id = ? AND room_id = ?")
            .bind(id)
            .bind(room)
            .execute(&mut *tx)
            .await?;
        if let Some(delta) = &ev.current_state_delta {
            apply_state_delta(&mut tx, room, delta).await?;
        }
        if let Some(extremities) = &ev.forward_extremities {
            sqlx::query("DELETE FROM forward_extremities WHERE room_id = ?")
                .bind(room)
                .execute(&mut *tx)
                .await?;
            for extremity in extremities {
                sqlx::query("INSERT INTO forward_extremities VALUES (?, ?) ON CONFLICT DO NOTHING")
                    .bind(room)
                    .bind(extremity.as_str())
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(PersistedEvent {
            event_id: pdu.event_id().to_owned(),
            stream_ordering: ordering,
            state_group: Some(state_group),
        })
    }

    /// Highest committed live event position. It survives room deletion and restart.
    pub async fn event_position(&self) -> Result<StreamOrdering> {
        Ok(
            sqlx::query_scalar("SELECT live FROM event_stream_positions WHERE singleton = 1")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// Fetch one stored PDU, including historical events with negative positions.
    pub async fn get_event(&self, id: &EventId) -> Result<Option<StoredEvent>> {
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r USING (room_id) WHERE e.event_id = ?"
        );
        sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(sql))
            .bind(id.as_str())
            .fetch_optional(&self.pool)
            .await?
            .map(StoredEvent::try_from)
            .transpose()
    }

    /// Live room events in the interval (after, upto], in stream order.
    pub async fn room_events_since(
        &self,
        room: &RoomId,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r USING (room_id)
              WHERE e.room_id = ? AND e.stream_ordering > ? AND e.stream_ordering <= ?
                AND NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier
              ORDER BY e.stream_ordering LIMIT ?"
        );
        sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(sql))
            .bind(room.as_str())
            .bind(after.max(0))
            .bind(upto)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(StoredEvent::try_from)
            .collect()
    }
}

async fn next_position(conn: &mut SqliteConnection, ev: &PersistEvent) -> Result<i64> {
    // A client may already hold every live position through the current high-water
    // mark. Historical positions, on the other hand, can have been pre-reserved.
    if !ev.backfilled && ev.stream_ordering.is_none() {
        return super::streams::advance(conn, crate::SyncStream::Events).await;
    }
    let advance = if ev.backfilled {
        "UPDATE event_stream_positions
            SET backfill = CASE WHEN ?1 IS NULL THEN backfill - 1 ELSE MIN(backfill, ?1) END
          WHERE singleton = 1 AND (?1 IS NULL OR ?1 < 0)
          RETURNING COALESCE(?1, backfill)"
    } else {
        "UPDATE event_stream_positions SET live = ?1
          WHERE singleton = 1 AND ?1 > live
          RETURNING live"
    };
    sqlx::query_scalar(advance)
        .bind(ev.stream_ordering)
        .fetch_optional(conn)
        .await?
        .ok_or_else(|| Error::Refused("invalid or already passed event position".into()))
}

/// Insert graph links and derive the next local topological order from known predecessors.
async fn record_links(conn: &mut SqliteConnection, pdu: &Pdu) -> Result<Option<i64>> {
    let id = pdu.event_id().as_str();
    let room = pdu.room_id().as_str();
    let mut max_topo = None::<i64>;
    for (prev, links) in [(true, pdu.prev_events()), (false, pdu.auth_events())] {
        for linked in links {
            let known: Option<(String, i64)> = sqlx::query_as(
                "SELECT room_id, COALESCE(topo, depth) FROM events WHERE event_id = ?",
            )
            .bind(linked.as_str())
            .fetch_optional(&mut *conn)
            .await?;
            if let Some((other_room, topo)) = known {
                if other_room != room {
                    return Err(Error::Refused(format!(
                        "{id} references {} in another room",
                        linked.as_str()
                    )));
                }
                if prev {
                    max_topo = Some(topo.max(max_topo.unwrap_or(topo)));
                }
            } else if prev {
                sqlx::query(
                    "INSERT INTO missing_events (room_id, event_id, referenced_by)
                     VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                )
                .bind(room)
                .bind(linked.as_str())
                .bind(id)
                .execute(&mut *conn)
                .await?;
            }
            let insert = if prev {
                "INSERT INTO event_edges (event_id, prev_event_id) VALUES (?, ?) ON CONFLICT DO NOTHING"
            } else {
                "INSERT INTO event_auth (event_id, auth_event_id) VALUES (?, ?) ON CONFLICT DO NOTHING"
            };
            sqlx::query(insert)
                .bind(id)
                .bind(linked.as_str())
                .execute(&mut *conn)
                .await?;
        }
    }
    max_topo
        .map(|n| {
            n.checked_add(1)
                .ok_or_else(|| Error::Refused("event topology overflow".into()))
        })
        .transpose()
}
