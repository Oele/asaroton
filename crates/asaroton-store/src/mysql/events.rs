//! Atomic persistence of accepted live timeline events, their graph and room state.

use std::collections::BTreeSet;

use asaroton_core::{Pdu, canonical};
use ruma::{EventId, OwnedEventId, RoomId};
use sqlx::{MySql, Transaction};

use super::{MySqlStore, state, streams};
use crate::postgres::EventRow;
use crate::{
    Error, EventState, PersistEvent, PersistedEvent, Result, StoredEvent, StreamOrdering,
    SyncStream, now_ts, uint_to_i64,
};

mod graph;
#[cfg(test)]
mod tests;

pub(super) const EVENT_COLUMNS: &str =
    "e.stream_ordering, CONVERT(e.event_id USING utf8mb4) AS event_id, r.room_version,
     e.json,e.state_group,e.rejected,e.soft_failed,e.outlier,e.original_json,e.received_ts";

impl MySqlStore {
    /// Persist one accepted, non-sticky live event at a store-allocated position.
    pub async fn persist_timeline_event(&self, ev: &PersistEvent) -> Result<PersistedEvent> {
        let mut tx = crate::begin_event_transaction(self.pool.begin()).await?;
        let event = persist_one(&mut tx, ev).await?;
        tx.commit().await?;
        Ok(event)
    }

    /// Persist accepted live events in order. Any failing event rolls back the entire batch.
    pub async fn persist_timeline_events(
        &self,
        events: &[PersistEvent],
    ) -> Result<Vec<PersistedEvent>> {
        let mut tx = crate::begin_event_transaction(self.pool.begin()).await?;
        let mut stored = Vec::with_capacity(events.len());
        for event in events {
            stored.push(persist_one(&mut tx, event).await?);
        }
        tx.commit().await?;
        Ok(stored)
    }

    /// Read one event using its registered room's version to decode the signed JSON.
    pub async fn get_event(&self, id: &EventId) -> Result<Option<StoredEvent>> {
        let bytes = id.as_str().as_bytes();
        sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.id=e.room_pk
             WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=?"
        )))
        .bind(bytes)
        .bind(bytes)
        .fetch_optional(&self.pool)
        .await?
        .map(StoredEvent::try_from)
        .transpose()
    }

    /// Read accepted live events in stream order within the interval (after, upto].
    pub async fn room_events_since(
        &self,
        room: &RoomId,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let bytes = room.as_str().as_bytes();
        sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.id=e.room_pk
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
             AND NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier
             AND e.stream_ordering>0 AND e.stream_ordering>? AND e.stream_ordering<=?
             ORDER BY e.stream_ordering LIMIT ?"
        )))
        .bind(bytes)
        .bind(bytes)
        .bind(after)
        .bind(upto)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(StoredEvent::try_from)
        .collect()
    }
}

fn require_live_event(ev: &PersistEvent) -> Result<()> {
    if ev.pdu.rejected()
        || ev.soft_failed
        || ev.backfilled
        || ev.stream_ordering.is_some()
        || matches!(ev.state, EventState::Outlier)
        || asaroton_core::sticky::Sticky::of_canonical(ev.pdu.raw()).is_some()
    {
        return Err(Error::Refused(
            "expected an accepted, non-sticky live timeline event with a store-allocated position"
                .into(),
        ));
    }
    Ok(())
}

pub(super) async fn persist_one(
    tx: &mut Transaction<'_, MySql>,
    ev: &PersistEvent,
) -> Result<PersistedEvent> {
    require_live_event(ev)?;
    // Lock before the first identity read. The current transaction sees a winner
    // on another connection and never advances the cursor for a duplicate.
    streams::lock(tx, SyncStream::Events).await?;
    let pdu = &ev.pdu;
    let room = state::lock_room(tx, pdu.room_id()).await?;
    if let Some(old) = graph::lookup(tx, room, pdu.event_id()).await? {
        if !old.live_accepted {
            return Err(Error::Refused(
                "existing event is outside the accepted live timeline".into(),
            ));
        }
        return Ok(PersistedEvent {
            event_id: pdu.event_id().to_owned(),
            stream_ordering: old.stream_ordering,
            state_group: old.state_group,
        });
    }
    graph::check_referring_rooms(tx, room, pdu.event_id()).await?;
    let (prev, auth) = graph::references(tx, room, pdu).await?;
    let known_topo = prev.values().copied().flatten().max();
    let topo = match known_topo {
        Some(n) => n
            .checked_add(1)
            .ok_or_else(|| Error::Refused("event topology overflow".into()))?,
        None => uint_to_i64(pdu.depth()),
    };
    let position = streams::advance(tx, SyncStream::Events).await?;
    let pk = insert_event(tx, room, pdu, position, topo).await?;
    graph::write_links(tx, room, pk, pdu.event_id(), &prev, &auth).await?;
    // The state delta can reference the PDU itself. Its event row is already
    // present in this transaction before validating the group and current state.
    let group = state::group_for_event(tx, room, &ev.state).await?;
    sqlx::query("UPDATE events SET state_group=? WHERE id=?")
        .bind(group)
        .bind(pk)
        .execute(&mut **tx)
        .await?;
    if let Some(delta) = &ev.current_state_delta {
        state::apply_state_delta(tx, room, delta).await?;
    }
    if let Some(extremities) = &ev.forward_extremities {
        graph::set_extremities(tx, room, extremities).await?;
    }
    Ok(PersistedEvent {
        event_id: pdu.event_id().to_owned(),
        stream_ordering: position,
        state_group: Some(group),
    })
}

async fn insert_event(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    pdu: &Pdu,
    position: i64,
    topo: i64,
) -> Result<i64> {
    let mut signed = pdu.raw().clone();
    signed.remove("unsigned");
    let result = sqlx::query(
        "INSERT INTO events
         (stream_ordering,event_id,room_pk,event_type,state_key,sender,origin_server_ts,depth,topo,received_ts,json)
         VALUES (?,?,?,?,?,?,?,?,?,?,?)",
    )
    .bind(position)
    .bind(pdu.event_id().as_str().as_bytes())
    .bind(room)
    .bind(pdu.event_type().to_string().into_bytes())
    .bind(pdu.state_key().map(str::as_bytes))
    .bind(pdu.sender().as_str().as_bytes())
    .bind(uint_to_i64(pdu.origin_server_ts().0))
    .bind(uint_to_i64(pdu.depth()))
    .bind(topo)
    .bind(now_ts())
    .bind(canonical::to_string(&signed))
    .execute(&mut **tx)
    .await?;
    i64::try_from(result.last_insert_id())
        .map_err(|_| Error::Corrupt("event surrogate out of range".into()))
}

fn parse_ids(ids: Vec<String>) -> Result<Vec<OwnedEventId>> {
    ids.into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|s| OwnedEventId::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
        .collect()
}
