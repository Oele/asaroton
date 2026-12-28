//! Atomic persistence of events, their graph and room state.

use std::collections::BTreeSet;

use asaroton_core::canonical;
use ruma::events::TimelineEventType::{RoomMessage, RoomName, RoomTopic};
use ruma::{EventId, OwnedEventId, RoomId, ServerName};
use sqlx::{MySql, QueryBuilder, Transaction};

use super::{MySqlStore, state, streams};
use crate::event_media::files_named_in;
use crate::postgres::EventRow;
use crate::{
    Error, EventState, PersistEvent, PersistedEvent, RedactionRule, Result, SentAs, StoredEvent,
    StreamOrdering, SyncStream, now_ts, uint_to_i64,
};

mod graph;
mod history;
#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod tests;

pub(super) const EVENT_COLUMNS: &str =
    "e.stream_ordering, CONVERT(e.event_id USING utf8mb4) AS event_id, r.room_version,
     e.json,e.state_group,e.rejected,e.soft_failed,e.outlier,e.original_json,e.received_ts";

impl MySqlStore {
    /// Persist one accepted, non-sticky live event at a store-allocated position.
    pub async fn persist_timeline_event(&self, ev: &PersistEvent) -> Result<PersistedEvent> {
        self.write_one(ev, WriteScope::AcceptedLive, None, None)
            .await
    }

    /// Persist accepted live events in order. Any failing event rolls back the entire batch.
    pub async fn persist_timeline_events(
        &self,
        events: &[PersistEvent],
    ) -> Result<Vec<PersistedEvent>> {
        self.write_batch(events, WriteScope::AcceptedLive).await
    }

    /// Store an event, including an outlier or historical event, and its projections.
    pub async fn persist_event(&self, ev: PersistEvent) -> Result<PersistedEvent> {
        self.write_one(&ev, WriteScope::TimelineAndHistory, None, None)
            .await
    }

    /// Store a redaction and apply it, or file it until its target is here.
    pub async fn persist_redaction(
        &self,
        ev: PersistEvent,
        rule: RedactionRule,
    ) -> Result<PersistedEvent> {
        self.write_one(&ev, WriteScope::TimelineAndHistory, Some(rule), None)
            .await
    }

    /// Store an event with the transaction ID that its client sent it with.
    pub async fn persist_sent_event(
        &self,
        ev: PersistEvent,
        rule: Option<RedactionRule>,
        sent: SentAs,
    ) -> Result<PersistedEvent> {
        self.write_one(&ev, WriteScope::TimelineAndHistory, rule, Some(sent))
            .await
    }

    /// Store a batch of events atomically, in input order.
    pub async fn persist_events(&self, events: Vec<PersistEvent>) -> Result<Vec<PersistedEvent>> {
        self.write_batch(&events, WriteScope::TimelineAndHistory)
            .await
    }

    async fn write_one(
        &self,
        ev: &PersistEvent,
        scope: WriteScope,
        redaction: Option<RedactionRule>,
        sent: Option<SentAs>,
    ) -> Result<PersistedEvent> {
        let noted = self.state_changes.write(std::slice::from_ref(ev));
        let mut tx = crate::begin_event_transaction(self.pool.begin()).await?;
        let retain = self.retain_search_plaintext();
        let own = self.own_name.get();
        for leave in ev.departures() {
            write_event(
                &mut tx,
                &leave,
                WriteScope::TimelineAndHistory,
                None,
                retain,
                own,
            )
            .await?;
        }
        let stored = write_event(&mut tx, ev, scope, redaction, retain, own).await?;
        if let Some(sent) = sent {
            super::settle_sent(&mut tx, &sent, &stored.event_id).await?;
        }
        tx.commit().await?;
        noted.done(stored.stream_ordering);
        Ok(stored)
    }

    async fn write_batch(
        &self,
        events: &[PersistEvent],
        scope: WriteScope,
    ) -> Result<Vec<PersistedEvent>> {
        let noted = self.state_changes.write(events);
        let mut tx = crate::begin_event_transaction(self.pool.begin()).await?;
        let mut stored = Vec::with_capacity(events.len());
        let retain = self.retain_search_plaintext();
        let own = self.own_name.get();
        for event in events {
            for leave in event.departures() {
                write_event(
                    &mut tx,
                    &leave,
                    WriteScope::TimelineAndHistory,
                    None,
                    retain,
                    own,
                )
                .await?;
            }
            stored.push(write_event(&mut tx, event, scope, None, retain, own).await?);
        }
        tx.commit().await?;
        noted.done(crate::state_changes::highest(&stored));
        Ok(stored)
    }

    pub async fn set_forward_extremities(&self, room: &RoomId, ids: &[OwnedEventId]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        let pk = state::lock_room(&mut tx, room).await?;
        graph::set_extremities(&mut tx, pk, ids).await?;
        tx.commit().await?;
        Ok(())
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
    if asaroton_core::sticky::Sticky::of_canonical(ev.pdu.raw()).is_some()
        || ev.pdu.rejected()
        || ev.soft_failed
        || ev.backfilled
        || ev.stream_ordering.is_some()
        || matches!(ev.state, EventState::Outlier)
    {
        return Err(Error::Refused(
            "expected an accepted, non-sticky live timeline event with a store-allocated position"
                .into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(super) async fn persist_one(
    tx: &mut Transaction<'_, MySql>,
    ev: &PersistEvent,
) -> Result<PersistedEvent> {
    write_event(tx, ev, WriteScope::AcceptedLive, None, false, None).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteScope {
    AcceptedLive,
    TimelineAndHistory,
}

async fn write_event(
    tx: &mut Transaction<'_, MySql>,
    ev: &PersistEvent,
    scope: WriteScope,
    redaction: Option<RedactionRule>,
    retain_plaintext: bool,
    own: Option<&ServerName>,
) -> Result<PersistedEvent> {
    if scope == WriteScope::AcceptedLive {
        require_live_event(ev)?;
    }
    // Serialize the identity decision with both live and historical writers.
    streams::lock(tx, SyncStream::Events).await?;
    let pdu = &ev.pdu;
    let room = state::lock_room(tx, pdu.room_id()).await?;
    let existing = graph::lookup(tx, room, pdu.event_id()).await?;
    let outlier = matches!(ev.state, EventState::Outlier);
    if let Some(old) = &existing {
        if scope == WriteScope::AcceptedLive && !old.live_accepted {
            return Err(Error::Refused(
                "existing event is outside the accepted live timeline".into(),
            ));
        }
        // A fresh timeline rejection must not discard an already accepted auth
        // outlier. Only placing an outlier or accepting a rejection moves it.
        let place_outlier = old.outlier && (old.rejected || !pdu.rejected());
        let newly_accepted = old.rejected && !pdu.rejected();
        if outlier || !(place_outlier || newly_accepted) {
            return Ok(PersistedEvent::as_it_was(
                pdu.event_id().to_owned(),
                old.stream_ordering,
                old.state_group,
            ));
        }
    }
    let position = history::next_position(tx, ev).await?;
    let is_new = existing.is_none();
    let pk = if let Some(old) = existing {
        // Preserve the signed bytes, graph, topology and first receipt timestamp.
        old.id
    } else {
        insert_with_links(tx, room, ev, position).await?
    };
    let group = if outlier {
        None
    } else {
        // A new state group may refer to this PDU, so its row is inserted first.
        let group = state::group_for_event(tx, room, &ev.state).await?;
        sqlx::query("UPDATE events SET stream_ordering=?, state_group=?, outlier=FALSE, rejected=?, soft_failed=? WHERE id=?")
            .bind(position).bind(group).bind(pdu.rejected()).bind(ev.soft_failed).bind(pk)
            .execute(&mut **tx).await?;
        Some(group)
    };
    // A promotion uses the stored PDU, whose signed fields take precedence over a retry.
    if !is_new
        || (!pdu.rejected()
            && !ev.soft_failed
            && matches!(pdu.event_type(), RoomMessage | RoomName | RoomTopic))
    {
        super::search_index::refresh(tx, pk, retain_plaintext).await?;
    }
    if !outlier && !pdu.rejected() && (is_new || !ev.soft_failed) {
        super::sticky::record_sticky(tx, pk, room, is_new.then_some(pdu), ev.soft_failed).await?;
    }
    if let Some(delta) = &ev.current_state_delta {
        state::apply_state_delta(tx, room, delta, Some(position)).await?;
    }
    if let Some(extremities) = &ev.forward_extremities {
        graph::set_extremities(tx, room, extremities).await?;
    }
    if let Some(server) = own {
        let files = files_named_in(server, pdu.content().get());
        record_named_files(tx, &pk, server, &files).await?;
    }
    let mut stored = PersistedEvent::new(pdu.event_id().to_owned(), position, group);
    super::redactions::settle_event(tx, pk, ev, redaction, &mut stored).await?;
    Ok(stored)
}

/// Returns how many rows that made (see `crate::event_media`). A file that nobody uploaded here is
/// left out, and so is an event that was redacted.
pub(super) async fn record_named_files(
    tx: &mut Transaction<'_, MySql>,
    event: &i64,
    server: &ServerName,
    files: &[String],
) -> Result<u64> {
    if files.is_empty() {
        return Ok(0);
    }
    // In a read of its own: an INSERT that selects from `media` would lock what it reads there.
    let mut read = QueryBuilder::<MySql>::new(
        "SELECT media_id FROM media WHERE user_id IS NOT NULL AND server_hash=UNHEX(SHA2(",
    );
    read.push_bind(server.as_str())
        .push(",256)) AND media_hash IN (");
    let mut hashes = read.separated(",");
    for file in files {
        hashes
            .push("UNHEX(SHA2(")
            .push_bind_unseparated(file)
            .push_unseparated(",256))");
    }
    read.push(") ORDER BY media_id");
    let known: Vec<Vec<u8>> = read.build_query_scalar().fetch_all(&mut **tx).await?;
    let mut filed = 0;
    for file in known {
        let done = sqlx::query(
            "INSERT INTO event_media (media_id,event_pk)
             SELECT ?,id FROM events WHERE id=? AND original_json IS NULL
             ON DUPLICATE KEY UPDATE event_pk=event_media.event_pk",
        )
        .bind(file)
        .bind(event)
        .execute(&mut **tx)
        .await?;
        filed += done.rows_affected();
    }
    Ok(filed)
}

async fn insert_with_links(
    tx: &mut Transaction<'_, MySql>,
    room: i64,
    ev: &PersistEvent,
    position: i64,
) -> Result<i64> {
    let pdu = &ev.pdu;
    let (prev, auth) = graph::references(tx, room, pdu).await?;
    let known_topo = prev.values().copied().flatten().max();
    let topo = match known_topo {
        Some(n) => n
            .checked_add(1)
            .ok_or_else(|| Error::Refused("event topology overflow".into()))?,
        None => uint_to_i64(pdu.depth()),
    };
    let mut signed = pdu.raw().clone();
    signed.remove("unsigned");
    let result = sqlx::query(
        "INSERT INTO events
         (stream_ordering,event_id,room_pk,event_type,state_key,sender,origin_server_ts,depth,topo,received_ts,json,rejected,soft_failed,outlier)
         VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
    .bind(pdu.rejected())
    .bind(ev.soft_failed)
    .bind(matches!(ev.state, EventState::Outlier))
    .execute(&mut **tx)
    .await?;
    let pk = i64::try_from(result.last_insert_id())
        .map_err(|_| Error::Corrupt("event surrogate out of range".into()))?;
    graph::write_links(tx, room, pk, pdu.event_id(), &prev, &auth).await?;
    super::relations::index_event(tx, pk, pdu).await?;
    Ok(pk)
}

fn parse_ids(ids: Vec<String>) -> Result<Vec<OwnedEventId>> {
    ids.into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|s| OwnedEventId::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
        .collect()
}
