//! Atomic persistence of timeline events, outliers, and their room state.

use std::sync::atomic::Ordering;

use asaroton_core::Pdu;
use ruma::{EventId, OwnedEventId, RoomId, ServerName};
use sqlx::SqliteConnection;

use super::{
    SqliteStore, redactions,
    room_purge::room_is_leaving,
    search_index::retain_plaintext,
    state::{apply_state_delta, group_for_event},
};
use crate::event_media::files_named_in;
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::{
    Error, EventState, PersistEvent, PersistedEvent, RedactionRule, Result, RoomInfo, SentAs,
    StoredEvent, StreamOrdering, now_ts, uint_to_i64,
};

impl SqliteStore {
    pub async fn set_forward_extremities(
        &self,
        room_id: &RoomId,
        event_ids: &[OwnedEventId],
    ) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        set_forward_extremities(&mut tx, room_id, event_ids).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Record the room version used to decode this room's federation events.
    pub async fn create_room(&self, room: &RoomInfo) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        if room_is_leaving(&mut *tx, &room.room_id).await? {
            return Err(Error::RoomIsLeaving);
        }
        let written = sqlx::query(
            "INSERT INTO rooms (room_id, room_version, creator, is_public, created_ts)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (room_id) DO NOTHING",
        )
        .bind(room.room_id.as_str())
        .bind(room.room_version.as_str())
        .bind(room.creator.as_ref().map(|u| u.as_str()))
        .bind(room.is_public)
        .bind(room.created_ts)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(written.rows_affected() != 0)
    }

    /// Store the event, its graph and its changes to room state in one transaction.
    pub async fn persist_event(&self, event: PersistEvent) -> Result<PersistedEvent> {
        self.write_event(&event, None, None).await
    }

    /// Store a redaction and apply it, or file it until its target is here.
    pub async fn persist_redaction(
        &self,
        event: PersistEvent,
        rule: RedactionRule,
    ) -> Result<PersistedEvent> {
        self.write_event(&event, Some(rule), None).await
    }

    /// Store an event with the transaction ID that its client sent it with.
    pub async fn persist_sent_event(
        &self,
        event: PersistEvent,
        rule: Option<RedactionRule>,
        sent: SentAs,
    ) -> Result<PersistedEvent> {
        self.write_event(&event, rule, Some(sent)).await
    }

    /// Events later in the batch can reference earlier writes, including state groups.
    pub async fn persist_events(&self, events: Vec<PersistEvent>) -> Result<Vec<PersistedEvent>> {
        let noted = self.state_changes.write(&events);
        let mut tx =
            crate::begin_event_transaction(self.writer.begin_with("BEGIN IMMEDIATE")).await?;
        let mut stored = Vec::with_capacity(events.len());
        let keep_plaintext = self.search_plaintext.load(Ordering::Relaxed);
        let own = self.own_name.get();
        for event in &events {
            for leave in event.departures() {
                persist_one(&mut tx, &leave, None, keep_plaintext, own).await?;
            }
            stored.push(persist_one(&mut tx, event, None, keep_plaintext, own).await?);
        }
        tx.commit().await?;
        noted.done(crate::state_changes::highest(&stored));
        Ok(stored)
    }

    /// Convenience entry point for callers that supply accepted non-sticky timeline events.
    pub async fn persist_timeline_event(&self, event: &PersistEvent) -> Result<PersistedEvent> {
        if event.pdu.rejected()
            || event.soft_failed
            || matches!(event.state, EventState::Outlier)
            || asaroton_core::sticky::Sticky::of_canonical(event.pdu.raw()).is_some()
        {
            return Err(Error::Refused(
                "expected an accepted non-sticky timeline event".into(),
            ));
        }
        self.write_event(event, None, None).await
    }

    async fn write_event(
        &self,
        event: &PersistEvent,
        redaction: Option<RedactionRule>,
        sent: Option<SentAs>,
    ) -> Result<PersistedEvent> {
        let noted = self.state_changes.write(std::slice::from_ref(event));
        let mut tx =
            crate::begin_event_transaction(self.writer.begin_with("BEGIN IMMEDIATE")).await?;
        let keep_plaintext = self.search_plaintext.load(Ordering::Relaxed);
        let own = self.own_name.get();
        for leave in event.departures() {
            persist_one(&mut tx, &leave, None, keep_plaintext, own).await?;
        }
        let stored = persist_one(&mut tx, event, redaction, keep_plaintext, own).await?;
        if let Some(sent) = sent {
            super::settle_sent(&mut tx, &sent, &stored.event_id).await?;
        }
        tx.commit().await?;
        noted.done(stored.stream_ordering);
        Ok(stored)
    }

    /// Reserve descending negative positions so historical batches can be inserted oldest first.
    pub async fn reserve_backfill_orderings(&self, n: usize) -> Result<Vec<StreamOrdering>> {
        let count = i64::try_from(n)
            .map_err(|_| Error::Refused("too many backfill positions requested".into()))?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut positions = Vec::new();
        positions
            .try_reserve_exact(n)
            .map_err(|_| Error::Refused("too many backfill positions requested".into()))?;
        let last: i64 = sqlx::query_scalar(
            "UPDATE event_stream_positions SET backfill = backfill - ?1
             WHERE singleton = 1 AND backfill >= ?2 RETURNING backfill",
        )
        .bind(count)
        .bind(i64::MIN + count)
        .fetch_optional(&self.writer)
        .await?
        .ok_or_else(|| Error::Refused("backfill position overflow".into()))?;
        positions.extend((last..last + count).rev());
        Ok(positions)
    }

    /// Reconsidering auth alone clears the rejection at the existing position, including outliers.
    /// Returns how many there were, and whether one of them is no outlier.
    pub async fn clear_rejected(&self, event_ids: &[OwnedEventId]) -> Result<(u64, bool)> {
        if event_ids.is_empty() {
            return Ok((0, false));
        }
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let updated: Vec<(i64, bool)> = sqlx::query_as(
            "UPDATE events SET rejected = 0
             WHERE event_id IN (SELECT value FROM json_each(?)) AND rejected RETURNING stream_ordering, outlier",
        )
        .bind(sqlx::types::Json(event_ids))
        .fetch_all(&mut *tx)
        .await?;
        redactions::settle_accepted(&mut tx, event_ids).await?;
        let placed = updated.iter().any(|(_, outlier)| !outlier);
        let updated: Vec<i64> = updated.into_iter().map(|(at, _)| at).collect();
        if self.search_plaintext.load(Ordering::Relaxed) && !updated.is_empty() {
            retain_plaintext(&mut tx, &updated).await?;
        }
        tx.commit().await?;
        Ok((updated.len() as u64, placed))
    }

    /// Highest committed live event position. It survives room deletion and restart.
    pub async fn event_position(&self) -> Result<StreamOrdering> {
        Ok(
            sqlx::query_scalar("SELECT live FROM event_stream_positions WHERE singleton = 1")
                .fetch_one(&self.readers)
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
            .fetch_optional(&self.readers)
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
            .fetch_all(&self.readers)
            .await?
            .into_iter()
            .map(StoredEvent::try_from)
            .collect()
    }
}

#[derive(sqlx::FromRow)]
struct ExistingEvent {
    stream_ordering: i64,
    state_group: Option<i64>,
    outlier: bool,
    rejected: bool,
    received_ts: i64,
}

async fn persist_one(
    conn: &mut SqliteConnection,
    ev: &PersistEvent,
    redaction: Option<RedactionRule>,
    keep_plaintext: bool,
    own: Option<&ServerName>,
) -> Result<PersistedEvent> {
    let pdu = &ev.pdu;
    let room = pdu.room_id().as_str();
    let id = pdu.event_id();
    let outlier = matches!(ev.state, EventState::Outlier);
    let existing = sqlx::query_as::<_, ExistingEvent>(
        "SELECT stream_ordering, state_group, outlier, rejected, received_ts
         FROM events WHERE event_id = ? AND room_id = ?",
    )
    .bind(id.as_str())
    .bind(room)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(old) = &existing {
        let newly_accepted = old.rejected && !pdu.rejected();
        // Keep the accepted auth outlier when a later check against timeline state rejects it.
        if outlier
            || (!old.outlier && !newly_accepted)
            || (old.outlier && !old.rejected && pdu.rejected())
        {
            return Ok(PersistedEvent::as_it_was(
                id.to_owned(),
                old.stream_ordering,
                old.state_group,
            ));
        }
    }

    let ordering = next_position(conn, ev).await?;
    let received_ts = if let Some(old) = &existing {
        // Promotion gets a new stream position but keeps the original event, graph and receipt time.
        old.received_ts
    } else {
        let received_ts = now_ts();
        insert_event(conn, ev, ordering, received_ts).await?;
        received_ts
    };
    // A state group can contain the event being written. Insert the event first so
    // group_for_event can check that each state tuple actually belongs to this room.
    let state_group = if outlier {
        None
    } else {
        let group = group_for_event(conn, room, &ev.state).await?;
        sqlx::query(
            "UPDATE events SET stream_ordering = ?, state_group = ?, outlier = 0,
                               rejected = ?, soft_failed = ? WHERE event_id = ?",
        )
        .bind(ordering)
        .bind(group)
        .bind(pdu.rejected())
        .bind(ev.soft_failed)
        .bind(id.as_str())
        .execute(&mut *conn)
        .await?;
        Some(group)
    };

    if keep_plaintext && !pdu.rejected() && !ev.soft_failed {
        retain_plaintext(conn, &[ordering]).await?;
    }
    if !outlier && !pdu.rejected() && (existing.is_none() || !ev.soft_failed) {
        super::sticky::record_sticky(conn, pdu, ordering, received_ts, ev.soft_failed).await?;
    }
    if let Some(delta) = &ev.current_state_delta {
        apply_state_delta(conn, room, delta, Some(ordering)).await?;
    }
    if let Some(extremities) = &ev.forward_extremities {
        set_forward_extremities(conn, pdu.room_id(), extremities).await?;
    }
    if let Some(server) = own {
        let files = files_named_in(server, pdu.content().get());
        record_named_files(conn, id.as_str(), server, &files).await?;
    }
    let mut stored = PersistedEvent::new(id.to_owned(), ordering, state_group);
    redactions::settle_event(conn, ev, redaction, &mut stored).await?;
    Ok(stored)
}

/// Returns how many rows that made (see `crate::event_media`). A file that nobody uploaded here is
/// left out, and so is an event that was redacted.
pub(super) async fn record_named_files(
    conn: &mut SqliteConnection,
    event_id: &str,
    server: &ServerName,
    files: &[String],
) -> Result<u64> {
    if files.is_empty() {
        return Ok(0);
    }
    let done = sqlx::query(
        "INSERT INTO event_media (media_id, event_id)
         SELECT m.media_id, ?1 FROM json_each(?3) named
           CROSS JOIN media m ON m.server_name = ?2 AND m.media_id = named.value
          WHERE m.user_id IS NOT NULL
            AND EXISTS (SELECT 1 FROM events WHERE event_id = ?1 AND original_json IS NULL)
         ON CONFLICT DO NOTHING",
    )
    .bind(event_id)
    .bind(server.as_str())
    .bind(serde_json::to_string(files)?)
    .execute(conn)
    .await?;
    Ok(done.rows_affected())
}

async fn set_forward_extremities(
    conn: &mut SqliteConnection,
    room_id: &RoomId,
    event_ids: &[OwnedEventId],
) -> Result<()> {
    let ids = serde_json::to_string(event_ids)?;
    sqlx::query(
        "DELETE FROM forward_extremities
         WHERE room_id = ? AND event_id NOT IN (SELECT value FROM json_each(?))",
    )
    .bind(room_id.as_str())
    .bind(&ids)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO forward_extremities (room_id, event_id)
         SELECT ?, value FROM json_each(?) WHERE true ON CONFLICT DO NOTHING",
    )
    .bind(room_id.as_str())
    .bind(ids)
    .execute(conn)
    .await?;
    Ok(())
}

async fn insert_event(
    conn: &mut SqliteConnection,
    ev: &PersistEvent,
    ordering: i64,
    received_ts: i64,
) -> Result<()> {
    let pdu = &ev.pdu;
    let room = pdu.room_id().as_str();
    let id = pdu.event_id().as_str();
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM rooms WHERE room_id = ?)")
        .bind(room)
        .fetch_one(&mut *conn)
        .await?;
    if !exists {
        return Err(Error::NotFound("room"));
    }
    let json = pdu.stored_text();
    let depth = uint_to_i64(pdu.depth());
    let topo = record_links(conn, pdu).await?.unwrap_or(depth);
    sqlx::query(
        "INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender,
                             origin_server_ts, depth, json, outlier, rejected, soft_failed, received_ts, topo)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(ordering)
    .bind(id)
    .bind(room)
    .bind(pdu.event_type().to_string())
    .bind(pdu.state_key())
    .bind(pdu.sender().as_str())
    .bind(uint_to_i64(pdu.origin_server_ts().0))
    .bind(depth)
    .bind(&*json)
    .bind(matches!(ev.state, EventState::Outlier))
    .bind(pdu.rejected())
    .bind(ev.soft_failed)
    .bind(received_ts)
    .bind(topo)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM missing_events WHERE event_id = ? AND room_id = ?")
        .bind(id)
        .bind(room)
        .execute(conn)
        .await?;
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use ruma::{RoomVersionId, events::TimelineEventType, room_id, server_name, user_id};
    use std::{sync::mpsc, time::Duration};

    #[tokio::test]
    async fn wal_reader_sees_both_events_and_their_position_only_after_batch_commit() -> Result<()>
    {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("batch.sqlite").display());
        let reader = SqliteStore::connect(&url).await?;
        let writer = reader.clone();
        let room = room_id!("!batch:example.org");
        reader
            .create_room(&RoomInfo {
                room_id: room.to_owned(),
                room_version: RoomVersionId::V10,
                creator: None,
                is_public: false,
                created_ts: 0,
            })
            .await?;
        let key = SigningKey::generate("k1").unwrap();
        let rules = room_version::rules(&RoomVersionId::V10).unwrap();
        let event = |body: &str| PersistEvent {
            pdu: PduBuilder::new(
                user_id!("@alice:example.org").to_owned(),
                TimelineEventType::RoomMessage,
            )
            .room_id(room.to_owned())
            .content(&serde_json::json!({"msgtype":"m.text","body":body}))
            .unwrap()
            .build(&rules, &key, server_name!("example.org"))
            .unwrap(),
            state: EventState::New {
                prev: None,
                delta: vec![],
            },
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };

        // Pause SQLx's writer thread as the second event gets its state group.
        // The writer has already inserted both events and updated the live counter.
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (resume, paused) = mpsc::channel();
        let deadline = Duration::from_secs(5);
        let mut gate = Some((entered, paused));
        let mut connection = writer.writer.acquire().await?;
        connection
            .lock_handle()
            .await?
            .set_update_hook(move |update| {
                if update.table == "state_groups"
                    && update.rowid == 2
                    && let Some((entered, paused)) = gate.take()
                {
                    let _ = entered.send(());
                    let _ = paused.recv_timeout(deadline);
                }
            });
        drop(connection);

        let snapshot = || {
            sqlx::query_as::<_, (i64, i64)>(
                "SELECT live, (SELECT count(*) FROM events)
                 FROM event_stream_positions WHERE singleton = 1",
            )
            .fetch_one(&reader.readers)
        };
        let (written, ()) = tokio::join!(
            writer.persist_events(vec![event("first"), event("second")]),
            async {
                tokio::time::timeout(deadline, waiting)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(snapshot().await.unwrap(), (0, 0));
                resume.send(()).unwrap();
            }
        );
        assert_eq!(written?.len(), 2);
        assert_eq!(snapshot().await?, (2, 2));
        Ok(())
    }
}
