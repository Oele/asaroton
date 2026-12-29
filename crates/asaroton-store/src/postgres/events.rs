use asaroton_core::Pdu;
use async_trait::async_trait;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
};
use sqlx::{FromRow, PgConnection, Row};
use std::time::{Duration, Instant};

use super::{EVENT_COLUMNS, EventRow, PostgresStore, streams, strings};
use crate::account_rows::SENT_BEFORE_ERASURE;
use crate::event_media::files_named_in;
use crate::history;
use crate::redactions::{
    Settled, WaitingReach, WaitingRow, can_be_filed, is_waited_for_already, judge,
};
use crate::{
    AuthCiter, AwaitingAuth, Direction, ErasedSender, Error, EventState, EventStore, HeldBan,
    PersistEvent, PersistedEvent, RedactionRule, RelationRow, Result, RoomPart, SearchHit,
    SearchMode, SearchQuery, SentAs, StoredEvent, StreamOrdering, ThreadSummary, now_ts, parse_ids,
    sized, uint_to_i64,
};
use crate::{SyncStream as Stream, types::substring_terms};

/// Whether writing this event puts something at the next live position that a sync goes by:
/// a row in a timeline, or a membership, which carries its event's number too (an invitation
/// from another server is stored as an outlier, and so is the leave that declines one). Such
/// a write is registered, so that no sync is moved past its position before it is done (see
/// `streams`). The others are not: an event filed behind the room's history gets a number
/// below zero, which no sync position reaches, and an outlier that changes nothing in the
/// room's state is seen by no sync. The state of a room that is being joined comes as
/// thousands of those in one transaction; registered, it would hold back every sync on the
/// server until it was through.
fn takes_a_place_in_the_stream(ev: &PersistEvent) -> bool {
    !ev.backfilled && (!matches!(ev.state, EventState::Outlier) || ev.current_state_delta.is_some())
}

impl PostgresStore {
    async fn persist_all(
        &self,
        events: Vec<PersistEvent>,
        redaction: Option<RedactionRule>,
        sent: Option<SentAs>,
    ) -> Result<Vec<PersistedEvent>> {
        // Unlike the single-row writers, this is not moved into a task of its own. An event
        // comes with steps that follow its write (the room's context, the wake-ups, sending
        // it on), done by the caller under the room's lock.
        // A caller that is dropped halfway has to take the write down with it, which the
        // transaction does: nothing is stored, and the number it took stays unused. Dropped
        // in the very moment of the commit, the event is stored without those steps. That is
        // why the requests that send events are not dropped when their client hangs up (the
        // API's router sees every request that writes through to the end); what is left are
        // callers that fetch history for a request that reads.
        let keep = self
            .search_plaintext
            .load(std::sync::atomic::Ordering::Relaxed);
        let own = self.own_name.get();
        let noted = self.state_changes.write(&events);
        // An event and its redaction written at the same time would not see each other. The
        // turns come before the connection: whoever has a turn may still need one.
        let _turns = self.room_turns.take(&events).await;
        // The streams before the connection: setting them up needs the pool itself.
        let streams = self.streams().await?;
        // The connection before the registration: waiting for one is no part of the write.
        let mut tx = crate::begin_event_transaction(self.begin()).await?;
        // Neither is waiting for a room that is being deleted.
        hold_rooms(&mut tx, &events).await?;
        let mut writing = events.iter().any(takes_a_place_in_the_stream).then(|| {
            if events.len() > streams::MANY {
                streams.writing_within(Stream::Events, streams::PATIENCE_WITH_MANY)
            } else {
                streams.writing(Stream::Events)
            }
        });
        let mut out = Vec::with_capacity(events.len());
        let mut left = Vec::new();
        for ev in events {
            for leave in ev.departures() {
                left.push(persist_one(&mut tx, leave, None, keep, own).await?);
            }
            out.push(persist_one(&mut tx, ev, redaction, keep, own).await?);
        }
        if let (Some(sent), Some(stored)) = (&sent, out.first()) {
            super::settle_sent(&mut tx, sent, &stored.event_id).await?;
        }
        tx.commit().await?;
        if let Some(writing) = &mut writing {
            for stored in left.iter().chain(&out) {
                writing.wrote(stored.stream_ordering);
                for (_, position) in &stored.released {
                    writing.wrote(*position);
                }
            }
        }
        // Before the write is over (`writing`), so that no reader has its position yet.
        noted.done(crate::state_changes::highest(&out));
        Ok(out)
    }
}

/// A room that was deleted takes in nothing more: what another server still says of it would stay
/// here for good. While this transaction lasts, `purge_room` waits, so it sees what is written.
async fn hold_rooms(conn: &mut PgConnection, events: &[PersistEvent]) -> Result<()> {
    let rooms: std::collections::BTreeSet<&str> =
        events.iter().map(|e| e.pdu.room_id().as_str()).collect();
    let held = sqlx::query("SELECT FROM rooms WHERE room_id = ANY($1) FOR KEY SHARE")
        .bind(rooms.iter().copied().collect::<Vec<_>>())
        .fetch_all(conn)
        .await?;
    if held.len() < rooms.len() {
        return Err(Error::NotFound("room"));
    }
    Ok(())
}

async fn persist_one(
    conn: &mut PgConnection,
    ev: PersistEvent,
    redaction: Option<RedactionRule>,
    keep_plaintext: bool,
    own: Option<&ServerName>,
) -> Result<PersistedEvent> {
    let pdu = &ev.pdu;
    let room_id = pdu.room_id();

    // Idempotency: an event we already have is not written twice.
    if let Some(row) = sqlx::query(
        "SELECT stream_ordering, state_group, outlier, rejected, received_ts,
                original_json IS NOT NULL AS redacted, room_id
           FROM events WHERE event_id = $1",
    )
    .bind(pdu.event_id().as_str())
    .fetch_optional(&mut *conn)
    .await?
    {
        // In rooms of version 1 and 2 the sender chooses the ID.
        if row.get::<&str, _>("room_id") != room_id.as_str() {
            return Err(Error::Refused(
                "an event of another room has the same ID".into(),
            ));
        }
        let existing = PersistedEvent::as_it_was(
            pdu.event_id().to_owned(),
            row.get("stream_ordering"),
            row.get("state_group"),
        );
        let placed = !matches!(ev.state, EventState::Outlier);
        let (was_outlier, was_rejected): (bool, bool) = (row.get("outlier"), row.get("rejected"));
        // Stored as rejected, and passing its checks on this later look: what it depends on
        // could not be obtained or verified the first time.
        let accepted_after_all = was_rejected && !pdu.rejected();
        // The other way round: an outlier that was accepted on the strength of its auth
        // events alone, and now fails against the room's state. It is not given a place in
        // the timeline, where clients would be shown an event that failed its checks. Its row
        // is not turned into a rejection either: this later check may be working from less
        // (the state at a gap, as another server reports it), and other events rest on the
        // outlier as an auth event.
        if placed && was_outlier && !was_rejected && pdu.rejected() {
            return Ok(existing);
        }
        // An outlier being persisted again with state is "de-outliered"; it takes its place in
        // the timeline at the given (or next backfill) position. So does an event whose
        // rejection is taken back.
        if placed && (was_outlier || accepted_after_all) {
            let group = resolve_state_group(&mut *conn, room_id, &ev.state).await?;
            let new_ordering: i64 = match ev.stream_ordering {
                Some(so) => so,
                None if ev.backfilled => sqlx::query("SELECT nextval('events_backfill_seq')")
                    .fetch_one(&mut *conn)
                    .await?
                    .get(0),
                // A fresh position: sync tokens handed out meanwhile are already past the
                // one the event was given, so keeping it would hide the event from them.
                None => sqlx::query("SELECT nextval('events_stream_seq')")
                    .fetch_one(&mut *conn)
                    .await?
                    .get(0),
            };
            let waited_for: bool = sqlx::query_scalar(
                "UPDATE events SET outlier = FALSE, state_group = $2, soft_failed = $3, stream_ordering = $4,
                        rejected = $5
                 WHERE event_id = $1
                 RETURNING EXISTS (SELECT 1 FROM waiting_redactions WHERE redacts = $1)",
            )
            .bind(pdu.event_id().as_str())
            .bind(group)
            .bind(ev.soft_failed)
            .bind(new_ordering)
            .bind(pdu.rejected())
            .fetch_one(&mut *conn)
            .await?;
            // The text of a redacted event stays out of the indexes, whatever copy came in now.
            if !accepted_after_all {
                move_index_rows(&mut *conn, pdu.event_id(), new_ordering).await?;
            } else if !row.get::<bool, _>("redacted") {
                index_event(&mut *conn, pdu, new_ordering, keep_plaintext).await?;
            }
            if !ev.soft_failed && !pdu.rejected() {
                record_sticky(&mut *conn, pdu, new_ordering, row.get("received_ts")).await?;
            }
            if let Some(delta) = &ev.current_state_delta {
                super::state::apply_current_state_delta(
                    &mut *conn,
                    room_id,
                    delta,
                    Some(new_ordering),
                )
                .await?;
            }
            if let Some(ext) = &ev.forward_extremities {
                set_forward_extremities(&mut *conn, room_id, ext).await?;
            }
            record_content(&mut *conn, pdu, own).await?;
            let mut placed = PersistedEvent::new(existing.event_id, new_ordering, group);
            settle_event(&mut *conn, &ev, redaction, waited_for, &mut placed).await?;
            return Ok(placed);
        }
        return Ok(existing);
    }

    // An event's prev and auth events are in its own room. One linked to events of another
    // room would carry that room's state and history into this one: what is served for it
    // (its state, its auth chain, backfill from it) would come from the other room (tracker
    // #142). The pipeline refuses such events before they get here; this is the last stop.
    let linked: Vec<&str> = pdu
        .prev_events()
        .iter()
        .chain(pdu.auth_events())
        .map(|id| id.as_str())
        .collect();
    if let Some(other) = sqlx::query_scalar::<_, String>(
        "SELECT event_id FROM events WHERE event_id = ANY($1) AND room_id <> $2 LIMIT 1",
    )
    .bind(&linked)
    .bind(room_id.as_str())
    .fetch_optional(&mut *conn)
    .await?
    {
        return Err(Error::Refused(format!(
            "{} names {other}, an event of another room",
            pdu.event_id()
        )));
    }

    let state_group = resolve_state_group(&mut *conn, room_id, &ev.state).await?;
    let outlier = matches!(ev.state, EventState::Outlier);
    let seq = if ev.backfilled {
        "events_backfill_seq"
    } else {
        "events_stream_seq"
    };

    let received_ts = now_ts();
    let json = pdu.stored_text();
    let (relates_to, rel_type) = relation_of(pdu).unzip();
    let search_text = search_text_of(pdu);

    // One round trip writes the event with its edges, auth links, missing-prev bookkeeping and
    // the relation and search indexes.
    let sql = format!(
        "WITH ev AS (
            INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender,
                origin_server_ts, depth, json, state_group, rejected, soft_failed, outlier, received_ts, topo)
            VALUES (COALESCE($1::bigint, nextval('{seq}')), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                -- The local topological order (tracker #99): after the known prev events, not
                -- the wire depth the sending server chose; the wire depth only without them.
                COALESCE((SELECT MAX(COALESCE(p.topo, p.depth)) + 1 FROM events p WHERE p.event_id = ANY($15::text[])), $8))
            RETURNING stream_ordering
         ),
         edges AS (
            INSERT INTO event_edges (event_id, prev_event_id)
            SELECT $2, p FROM UNNEST($15::text[]) AS p ON CONFLICT DO NOTHING
         ),
         missing AS (
            INSERT INTO missing_events (room_id, event_id, referenced_by)
            SELECT $3, p, $2 FROM UNNEST($15::text[]) AS p
            WHERE NOT EXISTS (SELECT 1 FROM events WHERE event_id = p)
            ON CONFLICT DO NOTHING
         ),
         auth AS (
            INSERT INTO event_auth (event_id, auth_event_id)
            SELECT $2, a FROM UNNEST($16::text[]) AS a ON CONFLICT DO NOTHING
         ),
         found AS (DELETE FROM missing_events WHERE event_id = $2),
         rel AS (
            INSERT INTO event_relations (event_id, room_id, relates_to, rel_type, event_type, sender, origin_server_ts, stream_ordering)
            SELECT $2, $3, $17, $18, $4, $6, $7, ev.stream_ordering FROM ev
            WHERE $17::text IS NOT NULL AND NOT $11 ON CONFLICT DO NOTHING
         ),
         search AS (
            INSERT INTO event_search (event_id, room_id, stream_ordering, origin_server_ts, vector, value)
            SELECT $2, $3, ev.stream_ordering, $7, to_tsvector('english', $19), $20 FROM ev
            WHERE $19::text IS NOT NULL AND NOT $11 ON CONFLICT DO NOTHING
         )
         SELECT stream_ordering, EXISTS (SELECT 1 FROM waiting_redactions WHERE redacts = $2) FROM ev"
    );
    let (stream_ordering, waited_for): (i64, bool) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(ev.stream_ordering)
        .bind(pdu.event_id().as_str())
        .bind(room_id.as_str())
        .bind(pdu.event_type().to_string())
        .bind(pdu.state_key())
        .bind(pdu.sender().as_str())
        .bind(uint_to_i64(pdu.origin_server_ts().0))
        .bind(uint_to_i64(pdu.depth()))
        .bind(&*json)
        .bind(state_group)
        .bind(pdu.rejected())
        .bind(ev.soft_failed)
        .bind(outlier)
        .bind(received_ts)
        .bind(strings(pdu.prev_events()))
        .bind(strings(pdu.auth_events()))
        .bind(relates_to)
        .bind(rel_type)
        .bind(&search_text)
        .bind(search_text.as_deref().filter(|_| keep_plaintext))
        .fetch_one(&mut *conn)
        .await?;

    if !outlier && !pdu.rejected() {
        if ev.soft_failed {
            record_soft_failed_sticky(&mut *conn, pdu, received_ts).await?;
        } else {
            record_sticky(&mut *conn, pdu, stream_ordering, received_ts).await?;
        }
    }
    if let Some(delta) = &ev.current_state_delta {
        super::state::apply_current_state_delta(&mut *conn, room_id, delta, Some(stream_ordering))
            .await?;
    }
    if let Some(ext) = &ev.forward_extremities {
        set_forward_extremities(&mut *conn, room_id, ext).await?;
    }

    record_content(&mut *conn, pdu, own).await?;
    let mut stored = PersistedEvent::new(pdu.event_id().to_owned(), stream_ordering, state_group);
    settle_event(&mut *conn, &ev, redaction, waited_for, &mut stored).await?;
    Ok(stored)
}

/// File which of this server's uploads the event names (see `crate::event_media`).
async fn record_content(
    conn: &mut PgConnection,
    pdu: &Pdu,
    own: Option<&ServerName>,
) -> Result<()> {
    let Some(server) = own else { return Ok(()) };
    let files = files_named_in(server, pdu.content().get());
    record_named_files(conn, pdu.event_id().as_str(), server, &files).await?;
    Ok(())
}

/// Returns how many rows that made. A file that nobody uploaded here is left out, and so is an
/// event that was redacted.
pub(super) async fn record_named_files(
    conn: &mut PgConnection,
    event_id: &str,
    server: &ServerName,
    files: &[String],
) -> Result<u64> {
    if files.is_empty() {
        return Ok(0);
    }
    let done = sqlx::query(
        "INSERT INTO event_media (media_id, event_id)
         SELECT m.media_id, $1 FROM media m
          WHERE m.server_name = $2 AND m.media_id = ANY($3) AND m.user_id IS NOT NULL
            AND EXISTS (SELECT 1 FROM events WHERE event_id = $1 AND original_json IS NULL)
          ORDER BY m.media_id
         ON CONFLICT DO NOTHING",
    )
    .bind(event_id)
    .bind(server.as_str())
    .bind(files)
    .execute(conn)
    .await?;
    Ok(done.rows_affected())
}

/// The last step of a write: apply the redactions that waited for the event, and the event
/// itself if it is a redaction (see `crate::redactions`).
async fn settle_event(
    conn: &mut PgConnection,
    ev: &PersistEvent,
    redaction: Option<RedactionRule>,
    waited_for: bool,
    stored: &mut PersistedEvent,
) -> Result<()> {
    if waited_for {
        let live = !ev.backfilled && !matches!(ev.state, EventState::Outlier);
        let settled = settle_target(&mut *conn, &stored.event_id, live).await?;
        stored.redacted = settled.redacted;
        stored.released = settled.released;
    }
    let (Some(rule), Some(target)) = (redaction, RedactionRule::target(ev)) else {
        return Ok(());
    };
    let mut done = Vec::new();
    if can_be_filed(target) {
        let waiting: Vec<WaitingReach> = sqlx::query_as(
            "SELECT w.reach, e.room_id, e.sender FROM waiting_redactions w
               JOIN events e ON e.event_id = w.event_id WHERE w.redacts = $1",
        )
        .bind(target.as_str())
        .fetch_all(&mut *conn)
        .await?;
        if !is_waited_for_already(&ev.pdu, rule.reach, &waiting)? {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_id, redacts, reach) VALUES ($1, $2, $3)
                 ON CONFLICT (event_id) DO NOTHING",
            )
            .bind(stored.event_id.as_str())
            .bind(target.as_str())
            .bind(rule.reach.as_str())
            .execute(&mut *conn)
            .await?;
        }
        done = settle_target(&mut *conn, target, false).await?.done;
    }
    if rule.hold_back && !done.contains(&stored.event_id) {
        sqlx::query("UPDATE events SET soft_failed = TRUE WHERE event_id = $1")
            .bind(stored.event_id.as_str())
            .execute(&mut *conn)
            .await?;
        stored.held_back = true;
    }
    Ok(())
}

/// Judge the redactions that wait for `target`, if that is here. Those that were held back get
/// a place in the stream after it if it is `live`: clients are past the place they have.
async fn settle_target(conn: &mut PgConnection, target: &EventId, live: bool) -> Result<Settled> {
    // Locked, so that a rejection which is being taken back meanwhile is seen here, or the
    // redaction is seen there.
    let sql = format!(
        "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
          WHERE e.event_id = $1 FOR UPDATE OF e"
    );
    let row: Option<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(target.as_str())
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = row else {
        return Ok(Settled::default());
    };
    let sql = format!(
        "SELECT {EVENT_COLUMNS}, w.reach FROM waiting_redactions w
           JOIN events e ON e.event_id = w.event_id JOIN rooms r ON r.room_id = e.room_id
          WHERE w.redacts = $1 ORDER BY e.stream_ordering"
    );
    let waiting: Vec<WaitingRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(target.as_str())
        .fetch_all(&mut *conn)
        .await?;
    let verdict = judge(row, waiting)?;
    if let Some(redacted) = &verdict.redacted {
        write_redacted(&mut *conn, target, redacted).await?;
    }
    for id in verdict.settled() {
        sqlx::query("DELETE FROM waiting_redactions WHERE event_id = $1")
            .bind(id.as_str())
            .execute(&mut *conn)
            .await?;
    }
    let mut settled = Settled {
        redacted: verdict.redacted,
        ..Settled::default()
    };
    for redaction in verdict.done {
        let id = redaction.event_id();
        if redaction.soft_failed {
            let move_up = live && redaction.stream_ordering > 0;
            let position: i64 = sqlx::query_scalar(
                "UPDATE events SET soft_failed = FALSE,
                        stream_ordering = CASE WHEN $2 THEN nextval('events_stream_seq') ELSE stream_ordering END
                  WHERE event_id = $1 RETURNING stream_ordering",
            )
            .bind(id.as_str())
            .bind(move_up)
            .fetch_one(&mut *conn)
            .await?;
            if move_up {
                move_index_rows(&mut *conn, id, position).await?;
                settled.released.push((redaction.pdu.clone(), position));
            }
            record_sticky(&mut *conn, &redaction.pdu, position, redaction.received_ts).await?;
        }
        settled.done.push(id.to_owned());
    }
    Ok(settled)
}

/// Replace an event by its redacted form, and take it out of the indexes: a redacted event that
/// can still be found by its old text, or that still counts as a reaction, is not redacted.
async fn write_redacted(conn: &mut PgConnection, event_id: &EventId, redacted: &Pdu) -> Result<()> {
    let current: Option<String> =
        sqlx::query_scalar("SELECT json FROM events WHERE event_id = $1 FOR UPDATE")
            .bind(event_id.as_str())
            .fetch_optional(&mut *conn)
            .await?;
    let mut thread = crate::redactions::ThreadSearch::new(current.as_deref().unwrap_or_default());
    while let Some(id) = thread.next() {
        let found = sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = $1")
            .bind(id.as_str())
            .fetch_optional(&mut *conn)
            .await?;
        thread.follow(found);
    }
    // The redacted form carries `unsigned.redacted_because`, which clients need; keep it.
    sqlx::query(
        "UPDATE events SET original_json = COALESCE(original_json, $3), json = $2 WHERE event_id = $1",
    )
    .bind(event_id.as_str())
    .bind(asaroton_core::canonical::to_string(redacted.raw()))
    .bind(thread.kept())
    .execute(&mut *conn)
    .await?;
    for table in ["event_relations", "event_search", "event_media"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE event_id = $1"
        )))
        .bind(event_id.as_str())
        .execute(&mut *conn)
        .await?;
    }
    // The event that this one redacted holds a copy of it.
    for target in crate::redactions::named_targets(current.as_deref().unwrap_or_default()) {
        let json: Option<String> =
            sqlx::query_scalar("SELECT json FROM events WHERE event_id = $1 FOR UPDATE")
                .bind(&target)
                .fetch_optional(&mut *conn)
                .await?;
        if let Some(json) =
            json.and_then(|json| crate::redactions::with_redacted_redaction(&json, redacted))
        {
            sqlx::query("UPDATE events SET json = $2 WHERE event_id = $1")
                .bind(&target)
                .bind(json)
                .execute(&mut *conn)
                .await?;
        }
    }
    // What was sent with a delay is kept there for some days, for its sender.
    sqlx::query(
        "UPDATE delayed_events SET content = '{}'
          WHERE delay_id = (SELECT delay_id FROM event_delay_ids WHERE event_id = $1)",
    )
    .bind(event_id.as_str())
    .execute(&mut *conn)
    .await?;
    // Lists of members show the name and the picture from here.
    if let Some(user) = redacted.state_key() {
        sqlx::query(
            "UPDATE room_memberships SET display_name = NULL, avatar_url = NULL
              WHERE room_id = $1 AND user_id = $2 AND event_id = $3",
        )
        .bind(redacted.room_id().as_str())
        .bind(user)
        .bind(event_id.as_str())
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

fn by_room(rows: Vec<(String, i64)>) -> std::collections::HashMap<OwnedRoomId, StreamOrdering> {
    (rows.into_iter())
        .filter_map(|(room, at)| Some((OwnedRoomId::try_from(room).ok()?, at)))
        .collect()
}

/// The index rows of an event carry its position: let them follow it to a new one.
async fn move_index_rows(
    conn: &mut PgConnection,
    event_id: &EventId,
    stream_ordering: i64,
) -> Result<()> {
    for table in ["event_relations", "event_search"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET stream_ordering = $2 WHERE event_id = $1"
        )))
        .bind(event_id.as_str())
        .bind(stream_ordering)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// The most unexpired sticky events one sender may have in a room. Beyond it the oldest stop
/// being sticky (MSC4354 lets servers cap them), so nobody can fill every member's sync.
pub(crate) const MAX_STICKY_PER_SENDER: i64 = 50;

/// The most soft-failed ones that wait in a room for its state to change, of all servers together.
/// All of them are checked at every change, with the room locked, so this is what one change can
/// cost: some 13 MB of JSON to read. It is rare that an event waits like this at all. When there
/// are more, the newest of every server stay, then the second newest, and so on, so that a server
/// with many users loses its own first.
pub(crate) const MAX_SOFT_FAILED_STICKY: i64 = 200;

/// Note an accepted event that carries a sticky marker, unless it has already expired, and
/// keep its sender within [`MAX_STICKY_PER_SENDER`].
async fn record_sticky(
    conn: &mut PgConnection,
    pdu: &Pdu,
    stream_ordering: i64,
    received_ts: i64,
) -> Result<()> {
    let Some(sticky) = asaroton_core::sticky::Sticky::of_canonical(pdu.raw()) else {
        return Ok(());
    };
    if pdu.state_key().is_some() {
        return Ok(());
    }
    let expires_at = sticky.expires_at(uint_to_i64(pdu.origin_server_ts().0), received_ts);
    let now = now_ts();
    if expires_at <= now {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO sticky_events (event_id, room_id, sender, stream_ordering, expires_at)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (event_id) DO UPDATE SET stream_ordering = EXCLUDED.stream_ordering",
    )
    .bind(pdu.event_id().as_str())
    .bind(pdu.room_id().as_str())
    .bind(pdu.sender().as_str())
    .bind(stream_ordering)
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM sticky_events WHERE event_id IN (
            SELECT event_id FROM sticky_events
            WHERE room_id = $1 AND sender = $2 AND expires_at > $3
            ORDER BY stream_ordering DESC OFFSET $4)",
    )
    .bind(pdu.room_id().as_str())
    .bind(pdu.sender().as_str())
    .bind(now)
    .bind(MAX_STICKY_PER_SENDER)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Note a soft-failed event that carries a sticky marker and has time left, so that it is
/// checked again when the room's state changes, and keep its sender within
/// [`MAX_STICKY_PER_SENDER`] and the room within [`MAX_SOFT_FAILED_STICKY`].
async fn record_soft_failed_sticky(
    conn: &mut PgConnection,
    pdu: &Pdu,
    received_ts: i64,
) -> Result<()> {
    let Some(sticky) = asaroton_core::sticky::Sticky::of_canonical(pdu.raw()) else {
        return Ok(());
    };
    if pdu.state_key().is_some() {
        return Ok(());
    }
    let expires_at = sticky.expires_at(uint_to_i64(pdu.origin_server_ts().0), received_ts);
    let now = now_ts();
    if expires_at <= now {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO soft_failed_sticky (event_id, room_id, expires_at) VALUES ($1, $2, $3)
         ON CONFLICT (event_id) DO NOTHING",
    )
    .bind(pdu.event_id().as_str())
    .bind(pdu.room_id().as_str())
    .bind(expires_at)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM soft_failed_sticky WHERE event_id IN (
            SELECT s.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
            WHERE s.room_id = $1 AND s.expires_at > $2 AND e.sender = $3
            ORDER BY e.stream_ordering DESC OFFSET $4)",
    )
    .bind(pdu.room_id().as_str())
    .bind(now)
    .bind(pdu.sender().as_str())
    .bind(MAX_STICKY_PER_SENDER)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM soft_failed_sticky WHERE event_id IN (
            SELECT s.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
            WHERE s.room_id = $1 AND s.expires_at > $2
            ORDER BY ROW_NUMBER() OVER (
                    PARTITION BY substr(e.sender, strpos(e.sender, ':') + 1)
                    ORDER BY e.stream_ordering DESC),
                e.stream_ordering DESC OFFSET $3)",
    )
    .bind(pdu.room_id().as_str())
    .bind(now)
    .bind(MAX_SOFT_FAILED_STICKY)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Write the relation and search index rows of an event. They are left out while an event is
/// rejected, so an event whose rejection is taken back gets them here.
async fn index_event(
    conn: &mut PgConnection,
    pdu: &Pdu,
    stream_ordering: i64,
    keep_plaintext: bool,
) -> Result<()> {
    if let Some((target, rel_type)) = relation_of(pdu) {
        sqlx::query(
            "INSERT INTO event_relations (event_id, room_id, relates_to, rel_type, event_type, sender, origin_server_ts, stream_ordering)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
        )
        .bind(pdu.event_id().as_str())
        .bind(pdu.room_id().as_str())
        .bind(target)
        .bind(rel_type)
        .bind(pdu.event_type().to_string())
        .bind(pdu.sender().as_str())
        .bind(uint_to_i64(pdu.origin_server_ts().0))
        .bind(stream_ordering)
        .execute(&mut *conn)
        .await?;
    }
    if let Some(text) = search_text_of(pdu) {
        sqlx::query(
            "INSERT INTO event_search (event_id, room_id, stream_ordering, origin_server_ts, vector, value)
             VALUES ($1, $2, $3, $4, to_tsvector('english', $5), $6) ON CONFLICT DO NOTHING",
        )
        .bind(pdu.event_id().as_str())
        .bind(pdu.room_id().as_str())
        .bind(stream_ordering)
        .bind(uint_to_i64(pdu.origin_server_ts().0))
        .bind(&text)
        .bind(keep_plaintext.then_some(text.as_str()))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// `(target, rel_type)` of the event's `m.relates_to`, when it points at a valid event ID.
pub fn relation_of(pdu: &Pdu) -> Option<(String, String)> {
    relation_in(&serde_json::from_str(pdu.content().get()).ok()?)
}

/// Same, from an event's stored JSON.
pub(crate) fn relation_of_json(json: &str) -> Option<(String, String)> {
    let event: serde_json::Value = asaroton_core::canonical::value_from_stored(json).ok()?;
    relation_in(event.get("content")?)
}

fn relation_in(content: &serde_json::Value) -> Option<(String, String)> {
    let rel = content.get("m.relates_to")?;
    let rel_type = rel.get("rel_type")?.as_str()?;
    let target = rel.get("event_id")?.as_str()?;
    // Text columns cannot hold NUL (tracker issue 67), and an index entry has a largest size:
    // such a relation is not indexed.
    let fits = |text: &str| text.len() <= 255 && !text.contains('\0');
    if !fits(rel_type) || !fits(target) {
        return None;
    }
    ruma::EventId::parse(target).ok()?;
    Some((target.to_owned(), rel_type.to_owned()))
}

/// How many annotations of one user for one event `annotation_keys` reads, the newest: each is a
/// whole event, and the room waits meanwhile.
pub(crate) const ANNOTATIONS_READ: i64 = 100;

/// The keys of annotations, from the events' stored JSON.
pub(crate) fn annotation_keys_in(events: &[String]) -> Vec<String> {
    let key = |json: &String| {
        let event: serde_json::Value = serde_json::from_str(json).ok()?;
        let relation = event.get("content")?.get("m.relates_to")?;
        Some(relation.get("key")?.as_str()?.to_owned())
    };
    events.iter().filter_map(key).collect()
}

/// The text the search index gets for this event, if any.
pub fn search_text_of(pdu: &Pdu) -> Option<String> {
    let content: serde_json::Value = serde_json::from_str(pdu.content().get()).ok()?;
    search_text_for(&pdu.event_type().to_string(), &content)
}

/// Same, from an event's stored JSON.
pub(crate) fn search_text_of_json(json: &str) -> Option<String> {
    let v: serde_json::Value = asaroton_core::canonical::value_from_stored(json).ok()?;
    let ty = v.get("type")?.as_str()?.to_owned();
    search_text_for(&ty, v.get("content")?)
}

fn search_text_for(event_type: &str, content: &serde_json::Value) -> Option<String> {
    let key = match event_type {
        "m.room.message" => "body",
        "m.room.name" => "name",
        "m.room.topic" => "topic",
        _ => return None,
    };
    let text = content.get(key)?.as_str()?;
    // PostgreSQL text cannot hold NUL.
    Some(text.replace('\0', ""))
}

/// A link in a message body, as smalt's clients show links (so a link filter agrees with
/// what the client shows): an http(s) URL (the scheme and the first character of a host), or
/// an address written from `www.` on with a dot after it (`www.example.org`, `www.example.org/a`)
/// that is not part of another word or address (`awww.example.org`, `mail@www.example.org`).
/// Bare names (`example.org`) are not links: that would need a list of top-level domains.
const LINK_PATTERN: &str = concat!(
    r#"https?://[^][:space:]/?#.,;:!"'()<>[]"#,
    r#"|(?<![A-Za-z0-9_.@/:-])www\.[^[:space:]<>"'.]+\.[^[:space:]<>"']+"#
);

/// The bind parameters of a dynamically built search query, numbered in the order pushed.
#[derive(Default)]
struct SearchArgs(Vec<SearchArg>);

enum SearchArg {
    Texts(Vec<String>),
    Text(String),
    Int(i64),
}

impl SearchArgs {
    fn push(&mut self, arg: SearchArg) -> String {
        self.0.push(arg);
        format!("${}", self.0.len())
    }
    fn texts(&mut self, v: Vec<String>) -> String {
        self.push(SearchArg::Texts(v))
    }
    fn text(&mut self, v: &str) -> String {
        self.push(SearchArg::Text(v.to_owned()))
    }
    fn int(&mut self, v: i64) -> String {
        self.push(SearchArg::Int(v))
    }
    fn bind<'q>(
        &'q self,
        mut q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
        for a in &self.0 {
            q = match a {
                SearchArg::Texts(v) => q.bind(v),
                SearchArg::Text(v) => q.bind(v),
                SearchArg::Int(v) => q.bind(*v),
            };
        }
        q
    }
}

/// Escapes `LIKE` metacharacters (the pattern uses `ESCAPE '\\'`).
fn like_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

async fn resolve_state_group(
    conn: &mut PgConnection,
    room_id: &RoomId,
    state: &EventState,
) -> Result<Option<i64>> {
    Ok(match state {
        EventState::Outlier => None,
        EventState::Existing(g) => {
            super::state::check_room_of_state(&mut *conn, room_id, Some(*g), &[]).await?;
            Some(*g)
        }
        EventState::New { prev, delta } => {
            Some(super::state::create_state_group(&mut *conn, room_id, *prev, delta).await?)
        }
    })
}

async fn set_forward_extremities(
    conn: &mut PgConnection,
    room_id: &RoomId,
    event_ids: &[OwnedEventId],
) -> Result<()> {
    // Rows staying in the set are left alone, so one statement replaces the set.
    sqlx::query(
        "WITH gone AS (
            DELETE FROM forward_extremities WHERE room_id = $1 AND event_id <> ALL($2::text[])
         )
         INSERT INTO forward_extremities (room_id, event_id)
         SELECT $1, e FROM UNNEST($2::text[]) AS e ON CONFLICT DO NOTHING",
    )
    .bind(room_id.as_str())
    .bind(strings(event_ids))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

fn ids_from_rows(rows: Vec<sqlx::postgres::PgRow>) -> Vec<OwnedEventId> {
    parse_ids(rows.into_iter().map(|r| r.get::<String, _>(0)).collect())
}

/// Rows of two event IDs (an auth link); a corrupt one is left out, as `parse_ids` does.
fn links_from_rows(rows: Vec<sqlx::postgres::PgRow>) -> Vec<(OwnedEventId, OwnedEventId)> {
    rows.into_iter()
        .filter_map(|r| {
            let from = OwnedEventId::try_from(r.get::<String, _>(0));
            let to = OwnedEventId::try_from(r.get::<String, _>(1));
            match (from, to) {
                (Ok(from), Ok(to)) => Some((from, to)),
                (Err(e), _) | (_, Err(e)) => {
                    tracing::warn!(error = %e, "skipping corrupt auth link in database");
                    None
                }
            }
        })
        .collect()
}

#[async_trait]
impl EventStore for PostgresStore {
    async fn sticky_events(
        &self,
        room_id: &RoomId,
        now: crate::Ts,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s
               JOIN events e ON e.event_id = s.event_id
               JOIN rooms r ON r.room_id = e.room_id
              WHERE s.room_id = $1 AND s.expires_at > $2
                AND s.stream_ordering > $3 AND s.stream_ordering <= $4
                AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed
              ORDER BY s.stream_ordering ASC LIMIT $5"
        );
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(room_id.as_str())
            .bind(now)
            .bind(after)
            .bind(upto)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn sticky_events_of_server(
        &self,
        room_id: &RoomId,
        now: crate::Ts,
        server: &ServerName,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM sticky_events s
               JOIN events e ON e.event_id = s.event_id
               JOIN rooms r ON r.room_id = e.room_id
              WHERE s.room_id = $1 AND s.expires_at > $2
                AND substr(e.sender, strpos(e.sender, ':') + 1) = $3
                AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed
              ORDER BY s.stream_ordering ASC LIMIT $4"
        )))
        .bind(room_id.as_str())
        .bind(now)
        .bind(server.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn prune_expired_sticky(&self, now: crate::Ts) -> Result<u64> {
        let sticky = sqlx::query("DELETE FROM sticky_events WHERE expires_at <= $1")
            .bind(now)
            .execute(&self.pool)
            .await?
            .rows_affected();
        let soft_failed = sqlx::query("DELETE FROM soft_failed_sticky WHERE expires_at <= $1")
            .bind(now)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(sticky + soft_failed)
    }

    async fn soft_failed_sticky_ids(
        &self,
        room_id: &RoomId,
        now: crate::Ts,
    ) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query(
            "SELECT e.event_id FROM soft_failed_sticky s JOIN events e ON e.event_id = s.event_id
              WHERE s.room_id = $1 AND s.expires_at > $2 AND e.soft_failed
              ORDER BY e.stream_ordering LIMIT $3",
        )
        .bind(room_id.as_str())
        .bind(now)
        .bind(MAX_SOFT_FAILED_STICKY)
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn accept_soft_failed_sticky(&self, ev: &StoredEvent) -> Result<Option<StreamOrdering>> {
        let streams = self.streams().await?;
        let mut tx = self.begin().await?;
        let mut writing = streams.writing(Stream::Events);
        let row = sqlx::query(
            "UPDATE events SET soft_failed = FALSE, stream_ordering = nextval('events_stream_seq')
              WHERE event_id = $1 AND soft_failed AND NOT rejected AND NOT outlier
              RETURNING stream_ordering, received_ts",
        )
        .bind(ev.event_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM soft_failed_sticky WHERE event_id = $1")
            .bind(ev.event_id().as_str())
            .execute(&mut *tx)
            .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let stream_ordering: i64 = row.get("stream_ordering");
        move_index_rows(&mut tx, ev.event_id(), stream_ordering).await?;
        record_sticky(&mut tx, &ev.pdu, stream_ordering, row.get("received_ts")).await?;
        tx.commit().await?;
        writing.wrote(stream_ordering);
        Ok(Some(stream_ordering))
    }

    async fn stream_positions(&self) -> Result<crate::StreamPositions> {
        let positions = self.settled_positions().await?;
        self.state_changes.handed_out(positions.events);
        Ok(positions)
    }

    async fn persist_event(&self, event: PersistEvent) -> Result<PersistedEvent> {
        self.persist_events(vec![event])
            .await?
            .pop()
            .ok_or_else(|| Error::Corrupt("an event was written and nothing came back".into()))
    }

    async fn persist_events(&self, events: Vec<PersistEvent>) -> Result<Vec<PersistedEvent>> {
        self.persist_all(events, None, None).await
    }

    async fn persist_redaction(
        &self,
        event: PersistEvent,
        rule: RedactionRule,
    ) -> Result<PersistedEvent> {
        self.persist_all(vec![event], Some(rule), None)
            .await?
            .pop()
            .ok_or_else(|| Error::Corrupt("an event was written and nothing came back".into()))
    }

    async fn persist_sent_event(
        &self,
        event: PersistEvent,
        rule: Option<RedactionRule>,
        sent: SentAs,
    ) -> Result<PersistedEvent> {
        self.persist_all(vec![event], rule, Some(sent))
            .await?
            .pop()
            .ok_or_else(|| Error::Corrupt("an event was written and nothing came back".into()))
    }

    fn stream_position_reportable(&self, stream: crate::SyncStream, position: i64) -> bool {
        // Before the first write there is nothing under way.
        self.streams
            .get()
            .is_none_or(|streams| streams.reportable(stream, position))
    }

    async fn stream_position_settles(&self, stream: crate::SyncStream, position: i64) {
        if let Some(streams) = self.streams.get() {
            streams.past(stream, position).await;
        }
    }

    async fn events_by_time(
        &self,
        room_id: &RoomId,
        from: (i64, StreamOrdering),
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let (beyond, order) = match direction {
            Direction::Forwards => (">", "ASC"),
            Direction::Backwards => ("<", "DESC"),
        };
        // The time stands by itself too: that is where reading `events_room_time_idx` begins.
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.room_id = $1 AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                AND e.origin_server_ts {beyond}= $2
                AND (e.origin_server_ts {beyond} $2 OR e.stream_ordering {beyond}= $3)
              ORDER BY e.origin_server_ts {order}, e.stream_ordering {order} LIMIT $4"
        )))
        .bind(room_id.as_str())
        .bind(from.0)
        .bind(from.1)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn events_after(&self, after: StreamOrdering, limit: usize) -> Result<Vec<StoredEvent>> {
        // Whoever reads this way continues after the last event it was given, so it is not
        // given an event while one with a lower number is still being written.
        let committed: i64 = sqlx::query("SELECT COALESCE(MAX(stream_ordering), 0) FROM events")
            .fetch_one(&self.pool)
            .await?
            .get(0);
        let settled = self.streams().await?.settled(Stream::Events, committed);
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.stream_ordering > $1 AND e.stream_ordering <= $3
                AND NOT e.outlier AND NOT e.rejected AND NOT e.soft_failed
              ORDER BY e.stream_ordering ASC LIMIT $2"
        );
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(after.max(0))
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .bind(settled)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn events_of_server(
        &self,
        server: &ServerName,
        after: StreamOrdering,
        received_by: crate::Ts,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.stream_ordering > $1 AND e.received_ts <= $2
                AND substr(e.sender, strpos(e.sender, ':') + 1) = $3
                AND NOT e.outlier AND NOT e.rejected
              ORDER BY e.stream_ordering DESC LIMIT $4"
        )))
        .bind(after.max(0))
        .bind(received_by)
        .bind(server.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().rev().map(StoredEvent::try_from).collect()
    }

    async fn events_for_appservices(
        &self,
        after: StreamOrdering,
        upto: Option<StreamOrdering>,
        limit: usize,
        server: &ServerName,
    ) -> Result<Vec<StoredEvent>> {
        // As in `events_after`: not past an event that is still being written.
        let committed: i64 = sqlx::query("SELECT COALESCE(MAX(stream_ordering), 0) FROM events")
            .fetch_one(&self.pool)
            .await?
            .get(0);
        let settled = self.streams().await?.settled(Stream::Events, committed);
        // The membership is compared and not asked for with EXISTS, which the planner may
        // answer by reading all memberships there are.
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.stream_ordering > $1 AND e.stream_ordering <= $2
                AND NOT e.rejected AND NOT e.soft_failed
                AND (NOT e.outlier OR (e.event_type = 'm.room.member'
                    AND right(e.state_key, length($3) + 1) = ':' || $3
                    AND e.event_id = (SELECT m.event_id FROM room_memberships m
                                       WHERE m.room_id = e.room_id AND m.user_id = e.state_key)))
              ORDER BY e.stream_ordering ASC LIMIT $4"
        )))
        .bind(after.max(0))
        .bind(upto.map_or(settled, |upto| upto.min(settled)))
        .bind(server.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn latest_stream_orderings(
        &self,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        if room_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // One backward probe of events(room_id, stream_ordering) per room, not a MAX over every
        // event of the rooms (tracker #92: the most frequent slow statement on cluephone.org).
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT r.room_id, e.stream_ordering FROM unnest($1::text[]) AS r(room_id)
             CROSS JOIN LATERAL (
                SELECT stream_ordering FROM events
                 WHERE room_id = r.room_id AND NOT outlier AND NOT rejected AND NOT soft_failed
                 ORDER BY stream_ordering DESC LIMIT 1) e",
        )
        .bind(strings(room_ids))
        .fetch_all(&self.pool)
        .await?;
        Ok(by_room(rows))
    }

    async fn newest_of_types(
        &self,
        rooms: &[(OwnedRoomId, StreamOrdering)],
        event_types: &[&str],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        if rooms.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let (ids, after): (Vec<&str>, Vec<i64>) =
            rooms.iter().map(|(room, at)| (room.as_str(), *at)).unzip();
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT r.room_id, e.stream_ordering
               FROM unnest($1::text[], $2::bigint[]) AS r(room_id, after)
             CROSS JOIN LATERAL (
                SELECT stream_ordering FROM events
                 WHERE room_id = r.room_id AND stream_ordering > r.after AND event_type = ANY($3)
                   AND NOT outlier AND NOT rejected AND NOT soft_failed
                 ORDER BY stream_ordering DESC LIMIT 1) e",
        )
        .bind(ids)
        .bind(after)
        .bind(event_types)
        .fetch_all(&self.pool)
        .await?;
        Ok(by_room(rows))
    }

    async fn appservice_position(&self, appservice_id: &str) -> Result<Option<StreamOrdering>> {
        let position = sqlx::query_scalar(
            "SELECT stream_ordering FROM appservice_positions WHERE appservice_id = $1",
        );
        Ok(position
            .bind(appservice_id)
            .fetch_optional(&self.pool)
            .await?)
    }

    async fn set_appservice_position(
        &self,
        appservice_id: &str,
        position: StreamOrdering,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO appservice_positions (appservice_id, stream_ordering) VALUES ($1, $2)
             ON CONFLICT (appservice_id) DO UPDATE SET stream_ordering = EXCLUDED.stream_ordering",
        )
        .bind(appservice_id)
        .bind(position)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn reserve_backfill_orderings(&self, n: usize) -> Result<Vec<StreamOrdering>> {
        let rows = sqlx::query("SELECT nextval('events_backfill_seq') FROM generate_series(1, $1)")
            .bind(i64::try_from(n).unwrap_or(0))
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<i64, _>(0)).collect())
    }

    async fn room_event_count_in_range(&self, room_id: &RoomId, from: i64, to: i64) -> Result<i64> {
        let row = sqlx::query(
            "SELECT count(*) FROM events WHERE room_id = $1 AND stream_ordering BETWEEN $2 AND $3
             AND NOT rejected AND NOT outlier AND NOT soft_failed",
        )
        .bind(room_id.as_str())
        .bind(from)
        .bind(to)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn get_event(&self, event_id: &EventId) -> Result<Option<StoredEvent>> {
        let row: Option<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id WHERE e.event_id = $1"
        )))
        .bind(event_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(StoredEvent::try_from).transpose()
    }

    async fn event_at_stream_ordering(&self, stream_ordering: i64) -> Result<Option<StoredEvent>> {
        let row: Option<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id WHERE e.stream_ordering = $1"
        )))
        .bind(stream_ordering)
        .fetch_optional(&self.pool)
        .await?;
        row.map(StoredEvent::try_from).transpose()
    }

    async fn events_for_push(&self, since: i64, upto: i64, limit: i64) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.stream_ordering > $1 AND e.stream_ordering <= $2
                AND NOT e.rejected AND NOT e.soft_failed
                AND (NOT e.outlier OR e.event_type = 'm.room.member')
              ORDER BY e.stream_ordering ASC LIMIT $3"
        )))
        .bind(since)
        .bind(upto)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn get_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id WHERE e.event_id = ANY($1)"
        )))
        .bind(strings(event_ids))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn event_sizes(&self, event_ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, i64)>> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT event_id, octet_length(json)::BIGINT + COALESCE(octet_length(original_json), 0)
             FROM events WHERE event_id = ANY($1)",
        )
        .bind(strings(event_ids))
        .fetch_all(&self.pool)
        .await?;
        sized(rows)
    }

    async fn clear_rejected(&self, event_ids: &[OwnedEventId]) -> Result<(u64, bool)> {
        if event_ids.is_empty() {
            return Ok((0, false));
        }
        let keep = self
            .search_plaintext
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut tx = self.begin().await?;
        let rows = sqlx::query(
            "UPDATE events SET rejected = FALSE WHERE event_id = ANY($1) AND rejected RETURNING event_id, outlier",
        )
        .bind(strings(event_ids))
        .fetch_all(&mut *tx)
        .await?;
        let placed = rows.iter().any(|row| !row.get::<bool, _>("outlier"));
        let restored = ids_from_rows(rows);
        // Redactions that came while the events were rejected.
        let waited_for =
            sqlx::query("SELECT DISTINCT redacts FROM waiting_redactions WHERE redacts = ANY($1)")
                .bind(strings(&restored))
                .fetch_all(&mut *tx)
                .await?;
        for id in ids_from_rows(waited_for) {
            settle_target(&mut tx, &id, false).await?;
        }
        // What was left out of the indexes while the events were rejected.
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
              WHERE e.event_id = ANY($1) AND e.original_json IS NULL"
        )))
        .bind(strings(&restored))
        .fetch_all(&mut *tx)
        .await?;
        for row in rows {
            let ev = StoredEvent::try_from(row)?;
            index_event(&mut tx, &ev.pdu, ev.stream_ordering, keep).await?;
        }
        tx.commit().await?;
        Ok((restored.len() as u64, placed))
    }

    async fn rejected_timeline_ids(
        &self,
        room_id: &RoomId,
        received_since: i64,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query(
            "SELECT event_id FROM events
             WHERE room_id = $1 AND rejected AND NOT outlier AND received_ts >= $2
               AND stream_ordering > $3
             ORDER BY stream_ordering LIMIT $4",
        )
        .bind(room_id.as_str())
        .bind(received_since)
        .bind(after)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn await_auth(
        &self,
        event_id: &EventId,
        room_id: &RoomId,
        origin: &ServerName,
        now: i64,
        next_try_ts: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO events_awaiting_auth (event_id, room_id, origin, first_ts, next_try_ts)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (event_id) DO NOTHING",
        )
        .bind(event_id.as_str())
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(now)
        .bind(next_try_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn limit_awaiting_auth(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM events_awaiting_auth WHERE event_id IN (
                SELECT a.event_id FROM events_awaiting_auth a
                WHERE a.room_id = $1 AND a.origin = $2
                  AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = a.event_id)
                ORDER BY a.first_ts DESC, a.event_id DESC OFFSET $3)",
        )
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(most)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn limit_set_aside(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM events_awaiting_auth WHERE event_id IN (
                SELECT a.event_id FROM events_awaiting_auth a
                JOIN events e ON e.event_id = a.event_id AND e.rejected
                WHERE a.room_id = $1 AND a.origin = $2
                ORDER BY a.first_ts, a.event_id OFFSET $3)",
        )
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(most)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn events_awaiting_auth_due(&self, now: i64, limit: i64) -> Result<Vec<AwaitingAuth>> {
        let rows = sqlx::query(
            "SELECT event_id, room_id, origin, first_ts, tries
             FROM (SELECT *, ROW_NUMBER() OVER (
                       PARTITION BY origin, room_id ORDER BY first_ts, event_id) AS place
                   FROM events_awaiting_auth WHERE next_try_ts <= $1) due
             ORDER BY ROW_NUMBER() OVER (PARTITION BY origin ORDER BY place, first_ts, event_id),
                ROW_NUMBER() OVER (PARTITION BY room_id ORDER BY place, first_ts, event_id),
                first_ts, event_id
             LIMIT $2",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let corrupt = |what: &str| Error::Corrupt(format!("events_awaiting_auth.{what}"));
                Ok(AwaitingAuth {
                    event_id: OwnedEventId::try_from(row.get::<String, _>("event_id"))
                        .map_err(|_| corrupt("event_id"))?,
                    room_id: OwnedRoomId::try_from(row.get::<String, _>("room_id"))
                        .map_err(|_| corrupt("room_id"))?,
                    origin: OwnedServerName::try_from(row.get::<String, _>("origin"))
                        .map_err(|_| corrupt("origin"))?,
                    first_ts: row.get("first_ts"),
                    tries: row.get("tries"),
                })
            })
            .collect()
    }

    async fn reschedule_awaiting_auth(&self, event_id: &EventId, next_try_ts: i64) -> Result<()> {
        sqlx::query(
            "UPDATE events_awaiting_auth SET tries = tries + 1, next_try_ts = $2 WHERE event_id = $1",
        )
        .bind(event_id.as_str())
        .bind(next_try_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn set_aside_ids(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query(
            "SELECT e.event_id FROM events_awaiting_auth a JOIN events e ON e.event_id = a.event_id
             WHERE a.room_id = $1 ORDER BY a.first_ts, e.depth, e.event_id LIMIT 10000",
        )
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn hasten_awaiting_auth(&self, room_id: &RoomId, now: i64) -> Result<()> {
        sqlx::query(
            "UPDATE events_awaiting_auth SET next_try_ts = $2 WHERE room_id = $1 AND next_try_ts > $2",
        )
        .bind(room_id.as_str())
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn forget_awaiting_auth(&self, event_id: &EventId) -> Result<()> {
        sqlx::query("DELETE FROM events_awaiting_auth WHERE event_id = $1")
            .bind(event_id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn hold_ban(&self, ban: &HeldBan, most: i64) -> Result<()> {
        let mut tx = self.begin().await?;
        sqlx::query(
            "INSERT INTO held_bans (room_id, user_id, event_id, is_ban, depth, member_event)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (room_id, user_id) DO UPDATE SET event_id = EXCLUDED.event_id,
                is_ban = EXCLUDED.is_ban, depth = EXCLUDED.depth,
                member_event = EXCLUDED.member_event",
        )
        .bind(ban.room_id.as_str())
        .bind(ban.user_id.as_str())
        .bind(ban.event_id.as_str())
        .bind(ban.is_ban)
        .bind(ban.depth)
        .bind(ban.member_event.as_ref().map(|id| id.as_str()))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM held_bans WHERE room_id = $1 AND user_id IN (
                SELECT user_id FROM held_bans WHERE room_id = $1
                ORDER BY depth DESC, user_id OFFSET $2)",
        )
        .bind(ban.room_id.as_str())
        .bind(most)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn held_ban(&self, room_id: &RoomId, user_id: &UserId) -> Result<Option<HeldBan>> {
        let row = sqlx::query_as(
            "SELECT event_id, is_ban, depth, member_event FROM held_bans
             WHERE room_id = $1 AND user_id = $2",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| HeldBan::from_row(room_id, user_id, row))
            .transpose()
    }

    async fn users_with_held_ban(&self) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        let rows = sqlx::query_as("SELECT room_id, user_id FROM held_bans");
        HeldBan::users(rows.fetch_all(&self.pool).await?)
    }

    async fn let_go_of_ban(&self, ban: &HeldBan) -> Result<()> {
        sqlx::query("DELETE FROM held_bans WHERE room_id = $1 AND user_id = $2 AND event_id = $3")
            .bind(ban.room_id.as_str())
            .bind(ban.user_id.as_str())
            .bind(ban.event_id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn rooms_once_closed(&self, rooms: &[OwnedRoomId]) -> Result<Vec<OwnedRoomId>> {
        let settings = sqlx::query_as(
            "SELECT asked.room_id, setting.json FROM UNNEST($1::text[]) AS asked(room_id)
             CROSS JOIN LATERAL (
                 SELECT json FROM events e WHERE e.room_id = asked.room_id
                    AND e.state_key IS NOT NULL AND e.event_type = 'm.room.history_visibility'
                 LIMIT $2) setting",
        )
        .bind(strings(rooms))
        .bind(history::MOST_SETTINGS + 1)
        .fetch_all(&self.pool)
        .await?;
        history::once_closed(settings)
    }

    async fn rooms_of_events(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedRoomId)>> {
        let rows = sqlx::query("SELECT event_id, room_id FROM events WHERE event_id = ANY($1)")
            .bind(strings(event_ids))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|r| {
                let event_id: String = r.get("event_id");
                let room_id: String = r.get("room_id");
                Ok((
                    OwnedEventId::try_from(event_id).map_err(|e| Error::Corrupt(e.to_string()))?,
                    OwnedRoomId::try_from(room_id).map_err(|e| Error::Corrupt(e.to_string()))?,
                ))
            })
            .collect()
    }

    async fn have_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query("SELECT event_id FROM events WHERE event_id = ANY($1)")
            .bind(strings(event_ids))
            .fetch_all(&self.pool)
            .await?;
        Ok(ids_from_rows(rows))
    }

    async fn rejected_outliers(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query(
            "SELECT event_id FROM events WHERE event_id = ANY($1) AND rejected AND outlier",
        )
        .bind(strings(event_ids))
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn has_accepted_child(&self, event_id: &EventId) -> Result<bool> {
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM event_edges ee JOIN events c ON c.event_id = ee.event_id
                 WHERE ee.prev_event_id = $1 AND NOT c.outlier AND NOT c.rejected)",
        )
        .bind(event_id.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(found)
    }

    async fn redact_event(&self, event_id: &EventId, redacted: &Pdu) -> Result<()> {
        let mut tx = self.begin().await?;
        write_redacted(&mut tx, event_id, redacted).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn relations(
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
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let (cmp_from, cmp_to, order) = match direction {
            Direction::Forwards => (">", "<=", "ASC"),
            Direction::Backwards => ("<", ">=", "DESC"),
        };
        let source = if recurse {
            "WITH RECURSIVE rel AS (
                SELECT event_id, rel_type, event_type, stream_ordering, 1 AS depth
                  FROM event_relations WHERE relates_to = $2
                UNION ALL
                SELECT r.event_id, r.rel_type, r.event_type, r.stream_ordering, rel.depth + 1
                  FROM event_relations r JOIN rel ON r.relates_to = rel.event_id
                 WHERE rel.depth < 3
            ) SELECT DISTINCT ON (event_id) * FROM rel"
        } else {
            "SELECT event_id, rel_type, event_type, stream_ordering FROM event_relations WHERE relates_to = $2"
        };
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM ({source}) x
               JOIN events e ON e.event_id = x.event_id JOIN rooms r ON r.room_id = e.room_id
              WHERE e.room_id = $1 AND NOT e.rejected AND NOT e.soft_failed
                AND ($3::text IS NULL OR x.rel_type = $3)
                AND ($4::text IS NULL OR x.event_type = $4)
                AND ($5::bigint IS NULL OR x.stream_ordering {cmp_from} $5)
                AND ($6::bigint IS NULL OR x.stream_ordering {cmp_to} $6)
              ORDER BY x.stream_ordering {order} LIMIT $7"
        );
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(room_id.as_str())
            .bind(event_id.as_str())
            .bind(rel_type)
            .bind(event_type)
            .bind(from)
            .bind(to)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn relation_summaries(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<std::collections::HashMap<OwnedEventId, Vec<RelationRow>>> {
        let mut out: std::collections::HashMap<OwnedEventId, Vec<RelationRow>> =
            std::collections::HashMap::new();
        if event_ids.is_empty() {
            return Ok(out);
        }
        let ids: Vec<String> = event_ids.iter().map(ToString::to_string).collect();
        let rows = sqlx::query(
            "SELECT r.relates_to, r.event_id, r.rel_type, r.event_type, r.sender, r.origin_server_ts, r.stream_ordering, e.state_group, e.depth
               FROM event_relations r JOIN events e ON e.event_id = r.event_id
              WHERE r.relates_to = ANY($1) AND NOT e.rejected AND NOT e.soft_failed
                AND NOT EXISTS (SELECT 1 FROM events root WHERE root.event_id = r.relates_to AND root.room_id <> r.room_id)
              ORDER BY r.stream_ordering ASC",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await?;
        for r in rows {
            let parent = OwnedEventId::try_from(r.get::<String, _>(0))
                .map_err(|e| Error::Corrupt(format!("event id: {e}")))?;
            out.entry(parent).or_default().push(RelationRow {
                event_id: OwnedEventId::try_from(r.get::<String, _>(1))
                    .map_err(|e| Error::Corrupt(format!("event id: {e}")))?,
                rel_type: r.get(2),
                event_type: r.get(3),
                sender: ruma::OwnedUserId::try_from(r.get::<String, _>(4))
                    .map_err(|e| Error::Corrupt(format!("user id: {e}")))?,
                origin_server_ts: r.get(5),
                stream_ordering: r.get(6),
                state_group: r.get(7),
                depth: r.get(8),
            });
        }
        Ok(out)
    }

    async fn relation_summary(&self, event_id: &EventId) -> Result<Vec<RelationRow>> {
        let rows = sqlx::query(
            "SELECT r.event_id, r.rel_type, r.event_type, r.sender, r.origin_server_ts, r.stream_ordering, e.state_group, e.depth
               FROM event_relations r JOIN events e ON e.event_id = r.event_id
              WHERE r.relates_to = $1 AND NOT e.rejected AND NOT e.soft_failed
                AND NOT EXISTS (SELECT 1 FROM events root WHERE root.event_id = r.relates_to AND root.room_id <> r.room_id)
              ORDER BY r.stream_ordering ASC",
        )
        .bind(event_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                Ok(RelationRow {
                    event_id: OwnedEventId::try_from(r.get::<String, _>(0))
                        .map_err(|e| Error::Corrupt(format!("event id: {e}")))?,
                    rel_type: r.get(1),
                    event_type: r.get(2),
                    sender: ruma::OwnedUserId::try_from(r.get::<String, _>(3))
                        .map_err(|e| Error::Corrupt(format!("user id: {e}")))?,
                    origin_server_ts: r.get(4),
                    stream_ordering: r.get(5),
                    state_group: r.get(6),
                    depth: r.get(7),
                })
            })
            .collect()
    }

    async fn annotation_keys(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        event_type: &str,
        sender: &UserId,
    ) -> Result<Vec<String>> {
        // The row of a redacted event is gone.
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT e.json FROM event_relations r JOIN events e ON e.event_id = r.event_id
              WHERE r.relates_to = $1 AND r.rel_type = 'm.annotation'
                AND r.room_id = $2 AND r.event_type = $3 AND r.sender = $4
                AND NOT e.rejected AND NOT e.soft_failed
              ORDER BY r.stream_ordering DESC LIMIT $5",
        )
        .bind(event_id.as_str())
        .bind(room_id.as_str())
        .bind(event_type)
        .bind(sender.as_str())
        .bind(ANNOTATIONS_READ)
        .fetch_all(&self.pool)
        .await?;
        Ok(annotation_keys_in(&events))
    }

    async fn threads(
        &self,
        room_id: &RoomId,
        participant: Option<&UserId>,
        before: Option<StreamOrdering>,
        limit: usize,
    ) -> Result<Vec<ThreadSummary>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = sqlx::query(
            "SELECT r.relates_to, MAX(r.stream_ordering) AS latest
               FROM event_relations r JOIN events root ON root.event_id = r.relates_to AND root.room_id = r.room_id
               JOIN events reply ON reply.event_id = r.event_id
              WHERE r.room_id = $1 AND r.rel_type = 'm.thread' AND NOT reply.rejected AND NOT reply.soft_failed
                AND NOT root.rejected AND NOT root.soft_failed
              GROUP BY r.relates_to
             HAVING ($2::bigint IS NULL OR MAX(r.stream_ordering) < $2)
                AND ($3::text IS NULL OR MAX(root.sender) = $3
                     OR bool_or(r.sender = $3))
              ORDER BY latest DESC LIMIT $4",
        )
        .bind(room_id.as_str())
        .bind(before)
        .bind(participant.map(UserId::as_str))
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let root_id = OwnedEventId::try_from(r.get::<String, _>(0))
                .map_err(|e| Error::Corrupt(format!("event id: {e}")))?;
            if let Some(root) = self.get_event(&root_id).await? {
                out.push(ThreadSummary {
                    root,
                    latest_stream_ordering: r.get(1),
                });
            }
        }
        Ok(out)
    }

    async fn search_events(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<(Vec<SearchHit>, usize)> {
        if room_ids.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let SearchQuery {
            term,
            mode,
            min_length,
            order_recent,
            offset,
            limit,
            counted,
            filter,
        } = *query;
        // Substring terms: whitespace-separated, quoted phrases kept whole, short ones dropped.
        let patterns: Vec<String> = match mode {
            SearchMode::Word => Vec::new(),
            SearchMode::Substring | SearchMode::Both => substring_terms(term, min_length)
                .into_iter()
                .take(8)
                .map(|t| format!("%{}%", like_escape(&t)))
                .collect(),
        };
        // No words (`net.oele.search_without_words`): no condition on the text, only the filter,
        // newest first. The API lets this through only with a filter that narrows the results.
        let without_words = term.trim().is_empty();
        let patterns = if without_words { Vec::new() } else { patterns };
        let word = !without_words
            && match mode {
                SearchMode::Substring => false,
                SearchMode::Word | SearchMode::Both => true,
            };
        if !without_words && !word && patterns.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let mut args = SearchArgs::default();
        let mut conds = vec![
            format!("s.room_id = ANY({})", args.texts(strings(room_ids))),
            // Only what the timeline shows: state that came along with a join can not be opened.
            "NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier".to_owned(),
            // The text of an edit is that of its message, and goes with it.
            "NOT EXISTS (SELECT 1 FROM event_relations edit
                           JOIN events edited ON edited.event_id = edit.relates_to
                          WHERE edit.event_id = e.event_id AND edit.rel_type = 'm.replace'
                            AND edited.original_json IS NOT NULL
                            AND edited.room_id = e.room_id AND edited.sender = e.sender)"
                .to_owned(),
        ];
        let mut matching: Vec<String> = Vec::new();
        let mut rank = "0::real".to_owned();
        if word {
            let t = args.text(term);
            matching.push(format!("s.vector @@ websearch_to_tsquery('english', {t})"));
            rank = format!("ts_rank(s.vector, websearch_to_tsquery('english', {t}))");
        }
        if !patterns.is_empty() {
            let subs: Vec<String> = patterns
                .iter()
                .map(|p| format!("s.value ILIKE {} ESCAPE '\\'", args.text(p)))
                .collect();
            matching.push(format!("({})", subs.join(" AND ")));
        }
        if !matching.is_empty() {
            conds.push(format!("({})", matching.join(" OR ")));
        }
        if let Some(types) = &filter.key_types {
            conds.push(format!("e.event_type = ANY({})", args.texts(types.clone())));
        }
        // The filters are conditions of the query, before ORDER BY, OFFSET and LIMIT, so the
        // count, the pages and the next batch all describe the filtered set.
        if let Some(senders) = &filter.senders {
            conds.push(format!("e.sender = ANY({})", args.texts(senders.clone())));
        }
        if !filter.not_senders.is_empty() {
            conds.push(format!(
                "NOT (e.sender = ANY({}))",
                args.texts(filter.not_senders.clone())
            ));
        }
        if !filter.ignored.is_empty() {
            conds.push(format!(
                "NOT (e.state_key IS NULL AND e.sender = ANY({}))",
                args.texts(filter.ignored.clone())
            ));
        }
        if !filter.erased.is_empty() {
            let texts = |of: fn(&ErasedSender) -> String| filter.erased.iter().map(of).collect();
            conds.push(format!(
                "NOT EXISTS (SELECT 1 FROM unnest({}::text[], {}::text[], {}::text[]::bigint[],
                        {}::text[]::bigint[]) AS x(room, sender, at, ts)
                     WHERE x.room = e.room_id AND x.sender = e.sender AND {})",
                args.texts(texts(|x| x.room.clone())),
                args.texts(texts(|x| x.sender.clone())),
                args.texts(texts(|x| x.at.to_string())),
                args.texts(texts(|x| x.ts.to_string())),
                SENT_BEFORE_ERASURE
            ));
        }
        if !filter.parts.is_empty() {
            let texts = |of: fn(&RoomPart) -> String| filter.parts.iter().map(of).collect();
            conds.push(format!(
                "NOT EXISTS (SELECT 1 FROM unnest({}::text[], {}::text[]::bigint[],
                        {}::text[]::bigint[]) AS x(room, since, until)
                     WHERE x.room = e.room_id
                       AND e.stream_ordering NOT BETWEEN x.since AND x.until)",
                args.texts(texts(|x| x.room.clone())),
                args.texts(texts(|x| x.first.to_string())),
                args.texts(texts(|x| x.last.to_string())),
            ));
        }
        if let Some(seen) = &filter.seen {
            let at: Vec<String> = seen.at.iter().map(ToString::to_string).collect();
            conds.push(format!(
                "(NOT (s.room_id = ANY({})) OR e.stream_ordering = ANY({}::text[]::bigint[]))",
                args.texts(strings(&seen.rooms)),
                args.texts(at),
            ));
        }
        if let Some(types) = &filter.types {
            conds.push(format!("e.event_type = ANY({})", args.texts(types.clone())));
        }
        if !filter.not_types.is_empty() {
            conds.push(format!(
                "NOT (e.event_type = ANY({}))",
                args.texts(filter.not_types.clone())
            ));
        }
        if let Some(after) = filter.after {
            conds.push(format!("s.origin_server_ts >= {}", args.int(after)));
        }
        if let Some(before) = filter.before {
            conds.push(format!("s.origin_server_ts < {}", args.int(before)));
        }
        // Content filters read the event's content once per candidate row. An edit counts with
        // its `m.new_content` (its msgtype and body), as the message it shows. jsonb refuses the
        // escape `\u0000`, which a remote event may carry (tracker issue 67); `\ufffd` takes its
        // place: as long, also starting with the backslash, so the JSON stays valid even after
        // an escaped backslash.
        let content_filters = filter.contains_url.is_some()
            || filter.msgtypes.is_some()
            || filter.contains_link.is_some();
        let lateral = if content_filters {
            "CROSS JOIN LATERAL (SELECT c, CASE WHEN c -> 'm.relates_to' ->> 'rel_type' = 'm.replace'
                                     AND jsonb_typeof(c -> 'm.new_content') = 'object'
                                    THEN c -> 'm.new_content' ELSE c END AS shown
                                  FROM (SELECT replace(e.json, '\\u0000', '\\ufffd')::jsonb -> 'content' AS c) x) j"
        } else {
            ""
        };
        if let Some(want) = filter.contains_url {
            let has = "jsonb_typeof(j.c) = 'object' AND j.c ? 'url'";
            conds.push(if want {
                format!("({has})")
            } else {
                format!("NOT COALESCE({has}, false)")
            });
        }
        if let Some(msgtypes) = &filter.msgtypes {
            conds.push(format!(
                "e.event_type = 'm.room.message' AND j.shown ->> 'msgtype' = ANY({})",
                args.texts(msgtypes.clone())
            ));
        }
        if let Some(want) = filter.contains_link {
            let has = format!(
                "COALESCE(j.shown ->> 'body' ~ {}, false)",
                args.text(LINK_PATTERN)
            );
            conds.push(if want { has } else { format!("NOT {has}") });
        }
        let where_clause = conds.join(" AND ");
        let count: i64 = if counted {
            let count_sql = format!(
                "SELECT COUNT(*) FROM event_search s JOIN events e ON e.event_id = s.event_id {lateral}
                  WHERE {where_clause}"
            );
            args.bind(sqlx::query(sqlx::AssertSqlSafe(count_sql)))
                .fetch_one(&self.pool)
                .await?
                .get(0)
        } else {
            0
        };
        // The place is that of the event: the index can have the one from before it got its own.
        let order = if order_recent || without_words {
            "s.origin_server_ts DESC, e.stream_ordering DESC"
        } else {
            "rank DESC, e.stream_ordering DESC"
        };
        let off = args.int(i64::try_from(offset).unwrap_or(i64::MAX));
        let lim = args.int(i64::try_from(limit).unwrap_or(i64::MAX));
        let sql = format!(
            "SELECT {EVENT_COLUMNS}, {rank} AS rank
               FROM event_search s JOIN events e ON e.event_id = s.event_id
               JOIN rooms r ON r.room_id = e.room_id {lateral}
              WHERE {where_clause}
              ORDER BY {order} OFFSET {off} LIMIT {lim}"
        );
        let rows = args
            .bind(sqlx::query(sqlx::AssertSqlSafe(sql)))
            .fetch_all(&self.pool)
            .await?;
        let mut hits = Vec::with_capacity(rows.len());
        for row in rows {
            let rank: f32 = row.get("rank");
            let ev = StoredEvent::try_from(EventRow::from_row(&row)?)?;
            hits.push(SearchHit {
                event: ev,
                rank: f64::from(rank),
            });
        }
        Ok((hits, usize::try_from(count).unwrap_or(0)))
    }

    fn set_search_plaintext(&self, enabled: bool) {
        self.search_plaintext
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    async fn search_backfill_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<(usize, Option<i64>)> {
        // The events are locked until their texts are stored: one that is redacted meanwhile
        // would keep its text in the index.
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            "SELECT e.event_id, e.room_id, e.stream_ordering, e.origin_server_ts, e.json
               FROM events e LEFT JOIN event_search s ON s.event_id = e.event_id
              WHERE e.stream_ordering > $1 AND NOT e.rejected
                AND e.event_type IN ('m.room.message', 'm.room.name', 'm.room.topic')
                AND (s.event_id IS NULL OR s.value IS NULL)
              ORDER BY e.stream_ordering LIMIT $2 FOR SHARE OF e",
        )
        .bind(after)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await?;
        let Some(last) = rows.last() else {
            return Ok((0, None));
        };
        let last_so: i64 = last.get("stream_ordering");
        let (mut ids, mut room_ids, mut sos, mut tss, mut texts) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for r in &rows {
            let json: String = r.get("json");
            let Some(text) = search_text_of_json(&json) else {
                continue;
            };
            ids.push(r.get::<String, _>("event_id"));
            room_ids.push(r.get::<String, _>("room_id"));
            sos.push(r.get::<i64, _>("stream_ordering"));
            tss.push(r.get::<i64, _>("origin_server_ts"));
            texts.push(text);
        }
        if ids.is_empty() {
            return Ok((0, Some(last_so)));
        }
        // NUL cannot be stored in text; the vector and the text both skip it.
        let written = sqlx::query(
            "INSERT INTO event_search (event_id, room_id, stream_ordering, origin_server_ts, vector, value)
             SELECT id, room, so, ts, to_tsvector('english', txt), txt
               FROM UNNEST($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::text[]) AS u(id, room, so, ts, txt)
             ON CONFLICT (event_id) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(&ids)
        .bind(&room_ids)
        .bind(&sos)
        .bind(&tss)
        .bind(&texts)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok((usize::try_from(written).unwrap_or(0), Some(last_so)))
    }

    async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()> {
        let mut tx = self.begin().await?;
        let Some(row) = sqlx::query("SELECT json FROM events WHERE event_id = $1 FOR UPDATE")
            .bind(event_id.as_str())
            .fetch_optional(&mut *tx)
            .await?
        else {
            return Ok(());
        };
        let json: &str = row.get("json");
        if let Some(json) =
            crate::types::with_event_signature(json, event_id, server, key_id, signature)?
        {
            sqlx::query("UPDATE events SET json = $2 WHERE event_id = $1")
                .bind(event_id.as_str())
                .bind(json)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn de_outlier(&self, event_id: &EventId, state_group: i64) -> Result<()> {
        sqlx::query("UPDATE events SET outlier = FALSE, state_group = $2 WHERE event_id = $1")
            .bind(event_id.as_str())
            .bind(state_group)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn forward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query("SELECT event_id FROM forward_extremities WHERE room_id = $1")
            .bind(room_id.as_str())
            .fetch_all(&self.pool)
            .await?;
        Ok(ids_from_rows(rows))
    }

    async fn set_forward_extremities(
        &self,
        room_id: &RoomId,
        event_ids: &[OwnedEventId],
    ) -> Result<()> {
        let mut tx = self.begin().await?;
        set_forward_extremities(&mut tx, room_id, event_ids).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn missing_prev_events(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query("SELECT DISTINCT event_id FROM missing_events WHERE room_id = $1")
            .bind(room_id.as_str())
            .fetch_all(&self.pool)
            .await?;
        Ok(ids_from_rows(rows))
    }

    async fn newest_gap(
        &self,
        room_id: &RoomId,
        after: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Option<StreamOrdering>> {
        let row = sqlx::query(
            "SELECT MAX(e.stream_ordering) FROM event_edges g
               JOIN events e ON e.event_id = g.event_id
               LEFT JOIN events p ON p.event_id = g.prev_event_id
              WHERE e.room_id = $1 AND e.stream_ordering > $2 AND e.stream_ordering <= $3
                AND NOT e.outlier AND NOT e.rejected
                -- A redaction may be held back because its target lies in the gap.
                AND (NOT e.soft_failed OR EXISTS (SELECT 1 FROM waiting_redactions w WHERE w.event_id = e.event_id))
                AND (p.event_id IS NULL OR p.outlier)",
        )
        .bind(room_id.as_str())
        .bind(after)
        .bind(upto)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<Option<i64>, _>(0))
    }

    async fn backfill_points(&self, room_id: &RoomId, limit: usize) -> Result<Vec<OwnedEventId>> {
        // Two kinds of gap: a prev event of the timeline that we lack, and one that we hold
        // only as an outlier, part of the room's state from a join. The second is the usual
        // case right after joining a room whose newest event was a state event; without it
        // the joiner got no history at all (tracker #155). Backfill from there turns the
        // outliers into history. The partial index on state events that are outliers finds
        // a room's few without going through its timeline.
        // What an event names that was refused is a gap as well, and what a message names that
        // is an outlier because it could not be checked.
        let rows = sqlx::query(
            "SELECT event_id FROM (
                SELECT m.event_id, e.stream_ordering FROM missing_events m
                JOIN events e ON e.event_id = m.referenced_by
                WHERE m.room_id = $1 AND (NOT e.outlier OR e.state_key IS NULL)
                UNION ALL
                SELECT o.event_id, e.stream_ordering FROM events o
                JOIN event_edges ed ON ed.prev_event_id = o.event_id
                JOIN events e ON e.event_id = ed.event_id
                WHERE o.room_id = $1 AND o.state_key IS NOT NULL AND o.outlier
                  AND (NOT e.outlier OR e.state_key IS NULL)
             ) gaps GROUP BY event_id ORDER BY MIN(stream_ordering) LIMIT $2",
        )
        .bind(room_id.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn backward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT m.referenced_by FROM missing_events m JOIN events e ON e.event_id = m.referenced_by
             WHERE m.room_id = $1 AND NOT e.outlier",
        )
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn auth_chain(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        // Each step looked up by index from the events found in the one before: as a plain
        // recursive join the planner at times hashes all of event_auth on every step, which made
        // this take seconds in large rooms (tracker #128). `OFFSET 0` keeps the lookup per row;
        // the start set (a room's state, thousands for /state) is planned for the array it is
        // given rather than by a generic prepared plan.
        let rows = sqlx::query(
            "WITH RECURSIVE chain(auth_event_id) AS (
                SELECT auth_event_id FROM event_auth WHERE event_id = ANY($1)
                UNION
                SELECT ea.auth_event_id
                FROM chain c CROSS JOIN LATERAL (
                    SELECT auth_event_id FROM event_auth
                    WHERE event_id = c.auth_event_id OFFSET 0
                ) ea
             ) SELECT auth_event_id FROM chain",
        )
        .bind(strings(event_ids))
        .persistent(false)
        .fetch_all(&self.pool)
        .await?;
        Ok(ids_from_rows(rows))
    }

    async fn auth_subgraph(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedEventId)>> {
        // The links are what the recursion collects, each step looked up by index from the
        // links found in the one before (`OFFSET 0` keeps the planner from turning that into
        // a hash join over the whole table, which it otherwise does at times: the size of
        // a recursion is a guess to it).
        let query = sqlx::query(
            "WITH RECURSIVE below(event_id, auth_event_id) AS (
                SELECT event_id, auth_event_id FROM event_auth WHERE event_id = ANY($1)
                UNION
                SELECT ea.event_id, ea.auth_event_id
                FROM below b CROSS JOIN LATERAL (
                    SELECT event_id, auth_event_id FROM event_auth
                    WHERE event_id = b.auth_event_id OFFSET 0
                ) ea
             ) SELECT event_id, auth_event_id FROM below",
        )
        .bind(strings(event_ids));
        let started = Instant::now();
        let mut connection = self.pool.acquire().await?;
        let acquired = Instant::now();
        let rows = query.fetch_all(&mut *connection).await?;
        let finished = Instant::now();
        drop(connection);
        if finished.duration_since(started) >= Duration::from_secs(1) {
            let millis =
                |duration: Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
            tracing::info!(
                seed_count = event_ids.len(),
                edge_count = rows.len(),
                acquire_ms = millis(acquired.duration_since(started)),
                fetch_ms = millis(finished.duration_since(acquired)),
                "slow auth subgraph read"
            );
        }
        Ok(links_from_rows(rows))
    }

    async fn auth_events_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        // Given the events of a room's state, thousands, so it is planned for the array it
        // is given (`persistent(false)`): a generic plan, which a prepared statement switches
        // to after a few runs, can neither hash a long array nor tell its length.
        let rows =
            sqlx::query("SELECT DISTINCT auth_event_id FROM event_auth WHERE event_id = ANY($1)")
                .bind(strings(event_ids))
                .persistent(false)
                .fetch_all(&self.pool)
                .await?;
        Ok(ids_from_rows(rows))
    }

    async fn auth_citers(
        &self,
        event_ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> Result<Vec<AuthCiter>> {
        // The links are read up to the limit first, and only those citers looked up: a much
        // cited event (one every message cites) costs no more than the limit.
        let rows = sqlx::query(
            "SELECT s.event_id, s.auth_event_id,
                    EXISTS (SELECT 1 FROM event_auth c WHERE c.auth_event_id = s.event_id)
             FROM (SELECT event_id, auth_event_id FROM event_auth
                   WHERE auth_event_id = ANY($1) LIMIT $2) s",
        )
        .bind(strings(event_ids))
        .bind(i64::try_from(scan_limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let citer = OwnedEventId::try_from(row.get::<String, _>(0)).ok()?;
                let cited = OwnedEventId::try_from(row.get::<String, _>(1)).ok()?;
                Some(AuthCiter {
                    citer,
                    cited,
                    citer_is_cited: row.get(2),
                })
            })
            .collect())
    }

    async fn backfill_from(
        &self,
        room_id: &RoomId,
        latest: &[OwnedEventId],
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "WITH RECURSIVE walk AS (
                SELECT event_id, 0 AS dist FROM events WHERE event_id = ANY($1) AND room_id = $2
                UNION
                SELECT ee.prev_event_id, w.dist + 1 FROM event_edges ee JOIN walk w ON ee.event_id = w.event_id
                WHERE w.dist < $3
             )
             SELECT {EVENT_COLUMNS} FROM (SELECT event_id, MIN(dist) AS dist FROM walk GROUP BY event_id) w
             JOIN events e ON e.event_id = w.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE NOT e.outlier AND e.room_id = $2
             ORDER BY w.dist ASC, COALESCE(e.topo, e.depth) DESC, e.stream_ordering DESC LIMIT $3"
        )))
        .bind(strings(latest))
        .bind(room_id.as_str())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn missing_events_between(
        &self,
        room_id: &RoomId,
        earliest: &[OwnedEventId],
        latest: &[OwnedEventId],
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        // Walk back from `latest` (exclusive) without crossing `earliest`, breadth-first as the
        // spec defines it: the `limit` events nearest to `latest` (fewest steps; the newest
        // first among equals), so the prev events the caller lacks are the last to be cut
        // (tracker #86). The caller of this function orders them oldest first for the answer.
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "WITH RECURSIVE walk AS (
                SELECT ee.prev_event_id AS event_id, 1 AS dist FROM event_edges ee WHERE ee.event_id = ANY($1)
                UNION
                SELECT ee.prev_event_id, w.dist + 1 FROM event_edges ee JOIN walk w ON ee.event_id = w.event_id
                WHERE w.dist < $4 AND NOT (w.event_id = ANY($2))
             )
             SELECT {EVENT_COLUMNS} FROM (SELECT event_id, MIN(dist) AS dist FROM walk GROUP BY event_id) w
             JOIN events e ON e.event_id = w.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE e.room_id = $3 AND NOT (e.event_id = ANY($2)) AND e.depth >= $5 AND NOT e.outlier
             ORDER BY w.dist ASC, COALESCE(e.topo, e.depth) DESC, e.stream_ordering DESC LIMIT $4"
        )))
        .bind(strings(latest))
        .bind(strings(earliest))
        .bind(room_id.as_str())
        .bind(limit)
        .bind(min_depth)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn room_events_in_range(
        &self,
        room_id: &RoomId,
        from: StreamOrdering,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let sql = match direction {
            Direction::Forwards => format!(
                "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
                 WHERE e.room_id = $1 AND e.stream_ordering > $2 AND ($3::bigint IS NULL OR e.stream_ordering <= $3)
                   AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                 ORDER BY e.stream_ordering ASC LIMIT $4"
            ),
            Direction::Backwards => format!(
                "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
                 WHERE e.room_id = $1 AND e.stream_ordering < $2 AND ($3::bigint IS NULL OR e.stream_ordering >= $3)
                   AND NOT e.rejected AND NOT e.outlier AND NOT e.soft_failed
                 ORDER BY e.stream_ordering DESC LIMIT $4"
            ),
        };
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(room_id.as_str())
            .bind(from)
            .bind(to)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn room_events_topological(
        &self,
        room_id: &RoomId,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        // Candidates from both indexed orders, the newest by depth and the newest to arrive, then
        // the newest of them by the local order (tracker #99): events that a server built on top
        // of the room with a reset (too low) depth arrived last and come first; a fork's state
        // event that arrived late keeps its low place.
        let sql = format!(
            "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
             WHERE e.event_id IN (
                (SELECT event_id FROM events
                  WHERE room_id = $1 AND stream_ordering <= $2 AND NOT rejected AND NOT outlier AND NOT soft_failed
                  ORDER BY depth DESC, stream_ordering DESC LIMIT $3)
                UNION
                (SELECT event_id FROM events
                  WHERE room_id = $1 AND stream_ordering <= $2 AND NOT rejected AND NOT outlier AND NOT soft_failed
                  ORDER BY stream_ordering DESC LIMIT $3))
             ORDER BY COALESCE(e.topo, e.depth) DESC, e.stream_ordering DESC LIMIT $3"
        );
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(room_id.as_str())
            .bind(upto)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn max_stream_ordering(&self) -> Result<StreamOrdering> {
        let row = sqlx::query("SELECT COALESCE(MAX(stream_ordering), 0) FROM events")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn rooms_with_events_in_range(
        &self,
        room_ids: &[OwnedRoomId],
        from: StreamOrdering,
        to: StreamOrdering,
    ) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT room_id FROM events WHERE room_id = ANY($1) AND stream_ordering > $2 AND stream_ordering <= $3",
        )
        .bind(strings(room_ids))
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(
            rows.into_iter().map(|r| r.get::<String, _>(0)).collect(),
        ))
    }

    async fn stream_to_topological(
        &self,
        event_id: &EventId,
    ) -> Result<Option<(i64, StreamOrdering)>> {
        let row = sqlx::query("SELECT depth, stream_ordering FROM events WHERE event_id = $1")
            .bind(event_id.as_str())
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| (r.get::<i64, _>(0), r.get::<i64, _>(1))))
    }
}

impl From<ruma::IdParseError> for Error {
    fn from(e: ruma::IdParseError) -> Self {
        Error::Corrupt(e.to_string())
    }
}

#[cfg(test)]
mod search_tests {
    use super::*;

    #[test]
    fn terms_and_escaping() {
        assert_eq!(
            substring_terms("foo \"bar baz\" qu x", 3),
            vec!["foo".to_owned(), "bar baz".to_owned()]
        );
        assert_eq!(substring_terms("  ", 3), Vec::<String>::new());
        // Words of one or two characters, in the scripts that have them.
        for term in ["北京", "猫", "ねこ", "서울", "ปี"] {
            assert_eq!(substring_terms(&format!("{term} qu"), 3), [term]);
        }
        assert_eq!(like_escape("50%_a\\b"), "50\\%\\_a\\\\b");
    }
}
