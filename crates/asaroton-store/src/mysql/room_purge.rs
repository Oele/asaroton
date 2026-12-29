//! Deletion of old history, and of a room: gone in one transaction, and the rest of it in parts.

use futures::TryStreamExt;
use ruma::{OwnedRoomId, RoomId};
use sqlx::{MySql, Transaction, types::Json};

use super::{MySqlStore, federation::delete_deliveries, streams};
use crate::{
    OldHistory, Result, RoomRemains, StreamOrdering, SyncStream, parse_ids, redactions::redacted_by,
};

mod outbox;

// The caller holds the event stream and the room row until commit. This set
// stays fixed across statements without a connection-scoped temporary table.
const SELECTED: &str = "e.room_pk=? AND e.stream_ordering > ? AND e.stream_ordering < ?
    AND GREATEST(e.origin_server_ts, e.received_ts) < ?
    AND (? IS NULL OR SUBSTRING(e.sender, LOCATE(':', e.sender)+1) <> CAST(? AS BINARY))
    AND e.state_key IS NULL AND NOT EXISTS (
        SELECT 1 FROM forward_extremities f WHERE f.room_pk=e.room_pk AND f.event_pk=e.id)";

impl MySqlStore {
    pub async fn old_history_end(
        &self,
        room: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>> {
        let identity = room.as_str().as_bytes();
        let pk: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        )
        .bind(identity)
        .bind(identity)
        .fetch_optional(&self.pool)
        .await?;
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT MAX(part.stream_ordering) FROM (SELECT e.stream_ordering FROM events e
              WHERE {SELECTED} ORDER BY e.stream_ordering LIMIT ?) part"
        )))
        .bind(pk)
        .bind(old.after)
        .bind(old.before)
        .bind(old.older_than)
        .bind(old.preserve_server)
        .bind(old.preserve_server)
        .bind(events)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn purge_history(&self, room: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        let mut tx = self.pool.begin().await?;
        let identity = room.as_str().as_bytes();
        streams::lock(&mut tx, SyncStream::Events).await?;
        let pk: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=? FOR UPDATE",
        )
        .bind(identity)
        .bind(identity)
        .fetch_optional(&mut *tx)
        .await?;
        streams::lock(&mut tx, SyncStream::Receipts).await?;
        streams::lock(&mut tx, SyncStream::ThreadSubscriptions).await?;
        outbox::prune(&mut tx, room, pk, Some(old)).await?;
        for statement in [
            "DELETE a FROM events_awaiting_auth a
             JOIN events e ON a.event_hash=e.event_hash AND a.event_id=e.event_id
             JOIN rooms k ON k.id=e.room_pk AND k.room_hash=a.room_hash AND k.room_id=a.room_id",
            "DELETE q FROM federation_outbox q JOIN events e ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id",
            "DELETE t FROM event_txn_ids t JOIN events e ON t.event_hash=e.event_hash AND t.event_id=e.event_id",
            "DELETE d FROM event_delay_ids d JOIN events e ON d.event_hash=e.event_hash AND d.event_id=e.event_id",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("{statement} WHERE {SELECTED}")))
                .bind(pk)
                .bind(old.after)
                .bind(old.before)
                .bind(old.older_than)
                .bind(old.preserve_server)
                .bind(old.preserve_server)
                .execute(&mut *tx)
                .await?;
        }
        for statement in [
            format!(
                "DELETE r FROM receipts r WHERE r.room_hash=UNHEX(SHA2(?,256))
                 AND r.room_id=? AND EXISTS (SELECT 1 FROM events e WHERE {SELECTED}
                 AND (e.event_id=r.event_id OR e.event_id=r.thread_id))"
            ),
            format!(
                "DELETE t FROM thread_subscriptions t JOIN events e
                 ON t.root_hash=e.event_hash AND t.thread_root=e.event_id
                 WHERE t.room_hash=UNHEX(SHA2(?,256)) AND t.room_id=? AND {SELECTED}"
            ),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(identity)
                .bind(identity)
                .bind(pk)
                .bind(old.after)
                .bind(old.before)
                .bind(old.older_than)
                .bind(old.preserve_server)
                .bind(old.preserve_server)
                .execute(&mut *tx)
                .await?;
        }
        // Pairs of a redaction and the event it redacted.
        let mut redacted = Vec::new();
        {
            let mut rows = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
                "SELECT CONVERT(e.event_id USING utf8mb4), e.json FROM events e
                  WHERE e.original_json IS NOT NULL AND {SELECTED}"
            )))
            .bind(pk)
            .bind(old.after)
            .bind(old.before)
            .bind(old.older_than)
            .bind(old.preserve_server)
            .bind(old.preserve_server)
            .fetch(&mut *tx);
            while let Some((event, json)) = rows.try_next().await? {
                redacted.extend(redacted_by(&json).map(|redaction| (redaction, event)));
            }
        }
        // Outgoing prev/auth edges, missing predecessor records and extremities
        // all reference an event surrogate and cascade on its deletion.
        let count = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE e FROM events e WHERE {SELECTED}"
        )))
        .bind(pk)
        .bind(old.after)
        .bind(old.before)
        .bind(old.older_than)
        .bind(old.preserve_server)
        .bind(old.preserve_server)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        // The redactions that are still here wait for their events again.
        if !redacted.is_empty() {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_pk,redacts,reach)
                 SELECT e.id, CAST(gone.redacted AS BINARY), 'room'
                   FROM JSON_TABLE(?, '$[*]' COLUMNS (
                        redaction LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                        redacted LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]')) gone
                   JOIN events e ON e.event_hash=UNHEX(SHA2(CAST(gone.redaction AS BINARY),256))
                    AND e.event_id=CAST(gone.redaction AS BINARY)
                  WHERE e.room_pk=? AND NOT e.rejected
                 ON DUPLICATE KEY UPDATE event_pk=waiting_redactions.event_pk",
            )
            .bind(Json(redacted))
            .bind(pk)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(count)
    }

    pub async fn remove_room(&self, room: &RoomId) -> Result<()> {
        let noted = self.state_changes.write_all(room);
        let mut tx = self.pool.begin().await?;
        let identity = room.as_str().as_bytes();
        streams::lock(&mut tx, SyncStream::Events).await?;
        let pk: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=? FOR UPDATE",
        )
        .bind(identity)
        .bind(identity)
        .fetch_optional(&mut *tx)
        .await?;
        streams::lock(&mut tx, SyncStream::AccountData).await?;
        streams::lock(&mut tx, SyncStream::Receipts).await?;
        streams::lock(&mut tx, SyncStream::ThreadSubscriptions).await?;
        outbox::prune(&mut tx, room, pk, None).await?;
        if let Some(pk) = pk {
            outbox::keep_events(&mut tx, pk).await?;
            keep_leaves(&mut tx, pk).await?;
            // The rest of what belongs to the room and its events is only found by way of this row
            // in `rooms`, and is for `remove_room_part`.
            for stmt in [
                "INSERT INTO deleted_rooms (room_pk,room_id) SELECT id,room_id FROM rooms WHERE id=?",
                "DELETE m FROM room_memberships m
                   JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id
                  WHERE m.room_pk=?",
                "DELETE FROM rooms WHERE id=?",
            ] {
                sqlx::query(stmt).bind(pk).execute(&mut *tx).await?;
            }
        }
        // Remote invites, aliases, receipts and scoped account data can exist before
        // the local server learns the room; these use the complete protocol ID.
        for stmt in [
            "DELETE FROM events_awaiting_auth WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
            "DELETE FROM held_bans WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
            "DELETE FROM invite_state WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
            "DELETE FROM room_aliases WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
            "DELETE FROM thread_subscriptions WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
            "DELETE FROM receipts WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        ] {
            sqlx::query(stmt)
                .bind(identity)
                .bind(identity)
                .execute(&mut *tx)
                .await?;
        }
        // No index has the room. Looked up without a lock on the account data of everybody.
        let settings: Vec<i64> =
            sqlx::query_scalar("SELECT stream_id FROM account_data WHERE room_id=?")
                .bind(identity)
                .fetch_all(&mut *tx)
                .await?;
        by_ids(
            &mut tx,
            "DELETE a FROM {part} STRAIGHT_JOIN account_data a FORCE INDEX (PRIMARY) ON a.stream_id=part.id",
            &settings,
        )
        .await?;
        tx.commit().await?;
        noted.done(0);
        Ok(())
    }

    pub async fn remove_room_part(
        &self,
        room: &RoomId,
        at: RoomRemains,
        events: i64,
    ) -> Result<Option<RoomRemains>> {
        // No index has the ID: locked by its number, so that another room can be deleted meanwhile.
        let marked: Option<i64> =
            sqlx::query_scalar("SELECT room_pk FROM deleted_rooms WHERE room_id=?")
                .bind(room.as_str().as_bytes())
                .fetch_optional(&self.pool)
                .await?;
        let mut tx = self.pool.begin().await?;
        // Somebody else may have taken the last of it away, and then the room can be here again.
        let still: Option<i64> =
            sqlx::query_scalar("SELECT room_pk FROM deleted_rooms WHERE room_pk=? FOR UPDATE")
                .bind(marked)
                .fetch_optional(&mut *tx)
                .await?;
        let Some(pk) = still else {
            return Ok(None);
        };
        // Each step takes away what the rows of the next are referred to by. The rows are found
        // without a lock, so that who writes in another room does not wait for the space next to
        // them.
        let next = match at {
            RoomRemains::Members => {
                let mut more = false;
                for stmt in [
                    "DELETE FROM room_memberships WHERE room_pk=? LIMIT ?",
                    "DELETE FROM current_state_events WHERE room_pk=? LIMIT ?",
                ] {
                    let gone = sqlx::query(stmt)
                        .bind(pk)
                        .bind(events)
                        .execute(&mut *tx)
                        .await?;
                    more |= i64::try_from(gone.rows_affected()).unwrap_or(i64::MAX) >= events;
                }
                Some(if more { at } else { RoomRemains::State(0) })
            }
            RoomRemains::State(after) => {
                let groups: Vec<i64> = sqlx::query_scalar(
                    "SELECT id FROM state_groups WHERE room_pk=? AND id>? ORDER BY id LIMIT ?",
                )
                .bind(pk)
                .bind(after)
                .bind(events)
                .fetch_all(&mut *tx)
                .await?;
                // One group can hold the state of a room with very many members.
                let most = events.saturating_mul(10);
                let gone = by_ids(
                    &mut tx,
                    &format!(
                        "DELETE s FROM (SELECT g.state_group,g.event_pk
                                  FROM {{part}} STRAIGHT_JOIN state_groups_state g FORCE INDEX (PRIMARY)
                                    ON g.state_group=part.id LIMIT {most}) taken
                           STRAIGHT_JOIN state_groups_state s FORCE INDEX (PRIMARY)
                             ON s.state_group=taken.state_group AND s.event_pk=taken.event_pk"
                    ),
                    &groups,
                )
                .await?;
                // InnoDB enforces the self-reference on each row that goes.
                by_ids(
                    &mut tx,
                    "UPDATE {part} STRAIGHT_JOIN state_groups g FORCE INDEX (PRIMARY) ON g.id=part.id
                        SET g.prev_group=NULL",
                    &groups,
                )
                .await?;
                Some(match groups.last() {
                    None => RoomRemains::Events(StreamOrdering::MIN),
                    Some(last) if gone < most => RoomRemains::State(*last),
                    Some(_) => at,
                })
            }
            RoomRemains::Events(after) => {
                let part: Vec<(i64, i64)> = sqlx::query_as(
                    "SELECT id,stream_ordering FROM events
                      WHERE room_pk=? AND stream_ordering>? ORDER BY stream_ordering LIMIT ?",
                )
                .bind(pk)
                .bind(after)
                .bind(events)
                .fetch_all(&mut *tx)
                .await?;
                let last = part.last().map(|(_, position)| *position);
                let ids: Vec<i64> = part.into_iter().map(|(id, _)| id).collect();
                for stmt in [
                    "DELETE t FROM {part} STRAIGHT_JOIN events e FORCE INDEX (PRIMARY) ON e.id=part.id
                       STRAIGHT_JOIN event_txn_ids t FORCE INDEX (mapped_event)
                         ON t.event_hash=e.event_hash AND t.event_id=e.event_id",
                    "DELETE d FROM {part} STRAIGHT_JOIN events e FORCE INDEX (PRIMARY) ON e.id=part.id
                       STRAIGHT_JOIN event_delay_ids d FORCE INDEX (sent_event)
                         ON d.event_hash=e.event_hash AND d.event_id=e.event_id",
                    // The rest goes with the event, by foreign key.
                    "DELETE e FROM {part} STRAIGHT_JOIN events e FORCE INDEX (PRIMARY) ON e.id=part.id",
                ] {
                    by_ids(&mut tx, stmt, &ids).await?;
                }
                Some(last.map_or(RoomRemains::Groups, RoomRemains::Events))
            }
            RoomRemains::Groups => {
                let groups: Vec<i64> =
                    sqlx::query_scalar("SELECT id FROM state_groups WHERE room_pk=? LIMIT ?")
                        .bind(pk)
                        .bind(events)
                        .fetch_all(&mut *tx)
                        .await?;
                by_ids(
                    &mut tx,
                    "DELETE g FROM {part} STRAIGHT_JOIN state_groups g FORCE INDEX (PRIMARY) ON g.id=part.id",
                    &groups,
                )
                .await?;
                (!groups.is_empty()).then_some(at)
            }
        };
        if next.is_none() {
            // Last: an event of the room can have been on its way to another server until now. By
            // the servers: no index begins with the room.
            let delivered = sqlx::query_as(
                "SELECT d.destination_pk, HEX(d.room_hash) FROM federation_destinations s
                   STRAIGHT_JOIN federation_delivered_rooms d FORCE INDEX (room_delivery)
                     ON d.destination_pk=s.id AND d.room_hash=UNHEX(SHA2(?,256))
                  WHERE d.room_id=?",
            )
            .bind(room.as_str().as_bytes())
            .bind(room.as_str().as_bytes())
            .fetch_all(&mut *tx)
            .await?;
            delete_deliveries(&mut *tx, delivered).await?;
            sqlx::query("DELETE FROM deleted_rooms WHERE room_pk=?")
                .bind(pk)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(next)
    }

    pub async fn room_is_leaving(&self, room: &RoomId) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM deleted_rooms WHERE room_id=?)")
                .bind(room.as_str().as_bytes())
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn rooms_left_over(&self) -> Result<Vec<OwnedRoomId>> {
        let rooms: Vec<String> =
            sqlx::query_scalar("SELECT CONVERT(room_id USING utf8mb4) FROM deleted_rooms")
                .fetch_all(&self.pool)
                .await?;
        Ok(parse_ids(rooms))
    }
}

/// Runs a statement on the rows with these numbers. It has to name the index: MySQL may think that
/// a table is small and read all of it, and then it locks the rows of every room.
pub(super) async fn by_ids(
    tx: &mut Transaction<'_, MySql>,
    statement: &str,
    ids: &[i64],
) -> Result<i64> {
    let statement = statement.replace(
        "{part}",
        "JSON_TABLE(?, '$[*]' COLUMNS (id BIGINT PATH '$')) part",
    );
    let done = sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(Json(ids))
        .execute(&mut **tx)
        .await?;
    Ok(i64::try_from(done.rows_affected()).unwrap_or(i64::MAX))
}

/// As `gone_rooms::DROP_OLD` and `gone_rooms::KEEP`.
async fn keep_leaves(tx: &mut Transaction<'_, MySql>, pk: i64) -> Result<()> {
    sqlx::query(
        "DELETE g FROM gone_rooms g JOIN rooms r ON r.room_hash=g.room_hash
          JOIN room_memberships m ON m.room_pk=r.id AND m.user_hash=g.user_hash
          WHERE r.id=?",
    )
    .bind(pk)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO gone_rooms
                (user_id,room_id,room_version,event_id,json,stream_ordering,deleted_ts)
         SELECT m.user_id,r.room_id,r.room_version,e.event_id,e.json,m.stream_ordering,?
           FROM room_memberships m JOIN rooms r ON r.id=m.room_pk
           JOIN events e ON e.id=m.event_pk
          WHERE m.room_pk=? AND NOT m.forgotten
            AND CAST(m.membership AS BINARY) IN (_binary'leave',_binary'ban')
            AND EXISTS (SELECT 1 FROM users u JOIN devices d ON d.user_pk=u.id
                         WHERE u.user_hash=m.user_hash AND u.user_id=m.user_id)",
    )
    .bind(crate::now_ts())
    .bind(pk)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
