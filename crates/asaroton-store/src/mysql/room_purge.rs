//! Atomic deletion of room history and all records owned by a purged room.

use futures::TryStreamExt;
use ruma::RoomId;
use sqlx::{MySql, Transaction, types::Json};

use super::{MySqlStore, streams};
use crate::{OldHistory, Result, StreamOrdering, SyncStream, redactions::redacted_by};

mod outbox;

// The caller holds the event stream and the room row until commit. This set
// stays fixed across statements without a connection-scoped temporary table.
const SELECTED: &str = "e.room_pk=? AND (? IS NULL OR
    (e.stream_ordering > ? AND e.stream_ordering < ? AND GREATEST(e.origin_server_ts, e.received_ts) < ? AND (? IS NULL OR SUBSTRING(e.sender, LOCATE(':', e.sender)+1) <> CAST(? AS BINARY)) AND e.state_key IS NULL AND NOT EXISTS (
        SELECT 1 FROM forward_extremities f WHERE f.room_pk=e.room_pk AND f.event_pk=e.id)))";

impl MySqlStore {
    pub async fn purge_room(&self, room: &RoomId) -> Result<()> {
        let noted = self.state_changes.write_all(room);
        self.purge_room_events(room, None).await?;
        noted.done(0);
        Ok(())
    }

    pub async fn purge_history(&self, room: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        self.purge_room_events(room, Some(old)).await
    }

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
        .bind(old.before)
        .bind(old.after)
        .bind(old.before)
        .bind(old.older_than)
        .bind(old.preserve_server)
        .bind(old.preserve_server)
        .bind(events)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Deletes the old history of a room, or without that the room.
    async fn purge_room_events(
        &self,
        room: &RoomId,
        history: Option<&OldHistory<'_>>,
    ) -> Result<u64> {
        let (after, before) = history.map(|old| (old.after, old.before)).unzip();
        let older_than = history.map(|old| old.older_than);
        let preserve_server = history.and_then(|old| old.preserve_server);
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
        if history.is_none() {
            streams::lock(&mut tx, SyncStream::AccountData).await?;
        }
        streams::lock(&mut tx, SyncStream::Receipts).await?;
        streams::lock(&mut tx, SyncStream::ThreadSubscriptions).await?;
        outbox::prune(&mut tx, room, pk, history).await?;
        if history.is_none() {
            sqlx::query(
                "UPDATE federation_outbox q JOIN events e
                    ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id
                    SET q.event_id=NULL, q.edu_type=?,
                        q.edu_json=JSON_OBJECT('edu_type',?,'content',JSON_OBJECT('pdu',e.json))
                  WHERE e.room_pk=?",
            )
            .bind(crate::KEPT_PDU.as_bytes())
            .bind(crate::KEPT_PDU)
            .bind(pk)
            .execute(&mut *tx)
            .await?;
            keep_leaves(&mut tx, pk).await?;
        }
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
                .bind(before)
                .bind(after)
                .bind(before)
                .bind(older_than)
                .bind(preserve_server)
                .bind(preserve_server)
                .execute(&mut *tx)
                .await?;
        }
        if history.is_none() {
            delete_room_records(&mut tx, identity, pk).await?;
        } else {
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
                    .bind(before)
                    .bind(after)
                    .bind(before)
                    .bind(older_than)
                    .bind(preserve_server)
                    .bind(preserve_server)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        // Pairs of a redaction and the event it redacted.
        let mut redacted = Vec::new();
        if history.is_some() {
            let mut rows = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
                "SELECT CONVERT(e.event_id USING utf8mb4), e.json FROM events e
                  WHERE e.original_json IS NOT NULL AND {SELECTED}"
            )))
            .bind(pk)
            .bind(before)
            .bind(after)
            .bind(before)
            .bind(older_than)
            .bind(preserve_server)
            .bind(preserve_server)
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
        .bind(before)
        .bind(after)
        .bind(before)
        .bind(older_than)
        .bind(preserve_server)
        .bind(preserve_server)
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
        if history.is_none()
            && let Some(pk) = pk
        {
            // InnoDB enforces the self-reference immediately on each row.
            for stmt in [
                "UPDATE state_groups SET prev_group=NULL WHERE room_pk=?",
                "DELETE FROM state_groups WHERE room_pk=?",
                "DELETE FROM rooms WHERE id=?",
            ] {
                sqlx::query(stmt).bind(pk).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        Ok(count)
    }
}

/// As `gone_rooms::DROP_OLD` and `gone_rooms::KEEP`.
async fn keep_leaves(tx: &mut Transaction<'_, MySql>, pk: Option<i64>) -> Result<()> {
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

async fn delete_room_records(
    tx: &mut Transaction<'_, MySql>,
    identity: &[u8],
    pk: Option<i64>,
) -> Result<()> {
    for stmt in [
        "DELETE FROM room_memberships WHERE room_pk=?",
        "DELETE FROM current_state_events WHERE room_pk=?",
        "DELETE FROM state_groups_state WHERE room_pk=?",
    ] {
        sqlx::query(stmt).bind(pk).execute(&mut **tx).await?;
    }
    // Remote invites, aliases, receipts and scoped account data can exist before
    // the local server learns the room; these use the complete protocol ID.
    for stmt in [
        "DELETE FROM events_awaiting_auth WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        "DELETE FROM invite_state WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        "DELETE FROM room_aliases WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        "DELETE FROM thread_subscriptions WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        "DELETE FROM receipts WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
    ] {
        sqlx::query(stmt)
            .bind(identity)
            .bind(identity)
            .execute(&mut **tx)
            .await?;
    }
    sqlx::query("DELETE FROM account_data WHERE room_id=?")
        .bind(identity)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
