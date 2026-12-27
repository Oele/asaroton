//! Room and history removal share one writer transaction with their dependent rows.

use super::SqliteStore;
use crate::room_receipts::{receipt_targets, remove_receipts};
use crate::{OldHistory, Result, StreamOrdering, redactions::redacted_by};
use futures::TryStreamExt;
use ruma::RoomId;
use serde_json::Value;
use sqlx::{SqliteConnection, types::Json};

/// Which events go when old history (?2 to ?5) of a room (?1) is purged.
const OLD_HISTORY: &str = "room_id = ?1 AND stream_ordering > ?2 AND stream_ordering < ?3
    AND origin_server_ts < ?4 AND received_ts < ?4
    AND (?5 IS NULL OR substr(sender, instr(sender,':')+1) <> ?5) AND state_key IS NULL
    AND event_id NOT IN (SELECT event_id FROM forward_extremities WHERE room_id = ?1)";

impl SqliteStore {
    pub(super) async fn old_history_end(
        &self,
        room: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT max(stream_ordering) FROM (SELECT stream_ordering FROM events
              WHERE {OLD_HISTORY} ORDER BY stream_ordering LIMIT ?6)"
        )))
        .bind(room.as_str())
        .bind(old.after)
        .bind(old.before)
        .bind(old.older_than)
        .bind(old.preserve_server)
        .bind(events)
        .fetch_one(&self.readers)
        .await?)
    }

    /// Deletes the old history of a room, or without that the room.
    pub(super) async fn purge_room_events(
        &self,
        room: &RoomId,
        history: Option<&OldHistory<'_>>,
    ) -> Result<u64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let room = room.as_str();
        // Keep the selected set indexed inside SQLite, independent of deletion order.
        // TEMP tables are per connection. Creation and removal both roll back on failure.
        sqlx::query("CREATE TEMP TABLE purge_event_ids (event_id TEXT PRIMARY KEY) WITHOUT ROWID")
            .execute(&mut *tx)
            .await?;
        if let Some(old) = history {
            let selected = sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO purge_event_ids SELECT event_id FROM events WHERE {OLD_HISTORY}"
            )))
            .bind(room)
            .bind(old.after)
            .bind(old.before)
            .bind(old.older_than)
            .bind(old.preserve_server)
            .execute(&mut *tx)
            .await?;
            if selected.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(0);
            }
        } else {
            sqlx::query(
                "INSERT INTO purge_event_ids SELECT event_id FROM events WHERE room_id = ?",
            )
            .bind(room)
            .execute(&mut *tx)
            .await?;
        }
        // Pairs of a redaction and the event it redacted.
        let mut redacted = Vec::new();
        if history.is_some() {
            let mut rows = sqlx::query_as::<_, (String, String)>(
                "SELECT event_id, json FROM events
                  WHERE original_json IS NOT NULL AND event_id IN purge_event_ids",
            )
            .fetch(&mut *tx);
            while let Some((event, json)) = rows.try_next().await? {
                redacted.extend(redacted_by(&json).map(|redaction| (redaction, event)));
            }
        }
        if history.is_none() {
            sqlx::query(
                "UPDATE federation_outbox SET kind = 'edu', event_id = NULL, edu_json = json_object(
                    'edu_type', ?, 'content', json_object('pdu', e.json))
                 FROM events e WHERE e.event_id = federation_outbox.event_id
                  AND e.event_id IN purge_event_ids",
            )
            .bind(crate::KEPT_PDU)
            .execute(&mut *tx)
            .await?;
            sqlx::query(crate::gone_rooms::DROP_OLD)
                .bind(room)
                .execute(&mut *tx)
                .await?;
            sqlx::query(crate::gone_rooms::KEEP)
                .bind(room)
                .bind(crate::now_ts())
                .execute(&mut *tx)
                .await?;
        }
        for stmt in [
            "DELETE FROM event_auth WHERE event_id IN purge_event_ids",
            "DELETE FROM event_edges WHERE event_id IN purge_event_ids",
            "DELETE FROM events_awaiting_auth WHERE event_id IN purge_event_ids",
            "DELETE FROM federation_outbox WHERE event_id IN purge_event_ids",
            // 'event:<id>' is the reverse mapping; its value is an arbitrary client
            // transaction identifier, and might equal another room's event ID. The mapping that
            // it reverses has the same user and device.
            "DELETE FROM event_txn_ids WHERE (user_id, device_id, txn_id) IN
                (SELECT user_id, device_id, 'event:' || event_id FROM event_txn_ids
                  WHERE event_id IN purge_event_ids)",
            "DELETE FROM event_txn_ids WHERE txn_id NOT GLOB 'event:*' AND event_id IN purge_event_ids",
            "DELETE FROM event_delay_ids WHERE event_id IN purge_event_ids",
        ] {
            sqlx::query(stmt).execute(&mut *tx).await?;
        }
        prune_queued_receipts(&mut tx, room, history.is_none()).await?;
        if history.is_none() {
            for stmt in [
                "DELETE FROM federation_outbox WHERE kind = 'edu' AND json_extract(edu_json,'$.edu_type') = 'm.typing'
                     AND json_extract(edu_json,'$.content.room_id') = ?",
                "DELETE FROM forward_extremities WHERE room_id = ?",
                "DELETE FROM missing_events WHERE room_id = ?",
                "DELETE FROM events_awaiting_auth WHERE room_id = ?",
                "DELETE FROM current_state_events WHERE room_id = ?",
                "DELETE FROM room_memberships WHERE room_id = ?",
                "DELETE FROM invite_state WHERE room_id = ?",
                "DELETE FROM receipts WHERE room_id = ?",
                "DELETE FROM thread_subscriptions WHERE room_id = ?",
                "DELETE FROM account_data WHERE room_id = ?",
                "DELETE FROM room_aliases WHERE room_id = ?",
                // state_groups_state is removed by its FK cascade.
                "DELETE FROM state_groups WHERE room_id = ?",
                "DELETE FROM rooms WHERE room_id = ?",
            ] {
                sqlx::query(stmt).bind(room).execute(&mut *tx).await?;
            }
        } else {
            for stmt in [
                "DELETE FROM missing_events WHERE room_id = ? AND referenced_by IN purge_event_ids",
                "DELETE FROM receipts WHERE room_id = ? AND (event_id IN purge_event_ids OR thread_id IN purge_event_ids)",
                "DELETE FROM thread_subscriptions WHERE room_id = ? AND thread_root IN purge_event_ids",
            ] {
                sqlx::query(stmt).bind(room).execute(&mut *tx).await?;
            }
        }
        let count = sqlx::query("DELETE FROM events WHERE event_id IN purge_event_ids")
            .execute(&mut *tx)
            .await?
            .rows_affected();
        // The redactions that are still here wait for their events again. CROSS JOIN: each is looked
        // up, and not the whole room read for them.
        sqlx::query(
            "INSERT INTO waiting_redactions (event_id, redacts, reach)
             SELECT e.event_id, gone.value ->> 1, 'room' FROM json_each(?2) gone
              CROSS JOIN events e ON e.event_id = gone.value ->> 0
              WHERE e.room_id = ?1 AND NOT e.rejected
             ON CONFLICT (event_id) DO NOTHING",
        )
        .bind(room)
        .bind(Json(redacted))
        .execute(&mut *tx)
        .await?;
        sqlx::query("DROP TABLE temp.purge_event_ids")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(count)
    }
}

/// A receipt EDU can cover multiple rooms, users and events. Keep those outside
/// the purge, requeueing changed payloads with new IDs so a stale ACK cannot eat them.
async fn prune_queued_receipts(
    db: &mut SqliteConnection,
    room: &str,
    whole_room: bool,
) -> Result<()> {
    let high: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id),0) FROM federation_outbox")
        .fetch_one(&mut *db)
        .await?;
    let mut after = 0;
    loop {
        let rows: Vec<(i64, Json<Value>)> = sqlx::query_as(
            "SELECT id, edu_json FROM federation_outbox WHERE id > ? AND id <= ? AND kind = 'edu'
               AND json_extract(edu_json, '$.edu_type') = 'm.receipt'
               AND EXISTS (SELECT 1 FROM json_each(edu_json, '$.content') WHERE key = ?)
             ORDER BY id LIMIT 64",
        )
        .bind(after)
        .bind(high)
        .bind(room)
        .fetch_all(&mut *db)
        .await?;
        if rows.is_empty() {
            break;
        }
        for (id, Json(mut edu)) in rows {
            after = id;
            let Some(content) = edu.get_mut("content").and_then(Value::as_object_mut) else {
                continue;
            };
            let Some(room_receipts) = content.get_mut(room) else {
                continue;
            };
            if whole_room {
                content.remove(room);
            } else {
                let targets = receipt_targets(room_receipts);
                let deleted: Vec<String> = sqlx::query_scalar(
                    "SELECT event_id FROM purge_event_ids WHERE event_id IN (SELECT value FROM json_each(?))",
                ).bind(Json(&targets)).fetch_all(&mut *db).await?;
                if deleted.is_empty() {
                    continue;
                }
                remove_receipts(room_receipts, &deleted.into_iter().collect());
                if room_receipts
                    .as_object()
                    .is_some_and(serde_json::Map::is_empty)
                {
                    content.remove(room);
                }
            }
            if !content.is_empty() {
                sqlx::query(
                    "INSERT INTO federation_outbox(destination, kind, edu_json, created_ts)
                     SELECT destination, kind, ?, created_ts FROM federation_outbox WHERE id = ?",
                )
                .bind(Json(&edu))
                .bind(id)
                .execute(&mut *db)
                .await?;
            }
            sqlx::query("DELETE FROM federation_outbox WHERE id = ?")
                .bind(id)
                .execute(&mut *db)
                .await?;
        }
    }
    Ok(())
}
