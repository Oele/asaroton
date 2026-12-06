//! Room and history removal share one writer transaction with their dependent rows.

use super::SqliteStore;
use crate::{Result, StreamOrdering};
use ruma::RoomId;
use serde_json::Value;
use sqlx::{SqliteConnection, types::Json};
use std::collections::HashSet;

impl SqliteStore {
    pub(super) async fn purge_room_events(
        &self,
        room: &RoomId,
        before: Option<StreamOrdering>,
    ) -> Result<u64> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let room = room.as_str();
        // Keep the selected set indexed inside SQLite, independent of deletion order.
        // TEMP tables are per connection. Creation and removal both roll back on failure.
        sqlx::query("CREATE TEMP TABLE purge_event_ids (event_id TEXT PRIMARY KEY) WITHOUT ROWID")
            .execute(&mut *tx)
            .await?;
        let selected = sqlx::query(
            "INSERT INTO purge_event_ids SELECT event_id FROM events WHERE room_id = ?1
               AND (?2 IS NULL OR (stream_ordering < ?2 AND state_key IS NULL AND event_id NOT IN
                    (SELECT event_id FROM forward_extremities WHERE room_id = ?1)))",
        )
        .bind(room)
        .bind(before)
        .execute(&mut *tx)
        .await?;

        if before.is_some() && selected.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(0);
        }
        for stmt in [
            "DELETE FROM event_auth WHERE event_id IN purge_event_ids",
            "DELETE FROM event_edges WHERE event_id IN purge_event_ids",
            "DELETE FROM events_awaiting_auth WHERE event_id IN purge_event_ids",
            "DELETE FROM federation_outbox WHERE event_id IN purge_event_ids",
            // 'event:<id>' is the reverse mapping; its value is an arbitrary client
            // transaction identifier, and might equal another room's event ID.
            "DELETE FROM event_txn_ids WHERE txn_id IN (SELECT 'event:' || event_id FROM purge_event_ids)
                OR (txn_id NOT GLOB 'event:*' AND event_id IN purge_event_ids)",
        ] {
            sqlx::query(stmt).execute(&mut *tx).await?;
        }
        prune_queued_receipts(&mut tx, room, before.is_none()).await?;
        if before.is_none() {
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

fn receipt_targets(receipts: &Value) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(types) = receipts.as_object() {
        for users in types.values().filter_map(Value::as_object) {
            for receipt in users.values() {
                ids.extend(receipt.pointer("/data/thread_id").and_then(Value::as_str));
                if let Some(targets) = receipt.get("event_ids").and_then(Value::as_array) {
                    ids.extend(targets.iter().filter_map(Value::as_str));
                }
            }
        }
    }
    ids
}

fn remove_receipts(receipts: &mut Value, deleted: &HashSet<String>) {
    if let Some(types) = receipts.as_object_mut() {
        types.retain(|_, users| {
            let Some(users) = users.as_object_mut() else {
                return true;
            };
            users.retain(|_, receipt| {
                if receipt
                    .pointer("/data/thread_id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| deleted.contains(id))
                {
                    return false;
                }
                let Some(ids) = receipt.get_mut("event_ids").and_then(Value::as_array_mut) else {
                    return true;
                };
                ids.retain(|v| !v.as_str().is_some_and(|id| deleted.contains(id)));
                !ids.is_empty()
            });
            !users.is_empty()
        });
    }
}
