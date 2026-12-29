//! Durable per-destination federation queues, retry state and federation caches.

use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedServerName, RoomId, ServerName, UserId};
use serde_json::Value;
use sqlx::{Row, types::Json};

use super::SqliteStore;
use crate::{
    DestinationState, DiscoveryEntry, Error, FederationStore, OutboxItem, OutboxKind, QueuedEvent,
    Result, Ts, decode_via, now_ts,
};

/// A newer status replaces a queued update only if it covers the same subject.
/// Multi-user presence batches can overlap without superseding one another.
fn replacement_key(edu: &Value) -> Option<Json<Vec<&str>>> {
    let kind = edu.get("edu_type")?.as_str()?;
    let content = edu.get("content")?;
    let key = match kind {
        "m.typing" => vec![
            kind,
            content.get("room_id")?.as_str()?,
            content.get("user_id")?.as_str()?,
        ],
        "m.presence" => {
            let [update] = content.get("push")?.as_array()?.as_slice() else {
                return None;
            };
            vec![kind, update.get("user_id")?.as_str()?]
        }
        _ => return None,
    };
    Some(Json(key))
}

#[async_trait]
impl FederationStore for SqliteStore {
    async fn enqueue_pdu(
        &self,
        destinations: &[OwnedServerName],
        event_id: &EventId,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO federation_outbox (destination, kind, event_id, created_ts)
             SELECT value, 'pdu', ?, ? FROM json_each(?)",
        )
        .bind(event_id.as_str())
        .bind(now_ts())
        .bind(Json(destinations))
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn enqueue_edu(&self, destinations: &[OwnedServerName], edu: &Value) -> Result<()> {
        // Replace creates a *new* ID for a newer typing or presence update. An ACK
        // for its old ID must not consume the new update. The whole fan-out is atomic.
        sqlx::query(
            "INSERT OR REPLACE INTO federation_outbox
                    (destination, kind, edu_json, replacement_key, created_ts)
                    SELECT value, 'edu', ?, ?, ? FROM json_each(?)",
        )
        .bind(Json(edu))
        .bind(replacement_key(edu))
        .bind(now_ts())
        .bind(Json(destinations))
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn outbox_for(
        &self,
        destination: &ServerName,
        max_pdus: usize,
        max_edus: usize,
        first_edu_types: &[&str],
    ) -> Result<Vec<OutboxItem>> {
        let limit = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        // Keep both per-kind limits and take a single snapshot even during a concurrent ACK, or
        // while `remove_room` moves an event into its row.
        let rows = sqlx::query(
            "WITH pdus AS (
                 SELECT id, event_id, edu_json, created_ts, 0 AS kind_order, 0 AS priority
                 FROM federation_outbox WHERE destination = ?1 AND kind = 'pdu'
                 ORDER BY id LIMIT ?2
             ), edus AS (
                 SELECT id, event_id, edu_json, created_ts, 1 AS kind_order,
                        CASE WHEN json_extract(edu_json, '$.edu_type') IN (SELECT value FROM json_each(?4))
                             THEN 0 ELSE 1 END AS priority
                 FROM federation_outbox WHERE destination = ?1 AND kind = 'edu'
                 ORDER BY priority, id LIMIT ?3
             )
             SELECT q.*, e.json, e.room_id, e.stream_ordering
             FROM (SELECT * FROM pdus UNION ALL SELECT * FROM edus) q
             LEFT JOIN events e ON e.event_id = q.event_id
             ORDER BY q.kind_order, q.priority, q.id",
        )
        .bind(destination.as_str())
        .bind(limit(max_pdus))
        .bind(limit(max_edus))
        .bind(Json(first_edu_types))
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|r| {
                let event: Option<String> = r.try_get("event_id")?;
                let kind = match event {
                    Some(id) => OutboxKind::Pdu(
                        OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?,
                    ),
                    // Null when it cannot be read: the sender leaves it out, and goes on.
                    None => OutboxKind::Edu(
                        r.try_get::<Json<Value>, _>("edu_json")
                            .map_or(Value::Null, |edu| edu.0),
                    ),
                };
                Ok(OutboxItem {
                    id: r.try_get("id")?,
                    destination: destination.to_owned(),
                    kind,
                    event: QueuedEvent::read(
                        r.try_get("json")?,
                        r.try_get("room_id")?,
                        r.try_get("stream_ordering")?,
                    ),
                    created_ts: r.try_get("created_ts")?,
                })
            })
            .collect()
    }

    async fn delete_outbox_items(&self, ids: &[i64]) -> Result<()> {
        sqlx::query("DELETE FROM federation_outbox WHERE id IN (SELECT value FROM json_each(?))")
            .bind(Json(ids))
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn outbox_destinations(&self) -> Result<Vec<OwnedServerName>> {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT destination FROM federation_outbox ORDER BY destination",
        )
        .fetch_all(&self.readers)
        .await?;
        names
            .into_iter()
            .map(|s| OwnedServerName::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
            .collect()
    }

    async fn prune_dead_outbox(&self, failing_since: Ts) -> Result<u64> {
        Ok(sqlx::query(
            "WITH dead AS (
                 SELECT destination FROM federation_destinations WHERE failure_ts < ?1
             ), keep AS MATERIALIZED (
                 SELECT MAX(o.id) AS id FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 JOIN events e ON e.event_id = o.event_id
                 WHERE o.kind = 'pdu' GROUP BY o.destination, e.room_id
                 UNION ALL
                 SELECT MAX(o.id) FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 JOIN events e ON e.event_id = o.event_id
                 JOIN users u ON u.user_id = e.state_key
                 WHERE o.kind = 'pdu' AND e.event_type = 'm.room.member'
                 GROUP BY o.destination, e.room_id, e.state_key
                 UNION ALL
                 SELECT MAX(o.id) FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 WHERE o.edu_json ->> '$.edu_type' IN ('m.device_list_update', 'm.signing_key_update')
                 GROUP BY o.destination, o.edu_json ->> '$.edu_type', o.edu_json ->> '$.content.user_id'
                 UNION ALL
                 SELECT MAX(o.id) FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 WHERE o.edu_json ->> '$.edu_type' = ?2
                   AND (o.edu_json ->> '$.content.user_id' IS NOT NULL
                        OR o.edu_json ->> '$.content.room_id' IS NULL)
                 GROUP BY o.destination, o.edu_json ->> '$.content.user_id',
                          COALESCE(o.edu_json ->> '$.content.room_id', o.id)
             )
             DELETE FROM federation_outbox WHERE destination IN (SELECT destination FROM dead)
               AND id NOT IN (SELECT id FROM keep)
               AND (created_ts >= ?1 AND edu_json ->> '$.edu_type' = 'm.direct_to_device') IS NOT TRUE",
        )
        .bind(failing_since)
        .bind(crate::KEPT_PDU)
        .execute(&self.writer)
        .await?
        .rows_affected())
    }

    async fn prune_kept_events(&self, before: Ts) -> Result<u64> {
        Ok(sqlx::query(
            "DELETE FROM federation_outbox WHERE created_ts < ? AND edu_json ->> '$.edu_type' = ?",
        )
        .bind(before)
        .bind(crate::KEPT_PDU)
        .execute(&self.writer)
        .await?
        .rows_affected())
    }

    async fn forget_deliveries(&self, rows: i64) -> Result<u64> {
        Ok(sqlx::query(
            "DELETE FROM federation_delivered_rooms WHERE (destination, room_id) IN (
                 SELECT d.destination, d.room_id FROM federation_delivered_rooms d
                  WHERE NOT EXISTS (SELECT 1 FROM rooms r WHERE r.room_id = d.room_id) LIMIT ?)",
        )
        .bind(rows)
        .execute(&self.writer)
        .await?
        .rows_affected())
    }

    async fn destination_state(&self, destination: &ServerName) -> Result<DestinationState> {
        let row = sqlx::query(
            "SELECT failure_ts, retry_last_ts, retry_interval_ms, last_successful_ts, last_failure
             FROM federation_destinations WHERE destination = ?",
        )
        .bind(destination.as_str())
        .fetch_optional(&self.readers)
        .await?;
        let Some(row) = row else {
            return Ok(DestinationState::default());
        };
        Ok(DestinationState {
            failure_ts: row.try_get("failure_ts")?,
            retry_last_ts: row.try_get("retry_last_ts")?,
            retry_interval_ms: row.try_get("retry_interval_ms")?,
            last_successful_ts: row.try_get("last_successful_ts")?,
            last_failure: row.try_get("last_failure")?,
        })
    }

    async fn set_destination_state(
        &self,
        destination: &ServerName,
        state: &DestinationState,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO federation_destinations
             (destination, failure_ts, retry_last_ts, retry_interval_ms, last_successful_ts, last_failure)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (destination) DO UPDATE SET failure_ts = excluded.failure_ts, retry_last_ts = excluded.retry_last_ts,
                 retry_interval_ms = excluded.retry_interval_ms, last_successful_ts = excluded.last_successful_ts,
                 last_failure = excluded.last_failure",
        )
        .bind(destination.as_str())
        .bind(state.failure_ts)
        .bind(state.retry_last_ts)
        .bind(state.retry_interval_ms)
        .bind(state.last_successful_ts)
        .bind(state.last_failure.as_deref())
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
    ) -> Result<Option<Value>> {
        Ok(sqlx::query_scalar::<_, Json<Value>>(
            "SELECT response
             FROM federation_received_transactions WHERE origin = ? AND transaction_id = ?",
        )
        .bind(origin.as_str())
        .bind(txn_id)
        .fetch_optional(&self.readers)
        .await?
        .map(|row| row.0))
    }

    async fn store_received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
        response: &Value,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO federation_received_transactions (origin, transaction_id, response, received_ts)
             VALUES (?, ?, ?, ?)
             ON CONFLICT (origin, transaction_id) DO UPDATE SET response = excluded.response",
        )
        .bind(origin.as_str())
        .bind(txn_id)
        .bind(Json(response))
        .bind(now_ts())
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn prune_received_transactions(&self, before: Ts) -> Result<u64> {
        Ok(
            sqlx::query("DELETE FROM federation_received_transactions WHERE received_ts < ?")
                .bind(before)
                .execute(&self.writer)
                .await?
                .rows_affected(),
        )
    }

    async fn get_discovery(&self, server_name: &ServerName) -> Result<Option<DiscoveryEntry>> {
        let row = sqlx::query(
            "SELECT host, port, host_header, tls_name, expires_ts
             FROM federation_server_discovery WHERE server_name = ?",
        )
        .bind(server_name.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(|r| {
            Ok(DiscoveryEntry {
                server_name: server_name.to_owned(),
                host: r.try_get("host")?,
                port: r.try_get("port")?,
                host_header: r.try_get("host_header")?,
                tls_name: r.try_get("tls_name")?,
                expires_ts: r.try_get("expires_ts")?,
            })
        })
        .transpose()
    }

    async fn set_discovery(&self, e: &DiscoveryEntry) -> Result<()> {
        sqlx::query(
            "INSERT INTO federation_server_discovery (server_name, host, port, host_header, tls_name, expires_ts)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (server_name) DO UPDATE SET host = excluded.host, port = excluded.port,
                 host_header = excluded.host_header, tls_name = excluded.tls_name, expires_ts = excluded.expires_ts",
        )
        .bind(e.server_name.as_str())
        .bind(&e.host)
        .bind(e.port)
        .bind(&e.host_header)
        .bind(&e.tls_name)
        .bind(e.expires_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn prune_discovery(&self, now: Ts) -> Result<u64> {
        let done = sqlx::query("DELETE FROM federation_server_discovery WHERE expires_ts <= ?")
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(done.rows_affected())
    }

    async fn set_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        state: &[Value],
        via: Option<&ServerName>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO invite_state (room_id, user_id, state, via) VALUES (?, ?, ?, ?)
             ON CONFLICT (room_id, user_id) DO UPDATE SET state = excluded.state, via = excluded.via",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .bind(Json(state))
        .bind(via.map(ServerName::as_str))
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn knocked_via(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<OwnedServerName>> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT via FROM invite_state WHERE room_id = ? AND user_id = ?",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?
        .flatten()
        .map(decode_via)
        .transpose()
    }

    async fn get_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Vec<Value>>> {
        Ok(sqlx::query_scalar::<_, Json<Vec<Value>>>(
            "SELECT state FROM invite_state WHERE room_id = ? AND user_id = ?",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?
        .map(|row| row.0))
    }

    async fn delete_invite_state(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        sqlx::query("DELETE FROM invite_state WHERE room_id = ? AND user_id = ?")
            .bind(room_id.as_str())
            .bind(user_id.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }
}
