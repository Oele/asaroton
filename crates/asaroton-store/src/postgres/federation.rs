use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedServerName, RoomId, ServerName, UserId};
use sqlx::Row;

use super::{PostgresStore, strings};
use crate::{
    DestinationState, DiscoveryEntry, Error, FederationStore, OutboxItem, OutboxKind, QueuedEvent,
    Result, Ts, decode_via, now_ts,
};

#[async_trait]
impl FederationStore for PostgresStore {
    async fn enqueue_pdu(
        &self,
        destinations: &[OwnedServerName],
        event_id: &EventId,
    ) -> Result<()> {
        if destinations.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO federation_outbox (destination, kind, event_id, created_ts)
             SELECT d, 'pdu', $2, $3 FROM UNNEST($1::text[]) AS d",
        )
        .bind(strings(destinations))
        .bind(event_id.as_str())
        .bind(now_ts())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn enqueue_edu(
        &self,
        destinations: &[OwnedServerName],
        edu: &serde_json::Value,
    ) -> Result<()> {
        if destinations.is_empty() {
            return Ok(());
        }
        let subject = replacement_subject(edu);
        let mut destinations = strings(destinations);
        if subject.is_some() {
            destinations.sort_unstable();
            destinations.dedup();
        }
        let insert = sqlx::query(
            "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
             SELECT d, 'edu', $2, $3 FROM UNNEST($1::text[]) AS d",
        )
        .bind(&destinations)
        .bind(edu)
        .bind(now_ts());
        let Some((user, room)) = subject else {
            insert.execute(&self.pool).await?;
            return Ok(());
        };

        // Serialize overlapping fan-outs even if there is no previous row to lock.
        // Take one lock per subject, independent of destination order. A separate
        // DELETE gets a fresh snapshot after a concurrent replacement commits.
        let mut tx = self.begin().await?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended(
                 'outbox_status:' || jsonb_build_array($1::text, $2::text)::text, 0))",
        )
        .bind(user)
        .bind(room)
        .execute(&mut *tx)
        .await?;
        let delete = if let Some(room) = room {
            sqlx::query(
                "DELETE FROM federation_outbox
                 WHERE destination = ANY($1) AND kind = 'edu'
                   AND edu_json->>'edu_type' = 'm.typing'
                   AND edu_json #> '{content,user_id}' = to_jsonb($2::text)
                   AND edu_json #> '{content,room_id}' = to_jsonb($3::text)",
            )
            .bind(&destinations)
            .bind(user)
            .bind(room)
        } else {
            sqlx::query(
                "DELETE FROM federation_outbox
                 WHERE destination = ANY($1) AND kind = 'edu'
                   AND edu_json->>'edu_type' = 'm.presence'
                   AND edu_json #> '{content,push,0,user_id}' = to_jsonb($2::text)
                   AND CASE WHEN jsonb_typeof(edu_json #> '{content,push}') = 'array'
                            THEN jsonb_array_length(edu_json #> '{content,push}') = 1
                            ELSE false END",
            )
            .bind(&destinations)
            .bind(user)
        };
        delete.execute(&mut *tx).await?;
        // A fresh ID keeps an ACK for the previous update from consuming this one.
        insert.execute(&mut *tx).await?;
        tx.commit().await?;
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
        // One statement: `remove_room` moves an event into its row, and that is seen whole.
        let rows = sqlx::query(
            "WITH pdus AS (
                 SELECT id, kind, event_id, edu_json, created_ts, FALSE AS later
                 FROM federation_outbox WHERE destination = $1 AND kind = 'pdu'
                 ORDER BY id LIMIT $2
             ), edus AS (
                 SELECT id, kind, event_id, edu_json, created_ts,
                        (edu_json->>'edu_type' = ANY($4)) IS NOT TRUE AS later
                 FROM federation_outbox WHERE destination = $1 AND kind = 'edu'
                 ORDER BY later, id LIMIT $3
             )
             SELECT q.id, q.kind, q.event_id, q.edu_json, q.created_ts,
                    e.json, e.room_id, e.stream_ordering
             FROM (SELECT * FROM pdus UNION ALL SELECT * FROM edus) q
             LEFT JOIN events e ON e.event_id = q.event_id
             ORDER BY q.kind = 'edu', q.later, q.id",
        )
        .bind(destination.as_str())
        .bind(limit(max_pdus))
        .bind(limit(max_edus))
        .bind(first_edu_types)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                let kind: String = r.get("kind");
                let kind = if kind == "pdu" {
                    OutboxKind::Pdu(
                        OwnedEventId::try_from(r.get::<String, _>("event_id"))
                            .map_err(|e| Error::Corrupt(e.to_string()))?,
                    )
                } else {
                    // Null when it cannot be read: the sender leaves it out, and goes on.
                    OutboxKind::Edu(r.try_get("edu_json").unwrap_or_default())
                };
                Ok(OutboxItem {
                    id: r.get("id"),
                    destination: destination.to_owned(),
                    kind,
                    event: QueuedEvent::read(
                        r.get("json"),
                        r.get("room_id"),
                        r.get("stream_ordering"),
                    ),
                    created_ts: r.get("created_ts"),
                })
            })
            .collect()
    }

    async fn delete_outbox_items(&self, ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        sqlx::query("DELETE FROM federation_outbox WHERE id = ANY($1)")
            .bind(ids)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn outbox_destinations(&self) -> Result<Vec<OwnedServerName>> {
        let rows = sqlx::query("SELECT DISTINCT destination FROM federation_outbox")
            .fetch_all(&self.pool)
            .await?;
        Ok(crate::parse_ids(
            rows.into_iter().map(|r| r.get::<String, _>(0)).collect(),
        ))
    }

    async fn prune_dead_outbox(&self, failing_since: Ts) -> Result<u64> {
        let done = sqlx::query(
            "WITH dead AS (
                 SELECT destination FROM federation_destinations
                 WHERE failure_ts IS NOT NULL AND failure_ts < $1
             ), keep AS (
                 SELECT max(o.id) AS id
                 FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 JOIN events e ON e.event_id = o.event_id
                 WHERE o.kind = 'pdu'
                 GROUP BY o.destination, e.room_id
                 UNION ALL
                 SELECT max(o.id)
                 FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 JOIN events e ON e.event_id = o.event_id
                 JOIN users u ON u.user_id = e.state_key
                 WHERE o.kind = 'pdu' AND e.event_type = 'm.room.member'
                 GROUP BY o.destination, e.room_id, e.state_key
                 UNION ALL
                 SELECT max(o.id)
                 FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 WHERE o.edu_json->>'edu_type' IN ('m.device_list_update', 'm.signing_key_update')
                 GROUP BY o.destination, o.edu_json->>'edu_type', o.edu_json->'content'->>'user_id'
                 UNION ALL
                 SELECT max(o.id)
                 FROM federation_outbox o
                 JOIN dead ON dead.destination = o.destination
                 WHERE o.edu_json->>'edu_type' = $2
                   AND (o.edu_json->'content'->>'user_id' IS NOT NULL
                        OR o.edu_json->'content'->>'room_id' IS NULL)
                 GROUP BY o.destination, o.edu_json->'content'->>'user_id',
                          coalesce(o.edu_json->'content'->>'room_id', o.id::text)
             )
             DELETE FROM federation_outbox o USING dead
             WHERE o.destination = dead.destination
               AND NOT EXISTS (SELECT 1 FROM keep WHERE keep.id = o.id)
               AND (o.created_ts >= $1 AND o.edu_json->>'edu_type' = 'm.direct_to_device') IS NOT TRUE",
        )
        .bind(failing_since)
        .bind(crate::KEPT_PDU)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    async fn prune_kept_events(&self, before: Ts) -> Result<u64> {
        let done = sqlx::query(
            "DELETE FROM federation_outbox WHERE created_ts < $1 AND edu_json->>'edu_type' = $2",
        )
        .bind(before)
        .bind(crate::KEPT_PDU)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    async fn forget_deliveries(&self, rows: i64) -> Result<u64> {
        let done = sqlx::query(
            "DELETE FROM federation_delivered_rooms WHERE (destination, room_id) IN (
                 SELECT d.destination, d.room_id FROM federation_delivered_rooms d
                  WHERE NOT EXISTS (SELECT FROM rooms r WHERE r.room_id = d.room_id) LIMIT $1)",
        )
        .bind(rows)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    async fn destination_state(&self, destination: &ServerName) -> Result<DestinationState> {
        let row = sqlx::query(
            "SELECT failure_ts, retry_last_ts, retry_interval_ms, last_successful_ts, last_failure FROM federation_destinations WHERE destination = $1",
        )
        .bind(destination.as_str())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row
            .map(|r| DestinationState {
                failure_ts: r.get("failure_ts"),
                retry_last_ts: r.get("retry_last_ts"),
                retry_interval_ms: r.get("retry_interval_ms"),
                last_successful_ts: r.get("last_successful_ts"),
                last_failure: r.get("last_failure"),
            })
            .unwrap_or_default())
    }

    async fn set_destination_state(
        &self,
        destination: &ServerName,
        state: &DestinationState,
    ) -> Result<()> {
        // Without the last of these, a server that is away is tried again somewhat early.
        sqlx::query(concat!(
            "INSERT INTO federation_destinations (destination, failure_ts, retry_last_ts, retry_interval_ms, last_successful_ts, last_failure)
             SELECT $1, $2, $3, $4, $5, $6 FROM ",
            unflushed!(),
            " ON CONFLICT (destination) DO UPDATE SET failure_ts = EXCLUDED.failure_ts, retry_last_ts = EXCLUDED.retry_last_ts,
                retry_interval_ms = EXCLUDED.retry_interval_ms, last_successful_ts = EXCLUDED.last_successful_ts,
                last_failure = EXCLUDED.last_failure",
        ))
        .bind(destination.as_str())
        .bind(state.failure_ts)
        .bind(state.retry_last_ts)
        .bind(state.retry_interval_ms)
        .bind(state.last_successful_ts)
        .bind(state.last_failure.as_deref())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let row = sqlx::query("SELECT response FROM federation_received_transactions WHERE origin = $1 AND transaction_id = $2")
            .bind(origin.as_str())
            .bind(txn_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get::<serde_json::Value, _>(0)))
    }

    async fn store_received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
        response: &serde_json::Value,
    ) -> Result<()> {
        // What the transaction brought is stored by now, and does no harm when it comes again.
        sqlx::query(concat!(
            "INSERT INTO federation_received_transactions (origin, transaction_id, response, received_ts)
             SELECT $1, $2, $3, $4 FROM ",
            unflushed!(),
            " ON CONFLICT (origin, transaction_id) DO UPDATE SET response = EXCLUDED.response",
        ))
        .bind(origin.as_str())
        .bind(txn_id)
        .bind(response)
        .bind(now_ts())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn prune_received_transactions(&self, before: Ts) -> Result<u64> {
        let done =
            sqlx::query("DELETE FROM federation_received_transactions WHERE received_ts < $1")
                .bind(before)
                .execute(&self.pool)
                .await?;
        Ok(done.rows_affected())
    }

    async fn get_discovery(&self, server_name: &ServerName) -> Result<Option<DiscoveryEntry>> {
        let row = sqlx::query(
            "SELECT host, port, host_header, tls_name, expires_ts FROM federation_server_discovery WHERE server_name = $1",
        )
        .bind(server_name.as_str())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| DiscoveryEntry {
            server_name: server_name.to_owned(),
            host: r.get("host"),
            port: u16::try_from(r.get::<i32, _>("port")).unwrap_or(8448),
            host_header: r.get("host_header"),
            tls_name: r.get("tls_name"),
            expires_ts: r.get("expires_ts"),
        }))
    }

    async fn set_discovery(&self, e: &DiscoveryEntry) -> Result<()> {
        sqlx::query(concat!(
            "INSERT INTO federation_server_discovery (server_name, host, port, host_header, tls_name, expires_ts)
             SELECT $1, $2, $3, $4, $5, $6 FROM ",
            unflushed!(),
            " ON CONFLICT (server_name) DO UPDATE SET host = EXCLUDED.host, port = EXCLUDED.port,
                host_header = EXCLUDED.host_header, tls_name = EXCLUDED.tls_name, expires_ts = EXCLUDED.expires_ts",
        ))
        .bind(e.server_name.as_str())
        .bind(&e.host)
        .bind(i32::from(e.port))
        .bind(&e.host_header)
        .bind(&e.tls_name)
        .bind(e.expires_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn prune_discovery(&self, now: Ts) -> Result<u64> {
        let done = sqlx::query("DELETE FROM federation_server_discovery WHERE expires_ts <= $1")
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected())
    }

    async fn set_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        state: &[serde_json::Value],
        via: Option<&ServerName>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO invite_state (room_id, user_id, state, via) VALUES ($1, $2, $3, $4)
             ON CONFLICT (room_id, user_id) DO UPDATE SET state = EXCLUDED.state, via = EXCLUDED.via",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        // jsonb cannot hold a NUL character (tracker issue 67): a stripped event with one,
        // which comes from the inviting server, is left out of the invite's preview rather
        // than failing the invite.
        .bind(serde_json::Value::Array(
            state.iter().filter(|e| !holds_nul(e)).cloned().collect(),
        ))
        .bind(via.map(ServerName::as_str))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn knocked_via(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<OwnedServerName>> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT via FROM invite_state WHERE room_id = $1 AND user_id = $2",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?
        .flatten()
        .map(decode_via)
        .transpose()
    }

    async fn get_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Vec<serde_json::Value>>> {
        let row = sqlx::query("SELECT state FROM invite_state WHERE room_id = $1 AND user_id = $2")
            .bind(room_id.as_str())
            .bind(user_id.as_str())
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.and_then(|r| r.get::<serde_json::Value, _>(0).as_array().cloned()))
    }

    async fn delete_invite_state(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        sqlx::query("DELETE FROM invite_state WHERE room_id = $1 AND user_id = $2")
            .bind(room_id.as_str())
            .bind(user_id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/// Presence replaces only single-user presence. Typing also requires the same room.
/// A batch can include other users whose queued updates must survive.
fn replacement_subject(edu: &serde_json::Value) -> Option<(&str, Option<&str>)> {
    let content = edu.get("content")?;
    match edu.get("edu_type")?.as_str()? {
        "m.typing" => Some((
            content.get("user_id")?.as_str()?,
            Some(content.get("room_id")?.as_str()?),
        )),
        "m.presence" => {
            let [update] = content.get("push")?.as_array()?.as_slice() else {
                return None;
            };
            Some((update.get("user_id")?.as_str()?, None))
        }
        _ => None,
    }
}

/// Whether any string or object key in the JSON holds a NUL character, which jsonb rejects.
fn holds_nul(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(s) => s.contains('\0'),
        serde_json::Value::Array(items) => items.iter().any(holds_nul),
        serde_json::Value::Object(map) => map.iter().any(|(k, v)| k.contains('\0') || holds_nul(v)),
        _ => false,
    }
}
