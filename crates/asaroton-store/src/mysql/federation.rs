//! Durable queue, retry state, inbound responses and remote invitation state.

use std::collections::BTreeMap;

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{EventId, OwnedServerName, RoomId, ServerName, UserId};
use serde_json::Value;
use sqlx::{MySqlConnection, MySqlExecutor, Row, types::Json};

use super::MySqlStore;
use crate::{
    DestinationState, DiscoveryEntry, Error, FederationStore, OutboxItem, Result, Ts, decode_via,
    now_ts,
};

mod outbox;
#[cfg(test)]
mod tests;

/// Share a stable surrogate for this exact server across queues and caches.
/// The no-op upsert also serializes competing producers for this destination.
async fn lock_server(conn: &mut MySqlConnection, server: &ServerName) -> Result<i64> {
    let identity = server.as_str().as_bytes();
    sqlx::query(
        "INSERT INTO federation_destinations (destination) VALUES (?) ON DUPLICATE KEY UPDATE id=id",
    )
    .bind(identity)
    .execute(&mut *conn)
    .await?;
    sqlx::query_scalar(
        "SELECT id FROM federation_destinations
        WHERE destination_hash=UNHEX(SHA2(?,256)) AND destination=? FOR UPDATE",
    )
    .bind(identity)
    .bind(identity)
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| Error::Refused("federation server identity digest collision".into()))
}

/// Each destination receives its own device payload. Take all destination
/// locks in the same order as ordinary federation fan-out before writing.
pub(super) async fn enqueue_device_edus(
    conn: &mut MySqlConnection,
    outgoing: BTreeMap<OwnedServerName, Value>,
    now: Ts,
) -> Result<()> {
    let mut locked = Vec::with_capacity(outgoing.len());
    for (name, edu) in outgoing {
        locked.push((lock_server(conn, &name).await?, edu));
    }
    for (destination, edu) in locked {
        outbox::insert(conn, destination, outbox::Payload::Edu(&edu), None, now).await?;
    }
    Ok(())
}

/// Deletes from what other servers have of rooms: the number of each server, and the hash of a room.
/// They are found first, without locks: who notes the next delivery would wait for all that is read.
pub(super) async fn delete_deliveries(
    db: impl MySqlExecutor<'_>,
    rows: Vec<(i64, String)>,
) -> Result<u64> {
    let done = sqlx::query(
        "DELETE d FROM JSON_TABLE(?, '$[*]' COLUMNS (
                 server BIGINT PATH '$[0]', room CHAR(64) PATH '$[1]')) part
           STRAIGHT_JOIN federation_delivered_rooms d FORCE INDEX (room_delivery)
             ON d.destination_pk=part.server AND d.room_hash=UNHEX(part.room)",
    )
    .bind(Json(rows))
    .execute(db)
    .await?;
    Ok(done.rows_affected())
}

#[retry_deadlocks]
#[async_trait]
impl FederationStore for MySqlStore {
    async fn enqueue_pdu(
        &self,
        destinations: &[OwnedServerName],
        event_id: &EventId,
    ) -> Result<()> {
        outbox::enqueue(self, destinations, outbox::Payload::Pdu(event_id)).await
    }

    async fn enqueue_edu(&self, destinations: &[OwnedServerName], edu: &Value) -> Result<()> {
        outbox::enqueue(self, destinations, outbox::Payload::Edu(edu)).await
    }

    async fn outbox_for(
        &self,
        destination: &ServerName,
        max_pdus: usize,
        max_edus: usize,
        first_edu_types: &[&str],
    ) -> Result<Vec<OutboxItem>> {
        outbox::read(self, destination, max_pdus, max_edus, first_edu_types).await
    }

    async fn delete_outbox_items(&self, ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "DELETE o FROM federation_outbox o
            JOIN JSON_TABLE(CONVERT(? USING utf8mb4), '$[*]' COLUMNS (id BIGINT PATH '$')) a ON a.id=o.id",
        )
        .bind(Json(ids))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn outbox_destinations(&self) -> Result<Vec<OwnedServerName>> {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(d.destination USING utf8mb4)
            FROM federation_destinations d WHERE EXISTS(SELECT 1 FROM federation_outbox q WHERE q.destination_pk=d.id)",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut names: Vec<_> = names
            .into_iter()
            .map(|name| OwnedServerName::try_from(name).map_err(|e| Error::Corrupt(e.to_string())))
            .collect::<Result<_>>()?;
        names.sort_unstable();
        Ok(names)
    }

    async fn prune_dead_outbox(&self, failing_since: Ts) -> Result<u64> {
        outbox::prune(self, failing_since).await
    }

    async fn prune_kept_events(&self, before: Ts) -> Result<u64> {
        // Found without locks, as reading the queues of all destinations takes a while.
        let old: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM federation_outbox WHERE created_ts < ? AND edu_type=?",
        )
        .bind(before)
        .bind(crate::KEPT_PDU)
        .fetch_all(&self.pool)
        .await?;
        for ids in old.chunks(1000) {
            self.delete_outbox_items(ids).await?;
        }
        Ok(old.len() as u64)
    }

    async fn forget_deliveries(&self, rows: i64) -> Result<u64> {
        let gone = sqlx::query_as(
            "SELECT d.destination_pk, HEX(d.room_hash) FROM federation_delivered_rooms d
              WHERE NOT EXISTS (SELECT 1 FROM rooms r
                    WHERE r.room_hash=d.room_hash AND r.room_id=d.room_id) LIMIT ?",
        )
        .bind(rows)
        .fetch_all(&self.pool)
        .await?;
        delete_deliveries(&self.pool, gone).await
    }

    async fn destination_state(&self, destination: &ServerName) -> Result<DestinationState> {
        let name = destination.as_str().as_bytes();
        let row = sqlx::query(
            "SELECT failure_ts,retry_last_ts,retry_interval_ms,last_successful_ts,last_failure
            FROM federation_destinations WHERE destination_hash=UNHEX(SHA2(?,256)) AND destination=?",
        )
        .bind(name)
        .bind(name)
        .fetch_optional(&self.pool)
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
        let mut tx = self.pool.begin().await?;
        let pk = lock_server(&mut tx, destination).await?;
        sqlx::query(
            "UPDATE federation_destinations SET failure_ts=?,retry_last_ts=?,retry_interval_ms=?,
            last_successful_ts=?,last_failure=? WHERE id=?",
        )
        .bind(state.failure_ts)
        .bind(state.retry_last_ts)
        .bind(state.retry_interval_ms)
        .bind(state.last_successful_ts)
        .bind(state.last_failure.as_deref())
        .bind(pk)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
    ) -> Result<Option<Value>> {
        let server = origin.as_str().as_bytes();
        let id = txn_id.as_bytes();
        let row = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT t.response FROM federation_received_transactions t
            JOIN federation_destinations d ON d.id=t.origin_pk
            WHERE d.destination_hash=UNHEX(SHA2(?,256)) AND d.destination=?
            AND t.transaction_hash=UNHEX(SHA2(?,256)) AND t.transaction_id=?",
        )
        .bind(server)
        .bind(server)
        .bind(id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|j| j.0))
    }

    async fn store_received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
        response: &Value,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let pk = lock_server(&mut tx, origin).await?;
        let id = txn_id.as_bytes();
        // Preserve the timestamp of first receipt when the response is refreshed.
        // Confirm exact identity before committing an upsert on the digest key.
        sqlx::query(
            "INSERT INTO federation_received_transactions (origin_pk,transaction_id,response,received_ts)
            VALUES (?,?,?,?) AS new ON DUPLICATE KEY UPDATE response=new.response",
        )
        .bind(pk)
        .bind(id)
        .bind(Json(response))
        .bind(now_ts())
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT transaction_id=? FROM federation_received_transactions
            WHERE origin_pk=? AND transaction_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(id)
        .bind(pk)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused(
                "federation transaction identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    async fn prune_received_transactions(&self, before: Ts) -> Result<u64> {
        Ok(
            sqlx::query("DELETE FROM federation_received_transactions WHERE received_ts < ?")
                .bind(before)
                .execute(&self.pool)
                .await?
                .rows_affected(),
        )
    }

    async fn get_discovery(&self, server_name: &ServerName) -> Result<Option<DiscoveryEntry>> {
        let name = server_name.as_str().as_bytes();
        let row = sqlx::query(
            "SELECT host,port,host_header,tls_name,expires_ts FROM federation_server_discovery s
            JOIN federation_destinations d ON d.id=s.server_pk
            WHERE d.destination_hash=UNHEX(SHA2(?,256)) AND d.destination=?",
        )
        .bind(name)
        .bind(name)
        .fetch_optional(&self.pool)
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
        let mut tx = self.pool.begin().await?;
        let pk = lock_server(&mut tx, &e.server_name).await?;
        sqlx::query(
            "INSERT INTO federation_server_discovery (server_pk,host,port,host_header,tls_name,expires_ts)
            VALUES (?,?,?,?,?,?) AS new ON DUPLICATE KEY UPDATE host=new.host,port=new.port,
            host_header=new.host_header,tls_name=new.tls_name,expires_ts=new.expires_ts",
        )
        .bind(pk)
        .bind(&e.host)
        .bind(e.port)
        .bind(&e.host_header)
        .bind(&e.tls_name)
        .bind(e.expires_ts)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn prune_discovery(&self, now: Ts) -> Result<u64> {
        let done = sqlx::query("DELETE FROM federation_server_discovery WHERE expires_ts <= ?")
            .bind(now)
            .execute(&self.pool)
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
        let room = room_id.as_str().as_bytes();
        let user = user_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO invite_state (room_id,user_id,state,via) VALUES (?,?,?,?) AS new
            ON DUPLICATE KEY UPDATE state=new.state,via=new.via",
        )
        .bind(room)
        .bind(user)
        .bind(Json(state))
        .bind(via.map(|server| server.as_str().as_bytes()))
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT room_id=? AND user_id=? FROM invite_state WHERE
            room_hash=UNHEX(SHA2(?,256)) AND user_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(room)
        .bind(user)
        .bind(room)
        .bind(user)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused(
                "federation invitation identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    async fn knocked_via(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<OwnedServerName>> {
        let room = room_id.as_str().as_bytes();
        let user = user_id.as_str().as_bytes();
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT CONVERT(via USING utf8mb4) FROM invite_state WHERE
            room_hash=UNHEX(SHA2(?,256)) AND user_hash=UNHEX(SHA2(?,256)) AND room_id=? AND user_id=?",
        )
        .bind(room)
        .bind(user)
        .bind(room)
        .bind(user)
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
    ) -> Result<Option<Vec<Value>>> {
        let room = room_id.as_str().as_bytes();
        let user = user_id.as_str().as_bytes();
        let row = sqlx::query_scalar::<_, Json<Vec<Value>>>(
            "SELECT state FROM invite_state WHERE
            room_hash=UNHEX(SHA2(?,256)) AND user_hash=UNHEX(SHA2(?,256)) AND room_id=? AND user_id=?",
        )
        .bind(room)
        .bind(user)
        .bind(room)
        .bind(user)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|j| j.0))
    }

    async fn delete_invite_state(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        let room = room_id.as_str().as_bytes();
        let user = user_id.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM invite_state WHERE room_hash=UNHEX(SHA2(?,256)) AND user_hash=UNHEX(SHA2(?,256))
            AND room_id=? AND user_id=?",
        )
        .bind(room)
        .bind(user)
        .bind(room)
        .bind(user)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
