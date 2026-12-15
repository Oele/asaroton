//! Local device inboxes and idempotent client and federation delivery.

use std::collections::BTreeMap;

use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};
use serde_json::Value;
use sqlx::{MySql, QueryBuilder, Transaction, types::Json};

use super::{MySqlStore, federation, streams, transactions};
use crate::{Error, Result, SyncStream, ToDeviceMessage, Ts, now_ts};

#[cfg(test)]
mod tests;

/// Pin this device incarnation until delivery or acknowledgement commits.
/// The service enumerates existing devices before calling the store. A device
/// deleted since that lookup no longer has an inbox.
async fn inbox(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    device: &DeviceId,
) -> Result<Option<i64>> {
    let user = user.as_str().as_bytes();
    let device = device.as_str().as_bytes();
    Ok(sqlx::query_scalar(
        "SELECT d.id FROM users u JOIN devices d ON d.user_pk=u.id
         WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?
           AND d.device_hash=UNHEX(SHA2(?,256)) AND d.device_id=? FOR SHARE",
    )
    .bind(user)
    .bind(user)
    .bind(device)
    .bind(device)
    .fetch_optional(&mut **tx)
    .await?)
}

// Bound the number of parameters in a batch statement; SQL text never includes input data.
const DELIVERY_CHUNK: usize = 128;

async fn deliver_chunk(
    tx: &mut Transaction<'_, MySql>,
    cursor: i64,
    messages: &[(OwnedUserId, OwnedDeviceId, Value)],
    sender: &UserId,
    event_type: &str,
    now: Ts,
) -> Result<i64> {
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT INTO to_device_messages (stream_id,device_pk,sender,event_type,content,created_ts)
         SELECT ",
    );
    query
        .push_bind(cursor)
        .push(" + CAST(ROW_NUMBER() OVER (ORDER BY t.ord) AS SIGNED), d.id, ")
        .push_bind(sender.as_str().as_bytes())
        .push(", ")
        .push_bind(event_type.as_bytes())
        .push(", t.body, ")
        .push_bind(now)
        .push(" FROM (VALUES ");
    let mut rows = query.separated(", ");
    for (ordinal, (user, device, content)) in (0_i32..).zip(messages) {
        rows.push("ROW(")
            .push_bind_unseparated(ordinal)
            .push_unseparated(", ")
            .push_bind_unseparated(user.as_str().as_bytes())
            .push_unseparated(", ")
            .push_bind_unseparated(device.as_str().as_bytes())
            .push_unseparated(", ")
            .push_bind_unseparated(Json(content))
            .push_unseparated(")");
    }
    // Rank the surviving recipients in original order. Pin their device rows for the
    // duration of the batch, including across chunk boundaries.
    query.push(
        ") AS t(ord,recipient,device,body)
        JOIN users u ON u.user_hash=UNHEX(SHA2(t.recipient,256)) AND u.user_id=t.recipient
        JOIN devices d ON d.user_pk=u.id AND d.device_hash=UNHEX(SHA2(t.device,256))
            AND d.device_id=t.device FOR SHARE OF u,d",
    );
    let written = query.build().execute(&mut **tx).await?.rows_affected();
    cursor
        .checked_add_unsigned(written)
        .ok_or_else(|| Error::Refused("to_device stream exhausted".into()))
}

async fn write_batch(
    tx: &mut Transaction<'_, MySql>,
    start: i64,
    sender: &UserId,
    event_type: &str,
    messages: &[(OwnedUserId, OwnedDeviceId, Value)],
    now: Ts,
) -> Result<i64> {
    let mut cursor = start;
    for chunk in messages.chunks(DELIVERY_CHUNK) {
        cursor = deliver_chunk(tx, cursor, chunk, sender, event_type, now).await?;
    }
    if cursor == start {
        return Ok(0);
    }
    sqlx::query("UPDATE sync_stream_positions SET position=? WHERE name='to_device'")
        .bind(cursor)
        .execute(&mut **tx)
        .await?;
    Ok(cursor)
}

impl MySqlStore {
    pub async fn add_to_device_message(
        &self,
        user: &UserId,
        device: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &Value,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let position = streams::advance(&mut tx, SyncStream::ToDevice).await?;
        let Some(device) = inbox(&mut tx, user, device).await? else {
            tx.rollback().await?;
            return Ok(0);
        };
        sqlx::query(
            "INSERT INTO to_device_messages (stream_id,device_pk,sender,event_type,content,created_ts)
             VALUES (?,?,?,?,?,?)",
        )
        .bind(position)
        .bind(device)
        .bind(sender.as_str().as_bytes())
        .bind(event_type.as_bytes())
        .bind(Json(content))
        .bind(now_ts())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(position)
    }

    pub async fn add_client_to_device_messages(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
        outgoing: BTreeMap<OwnedServerName, Value>,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        if !transactions::claim_to_device(&mut tx, sender, device_id, txn_key).await? {
            tx.rollback().await?;
            return Ok(None);
        }
        let now = now_ts();
        let newest = if messages.is_empty() {
            0
        } else {
            let start = streams::lock(&mut tx, SyncStream::ToDevice).await?;
            write_batch(&mut tx, start, sender, event_type, &messages, now).await?
        };
        federation::enqueue_device_edus(&mut tx, outgoing, now).await?;
        tx.commit().await?;
        Ok(Some(newest))
    }

    pub async fn add_remote_to_device_messages(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        // Serialize the claim with its deliveries, including an EDU with no surviving targets.
        let start = streams::lock(&mut tx, SyncStream::ToDevice).await?;
        let origin = origin.as_str().as_bytes();
        let id = message_id.as_bytes();
        let known: Option<bool> = sqlx::query_scalar(
            "SELECT origin=? AND message_id=? FROM federation_received_to_device
             WHERE origin_hash=UNHEX(SHA2(?,256)) AND message_hash=UNHEX(SHA2(?,256)) FOR UPDATE",
        )
        .bind(origin)
        .bind(id)
        .bind(origin)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(exact) = known {
            tx.rollback().await?;
            return if exact {
                Ok(None)
            } else {
                Err(Error::Refused(
                    "to-device message identity digest collision".into(),
                ))
            };
        }
        let now = now_ts();
        sqlx::query("INSERT INTO federation_received_to_device (origin,message_id,received_ts) VALUES (?,?,?)")
            .bind(origin)
            .bind(id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        let newest = write_batch(&mut tx, start, sender, event_type, &messages, now).await?;
        tx.commit().await?;
        Ok(Some(newest))
    }

    pub async fn prune_received_to_device(&self, before: Ts) -> Result<u64> {
        Ok(
            sqlx::query("DELETE FROM federation_received_to_device WHERE received_ts < ?")
                .bind(before)
                .execute(&self.pool)
                .await?
                .rows_affected(),
        )
    }

    pub async fn to_device_messages(
        &self,
        user: &UserId,
        device: &DeviceId,
        since: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<ToDeviceMessage>> {
        let user = user.as_str().as_bytes();
        let device = device.as_str().as_bytes();
        let rows: Vec<(i64,String,String,Json<Value>)> = sqlx::query_as(
            "SELECT m.stream_id,CONVERT(m.sender USING utf8mb4),CONVERT(m.event_type USING utf8mb4),m.content
             FROM users u JOIN devices d ON d.user_pk=u.id JOIN to_device_messages m ON m.device_pk=d.id
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?
               AND d.device_hash=UNHEX(SHA2(?,256)) AND d.device_id=?
               AND m.stream_id>? AND m.stream_id<=? ORDER BY m.stream_id LIMIT ?",
        )
        .bind(user)
        .bind(user)
        .bind(device)
        .bind(device)
        .bind(since)
        .bind(to)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(stream_id, sender, event_type, Json(content))| {
                Ok(ToDeviceMessage {
                    stream_id,
                    sender: OwnedUserId::try_from(sender)
                        .map_err(|e| Error::Corrupt(e.to_string()))?,
                    event_type,
                    content,
                })
            })
            .collect()
    }

    pub async fn delete_to_device_messages_up_to(
        &self,
        user: &UserId,
        device: &DeviceId,
        up_to: i64,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if let Some(device) = inbox(&mut tx, user, device).await? {
            sqlx::query("DELETE FROM to_device_messages WHERE device_pk=? AND stream_id<=?")
                .bind(device)
                .bind(up_to)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn max_to_device_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id),0) FROM to_device_messages")
                .fetch_one(&self.pool)
                .await?,
        )
    }
}
