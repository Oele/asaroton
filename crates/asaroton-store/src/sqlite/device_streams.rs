//! E2EE device-list changes and per-device inboxes used by incremental sync.

use std::collections::BTreeMap;

use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};
use serde_json::Value;
use sqlx::{Sqlite, SqliteConnection, Transaction, types::Json};
use tokio::time::Instant;

use super::{PART, SqliteStore, streams};
use crate::{
    Error, KeyNews, Result, SyncStream, ToDeviceMessage, Ts, now_ts, old_rows::rest, parse_ids,
};

pub(super) async fn record_change(
    tx: &mut Transaction<'_, Sqlite>,
    user: &UserId,
    device: Option<&DeviceId>,
    only_for: Option<&UserId>,
) -> Result<i64> {
    // Imported devices may already have been assigned numbers for federation
    // without changing their keys. A real update must follow every such number.
    let at: i64 = sqlx::query_scalar(
        "UPDATE sync_stream_positions SET position = MAX(position,
            (SELECT position FROM sync_stream_positions WHERE name = 'reserved_device_list_ids')) + 1
         WHERE name = 'device_lists' RETURNING position",
    )
    .fetch_one(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO device_list_changes (stream_id, user_id, device_id, changed_ts, only_for)
                 VALUES (?, ?, ?, ?, ?)",
    )
    .bind(at)
    .bind(user.as_str())
    .bind(device.map(DeviceId::as_str))
    .bind(now_ts())
    .bind(only_for.map(UserId::as_str))
    .execute(&mut **tx)
    .await?;
    Ok(at)
}

async fn change_before(
    conn: &mut SqliteConnection,
    user: &UserId,
    before: i64,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT MAX(stream_id) FROM device_list_changes
         WHERE user_id = ? AND device_id IS NOT NULL AND stream_id < ?",
    )
    .bind(user.as_str())
    .bind(before)
    .fetch_one(conn)
    .await?)
}

/// Returns the place of the last one in the stream.
pub(super) async fn record_news(
    tx: &mut Transaction<'_, Sqlite>,
    user: &UserId,
    news: &[KeyNews],
) -> Result<Option<i64>> {
    let mut last = None;
    for news in news {
        let at = record_change(tx, user, news.device.as_deref(), None).await?;
        last = Some(at);
        if news.servers.is_empty() {
            continue;
        }
        let before = change_before(&mut *tx, user, at).await?;
        sqlx::query(
            "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
             SELECT value, 'edu', ?, ? FROM json_each(?)",
        )
        .bind(Json(news.edu_at(at, before)))
        .bind(now_ts())
        .bind(Json(&news.servers))
        .execute(&mut **tx)
        .await?;
    }
    Ok(last)
}

impl SqliteStore {
    pub async fn add_device_list_change(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
    ) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let at = record_change(&mut tx, user, device, None).await?;
        tx.commit().await?;
        Ok(at)
    }

    pub async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>> {
        let ids = sqlx::query_scalar(
            "SELECT DISTINCT user_id FROM device_list_changes
              WHERE stream_id > ? AND stream_id <= ? AND (only_for IS NULL OR only_for = ?)",
        )
        .bind(since)
        .bind(to)
        .bind(viewer.as_str())
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn thin_device_list_changes(&self, mut after: i64, before: Ts) -> Result<(i64, u64)> {
        let mut gone = 0;
        loop {
            let started = Instant::now();
            let end: Option<i64> = sqlx::query_scalar(
                "SELECT MAX(stream_id) FROM (
                     SELECT stream_id, changed_ts FROM device_list_changes
                      WHERE stream_id > ?1 ORDER BY stream_id LIMIT ?2) part
                  WHERE changed_ts < ?3",
            )
            .bind(after)
            .bind(PART)
            .bind(before)
            .fetch_one(&self.readers)
            .await?;
            let Some(end) = end else {
                return Ok((after, gone));
            };
            // All that is left up to here of the users in this part.
            let older: Vec<i64> = sqlx::query_scalar(
                "SELECT stream_id FROM (
                     SELECT c.stream_id, row_number() OVER (
                                PARTITION BY c.user_id, c.device_id, c.only_for
                                ORDER BY c.stream_id DESC) AS place
                       FROM (SELECT DISTINCT user_id FROM device_list_changes
                              WHERE stream_id > ?1 AND stream_id <= ?2) u
                       CROSS JOIN device_list_changes c
                         ON c.user_id = u.user_id AND c.stream_id <= ?2) ranked
                  WHERE place > 1",
            )
            .bind(after)
            .bind(end)
            .fetch_all(&self.readers)
            .await?;
            if !older.is_empty() {
                gone += sqlx::query(
                    "DELETE FROM device_list_changes WHERE stream_id IN (SELECT value FROM json_each(?))",
                )
                .bind(Json(older))
                .execute(&self.writer)
                .await?
                .rows_affected();
                self.write_back().await?;
            }
            after = end;
            rest(started).await;
        }
    }

    pub async fn max_device_list_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id), 0) FROM device_list_changes")
                .fetch_one(&self.readers)
                .await?,
        )
    }

    pub async fn previous_device_change(&self, user: &UserId, before: i64) -> Result<Option<i64>> {
        change_before(&mut *self.readers.acquire().await?, user, before).await
    }

    pub async fn device_stream_ids(&self, user: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let devices: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT d.device_id, (SELECT MAX(c.stream_id) FROM device_list_changes c
               WHERE c.user_id = d.user_id AND c.device_id = d.device_id)
             FROM devices d WHERE d.user_id = ? ORDER BY d.device_id",
        )
        .bind(user.as_str())
        .fetch_all(&mut *tx)
        .await?;
        let missing = i64::try_from(
            devices
                .iter()
                .filter(|(_, position)| position.is_none())
                .count(),
        )
        .map_err(|e| Error::Corrupt(e.to_string()))?;
        let mut reserved = 0;
        if missing > 0 {
            let last: i64 = sqlx::query_scalar(
                "UPDATE sync_stream_positions SET position = MAX(position,
                    (SELECT position FROM sync_stream_positions WHERE name = 'device_lists')) + ?
                 WHERE name = 'reserved_device_list_ids' RETURNING position",
            )
            .bind(missing)
            .fetch_one(&mut *tx)
            .await?;
            reserved = last - missing;
        }
        tx.commit().await?;
        Ok(devices
            .into_iter()
            .map(|(device, position)| {
                let position = position.unwrap_or_else(|| {
                    reserved += 1;
                    reserved
                });
                (OwnedDeviceId::from(device), position)
            })
            .collect())
    }

    pub async fn add_to_device_message(
        &self,
        user: &UserId,
        device: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &Value,
    ) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let at = streams::advance(&mut tx, SyncStream::ToDevice).await?;
        // BEGIN IMMEDIATE excludes deletion until this transaction finishes.
        let written = sqlx::query(
            "INSERT INTO to_device_messages (stream_id, user_id, device_id, sender, event_type, content, created_ts)
             SELECT ?, user_id, device_id, ?, ?, ?, ?
             FROM devices WHERE user_id = ? AND device_id = ?",
        )
        .bind(at)
        .bind(sender.as_str())
        .bind(event_type)
        .bind(Json(content))
        .bind(now_ts())
        .bind(user.as_str())
        .bind(device.as_str())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if written == 0 {
            tx.rollback().await?;
            return Ok(0);
        }
        tx.commit().await?;
        Ok(at)
    }

    /// Record the client transaction, local inboxes and federation outbox together.
    pub async fn add_client_to_device_messages(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
        outgoing: BTreeMap<OwnedServerName, Value>,
    ) -> Result<Option<i64>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_ts();
        let claimed = sqlx::query(
            "INSERT INTO event_txn_ids (user_id, device_id, txn_id, event_id, created_ts)
             VALUES (?, ?, ?, '$to_device', ?) ON CONFLICT DO NOTHING",
        )
        .bind(sender.as_str())
        .bind(device_id.map_or("", DeviceId::as_str))
        .bind(txn_key)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if claimed == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        Self::commit_device_messages(tx, sender, event_type, messages, outgoing, now).await
    }

    /// Claim the origin's EDU ID and publish its entire recipient list in one transaction.
    /// A new EDU with no local recipients is still acknowledged, at position zero.
    pub async fn add_remote_to_device_messages(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
    ) -> Result<Option<i64>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_ts();
        let claimed = sqlx::query(
            "INSERT INTO federation_received_to_device (origin, message_id, received_ts)
            VALUES (?, ?, ?) ON CONFLICT (origin, message_id) DO NOTHING",
        )
        .bind(origin.as_str())
        .bind(message_id)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if claimed == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        Self::commit_device_messages(tx, sender, event_type, messages, BTreeMap::new(), now).await
    }

    async fn commit_device_messages(
        mut tx: Transaction<'_, Sqlite>,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
        outgoing: BTreeMap<OwnedServerName, Value>,
        now: Ts,
    ) -> Result<Option<i64>> {
        // Number only the surviving recipients in input order. The writer owns the
        // stream counter for this transaction. Keep scalar content as JSON with ->.
        let written = sqlx::query(
            "INSERT INTO to_device_messages (stream_id, user_id, device_id, sender, event_type, content, created_ts)
             SELECT (SELECT position FROM sync_stream_positions WHERE name = 'to_device')
                        + ROW_NUMBER() OVER (ORDER BY m.key),
                    d.user_id, d.device_id, ?, ?, m.value -> '$[2]', ?
             FROM json_each(?) AS m
             JOIN devices AS d ON d.user_id = m.value ->> '$[0]' AND d.device_id = m.value ->> '$[1]'",
        )
        .bind(sender.as_str())
        .bind(event_type)
        .bind(now)
        .bind(Json(messages))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let newest = if written == 0 {
            0
        } else {
            sqlx::query_scalar(
                "UPDATE sync_stream_positions SET position = position + ?
                WHERE name = 'to_device' RETURNING position",
            )
            .bind(i64::try_from(written).map_err(|e| Error::Corrupt(e.to_string()))?)
            .fetch_one(&mut *tx)
            .await?
        };
        if !outgoing.is_empty() {
            // Each destination has its own complete EDU. Keep every message in order.
            sqlx::query(
                "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
                 SELECT key, 'edu', value, ? FROM json_each(?)",
            )
            .bind(now)
            .bind(Json(outgoing))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(Some(newest))
    }

    pub async fn prune_received_to_device(&self, before: Ts) -> Result<u64> {
        Ok(
            sqlx::query("DELETE FROM federation_received_to_device WHERE received_ts < ?")
                .bind(before)
                .execute(&self.writer)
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
        let rows: Vec<(i64, String, String, Json<Value>)> = sqlx::query_as(
            "SELECT stream_id, sender, event_type, content FROM to_device_messages
             WHERE user_id = ? AND device_id = ? AND stream_id > ? AND stream_id <= ?
             ORDER BY stream_id LIMIT ?",
        )
        .bind(user.as_str())
        .bind(device.as_str())
        .bind(since)
        .bind(to)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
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
        sqlx::query(
            "DELETE FROM to_device_messages WHERE user_id = ? AND device_id = ? AND stream_id <= ?",
        )
        .bind(user.as_str())
        .bind(device.as_str())
        .bind(up_to)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn max_to_device_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id), 0) FROM to_device_messages")
                .fetch_one(&self.readers)
                .await?,
        )
    }
}
