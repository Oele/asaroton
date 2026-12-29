use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use ruma::{DeviceId, EventId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};
use sqlx::{Connection, PgConnection, Row, postgres::PgRow};
use tokio::time::Instant;

use super::{
    PostgresStore,
    users::{insert_device, remove_devices},
};
use crate::SyncStream as Stream;
use crate::{
    CLAIMED_KEYS_KNOWN_MS, DehydratedDeviceChange, DehydratedDeviceUpload, E2eeStore, Error,
    KeyNews, KeySignature, OneTimeKeyRow, Pusher, Result, ToDeviceMessage, Ts, UserKeys,
    UserKeysChange, now_ts,
    old_rows::{PART, rest},
    parse_ids,
};

pub(super) async fn remove_device_keys(
    conn: &mut PgConnection,
    user_id: &UserId,
    devices: &[OwnedDeviceId],
) -> Result<()> {
    for statement in [
        "DELETE FROM device_keys WHERE user_id = $1 AND device_id = ANY($2)",
        "DELETE FROM one_time_keys WHERE user_id = $1 AND device_id = ANY($2)",
        "DELETE FROM fallback_keys WHERE user_id = $1 AND device_id = ANY($2)",
        "DELETE FROM key_signatures WHERE target_user_id = $1 AND target_key_id = ANY($2)",
    ] {
        sqlx::query(statement)
            .bind(user_id.as_str())
            .bind(super::strings(devices))
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

async fn insert_one_time_keys(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &[OneTimeKeyRow],
) -> Result<()> {
    sqlx::query(
        "DELETE FROM one_time_keys WHERE user_id = $1 AND device_id = $2 AND claimed_ts < $3",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(now_ts() - CLAIMED_KEYS_KNOWN_MS)
    .execute(&mut *conn)
    .await?;
    for k in keys {
        sqlx::query(
            "INSERT INTO one_time_keys (user_id, device_id, algorithm, key_id, key_json, created_ts)
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(&k.algorithm)
        .bind(&k.key_id)
        .bind(&k.key)
        .bind(now_ts())
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn write_fallback_keys(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &[OneTimeKeyRow],
) -> Result<()> {
    for k in keys {
        sqlx::query(
            "INSERT INTO fallback_keys (user_id, device_id, algorithm, key_id, key_json, used)
             VALUES ($1, $2, $3, $4, $5, FALSE)
             ON CONFLICT (user_id, device_id, algorithm) DO UPDATE SET key_id = EXCLUDED.key_id,
                key_json = EXCLUDED.key_json,
                used = fallback_keys.used AND fallback_keys.key_json = EXCLUDED.key_json",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(&k.algorithm)
        .bind(&k.key_id)
        .bind(&k.key)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn write_dehydrated_device(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    device_data: &serde_json::Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO dehydrated_devices (user_id, device_id, device_data, created_ts)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (user_id) DO UPDATE SET device_id = EXCLUDED.device_id,
            device_data = EXCLUDED.device_data, created_ts = EXCLUDED.created_ts",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(device_data)
    .bind(now_ts())
    .execute(conn)
    .await?;
    Ok(())
}

/// The user's dehydrated device. The account is locked first, as session issuance and revocation
/// do. This also serializes two first uploads when there is no device yet.
async fn lock_dehydrated_device(
    conn: &mut PgConnection,
    user_id: &UserId,
) -> Result<Option<OwnedDeviceId>> {
    sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE")
        .bind(user_id.as_str())
        .fetch_one(&mut *conn)
        .await?;
    let device = sqlx::query_scalar::<_, String>(
        "SELECT device_id FROM dehydrated_devices WHERE user_id = $1 FOR UPDATE",
    )
    .bind(user_id.as_str())
    .fetch_optional(conn)
    .await?;
    Ok(device.map(OwnedDeviceId::from))
}

async fn write_device_keys(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &serde_json::Value,
    force_update: bool,
) -> Result<bool> {
    let written = sqlx::query(
        "INSERT INTO device_keys (user_id, device_id, key_json, updated_ts) VALUES ($1, $2, $3, $4)
         ON CONFLICT (user_id, device_id) DO UPDATE SET key_json = EXCLUDED.key_json, updated_ts = EXCLUDED.updated_ts
         WHERE $5 OR device_keys.key_json IS DISTINCT FROM EXCLUDED.key_json",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(keys)
    .bind(now_ts())
    .bind(force_update)
    .execute(conn)
    .await?;
    Ok(written.rows_affected() != 0)
}

async fn write_cross_signing_key(
    conn: &mut PgConnection,
    user_id: &UserId,
    key_type: &str,
    key: &serde_json::Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO cross_signing_keys (user_id, key_type, key_json, updated_ts) VALUES ($1, $2, $3, $4)
         ON CONFLICT (user_id, key_type) DO UPDATE SET key_json = EXCLUDED.key_json, updated_ts = EXCLUDED.updated_ts",
    )
    .bind(user_id.as_str())
    .bind(key_type)
    .bind(key)
    .bind(now_ts())
    .execute(conn)
    .await?;
    Ok(())
}

async fn write_device_list_change(
    conn: &mut PgConnection,
    user_id: &str,
    device_id: Option<&str>,
    only_for: Option<&str>,
) -> Result<i64> {
    let row = sqlx::query(
        "INSERT INTO device_list_changes (stream_id, user_id, device_id, changed_ts, only_for)
         VALUES (nextval('device_lists_seq'), $1, $2, $3, $4) RETURNING stream_id",
    )
    .bind(user_id)
    .bind(device_id)
    .bind(now_ts())
    .bind(only_for)
    .fetch_one(conn)
    .await?;
    Ok(row.get(0))
}

async fn device_change_before(
    conn: &mut PgConnection,
    user_id: &UserId,
    before: i64,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT MAX(stream_id) FROM device_list_changes
         WHERE user_id = $1 AND device_id IS NOT NULL AND stream_id < $2",
    )
    .bind(user_id.as_str())
    .bind(before)
    .fetch_one(conn)
    .await?)
}

/// Returns the place of the last one in the stream.
pub(super) async fn write_key_news(
    conn: &mut PgConnection,
    user_id: &UserId,
    news: &[KeyNews],
) -> Result<Option<i64>> {
    let mut last = None;
    for news in news {
        let device = news.device.as_deref().map(DeviceId::as_str);
        let at = write_device_list_change(&mut *conn, user_id.as_str(), device, None).await?;
        last = Some(at);
        if news.servers.is_empty() {
            continue;
        }
        let before = device_change_before(&mut *conn, user_id, at).await?;
        sqlx::query(
            "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
             SELECT d, 'edu', $2, $3 FROM UNNEST($1::text[]) AS d",
        )
        .bind(super::strings(&news.servers))
        .bind(news.edu_at(at, before))
        .bind(now_ts())
        .execute(&mut *conn)
        .await?;
    }
    Ok(last)
}

async fn write_key_signature(
    conn: &mut PgConnection,
    signing_user: &UserId,
    s: &KeySignature,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO key_signatures (target_user_id, target_key_id, signing_user_id, signing_key_id, signature)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (target_user_id, target_key_id, signing_user_id, signing_key_id) DO UPDATE SET signature = EXCLUDED.signature",
    )
    .bind(s.target_user.as_str())
    .bind(&s.target_key)
    .bind(signing_user.as_str())
    .bind(&s.key_id)
    .bind(&s.signature)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn delete_key_signatures(
    conn: &mut PgConnection,
    target_user: &UserId,
    target_key: &str,
) -> Result<()> {
    sqlx::query("DELETE FROM key_signatures WHERE target_user_id = $1 AND target_key_id = $2")
        .bind(target_user.as_str())
        .bind(target_key)
        .execute(conn)
        .await?;
    Ok(())
}

enum ToDeviceClaim {
    Client { device: String, key: String },
    Remote { origin: String, message_id: String },
}

impl PostgresStore {
    async fn deliver_to_devices(
        &self,
        claim: ToDeviceClaim,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, serde_json::Value)>,
        outgoing: BTreeMap<OwnedServerName, serde_json::Value>,
    ) -> Result<Option<i64>> {
        let sender = sender.to_string();
        let event_type = event_type.to_owned();
        let mut users = Vec::with_capacity(messages.len());
        let mut devices = Vec::with_capacity(messages.len());
        let mut contents = Vec::with_capacity(messages.len());
        for (user, device, content) in messages {
            users.push(user.to_string());
            devices.push(device.to_string());
            contents.push(content);
        }
        self.write_to_stream(Stream::ToDevice, move |conn| {
            Box::pin(async move {
                let mut tx = sqlx::Connection::begin(conn).await?;
                let now = now_ts();
                let fresh = match claim {
                    ToDeviceClaim::Client { device, key } => sqlx::query(
                        "INSERT INTO event_txn_ids (user_id, device_id, txn_id, event_id, created_ts)
                         VALUES ($1, $2, $3, '$to_device', $4) ON CONFLICT DO NOTHING",
                    )
                    .bind(&sender)
                    .bind(device)
                    .bind(key)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected() == 1,
                    ToDeviceClaim::Remote { origin, message_id } => sqlx::query(
                        "INSERT INTO federation_received_to_device (origin, message_id, received_ts)
                         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                    )
                    .bind(origin)
                    .bind(message_id)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected() == 1,
                };
                if !fresh {
                    tx.rollback().await?;
                    return Ok(None);
                }
                // Lock only the surviving devices, preserving the original order even
                // when several messages in the batch go to the same device.
                let newest: Option<i64> = sqlx::query_scalar(
                    "WITH written AS (
                         INSERT INTO to_device_messages (stream_id, user_id, device_id, sender, event_type, content, created_ts)
                         SELECT nextval('to_device_seq'), u, d, $3, $4, c, $5
                         FROM UNNEST($1::text[], $2::text[], $6::jsonb[]) WITH ORDINALITY AS m(u, d, c, ord)
                         JOIN devices AS target ON target.user_id = u AND target.device_id = d
                         ORDER BY ord FOR KEY SHARE OF target
                         RETURNING stream_id)
                     SELECT MAX(stream_id) FROM written",
                )
                .bind(users)
                .bind(devices)
                .bind(sender)
                .bind(event_type)
                .bind(now)
                .bind(contents)
                .fetch_one(&mut *tx)
                .await?;
                if !outgoing.is_empty() {
                    let (servers, edus): (Vec<_>, Vec<_>) = outgoing.into_iter()
                        .map(|(server, edu)| (server.to_string(), edu))
                        .unzip();
                    sqlx::query(
                        "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
                         SELECT d, 'edu', e, $3 FROM UNNEST($1::text[], $2::jsonb[]) AS batch(d, e)",
                    )
                    .bind(servers)
                    .bind(edus)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
                tx.commit().await?;
                // Zero means the transaction committed without advancing the stream.
                Ok(Some(newest.unwrap_or_default()))
            })
        })
        .await
    }
}

#[async_trait]
impl E2eeStore for PostgresStore {
    async fn set_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &serde_json::Value,
    ) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        write_device_keys(&mut conn, user_id, device_id, keys, true).await?;
        Ok(())
    }

    async fn get_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<serde_json::Value>> {
        let row =
            sqlx::query("SELECT key_json FROM device_keys WHERE user_id = $1 AND device_id = $2")
                .bind(user_id.as_str())
                .bind(device_id.as_str())
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(|r| r.get::<serde_json::Value, _>(0)))
    }

    async fn all_device_keys(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedDeviceId, serde_json::Value)>> {
        let rows = sqlx::query(
            "SELECT device_id, key_json FROM device_keys WHERE user_id = $1 ORDER BY device_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    OwnedDeviceId::from(r.get::<String, _>(0)),
                    r.get::<serde_json::Value, _>(1),
                )
            })
            .collect())
    }

    async fn delete_device_keys(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        let mut tx = self.begin().await?;
        remove_device_keys(&mut tx, user_id, &[device_id.to_owned()]).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn keys_without_device(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT k.user_id, k.device_id FROM device_keys k JOIN users u ON u.user_id = k.user_id
             WHERE NOT EXISTS (SELECT 1 FROM devices d
                               WHERE d.user_id = k.user_id AND d.device_id = k.device_id)
             ORDER BY 1, 2",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(user, device)| {
                let user =
                    OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?;
                Ok((user, OwnedDeviceId::from(device)))
            })
            .collect()
    }

    async fn add_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        let mut tx = self.begin().await?;
        insert_one_time_keys(&mut tx, user_id, device_id, keys).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn count_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<(String, i64)>> {
        let rows = sqlx::query(
            "SELECT algorithm, count(*) FROM one_time_keys WHERE user_id = $1 AND device_id = $2 AND claimed_ts IS NULL GROUP BY algorithm",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<String, _>(0), r.get::<i64, _>(1)))
            .collect())
    }

    async fn claim_one_time_key(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "UPDATE one_time_keys SET claimed_ts = $4 WHERE (user_id, device_id, algorithm, key_id) = (
                SELECT user_id, device_id, algorithm, key_id FROM one_time_keys
                WHERE user_id = $1 AND device_id = $2 AND algorithm = $3 AND claimed_ts IS NULL
                ORDER BY created_ts, key_id LIMIT 1 FOR UPDATE SKIP LOCKED)
             RETURNING key_id, key_json",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(algorithm)
        .bind(now_ts())
        .fetch_optional(&mut *tx)
        .await?;
        let out = if let Some(r) = row {
            Some(OneTimeKeyRow {
                algorithm: algorithm.to_owned(),
                key_id: r.get(0),
                key: r.get(1),
            })
        } else {
            let fb = sqlx::query(
                "UPDATE fallback_keys SET used = TRUE WHERE user_id = $1 AND device_id = $2 AND algorithm = $3
                 RETURNING key_id, key_json",
            )
            .bind(user_id.as_str())
            .bind(device_id.as_str())
            .bind(algorithm)
            .fetch_optional(&mut *tx)
            .await?;
            fb.map(|r| OneTimeKeyRow {
                algorithm: algorithm.to_owned(),
                key_id: r.get(0),
                key: r.get(1),
            })
        };
        tx.commit().await?;
        Ok(out)
    }

    async fn set_fallback_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        let mut tx = self.begin().await?;
        write_fallback_keys(&mut tx, user_id, device_id, keys).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn unused_fallback_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT algorithm FROM fallback_keys WHERE user_id = $1 AND device_id = $2 AND NOT used")
            .bind(user_id.as_str())
            .bind(device_id.as_str())
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(|r| r.get::<String, _>(0)).collect())
    }

    async fn set_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
        key: &serde_json::Value,
    ) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        write_cross_signing_key(&mut conn, user_id, key_type, key).await
    }

    async fn get_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
    ) -> Result<Option<serde_json::Value>> {
        let row = sqlx::query(
            "SELECT key_json FROM cross_signing_keys WHERE user_id = $1 AND key_type = $2",
        )
        .bind(user_id.as_str())
        .bind(key_type)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.get::<serde_json::Value, _>(0)))
    }

    async fn keys_of_users(&self, users: &[OwnedUserId]) -> Result<HashMap<OwnedUserId, UserKeys>> {
        let mut found: HashMap<OwnedUserId, UserKeys> = HashMap::new();
        if users.is_empty() {
            return Ok(found);
        }
        // One statement, so that all of it is of the same moment.
        let rows = sqlx::query(
            "SELECT TRUE, user_id, device_id, key_json FROM device_keys WHERE user_id = ANY($1)
             UNION ALL
             SELECT FALSE, user_id, key_type, key_json FROM cross_signing_keys WHERE user_id = ANY($1)",
        )
        .bind(super::strings(users))
        .fetch_all(&self.pool)
        .await?;
        for row in rows {
            let user = OwnedUserId::try_from(row.get::<String, _>(1))
                .map_err(|e| Error::Corrupt(e.to_string()))?;
            let (of, key, value) = (found.entry(user).or_default(), row.get(2), row.get(3));
            if row.get(0) {
                of.devices.insert(OwnedDeviceId::from(key), value);
            } else {
                of.of_user.insert(key, value);
            }
        }
        Ok(found)
    }

    async fn change_user_keys(
        &self,
        user_id: &UserId,
        change: &UserKeysChange,
    ) -> Result<Option<i64>> {
        let (user_id, change) = (user_id.to_owned(), change.clone());
        self.write_to_stream(Stream::DeviceLists, move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                for (device, keys) in &change.devices {
                    match keys {
                        Some(keys) => {
                            write_device_keys(&mut tx, &user_id, device, keys, true).await?;
                        }
                        None => {
                            remove_device_keys(&mut tx, &user_id, std::slice::from_ref(device))
                                .await?;
                        }
                    }
                }
                for (key_type, key) in &change.of_user {
                    if let Some(key) = key {
                        write_cross_signing_key(&mut tx, &user_id, key_type, key).await?;
                        continue;
                    }
                    sqlx::query(
                        "DELETE FROM cross_signing_keys WHERE user_id = $1 AND key_type = $2",
                    )
                    .bind(user_id.as_str())
                    .bind(key_type)
                    .execute(&mut *tx)
                    .await?;
                }
                for key in &change.unsigned {
                    delete_key_signatures(&mut tx, &user_id, key).await?;
                }
                for s in &change.signatures {
                    write_key_signature(&mut tx, &user_id, s).await?;
                }
                let user = user_id.as_str();
                let mut at = None;
                for other in change.others_signed(&user_id) {
                    let one = write_device_list_change(&mut tx, other.as_str(), None, Some(user));
                    at = Some(one.await?);
                }
                if change.report {
                    at = Some(write_device_list_change(&mut tx, user, None, None).await?);
                }
                let news = write_key_news(&mut tx, &user_id, &change.news).await?;
                tx.commit().await?;
                Ok(news.or(at))
            })
        })
        .await
    }

    async fn add_key_signature(
        &self,
        target_user: &UserId,
        target_key: &str,
        signing_user: &UserId,
        signing_key: &str,
        signature: &str,
    ) -> Result<()> {
        let signature = KeySignature {
            target_user: target_user.to_owned(),
            target_key: target_key.to_owned(),
            key_id: signing_key.to_owned(),
            signature: signature.to_owned(),
        };
        write_key_signature(&mut *self.pool.acquire().await?, signing_user, &signature).await
    }

    async fn key_signatures(
        &self,
        target_user: &UserId,
        target_key: &str,
    ) -> Result<Vec<(OwnedUserId, String, String)>> {
        let rows = sqlx::query(
            "SELECT signing_user_id, signing_key_id, signature FROM key_signatures WHERE target_user_id = $1 AND target_key_id = $2",
        )
        .bind(target_user.as_str())
        .bind(target_key)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                Ok((
                    OwnedUserId::try_from(r.get::<String, _>(0))
                        .map_err(|e| Error::Corrupt(e.to_string()))?,
                    r.get::<String, _>(1),
                    r.get::<String, _>(2),
                ))
            })
            .collect()
    }

    async fn add_device_list_change(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<i64> {
        let (user, device) = (user_id.to_string(), device_id.map(ToString::to_string));
        let position = self
            .write_to_stream(Stream::DeviceLists, move |conn| {
                Box::pin(async move {
                    let at = write_device_list_change(conn, &user, device.as_deref(), None).await?;
                    Ok(Some(at))
                })
            })
            .await?;
        Ok(position.unwrap_or_default())
    }

    async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT user_id FROM device_list_changes
              WHERE stream_id > $1 AND stream_id <= $2 AND (only_for IS NULL OR only_for = $3)",
        )
        .bind(since)
        .bind(to)
        .bind(viewer.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(
            rows.into_iter().map(|r| r.get::<String, _>(0)).collect(),
        ))
    }

    async fn thin_device_list_changes(&self, mut after: i64, before: Ts) -> Result<(i64, u64)> {
        let mut gone = 0;
        loop {
            let started = Instant::now();
            let end: Option<i64> = sqlx::query_scalar(
                "SELECT MAX(stream_id) FROM (
                     SELECT stream_id, changed_ts FROM device_list_changes
                      WHERE stream_id > $1 ORDER BY stream_id LIMIT $2) part
                  WHERE changed_ts < $3",
            )
            .bind(after)
            .bind(PART)
            .bind(before)
            .fetch_one(&self.pool)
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
                              WHERE stream_id > $1 AND stream_id <= $2) u
                       JOIN device_list_changes c
                         ON c.user_id = u.user_id AND c.stream_id <= $2) ranked
                  WHERE place > 1",
            )
            .bind(after)
            .bind(end)
            .fetch_all(&self.pool)
            .await?;
            if !older.is_empty() {
                gone += sqlx::query("DELETE FROM device_list_changes WHERE stream_id = ANY($1)")
                    .bind(older)
                    .execute(&self.pool)
                    .await?
                    .rows_affected();
            }
            after = end;
            rest(started).await;
        }
    }

    async fn max_device_list_stream_id(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COALESCE(MAX(stream_id), 0) FROM device_list_changes")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn previous_device_change(&self, user_id: &UserId, before: i64) -> Result<Option<i64>> {
        device_change_before(&mut *self.pool.acquire().await?, user_id, before).await
    }

    async fn device_stream_ids(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>> {
        // COALESCE evaluates nextval only for a device without a change. The number is not
        // written anywhere: it only has to differ from every other ID of this user's.
        let rows = sqlx::query(
            "SELECT d.device_id,
                    COALESCE((SELECT MAX(c.stream_id) FROM device_list_changes c
                              WHERE c.user_id = d.user_id AND c.device_id = d.device_id),
                             nextval('device_lists_seq'))
             FROM devices d WHERE d.user_id = $1 ORDER BY d.device_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    OwnedDeviceId::from(r.get::<String, _>(0)),
                    r.get::<i64, _>(1),
                )
            })
            .collect())
    }

    async fn owner_signed_devices(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows = sqlx::query(
            "SELECT DISTINCT s.target_user_id, s.target_key_id
             FROM key_signatures s
             JOIN device_keys k ON k.user_id = s.target_user_id AND k.device_id = s.target_key_id
             WHERE s.signing_user_id = s.target_user_id
             ORDER BY 1, 2",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                Ok((
                    OwnedUserId::try_from(r.get::<String, _>(0))
                        .map_err(|e| Error::Corrupt(e.to_string()))?,
                    OwnedDeviceId::from(r.get::<String, _>(1)),
                ))
            })
            .collect()
    }

    async fn add_to_device_message(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &serde_json::Value,
    ) -> Result<i64> {
        let (user, device, sender) = (
            user_id.to_string(),
            device_id.to_string(),
            sender.to_string(),
        );
        let (event_type, content) = (event_type.to_owned(), content.clone());
        let position = self
            .write_to_stream(Stream::ToDevice, move |conn| {
                Box::pin(async move {
                    // Pin the recipient until the insert commits. A concurrent deletion
                    // either removes the device first or clears the message afterwards.
                    let position = sqlx::query_scalar(
                        "INSERT INTO to_device_messages (stream_id, user_id, device_id, sender, event_type, content, created_ts)
                         SELECT nextval('to_device_seq'), user_id, device_id, $3, $4, $5, $6
                         FROM devices WHERE user_id = $1 AND device_id = $2
                         FOR KEY SHARE RETURNING stream_id",
                    )
                    .bind(user)
                    .bind(device)
                    .bind(sender)
                    .bind(event_type)
                    .bind(content)
                    .bind(now_ts())
                    .fetch_optional(conn)
                    .await?;
                    Ok(position)
                })
            })
            .await?;
        Ok(position.unwrap_or_default())
    }

    async fn add_client_to_device_messages(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, serde_json::Value)>,
        outgoing: BTreeMap<OwnedServerName, serde_json::Value>,
    ) -> Result<Option<i64>> {
        let claim = ToDeviceClaim::Client {
            device: device_id.map_or("", DeviceId::as_str).to_owned(),
            key: txn_key.to_owned(),
        };
        self.deliver_to_devices(claim, sender, event_type, messages, outgoing)
            .await
    }

    async fn add_remote_to_device_messages(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, serde_json::Value)>,
    ) -> Result<Option<i64>> {
        let claim = ToDeviceClaim::Remote {
            origin: origin.to_string(),
            message_id: message_id.to_owned(),
        };
        self.deliver_to_devices(claim, sender, event_type, messages, BTreeMap::new())
            .await
    }

    async fn prune_received_to_device(&self, before: Ts) -> Result<u64> {
        let done = sqlx::query("DELETE FROM federation_received_to_device WHERE received_ts < $1")
            .bind(before)
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected())
    }

    async fn to_device_messages(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        since: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<ToDeviceMessage>> {
        let rows = sqlx::query(
            "SELECT stream_id, sender, event_type, content FROM to_device_messages
             WHERE user_id = $1 AND device_id = $2 AND stream_id > $3 AND stream_id <= $4 ORDER BY stream_id LIMIT $5",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(since)
        .bind(to)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                Ok(ToDeviceMessage {
                    stream_id: r.get(0),
                    sender: OwnedUserId::try_from(r.get::<String, _>(1))
                        .map_err(|e| Error::Corrupt(e.to_string()))?,
                    event_type: r.get(2),
                    content: r.get(3),
                })
            })
            .collect()
    }

    async fn delete_to_device_messages_up_to(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        up_to: i64,
    ) -> Result<()> {
        // A sync does this before it answers. If it is undone, the device's next sync does it
        // again: that has the same or a later position.
        sqlx::query(concat!(
            "DELETE FROM to_device_messages USING ",
            unflushed!(),
            " WHERE user_id = $1 AND device_id = $2 AND stream_id <= $3",
        ))
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(up_to)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn replace_dehydrated_device(
        &self,
        upload: DehydratedDeviceUpload,
    ) -> Result<Option<DehydratedDeviceChange>> {
        let news_at = |change: &Option<DehydratedDeviceChange>| change.as_ref()?.at;
        self.change_with_stream(Stream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let user = &upload.user_id;
                let device = &upload.device_id;
                let mut tx = conn.begin().await?;
                let previous = lock_dehydrated_device(&mut tx, user).await?;
                let same = previous.as_ref() == Some(device);
                // The insert itself must reject a collision with a regular device.
                let name = upload.display_name.as_deref();
                if !insert_device(&mut tx, user, device, name, same).await? {
                    tx.rollback().await?;
                    return Ok(None);
                }
                let removed = previous.filter(|_| !same);
                remove_devices(&mut tx, user, removed.as_slice()).await?;
                write_dehydrated_device(&mut tx, user, device, &upload.device_data).await?;
                insert_one_time_keys(&mut tx, user, device, &upload.one_time_keys).await?;
                write_fallback_keys(&mut tx, user, device, &upload.fallback_keys).await?;
                let keys_changed =
                    write_device_keys(&mut tx, user, device, &upload.device_keys, !same).await?;
                let servers = &upload.news.servers;
                let mut news = KeyNews::of_deleted(user, removed.as_slice(), servers);
                news.extend(keys_changed.then_some(upload.news));
                let at = write_key_news(&mut tx, user, &news).await?;
                tx.commit().await?;
                Ok(Some(DehydratedDeviceChange { removed, at }))
            })
        })
        .await
    }

    async fn delete_dehydrated_device(
        &self,
        user_id: &UserId,
        servers: &[OwnedServerName],
    ) -> Result<Option<DehydratedDeviceChange>> {
        let (user, servers) = (user_id.to_owned(), servers.to_vec());
        let news_at = |change: &Option<DehydratedDeviceChange>| change.as_ref()?.at;
        self.change_with_stream(Stream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                let Some(old) = lock_dehydrated_device(&mut tx, &user).await? else {
                    return Ok(None);
                };
                let removed = Some(old);
                remove_devices(&mut tx, &user, removed.as_slice()).await?;
                let news = KeyNews::of_deleted(&user, removed.as_slice(), &servers);
                let at = write_key_news(&mut tx, &user, &news).await?;
                tx.commit().await?;
                Ok(Some(DehydratedDeviceChange { removed, at }))
            })
        })
        .await
    }

    async fn set_dehydrated_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        device_data: &serde_json::Value,
    ) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        write_dehydrated_device(&mut conn, user_id, device_id, device_data).await
    }

    async fn dehydrated_device(
        &self,
        user_id: &UserId,
    ) -> Result<Option<(OwnedDeviceId, serde_json::Value)>> {
        let row =
            sqlx::query("SELECT device_id, device_data FROM dehydrated_devices WHERE user_id = $1")
                .bind(user_id.as_str())
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(|r| {
            (
                OwnedDeviceId::from(r.get::<String, _>("device_id")),
                r.get("device_data"),
            )
        }))
    }

    async fn max_to_device_stream_id(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COALESCE(MAX(stream_id), 0) FROM to_device_messages")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn go_on_to_device_after(&self, position: i64) -> Result<()> {
        sqlx::query(
            "SELECT setval('to_device_seq', $1) FROM to_device_seq
              WHERE last_value < $1",
        )
        .bind(position)
        .execute(&self.pool)
        .await?;
        // Whoever syncs is told where the messages stand by this, once it was asked.
        (self.streams().await?).seed(Stream::ToDevice, position);
        Ok(())
    }

    async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(serde_json::Value, i64)>> {
        let row: Option<(String, i64)> =
            sqlx::query_as("SELECT ruleset::text, stream_id FROM push_rules WHERE user_id = $1")
                .bind(user_id.as_str())
                .fetch_optional(&self.pool)
                .await?;
        row.map(|(rules, position)| {
            let rules = asaroton_core::canonical::value_from_stored(&rules)?;
            Ok((rules, position))
        })
        .transpose()
    }

    async fn set_push_rules(&self, user_id: &UserId, ruleset: &serde_json::Value) -> Result<i64> {
        let (user, ruleset) = (user_id.to_string(), ruleset.clone());
        let position = self
            .write_to_stream(Stream::AccountData, move |conn| {
                Box::pin(async move {
                    let row = sqlx::query(
                        "INSERT INTO push_rules (user_id, ruleset, stream_id) VALUES ($1, $2, nextval('account_data_seq'))
                         ON CONFLICT (user_id) DO UPDATE SET ruleset = EXCLUDED.ruleset, stream_id = EXCLUDED.stream_id
                         RETURNING stream_id",
                    )
                    .bind(user)
                    .bind(ruleset)
                    .fetch_one(conn)
                    .await?;
                    Ok(Some(row.get::<i64, _>(0)))
                })
            })
            .await?;
        Ok(position.unwrap_or_default())
    }

    async fn set_pusher(&self, p: Pusher) -> Result<()> {
        // Hold the device through the upsert so a concurrent logout removes the
        // registration or wins the lock first and leaves nothing to insert.
        let written = sqlx::query(
            "INSERT INTO pushers (user_id, app_id, pushkey, kind, app_display_name, device_display_name, profile_tag, lang, data, created_ts, access_token, pusher_enabled, pusher_device_id)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13
             WHERE $4 <> 'http' OR $13::text IS NULL OR EXISTS (
                 SELECT 1 FROM devices WHERE user_id = $1 AND device_id = $13 FOR KEY SHARE
             )
             ON CONFLICT (user_id, app_id, pushkey) DO UPDATE SET kind = EXCLUDED.kind, app_display_name = EXCLUDED.app_display_name,
                device_display_name = EXCLUDED.device_display_name, profile_tag = EXCLUDED.profile_tag, lang = EXCLUDED.lang,
                data = EXCLUDED.data, access_token = EXCLUDED.access_token, pusher_enabled = EXCLUDED.pusher_enabled, pusher_device_id = EXCLUDED.pusher_device_id",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(&p.kind)
        .bind(&p.app_display_name)
        .bind(&p.device_display_name)
        .bind(&p.profile_tag)
        .bind(&p.lang)
        .bind(&p.data)
        .bind(now_ts())
        .bind(&p.access_token)
        .bind(p.enabled)
        .bind(&p.device_id)
        .execute(&self.pool)
        .await?;
        if written.rows_affected() == 0 {
            return Err(Error::NotFound("device"));
        }
        Ok(())
    }

    async fn delete_pushers_of_others(
        &self,
        user_id: &UserId,
        app_id: &str,
        pushkey: &str,
    ) -> Result<()> {
        sqlx::query("DELETE FROM pushers WHERE user_id <> $1 AND app_id = $2 AND pushkey = $3")
            .bind(user_id.as_str())
            .bind(app_id)
            .bind(pushkey)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn delete_pusher(&self, user_id: &UserId, app_id: &str, pushkey: &str) -> Result<()> {
        sqlx::query("DELETE FROM pushers WHERE user_id = $1 AND app_id = $2 AND pushkey = $3")
            .bind(user_id.as_str())
            .bind(app_id)
            .bind(pushkey)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn push_is_current(
        &self,
        p: &Pusher,
        event_id: &EventId,
        recipient: crate::PushRecipient,
    ) -> Result<bool> {
        let current = sqlx::query(
            "SELECT user_id, app_id, pushkey, kind, app_display_name, device_display_name,
                    profile_tag, lang, data, access_token, pusher_enabled, pusher_device_id
             FROM pushers WHERE user_id = $1 AND app_id = $2 AND pushkey = $3
             AND NOT EXISTS (SELECT 1 FROM users WHERE user_id = $1 AND (is_locked OR is_deactivated))
             AND EXISTS (
                 SELECT 1 FROM events e JOIN rooms r ON r.room_id = e.room_id
                 LEFT JOIN room_memberships m ON m.room_id = e.room_id AND m.user_id = $1
                 WHERE e.event_id = $4 AND e.original_json IS NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM account_data a
                     WHERE a.user_id = $1 AND a.room_id = '' AND a.data_type = 'm.ignored_user_list'
                     AND jsonb_typeof(a.content -> 'ignored_users') = 'object'
                     AND (a.content -> 'ignored_users') ? e.sender
                     AND NOT EXISTS (SELECT 1 FROM users own WHERE own.user_id = e.sender
                                     AND own.appservice_id LIKE 'io.asaroton.internal.%')
                 )
                 AND CASE WHEN $5 THEN m.membership = 'join'
                          ELSE m.event_id = e.event_id OR
                               ($6::bigint IS NOT NULL AND (m.event_id IS NULL OR m.stream_ordering < $6))
                     END
             )",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(event_id.as_str())
        .bind(recipient == crate::PushRecipient::Joined)
        .bind(recipient.outlier_position())
        .fetch_optional(&self.pool)
        .await?
        .as_ref()
        .map(pusher_from_row)
        .transpose()?;
        Ok(current.as_ref() == Some(p))
    }

    async fn delete_pusher_if_unchanged(&self, p: &Pusher) -> Result<bool> {
        let result = sqlx::query(
            "DELETE FROM pushers WHERE user_id = $1 AND app_id = $2 AND pushkey = $3
             AND kind = $4 AND app_display_name = $5 AND device_display_name = $6
             AND profile_tag IS NOT DISTINCT FROM $7 AND lang = $8 AND data = $9
             AND access_token IS NOT DISTINCT FROM $10 AND pusher_enabled = $11
             AND pusher_device_id IS NOT DISTINCT FROM $12",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(&p.kind)
        .bind(&p.app_display_name)
        .bind(&p.device_display_name)
        .bind(&p.profile_tag)
        .bind(&p.lang)
        .bind(&p.data)
        .bind(&p.access_token)
        .bind(p.enabled)
        .bind(&p.device_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn users_with_pushers(&self) -> Result<Vec<OwnedUserId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT user_id FROM pushers WHERE kind = 'http' AND pusher_enabled",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| OwnedUserId::try_from(r.get::<String, _>(0)).ok())
            .collect())
    }

    async fn pushers(&self, user_id: &UserId) -> Result<Vec<Pusher>> {
        let rows = sqlx::query(
            "SELECT user_id, app_id, pushkey, kind, app_display_name, device_display_name, profile_tag, lang, data, access_token, pusher_enabled, pusher_device_id FROM pushers WHERE user_id = $1",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(pusher_from_row).collect()
    }
}

fn pusher_from_row(r: &PgRow) -> Result<Pusher> {
    Ok(Pusher {
        enabled: r.try_get("pusher_enabled")?,
        device_id: r.try_get("pusher_device_id")?,
        user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?)
            .map_err(|e| Error::Corrupt(e.to_string()))?,
        app_id: r.try_get("app_id")?,
        pushkey: r.try_get("pushkey")?,
        kind: r.try_get("kind")?,
        app_display_name: r.try_get("app_display_name")?,
        device_display_name: r.try_get("device_display_name")?,
        profile_tag: r.try_get("profile_tag")?,
        lang: r.try_get("lang")?,
        data: r.try_get("data")?,
        access_token: r.try_get("access_token")?,
    })
}
