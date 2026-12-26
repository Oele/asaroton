use ruma::{DeviceId, UserId};
use sqlx::types::Json;

use super::SqliteStore;
use crate::{CLAIMED_KEYS_KNOWN_MS, OneTimeKeyRow, Result, now_ts};

impl SqliteStore {
    /// Upload one-time keys atomically. Re-uploading an existing key preserves its value.
    pub async fn add_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        add_one_time_keys(&mut tx, user_id, device_id, keys).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Return the number of unclaimed one-time keys for each device algorithm.
    pub async fn count_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<(String, i64)>> {
        Ok(sqlx::query_as(
            "SELECT algorithm, count(*) FROM one_time_keys
             WHERE user_id = ? AND device_id = ? AND claimed_ts IS NULL GROUP BY algorithm",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_all(&self.readers)
        .await?)
    }

    /// Return the algorithms whose current fallback key has not yet been claimed.
    pub async fn unused_fallback_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT algorithm FROM fallback_keys WHERE user_id = ? AND device_id = ? AND NOT used",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_all(&self.readers)
        .await?)
    }

    /// Replace the fallback key for each supplied algorithm and mark it unused.
    pub async fn set_fallback_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        set_fallback_keys(&mut tx, user_id, device_id, keys).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Consume the oldest one-time key for this device and algorithm. When none remain,
    /// mark the reusable fallback key used and return it, in the same writer transaction.
    pub async fn claim_one_time_key(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let mut row: Option<(String, Json<serde_json::Value>)> = sqlx::query_as(
            "UPDATE one_time_keys SET claimed_ts = ? WHERE (user_id, device_id, algorithm, key_id) = (
                SELECT user_id, device_id, algorithm, key_id FROM one_time_keys
                WHERE user_id = ? AND device_id = ? AND algorithm = ? AND claimed_ts IS NULL
                ORDER BY created_ts, key_id LIMIT 1)
             RETURNING key_id, key_json",
        )
        .bind(now_ts())
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(algorithm)
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_none() {
            row = sqlx::query_as(
                "UPDATE fallback_keys SET used = TRUE WHERE user_id = ? AND device_id = ? AND algorithm = ?
                 RETURNING key_id, key_json",
            )
            .bind(user_id.as_str())
            .bind(device_id.as_str())
            .bind(algorithm)
            .fetch_optional(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(row.map(|(key_id, Json(key))| OneTimeKeyRow {
            algorithm: algorithm.to_owned(),
            key_id,
            key,
        }))
    }
}

pub(super) async fn add_one_time_keys(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &[OneTimeKeyRow],
) -> Result<()> {
    sqlx::query("DELETE FROM one_time_keys WHERE user_id = ? AND device_id = ? AND claimed_ts < ?")
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(now_ts() - CLAIMED_KEYS_KNOWN_MS)
        .execute(&mut *conn)
        .await?;
    for key in keys {
        sqlx::query(
            "INSERT INTO one_time_keys (user_id, device_id, algorithm, key_id, key_json, created_ts)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (user_id, device_id, algorithm, key_id) DO NOTHING",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(&key.algorithm)
        .bind(&key.key_id)
        .bind(Json(&key.key))
        .bind(now_ts())
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

pub(super) async fn set_fallback_keys(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &[OneTimeKeyRow],
) -> Result<()> {
    for key in keys {
        sqlx::query(
            "INSERT INTO fallback_keys (user_id, device_id, algorithm, key_id, key_json, used)
             VALUES (?, ?, ?, ?, ?, FALSE)
             ON CONFLICT (user_id, device_id, algorithm) DO UPDATE SET
                key_id = excluded.key_id, key_json = excluded.key_json,
                used = fallback_keys.used AND fallback_keys.key_json = excluded.key_json",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(&key.algorithm)
        .bind(&key.key_id)
        .bind(Json(&key.key))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}
