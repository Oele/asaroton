use ruma::{DeviceId, UserId};
use sqlx::{MySql, Transaction, types::Json};

use super::MySqlStore;
use crate::{CLAIMED_KEYS_KNOWN_MS, Error, OneTimeKeyRow, Result, now_ts};

fn text(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes).map_err(|error| Error::Corrupt(error.to_string()))
}

// Equal digest inputs are always checked byte-for-byte before using a scope.
// An absent scope is only created on upload, never by polling or claiming.
async fn lock_scope(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    device: &DeviceId,
    algorithm: &str,
    create: bool,
) -> Result<Option<i64>> {
    let (user_bytes, device_bytes, algorithm_bytes) = (
        user.as_str().as_bytes(),
        device.as_str().as_bytes(),
        algorithm.as_bytes(),
    );
    if create {
        sqlx::query(
            "INSERT INTO one_time_key_scopes (user_id, device_id, algorithm) VALUES (?, ?, ?)
             ON DUPLICATE KEY UPDATE scope_id = scope_id",
        )
        .bind(user_bytes)
        .bind(device_bytes)
        .bind(algorithm_bytes)
        .execute(&mut **tx)
        .await?;
    }
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT scope_id, user_id = ? AND device_id = ? AND algorithm = ?
         FROM one_time_key_scopes
         WHERE user_hash = UNHEX(SHA2(?, 256)) AND device_hash = UNHEX(SHA2(?, 256))
           AND algorithm_hash = UNHEX(SHA2(?, 256)) FOR UPDATE",
    )
    .bind(user_bytes)
    .bind(device_bytes)
    .bind(algorithm_bytes)
    .bind(user_bytes)
    .bind(device_bytes)
    .bind(algorithm_bytes)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some((id, true)) => Ok(Some(id)),
        Some((_, false)) => Err(Error::Refused("one-time key scope digest collision".into())),
        None => Ok(None),
    }
}

// Keep the first upload. Verify a duplicate index entry against the entire
// key ID rather than accepting a digest conflict with another protocol key.
async fn insert_one_time_key(
    tx: &mut Transaction<'_, MySql>,
    scope: i64,
    key: &OneTimeKeyRow,
) -> Result<()> {
    let result = sqlx::query(
        "INSERT INTO one_time_keys (scope_id, key_id, key_json, created_ts) VALUES (?, ?, ?, ?)",
    )
    .bind(scope)
    .bind(key.key_id.as_bytes())
    .bind(Json(&key.key))
    .bind(now_ts())
    .execute(&mut **tx)
    .await;
    match result {
        Ok(_) => return Ok(()),
        Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {}
        Err(error) => return Err(error.into()),
    }
    let exact: bool = sqlx::query_scalar(
        "SELECT key_id = ? FROM one_time_keys WHERE scope_id = ? AND key_hash = UNHEX(SHA2(?, 256)) FOR SHARE",
    )
    .bind(key.key_id.as_bytes())
    .bind(scope)
    .bind(key.key_id.as_bytes())
    .fetch_one(&mut **tx)
    .await?;
    if !exact {
        return Err(Error::Refused("one-time key ID digest collision".into()));
    }
    Ok(())
}

impl MySqlStore {
    /// Upload one-time keys atomically, retaining the first value for each exact key ID.
    pub async fn add_one_time_keys(
        &self,
        user: &UserId,
        device: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        self.upload_keys(user, device, keys, &[]).await
    }

    /// Replace each supplied algorithm's fallback key and mark it unused.
    pub async fn set_fallback_keys(
        &self,
        user: &UserId,
        device: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        self.upload_keys(user, device, &[], keys).await
    }

    async fn upload_keys(
        &self,
        user: &UserId,
        device: &DeviceId,
        keys: &[OneTimeKeyRow],
        fallback: &[OneTimeKeyRow],
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::upload_keys_in(&mut tx, user, device, keys, fallback).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn upload_keys_in(
        tx: &mut Transaction<'_, MySql>,
        user: &UserId,
        device: &DeviceId,
        keys: &[OneTimeKeyRow],
        fallback: &[OneTimeKeyRow],
    ) -> Result<()> {
        // Lock each algorithm once, in the same order even when a replacement
        // uploads both kinds of key. Stable sorting preserves the caller's order.
        let mut batch: Vec<_> = keys
            .iter()
            .map(|key| (key, false))
            .chain(fallback.iter().map(|key| (key, true)))
            .collect();
        batch.sort_by(|(a, _), (b, _)| a.algorithm.cmp(&b.algorithm));
        for group in batch.chunk_by(|(a, _), (b, _)| a.algorithm == b.algorithm) {
            let scope = lock_scope(tx, user, device, &group[0].0.algorithm, true)
                .await?
                .ok_or_else(|| Error::Corrupt("missing one-time key scope after upload".into()))?;
            sqlx::query("DELETE FROM one_time_keys WHERE scope_id = ? AND claimed_ts < ?")
                .bind(scope)
                .bind(now_ts() - CLAIMED_KEYS_KNOWN_MS)
                .execute(&mut **tx)
                .await?;
            for &(key, is_fallback) in group {
                if is_fallback {
                    sqlx::query(
                        "INSERT INTO fallback_keys (scope_id, key_id, key_json, used) VALUES (?, ?, ?, FALSE) AS incoming
                         ON DUPLICATE KEY UPDATE used = fallback_keys.used
                                 AND CAST(fallback_keys.key_json AS BINARY) = CAST(incoming.key_json AS BINARY),
                             key_id = incoming.key_id, key_json = incoming.key_json",
                    )
                    .bind(scope)
                    .bind(key.key_id.as_bytes())
                    .bind(Json(&key.key))
                    .execute(&mut **tx)
                    .await?;
                } else {
                    insert_one_time_key(tx, scope, key).await?;
                }
            }
        }
        Ok(())
    }

    /// Return the number of unclaimed one-time keys per algorithm.
    pub async fn count_one_time_keys(
        &self,
        user: &UserId,
        device: &DeviceId,
    ) -> Result<Vec<(String, i64)>> {
        let user_bytes = user.as_str().as_bytes();
        let device_bytes = device.as_str().as_bytes();
        let rows: Vec<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT s.algorithm, CAST(COUNT(*) AS SIGNED) FROM one_time_key_scopes s JOIN one_time_keys k USING (scope_id)
             WHERE s.user_hash = UNHEX(SHA2(?, 256)) AND s.device_hash = UNHEX(SHA2(?, 256))
               AND s.user_id = ? AND s.device_id = ? AND k.claimed_ts IS NULL GROUP BY s.scope_id",
        )
        .bind(user_bytes)
        .bind(device_bytes)
        .bind(user_bytes)
        .bind(device_bytes)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(bytes, count)| Ok((text(bytes)?, count)))
            .collect()
    }

    /// Return the algorithms whose current fallback key has not yet been claimed.
    pub async fn unused_fallback_algorithms(
        &self,
        user: &UserId,
        device: &DeviceId,
    ) -> Result<Vec<String>> {
        let user_bytes = user.as_str().as_bytes();
        let device_bytes = device.as_str().as_bytes();
        let rows: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT s.algorithm FROM one_time_key_scopes s JOIN fallback_keys f USING (scope_id)
             WHERE s.user_hash = UNHEX(SHA2(?, 256)) AND s.device_hash = UNHEX(SHA2(?, 256))
               AND s.user_id = ? AND s.device_id = ? AND NOT f.used",
        )
        .bind(user_bytes)
        .bind(device_bytes)
        .bind(user_bytes)
        .bind(device_bytes)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(text).collect()
    }

    /// Atomically consume the oldest key, or return the reusable fallback after marking it used.
    pub async fn claim_one_time_key(
        &self,
        user: &UserId,
        device: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>> {
        let mut tx = self.pool.begin().await?;
        let Some(scope) = lock_scope(&mut tx, user, device, algorithm, false).await? else {
            tx.commit().await?;
            return Ok(None);
        };
        // MIN compares the entire binary ID on timestamp ties. Sorting a BLOB in
        // an ORDER BY could stop at max_sort_length bytes on long identifiers.
        let mut row: Option<(Vec<u8>, Json<serde_json::Value>)> = sqlx::query_as(
            "SELECT k.key_id, k.key_json FROM one_time_keys k
             JOIN (SELECT created_ts, MIN(key_id) AS key_id FROM one_time_keys
                   WHERE scope_id = ? AND claimed_ts IS NULL
                   GROUP BY created_ts ORDER BY created_ts LIMIT 1) oldest
               ON k.created_ts = oldest.created_ts AND k.key_id = oldest.key_id WHERE k.scope_id = ?",
        )
        .bind(scope)
        .bind(scope)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((id, _)) = &row {
            sqlx::query(
                "UPDATE one_time_keys SET claimed_ts = ?
                 WHERE scope_id = ? AND key_hash = UNHEX(SHA2(?, 256)) AND key_id = ?",
            )
            .bind(now_ts())
            .bind(scope)
            .bind(id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        } else {
            row = sqlx::query_as("SELECT key_id, key_json FROM fallback_keys WHERE scope_id = ?")
                .bind(scope)
                .fetch_optional(&mut *tx)
                .await?;
            if row.is_some() {
                sqlx::query("UPDATE fallback_keys SET used = TRUE WHERE scope_id = ?")
                    .bind(scope)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        let key = match row {
            Some((id, Json(key))) => Some(OneTimeKeyRow {
                algorithm: algorithm.to_owned(),
                key_id: text(id)?,
                key,
            }),
            None => None,
        };
        tx.commit().await?;
        Ok(key)
    }
}

#[cfg(test)]
mod tests;
