use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedServerName, OwnedServerSigningKeyId, ServerName, ServerSigningKeyId};
use sqlx::{MySql, Row, Transaction, mysql::MySqlRow, types::Json};

use super::MySqlStore;
use crate::{Error, KeyStore, LocalSigningKey, RemoteVerifyKey, Result, Ts};

fn id_text(row: &MySqlRow, column: &str) -> Result<String> {
    String::from_utf8(row.try_get(column)?).map_err(|e| Error::Corrupt(e.to_string()))
}

fn corrupt_id(e: ruma::IdParseError) -> Error {
    Error::Corrupt(e.to_string())
}

fn remote_key(row: &MySqlRow) -> Result<RemoteVerifyKey> {
    Ok(RemoteVerifyKey {
        server_name: OwnedServerName::try_from(id_text(row, "server_name")?).map_err(corrupt_id)?,
        key_id: OwnedServerSigningKeyId::try_from(id_text(row, "key_id")?).map_err(corrupt_id)?,
        verify_key_b64: row.try_get("verify_key_b64")?,
        valid_until_ts: row.try_get("valid_until_ts")?,
        expired_ts: row.try_get("expired_ts")?,
        fetched_ts: row.try_get("fetched_ts")?,
        fetched_from: OwnedServerName::try_from(id_text(row, "fetched_from")?)
            .map_err(corrupt_id)?,
        key_json: row.try_get("key_json")?,
    })
}

// InnoDB's primary-key index uses the binary bytes, including case and trailing spaces.
// Check limits here as well as in DDL so non-strict server SQL modes cannot truncate IDs.
fn validate_id_len(id: &str, max_bytes: usize) -> Result<()> {
    if id.len() > max_bytes {
        return Err(Error::Refused(format!(
            "identifier exceeds MySQL's {max_bytes}-byte storage limit"
        )));
    }
    Ok(())
}

async fn insert_local(
    tx: &mut Transaction<'_, MySql>,
    key_id: &ServerSigningKeyId,
    seed: &str,
    created_ts: Ts,
    expired_ts: Option<Ts>,
) -> Result<bool> {
    validate_id_len(key_id.as_str(), 2048)?;
    let result = sqlx::query(
        "INSERT INTO server_signing_keys (key_id, seed_b64, created_ts, expired_ts)
         VALUES (?, ?, ?, ?)",
    )
    .bind(key_id.as_str().as_bytes())
    .bind(seed)
    .bind(created_ts)
    .bind(expired_ts)
    .execute(&mut **tx)
    .await;
    match result {
        Ok(_) => Ok(true),
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(false),
        Err(error) => Err(error.into()),
    }
}

impl MySqlStore {
    async fn local_key_transaction(&self) -> Result<Transaction<'_, MySql>> {
        let mut tx = self.pool.begin().await?;
        // A persistent singleton provides a row to lock on an empty first boot.
        sqlx::query("SELECT singleton FROM asaroton_signing_lock WHERE singleton=1 FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
        Ok(tx)
    }
}

#[retry_deadlocks]
#[async_trait]
impl KeyStore for MySqlStore {
    async fn local_signing_keys(&self) -> Result<Vec<LocalSigningKey>> {
        let keys = sqlx::query(
            "SELECT key_id, seed_b64, created_ts, expired_ts
             FROM server_signing_keys ORDER BY created_ts, key_id",
        )
        .fetch_all(&self.pool)
        .await?;
        keys.iter()
            .map(|row| {
                Ok(LocalSigningKey {
                    key_id: OwnedServerSigningKeyId::try_from(id_text(row, "key_id")?)
                        .map_err(corrupt_id)?,
                    seed_b64: row.try_get("seed_b64")?,
                    created_ts: row.try_get("created_ts")?,
                    expired_ts: row.try_get("expired_ts")?,
                })
            })
            .collect()
    }

    async fn try_initialize_local_signing_key(
        &self,
        key_id: &ServerSigningKeyId,
        seed_b64: &str,
        created_ts: Ts,
    ) -> Result<bool> {
        let mut tx = self.local_key_transaction().await?;
        let active = sqlx::query(
            "SELECT key_id FROM server_signing_keys WHERE expired_ts IS NULL LIMIT 1 FOR SHARE",
        )
        .fetch_optional(&mut *tx)
        .await?;
        let inserted = if active.is_some() {
            false
        } else {
            insert_local(&mut tx, key_id, seed_b64, created_ts, None).await?
        };
        tx.commit().await?;
        Ok(inserted)
    }

    async fn add_local_signing_key(&self, key: LocalSigningKey) -> Result<()> {
        let mut tx = self.local_key_transaction().await?;
        insert_local(
            &mut tx,
            &key.key_id,
            &key.seed_b64,
            key.created_ts,
            key.expired_ts,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn expire_local_signing_key(&self, key_id: &str, expired_ts: Ts) -> Result<()> {
        let mut tx = self.local_key_transaction().await?;
        sqlx::query("UPDATE server_signing_keys SET expired_ts = ? WHERE key_id = ?")
            .bind(expired_ts)
            .bind(key_id.as_bytes())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn remote_verify_keys(&self, server_name: &ServerName) -> Result<Vec<RemoteVerifyKey>> {
        sqlx::query("SELECT * FROM remote_server_keys WHERE server_name = ? ORDER BY key_id")
            .bind(server_name.as_str().as_bytes())
            .fetch_all(&self.pool)
            .await?
            .iter()
            .map(remote_key)
            .collect()
    }

    async fn remote_verify_keys_for(
        &self,
        server_name: &ServerName,
        key_ids: &[String],
    ) -> Result<Vec<RemoteVerifyKey>> {
        sqlx::query(
            "SELECT k.* FROM remote_server_keys k WHERE k.server_name = ?
             AND k.key_id IN (
                 SELECT CAST(ids.wanted AS BINARY)
                 FROM JSON_TABLE(?, '$[*]' COLUMNS (wanted LONGTEXT CHARACTER SET utf8mb4 PATH '$')) AS ids
             ) ORDER BY k.key_id",
        )
        .bind(server_name.as_str().as_bytes())
        .bind(Json(key_ids))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(remote_key)
        .collect()
    }

    async fn store_remote_verify_keys(&self, keys: Vec<RemoteVerifyKey>) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for key in keys {
            validate_id_len(key.server_name.as_str(), 255)?;
            validate_id_len(key.key_id.as_str(), 2048)?;
            validate_id_len(key.fetched_from.as_str(), 255)?;
            // MySQL evaluates assignments from left to right. Advance the validity
            // timestamp last so every field sees the same existing cache horizon.
            sqlx::query(
                "INSERT INTO remote_server_keys
                 (server_name, key_id, verify_key_b64, valid_until_ts, expired_ts, fetched_ts, fetched_from, key_json)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?) AS incoming
                 ON DUPLICATE KEY UPDATE
                   verify_key_b64 = IF(incoming.valid_until_ts >= remote_server_keys.valid_until_ts, incoming.verify_key_b64, remote_server_keys.verify_key_b64),
                   expired_ts = IF(incoming.valid_until_ts >= remote_server_keys.valid_until_ts, incoming.expired_ts, remote_server_keys.expired_ts),
                   fetched_ts = IF(incoming.valid_until_ts >= remote_server_keys.valid_until_ts, incoming.fetched_ts, remote_server_keys.fetched_ts),
                   fetched_from = IF(incoming.valid_until_ts >= remote_server_keys.valid_until_ts, incoming.fetched_from, remote_server_keys.fetched_from),
                   key_json = IF(incoming.valid_until_ts >= remote_server_keys.valid_until_ts, incoming.key_json, remote_server_keys.key_json),
                   valid_until_ts = GREATEST(incoming.valid_until_ts, remote_server_keys.valid_until_ts)",
            )
            .bind(key.server_name.as_str().as_bytes())
            .bind(key.key_id.as_str().as_bytes())
            .bind(key.verify_key_b64)
            .bind(key.valid_until_ts)
            .bind(key.expired_ts)
            .bind(key.fetched_ts)
            .bind(key.fetched_from.as_str().as_bytes())
            .bind(key.key_json)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
