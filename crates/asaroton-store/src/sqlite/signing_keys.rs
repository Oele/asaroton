use async_trait::async_trait;
use ruma::{OwnedServerName, OwnedServerSigningKeyId, ServerName, ServerSigningKeyId};
use sqlx::{Row, sqlite::SqliteRow, types::Json};

use super::SqliteStore;
use crate::{Error, KeyStore, LocalSigningKey, RemoteVerifyKey, Result, Ts};

fn corrupt_id(e: ruma::IdParseError) -> Error {
    Error::Corrupt(e.to_string())
}

fn remote_key(row: &SqliteRow) -> Result<RemoteVerifyKey> {
    Ok(RemoteVerifyKey {
        server_name: OwnedServerName::try_from(row.try_get::<String, _>("server_name")?)
            .map_err(corrupt_id)?,
        key_id: OwnedServerSigningKeyId::try_from(row.try_get::<String, _>("key_id")?)
            .map_err(corrupt_id)?,
        verify_key_b64: row.try_get("verify_key_b64")?,
        valid_until_ts: row.try_get("valid_until_ts")?,
        expired_ts: row.try_get("expired_ts")?,
        fetched_ts: row.try_get("fetched_ts")?,
        fetched_from: OwnedServerName::try_from(row.try_get::<String, _>("fetched_from")?)
            .map_err(corrupt_id)?,
        key_json: row.try_get("key_json")?,
    })
}

#[async_trait]
impl KeyStore for SqliteStore {
    async fn local_signing_keys(&self) -> Result<Vec<LocalSigningKey>> {
        sqlx::query("SELECT key_id, seed_b64, created_ts, expired_ts FROM server_signing_keys ORDER BY created_ts, key_id")
            .fetch_all(&self.readers)
            .await?
            .into_iter()
            .map(|r| Ok(LocalSigningKey {
                key_id: OwnedServerSigningKeyId::try_from(r.try_get::<String, _>("key_id")?).map_err(corrupt_id)?,
                seed_b64: r.try_get("seed_b64")?,
                created_ts: r.try_get("created_ts")?,
                expired_ts: r.try_get("expired_ts")?,
            }))
            .collect()
    }

    async fn try_initialize_local_signing_key(
        &self,
        key_id: &ServerSigningKeyId,
        seed_b64: &str,
        created_ts: Ts,
    ) -> Result<bool> {
        let inserted = sqlx::query(
            "INSERT INTO server_signing_keys (key_id, seed_b64, created_ts)
             SELECT ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM server_signing_keys WHERE expired_ts IS NULL)
             ON CONFLICT (key_id) DO NOTHING",
        )
        .bind(key_id.as_str())
        .bind(seed_b64)
        .bind(created_ts)
        .execute(&self.writer)
        .await?;
        Ok(inserted.rows_affected() == 1)
    }

    async fn add_local_signing_key(&self, key: LocalSigningKey) -> Result<()> {
        sqlx::query(
            "INSERT INTO server_signing_keys (key_id, seed_b64, created_ts, expired_ts)
             VALUES (?, ?, ?, ?) ON CONFLICT (key_id) DO NOTHING",
        )
        .bind(key.key_id.as_str())
        .bind(key.seed_b64)
        .bind(key.created_ts)
        .bind(key.expired_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn expire_local_signing_key(&self, key_id: &str, expired_ts: Ts) -> Result<()> {
        sqlx::query("UPDATE server_signing_keys SET expired_ts = ? WHERE key_id = ?")
            .bind(expired_ts)
            .bind(key_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn remote_verify_keys(&self, server_name: &ServerName) -> Result<Vec<RemoteVerifyKey>> {
        sqlx::query("SELECT * FROM remote_server_keys WHERE server_name = ?")
            .bind(server_name.as_str())
            .fetch_all(&self.readers)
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
            "SELECT * FROM remote_server_keys WHERE server_name = ?
             AND key_id IN (SELECT value FROM json_each(?))",
        )
        .bind(server_name.as_str())
        .bind(Json(key_ids))
        .fetch_all(&self.readers)
        .await?
        .iter()
        .map(remote_key)
        .collect()
    }

    async fn store_remote_verify_keys(&self, keys: Vec<RemoteVerifyKey>) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        for key in keys {
            sqlx::query(
                "INSERT INTO remote_server_keys
                 (server_name,key_id,verify_key_b64,valid_until_ts,expired_ts,fetched_ts,fetched_from,key_json)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (server_name,key_id) DO UPDATE SET
                    verify_key_b64 = excluded.verify_key_b64, valid_until_ts = excluded.valid_until_ts,
                    expired_ts = excluded.expired_ts, fetched_ts = excluded.fetched_ts,
                    fetched_from = excluded.fetched_from, key_json = excluded.key_json
                 WHERE excluded.valid_until_ts >= remote_server_keys.valid_until_ts",
            )
            .bind(key.server_name.as_str())
            .bind(key.key_id.as_str())
            .bind(key.verify_key_b64)
            .bind(key.valid_until_ts)
            .bind(key.expired_ts)
            .bind(key.fetched_ts)
            .bind(key.fetched_from.as_str())
            .bind(key.key_json)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
