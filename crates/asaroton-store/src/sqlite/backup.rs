//! Versioned room-key backups. Each key mutation publishes its new etag and count atomically.

use async_trait::async_trait;
use ruma::{OwnedRoomId, RoomId, UserId};
use serde_json::Value;
use sqlx::{Row, Sqlite, Transaction, types::Json};

use super::SqliteStore;
use crate::{BackupKey, BackupVersion, Error, KeyBackupStore, Result};

fn version_number(version: &str) -> Option<i64> {
    version.parse().ok().filter(|n| *n > 0)
}

impl SqliteStore {
    async fn begin_backup_key_update(
        &self,
        user: &UserId,
        version: i64,
    ) -> Result<(Transaction<'static, Sqlite>, i64)> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let etag = sqlx::query_scalar(
            "UPDATE key_backup_versions SET etag = etag + 1
             WHERE user_id = ? AND version = ? AND NOT deleted RETURNING etag",
        )
        .bind(user.as_str())
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound("backup version"))?;
        Ok((tx, etag))
    }
}

async fn finish_backup_key_update(
    mut tx: Transaction<'_, Sqlite>,
    user: &UserId,
    version: i64,
    etag: i64,
) -> Result<(i64, i64)> {
    let count = sqlx::query_scalar(
        "SELECT COUNT(*) FROM key_backup_keys WHERE user_id = ? AND version = ?",
    )
    .bind(user.as_str())
    .bind(version)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((etag, count))
}

#[async_trait]
impl KeyBackupStore for SqliteStore {
    async fn create_backup_version(&self, user: &UserId, algorithm: &Value) -> Result<String> {
        // The INSERT takes SQLite's writer lock before it selects the user's next number.
        // A tombstone keeps the number reserved when the last active version is deleted.
        let number: i64 = sqlx::query_scalar(
            "INSERT INTO key_backup_versions (user_id, version, algorithm)
             VALUES (?1, (SELECT COALESCE(MAX(version), 0) + 1 FROM key_backup_versions WHERE user_id = ?1), ?2)
             RETURNING version",
        )
        .bind(user.as_str()).bind(Json(algorithm)).fetch_one(&self.writer).await?;
        Ok(number.to_string())
    }

    async fn get_backup_version(
        &self,
        user: &UserId,
        version: Option<&str>,
    ) -> Result<Option<BackupVersion>> {
        let number = match version {
            Some(raw) => {
                let Some(number) = version_number(raw) else {
                    return Ok(None);
                };
                Some(number)
            }
            None => None,
        };
        let row: Option<(i64, Json<Value>, i64, i64)> = sqlx::query_as(
            "SELECT v.version, v.algorithm, v.etag,
                    (SELECT COUNT(*) FROM key_backup_keys k WHERE k.user_id = v.user_id AND k.version = v.version)
             FROM key_backup_versions v WHERE v.user_id = ?1 AND NOT v.deleted AND (?2 IS NULL OR v.version = ?2)
             ORDER BY v.version DESC LIMIT 1",
        )
        .bind(user.as_str()).bind(number).fetch_optional(&self.readers).await?;
        Ok(
            row.map(|(number, Json(algorithm), etag, count)| BackupVersion {
                version: number.to_string(),
                algorithm,
                etag,
                count,
            }),
        )
    }

    async fn update_backup_version(
        &self,
        user: &UserId,
        version: &str,
        algorithm: &Value,
    ) -> Result<bool> {
        let Some(n) = version_number(version) else {
            return Ok(false);
        };
        let result = sqlx::query(
            "UPDATE key_backup_versions SET algorithm = ? WHERE user_id = ? AND version = ? AND NOT deleted",
        )
        .bind(Json(algorithm)).bind(user.as_str()).bind(n).execute(&self.writer).await?;
        Ok(result.rows_affected() != 0)
    }

    async fn delete_backup_version(&self, user: &UserId, version: &str) -> Result<bool> {
        let Some(n) = version_number(version) else {
            return Ok(false);
        };
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let result = sqlx::query(
            "UPDATE key_backup_versions SET deleted = 1 WHERE user_id = ? AND version = ? AND NOT deleted",
        )
        .bind(user.as_str()).bind(n).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM key_backup_keys WHERE user_id = ? AND version = ?")
            .bind(user.as_str())
            .bind(n)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(result.rows_affected() != 0)
    }

    async fn put_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        keys: &[BackupKey],
    ) -> Result<(i64, i64)> {
        let n = version_number(version).ok_or(Error::NotFound("backup version"))?;
        let (mut tx, etag) = self.begin_backup_key_update(user, n).await?;
        for key in keys {
            // BackupKey::should_be_replaced_by: verified wins first, then the smaller
            // (first message index, forwarded count). A tie keeps the stored ciphertext.
            sqlx::query(
                "INSERT INTO key_backup_keys
                 (user_id, version, room_id, session_id, first_message_index, forwarded_count, is_verified, session_data)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (user_id, version, room_id, session_id) DO UPDATE SET
                    first_message_index = excluded.first_message_index,
                    forwarded_count = excluded.forwarded_count,
                    is_verified = excluded.is_verified,
                    session_data = excluded.session_data
                 WHERE excluded.is_verified > key_backup_keys.is_verified
                    OR (excluded.is_verified = key_backup_keys.is_verified
                        AND (excluded.first_message_index, excluded.forwarded_count) <
                            (key_backup_keys.first_message_index, key_backup_keys.forwarded_count))",
            )
            .bind(user.as_str()).bind(n).bind(key.room_id.as_str()).bind(&key.session_id)
            .bind(key.first_message_index).bind(key.forwarded_count).bind(key.is_verified)
            .bind(Json(&key.data)).execute(&mut *tx).await?;
        }
        finish_backup_key_update(tx, user, n, etag).await
    }

    async fn get_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        room: Option<&RoomId>,
        session: Option<&str>,
    ) -> Result<Vec<BackupKey>> {
        let Some(n) = version_number(version) else {
            return Ok(Vec::new());
        };
        let rows = sqlx::query(
            "SELECT room_id, session_id, first_message_index, forwarded_count, is_verified, session_data
             FROM key_backup_keys WHERE user_id = ?1 AND version = ?2
                AND (?3 IS NULL OR room_id = ?3) AND (?4 IS NULL OR session_id = ?4)
             ORDER BY room_id, session_id",
        )
        .bind(user.as_str()).bind(n).bind(room.map(RoomId::as_str)).bind(session)
        .fetch_all(&self.readers).await?;
        rows.iter()
            .map(|row| {
                Ok(BackupKey {
                    room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?)
                        .map_err(|e| Error::Corrupt(format!("room id: {e}")))?,
                    session_id: row.try_get("session_id")?,
                    first_message_index: row.try_get("first_message_index")?,
                    forwarded_count: row.try_get("forwarded_count")?,
                    is_verified: row.try_get("is_verified")?,
                    data: row.try_get::<Json<Value>, _>("session_data")?.0,
                })
            })
            .collect()
    }

    async fn delete_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        room: Option<&RoomId>,
        session: Option<&str>,
    ) -> Result<(i64, i64)> {
        let n = version_number(version).ok_or(Error::NotFound("backup version"))?;
        let (mut tx, etag) = self.begin_backup_key_update(user, n).await?;
        sqlx::query(
            "DELETE FROM key_backup_keys WHERE user_id = ?1 AND version = ?2
              AND (?3 IS NULL OR room_id = ?3) AND (?4 IS NULL OR session_id = ?4)",
        )
        .bind(user.as_str())
        .bind(n)
        .bind(room.map(RoomId::as_str))
        .bind(session)
        .execute(&mut *tx)
        .await?;
        finish_backup_key_update(tx, user, n, etag).await
    }
}
