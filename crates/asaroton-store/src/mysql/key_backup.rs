//! Versioned room-key backups. A batch publishes its ciphertexts, count and etag together.

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedRoomId, RoomId, UserId};
use serde_json::Value;
use sqlx::{MySql, QueryBuilder, Row, Transaction, types::Json};

use super::MySqlStore;
use crate::{BackupKey, BackupVersion, Error, KeyBackupStore, Result};

#[cfg(test)]
mod tests;

fn parse_version(raw: &str) -> Option<i64> {
    raw.parse::<i64>().ok().filter(|n| *n > 0)
}

/// Lock an active version before any consistent read in a write transaction.
/// Writers to different versions may share the same owner row; writers to the
/// same version cannot read stale quality metadata or publish an out-of-date count.
async fn lock_version(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    version: i64,
) -> Result<Option<(i64, i64)>> {
    let owner = user.as_str().as_bytes();
    Ok(sqlx::query_as(
        "SELECT v.id,v.etag FROM key_backup_users u JOIN key_backup_versions v ON v.user_pk=u.id
         WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=? AND v.version=? AND NOT v.deleted
         FOR SHARE OF u FOR UPDATE OF v",
    )
    .bind(owner)
    .bind(owner)
    .bind(version)
    .fetch_optional(&mut **tx)
    .await?)
}

async fn finish_mutation(
    mut tx: Transaction<'_, MySql>,
    version_pk: i64,
    old_etag: i64,
) -> Result<(i64, i64)> {
    let etag = old_etag
        .checked_add(1)
        .ok_or_else(|| Error::Refused("key backup etag exhausted".into()))?;
    sqlx::query("UPDATE key_backup_versions SET etag=? WHERE id=?")
        .bind(etag)
        .bind(version_pk)
        .execute(&mut *tx)
        .await?;
    let count = sqlx::query_scalar("SELECT COUNT(*) FROM key_backup_keys WHERE version_pk=?")
        .bind(version_pk)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok((etag, count))
}

async fn put_key(tx: &mut Transaction<'_, MySql>, version_pk: i64, key: &BackupKey) -> Result<()> {
    let room = key.room_id.as_str().as_bytes();
    let session = key.session_id.as_bytes();
    // The version lock protects an absent session too. Compare the full IDs:
    // on a digest collision the eventual INSERT fails and the batch rolls back.
    let old: Option<(i64, i64, i64, bool)> = sqlx::query_as(
        "SELECT id,first_message_index,forwarded_count,is_verified FROM key_backup_keys
         WHERE version_pk=? AND room_hash=UNHEX(SHA2(?,256)) AND room_id=?
           AND session_hash=UNHEX(SHA2(?,256)) AND session_id=?",
    )
    .bind(version_pk)
    .bind(room)
    .bind(room)
    .bind(session)
    .bind(session)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((id, first_message_index, forwarded_count, is_verified)) = old {
        let current = BackupKey {
            room_id: key.room_id.clone(),
            session_id: key.session_id.clone(),
            first_message_index,
            forwarded_count,
            is_verified,
            data: Value::Null,
        };
        if current.should_be_replaced_by(key) {
            sqlx::query(
                "UPDATE key_backup_keys SET first_message_index=?,forwarded_count=?,
                 is_verified=?,session_data=? WHERE id=?",
            )
            .bind(key.first_message_index)
            .bind(key.forwarded_count)
            .bind(key.is_verified)
            .bind(Json(&key.data))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        }
    } else {
        sqlx::query(
            "INSERT INTO key_backup_keys
             (version_pk,room_id,session_id,first_message_index,forwarded_count,
              is_verified,session_data) VALUES (?,?,?,?,?,?,?)",
        )
        .bind(version_pk)
        .bind(room)
        .bind(session)
        .bind(key.first_message_index)
        .bind(key.forwarded_count)
        .bind(key.is_verified)
        .bind(Json(&key.data))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

fn filter_keys(query: &mut QueryBuilder<MySql>, room: Option<&RoomId>, session: Option<&str>) {
    if let Some(room) = room {
        let room = room.as_str().as_bytes();
        query
            .push(" AND k.room_hash=UNHEX(SHA2(")
            .push_bind(room)
            .push(",256)) AND k.room_id=")
            .push_bind(room);
    }
    if let Some(session) = session {
        let session = session.as_bytes();
        query
            .push(" AND k.session_hash=UNHEX(SHA2(")
            .push_bind(session)
            .push(",256)) AND k.session_id=")
            .push_bind(session);
    }
}

#[retry_deadlocks]
#[async_trait]
impl KeyBackupStore for MySqlStore {
    async fn create_backup_version(&self, user: &UserId, algorithm: &Value) -> Result<String> {
        let owner = user.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO key_backup_users (user_id) VALUES (?)
             ON DUPLICATE KEY UPDATE id=key_backup_users.id",
        )
        .bind(owner)
        .execute(&mut *tx)
        .await?;
        let (user_pk, last_version): (i64, i64) = sqlx::query_as(
            "SELECT id,last_version FROM key_backup_users
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
        )
        .bind(owner)
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| Error::Refused("key backup user digest collision".into()))?;
        let version = last_version
            .checked_add(1)
            .ok_or_else(|| Error::Refused("key backup version exhausted".into()))?;
        sqlx::query("UPDATE key_backup_users SET last_version=? WHERE id=?")
            .bind(version)
            .bind(user_pk)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO key_backup_versions (user_pk,version,algorithm) VALUES (?,?,?)")
            .bind(user_pk)
            .bind(version)
            .bind(Json(algorithm))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(version.to_string())
    }

    async fn get_backup_version(
        &self,
        user: &UserId,
        version: Option<&str>,
    ) -> Result<Option<BackupVersion>> {
        let number = version.and_then(parse_version);
        if version.is_some() && number.is_none() {
            return Ok(None);
        }
        let owner = user.as_str().as_bytes();
        let row: Option<(i64, Json<Value>, i64, i64)> = sqlx::query_as(
            "SELECT v.version,v.algorithm,v.etag,
                    (SELECT COUNT(*) FROM key_backup_keys k WHERE k.version_pk=v.id)
             FROM key_backup_users u JOIN key_backup_versions v ON v.user_pk=u.id
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=? AND NOT v.deleted
               AND (? IS NULL OR v.version=?) ORDER BY v.version DESC LIMIT 1",
        )
        .bind(owner)
        .bind(owner)
        .bind(number)
        .bind(number)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(n, Json(algorithm), etag, count)| BackupVersion {
            version: n.to_string(),
            algorithm,
            etag,
            count,
        }))
    }

    async fn update_backup_version(
        &self,
        user: &UserId,
        version: &str,
        algorithm: &Value,
    ) -> Result<bool> {
        let Some(n) = parse_version(version) else {
            return Ok(false);
        };
        let mut tx = self.pool.begin().await?;
        let Some((id, _)) = lock_version(&mut tx, user, n).await? else {
            return Ok(false);
        };
        sqlx::query("UPDATE key_backup_versions SET algorithm=? WHERE id=?")
            .bind(Json(algorithm))
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_backup_version(&self, user: &UserId, version: &str) -> Result<bool> {
        let Some(n) = parse_version(version) else {
            return Ok(false);
        };
        let mut tx = self.pool.begin().await?;
        let Some((id, _)) = lock_version(&mut tx, user, n).await? else {
            return Ok(false);
        };
        sqlx::query("DELETE FROM key_backup_keys WHERE version_pk=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE key_backup_versions SET deleted=TRUE WHERE id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn put_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        keys: &[BackupKey],
    ) -> Result<(i64, i64)> {
        let n = parse_version(version).ok_or(Error::NotFound("backup version"))?;
        let mut tx = self.pool.begin().await?;
        let (id, etag) = lock_version(&mut tx, user, n)
            .await?
            .ok_or(Error::NotFound("backup version"))?;
        for key in keys {
            put_key(&mut tx, id, key).await?;
        }
        finish_mutation(tx, id, etag).await
    }

    async fn get_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        room: Option<&RoomId>,
        session: Option<&str>,
    ) -> Result<Vec<BackupKey>> {
        let Some(n) = parse_version(version) else {
            return Ok(Vec::new());
        };
        let owner = user.as_str().as_bytes();
        let mut query = QueryBuilder::<MySql>::new(
            "SELECT CONVERT(k.room_id USING utf8mb4) AS room,
                    CONVERT(k.session_id USING utf8mb4) AS session_id,
                    k.first_message_index,k.forwarded_count,k.is_verified,k.session_data
             FROM key_backup_keys k JOIN key_backup_versions v ON v.id=k.version_pk
             JOIN key_backup_users u ON u.id=v.user_pk WHERE u.user_hash=UNHEX(SHA2(",
        );
        query
            .push_bind(owner)
            .push(",256)) AND u.user_id=")
            .push_bind(owner)
            .push(" AND NOT v.deleted AND v.version=")
            .push_bind(n);
        filter_keys(&mut query, room, session);
        let rows = query.build().fetch_all(&self.pool).await?;
        let mut keys = Vec::with_capacity(rows.len());
        for row in rows {
            keys.push(BackupKey {
                room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room")?)
                    .map_err(|e| Error::Corrupt(format!("room id: {e}")))?,
                session_id: row.try_get("session_id")?,
                first_message_index: row.try_get("first_message_index")?,
                forwarded_count: row.try_get("forwarded_count")?,
                is_verified: row.try_get("is_verified")?,
                data: row.try_get::<Json<Value>, _>("session_data")?.0,
            });
        }
        // InnoDB only considers max_sort_length bytes when sorting BLOB values.
        keys.sort_unstable_by(|a, b| (&a.room_id, &a.session_id).cmp(&(&b.room_id, &b.session_id)));
        Ok(keys)
    }

    async fn delete_backup_keys(
        &self,
        user: &UserId,
        version: &str,
        room: Option<&RoomId>,
        session: Option<&str>,
    ) -> Result<(i64, i64)> {
        let n = parse_version(version).ok_or(Error::NotFound("backup version"))?;
        let mut tx = self.pool.begin().await?;
        let (id, etag) = lock_version(&mut tx, user, n)
            .await?
            .ok_or(Error::NotFound("backup version"))?;
        let mut query =
            QueryBuilder::<MySql>::new("DELETE k FROM key_backup_keys k WHERE k.version_pk=");
        query.push_bind(id);
        filter_keys(&mut query, room, session);
        query.build().execute(&mut *tx).await?;
        finish_mutation(tx, id, etag).await
    }
}
