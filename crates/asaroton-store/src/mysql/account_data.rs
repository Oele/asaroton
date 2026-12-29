use asaroton_core::canonical::value_from_stored;
use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedRoomId, RoomId, UserId};
use serde_json::Value;
use sqlx::{MySql, Transaction, types::Json};

use super::{MySqlStore, streams};
use crate::{AccountData, AccountDataStore, Error, Result, SyncStream};

#[cfg(test)]
mod tests;

#[derive(sqlx::FromRow)]
struct AccountDataRow {
    room_id: Vec<u8>,
    data_type: Vec<u8>,
    content: Json<Value>,
    stream_id: i64,
}

impl TryFrom<AccountDataRow> for AccountData {
    type Error = Error;

    fn try_from(row: AccountDataRow) -> Result<Self> {
        let utf8 =
            |value| String::from_utf8(value).map_err(|error| Error::Corrupt(error.to_string()));
        let room_id = if row.room_id.is_empty() {
            None
        } else {
            Some(
                OwnedRoomId::try_from(utf8(row.room_id)?)
                    .map_err(|e| Error::Corrupt(e.to_string()))?,
            )
        };
        Ok(Self {
            room_id,
            data_type: utf8(row.data_type)?,
            content: row.content.0,
            stream_id: row.stream_id,
        })
    }
}

async fn write_account_data(
    tx: &mut Transaction<'_, MySql>,
    user_id: &UserId,
    room_id: Option<&RoomId>,
    data_type: &str,
    content: &Value,
) -> Result<i64> {
    let position = streams::advance(tx, SyncStream::AccountData).await?;
    let user = user_id.as_str().as_bytes();
    let room = room_id.map_or("", RoomId::as_str).as_bytes();
    let kind = data_type.as_bytes();
    // InnoDB cannot uniquely index an arbitrary-length tuple. All writers take
    // the same stream lock before checking the complete, byte-exact key.
    let updated = sqlx::query(
        "UPDATE account_data SET content=?, stream_id=?
         WHERE user_id=? AND room_id=? AND data_type=?",
    )
    .bind(Json(content))
    .bind(position)
    .bind(user)
    .bind(room)
    .bind(kind)
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() == 0 {
        sqlx::query(
            "INSERT INTO account_data (user_id,room_id,data_type,content,stream_id)
             VALUES (?,?,?,?,?)",
        )
        .bind(user)
        .bind(room)
        .bind(kind)
        .bind(Json(content))
        .bind(position)
        .execute(&mut **tx)
        .await?;
    }
    Ok(position)
}

async fn lock_filters(tx: &mut Transaction<'_, MySql>, user: &[u8]) -> Result<()> {
    sqlx::query(
        "INSERT INTO filter_locks (user_hash) VALUES (UNHEX(SHA2(?,256)))
         ON DUPLICATE KEY UPDATE user_hash=filter_locks.user_hash",
    )
    .bind(user)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[retry_deadlocks]
#[async_trait]
impl AccountDataStore for MySqlStore {
    async fn set_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
        content: &Value,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let position = write_account_data(&mut tx, user_id, room_id, data_type, content).await?;
        tx.commit().await?;
        Ok(position)
    }

    async fn get_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
    ) -> Result<Option<AccountData>> {
        sqlx::query_as::<_, AccountDataRow>(
            "SELECT room_id, data_type, content, stream_id FROM account_data
             WHERE user_id=? AND room_id=? AND data_type=? AND NOT deleted",
        )
        .bind(user_id.as_str().as_bytes())
        .bind(room_id.map_or("", RoomId::as_str).as_bytes())
        .bind(data_type.as_bytes())
        .fetch_optional(&self.pool)
        .await?
        .map(AccountData::try_from)
        .transpose()
    }

    async fn delete_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        let position = streams::advance(&mut tx, SyncStream::AccountData).await?;
        let updated = sqlx::query(
            "UPDATE account_data SET content='{}', stream_id=?
             WHERE user_id=? AND room_id=? AND data_type=? AND NOT deleted",
        )
        .bind(position)
        .bind(user_id.as_str().as_bytes())
        .bind(room_id.map_or("", RoomId::as_str).as_bytes())
        .bind(data_type.as_bytes())
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(position))
    }

    async fn account_data_since(&self, user_id: &UserId, since: i64) -> Result<Vec<AccountData>> {
        sqlx::query_as::<_, AccountDataRow>(
            "SELECT room_id,data_type,content,stream_id FROM account_data
             WHERE user_id=? AND stream_id>? ORDER BY stream_id",
        )
        .bind(user_id.as_str().as_bytes())
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(AccountData::try_from)
        .collect()
    }

    async fn account_data_of_type(
        &self,
        user_id: &UserId,
        data_type: &str,
    ) -> Result<Vec<AccountData>> {
        sqlx::query_as::<_, AccountDataRow>(
            "SELECT room_id,data_type,content,stream_id FROM account_data
             WHERE user_id=? AND data_type=? AND NOT deleted ORDER BY stream_id",
        )
        .bind(user_id.as_str().as_bytes())
        .bind(data_type.as_bytes())
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(AccountData::try_from)
        .collect()
    }

    async fn max_account_data_stream_id(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT GREATEST(COALESCE((SELECT MAX(stream_id) FROM account_data),0),
                             COALESCE((SELECT MAX(stream_id) FROM push_rules),0))",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    async fn erase_account_data(&self, user_id: &UserId) -> Result<()> {
        let user = user_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::AccountData).await?;
        lock_filters(&mut tx, user).await?;
        for statement in [
            "DELETE FROM account_data WHERE user_id=?",
            "DELETE FROM push_rules WHERE user_id=?",
            "DELETE FROM filters WHERE user_id=?",
            "DELETE FROM filter_locks WHERE user_hash=UNHEX(SHA2(?,256))",
            "DELETE k FROM key_backup_keys k JOIN key_backup_versions v ON v.id=k.version_pk
             JOIN key_backup_users u ON u.id=v.user_pk WHERE u.user_hash=UNHEX(SHA2(?,256))",
            "DELETE v FROM key_backup_versions v JOIN key_backup_users u ON u.id=v.user_pk
             WHERE u.user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM key_backup_users WHERE user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM cross_signing_keys WHERE user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM key_signatures WHERE target_user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM key_signatures WHERE signing_user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM receipts WHERE user_hash=UNHEX(SHA2(?,256))",
            "DELETE FROM thread_subscriptions WHERE user_hash=UNHEX(SHA2(?,256))",
            "DELETE r FROM support_reads r JOIN support_requests q ON q.request_id=r.request_id
             WHERE q.account_id=?",
            "DELETE FROM support_requests WHERE account_id=?",
        ] {
            sqlx::query(statement).bind(user).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn create_filter(&self, user_id: &UserId, filter: &Value) -> Result<i64> {
        let user = user_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        lock_filters(&mut tx, user).await?;
        // This transaction's first consistent read follows any preceding writer's
        // commit. Imported filter IDs also participate in the next allocation.
        let max: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(filter_id),0) FROM filters WHERE user_id=?")
                .bind(user)
                .fetch_one(&mut *tx)
                .await?;
        let next = max
            .checked_add(1)
            .ok_or_else(|| Error::Refused("filter IDs exhausted".into()))?;
        sqlx::query("INSERT INTO filters (user_id,filter_id,filter_json) VALUES (?,?,?)")
            .bind(user)
            .bind(next)
            .bind(Json(filter))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(next)
    }

    async fn get_filter(&self, user_id: &UserId, filter_id: i64) -> Result<Option<Value>> {
        Ok(sqlx::query_scalar::<_, Json<Value>>(
            "SELECT filter_json FROM filters WHERE user_id=? AND filter_id=?",
        )
        .bind(user_id.as_str().as_bytes())
        .bind(filter_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|j| j.0))
    }
}

impl MySqlStore {
    /// Read saved push rules and their account-data stream position.
    pub async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(Value, i64)>> {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT ruleset, stream_id FROM push_rules WHERE user_id=?",
        )
        .bind(user_id.as_str().as_bytes())
        .fetch_optional(&self.pool)
        .await?
        .map(|(rules, p)| Ok((value_from_stored(&rules)?, p)))
        .transpose()
    }

    /// Publish push rules to the stream shared with account data.
    pub async fn set_push_rules(&self, user_id: &UserId, ruleset: &Value) -> Result<i64> {
        let user = user_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let position = streams::advance(&mut tx, SyncStream::AccountData).await?;
        let updated = sqlx::query("UPDATE push_rules SET ruleset=?, stream_id=? WHERE user_id=?")
            .bind(Json(ruleset))
            .bind(position)
            .bind(user)
            .execute(&mut *tx)
            .await?;
        if updated.rows_affected() == 0 {
            sqlx::query("INSERT INTO push_rules (user_id,ruleset,stream_id) VALUES (?,?,?)")
                .bind(user)
                .bind(Json(ruleset))
                .bind(position)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(position)
    }
}
