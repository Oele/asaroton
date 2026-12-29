//! Account data, push rules and per-user sync filters.

use asaroton_core::canonical::value_from_stored;
use async_trait::async_trait;
use ruma::{OwnedRoomId, RoomId, UserId};
use serde_json::Value;
use sqlx::types::Json;

use super::{SqliteStore, streams::advance};
use crate::{AccountData, AccountDataStore, Error, Result, SyncStream};

#[derive(sqlx::FromRow)]
struct AccountDataRow {
    room_id: String,
    data_type: String,
    content: Json<Value>,
    stream_id: i64,
}

impl TryFrom<AccountDataRow> for AccountData {
    type Error = Error;

    fn try_from(row: AccountDataRow) -> Result<Self> {
        let room_id = if row.room_id.is_empty() {
            None
        } else {
            Some(OwnedRoomId::try_from(row.room_id).map_err(|e| Error::Corrupt(e.to_string()))?)
        };
        Ok(Self {
            room_id,
            data_type: row.data_type,
            content: row.content.0,
            stream_id: row.stream_id,
        })
    }
}

#[async_trait]
impl AccountDataStore for SqliteStore {
    async fn set_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
        content: &Value,
    ) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let position = advance(&mut tx, SyncStream::AccountData).await?;
        sqlx::query(
            "INSERT INTO account_data (user_id, room_id, data_type, content, stream_id)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (user_id, room_id, data_type) DO UPDATE SET
                content = excluded.content, stream_id = excluded.stream_id",
        )
        .bind(user_id.as_str())
        .bind(room_id.map_or("", RoomId::as_str))
        .bind(data_type)
        .bind(Json(content))
        .bind(position)
        .execute(&mut *tx)
        .await?;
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
             WHERE user_id = ? AND room_id = ? AND data_type = ? AND json(content) <> '{}'",
        )
        .bind(user_id.as_str())
        .bind(room_id.map_or("", RoomId::as_str))
        .bind(data_type)
        .fetch_optional(&self.readers)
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
        let room = room_id.map_or("", RoomId::as_str);
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM account_data WHERE user_id = ? AND room_id = ?
             AND data_type = ? AND json(content) <> '{}')",
        )
        .bind(user_id.as_str())
        .bind(room)
        .bind(data_type)
        .fetch_one(&mut *tx)
        .await?;
        if !exists {
            tx.commit().await?;
            return Ok(None);
        }
        let position = advance(&mut tx, SyncStream::AccountData).await?;
        sqlx::query(
            "UPDATE account_data SET content = '{}', stream_id = ?
             WHERE user_id = ? AND room_id = ? AND data_type = ?",
        )
        .bind(position)
        .bind(user_id.as_str())
        .bind(room)
        .bind(data_type)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(position))
    }

    async fn account_data_since(&self, user_id: &UserId, since: i64) -> Result<Vec<AccountData>> {
        let rows = sqlx::query_as::<_, AccountDataRow>(
            "SELECT room_id, data_type, content, stream_id FROM account_data
             WHERE user_id = ? AND stream_id > ? ORDER BY stream_id",
        )
        .bind(user_id.as_str())
        .bind(since)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(AccountData::try_from).collect()
    }

    async fn account_data_of_type(
        &self,
        user_id: &UserId,
        data_type: &str,
    ) -> Result<Vec<AccountData>> {
        let rows = sqlx::query_as::<_, AccountDataRow>(
            "SELECT room_id, data_type, content, stream_id FROM account_data
             WHERE user_id = ? AND data_type = ? AND json(content) <> '{}' ORDER BY room_id",
        )
        .bind(user_id.as_str())
        .bind(data_type)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(AccountData::try_from).collect()
    }

    async fn max_account_data_stream_id(&self) -> Result<i64> {
        // This method reports rows still present, like the PostgreSQL implementation.
        // The sync checkpoint must also remember positions whose rows have been erased.
        Ok(sqlx::query_scalar(
            "SELECT MAX(COALESCE((SELECT MAX(stream_id) FROM account_data), 0),
                        COALESCE((SELECT MAX(stream_id) FROM push_rules), 0))",
        )
        .fetch_one(&self.readers)
        .await?)
    }

    async fn erase_account_data(&self, user_id: &UserId) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        for statement in [
            "DELETE FROM account_data WHERE user_id = ?",
            "DELETE FROM push_rules WHERE user_id = ?",
            "DELETE FROM filters WHERE user_id = ?",
            "DELETE FROM key_backup_keys WHERE user_id = ?",
            "DELETE FROM key_backup_versions WHERE user_id = ?",
            "DELETE FROM cross_signing_keys WHERE user_id = ?",
            "DELETE FROM key_signatures WHERE target_user_id = ?1 OR signing_user_id = ?1",
            "DELETE FROM receipts WHERE user_id = ?",
            "DELETE FROM thread_subscriptions WHERE user_id = ?",
            "DELETE FROM support_reads WHERE request_id IN
                 (SELECT request_id FROM support_requests WHERE account_id = ?)",
            "DELETE FROM support_requests WHERE account_id = ?",
        ] {
            sqlx::query(statement)
                .bind(user_id.as_str())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn create_filter(&self, user_id: &UserId, filter: &Value) -> Result<i64> {
        // The writer obtains the SQLite lock before reading this user's previous maximum.
        Ok(sqlx::query_scalar(
            "INSERT INTO filters (user_id, filter_id, filter_json)
             SELECT ?1, COALESCE(MAX(filter_id), 0) + 1, ?2 FROM filters WHERE user_id = ?1
             RETURNING filter_id",
        )
        .bind(user_id.as_str())
        .bind(Json(filter))
        .fetch_one(&self.writer)
        .await?)
    }

    async fn get_filter(&self, user_id: &UserId, id: i64) -> Result<Option<Value>> {
        Ok(sqlx::query_scalar::<_, Json<Value>>(
            "SELECT filter_json FROM filters WHERE user_id = ? AND filter_id = ?",
        )
        .bind(user_id.as_str())
        .bind(id)
        .fetch_optional(&self.readers)
        .await?
        .map(|value| value.0))
    }
}

impl SqliteStore {
    /// The user's saved push rules and the position that published them.
    pub async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(Value, i64)>> {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT ruleset, stream_id FROM push_rules WHERE user_id = ?",
        )
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?
        .map(|(rules, id)| Ok((value_from_stored(&rules)?, id)))
        .transpose()
    }

    /// Store the user's push rules in the same stream as other account data.
    pub async fn set_push_rules(&self, user_id: &UserId, ruleset: &Value) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let position = advance(&mut tx, SyncStream::AccountData).await?;
        sqlx::query(
            "INSERT INTO push_rules (user_id, ruleset, stream_id) VALUES (?, ?, ?)
             ON CONFLICT (user_id) DO UPDATE SET ruleset = excluded.ruleset, stream_id = excluded.stream_id",
        )
        .bind(user_id.as_str())
        .bind(Json(ruleset))
        .bind(position)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(position)
    }
}
