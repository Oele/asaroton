//! Current thread subscriptions and the cursor of their last change.

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, UserId};
use sqlx::{MySql, Row, Transaction, mysql::MySqlRow};

use super::{MySqlStore, streams};
use crate::{Error, Result, SyncStream, ThreadSubscription, ThreadSubscriptionStore};

#[cfg(test)]
mod tests;

const SELECT: &str = "SELECT CONVERT(room_id USING utf8mb4) AS room_id,
    CONVERT(thread_root USING utf8mb4) AS thread_root, subscribed, automatic, stream_id,
    unsubscribed_at FROM thread_subscriptions";

const IDENTITY: &str = "user_hash=UNHEX(SHA2(?,256)) AND user_id=?
    AND room_hash=UNHEX(SHA2(?,256)) AND room_id=?
    AND root_hash=UNHEX(SHA2(?,256)) AND thread_root=?";

fn subscription(row: &MySqlRow) -> Result<ThreadSubscription> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    Ok(ThreadSubscription {
        room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?).map_err(corrupt)?,
        thread_root: OwnedEventId::try_from(row.try_get::<String, _>("thread_root")?)
            .map_err(corrupt)?,
        subscribed: row.try_get("subscribed")?,
        automatic: row.try_get("automatic")?,
        stream_id: row.try_get("stream_id")?,
        unsubscribed_at: row.try_get("unsubscribed_at")?,
    })
}

async fn write_subscription(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    room: &RoomId,
    root: &EventId,
    automatic: bool,
    unsubscribed_at: Option<i64>,
) -> Result<i64> {
    let pos = streams::advance(tx, SyncStream::ThreadSubscriptions).await?;
    let user = user.as_str().as_bytes();
    let room = room.as_str().as_bytes();
    let root = root.as_str().as_bytes();
    // Update only the full, byte-exact identity. On a digest collision the
    // following INSERT fails and the cursor rolls back with the transaction.
    let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE thread_subscriptions SET subscribed=?, automatic=?, stream_id=?, unsubscribed_at=?
         WHERE {IDENTITY}"
    )))
    .bind(unsubscribed_at.is_none())
    .bind(automatic)
    .bind(pos)
    .bind(unsubscribed_at)
    .bind(user)
    .bind(user)
    .bind(room)
    .bind(room)
    .bind(root)
    .bind(root)
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() == 0 {
        sqlx::query(
            "INSERT INTO thread_subscriptions
             (user_id,room_id,thread_root,subscribed,automatic,stream_id,unsubscribed_at)
             VALUES (?,?,?,?,?,?,?)",
        )
        .bind(user)
        .bind(room)
        .bind(root)
        .bind(unsubscribed_at.is_none())
        .bind(automatic)
        .bind(pos)
        .bind(unsubscribed_at)
        .execute(&mut **tx)
        .await?;
    }
    Ok(pos)
}

#[retry_deadlocks]
#[async_trait]
impl ThreadSubscriptionStore for MySqlStore {
    async fn get_thread_subscription(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
    ) -> Result<Option<ThreadSubscription>> {
        let user = user.as_str().as_bytes();
        let room = room.as_str().as_bytes();
        let root = root.as_str().as_bytes();
        sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT} WHERE {IDENTITY}")))
            .bind(user)
            .bind(user)
            .bind(room)
            .bind(room)
            .bind(root)
            .bind(root)
            .fetch_optional(&self.pool)
            .await?
            .as_ref()
            .map(subscription)
            .transpose()
    }

    async fn subscribe_thread(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
        automatic: bool,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let pos = write_subscription(&mut tx, user, room, root, automatic, None).await?;
        tx.commit().await?;
        Ok(pos)
    }

    async fn unsubscribe_thread(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
        at: i64,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let pos = write_subscription(&mut tx, user, room, root, false, Some(at)).await?;
        tx.commit().await?;
        Ok(pos)
    }

    async fn thread_subscription_changes(
        &self,
        user: &UserId,
        above: Option<i64>,
        below: Option<i64>,
        limit: usize,
        subscribed_only: bool,
    ) -> Result<Vec<ThreadSubscription>> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "{SELECT} WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
               AND (? IS NULL OR stream_id>?) AND (? IS NULL OR stream_id<?)
               AND (NOT ? OR subscribed) ORDER BY stream_id DESC LIMIT ?"
        )))
        .bind(user.as_str().as_bytes())
        .bind(user.as_str().as_bytes())
        .bind(above)
        .bind(above)
        .bind(below)
        .bind(below)
        .bind(subscribed_only)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(subscription)
        .collect()
    }

    async fn max_thread_subscription_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id),0) FROM thread_subscriptions")
                .fetch_one(&self.pool)
                .await?,
        )
    }
}
