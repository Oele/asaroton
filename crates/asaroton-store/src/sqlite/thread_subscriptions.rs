use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, UserId};
use sqlx::{Row, sqlite::SqliteRow};

use super::{SqliteStore, streams};
use crate::{Error, Result, SyncStream, ThreadSubscription, ThreadSubscriptionStore};

/// Between two bounds that are always given: SQLite takes only a plain one into the index.
pub(super) const CHANGES: &str = "SELECT * FROM thread_subscriptions
      WHERE user_id = ?1 AND stream_id > ?2 AND stream_id < ?3 AND (NOT ?4 OR subscribed)
      ORDER BY stream_id DESC LIMIT ?5";

fn subscription(row: &SqliteRow) -> Result<ThreadSubscription> {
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

impl SqliteStore {
    async fn set_thread_subscription(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
        automatic: bool,
        unsubscribed_at: Option<i64>,
    ) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let next = streams::advance(&mut tx, SyncStream::ThreadSubscriptions).await?;
        sqlx::query(
            "INSERT INTO thread_subscriptions(user_id, room_id, thread_root, subscribed, automatic, stream_id, unsubscribed_at)
             VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (user_id, room_id, thread_root) DO UPDATE SET
               subscribed = excluded.subscribed, automatic = excluded.automatic,
               stream_id = excluded.stream_id, unsubscribed_at = excluded.unsubscribed_at",
        )
        .bind(user.as_str()).bind(room.as_str()).bind(root.as_str())
        .bind(unsubscribed_at.is_none()).bind(automatic).bind(next).bind(unsubscribed_at)
        .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(next)
    }
}

#[async_trait]
impl ThreadSubscriptionStore for SqliteStore {
    async fn get_thread_subscription(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
    ) -> Result<Option<ThreadSubscription>> {
        sqlx::query("SELECT * FROM thread_subscriptions WHERE user_id = ? AND room_id = ? AND thread_root = ?")
            .bind(user.as_str()).bind(room.as_str()).bind(root.as_str()).fetch_optional(&self.readers).await?
            .as_ref().map(subscription).transpose()
    }

    async fn subscribe_thread(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
        automatic: bool,
    ) -> Result<i64> {
        self.set_thread_subscription(user, room, root, automatic, None)
            .await
    }

    async fn unsubscribe_thread(
        &self,
        user: &UserId,
        room: &RoomId,
        root: &EventId,
        at: i64,
    ) -> Result<i64> {
        self.set_thread_subscription(user, room, root, false, Some(at))
            .await
    }

    async fn thread_subscription_changes(
        &self,
        user: &UserId,
        above: Option<i64>,
        below: Option<i64>,
        limit: usize,
        subscribed_only: bool,
    ) -> Result<Vec<ThreadSubscription>> {
        sqlx::query(CHANGES)
            .bind(user.as_str())
            .bind(above.unwrap_or(i64::MIN))
            .bind(below.unwrap_or(i64::MAX))
            .bind(subscribed_only)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.readers)
            .await?
            .iter()
            .map(subscription)
            .collect()
    }

    async fn max_thread_subscription_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id), 0) FROM thread_subscriptions")
                .fetch_one(&self.readers)
                .await?,
        )
    }
}
