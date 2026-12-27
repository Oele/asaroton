//! SQLite grants a single writer per database. Allocating a position in the
//! same transaction as the change ensures readers see both together. Counters
//! survive removal of their last row and are rolled back with failed writes.

use super::SqliteStore;
use crate::{Result, StreamOrdering, StreamPositions, SyncStream};
use sqlx::{Row, SqliteConnection};

/// Called on the writer's transaction. Historical events allocate negative
/// positions separately and never advance a client's live position.
pub(super) async fn advance(tx: &mut SqliteConnection, stream: SyncStream) -> Result<i64> {
    let name = match stream {
        SyncStream::Events => {
            return Ok(sqlx::query_scalar(
                "UPDATE event_stream_positions SET live = live + 1 WHERE singleton = 1 RETURNING live",
            )
            .fetch_one(tx)
            .await?);
        }
        SyncStream::AccountData => "account_data",
        SyncStream::Receipts => "receipts",
        SyncStream::ToDevice => "to_device",
        SyncStream::DeviceLists => "device_lists",
        SyncStream::ThreadSubscriptions => "thread_subscriptions",
        SyncStream::ProfileUpdates => "profile_updates",
    };
    Ok(sqlx::query_scalar(
        "UPDATE sync_stream_positions SET position = position + 1 WHERE name = ? RETURNING position",
    )
    .bind(name)
    .fetch_one(tx)
    .await?)
}

impl SqliteStore {
    /// Last event position delivered to an application service.
    pub async fn appservice_position(&self, appservice_id: &str) -> Result<Option<StreamOrdering>> {
        Ok(sqlx::query_scalar(
            "SELECT stream_ordering FROM appservice_positions WHERE appservice_id = ?",
        )
        .bind(appservice_id)
        .fetch_optional(&self.readers)
        .await?)
    }

    pub async fn set_appservice_position(
        &self,
        appservice_id: &str,
        position: StreamOrdering,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO appservice_positions (appservice_id, stream_ordering) VALUES (?, ?)
             ON CONFLICT (appservice_id) DO UPDATE SET stream_ordering = excluded.stream_ordering",
        )
        .bind(appservice_id)
        .bind(position)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    /// One read snapshot for the complete incremental sync cursor. A missing
    /// counter makes the query fail instead of silently resetting a client's position.
    pub async fn stream_positions(&self) -> Result<StreamPositions> {
        let row = sqlx::query(
            "SELECT e.live AS events, a.position AS account_data, r.position AS receipts,
                    t.position AS to_device, d.position AS device_lists,
                    s.position AS thread_subscriptions, p.position AS profile_updates
             FROM event_stream_positions AS e
             JOIN sync_stream_positions AS a ON a.name = 'account_data'
             JOIN sync_stream_positions AS r ON r.name = 'receipts'
             JOIN sync_stream_positions AS t ON t.name = 'to_device'
             JOIN sync_stream_positions AS d ON d.name = 'device_lists'
             JOIN sync_stream_positions AS s ON s.name = 'thread_subscriptions'
             JOIN sync_stream_positions AS p ON p.name = 'profile_updates'
             WHERE e.singleton = 1",
        )
        .fetch_one(&self.readers)
        .await?;
        let events = row.try_get("events")?;
        self.state_changes.handed_out(events);
        Ok(StreamPositions {
            events,
            account_data: row.try_get("account_data")?,
            receipts: row.try_get("receipts")?,
            to_device: row.try_get("to_device")?,
            device_lists: row.try_get("device_lists")?,
            thread_subscriptions: row.try_get("thread_subscriptions")?,
            profile_updates: row.try_get("profile_updates")?,
        })
    }
}
