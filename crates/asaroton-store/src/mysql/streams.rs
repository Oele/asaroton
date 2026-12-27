//! Allocate live stream positions on the business transaction's connection.

use sqlx::{MySql, Row, Transaction};

use super::MySqlStore;
use crate::{Error, Result, StreamPositions, SyncStream};

fn name(stream: SyncStream) -> &'static str {
    match stream {
        SyncStream::Events => "events",
        SyncStream::AccountData => "account_data",
        SyncStream::Receipts => "receipts",
        SyncStream::ToDevice => "to_device",
        SyncStream::DeviceLists => "device_lists",
        SyncStream::ThreadSubscriptions => "thread_subscriptions",
        SyncStream::ProfileUpdates => "profile_updates",
    }
}

/// Keep subsequent writers on this stream behind the transaction until it ends.
pub(super) async fn lock(tx: &mut Transaction<'_, MySql>, stream: SyncStream) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT position FROM sync_stream_positions WHERE name=? FOR UPDATE")
            .bind(name(stream))
            .fetch_one(&mut **tx)
            .await?,
    )
}

pub(super) async fn advance(tx: &mut Transaction<'_, MySql>, stream: SyncStream) -> Result<i64> {
    let current = lock(tx, stream).await?;
    let next = current
        .checked_add(1)
        .ok_or_else(|| Error::Refused(format!("{} stream exhausted", name(stream))))?;
    sqlx::query("UPDATE sync_stream_positions SET position=? WHERE name=?")
        .bind(next)
        .bind(name(stream))
        .execute(&mut **tx)
        .await?;
    Ok(next)
}

impl MySqlStore {
    /// Read all committed sync checkpoints from the same statement snapshot.
    pub async fn stream_positions(&self) -> Result<StreamPositions> {
        let row = sqlx::query(
            "SELECT MAX(CASE WHEN name='events' THEN position END) AS events,
                    MAX(CASE WHEN name='account_data' THEN position END) AS account_data,
                    MAX(CASE WHEN name='receipts' THEN position END) AS receipts,
                    MAX(CASE WHEN name='to_device' THEN position END) AS to_device,
                    MAX(CASE WHEN name='device_lists' THEN position END) AS device_lists,
                    MAX(CASE WHEN name='thread_subscriptions' THEN position END) AS thread_subscriptions,
                    MAX(CASE WHEN name='profile_updates' THEN position END) AS profile_updates
             FROM sync_stream_positions",
        ).fetch_one(&self.pool).await?;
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

    pub async fn appservice_position(&self, appservice_id: &str) -> Result<Option<i64>> {
        let service = appservice_id.as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT stream_ordering FROM appservice_positions
             WHERE service_hash=UNHEX(SHA2(?,256)) AND appservice_id=?",
        )
        .bind(service)
        .bind(service)
        .fetch_optional(&self.pool)
        .await?)
    }

    pub async fn set_appservice_position(&self, appservice_id: &str, position: i64) -> Result<()> {
        let service = appservice_id.as_bytes();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO appservice_positions (appservice_id,stream_ordering) VALUES (?,?) AS new
             ON DUPLICATE KEY UPDATE stream_ordering=new.stream_ordering",
        )
        .bind(service)
        .bind(position)
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT appservice_id=? FROM appservice_positions
            WHERE service_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(service)
        .bind(service)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused(
                "application service identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }
}
