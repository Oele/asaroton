//! Published device-list changes and private stream reservations for imported devices.

use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use sqlx::{MySql, MySqlConnection, Transaction};

use super::{MySqlStore, federation, streams};
use crate::{Error, KeyNews, Result, SyncStream, now_ts, parse_ids};

#[cfg(test)]
mod tests;

/// Always lock the public position first. After a private reservation a later
/// publication must skip its entire range, including across connections.
async fn allocation_start(tx: &mut Transaction<'_, MySql>) -> Result<i64> {
    let published = streams::lock(tx, SyncStream::DeviceLists).await?;
    let reserved: i64 = sqlx::query_scalar(
        "SELECT position FROM device_list_reservations WHERE singleton=1 FOR UPDATE",
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(published.max(reserved))
}

fn range_end(start: i64, size: i64) -> Result<i64> {
    start
        .checked_add(size)
        .ok_or_else(|| Error::Refused("device list stream exhausted".into()))
}

pub(super) async fn record_change(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    device: Option<&DeviceId>,
    only_for: Option<&UserId>,
) -> Result<i64> {
    let at = range_end(allocation_start(tx).await?, 1)?;
    sqlx::query(
        "INSERT INTO device_list_changes (stream_id,user_id,device_id,changed_ts,only_for)
         VALUES (?,?,?,?,?)",
    )
    .bind(at)
    .bind(user.as_str().as_bytes())
    .bind(device.map(|d| d.as_str().as_bytes()))
    .bind(now_ts())
    .bind(only_for.map(|u| u.as_str().as_bytes()))
    .execute(&mut **tx)
    .await?;
    sqlx::query("UPDATE sync_stream_positions SET position=? WHERE name='device_lists'")
        .bind(at)
        .execute(&mut **tx)
        .await?;
    Ok(at)
}

async fn change_before(
    conn: &mut MySqlConnection,
    user: &UserId,
    before: i64,
) -> Result<Option<i64>> {
    let name = user.as_str().as_bytes();
    Ok(sqlx::query_scalar(
        "SELECT MAX(stream_id) FROM device_list_changes
         WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND device_id IS NOT NULL AND stream_id<?",
    )
    .bind(name)
    .bind(name)
    .bind(before)
    .fetch_one(conn)
    .await?)
}

/// Returns the place of the last one in the stream.
pub(super) async fn record_news(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    news: &[KeyNews],
) -> Result<Option<i64>> {
    let mut last = None;
    for news in news {
        let at = record_change(tx, user, news.device.as_deref(), None).await?;
        last = Some(at);
        if news.servers.is_empty() {
            continue;
        }
        let before = change_before(&mut *tx, user, at).await?;
        let edu = news.edu_at(at, before);
        let outgoing = (news.servers.iter())
            .map(|server| (server.clone(), edu.clone()))
            .collect();
        federation::enqueue_device_edus(&mut *tx, outgoing, now_ts()).await?;
    }
    Ok(last)
}

async fn current_devices(
    conn: &mut MySqlConnection,
    user: &UserId,
) -> Result<Vec<(String, Option<i64>)>> {
    let name = user.as_str().as_bytes();
    let mut devices: Vec<(String, Option<i64>)> = sqlx::query_as(
        "SELECT CONVERT(d.device_id USING utf8mb4),
                (SELECT MAX(c.stream_id) FROM device_list_changes c
                  WHERE c.user_hash=u.user_hash AND c.device_hash=d.device_hash
                    AND c.user_id=u.user_id AND c.device_id=d.device_id)
           FROM users u JOIN devices d ON d.user_pk=u.id
          WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?",
    )
    .bind(name)
    .bind(name)
    .fetch_all(conn)
    .await?;
    // MySQL's BLOB ORDER BY compares only max_sort_length bytes.
    devices.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    Ok(devices)
}

impl MySqlStore {
    pub async fn add_device_list_change(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let at = record_change(&mut tx, user, device, None).await?;
        tx.commit().await?;
        Ok(at)
    }

    pub async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>> {
        let viewer = viewer.as_str().as_bytes();
        // Keep one row per full user identity, including users with the same
        // long BLOB prefix. The bounds apply to both sides of deduplication.
        let users = sqlx::query_scalar(
            "SELECT CONVERT(c.user_id USING utf8mb4) FROM device_list_changes c
             WHERE c.stream_id>? AND c.stream_id<=? AND (c.only_for IS NULL OR c.only_for=?)
               AND NOT EXISTS (SELECT 1 FROM device_list_changes prior
                               WHERE prior.user_hash=c.user_hash AND prior.user_id=c.user_id
                                 AND prior.stream_id>? AND prior.stream_id<c.stream_id
                                 AND (prior.only_for IS NULL OR prior.only_for=?))
             ORDER BY c.stream_id",
        )
        .bind(since)
        .bind(to)
        .bind(viewer)
        .bind(since)
        .bind(viewer)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(users))
    }

    pub async fn max_device_list_stream_id(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COALESCE(MAX(stream_id),0) FROM device_list_changes")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn previous_device_change(&self, user: &UserId, before: i64) -> Result<Option<i64>> {
        change_before(&mut *self.pool.acquire().await?, user, before).await
    }

    pub async fn device_stream_ids(&self, user: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>> {
        // A single snapshot suffices for the usual case (all devices already
        // have changes); it also works on a read-only database.
        let devices = current_devices(&mut *self.pool.acquire().await?, user).await?;
        let recorded: Option<Vec<_>> = devices
            .into_iter()
            .map(|(device, position)| position.map(|at| (device.into(), at)))
            .collect();
        if let Some(recorded) = recorded {
            return Ok(recorded);
        }

        // Re-read after acquiring the allocator lock. A real device change may
        // have committed since the first read; its recorded number takes priority.
        let mut tx = self.pool.begin().await?;
        let mut next = allocation_start(&mut tx).await?;
        let mut result = Vec::new();
        let start = next;
        for (device, position) in current_devices(&mut tx, user).await? {
            let at = match position {
                Some(at) => at,
                None => {
                    next = range_end(next, 1)?;
                    next
                }
            };
            result.push((device.into(), at));
        }
        if next > start {
            sqlx::query("UPDATE device_list_reservations SET position=? WHERE singleton=1")
                .bind(next)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(result)
    }
}
