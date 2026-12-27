//! Delayed sends, their transaction IDs, and the outcome retained for the sender.

use std::collections::HashMap;

use asaroton_core::sticky::{Sticky, StickyMarker};
use async_trait::async_trait;
use ruma::{
    DeviceId, EventId, OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
};
use serde_json::Value;
use sqlx::{Row, sqlite::SqliteRow, types::Json};

use super::SqliteStore;
use crate::{
    DelayedEvent, DelayedEventFinalised, DelayedEventStore, DueDelayedEvent, Error, Result, Ts,
    now_ts,
};

fn from_row(row: &SqliteRow) -> Result<DelayedEvent> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    let marker: Option<String> = row.try_get("sticky_marker")?;
    let duration: Option<i64> = row.try_get("sticky_duration_ms")?;
    let sticky = [StickyMarker::Stable, StickyMarker::Unstable]
        .into_iter()
        .find(|m| Some(m.key()) == marker.as_deref())
        .zip(duration.filter(|&ms| ms > 0))
        .map(|(marker, duration_ms)| Sticky {
            marker,
            duration_ms,
        });
    let finalised = match row.try_get("finalised_ts")? {
        Some(ts) => Some(DelayedEventFinalised {
            ts,
            event_id: row.try_get("finalised_event_id")?,
            error: row
                .try_get::<Option<Json<Value>>, _>("finalised_error")?
                .map(|j| j.0),
        }),
        None => None,
    };
    Ok(DelayedEvent {
        delay_id: row.try_get("delay_id")?,
        user_id: OwnedUserId::try_from(row.try_get::<String, _>("user_id")?).map_err(corrupt)?,
        device_id: row
            .try_get::<Option<String>, _>("device_id")?
            .map(OwnedDeviceId::from),
        room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?).map_err(corrupt)?,
        event_type: row.try_get("event_type")?,
        state_key: row.try_get("state_key")?,
        content: row.try_get::<Json<Value>, _>("content")?.0,
        delay_ms: row.try_get("delay_ms")?,
        running_since: row.try_get("running_since")?,
        txn_id: row.try_get("txn_id")?,
        finalised,
        sticky,
    })
}

/// Mark a pending event as sent; `false` if it is not pending, or not `due` when it has to be.
pub(super) async fn sent(
    conn: &mut sqlx::SqliteConnection,
    delay_id: &str,
    event_id: &EventId,
    now: Ts,
    due: bool,
) -> Result<bool> {
    let user: Option<String> = sqlx::query_scalar(
        "UPDATE delayed_events SET finalised_ts = ?1, finalised_event_id = ?2
         WHERE delay_id = ?3 AND finalised_ts IS NULL AND (NOT ?4 OR running_since + delay_ms <= ?1)
         RETURNING user_id",
    )
    .bind(now)
    .bind(event_id.as_str())
    .bind(delay_id)
    .bind(due)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(user) = user else {
        return Ok(false);
    };
    sqlx::query(
        "INSERT INTO event_delay_ids (event_id, user_id, delay_id) VALUES (?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
    )
    .bind(event_id.as_str())
    .bind(user)
    .bind(delay_id)
    .execute(conn)
    .await?;
    Ok(true)
}

#[async_trait]
impl DelayedEventStore for SqliteStore {
    async fn add_delayed_event(&self, ev: &DelayedEvent) -> Result<()> {
        sqlx::query(
            "INSERT INTO delayed_events
               (delay_id, user_id, device_id, room_id, event_type, state_key, content, delay_ms,
                running_since, txn_id, created_ts, sticky_marker, sticky_duration_ms, finalised_ts, finalised_event_id, finalised_error)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&ev.delay_id)
        .bind(ev.user_id.as_str())
        .bind(ev.device_id.as_deref().map(DeviceId::as_str))
        .bind(ev.room_id.as_str())
        .bind(&ev.event_type)
        .bind(&ev.state_key)
        .bind(Json(&ev.content))
        .bind(ev.delay_ms)
        .bind(ev.running_since)
        .bind(&ev.txn_id)
        .bind(now_ts())
        .bind(ev.sticky.map(|s| s.marker.key()))
        .bind(ev.sticky.map(|s| s.duration_ms))
        .bind(ev.finalised.as_ref().map(|f| f.ts))
        .bind(ev.finalised.as_ref().and_then(|f| f.event_id.as_deref()))
        .bind(ev.finalised.as_ref().and_then(|f| f.error.as_ref()).map(sqlx::types::Json))
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn get_delayed_event(&self, delay_id: &str) -> Result<Option<DelayedEvent>> {
        sqlx::query("SELECT * FROM delayed_events WHERE delay_id = ? AND finalised_ts IS NULL")
            .bind(delay_id)
            .fetch_optional(&self.readers)
            .await?
            .as_ref()
            .map(from_row)
            .transpose()
    }

    async fn get_delayed_event_any(&self, delay_id: &str) -> Result<Option<DelayedEvent>> {
        sqlx::query("SELECT * FROM delayed_events WHERE delay_id = ?")
            .bind(delay_id)
            .fetch_optional(&self.readers)
            .await?
            .as_ref()
            .map(from_row)
            .transpose()
    }

    async fn delayed_event_by_txn(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
    ) -> Result<Option<DelayedEvent>> {
        sqlx::query(
            "SELECT * FROM delayed_events WHERE user_id = ? AND COALESCE(device_id, '') = ? AND txn_id = ?",
        )
        .bind(user_id.as_str())
        .bind(device_id.map_or("", DeviceId::as_str))
        .bind(txn_id)
        .fetch_optional(&self.readers)
        .await?
        .as_ref()
        .map(from_row)
        .transpose()
    }

    async fn delayed_events_for_user(&self, user_id: &UserId) -> Result<Vec<DelayedEvent>> {
        let rows = sqlx::query(
            "SELECT * FROM delayed_events WHERE user_id = ? AND finalised_ts IS NULL ORDER BY created_ts, delay_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(from_row).collect()
    }

    async fn finalise_delayed_event(&self, delay_id: &str, now: Ts) -> Result<bool> {
        let claimed = sqlx::query(
            "UPDATE delayed_events SET finalised_ts = ? WHERE delay_id = ? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(delay_id)
        .execute(&self.writer)
        .await?;
        Ok(claimed.rows_affected() != 0)
    }

    async fn delayed_event_sent(
        &self,
        delay_id: &str,
        event_id: &EventId,
        now: Ts,
    ) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let settled = sent(&mut tx, delay_id, event_id, now, false).await?;
        tx.commit().await?;
        Ok(settled)
    }

    async fn delayed_event_failed(&self, delay_id: &str, error: &Value, now: Ts) -> Result<bool> {
        let failed = sqlx::query(
            "UPDATE delayed_events SET finalised_ts = ?, finalised_error = ?
             WHERE delay_id = ? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(Json(error))
        .bind(delay_id)
        .execute(&self.writer)
        .await?;
        Ok(failed.rows_affected() != 0)
    }

    async fn prune_finalised_delayed_events(&self, before: Ts, keep_per_user: i64) -> Result<u64> {
        let removed = sqlx::query(
            "DELETE FROM delayed_events WHERE delay_id IN (
                SELECT delay_id FROM (
                    SELECT delay_id, finalised_ts, row_number() OVER (
                        PARTITION BY user_id ORDER BY finalised_ts DESC, delay_id) AS n
                    FROM delayed_events WHERE finalised_ts IS NOT NULL
                ) WHERE finalised_ts < ? OR n > ?
             )",
        )
        .bind(before)
        .bind(keep_per_user)
        .execute(&self.writer)
        .await?;
        Ok(removed.rows_affected())
    }

    async fn delay_ids_for_events(
        &self,
        user_id: &UserId,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT event_id, delay_id FROM event_delay_ids WHERE user_id = ? AND event_id IN (SELECT value FROM json_each(?))",
        )
        .bind(user_id.as_str())
        .bind(Json(event_ids))
        .fetch_all(&self.readers)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|(id, delay)| Some((OwnedEventId::try_from(id).ok()?, delay)))
            .collect())
    }

    async fn restart_delayed_event(&self, delay_id: &str, now: Ts) -> Result<bool> {
        let updated = sqlx::query(
            "UPDATE delayed_events SET running_since = ? WHERE delay_id = ? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(delay_id)
        .execute(&self.writer)
        .await?;
        Ok(updated.rows_affected() != 0)
    }

    async fn due_delayed_events(&self, now: Ts) -> Result<Vec<DueDelayedEvent>> {
        let rows = sqlx::query(
            "SELECT delay_id, room_id, user_id FROM delayed_events
             WHERE finalised_ts IS NULL AND running_since + delay_ms <= ?
             ORDER BY running_since + delay_ms, created_ts, delay_id",
        )
        .bind(now)
        .fetch_all(&self.readers)
        .await?;
        rows.iter()
            .map(|row| {
                DueDelayedEvent::read(
                    row.try_get("delay_id")?,
                    row.try_get("room_id")?,
                    row.try_get("user_id")?,
                )
            })
            .collect()
    }

    async fn next_delayed_event_due(&self, now: Ts) -> Result<Option<Ts>> {
        Ok(sqlx::query_scalar(
            "SELECT MIN(running_since + delay_ms) FROM delayed_events
             WHERE finalised_ts IS NULL AND running_since + delay_ms > ?",
        )
        .bind(now)
        .fetch_one(&self.readers)
        .await?)
    }

    async fn remove_delayed_state_events(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<u64> {
        let removed = sqlx::query(
            "UPDATE delayed_events SET finalised_ts = ?
             WHERE room_id = ? AND event_type = ? AND state_key = ? AND finalised_ts IS NULL",
        )
        .bind(now_ts())
        .bind(room_id.as_str())
        .bind(event_type)
        .bind(state_key)
        .execute(&self.writer)
        .await?;
        Ok(removed.rows_affected())
    }

    async fn count_delayed_state_events(&self) -> Result<u64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delayed_events WHERE state_key IS NOT NULL AND finalised_ts IS NULL",
        )
        .fetch_one(&self.readers)
        .await?;
        Ok(count.unsigned_abs())
    }
}
