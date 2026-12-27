//! Scheduled sends, device-scoped retries and persistent sender-only outcome mappings.
use std::collections::HashMap;

use asaroton_core::sticky::{Sticky, StickyMarker};
use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{
    DeviceId, EventId, OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
};
use serde_json::Value;
use sqlx::{AssertSqlSafe, Row, mysql::MySqlRow, types::Json};

use super::MySqlStore;
use crate::{
    DelayedEvent, DelayedEventFinalised, DelayedEventStore, DueDelayedEvent, Error, Result, Ts,
    now_ts,
};

mod retention;
#[cfg(test)]
mod tests;

const COLUMNS: &str = "CONVERT(delay_id USING utf8mb4) AS delay_id,
    CONVERT(user_id USING utf8mb4) AS user_id, CONVERT(device_id USING utf8mb4) AS device_id,
    CONVERT(room_id USING utf8mb4) AS room_id, CONVERT(event_type USING utf8mb4) AS event_type,
    CONVERT(state_key USING utf8mb4) AS state_key, content, delay_ms, running_since,
    CONVERT(txn_id USING utf8mb4) AS txn_id, created_ts, due_ts, finalised_ts,
    CONVERT(finalised_event_id USING utf8mb4) AS finalised_event_id, finalised_error,
    sticky_marker, sticky_duration_ms";

const DELAY_ID: &str = "delay_hash=UNHEX(SHA2(?,256)) AND delay_id=?";
const TXN_SCOPE: &str = "user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
    AND txn_hash=UNHEX(SHA2(?,256)) AND user_id=? AND COALESCE(device_id,_binary'')=? AND txn_id=?";

fn select(predicate: &str) -> AssertSqlSafe<String> {
    AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM delayed_events WHERE {predicate}"
    ))
}

fn decode(row: &MySqlRow) -> Result<DelayedEvent> {
    let corrupt = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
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
                .map(|v| v.0),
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

fn ordered(rows: Vec<MySqlRow>) -> Result<Vec<DelayedEvent>> {
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let created: Ts = row.try_get("created_ts")?;
        events.push((created, decode(&row)?));
    }
    // A MySQL filesort on a BLOB compares only max_sort_length bytes of each ID.
    events.sort_unstable_by(|a, b| (a.0, &a.1.delay_id).cmp(&(b.0, &b.1.delay_id)));
    Ok(events.into_iter().map(|(_, event)| event).collect())
}

/// Mark a pending event as sent; `false` if it is not pending, or not `due` when it has to be.
pub(super) async fn sent(
    conn: &mut sqlx::MySqlConnection,
    delay_id: &str,
    event_id: &EventId,
    now: Ts,
    due: bool,
) -> Result<bool> {
    let delay_id = delay_id.as_bytes();
    let event_id = event_id.as_str().as_bytes();
    // An UPDATE reads the newest committed row (waiting for a restart's lock).
    let settled = sqlx::query(
        "UPDATE delayed_events SET finalised_ts=?,finalised_event_id=?
         WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=? AND finalised_ts IS NULL
           AND (NOT ? OR running_since+delay_ms<=?)",
    )
    .bind(now)
    .bind(event_id)
    .bind(delay_id)
    .bind(delay_id)
    .bind(due)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    if settled.rows_affected() == 0 {
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO event_delay_ids (event_id,user_id,delay_id)
         SELECT ?,user_id,delay_id FROM delayed_events
         WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=?
         ON DUPLICATE KEY UPDATE id=event_delay_ids.id",
    )
    .bind(event_id)
    .bind(delay_id)
    .bind(delay_id)
    .execute(&mut *conn)
    .await?;
    let exact: bool = sqlx::query_scalar(
        "SELECT event_id=? FROM event_delay_ids WHERE event_hash=UNHEX(SHA2(?,256)) FOR SHARE",
    )
    .bind(event_id)
    .bind(event_id)
    .fetch_one(conn)
    .await?;
    if !exact {
        return Err(Error::Refused(
            "delayed outcome event ID digest collision".into(),
        ));
    }
    Ok(true)
}

#[retry_deadlocks]
#[async_trait]
impl DelayedEventStore for MySqlStore {
    async fn add_delayed_event(&self, ev: &DelayedEvent) -> Result<()> {
        let delay_id = ev.delay_id.as_bytes();
        let user = ev.user_id.as_str().as_bytes();
        let device = ev.device_id.as_deref().map(|d| d.as_str().as_bytes());
        let txn = ev.txn_id.as_deref().map(str::as_bytes);
        let mut tx = self.pool.begin().await?;
        let insert = sqlx::query(
            "INSERT INTO delayed_events
               (delay_id,user_id,device_id,room_id,event_type,state_key,content,delay_ms,
                running_since,txn_id,created_ts,sticky_marker,sticky_duration_ms, finalised_ts, finalised_event_id, finalised_error)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?, ?, ?, ?)",
        )
        .bind(delay_id)
        .bind(user)
        .bind(device)
        .bind(ev.room_id.as_str().as_bytes())
        .bind(ev.event_type.as_bytes())
        .bind(ev.state_key.as_deref().map(str::as_bytes))
        .bind(Json(&ev.content))
        .bind(ev.delay_ms)
        .bind(ev.running_since)
        .bind(txn)
        .bind(now_ts())
        .bind(ev.sticky.map(|s| s.marker.key()))
        .bind(ev.sticky.map(|s| s.duration_ms))
        .bind(ev.finalised.as_ref().map(|f| f.ts))
        .bind(ev.finalised.as_ref().and_then(|f| f.event_id.as_deref()))
        .bind(ev.finalised.as_ref().and_then(|f| f.error.as_ref()).map(sqlx::types::Json))
        .execute(&mut *tx)
        .await;
        match insert {
            Ok(_) => tx.commit().await?,
            Err(sqlx::Error::Database(err)) if err.is_unique_violation() => {
                // Keep the native unique violation for a real retry (including a
                // finalised send). A digest match alone cannot identify its owner.
                let check = format!(
                    "SELECT id FROM delayed_events WHERE ({DELAY_ID}) OR ({TXN_SCOPE}) LIMIT 1 FOR SHARE"
                );
                let existing: Option<i64> = sqlx::query_scalar(AssertSqlSafe(check))
                    .bind(delay_id)
                    .bind(delay_id)
                    .bind(user)
                    .bind(device.unwrap_or_default())
                    .bind(txn)
                    .bind(user)
                    .bind(device.unwrap_or_default())
                    .bind(txn)
                    .fetch_optional(&mut *tx)
                    .await?;
                if existing.is_none() {
                    return Err(Error::Refused(
                        "delayed event identity digest collision".into(),
                    ));
                }
                return Err(sqlx::Error::Database(err).into());
            }
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }

    async fn get_delayed_event(&self, delay_id: &str) -> Result<Option<DelayedEvent>> {
        let row = sqlx::query(select(&format!("{DELAY_ID} AND finalised_ts IS NULL")))
            .bind(delay_id.as_bytes())
            .bind(delay_id.as_bytes())
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(decode).transpose()
    }

    async fn get_delayed_event_any(&self, delay_id: &str) -> Result<Option<DelayedEvent>> {
        let row = sqlx::query(select(DELAY_ID))
            .bind(delay_id.as_bytes())
            .bind(delay_id.as_bytes())
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(decode).transpose()
    }

    async fn delayed_event_by_txn(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        txn: &str,
    ) -> Result<Option<DelayedEvent>> {
        let user = user.as_str().as_bytes();
        let device = device.map_or("", DeviceId::as_str).as_bytes();
        let txn = txn.as_bytes();
        let row = sqlx::query(select(TXN_SCOPE))
            .bind(user)
            .bind(device)
            .bind(txn)
            .bind(user)
            .bind(device)
            .bind(txn)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(decode).transpose()
    }

    async fn delayed_events_for_user(&self, user: &UserId) -> Result<Vec<DelayedEvent>> {
        let user = user.as_str().as_bytes();
        let rows = sqlx::query(select(
            "user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND finalised_ts IS NULL",
        ))
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        ordered(rows)
    }

    async fn finalise_delayed_event(&self, delay_id: &str, now: Ts) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE delayed_events SET finalised_ts=?
             WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(delay_id.as_bytes())
        .bind(delay_id.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    async fn delayed_event_sent(
        &self,
        delay_id: &str,
        event_id: &EventId,
        now: Ts,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let settled = sent(&mut tx, delay_id, event_id, now, false).await?;
        tx.commit().await?;
        Ok(settled)
    }

    async fn delayed_event_failed(&self, delay_id: &str, error: &Value, now: Ts) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE delayed_events SET finalised_ts=?,finalised_error=?
             WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(Json(error))
        .bind(delay_id.as_bytes())
        .bind(delay_id.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    async fn prune_finalised_delayed_events(&self, before: Ts, keep_per_user: i64) -> Result<u64> {
        retention::prune(self, before, keep_per_user).await
    }

    async fn delay_ids_for_events(
        &self,
        user: &UserId,
        events: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, String>> {
        if events.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT CONVERT(m.event_id USING utf8mb4),CONVERT(m.delay_id USING utf8mb4)
             FROM JSON_TABLE(?, '$[*]' COLUMNS (ev LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
             JOIN event_delay_ids m ON m.event_hash=UNHEX(SHA2(CAST(ids.ev AS BINARY),256))
                                   AND m.event_id=CAST(ids.ev AS BINARY)
             WHERE m.user_id=?",
        )
        .bind(Json(events))
        .bind(user.as_str().as_bytes())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(event, delay)| {
                Ok((
                    OwnedEventId::try_from(event).map_err(|e| Error::Corrupt(e.to_string()))?,
                    delay,
                ))
            })
            .collect()
    }

    async fn restart_delayed_event(&self, delay_id: &str, now: Ts) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE delayed_events SET running_since=?
             WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=? AND finalised_ts IS NULL",
        )
        .bind(now)
        .bind(delay_id.as_bytes())
        .bind(delay_id.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    async fn due_delayed_events(&self, now: Ts) -> Result<Vec<DueDelayedEvent>> {
        let rows = sqlx::query(
            "SELECT CONVERT(delay_id USING utf8mb4) AS delay_id,
                CONVERT(room_id USING utf8mb4) AS room_id,
                CONVERT(user_id USING utf8mb4) AS user_id
             FROM delayed_events WHERE due_ts<=? ORDER BY due_ts,created_ts,id",
        )
        .bind(now)
        .fetch_all(&self.pool)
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
        Ok(
            sqlx::query_scalar("SELECT MIN(due_ts) FROM delayed_events WHERE due_ts>?")
                .bind(now)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    async fn remove_delayed_state_events(
        &self,
        room: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<u64> {
        let room = room.as_str().as_bytes();
        let event_type = event_type.as_bytes();
        let state_key = state_key.as_bytes();
        let result = sqlx::query(
            "UPDATE delayed_events SET finalised_ts=? WHERE finalised_ts IS NULL
             AND room_hash=UNHEX(SHA2(?,256)) AND type_hash=UNHEX(SHA2(?,256)) AND state_hash=UNHEX(SHA2(?,256))
             AND room_id=? AND event_type=? AND state_key=?"
        )
        .bind(now_ts())
        .bind(room)
        .bind(event_type)
        .bind(state_key)
        .bind(room)
        .bind(event_type)
        .bind(state_key)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn count_delayed_state_events(&self) -> Result<u64> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM delayed_events WHERE state_key IS NOT NULL AND finalised_ts IS NULL"
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(count.unsigned_abs())
    }
}
