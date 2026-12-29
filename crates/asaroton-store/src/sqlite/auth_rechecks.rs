//! Persistent retry queue for federation events awaiting an auth check.

use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
};
use sqlx::Row;

use super::SqliteStore;
use crate::{AwaitingAuth, Error, HeldBan, Result, Ts, parse_ids};

impl SqliteStore {
    pub async fn await_auth(
        &self,
        event_id: &EventId,
        room_id: &RoomId,
        origin: &ServerName,
        now: Ts,
        next_try_ts: Ts,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO events_awaiting_auth (event_id, room_id, origin, first_ts, next_try_ts)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
        )
        .bind(event_id.as_str())
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(now)
        .bind(next_try_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn limit_awaiting_auth(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM events_awaiting_auth WHERE event_id IN (
                SELECT a.event_id FROM events_awaiting_auth a
                WHERE a.room_id = ? AND a.origin = ?
                  AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id = a.event_id)
                ORDER BY a.first_ts DESC, a.event_id DESC LIMIT -1 OFFSET ?)",
        )
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(most)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn limit_set_aside(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM events_awaiting_auth WHERE event_id IN (
                SELECT a.event_id FROM events_awaiting_auth a
                JOIN events e ON e.event_id = a.event_id AND e.rejected
                WHERE a.room_id = ? AND a.origin = ?
                ORDER BY a.first_ts, a.event_id LIMIT -1 OFFSET ?)",
        )
        .bind(room_id.as_str())
        .bind(origin.as_str())
        .bind(most)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn events_awaiting_auth_due(&self, now: Ts, limit: i64) -> Result<Vec<AwaitingAuth>> {
        if limit < 0 {
            return Err(Error::Refused("negative auth recheck query limit".into()));
        }
        let rows = sqlx::query(
            "SELECT event_id, room_id, origin, first_ts, tries
             FROM (SELECT *, ROW_NUMBER() OVER (
                       PARTITION BY origin, room_id ORDER BY first_ts, event_id) AS place
                   FROM events_awaiting_auth WHERE next_try_ts <= ?) due
             ORDER BY ROW_NUMBER() OVER (PARTITION BY origin ORDER BY place, first_ts, event_id),
                ROW_NUMBER() OVER (PARTITION BY room_id ORDER BY place, first_ts, event_id),
                first_ts, event_id
             LIMIT ?",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|row| {
                let corrupt = |field: &str| Error::Corrupt(format!("events_awaiting_auth.{field}"));
                Ok(AwaitingAuth {
                    event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?)
                        .map_err(|_| corrupt("event_id"))?,
                    room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?)
                        .map_err(|_| corrupt("room_id"))?,
                    origin: OwnedServerName::try_from(row.try_get::<String, _>("origin")?)
                        .map_err(|_| corrupt("origin"))?,
                    first_ts: row.try_get("first_ts")?,
                    tries: row.try_get("tries")?,
                })
            })
            .collect()
    }

    pub async fn reschedule_awaiting_auth(
        &self,
        event_id: &EventId,
        next_try_ts: Ts,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE events_awaiting_auth SET tries = tries + 1, next_try_ts = ? WHERE event_id = ?",
        )
        .bind(next_try_ts)
        .bind(event_id.as_str())
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn set_aside_ids(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        let ids = sqlx::query_scalar(
            "SELECT e.event_id FROM events_awaiting_auth a
             JOIN events e ON e.event_id = a.event_id AND e.room_id = a.room_id
             WHERE a.room_id = ? ORDER BY a.first_ts, e.depth, e.event_id LIMIT 10000",
        )
        .bind(room_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn hasten_awaiting_auth(&self, room_id: &RoomId, now: Ts) -> Result<()> {
        sqlx::query(
            "UPDATE events_awaiting_auth SET next_try_ts = ?1 WHERE room_id = ?2 AND next_try_ts > ?1",
        )
        .bind(now)
        .bind(room_id.as_str())
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn forget_awaiting_auth(&self, event_id: &EventId) -> Result<()> {
        sqlx::query("DELETE FROM events_awaiting_auth WHERE event_id = ?")
            .bind(event_id.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn hold_ban(&self, ban: &HeldBan, most: i64) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(
            "INSERT INTO held_bans (room_id, user_id, event_id, is_ban, depth, member_event)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (room_id, user_id) DO UPDATE SET event_id = EXCLUDED.event_id,
                is_ban = EXCLUDED.is_ban, depth = EXCLUDED.depth,
                member_event = EXCLUDED.member_event",
        )
        .bind(ban.room_id.as_str())
        .bind(ban.user_id.as_str())
        .bind(ban.event_id.as_str())
        .bind(ban.is_ban)
        .bind(ban.depth)
        .bind(ban.member_event.as_ref().map(|id| id.as_str()))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM held_bans WHERE room_id = ? AND user_id IN (
                SELECT user_id FROM held_bans WHERE room_id = ?
                ORDER BY depth DESC, user_id LIMIT -1 OFFSET ?)",
        )
        .bind(ban.room_id.as_str())
        .bind(ban.room_id.as_str())
        .bind(most)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn held_ban(&self, room_id: &RoomId, user_id: &UserId) -> Result<Option<HeldBan>> {
        let row = sqlx::query_as(
            "SELECT event_id, is_ban, depth, member_event FROM held_bans
             WHERE room_id = ? AND user_id = ?",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(|row| HeldBan::from_row(room_id, user_id, row))
            .transpose()
    }

    pub async fn users_with_held_ban(&self) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        let rows = sqlx::query_as("SELECT room_id, user_id FROM held_bans");
        HeldBan::users(rows.fetch_all(&self.readers).await?)
    }

    pub async fn let_go_of_ban(&self, ban: &HeldBan) -> Result<()> {
        sqlx::query("DELETE FROM held_bans WHERE room_id = ? AND user_id = ? AND event_id = ?")
            .bind(ban.room_id.as_str())
            .bind(ban.user_id.as_str())
            .bind(ban.event_id.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }
}
