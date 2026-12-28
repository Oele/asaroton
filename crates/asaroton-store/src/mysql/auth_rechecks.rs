//! Retry scheduling for federated events with missing authorization data.

use ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedServerName, RoomId, ServerName};
use sqlx::Row;

use super::MySqlStore;
use crate::{AwaitingAuth, Error, Result, Ts, parse_ids};

#[cfg(test)]
mod tests;

impl MySqlStore {
    pub async fn await_auth(
        &self,
        event: &EventId,
        room: &RoomId,
        origin: &ServerName,
        now: Ts,
        next: Ts,
    ) -> Result<()> {
        let id = event.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO events_awaiting_auth (event_id,room_id,origin,first_ts,next_try_ts)
                    VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id",
        )
        .bind(id)
        .bind(room.as_str().as_bytes())
        .bind(origin.as_str().as_bytes())
        .bind(now)
        .bind(next)
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT event_id=? FROM events_awaiting_auth
                    WHERE event_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused(
                "pending event identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn limit_awaiting_auth(
        &self,
        room: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        let room = room.as_str().as_bytes();
        // OFFSET needs a LIMIT, for which the manual gives this number.
        sqlx::query(
            "DELETE a FROM events_awaiting_auth a JOIN (
                SELECT w.id FROM events_awaiting_auth w
                WHERE w.room_hash=UNHEX(SHA2(?,256)) AND w.room_id=? AND w.origin=?
                  AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_hash=w.event_hash AND e.event_id=w.event_id)
                ORDER BY w.first_ts DESC,w.id DESC LIMIT 18446744073709551615 OFFSET ?
             ) old ON old.id=a.id",
        )
        .bind(room)
        .bind(room)
        .bind(origin.as_str().as_bytes())
        .bind(most)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn limit_set_aside(
        &self,
        room: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        let room = room.as_str().as_bytes();
        sqlx::query(
            "DELETE a FROM events_awaiting_auth a JOIN (
                SELECT w.id FROM events_awaiting_auth w
                JOIN events e ON e.event_hash=w.event_hash AND e.event_id=w.event_id AND e.rejected
                WHERE w.room_hash=UNHEX(SHA2(?,256)) AND w.room_id=? AND w.origin=?
                ORDER BY w.first_ts,w.id LIMIT 18446744073709551615 OFFSET ?
             ) later ON later.id=a.id",
        )
        .bind(room)
        .bind(room)
        .bind(origin.as_str().as_bytes())
        .bind(most)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn events_awaiting_auth_due(&self, now: Ts, limit: i64) -> Result<Vec<AwaitingAuth>> {
        if limit < 0 {
            return Err(Error::Refused("negative auth recheck query limit".into()));
        }
        let rows = sqlx::query("SELECT CONVERT(event_id USING utf8mb4) AS event_id,
            CONVERT(room_id USING utf8mb4) AS room_id,CONVERT(origin USING utf8mb4) AS origin,first_ts,tries
            FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY origin,room_hash ORDER BY first_ts,id) AS place
                  FROM events_awaiting_auth WHERE next_try_ts<=?) due
            ORDER BY ROW_NUMBER() OVER (PARTITION BY origin ORDER BY place,first_ts,id),
                ROW_NUMBER() OVER (PARTITION BY room_hash ORDER BY place,first_ts,id),first_ts,id LIMIT ?")
            .bind(now).bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                let corrupt = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
                Ok(AwaitingAuth {
                    event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?)
                        .map_err(corrupt)?,
                    room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?)
                        .map_err(corrupt)?,
                    origin: OwnedServerName::try_from(row.try_get::<String, _>("origin")?)
                        .map_err(corrupt)?,
                    first_ts: row.try_get("first_ts")?,
                    tries: row.try_get("tries")?,
                })
            })
            .collect()
    }

    pub async fn reschedule_awaiting_auth(&self, event: &EventId, next: Ts) -> Result<()> {
        let id = event.as_str().as_bytes();
        sqlx::query(
            "UPDATE events_awaiting_auth SET tries=tries+1,next_try_ts=?
            WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=?",
        )
        .bind(next)
        .bind(id)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn set_aside_ids(&self, room: &RoomId) -> Result<Vec<OwnedEventId>> {
        let room = room.as_str().as_bytes();
        let ids = sqlx::query_scalar(
            "SELECT CONVERT(e.event_id USING utf8mb4) FROM events_awaiting_auth a
             JOIN rooms r ON r.room_hash=a.room_hash AND r.room_id=a.room_id
             JOIN events e ON e.room_pk=r.id AND e.event_hash=a.event_hash AND e.event_id=a.event_id
             WHERE a.room_hash=UNHEX(SHA2(?,256)) AND a.room_id=?
             ORDER BY a.first_ts,e.depth,e.event_id LIMIT 10000",
        )
        .bind(room)
        .bind(room)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(ids))
    }

    pub async fn hasten_awaiting_auth(&self, room: &RoomId, now: Ts) -> Result<()> {
        let room = room.as_str().as_bytes();
        sqlx::query("UPDATE events_awaiting_auth SET next_try_ts=? WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=? AND next_try_ts>?")
            .bind(now).bind(room).bind(room).bind(now).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn forget_awaiting_auth(&self, event: &EventId) -> Result<()> {
        let id = event.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM events_awaiting_auth WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=?",
        )
        .bind(id)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
