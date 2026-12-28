//! `OpenID` tokens and `MatrixRTC` over `LiveKit` (MSC4195).

use async_trait::async_trait;
use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, RoomId, UserId};
use sqlx::Row;

use super::SqliteStore;
use crate::{DelegatedLeave, Error, OpenIdOwner, Result, RtcParticipant, RtcStanding, RtcStore};

fn participant_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<RtcParticipant> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    Ok(RtcParticipant {
        lk_room: r.try_get("lk_room")?,
        lk_identity: r.try_get("lk_identity")?,
        user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?).map_err(corrupt)?,
        device_id: r
            .try_get::<Option<String>, _>("device_id")?
            .map(OwnedDeviceId::from),
        room_id: ruma::OwnedRoomId::try_from(r.try_get::<String, _>("room_id")?)
            .map_err(corrupt)?,
        issued_ts: r.try_get("issued_ts")?,
    })
}

/// Of `rtc_participants p`: what an [`RtcStanding`] has.
const STANDINGS: &str = "SELECT p.lk_room, p.lk_identity, p.user_id, p.device_id, p.room_id,
            p.issued_ts,
            p.device_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM devices d
                     WHERE d.user_id = p.user_id AND d.device_id = p.device_id) AS is_device_gone,
            EXISTS (SELECT 1 FROM room_memberships m
                     WHERE m.room_id = p.room_id AND m.user_id = p.user_id
                       AND m.membership = 'join'
                       AND m.room_id NOT IN (SELECT room_id FROM deleted_rooms)) AS is_joined,
            COALESCE(u.is_deactivated, FALSE) AS is_deactivated,
            COALESCE(u.is_locked, FALSE) AS is_locked,
            COALESCE(u.is_suspended, FALSE) AS is_suspended,
            EXISTS (SELECT 1 FROM admin_shadow_bans b WHERE b.user_id = p.user_id)
                AS is_shadow_banned
       FROM rtc_participants p LEFT JOIN users u ON u.user_id = p.user_id";

fn standing_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<RtcStanding> {
    Ok(RtcStanding {
        participant: participant_from_row(r)?,
        is_device_gone: r.try_get("is_device_gone")?,
        is_joined: r.try_get("is_joined")?,
        is_deactivated: r.try_get("is_deactivated")?,
        is_locked: r.try_get("is_locked")?,
        is_suspended: r.try_get("is_suspended")?,
        is_shadow_banned: r.try_get("is_shadow_banned")?,
    })
}

fn leave_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<DelegatedLeave> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    Ok(DelegatedLeave {
        delay_id: r.try_get("delay_id")?,
        user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?).map_err(corrupt)?,
        room_id: ruma::OwnedRoomId::try_from(r.try_get::<String, _>("room_id")?)
            .map_err(corrupt)?,
        lk_room: r.try_get("lk_room")?,
        lk_identity: r.try_get("lk_identity")?,
        created_ts: r.try_get("created_ts")?,
        connected_ts: r.try_get("connected_ts")?,
    })
}

const LEAVE_COLUMNS: &str =
    "delay_id, user_id, room_id, lk_room, lk_identity, created_ts, connected_ts";

#[async_trait]
impl RtcStore for SqliteStore {
    async fn add_openid_token(
        &self,
        token: &str,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        audience: Option<&str>,
        expires_ts: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO openid_tokens (token, user_id, device_id, audience, expires_ts)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(token)
        .bind(user_id.as_str())
        .bind(device_id.map(DeviceId::as_str))
        .bind(audience)
        .bind(expires_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn openid_token_owner(&self, token: &str, now: i64) -> Result<Option<OpenIdOwner>> {
        let row = sqlx::query(
            "SELECT user_id, device_id, audience FROM openid_tokens t
             WHERE token = ?1 AND expires_ts > ?2
               AND (device_id IS NULL OR EXISTS (SELECT 1 FROM devices d
                     WHERE d.user_id = t.user_id AND d.device_id = t.device_id))",
        )
        .bind(token)
        .bind(now)
        .fetch_optional(&self.readers)
        .await?;
        row.map(|r| {
            Ok(OpenIdOwner {
                user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?)
                    .map_err(|e| Error::Corrupt(e.to_string()))?,
                device_id: r
                    .try_get::<Option<String>, _>("device_id")?
                    .map(OwnedDeviceId::from),
                audience: r.try_get("audience")?,
            })
        })
        .transpose()
    }

    async fn purge_expired_openid_tokens(&self, now: i64) -> Result<u64> {
        let res = sqlx::query("DELETE FROM openid_tokens WHERE expires_ts <= ?1")
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(res.rows_affected())
    }

    async fn add_rtc_participant(&self, p: &RtcParticipant) -> Result<()> {
        sqlx::query(
            "INSERT INTO rtc_participants
                (lk_room, lk_identity, user_id, device_id, room_id, issued_ts)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (lk_room, lk_identity) DO UPDATE
                SET user_id = EXCLUDED.user_id, device_id = EXCLUDED.device_id,
                    room_id = EXCLUDED.room_id, issued_ts = EXCLUDED.issued_ts",
        )
        .bind(&p.lk_room)
        .bind(&p.lk_identity)
        .bind(p.user_id.as_str())
        .bind(p.device_id.as_deref().map(DeviceId::as_str))
        .bind(p.room_id.as_str())
        .bind(p.issued_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn rtc_participant(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<RtcParticipant>> {
        let row = sqlx::query(
            "SELECT lk_room, lk_identity, user_id, device_id, room_id, issued_ts
             FROM rtc_participants
             WHERE lk_room = ?1 AND lk_identity = ?2",
        )
        .bind(lk_room)
        .bind(lk_identity)
        .fetch_optional(&self.readers)
        .await?;
        row.as_ref().map(participant_from_row).transpose()
    }

    async fn rtc_standings(&self, lk_room: &str, identities: &[&str]) -> Result<Vec<RtcStanding>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{STANDINGS} WHERE p.lk_room = ?1 AND p.lk_identity IN (SELECT value FROM json_each(?2))"
        )))
        .bind(lk_room)
        .bind(serde_json::to_string(identities)?)
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(standing_from_row).collect()
    }

    async fn rtc_participants_for(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Vec<RtcParticipant>> {
        let rows = sqlx::query(
            "SELECT lk_room, lk_identity, user_id, device_id, room_id, issued_ts
             FROM rtc_participants
             WHERE room_id = ?1 AND user_id = ?2",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(participant_from_row).collect()
    }

    async fn rtc_participants_in(&self, room_id: &RoomId) -> Result<Vec<RtcParticipant>> {
        let rows = sqlx::query(
            "SELECT lk_room, lk_identity, user_id, device_id, room_id, issued_ts
             FROM rtc_participants WHERE room_id = ?1",
        )
        .bind(room_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(participant_from_row).collect()
    }

    async fn rtc_participants_of(&self, user_id: &UserId) -> Result<Vec<RtcParticipant>> {
        let rows = sqlx::query(
            "SELECT lk_room, lk_identity, user_id, device_id, room_id, issued_ts
             FROM rtc_participants WHERE user_id = ?1",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(participant_from_row).collect()
    }

    async fn attribute_rtc_participants(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<u64> {
        let res = sqlx::query(
            "UPDATE rtc_participants SET device_id = ?2 WHERE user_id = ?1 AND device_id IS NULL",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .execute(&self.writer)
        .await?;
        Ok(res.rows_affected())
    }

    async fn renew_rtc_participants(
        &self,
        lk_room: &str,
        identities: &[&str],
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE rtc_participants SET issued_ts = ?3
             WHERE lk_room = ?1 AND lk_identity IN (SELECT value FROM json_each(?2))",
        )
        .bind(lk_room)
        .bind(serde_json::to_string(identities)?)
        .bind(now)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn remove_rtc_participant(&self, lk_room: &str, lk_identity: &str) -> Result<()> {
        sqlx::query("DELETE FROM rtc_participants WHERE lk_room = ?1 AND lk_identity = ?2")
            .bind(lk_room)
            .bind(lk_identity)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn rtc_slots_since(&self, room_id: &RoomId, since: i64) -> Result<Vec<(String, i64)>> {
        Ok(sqlx::query_as(
            "SELECT lk_room, MAX(issued_ts) FROM rtc_participants
             WHERE room_id = ?1 AND issued_ts >= ?2 GROUP BY lk_room",
        )
        .bind(room_id.as_str())
        .bind(since)
        .fetch_all(&self.readers)
        .await?)
    }

    async fn rtc_participants_before(&self, issued_before: i64) -> Result<Vec<RtcParticipant>> {
        let rows = sqlx::query(
            "SELECT lk_room, lk_identity, user_id, device_id, room_id, issued_ts
             FROM rtc_participants
             WHERE issued_ts < ?1",
        )
        .bind(issued_before)
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(participant_from_row).collect()
    }

    async fn purge_rtc_participants_before(&self, issued_before: i64) -> Result<u64> {
        let res = sqlx::query("DELETE FROM rtc_participants WHERE issued_ts < ?1")
            .bind(issued_before)
            .execute(&self.writer)
            .await?;
        Ok(res.rows_affected())
    }

    async fn add_delegated_leave(&self, leave: &DelegatedLeave) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        // One delegation per participant: a newer delay ID replaces the old one.
        sqlx::query(
            "DELETE FROM rtc_delegated_leaves WHERE lk_room = ?1 AND lk_identity = ?2 AND delay_id <> ?3",
        )
        .bind(&leave.lk_room)
        .bind(&leave.lk_identity)
        .bind(&leave.delay_id)
        .execute(&mut *tx)
        .await?;
        let res = sqlx::query(
            "INSERT INTO rtc_delegated_leaves
                (delay_id, user_id, room_id, lk_room, lk_identity, created_ts, connected_ts)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7
             WHERE EXISTS (SELECT 1 FROM delayed_events WHERE delay_id = ?1)
             ON CONFLICT (delay_id) DO UPDATE
                SET lk_room = EXCLUDED.lk_room, lk_identity = EXCLUDED.lk_identity,
                    created_ts = EXCLUDED.created_ts, connected_ts = EXCLUDED.connected_ts",
        )
        .bind(&leave.delay_id)
        .bind(leave.user_id.as_str())
        .bind(leave.room_id.as_str())
        .bind(&leave.lk_room)
        .bind(&leave.lk_identity)
        .bind(leave.created_ts)
        .bind(leave.connected_ts)
        .execute(&mut *tx)
        .await?;
        // If the new delay has already been pruned, its predecessor stays delegated.
        if res.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(false);
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn delegated_leaves(&self) -> Result<Vec<DelegatedLeave>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {LEAVE_COLUMNS} FROM rtc_delegated_leaves ORDER BY created_ts, delay_id"
        )))
        .fetch_all(&self.readers)
        .await?;
        rows.iter().map(leave_from_row).collect()
    }

    async fn delegated_leave_for(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<DelegatedLeave>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {LEAVE_COLUMNS} FROM rtc_delegated_leaves WHERE lk_room = ?1 AND lk_identity = ?2"
        )))
        .bind(lk_room)
        .bind(lk_identity)
        .fetch_optional(&self.readers)
        .await?;
        row.as_ref().map(leave_from_row).transpose()
    }

    async fn mark_delegated_leave_connected(&self, delay_id: &str, now: i64) -> Result<()> {
        sqlx::query("UPDATE rtc_delegated_leaves SET connected_ts = ?2 WHERE delay_id = ?1")
            .bind(delay_id)
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn remove_delegated_leave(&self, delay_id: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM rtc_delegated_leaves WHERE delay_id = ?1")
            .bind(delay_id)
            .execute(&self.writer)
            .await?;
        Ok(res.rows_affected() > 0)
    }
}
