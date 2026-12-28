//! `OpenID` tokens and `MatrixRTC` participants and delegated leaves.
use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{DeviceId, OwnedDeviceId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use sqlx::{AssertSqlSafe, Row, mysql::MySqlRow, types::Json};

use super::MySqlStore;
use crate::{DelegatedLeave, Error, OpenIdOwner, Result, RtcParticipant, RtcStanding, RtcStore};

#[cfg(test)]
mod tests;

const PARTICIPANTS: &str = "SELECT CONVERT(lk_room USING utf8mb4) AS lk_room,
    CONVERT(lk_identity USING utf8mb4) AS lk_identity, CONVERT(user_id USING utf8mb4) AS user_id,
    CONVERT(device_id USING utf8mb4) AS device_id, CONVERT(room_id USING utf8mb4) AS room_id,
    issued_ts FROM rtc_participants";
const LK_SCOPE: &str = "lk_room_hash=UNHEX(SHA2(?,256)) AND lk_identity_hash=UNHEX(SHA2(?,256))
    AND lk_room=? AND lk_identity=?";
/// What an [`RtcStanding`] has, of the participants of one `LiveKit` room.
const STANDINGS: &str = "SELECT CONVERT(p.lk_room USING utf8mb4) AS lk_room,
    CONVERT(p.lk_identity USING utf8mb4) AS lk_identity, CONVERT(p.user_id USING utf8mb4) AS user_id,
    CONVERT(p.device_id USING utf8mb4) AS device_id, CONVERT(p.room_id USING utf8mb4) AS room_id,
    p.issued_ts,
    p.device_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM devices d
             WHERE d.user_pk=u.id AND d.device_hash=UNHEX(SHA2(p.device_id,256))
               AND d.device_id=p.device_id) AS is_device_gone,
    EXISTS (SELECT 1 FROM rooms r JOIN room_memberships m ON m.room_pk=r.id
             WHERE r.room_hash=p.room_hash AND r.room_id=p.room_id AND m.user_hash=p.user_hash
               AND m.user_id=p.user_id AND CAST(m.membership AS BINARY)=_binary'join')
        AS is_joined,
    COALESCE(u.is_deactivated,FALSE) AS is_deactivated, COALESCE(u.is_locked,FALSE) AS is_locked,
    COALESCE(u.is_suspended,FALSE) AS is_suspended,
    EXISTS (SELECT 1 FROM admin_shadow_bans b WHERE b.user_pk=u.id) AS is_shadow_banned
    FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
    JOIN rtc_participants p ON p.lk_room_hash=UNHEX(SHA2(?,256)) AND p.lk_room=?
     AND p.lk_identity_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256))
     AND p.lk_identity=CAST(wanted.id AS BINARY)
    LEFT JOIN users u ON u.user_hash=p.user_hash AND u.user_id=p.user_id";
const LEAVES: &str = "SELECT CONVERT(d.delay_id USING utf8mb4) AS delay_id,
    CONVERT(l.user_id USING utf8mb4) AS user_id, CONVERT(l.room_id USING utf8mb4) AS room_id,
    CONVERT(l.lk_room USING utf8mb4) AS lk_room, CONVERT(l.lk_identity USING utf8mb4) AS lk_identity,
    l.created_ts,l.connected_ts FROM rtc_delegated_leaves l JOIN delayed_events d ON d.id=l.delay_pk";

fn corrupt(e: ruma::IdParseError) -> Error {
    Error::Corrupt(e.to_string())
}

fn participant(row: &MySqlRow) -> Result<RtcParticipant> {
    Ok(RtcParticipant {
        lk_room: row.try_get("lk_room")?,
        lk_identity: row.try_get("lk_identity")?,
        user_id: OwnedUserId::try_from(row.try_get::<String, _>("user_id")?).map_err(corrupt)?,
        device_id: row
            .try_get::<Option<String>, _>("device_id")?
            .map(OwnedDeviceId::from),
        room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?).map_err(corrupt)?,
        issued_ts: row.try_get("issued_ts")?,
    })
}

fn standing(row: &MySqlRow) -> Result<RtcStanding> {
    Ok(RtcStanding {
        participant: participant(row)?,
        is_device_gone: row.try_get("is_device_gone")?,
        is_joined: row.try_get("is_joined")?,
        is_deactivated: row.try_get("is_deactivated")?,
        is_locked: row.try_get("is_locked")?,
        is_suspended: row.try_get("is_suspended")?,
        is_shadow_banned: row.try_get("is_shadow_banned")?,
    })
}

fn delegation(row: &MySqlRow) -> Result<DelegatedLeave> {
    Ok(DelegatedLeave {
        delay_id: row.try_get("delay_id")?,
        user_id: OwnedUserId::try_from(row.try_get::<String, _>("user_id")?).map_err(corrupt)?,
        room_id: OwnedRoomId::try_from(row.try_get::<String, _>("room_id")?).map_err(corrupt)?,
        lk_room: row.try_get("lk_room")?,
        lk_identity: row.try_get("lk_identity")?,
        created_ts: row.try_get("created_ts")?,
        connected_ts: row.try_get("connected_ts")?,
    })
}

async fn register_leave(store: &MySqlStore, leave: &DelegatedLeave) -> Result<bool> {
    let delay = leave.delay_id.as_bytes();
    let room = leave.lk_room.as_bytes();
    let identity = leave.lk_identity.as_bytes();
    let mut tx = store.pool.begin().await?;
    // Lock the target before replacing a prior delegation. Pruning must finish
    // either before this check or after the new foreign key has been installed.
    let pk: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM delayed_events WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=? FOR UPDATE",
    )
    .bind(delay)
    .bind(delay)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(pk) = pk else {
        tx.rollback().await?;
        return Ok(false);
    };
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM rtc_delegated_leaves WHERE {LK_SCOPE} AND delay_pk<>?"
    )))
    .bind(room)
    .bind(identity)
    .bind(room)
    .bind(identity)
    .bind(pk)
    .execute(&mut *tx)
    .await?;
    // Refreshing or moving the same delayed leave keeps its original Matrix owner.
    let updated = sqlx::query(
        "UPDATE rtc_delegated_leaves SET lk_room=?,lk_identity=?,created_ts=?,connected_ts=?
         WHERE delay_pk=?",
    )
    .bind(room)
    .bind(identity)
    .bind(leave.created_ts)
    .bind(leave.connected_ts)
    .bind(pk)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        sqlx::query(
            "INSERT INTO rtc_delegated_leaves
             (delay_pk,user_id,room_id,lk_room,lk_identity,created_ts,connected_ts)
             VALUES (?,?,?,?,?,?,?)",
        )
        .bind(pk)
        .bind(leave.user_id.as_str().as_bytes())
        .bind(leave.room_id.as_str().as_bytes())
        .bind(room)
        .bind(identity)
        .bind(leave.created_ts)
        .bind(leave.connected_ts)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

#[retry_deadlocks]
#[async_trait]
impl RtcStore for MySqlStore {
    async fn add_openid_token(
        &self,
        token: &str,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        audience: Option<&str>,
        expires_ts: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO openid_tokens (token,user_id,device_id,audience,expires_ts)
             VALUES (?,?,?,?,?)",
        )
        .bind(token.as_bytes())
        .bind(user_id.as_str().as_bytes())
        .bind(device_id.map(DeviceId::as_bytes))
        .bind(audience.map(str::as_bytes))
        .bind(expires_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn openid_token_owner(&self, token: &str, now: i64) -> Result<Option<OpenIdOwner>> {
        let owner: Option<(String, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT CONVERT(t.user_id USING utf8mb4), CONVERT(t.device_id USING utf8mb4),
                    CONVERT(t.audience USING utf8mb4)
             FROM openid_tokens t
             WHERE t.token_hash=UNHEX(SHA2(?,256)) AND t.token=? AND t.expires_ts>?
               AND (t.device_id IS NULL OR EXISTS (
                    SELECT 1 FROM users u JOIN devices d ON d.user_pk=u.id
                     WHERE u.user_hash=UNHEX(SHA2(t.user_id,256)) AND u.user_id=t.user_id
                       AND d.device_hash=UNHEX(SHA2(t.device_id,256)) AND d.device_id=t.device_id))",
        )
        .bind(token.as_bytes())
        .bind(token.as_bytes())
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        owner
            .map(|(user_id, device_id, audience)| {
                Ok(OpenIdOwner {
                    user_id: user_id.try_into().map_err(corrupt)?,
                    device_id: device_id.map(OwnedDeviceId::from),
                    audience,
                })
            })
            .transpose()
    }

    async fn purge_expired_openid_tokens(&self, now: i64) -> Result<u64> {
        let removed = sqlx::query("DELETE FROM openid_tokens WHERE expires_ts<=?")
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(removed.rows_affected())
    }

    async fn add_rtc_participant(&self, p: &RtcParticipant) -> Result<()> {
        let room = p.lk_room.as_bytes();
        let identity = p.lk_identity.as_bytes();
        let device = p.device_id.as_deref().map(DeviceId::as_bytes);
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO rtc_participants (lk_room,lk_identity,user_id,device_id,room_id,issued_ts)
             VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id",
        )
        .bind(room)
        .bind(identity)
        .bind(p.user_id.as_str().as_bytes())
        .bind(device)
        .bind(p.room_id.as_str().as_bytes())
        .bind(p.issued_ts)
        .execute(&mut *tx)
        .await?;
        let updated = sqlx::query(AssertSqlSafe(format!(
            "UPDATE rtc_participants SET user_id=?,device_id=?,room_id=?,issued_ts=? WHERE {LK_SCOPE}"
        )))
        .bind(p.user_id.as_str().as_bytes())
        .bind(device)
        .bind(p.room_id.as_str().as_bytes())
        .bind(p.issued_ts)
        .bind(room)
        .bind(identity)
        .bind(room)
        .bind(identity)
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::Refused(
                "RTC participant identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(())
    }

    async fn rtc_participant(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<RtcParticipant>> {
        let room = lk_room.as_bytes();
        let identity = lk_identity.as_bytes();
        let row = sqlx::query(AssertSqlSafe(format!("{PARTICIPANTS} WHERE {LK_SCOPE}")))
            .bind(room)
            .bind(identity)
            .bind(room)
            .bind(identity)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(participant).transpose()
    }

    async fn rtc_standings(&self, lk_room: &str, identities: &[&str]) -> Result<Vec<RtcStanding>> {
        let rows = sqlx::query(STANDINGS)
            .bind(Json(identities))
            .bind(lk_room.as_bytes())
            .bind(lk_room.as_bytes())
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(standing).collect()
    }

    async fn rtc_participants_for(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Vec<RtcParticipant>> {
        let room = room_id.as_str().as_bytes();
        let user = user_id.as_str().as_bytes();
        let rows = sqlx::query(AssertSqlSafe(format!(
            "{PARTICIPANTS} WHERE room_hash=UNHEX(SHA2(?,256)) AND user_hash=UNHEX(SHA2(?,256)) AND room_id=? AND user_id=?"
        )))
        .bind(room)
        .bind(user)
        .bind(room)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(participant).collect()
    }

    async fn rtc_participants_in(&self, room_id: &RoomId) -> Result<Vec<RtcParticipant>> {
        let room = room_id.as_str().as_bytes();
        let rows = sqlx::query(AssertSqlSafe(format!(
            "{PARTICIPANTS} WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?"
        )))
        .bind(room)
        .bind(room)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(participant).collect()
    }

    async fn rtc_participants_of(&self, user_id: &UserId) -> Result<Vec<RtcParticipant>> {
        let user = user_id.as_str().as_bytes();
        let rows = sqlx::query(AssertSqlSafe(format!(
            "{PARTICIPANTS} WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?"
        )))
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(participant).collect()
    }

    async fn attribute_rtc_participants(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<u64> {
        let user = user_id.as_str().as_bytes();
        let updated = sqlx::query(
            "UPDATE rtc_participants SET device_id=?
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND device_id IS NULL",
        )
        .bind(device_id.as_bytes())
        .bind(user)
        .bind(user)
        .execute(&self.pool)
        .await?;
        Ok(updated.rows_affected())
    }

    async fn renew_rtc_participants(
        &self,
        lk_room: &str,
        identities: &[&str],
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE rtc_participants p
             JOIN JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
               ON p.lk_identity_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256))
              AND p.lk_identity=CAST(wanted.id AS BINARY)
             SET p.issued_ts=? WHERE p.lk_room_hash=UNHEX(SHA2(?,256)) AND p.lk_room=?",
        )
        .bind(Json(identities))
        .bind(now)
        .bind(lk_room.as_bytes())
        .bind(lk_room.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn remove_rtc_participant(&self, lk_room: &str, lk_identity: &str) -> Result<()> {
        let room = lk_room.as_bytes();
        let identity = lk_identity.as_bytes();
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM rtc_participants WHERE {LK_SCOPE}"
        )))
        .bind(room)
        .bind(identity)
        .bind(room)
        .bind(identity)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn rtc_slots_since(&self, room_id: &RoomId, since: i64) -> Result<Vec<(String, i64)>> {
        let room_id = room_id.as_str().as_bytes();
        Ok(sqlx::query_as(
            "SELECT CONVERT(MIN(lk_room) USING utf8mb4), MAX(issued_ts) FROM rtc_participants
             WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=? AND issued_ts>=? GROUP BY lk_room_hash",
        )
        .bind(room_id)
        .bind(room_id)
        .bind(since)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn rtc_participants_before(&self, issued_before: i64) -> Result<Vec<RtcParticipant>> {
        let rows = sqlx::query(AssertSqlSafe(format!("{PARTICIPANTS} WHERE issued_ts<?")))
            .bind(issued_before)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(participant).collect()
    }

    async fn purge_rtc_participants_before(&self, issued_before: i64) -> Result<u64> {
        let removed = sqlx::query("DELETE FROM rtc_participants WHERE issued_ts<?")
            .bind(issued_before)
            .execute(&self.pool)
            .await?;
        Ok(removed.rows_affected())
    }

    async fn add_delegated_leave(&self, leave: &DelegatedLeave) -> Result<bool> {
        register_leave(self, leave).await
    }

    async fn delegated_leaves(&self) -> Result<Vec<DelegatedLeave>> {
        let rows = sqlx::query(LEAVES).fetch_all(&self.pool).await?;
        let mut leaves = rows.iter().map(delegation).collect::<Result<Vec<_>>>()?;
        // A BLOB filesort uses max_sort_length bytes, so break ties on full IDs here.
        leaves
            .sort_unstable_by(|a, b| (a.created_ts, &a.delay_id).cmp(&(b.created_ts, &b.delay_id)));
        Ok(leaves)
    }

    async fn delegated_leave_for(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<DelegatedLeave>> {
        let room = lk_room.as_bytes();
        let identity = lk_identity.as_bytes();
        let row = sqlx::query(AssertSqlSafe(format!("{LEAVES} WHERE {LK_SCOPE}")))
            .bind(room)
            .bind(identity)
            .bind(room)
            .bind(identity)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(delegation).transpose()
    }

    async fn mark_delegated_leave_connected(&self, delay_id: &str, now: i64) -> Result<()> {
        sqlx::query(
            "UPDATE rtc_delegated_leaves l JOIN delayed_events d ON d.id=l.delay_pk
             SET l.connected_ts=? WHERE d.delay_hash=UNHEX(SHA2(?,256)) AND d.delay_id=?",
        )
        .bind(now)
        .bind(delay_id.as_bytes())
        .bind(delay_id.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn remove_delegated_leave(&self, delay_id: &str) -> Result<bool> {
        let removed = sqlx::query(
            "DELETE l FROM rtc_delegated_leaves l JOIN delayed_events d ON d.id=l.delay_pk
             WHERE d.delay_hash=UNHEX(SHA2(?,256)) AND d.delay_id=?",
        )
        .bind(delay_id.as_bytes())
        .bind(delay_id.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(removed.rows_affected() != 0)
    }
}
