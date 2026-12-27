use ruma::{OwnedRoomId, RoomId, UserId};
use sqlx::MySqlConnection;

use crate::{
    Error, Membership, Result, StreamOrdering, mysql::MySqlStore, room_rows::MembershipRow,
};

use crate::mysql::memberships::MEMBERSHIPS;

pub(super) async fn remove(conn: &mut MySqlConnection, room: i64, user: &str) -> Result<()> {
    sqlx::query("DELETE FROM room_memberships WHERE room_pk = ? AND user_hash = UNHEX(SHA2(?,256)) AND user_id = ?")
        .bind(room)
        .bind(user.as_bytes())
        .bind(user.as_bytes())
        .execute(conn)
        .await?;
    Ok(())
}

pub(super) async fn project(
    conn: &mut MySqlConnection,
    room: i64,
    user: &str,
    event: i64,
    at: Option<StreamOrdering>,
) -> Result<Option<String>> {
    let (json, sender, pos): (String, Vec<u8>, i64) = sqlx::query_as(
        "SELECT json, sender, stream_ordering FROM events WHERE id = ? AND room_pk = ?",
    )
    .bind(event)
    .bind(room)
    .fetch_one(&mut *conn)
    .await?;
    let json: serde_json::Value = asaroton_core::canonical::value_from_stored(&json)?;
    let text = |field: &str| json["content"][field].as_str().map(|s| s.replace('\0', ""));
    let Some(membership) = text("membership") else {
        return Ok(None);
    };
    let before: Option<(i64, StreamOrdering)> = sqlx::query_as(
        "SELECT event_pk, stream_ordering FROM room_memberships
         WHERE room_pk = ? AND user_hash = UNHEX(SHA2(?,256)) AND user_id = ?",
    )
    .bind(room)
    .bind(user.as_bytes())
    .bind(user.as_bytes())
    .fetch_optional(&mut *conn)
    .await?;
    let counts_from = match before {
        Some((same, known)) if same == event => known.max(pos),
        _ => at.map_or(pos, |at| at.max(pos)),
    };
    remove(conn, room, user).await?;
    sqlx::query(
        "INSERT INTO room_memberships
            (room_pk, user_id, membership, event_pk, sender, display_name, avatar_url, stream_ordering)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(room)
    .bind(user.as_bytes())
    .bind(&membership)
    .bind(event)
    .bind(sender)
    .bind(text("displayname"))
    .bind(text("avatar_url"))
    .bind(counts_from)
    .execute(conn)
    .await?;
    Ok(Some(membership))
}

impl MySqlStore {
    pub async fn get_membership(&self, room: &RoomId, user: &UserId) -> Result<Option<Membership>> {
        let room = room.as_str().as_bytes();
        let user = user.as_str().as_bytes();
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?
            AND m.user_hash = UNHEX(SHA2(?,256)) AND m.user_id = ?"
        )))
        .bind(room)
        .bind(room)
        .bind(user)
        .bind(user)
        .fetch_optional(&self.pool)
        .await?
        .map(Membership::try_from)
        .transpose()
    }

    pub async fn members(
        &self,
        room: &RoomId,
        membership: Option<&str>,
    ) -> Result<Vec<Membership>> {
        let room = room.as_str().as_bytes();
        let membership = membership.map(str::as_bytes);
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?
             AND (? IS NULL OR CAST(m.membership AS BINARY) = ?) ORDER BY m.stream_ordering, m.user_id"
        )))
        .bind(room)
        .bind(room)
        .bind(membership)
        .bind(membership)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Membership::try_from)
        .collect()
    }

    pub async fn rooms_for_user(
        &self,
        user: &UserId,
        membership: &str,
    ) -> Result<Vec<OwnedRoomId>> {
        let user = user.as_str().as_bytes();
        sqlx::query_scalar::<_, String>(
            "SELECT CONVERT(r.room_id USING utf8mb4) FROM room_memberships m JOIN rooms r ON r.id = m.room_pk
             WHERE m.user_hash = UNHEX(SHA2(?,256)) AND m.user_id = ? AND CAST(m.membership AS BINARY) = ?",
        )
        .bind(user)
        .bind(user)
        .bind(membership.as_bytes())
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|s| OwnedRoomId::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
        .collect()
    }
}
