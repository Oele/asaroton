use std::collections::HashMap;

use ruma::{OwnedRoomId, RoomId, UserId};
use sqlx::{MySqlConnection, types::Json};

use crate::{
    Error, Membership, Result, StreamOrdering, mysql::MySqlStore, room_rows::MembershipRow,
    state_parts::json_parts,
};

use crate::mysql::memberships::MEMBERSHIPS;

pub(super) async fn remove(conn: &mut MySqlConnection, room: i64, users: &[&str]) -> Result<()> {
    for part in json_parts(users)? {
        sqlx::query(
            "DELETE m FROM JSON_TABLE(?, '$[*]' COLUMNS (user_id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) gone
             STRAIGHT_JOIN room_memberships m FORCE INDEX (room_member)
                ON m.room_pk = ? AND m.user_hash = UNHEX(SHA2(CAST(gone.user_id AS BINARY),256))
             WHERE m.user_id = CAST(gone.user_id AS BINARY)",
        )
        .bind(part)
        .bind(room)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Store what the events of these users make of their memberships, and say it by event. An event
/// that names none changes nothing.
pub(super) async fn project(
    conn: &mut MySqlConnection,
    room: i64,
    members: &[(&str, i64)],
    at: Option<StreamOrdering>,
) -> Result<HashMap<i64, String>> {
    let mut memberships = HashMap::new();
    if members.is_empty() {
        return Ok(memberships);
    }
    let events: Vec<(i64, String, String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT STRAIGHT_JOIN e.id, e.json, CONVERT(e.sender USING utf8mb4), e.stream_ordering, old.stream_ordering
           FROM JSON_TABLE(?, '$[*]' COLUMNS (pk BIGINT PATH '$')) picked
           JOIN events e FORCE INDEX (PRIMARY) ON e.id = picked.pk
           LEFT JOIN room_memberships old ON old.event_pk = e.id
          WHERE e.room_pk = ?",
    )
    .bind(Json(members.iter().map(|(_, event)| event).collect::<Vec<_>>()))
    .bind(room)
    .fetch_all(&mut *conn)
    .await?;
    let users: HashMap<i64, &str> = members.iter().map(|&(user, event)| (event, user)).collect();
    let mut rows = Vec::new();
    for (event, json, sender, pos, known) in events {
        let json: serde_json::Value = asaroton_core::canonical::value_from_stored(&json)?;
        let text = |field: &str| json["content"][field].as_str().map(|s| s.replace('\0', ""));
        let Some(membership) = text("membership") else {
            continue;
        };
        let counts_from = known.or(at).map_or(pos, |from| from.max(pos));
        rows.push((
            users.get(&event).copied(),
            membership.clone(),
            event,
            sender,
            text("displayname"),
            text("avatar_url"),
            counts_from,
        ));
        memberships.insert(event, membership);
    }
    let changed: Vec<_> = rows.iter().filter_map(|row| row.0).collect();
    remove(conn, room, &changed).await?;
    for part in json_parts(&rows)? {
        sqlx::query(
            "INSERT INTO room_memberships
                (room_pk, user_id, membership, event_pk, sender, display_name, avatar_url, stream_ordering)
             SELECT ?, CAST(user_id AS BINARY), membership, event_pk, CAST(sender AS BINARY),
                    display_name, avatar_url, stream_ordering
               FROM JSON_TABLE(?, '$[*]' COLUMNS (
                        user_id LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                        membership LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]',
                        event_pk BIGINT PATH '$[2]',
                        sender LONGTEXT CHARACTER SET utf8mb4 PATH '$[3]',
                        display_name LONGTEXT CHARACTER SET utf8mb4 PATH '$[4]',
                        avatar_url LONGTEXT CHARACTER SET utf8mb4 PATH '$[5]',
                        stream_ordering BIGINT PATH '$[6]')) member",
        )
        .bind(room)
        .bind(part)
        .execute(&mut *conn)
        .await?;
    }
    Ok(memberships)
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
