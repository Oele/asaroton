//! Current membership changes and historical joins/invitations for account-erasure visibility.
use std::collections::{BTreeSet, HashMap, HashSet};

use futures::TryStreamExt;
use ruma::{OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId};
use sqlx::types::Json;

use super::MySqlStore;
use crate::{Error, Membership, Result, StreamOrdering, room_rows::MembershipRow};

#[cfg(test)]
mod tests;

pub(super) const MEMBERSHIPS: &str =
    "SELECT CONVERT(r.room_id USING utf8mb4) AS room_id, CONVERT(m.user_id USING utf8mb4) AS user_id,
        m.membership, CONVERT(e.event_id USING utf8mb4) AS event_id, CONVERT(m.sender USING utf8mb4) AS sender,
        m.display_name, m.avatar_url, m.stream_ordering, m.forgotten
     FROM room_memberships m JOIN rooms r ON r.id = m.room_pk
     JOIN events e ON e.id = m.event_pk AND e.room_pk = m.room_pk";

/// Left to itself MySQL takes the index on the members, and reads all of them.
pub(super) const SERVERS_IN_ROOM: &str = "SELECT CONVERT(s.joined_server USING utf8mb4) FROM (
         SELECT DISTINCT m.joined_server FROM rooms r
         JOIN room_memberships m FORCE INDEX (room_memberships_server_idx) ON m.room_pk=r.id
         WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND m.joined_server IS NOT NULL
     ) s";

const WANTED_ROOMS: &str =
    "JOIN JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
       ON r.room_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256)) AND r.room_id=CAST(wanted.id AS BINARY)";

const ELIGIBLE_MEMBER: &str =
    "e.event_type=_binary'm.room.member' AND NOT e.rejected AND NOT e.soft_failed";

// Signed event text can exceed the nesting limit of MySQL's native JSON type.
// Parse only the membership, skipping unrelated content, including display names.
fn joined_or_invited(json: &str) -> Result<bool> {
    has_membership(json, &["join", "invite"])
}

fn has_membership(json: &str, wanted: &[&str]) -> Result<bool> {
    #[derive(serde::Deserialize)]
    struct Event {
        content: Content,
    }
    #[derive(serde::Deserialize)]
    struct Content {
        #[serde(default)]
        membership: serde_json::Value,
    }
    let event: Event = serde_json::from_str(json)?;
    let membership = event.content.membership.as_str();
    Ok(membership.is_some_and(|membership| wanted.contains(&membership)))
}

impl MySqlStore {
    pub async fn servers_in_room(&self, room: &RoomId) -> Result<Vec<OwnedServerName>> {
        let room = room.as_str().as_bytes();
        let mut servers = sqlx::query_scalar::<_, String>(SERVERS_IN_ROOM)
            .bind(room)
            .bind(room)
            .fetch_all(&self.pool)
            .await?;
        servers.sort_unstable();
        Ok(crate::parse_ids(servers))
    }

    pub async fn largest_servers_in_room(
        &self,
        room: &RoomId,
        except: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedServerName>> {
        let room = room.as_str().as_bytes();
        let servers = sqlx::query_scalar::<_, String>(
            "SELECT CONVERT(m.joined_server USING utf8mb4)
             FROM rooms r JOIN room_memberships m ON m.room_pk=r.id
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND m.joined_server<>?
             GROUP BY m.joined_server ORDER BY COUNT(*) DESC, m.joined_server LIMIT ?",
        )
        .bind(room)
        .bind(room)
        .bind(except.as_str().as_bytes())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(crate::parse_ids(servers))
    }

    pub async fn server_in_room(&self, room: &RoomId, server: &ServerName) -> Result<bool> {
        let room = room.as_str().as_bytes();
        let server = server.as_str().as_bytes();
        // The column holds the first 512 bytes of the name, which finds the rows by the index.
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM rooms r JOIN room_memberships m ON m.room_pk=r.id
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND m.joined_server=LEFT(?,512)
               AND SUBSTRING(m.user_id, LOCATE(':', m.user_id)+1)=?)",
        )
        .bind(room)
        .bind(room)
        .bind(server)
        .bind(server)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn members_of_server(
        &self,
        room: &RoomId,
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        let room = room.as_str().as_bytes();
        let server = server.as_str().as_bytes();
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
               AND m.joined_server=LEFT(?,512) AND SUBSTRING(m.user_id, LOCATE(':', m.user_id)+1)=?
             ORDER BY m.stream_ordering, m.user_id LIMIT ?"
        )))
        .bind(room)
        .bind(room)
        .bind(server)
        .bind(server)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Membership::try_from)
        .collect()
    }

    /// Who is not joined has no `joined_server`, which the index has too.
    pub async fn memberships_of_server(
        &self,
        room: &RoomId,
        server: &ServerName,
    ) -> Result<Vec<Membership>> {
        let room = room.as_str().as_bytes();
        let server = server.as_str().as_bytes();
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?
               AND (m.joined_server=LEFT(?,512) OR m.joined_server IS NULL)
               AND SUBSTRING(m.user_id, LOCATE(':', m.user_id)+1)=?
             ORDER BY m.stream_ordering, m.user_id"
        )))
        .bind(room)
        .bind(room)
        .bind(server)
        .bind(server)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Membership::try_from)
        .collect()
    }

    pub async fn joined_member_count(&self, room: &RoomId) -> Result<i64> {
        let room = room.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM rooms r JOIN room_memberships m ON m.room_pk=r.id
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND CAST(m.membership AS BINARY)=_binary'join'"
        ).bind(room).bind(room).fetch_one(&self.pool).await?)
    }

    pub async fn member_counts(&self, room: &RoomId) -> Result<(i64, i64)> {
        let room = room.as_str().as_bytes();
        Ok(sqlx::query_as(
            "SELECT COUNT(CASE WHEN CAST(m.membership AS BINARY)=_binary'join' THEN 1 END),
                    COUNT(CASE WHEN CAST(m.membership AS BINARY)=_binary'invite' THEN 1 END)
             FROM rooms r JOIN room_memberships m ON m.room_pk=r.id
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?",
        )
        .bind(room)
        .bind(room)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn first_members(
        &self,
        room: &RoomId,
        memberships: &[&str],
        except: &UserId,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        let room = room.as_str().as_bytes();
        let wanted = vec!["CAST(? AS BINARY)"; memberships.len()].join(",");
        let sql = format!(
            "{MEMBERSHIPS} WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND m.user_id<>?
               AND CAST(m.membership AS BINARY) IN ({wanted})
             ORDER BY m.stream_ordering, m.user_id LIMIT ?"
        );
        let mut query = sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(sql))
            .bind(room)
            .bind(room)
            .bind(except.as_str().as_bytes());
        for membership in memberships {
            query = query.bind(*membership);
        }
        let rows = query.bind(limit).fetch_all(&self.pool).await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    pub async fn users_sharing_rooms_with(&self, user: &UserId) -> Result<Vec<OwnedUserId>> {
        let user = user.as_str().as_bytes();
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(peer.user_id USING utf8mb4) FROM room_memberships m
             JOIN room_memberships peer ON peer.room_pk=m.room_pk AND CAST(peer.membership AS BINARY)=_binary'join'
             WHERE m.user_hash=UNHEX(SHA2(?,256)) AND m.user_id=? AND CAST(m.membership AS BINARY)=_binary'join'"
        ).bind(user).bind(user).fetch_all(&self.pool).await?;
        // A SQL filesort on a BLOB may compare only max_sort_length bytes.
        let users: BTreeSet<_> = ids
            .into_iter()
            .map(|id| OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string())))
            .collect::<Result<_>>()?;
        Ok(users.into_iter().collect())
    }

    pub async fn memberships_for_user(&self, user: &UserId) -> Result<Vec<Membership>> {
        self.user_membership_changes(user, None).await
    }

    pub async fn memberships_changed_since(
        &self,
        user: &UserId,
        since: StreamOrdering,
    ) -> Result<Vec<Membership>> {
        self.user_membership_changes(user, Some(since)).await
    }

    async fn user_membership_changes(
        &self,
        user: &UserId,
        since: Option<i64>,
    ) -> Result<Vec<Membership>> {
        let user = user.as_str().as_bytes();
        let restriction = if since.is_some() {
            "AND m.stream_ordering>?"
        } else {
            ""
        };
        let mut query = sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} WHERE m.user_hash=UNHEX(SHA2(?,256)) AND m.user_id=? {restriction} ORDER BY m.stream_ordering"
        ))).bind(user).bind(user);
        if let Some(position) = since {
            query = query.bind(position);
        }
        query
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(Membership::try_from)
            .collect()
    }

    pub async fn memberships_changed_in_rooms(
        &self,
        rooms: &[OwnedRoomId],
        since: StreamOrdering,
    ) -> Result<Vec<Membership>> {
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        let rooms: BTreeSet<_> = rooms.iter().collect();
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} {WANTED_ROOMS} WHERE m.stream_ordering>? ORDER BY m.stream_ordering"
        )))
        .bind(Json(rooms))
        .bind(since)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Membership::try_from)
        .collect()
    }

    pub async fn joined_memberships_of(&self, users: &[OwnedUserId]) -> Result<Vec<Membership>> {
        if users.is_empty() {
            return Ok(Vec::new());
        }
        let users: BTreeSet<_> = users.iter().collect();
        sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(format!(
            "{MEMBERSHIPS} JOIN JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
               ON m.user_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256)) AND m.user_id=CAST(wanted.id AS BINARY)
             WHERE CAST(m.membership AS BINARY)=_binary'join'"
        )))
        .bind(Json(users))
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Membership::try_from)
        .collect()
    }

    pub async fn sharing_rooms_with_on(
        &self,
        users: &[OwnedUserId],
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedUserId>> {
        if users.is_empty() {
            return Ok(Vec::new());
        }
        let server = server.as_str().as_bytes();
        let sharing = sqlx::query_scalar::<_, String>(
            "SELECT CONVERT(near.user_id USING utf8mb4) FROM (
               SELECT DISTINCT m.room_pk
               FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) users
               STRAIGHT_JOIN room_memberships m FORCE INDEX (memberships_by_user)
                 ON m.user_hash=UNHEX(SHA2(CAST(users.id AS BINARY),256))
                AND m.user_id=CAST(users.id AS BINARY)
               WHERE CAST(m.membership AS BINARY)=_binary'join'
             ) of_users
             STRAIGHT_JOIN room_memberships near FORCE INDEX (room_memberships_server_idx)
               ON near.room_pk=of_users.room_pk AND near.joined_server=LEFT(?,512)
              AND SUBSTRING(near.user_id, LOCATE(':', near.user_id)+1)=? LIMIT ?",
        )
        .bind(Json(users))
        .bind(server)
        .bind(server)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(crate::parse_ids(sharing))
    }

    pub async fn joined_to_any(
        &self,
        users: &[OwnedUserId],
        rooms: &[OwnedRoomId],
    ) -> Result<Vec<OwnedUserId>> {
        if users.is_empty() || rooms.is_empty() {
            return Ok(Vec::new());
        }
        // The rooms are looked up once, not again for each user.
        let joined = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT CONVERT(m.user_id USING utf8mb4)
             FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) users
             STRAIGHT_JOIN room_memberships m FORCE INDEX (memberships_by_user)
               ON m.user_hash=UNHEX(SHA2(CAST(users.id AS BINARY),256))
              AND m.user_id=CAST(users.id AS BINARY)
             STRAIGHT_JOIN (
               SELECT DISTINCT r.id
               FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
               STRAIGHT_JOIN rooms r ON r.room_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256))
                                    AND r.room_id=CAST(wanted.id AS BINARY)
             ) mine ON mine.id=m.room_pk
             WHERE CAST(m.membership AS BINARY)=_binary'join'",
        )
        .bind(Json(users))
        .bind(Json(rooms))
        .fetch_all(&self.pool)
        .await?;
        Ok(crate::parse_ids(joined))
    }

    pub async fn joined_guests(&self, room: Option<&RoomId>) -> Result<Vec<Membership>> {
        let mut sql = format!(
            "{MEMBERSHIPS} JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id
             WHERE u.is_guest AND CAST(m.membership AS BINARY)=_binary'join'"
        );
        if room.is_some() {
            sql.push_str(" AND r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=?");
        }
        let mut query = sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(sql));
        if let Some(room) = room.map(|room| room.as_str().as_bytes()) {
            query = query.bind(room).bind(room);
        }
        let rows = query.fetch_all(&self.pool).await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    pub async fn first_member_positions(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        self.first_with_membership(user, rooms, joined_or_invited)
            .await
    }

    pub async fn rooms_once_joined(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
    ) -> Result<HashSet<OwnedRoomId>> {
        let joined = |json: &str| has_membership(json, &["join"]);
        let first = self.first_with_membership(user, rooms, joined).await?;
        Ok(first.into_keys().collect())
    }

    async fn first_with_membership(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
        counts: impl Fn(&str) -> Result<bool>,
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        let wanted: BTreeSet<_> = rooms.iter().collect();
        let mut first = HashMap::new();
        if wanted.is_empty() {
            return Ok(first);
        }
        let mut rows = sqlx::query_as::<_, (String, i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4), e.stream_ordering, e.json
             FROM rooms r {WANTED_ROOMS} JOIN events e ON e.room_pk=r.id
             WHERE e.state_key=? AND {ELIGIBLE_MEMBER} ORDER BY e.stream_ordering"
        )))
        .bind(Json(&wanted))
        .bind(user.as_str().as_bytes())
        .fetch(&self.pool);
        while let Some((id, ordering, json)) = rows.try_next().await? {
            let room = OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?;
            if !first.contains_key(&room) && counts(&json)? {
                first.insert(room, ordering);
                if first.len() == wanted.len() {
                    break;
                }
            }
        }
        Ok(first)
    }

    pub async fn first_server_member_position(
        &self,
        room: &RoomId,
        server: &ServerName,
    ) -> Result<Option<StreamOrdering>> {
        let room = room.as_str().as_bytes();
        // Split at the localpart separator; IPv6 literals and ports can contain more colons.
        let mut rows = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT e.stream_ordering, e.json FROM rooms r JOIN events e ON e.room_pk=r.id
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND {ELIGIBLE_MEMBER}
             AND LOCATE(0x3a,e.state_key)>0 AND SUBSTRING(e.state_key,LOCATE(0x3a,e.state_key)+1)=?
             ORDER BY e.stream_ordering"
        )))
        .bind(room)
        .bind(room)
        .bind(server.as_str().as_bytes())
        .fetch(&self.pool);
        while let Some((ordering, json)) = rows.try_next().await? {
            if joined_or_invited(&json)? {
                return Ok(Some(ordering));
            }
        }
        Ok(None)
    }

    pub async fn set_forgotten(&self, room: &RoomId, user: &UserId, forgotten: bool) -> Result<()> {
        let room = room.as_str().as_bytes();
        let user = user.as_str().as_bytes();
        sqlx::query(
            "UPDATE room_memberships m JOIN rooms r ON r.id=m.room_pk SET m.forgotten=?
             WHERE r.room_hash=UNHEX(SHA2(?,256)) AND r.room_id=? AND m.user_hash=UNHEX(SHA2(?,256)) AND m.user_id=?
               AND CAST(m.membership AS BINARY) IN (_binary'leave',_binary'ban')"
        ).bind(forgotten).bind(room).bind(room).bind(user).bind(user).execute(&self.pool).await?;
        Ok(())
    }
}
