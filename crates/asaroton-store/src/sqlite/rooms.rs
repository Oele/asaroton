//! Room metadata, aliases, memberships and client transaction IDs on SQLite.
use async_trait::async_trait;
use futures::stream::BoxStream;
use std::collections::{HashMap, HashSet};

use ruma::{
    DeviceId, EventId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomAliasId,
    RoomId, RoomVersionId, ServerName, UserId,
};
use sqlx::{Row, types::Json};
use tokio::time::Instant;

use super::{PART, SqliteStore, room_directory, room_purge::room_is_leaving};
use crate::room_rows::{
    MEMBERSHIP_COLUMNS, MembershipRow, NOT_LEAVING, ROOM_COLUMNS, RoomRow, decode_alias,
};
use crate::{
    DirectoryRoom, DirectoryUser, Error, Membership, OldHistory, PublicRoomText, Receipt, Result,
    RoomAlias, RoomInfo, RoomKind, RoomRemains, RoomStore, StreamOrdering, Ts, now_ts,
    old_rows::rest, parse_ids,
};

/// The server of a user, written as in the index `room_memberships_server_idx`. The first `:` ends
/// the localpart; a server name can hold more of them.
const SERVER: &str = "substr(user_id, instr(user_id, ':') + 1)";

/// Note which event answers a client's transaction ID, and the ID to echo with that event.
pub(super) async fn record_txn(
    conn: &mut sqlx::SqliteConnection,
    user: &UserId,
    device: Option<&DeviceId>,
    txn_key: &str,
    event: &EventId,
    client_txn_id: Option<&str>,
) -> Result<()> {
    let device = device.map_or("", DeviceId::as_str);
    let ts = now_ts();
    sqlx::query(
        "INSERT INTO event_txn_ids (user_id, device_id, txn_id, event_id, created_ts)
                 VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
    )
    .bind(user.as_str())
    .bind(device)
    .bind(txn_key)
    .bind(event.as_str())
    .bind(ts)
    .execute(&mut *conn)
    .await?;
    if let Some(client_txn) = client_txn_id {
        // Only the accepted event gets the unsigned echo. A retry or racing different
        // event cannot change the forward association or manufacture a reverse one.
        sqlx::query(
            "INSERT INTO event_txn_ids (user_id, device_id, txn_id, event_id, created_ts)
            SELECT user_id, device_id, ?, ?, ? FROM event_txn_ids
            WHERE user_id = ? AND device_id = ? AND txn_id = ? AND event_id = ?
            ON CONFLICT DO NOTHING",
        )
        .bind(format!("event:{event}"))
        .bind(client_txn)
        .bind(ts)
        .bind(user.as_str())
        .bind(device)
        .bind(txn_key)
        .bind(event.as_str())
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

#[async_trait]
impl RoomStore for SqliteStore {
    async fn admin_room_counts(
        &self,
        room: &RoomId,
        server: &str,
    ) -> Result<crate::AdminRoomCounts> {
        crate::admin_room_list::sqlite_counts(&self.readers, room, server).await
    }

    async fn admin_rooms(
        &self,
        server: &str,
        query: &crate::AdminRoomQuery,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        crate::admin_room_list::sqlite(&self.readers, server, query).await
    }

    async fn room_task(&self, id: &str) -> Result<Option<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE task_id=?").bind(id).fetch_optional(&self.readers).await?)
    }

    async fn room_tasks_since(
        &self,
        room: &RoomId,
        action: &str,
        after: i64,
    ) -> Result<Vec<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE room_id=? AND action=? AND (updated_ms>=? OR status='active') ORDER BY updated_ms DESC,task_id")
            .bind(room.as_str()).bind(action).bind(after).fetch_all(&self.readers).await?)
    }

    async fn move_room_aliases(&self, old: &RoomId, new: &RoomId) -> Result<()> {
        sqlx::query("UPDATE room_aliases SET room_id=? WHERE room_id=?")
            .bind(new.as_str())
            .bind(old.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn room_admission_closed(&self, room: &RoomId) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_room_blocks WHERE room_id=?1) OR EXISTS(SELECT 1 FROM admin_room_tasks WHERE active_room=?1 AND action='shutdown')")
            .bind(room.as_str()).fetch_one(&self.readers).await?)
    }

    async fn room_blocked_by(&self, room: &RoomId) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT operator_id FROM admin_room_blocks WHERE room_id=?")
                .bind(room.as_str())
                .fetch_optional(&self.readers)
                .await?,
        )
    }

    async fn set_room_block(&self, room: &RoomId, operator: Option<&ruma::UserId>) -> Result<()> {
        if let Some(operator) = operator {
            sqlx::query(
                "INSERT INTO admin_room_blocks(room_id, operator_id) VALUES(?, ?)
                         ON CONFLICT (room_id) DO NOTHING",
            )
            .bind(room.as_str())
            .bind(operator.as_str())
            .execute(&self.writer)
            .await?;
        } else {
            sqlx::query("DELETE FROM admin_room_blocks WHERE room_id=?")
                .bind(room.as_str())
                .execute(&self.writer)
                .await?;
        }
        Ok(())
    }

    async fn create_alias(&self, alias: RoomAlias) -> Result<()> {
        let res = sqlx::query(
            "INSERT INTO room_aliases (alias, room_id, creator, created_ts)
             VALUES (?, ?, ?, ?) ON CONFLICT (alias) DO NOTHING",
        )
        .bind(alias.alias.as_str())
        .bind(alias.room_id.as_str())
        .bind(alias.creator.as_ref().map(|u| u.as_str()))
        .bind(now_ts())
        .execute(&self.writer)
        .await?;
        if res.rows_affected() == 0 {
            return Err(Error::AlreadyExists("alias"));
        }
        Ok(())
    }

    async fn memberships_changed_in_rooms(
        &self,
        rooms: &[OwnedRoomId],
        since: StreamOrdering,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE room_id IN (SELECT value FROM json_each(?)) AND stream_ordering > ?
             ORDER BY stream_ordering"
        )))
        .bind(serde_json::to_string(rooms)?)
        .bind(since)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn joined_memberships_of(&self, users: &[OwnedUserId]) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE user_id IN (SELECT value FROM json_each(?)) AND membership = 'join'"
        )))
        .bind(serde_json::to_string(users)?)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn sharing_rooms_with_on(
        &self,
        users: &[OwnedUserId],
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedUserId>> {
        // The index for the reason given at `members_of_server`.
        let sharing = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT user_id FROM room_memberships INDEXED BY room_memberships_server_idx
              WHERE room_id IN (SELECT room_id FROM room_memberships
                                 WHERE user_id IN (SELECT value FROM json_each(?1))
                                   AND membership = 'join')
                AND membership = 'join' AND {SERVER} = ?2 LIMIT ?3"
        )))
        .bind(serde_json::to_string(users)?)
        .bind(server.as_str())
        .bind(limit)
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(sharing))
    }

    async fn joined_to_any(
        &self,
        users: &[OwnedUserId],
        rooms: &[OwnedRoomId],
    ) -> Result<Vec<OwnedUserId>> {
        // By the rooms of each user. The primary key would be asked for every user in every room.
        let joined = sqlx::query_scalar(
            "SELECT DISTINCT user_id FROM room_memberships INDEXED BY room_memberships_user_idx
              WHERE user_id IN (SELECT value FROM json_each(?1)) AND membership = 'join'
                AND +room_id IN (SELECT value FROM json_each(?2))",
        )
        .bind(serde_json::to_string(users)?)
        .bind(serde_json::to_string(rooms)?)
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(joined))
    }

    async fn joined_guests(&self, room: Option<&RoomId>) -> Result<Vec<Membership>> {
        let mut sql = format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE membership = 'join' AND user_id IN (SELECT user_id FROM users WHERE is_guest)"
        );
        if room.is_some() {
            sql.push_str(" AND room_id = ?");
        }
        let mut query = sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(sql));
        if let Some(room) = room {
            query = query.bind(room.as_str());
        }
        let rows = query.fetch_all(&self.readers).await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn first_member_positions(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT room_id, MIN(stream_ordering) FROM events
             WHERE room_id IN (SELECT value FROM json_each(?)) AND event_type = 'm.room.member'
               AND state_key = ? AND NOT rejected AND NOT soft_failed
               AND json_extract(json, '$.content.membership') IN ('join', 'invite')
             GROUP BY room_id",
        )
        .bind(serde_json::to_string(rooms)?)
        .bind(user.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(room, pos)| {
                Ok((
                    OwnedRoomId::try_from(room)
                        .map_err(|e| Error::Corrupt(format!("events.room_id: {e}")))?,
                    pos,
                ))
            })
            .collect()
    }

    async fn rooms_once_joined(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
    ) -> Result<HashSet<OwnedRoomId>> {
        let rooms: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT room_id FROM events
             WHERE room_id IN (SELECT value FROM json_each(?)) AND event_type = 'm.room.member'
               AND state_key = ? AND NOT rejected AND NOT soft_failed
               AND json_extract(json, '$.content.membership') = 'join'",
        )
        .bind(serde_json::to_string(rooms)?)
        .bind(user.as_str())
        .fetch_all(&self.readers)
        .await?;
        let room = |id: String| {
            OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(format!("events.room_id: {e}")))
        };
        rooms.into_iter().map(room).collect()
    }

    async fn first_server_member_position(
        &self,
        room: &RoomId,
        server: &ServerName,
    ) -> Result<Option<StreamOrdering>> {
        // The server component can have a port or IPv6 colons. Split off the localpart once.
        Ok(sqlx::query_scalar(
            "SELECT MIN(stream_ordering) FROM events WHERE room_id = ? AND event_type = 'm.room.member'
               AND instr(state_key, ':') > 0 AND substr(state_key, instr(state_key, ':') + 1) = ?
               AND NOT rejected AND NOT soft_failed
               AND json_extract(json, '$.content.membership') IN ('join', 'invite')",
        )
        .bind(room.as_str())
        .bind(server.as_str())
        .fetch_one(&self.readers)
        .await?)
    }

    async fn set_txn_event(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        txn_key: &str,
        event: &EventId,
        client_txn_id: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        record_txn(&mut tx, user, device, txn_key, event, client_txn_id).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_room(&self, room_id: &RoomId) -> Result<Option<RoomInfo>> {
        let row: Option<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROOM_COLUMNS} FROM rooms WHERE room_id = ?1"
        )))
        .bind(room_id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(RoomInfo::try_from).transpose()
    }

    async fn room_exists(&self, room_id: &RoomId) -> Result<bool> {
        Ok(sqlx::query("SELECT 1 FROM rooms WHERE room_id = ?1")
            .bind(room_id.as_str())
            .fetch_optional(&self.readers)
            .await?
            .is_some())
    }

    async fn set_room_public(&self, room_id: &RoomId, public: bool) -> Result<()> {
        sqlx::query("UPDATE rooms SET is_public = ?2 WHERE room_id = ?1")
            .bind(room_id.as_str())
            .bind(public)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()> {
        sqlx::query("UPDATE rooms SET room_version = ?2 WHERE room_id = ?1")
            .bind(room_id.as_str())
            .bind(version.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn public_room_count(&self) -> Result<i64> {
        let count = sqlx::query_scalar("SELECT count(*) FROM rooms WHERE is_public")
            .fetch_one(&self.readers)
            .await?;
        Ok(count)
    }

    async fn list_public_rooms(&self, limit: i64, offset: i64) -> Result<Vec<RoomInfo>> {
        let rows: Vec<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROOM_COLUMNS} FROM rooms WHERE is_public ORDER BY created_ts, room_id LIMIT ?1 OFFSET ?2"
        )))
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(RoomInfo::try_from).collect()
    }

    async fn get_alias(&self, alias: &RoomAliasId) -> Result<Option<RoomAlias>> {
        let row = sqlx::query("SELECT alias, room_id, creator FROM room_aliases WHERE alias = ?1")
            .bind(alias.as_str())
            .fetch_optional(&self.readers)
            .await?;
        row.map(|r| {
            decode_alias(
                r.try_get("alias")?,
                r.try_get("room_id")?,
                r.try_get("creator")?,
            )
        })
        .transpose()
    }

    async fn delete_alias(&self, alias: &RoomAliasId) -> Result<()> {
        sqlx::query("DELETE FROM room_aliases WHERE alias = ?1")
            .bind(alias.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn aliases_for_room(&self, room_id: &RoomId) -> Result<Vec<RoomAlias>> {
        let rows = sqlx::query("SELECT alias, room_id, creator FROM room_aliases WHERE room_id = ?1 ORDER BY created_ts, alias")
            .bind(room_id.as_str())
            .fetch_all(&self.readers)
            .await?;
        rows.into_iter()
            .map(|r| {
                decode_alias(
                    r.try_get("alias")?,
                    r.try_get("room_id")?,
                    r.try_get("creator")?,
                )
            })
            .collect()
    }

    async fn rooms_for_user(&self, user_id: &UserId, membership: &str) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT room_id FROM room_memberships
              WHERE user_id = ?1 AND membership = ?2 AND {NOT_LEAVING}"
        )))
        .bind(user_id.as_str())
        .bind(membership)
        .fetch_all(&self.readers)
        .await?;
        Ok(parse_ids(
            rows.into_iter().map(|r| r.get::<String, _>(0)).collect(),
        ))
    }

    async fn get_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Membership>> {
        let row: Option<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = ?1 AND user_id = ?2 AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(Membership::try_from).transpose()
    }

    async fn members(&self, room_id: &RoomId, membership: Option<&str>) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = ?1 AND (?2 IS NULL OR membership = ?2) AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id"
        )))
        .bind(room_id.as_str())
        .bind(membership)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn servers_in_room(&self, room_id: &RoomId) -> Result<Vec<OwnedServerName>> {
        let servers = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT {SERVER} FROM room_memberships
              WHERE room_id = ?1 AND membership = 'join' AND {NOT_LEAVING} ORDER BY 1"
        )))
        .bind(room_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(servers))
    }

    async fn largest_servers_in_room(
        &self,
        room_id: &RoomId,
        except: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedServerName>> {
        let servers = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT server FROM (SELECT {SERVER} AS server FROM room_memberships
                                  WHERE room_id = ?1 AND membership = 'join' AND {NOT_LEAVING}) joined
              WHERE server <> ?2 GROUP BY server ORDER BY count(*) DESC, server LIMIT ?3"
        )))
        .bind(room_id.as_str())
        .bind(except.as_str())
        .bind(limit)
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(servers))
    }

    async fn server_in_room(&self, room_id: &RoomId, server: &ServerName) -> Result<bool> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM room_memberships
                             WHERE room_id = ?1 AND membership = 'join' AND {SERVER} = ?2
                               AND {NOT_LEAVING})"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .fetch_one(&self.readers)
        .await?)
    }

    async fn members_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        // Without statistics SQLite would take the primary key, and read every member. The
        // index is there: migration 0056 makes it.
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships INDEXED BY room_memberships_server_idx
              WHERE room_id = ?1 AND membership = 'join' AND {SERVER} = ?2 AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id LIMIT ?3"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .bind(limit)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = ?1 AND {SERVER} = ?2 AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_for_user(&self, user_id: &UserId) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE user_id = ?1 AND {NOT_LEAVING} ORDER BY stream_ordering"
        )))
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_changed_since(
        &self,
        user_id: &UserId,
        since: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE user_id = ?1 AND stream_ordering > ?2 AND {NOT_LEAVING} ORDER BY stream_ordering"
        )))
        .bind(user_id.as_str())
        .bind(since)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn set_forgotten(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        forgotten: bool,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE room_memberships SET forgotten = ?3
             WHERE room_id = ?1 AND user_id = ?2 AND membership IN ('leave', 'ban')",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .bind(forgotten)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn get_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
    ) -> Result<Option<OwnedEventId>> {
        let row = sqlx::query("SELECT event_id FROM event_txn_ids WHERE user_id = ?1 AND device_id = ?2 AND txn_id = ?3")
            .bind(user_id.as_str())
            .bind(device_id.map_or("", DeviceId::as_str))
            .bind(txn_id)
            .fetch_optional(&self.readers)
            .await?;
        row.map(|r| {
            OwnedEventId::try_from(r.get::<String, _>(0)).map_err(|e| Error::Corrupt(e.to_string()))
        })
        .transpose()
    }

    async fn get_event_txn_id(
        &self,
        event_id: &EventId,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<Option<String>> {
        let row = sqlx::query("SELECT event_id FROM event_txn_ids WHERE user_id = ?1 AND device_id = ?2 AND txn_id = ?3")
            .bind(user_id.as_str())
            .bind(device_id.map_or("", DeviceId::as_str))
            .bind(format!("event:{event_id}"))
            .fetch_optional(&self.readers)
            .await?;
        Ok(row.map(|r| r.get::<String, _>(0)))
    }

    async fn prune_txn_ids(&self, before: Ts) -> Result<u64> {
        // No index has their time: it would cost something at every message that is sent.
        let mut after = (String::new(), String::new(), String::new());
        let mut gone = 0;
        loop {
            let started = Instant::now();
            let part: Vec<(String, String, String, Ts)> = sqlx::query_as(
                "SELECT user_id, device_id, txn_id, created_ts FROM event_txn_ids
                  WHERE (user_id, device_id, txn_id) > (?, ?, ?)
                  ORDER BY user_id, device_id, txn_id LIMIT ?",
            )
            .bind(&after.0)
            .bind(&after.1)
            .bind(&after.2)
            .bind(PART)
            .fetch_all(&self.readers)
            .await?;
            let Some((user, device, txn, _)) = part.last() else {
                return Ok(gone);
            };
            after = (user.clone(), device.clone(), txn.clone());
            let old: Vec<_> = (part.iter().filter(|row| row.3 < before))
                .map(|(user, device, txn, _)| (user, device, txn))
                .collect();
            if !old.is_empty() {
                gone += sqlx::query(
                    "DELETE FROM event_txn_ids WHERE (user_id, device_id, txn_id) IN
                        (SELECT value ->> 0, value ->> 1, value ->> 2 FROM json_each(?))",
                )
                .bind(Json(old))
                .execute(&self.writer)
                .await?
                .rows_affected();
                self.write_back().await?;
            }
            rest(started).await;
        }
    }

    async fn users_sharing_rooms_with(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT m2.user_id FROM room_memberships m1
             JOIN room_memberships m2 ON m2.room_id = m1.room_id AND m2.membership = 'join'
             WHERE m1.user_id = ? AND m1.membership = 'join'",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|r| {
                OwnedUserId::try_from(r.get::<String, _>(0))
                    .map_err(|e| Error::Corrupt(e.to_string()))
            })
            .collect()
    }

    async fn joined_member_count(&self, room_id: &RoomId) -> Result<i64> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM room_memberships
              WHERE room_id = ?1 AND membership = 'join' AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .fetch_one(&self.readers)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn member_counts(&self, room_id: &RoomId) -> Result<(i64, i64)> {
        Ok(sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FILTER (WHERE membership = 'join'),
                    count(*) FILTER (WHERE membership = 'invite')
               FROM room_memberships WHERE room_id = ? AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .fetch_one(&self.readers)
        .await?)
    }

    async fn first_members(
        &self,
        room_id: &RoomId,
        memberships: &[&str],
        except: &UserId,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE room_id = ?1 AND membership IN (SELECT value FROM json_each(?2)) AND user_id <> ?3
               AND {NOT_LEAVING}
             ORDER BY stream_ordering, user_id LIMIT ?4"
        )))
        .bind(room_id.as_str())
        .bind(serde_json::to_string(memberships)?)
        .bind(except.as_str())
        .bind(limit)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn rooms_with_events(&self, since: i64, upto: i64) -> Result<Vec<OwnedRoomId>> {
        let ids = sqlx::query_scalar(
            "SELECT DISTINCT room_id FROM events WHERE stream_ordering > ? AND stream_ordering <= ?
              ORDER BY room_id",
        )
        .bind(since)
        .bind(upto)
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(ids))
    }

    async fn rooms_with_state_type(&self, event_type: &str) -> Result<Vec<OwnedRoomId>> {
        let ids = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT room_id FROM current_state_events
              WHERE event_type = ? AND state_key = '' AND {NOT_LEAVING} ORDER BY room_id"
        )))
        .bind(event_type)
        .fetch_all(&self.readers)
        .await?;
        Ok(crate::parse_ids(ids))
    }

    async fn create_room(&self, room: RoomInfo) -> Result<bool> {
        SqliteStore::create_room(self, &room).await
    }

    async fn public_rooms_text(
        &self,
        rooms: Option<&[OwnedRoomId]>,
    ) -> Result<Vec<PublicRoomText>> {
        room_directory::public_rooms_text(self, rooms).await
    }

    async fn directory_rooms(&self, rooms: &[OwnedRoomId]) -> Result<Vec<DirectoryRoom>> {
        room_directory::directory_rooms(self, rooms).await
    }

    async fn room_kinds(&self, rooms: &[OwnedRoomId]) -> Result<HashMap<OwnedRoomId, RoomKind>> {
        room_directory::room_kinds(self, rooms).await
    }

    async fn open_rooms(&self, rooms: Option<&[OwnedRoomId]>) -> Result<Vec<OwnedRoomId>> {
        room_directory::open_rooms(self, rooms).await
    }

    async fn directory_users(
        &self,
        rooms: &[OwnedRoomId],
        term: &str,
    ) -> Result<Vec<DirectoryUser>> {
        room_directory::directory_users(self, rooms, term).await
    }

    fn everyone_in<'a>(&'a self, rooms: &'a [OwnedRoomId]) -> BoxStream<'a, Result<DirectoryUser>> {
        room_directory::everyone_in(self, rooms)
    }

    async fn directory_members(
        &self,
        members: &[(OwnedRoomId, OwnedUserId)],
    ) -> Result<Vec<DirectoryUser>> {
        room_directory::directory_members(self, members).await
    }

    async fn member_changes(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        room_directory::member_changes(self, since, upto).await
    }

    async fn list_rooms(
        &self,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        room_directory::list_rooms(self, search, limit, offset).await
    }

    async fn remove_room(&self, room: &RoomId) -> Result<()> {
        let noted = self.state_changes.write_all(room);
        SqliteStore::remove_room(self, room).await?;
        noted.done(0);
        Ok(())
    }

    async fn remove_room_part(
        &self,
        room: &RoomId,
        at: RoomRemains,
        events: i64,
    ) -> Result<Option<RoomRemains>> {
        SqliteStore::remove_room_part(self, room, at, events).await
    }

    async fn room_is_leaving(&self, room: &RoomId) -> Result<bool> {
        room_is_leaving(&self.readers, room).await
    }

    async fn rooms_left_over(&self) -> Result<Vec<OwnedRoomId>> {
        let rooms: Vec<String> = sqlx::query_scalar("SELECT room_id FROM deleted_rooms")
            .fetch_all(&self.readers)
            .await?;
        Ok(parse_ids(rooms))
    }

    async fn old_history_end(
        &self,
        room: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>> {
        SqliteStore::old_history_end(self, room, old, events).await
    }

    async fn purge_history(&self, room: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        SqliteStore::purge_history(self, room, old).await
    }

    async fn set_receipt(&self, receipt: Receipt) -> Result<Option<i64>> {
        SqliteStore::set_receipt(self, receipt).await
    }

    async fn receipts_for_room(&self, room_id: &RoomId, since: i64) -> Result<Vec<Receipt>> {
        SqliteStore::receipts_for_room(self, room_id, since).await
    }

    async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<Receipt>> {
        SqliteStore::receipts_since(self, since, limit).await
    }

    async fn rooms_with_receipts_since(
        &self,
        rooms: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        SqliteStore::rooms_with_receipts_since(self, rooms, since).await
    }

    async fn user_receipts(&self, room_id: &RoomId, user_id: &UserId) -> Result<Vec<Receipt>> {
        SqliteStore::user_receipts(self, room_id, user_id).await
    }

    async fn user_read_positions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, StreamOrdering)>> {
        SqliteStore::user_read_positions(self, user_id).await
    }

    async fn max_receipt_stream_id(&self) -> Result<i64> {
        SqliteStore::max_receipt_stream_id(self).await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_index_is_on_what_the_queries_ask_for() {
        let mut migrations = crate::sqlite::MIGRATOR.iter();
        assert!(migrations.any(|m| {
            let sql = m.sql.as_str();
            sql.contains("room_memberships_server_idx") && sql.contains(super::SERVER)
        }));
    }
}
