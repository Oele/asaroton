//! Room metadata, memberships, client transactions and receipts exposed to the server.

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use futures::stream::BoxStream;
use ruma::{
    DeviceId, EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomAliasId, RoomId, RoomVersionId,
    ServerName, UserId,
};

use super::MySqlStore;
use crate::{
    DirectoryRoom, DirectoryUser, Membership, OldHistory, PublicRoomText, Receipt, Result,
    RoomAlias, RoomInfo, RoomKind, RoomRemains, RoomStore, StreamOrdering, Ts,
};

#[retry_deadlocks]
#[async_trait]
impl RoomStore for MySqlStore {
    async fn admin_room_counts(
        &self,
        room: &RoomId,
        server: &str,
    ) -> Result<crate::AdminRoomCounts> {
        crate::admin_room_list::mysql_counts(&self.pool, room, server).await
    }

    async fn admin_rooms(
        &self,
        server: &str,
        query: &crate::AdminRoomQuery,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        crate::admin_room_list::mysql(&self.pool, server, query).await
    }

    async fn room_task(&self, id: &str) -> Result<Option<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE task_id=?").bind(id).fetch_optional(&self.pool).await?)
    }

    async fn room_tasks_since(
        &self,
        room: &RoomId,
        action: &str,
        after: i64,
    ) -> Result<Vec<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE room_id=? AND action=? AND (updated_ms>=? OR status='active') ORDER BY updated_ms DESC,task_id")
            .bind(room.as_str()).bind(action).bind(after).fetch_all(&self.pool).await?)
    }

    async fn move_room_aliases(&self, old: &RoomId, new: &RoomId) -> Result<()> {
        sqlx::query(
            "UPDATE room_aliases SET room_id=? WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        )
        .bind(new.as_str())
        .bind(old.as_str())
        .bind(old.as_str())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn room_admission_closed(&self, room: &RoomId) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_room_blocks WHERE room_id=?) OR EXISTS(SELECT 1 FROM admin_room_tasks WHERE active_room=? AND action='shutdown')")
            .bind(room.as_str()).bind(room.as_str()).fetch_one(&self.pool).await?)
    }

    async fn room_blocked_by(&self, room: &RoomId) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT operator_id FROM admin_room_blocks WHERE room_id=?")
                .bind(room.as_str())
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    async fn set_room_block(&self, room: &RoomId, operator: Option<&ruma::UserId>) -> Result<()> {
        if let Some(operator) = operator {
            sqlx::query(
                "INSERT INTO admin_room_blocks(room_id, operator_id) VALUES(?, ?)
                         ON DUPLICATE KEY UPDATE operator_id=admin_room_blocks.operator_id",
            )
            .bind(room.as_str())
            .bind(operator.as_str())
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query("DELETE FROM admin_room_blocks WHERE room_id=?")
                .bind(room.as_str())
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn create_room(&self, room: RoomInfo) -> Result<bool> {
        Self::create_room(self, room).await
    }

    async fn get_room(&self, room_id: &RoomId) -> Result<Option<RoomInfo>> {
        Self::get_room(self, room_id).await
    }

    async fn room_exists(&self, room_id: &RoomId) -> Result<bool> {
        Self::room_exists(self, room_id).await
    }

    async fn set_room_public(&self, room_id: &RoomId, public: bool) -> Result<()> {
        Self::set_room_public(self, room_id, public).await
    }

    async fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()> {
        Self::set_room_version(self, room_id, version).await
    }

    async fn public_room_count(&self) -> Result<i64> {
        Self::public_room_count(self).await
    }

    async fn list_public_rooms(&self, limit: i64, offset: i64) -> Result<Vec<RoomInfo>> {
        Self::list_public_rooms(self, limit, offset).await
    }

    async fn public_rooms_text(
        &self,
        rooms: Option<&[OwnedRoomId]>,
    ) -> Result<Vec<PublicRoomText>> {
        Self::public_rooms_text(self, rooms).await
    }

    async fn directory_rooms(&self, rooms: &[OwnedRoomId]) -> Result<Vec<DirectoryRoom>> {
        Self::directory_rooms(self, rooms).await
    }

    async fn room_kinds(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, RoomKind>> {
        Self::room_kinds(self, rooms).await
    }

    async fn open_rooms(&self, rooms: Option<&[OwnedRoomId]>) -> Result<Vec<OwnedRoomId>> {
        Self::open_rooms(self, rooms).await
    }

    async fn directory_users(
        &self,
        rooms: &[OwnedRoomId],
        term: &str,
    ) -> Result<Vec<DirectoryUser>> {
        Self::directory_users(self, rooms, term).await
    }

    fn everyone_in<'a>(&'a self, rooms: &'a [OwnedRoomId]) -> BoxStream<'a, Result<DirectoryUser>> {
        Self::everyone_in(self, rooms)
    }

    async fn directory_members(
        &self,
        members: &[(OwnedRoomId, OwnedUserId)],
    ) -> Result<Vec<DirectoryUser>> {
        Self::directory_members(self, members).await
    }

    async fn member_changes(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        Self::member_changes(self, since, upto).await
    }

    async fn rooms_with_events(&self, since: i64, upto: i64) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_with_events(self, since, upto).await
    }

    async fn list_rooms(
        &self,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        Self::list_rooms(self, search, limit, offset).await
    }

    async fn rooms_with_state_type(&self, event_type: &str) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_with_state_type(self, event_type).await
    }

    async fn remove_room(&self, room_id: &RoomId) -> Result<()> {
        Self::remove_room(self, room_id).await
    }

    async fn remove_room_part(
        &self,
        room_id: &RoomId,
        at: RoomRemains,
        events: i64,
    ) -> Result<Option<RoomRemains>> {
        Self::remove_room_part(self, room_id, at, events).await
    }

    async fn room_is_leaving(&self, room_id: &RoomId) -> Result<bool> {
        Self::room_is_leaving(self, room_id).await
    }

    async fn rooms_left_over(&self) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_left_over(self).await
    }

    async fn old_history_end(
        &self,
        room_id: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>> {
        Self::old_history_end(self, room_id, old, events).await
    }

    async fn purge_history(&self, room_id: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        Self::purge_history(self, room_id, old).await
    }

    async fn create_alias(&self, alias: RoomAlias) -> Result<()> {
        Self::create_alias(self, alias).await
    }

    async fn get_alias(&self, alias: &RoomAliasId) -> Result<Option<RoomAlias>> {
        Self::get_alias(self, alias).await
    }

    async fn delete_alias(&self, alias: &RoomAliasId) -> Result<()> {
        Self::delete_alias(self, alias).await
    }

    async fn aliases_for_room(&self, room_id: &RoomId) -> Result<Vec<RoomAlias>> {
        Self::aliases_for_room(self, room_id).await
    }

    async fn rooms_for_user(&self, user_id: &UserId, membership: &str) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_for_user(self, user_id, membership).await
    }

    async fn get_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Membership>> {
        Self::get_membership(self, room_id, user_id).await
    }

    async fn members(&self, room_id: &RoomId, membership: Option<&str>) -> Result<Vec<Membership>> {
        Self::members(self, room_id, membership).await
    }

    async fn servers_in_room(&self, room_id: &RoomId) -> Result<Vec<ruma::OwnedServerName>> {
        Self::servers_in_room(self, room_id).await
    }

    async fn server_in_room(&self, room_id: &RoomId, server: &ruma::ServerName) -> Result<bool> {
        Self::server_in_room(self, room_id, server).await
    }

    async fn largest_servers_in_room(
        &self,
        room_id: &RoomId,
        except: &ruma::ServerName,
        limit: i64,
    ) -> Result<Vec<ruma::OwnedServerName>> {
        Self::largest_servers_in_room(self, room_id, except, limit).await
    }

    async fn members_of_server(
        &self,
        room_id: &RoomId,
        server: &ruma::ServerName,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        Self::members_of_server(self, room_id, server, limit).await
    }

    async fn memberships_of_server(
        &self,
        room_id: &RoomId,
        server: &ruma::ServerName,
    ) -> Result<Vec<Membership>> {
        Self::memberships_of_server(self, room_id, server).await
    }

    async fn joined_member_count(&self, room_id: &RoomId) -> Result<i64> {
        Self::joined_member_count(self, room_id).await
    }

    async fn member_counts(&self, room_id: &RoomId) -> Result<(i64, i64)> {
        Self::member_counts(self, room_id).await
    }

    async fn first_members(
        &self,
        room_id: &RoomId,
        memberships: &[&str],
        except: &UserId,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        Self::first_members(self, room_id, memberships, except, limit).await
    }

    async fn users_sharing_rooms_with(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        Self::users_sharing_rooms_with(self, user_id).await
    }

    async fn memberships_for_user(&self, user_id: &UserId) -> Result<Vec<Membership>> {
        Self::memberships_for_user(self, user_id).await
    }

    async fn joined_memberships_of(&self, users: &[OwnedUserId]) -> Result<Vec<Membership>> {
        Self::joined_memberships_of(self, users).await
    }

    async fn sharing_rooms_with_on(
        &self,
        users: &[OwnedUserId],
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedUserId>> {
        Self::sharing_rooms_with_on(self, users, server, limit).await
    }

    async fn joined_to_any(
        &self,
        users: &[OwnedUserId],
        rooms: &[OwnedRoomId],
    ) -> Result<Vec<OwnedUserId>> {
        Self::joined_to_any(self, users, rooms).await
    }

    async fn joined_guests(&self, room: Option<&RoomId>) -> Result<Vec<Membership>> {
        Self::joined_guests(self, room).await
    }

    async fn first_member_positions(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        Self::first_member_positions(self, user_id, room_ids).await
    }

    async fn rooms_once_joined(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashSet<OwnedRoomId>> {
        Self::rooms_once_joined(self, user_id, room_ids).await
    }

    async fn first_server_member_position(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<Option<StreamOrdering>> {
        Self::first_server_member_position(self, room_id, server).await
    }

    async fn memberships_changed_since(
        &self,
        user_id: &UserId,
        since: StreamOrdering,
    ) -> Result<Vec<Membership>> {
        Self::memberships_changed_since(self, user_id, since).await
    }

    async fn memberships_changed_in_rooms(
        &self,
        room_ids: &[OwnedRoomId],
        since: StreamOrdering,
    ) -> Result<Vec<Membership>> {
        Self::memberships_changed_in_rooms(self, room_ids, since).await
    }

    async fn set_forgotten(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        forgotten: bool,
    ) -> Result<()> {
        Self::set_forgotten(self, room_id, user_id, forgotten).await
    }

    async fn get_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
    ) -> Result<Option<OwnedEventId>> {
        Self::get_txn_event(self, user_id, device_id, txn_id).await
    }

    async fn set_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_id: &EventId,
        client_txn_id: Option<&str>,
    ) -> Result<()> {
        Self::set_txn_event(self, user_id, device_id, txn_key, event_id, client_txn_id).await
    }

    async fn get_event_txn_id(
        &self,
        event_id: &EventId,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<Option<String>> {
        Self::get_event_txn_id(self, event_id, user_id, device_id).await
    }

    async fn prune_txn_ids(&self, before: Ts) -> Result<u64> {
        Self::prune_txn_ids(self, before).await
    }

    async fn set_receipt(&self, receipt: Receipt) -> Result<Option<i64>> {
        Self::set_receipt(self, receipt).await
    }

    async fn receipts_for_room(&self, room_id: &RoomId, since: i64) -> Result<Vec<Receipt>> {
        Self::receipts_for_room(self, room_id, since).await
    }

    async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<Receipt>> {
        Self::receipts_since(self, since, limit).await
    }

    async fn rooms_with_receipts_since(
        &self,
        room_ids: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_with_receipts_since(self, room_ids, since).await
    }

    async fn user_receipts(&self, room_id: &RoomId, user_id: &UserId) -> Result<Vec<Receipt>> {
        Self::user_receipts(self, room_id, user_id).await
    }

    async fn user_read_positions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, StreamOrdering)>> {
        Self::user_read_positions(self, user_id).await
    }

    async fn max_receipt_stream_id(&self) -> Result<i64> {
        Self::max_receipt_stream_id(self).await
    }
}
