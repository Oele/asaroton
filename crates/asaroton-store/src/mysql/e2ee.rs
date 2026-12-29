//! End-to-end encryption storage shared by sync, federation and device management.
use std::collections::{BTreeMap, HashMap};

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{DeviceId, EventId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};
use serde_json::Value;

use super::MySqlStore;
use crate::{
    E2eeStore, OneTimeKeyRow, Pusher, Result, ToDeviceMessage, Ts, UserKeys, UserKeysChange,
};

#[retry_deadlocks]
#[async_trait]
impl E2eeStore for MySqlStore {
    async fn set_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &Value,
    ) -> Result<()> {
        Self::set_device_keys(self, user_id, device_id, keys).await
    }

    async fn get_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<Value>> {
        Self::get_device_keys(self, user_id, device_id).await
    }

    async fn all_device_keys(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, Value)>> {
        Self::all_device_keys(self, user_id).await
    }

    async fn delete_device_keys(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        Self::delete_device_keys(self, user_id, device_id).await
    }

    async fn keys_without_device(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        Self::keys_without_device(self).await
    }

    async fn add_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        Self::add_one_time_keys(self, user_id, device_id, keys).await
    }

    async fn count_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<(String, i64)>> {
        Self::count_one_time_keys(self, user_id, device_id).await
    }

    async fn claim_one_time_key(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>> {
        Self::claim_one_time_key(self, user_id, device_id, algorithm).await
    }

    async fn set_fallback_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        Self::set_fallback_keys(self, user_id, device_id, keys).await
    }

    async fn unused_fallback_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>> {
        Self::unused_fallback_algorithms(self, user_id, device_id).await
    }

    async fn set_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
        key: &Value,
    ) -> Result<()> {
        Self::set_cross_signing_key(self, user_id, key_type, key).await
    }

    async fn get_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
    ) -> Result<Option<Value>> {
        Self::get_cross_signing_key(self, user_id, key_type).await
    }

    async fn keys_of_users(&self, users: &[OwnedUserId]) -> Result<HashMap<OwnedUserId, UserKeys>> {
        Self::keys_of_users(self, users).await
    }

    async fn change_user_keys(
        &self,
        user_id: &UserId,
        change: &UserKeysChange,
    ) -> Result<Option<i64>> {
        Self::change_user_keys(self, user_id, change).await
    }

    async fn add_key_signature(
        &self,
        target_user: &UserId,
        target_key: &str,
        signing_user: &UserId,
        signing_key: &str,
        signature: &str,
    ) -> Result<()> {
        Self::add_key_signature(
            self,
            target_user,
            target_key,
            signing_user,
            signing_key,
            signature,
        )
        .await
    }

    async fn key_signatures(
        &self,
        target_user: &UserId,
        target_key: &str,
    ) -> Result<Vec<(OwnedUserId, String, String)>> {
        Self::key_signatures(self, target_user, target_key).await
    }

    async fn add_device_list_change(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<i64> {
        Self::add_device_list_change(self, user_id, device_id).await
    }

    async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>> {
        Self::device_list_changes_since(self, viewer, since, to).await
    }

    async fn thin_device_list_changes(&self, after: i64, before: Ts) -> Result<(i64, u64)> {
        Self::thin_device_list_changes(self, after, before).await
    }

    async fn max_device_list_stream_id(&self) -> Result<i64> {
        Self::max_device_list_stream_id(self).await
    }

    async fn previous_device_change(&self, user_id: &UserId, before: i64) -> Result<Option<i64>> {
        Self::previous_device_change(self, user_id, before).await
    }

    async fn device_stream_ids(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>> {
        Self::device_stream_ids(self, user_id).await
    }

    async fn owner_signed_devices(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        Self::owner_signed_devices(self).await
    }

    async fn add_to_device_message(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &Value,
    ) -> Result<i64> {
        Self::add_to_device_message(self, user_id, device_id, sender, event_type, content).await
    }

    async fn add_client_to_device_messages(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
        outgoing: BTreeMap<OwnedServerName, Value>,
    ) -> Result<Option<i64>> {
        Self::add_client_to_device_messages(
            self, sender, device_id, txn_key, event_type, messages, outgoing,
        )
        .await
    }

    async fn add_remote_to_device_messages(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
    ) -> Result<Option<i64>> {
        Self::add_remote_to_device_messages(self, origin, message_id, sender, event_type, messages)
            .await
    }

    async fn prune_received_to_device(&self, before: Ts) -> Result<u64> {
        Self::prune_received_to_device(self, before).await
    }

    async fn to_device_messages(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        since: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<ToDeviceMessage>> {
        Self::to_device_messages(self, user_id, device_id, since, to, limit).await
    }

    async fn delete_to_device_messages_up_to(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        up_to: i64,
    ) -> Result<()> {
        Self::delete_to_device_messages_up_to(self, user_id, device_id, up_to).await
    }

    async fn replace_dehydrated_device(
        &self,
        upload: crate::DehydratedDeviceUpload,
    ) -> Result<Option<crate::DehydratedDeviceChange>> {
        Self::replace_dehydrated_device(self, upload).await
    }

    async fn delete_dehydrated_device(
        &self,
        user_id: &UserId,
        servers: &[OwnedServerName],
    ) -> Result<Option<crate::DehydratedDeviceChange>> {
        Self::delete_dehydrated_device(self, user_id, servers).await
    }

    async fn set_dehydrated_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        device_data: &Value,
    ) -> Result<()> {
        Self::set_dehydrated_device(self, user_id, device_id, device_data).await
    }

    async fn dehydrated_device(&self, user_id: &UserId) -> Result<Option<(OwnedDeviceId, Value)>> {
        Self::dehydrated_device(self, user_id).await
    }

    async fn max_to_device_stream_id(&self) -> Result<i64> {
        Self::max_to_device_stream_id(self).await
    }

    async fn go_on_to_device_after(&self, position: i64) -> Result<()> {
        sqlx::query(
            "UPDATE sync_stream_positions SET position=GREATEST(position,?) WHERE name='to_device'",
        )
        .bind(position)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(Value, i64)>> {
        Self::get_push_rules(self, user_id).await
    }

    async fn set_push_rules(&self, user_id: &UserId, ruleset: &Value) -> Result<i64> {
        Self::set_push_rules(self, user_id, ruleset).await
    }

    async fn set_pusher(&self, p: Pusher) -> Result<()> {
        Self::set_pusher(self, p).await
    }

    async fn delete_pushers_of_others(
        &self,
        user_id: &UserId,
        app_id: &str,
        pushkey: &str,
    ) -> Result<()> {
        Self::delete_pushers_of_others(self, user_id, app_id, pushkey).await
    }

    async fn delete_pusher(&self, user_id: &UserId, app_id: &str, pushkey: &str) -> Result<()> {
        Self::delete_pusher(self, user_id, app_id, pushkey).await
    }

    async fn delete_pusher_if_unchanged(&self, p: &Pusher) -> Result<bool> {
        Self::delete_pusher_if_unchanged(self, p).await
    }

    async fn push_is_current(
        &self,
        p: &Pusher,
        event_id: &EventId,
        recipient: crate::PushRecipient,
    ) -> Result<bool> {
        Self::push_is_current(self, p, event_id, recipient).await
    }

    async fn users_with_pushers(&self) -> Result<Vec<OwnedUserId>> {
        Self::users_with_pushers(self).await
    }

    async fn pushers(&self, user_id: &UserId) -> Result<Vec<Pusher>> {
        Self::pushers(self, user_id).await
    }
}
