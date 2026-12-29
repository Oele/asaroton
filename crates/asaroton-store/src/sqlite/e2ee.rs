//! Device and cross-signing keys, per-device messaging, and notification destinations.

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use ruma::{DeviceId, EventId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};
use serde_json::Value;
use sqlx::{Row, sqlite::SqliteRow, types::Json};

use super::{SqliteStore, accounts, device_streams, keys};
use crate::{
    DehydratedDeviceChange, DehydratedDeviceUpload, E2eeStore, Error, KeyNews, KeySignature,
    OneTimeKeyRow, Pusher, Result, ToDeviceMessage, Ts, UserKeys, UserKeysChange, now_ts,
};

fn decode_user(value: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(value).map_err(|e| Error::Corrupt(e.to_string()))
}

fn pusher_from_row(r: &SqliteRow) -> Result<Pusher> {
    Ok(Pusher {
        enabled: r.try_get("pusher_enabled")?,
        device_id: r.try_get("pusher_device_id")?,
        user_id: decode_user(r.try_get("user_id")?)?,
        app_id: r.try_get("app_id")?,
        pushkey: r.try_get("pushkey")?,
        kind: r.try_get("kind")?,
        app_display_name: r.try_get("app_display_name")?,
        device_display_name: r.try_get("device_display_name")?,
        profile_tag: r.try_get("profile_tag")?,
        lang: r.try_get("lang")?,
        data: r.try_get::<Json<Value>, _>("data")?.0,
        access_token: r.try_get("access_token")?,
    })
}

#[async_trait]
impl E2eeStore for SqliteStore {
    async fn set_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &Value,
    ) -> Result<()> {
        let mut conn = self.writer.acquire().await?;
        set_device_keys(&mut conn, user_id, device_id, keys).await
    }

    async fn get_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<Value>> {
        let row: Option<Json<Value>> = sqlx::query_scalar(
            "SELECT key_json FROM device_keys
            WHERE user_id = ? AND device_id = ?",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        Ok(row.map(|json| json.0))
    }

    async fn all_device_keys(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, Value)>> {
        let rows: Vec<(String, Json<Value>)> = sqlx::query_as(
            "SELECT device_id, key_json FROM device_keys WHERE user_id = ? ORDER BY device_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(device, keys)| (OwnedDeviceId::from(device), keys.0))
            .collect())
    }

    async fn delete_device_keys(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        delete_device_keys(&mut tx, user_id, &[device_id.to_owned()]).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn keys_without_device(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT k.user_id, k.device_id FROM device_keys k JOIN users u ON u.user_id = k.user_id
             WHERE NOT EXISTS (SELECT 1 FROM devices d
                               WHERE d.user_id = k.user_id AND d.device_id = k.device_id)
             ORDER BY 1, 2",
        )
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(user, device)| {
                let user =
                    OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?;
                Ok((user, OwnedDeviceId::from(device)))
            })
            .collect()
    }

    async fn add_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        SqliteStore::add_one_time_keys(self, user_id, device_id, keys).await
    }

    async fn count_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<(String, i64)>> {
        SqliteStore::count_one_time_keys(self, user_id, device_id).await
    }

    async fn claim_one_time_key(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>> {
        SqliteStore::claim_one_time_key(self, user_id, device_id, algorithm).await
    }

    async fn set_fallback_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()> {
        SqliteStore::set_fallback_keys(self, user_id, device_id, keys).await
    }

    async fn unused_fallback_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>> {
        SqliteStore::unused_fallback_algorithms(self, user_id, device_id).await
    }

    async fn set_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
        key: &Value,
    ) -> Result<()> {
        let mut conn = self.writer.acquire().await?;
        set_cross_signing_key(&mut conn, user_id, key_type, key).await
    }

    async fn get_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
    ) -> Result<Option<Value>> {
        let row: Option<Json<Value>> = sqlx::query_scalar(
            "SELECT key_json FROM cross_signing_keys
            WHERE user_id = ? AND key_type = ?",
        )
        .bind(user_id.as_str())
        .bind(key_type)
        .fetch_optional(&self.readers)
        .await?;
        Ok(row.map(|json| json.0))
    }

    async fn keys_of_users(&self, users: &[OwnedUserId]) -> Result<HashMap<OwnedUserId, UserKeys>> {
        let mut found: HashMap<OwnedUserId, UserKeys> = HashMap::new();
        if users.is_empty() {
            return Ok(found);
        }
        let users = serde_json::to_string(users)?;
        // Both reads see the same state of the tables.
        let mut tx = self.readers.begin().await?;
        let devices: Vec<(String, String, Json<Value>)> = sqlx::query_as(
            "SELECT user_id, device_id, key_json FROM device_keys
             WHERE user_id IN (SELECT value FROM json_each(?))",
        )
        .bind(&users)
        .fetch_all(&mut *tx)
        .await?;
        let of_user: Vec<(String, String, Json<Value>)> = sqlx::query_as(
            "SELECT user_id, key_type, key_json FROM cross_signing_keys
             WHERE user_id IN (SELECT value FROM json_each(?))",
        )
        .bind(&users)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        for (user, device, keys) in devices {
            let of = found.entry(decode_user(user)?).or_default();
            of.devices.insert(device.into(), keys.0);
        }
        for (user, key_type, key) in of_user {
            let of = found.entry(decode_user(user)?).or_default();
            of.of_user.insert(key_type, key.0);
        }
        Ok(found)
    }

    async fn change_user_keys(
        &self,
        user_id: &UserId,
        change: &UserKeysChange,
    ) -> Result<Option<i64>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        for (device, keys) in &change.devices {
            match keys {
                Some(keys) => set_device_keys(&mut tx, user_id, device, keys).await?,
                None => {
                    delete_device_keys(&mut tx, user_id, std::slice::from_ref(device)).await?;
                }
            }
        }
        for (key_type, key) in &change.of_user {
            if let Some(key) = key {
                set_cross_signing_key(&mut tx, user_id, key_type, key).await?;
                continue;
            }
            sqlx::query("DELETE FROM cross_signing_keys WHERE user_id = ? AND key_type = ?")
                .bind(user_id.as_str())
                .bind(key_type)
                .execute(&mut *tx)
                .await?;
        }
        for key in &change.unsigned {
            delete_key_signatures(&mut tx, user_id, key).await?;
        }
        for s in &change.signatures {
            add_key_signature(&mut tx, user_id, s).await?;
        }
        let mut at = None;
        for other in change.others_signed(user_id) {
            let one = device_streams::record_change(&mut tx, other, None, Some(user_id));
            at = Some(one.await?);
        }
        if change.report {
            at = Some(device_streams::record_change(&mut tx, user_id, None, None).await?);
        }
        let news = device_streams::record_news(&mut tx, user_id, &change.news).await?;
        tx.commit().await?;
        Ok(news.or(at))
    }

    async fn add_key_signature(
        &self,
        target_user: &UserId,
        target_key: &str,
        signing_user: &UserId,
        signing_key: &str,
        signature: &str,
    ) -> Result<()> {
        let signature = KeySignature {
            target_user: target_user.to_owned(),
            target_key: target_key.to_owned(),
            key_id: signing_key.to_owned(),
            signature: signature.to_owned(),
        };
        add_key_signature(&mut *self.writer.acquire().await?, signing_user, &signature).await
    }

    async fn key_signatures(
        &self,
        target_user: &UserId,
        target_key: &str,
    ) -> Result<Vec<(OwnedUserId, String, String)>> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT signing_user_id, signing_key_id, signature FROM key_signatures
             WHERE target_user_id = ? AND target_key_id = ?",
        )
        .bind(target_user.as_str())
        .bind(target_key)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(user, key, signature)| Ok((decode_user(user)?, key, signature)))
            .collect()
    }

    async fn add_device_list_change(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<i64> {
        SqliteStore::add_device_list_change(self, user_id, device_id).await
    }

    async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>> {
        SqliteStore::device_list_changes_since(self, viewer, since, to).await
    }

    async fn thin_device_list_changes(&self, after: i64, before: Ts) -> Result<(i64, u64)> {
        SqliteStore::thin_device_list_changes(self, after, before).await
    }

    async fn max_device_list_stream_id(&self) -> Result<i64> {
        SqliteStore::max_device_list_stream_id(self).await
    }

    async fn previous_device_change(&self, user_id: &UserId, before: i64) -> Result<Option<i64>> {
        SqliteStore::previous_device_change(self, user_id, before).await
    }

    async fn device_stream_ids(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>> {
        SqliteStore::device_stream_ids(self, user_id).await
    }

    async fn owner_signed_devices(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT DISTINCT s.target_user_id, s.target_key_id FROM key_signatures s
             JOIN device_keys k ON k.user_id = s.target_user_id AND k.device_id = s.target_key_id
             WHERE s.signing_user_id = s.target_user_id ORDER BY 1, 2",
        )
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(user, device)| Ok((decode_user(user)?, OwnedDeviceId::from(device))))
            .collect()
    }

    async fn add_to_device_message(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &Value,
    ) -> Result<i64> {
        SqliteStore::add_to_device_message(self, user_id, device_id, sender, event_type, content)
            .await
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
        SqliteStore::add_client_to_device_messages(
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
        SqliteStore::add_remote_to_device_messages(
            self, origin, message_id, sender, event_type, messages,
        )
        .await
    }

    async fn prune_received_to_device(&self, before: Ts) -> Result<u64> {
        SqliteStore::prune_received_to_device(self, before).await
    }

    async fn to_device_messages(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        since: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<ToDeviceMessage>> {
        SqliteStore::to_device_messages(self, user_id, device_id, since, to, limit).await
    }

    async fn delete_to_device_messages_up_to(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        up_to: i64,
    ) -> Result<()> {
        SqliteStore::delete_to_device_messages_up_to(self, user_id, device_id, up_to).await
    }

    async fn replace_dehydrated_device(
        &self,
        upload: DehydratedDeviceUpload,
    ) -> Result<Option<DehydratedDeviceChange>> {
        let user = &upload.user_id;
        let device = &upload.device_id;
        // Reserve the writer before checking whether a normal session owns the ID.
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let current: Option<(String, Option<Json<Value>>)> = sqlx::query_as(
            "SELECT d.device_id, k.key_json FROM dehydrated_devices d
             LEFT JOIN device_keys k USING (user_id, device_id)
             WHERE d.user_id = ?",
        )
        .bind(user.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let (removed, keys_changed) = match current {
            Some((id, keys)) if id == device.as_str() => {
                (None, keys.is_none_or(|keys| keys.0 != upload.device_keys))
            }
            previous => {
                let in_use: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM devices WHERE user_id = ? AND device_id = ?)",
                )
                .bind(user.as_str())
                .bind(device.as_str())
                .fetch_one(&mut *tx)
                .await?;
                if in_use {
                    tx.rollback().await?;
                    return Ok(None);
                }
                (previous.map(|(id, _)| OwnedDeviceId::from(id)), true)
            }
        };
        accounts::delete_devices(&mut tx, user, removed.as_slice()).await?;
        accounts::create_device(&mut tx, user, device, upload.display_name.as_deref()).await?;
        set_dehydrated_device(&mut tx, user, device, &upload.device_data).await?;
        keys::add_one_time_keys(&mut tx, user, device, &upload.one_time_keys).await?;
        keys::set_fallback_keys(&mut tx, user, device, &upload.fallback_keys).await?;
        if keys_changed {
            set_device_keys(&mut tx, user, device, &upload.device_keys).await?;
        }
        let mut news = KeyNews::of_deleted(user, removed.as_slice(), &upload.news.servers);
        news.extend(keys_changed.then_some(upload.news));
        let at = device_streams::record_news(&mut tx, user, &news).await?;
        tx.commit().await?;
        Ok(Some(DehydratedDeviceChange { removed, at }))
    }

    async fn delete_dehydrated_device(
        &self,
        user_id: &UserId,
        servers: &[OwnedServerName],
    ) -> Result<Option<DehydratedDeviceChange>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let old: Option<String> =
            sqlx::query_scalar("SELECT device_id FROM dehydrated_devices WHERE user_id = ?")
                .bind(user_id.as_str())
                .fetch_optional(&mut *tx)
                .await?;
        let Some(old) = old.map(OwnedDeviceId::from) else {
            return Ok(None);
        };
        let removed = Some(old);
        accounts::delete_devices(&mut tx, user_id, removed.as_slice()).await?;
        let news = KeyNews::of_deleted(user_id, removed.as_slice(), servers);
        let at = device_streams::record_news(&mut tx, user_id, &news).await?;
        tx.commit().await?;
        Ok(Some(DehydratedDeviceChange { removed, at }))
    }

    async fn set_dehydrated_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        device_data: &Value,
    ) -> Result<()> {
        let mut conn = self.writer.acquire().await?;
        set_dehydrated_device(&mut conn, user_id, device_id, device_data).await
    }

    async fn dehydrated_device(&self, user_id: &UserId) -> Result<Option<(OwnedDeviceId, Value)>> {
        let row: Option<(String, Json<Value>)> = sqlx::query_as(
            "SELECT device_id, device_data FROM dehydrated_devices WHERE user_id = ?",
        )
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        Ok(row.map(|(device, data)| (OwnedDeviceId::from(device), data.0)))
    }

    async fn max_to_device_stream_id(&self) -> Result<i64> {
        SqliteStore::max_to_device_stream_id(self).await
    }

    async fn go_on_to_device_after(&self, position: i64) -> Result<()> {
        sqlx::query(
            "UPDATE sync_stream_positions SET position = MAX(position, ?) WHERE name = 'to_device'",
        )
        .bind(position)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(Value, i64)>> {
        SqliteStore::get_push_rules(self, user_id).await
    }

    async fn set_push_rules(&self, user_id: &UserId, ruleset: &Value) -> Result<i64> {
        SqliteStore::set_push_rules(self, user_id, ruleset).await
    }

    async fn set_pusher(&self, p: Pusher) -> Result<()> {
        let written = sqlx::query(
            "INSERT INTO pushers (user_id, app_id, pushkey, kind, app_display_name, device_display_name, profile_tag, lang, data, created_ts, access_token, pusher_enabled, pusher_device_id)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13
             WHERE ?4 <> 'http' OR ?13 IS NULL OR EXISTS (
                 SELECT 1 FROM devices WHERE user_id = ?1 AND device_id = ?13
             )
             ON CONFLICT (user_id, app_id, pushkey) DO UPDATE SET kind = EXCLUDED.kind, app_display_name = EXCLUDED.app_display_name,
                device_display_name = EXCLUDED.device_display_name, profile_tag = EXCLUDED.profile_tag, lang = EXCLUDED.lang,
                data = EXCLUDED.data, access_token = EXCLUDED.access_token, pusher_enabled = EXCLUDED.pusher_enabled, pusher_device_id = EXCLUDED.pusher_device_id",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(&p.kind)
        .bind(&p.app_display_name)
        .bind(&p.device_display_name)
        .bind(&p.profile_tag)
        .bind(&p.lang)
        .bind(Json(&p.data))
        .bind(now_ts())
        .bind(&p.access_token)
        .bind(p.enabled)
        .bind(&p.device_id)
        .execute(&self.writer)
        .await?;
        if written.rows_affected() == 0 {
            return Err(Error::NotFound("device"));
        }
        Ok(())
    }

    async fn delete_pushers_of_others(
        &self,
        user_id: &UserId,
        app_id: &str,
        pushkey: &str,
    ) -> Result<()> {
        sqlx::query("DELETE FROM pushers WHERE user_id <> ?1 AND app_id = ?2 AND pushkey = ?3")
            .bind(user_id.as_str())
            .bind(app_id)
            .bind(pushkey)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn delete_pusher(&self, user_id: &UserId, app_id: &str, pushkey: &str) -> Result<()> {
        sqlx::query("DELETE FROM pushers WHERE user_id = ?1 AND app_id = ?2 AND pushkey = ?3")
            .bind(user_id.as_str())
            .bind(app_id)
            .bind(pushkey)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn delete_pusher_if_unchanged(&self, p: &Pusher) -> Result<bool> {
        let result = sqlx::query(
            "DELETE FROM pushers WHERE user_id = ?1 AND app_id = ?2 AND pushkey = ?3
             AND kind = ?4 AND app_display_name = ?5 AND device_display_name = ?6
             AND profile_tag IS ?7 AND lang = ?8 AND data = ?9
             AND access_token IS ?10 AND pusher_enabled = ?11 AND pusher_device_id IS ?12",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(&p.kind)
        .bind(&p.app_display_name)
        .bind(&p.device_display_name)
        .bind(&p.profile_tag)
        .bind(&p.lang)
        .bind(Json(&p.data))
        .bind(&p.access_token)
        .bind(p.enabled)
        .bind(&p.device_id)
        .execute(&self.writer)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn users_with_pushers(&self) -> Result<Vec<OwnedUserId>> {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT user_id FROM pushers WHERE kind = 'http' AND pusher_enabled",
        )
        .fetch_all(&self.readers)
        .await?;
        Ok(ids
            .into_iter()
            .filter_map(|id| OwnedUserId::try_from(id).ok())
            .collect())
    }

    async fn pushers(&self, user_id: &UserId) -> Result<Vec<Pusher>> {
        sqlx::query("SELECT * FROM pushers WHERE user_id = ?1")
            .bind(user_id.as_str())
            .fetch_all(&self.readers)
            .await?
            .iter()
            .map(pusher_from_row)
            .collect()
    }

    async fn push_is_current(
        &self,
        p: &Pusher,
        event_id: &EventId,
        recipient: crate::PushRecipient,
    ) -> Result<bool> {
        let current = sqlx::query(
            "SELECT * FROM pushers WHERE user_id = ?1 AND app_id = ?2 AND pushkey = ?3
             AND NOT EXISTS (SELECT 1 FROM users WHERE user_id = ?1 AND (is_locked OR is_deactivated))
             AND EXISTS (
                 SELECT 1 FROM events e JOIN rooms r ON r.room_id = e.room_id
                 LEFT JOIN room_memberships m ON m.room_id = e.room_id AND m.user_id = ?1
                 WHERE e.event_id = ?4 AND e.original_json IS NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM account_data a, json_each(a.content, '$.ignored_users') ignored
                     WHERE a.user_id = ?1 AND a.room_id = '' AND a.data_type = 'm.ignored_user_list'
                     AND json_type(a.content, '$.ignored_users') = 'object' AND ignored.key = e.sender
                     AND NOT EXISTS (SELECT 1 FROM users own WHERE own.user_id = e.sender
                                     AND own.appservice_id LIKE 'io.asaroton.internal.%')
                 )
                 AND CASE WHEN ?5 THEN m.membership = 'join'
                          ELSE m.event_id = e.event_id OR
                               (?6 IS NOT NULL AND (m.event_id IS NULL OR m.stream_ordering < ?6))
                     END
             )",
        )
        .bind(p.user_id.as_str())
        .bind(&p.app_id)
        .bind(&p.pushkey)
        .bind(event_id.as_str())
        .bind(recipient == crate::PushRecipient::Joined)
        .bind(recipient.outlier_position())
        .fetch_optional(&self.readers)
        .await?
        .as_ref()
        .map(pusher_from_row)
        .transpose()?;
        Ok(current.as_ref() == Some(p))
    }
}

async fn set_device_keys(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    keys: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO device_keys (user_id, device_id, key_json, updated_ts) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (user_id, device_id) DO UPDATE SET key_json = EXCLUDED.key_json, updated_ts = EXCLUDED.updated_ts",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(Json(keys))
    .bind(now_ts())
    .execute(conn)
    .await?;
    Ok(())
}

async fn set_cross_signing_key(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    key_type: &str,
    key: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO cross_signing_keys (user_id, key_type, key_json, updated_ts) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (user_id, key_type) DO UPDATE SET key_json = EXCLUDED.key_json, updated_ts = EXCLUDED.updated_ts",
    )
    .bind(user_id.as_str())
    .bind(key_type)
    .bind(Json(key))
    .bind(now_ts())
    .execute(conn)
    .await?;
    Ok(())
}

async fn add_key_signature(
    conn: &mut sqlx::SqliteConnection,
    signing_user: &UserId,
    s: &KeySignature,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO key_signatures (target_user_id, target_key_id, signing_user_id, signing_key_id, signature)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (target_user_id, target_key_id, signing_user_id, signing_key_id) DO UPDATE SET signature = EXCLUDED.signature",
    )
    .bind(s.target_user.as_str())
    .bind(&s.target_key)
    .bind(signing_user.as_str())
    .bind(&s.key_id)
    .bind(&s.signature)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn delete_key_signatures(
    conn: &mut sqlx::SqliteConnection,
    target_user: &UserId,
    target_key: &str,
) -> Result<()> {
    sqlx::query("DELETE FROM key_signatures WHERE target_user_id = ? AND target_key_id = ?")
        .bind(target_user.as_str())
        .bind(target_key)
        .execute(conn)
        .await?;
    Ok(())
}

pub(super) async fn delete_device_keys(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    devices: &[OwnedDeviceId],
) -> Result<()> {
    for statement in [
        "DELETE FROM device_keys
          WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        "DELETE FROM one_time_keys
          WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        "DELETE FROM fallback_keys
          WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        "DELETE FROM key_signatures
          WHERE target_user_id = ?1 AND target_key_id IN (SELECT value FROM json_each(?2))",
    ] {
        sqlx::query(statement)
            .bind(user_id.as_str())
            .bind(Json(devices))
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

async fn set_dehydrated_device(
    conn: &mut sqlx::SqliteConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    device_data: &Value,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO dehydrated_devices (user_id, device_id, device_data, created_ts)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (user_id) DO UPDATE SET device_id = EXCLUDED.device_id,
            device_data = EXCLUDED.device_data, created_ts = EXCLUDED.created_ts",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(Json(device_data))
    .bind(now_ts())
    .execute(conn)
    .await?;
    Ok(())
}
