//! Dehydrated devices and notification destinations.
use ruma::{DeviceId, EventId, OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use serde_json::Value;
use sqlx::{MySql, Row, Transaction, mysql::MySqlRow, types::Json};

use super::{
    MySqlStore, accounts::lock_account_id, device_keys::SignedKeys, device_lists, sessions,
};
use crate::{
    DehydratedDeviceChange, DehydratedDeviceUpload, Error, KeyNews, Pusher, Result, now_ts,
    parse_ids,
};

async fn device_pk(
    tx: &mut Transaction<'_, MySql>,
    owner: i64,
    device: &DeviceId,
) -> Result<Option<i64>> {
    let device_id = device.as_str().as_bytes();
    Ok(sqlx::query_scalar(
        "SELECT id FROM devices WHERE user_pk=? AND device_hash=UNHEX(SHA2(?,256))
             AND device_id=? FOR UPDATE",
    )
    .bind(owner)
    .bind(device_id)
    .bind(device_id)
    .fetch_optional(&mut **tx)
    .await?)
}

async fn save_dehydrated_data(
    tx: &mut Transaction<'_, MySql>,
    owner: i64,
    device: &DeviceId,
    data: &Value,
) -> Result<()> {
    let device_pk = device_pk(tx, owner, device)
        .await?
        .ok_or(Error::NotFound("device"))?;
    sqlx::query(
        "INSERT INTO dehydrated_devices (user_pk,device_pk,device_data,created_ts)
             VALUES (?,?,?,?) AS new ON DUPLICATE KEY UPDATE device_pk=new.device_pk,
             device_data=new.device_data,created_ts=new.created_ts",
    )
    .bind(owner)
    .bind(device_pk)
    .bind(Json(data))
    .bind(now_ts())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn decode_pusher(row: &MySqlRow, user: &UserId) -> Result<Pusher> {
    Ok(Pusher {
        enabled: row.try_get("pusher_enabled")?,
        device_id: row.try_get("pusher_device_id")?,
        user_id: user.to_owned(),
        app_id: row.try_get("app_id")?,
        pushkey: row.try_get("pushkey")?,
        kind: row.try_get("kind")?,
        app_display_name: row.try_get("app_display_name")?,
        device_display_name: row.try_get("device_display_name")?,
        profile_tag: row.try_get("profile_tag")?,
        lang: row.try_get("lang")?,
        data: row.try_get::<Json<Value>, _>("data")?.0,
        access_token: row.try_get("access_token")?,
    })
}

impl MySqlStore {
    pub async fn replace_dehydrated_device(
        &self,
        upload: DehydratedDeviceUpload,
    ) -> Result<Option<DehydratedDeviceChange>> {
        let user = &upload.user_id;
        let device = &upload.device_id;
        let mut tx = self.pool.begin().await?;
        // Serialise with device creation and deletion, even on first upload.
        let owner = lock_account_id(&mut tx, user)
            .await?
            .ok_or(Error::NotFound("user"))?;
        let old: Option<(String, Option<Json<Value>>)> = sqlx::query_as(
            "SELECT CONVERT(d.device_id USING utf8mb4),k.key_json FROM dehydrated_devices h
             JOIN devices d ON d.id=h.device_pk AND d.user_pk=h.user_pk
             LEFT JOIN device_keys k ON k.user_hash=UNHEX(SHA2(?,256)) AND k.user_id=?
                AND k.device_hash=d.device_hash AND k.device_id=d.device_id
             WHERE h.user_pk=? FOR UPDATE",
        )
        .bind(user.as_str().as_bytes())
        .bind(user.as_str().as_bytes())
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?;
        let (removed, keys_changed) = match old {
            Some((id, keys)) if id == device.as_str() => {
                (None, keys.is_none_or(|key| key.0 != upload.device_keys))
            }
            previous => {
                if device_pk(&mut tx, owner, device).await?.is_some() {
                    tx.rollback().await?;
                    return Ok(None);
                }
                (previous.map(|(id, _)| OwnedDeviceId::from(id)), true)
            }
        };
        if let Some(previous) = &removed {
            sessions::delete_device_in(&mut tx, owner, previous).await?;
            Self::delete_device_keys_in(&mut tx, user, previous).await?;
        }
        sessions::upsert_device(
            &mut tx,
            owner,
            device,
            upload.display_name.as_deref(),
            None,
            now_ts(),
        )
        .await?;
        save_dehydrated_data(&mut tx, owner, device, &upload.device_data).await?;
        Self::upload_keys_in(
            &mut tx,
            user,
            device,
            &upload.one_time_keys,
            &upload.fallback_keys,
        )
        .await?;
        if keys_changed {
            SignedKeys::Device
                .set_in(&mut tx, user, device.as_str(), &upload.device_keys)
                .await?;
        }
        // Last: whoever writes to the stream waits for this transaction from here on.
        let mut news = KeyNews::of_deleted(user, removed.as_slice(), &upload.news.servers);
        news.extend(keys_changed.then_some(upload.news));
        let at = device_lists::record_news(&mut tx, user, &news).await?;
        tx.commit().await?;
        Ok(Some(DehydratedDeviceChange { removed, at }))
    }

    pub async fn delete_dehydrated_device(
        &self,
        user: &UserId,
        servers: &[OwnedServerName],
    ) -> Result<Option<DehydratedDeviceChange>> {
        let mut tx = self.pool.begin().await?;
        let owner = lock_account_id(&mut tx, user)
            .await?
            .ok_or(Error::NotFound("user"))?;
        let old: Option<String> = sqlx::query_scalar(
            "SELECT CONVERT(d.device_id USING utf8mb4) FROM dehydrated_devices h
             JOIN devices d ON d.id=h.device_pk AND d.user_pk=h.user_pk
             WHERE h.user_pk=? FOR UPDATE",
        )
        .bind(owner)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(old) = old.map(OwnedDeviceId::from) else {
            return Ok(None);
        };
        sessions::delete_device_in(&mut tx, owner, &old).await?;
        Self::delete_device_keys_in(&mut tx, user, &old).await?;
        let removed = Some(old);
        let news = KeyNews::of_deleted(user, removed.as_slice(), servers);
        let at = device_lists::record_news(&mut tx, user, &news).await?;
        tx.commit().await?;
        Ok(Some(DehydratedDeviceChange { removed, at }))
    }

    pub async fn set_dehydrated_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        data: &Value,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let owner = lock_account_id(&mut tx, user)
            .await?
            .ok_or(Error::NotFound("device"))?;
        save_dehydrated_data(&mut tx, owner, device, data).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn dehydrated_device(&self, user: &UserId) -> Result<Option<(OwnedDeviceId, Value)>> {
        let owner = user.as_str().as_bytes();
        let row: Option<(String, Json<Value>)> = sqlx::query_as(
            "SELECT CONVERT(d.device_id USING utf8mb4),h.device_data FROM users u
             JOIN dehydrated_devices h ON h.user_pk=u.id
             JOIN devices d ON d.id=h.device_pk AND d.user_pk=h.user_pk
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?",
        )
        .bind(owner)
        .bind(owner)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(device, data)| (device.into(), data.0)))
    }

    pub async fn set_pusher(&self, pusher: Pusher) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if pusher.kind == "http"
            && let Some(device) = pusher.device_id.as_deref()
        {
            let id = lock_account_id(&mut tx, &pusher.user_id)
                .await?
                .ok_or(Error::NotFound("device"))?;
            device_pk(&mut tx, id, device.into())
                .await?
                .ok_or(Error::NotFound("device"))?;
        }
        let owner = pusher.user_id.as_str().as_bytes();
        let app = pusher.app_id.as_bytes();
        let key = pusher.pushkey.as_bytes();
        sqlx::query(
            "INSERT INTO pushers (user_id,app_id,pushkey,kind,app_display_name,device_display_name,
                                  profile_tag,lang,data,created_ts,access_token,pusher_enabled,pusher_device_id)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) AS new ON DUPLICATE KEY UPDATE kind=new.kind,
             app_display_name=new.app_display_name,device_display_name=new.device_display_name,
             profile_tag=new.profile_tag,lang=new.lang,data=new.data,access_token=new.access_token,
             pusher_enabled=new.pusher_enabled,pusher_device_id=new.pusher_device_id",
        )
        .bind(owner)
        .bind(app)
        .bind(key)
        .bind(pusher.kind.as_bytes())
        .bind(pusher.app_display_name)
        .bind(pusher.device_display_name)
        .bind(pusher.profile_tag)
        .bind(pusher.lang)
        .bind(Json(pusher.data))
        .bind(now_ts())
        .bind(pusher.access_token.as_deref().map(str::as_bytes))
        .bind(pusher.enabled)
        .bind(pusher.device_id)
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT user_id=? AND app_id=? AND pushkey=? FROM pushers
             WHERE user_hash=UNHEX(SHA2(?,256)) AND app_hash=UNHEX(SHA2(?,256))
             AND pushkey_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(owner)
        .bind(app)
        .bind(key)
        .bind(owner)
        .bind(app)
        .bind(key)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused("pusher identity digest collision".into()));
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_pusher(&self, user: &UserId, app_id: &str, pushkey: &str) -> Result<()> {
        let owner = user.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
             AND app_hash=UNHEX(SHA2(?,256)) AND app_id=?
             AND pushkey_hash=UNHEX(SHA2(?,256)) AND pushkey=?",
        )
        .bind(owner)
        .bind(owner)
        .bind(app_id.as_bytes())
        .bind(app_id.as_bytes())
        .bind(pushkey.as_bytes())
        .bind(pushkey.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_pusher_if_unchanged(&self, p: &Pusher) -> Result<bool> {
        let owner = p.user_id.as_str().as_bytes();
        // Compare text byte for byte even under a case-insensitive database collation.
        let result = sqlx::query(
            "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
             AND app_hash=UNHEX(SHA2(?,256)) AND app_id=?
             AND pushkey_hash=UNHEX(SHA2(?,256)) AND pushkey=?
             AND kind=? AND CAST(app_display_name AS BINARY)=? AND CAST(device_display_name AS BINARY)=?
             AND CAST(profile_tag AS BINARY) <=> ? AND CAST(lang AS BINARY)=?
             AND CAST(data AS BINARY)=? AND access_token <=> ?
             AND pusher_enabled=? AND CAST(pusher_device_id AS BINARY) <=> ?",
        )
        .bind(owner)
        .bind(owner)
        .bind(p.app_id.as_bytes())
        .bind(p.app_id.as_bytes())
        .bind(p.pushkey.as_bytes())
        .bind(p.pushkey.as_bytes())
        .bind(p.kind.as_bytes())
        .bind(p.app_display_name.as_bytes())
        .bind(p.device_display_name.as_bytes())
        .bind(p.profile_tag.as_deref().map(str::as_bytes))
        .bind(p.lang.as_bytes())
        .bind(Json(&p.data))
        .bind(p.access_token.as_deref().map(str::as_bytes))
        .bind(p.enabled)
        .bind(p.device_id.as_deref().map(str::as_bytes))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn delete_pushers_of_others(
        &self,
        user: &UserId,
        app_id: &str,
        pushkey: &str,
    ) -> Result<()> {
        // No index begins with the app, so looked up without a lock on the pushers of everybody.
        let others: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(user_id USING utf8mb4) FROM pushers
              WHERE app_hash=UNHEX(SHA2(?,256)) AND app_id=?
                AND pushkey_hash=UNHEX(SHA2(?,256)) AND pushkey=? AND user_id<>?",
        )
        .bind(app_id.as_bytes())
        .bind(app_id.as_bytes())
        .bind(pushkey.as_bytes())
        .bind(pushkey.as_bytes())
        .bind(user.as_str().as_bytes())
        .fetch_all(&self.pool)
        .await?;
        for other in parse_ids::<OwnedUserId>(others) {
            self.delete_pusher(&other, app_id, pushkey).await?;
        }
        Ok(())
    }

    pub async fn delete_other_pushers(
        &self,
        user: &UserId,
        keep_device: Option<&DeviceId>,
        keep_token: Option<&str>,
    ) -> Result<()> {
        let owner = user.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND NOT COALESCE(
                 IF(pusher_device_id IS NULL, access_token=?, CAST(pusher_device_id AS BINARY)=?),
                 FALSE)",
        )
        .bind(owner)
        .bind(owner)
        .bind(keep_token.map(str::as_bytes))
        .bind(keep_device.map(|device| device.as_str().as_bytes()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn pushers(&self, user: &UserId) -> Result<Vec<Pusher>> {
        let owner = user.as_str().as_bytes();
        let rows = sqlx::query(
            "SELECT CONVERT(app_id USING utf8mb4) AS app_id, CONVERT(pushkey USING utf8mb4) AS pushkey,
             CONVERT(kind USING utf8mb4) AS kind,app_display_name,device_display_name,profile_tag,lang,data,
             CONVERT(access_token USING utf8mb4) AS access_token,pusher_enabled,pusher_device_id FROM pushers
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        )
        .bind(owner)
        .bind(owner)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(|row| decode_pusher(row, user)).collect()
    }

    pub async fn push_is_current(
        &self,
        p: &Pusher,
        event_id: &EventId,
        recipient: crate::PushRecipient,
    ) -> Result<bool> {
        let owner = p.user_id.as_str().as_bytes();
        let event = event_id.as_str().as_bytes();
        let row = sqlx::query(
            "SELECT CONVERT(app_id USING utf8mb4) AS app_id, CONVERT(pushkey USING utf8mb4) AS pushkey,
             CONVERT(kind USING utf8mb4) AS kind,app_display_name,device_display_name,profile_tag,lang,data,
             CONVERT(access_token USING utf8mb4) AS access_token,pusher_enabled,pusher_device_id FROM pushers
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
             AND app_hash=UNHEX(SHA2(?,256)) AND app_id=?
             AND pushkey_hash=UNHEX(SHA2(?,256)) AND pushkey=?
             AND NOT EXISTS (
                 SELECT 1 FROM users u WHERE u.user_hash=pushers.user_hash
                 AND u.user_id=pushers.user_id AND (u.is_locked OR u.is_deactivated)
             )
             AND EXISTS (
                 SELECT 1 FROM events e JOIN rooms r ON r.id=e.room_pk
                 LEFT JOIN room_memberships m ON m.room_pk=e.room_pk
                     AND m.user_hash=UNHEX(SHA2(?,256)) AND m.user_id=?
                 WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=? AND e.original_json IS NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM account_data a
                     WHERE a.user_id=pushers.user_id AND a.room_id=_binary''
                     AND a.data_type=_binary'm.ignored_user_list'
                     AND JSON_CONTAINS(JSON_KEYS(a.content, '$.ignored_users'),
                                       JSON_QUOTE(CONVERT(e.sender USING utf8mb4)))
                 )
                 AND CASE WHEN ? THEN CAST(m.membership AS BINARY)=_binary'join'
                          ELSE m.event_pk=e.id OR
                               (? IS NOT NULL AND (m.event_pk IS NULL OR m.stream_ordering < ?))
                     END
             )",
        )
        .bind(owner)
        .bind(owner)
        .bind(p.app_id.as_bytes())
        .bind(p.app_id.as_bytes())
        .bind(p.pushkey.as_bytes())
        .bind(p.pushkey.as_bytes())
        .bind(owner)
        .bind(owner)
        .bind(event)
        .bind(event)
        .bind(recipient == crate::PushRecipient::Joined)
        .bind(recipient.outlier_position())
        .bind(recipient.outlier_position())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        Ok(decode_pusher(&row, &p.user_id)? == *p)
    }

    pub async fn users_with_pushers(&self) -> Result<Vec<OwnedUserId>> {
        let users: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(user_id USING utf8mb4) FROM pushers WHERE kind=_binary'http' AND pusher_enabled",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut ids = crate::parse_ids(users);
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }
}

#[cfg(test)]
mod tests;
