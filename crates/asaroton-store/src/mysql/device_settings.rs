//! Dehydrated devices and notification destinations.
use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use serde_json::Value;
use sqlx::{Row, types::Json};

use super::{MySqlStore, accounts::lock_account_id};
use crate::{Error, Pusher, Result, now_ts};

impl MySqlStore {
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
        let device_id = device.as_str().as_bytes();
        let device_pk: i64 = sqlx::query_scalar(
            "SELECT id FROM devices WHERE user_pk=? AND device_hash=UNHEX(SHA2(?,256))
             AND device_id=? FOR SHARE",
        )
        .bind(owner)
        .bind(device_id)
        .bind(device_id)
        .fetch_optional(&mut *tx)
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
        .execute(&mut *tx)
        .await?;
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

    pub async fn delete_pushers_except_token(
        &self,
        user: &UserId,
        keep: Option<&str>,
    ) -> Result<()> {
        let owner = user.as_str().as_bytes();
        let keep = keep.map(str::as_bytes);
        sqlx::query(
            "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
             AND (? IS NULL OR NOT(access_token <=> ?))",
        )
        .bind(owner)
        .bind(owner)
        .bind(keep)
        .bind(keep)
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
        rows.into_iter()
            .map(|r| {
                Ok(Pusher {
                    enabled: r.try_get("pusher_enabled")?,
                    device_id: r.try_get("pusher_device_id")?,
                    user_id: user.to_owned(),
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
            })
            .collect()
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
