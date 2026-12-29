use ruma::{DeviceId, UserId};
use sqlx::{MySql, Transaction};

use super::{DEVICE_COLUMNS, DEVICES_OF_USER, MySqlStore, lock_account_id, lock_login_account};
use crate::{
    AccessToken, Device, Error, RefreshToken, Result, account_rows::DeviceRow,
    has_oauth_admin_scope, now_ts,
};

/// The owner row is already locked. Verify the complete identity before
/// reusing its digest's row, and retain all device keys and timestamps.
pub(in crate::mysql) async fn upsert(
    tx: &mut Transaction<'_, MySql>,
    owner: i64,
    device: &DeviceId,
    name: Option<&str>,
    grant: Option<(&str, &str)>,
    now: i64,
) -> Result<()> {
    let key = device.as_str().as_bytes();
    let existing: Option<(i64, bool)> = sqlx::query_as(
        "SELECT id, device_id=? FROM devices WHERE user_pk=? AND device_hash=UNHEX(SHA2(?,256)) FOR UPDATE",
    )
        .bind(key)
        .bind(owner)
        .bind(key)
        .fetch_optional(&mut **tx)
        .await?;
    let (client, scope) = grant.unzip();
    match existing {
        Some((_, false)) => return Err(Error::Refused("device ID digest collision".into())),
        Some((id, true)) => {
            sqlx::query("UPDATE devices SET display_name=COALESCE(?,display_name),
                oauth_client_id=COALESCE(?,oauth_client_id), oauth_scope=COALESCE(?,oauth_scope) WHERE id=?")
                .bind(name)
                .bind(client)
                .bind(scope)
                .bind(id)
                .execute(&mut **tx)
                .await?;
        }
        None => {
            sqlx::query("INSERT INTO devices (user_pk,device_id,display_name,created_ts,oauth_client_id,oauth_scope)
                    VALUES (?,?,?,?,?,?)")
                .bind(owner)
                .bind(key)
                .bind(name)
                .bind(now)
                .bind(client)
                .bind(scope)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

impl MySqlStore {
    pub async fn create_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<Device> {
        let mut tx = self.pool.begin().await?;
        let owner = lock_account_id(&mut tx, user)
            .await?
            .ok_or(Error::NotFound("user"))?;
        upsert(&mut tx, owner, device, display_name, None, now_ts()).await?;
        let name = user.as_str().as_bytes();
        let key = device.as_str().as_bytes();
        let row: DeviceRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} {DEVICES_OF_USER} AND d.device_hash=UNHEX(SHA2(?,256)) AND d.device_id=?"
        )))
        .bind(name)
        .bind(name)
        .bind(key)
        .bind(key)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        row.try_into()
    }

    pub async fn update_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        name: Option<&str>,
    ) -> Result<()> {
        let key = device.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let owner = lock_account_id(&mut tx, user)
            .await?
            .ok_or(Error::NotFound("device"))?;
        // Count matched devices independently of CLIENT_FOUND_ROWS and same-value updates.
        let id: i64 = sqlx::query_scalar(
            "SELECT id FROM devices WHERE user_pk=? AND device_hash=UNHEX(SHA2(?,256))
                  AND device_id=? FOR UPDATE",
        )
        .bind(owner)
        .bind(key)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound("device"))?;
        sqlx::query("UPDATE devices SET display_name=? WHERE id=?")
            .bind(name)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn create_access_token(&self, token: AccessToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let mut tx = self.pool.begin().await?;
        let owner = lock_login_account(&mut tx, &token.user_id, None).await?;
        sqlx::query("INSERT INTO access_tokens (token,user_pk,device_id,created_ts,expires_ts,
            refresh_token,puppets_user_id,oauth_client_id,oauth_scope,legacy_oauth) VALUES (?,?,?,?,?,?,?,?,?,?)")
            .bind(token.token.as_bytes())
            .bind(owner)
            .bind(token.device_id.as_deref().map(|d| d.as_str().as_bytes()))
            .bind(token.created_ts)
            .bind(token.expires_ts)
            .bind(token.refresh_token.as_deref().map(str::as_bytes))
            .bind(token.puppets_user_id.as_deref().map(|u| u.as_str().as_bytes()))
            .bind(client)
            .bind(scope)
            .bind(legacy)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn create_refresh_token(&self, token: RefreshToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let mut tx = self.pool.begin().await?;
        let owner = lock_login_account(&mut tx, &token.user_id, None).await?;
        sqlx::query(
            "INSERT INTO refresh_tokens (token,user_pk,device_id,created_ts,expires_ts,next_token,
             oauth_client_id,oauth_scope,legacy_oauth) VALUES (?,?,?,?,?,?,?,?,?)",
        )
        .bind(token.token.as_bytes())
        .bind(owner)
        .bind(token.device_id.as_str().as_bytes())
        .bind(token.created_ts)
        .bind(token.expires_ts)
        .bind(token.next_token.as_deref().map(str::as_bytes))
        .bind(client)
        .bind(scope)
        .bind(legacy)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
