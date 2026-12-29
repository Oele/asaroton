//! Device sessions and the credentials issued with them.

use std::collections::HashSet;

use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use sqlx::{MySql, Row, Transaction};

use super::{
    MySqlStore,
    accounts::{lock_account_id, lock_login_account, set_password_hash},
    device_lists,
};
use crate::{
    AccessToken, DeletedDevices, Device, Error, KeyNews, NewDeviceSession, RefreshToken, Result,
    SignOut, TokenGrant,
    account_rows::{DeviceRow, TokenRow, name_sql},
    now_ts,
};

mod devices;
mod oauth;
pub(super) use devices::upsert as upsert_device;
pub(super) use oauth::trusted_client;

pub(super) const DEVICE_COLUMNS: &str = concat!(
    "CONVERT(u.user_id USING utf8mb4) AS user_id, CONVERT(d.device_id USING utf8mb4) AS device_id, ",
    name_sql!("d.display_name"),
    " AS display_name, d.created_ts, d.last_seen_ts, d.last_seen_ip, d.last_seen_user_agent"
);
pub(super) const DEVICES_OF_USER: &str = "FROM devices d JOIN users u ON u.id = d.user_pk
     WHERE u.user_hash = UNHEX(SHA2(?, 256)) AND u.user_id = ?";

const ACCESS_SELECT: &str =
    "SELECT CONVERT(a.token USING utf8mb4) AS token, CONVERT(u.user_id USING utf8mb4) AS user_id,
            CONVERT(a.device_id USING utf8mb4) AS device_id, a.created_ts, a.expires_ts,
            CONVERT(a.refresh_token USING utf8mb4) AS refresh_token,
            CONVERT(a.puppets_user_id USING utf8mb4) AS puppets_user_id,
            a.oauth_client_id, a.oauth_scope, a.legacy_oauth
     FROM access_tokens a JOIN users u ON u.id = a.user_pk";

impl MySqlStore {
    /// Issue classic credentials and create or update the device in the same transaction, which
    /// revokes those that it had before.
    pub async fn create_device_session(
        &self,
        session: NewDeviceSession<'_>,
    ) -> Result<Vec<String>> {
        self.issue_session(session, None, None, None).await
    }

    pub async fn create_device_session_for_password(
        &self,
        session: NewDeviceSession<'_>,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        self.issue_session(session, Some(credential_version), None, None)
            .await
    }

    pub async fn create_device_session_for_email(
        &self,
        session: NewDeviceSession<'_>,
        address: &str,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        self.issue_session(session, Some(credential_version), Some(address), None)
            .await
    }

    async fn issue_session(
        &self,
        session: NewDeviceSession<'_>,
        version: Option<i64>,
        address: Option<&str>,
        grant: Option<(&str, &str)>,
    ) -> Result<Vec<String>> {
        let mut tx = self.pool.begin().await?;
        let owner = if let Some((_, scope)) = grant {
            oauth::lock_account(&mut tx, session.user_id, version, scope).await?
        } else {
            lock_login_account(&mut tx, session.user_id, version).await?
        };
        if let Some(address) = address {
            super::registration::check_email_binding(&mut tx, owner, address).await?;
        }
        let device = session.device_id.as_str().as_bytes();
        let revoked = sqlx::query_scalar(
            "SELECT CONVERT(token USING utf8mb4) FROM access_tokens
             WHERE user_pk=? AND device_hash=UNHEX(SHA2(?,256)) AND device_id=? FOR UPDATE",
        )
        .bind(owner)
        .bind(device)
        .bind(device)
        .fetch_all(&mut *tx)
        .await?;
        revoke_device_tokens(&mut tx, owner, session.device_id).await?;

        let now = now_ts();
        devices::upsert(
            &mut tx,
            owner,
            session.device_id,
            session.display_name,
            grant,
            now,
        )
        .await?;
        let (client, scope) = grant.unzip();
        if let Some(refresh) = session.refresh_token {
            sqlx::query(
                "INSERT INTO refresh_tokens (token,user_pk,device_id,created_ts,oauth_client_id,oauth_scope)
                 VALUES (?,?,?,?,?,?)",
            ).bind(refresh.as_bytes()).bind(owner).bind(device).bind(now).bind(client).bind(scope)
             .execute(&mut *tx).await?;
        }
        sqlx::query(
            "INSERT INTO access_tokens (token,user_pk,device_id,created_ts,expires_ts,refresh_token,oauth_client_id,oauth_scope)
             VALUES (?,?,?,?,?,?,?,?)",
        ).bind(session.access_token.as_bytes()).bind(owner).bind(device).bind(now)
         .bind(session.access_expires_ts).bind(session.refresh_token.map(str::as_bytes)).bind(client).bind(scope)
         .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(revoked)
    }

    pub async fn get_device(&self, user: &UserId, device: &DeviceId) -> Result<Option<Device>> {
        let key = device.as_str().as_bytes();
        let user = user.as_str().as_bytes();
        sqlx::query_as::<_, DeviceRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} {DEVICES_OF_USER} AND d.device_hash = UNHEX(SHA2(?, 256)) AND d.device_id = ?"
        )))
        .bind(user)
        .bind(user)
        .bind(key)
        .bind(key)
        .fetch_optional(&self.pool)
        .await?
        .map(Device::try_from)
        .transpose()
    }

    pub async fn list_devices(&self, user: &UserId) -> Result<Vec<Device>> {
        let user = user.as_str().as_bytes();
        sqlx::query_as::<_, DeviceRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} {DEVICES_OF_USER} AND NOT d.hidden ORDER BY d.created_ts, d.device_id"
        )))
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(Device::try_from)
        .collect()
    }

    /// Update last use while preserving any network details omitted by the caller.
    pub async fn touch_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        ip: Option<&str>,
        agent: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if let Some(user) = lock_account_id(&mut tx, user).await? {
            let key = device.as_str().as_bytes();
            sqlx::query(
                "UPDATE devices SET last_seen_ts = ?, last_seen_ip = COALESCE(?, last_seen_ip),
                            last_seen_user_agent = COALESCE(?, last_seen_user_agent)
                         WHERE user_pk = ? AND device_hash = UNHEX(SHA2(?, 256)) AND device_id = ?",
            )
            .bind(now_ts())
            .bind(ip)
            .bind(agent)
            .bind(user)
            .bind(key)
            .bind(key)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>> {
        sqlx::query_as::<_, TokenRow>(sqlx::AssertSqlSafe(format!(
            "{ACCESS_SELECT} WHERE a.token_hash = UNHEX(SHA2(?, 256)) AND a.token = ?"
        )))
        .bind(token.as_bytes())
        .bind(token.as_bytes())
        .fetch_optional(&self.pool)
        .await?
        .map(AccessToken::try_from)
        .transpose()
    }

    pub async fn get_refresh_token(&self, token: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT CONVERT(r.token USING utf8mb4) AS token, CONVERT(u.user_id USING utf8mb4) AS user_id, CONVERT(r.device_id USING utf8mb4) AS device_id,
                r.created_ts, r.expires_ts, CONVERT(r.next_token USING utf8mb4) AS next_token,
                r.oauth_client_id, r.oauth_scope, r.legacy_oauth
             FROM refresh_tokens r JOIN users u ON u.id = r.user_pk
             WHERE r.token_hash = UNHEX(SHA2(?, 256)) AND r.token = ?",
        )
        .bind(token.as_bytes())
        .bind(token.as_bytes())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    pub async fn newest_of_refresh_line(&self, line: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT CONVERT(r.token USING utf8mb4) AS token, CONVERT(u.user_id USING utf8mb4) AS user_id, CONVERT(r.device_id USING utf8mb4) AS device_id,
                r.created_ts, r.expires_ts, CONVERT(r.next_token USING utf8mb4) AS next_token,
                r.oauth_client_id, r.oauth_scope, r.legacy_oauth
             FROM refresh_tokens r JOIN users u ON u.id = r.user_pk
             WHERE r.token > ? AND r.token < ? ORDER BY r.created_ts DESC LIMIT 1",
        )
        .bind(line.as_bytes())
        .bind(crate::end_of_refresh_line(line).into_bytes())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    pub async fn access_token_for_refresh_token(
        &self,
        refresh: &str,
    ) -> Result<Option<AccessToken>> {
        sqlx::query_as::<_, TokenRow>(sqlx::AssertSqlSafe(format!(
            "{ACCESS_SELECT} JOIN refresh_tokens r ON r.token_hash = a.refresh_hash AND r.token = a.refresh_token
             WHERE a.refresh_hash = UNHEX(SHA2(?, 256)) AND a.refresh_token = ?
               AND (a.expires_ts IS NULL OR a.expires_ts > ?) AND a.puppets_user_id IS NULL
               AND a.user_pk = r.user_pk AND a.device_id = r.device_id
               AND CAST(a.oauth_client_id AS BINARY) <=> CAST(r.oauth_client_id AS BINARY)
               AND CAST(a.oauth_scope AS BINARY) <=> CAST(r.oauth_scope AS BINARY) AND a.legacy_oauth = r.legacy_oauth
             ORDER BY a.created_ts DESC, a.token LIMIT 1"
        )))
        .bind(refresh.as_bytes())
        .bind(refresh.as_bytes())
        .bind(now_ts())
        .fetch_optional(&self.pool)
        .await?
            .map(AccessToken::try_from)
        .transpose()
    }

    pub async fn delete_access_token(&self, token: &str) -> Result<()> {
        sqlx::query(
            "DELETE FROM access_tokens WHERE token_hash = UNHEX(SHA2(?, 256)) AND token = ?",
        )
        .bind(token.as_bytes())
        .bind(token.as_bytes())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_device_tokens(&self, user: &UserId, device: &DeviceId) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if let Some(id) = lock_account_id(&mut tx, user).await? {
            revoke_device_tokens(&mut tx, id, device).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_devices(
        &self,
        user: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let mut tx = self.pool.begin().await?;
        let Some(owner) = lock_account_id(&mut tx, user).await? else {
            return Ok(DeletedDevices::default());
        };
        let name = user.as_str().as_bytes();
        let mut found: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(device_id USING utf8mb4) FROM devices WHERE user_pk=?
             UNION SELECT CONVERT(device_id USING utf8mb4) FROM device_keys
              WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        )
        .bind(owner)
        .bind(name)
        .bind(name)
        .fetch_all(&mut *tx)
        .await?;
        let wanted: HashSet<_> = devices.iter().map(|device| device.as_str()).collect();
        found.retain(|device| wanted.contains(device.as_str()));
        for device in devices {
            delete_device_in(&mut tx, owner, user, device).await?;
        }
        let gone = record_news_of_deleted(&mut tx, user, found, servers).await?;
        tx.commit().await?;
        Ok(gone)
    }

    pub async fn sign_out(
        &self,
        user: &UserId,
        how: &SignOut,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let keep = how.keep_device.as_deref().map(|d| d.as_str().as_bytes());
        let mut tx = self.pool.begin().await?;
        let Some(owner) = lock_account_id(&mut tx, user).await? else {
            return Ok(DeletedDevices::default());
        };
        let devices: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(device_id USING utf8mb4) FROM devices
             WHERE user_pk=? AND NOT (device_id <=> ?) FOR UPDATE",
        )
        .bind(owner)
        .bind(keep)
        .fetch_all(&mut *tx)
        .await?;
        for device in &devices {
            delete_device_in(&mut tx, owner, user, device.as_str().into()).await?;
        }
        // Those without a device as well.
        sqlx::query(
            "DELETE FROM access_tokens WHERE user_pk=? AND (? IS NULL OR NOT (device_id <=> ?))",
        )
        .bind(owner)
        .bind(keep)
        .bind(keep)
        .execute(&mut *tx)
        .await?;
        if let Some(password) = &how.new_password {
            set_password_hash(&mut *tx, user, Some(&password.hash)).await?;
            let name = user.as_str().as_bytes();
            sqlx::query(
                "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND NOT COALESCE(
                     IF(pusher_device_id IS NULL, access_token=?, CAST(pusher_device_id AS BINARY)=?),
                     FALSE)",
            )
            .bind(name)
            .bind(name)
            .bind(password.keep_token.as_deref().map(str::as_bytes))
            .bind(keep)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query("UPDATE users SET credential_version=credential_version+1 WHERE id=?")
                .bind(owner)
                .execute(&mut *tx)
                .await?;
        }
        let gone = record_news_of_deleted(&mut tx, user, devices, servers).await?;
        tx.commit().await?;
        Ok(gone)
    }
}

/// To be the last of a transaction: whoever writes to the stream waits for it from here on.
pub(super) async fn record_news_of_deleted(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    devices: Vec<String>,
    servers: &[OwnedServerName],
) -> Result<DeletedDevices> {
    let devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
    let news = KeyNews::of_deleted(user, &devices, servers);
    let at = device_lists::record_news(tx, user, &news).await?;
    Ok(DeletedDevices { devices, at })
}

/// The caller holds the account lock. The inbox and dehydrated data
/// reference this device incarnation and are deleted by the foreign keys.
pub(super) async fn delete_device_in(
    tx: &mut Transaction<'_, MySql>,
    owner: i64,
    user: &UserId,
    device: &DeviceId,
) -> Result<()> {
    revoke_device_tokens(tx, owner, device).await?;
    let key = device.as_str().as_bytes();
    sqlx::query(
        "DELETE FROM devices
         WHERE user_pk = ? AND device_hash = UNHEX(SHA2(?, 256)) AND device_id = ?",
    )
    .bind(owner)
    .bind(key)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "DELETE p FROM pushers p JOIN users u ON u.user_hash=p.user_hash AND u.user_id=p.user_id
         WHERE u.id=? AND CAST(p.pusher_device_id AS BINARY)=? AND p.kind=_binary'http'",
    )
    .bind(owner)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    MySqlStore::delete_device_keys_in(tx, user, device).await
}

async fn revoke_device_tokens(
    tx: &mut Transaction<'_, MySql>,
    user: i64,
    device: &DeviceId,
) -> Result<()> {
    let key = device.as_str().as_bytes();
    sqlx::query(
        "DELETE FROM access_tokens
             WHERE user_pk = ? AND device_hash = UNHEX(SHA2(?, 256)) AND device_id = ?",
    )
    .bind(user)
    .bind(key)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "DELETE FROM refresh_tokens
             WHERE user_pk = ? AND device_hash = UNHEX(SHA2(?, 256)) AND device_id = ?",
    )
    .bind(user)
    .bind(key)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn refresh_token(r: &sqlx::mysql::MySqlRow) -> Result<RefreshToken> {
    Ok(RefreshToken {
        token: r.try_get("token")?,
        user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?)
            .map_err(|e| Error::Corrupt(e.to_string()))?,
        device_id: OwnedDeviceId::from(r.try_get::<String, _>("device_id")?),
        created_ts: r.try_get("created_ts")?,
        expires_ts: r.try_get("expires_ts")?,
        next_token: r.try_get("next_token")?,
        grant: TokenGrant::from_columns(
            r.try_get("oauth_client_id")?,
            r.try_get("oauth_scope")?,
            r.try_get("legacy_oauth")?,
        )?,
    })
}

#[cfg(test)]
mod tests;
