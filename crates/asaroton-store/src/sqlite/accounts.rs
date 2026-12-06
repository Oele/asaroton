//! Classic registration and device sessions. The service verifies the password outside the
//! database and passes its credential version back when issuing the session.

use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use sqlx::Row;

use super::SqliteStore;
use crate::account_rows::{
    DEVICE_COLUMNS, DeviceRow, TOKEN_COLUMNS, TokenRow, USER_COLUMNS, UserRow,
};
use crate::{
    AccessToken, Device, Error, NewDeviceSession, NewUser, RefreshToken, Result, TokenGrant, User,
    now_ts,
};

impl SqliteStore {
    pub async fn create_user(&self, user: NewUser) -> Result<User> {
        let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "INSERT INTO users (user_id, password_hash, display_name, is_admin, is_guest, appservice_id, created_ts)
             VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (user_id) DO NOTHING RETURNING {USER_COLUMNS}"
        )))
        .bind(user.user_id.as_str())
        .bind(user.password_hash)
        .bind(user.display_name)
        .bind(user.is_admin)
        .bind(user.is_guest)
        .bind(user.appservice_id)
        .bind(now_ts())
        .fetch_optional(&self.pool)
        .await?;
        row.ok_or(Error::AlreadyExists("user"))?.try_into()
    }

    pub async fn get_user(&self, user: &UserId) -> Result<Option<User>> {
        let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} FROM users WHERE user_id = ?"
        )))
        .bind(user.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(User::try_from).transpose()
    }

    pub async fn user_exists(&self, user_id: &UserId) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE user_id = ?)")
                .bind(user_id.as_str())
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn count_users(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM users WHERE NOT is_guest AND appservice_id IS NULL",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn get_password_credential(&self, user_id: &UserId) -> Result<Option<(String, i64)>> {
        Ok(sqlx::query_as(
            "SELECT password_hash, credential_version FROM users
             WHERE user_id = ? AND password_hash IS NOT NULL",
        )
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?)
    }

    pub async fn set_password_hash(&self, user_id: &UserId, hash: Option<&str>) -> Result<()> {
        sqlx::query("UPDATE users SET password_hash = ?, credential_version = credential_version + 1 WHERE user_id = ?")
            .bind(hash)
            .bind(user_id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn upgrade_password_hash(
        &self,
        user_id: &UserId,
        old: &str,
        new: &str,
        version: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE users SET password_hash = ? WHERE user_id = ? AND password_hash = ?
                     AND credential_version = ? AND NOT is_deactivated",
        )
        .bind(new)
        .bind(user_id.as_str())
        .bind(old)
        .bind(version)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn create_device_session(&self, session: NewDeviceSession<'_>) -> Result<()> {
        self.issue_session(session, None).await
    }

    pub async fn create_device_session_for_password(
        &self,
        session: NewDeviceSession<'_>,
        credential_version: i64,
    ) -> Result<()> {
        self.issue_session(session, Some(credential_version)).await
    }

    async fn issue_session(
        &self,
        session: NewDeviceSession<'_>,
        checked: Option<i64>,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // A password reset / account lock may have committed since password verification.
        // A writer cannot interleave between this check and the device and token inserts.
        let account: Option<(bool, bool, i64, bool)> = sqlx::query_as(
            "SELECT is_deactivated, is_locked, credential_version, password_hash IS NOT NULL
             FROM users WHERE user_id = ?",
        )
        .bind(session.user_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        match account {
            None if checked.is_some() => return Err(Error::StalePasswordCredential),
            None | Some((true, _, _, _)) => return Err(Error::AccountDeactivated),
            Some((_, _, current, has_password))
                if checked.is_some_and(|version| !has_password || current != version) =>
            {
                return Err(Error::StalePasswordCredential);
            }
            Some((_, true, _, _)) if checked.is_some() => return Err(Error::AccountLocked),
            _ => {}
        }
        let created_ts = now_ts();
        sqlx::query(
            "INSERT INTO devices (user_id, device_id, display_name, created_ts)
             VALUES (?, ?, ?, ?) ON CONFLICT (user_id, device_id) DO UPDATE
             SET display_name = COALESCE(excluded.display_name, devices.display_name)",
        )
        .bind(session.user_id.as_str())
        .bind(session.device_id.as_str())
        .bind(session.display_name)
        .bind(created_ts)
        .execute(&mut *tx)
        .await?;
        if let Some(refresh) = session.refresh_token {
            sqlx::query("INSERT INTO refresh_tokens (token, user_id, device_id, created_ts) VALUES (?, ?, ?, ?)")
                .bind(refresh)
            .bind(session.user_id.as_str())
            .bind(session.device_id.as_str())
                .bind(created_ts)
            .execute(&mut *tx).await?;
        }
        sqlx::query("INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, refresh_token)
                     VALUES (?, ?, ?, ?, ?, ?)")
            .bind(session.access_token)
            .bind(session.user_id.as_str())
            .bind(session.device_id.as_str())
            .bind(created_ts)
            .bind(session.access_expires_ts)
            .bind(session.refresh_token)
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_device(&self, user: &UserId, device: &DeviceId) -> Result<Option<Device>> {
        let row: Option<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = ? AND device_id = ?"
        )))
        .bind(user.as_str())
        .bind(device.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Device::try_from).transpose()
    }

    pub async fn list_devices(&self, user: &UserId) -> Result<Vec<Device>> {
        let rows: Vec<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = ? AND NOT hidden ORDER BY created_ts, device_id"
        )))
        .bind(user.as_str())
            .fetch_all(&self.pool).await?;
        rows.into_iter().map(Device::try_from).collect()
    }

    pub async fn touch_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        ip: Option<&str>,
        agent: Option<&str>,
    ) -> Result<()> {
        sqlx::query("UPDATE devices SET last_seen_ts = ?, last_seen_ip = COALESCE(?, last_seen_ip),
                     last_seen_user_agent = COALESCE(?, last_seen_user_agent) WHERE user_id = ? AND device_id = ?")
            .bind(now_ts())
            .bind(ip)
            .bind(agent)
            .bind(user_id.as_str())
            .bind(device_id.as_str())
            .execute(&self.pool).await?;
        Ok(())
    }

    pub async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>> {
        let row: Option<TokenRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TOKEN_COLUMNS} FROM access_tokens WHERE token = ?"
        )))
        .bind(token)
        .fetch_optional(&self.pool)
        .await?;
        row.map(AccessToken::try_from).transpose()
    }

    pub async fn get_refresh_token(&self, token: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT token, user_id, device_id, created_ts, expires_ts, next_token,
                                      oauth_client_id, oauth_scope, legacy_oauth
                               FROM refresh_tokens WHERE token = ?",
        )
        .bind(token)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| {
            Ok(RefreshToken {
                grant: TokenGrant::from_columns(
                    r.try_get("oauth_client_id")?,
                    r.try_get("oauth_scope")?,
                    r.try_get("legacy_oauth")?,
                )?,
                token: r.try_get("token")?,
                user_id: OwnedUserId::try_from(r.try_get::<String, _>("user_id")?)
                    .map_err(|e| Error::Corrupt(e.to_string()))?,
                device_id: OwnedDeviceId::from(r.try_get::<String, _>("device_id")?),
                created_ts: r.try_get("created_ts")?,
                expires_ts: r.try_get("expires_ts")?,
                next_token: r.try_get("next_token")?,
            })
        })
        .transpose()
    }

    pub async fn revoke_refresh_token_predecessor(
        &self,
        refresh_token: &str,
    ) -> Result<Vec<String>> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // Removing the predecessors and their access tokens acknowledges receipt of the
        // successor. Match the authority as well as both principals on every credential.
        let replaced = sqlx::query("DELETE FROM refresh_tokens
            WHERE next_token = ?1 AND token <> ?1 AND EXISTS (
                SELECT 1 FROM refresh_tokens AS current WHERE current.token = ?1
                AND current.user_id = refresh_tokens.user_id AND current.device_id = refresh_tokens.device_id
                AND current.oauth_client_id IS refresh_tokens.oauth_client_id
                AND current.oauth_scope IS refresh_tokens.oauth_scope
                AND current.legacy_oauth = refresh_tokens.legacy_oauth)
            RETURNING token, user_id, device_id, oauth_client_id, oauth_scope, legacy_oauth")
            .bind(refresh_token)
            .fetch_all(&mut *tx).await?;
        let mut revoked = Vec::new();
        for row in replaced {
            let tokens: Vec<String> = sqlx::query_scalar(
                "DELETE FROM access_tokens WHERE refresh_token = ?
                AND user_id = ? AND device_id = ? AND oauth_client_id IS ? AND oauth_scope IS ?
                AND legacy_oauth = ? RETURNING token",
            )
            .bind(row.try_get::<String, _>("token")?)
            .bind(row.try_get::<String, _>("user_id")?)
            .bind(row.try_get::<String, _>("device_id")?)
            .bind(row.try_get::<Option<String>, _>("oauth_client_id")?)
            .bind(row.try_get::<Option<String>, _>("oauth_scope")?)
            .bind(row.try_get::<bool, _>("legacy_oauth")?)
            .fetch_all(&mut *tx)
            .await?;
            revoked.extend(tokens);
        }
        tx.commit().await?;
        Ok(revoked)
    }

    pub async fn delete_access_tokens_for_user(
        &self,
        user: &UserId,
        except_device: Option<&DeviceId>,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM access_tokens WHERE user_id = ?1 AND (?2 IS NULL OR device_id IS NOT ?2)",
        )
        .bind(user.as_str())
        .bind(except_device.map(DeviceId::as_str))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_access_token(&self, token: &str) -> Result<()> {
        sqlx::query("DELETE FROM access_tokens WHERE token = ?")
            .bind(token)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn delete_device_tokens(&self, user: &UserId, device: &DeviceId) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        revoke_device_tokens(&mut tx, user, device).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_device(&self, user: &UserId, device: &DeviceId) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        revoke_device_tokens(&mut tx, user, device).await?;
        sqlx::query("DELETE FROM devices WHERE user_id = ? AND device_id = ?")
            .bind(user.as_str())
            .bind(device.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn revoke_device_tokens(
    conn: &mut sqlx::SqliteConnection,
    user: &UserId,
    device: &DeviceId,
) -> Result<()> {
    sqlx::query("DELETE FROM access_tokens WHERE user_id = ? AND device_id = ?")
        .bind(user.as_str())
        .bind(device.as_str())
        .execute(&mut *conn)
        .await?;
    sqlx::query("DELETE FROM refresh_tokens WHERE user_id = ? AND device_id = ?")
        .bind(user.as_str())
        .bind(device.as_str())
        .execute(conn)
        .await?;
    Ok(())
}
