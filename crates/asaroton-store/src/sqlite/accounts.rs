//! Classic registration and device sessions. The service verifies the password outside the
//! database and passes its credential version back when issuing the session.

use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use sqlx::{Row, Sqlite, Transaction, types::Json};

use super::{SqliteStore, device_streams, e2ee::delete_device_keys};
use crate::account_rows::{
    DEVICE_COLUMNS, DeviceRow, TOKEN_COLUMNS, TokenRow, USER_COLUMNS, UserRow, same_but_for_case,
};
use crate::{
    AccessToken, DeletedDevices, Device, Error, KeyNews, NewDeviceSession, RefreshToken, Result,
    SignOut, TokenGrant, User, now_ts,
};

#[derive(sqlx::FromRow)]
struct SessionAccount {
    is_deactivated: bool,
    is_locked: bool,
    credential_version: i64,
    password_available: bool,
    admin_eligible: bool,
}

impl SqliteStore {
    pub async fn get_user(&self, user: &UserId) -> Result<Option<User>> {
        let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} FROM users WHERE user_id = ?"
        )))
        .bind(user.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(User::try_from).transpose()
    }

    pub async fn user_exists(&self, user_id: &UserId) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE user_id = ?)")
                .bind(user_id.as_str())
                .fetch_one(&self.readers)
                .await?,
        )
    }

    pub async fn users_in_any_case(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM users WHERE lower(user_id) = lower(?) ORDER BY user_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        same_but_for_case(found, user_id)
    }

    pub async fn count_users(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM users WHERE NOT is_guest AND appservice_id IS NULL",
        )
        .fetch_one(&self.readers)
        .await?)
    }

    pub async fn get_password_credential(&self, user_id: &UserId) -> Result<Option<(String, i64)>> {
        Ok(sqlx::query_as(
            "SELECT password_hash, credential_version FROM users
             WHERE user_id = ? AND password_hash IS NOT NULL",
        )
        .bind(user_id.as_str())
        .fetch_optional(&self.readers)
        .await?)
    }

    pub async fn set_password_hash(&self, user_id: &UserId, hash: Option<&str>) -> Result<()> {
        set_password_hash(&self.writer, user_id, hash).await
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
        .execute(&self.writer)
        .await?;
        Ok(())
    }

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

    pub(super) async fn issue_session(
        &self,
        session: NewDeviceSession<'_>,
        checked: Option<i64>,
        address: Option<&str>,
        oauth: Option<(&str, &str)>,
    ) -> Result<Vec<String>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        // Acquiring the writer before this read orders account changes, device reuse and issuance.
        let account: Option<SessionAccount> = sqlx::query_as(
            "SELECT is_deactivated, is_locked, credential_version,
                    password_hash IS NOT NULL AND (?2 IS NULL OR EXISTS (
                        SELECT 1 FROM user_threepids
                        WHERE user_id = ?1 AND medium = 'email' AND address = ?2
                    )) AS password_available,
                    is_admin AND NOT is_deactivated AND NOT is_locked AND NOT is_suspended AS admin_eligible
             FROM users WHERE user_id = ?1",
        )
        .bind(session.user_id.as_str())
        .bind(address)
        .fetch_optional(&mut *tx)
        .await?;
        let (client, scope) = oauth.unzip();
        let account = account.ok_or(if checked.is_some() {
            Error::StalePasswordCredential
        } else {
            Error::AccountDeactivated
        })?;
        if scope.is_some_and(crate::has_oauth_admin_scope) && !account.admin_eligible {
            return Err(Error::AdminGrantDenied);
        }
        if account.is_deactivated {
            return Err(Error::AccountDeactivated);
        }
        if checked.is_some_and(|version| {
            account.credential_version != version
                || (oauth.is_none() && !account.password_available)
        }) {
            return Err(Error::StalePasswordCredential);
        }
        if account.is_locked && (checked.is_some() || oauth.is_some()) {
            return Err(Error::AccountLocked);
        }
        let revoked = revoke_device_tokens(&mut tx, session.user_id, session.device_id).await?;

        let created_ts = now_ts();
        sqlx::query(
            "INSERT INTO devices (user_id, device_id, display_name, created_ts, oauth_client_id, oauth_scope)
             VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (user_id, device_id) DO UPDATE
             SET display_name = COALESCE(excluded.display_name, devices.display_name),
                 oauth_client_id = COALESCE(excluded.oauth_client_id, devices.oauth_client_id),
                 oauth_scope = COALESCE(excluded.oauth_scope, devices.oauth_scope)",
        )
        .bind(session.user_id.as_str())
        .bind(session.device_id.as_str())
        .bind(session.display_name)
        .bind(created_ts)
        .bind(client)
        .bind(scope)
        .execute(&mut *tx)
        .await?;
        if let Some(refresh) = session.refresh_token {
            sqlx::query(
                "INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, oauth_client_id, oauth_scope)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(refresh)
            .bind(session.user_id.as_str())
            .bind(session.device_id.as_str())
            .bind(created_ts)
            .bind(client)
            .bind(scope)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts,
                 refresh_token, oauth_client_id, oauth_scope) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(session.access_token)
        .bind(session.user_id.as_str())
        .bind(session.device_id.as_str())
        .bind(created_ts)
        .bind(session.access_expires_ts)
        .bind(session.refresh_token)
        .bind(client)
        .bind(scope)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(revoked)
    }

    pub async fn create_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<Device> {
        let mut conn = self.writer.acquire().await?;
        create_device(&mut conn, user, device, display_name).await
    }

    pub async fn update_device(
        &self,
        user: &UserId,
        device: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<()> {
        let updated =
            sqlx::query("UPDATE devices SET display_name = ? WHERE user_id = ? AND device_id = ?")
                .bind(display_name)
                .bind(user.as_str())
                .bind(device.as_str())
                .execute(&self.writer)
                .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::NotFound("device"));
        }
        Ok(())
    }

    pub async fn get_device(&self, user: &UserId, device: &DeviceId) -> Result<Option<Device>> {
        let row: Option<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = ? AND device_id = ?"
        )))
        .bind(user.as_str())
        .bind(device.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.map(Device::try_from).transpose()
    }

    pub async fn list_devices(&self, user: &UserId) -> Result<Vec<Device>> {
        let rows: Vec<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = ? AND NOT hidden ORDER BY created_ts, device_id"
        )))
        .bind(user.as_str())
            .fetch_all(&self.readers).await?;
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
            .execute(&self.writer).await?;
        Ok(())
    }

    pub async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>> {
        let row: Option<TokenRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TOKEN_COLUMNS} FROM access_tokens WHERE token = ?"
        )))
        .bind(token)
        .fetch_optional(&self.readers)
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
        .fetch_optional(&self.readers)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    pub async fn newest_of_refresh_line(&self, line: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT token, user_id, device_id, created_ts, expires_ts, next_token,
                                      oauth_client_id, oauth_scope, legacy_oauth
                               FROM refresh_tokens WHERE token > ? AND token < ?
                               ORDER BY created_ts DESC LIMIT 1",
        )
        .bind(line)
        .bind(crate::end_of_refresh_line(line))
        .fetch_optional(&self.readers)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    pub async fn revoke_refresh_token_predecessor(
        &self,
        refresh_token: &str,
    ) -> Result<Vec<String>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let revoked = revoke_predecessor(&mut tx, refresh_token).await?;
        tx.commit().await?;
        Ok(revoked)
    }

    pub async fn delete_access_token(&self, token: &str) -> Result<()> {
        sqlx::query("DELETE FROM access_tokens WHERE token = ?")
            .bind(token)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn delete_device_tokens(&self, user: &UserId, device: &DeviceId) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        revoke_device_tokens(&mut tx, user, device).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_devices(
        &self,
        user: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let found = sqlx::query_scalar(
            "SELECT device_id FROM devices
              WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))
             UNION SELECT device_id FROM device_keys
              WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        )
        .bind(user.as_str())
        .bind(Json(devices))
        .fetch_all(&mut *tx)
        .await?;
        delete_devices(&mut tx, user, devices).await?;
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
        let keep = how.keep_device.as_deref().map(DeviceId::as_str);
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT device_id FROM devices WHERE user_id = ? AND device_id IS NOT ?",
        )
        .bind(user.as_str())
        .bind(keep)
        .fetch_all(&mut *tx)
        .await?;
        let devices: Vec<OwnedDeviceId> = found.iter().map(|id| id.as_str().into()).collect();
        delete_devices(&mut tx, user, &devices).await?;
        // Those without a device as well.
        sqlx::query(
            "DELETE FROM access_tokens WHERE user_id = ?1 AND (?2 IS NULL OR device_id IS NOT ?2)",
        )
        .bind(user.as_str())
        .bind(keep)
        .execute(&mut *tx)
        .await?;
        if let Some(password) = &how.new_password {
            set_password_hash(&mut *tx, user, Some(&password.hash)).await?;
            sqlx::query(
                "DELETE FROM pushers WHERE user_id = ?1 AND NOT COALESCE(
                     CASE WHEN pusher_device_id IS NULL THEN access_token = ?3
                          ELSE pusher_device_id = ?2 END, 0)",
            )
            .bind(user.as_str())
            .bind(keep)
            .bind(&password.keep_token)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query(
                "UPDATE users SET credential_version = credential_version + 1 WHERE user_id = ?",
            )
            .bind(user.as_str())
            .execute(&mut *tx)
            .await?;
        }
        let gone = record_news_of_deleted(&mut tx, user, found, servers).await?;
        tx.commit().await?;
        Ok(gone)
    }
}

async fn set_password_hash(
    db: impl sqlx::SqliteExecutor<'_>,
    user: &UserId,
    hash: Option<&str>,
) -> Result<()> {
    sqlx::query("UPDATE users SET password_hash = ?, credential_version = credential_version + 1 WHERE user_id = ?")
        .bind(hash)
        .bind(user.as_str())
        .execute(db)
        .await?;
    Ok(())
}

pub(super) async fn record_news_of_deleted(
    tx: &mut Transaction<'_, Sqlite>,
    user: &UserId,
    devices: Vec<String>,
    servers: &[OwnedServerName],
) -> Result<DeletedDevices> {
    let devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
    let news = KeyNews::of_deleted(user, &devices, servers);
    let at = device_streams::record_news(tx, user, &news).await?;
    Ok(DeletedDevices { devices, at })
}

async fn revoke_device_tokens(
    conn: &mut sqlx::SqliteConnection,
    user: &UserId,
    device: &DeviceId,
) -> Result<Vec<String>> {
    let revoked = sqlx::query_scalar(
        "DELETE FROM access_tokens WHERE user_id = ? AND device_id = ? RETURNING token",
    )
    .bind(user.as_str())
    .bind(device.as_str())
    .fetch_all(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM refresh_tokens WHERE user_id = ? AND device_id = ?")
        .bind(user.as_str())
        .bind(device.as_str())
        .execute(conn)
        .await?;
    Ok(revoked)
}

pub(super) async fn revoke_predecessor(
    conn: &mut sqlx::SqliteConnection,
    refresh_token: &str,
) -> Result<Vec<String>> {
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
            .fetch_all(&mut *conn).await?;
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
        .fetch_all(&mut *conn)
        .await?;
        revoked.extend(tokens);
    }
    Ok(revoked)
}

pub(super) async fn create_device(
    conn: &mut sqlx::SqliteConnection,
    user: &UserId,
    device: &DeviceId,
    display_name: Option<&str>,
) -> Result<Device> {
    let row: DeviceRow = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "INSERT INTO devices (user_id, device_id, display_name, created_ts)
         VALUES (?, ?, ?, ?) ON CONFLICT (user_id, device_id) DO UPDATE
         SET display_name = COALESCE(excluded.display_name, devices.display_name)
         RETURNING {DEVICE_COLUMNS}"
    )))
    .bind(user.as_str())
    .bind(device.as_str())
    .bind(display_name)
    .bind(now_ts())
    .fetch_one(conn)
    .await?;
    row.try_into()
}

pub(super) async fn delete_devices(
    conn: &mut sqlx::SqliteConnection,
    user: &UserId,
    devices: &[OwnedDeviceId],
) -> Result<()> {
    if devices.is_empty() {
        return Ok(());
    }
    for statement in [
        "DELETE FROM access_tokens
          WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        "DELETE FROM refresh_tokens
          WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        // The device deletion trigger clears the inboxes in this transaction.
        "DELETE FROM devices WHERE user_id = ?1 AND device_id IN (SELECT value FROM json_each(?2))",
        "DELETE FROM pushers WHERE user_id = ?1 AND kind = 'http'
            AND pusher_device_id IN (SELECT value FROM json_each(?2))",
    ] {
        sqlx::query(statement)
            .bind(user.as_str())
            .bind(Json(devices))
            .execute(&mut *conn)
            .await?;
    }
    delete_device_keys(conn, user, devices).await
}

fn refresh_token(r: &sqlx::sqlite::SqliteRow) -> Result<RefreshToken> {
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
}
