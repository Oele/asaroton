use ruma::{DeviceId, UserId};
use sqlx::{MySql, Transaction};

use super::MySqlStore;
use crate::{
    Error, NewDeviceSession, OAUTH_ADMIN_SCOPE, OauthAdminAccessState, Result,
    has_oauth_admin_scope,
};

pub(in crate::mysql) fn trusted_client(client: &str, trusted: &[String]) -> bool {
    !client.is_empty() && trusted.iter().any(|allowed| allowed == client)
}

#[derive(sqlx::FromRow)]
struct Account {
    id: i64,
    credential_version: i64,
    is_admin: bool,
    is_deactivated: bool,
    is_locked: bool,
    is_suspended: bool,
}

pub(super) async fn lock_account(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    version: Option<i64>,
    scope: &str,
) -> Result<i64> {
    let identity = user.as_str().as_bytes();
    let account: Account = sqlx::query_as(
        "SELECT id,credential_version,is_admin,is_deactivated,is_locked,is_suspended
          FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
    )
    .bind(identity)
    .bind(identity)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(if version.is_some() {
        Error::StalePasswordCredential
    } else {
        Error::AccountDeactivated
    })?;
    if has_oauth_admin_scope(scope)
        && (!account.is_admin
            || account.is_deactivated
            || account.is_locked
            || account.is_suspended)
    {
        return Err(Error::AdminGrantDenied);
    }
    if account.is_deactivated {
        return Err(Error::AccountDeactivated);
    }
    if version.is_some_and(|v| v != account.credential_version) {
        return Err(Error::StalePasswordCredential);
    }
    if account.is_locked {
        return Err(Error::AccountLocked);
    }
    Ok(account.id)
}

impl MySqlStore {
    pub async fn create_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        if has_oauth_admin_scope(scope) {
            return Err(Error::AdminGrantDenied);
        }
        let grant = Some((client_id, scope));
        self.issue_session(session, Some(credential_version), None, grant)
            .await
    }

    pub async fn oauth_admin_client_allowed(
        &self,
        user: &UserId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<bool> {
        if !trusted_client(client_id, trusted_clients) {
            return Ok(false);
        }
        let identity = user.as_str().as_bytes();
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE user_hash=UNHEX(SHA2(?,256))
            AND user_id=? AND is_admin AND NOT is_deactivated AND NOT is_locked AND NOT is_suspended)")
            .bind(identity)
            .bind(identity)
            .fetch_one(&self.pool)
            .await?)
    }

    pub async fn create_admin_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: i64,
        trusted_clients: &[String],
    ) -> Result<Vec<String>> {
        if !trusted_client(client_id, trusted_clients)
            || !has_oauth_admin_scope(scope)
            || session.refresh_token.is_none()
        {
            return Err(Error::AdminGrantDenied);
        }
        let grant = Some((client_id, scope));
        self.issue_session(session, Some(credential_version), None, grant)
            .await
    }

    pub async fn oauth_admin_access_token_state(
        &self,
        token: &str,
        user: &UserId,
        device: &DeviceId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<Option<OauthAdminAccessState>> {
        let user = user.as_str().as_bytes();
        let device = device.as_str().as_bytes();
        Ok(sqlx::query_as(
            "WITH token_state AS (
                SELECT u.is_guest,u.is_deactivated,u.is_locked,u.is_suspended,u.is_admin,
                       COALESCE(a.expires_ts<=UNIX_TIMESTAMP(NOW(3))*1000,FALSE) AS expired,
                       a.refresh_token IS NOT NULL AS refreshable,
                       LOCATE(CAST(CONCAT(' ',?,' ') AS BINARY),CAST(CONCAT(' ',a.oauth_scope,' ') AS BINARY))>0 AS admin_scoped
                  FROM access_tokens a
                  JOIN users u ON u.id=a.user_pk
                  JOIN devices d ON d.user_pk=a.user_pk AND d.device_hash=a.device_hash AND d.device_id=a.device_id
                 WHERE a.token_hash=UNHEX(SHA2(?,256)) AND a.token=? AND u.user_id=? AND a.device_id=?
                       AND CAST(a.oauth_client_id AS BINARY)=? AND NOT a.legacy_oauth AND a.puppets_user_id IS NULL)
             SELECT is_guest,is_deactivated,is_locked,is_suspended,expired,refreshable,
                    ? AND admin_scoped AND is_admin AND NOT expired AND NOT is_deactivated AND NOT is_locked
                      AND NOT is_suspended AS admin_eligible FROM token_state")
            .bind(OAUTH_ADMIN_SCOPE)
            .bind(token.as_bytes())
            .bind(token.as_bytes())
            .bind(user)
            .bind(device)
            .bind(client_id.as_bytes())
            .bind(trusted_client(client_id, trusted_clients))
            .fetch_optional(&self.pool)
            .await?)
    }
}
