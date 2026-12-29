//! Durable session grants and refresh-token rotation.

use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use sqlx::SqliteConnection;

use super::{SqliteStore, accounts::revoke_predecessor};
use crate::account_rows::{TOKEN_COLUMNS, TokenRow};
use crate::{
    AccessToken, Error, NewDeviceSession, OAUTH_ADMIN_SCOPE, OauthAdminAccessState,
    RefreshRotation, RefreshToken, Result, RotatedTokens, Ts, has_oauth_admin_scope, now_ts,
};

fn trusted_oauth_client(client_id: &str, trusted_clients: &[String]) -> bool {
    !client_id.is_empty() && trusted_clients.iter().any(|trusted| trusted == client_id)
}

impl SqliteStore {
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
        if !trusted_oauth_client(client_id, trusted_clients) {
            return Ok(false);
        }
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE user_id = ?1 AND is_admin
             AND NOT is_deactivated AND NOT is_locked AND NOT is_suspended)",
        )
        .bind(user.as_str())
        .fetch_one(&self.readers)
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
        if !trusted_oauth_client(client_id, trusted_clients)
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
        Ok(sqlx::query_as(
            "WITH session AS (
                SELECT u.is_guest, u.is_deactivated, u.is_locked, u.is_suspended, u.is_admin,
                    COALESCE(a.expires_ts <= CAST(unixepoch('subsec') * 1000 AS INTEGER), FALSE) AS expired,
                    a.refresh_token IS NOT NULL AS refreshable,
                    instr(' ' || a.oauth_scope || ' ', ' ' || ?5 || ' ') > 0 AS admin_scoped
                FROM access_tokens a
                JOIN devices d ON (d.user_id, d.device_id) = (a.user_id, a.device_id)
                JOIN users u ON u.user_id = a.user_id
                WHERE a.token = ?1 AND a.user_id = ?2 AND a.device_id = ?3 AND a.oauth_client_id = ?4
                    AND NOT a.legacy_oauth AND a.puppets_user_id IS NULL
             )
             SELECT is_guest, is_deactivated, is_locked, is_suspended, expired, refreshable,
                 ?6 AND admin_scoped AND is_admin AND NOT expired AND NOT is_deactivated
                     AND NOT is_locked AND NOT is_suspended AS admin_eligible FROM session",
        )
        .bind(token)
        .bind(user.as_str())
        .bind(device.as_str())
        .bind(client_id)
        .bind(OAUTH_ADMIN_SCOPE)
        .bind(trusted_oauth_client(client_id, trusted_clients))
        .fetch_optional(&self.readers)
        .await?)
    }

    pub async fn create_access_token(&self, token: AccessToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let inserted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO access_tokens ({TOKEN_COLUMNS}) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10 FROM users WHERE user_id = ?2 AND NOT is_deactivated"
        )))
        .bind(&token.token)
        .bind(token.user_id.as_str())
        .bind(token.device_id.as_ref().map(|d| d.as_str()))
        .bind(token.created_ts)
        .bind(token.expires_ts)
        .bind(&token.refresh_token)
        .bind(token.puppets_user_id.as_ref().map(|u| u.as_str()))
        .bind(client)
        .bind(scope)
        .bind(legacy)
        .execute(&self.writer)
        .await?;
        if inserted.rows_affected() == 0 {
            return Err(Error::AccountDeactivated);
        }
        Ok(())
    }

    pub async fn create_refresh_token(&self, token: RefreshToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let inserted = sqlx::query(
            "INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, expires_ts, next_token, oauth_client_id, oauth_scope, legacy_oauth)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9 FROM users WHERE user_id = ?2 AND NOT is_deactivated",
        )
        .bind(&token.token)
        .bind(token.user_id.as_str())
        .bind(token.device_id.as_str())
        .bind(token.created_ts)
        .bind(token.expires_ts)
        .bind(&token.next_token)
        .bind(client)
        .bind(scope)
        .bind(legacy)
        .execute(&self.writer)
        .await?;
        if inserted.rows_affected() == 0 {
            return Err(Error::AccountDeactivated);
        }
        Ok(())
    }

    pub async fn rotate_refresh_token(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
    ) -> Result<RefreshRotation> {
        self.rotate_device_tokens(source, new_access, new_refresh, access_lifetime_ms, None)
            .await
    }

    pub async fn rotate_admin_refresh_token(
        &self,
        source: &str,
        client_id: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        trusted_clients: &[String],
    ) -> Result<RefreshRotation> {
        if !trusted_oauth_client(client_id, trusted_clients) {
            return Ok(RefreshRotation::Unknown);
        }
        self.rotate_device_tokens(
            source,
            new_access,
            new_refresh,
            access_lifetime_ms,
            Some(client_id),
        )
        .await
    }

    pub async fn access_token_for_refresh_token(
        &self,
        refresh_token: &str,
    ) -> Result<Option<AccessToken>> {
        let mut conn = self.readers.acquire().await?;
        current_access(&mut conn, refresh_token, now_ts()).await
    }

    async fn rotate_device_tokens(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        admin_client: Option<&str>,
    ) -> Result<RefreshRotation> {
        // Reserve the writer before checking account eligibility or the existing pair.
        // Concurrent retries either reuse the committed pair or observe its revocation.
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_ts();
        let credential: Option<RotationSource> = sqlx::query_as(
            "SELECT r.user_id, u.is_deactivated, r.device_id, r.expires_ts, successor.token AS successor,
                    r.oauth_client_id, r.oauth_scope, r.legacy_oauth
             FROM refresh_tokens r JOIN users u ON u.user_id = r.user_id
             LEFT JOIN refresh_tokens successor ON successor.token = r.next_token AND successor.token <> r.token
                AND successor.user_id = r.user_id AND successor.device_id = r.device_id
                AND successor.oauth_client_id IS r.oauth_client_id AND successor.oauth_scope IS r.oauth_scope
                AND successor.legacy_oauth = r.legacy_oauth
             WHERE r.token = ?1
               AND (instr(' ' || COALESCE(r.oauth_scope, '') || ' ', ' ' || ?2 || ' ') > 0) = (?3 IS NOT NULL)
               AND (?3 IS NULL OR (r.oauth_client_id = ?3 AND NOT r.legacy_oauth
                   AND u.is_admin AND NOT u.is_deactivated AND NOT u.is_locked AND NOT u.is_suspended
                   AND (r.next_token IS NULL OR successor.token IS NOT NULL)
                   AND (successor.expires_ts IS NULL OR successor.expires_ts > ?4)
                   AND EXISTS (SELECT 1 FROM devices d WHERE d.user_id = r.user_id AND d.device_id = r.device_id)))",
        )
        .bind(source)
        .bind(OAUTH_ADMIN_SCOPE)
        .bind(admin_client)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = credential else {
            return Ok(RefreshRotation::Unknown);
        };
        if row.is_deactivated {
            return Err(Error::AccountDeactivated);
        }
        if row.expires_ts.is_some_and(|expires| expires <= now) {
            return Ok(RefreshRotation::Expired);
        }

        let revoked_access_tokens = revoke_predecessor(&mut tx, source).await?;
        let (refresh, access) = if let Some(successor) = row.successor {
            let access = current_access(&mut tx, &successor, now).await?;
            (successor, access)
        } else {
            sqlx::query(
                "INSERT INTO refresh_tokens
                 (token, user_id, device_id, created_ts, oauth_client_id, oauth_scope, legacy_oauth)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(new_refresh)
            .bind(&row.user_id)
            .bind(&row.device_id)
            .bind(now)
            .bind(&row.oauth_client_id)
            .bind(&row.oauth_scope)
            .bind(row.legacy_oauth)
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE refresh_tokens SET next_token = ? WHERE token = ?")
                .bind(new_refresh)
                .bind(source)
                .execute(&mut *tx)
                .await?;
            (new_refresh.to_owned(), None)
        };
        let (access_token, access_expires_ts) = if let Some(access) = access {
            (access.token, access.expires_ts)
        } else {
            let expires = now.saturating_add(access_lifetime_ms);
            sqlx::query(
                "INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts,
                     refresh_token, oauth_client_id, oauth_scope, legacy_oauth)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(new_access)
            .bind(&row.user_id)
            .bind(&row.device_id)
            .bind(now)
            .bind(expires)
            .bind(&refresh)
            .bind(&row.oauth_client_id)
            .bind(&row.oauth_scope)
            .bind(row.legacy_oauth)
            .execute(&mut *tx)
            .await?;
            (new_access.to_owned(), Some(expires))
        };
        let user_id =
            OwnedUserId::try_from(row.user_id).map_err(|e| Error::Corrupt(e.to_string()))?;
        tx.commit().await?;
        Ok(RefreshRotation::Rotated(RotatedTokens {
            user_id,
            device_id: OwnedDeviceId::from(row.device_id),
            access_token,
            refresh_token: refresh,
            access_expires_ts,
            revoked_access_tokens,
        }))
    }
}

#[derive(sqlx::FromRow)]
struct RotationSource {
    user_id: String,
    is_deactivated: bool,
    device_id: String,
    expires_ts: Option<Ts>,
    successor: Option<String>,
    oauth_client_id: Option<String>,
    oauth_scope: Option<String>,
    legacy_oauth: bool,
}

async fn current_access(
    conn: &mut SqliteConnection,
    refresh_token: &str,
    now: Ts,
) -> Result<Option<AccessToken>> {
    let row: Option<TokenRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {TOKEN_COLUMNS} FROM access_tokens a
         WHERE refresh_token = ? AND (expires_ts IS NULL OR expires_ts > ?) AND puppets_user_id IS NULL
           AND EXISTS (SELECT 1 FROM refresh_tokens r WHERE r.token = a.refresh_token
               AND r.user_id = a.user_id AND r.device_id = a.device_id
               AND r.oauth_client_id IS a.oauth_client_id AND r.oauth_scope IS a.oauth_scope
               AND r.legacy_oauth = a.legacy_oauth)
         ORDER BY created_ts DESC, token LIMIT 1"
    )))
    .bind(refresh_token)
    .bind(now)
    .fetch_optional(conn)
    .await?;
    row.map(AccessToken::try_from).transpose()
}
