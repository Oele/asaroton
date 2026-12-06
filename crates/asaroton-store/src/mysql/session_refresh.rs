//! Rotation and acknowledgement of refreshable device sessions.

use ruma::{OwnedDeviceId, OwnedUserId};
use sqlx::{MySql, MySqlConnection, Transaction};

use super::MySqlStore;
use crate::{Error, RefreshRotation, Result, RotatedTokens, Ts, has_oauth_admin_scope, now_ts};

// c is the known refresh credential, p its candidate successor, predecessor or bearer.
// OAuth text columns use a collation for display; their authority must match byte for byte.
const SAME_SESSION: &str = "p.user_pk = c.user_pk AND p.device_hash = c.device_hash
    AND p.device_id = c.device_id AND p.legacy_oauth = c.legacy_oauth
    AND CAST(p.oauth_client_id AS BINARY) <=> CAST(c.oauth_client_id AS BINARY)
    AND CAST(p.oauth_scope AS BINARY) <=> CAST(c.oauth_scope AS BINARY)";

#[derive(sqlx::FromRow)]
struct Credential {
    user_pk: i64,
    device_id: String,
    expires_ts: Option<Ts>,
    successor: Option<String>,
    oauth_client_id: Option<String>,
    oauth_scope: Option<String>,
    legacy_oauth: bool,
}

impl MySqlStore {
    /// Acquire the same account lock as device issuance and revocation. Look up the
    /// owner outside the transaction so its first consistent read under REPEATABLE
    /// READ observes all changes committed while it waited for that lock.
    async fn lock_refresh_account(
        &self,
        token: &str,
    ) -> Result<Option<(Transaction<'static, MySql>, i64, String, bool)>> {
        let key = token.as_bytes();
        let owner: Option<i64> = sqlx::query_scalar(
            "SELECT user_pk FROM refresh_tokens WHERE token_hash = UNHEX(SHA2(?, 256)) AND token = ?",
        )
        .bind(key)
        .bind(key)
        .fetch_optional(&self.pool)
        .await?;
        let Some(id) = owner else { return Ok(None) };
        let mut tx = self.pool.begin().await?;
        let account: Option<(String, bool)> = sqlx::query_as(
            "SELECT CONVERT(user_id USING utf8mb4), is_deactivated FROM users WHERE id = ? FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        Ok(account.map(|(user, deactivated)| (tx, id, user, deactivated)))
    }

    /// Issue one successor pair, or return the already committed pair on retry.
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
        if !super::sessions::trusted_client(client_id, trusted_clients) {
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

    async fn rotate_device_tokens(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        admin_client: Option<&str>,
    ) -> Result<RefreshRotation> {
        let Some((mut tx, owner, user, deactivated)) = self.lock_refresh_account(source).await?
        else {
            return Ok(RefreshRotation::Unknown);
        };
        let row: Option<Credential> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT c.user_pk, CONVERT(c.device_id USING utf8mb4) AS device_id, c.expires_ts,
                    c.oauth_client_id, c.oauth_scope, c.legacy_oauth,
                    CONVERT(p.token USING utf8mb4) AS successor
             FROM refresh_tokens c LEFT JOIN refresh_tokens p
                 ON p.token_hash = UNHEX(SHA2(c.next_token, 256)) AND p.token = c.next_token
                 AND p.token <> c.token AND {SAME_SESSION}
             WHERE c.token_hash = UNHEX(SHA2(?, 256)) AND c.token = ? AND c.user_pk = ?
               AND (? IS NULL OR (CAST(c.oauth_client_id AS BINARY)=? AND NOT c.legacy_oauth
                    AND (c.next_token IS NULL OR p.token IS NOT NULL)
                    AND (p.expires_ts IS NULL OR p.expires_ts > ?)
                    AND EXISTS (SELECT 1 FROM users u JOIN devices d ON d.user_pk=u.id
                           WHERE u.id=c.user_pk AND d.device_hash=c.device_hash AND d.device_id=c.device_id
                           AND u.is_admin AND NOT u.is_deactivated AND NOT u.is_locked AND NOT u.is_suspended)))"
        )))
        .bind(source.as_bytes())
        .bind(source.as_bytes())
        .bind(owner)
        .bind(admin_client.map(str::as_bytes))
        .bind(admin_client.map(str::as_bytes))
        .bind(now_ts())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(RefreshRotation::Unknown);
        };
        if row
            .oauth_scope
            .as_deref()
            .is_some_and(has_oauth_admin_scope)
            != admin_client.is_some()
        {
            return Ok(RefreshRotation::Unknown);
        }
        if deactivated {
            return Err(Error::AccountDeactivated);
        }
        let now = now_ts();
        if row.expires_ts.is_some_and(|expires| expires <= now) {
            return Ok(RefreshRotation::Expired);
        }

        let revoked_access_tokens = revoke_predecessor(&mut tx, owner, source).await?;
        let (refresh_token, pair) = if let Some(successor) = row.successor.as_deref() {
            (successor, current_access(&mut tx, successor, now).await?)
        } else {
            row.insert_successor(&mut tx, source, new_refresh, now)
                .await?;
            (new_refresh, None)
        };
        let (access_token, access_expires_ts) = if let Some(pair) = pair {
            pair
        } else {
            let expires = now.saturating_add(access_lifetime_ms);
            row.insert_access(&mut tx, new_access, refresh_token, now, expires)
                .await?;
            (new_access.to_owned(), Some(expires))
        };
        let rotated = RotatedTokens {
            user_id: OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?,
            device_id: OwnedDeviceId::from(row.device_id),
            access_token,
            refresh_token: refresh_token.to_owned(),
            access_expires_ts,
            revoked_access_tokens,
        };
        tx.commit().await?;
        Ok(RefreshRotation::Rotated(rotated))
    }

    /// Acknowledge the successor and return its predecessor's revoked cache entries.
    pub async fn revoke_refresh_token_predecessor(
        &self,
        refresh_token: &str,
    ) -> Result<Vec<String>> {
        let Some((mut tx, owner, _, _)) = self.lock_refresh_account(refresh_token).await? else {
            return Ok(Vec::new());
        };
        let revoked = revoke_predecessor(&mut tx, owner, refresh_token).await?;
        tx.commit().await?;
        Ok(revoked)
    }
}

impl Credential {
    async fn insert_successor(
        &self,
        conn: &mut MySqlConnection,
        source: &str,
        refresh: &str,
        now: Ts,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO refresh_tokens
             (token, user_pk, device_id, created_ts, oauth_client_id, oauth_scope, legacy_oauth)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(refresh.as_bytes())
        .bind(self.user_pk)
        .bind(self.device_id.as_bytes())
        .bind(now)
        .bind(&self.oauth_client_id)
        .bind(&self.oauth_scope)
        .bind(self.legacy_oauth)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE refresh_tokens SET next_token = ?
             WHERE token_hash = UNHEX(SHA2(?, 256)) AND token = ? AND user_pk = ?",
        )
        .bind(refresh.as_bytes())
        .bind(source.as_bytes())
        .bind(source.as_bytes())
        .bind(self.user_pk)
        .execute(conn)
        .await?;
        Ok(())
    }

    async fn insert_access(
        &self,
        conn: &mut MySqlConnection,
        access: &str,
        refresh: &str,
        now: Ts,
        expires: Ts,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO access_tokens (token, user_pk, device_id, created_ts, expires_ts,
             refresh_token, oauth_client_id, oauth_scope, legacy_oauth)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(access.as_bytes())
        .bind(self.user_pk)
        .bind(self.device_id.as_bytes())
        .bind(now)
        .bind(expires)
        .bind(refresh.as_bytes())
        .bind(&self.oauth_client_id)
        .bind(&self.oauth_scope)
        .bind(self.legacy_oauth)
        .execute(conn)
        .await?;
        Ok(())
    }
}

async fn current_access(
    conn: &mut MySqlConnection,
    refresh: &str,
    now: Ts,
) -> Result<Option<(String, Option<Ts>)>> {
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT CONVERT(p.token USING utf8mb4), p.expires_ts
         FROM refresh_tokens c JOIN access_tokens p ON p.refresh_hash = c.token_hash
            AND p.refresh_token = c.token AND {SAME_SESSION}
         WHERE c.token_hash = UNHEX(SHA2(?, 256)) AND c.token = ? AND p.puppets_user_id IS NULL
            AND (p.expires_ts IS NULL OR p.expires_ts > ?)
         ORDER BY p.created_ts DESC, p.token LIMIT 1 FOR UPDATE OF p"
    )))
    .bind(refresh.as_bytes())
    .bind(refresh.as_bytes())
    .bind(now)
    .fetch_optional(conn)
    .await?)
}

async fn revoke_predecessor(
    conn: &mut MySqlConnection,
    owner: i64,
    current: &str,
) -> Result<Vec<String>> {
    let key = current.as_bytes();
    let predecessors: Vec<Vec<u8>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT p.token FROM refresh_tokens c JOIN refresh_tokens p
           ON p.next_token = c.token AND p.token <> c.token AND {SAME_SESSION}
         WHERE c.token_hash = UNHEX(SHA2(?, 256)) AND c.token = ? AND c.user_pk = ?"
    )))
    .bind(key)
    .bind(key)
    .bind(owner)
    .fetch_all(&mut *conn)
    .await?;
    let mut revoked = Vec::new();
    for predecessor in predecessors {
        let tokens: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT CONVERT(p.token USING utf8mb4)
             FROM refresh_tokens c JOIN access_tokens p ON p.refresh_hash = c.token_hash
                AND p.refresh_token = c.token AND {SAME_SESSION}
             WHERE c.token_hash = UNHEX(SHA2(?, 256)) AND c.token = ? AND c.user_pk = ?"
        )))
        .bind(&predecessor)
        .bind(&predecessor)
        .bind(owner)
        .fetch_all(&mut *conn)
        .await?;
        for token in tokens {
            // Individual bearer deletion can run without the account lock. Only return
            // entries actually removed here, and keep a reissued token of another user.
            let removed = sqlx::query(
                "DELETE FROM access_tokens
                 WHERE token_hash = UNHEX(SHA2(?, 256)) AND token = ? AND user_pk = ?",
            )
            .bind(token.as_bytes())
            .bind(token.as_bytes())
            .bind(owner)
            .execute(&mut *conn)
            .await?;
            if removed.rows_affected() != 0 {
                revoked.push(token);
            }
        }
        sqlx::query(
            "DELETE FROM refresh_tokens
             WHERE token_hash = UNHEX(SHA2(?, 256)) AND token = ? AND user_pk = ?",
        )
        .bind(&predecessor)
        .bind(&predecessor)
        .bind(owner)
        .execute(&mut *conn)
        .await?;
    }
    Ok(revoked)
}

#[cfg(test)]
mod tests;
