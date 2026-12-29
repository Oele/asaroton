use async_trait::async_trait;
use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use sqlx::{Connection, PgConnection, Row};

use super::{
    PostgresStore,
    account_email::lock_owned_mailboxes,
    e2ee::{remove_device_keys, write_key_news},
    threepids::attach_registration_email,
};
use crate::types::RegisteredAccount;
use crate::{
    AccessToken, DeletedDevices, Device, Erasure, Error, KeyNews, NewDeviceSession, NewUser,
    OauthAdminAccessState, RefreshRotation, RefreshToken, RegistrationEmail, Result, RotatedTokens,
    SignOut, TokenGrant, Ts, UnfinishedDeparture, UnfinishedProfile, User, UserListQuery,
    UserStore, now_ts,
};
use crate::{OAUTH_ADMIN_SCOPE, SyncStream as Stream, has_oauth_admin_scope};

use crate::account_rows::{
    DEVICE_COLUMNS, DeviceRow, TOKEN_COLUMNS, TokenRow, USER_COLUMNS, UserRow, decode_departure,
    decode_unfinished_profile, erasures, same_but_for_case,
};

fn trusted_oauth_client(client_id: &str, trusted_clients: &[String]) -> bool {
    !client_id.is_empty() && trusted_clients.iter().any(|trusted| trusted == client_id)
}

#[derive(sqlx::FromRow)]
struct RotationSource {
    device_id: String,
    expires_ts: Option<Ts>,
    successor: Option<String>,
    oauth_client_id: Option<String>,
    oauth_scope: Option<String>,
    legacy_oauth: bool,
}

/// All token rotations and device credential revocations take the account lock first.
/// Returns None if the account did not exist to lock.
async fn delete_device_tokens(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
) -> Result<Option<Vec<String>>> {
    if sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE")
        .bind(user_id.as_str())
        .fetch_optional(&mut *conn)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let revoked = sqlx::query_scalar(
        "DELETE FROM access_tokens WHERE user_id = $1 AND device_id = $2 RETURNING token",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .fetch_all(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM refresh_tokens WHERE user_id = $1 AND device_id = $2")
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .execute(&mut *conn)
        .await?;
    Ok(Some(revoked))
}

// Using either member of a pair acknowledges delivery. The account lock orders this
// deletion with device/account revocation and with exchanges on another connection.
const REVOKE_REFRESH_PREDECESSOR: &str = "WITH current AS (
         SELECT r.user_id, r.device_id, r.oauth_client_id, r.oauth_scope, r.legacy_oauth FROM refresh_tokens r JOIN users u ON u.user_id = r.user_id
         WHERE r.token = $1 FOR SHARE OF u
     ), replaced AS (
         DELETE FROM refresh_tokens p USING current
         WHERE p.next_token = $1 AND p.token <> $1
           AND p.user_id = current.user_id AND p.device_id = current.device_id
           AND p.oauth_client_id IS NOT DISTINCT FROM current.oauth_client_id
           AND p.oauth_scope IS NOT DISTINCT FROM current.oauth_scope AND p.legacy_oauth = current.legacy_oauth
         RETURNING p.token, p.user_id, p.device_id, p.oauth_client_id, p.oauth_scope, p.legacy_oauth
     )
     DELETE FROM access_tokens a USING replaced p
     WHERE a.refresh_token = p.token AND a.user_id = p.user_id AND a.device_id = p.device_id
       AND a.oauth_client_id IS NOT DISTINCT FROM p.oauth_client_id
       AND a.oauth_scope IS NOT DISTINCT FROM p.oauth_scope AND a.legacy_oauth = p.legacy_oauth
     RETURNING a.token";

async fn issue_device_session(
    conn: &mut PgConnection,
    session: NewDeviceSession<'_>,
    credential_version: Option<i64>,
    oauth: Option<(&str, &str)>,
) -> Result<()> {
    let (client_id, scope) = oauth.unzip();
    // FOR SHARE serializes the check and both inserts with a concurrent update to
    // the password or account status. Return the decision from that same locked row.
    let status: Option<(bool, bool, bool, bool)> = sqlx::query_as(
        "WITH account AS (
            SELECT user_id, is_deactivated,
                $8::bigint IS NOT NULL AND
                    (credential_version <> $8 OR ($9::text IS NULL AND password_hash IS NULL)) AS stale,
                ($8::bigint IS NOT NULL OR $9::text IS NOT NULL) AND is_locked AS locked,
                $11::boolean AND (NOT is_admin OR is_deactivated OR is_locked OR is_suspended) AS admin_denied
            FROM users WHERE user_id = $1 FOR SHARE
         ), device AS (
            INSERT INTO devices (user_id, device_id, display_name, created_ts, oauth_client_id, oauth_scope)
            SELECT user_id, $2, $3, $4, $9, $10 FROM account WHERE NOT (is_deactivated OR stale OR locked OR admin_denied)
            ON CONFLICT (user_id, device_id) DO UPDATE
            SET display_name = COALESCE(EXCLUDED.display_name, devices.display_name),
                oauth_client_id = COALESCE(EXCLUDED.oauth_client_id, devices.oauth_client_id),
                oauth_scope = COALESCE(EXCLUDED.oauth_scope, devices.oauth_scope)
            RETURNING user_id, device_id
         ), refresh AS (
            INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, oauth_client_id, oauth_scope)
            SELECT $5, user_id, device_id, $4, $9, $10 FROM device WHERE $5::text IS NOT NULL
         ), access AS (
            INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, refresh_token, oauth_client_id, oauth_scope)
            SELECT $6, user_id, device_id, $4, $7, $5, $9, $10 FROM device
         )
         SELECT is_deactivated, stale, locked, admin_denied FROM account",
    )
    .bind(session.user_id.as_str())
    .bind(session.device_id.as_str())
    .bind(session.display_name)
    .bind(now_ts())
    .bind(session.refresh_token)
    .bind(session.access_token)
    .bind(session.access_expires_ts)
    .bind(credential_version)
    .bind(client_id)
    .bind(scope)
    .bind(scope.is_some_and(has_oauth_admin_scope))
    .fetch_optional(conn)
    .await?;
    match status {
        None if credential_version.is_some() => Err(Error::StalePasswordCredential),
        Some((_, _, _, true)) => Err(Error::AdminGrantDenied),
        None | Some((true, _, _, _)) => Err(Error::AccountDeactivated),
        Some((_, true, _, _)) => Err(Error::StalePasswordCredential),
        Some((_, _, true, _)) => Err(Error::AccountLocked),
        Some((false, false, false, false)) => Ok(()),
    }
}

pub(super) async fn lock_active_version(
    conn: &mut PgConnection,
    user: &UserId,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT credential_version FROM users WHERE user_id = $1
         AND NOT is_deactivated AND NOT is_locked FOR NO KEY UPDATE",
    )
    .bind(user.as_str())
    .fetch_optional(conn)
    .await?)
}

async fn insert_user(conn: &mut PgConnection, user: NewUser) -> Result<User> {
    let now = now_ts();
    let res = sqlx::query(
        "INSERT INTO users (user_id, password_hash, display_name, is_admin, is_guest, appservice_id, created_ts)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(user.user_id.as_str())
    .bind(&user.password_hash)
    .bind(&user.display_name)
    .bind(user.is_admin)
    .bind(user.is_guest)
    .bind(&user.appservice_id)
    .bind(now)
    .execute(conn)
    .await;
    match res {
        Ok(_) => {}
        Err(e) => {
            let err = Error::from(e);
            return Err(if err.is_unique_violation() {
                Error::AlreadyExists("user")
            } else {
                err
            });
        }
    }
    Ok(User {
        user_id: user.user_id,
        display_name: user.display_name,
        avatar_url: None,
        is_admin: user.is_admin,
        is_guest: user.is_guest,
        is_deactivated: false,
        is_locked: false,
        is_suspended: false,
        appservice_id: user.appservice_id,
        created_ts: now,
        credential_version: 0,
        profile_fields: serde_json::Map::new(),
    })
}

async fn upgrade_guest(
    conn: &mut PgConnection,
    user: &UserId,
    password_hash: &str,
) -> Result<User> {
    let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE users SET is_guest = FALSE, password_hash = $2, credential_version = credential_version + 1
         WHERE user_id = $1 AND is_guest AND NOT is_deactivated AND NOT is_locked RETURNING {USER_COLUMNS}"
    )))
    .bind(user.as_str())
    .bind(password_hash)
    .fetch_optional(conn)
    .await?;
    row.ok_or(Error::AlreadyExists("user"))?.try_into()
}

pub(super) async fn insert_device(
    conn: &mut PgConnection,
    user_id: &UserId,
    device_id: &DeviceId,
    display_name: Option<&str>,
    allow_existing: bool,
) -> Result<bool> {
    let written = sqlx::query(
        "INSERT INTO devices (user_id, device_id, display_name, created_ts) VALUES ($1, $2, $3, $4)
         ON CONFLICT (user_id, device_id) DO UPDATE
         SET display_name = COALESCE(EXCLUDED.display_name, devices.display_name)
         WHERE $5",
    )
    .bind(user_id.as_str())
    .bind(device_id.as_str())
    .bind(display_name)
    .bind(now_ts())
    .bind(allow_existing)
    .execute(conn)
    .await?;
    Ok(written.rows_affected() != 0)
}

/// The caller holds the account lock.
pub(super) async fn remove_devices(
    conn: &mut PgConnection,
    user_id: &UserId,
    devices: &[OwnedDeviceId],
) -> Result<()> {
    if devices.is_empty() {
        return Ok(());
    }
    for statement in [
        "DELETE FROM access_tokens WHERE user_id = $1 AND device_id = ANY($2)",
        "DELETE FROM refresh_tokens WHERE user_id = $1 AND device_id = ANY($2)",
        "DELETE FROM devices WHERE user_id = $1 AND device_id = ANY($2)",
        // Take the device lock before removing its pushers, in the same order as set_pusher.
        "DELETE FROM pushers WHERE user_id = $1 AND pusher_device_id = ANY($2) AND kind = 'http'",
        // Nothing fetches them any more, so nothing would delete them (tracker #138).
        "DELETE FROM to_device_messages WHERE user_id = $1 AND device_id = ANY($2)",
    ] {
        sqlx::query(statement)
            .bind(user_id.as_str())
            .bind(super::strings(devices))
            .execute(&mut *conn)
            .await?;
    }
    remove_device_keys(conn, user_id, devices).await
}

async fn lock_account(conn: &mut PgConnection, user_id: &UserId) -> Result<()> {
    sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE")
        .bind(user_id.as_str())
        .execute(conn)
        .await?;
    Ok(())
}

/// The caller holds the account lock.
async fn write_news_of_deleted(
    conn: &mut PgConnection,
    user_id: &UserId,
    devices: Vec<String>,
    servers: &[OwnedServerName],
) -> Result<DeletedDevices> {
    let devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
    let news = KeyNews::of_deleted(user_id, &devices, servers);
    let at = write_key_news(conn, user_id, &news).await?;
    Ok(DeletedDevices { devices, at })
}

async fn write_password_hash(
    db: impl sqlx::PgExecutor<'_>,
    user_id: &UserId,
    hash: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE users SET password_hash = $2, credential_version = credential_version + 1
         WHERE user_id = $1",
    )
    .bind(user_id.as_str())
    .bind(hash)
    .execute(db)
    .await?;
    Ok(())
}

async fn deactivate(
    conn: &mut PgConnection,
    user_id: &UserId,
    erase: bool,
    servers: &[OwnedServerName],
) -> Result<DeletedDevices> {
    // Taking the account's write lock before deleting credentials also waits for
    // sessions that started issuing or rotating tokens while the account was active.
    lock_account(conn, user_id).await?;
    lock_owned_mailboxes(conn, user_id).await?;
    let devices = sqlx::query_scalar("DELETE FROM devices WHERE user_id = $1 RETURNING device_id")
        .bind(user_id.as_str())
        .fetch_all(&mut *conn)
        .await?;
    sqlx::query(
        "UPDATE users SET is_deactivated = TRUE, password_hash = NULL,
                    credential_version = credential_version + 1
             WHERE user_id = $1",
    )
    .bind(user_id.as_str())
    .execute(&mut *conn)
    .await?;
    for statement in [
        "DELETE FROM user_threepids WHERE user_id = $1",
        // A deactivated account keeps no sign-in route: not its linked external
        // identities either (Lithostroton's AccountDeactivation contract).
        "DELETE FROM external_oidc_identities WHERE user_id = $1",
        "DELETE FROM access_tokens WHERE user_id = $1",
        "DELETE FROM refresh_tokens WHERE user_id = $1",
        "DELETE FROM to_device_messages WHERE user_id = $1",
        "DELETE FROM device_keys WHERE user_id = $1",
        "DELETE FROM one_time_keys WHERE user_id = $1",
        "DELETE FROM fallback_keys WHERE user_id = $1",
        "DELETE FROM pushers WHERE user_id = $1",
        "DELETE FROM gone_rooms WHERE user_id = $1",
        "DELETE FROM openid_tokens WHERE user_id = $1",
    ] {
        sqlx::query(statement)
            .bind(user_id.as_str())
            .execute(&mut *conn)
            .await?;
    }
    if erase {
        sqlx::query(
            "INSERT INTO erased_users (user_id, erased_at, erased_ts)
                 SELECT user_id, (SELECT COALESCE(MAX(stream_ordering), 0) FROM events), $2
                   FROM users WHERE user_id = $1
                 ON CONFLICT DO NOTHING",
        )
        .bind(user_id.as_str())
        .bind(now_ts())
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query(
        "INSERT INTO unfinished_departures (user_id, erase, since_ts)
             SELECT user_id, $2, $3 FROM users WHERE user_id = $1
             ON CONFLICT (user_id) DO UPDATE SET since_ts = EXCLUDED.since_ts,
                    erase = unfinished_departures.erase OR EXCLUDED.erase",
    )
    .bind(user_id.as_str())
    .bind(erase)
    .bind(now_ts())
    .execute(&mut *conn)
    .await?;
    write_news_of_deleted(conn, user_id, devices, servers).await
}

impl PostgresStore {
    /// Write the account and use up its registration evidence, or neither.
    async fn store_registration(
        &self,
        account: RegisteredAccount<'_>,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        let mut tx = self.begin().await?;
        let mut managed = None;
        let mut legacy = None;
        if let Some(evidence) = invitation {
            let (digest, claim) = evidence
                .split_once(':')
                .map_or((evidence, None), |(digest, claim)| (digest, Some(claim)));
            if crate::admin_registration::pg::locked(&mut tx, digest).await? {
                managed = Some((digest, claim));
            } else if claim.is_some() {
                return Ok(None);
            } else {
                legacy = Some(digest);
            }
        }
        if let Some(digest) = legacy {
            let valid = sqlx::query_scalar::<_, bool>(
                "WITH invitation AS MATERIALIZED (
                    SELECT expires_ts FROM registration_invitations WHERE digest = $1 FOR UPDATE
                 )
                 SELECT expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000 FROM invitation",
            )
            .bind(digest)
            .fetch_optional(&mut *tx)
            .await?;
            if valid != Some(true) {
                return Ok(None);
            }
        }

        let user = match account {
            RegisteredAccount::New(user) => insert_user(&mut tx, user).await?,
            RegisteredAccount::Guest {
                user_id,
                password_hash,
            } => upgrade_guest(&mut tx, user_id, password_hash).await?,
        };
        if let Some((version, url)) = terms {
            sqlx::query(
                "INSERT INTO registration_terms_acceptances (user_id, version, url, accepted_ts)
                 VALUES ($1, $2, $3, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)",
            )
            .bind(user.user_id.as_str())
            .bind(version)
            .bind(url)
            .execute(&mut *tx)
            .await?;
        }
        if let Some(email) = email {
            attach_registration_email(&mut tx, &user.user_id, email).await?;
        }
        // Account creation can also wait on another transaction. Check the database clock
        // after those writes, rolling back the account and acceptance if the invitation expired.
        if let Some(digest) = legacy {
            let consumed = sqlx::query(
                "DELETE FROM registration_invitations WHERE digest = $1
                 AND expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000",
            )
            .bind(digest)
            .execute(&mut *tx)
            .await?;
            if consumed.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(None);
            }
        }
        if let Some((digest, claim)) = managed
            && !crate::admin_registration::pg::spend(&mut tx, digest, claim).await?
        {
            tx.rollback().await?;
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(user))
    }
}

#[async_trait]
impl UserStore for PostgresStore {
    async fn account_rates(&self) -> Result<Vec<(String, i64, i64)>> {
        Ok(sqlx::query_as(
            "SELECT user_id,messages_per_second,burst_count FROM admin_account_rates",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    async fn set_account_rate(&self, user: &UserId, rate: Option<(u32, u32)>) -> Result<()> {
        if let Some((rate, burst)) = rate {
            sqlx::query("INSERT INTO admin_account_rates(user_id,messages_per_second,burst_count) VALUES($1,$2,$3) ON CONFLICT(user_id) DO UPDATE SET messages_per_second=excluded.messages_per_second,burst_count=excluded.burst_count")
                .bind(user.as_str()).bind(i64::from(rate)).bind(i64::from(burst)).execute(&self.pool).await?;
        } else {
            sqlx::query("DELETE FROM admin_account_rates WHERE user_id=$1")
                .bind(user.as_str())
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn create_typed_user(&self, user: NewUser, kind: crate::AccountKind) -> Result<User> {
        let mut tx = self.pool.begin().await?;
        let user = insert_user(&mut tx, user).await?;
        sqlx::query("INSERT INTO admin_account_types (user_id,kind) VALUES ($1,$2)")
            .bind(user.user_id.as_str())
            .bind(kind.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(user)
    }

    async fn set_user_type(&self, user: &UserId, kind: Option<crate::AccountKind>) -> Result<()> {
        if let Some(kind) = kind {
            sqlx::query("INSERT INTO admin_account_types (user_id,kind) VALUES ($1,$2) ON CONFLICT(user_id) DO UPDATE SET kind=excluded.kind").bind(user.as_str()).bind(kind.as_str()).execute(&self.pool).await?;
        } else {
            sqlx::query("DELETE FROM admin_account_types WHERE user_id=$1")
                .bind(user.as_str())
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }
    async fn create_user(&self, user: NewUser) -> Result<User> {
        let mut conn = self.pool.acquire().await?;
        insert_user(&mut conn, user).await
    }

    async fn issue_registration_invitation(&self, digest: &str, lifetime_ms: i64) -> Result<()> {
        let issued = sqlx::query(
            "WITH issued_at AS (
                SELECT FLOOR(EXTRACT(EPOCH FROM statement_timestamp()) * 1000)::bigint AS now_ms
             ), expired AS (
                DELETE FROM registration_invitations WHERE expires_ts <= (SELECT now_ms FROM issued_at)
             )
             INSERT INTO registration_invitations (digest, expires_ts)
             SELECT $1, now_ms + $2::bigint FROM issued_at
             WHERE $2::bigint BETWEEN 1 AND 9223372036854775807 - now_ms",
        )
        .bind(digest)
        .bind(lifetime_ms)
        .execute(&self.pool)
        .await?;
        if issued.rows_affected() == 0 {
            return Err(Error::Refused(
                "Invitation lifetime must be positive and fit in a Unix millisecond timestamp."
                    .into(),
            ));
        }
        Ok(())
    }

    async fn registration_invitation_valid(&self, digest: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM registration_invitations WHERE digest = $1
                AND expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000)",
        )
        .bind(digest)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn create_user_with_registration_evidence(
        &self,
        user: NewUser,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        if invitation.is_none() && terms.is_none() && email.is_none() {
            return self.create_user(user).await.map(Some);
        }
        self.store_registration(RegisteredAccount::New(user), invitation, terms, email)
            .await
    }

    async fn upgrade_guest(
        &self,
        guest: &UserId,
        password_hash: &str,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        let account = RegisteredAccount::Guest {
            user_id: guest,
            password_hash,
        };
        self.store_registration(account, invitation, terms, email)
            .await
    }

    async fn get_user(&self, user_id: &UserId) -> Result<Option<User>> {
        let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} FROM users WHERE user_id = $1"
        )))
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(User::try_from).transpose()
    }

    async fn is_shadow_banned(&self, user: &UserId) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM admin_shadow_bans WHERE user_id=$1)")
                .bind(user.as_str())
                .fetch_one(&self.pool)
                .await?,
        )
    }
    async fn set_shadow_ban(&self, user: &UserId, enabled: bool) -> Result<()> {
        let sql = if enabled {
            "INSERT INTO admin_shadow_bans (user_id) VALUES ($1) ON CONFLICT DO NOTHING"
        } else {
            "DELETE FROM admin_shadow_bans WHERE user_id=$1"
        };
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
    async fn registered_terms(&self, user: &UserId) -> Result<Option<(String, crate::Ts)>> {
        Ok(sqlx::query_as(
            "SELECT version, accepted_ts FROM registration_terms_acceptances WHERE user_id = $1",
        )
        .bind(user.as_str())
        .fetch_optional(&self.pool)
        .await?)
    }
    async fn account_deadline(&self, user: &UserId) -> Result<Option<crate::Ts>> {
        Ok(
            sqlx::query_scalar("SELECT deadline FROM admin_account_validity WHERE user_id=$1")
                .bind(user.as_str())
                .fetch_optional(&self.pool)
                .await?,
        )
    }
    async fn admin_membership_count(
        &self,
        user: &UserId,
        since: crate::Ts,
        invites: bool,
    ) -> Result<i64> {
        // Who joins sends that event himself, and the index is on the sender. The JSON of
        // PostgreSQL does not take a NUL, which a name can have.
        let sql = if invites {
            "SELECT COUNT(*) FROM events e JOIN rooms r USING (room_id) WHERE event_type='m.room.member' AND sender=$1 AND received_ts>=$2 AND NOT rejected AND NOT soft_failed AND (replace(json,'\\u0000','\\ufffd')::json -> 'content' ->> 'membership')='invite'"
        } else {
            "SELECT COUNT(DISTINCT room_id) FROM events e JOIN rooms r USING (room_id) WHERE event_type='m.room.member' AND sender=$1 AND state_key=$1 AND received_ts>=$2 AND NOT rejected AND NOT soft_failed AND (replace(json,'\\u0000','\\ufffd')::json -> 'content' ->> 'membership')='join'"
        };
        Ok(sqlx::query_scalar(sql)
            .bind(user.as_str())
            .bind(since)
            .fetch_one(&self.pool)
            .await?)
    }

    async fn admin_users(
        &self,
        query: &crate::AdminUserQuery,
    ) -> Result<(Vec<crate::AdminUser>, i64)> {
        crate::admin_users::postgres(&self.pool, query).await
    }

    async fn list_users(&self, q: &UserListQuery) -> Result<(Vec<User>, i64)> {
        let pattern = q.name.as_ref().map(|n| format!("%{n}%"));
        let where_clause = "WHERE ($1::text IS NULL OR user_id ILIKE $1 OR display_name ILIKE $1)
              AND ($2 OR NOT is_guest) AND ($3 OR NOT is_deactivated) AND (NOT $4 OR is_admin)";
        let rows: Vec<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} FROM users {where_clause} ORDER BY user_id LIMIT $5 OFFSET $6"
        )))
        .bind(&pattern)
        .bind(q.include_guests)
        .bind(q.include_deactivated)
        .bind(q.admins_only)
        .bind(q.limit)
        .bind(q.offset)
        .fetch_all(&self.pool)
        .await?;
        let total = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM users {where_clause}"
        )))
        .bind(&pattern)
        .bind(q.include_guests)
        .bind(q.include_deactivated)
        .bind(q.admins_only)
        .fetch_one(&self.pool)
        .await?
        .get::<i64, _>(0);
        Ok((
            rows.into_iter()
                .map(User::try_from)
                .collect::<Result<Vec<_>>>()?,
            total,
        ))
    }

    async fn user_exists(&self, user_id: &UserId) -> Result<bool> {
        let row = sqlx::query("SELECT 1 FROM users WHERE user_id = $1")
            .bind(user_id.as_str())
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.is_some())
    }

    async fn users_in_any_case(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT user_id FROM users
             WHERE lower(user_id COLLATE \"C\") = lower($1::text COLLATE \"C\") ORDER BY user_id",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        same_but_for_case(found, user_id)
    }

    async fn count_users(&self) -> Result<i64> {
        let row =
            sqlx::query("SELECT count(*) FROM users WHERE NOT is_guest AND appservice_id IS NULL")
                .fetch_one(&self.pool)
                .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn get_password_credential(&self, user_id: &UserId) -> Result<Option<(String, i64)>> {
        Ok(sqlx::query_as(
            "SELECT password_hash, credential_version FROM users
             WHERE user_id = $1 AND password_hash IS NOT NULL",
        )
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn get_email_password_credential(
        &self,
        address: &str,
    ) -> Result<Option<(OwnedUserId, String, i64)>> {
        let row: Option<(String, String, i64)> = sqlx::query_as(
            "SELECT u.user_id, u.password_hash, u.credential_version
             FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.medium = 'email' AND t.address = $1 AND u.password_hash IS NOT NULL",
        )
        .bind(address)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(owner, hash, version)| {
            let user = OwnedUserId::try_from(owner).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((user, hash, version))
        })
        .transpose()
    }

    async fn set_password_hash(&self, user_id: &UserId, hash: Option<&str>) -> Result<()> {
        write_password_hash(&self.pool, user_id, hash).await
    }

    async fn set_profile_field(
        &self,
        user_id: &UserId,
        key: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<()> {
        let res = match value {
            Some(v) => {
                sqlx::query(
                    "UPDATE users SET profile_fields = profile_fields || jsonb_build_object($2::text, $3::jsonb) WHERE user_id = $1",
                )
                .bind(user_id.as_str())
                .bind(key)
                .bind(v)
                .execute(&self.pool)
                .await?
            }
            None => {
                sqlx::query("UPDATE users SET profile_fields = profile_fields - $2::text WHERE user_id = $1")
                    .bind(user_id.as_str())
                    .bind(key)
                    .execute(&self.pool)
                    .await?
            }
        };
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("user"));
        }
        Ok(())
    }

    async fn record_profile_update(&self, user_id: &UserId, field: &str) -> Result<i64> {
        let (user, field) = (user_id.to_string(), field.to_owned());
        let position = self
            .write_to_stream(Stream::ProfileUpdates, move |conn| {
                Box::pin(async move {
                    let row = sqlx::query(
                        "INSERT INTO profile_updates (user_id, field_id, stream_id)
                         VALUES ($1, $2, nextval('profile_updates_seq'))
                         ON CONFLICT (user_id, field_id) DO UPDATE SET stream_id = EXCLUDED.stream_id
                         RETURNING stream_id",
                    )
                    .bind(user)
                    .bind(field)
                    .fetch_one(conn)
                    .await?;
                    Ok(Some(row.get::<i64, _>(0)))
                })
            })
            .await?;
        Ok(position.unwrap_or_default())
    }

    async fn profile_updates_between(
        &self,
        since: i64,
        until: i64,
        fields: Option<&[String]>,
    ) -> Result<Vec<(OwnedUserId, String)>> {
        let rows = sqlx::query(
            "SELECT user_id, field_id FROM profile_updates
             WHERE stream_id > $1 AND stream_id <= $2
               AND ($3::text[] IS NULL OR field_id = ANY($3))
             ORDER BY stream_id",
        )
        .bind(since)
        .bind(until)
        .bind(fields)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                let user = OwnedUserId::try_from(r.get::<String, _>("user_id"))
                    .map_err(|e| Error::Corrupt(format!("profile_updates.user_id: {e}")))?;
                Ok((user, r.get("field_id")))
            })
            .collect()
    }

    async fn upgrade_password_hash(
        &self,
        user_id: &UserId,
        old: &str,
        new: &str,
        credential_version: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE users SET password_hash = $3 WHERE user_id = $1
             AND password_hash = $2 AND credential_version = $4 AND NOT is_deactivated",
        )
        .bind(user_id.as_str())
        .bind(old)
        .bind(new)
        .bind(credential_version)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn set_profile(
        &self,
        user_id: &UserId,
        display_name: Option<Option<&str>>,
        avatar_url: Option<Option<&str>>,
    ) -> Result<()> {
        if display_name.is_none() && avatar_url.is_none() {
            return Ok(());
        }
        let mut tx = self.begin().await?;
        sqlx::query(
            "UPDATE users SET display_name = CASE WHEN $2 THEN $3 ELSE display_name END,
                              avatar_url = CASE WHEN $4 THEN $5 ELSE avatar_url END
             WHERE user_id = $1",
        )
        .bind(user_id.as_str())
        .bind(display_name.is_some())
        .bind(display_name.flatten())
        .bind(avatar_url.is_some())
        .bind(avatar_url.flatten())
        .execute(&mut *tx)
        .await?;
        // The last position that was given out: an event that is being written now counts as one
        // from before.
        sqlx::query(
            "INSERT INTO unfinished_profiles (user_id, events_at, change_no, since_ts)
                 SELECT user_id, (SELECT last_value FROM events_stream_seq), 1, $2
                   FROM users WHERE user_id = $1
                 ON CONFLICT (user_id) DO UPDATE SET events_at = EXCLUDED.events_at,
                        change_no = unfinished_profiles.change_no + 1, since_ts = EXCLUDED.since_ts",
        )
        .bind(user_id.as_str())
        .bind(now_ts())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn unfinished_profiles(&self) -> Result<Vec<UnfinishedProfile>> {
        let rows = sqlx::query_as(
            "SELECT user_id, events_at, change_no, since_ts FROM unfinished_profiles
             ORDER BY since_ts, user_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(decode_unfinished_profile).collect()
    }

    async fn profile_finished(&self, profile: &UnfinishedProfile) -> Result<bool> {
        let done = sqlx::query(
            "DELETE FROM unfinished_profiles
             WHERE user_id = $1 AND events_at = $2 AND change_no = $3 AND since_ts = $4",
        )
        .bind(profile.user_id.as_str())
        .bind(profile.events_at)
        .bind(profile.change_no)
        .bind(profile.since_ts)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    async fn deactivate_account(
        &self,
        user_id: &UserId,
        erase: bool,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let (user, servers) = (user_id.to_owned(), servers.to_vec());
        let news_at = |gone: &DeletedDevices| gone.at;
        self.change_with_stream(Stream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                let gone = deactivate(&mut tx, &user, erase, &servers).await?;
                tx.commit().await?;
                Ok(gone)
            })
        })
        .await
    }

    async fn set_deactivated(&self, user_id: &UserId, deactivated: bool) -> Result<()> {
        if deactivated {
            self.deactivate_account(user_id, false, &[]).await?;
            return Ok(());
        }
        let mut tx = self.begin().await?;
        for statement in [
            "UPDATE users SET is_deactivated = FALSE WHERE user_id = $1",
            "DELETE FROM unfinished_departures WHERE user_id = $1",
        ] {
            sqlx::query(statement)
                .bind(user_id.as_str())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn unfinished_departures(&self) -> Result<Vec<UnfinishedDeparture>> {
        let rows = sqlx::query_as(
            "SELECT user_id, erase, since_ts FROM unfinished_departures ORDER BY since_ts, user_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(decode_departure).collect()
    }

    async fn departure_finished(&self, departure: &UnfinishedDeparture) -> Result<()> {
        sqlx::query(
            "DELETE FROM unfinished_departures
             WHERE user_id = $1 AND erase = $2 AND since_ts = $3",
        )
        .bind(departure.user_id.as_str())
        .bind(departure.erase)
        .bind(departure.since_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn erased_users(&self) -> Result<Vec<Erasure>> {
        let rows = sqlx::query_as("SELECT user_id, erased_at, erased_ts FROM erased_users")
            .fetch_all(&self.pool)
            .await?;
        Ok(erasures(rows))
    }

    async fn mark_servers_own(&self, user_id: &UserId, mark: &str) -> Result<bool> {
        let marked = sqlx::query(
            "UPDATE users SET appservice_id = $2 WHERE user_id = $1 AND appservice_id IS NULL
                 AND password_hash IS NULL AND NOT is_admin AND NOT is_guest AND NOT is_deactivated",
        )
        .bind(user_id.as_str())
        .bind(mark)
        .execute(&self.pool)
        .await?;
        Ok(marked.rows_affected() == 1)
    }

    async fn set_admin(&self, user_id: &UserId, admin: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_admin = $2 WHERE user_id = $1")
            .bind(user_id.as_str())
            .bind(admin)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn set_locked(&self, user_id: &UserId, locked: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_locked = $2 WHERE user_id = $1")
            .bind(user_id.as_str())
            .bind(locked)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn set_suspended(&self, user_id: &UserId, suspended: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_suspended = $2 WHERE user_id = $1")
            .bind(user_id.as_str())
            .bind(suspended)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn create_device_session(&self, session: NewDeviceSession<'_>) -> Result<Vec<String>> {
        self.replace_device_session(session, None, None).await
    }

    async fn create_device_session_for_password(
        &self,
        session: NewDeviceSession<'_>,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        self.replace_device_session(session, None, Some(credential_version))
            .await
    }

    async fn create_device_session_for_email(
        &self,
        session: NewDeviceSession<'_>,
        address: &str,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        let mut tx = self.begin().await?;
        // Address removal, password changes and deactivation lock the account first.
        let deactivated: Option<bool> = sqlx::query_scalar(
            "SELECT is_deactivated FROM users WHERE user_id = $1 FOR NO KEY UPDATE",
        )
        .bind(session.user_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        match deactivated {
            None => return Err(Error::StalePasswordCredential),
            Some(true) => return Err(Error::AccountDeactivated),
            Some(false) => {}
        }
        // A separate statement sees removals committed while acquiring the account lock.
        let owned = sqlx::query(
            "SELECT 1 FROM user_threepids WHERE medium = 'email' AND address = $1 AND user_id = $2 FOR SHARE",
        )
        .bind(address)
        .bind(session.user_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if owned.is_none() {
            return Err(Error::StalePasswordCredential);
        }
        let revoked = delete_device_tokens(&mut tx, session.user_id, session.device_id).await?;
        issue_device_session(&mut tx, session, Some(credential_version), None).await?;
        tx.commit().await?;
        Ok(revoked.unwrap_or_default())
    }

    async fn create_oauth_device_session(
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
        self.replace_device_session(session, grant, Some(credential_version))
            .await
    }

    async fn oauth_admin_client_allowed(
        &self,
        user: &UserId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<bool> {
        if !trusted_oauth_client(client_id, trusted_clients) {
            return Ok(false);
        }
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM users WHERE user_id = $1 AND is_admin
             AND NOT is_deactivated AND NOT is_locked AND NOT is_suspended)",
        )
        .bind(user.as_str())
        .fetch_one(&self.pool)
        .await?)
    }

    async fn create_admin_oauth_device_session(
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
        self.replace_device_session(session, grant, Some(credential_version))
            .await
    }

    async fn oauth_admin_access_token_state(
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
                    COALESCE(a.expires_ts <= EXTRACT(EPOCH FROM statement_timestamp()) * 1000, FALSE) AS expired,
                    a.refresh_token IS NOT NULL AS refreshable,
                    $5 = ANY(string_to_array(a.oauth_scope, ' ')) AS admin_scoped
                FROM access_tokens a
                JOIN devices d ON (d.user_id, d.device_id) = (a.user_id, a.device_id)
                JOIN users u ON u.user_id = a.user_id
                WHERE a.token = $1 AND a.user_id = $2 AND a.device_id = $3 AND a.oauth_client_id = $4
                    AND NOT a.legacy_oauth AND a.puppets_user_id IS NULL
             )
             SELECT is_guest, is_deactivated, is_locked, is_suspended, expired, refreshable,
                 $6::boolean AND admin_scoped AND is_admin AND NOT expired AND NOT is_deactivated
                     AND NOT is_locked AND NOT is_suspended AS admin_eligible FROM session",
        )
        .bind(token)
        .bind(user.as_str())
        .bind(device.as_str())
        .bind(client_id)
        .bind(OAUTH_ADMIN_SCOPE)
        .bind(trusted_oauth_client(client_id, trusted_clients))
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn create_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<Device> {
        let mut conn = self.pool.acquire().await?;
        insert_device(&mut conn, user_id, device_id, display_name, true).await?;
        drop(conn);
        self.get_device(user_id, device_id)
            .await?
            .ok_or(Error::NotFound("device"))
    }

    async fn get_device(&self, user_id: &UserId, device_id: &DeviceId) -> Result<Option<Device>> {
        let row: Option<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = $1 AND device_id = $2"
        )))
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Device::try_from).transpose()
    }

    async fn list_devices(&self, user_id: &UserId) -> Result<Vec<Device>> {
        let rows: Vec<DeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS} FROM devices WHERE user_id = $1 AND NOT hidden ORDER BY created_ts"
        )))
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Device::try_from).collect()
    }

    async fn update_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<()> {
        let res = sqlx::query(
            "UPDATE devices SET display_name = $3 WHERE user_id = $1 AND device_id = $2",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(display_name)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("device"));
        }
        Ok(())
    }

    async fn touch_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        ip: Option<&str>,
        user_agent: Option<&str>,
    ) -> Result<()> {
        sqlx::query(concat!(
            "UPDATE devices SET last_seen_ts = $3, last_seen_ip = COALESCE($4, last_seen_ip),
                    last_seen_user_agent = COALESCE($5, last_seen_user_agent)
             FROM ",
            unflushed!(),
            " WHERE user_id = $1 AND device_id = $2",
        ))
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .bind(now_ts())
        .bind(ip)
        .bind(user_agent)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete_devices(
        &self,
        user_id: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let (user, devices, servers) = (user_id.to_owned(), devices.to_vec(), servers.to_vec());
        let news_at = |gone: &DeletedDevices| gone.at;
        self.change_with_stream(Stream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                lock_account(&mut tx, &user).await?;
                let found = sqlx::query_scalar(
                    "SELECT device_id FROM devices WHERE user_id = $1 AND device_id = ANY($2)
                     UNION SELECT device_id FROM device_keys
                      WHERE user_id = $1 AND device_id = ANY($2)",
                )
                .bind(user.as_str())
                .bind(super::strings(&devices))
                .fetch_all(&mut *tx)
                .await?;
                remove_devices(&mut tx, &user, &devices).await?;
                let gone = write_news_of_deleted(&mut tx, &user, found, &servers).await?;
                tx.commit().await?;
                Ok(gone)
            })
        })
        .await
    }

    async fn sign_out(
        &self,
        user_id: &UserId,
        how: &SignOut,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        let (user, how, servers) = (user_id.to_owned(), how.clone(), servers.to_vec());
        let news_at = |gone: &DeletedDevices| gone.at;
        self.change_with_stream(Stream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let keep = how.keep_device.as_deref().map(DeviceId::as_str);
                let mut tx = conn.begin().await?;
                lock_account(&mut tx, &user).await?;
                let found: Vec<String> = sqlx::query_scalar(
                    "SELECT device_id FROM devices
                     WHERE user_id = $1 AND device_id IS DISTINCT FROM $2",
                )
                .bind(user.as_str())
                .bind(keep)
                .fetch_all(&mut *tx)
                .await?;
                let devices: Vec<OwnedDeviceId> =
                    found.iter().map(|id| id.as_str().into()).collect();
                remove_devices(&mut tx, &user, &devices).await?;
                // Those without a device as well.
                sqlx::query(
                    "DELETE FROM access_tokens
                     WHERE user_id = $1 AND ($2::text IS NULL OR device_id IS DISTINCT FROM $2)",
                )
                .bind(user.as_str())
                .bind(keep)
                .execute(&mut *tx)
                .await?;
                if let Some(password) = &how.new_password {
                    write_password_hash(&mut *tx, &user, Some(&password.hash)).await?;
                    sqlx::query(
                        "DELETE FROM pushers WHERE user_id = $1 AND NOT COALESCE(
                             CASE WHEN pusher_device_id IS NULL THEN access_token = $3
                                  ELSE pusher_device_id = $2 END, FALSE)",
                    )
                    .bind(user.as_str())
                    .bind(keep)
                    .bind(&password.keep_token)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE users SET credential_version = credential_version + 1 WHERE user_id = $1",
                    )
                    .bind(user.as_str())
                    .execute(&mut *tx)
                    .await?;
                }
                let gone = write_news_of_deleted(&mut tx, &user, found, &servers).await?;
                tx.commit().await?;
                Ok(gone)
            })
        })
        .await
    }

    async fn create_access_token(&self, token: AccessToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let inserted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO access_tokens ({TOKEN_COLUMNS}) SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10 FROM users WHERE user_id = $2 AND NOT is_deactivated FOR SHARE"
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
        .execute(&self.pool)
        .await?;
        if inserted.rows_affected() == 0 {
            return Err(Error::AccountDeactivated);
        }
        Ok(())
    }

    async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>> {
        let row: Option<TokenRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TOKEN_COLUMNS} FROM access_tokens WHERE token = $1"
        )))
        .bind(token)
        .fetch_optional(&self.pool)
        .await?;
        row.map(AccessToken::try_from).transpose()
    }

    async fn delete_access_token(&self, token: &str) -> Result<()> {
        sqlx::query("DELETE FROM access_tokens WHERE token = $1")
            .bind(token)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn delete_device_tokens(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        let mut tx = self.begin().await?;
        let _ = delete_device_tokens(&mut tx, user_id, device_id).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn create_refresh_token(&self, token: RefreshToken) -> Result<()> {
        let (client, scope, legacy) = token.grant.columns();
        if scope.is_some_and(has_oauth_admin_scope) {
            return Err(Error::AdminGrantDenied);
        }
        let inserted = sqlx::query(
            "INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, expires_ts, next_token, oauth_client_id, oauth_scope, legacy_oauth)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9 FROM users WHERE user_id = $2 AND NOT is_deactivated FOR SHARE",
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
        .execute(&self.pool)
        .await?;
        if inserted.rows_affected() == 0 {
            return Err(Error::AccountDeactivated);
        }
        Ok(())
    }

    async fn get_refresh_token(&self, token: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT token, user_id, device_id, created_ts, expires_ts, next_token, oauth_client_id, oauth_scope, legacy_oauth FROM refresh_tokens WHERE token = $1",
        )
        .bind(token)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    async fn newest_of_refresh_line(&self, line: &str) -> Result<Option<RefreshToken>> {
        let row = sqlx::query(
            "SELECT token, user_id, device_id, created_ts, expires_ts, next_token, oauth_client_id, oauth_scope, legacy_oauth FROM refresh_tokens
             WHERE token COLLATE \"C\" > $1 AND token COLLATE \"C\" < $2 ORDER BY created_ts DESC LIMIT 1",
        )
        .bind(line)
        .bind(crate::end_of_refresh_line(line))
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| refresh_token(&r)).transpose()
    }

    async fn access_token_for_refresh_token(
        &self,
        refresh_token: &str,
    ) -> Result<Option<AccessToken>> {
        let row: Option<TokenRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TOKEN_COLUMNS} FROM access_tokens a
             WHERE refresh_token = $1 AND (expires_ts IS NULL OR expires_ts > $2) AND puppets_user_id IS NULL
               AND EXISTS (SELECT FROM refresh_tokens r WHERE r.token = a.refresh_token
                   AND r.user_id = a.user_id AND r.device_id = a.device_id
                   AND r.oauth_client_id IS NOT DISTINCT FROM a.oauth_client_id
                   AND r.oauth_scope IS NOT DISTINCT FROM a.oauth_scope AND r.legacy_oauth = a.legacy_oauth)
             ORDER BY created_ts DESC LIMIT 1"
        )))
        .bind(refresh_token)
        .bind(now_ts())
        .fetch_optional(&self.pool)
        .await?;
        row.map(AccessToken::try_from).transpose()
    }

    async fn revoke_refresh_token_predecessor(&self, refresh_token: &str) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(REVOKE_REFRESH_PREDECESSOR)
            .bind(refresh_token)
            .fetch_all(&self.pool)
            .await?)
    }

    async fn rotate_refresh_token(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
    ) -> Result<RefreshRotation> {
        self.rotate_device_tokens(source, new_access, new_refresh, access_lifetime_ms, None)
            .await
    }

    async fn rotate_admin_refresh_token(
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
}

fn refresh_token(r: &sqlx::postgres::PgRow) -> Result<RefreshToken> {
    Ok(RefreshToken {
        grant: TokenGrant::from_columns(
            r.get("oauth_client_id"),
            r.get("oauth_scope"),
            r.get("legacy_oauth"),
        )?,
        token: r.get("token"),
        user_id: OwnedUserId::try_from(r.get::<String, _>("user_id"))
            .map_err(|e| Error::Corrupt(e.to_string()))?,
        device_id: OwnedDeviceId::from(r.get::<String, _>("device_id")),
        created_ts: r.get("created_ts"),
        expires_ts: r.get("expires_ts"),
        next_token: r.get("next_token"),
    })
}

impl PostgresStore {
    async fn replace_device_session(
        &self,
        session: NewDeviceSession<'_>,
        oauth: Option<(&str, &str)>,
        credential_version: Option<i64>,
    ) -> Result<Vec<String>> {
        let mut tx = self.begin().await?;
        // Taking the account's write lock before reading its tokens orders competing
        // replacements even when both requests are the first to use this device ID.
        let Some(revoked) =
            delete_device_tokens(&mut tx, session.user_id, session.device_id).await?
        else {
            return Err(if credential_version.is_some() {
                Error::StalePasswordCredential
            } else {
                Error::AccountDeactivated
            });
        };
        issue_device_session(&mut tx, session, credential_version, oauth).await?;
        tx.commit().await?;
        Ok(revoked)
    }

    async fn rotate_device_tokens(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        admin_client: Option<&str>,
    ) -> Result<RefreshRotation> {
        let mut tx = self.begin().await?;
        let account: Option<(String, bool)> = sqlx::query_as(
            "SELECT u.user_id, u.is_deactivated FROM users u
             JOIN refresh_tokens r ON r.user_id = u.user_id
             WHERE r.token = $1 FOR NO KEY UPDATE OF u",
        )
        .bind(source)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((user, deactivated)) = account else {
            return Ok(RefreshRotation::Unknown);
        };
        // At READ COMMITTED this new statement sees revocations that finished while the
        // account lock was pending, even when the account has since been reactivated.
        let credential: Option<RotationSource> = sqlx::query_as(
            "SELECT r.device_id, r.expires_ts, successor.token AS successor, r.oauth_client_id, r.oauth_scope, r.legacy_oauth FROM refresh_tokens r
             LEFT JOIN refresh_tokens successor ON successor.token = r.next_token
                AND successor.user_id = r.user_id AND successor.device_id = r.device_id
                AND successor.token <> r.token
                AND successor.oauth_client_id IS NOT DISTINCT FROM r.oauth_client_id
                AND successor.oauth_scope IS NOT DISTINCT FROM r.oauth_scope AND successor.legacy_oauth = r.legacy_oauth
             WHERE r.token = $1 AND r.user_id = $2
               AND COALESCE($4 = ANY(string_to_array(r.oauth_scope, ' ')), FALSE) = ($3::text IS NOT NULL)
               AND ($3::text IS NULL OR (
                   r.oauth_client_id = $3 AND NOT r.legacy_oauth
                   AND (r.next_token IS NULL OR successor.token IS NOT NULL)
                   AND (successor.expires_ts IS NULL OR successor.expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000)
                   AND EXISTS (SELECT FROM users u JOIN devices d ON u.user_id = d.user_id
                       WHERE u.user_id = r.user_id AND d.device_id = r.device_id
                         AND u.is_admin AND NOT u.is_deactivated AND NOT u.is_locked AND NOT u.is_suspended)
               ))
             FOR UPDATE OF r",
        )
        .bind(source)
        .bind(&user)
        .bind(admin_client)
        .bind(OAUTH_ADMIN_SCOPE)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(RotationSource {
            device_id: device,
            expires_ts,
            successor,
            oauth_client_id,
            oauth_scope,
            legacy_oauth,
        }) = credential
        else {
            return Ok(RefreshRotation::Unknown);
        };
        if deactivated {
            return Err(Error::AccountDeactivated);
        }
        let now = now_ts();
        if expires_ts.is_some_and(|expires| expires <= now) {
            return Ok(RefreshRotation::Expired);
        }

        let revoked_access_tokens = sqlx::query_scalar(REVOKE_REFRESH_PREDECESSOR)
            .bind(source)
            .fetch_all(&mut *tx)
            .await?;
        let (refresh, access) = if let Some(successor) = successor {
            let access: Option<(String, Option<Ts>)> = sqlx::query_as(
                "SELECT token, expires_ts FROM access_tokens
                 WHERE refresh_token = $1 AND user_id = $2 AND device_id = $3
                   AND oauth_client_id IS NOT DISTINCT FROM $5 AND oauth_scope IS NOT DISTINCT FROM $6
                   AND legacy_oauth = $7
                   AND puppets_user_id IS NULL AND (expires_ts IS NULL OR expires_ts > $4)
                 ORDER BY created_ts DESC LIMIT 1",
            )
            .bind(&successor)
            .bind(&user)
            .bind(&device)
            .bind(now)
            .bind(&oauth_client_id)
            .bind(&oauth_scope)
            .bind(legacy_oauth)
            .fetch_optional(&mut *tx)
            .await?;
            (successor, access)
        } else {
            sqlx::query(
                "WITH successor AS (
                     INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, oauth_client_id, oauth_scope, legacy_oauth)
                     VALUES ($2, $3, $4, $5, $6, $7, $8) RETURNING token
                 )
                 UPDATE refresh_tokens SET next_token = successor.token
                 FROM successor WHERE refresh_tokens.token = $1",
            )
            .bind(source)
            .bind(new_refresh)
            .bind(&user)
            .bind(&device)
            .bind(now)
            .bind(&oauth_client_id)
            .bind(&oauth_scope)
            .bind(legacy_oauth)
            .execute(&mut *tx)
            .await?;
            (new_refresh.to_owned(), None)
        };
        let (access_token, access_expires_ts) = if let Some(access) = access {
            access
        } else {
            let expires = now.saturating_add(access_lifetime_ms);
            sqlx::query(
                "INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, refresh_token, oauth_client_id, oauth_scope, legacy_oauth)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            )
            .bind(new_access)
            .bind(&user)
            .bind(&device)
            .bind(now)
            .bind(expires)
            .bind(&refresh)
            .bind(&oauth_client_id)
            .bind(&oauth_scope)
            .bind(legacy_oauth)
            .execute(&mut *tx)
            .await?;
            (new_access.to_owned(), Some(expires))
        };
        let user_id = OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?;
        tx.commit().await?;
        Ok(RefreshRotation::Rotated(RotatedTokens {
            user_id,
            device_id: OwnedDeviceId::from(device),
            access_token,
            refresh_token: refresh,
            access_expires_ts,
            revoked_access_tokens,
        }))
    }
}
