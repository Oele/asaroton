//! Local accounts and the evidence consumed when registering them.

use std::borrow::Cow;

use ruma::{OwnedUserId, UserId};
use sqlx::SqliteConnection;

use super::SqliteStore;
use crate::account_rows::{USER_COLUMNS, UserRow};
use crate::types::RegisteredAccount;
use crate::{Error, NewUser, RegistrationEmail, Result, User, now_ts};

pub(super) async fn insert_user(conn: &mut SqliteConnection, user: NewUser) -> Result<User> {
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
    .fetch_optional(conn)
    .await?;
    row.ok_or(Error::AlreadyExists("user"))?.try_into()
}

async fn upgrade_guest(
    conn: &mut SqliteConnection,
    user: &UserId,
    password_hash: &str,
) -> Result<User> {
    let row: Option<UserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "UPDATE users SET is_guest = FALSE, password_hash = ?, credential_version = credential_version + 1
         WHERE user_id = ? AND is_guest AND NOT is_deactivated AND NOT is_locked RETURNING {USER_COLUMNS}"
    )))
    .bind(password_hash)
    .bind(user.as_str())
    .fetch_optional(conn)
    .await?;
    row.ok_or(Error::AlreadyExists("user"))?.try_into()
}

impl SqliteStore {
    pub async fn create_user(&self, user: NewUser) -> Result<User> {
        let mut conn = self.writer.acquire().await?;
        insert_user(&mut conn, user).await
    }

    pub async fn issue_registration_invitation(
        &self,
        digest: &str,
        lifetime_ms: i64,
    ) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let now: i64 =
            sqlx::query_scalar("SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER)")
                .fetch_one(&mut *tx)
                .await?;
        let expires = now
            .checked_add(lifetime_ms)
            .filter(|&ts| ts > now)
            .ok_or_else(|| {
                Error::Refused(
                    "Invitation lifetime must be positive and fit in a Unix millisecond timestamp."
                        .into(),
                )
            })?;
        sqlx::query("DELETE FROM registration_invitations WHERE expires_ts <= ?")
            .bind(now)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO registration_invitations (digest, expires_ts) VALUES (?, ?)")
            .bind(digest)
            .bind(expires)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn registration_invitation_valid(&self, digest: &str) -> Result<bool> {
        let mut conn = self.readers.acquire().await?;
        invitation_valid(&mut conn, digest).await
    }

    pub async fn create_user_with_invitation(
        &self,
        user: NewUser,
        digest: &str,
    ) -> Result<Option<User>> {
        self.create_user_with_registration_evidence(user, Some(digest), None, None)
            .await
    }

    pub async fn create_user_with_registration_evidence(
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

    /// Write the account and use up its registration evidence, or neither.
    pub(super) async fn store_registration(
        &self,
        account: RegisteredAccount<'_>,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let mut managed = None;
        let mut legacy = None;
        if let Some(evidence) = invitation {
            let (digest, claim) = evidence
                .split_once(':')
                .map_or((evidence, None), |(digest, claim)| (digest, Some(claim)));
            if crate::admin_registration::lite::locked(&mut tx, digest).await? {
                managed = Some((digest, claim));
            } else if claim.is_some() {
                return Ok(None);
            } else {
                legacy = Some(digest);
            }
        }
        if let Some(digest) = legacy
            && !invitation_valid(&mut tx, digest).await?
        {
            return Ok(None);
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
                 VALUES (?, ?, ?, CAST(round(unixepoch('subsec') * 1000) AS INTEGER))",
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
        // Repeat the deadline check after writing the account and its registration evidence.
        if let Some(digest) = legacy {
            let removed = sqlx::query(
                "DELETE FROM registration_invitations WHERE digest = ?
                 AND expires_ts > round(unixepoch('subsec') * 1000)",
            )
            .bind(digest)
            .execute(&mut *tx)
            .await?;
            if removed.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(None);
            }
        }
        if let Some((digest, claim)) = managed
            && !crate::admin_registration::lite::spend(&mut tx, digest, claim).await?
        {
            tx.rollback().await?;
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(user))
    }

    pub async fn get_email_password_credential(
        &self,
        address: &str,
    ) -> Result<Option<(OwnedUserId, String, i64)>> {
        let row: Option<(String, String, i64)> = sqlx::query_as(
            "SELECT u.user_id, u.password_hash, u.credential_version FROM user_threepids t
             JOIN users u USING (user_id) WHERE t.medium = 'email' AND t.address = ?
             AND u.password_hash IS NOT NULL",
        )
        .bind(address)
        .fetch_optional(&self.readers)
        .await?;
        row.map(|(owner, hash, version)| {
            let user = OwnedUserId::try_from(owner).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((user, hash, version))
        })
        .transpose()
    }
}

async fn invitation_valid(conn: &mut SqliteConnection, digest: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM registration_invitations
          WHERE digest = ? AND expires_ts > round(unixepoch('subsec') * 1000))",
    )
    .bind(digest)
    .fetch_one(conn)
    .await?)
}

async fn attach_registration_email(
    conn: &mut SqliteConnection,
    user: &UserId,
    email: RegistrationEmail<'_>,
) -> Result<()> {
    let (address, validated_at) = match email {
        RegistrationEmail::VerifiedAddress(address) => (Cow::Borrowed(address), None),
        RegistrationEmail::ClassicSession { sid, client_secret } => {
            let proof: Option<(String, i64)> = sqlx::query_as(
                "SELECT address, validated_at FROM threepid_sessions
                 WHERE sid = ? AND client_secret = ? AND purpose = 'registration' AND medium = 'email'
                 AND validated_at IS NOT NULL AND expires_ts > round(unixepoch('subsec') * 1000)",
            )
            .bind(sid)
            .bind(client_secret)
            .fetch_optional(&mut *conn)
            .await?;
            let (address, validated_at) = proof.ok_or(Error::InvalidRegistrationEmailProof)?;
            (Cow::Owned(address), Some(validated_at))
        }
    };
    if super::account_email::held_in_another_case(conn, &address).await? {
        return Err(Error::RegistrationEmailInUse);
    }
    let bound = sqlx::query(
        "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
         SELECT ?, 'email', ?, COALESCE(?, ts), ts
         FROM (SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER) AS ts) WHERE true
         ON CONFLICT (medium, address) DO NOTHING",
    )
    .bind(user.as_str())
    .bind(&*address)
    .bind(validated_at)
    .execute(&mut *conn)
    .await?;
    if bound.rows_affected() == 0 {
        return Err(Error::RegistrationEmailInUse);
    }
    sqlx::query("UPDATE users SET email_signup = 1 WHERE user_id = ?")
        .bind(user.as_str())
        .execute(&mut *conn)
        .await?;
    if let RegistrationEmail::ClassicSession { sid, .. } = email {
        let consumed = sqlx::query(
            "DELETE FROM threepid_sessions WHERE sid = ? AND expires_ts > round(unixepoch('subsec') * 1000)",
        )
        .bind(sid)
        .execute(conn)
        .await?;
        if consumed.rows_affected() == 0 {
            return Err(Error::InvalidRegistrationEmailProof);
        }
    }
    Ok(())
}
