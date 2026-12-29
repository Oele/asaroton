//! Registration evidence is committed or rolled back together with the new account.
use std::borrow::Cow;

use ruma::OwnedUserId;
use sqlx::{MySql, MySqlConnection, Transaction};

use super::{
    MySqlStore,
    accounts::{insert_user_with_pk, upgrade_guest},
};
use crate::types::RegisteredAccount;
use crate::{Error, NewUser, RegistrationEmail, Result, User};

pub(super) const NOW_MS: &str = "TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(3)) DIV 1000";

pub(super) async fn database_time(conn: &mut MySqlConnection) -> Result<i64> {
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {NOW_MS}")))
            .fetch_one(conn)
            .await?,
    )
}

/// The session writer has locked the user and validated the password revision.
/// Read the current mailbox ownership under that same transaction.
pub(super) async fn check_email_binding(
    tx: &mut Transaction<'_, MySql>,
    user_pk: i64,
    address: &str,
) -> Result<()> {
    let owner: Option<i64> = sqlx::query_scalar(
        "SELECT user_pk FROM user_threepids WHERE medium_hash=UNHEX(SHA2('email',256)) AND medium='email'
         AND address_hash=UNHEX(SHA2(?,256)) AND address=? FOR SHARE",
    )
    .bind(address.as_bytes())
    .bind(address.as_bytes())
    .fetch_optional(&mut **tx)
    .await?;
    if owner != Some(user_pk) {
        return Err(Error::StalePasswordCredential);
    }
    Ok(())
}

impl MySqlStore {
    pub async fn issue_registration_invitation(
        &self,
        digest: &str,
        lifetime_ms: i64,
    ) -> Result<()> {
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return Err(Error::Refused("invalid invitation digest".to_owned()));
        }
        let mut conn = self.pool.acquire().await?;
        let now = database_time(&mut conn).await?;
        let expires = now
            .checked_add(lifetime_ms)
            .filter(|&time| time > now)
            .ok_or_else(|| {
                Error::Refused(
                    "Invitation lifetime must be positive and fit in a Unix millisecond timestamp."
                        .into(),
                )
            })?;
        // Expired rows are already unredeemable. Autocommit the sweep so its
        // range locks never block another issuer's insertion in the same gap.
        sqlx::query("DELETE FROM registration_invitations WHERE expires_ts<=?")
            .bind(now)
            .execute(&mut *conn)
            .await?;
        sqlx::query("INSERT INTO registration_invitations (digest,expires_ts) VALUES (?,?)")
            .bind(digest.as_bytes())
            .bind(expires)
            .execute(&mut *conn)
            .await?;
        Ok(())
    }

    pub async fn registration_invitation_valid(&self, digest: &str) -> Result<bool> {
        let sql = format!(
            "SELECT EXISTS(SELECT 1 FROM registration_invitations WHERE digest=? AND expires_ts>({NOW_MS}))"
        );
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(digest.as_bytes())
            .fetch_one(&self.pool)
            .await?)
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
        let mut tx = self.pool.begin().await?;
        let mut managed = None;
        let mut legacy = None;
        if let Some(evidence) = invitation {
            let (digest, claim) = evidence
                .split_once(':')
                .map_or((evidence, None), |(digest, claim)| (digest, Some(claim)));
            if crate::admin_registration::my::locked(&mut tx, digest).await? {
                managed = Some((digest, claim));
            } else if claim.is_some() {
                return Ok(None);
            } else {
                legacy = Some(digest);
            }
        }
        if let Some(digest) = legacy {
            let deadline: Option<i64> = sqlx::query_scalar(
                "SELECT expires_ts FROM registration_invitations WHERE digest=? FOR UPDATE",
            )
            .bind(digest.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
            // MySQL's statement clock can predate the wait for this row lock.
            let now = database_time(&mut tx).await?;
            if deadline.is_none_or(|time| time <= now) {
                return Ok(None);
            }
        }
        let (pk, user) = match account {
            RegisteredAccount::New(user) => insert_user_with_pk(&mut tx, user).await?,
            RegisteredAccount::Guest {
                user_id,
                password_hash,
            } => upgrade_guest(&mut tx, user_id, password_hash).await?,
        };
        if let Some((version, url)) = terms {
            let sql = format!(
                "INSERT INTO registration_terms_acceptances (user_pk,version,url,accepted_ts) VALUES (?,?,?,{NOW_MS})"
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(pk)
                .bind(version)
                .bind(url)
                .execute(&mut *tx)
                .await?;
        }
        if let Some(email) = email {
            attach_email(&mut tx, pk, email).await?;
        }
        if let Some(digest) = legacy {
            let sql = format!(
                "DELETE FROM registration_invitations WHERE digest=? AND expires_ts>({NOW_MS})"
            );
            let consumed = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(digest.as_bytes())
                .execute(&mut *tx)
                .await?;
            if consumed.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(None);
            }
        }
        if let Some((digest, claim)) = managed
            && !crate::admin_registration::my::spend(&mut tx, digest, claim).await?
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
            "SELECT CONVERT(u.user_id USING utf8mb4),u.password_hash,u.credential_version FROM user_threepids t
             JOIN users u ON u.id=t.user_pk WHERE t.medium_hash=UNHEX(SHA2('email',256)) AND t.medium='email'
             AND t.address_hash=UNHEX(SHA2(?,256)) AND t.address=? AND u.password_hash IS NOT NULL",
        )
        .bind(address.as_bytes())
        .bind(address.as_bytes())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(owner, hash, version)| {
            let user =
                OwnedUserId::try_from(owner).map_err(|err| Error::Corrupt(err.to_string()))?;
            Ok((user, hash, version))
        })
        .transpose()
    }
}

async fn attach_email(
    tx: &mut Transaction<'_, MySql>,
    pk: i64,
    email: RegistrationEmail<'_>,
) -> Result<()> {
    let (address, proof) = match email {
        RegistrationEmail::VerifiedAddress(address) => (Cow::Borrowed(address.as_bytes()), None),
        RegistrationEmail::ClassicSession { sid, client_secret } => {
            let session: Option<(i64, Vec<u8>, i64, i64)> = sqlx::query_as(
                "SELECT id,address,validated_at,expires_ts FROM threepid_sessions
                 WHERE sid_hash=UNHEX(SHA2(?,256)) AND sid=? AND client_secret=?
                 AND medium='email' AND purpose='registration' AND validated_at IS NOT NULL FOR UPDATE",
            )
            .bind(sid.as_bytes())
            .bind(sid.as_bytes())
            .bind(client_secret.as_bytes())
            .fetch_optional(&mut **tx)
            .await?;
            let (id, address, validated, expires) =
                session.ok_or(Error::InvalidRegistrationEmailProof)?;
            if expires <= database_time(tx).await? {
                return Err(Error::InvalidRegistrationEmailProof);
            }
            (Cow::Owned(address), Some((id, validated)))
        }
    };
    super::account_email::lock_email_address(tx, &address).await?;
    if super::account_email::held_in_another_case(tx, &address).await? {
        return Err(Error::RegistrationEmailInUse);
    }
    let now = database_time(tx).await?;
    let result = sqlx::query(
        "INSERT INTO user_threepids (user_pk,medium,address,validated_at,added_at) VALUES (?,'email',?,?,?)",
    )
    .bind(pk)
    .bind(&*address)
    .bind(proof.map_or(now, |(_, ts)| ts))
    .bind(now)
    .execute(&mut **tx)
    .await;
    if let Err(err) = result {
        if err
            .as_database_error()
            .is_some_and(sqlx::error::DatabaseError::is_unique_violation)
        {
            let exact: Option<bool> = sqlx::query_scalar(
                "SELECT medium='email' AND address=? FROM user_threepids
                WHERE medium_hash=UNHEX(SHA2('email',256)) AND address_hash=UNHEX(SHA2(?,256)) FOR SHARE",
            )
            .bind(&*address)
            .bind(&*address)
            .fetch_optional(&mut **tx)
            .await?;
            match exact {
                Some(true) => return Err(Error::RegistrationEmailInUse),
                Some(false) => {
                    return Err(Error::Refused(
                        "third-party identifier digest collision".into(),
                    ));
                }
                None => (),
            }
        }
        return Err(err.into());
    }
    sqlx::query("INSERT INTO registration_email_signups (user_pk) VALUES (?)")
        .bind(pk)
        .execute(&mut **tx)
        .await?;
    if let Some((id, _)) = proof {
        let sql = format!("DELETE FROM threepid_sessions WHERE id=? AND expires_ts>({NOW_MS})");
        let consumed = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        if consumed.rows_affected() == 0 {
            return Err(Error::InvalidRegistrationEmailProof);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
