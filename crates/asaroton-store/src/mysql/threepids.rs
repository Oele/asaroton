//! Verified account addresses and verification sessions.
use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};
use sqlx::{MySql, Transaction};

use super::{
    MySqlStore,
    account_email::{held_in_another_case, lock_email_address, lock_owned_mailboxes},
    accounts::lock_account_id,
    registration::{NOW_MS, database_time},
};
use crate::{
    Error, Result, ThreepidBinding, ThreepidConfirmation, ThreepidIssue, ThreepidPurpose,
    ThreepidSession, ThreepidStore, Ts, UserThreepid, account_rows::emails_same_but_for_case,
};

mod delivery;
mod sessions;
#[cfg(test)]
mod tests;

pub(crate) use delivery::Delivery;

#[derive(sqlx::FromRow)]
struct Proof {
    id: i64,
    medium: Vec<u8>,
    address: Vec<u8>,
    validated_at: Option<Ts>,
    expires_ts: Ts,
}

pub(super) enum Binding {
    Inserted,
    Existing(i64),
    /// It is on an account in another case.
    InAnotherCase,
}

pub(super) async fn insert_address(
    tx: &mut Transaction<'_, MySql>,
    user_pk: i64,
    medium: &[u8],
    address: &[u8],
    validated_at: Ts,
    added_at: Ts,
) -> Result<Binding> {
    if medium == b"email" {
        lock_email_address(tx, address).await?;
        if held_in_another_case(tx, address).await? {
            return Ok(Binding::InAnotherCase);
        }
    }
    let inserted = sqlx::query(
        "INSERT INTO user_threepids (user_pk,medium,address,validated_at,added_at) VALUES (?,?,?,?,?)",
    )
    .bind(user_pk)
    .bind(medium)
    .bind(address)
    .bind(validated_at)
    .bind(added_at)
    .execute(&mut **tx)
    .await;
    match inserted {
        Ok(_) => Ok(Binding::Inserted),
        Err(sqlx::Error::Database(err)) if err.is_unique_violation() => {
            let existing: Option<i64> = sqlx::query_scalar(
                "SELECT user_pk FROM user_threepids
                 WHERE medium_hash=UNHEX(SHA2(?,256)) AND address_hash=UNHEX(SHA2(?,256))
                   AND medium=? AND address=? FOR SHARE",
            )
            .bind(medium)
            .bind(address)
            .bind(medium)
            .bind(address)
            .fetch_optional(&mut **tx)
            .await?;
            existing
                .map(Binding::Existing)
                .ok_or_else(|| Error::Refused("third-party identifier digest collision".into()))
        }
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn remove_address(
    tx: &mut Transaction<'_, MySql>,
    user_pk: i64,
    medium: &[u8],
    address: &[u8],
) -> Result<bool> {
    if medium == b"email" {
        lock_email_address(tx, address).await?;
    }
    let removed = sqlx::query(
        "DELETE FROM user_threepids WHERE user_pk=? AND medium_hash=UNHEX(SHA2(?,256))
           AND address_hash=UNHEX(SHA2(?,256)) AND medium=? AND address=?",
    )
    .bind(user_pk)
    .bind(medium)
    .bind(address)
    .bind(medium)
    .bind(address)
    .execute(&mut **tx)
    .await?;
    Ok(removed.rows_affected() != 0)
}

#[retry_deadlocks]
#[async_trait]
impl ThreepidStore for MySqlStore {
    async fn threepid_owner(&self, medium: &str, address: &str) -> Result<Option<OwnedUserId>> {
        let medium = medium.as_bytes();
        let address = address.as_bytes();
        let owner: Option<String> = sqlx::query_scalar(
            "SELECT CONVERT(u.user_id USING utf8mb4)
             FROM user_threepids t JOIN users u ON u.id=t.user_pk
             WHERE t.medium_hash=UNHEX(SHA2(?,256)) AND t.address_hash=UNHEX(SHA2(?,256))
               AND t.medium=? AND t.address=?",
        )
        .bind(medium)
        .bind(address)
        .bind(medium)
        .bind(address)
        .fetch_optional(&self.pool)
        .await?;
        owner
            .map(OwnedUserId::try_from)
            .transpose()
            .map_err(|e| Error::Corrupt(e.to_string()))
    }

    async fn email_in_any_case(&self, address: &str) -> Result<Vec<(String, OwnedUserId)>> {
        let found = sqlx::query_as(
            "SELECT CONVERT(t.address USING utf8mb4),CONVERT(u.user_id USING utf8mb4)
             FROM user_threepids t JOIN users u ON u.id=t.user_pk WHERE t.medium=_binary'email'
             AND t.any_case_hash=UNHEX(SHA2(LOWER(CONVERT(? USING utf8mb4)),256))",
        )
        .bind(address.as_bytes())
        .fetch_all(&self.pool)
        .await?;
        emails_same_but_for_case(found, address)
    }

    async fn emails_on_several_accounts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM (
                 SELECT any_case_hash FROM user_threepids WHERE medium=_binary'email'
                 GROUP BY any_case_hash HAVING COUNT(DISTINCT user_pk)>1) shared",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    async fn user_threepids(&self, user: &UserId) -> Result<Vec<UserThreepid>> {
        let rows: Vec<(String, String, Ts, Ts)> = sqlx::query_as(
            "SELECT CONVERT(t.medium USING utf8mb4),CONVERT(t.address USING utf8mb4),t.validated_at,t.added_at
             FROM users u JOIN user_threepids t ON t.user_pk=u.id
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?",
        )
        .bind(user.as_str().as_bytes())
        .bind(user.as_str().as_bytes())
        .fetch_all(&self.pool)
        .await?;
        let mut addresses: Vec<_> = rows
            .into_iter()
            .map(|(medium, address, validated_at, added_at)| UserThreepid {
                user_id: user.to_owned(),
                medium,
                address,
                validated_at,
                added_at,
            })
            .collect();
        // Sort complete addresses, including suffixes beyond MySQL's BLOB sort prefix.
        addresses.sort_unstable_by(|a, b| {
            (a.added_at, &a.medium, &a.address).cmp(&(b.added_at, &b.medium, &b.address))
        });
        Ok(addresses)
    }

    async fn add_user_threepid(&self, t: UserThreepid) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let pk = lock_account_id(&mut tx, &t.user_id)
            .await?
            .ok_or(Error::NotFound("user"))?;
        let binding = insert_address(
            &mut tx,
            pk,
            t.medium.as_bytes(),
            t.address.as_bytes(),
            t.validated_at,
            t.added_at,
        )
        .await?;
        tx.commit().await?;
        Ok(matches!(binding, Binding::Inserted))
    }

    async fn bind_validated_threepid(
        &self,
        user: &UserId,
        sid: &str,
        secret: &str,
    ) -> Result<ThreepidBinding> {
        let mut tx = self.pool.begin().await?;
        let account: Option<(i64,bool,bool)> = sqlx::query_as(
            "SELECT id,is_deactivated,is_locked FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
        )
        .bind(user.as_str().as_bytes())
        .bind(user.as_str().as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let pk = match account {
            None | Some((_, true, _)) => return Err(Error::AccountDeactivated),
            Some((_, false, true)) => return Err(Error::AccountLocked),
            Some((id, false, false)) => id,
        };
        let proof = sqlx::query_as::<_,Proof>(
            "SELECT id,medium,address,validated_at,expires_ts FROM threepid_sessions
             WHERE sid_hash=UNHEX(SHA2(?,256)) AND sid=? AND client_secret=? AND purpose='add' FOR UPDATE",
        )
        .bind(sid.as_bytes())
        .bind(sid.as_bytes())
        .bind(secret.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(proof) = proof else {
            return Ok(ThreepidBinding::UnknownOrExpired);
        };
        let now = database_time(&mut tx).await?;
        if proof.expires_ts <= now {
            return Ok(ThreepidBinding::UnknownOrExpired);
        }
        let Some(validated) = proof.validated_at else {
            return Ok(ThreepidBinding::Unconfirmed);
        };
        let bound =
            insert_address(&mut tx, pk, &proof.medium, &proof.address, validated, now).await?;
        match bound {
            Binding::Existing(owner) if owner != pk => return Ok(ThreepidBinding::InUse),
            Binding::InAnotherCase => return Ok(ThreepidBinding::InUse),
            Binding::Inserted | Binding::Existing(_) => {}
        }
        // Waiting for the mailbox lock or uniqueness check can cross the deadline.
        let consumed = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM threepid_sessions WHERE id=? AND expires_ts>({NOW_MS})"
        )))
        .bind(proof.id)
        .execute(&mut *tx)
        .await?;
        if consumed.rows_affected() == 0 {
            return Ok(ThreepidBinding::UnknownOrExpired);
        }
        tx.commit().await?;
        Ok(ThreepidBinding::Bound)
    }

    async fn delete_user_threepid(
        &self,
        user: &UserId,
        medium: &str,
        address: &str,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(pk) = lock_account_id(&mut tx, user).await? else {
            return Ok(false);
        };
        let removed = remove_address(&mut tx, pk, medium.as_bytes(), address.as_bytes()).await?;
        tx.commit().await?;
        Ok(removed)
    }

    async fn delete_legacy_email_alias(&self, user: &UserId, lower_address: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(pk) = lock_account_id(&mut tx, user).await? else {
            return Ok(false);
        };
        let signup: Option<i64> =
            sqlx::query_scalar("SELECT user_pk FROM registration_email_signups WHERE user_pk=?")
                .bind(pk)
                .fetch_optional(&mut *tx)
                .await?;
        if signup.is_some() {
            return Ok(false);
        }
        let removed = remove_address(&mut tx, pk, b"email", lower_address.as_bytes()).await?;
        tx.commit().await?;
        Ok(removed)
    }

    async fn delete_user_threepids(&self, user: &UserId) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if let Some(pk) = lock_account_id(&mut tx, user).await? {
            lock_owned_mailboxes(&mut tx, pk).await?;
            sqlx::query("DELETE FROM user_threepids WHERE user_pk=?")
                .bind(pk)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn threepid_session_for_purpose(
        &self,
        client_secret: &str,
        medium: &str,
        address: &str,
        purpose: ThreepidPurpose,
    ) -> Result<Option<ThreepidSession>> {
        sessions::for_scope(self, client_secret, medium, address, purpose).await
    }

    async fn threepid_session(&self, sid: &str) -> Result<Option<ThreepidSession>> {
        sessions::for_sid(self, sid).await
    }

    async fn put_threepid_session(
        &self,
        session: ThreepidSession,
        min_resend_ms: i64,
    ) -> Result<ThreepidIssue> {
        sessions::put(self, session, min_resend_ms).await
    }

    async fn confirm_threepid_session(
        &self,
        sid: &str,
        secret: &str,
        token_hash: &str,
        max_failures: i32,
    ) -> Result<ThreepidConfirmation> {
        sessions::confirm(self, sid, secret, token_hash, max_failures).await
    }

    async fn delete_threepid_session(&self, sid: &str) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE sid_hash=UNHEX(SHA2(?,256)) AND sid=?")
            .bind(sid.as_bytes())
            .bind(sid.as_bytes())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn purge_expired_threepid_sessions(&self, now: Ts) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE expires_ts<=?")
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
