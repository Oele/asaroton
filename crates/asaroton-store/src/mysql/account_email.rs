//! Verified account mailboxes and single-use recovery proofs.

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedServerName, OwnedUserId, UserId};
use sqlx::{MySql, Transaction};

use super::{
    MySqlStore,
    threepids::{Binding, insert_address, remove_address},
};
use crate::{AccountEmailStore, EmailResetResult, Error, Result, Ts, now_ts};

mod recovery;
#[cfg(test)]
mod tests;

pub(super) async fn lock_email_address(
    tx: &mut Transaction<'_, MySql>,
    address: &[u8],
) -> Result<()> {
    sqlx::query(
        "INSERT INTO email_address_locks (address_hash) VALUES (UNHEX(SHA2(?,256)))
         ON DUPLICATE KEY UPDATE address_hash=email_address_locks.address_hash",
    )
    .bind(address.to_ascii_lowercase())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether an account has this address in another case. The caller has the lock on it, and has read
/// nothing before that but with a lock: so this sees all that was written under that one. It takes
/// none itself, as that would keep others from adding the addresses beside this one.
pub(super) async fn held_in_another_case(
    tx: &mut Transaction<'_, MySql>,
    address: &[u8],
) -> Result<bool> {
    let found: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT address FROM user_threepids WHERE medium=_binary'email'
         AND any_case_hash=UNHEX(SHA2(LOWER(CONVERT(? USING utf8mb4)),256))",
    )
    .bind(address)
    .fetch_all(&mut **tx)
    .await?;
    Ok((found.iter()).any(|other| other != address && other.eq_ignore_ascii_case(address)))
}

pub(super) async fn lock_owned_mailboxes(
    tx: &mut Transaction<'_, MySql>,
    user_pk: i64,
) -> Result<()> {
    // All ownership writers lock the account first. Acquire mailbox locks in
    // full byte order of what is locked, including beyond the MySQL BLOB sort prefix.
    let mut addresses: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT address FROM user_threepids WHERE user_pk=? AND medium=_binary'email'",
    )
    .bind(user_pk)
    .fetch_all(&mut **tx)
    .await?;
    addresses.sort_unstable_by_key(|address| address.to_ascii_lowercase());
    for address in addresses {
        lock_email_address(tx, &address).await?;
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct ActiveAccount {
    id: i64,
    credential_version: i64,
    is_suspended: bool,
}

async fn lock_active(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
) -> Result<Option<ActiveAccount>> {
    let user = user.as_str().as_bytes();
    Ok(sqlx::query_as(
        "SELECT id,credential_version,is_suspended FROM users
         WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND NOT is_deactivated AND NOT is_locked
         FOR UPDATE",
    )
    .bind(user)
    .bind(user)
    .fetch_optional(&mut **tx)
    .await?)
}

fn stored_user(id: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

// Call after taking the mailbox lock and before opening a consistent read
// snapshot. Recheck the full mailbox and medium before touching its owner.
async fn mailbox_owner(tx: &mut Transaction<'_, MySql>, address: &[u8]) -> Result<Option<i64>> {
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT user_pk, medium=_binary'email' AND address=? FROM user_threepids
         WHERE medium_hash=UNHEX(SHA2('email',256)) AND address_hash=UNHEX(SHA2(?,256))",
    )
    .bind(address)
    .bind(address)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some((_, false)) => Err(Error::Refused(
            "third-party identifier digest collision".into(),
        )),
        Some((owner, true)) => Ok(Some(owner)),
        None => Ok(None),
    }
}

async fn issue(
    tx: &mut Transaction<'_, MySql>,
    account: &ActiveAccount,
    address: &[u8],
    digest: &str,
    expires_ts: Ts,
    reset: bool,
) -> Result<()> {
    // Single reset per user; a verification replaces only that user's proof for
    // the same exact mailbox. A digest already owned elsewhere rejects the write.
    let (purpose, previous): (&str, Option<i64>) = if reset {
        let id = sqlx::query_scalar(
            "SELECT id FROM account_email_proofs WHERE user_pk=? AND reset_marker=1",
        )
        .bind(account.id)
        .fetch_optional(&mut **tx)
        .await?;
        ("reset", id)
    } else {
        let id = sqlx::query_scalar(
            "SELECT id FROM account_email_proofs WHERE user_pk=? AND purpose='verify'
             AND address_hash=UNHEX(SHA2(?,256)) AND address=?",
        )
        .bind(account.id)
        .bind(address)
        .bind(address)
        .fetch_optional(&mut **tx)
        .await?;
        ("verify", id)
    };
    if let Some(id) = previous {
        sqlx::query(
            "UPDATE account_email_proofs SET address=?,digest=?,credential_version=?,
             expires_ts=?,claimed=FALSE WHERE id=?",
        )
        .bind(address)
        .bind(digest.as_bytes())
        .bind(account.credential_version)
        .bind(expires_ts)
        .bind(id)
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            "INSERT INTO account_email_proofs
             (user_pk,purpose,address,digest,credential_version,expires_ts) VALUES (?,?,?,?,?,?)",
        )
        .bind(account.id)
        .bind(purpose.as_bytes())
        .bind(address)
        .bind(digest.as_bytes())
        .bind(account.credential_version)
        .bind(expires_ts)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

#[retry_deadlocks]
#[async_trait]
impl AccountEmailStore for MySqlStore {
    async fn active_credential_version(&self, user: &UserId) -> Result<Option<i64>> {
        let user = user.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT credential_version FROM users
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
               AND NOT is_deactivated AND NOT is_locked",
        )
        .bind(user)
        .bind(user)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn verified_email_addresses(&self, user: &UserId) -> Result<Vec<String>> {
        let user = user.as_str().as_bytes();
        let mut rows: Vec<String> = sqlx::query_scalar(
            "SELECT CONVERT(t.address USING utf8mb4) FROM user_threepids t
             JOIN users u ON u.id=t.user_pk
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=? AND t.medium=_binary'email'
             AND NOT u.is_deactivated AND NOT u.is_locked",
        )
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        rows.sort_unstable();
        Ok(rows)
    }

    async fn verified_email_owner(&self, address: &str) -> Result<Option<OwnedUserId>> {
        let address = address.as_bytes();
        sqlx::query_scalar(
            "SELECT CONVERT(u.user_id USING utf8mb4) FROM user_threepids t
             JOIN users u ON u.id=t.user_pk
             WHERE t.medium_hash=UNHEX(SHA2('email',256)) AND t.medium=_binary'email'
             AND t.address_hash=UNHEX(SHA2(?,256)) AND t.address=?
             AND NOT u.is_deactivated AND NOT u.is_locked",
        )
        .bind(address)
        .bind(address)
        .fetch_optional(&self.pool)
        .await?
        .map(stored_user)
        .transpose()
    }

    async fn put_email_verification(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        expires_ts: Ts,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, user).await? else {
            return Ok(false);
        };
        let address = address.as_bytes();
        lock_email_address(&mut tx, address).await?;
        if expires_ts <= now_ts()
            || mailbox_owner(&mut tx, address).await?.is_some()
            || held_in_another_case(&mut tx, address).await?
        {
            return Ok(false);
        }
        issue(&mut tx, &account, address, digest, expires_ts, false).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn confirm_email_address(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        now: Ts,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, user).await? else {
            return Ok(false);
        };
        let address = address.as_bytes();
        lock_email_address(&mut tx, address).await?;
        let expiry: Option<Ts> = sqlx::query_scalar(
            "SELECT expires_ts FROM account_email_proofs WHERE user_pk=? AND purpose='verify'
             AND digest_hash=UNHEX(SHA2(?,256)) AND digest=? AND address=?
             AND credential_version=? FOR UPDATE",
        )
        .bind(account.id)
        .bind(digest.as_bytes())
        .bind(digest.as_bytes())
        .bind(address)
        .bind(account.credential_version)
        .fetch_optional(&mut *tx)
        .await?;
        let now = now.max(now_ts());
        let Some(expiry) = expiry.filter(|e| *e > now) else {
            return Ok(false);
        };
        let bound = insert_address(&mut tx, account.id, b"email", address, now, now).await?;
        if !matches!(bound, Binding::Inserted) || expiry <= now_ts() {
            return Ok(false);
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn remove_email_address(&self, user: &UserId, address: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, user).await? else {
            return Ok(());
        };
        if account.is_suspended {
            return Err(Error::Refused(
                "You cannot remove an email address while your account is suspended.".into(),
            ));
        }
        let address = address.as_bytes();
        remove_address(&mut tx, account.id, b"email", address).await?;
        sqlx::query(
            "DELETE FROM account_email_proofs WHERE user_pk=?
             AND address_hash=UNHEX(SHA2(?,256)) AND address=?",
        )
        .bind(account.id)
        .bind(address)
        .bind(address)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn put_email_reset(&self, address: &str, digest: &str, expires_ts: Ts) -> Result<bool> {
        let Some(candidate) = self.verified_email_owner(address).await? else {
            return Ok(false);
        };
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, &candidate).await? else {
            return Ok(false);
        };
        let address = address.as_bytes();
        lock_email_address(&mut tx, address).await?;
        if expires_ts <= now_ts() || mailbox_owner(&mut tx, address).await? != Some(account.id) {
            return Ok(false);
        }
        issue(&mut tx, &account, address, digest, expires_ts, true).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn claim_email_reset(&self, digest: &str, now: Ts) -> Result<Option<OwnedUserId>> {
        let digest = digest.as_bytes();
        let candidate = sqlx::query_scalar(
            "SELECT CONVERT(u.user_id USING utf8mb4) FROM account_email_proofs p
             JOIN users u ON u.id=p.user_pk
             WHERE p.digest_hash=UNHEX(SHA2(?,256)) AND p.digest=? AND p.purpose='reset'",
        )
        .bind(digest)
        .bind(digest)
        .fetch_optional(&self.pool)
        .await?
        .map(stored_user)
        .transpose()?;
        let Some(user) = candidate else {
            return Ok(None);
        };
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, &user).await? else {
            return Ok(None);
        };
        let Some((id, _)) = recovery::live_proof(&mut tx, &account, digest, false, now).await?
        else {
            return Ok(None);
        };
        sqlx::query("UPDATE account_email_proofs SET claimed=TRUE WHERE id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(user))
    }

    async fn finish_email_reset(
        &self,
        user: &UserId,
        digest: &str,
        hash: &str,
        now: Ts,
        servers: &[OwnedServerName],
    ) -> Result<Option<EmailResetResult>> {
        let mut tx = self.pool.begin().await?;
        let Some(account) = lock_active(&mut tx, user).await? else {
            return Ok(None);
        };
        let Some((_, expiry)) =
            recovery::live_proof(&mut tx, &account, digest.as_bytes(), true, now).await?
        else {
            return Ok(None);
        };
        let result = recovery::change_password(&mut tx, &account, user, hash, servers).await?;
        if expiry <= now_ts() {
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(result))
    }
}
