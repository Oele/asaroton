//! Account email proofs. Mutations lock the account before touching its proofs, addresses
//! or devices. A verification request and an address attachment also serialize on the
//! mailbox in whatever case, which may have no ownership row yet.

use async_trait::async_trait;
use ruma::{OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use sqlx::{Connection, PgConnection};

use super::{
    PostgresStore,
    e2ee::{delete_key_signatures, write_key_news},
    users::lock_active_version,
};
use crate::{AccountEmailStore, EmailResetResult, Error, KeyNews, Result, SyncStream, Ts, now_ts};

pub(super) async fn lock_email_address(conn: &mut PgConnection, address: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('account_email:' || $1, 0))")
        .bind(address.to_ascii_lowercase())
        .execute(conn)
        .await?;
    Ok(())
}

/// Whether an account has this address in another case. The caller has the lock on it.
pub(super) async fn held_in_another_case(conn: &mut PgConnection, address: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM user_threepids WHERE medium = 'email'
                           AND lower(address COLLATE \"C\") = $1 AND address <> $2)",
    )
    .bind(address.to_ascii_lowercase())
    .bind(address)
    .fetch_one(conn)
    .await?)
}

pub(super) async fn lock_owned_mailboxes(conn: &mut PgConnection, user: &UserId) -> Result<()> {
    // Bulk removals take mailbox locks in address order after locking the account.
    let addresses: Vec<String> = sqlx::query_scalar(
        "SELECT address FROM user_threepids WHERE user_id = $1 AND medium = 'email'
          ORDER BY lower(address COLLATE \"C\")",
    )
    .bind(user.as_str())
    .fetch_all(&mut *conn)
    .await?;
    for address in addresses {
        lock_email_address(conn, &address).await?;
    }
    Ok(())
}

// The caller holds the account lock. All classic and OAuth address removals take that
// lock too, so ownership and version remain stable through the proof transition.
async fn live_reset_expiry(
    conn: &mut PgConnection,
    user: &UserId,
    digest: &str,
    version: i64,
    claimed: bool,
    now: Ts,
) -> Result<Option<Ts>> {
    let expiry: Option<Ts> = sqlx::query_scalar(
        "SELECT p.expires_ts FROM account_email_proofs p
         JOIN user_threepids t ON t.user_id = p.user_id AND t.medium = 'email' AND t.address = p.address
         WHERE p.purpose = 'reset' AND p.user_id = $1 AND p.digest = $2
           AND p.credential_version = $3 AND p.claimed = $4 FOR UPDATE OF p",
    )
    .bind(user.as_str())
    .bind(digest)
    .bind(version)
    .bind(claimed)
    .fetch_optional(conn)
    .await?;
    Ok(expiry.filter(|expires| *expires > now.max(now_ts())))
}

fn stored_user(id: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

#[async_trait]
impl AccountEmailStore for PostgresStore {
    async fn active_credential_version(&self, user: &UserId) -> Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT credential_version FROM users WHERE user_id = $1
             AND NOT is_deactivated AND NOT is_locked",
        )
        .bind(user.as_str())
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn verified_email_addresses(&self, user: &UserId) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT t.address FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.user_id = $1 AND t.medium = 'email' AND NOT u.is_deactivated AND NOT u.is_locked
             ORDER BY t.address",
        )
        .bind(user.as_str())
        .fetch_all(&self.pool)
        .await?)
    }

    async fn verified_email_owner(&self, address: &str) -> Result<Option<OwnedUserId>> {
        sqlx::query_scalar(
            "SELECT u.user_id FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.medium = 'email' AND t.address = $1 AND NOT u.is_deactivated AND NOT u.is_locked",
        )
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
        let mut tx = self.begin().await?;
        let Some(version) = lock_active_version(&mut tx, user).await? else {
            return Ok(false);
        };
        lock_email_address(&mut tx, address).await?;
        if expires_ts <= now_ts() || held_in_another_case(&mut tx, address).await? {
            return Ok(false);
        }
        let issued = sqlx::query(
            "INSERT INTO account_email_proofs (purpose, user_id, address, digest, credential_version, expires_ts)
             SELECT 'verify', $1, $2, $3, $4, $5
             WHERE NOT EXISTS (SELECT FROM user_threepids WHERE medium = 'email' AND address = $2)
             ON CONFLICT (user_id, address, purpose) DO UPDATE SET
                 digest = EXCLUDED.digest, credential_version = EXCLUDED.credential_version,
                 expires_ts = EXCLUDED.expires_ts",
        )
        .bind(user.as_str())
        .bind(address)
        .bind(digest)
        .bind(version)
        .bind(expires_ts)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(issued.rows_affected() == 1)
    }

    async fn confirm_email_address(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        now: Ts,
    ) -> Result<bool> {
        let mut tx = self.begin().await?;
        let Some(version) = lock_active_version(&mut tx, user).await? else {
            return Ok(false);
        };
        lock_email_address(&mut tx, address).await?;
        let expiry: Option<Ts> = sqlx::query_scalar(
            "SELECT expires_ts FROM account_email_proofs WHERE purpose = 'verify'
             AND user_id = $1 AND address = $2 AND digest = $3 AND credential_version = $4 FOR UPDATE",
        )
        .bind(user.as_str())
        .bind(address)
        .bind(digest)
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?;
        let now = now.max(now_ts());
        let Some(expiry) = expiry.filter(|expiry| *expiry > now) else {
            return Ok(false);
        };
        if held_in_another_case(&mut tx, address).await? {
            return Ok(false);
        }
        // The ownership trigger removes every competing verification for this mailbox,
        // including this proof. A failed insert leaves the original owner untouched.
        let bound = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES ($1, 'email', $2, $3, $3) ON CONFLICT (medium, address) DO NOTHING",
        )
        .bind(user.as_str())
        .bind(address)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if bound.rows_affected() == 0 || expiry <= now_ts() {
            return Ok(false);
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn remove_email_address(&self, user: &UserId, address: &str) -> Result<()> {
        let mut tx = self.begin().await?;
        // Serialize the suspension decision with changes to the account and its contacts.
        let suspended: Option<bool> = sqlx::query_scalar(
            "SELECT is_suspended FROM users WHERE user_id = $1
             AND NOT is_deactivated AND NOT is_locked FOR NO KEY UPDATE",
        )
        .bind(user.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(suspended) = suspended {
            if suspended {
                return Err(Error::Refused(
                    "You cannot remove an email address while your account is suspended.".into(),
                ));
            }
            lock_email_address(&mut tx, address).await?;
            sqlx::query(
                "DELETE FROM user_threepids WHERE user_id = $1 AND medium = 'email' AND address = $2",
            )
            .bind(user.as_str())
            .bind(address)
            .execute(&mut *tx)
            .await?;
            // A user can also cancel a pending verification for an unbound address.
            sqlx::query("DELETE FROM account_email_proofs WHERE user_id = $1 AND address = $2")
                .bind(user.as_str())
                .bind(address)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn put_email_reset(&self, address: &str, digest: &str, expires_ts: Ts) -> Result<bool> {
        let Some(user) = self.verified_email_owner(address).await? else {
            return Ok(false);
        };
        let mut tx = self.begin().await?;
        let Some(version) = lock_active_version(&mut tx, &user).await? else {
            return Ok(false);
        };
        lock_email_address(&mut tx, address).await?;
        if expires_ts <= now_ts() {
            return Ok(false);
        }
        // Ownership may have changed while waiting for the account lock.
        let issued = sqlx::query(
            "INSERT INTO account_email_proofs (purpose, user_id, address, digest, credential_version, expires_ts)
             SELECT 'reset', user_id, address, $3, $4, $5 FROM user_threepids
             WHERE user_id = $1 AND medium = 'email' AND address = $2
             ON CONFLICT (user_id) WHERE purpose = 'reset' DO UPDATE SET
                 address = EXCLUDED.address, digest = EXCLUDED.digest, claimed = FALSE,
                 credential_version = EXCLUDED.credential_version, expires_ts = EXCLUDED.expires_ts",
        )
        .bind(user.as_str())
        .bind(address)
        .bind(digest)
        .bind(version)
        .bind(expires_ts)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(issued.rows_affected() == 1)
    }

    async fn claim_email_reset(&self, digest: &str, now: Ts) -> Result<Option<OwnedUserId>> {
        let mut tx = self.begin().await?;
        let candidate: Option<String> = sqlx::query_scalar(
            "SELECT user_id FROM account_email_proofs WHERE digest = $1 AND purpose = 'reset'",
        )
        .bind(digest)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(user) = candidate.map(stored_user).transpose()? else {
            return Ok(None);
        };
        let Some(version) = lock_active_version(&mut tx, &user).await? else {
            return Ok(None);
        };
        if live_reset_expiry(&mut tx, &user, digest, version, false, now)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        sqlx::query("UPDATE account_email_proofs SET claimed = TRUE WHERE digest = $1")
            .bind(digest)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(user))
    }

    async fn finish_email_reset(
        &self,
        user: &UserId,
        digest: &str,
        new_password_hash: &str,
        now: Ts,
        servers: &[OwnedServerName],
    ) -> Result<Option<EmailResetResult>> {
        let (user, digest, hash) = (
            user.to_owned(),
            digest.to_owned(),
            new_password_hash.to_owned(),
        );
        let servers = servers.to_vec();
        let news_at = |reset: &Option<EmailResetResult>| reset.as_ref()?.at;
        self.change_with_stream(SyncStream::DeviceLists, news_at, move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;
                let result = reset_password(&mut tx, &user, &digest, &hash, now, &servers).await?;
                if result.is_some() {
                    tx.commit().await?;
                }
                Ok(result)
            })
        })
        .await
    }
}

/// The caller commits, unless the code turned out not to be good any more.
async fn reset_password(
    conn: &mut PgConnection,
    user: &UserId,
    digest: &str,
    new_password_hash: &str,
    now: Ts,
    servers: &[OwnedServerName],
) -> Result<Option<EmailResetResult>> {
    let Some(version) = lock_active_version(&mut *conn, user).await? else {
        return Ok(None);
    };
    let Some(expiry) = live_reset_expiry(&mut *conn, user, digest, version, true, now).await?
    else {
        return Ok(None);
    };
    // The version change invalidates every proof, including the claim in this transaction.
    sqlx::query(
        "UPDATE users SET password_hash = $2, credential_version = credential_version + 1
         WHERE user_id = $1",
    )
    .bind(user.as_str())
    .bind(new_password_hash)
    .execute(&mut *conn)
    .await?;
    let revoked_access_tokens =
        sqlx::query_scalar("DELETE FROM access_tokens WHERE user_id = $1 RETURNING token")
            .bind(user.as_str())
            .fetch_all(&mut *conn)
            .await?;
    let devices: Vec<String> =
        sqlx::query_scalar("DELETE FROM devices WHERE user_id = $1 RETURNING device_id")
            .bind(user.as_str())
            .fetch_all(&mut *conn)
            .await?;
    for statement in [
        "DELETE FROM pushers WHERE user_id = $1",
        "DELETE FROM refresh_tokens WHERE user_id = $1",
        "DELETE FROM to_device_messages WHERE user_id = $1",
        "DELETE FROM device_keys WHERE user_id = $1",
        "DELETE FROM one_time_keys WHERE user_id = $1",
        "DELETE FROM fallback_keys WHERE user_id = $1",
    ] {
        sqlx::query(statement)
            .bind(user.as_str())
            .execute(&mut *conn)
            .await?;
    }
    let deleted_devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
    for device in &deleted_devices {
        delete_key_signatures(&mut *conn, user, device.as_str()).await?;
    }
    let news = KeyNews::of_deleted(user, &deleted_devices, servers);
    let at = write_key_news(&mut *conn, user, &news).await?;
    if expiry <= now_ts() {
        return Ok(None);
    }
    Ok(Some(EmailResetResult {
        revoked_access_tokens,
        deleted_devices,
        at,
    }))
}
