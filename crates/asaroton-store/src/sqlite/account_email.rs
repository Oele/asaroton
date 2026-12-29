//! Mailbox verification and password recovery. A write reservation covers each
//! proof's ownership and account-version checks through its consumption.

use async_trait::async_trait;
use ruma::{OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};
use sqlx::SqliteConnection;

use super::{SqliteStore, device_streams, e2ee::delete_key_signatures};
use crate::{AccountEmailStore, EmailResetResult, Error, KeyNews, Result, Ts, now_ts};

fn stored_user(id: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

async fn live_reset(
    conn: &mut SqliteConnection,
    digest: &str,
    claimed: bool,
    now: Ts,
) -> Result<Option<(OwnedUserId, Ts)>> {
    let proof: Option<(String, Ts)> = sqlx::query_as(
        "SELECT p.user_id, p.expires_ts FROM account_email_proofs p
         JOIN users u ON u.user_id = p.user_id AND u.credential_version = p.credential_version
         JOIN user_threepids t ON t.user_id = p.user_id AND t.medium = 'email' AND t.address = p.address
         WHERE p.digest = ? AND p.purpose = 'reset' AND p.claimed = ?
           AND NOT u.is_deactivated AND NOT u.is_locked",
    )
    .bind(digest).bind(claimed).fetch_optional(conn).await?;
    proof
        .filter(|(_, expiry)| *expiry > now.max(now_ts()))
        .map(|(id, expiry)| Ok((stored_user(id)?, expiry)))
        .transpose()
}

/// Whether an account has this address in another case. The caller holds the writer.
pub(super) async fn held_in_another_case(
    conn: &mut SqliteConnection,
    address: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM user_threepids WHERE medium = 'email'
                           AND lower(address) = ?1 AND address <> ?2)",
    )
    .bind(address.to_ascii_lowercase())
    .bind(address)
    .fetch_one(conn)
    .await?)
}

#[async_trait]
impl AccountEmailStore for SqliteStore {
    async fn active_credential_version(&self, user: &UserId) -> Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT credential_version FROM users WHERE user_id = ? AND NOT is_deactivated AND NOT is_locked"
        ).bind(user.as_str()).fetch_optional(&self.readers).await?)
    }

    async fn verified_email_addresses(&self, user: &UserId) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT t.address FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.user_id = ? AND t.medium = 'email' AND NOT u.is_deactivated AND NOT u.is_locked
             ORDER BY t.address",
        )
        .bind(user.as_str())
        .fetch_all(&self.readers)
        .await?)
    }

    async fn verified_email_owner(&self, address: &str) -> Result<Option<OwnedUserId>> {
        sqlx::query_scalar(
            "SELECT u.user_id FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.medium = 'email' AND t.address = ? AND NOT u.is_deactivated AND NOT u.is_locked"
        ).bind(address).fetch_optional(&self.readers).await?.map(stored_user).transpose()
    }

    async fn put_email_verification(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        expires_ts: Ts,
    ) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        if expires_ts <= now_ts() || held_in_another_case(&mut tx, address).await? {
            return Ok(false);
        }
        let issued = sqlx::query(
            "INSERT INTO account_email_proofs (purpose, user_id, address, digest, credential_version, expires_ts)
             SELECT 'verify', user_id, ?2, ?3, credential_version, ?4 FROM users
             WHERE user_id = ?1 AND NOT is_deactivated AND NOT is_locked
               AND NOT EXISTS (SELECT 1 FROM user_threepids WHERE medium = 'email' AND address = ?2)
             ON CONFLICT (user_id, address, purpose) DO UPDATE SET
                 digest = excluded.digest, credential_version = excluded.credential_version,
                 expires_ts = excluded.expires_ts",
        ).bind(user.as_str()).bind(address).bind(digest).bind(expires_ts).execute(&mut *tx).await?;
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
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let expiry: Option<Ts> = sqlx::query_scalar(
            "SELECT p.expires_ts FROM account_email_proofs p JOIN users u USING (user_id)
             WHERE p.purpose = 'verify' AND p.user_id = ? AND p.address = ? AND p.digest = ?
               AND p.credential_version = u.credential_version AND NOT u.is_deactivated AND NOT u.is_locked",
        ).bind(user.as_str()).bind(address).bind(digest).fetch_optional(&mut *tx).await?;
        let now = now.max(now_ts());
        let Some(expiry) = expiry.filter(|expiry| *expiry > now) else {
            return Ok(false);
        };
        if held_in_another_case(&mut tx, address).await? {
            return Ok(false);
        }
        let bound = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES (?1, 'email', ?2, ?3, ?3) ON CONFLICT (medium, address) DO NOTHING",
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
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let suspended: Option<bool> = sqlx::query_scalar(
            "SELECT is_suspended FROM users WHERE user_id = ? AND NOT is_deactivated AND NOT is_locked",
        ).bind(user.as_str()).fetch_optional(&mut *tx).await?;
        match suspended {
            None => return Ok(()),
            Some(true) => {
                return Err(Error::Refused(
                    "You cannot remove an email address while your account is suspended.".into(),
                ));
            }
            Some(false) => {}
        }
        sqlx::query(
            "DELETE FROM user_threepids WHERE user_id = ? AND medium = 'email' AND address = ?",
        )
        .bind(user.as_str())
        .bind(address)
        .execute(&mut *tx)
        .await?;
        // An address that has never been attached can still have a pending verification.
        sqlx::query("DELETE FROM account_email_proofs WHERE user_id = ? AND address = ?")
            .bind(user.as_str())
            .bind(address)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn put_email_reset(&self, address: &str, digest: &str, expires_ts: Ts) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        if expires_ts <= now_ts() {
            return Ok(false);
        }
        let issued = sqlx::query(
            "INSERT INTO account_email_proofs (purpose, user_id, address, digest, credential_version, expires_ts)
             SELECT 'reset', u.user_id, t.address, ?2, u.credential_version, ?3
             FROM user_threepids t JOIN users u USING (user_id)
             WHERE t.medium = 'email' AND t.address = ?1 AND NOT u.is_deactivated AND NOT u.is_locked
             ON CONFLICT (user_id) WHERE purpose = 'reset' DO UPDATE SET
                 address = excluded.address, digest = excluded.digest, claimed = 0,
                 credential_version = excluded.credential_version, expires_ts = excluded.expires_ts",
        ).bind(address).bind(digest).bind(expires_ts).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(issued.rows_affected() == 1)
    }

    async fn claim_email_reset(&self, digest: &str, now: Ts) -> Result<Option<OwnedUserId>> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let Some((user, _)) = live_reset(&mut tx, digest, false, now).await? else {
            return Ok(None);
        };
        sqlx::query("UPDATE account_email_proofs SET claimed = 1 WHERE digest = ?")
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
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let Some((owner, expiry)) = live_reset(&mut tx, digest, true, now).await? else {
            return Ok(None);
        };
        if owner != user {
            return Ok(None);
        }
        sqlx::query("UPDATE users SET password_hash = ?, credential_version = credential_version + 1 WHERE user_id = ?")
            .bind(new_password_hash).bind(user.as_str()).execute(&mut *tx).await?;
        let revoked =
            sqlx::query_scalar("DELETE FROM access_tokens WHERE user_id = ? RETURNING token")
                .bind(user.as_str())
                .fetch_all(&mut *tx)
                .await?;
        let devices: Vec<String> =
            sqlx::query_scalar("DELETE FROM devices WHERE user_id = ? RETURNING device_id")
                .bind(user.as_str())
                .fetch_all(&mut *tx)
                .await?;
        for statement in [
            "DELETE FROM pushers WHERE user_id = ?",
            "DELETE FROM refresh_tokens WHERE user_id = ?",
            "DELETE FROM to_device_messages WHERE user_id = ?",
            "DELETE FROM device_keys WHERE user_id = ?",
            "DELETE FROM one_time_keys WHERE user_id = ?",
            "DELETE FROM fallback_keys WHERE user_id = ?",
        ] {
            sqlx::query(statement)
                .bind(user.as_str())
                .execute(&mut *tx)
                .await?;
        }
        let deleted_devices: Vec<_> = devices.into_iter().map(OwnedDeviceId::from).collect();
        for device in &deleted_devices {
            delete_key_signatures(&mut tx, user, device.as_str()).await?;
        }
        let news = KeyNews::of_deleted(user, &deleted_devices, servers);
        let at = device_streams::record_news(&mut tx, user, &news).await?;
        if expiry <= now_ts() {
            return Ok(None);
        }
        tx.commit().await?;
        Ok(Some(EmailResetResult {
            revoked_access_tokens: revoked,
            deleted_devices,
            at,
        }))
    }
}
