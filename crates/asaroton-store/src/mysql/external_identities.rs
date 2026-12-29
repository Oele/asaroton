//! Verified external OIDC identities associated with individual Matrix accounts.

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};
use sqlx::{MySql, Transaction};

use super::MySqlStore;
use crate::{Error, ExternalIdentityStore, Result, account_rows::name_sql};

#[cfg(test)]
mod tests;

/// Serialize the caller's authenticated revision with account changes. OIDC
/// accounts can link an identity without having a local password.
async fn lock_at_revision(
    tx: &mut Transaction<'_, MySql>,
    user: &UserId,
    expected_revision: i64,
) -> Result<Option<i64>> {
    let identity = user.as_str().as_bytes();
    Ok(sqlx::query_scalar(
        "SELECT id FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?
         AND credential_version=? AND NOT is_deactivated AND NOT is_locked FOR UPDATE",
    )
    .bind(identity)
    .bind(identity)
    .bind(expected_revision)
    .fetch_optional(&mut **tx)
    .await?)
}

#[retry_deadlocks]
#[async_trait]
impl ExternalIdentityStore for MySqlStore {
    async fn external_identity_owner(
        &self,
        issuer: &str,
        subject: &str,
        active_only: bool,
    ) -> Result<Option<(OwnedUserId, Option<String>, i64)>> {
        let issuer = issuer.as_bytes();
        let subject = subject.as_bytes();
        let row: Option<(String, Option<String>, i64)> = sqlx::query_as(concat!(
            "SELECT CONVERT(u.user_id USING utf8mb4),",
            name_sql!("u.display_name"),
            ", u.credential_version
             FROM external_oidc_identities i JOIN users u ON u.id=i.user_pk
             WHERE i.issuer_hash=UNHEX(SHA2(?,256)) AND i.issuer=?
               AND i.subject_hash=UNHEX(SHA2(?,256)) AND i.subject=?
               AND (NOT ? OR (NOT u.is_deactivated AND NOT u.is_locked))"
        ))
        .bind(issuer)
        .bind(issuer)
        .bind(subject)
        .bind(subject)
        .bind(active_only)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(user, display_name, version)| {
            let user = OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((user, display_name, version))
        })
        .transpose()
    }

    async fn external_identities_for(
        &self,
        user: &UserId,
        active_only: bool,
    ) -> Result<Vec<(String, String)>> {
        let identity = user.as_str().as_bytes();
        let mut rows = sqlx::query_as(
            "SELECT CONVERT(i.issuer USING utf8mb4),CONVERT(i.subject USING utf8mb4)
             FROM external_oidc_identities i JOIN users u ON u.id=i.user_pk
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND u.user_id=?
               AND (NOT ? OR (NOT u.is_deactivated AND NOT u.is_locked))",
        )
        .bind(identity)
        .bind(identity)
        .bind(active_only)
        .fetch_all(&self.pool)
        .await?;
        // MySQL's BLOB sort compares at most max_sort_length bytes.
        rows.sort_unstable();
        Ok(rows)
    }

    async fn link_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(user_pk) = lock_at_revision(&mut tx, user, expected_revision).await? else {
            return Ok(false);
        };
        let issuer = issuer.as_bytes();
        let subject = subject.as_bytes();
        // An existing link keeps its owner. The unique index serializes the
        // competing claim even when the pair had no row before this transaction.
        sqlx::query(
            "INSERT INTO external_oidc_identities (issuer,subject,user_pk) VALUES (?,?,?)
             ON DUPLICATE KEY UPDATE id=external_oidc_identities.id",
        )
        .bind(issuer)
        .bind(subject)
        .bind(user_pk)
        .execute(&mut *tx)
        .await?;
        let (owner, exact): (i64, bool) = sqlx::query_as(
            "SELECT user_pk,issuer=? AND subject=? FROM external_oidc_identities
             WHERE issuer_hash=UNHEX(SHA2(?,256)) AND subject_hash=UNHEX(SHA2(?,256)) FOR SHARE",
        )
        .bind(issuer)
        .bind(subject)
        .bind(issuer)
        .bind(subject)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused("external identity digest collision".into()));
        }
        tx.commit().await?;
        Ok(owner == user_pk)
    }

    async fn unlink_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(user_pk) = lock_at_revision(&mut tx, user, expected_revision).await? else {
            return Ok(false);
        };
        let issuer = issuer.as_bytes();
        let subject = subject.as_bytes();
        let removed = sqlx::query(
            "DELETE FROM external_oidc_identities WHERE user_pk=?
             AND issuer_hash=UNHEX(SHA2(?,256)) AND issuer=?
             AND subject_hash=UNHEX(SHA2(?,256)) AND subject=?",
        )
        .bind(user_pk)
        .bind(issuer)
        .bind(issuer)
        .bind(subject)
        .bind(subject)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(removed.rows_affected() == 1)
    }
}
