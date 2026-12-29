//! Verified upstream OIDC identities. User account transitions and link changes take the
//! account lock first. Only the exact issuer and subject identify a link.

use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};

use super::{PostgresStore, users::lock_active_version};
use crate::{Error, ExternalIdentityStore, Result, account_rows::name_sql};

#[async_trait]
impl ExternalIdentityStore for PostgresStore {
    async fn external_identity_owner(
        &self,
        issuer: &str,
        subject: &str,
        active_only: bool,
    ) -> Result<Option<(OwnedUserId, Option<String>, i64)>> {
        let row: Option<(String, Option<String>, i64)> = sqlx::query_as(concat!(
            "SELECT u.user_id, ",
            name_sql!("u.display_name"),
            ", u.credential_version
             FROM external_oidc_identities i JOIN users u USING (user_id)
             WHERE i.issuer = $1 AND i.subject = $2
               AND (NOT $3 OR (NOT u.is_deactivated AND NOT u.is_locked))"
        ))
        .bind(issuer)
        .bind(subject)
        .bind(active_only)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(id, name, version)| {
            let user = OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((user, name, version))
        })
        .transpose()
    }

    async fn external_identities_for(
        &self,
        user: &UserId,
        active_only: bool,
    ) -> Result<Vec<(String, String)>> {
        Ok(sqlx::query_as(
            "SELECT i.issuer, i.subject FROM external_oidc_identities i JOIN users u USING (user_id)
             WHERE i.user_id = $1 AND (NOT $2 OR (NOT u.is_deactivated AND NOT u.is_locked)) ORDER BY i.issuer, i.subject",
        )
        .bind(user.as_str())
        .bind(active_only)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn link_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let mut tx = self.begin().await?;
        if lock_active_version(&mut tx, user).await? != Some(expected_revision) {
            return Ok(false);
        }
        let linked = sqlx::query(
            "INSERT INTO external_oidc_identities (issuer, subject, user_id) VALUES ($1, $2, $3)
             ON CONFLICT (issuer, subject) DO UPDATE SET user_id = EXCLUDED.user_id
             WHERE external_oidc_identities.user_id = EXCLUDED.user_id",
        )
        .bind(issuer)
        .bind(subject)
        .bind(user.as_str())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(linked.rows_affected() == 1)
    }

    async fn unlink_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let mut tx = self.begin().await?;
        if lock_active_version(&mut tx, user).await? != Some(expected_revision) {
            return Ok(false);
        }
        let removed = sqlx::query(
            "DELETE FROM external_oidc_identities WHERE issuer = $1 AND subject = $2 AND user_id = $3",
        )
        .bind(issuer)
        .bind(subject)
        .bind(user.as_str())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(removed.rows_affected() == 1)
    }
}
