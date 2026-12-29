//! Bind verified OIDC issuer/subject pairs to active local accounts.

use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};

use super::SqliteStore;
use crate::{Error, ExternalIdentityStore, Result, account_rows::name_sql};

#[async_trait]
impl ExternalIdentityStore for SqliteStore {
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
             WHERE i.issuer = ? AND i.subject = ?
               AND (NOT ? OR (NOT u.is_deactivated AND NOT u.is_locked))"
        ))
        .bind(issuer)
        .bind(subject)
        .bind(active_only)
        .fetch_optional(&self.readers)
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
             WHERE i.user_id = ? AND (NOT ? OR (NOT u.is_deactivated AND NOT u.is_locked)) ORDER BY i.issuer, i.subject",
        )
        .bind(user.as_str())
        .bind(active_only)
        .fetch_all(&self.readers)
        .await?)
    }

    async fn link_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let linked = sqlx::query(
            "INSERT INTO external_oidc_identities (issuer, subject, user_id)
             SELECT ?, ?, user_id FROM users WHERE user_id = ? AND credential_version = ?
               AND NOT is_deactivated AND NOT is_locked
             ON CONFLICT (issuer, subject) DO UPDATE SET user_id = excluded.user_id
               WHERE external_oidc_identities.user_id = excluded.user_id",
        )
        .bind(issuer)
        .bind(subject)
        .bind(user.as_str())
        .bind(expected_revision)
        .execute(&self.writer)
        .await?;
        Ok(linked.rows_affected() == 1)
    }

    async fn unlink_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool> {
        let removed = sqlx::query(
            "DELETE FROM external_oidc_identities WHERE issuer = ? AND subject = ? AND user_id = ?3
             AND EXISTS (SELECT 1 FROM users WHERE user_id = ?3 AND credential_version = ?4
                         AND NOT is_deactivated AND NOT is_locked)",
        )
        .bind(issuer)
        .bind(subject)
        .bind(user.as_str())
        .bind(expected_revision)
        .execute(&self.writer)
        .await?;
        Ok(removed.rows_affected() == 1)
    }
}
