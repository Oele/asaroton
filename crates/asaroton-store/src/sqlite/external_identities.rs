//! Bind verified OIDC issuer/subject pairs to active local accounts.

use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};

use super::SqliteStore;
use crate::{Error, ExternalIdentityStore, Result};

#[async_trait]
impl ExternalIdentityStore for SqliteStore {
    async fn lookup_external_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<(OwnedUserId, Option<String>)>> {
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT u.user_id, u.display_name FROM external_oidc_identities i JOIN users u USING (user_id)
             WHERE i.issuer = ? AND i.subject = ? AND NOT u.is_deactivated AND NOT u.is_locked",
        )
        .bind(issuer)
        .bind(subject)
        .fetch_optional(&self.readers)
        .await?;
        row.map(|(id, name)| {
            let user = OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((user, name))
        })
        .transpose()
    }

    async fn linked_external_identities(&self, user: &UserId) -> Result<Vec<(String, String)>> {
        Ok(sqlx::query_as(
            "SELECT i.issuer, i.subject FROM external_oidc_identities i JOIN users u USING (user_id)
             WHERE i.user_id = ? AND NOT u.is_deactivated AND NOT u.is_locked ORDER BY i.issuer, i.subject",
        )
        .bind(user.as_str())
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
