//! Account deactivation, moderation and the historical account-erasure boundary.
use ruma::{OwnedUserId, UserId};
use sqlx::AssertSqlSafe;

use super::{MySqlStore, accounts::lock_account_id, streams};
use crate::{Error, Result, StreamOrdering, SyncStream, Ts};

mod listing;
mod profiles;
#[cfg(test)]
mod tests;

impl MySqlStore {
    pub async fn deactivate_account(&self, user: &UserId) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        // Every session issuer and address binder locks this account before
        // committing. A session either precedes this deletion or sees its verdict.
        if let Some(pk) = lock_account_id(&mut tx, user).await? {
            super::account_email::lock_owned_mailboxes(&mut tx, pk).await?;
            sqlx::query(
                "UPDATE users SET is_deactivated=TRUE, password_hash=NULL,
                         credential_version=credential_version+1 WHERE id=?",
            )
            .bind(pk)
            .execute(&mut *tx)
            .await?;
            for statement in [
                "DELETE FROM user_threepids WHERE user_pk=?",
                // No sign-in route survives: not its linked external identities either.
                "DELETE FROM external_oidc_identities WHERE user_pk=?",
                "DELETE FROM access_tokens WHERE user_pk=?",
                "DELETE FROM refresh_tokens WHERE user_pk=?",
                // Per-device inboxes cascade from the physical device record.
                "DELETE FROM devices WHERE user_pk=?",
            ] {
                sqlx::query(statement).bind(pk).execute(&mut *tx).await?;
            }
            for statement in [
                "DELETE FROM device_keys WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
                // The one-time and fallback keys go with them.
                "DELETE FROM one_time_key_scopes WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
                "DELETE FROM pushers WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
            ] {
                sqlx::query(statement)
                    .bind(user.as_str().as_bytes())
                    .bind(user.as_str().as_bytes())
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn set_account_flag(
        &self,
        user: &UserId,
        column: &'static str,
        value: bool,
    ) -> Result<()> {
        let bytes = user.as_str().as_bytes();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE users SET {column}=? WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?"
        )))
        .bind(value)
        .bind(bytes)
        .bind(bytes)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn set_deactivated(&self, user: &UserId, deactivated: bool) -> Result<()> {
        if deactivated {
            self.deactivate_account(user).await
        } else {
            self.set_account_flag(user, "is_deactivated", false).await
        }
    }

    pub async fn set_admin(&self, user: &UserId, admin: bool) -> Result<()> {
        self.set_account_flag(user, "is_admin", admin).await
    }

    pub async fn set_locked(&self, user: &UserId, locked: bool) -> Result<()> {
        self.set_account_flag(user, "is_locked", locked).await
    }

    pub async fn set_suspended(&self, user: &UserId, suspended: bool) -> Result<()> {
        self.set_account_flag(user, "is_suspended", suspended).await
    }

    pub async fn mark_erased(&self, user: &UserId, erased_ts: Ts) -> Result<StreamOrdering> {
        let mut tx = self.pool.begin().await?;
        // Sample committed events while holding the same stream lock as live
        // and backfill writes. A repeated erasure keeps the original boundary.
        streams::lock(&mut tx, SyncStream::Events).await?;
        let id = user.as_str().as_bytes();
        sqlx::query(
            "INSERT INTO erased_users (user_id,erased_at,erased_ts)
                    VALUES (?,(SELECT COALESCE(MAX(stream_ordering),0) FROM events),?)
                    ON DUPLICATE KEY UPDATE erased_at=erased_users.erased_at",
        )
        .bind(id)
        .bind(erased_ts)
        .execute(&mut *tx)
        .await?;
        let (exact,position): (bool,i64) = sqlx::query_as(
            "SELECT user_id=?,erased_at FROM erased_users WHERE user_hash=UNHEX(SHA2(?,256)) FOR SHARE")
            .bind(id).bind(id).fetch_one(&mut *tx).await?;
        if !exact {
            return Err(Error::Refused(
                "erased user identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(position)
    }

    pub async fn erased_users(&self) -> Result<Vec<(OwnedUserId, StreamOrdering)>> {
        let rows: Vec<(String, StreamOrdering)> =
            sqlx::query_as("SELECT CONVERT(user_id USING utf8mb4),erased_at FROM erased_users")
                .fetch_all(&self.pool)
                .await?;
        let mut users = Vec::with_capacity(rows.len());
        for (raw, position) in rows {
            match OwnedUserId::try_from(raw) {
                Ok(user) => users.push((user, position)),
                Err(error) => tracing::warn!(%error, "skipping corrupt user ID in erased_users"),
            }
        }
        Ok(users)
    }
}
