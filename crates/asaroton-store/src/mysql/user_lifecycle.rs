//! Account deactivation, moderation and the historical account-erasure boundary.
use ruma::{OwnedUserId, UserId};
use sqlx::{AssertSqlSafe, MySql, Transaction};

use super::{MySqlStore, accounts::lock_account_id, streams};
use crate::{
    Error, Result, StreamOrdering, SyncStream, UnfinishedDeparture, account_rows::decode_departure,
    now_ts,
};

mod listing;
mod profiles;
#[cfg(test)]
mod tests;

impl MySqlStore {
    pub async fn deactivate_account(&self, user: &UserId, erase: bool) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        // Sample committed events while holding the same stream lock as live
        // and backfill writes, which take it before any account.
        if erase {
            streams::lock(&mut tx, SyncStream::Events).await?;
        }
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
                "DELETE FROM gone_rooms WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
            ] {
                sqlx::query(statement)
                    .bind(user.as_str().as_bytes())
                    .bind(user.as_str().as_bytes())
                    .execute(&mut *tx)
                    .await?;
            }
            if erase {
                mark_erased(&mut tx, user).await?;
            }
            sqlx::query(
                "INSERT INTO unfinished_departures (user_id,erase,since_ts) VALUES (?,?,?) AS new
                 ON DUPLICATE KEY UPDATE since_ts=new.since_ts,
                        erase=(unfinished_departures.erase OR new.erase)",
            )
            .bind(user.as_str().as_bytes())
            .bind(erase)
            .bind(now_ts())
            .execute(&mut *tx)
            .await?;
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
            return self.deactivate_account(user, false).await;
        }
        let mut tx = self.pool.begin().await?;
        for statement in [
            "UPDATE users SET is_deactivated=FALSE WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
            "DELETE FROM unfinished_departures WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        ] {
            sqlx::query(statement)
                .bind(user.as_str().as_bytes())
                .bind(user.as_str().as_bytes())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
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

    pub async fn unfinished_departures(&self) -> Result<Vec<UnfinishedDeparture>> {
        let rows = sqlx::query_as(
            "SELECT CONVERT(user_id USING utf8mb4),erase,since_ts FROM unfinished_departures
             ORDER BY since_ts,user_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(decode_departure).collect()
    }

    pub async fn departure_finished(&self, departure: &UnfinishedDeparture) -> Result<()> {
        let user = departure.user_id.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM unfinished_departures
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? AND erase=? AND since_ts=?",
        )
        .bind(user)
        .bind(user)
        .bind(departure.erase)
        .bind(departure.since_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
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

/// Notes the erasure at the current end of the events stream, whose lock the caller holds. A
/// repeated erasure keeps the original boundary.
async fn mark_erased(tx: &mut Transaction<'_, MySql>, user: &UserId) -> Result<()> {
    let id = user.as_str().as_bytes();
    sqlx::query(
        "INSERT INTO erased_users (user_id,erased_at,erased_ts)
                VALUES (?,(SELECT COALESCE(MAX(stream_ordering),0) FROM events),?)
                ON DUPLICATE KEY UPDATE erased_at=erased_users.erased_at",
    )
    .bind(id)
    .bind(now_ts())
    .execute(&mut **tx)
    .await?;
    let exact: bool = sqlx::query_scalar(
        "SELECT user_id=? FROM erased_users WHERE user_hash=UNHEX(SHA2(?,256)) FOR SHARE",
    )
    .bind(id)
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    if !exact {
        return Err(Error::Refused(
            "erased user identity digest collision".into(),
        ));
    }
    Ok(())
}
