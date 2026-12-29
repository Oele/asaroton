//! Device OAuth grants and expiring records for the embedded authorization server.
use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{DeviceId, UserId};
use sqlx::{AssertSqlSafe, MySql, Transaction, types::Json};

use super::{
    MySqlStore,
    registration::NOW_MS,
    sessions::{DEVICE_COLUMNS, DEVICES_OF_USER},
};
use crate::account_rows::OauthDeviceRow;
use crate::{Error, OauthDevice, OauthStore, Result};

#[cfg(test)]
mod tests;

// UTC wall-clock seconds, including the fractional part. Each operation that
// waits on a writer checks expiry in a new statement after taking the row lock.
const NOW_SECS: &str = "TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6)) * 0.000001";
const KEY: &str =
    "kind_hash=UNHEX(SHA2(?,256)) AND key_hash=UNHEX(SHA2(?,256)) AND kind=? AND `key`=?";

/// The dehydrated device of the user `u`. A sign-in with its ID leaves it in that table, and gives
/// it tokens.
const DEHYDRATED: &str =
    "SELECT o.id FROM dehydrated_devices h JOIN devices o ON o.id=h.device_pk WHERE h.user_pk=u.id
     AND NOT EXISTS (SELECT 1 FROM access_tokens t WHERE t.user_pk=o.user_pk AND t.device_hash=o.device_hash)
     AND NOT EXISTS (SELECT 1 FROM refresh_tokens t WHERE t.user_pk=o.user_pk AND t.device_hash=o.device_hash)";

fn deadline(expires_at: Option<f64>) -> Result<Option<f64>> {
    if expires_at.is_some_and(f64::is_nan) {
        return Err(Error::Refused("invalid OAuth expiry".into()));
    }
    // Both finite extremes lie beyond the database clock's range. Positive
    // infinity therefore stays live and negative infinity is already expired.
    Ok(expires_at.map(|t| t.clamp(f64::MIN, f64::MAX)))
}

async fn lock_record(
    tx: &mut Transaction<'_, MySql>,
    kind: &[u8],
    key: &[u8],
) -> Result<Option<i64>> {
    let identity: Option<(i64, bool)> = sqlx::query_as(
        "SELECT id,kind=? AND `key`=? FROM lithostroton_store
         WHERE kind_hash=UNHEX(SHA2(?,256)) AND key_hash=UNHEX(SHA2(?,256)) FOR UPDATE",
    )
    .bind(kind)
    .bind(key)
    .bind(kind)
    .bind(key)
    .fetch_optional(&mut **tx)
    .await?;
    match identity {
        None => Ok(None),
        Some((id, true)) => Ok(Some(id)),
        Some((_, false)) => Err(Error::Refused(
            "OAuth record identity digest collision".into(),
        )),
    }
}

#[retry_deadlocks]
#[async_trait]
impl OauthStore for MySqlStore {
    async fn device_oauth(
        &self,
        user: &UserId,
        device: &DeviceId,
    ) -> Result<Option<(Option<String>, Option<String>)>> {
        let user = user.as_str().as_bytes();
        let device = device.as_str().as_bytes();
        Ok(sqlx::query_as(
            "SELECT d.oauth_client_id,d.oauth_scope FROM users u JOIN devices d ON d.user_pk=u.id
             WHERE u.user_hash=UNHEX(SHA2(?,256)) AND d.device_hash=UNHEX(SHA2(?,256))
               AND u.user_id=? AND d.device_id=?",
        )
        .bind(user)
        .bind(device)
        .bind(user)
        .bind(device)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn oauth_devices(&self, user: &UserId) -> Result<Vec<OauthDevice>> {
        let user = user.as_str().as_bytes();
        sqlx::query_as::<_, OauthDeviceRow>(AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS}, d.oauth_client_id, d.id <=> ({DEHYDRATED}) AS dehydrated
             {DEVICES_OF_USER} AND NOT d.hidden ORDER BY d.created_ts, d.device_id"
        )))
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(OauthDevice::try_from)
        .collect()
    }

    async fn oauth_kv_insert(
        &self,
        kind: &str,
        key: &str,
        value: &[u8],
        expires_at: Option<f64>,
    ) -> Result<bool> {
        let expiry = deadline(expires_at)?;
        let kind = kind.as_bytes();
        let key = key.as_bytes();
        loop {
            let inserted = sqlx::query(
                "INSERT INTO lithostroton_store (kind,`key`,`value`,expires_at) VALUES (?,?,?,?)",
            )
            .bind(kind)
            .bind(key)
            .bind(value)
            .bind(expiry)
            .execute(&self.pool)
            .await;
            match inserted {
                Ok(_) => return Ok(true),
                Err(sqlx::Error::Database(err)) if err.is_unique_violation() => {}
                Err(err) => return Err(err.into()),
            }
            // The unsuccessful autocommit insert released its shared unique-key
            // lock. Concurrent expired-key replacements now take one exclusive
            // lock apiece, without upgrading competing shared locks.
            let mut tx = self.pool.begin().await?;
            let Some(id) = lock_record(&mut tx, kind, key).await? else {
                // A competing take/delete removed the conflicting row.
                tx.rollback().await?;
                continue;
            };
            let replaced = sqlx::query(AssertSqlSafe(format!(
                "UPDATE lithostroton_store SET `value`=?,expires_at=? WHERE id=? AND expires_at<={NOW_SECS}"
            )))
            .bind(value)
            .bind(expiry)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(replaced.rows_affected() != 0);
        }
    }

    async fn oauth_kv_get(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let kind = kind.as_bytes();
        let key = key.as_bytes();
        Ok(sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT `value` FROM lithostroton_store WHERE {KEY} AND (expires_at IS NULL OR expires_at>{NOW_SECS})"
        )))
        .bind(kind)
        .bind(key)
        .bind(kind)
        .bind(key)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn oauth_kv_replace(
        &self,
        kind: &str,
        key: &str,
        expected: &[u8],
        value: &[u8],
        expires_at: Option<f64>,
    ) -> Result<bool> {
        let expiry = deadline(expires_at)?;
        let mut tx = self.pool.begin().await?;
        let Some(id) = lock_record(&mut tx, kind.as_bytes(), key.as_bytes()).await? else {
            return Ok(false);
        };
        let changed = sqlx::query(AssertSqlSafe(format!(
            "UPDATE lithostroton_store SET `value`=?,expires_at=? WHERE id=? AND `value`=?
             AND (expires_at IS NULL OR expires_at>{NOW_SECS})"
        )))
        .bind(value)
        .bind(expiry)
        .bind(id)
        .bind(expected)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(changed.rows_affected() != 0)
    }

    async fn oauth_kv_take(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let mut tx = self.pool.begin().await?;
        let Some(id) = lock_record(&mut tx, kind.as_bytes(), key.as_bytes()).await? else {
            return Ok(None);
        };
        let value = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT `value` FROM lithostroton_store WHERE id=? AND (expires_at IS NULL OR expires_at>{NOW_SECS})"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if value.is_some() {
            sqlx::query("DELETE FROM lithostroton_store WHERE id=?")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(value)
    }

    async fn oauth_kv_delete(&self, kind: &str, key: &str) -> Result<()> {
        let kind = kind.as_bytes();
        let key = key.as_bytes();
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM lithostroton_store WHERE {KEY}"
        )))
        .bind(kind)
        .bind(key)
        .bind(kind)
        .bind(key)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn oauth_kv_purge_expired(&self) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM lithostroton_store WHERE expires_at<={NOW_SECS}"
        )))
        .execute(&mut *tx)
        .await?;
        // An in-flight mailbox verification or reset owns its proof until commit.
        // Leave those rows for the next sweep. Only materialize IDs, never proofs.
        loop {
            let ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT id FROM account_email_proofs FORCE INDEX (email_proof_expiry) WHERE expires_ts<=({NOW_MS})
                 LIMIT 512 FOR UPDATE SKIP LOCKED"
            )))
            .fetch_all(&mut *tx)
            .await?;
            if ids.is_empty() {
                break;
            }
            sqlx::query(
                "DELETE p FROM JSON_TABLE(?, '$[*]' COLUMNS (id BIGINT PATH '$')) batch
                 STRAIGHT_JOIN account_email_proofs p FORCE INDEX (PRIMARY) ON p.id=batch.id",
            )
            .bind(Json(ids))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
