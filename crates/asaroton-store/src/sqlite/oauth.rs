//! Device OAuth grants and expiring authorization-server records.

use async_trait::async_trait;
use ruma::{DeviceId, UserId};

use super::SqliteStore;
use crate::account_rows::{DEVICE_COLUMNS, OauthDeviceRow};
use crate::{Error, OauthDevice, OauthStore, Result};

// SQLite encodes NaN as SQL NULL, which would turn an invalid deadline into a permanent record.
fn validate_expiry(deadline: Option<f64>) -> Result<()> {
    if deadline.is_some_and(f64::is_nan) {
        return Err(Error::Refused("invalid OAuth expiry".into()));
    }
    Ok(())
}

/// The dehydrated device of the user `?1`. A sign-in with its ID leaves it in that table, and
/// gives it tokens.
const DEHYDRATED: &str = "SELECT h.device_id FROM dehydrated_devices h WHERE h.user_id = ?1
    AND NOT EXISTS (SELECT 1 FROM access_tokens t WHERE t.user_id = h.user_id AND t.device_id = h.device_id)
    AND NOT EXISTS (SELECT 1 FROM refresh_tokens t WHERE t.user_id = h.user_id AND t.device_id = h.device_id)";

#[async_trait]
impl OauthStore for SqliteStore {
    async fn device_oauth(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<(Option<String>, Option<String>)>> {
        Ok(sqlx::query_as(
            "SELECT oauth_client_id, oauth_scope FROM devices WHERE user_id = ? AND device_id = ?",
        )
        .bind(user_id.as_str())
        .bind(device_id.as_str())
        .fetch_optional(&self.readers)
        .await?)
    }

    async fn oauth_devices(&self, user_id: &UserId) -> Result<Vec<OauthDevice>> {
        let rows: Vec<OauthDeviceRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {DEVICE_COLUMNS}, oauth_client_id, device_id IS ({DEHYDRATED}) AS dehydrated
               FROM devices WHERE user_id = ?1 AND NOT hidden ORDER BY created_ts, device_id"
        )))
        .bind(user_id.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(OauthDevice::try_from).collect()
    }

    async fn oauth_kv_insert(
        &self,
        kind: &str,
        key: &str,
        value: &[u8],
        expires_at: Option<f64>,
    ) -> Result<bool> {
        validate_expiry(expires_at)?;
        let changed = sqlx::query(
            "INSERT INTO lithostroton_store (kind, key, value, expires_at) VALUES (?, ?, ?, ?)
             ON CONFLICT (kind, key) DO UPDATE SET value = excluded.value, expires_at = excluded.expires_at
             WHERE lithostroton_store.expires_at <= unixepoch('subsec')",
        )
        .bind(kind)
        .bind(key)
        .bind(value)
        .bind(expires_at)
        .execute(&self.writer)
        .await?;
        Ok(changed.rows_affected() == 1)
    }

    async fn oauth_kv_get(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(sqlx::query_scalar(
            "SELECT value FROM lithostroton_store WHERE kind = ? AND key = ?
             AND (expires_at IS NULL OR expires_at > unixepoch('subsec'))",
        )
        .bind(kind)
        .bind(key)
        .fetch_optional(&self.readers)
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
        validate_expiry(expires_at)?;
        let changed = sqlx::query(
            "UPDATE lithostroton_store SET value = ?, expires_at = ?
             WHERE kind = ? AND key = ? AND value = ?
             AND (expires_at IS NULL OR expires_at > unixepoch('subsec'))",
        )
        .bind(value)
        .bind(expires_at)
        .bind(kind)
        .bind(key)
        .bind(expected)
        .execute(&self.writer)
        .await?;
        Ok(changed.rows_affected() == 1)
    }

    async fn oauth_kv_take(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(sqlx::query_scalar(
            "DELETE FROM lithostroton_store WHERE kind = ? AND key = ?
             AND (expires_at IS NULL OR expires_at > unixepoch('subsec')) RETURNING value",
        )
        .bind(kind)
        .bind(key)
        .fetch_optional(&self.writer)
        .await?)
    }

    async fn oauth_kv_delete(&self, kind: &str, key: &str) -> Result<()> {
        sqlx::query("DELETE FROM lithostroton_store WHERE kind = ? AND key = ?")
            .bind(kind)
            .bind(key)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn oauth_kv_purge_expired(&self) -> Result<()> {
        sqlx::query("DELETE FROM lithostroton_store WHERE expires_at <= unixepoch('subsec')")
            .execute(&self.writer)
            .await?;
        Ok(())
    }
}
