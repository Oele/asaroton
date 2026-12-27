//! Signed local and federated device keys. Identifiers need no local account row.
use std::collections::{BTreeSet, HashMap};

use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use serde_json::Value;
use sqlx::{AssertSqlSafe, MySql, MySqlConnection, Transaction, types::Json};

use super::{MySqlStore, device_lists};
use crate::{Error, KeySignature, Result, UserKeys, UserKeysChange, now_ts};

const DELETE_SIGNATURES: &str = "DELETE FROM key_signatures
     WHERE target_user_hash=UNHEX(SHA2(?,256)) AND target_key_hash=UNHEX(SHA2(?,256))
       AND target_user_id=? AND target_key_id=?";

async fn add_signature(
    tx: &mut Transaction<'_, MySql>,
    signing_user: &UserId,
    s: &KeySignature,
) -> Result<()> {
    let target_user = s.target_user.as_str().as_bytes();
    let target_key = s.target_key.as_bytes();
    let signing_user = signing_user.as_str().as_bytes();
    let signing_key = s.key_id.as_bytes();
    sqlx::query(
        "INSERT INTO key_signatures (target_user_id,target_key_id,signing_user_id,signing_key_id,signature)
         VALUES (?,?,?,?,?) AS incoming ON DUPLICATE KEY UPDATE signature=IF(
           key_signatures.target_user_id=incoming.target_user_id AND key_signatures.target_key_id=incoming.target_key_id
           AND key_signatures.signing_user_id=incoming.signing_user_id AND key_signatures.signing_key_id=incoming.signing_key_id,
           incoming.signature,key_signatures.signature)",
    )
    .bind(target_user)
    .bind(target_key)
    .bind(signing_user)
    .bind(signing_key)
    .bind(&s.signature)
    .execute(&mut **tx)
    .await?;
    let exact: bool = sqlx::query_scalar(
        "SELECT target_user_id=? AND target_key_id=? AND signing_user_id=? AND signing_key_id=?
         FROM key_signatures WHERE target_user_hash=UNHEX(SHA2(?,256)) AND target_key_hash=UNHEX(SHA2(?,256))
         AND signing_user_hash=UNHEX(SHA2(?,256)) AND signing_key_hash=UNHEX(SHA2(?,256)) FOR SHARE",
    )
    .bind(target_user)
    .bind(target_key)
    .bind(signing_user)
    .bind(signing_key)
    .bind(target_user)
    .bind(target_key)
    .bind(signing_user)
    .bind(signing_key)
    .fetch_one(&mut **tx)
    .await?;
    if !exact {
        return Err(Error::Refused("signature identity digest collision".into()));
    }
    Ok(())
}

async fn delete_signatures(
    conn: &mut MySqlConnection,
    target_user: &UserId,
    target_key: &str,
) -> Result<()> {
    let (user, key) = (target_user.as_str().as_bytes(), target_key.as_bytes());
    sqlx::query(DELETE_SIGNATURES)
        .bind(user)
        .bind(key)
        .bind(user)
        .bind(key)
        .execute(conn)
        .await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum SignedKeys {
    Device,
    CrossSigning,
}

impl SignedKeys {
    // All interpolated identifiers are constants. Bind the Matrix IDs and the signed JSON.
    fn columns(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Device => ("device_keys", "device_id", "device_hash"),
            Self::CrossSigning => ("cross_signing_keys", "key_type", "type_hash"),
        }
    }

    async fn get(self, store: &MySqlStore, user: &UserId, key: &str) -> Result<Option<Value>> {
        let (table, name, hash) = self.columns();
        let sql = format!(
            "SELECT key_json FROM {table}
             WHERE user_hash=UNHEX(SHA2(?,256)) AND {hash}=UNHEX(SHA2(?,256))
               AND user_id=? AND {name}=?"
        );
        let user = user.as_str().as_bytes();
        let key = key.as_bytes();
        let json: Option<Json<Value>> = sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(user)
            .bind(key)
            .bind(user)
            .bind(key)
            .fetch_optional(&store.pool)
            .await?;
        Ok(json.map(|value| value.0))
    }

    async fn set(self, store: &MySqlStore, user: &UserId, key: &str, value: &Value) -> Result<()> {
        let mut tx = store.pool.begin().await?;
        self.set_in(&mut tx, user, key, value).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn set_in(
        self,
        tx: &mut Transaction<'_, MySql>,
        user: &UserId,
        key: &str,
        value: &Value,
    ) -> Result<()> {
        let (table, name, hash) = self.columns();
        let user = user.as_str().as_bytes();
        let key = key.as_bytes();
        // A duplicate digest locks the existing row. Update it only when the
        // complete identity matches; report any collision before committing.
        let same_identity =
            format!("{table}.user_id=incoming.user_id AND {table}.{name}=incoming.{name}");
        let insert = format!(
            "INSERT INTO {table} (user_id,{name},key_json,updated_ts) VALUES (?,?,?,?) AS incoming
             ON DUPLICATE KEY UPDATE key_json=IF({same_identity},incoming.key_json,{table}.key_json),
             updated_ts=IF({same_identity},incoming.updated_ts,{table}.updated_ts)"
        );
        sqlx::query(AssertSqlSafe(insert))
            .bind(user)
            .bind(key)
            .bind(Json(value))
            .bind(now_ts())
            .execute(&mut **tx)
            .await?;
        let exact = format!(
            "SELECT user_id=? AND {name}=? FROM {table}
             WHERE user_hash=UNHEX(SHA2(?,256)) AND {hash}=UNHEX(SHA2(?,256)) FOR SHARE"
        );
        let same: bool = sqlx::query_scalar(AssertSqlSafe(exact))
            .bind(user)
            .bind(key)
            .bind(user)
            .bind(key)
            .fetch_one(&mut **tx)
            .await?;
        if !same {
            return Err(Error::Refused(
                "signed key identity digest collision".into(),
            ));
        }
        Ok(())
    }
}

impl MySqlStore {
    pub async fn set_device_keys(
        &self,
        user: &UserId,
        device: &DeviceId,
        keys: &Value,
    ) -> Result<()> {
        SignedKeys::Device
            .set(self, user, device.as_str(), keys)
            .await
    }

    pub async fn get_device_keys(&self, user: &UserId, device: &DeviceId) -> Result<Option<Value>> {
        SignedKeys::Device.get(self, user, device.as_str()).await
    }

    pub async fn all_device_keys(&self, user: &UserId) -> Result<Vec<(OwnedDeviceId, Value)>> {
        let user = user.as_str().as_bytes();
        let rows: Vec<(String, Json<Value>)> = sqlx::query_as(
            "SELECT CONVERT(device_id USING utf8mb4),key_json FROM device_keys
             WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        )
        .bind(user)
        .bind(user)
        .fetch_all(&self.pool)
        .await?;
        // MySQL filesort can compare just max_sort_length bytes of a BLOB.
        let mut devices: Vec<_> = rows
            .into_iter()
            .map(|(device, keys)| (OwnedDeviceId::from(device), keys.0))
            .collect();
        devices.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        Ok(devices)
    }

    pub async fn delete_device_keys(&self, user: &UserId, device: &DeviceId) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::delete_device_keys_in(&mut tx, user, device).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn delete_device_keys_in(
        tx: &mut Transaction<'_, MySql>,
        user: &UserId,
        device: &DeviceId,
    ) -> Result<()> {
        let user = user.as_str().as_bytes();
        let device = device.as_str().as_bytes();
        sqlx::query(
            "DELETE FROM device_keys WHERE user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
             AND user_id=? AND device_id=?",
        )
        .bind(user)
        .bind(device)
        .bind(user)
        .bind(device)
        .execute(&mut **tx)
        .await?;
        // The scopes serialize uploads/claims. Their foreign keys cascade to both
        // the one-time and fallback rows, including devices with no signed key.
        sqlx::query(
            "DELETE FROM one_time_key_scopes WHERE user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
             AND user_id=? AND device_id=?",
        )
        .bind(user)
        .bind(device)
        .bind(user)
        .bind(device)
        .execute(&mut **tx)
        .await?;
        sqlx::query(DELETE_SIGNATURES)
            .bind(user)
            .bind(device)
            .bind(user)
            .bind(device)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub async fn keys_without_device(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT CONVERT(k.user_id USING utf8mb4),CONVERT(k.device_id USING utf8mb4) FROM device_keys k
             JOIN users u ON u.user_hash=k.user_hash AND u.user_id=k.user_id
             WHERE NOT EXISTS (SELECT 1 FROM devices d WHERE d.user_pk=u.id AND d.device_hash=k.device_hash
                               AND d.device_id=k.device_id)",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut found = rows
            .into_iter()
            .map(|(user, device)| Ok((decode_user(user)?, OwnedDeviceId::from(device))))
            .collect::<Result<Vec<_>>>()?;
        found.sort_unstable();
        Ok(found)
    }

    pub async fn set_cross_signing_key(
        &self,
        user: &UserId,
        key_type: &str,
        key: &Value,
    ) -> Result<()> {
        SignedKeys::CrossSigning
            .set(self, user, key_type, key)
            .await
    }

    pub async fn get_cross_signing_key(
        &self,
        user: &UserId,
        key_type: &str,
    ) -> Result<Option<Value>> {
        SignedKeys::CrossSigning.get(self, user, key_type).await
    }

    pub async fn keys_of_users(
        &self,
        users: &[OwnedUserId],
    ) -> Result<HashMap<OwnedUserId, UserKeys>> {
        let mut found: HashMap<OwnedUserId, UserKeys> = HashMap::new();
        if users.is_empty() {
            return Ok(found);
        }
        let wanted: BTreeSet<_> = users.iter().collect();
        // Both reads see the same state of the tables.
        let mut tx = self.pool.begin().await?;
        for keys in [SignedKeys::Device, SignedKeys::CrossSigning] {
            let (table, name, _) = keys.columns();
            let rows: Vec<(String, String, Json<Value>)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT CONVERT(k.user_id USING utf8mb4),CONVERT(k.{name} USING utf8mb4),k.key_json FROM {table} k
                 JOIN JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) wanted
                   ON k.user_hash=UNHEX(SHA2(CAST(wanted.id AS BINARY),256)) AND k.user_id=CAST(wanted.id AS BINARY)"
            )))
            .bind(Json(&wanted))
            .fetch_all(&mut *tx)
            .await?;
            for (user, key, value) in rows {
                let of = found.entry(decode_user(user)?).or_default();
                match keys {
                    SignedKeys::Device => {
                        of.devices.insert(key.into(), value.0);
                    }
                    SignedKeys::CrossSigning => {
                        of.of_user.insert(key, value.0);
                    }
                }
            }
        }
        tx.commit().await?;
        Ok(found)
    }

    pub async fn change_user_keys(
        &self,
        user: &UserId,
        change: &UserKeysChange,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        for (device, keys) in &change.devices {
            match keys {
                Some(keys) => {
                    SignedKeys::Device
                        .set_in(&mut tx, user, device.as_str(), keys)
                        .await?;
                }
                None => Self::delete_device_keys_in(&mut tx, user, device).await?,
            }
        }
        for (key_type, key) in &change.of_user {
            if let Some(key) = key {
                SignedKeys::CrossSigning
                    .set_in(&mut tx, user, key_type, key)
                    .await?;
                continue;
            }
            let (user, key_type) = (user.as_str().as_bytes(), key_type.as_bytes());
            sqlx::query(
                "DELETE FROM cross_signing_keys WHERE user_hash=UNHEX(SHA2(?,256)) AND type_hash=UNHEX(SHA2(?,256))
                 AND user_id=? AND key_type=?",
            )
            .bind(user)
            .bind(key_type)
            .bind(user)
            .bind(key_type)
            .execute(&mut *tx)
            .await?;
        }
        for key in &change.unsigned {
            delete_signatures(&mut tx, user, key).await?;
        }
        for s in &change.signatures {
            add_signature(&mut tx, user, s).await?;
        }
        let mut at = None;
        for other in change.others_signed(user) {
            at = Some(device_lists::record_change(&mut tx, other, None, Some(user)).await?);
        }
        if change.report {
            at = Some(device_lists::record_change(&mut tx, user, None, None).await?);
        }
        for news in &change.news {
            at = Some(device_lists::record_news(&mut tx, user, news).await?);
        }
        tx.commit().await?;
        Ok(at)
    }

    pub async fn add_key_signature(
        &self,
        target_user: &UserId,
        target_key: &str,
        signing_user: &UserId,
        signing_key: &str,
        signature: &str,
    ) -> Result<()> {
        let signature = KeySignature {
            target_user: target_user.to_owned(),
            target_key: target_key.to_owned(),
            key_id: signing_key.to_owned(),
            signature: signature.to_owned(),
        };
        let mut tx = self.pool.begin().await?;
        add_signature(&mut tx, signing_user, &signature).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn key_signatures(
        &self,
        target_user: &UserId,
        target_key: &str,
    ) -> Result<Vec<(OwnedUserId, String, String)>> {
        let target_user = target_user.as_str().as_bytes();
        let target_key = target_key.as_bytes();
        let rows: Vec<(String,String,String)> = sqlx::query_as(
            "SELECT CONVERT(signing_user_id USING utf8mb4),CONVERT(signing_key_id USING utf8mb4),signature
             FROM key_signatures WHERE target_user_hash=UNHEX(SHA2(?,256)) AND target_key_hash=UNHEX(SHA2(?,256))
               AND target_user_id=? AND target_key_id=?",
        )
        .bind(target_user)
        .bind(target_key)
        .bind(target_user)
        .bind(target_key)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(user, key, signature)| Ok((decode_user(user)?, key, signature)))
            .collect()
    }

    /// Return a device once, even when its owner signed it with several keys.
    pub async fn owner_signed_devices(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>> {
        let rows: Vec<(String,String)> = sqlx::query_as(
            "SELECT CONVERT(d.user_id USING utf8mb4),CONVERT(d.device_id USING utf8mb4) FROM device_keys d
             WHERE EXISTS (
               SELECT 1 FROM key_signatures s WHERE s.target_user_hash=d.user_hash AND s.target_key_hash=d.device_hash
               AND s.signing_user_hash=d.user_hash AND s.target_user_id=d.user_id AND s.target_key_id=d.device_id
               AND s.signing_user_id=d.user_id)",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut devices = Vec::with_capacity(rows.len());
        for (user, device) in rows {
            devices.push((decode_user(user)?, OwnedDeviceId::from(device)));
        }
        devices.sort_unstable();
        Ok(devices)
    }
}

fn decode_user(value: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(value).map_err(|error| Error::Corrupt(error.to_string()))
}

#[cfg(test)]
mod tests;
