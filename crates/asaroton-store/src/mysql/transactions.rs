//! Client send deduplication and the sender's unsigned transaction-ID echo.

use ruma::{DeviceId, EventId, OwnedEventId, UserId};
use sqlx::MySqlConnection;
use tokio::time::Instant;

use super::{MySqlStore, room_purge::by_ids};
use crate::{
    Error, Result, Ts, now_ts,
    old_rows::{PART, rest},
};

#[cfg(test)]
mod tests;

struct Scope<'a> {
    user: &'a [u8],
    device: &'a [u8],
}

impl<'a> Scope<'a> {
    fn new(user: &'a UserId, device: Option<&'a DeviceId>) -> Self {
        Self {
            user: user.as_str().as_bytes(),
            device: device.map_or("", DeviceId::as_str).as_bytes(),
        }
    }

    async fn lookup(&self, store: &MySqlStore, key: &str, echo: bool) -> Result<Option<String>> {
        let key = key.as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT CONVERT(IF(is_echo,txn_id,event_id) USING utf8mb4) FROM event_txn_ids
             WHERE user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
               AND is_echo=? AND lookup_hash=UNHEX(SHA2(?,256))
               AND user_id=? AND device_id=? AND IF(is_echo,event_id,txn_id)=?",
        )
        .bind(self.user)
        .bind(self.device)
        .bind(echo)
        .bind(key)
        .bind(self.user)
        .bind(self.device)
        .bind(key)
        .fetch_optional(&store.pool)
        .await?)
    }

    /// Keep the first association under the full, byte-exact key.
    async fn record(
        &self,
        conn: &mut MySqlConnection,
        txn_id: &str,
        event_id: &EventId,
        echo: bool,
    ) -> Result<bool> {
        let txn = txn_id.as_bytes();
        let event = event_id.as_str().as_bytes();
        sqlx::query(
            "INSERT INTO event_txn_ids (user_id,device_id,txn_id,event_id,is_echo,created_ts)
             VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=id",
        )
        .bind(self.user)
        .bind(self.device)
        .bind(txn)
        .bind(event)
        .bind(echo)
        .bind(now_ts())
        .execute(&mut *conn)
        .await?;
        // The upsert locks the winning row, including a concurrent first write.
        // Confirm the indexed digest matched the entire scope and protocol key.
        let (key, value) = if echo { (event, txn) } else { (txn, event) };
        let matching_value: Option<bool> = sqlx::query_scalar(
            "SELECT IF(is_echo,txn_id,event_id)=? FROM event_txn_ids
             WHERE user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
               AND is_echo=? AND lookup_hash=UNHEX(SHA2(?,256))
               AND user_id=? AND device_id=? AND IF(is_echo,event_id,txn_id)=? FOR UPDATE",
        )
        .bind(value)
        .bind(self.user)
        .bind(self.device)
        .bind(echo)
        .bind(key)
        .bind(self.user)
        .bind(self.device)
        .bind(key)
        .fetch_optional(conn)
        .await?;
        matching_value.ok_or_else(|| Error::Refused("transaction ID digest collision".into()))
    }
}

/// Note which event answers a client's transaction ID, and the ID to echo with that event.
pub(super) async fn record(
    conn: &mut MySqlConnection,
    user: &UserId,
    device: Option<&DeviceId>,
    txn_key: &str,
    event: &EventId,
    client_txn_id: Option<&str>,
) -> Result<()> {
    let scope = Scope::new(user, device);
    if scope.record(&mut *conn, txn_key, event, false).await?
        && let Some(client_id) = client_txn_id
    {
        scope.record(conn, client_id, event, true).await?;
    }
    Ok(())
}

/// A client retry must skip delivery even when the existing marker has the same value.
pub(super) async fn claim_to_device(
    conn: &mut MySqlConnection,
    sender: &UserId,
    device: Option<&DeviceId>,
    txn_key: &str,
) -> Result<bool> {
    let scope = Scope::new(sender, device);
    let key = txn_key.as_bytes();
    let result = sqlx::query(
        "INSERT INTO event_txn_ids (user_id,device_id,txn_id,event_id,is_echo,created_ts)
         VALUES (?,?,?,'$to_device',0,?)",
    )
    .bind(scope.user)
    .bind(scope.device)
    .bind(key)
    .bind(now_ts())
    .execute(&mut *conn)
    .await;
    match result {
        Ok(_) => return Ok(true),
        Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {}
        Err(error) => return Err(error.into()),
    }
    let exact: bool = sqlx::query_scalar(
        "SELECT user_id=? AND device_id=? AND txn_id=? FROM event_txn_ids
         WHERE user_hash=UNHEX(SHA2(?,256)) AND device_hash=UNHEX(SHA2(?,256))
           AND is_echo=0 AND lookup_hash=UNHEX(SHA2(?,256)) FOR SHARE",
    )
    .bind(scope.user)
    .bind(scope.device)
    .bind(key)
    .bind(scope.user)
    .bind(scope.device)
    .bind(key)
    .fetch_one(conn)
    .await?;
    if !exact {
        return Err(Error::Refused("transaction ID digest collision".into()));
    }
    Ok(false)
}

impl MySqlStore {
    pub async fn get_txn_event(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        txn: &str,
    ) -> Result<Option<OwnedEventId>> {
        Scope::new(user, device)
            .lookup(self, txn, false)
            .await?
            .map(|s| OwnedEventId::try_from(s).map_err(|e| Error::Corrupt(e.to_string())))
            .transpose()
    }

    pub async fn set_txn_event(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        txn_key: &str,
        event: &EventId,
        client_txn_id: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        record(&mut tx, user, device, txn_key, event, client_txn_id).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_event_txn_id(
        &self,
        event: &EventId,
        user: &UserId,
        device: Option<&DeviceId>,
    ) -> Result<Option<String>> {
        Scope::new(user, device)
            .lookup(self, event.as_str(), true)
            .await
    }

    pub async fn prune_txn_ids(&self, before: Ts) -> Result<u64> {
        // The highest number is not always the latest row: those of a converted database have
        // another order. So it looks at all of them, as on the other databases.
        let (mut after, mut gone) = (0, 0);
        loop {
            let started = Instant::now();
            let part: Vec<(i64, Ts)> = sqlx::query_as(
                "SELECT id,created_ts FROM event_txn_ids WHERE id>? ORDER BY id LIMIT ?",
            )
            .bind(after)
            .bind(PART)
            .fetch_all(&self.pool)
            .await?;
            let Some((last, _)) = part.last() else {
                return Ok(gone);
            };
            after = *last;
            let old = part.iter().filter(|row| row.1 < before);
            let old: Vec<i64> = old.map(|(id, _)| *id).collect();
            if !old.is_empty() {
                let mut tx = self.pool.begin().await?;
                gone += by_ids(
                    &mut tx,
                    "DELETE t FROM {part} STRAIGHT_JOIN event_txn_ids t FORCE INDEX (PRIMARY) ON t.id=part.id",
                    &old,
                )
                .await?
                .unsigned_abs();
                tx.commit().await?;
            }
            rest(started).await;
        }
    }
}
