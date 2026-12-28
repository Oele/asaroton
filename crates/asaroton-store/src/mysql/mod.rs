//! Oracle MySQL 8.4 / `InnoDB` storage.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use sqlx::{
    Connection, Executor, MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};

use crate::{Error, Result};

mod account_data;
mod account_email;
mod accounts;
mod auth_rechecks;
mod delayed_events;
mod device_keys;
mod device_lists;
mod device_settings;
mod e2ee;
mod event_graph;
mod event_reads;
mod event_store;
mod event_updates;
mod events;
mod external_identities;
mod federation;
mod key_backup;
mod media;
crate::event_resign::resign_store!(
    MySqlStore,
    MySql,
    pool,
    pool,
    MYSQL_CANDIDATES,
    "CONVERT(key_id USING utf8mb4)",
    " FOR UPDATE"
);
crate::forget_redacted::forget_redacted_store!(MySqlStore, MySql, pool, pool);
crate::event_media::event_media_store!(
    MySqlStore,
    MySql,
    pool,
    pool,
    i64,
    events::record_named_files,
    "id",
    "e.id=n.event_pk JOIN rooms h ON h.id=e.room_pk",
    "INSTR",
    (
        "event_relations r JOIN events t ON t.event_hash=r.target_hash AND t.event_id=r.target_id
          WHERE r.event_pk=e.id",
        "r.relation_type",
        "room_pk"
    ),
    (
        "m.server_hash=UNHEX(SHA2(",
        "m.media_hash=UNHEX(SHA2(",
        ",256))"
    )
);
crate::background::background_store!(
    MySqlStore,
    MySql,
    pool,
    pool,
    mysql_directory_sql,
    analyze_mysql,
    4_i64,
    MYSQL_LOCK_CURRENT,
    MYSQL_CHECK_EVENT,
    " FOR UPDATE"
);
crate::support::support_store!(MySqlStore, MySql, pool, pool);
crate::experimental::experimental_store!(
    MySqlStore,
    MySql,
    pool,
    pool,
    " AS new ON DUPLICATE KEY UPDATE msc3881=new.msc3881"
);
crate::server_name::server_name_store!(
    MySqlStore,
    MySql,
    pool,
    pool,
    " AS new ON DUPLICATE KEY UPDATE value=new.value",
    "SUBSTRING(user_id,LOCATE(_binary':',user_id)+1)",
    ("CONVERT(", " USING utf8mb4)")
);
crate::admin_media::impl_admin_media!(
    MySqlStore,
    MySql,
    pool,
    pool,
    "CONVERT(server_name USING utf8mb4)",
    "CONVERT(media_id USING utf8mb4)",
    "SIGNED",
    "BINARY user_id=",
    "",
    (
        "server_hash=UNHEX(SHA2(",
        "media_hash=UNHEX(SHA2(",
        ",256))"
    )
);
mod memberships;
mod migrations;
mod oauth;
mod one_time_keys;
mod receipts;
mod redactions;
mod registration;
mod relations;
mod room_directory;
mod room_purge;
mod room_store;
mod rooms;
mod rtc;
mod search;
mod search_index;
mod search_words;
mod session_refresh;
mod sessions;
mod signing_keys;
mod state;
mod sticky;
mod streams;
#[cfg(test)]
mod tests;
mod thread_subscriptions;
pub(crate) mod threepids;
#[cfg(test)]
mod timeline_tests;
mod to_device;
mod transactions;
mod user_lifecycle;
mod users;

pub use migrations::MIGRATOR;
pub(crate) use relations::relation_of_json;
pub(crate) use search_index::search_document;

/// How long a connection may take to be ready again after its query was dropped.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(2);

/// SQL for the text at `path` in the JSON of `column`. MySQL's functions fail on more than 100
/// levels of JSON, and with them the whole statement: with more brackets than that it is NULL, as
/// for what is no JSON, and for a null, of which `JSON_UNQUOTE` would make the text `null`.
pub(crate) fn json_text(column: &str, path: &str) -> String {
    let value = format!("JSON_EXTRACT({column},'{path}')");
    format!(
        "CASE WHEN CHAR_LENGTH({column})-CHAR_LENGTH(REPLACE(REPLACE({column},'{{',''),'[',''))<=100
              THEN IF(JSON_VALID({column}),
                      IF(JSON_TYPE({value})='NULL',NULL,JSON_UNQUOTE({value})),NULL) END"
    )
}

/// Connection pool for the MySQL store.
#[derive(Clone, Debug)]
pub struct MySqlStore {
    pub(super) pool: MySqlPool,
    search_plaintext: Arc<AtomicBool>,
    state_changes: crate::state_changes::StateChanges,
    own_name: crate::event_media::OwnName,
}

impl crate::Store for MySqlStore {
    fn migrate(&self) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(migrations::run(&self.pool))
    }
}

impl MySqlStore {
    /// Connect to a selected database, validate the engine and apply pending migrations.
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self> {
        if !url.starts_with("mysql://") || max_connections == 0 {
            return Err(Error::Refused(
                "expected a mysql:// URL and a positive pool size".into(),
            ));
        }
        let options: MySqlConnectOptions = url.parse()?;
        if options.get_database().is_none() {
            return Err(Error::Refused("MySQL requires a selected database".into()));
        }
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    // A published sync cursor must never include a dirty read.
                    sqlx::query(
                        "SET SESSION transaction_isolation='REPEATABLE-READ', SESSION autocommit=1",
                    )
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            })
            // A request that is dropped (its client hung up) drops its query half-way. sqlx then
            // reads off the rest of the answer when the connection comes back to the pool. It
            // waits for that without end: for as long as the query runs, and for ever if the
            // query was only half prepared. The pool would lose the connection. So close one
            // that does not answer; the server then rolls its transaction back.
            //
            // sqlx rolls a dropped transaction back itself, but not one that was dropped between
            // sending BEGIN and reading the answer: it counts a transaction only after that. The
            // next user of the connection would write in it, unseen by the others, and nobody
            // would commit that. So end whatever is open. Here, and not where transactions begin,
            // it holds for all of them.
            //
            // And a connection keeps its buffers as large as they once had to be: many megabytes
            // after the whole state of a very large room. Those that did not grow are left alone.
            .after_release(|conn, _| {
                Box::pin(async move {
                    let rollback = conn.execute("ROLLBACK");
                    let Ok(answered) = tokio::time::timeout(RELEASE_TIMEOUT, rollback).await else {
                        return Err(sqlx::Error::Protocol(
                            "a returned connection did not answer".into(),
                        ));
                    };
                    answered?;
                    conn.shrink_buffers();
                    Ok(true)
                })
            })
            .connect_with(options)
            .await?;
        migrations::run(&pool).await?;
        Ok(Self::with_pool(pool))
    }

    fn with_pool(pool: MySqlPool) -> Self {
        Self {
            pool,
            search_plaintext: Arc::default(),
            state_changes: crate::state_changes::StateChanges::default(),
            own_name: crate::event_media::OwnName::default(),
        }
    }

    pub fn set_search_plaintext(&self, enabled: bool) {
        self.search_plaintext.store(enabled, Ordering::Relaxed);
    }

    fn retain_search_plaintext(&self) -> bool {
        self.search_plaintext.load(Ordering::Relaxed)
    }

    /// Wait for the pool to close.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}

/// Settle what an event was sent for, in the transaction that stores it.
async fn settle_sent(
    conn: &mut sqlx::MySqlConnection,
    sent: &crate::SentAs,
    event: &ruma::EventId,
) -> crate::Result<()> {
    match sent {
        crate::SentAs::Request {
            user_id,
            device_id,
            txn_key,
            client_txn_id,
        } => {
            transactions::record(
                conn,
                user_id,
                device_id.as_deref(),
                txn_key,
                event,
                Some(client_txn_id),
            )
            .await
        }
        crate::SentAs::Delayed { delay_id, now, due } => {
            if delayed_events::sent(conn, delay_id, event, *now, *due).await? {
                Ok(())
            } else {
                Err(crate::Error::NotPending)
            }
        }
    }
}
