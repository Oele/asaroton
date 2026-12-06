//! Oracle MySQL 8.4 / `InnoDB` pilot storage.

use sqlx::{
    MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};

use crate::{Error, Result};

mod account_data;
mod accounts;
mod auth_rechecks;
mod event_graph;
mod event_reads;
mod event_updates;
mod events;
mod federation;
mod memberships;
mod migrations;
mod one_time_keys;
mod receipts;
mod relations;
mod room_directory;
mod room_purge;
mod room_store;
mod rooms;
mod session_refresh;
mod sessions;
mod signing_keys;
mod state;
mod sticky;
mod streams;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timeline_tests;
mod transactions;

pub use migrations::MIGRATOR;

/// Connection pool for the MySQL pilot store.
#[derive(Clone, Debug)]
pub struct MySqlStore {
    pool: MySqlPool,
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
            .connect_with(options)
            .await?;
        migrations::run(&pool).await?;
        Ok(Self { pool })
    }

    /// Wait for the pool to close.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}
