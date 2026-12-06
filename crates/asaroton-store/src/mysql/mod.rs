//! Oracle MySQL 8.4 / `InnoDB` pilot storage.

use sqlx::{
    MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};

use crate::{Error, Result};

mod migrations;
mod signing_keys;
#[cfg(test)]
mod tests;

pub use migrations::MIGRATOR;

/// Connection pool for the MySQL signing-key store.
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
