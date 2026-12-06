use sqlx::{Executor, MySqlConnection, MySqlPool, migrate::Migrator};

use crate::{Error, Result};

/// Embedded MySQL migration versions, SQL and checksums.
/// Apply these with [`super::MySqlStore::connect`], which recovers partially committed DDL.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations-mysql");

pub(super) fn supported_server(version: &str, distribution: &str) -> bool {
    let numeric = |value: &str| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    let (release, suffix) = version.split_once('-').unwrap_or((version, ""));
    if !release.strip_prefix("8.4.").is_some_and(numeric) {
        return false;
    }
    // Ubuntu's signed mysql-8.4 packages identify the distribution, not the
    // upstream edition, in @@version_comment. Require its package revision too.
    if distribution == "(Ubuntu)" {
        return suffix
            .split_once("ubuntu")
            .is_some_and(|(revision, package)| {
                numeric(revision) && package.split('.').all(numeric)
            });
    }
    matches!(suffix, "" | "commercial")
        && (distribution.starts_with("MySQL Community Server")
            || distribution.starts_with("MySQL Enterprise Server"))
}

pub(super) async fn run(pool: &MySqlPool) -> Result<()> {
    let mut conn = pool.acquire().await?;
    // A named lock belongs to this physical connection, even across DDL commits.
    // Close it on cancellation or error so it cannot return to the pool still locked.
    conn.close_on_drop();
    let (version, distribution, engine): (String, String, String) =
        sqlx::query_as("SELECT VERSION(), @@version_comment, @@default_storage_engine")
            .fetch_one(&mut *conn)
            .await?;
    if !supported_server(&version, &distribution) || !engine.eq_ignore_ascii_case("InnoDB") {
        return Err(Error::Refused(format!(
            "requires Oracle MySQL 8.4.x with InnoDB, found {version} ({distribution}), default engine {engine}"
        )));
    }
    sqlx::query("SET SESSION autocommit=1")
        .execute(&mut *conn)
        .await?;
    let locked: Option<i64> = sqlx::query_scalar(
        "SELECT GET_LOCK(SHA2(CONCAT('asaroton:migrations:', DATABASE()), 256), 30)",
    )
    .fetch_one(&mut *conn)
    .await?;
    if locked != Some(1) {
        return Err(Error::Interrupted(
            "could not acquire the MySQL migration lock".into(),
        ));
    }
    run_locked(&mut conn).await?;
    conn.close().await?;
    Ok(())
}

async fn run_locked(conn: &mut MySqlConnection) -> Result<()> {
    // Refuse existing nontransactional tables before publishing any history or key.
    let incompatible: Option<String> = sqlx::query_scalar(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE CAST(TABLE_SCHEMA AS BINARY) = CAST(DATABASE() AS BINARY)
         AND TABLE_NAME IN ('asaroton_mysql_migrations','asaroton_signing_lock',
                            'server_signing_keys','remote_server_keys')
         AND (ENGINE IS NULL OR ENGINE <> 'InnoDB') LIMIT 1",
    ).fetch_optional(&mut *conn).await?;
    if let Some(table) = incompatible {
        return Err(Error::Refused(format!(
            "MySQL table {table} requires InnoDB"
        )));
    }
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS asaroton_mysql_migrations (
            version BIGINT PRIMARY KEY, checksum BINARY(48) NOT NULL,
            description VARCHAR(255) NOT NULL, success BOOLEAN NOT NULL
         ) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4",
    )
    .execute(&mut *conn)
    .await?;

    let history: Vec<(i64, Vec<u8>, bool)> = sqlx::query_as(
        "SELECT version, checksum, success FROM asaroton_mysql_migrations ORDER BY version",
    )
    .fetch_all(&mut *conn)
    .await?;
    if history.is_empty() {
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT TABLE_NAME FROM information_schema.TABLES
             WHERE CAST(TABLE_SCHEMA AS BINARY) = CAST(DATABASE() AS BINARY)
             AND TABLE_NAME IN ('asaroton_signing_lock','server_signing_keys','remote_server_keys') LIMIT 1",
        ).fetch_optional(&mut *conn).await?;
        if let Some(table) = existing {
            return Err(Error::Refused(format!(
                "MySQL table {table} has no migration history"
            )));
        }
    }
    // The existing history must be an unmodified prefix. Only its last row may
    // be pending after a process died in the middle of an implicit DDL commit.
    for (index, (version, checksum, success)) in history.iter().enumerate() {
        let migration = MIGRATOR.migrations.get(index);
        if !migration.is_some_and(|m| m.version == *version && m.checksum.as_ref() == checksum)
            || (!success && index + 1 != history.len())
        {
            return Err(Error::Refused(format!(
                "unexpected MySQL migration history at version {version}"
            )));
        }
    }
    for (index, migration) in MIGRATOR.iter().enumerate() {
        match history.get(index) {
            Some((_, _, true)) => continue,
            Some((_, _, false)) => (),
            None => {
                sqlx::query("INSERT INTO asaroton_mysql_migrations (version, checksum, description, success) VALUES (?, ?, ?, FALSE)")
                    .bind(migration.version).bind(migration.checksum.as_ref())
                    .bind(migration.description.as_ref()).execute(&mut *conn).await?;
            }
        }
        conn.execute(migration.sql.clone()).await?;
        sqlx::query("UPDATE asaroton_mysql_migrations SET success=TRUE WHERE version=?")
            .bind(migration.version)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}
