use std::time::Duration;

use ruma::{OwnedServerName, OwnedServerSigningKeyId};
use sqlx::{Connection, Executor, MySqlConnection, MySqlPool, mysql::MySqlPoolOptions};

use super::{
    MIGRATOR, MySqlStore,
    migrations::{CREATE_HISTORY, supported_server},
};
use crate::{KeyStore, LocalSigningKey, RemoteVerifyKey};

/// Open a restored fixture without migrating or allowing writes.
pub(super) async fn read_only_store(url: &str) -> MySqlStore {
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION transaction_read_only=1, SESSION transaction_isolation='REPEATABLE-READ'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await
        .unwrap();
    MySqlStore::with_pool(pool)
}

#[test]
fn mysql_release_policy() {
    assert!(supported_server("8.4.13", "MySQL Community Server - GPL"));
    assert!(supported_server(
        "8.4.9-commercial",
        "MySQL Enterprise Server - Commercial"
    ));
    assert!(supported_server("8.4.13-0ubuntu0.26.04.2", "(Ubuntu)"));
    for (release, brand) in [
        ("8.4.13", "(Ubuntu)"),
        ("8.4.13-MariaDB", "(Ubuntu)"),
        ("8.4.13-0ubuntu0.26.04.2", "Percona Server (GPL)"),
        ("8.4.13-0ubuntu0.26.04.2-MariaDB", "(Ubuntu)"),
        ("8.4.13-1percona1", "MySQL Community Server - GPL"),
        ("8.0.40", "MySQL Community Server - GPL"),
        ("9.0.0", "MySQL Community Server - GPL"),
        ("8.4.x", "MySQL Community Server - GPL"),
        ("8.4.", "MySQL Community Server - GPL"),
        ("8.4.13", "Percona Server (GPL)"),
        ("10.6.1-MariaDB", "MariaDB Server"),
    ] {
        assert!(!supported_server(release, brand));
    }
}

fn key_id(version: &str) -> OwnedServerSigningKeyId {
    format!("ed25519:{version}").try_into().unwrap()
}

fn remote(server: &str, version: &str, timestamp: i64) -> RemoteVerifyKey {
    RemoteVerifyKey {
        server_name: OwnedServerName::try_from(server).unwrap(),
        key_id: key_id(version),
        verify_key_b64: format!("public{timestamp}"),
        valid_until_ts: timestamp,
        expired_ts: Some(timestamp - 1),
        fetched_ts: timestamp - 2,
        fetched_from: OwnedServerName::try_from(format!("source{timestamp}.test")).unwrap(),
        key_json: format!("{{ \"signed\" : \"雪{timestamp}\" }}\n"),
    }
}

async fn check_local_keys(store: &MySqlStore, peer: &MySqlStore) -> LocalSigningKey {
    let a = key_id("RACE");
    let b = key_id("race");
    let (a_won, b_won) = tokio::join!(
        store.try_initialize_local_signing_key(&a, "seed-A", 11),
        peer.try_initialize_local_signing_key(&b, "seed-B", 12),
    );
    let (a_won, b_won) = (a_won.unwrap(), b_won.unwrap());
    assert_ne!(a_won, b_won);
    let mut winner = if a_won {
        LocalSigningKey {
            key_id: a.clone(),
            seed_b64: "seed-A".into(),
            created_ts: 11,
            expired_ts: None,
        }
    } else {
        LocalSigningKey {
            key_id: b.clone(),
            seed_b64: "seed-B".into(),
            created_ts: 12,
            expired_ts: None,
        }
    };
    peer.add_local_signing_key(LocalSigningKey {
        seed_b64: "replacement".into(),
        ..winner.clone()
    })
    .await
    .unwrap();
    assert_eq!(
        store.local_signing_keys().await.unwrap(),
        vec![winner.clone()]
    );
    peer.expire_local_signing_key(winner.key_id.as_str(), 15)
        .await
        .unwrap();
    winner.expired_ts = Some(15);
    assert!(
        !store
            .try_initialize_local_signing_key(&winner.key_id, "reuse", 16)
            .await
            .unwrap()
    );
    assert!(
        store
            .try_initialize_local_signing_key(if a_won { &b } else { &a }, "new-id", 16)
            .await
            .unwrap()
    );
    assert_eq!(store.local_signing_keys().await.unwrap()[0], winner);
    winner
}

async fn check_remote_cache(store: &MySqlStore) {
    let k = remote("Example.test", "ALPHA", 10);
    let other_server = remote("example.test", "ALPHA", 11);
    let other_id = remote("Example.test", "alpha", 12);
    store
        .store_remote_verify_keys(vec![k.clone(), other_server.clone(), other_id.clone()])
        .await
        .unwrap();
    assert_eq!(
        store
            .remote_verify_keys(&other_server.server_name)
            .await
            .unwrap(),
        vec![other_server]
    );
    let filter = [k.key_id.to_string(), k.key_id.to_string(), "unknown".into()];
    assert_eq!(
        store
            .remote_verify_keys_for(&k.server_name, &filter)
            .await
            .unwrap(),
        vec![k.clone()]
    );
    assert_eq!(
        store
            .remote_verify_keys_for(&k.server_name, &[])
            .await
            .unwrap(),
        Vec::<RemoteVerifyKey>::new()
    );
    let mut updated = remote("Example.test", "ALPHA", 23);
    store
        .store_remote_verify_keys(vec![updated.clone(), k.clone()])
        .await
        .unwrap();
    assert_eq!(
        store.remote_verify_keys(&k.server_name).await.unwrap(),
        vec![updated.clone(), other_id]
    );
    updated.key_json = "{ \"updated\": true }".into();
    updated.expired_ts = None;
    store
        .store_remote_verify_keys(vec![updated.clone()])
        .await
        .unwrap();
    assert_eq!(
        store
            .remote_verify_keys_for(&k.server_name, &filter)
            .await
            .unwrap(),
        vec![updated.clone()]
    );

    let new = remote("rollback.test", "valid", 30);
    let too_long = remote("rollback.test", &"x".repeat(2049), 30);
    assert!(
        store
            .store_remote_verify_keys(vec![new.clone(), too_long])
            .await
            .is_err()
    );
    assert_eq!(
        store.remote_verify_keys(&new.server_name).await.unwrap(),
        Vec::<RemoteVerifyKey>::new()
    );
}

/// A client that hangs up drops its query. The connection is still waiting for the answer then
/// and must not be lost to the pool.
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_dropped_test"]
async fn a_dropped_query_does_not_keep_its_connection() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 1).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_dropped_test");
    let endless = sqlx::query("SELECT SLEEP(60)").execute(&db.pool);
    tokio::time::timeout(Duration::from_millis(200), endless)
        .await
        .unwrap_err();
    let next = sqlx::query_scalar::<_, i64>("SELECT 7").fetch_one(&db.pool);
    let answer = tokio::time::timeout(Duration::from_secs(20), next).await;
    assert_eq!(answer.expect("the pool lost its connection").unwrap(), 7);
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_test"]
async fn signing_key_store_and_migration_recovery() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut sql = MySqlConnection::connect(&url).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&mut sql)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_test");
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()",
    )
    .fetch_one(&mut sql)
    .await
    .unwrap();
    assert_eq!(tables, 0, "requires a fresh disposable database");

    sqlx::query("CREATE TABLE asaroton_signing_lock (singleton TINYINT PRIMARY KEY) ENGINE=MyISAM")
        .execute(&mut sql)
        .await
        .unwrap();
    let error = MySqlStore::connect(&url, 1).await.unwrap_err();
    assert!(error.to_string().contains("requires InnoDB"), "{error}");
    sqlx::query("RENAME TABLE asaroton_signing_lock TO foreign_table")
        .execute(&mut sql)
        .await
        .unwrap();
    let key = interrupted_first_migration(&mut sql, &url).await;
    // A table that predates its own journal entry cannot be adopted on upgrade.
    sqlx::query("CREATE TABLE filters (foreign_row INT) ENGINE=InnoDB")
        .execute(&mut sql)
        .await
        .unwrap();
    let error = MySqlStore::connect(&url, 1).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("filters has no migration history"),
        "{error}"
    );
    sqlx::query("RENAME TABLE filters TO foreign_filters")
        .execute(&mut sql)
        .await
        .unwrap();

    let (a, b) = tokio::join!(MySqlStore::connect(&url, 1), MySqlStore::connect(&url, 1));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.local_signing_keys().await.unwrap()[0], key);
    check_remote_cache(&b).await;
    a.close().await;
    b.close().await;
    let (versions, complete): (i64, bool) =
        sqlx::query_as("SELECT COUNT(*), MIN(success) FROM asaroton_mysql_migrations")
            .fetch_one(&mut sql)
            .await
            .unwrap();
    assert_eq!(versions, i64::try_from(MIGRATOR.iter().count()).unwrap());
    assert!(complete);
    sqlx::query("UPDATE asaroton_mysql_migrations SET checksum=UNHEX(REPEAT('00', 48)), success=FALSE WHERE version=1")
        .execute(&mut sql).await.unwrap();
    let error = MySqlStore::connect(&url, 1).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unexpected MySQL migration history"),
        "{error}"
    );
}

// Build the actual v1 schema from the historical SQL. Nothing from a later
// migration has been recorded or executed at the simulated point of interruption.
async fn interrupted_first_migration(sql: &mut MySqlConnection, url: &str) -> LocalSigningKey {
    let first = MIGRATOR.iter().next().unwrap();
    assert_eq!(first.version, 1);
    sqlx::query(CREATE_HISTORY)
        .execute(&mut *sql)
        .await
        .unwrap();
    sqlx::query("INSERT INTO asaroton_mysql_migrations (version, checksum, description, success) VALUES (1, ?, ?, FALSE)")
        .bind(first.checksum.as_ref()).bind(first.description.as_ref())
        .execute(&mut *sql).await.unwrap();
    sql.execute(first.sql.clone()).await.unwrap();
    sqlx::query("DROP TABLE remote_server_keys")
        .execute(&mut *sql)
        .await
        .unwrap();
    let a = MySqlStore::with_pool(MySqlPool::connect(url).await.unwrap());
    let b = MySqlStore::with_pool(MySqlPool::connect(url).await.unwrap());
    let key = check_local_keys(&a, &b).await;
    a.close().await;
    b.close().await;
    key
}
