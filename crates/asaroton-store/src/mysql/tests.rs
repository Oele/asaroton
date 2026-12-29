use std::time::Duration;

use ruma::{
    OwnedServerName, OwnedServerSigningKeyId, UserId, device_id, room_id, server_name, user_id,
};
use sqlx::{Connection, Executor, MySqlConnection, MySqlPool, mysql::MySqlPoolOptions};

use super::{
    MIGRATOR, MySqlStore,
    migrations::{CREATE_HISTORY, supported_server},
};
use crate::{
    AdminMediaStore, DestinationState, FederationDiagnostics, FederationStore, KeyStore,
    LocalSigningKey, MediaInfo, MediaStore, NewDeviceSession, NewUser, Pusher, RemoteVerifyKey,
    UserStore,
};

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

/// A call can also be dropped between sending BEGIN and reading the answer. What the next user of
/// that connection writes must not end up in the transaction that nobody is going to commit.
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_begin_test"]
async fn a_call_dropped_while_its_transaction_begins_leaves_the_connection_clean() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    // One connection, so that each write gets the one that the dropped call had.
    let db = MySqlStore::connect(&url, 1).await.unwrap();
    let elsewhere = MySqlPool::connect(&url).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&elsewhere)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_begin_test");
    // Dropped after one step, after two, and so on, with time in between for the database to
    // answer: one of them is the step that leaves BEGIN sent and not yet answered.
    for steps in 1..=8 {
        {
            let mut call = Box::pin(db.pool.begin());
            for _ in 0..steps {
                if futures::poll!(call.as_mut()).is_ready() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let name = format!("step {steps}");
        sqlx::query("INSERT INTO server_settings (name,value) VALUES (?,'')")
            .bind(&name)
            .execute(&db.pool)
            .await
            .unwrap();
        let there: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM server_settings WHERE name=?")
            .bind(&name)
            .fetch_one(&elsewhere)
            .await
            .unwrap();
        assert_eq!(there, 1, "written after a call dropped at step {steps}");
    }
}

/// Two sessions can hold the same gap in an index, and each then waits for the other to insert
/// there. `InnoDB` ends one of the two. If it is the store's, its caller must not notice.
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_deadlock_test"]
async fn a_write_that_lost_a_deadlock_runs_again() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 3).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_deadlock_test");
    let (ada, bob) = (user_id!("@ada:one.test"), user_id!("@bob:one.test"));
    for user in [ada, bob] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    }

    // InnoDB ends the transaction that has written the least: not this one.
    let mut other = db.pool.begin().await.unwrap();
    for n in 0..50 {
        sqlx::query("INSERT INTO server_settings (name,value) VALUES (?,'')")
            .bind(format!("test {n}"))
            .execute(&mut *other)
            .await
            .unwrap();
    }
    let bobs: i64 = sqlx::query_scalar("SELECT id FROM users WHERE user_id='@bob:one.test'")
        .fetch_one(&mut *other)
        .await
        .unwrap();
    let missing: Option<i64> =
        sqlx::query_scalar("SELECT id FROM devices WHERE user_pk=? FOR UPDATE")
            .bind(bobs)
            .fetch_optional(&mut *other)
            .await
            .unwrap();
    assert_eq!(missing, None);

    let store = db.clone();
    let login = tokio::spawn(async move {
        UserStore::create_device_session(
            &store,
            NewDeviceSession {
                user_id: ada,
                device_id: device_id!("ADA"),
                display_name: None,
                access_token: "ada's",
                access_expires_ts: None,
                refresh_token: None,
            },
        )
        .await
    });
    let waits = "SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE trx_state='LOCK WAIT'";
    tokio::time::timeout(Duration::from_secs(20), async {
        while sqlx::query_scalar::<_, i64>(waits)
            .fetch_one(&db.pool)
            .await
            .unwrap()
            == 0
        {
            // MySQL makes this list anew only if nobody has read it for 100 ms.
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the login waits for the gap");
    let deadlocks =
        "SELECT COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'";
    let before: i64 = sqlx::query_scalar(deadlocks)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO devices (user_pk,device_id,created_ts) VALUES (?,'BOB',1)")
        .bind(bobs)
        .execute(&mut *other)
        .await
        .unwrap();
    other.commit().await.unwrap();

    login.await.unwrap().unwrap();
    let after: i64 = sqlx::query_scalar(deadlocks)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(after > before, "the two did not meet");
    for (user, device) in [(ada, device_id!("ADA")), (bob, device_id!("BOB"))] {
        assert!(db.get_device(user, device).await.unwrap().is_some());
    }
    assert!(db.get_access_token("ada's").await.unwrap().is_some());
}

/// `MySQL` says of these no more than `HY000` or "read-only" in its SQLSTATE.
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_passing_test"]
async fn a_lock_timeout_and_a_full_table_are_passing_failures() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_passing_test");
    let mut other = db.pool.begin().await.unwrap();
    let mut conn = db.pool.acquire().await.unwrap();
    for setup in [
        "INSERT INTO server_settings (name,value) VALUES ('test',''),('kept','')",
        "SET SESSION innodb_lock_wait_timeout=1, SESSION max_heap_table_size=16384",
        "CREATE TEMPORARY TABLE small (value CHAR(250)) ENGINE=MEMORY",
    ] {
        sqlx::query(setup).execute(&mut *conn).await.unwrap();
    }
    let lock = "SELECT value FROM server_settings WHERE name='test' FOR UPDATE";
    sqlx::query(lock).execute(&mut *other).await.unwrap();
    let nowait = format!("{lock} NOWAIT");
    let fill = format!("INSERT INTO small VALUES {}('')", "(''),".repeat(5000));
    for (statement, number, passing) in [
        (lock, 1205, true),
        (nowait.as_str(), 3572, true),
        (fill.as_str(), 1114, true),
        (
            "SELECT /*+ MAX_EXECUTION_TIME(10) */ name FROM server_settings WHERE SLEEP(5)",
            3024,
            true,
        ),
        ("SET SESSION transaction_read_only=1", 0, true),
        ("DELETE FROM server_settings", 1792, true),
        ("SET SESSION transaction_read_only=0", 0, true),
        (
            "INSERT INTO server_settings (name,value) VALUES ('kept','')",
            1062,
            false,
        ),
        ("SELECT value FROM nowhere", 1146, false),
    ] {
        let result = sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
            .execute(&mut *conn)
            .await;
        let Err(error) = result else {
            assert_eq!(number, 0, "{statement:.80}");
            continue;
        };
        let found = error
            .as_database_error()
            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(sqlx::mysql::MySqlDatabaseError::number);
        assert_eq!(found, Some(number), "{error}");
        let error = crate::Error::from(error);
        assert_eq!(error.is_transient(), passing, "{error}");
    }
}

/// Without the hash that has the index, a write locks every row of its table.
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_own_row_test"]
async fn a_write_waits_for_its_own_row_only() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    let (server, busy) = (server_name!("one.test"), server_name!("busy.test"));
    let failing = DestinationState {
        retry_last_ts: Some(1),
        ..DestinationState::default()
    };
    for server in [server, busy] {
        db.set_destination_state(server, &failing).await.unwrap();
    }
    // Something to prune, and something of the busy one beside it.
    let gone = server_name!("gone.test");
    let typing = serde_json::json!({"edu_type": "m.typing", "content": {}});
    let to = [gone.to_owned(), busy.to_owned()];
    db.enqueue_edu(&to, &typing).await.unwrap();
    let down = DestinationState {
        failure_ts: Some(1),
        ..DestinationState::default()
    };
    db.set_destination_state(gone, &down).await.unwrap();
    for file in ["file", "busy"] {
        let file = MediaInfo {
            server_name: server.to_owned(),
            media_id: file.into(),
            user_id: None,
            content_type: None,
            size: Some(1),
            upload_name: None,
            sha256: None,
            created_ts: 1,
            uploaded_ts: Some(1),
            quarantined: false,
        };
        db.create_media(&file).await.unwrap();
    }
    let (user, someone) = (user_id!("@ann:one.test"), user_id!("@ben:one.test"));
    let pusher = |user: &UserId, key: &str| Pusher {
        enabled: true,
        device_id: None,
        user_id: user.to_owned(),
        app_id: "app".into(),
        pushkey: key.into(),
        kind: "http".into(),
        app_display_name: String::new(),
        device_display_name: String::new(),
        profile_tag: None,
        lang: "en".into(),
        data: serde_json::json!({}),
        access_token: None,
    };
    for (user, key) in [(user, "mine"), (someone, "mine"), (someone, "busy")] {
        db.set_pusher(pusher(user, key)).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO rooms (room_id,room_version,created_ts) VALUES ('!room:one.test','10',0)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let mut other = db.pool.begin().await.unwrap();
    for lock in [
        "SELECT id FROM federation_destinations
          WHERE destination_hash=UNHEX(SHA2('busy.test',256)) FOR UPDATE",
        "SELECT id FROM media WHERE server_hash=UNHEX(SHA2('one.test',256))
          AND media_hash=UNHEX(SHA2('busy',256)) FOR UPDATE",
        "SELECT 1 FROM pushers WHERE user_hash=UNHEX(SHA2('@ben:one.test',256))
          AND app_hash=UNHEX(SHA2('app',256)) AND pushkey_hash=UNHEX(SHA2('busy',256)) FOR UPDATE",
    ] {
        sqlx::query(lock).fetch_one(&mut *other).await.unwrap();
    }
    let writes = async {
        assert!(db.reset_destination_retry(server).await.unwrap());
        let rooms = [(room_id!("!room:one.test").to_owned(), 3)].into();
        db.acknowledge_transaction(server, &[], &rooms, 5)
            .await
            .unwrap();
        db.mark_media_accessed("one.test", "file", 9).await.unwrap();
        let held = db.quarantine_media("one.test", "file", Some("@op:one.test"));
        assert_eq!(held.await.unwrap(), 1);
        let lifted = db.quarantine_media("one.test", "file", None);
        assert_eq!(lifted.await.unwrap(), 1);
        db.protect_media("one.test", "file", true).await.unwrap();
        db.delete_pushers_of_others(user, "app", "mine")
            .await
            .unwrap();
        assert_eq!(db.prune_dead_outbox(2).await.unwrap(), 1);
    };
    tokio::time::timeout(Duration::from_secs(10), writes)
        .await
        .expect("a write waits for the row of another");
    other.rollback().await.unwrap();
    let state = db.destination_state(server).await.unwrap();
    assert_eq!(state.last_successful_ts, Some(5));
    let state = db.destination_state(busy).await.unwrap();
    assert_eq!(state, failing);
    let pushers = db.pushers(someone).await.unwrap();
    assert_eq!(pushers, [pusher(someone, "busy")]);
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
