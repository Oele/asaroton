//! SQLite key-storage tests with local files and independent connections.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::{Error, OneTimeKeyRow, sqlite::SqliteStore};
use ruma::{device_id, user_id};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

const ALG: &str = "signed_curve25519";

fn database() -> (TempDir, String) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("store.sqlite").display());
    (dir, url)
}

fn key(id: &str, value: &str) -> OneTimeKeyRow {
    OneTimeKeyRow {
        algorithm: ALG.to_owned(),
        key_id: id.to_owned(),
        key: json!({"key": value}),
    }
}

#[tokio::test]
async fn requires_an_explicit_disk_database() {
    for invalid in [
        "",
        "postgres://localhost/sample",
        "/tmp/store",
        "sqlite://",
        "sqlite::memory:",
        "sqlite://%3Amemory%3A",
        "sqlite:example?mode=memory",
        "sqlite:file::memory:",
    ] {
        assert!(SqliteStore::connect(invalid).await.is_err(), "{invalid}");
    }
    let (_dir, url) = database();
    assert!(
        SqliteStore::connect(&format!("{url}?mode=rw"))
            .await
            .is_err()
    );
    SqliteStore::connect(&format!("{url}?mode=rwc"))
        .await
        .unwrap()
        .close()
        .await;
    SqliteStore::connect(&format!("{url}?mode=rw"))
        .await
        .unwrap()
        .close()
        .await;
}

#[tokio::test]
async fn independent_claims_return_a_one_time_key_only_once() {
    let (_dir, url) = database();
    let a = SqliteStore::connect(&url).await.unwrap();
    let b = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@a:example.org");
    let device = device_id!("A");
    let original = key("1", "original");
    a.add_one_time_keys(user, device, std::slice::from_ref(&original))
        .await
        .unwrap();
    b.add_one_time_keys(user, device, &[key("1", "replacement")])
        .await
        .unwrap();
    assert_eq!(
        a.count_one_time_keys(user, device).await.unwrap(),
        [(ALG.to_owned(), 1)]
    );
    let (a_claim, b_claim) = tokio::join!(
        a.claim_one_time_key(user, device, ALG),
        b.claim_one_time_key(user, device, ALG),
    );
    let claimed: Vec<_> = [a_claim.unwrap(), b_claim.unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(claimed, [original]);
    a.close().await;
    b.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        reopened
            .claim_one_time_key(user, device, ALG)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn fallback_keys_survive_restart_and_can_be_replaced() {
    let (_dir, url) = database();
    let a = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@a:example.org");
    let device = device_id!("A");
    let first = key("1", "otk");
    let fallback = key("2", "fallback");
    a.set_fallback_keys(user, device, std::slice::from_ref(&fallback))
        .await
        .unwrap();
    a.add_one_time_keys(user, device, std::slice::from_ref(&first))
        .await
        .unwrap();
    assert_eq!(
        a.claim_one_time_key(user, device_id!("B"), ALG)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        a.claim_one_time_key(user, device, ALG).await.unwrap(),
        Some(first)
    );
    a.close().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        b.unused_fallback_algorithms(user, device).await.unwrap(),
        [ALG]
    );
    for _ in 0..2 {
        assert_eq!(
            b.claim_one_time_key(user, device, ALG).await.unwrap(),
            Some(fallback.clone())
        );
    }
    assert_eq!(
        b.unused_fallback_algorithms(user, device).await.unwrap(),
        Vec::<String>::new()
    );
    let replacement = key("3", "new fallback");
    b.set_fallback_keys(user, device, std::slice::from_ref(&replacement))
        .await
        .unwrap();
    assert_eq!(
        b.unused_fallback_algorithms(user, device).await.unwrap(),
        [ALG]
    );
    assert_eq!(
        b.claim_one_time_key(user, device, ALG).await.unwrap(),
        Some(replacement)
    );
}

#[tokio::test]
async fn held_writer_times_out_without_consuming_the_key_then_rollback_allows_claim() {
    let (_dir, url) = database();
    let store = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@a:example.org");
    let device = device_id!("A");
    let original = key("1", "original");
    store
        .add_one_time_keys(user, device, std::slice::from_ref(&original))
        .await
        .unwrap();
    let mut blocker = SqliteConnection::connect(&url).await.unwrap();
    let mut tx = blocker.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("DELETE FROM one_time_keys")
        .execute(&mut *tx)
        .await
        .unwrap();
    let failure = tokio::time::timeout(
        std::time::Duration::from_secs(8),
        store.claim_one_time_key(user, device, ALG),
    )
    .await
    .expect("bounded SQLite writer wait")
    .unwrap_err();
    assert!(failure.is_transient());
    let Error::Database(sqlx::Error::Database(failure)) = failure else {
        panic!("expected database writer contention, got {failure}");
    };
    assert_eq!(
        failure
            .code()
            .and_then(|code| code.parse::<u32>().ok())
            .map(|code| code & 0xff),
        Some(5) // SQLITE_BUSY, including extended result codes.
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        store.claim_one_time_key(user, device, ALG).await.unwrap(),
        Some(original)
    );
}

#[tokio::test]
async fn interrupted_upload_rolls_back_the_whole_batch() {
    let (_dir, url) = database();
    let store = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@a:example.org");
    let device = device_id!("A");
    let mut observer = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_second BEFORE INSERT ON one_time_keys WHEN NEW.key_id = '2'
                 BEGIN SELECT RAISE(ABORT, 'second insert interrupted'); END",
    )
    .execute(&mut observer)
    .await
    .unwrap();
    assert!(
        store
            .add_one_time_keys(user, device, &[key("1", "first"), key("2", "second")])
            .await
            .is_err()
    );
    assert_eq!(
        store.claim_one_time_key(user, device, ALG).await.unwrap(),
        None
    );
}

#[cfg(unix)]
#[tokio::test]
async fn new_database_and_sidecars_are_private_and_reopen_preserves_the_mode() {
    use std::os::unix::fs::PermissionsExt as _;
    let (dir, url) = database();
    let store = SqliteStore::connect(&url).await.unwrap();
    let permissions = |file: &str| {
        std::fs::metadata(dir.path().join(file))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    };
    assert_eq!(permissions("store.sqlite"), 0o600);
    assert_eq!(permissions("store.sqlite-wal"), 0o600);
    assert_eq!(permissions("store.sqlite-shm"), 0o600);
    store.close().await;
    std::fs::set_permissions(
        dir.path().join("store.sqlite"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    SqliteStore::connect(&url).await.unwrap().close().await;
    assert_eq!(permissions("store.sqlite"), 0o640);
}

#[tokio::test]
async fn concurrent_openers_initialize_a_new_database_once() {
    let (_dir, url) = database();
    let (a, b) = tokio::try_join!(SqliteStore::connect(&url), SqliteStore::connect(&url)).unwrap();
    let user = user_id!("@a:example.org");
    let device = device_id!("A");
    let original = key("1", "same-file");
    a.add_one_time_keys(user, device, std::slice::from_ref(&original))
        .await
        .unwrap();
    assert_eq!(
        b.claim_one_time_key(user, device, ALG).await.unwrap(),
        Some(original)
    );
}
