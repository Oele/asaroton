//! Check key history and the signed response after restoring an SQLite snapshot.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{KeyStore, LocalSigningKey, RemoteVerifyKey, sqlite::SqliteStore};
use ruma::server_name;
use std::{path::Path, process::Command};

include!("fixtures/signing_keys.rs");

#[tokio::test]
async fn first_openers_choose_one_local_signing_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::connect(&format!(
        "sqlite://{}",
        dir.path().join("keys.db").display()
    ))
    .await
    .unwrap();
    check_initial_signing_key(&store).await;
}

#[tokio::test]
async fn upgrade_snapshot_recovers_signing_keys_and_exact_notary_response() {
    let lab = tempfile::tempdir().unwrap();
    let db = lab.path().join("homeserver.sqlite");
    let backup = lab.path().join("before-upgrade.sqlite");
    let store = SqliteStore::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();

    let old = LocalSigningKey {
        key_id: "ed25519:first".try_into().unwrap(),
        seed_b64: "original-test-seed".into(),
        created_ts: 1,
        expired_ts: None,
    };
    store.add_local_signing_key(old.clone()).await.unwrap();
    let mut conflicting = old.clone();
    conflicting.seed_b64 = "conflicting-test-seed".into();
    store.add_local_signing_key(conflicting).await.unwrap();
    let remote = server_name!("remote.example");
    let key = RemoteVerifyKey {
        server_name: remote.to_owned(),
        key_id: "ed25519:one".try_into().unwrap(),
        verify_key_b64: "public-test-key".into(),
        valid_until_ts: 90,
        expired_ts: None,
        fetched_ts: 20,
        fetched_from: server_name!("notary.example").to_owned(),
        key_json: r#"{ "valid_until_ts": 90, "server_name": "remote.example" }"#.to_owned(),
    };
    let mut older = key.clone();
    older.valid_until_ts = 50;
    older.key_json = "{}".into();
    let mut other = key.clone();
    other.key_id = "ed25519:One".try_into().unwrap();
    store
        .store_remote_verify_keys(vec![key.clone(), older, other])
        .await
        .unwrap();

    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/sqlite-backup.py");
    let result = Command::new("python3")
        .arg("-I")
        .arg(script)
        .arg(&db)
        .arg(&backup)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    store
        .expire_local_signing_key(old.key_id.as_str(), 101)
        .await
        .unwrap();
    assert_eq!(
        store.local_signing_keys().await.unwrap()[0].expired_ts,
        Some(101)
    );
    store.close().await;

    let restored = SqliteStore::connect(&format!("sqlite://{}?mode=rw", backup.display()))
        .await
        .unwrap();
    assert_eq!(restored.local_signing_keys().await.unwrap(), vec![old]);
    assert_eq!(restored.remote_verify_keys(remote).await.unwrap().len(), 2);
    assert_eq!(
        restored
            .remote_verify_keys_for(remote, &["ed25519:one".into()])
            .await
            .unwrap(),
        vec![key]
    );
    assert_eq!(
        restored.remote_verify_keys_for(remote, &[]).await.unwrap(),
        Vec::<RemoteVerifyKey>::new()
    );
    restored.close().await;
}
