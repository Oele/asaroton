use ruma::{DeviceId, OwnedDeviceId, UserId, device_id, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use crate as asaroton_store;
use crate::OneTimeKeyRow;
use crate::mysql::{MySqlStore, tests::read_only_store};

include!("../../../tests/fixtures/user_keys.rs");

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_user_keys_test"]
async fn the_keys_of_users_are_read_and_changed_together() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    check_user_keys(&db).await;
    db.close().await;
}

fn owner() -> &'static UserId {
    user_id!("@remote:alpha.test")
}
fn other() -> &'static UserId {
    user_id!("@remote:bravo.test")
}
fn long_id(end: &str) -> String {
    format!("{}{end}", "雪".repeat(1400))
}
fn device(end: &str) -> OwnedDeviceId {
    OwnedDeviceId::from(long_id(end))
}
fn document(label: &str) -> Value {
    // The signed material can exceed the server's native JSON depth limit.
    let nested = (0..105).fold(json!(true), |leaf, _| Value::Array(vec![leaf]));
    json!({"user_id":owner(), "keys":{"ed25519:a":label}, "signatures":{"alpha.test":{"ed25519:s":"exact 雪"}},
           "algorithms":["a","b"],"extension":nested})
}
fn otk(algorithm: &str) -> OneTimeKeyRow {
    OneTimeKeyRow {
        algorithm: algorithm.to_owned(),
        key_id: "unclaimed".into(),
        key: json!({"key":"opaque fixture"}),
    }
}

async fn signed_documents(store: &MySqlStore, peer: &MySqlStore) {
    let a = device("A");
    let lower = device("a");
    let space = device("A ");
    let old = document("initial");
    let updated = document("updated");
    let (one, two) = tokio::join!(
        store.set_device_keys(owner(), &a, &old),
        peer.set_device_keys(owner(), &a, &updated),
    );
    one.unwrap();
    two.unwrap();
    let winner = store.get_device_keys(owner(), &a).await.unwrap().unwrap();
    assert!(winner == old || winner == updated);
    store.set_device_keys(owner(), &a, &updated).await.unwrap();
    store.set_device_keys(owner(), &lower, &old).await.unwrap();
    store
        .set_device_keys(owner(), &space, &json!(null))
        .await
        .unwrap();
    store
        .set_device_keys(other(), &a, &json!({"separate":true}))
        .await
        .unwrap();

    let upper_type = long_id("TYPE");
    store
        .set_cross_signing_key(owner(), &upper_type, &old)
        .await
        .unwrap();
    peer.set_cross_signing_key(owner(), &upper_type, &updated)
        .await
        .unwrap();
    store
        .set_cross_signing_key(owner(), &long_id("type"), &json!({}))
        .await
        .unwrap();
    store
        .set_cross_signing_key(other(), &upper_type, &json!({"owner":"bravo"}))
        .await
        .unwrap();

    for (target, key, signer, signer_key, sig) in [
        (owner(), a.as_str(), owner(), long_id("SIG"), "initial"),
        (owner(), a.as_str(), owner(), long_id("SIG"), "replacement"),
        (owner(), a.as_str(), owner(), long_id("sig"), "second"),
        (owner(), a.as_str(), other(), long_id("SIG"), "external"),
        (owner(), lower.as_str(), other(), long_id("sig"), "external"),
        (
            other(),
            a.as_str(),
            other(),
            long_id("other"),
            "external owner",
        ),
        (
            owner(),
            upper_type.as_str(),
            owner(),
            long_id("SIG"),
            "cross-signing target",
        ),
    ] {
        store
            .add_key_signature(target, key, signer, &signer_key, sig)
            .await
            .unwrap();
    }
}

async fn atomic_delete(store: &MySqlStore, peer: &MySqlStore) {
    let deleted = device_id!("removed");
    store
        .set_device_keys(owner(), deleted, &document("removed"))
        .await
        .unwrap();
    store
        .add_one_time_keys(owner(), deleted, &[otk("a"), otk("b")])
        .await
        .unwrap();
    store
        .set_fallback_keys(owner(), deleted, &[otk("a"), otk("fallback only")])
        .await
        .unwrap();
    store
        .add_key_signature(owner(), deleted.as_str(), owner(), "sig", "original")
        .await
        .unwrap();
    // A server failure while deleting scopes must also roll back removal of the signed key.
    sqlx::raw_sql(
        "CREATE TRIGGER fail_removal BEFORE DELETE ON one_time_key_scopes FOR EACH ROW
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test scope removal failure'",
    )
    .execute(&store.pool)
    .await
    .unwrap();
    assert!(store.delete_device_keys(owner(), deleted).await.is_err());
    sqlx::raw_sql("DROP TRIGGER fail_removal")
        .execute(&store.pool)
        .await
        .unwrap();
    assert_eq!(
        peer.get_device_keys(owner(), deleted).await.unwrap(),
        Some(document("removed"))
    );
    assert_eq!(
        peer.count_one_time_keys(owner(), deleted)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        peer.unused_fallback_algorithms(owner(), deleted)
            .await
            .unwrap()
            .len(),
        2
    );

    let (claim, removal) = tokio::join!(
        peer.claim_one_time_key(owner(), deleted, "a"),
        store.delete_device_keys(owner(), deleted),
    );
    removal.unwrap();
    if let Some(claimed) = claim.unwrap() {
        assert_eq!(claimed.key_id, "unclaimed");
    }
    // A device can upload or delete one-time/fallback keys before its signed key arrives.
    let absent = device_id!("no device key");
    store
        .add_one_time_keys(owner(), absent, &[otk("a")])
        .await
        .unwrap();
    store
        .set_fallback_keys(owner(), absent, &[otk("only")])
        .await
        .unwrap();
    store.delete_device_keys(owner(), absent).await.unwrap();
    store.delete_device_keys(owner(), absent).await.unwrap();
}

async fn verify(store: &MySqlStore) {
    let a = device("A");
    let lower = device("a");
    let space = device("A ");
    assert_eq!(
        store.get_device_keys(owner(), &a).await.unwrap(),
        Some(document("updated"))
    );
    assert_eq!(
        store.get_device_keys(owner(), &device("a ")).await.unwrap(),
        None
    );
    assert_eq!(
        store.all_device_keys(owner()).await.unwrap(),
        [
            (a.clone(), document("updated")),
            (space, json!(null)),
            (lower.clone(), document("initial"))
        ]
    );
    assert_eq!(
        store.owner_signed_devices().await.unwrap(),
        [
            (owner().to_owned(), a.clone()),
            (other().to_owned(), a.clone())
        ]
    );
    let ty = long_id("TYPE");
    assert_eq!(
        store.get_cross_signing_key(owner(), &ty).await.unwrap(),
        Some(document("updated"))
    );
    assert_eq!(
        store
            .get_cross_signing_key(owner(), &long_id("type"))
            .await
            .unwrap(),
        Some(json!({}))
    );
    assert_eq!(
        store.get_cross_signing_key(other(), &ty).await.unwrap(),
        Some(json!({"owner":"bravo"}))
    );
    assert_eq!(
        store
            .get_cross_signing_key(owner(), &long_id("TYPE "))
            .await
            .unwrap(),
        None
    );
    let mut signatures = store.key_signatures(owner(), a.as_str()).await.unwrap();
    signatures.sort_unstable();
    assert_eq!(
        signatures,
        [
            (owner().to_owned(), long_id("SIG"), "replacement".to_owned()),
            (owner().to_owned(), long_id("sig"), "second".to_owned()),
            (other().to_owned(), long_id("SIG"), "external".to_owned())
        ]
    );
    let gone: &DeviceId = device_id!("removed");
    assert_eq!(store.get_device_keys(owner(), gone).await.unwrap(), None);
    // The signatures of a device go with its keys.
    let of_gone = store.key_signatures(owner(), gone.as_str()).await.unwrap();
    assert!(of_gone.is_empty(), "{of_gone:?}");
    let counts:(i64,i64,i64,i64,i64)=sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM users),(SELECT COUNT(*) FROM devices),
         (SELECT COUNT(*) FROM one_time_key_scopes),(SELECT COUNT(*) FROM one_time_keys),(SELECT COUNT(*) FROM fallback_keys)",
    ).fetch_one(&store.pool).await.unwrap();
    assert_eq!(counts, (0, 0, 0, 0, 0));
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 device key database"]
async fn device_keys_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables): (String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_DEVICE_KEYS").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_device_keys_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_device_keys_test", 0));
            let store = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            signed_documents(&store, &peer).await;
            atomic_delete(&store, &peer).await;
            peer.close().await;
            store.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_DEVICE_KEYS value"),
    };
    verify(&reader).await;
    reader.close().await;
}
