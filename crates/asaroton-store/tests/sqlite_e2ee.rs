//! End-to-end encryption storage through the same trait as room sync and device management.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{E2eeStore, NewUser, OneTimeKeyRow, Pusher, Result, sqlite::SqliteStore};
use ruma::{UserId, device_id, user_id};
use serde_json::json;

async fn database() -> (tempfile::TempDir, String, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("e2ee.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

fn pusher(owner: &UserId, key: &str, token: Option<&str>) -> Pusher {
    Pusher {
        enabled: true,
        device_id: None,
        user_id: owner.to_owned(),
        app_id: "org.example".into(),
        pushkey: key.into(),
        kind: "http".into(),
        app_display_name: "Client".into(),
        device_display_name: "Phone".into(),
        profile_tag: None,
        lang: "nl".into(),
        data: json!({"url":"https://example.org/push","metadata":[1,2,null]}),
        access_token: token.map(str::to_owned),
    }
}

#[tokio::test]
async fn device_deletion_removes_device_keys_and_dehydration_but_preserves_cross_signing()
-> Result<()> {
    let (_dir, url, db) = database().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.net");
    let a = device_id!("A");
    let b = device_id!("B");
    let e2ee: &dyn E2eeStore = &db;
    db.create_user(NewUser {
        user_id: alice.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await?;
    let encrypted = json!({"algorithm":"org.matrix.msc3814.v1.olm","device":"encrypted-data"});
    assert!(
        e2ee.set_dehydrated_device(alice, a, &encrypted)
            .await
            .is_err()
    );
    db.create_device(alice, a, None).await?;
    db.create_device(alice, b, None).await?;
    e2ee.set_dehydrated_device(alice, b, &json!({"old":true}))
        .await?;
    e2ee.set_dehydrated_device(alice, a, &encrypted).await?;
    let master = json!({"usage":["master"],"keys":{"ed25519:master":"test-key"}});
    e2ee.set_cross_signing_key(alice, "master", &json!({}))
        .await?;
    e2ee.set_cross_signing_key(alice, "master", &master).await?;
    let keys = json!({"device_id":"A","keys":{"ed25519:A":"test-data"}});
    e2ee.set_device_keys(alice, b, &json!({"device_id":"B"}))
        .await?;
    e2ee.set_device_keys(alice, a, &json!({})).await?;
    e2ee.set_device_keys(alice, a, &keys).await?;
    e2ee.add_key_signature(alice, "A", alice, "master", "first")
        .await?;
    e2ee.add_key_signature(alice, "A", alice, "master", "replaced")
        .await?;
    e2ee.add_key_signature(alice, "B", bob, "other", "peer")
        .await?;
    e2ee.add_key_signature(alice, "non-device", alice, "master", "unused")
        .await?;
    let key = OneTimeKeyRow {
        algorithm: "signed_curve25519".into(),
        key_id: "k".into(),
        key: json!({"key":"v"}),
    };
    e2ee.add_one_time_keys(alice, a, std::slice::from_ref(&key))
        .await?;
    e2ee.set_fallback_keys(alice, a, std::slice::from_ref(&key))
        .await?;
    db.close().await;

    let db = SqliteStore::connect(&url).await?;
    let e2ee: &dyn E2eeStore = &db;
    assert_eq!(
        e2ee.dehydrated_device(alice).await?,
        Some((a.to_owned(), encrypted))
    );
    assert_eq!(e2ee.get_device_keys(alice, a).await?, Some(keys.clone()));
    assert_eq!(
        e2ee.all_device_keys(alice).await?,
        [
            (a.to_owned(), keys),
            (b.to_owned(), json!({"device_id":"B"}))
        ]
    );
    assert_eq!(
        e2ee.key_signatures(alice, "A").await?,
        [(alice.to_owned(), "master".into(), "replaced".into())]
    );
    assert_eq!(
        e2ee.owner_signed_devices().await?,
        [(alice.to_owned(), a.to_owned())]
    );
    assert_eq!(
        e2ee.count_one_time_keys(alice, a).await?,
        [(key.algorithm.clone(), 1)]
    );
    assert_eq!(
        e2ee.unused_fallback_algorithms(alice, a).await?,
        [key.algorithm.as_str()]
    );

    // The device-management service removes the device and its credentials in this order.
    db.delete_device(alice, a).await?;
    e2ee.delete_device_keys(alice, a).await?;
    assert_eq!(e2ee.get_device_keys(alice, a).await?, None);
    assert_eq!(e2ee.dehydrated_device(alice).await?, None);
    assert_eq!(e2ee.owner_signed_devices().await?, Vec::new());
    assert_eq!(e2ee.count_one_time_keys(alice, a).await?, Vec::new());
    assert_eq!(
        e2ee.unused_fallback_algorithms(alice, a).await?,
        Vec::<String>::new()
    );
    assert!(
        e2ee.claim_one_time_key(alice, a, &key.algorithm)
            .await?
            .is_none()
    );
    assert!(e2ee.get_device_keys(alice, b).await?.is_some());
    assert_eq!(
        e2ee.get_cross_signing_key(alice, "master").await?,
        Some(master)
    );
    Ok(())
}

#[tokio::test]
async fn sync_reads_the_committed_key_changes_inbox_and_account_data_position() -> Result<()> {
    let (_dir, _url, db) = database().await;
    let e2ee: &dyn E2eeStore = &db;
    let alice = user_id!("@alice:example.org");
    let sender = user_id!("@bob:example.net");
    let phone = device_id!("PHONE");
    let begin = db.stream_positions().await?;
    let change = e2ee.add_device_list_change(alice, Some(phone)).await?;
    let msg = json!({"ciphertext":{"key":{"type":0,"body":"example"}}});
    let inbox = e2ee
        .add_to_device_message(alice, phone, sender, "m.room.encrypted", &msg)
        .await?;
    let rules = json!({"global":{"override":[],"content":[],"room":[]}});
    let position = e2ee.set_push_rules(alice, &rules).await?;
    let end = db.stream_positions().await?;
    assert_eq!(end.device_lists, change);
    assert_eq!(end.to_device, inbox);
    assert_eq!(end.account_data, position);
    assert_eq!(e2ee.max_device_list_stream_id().await?, change);
    assert_eq!(e2ee.max_to_device_stream_id().await?, inbox);
    assert_eq!(
        e2ee.device_list_changes_since(begin.device_lists, change)
            .await?,
        [alice.to_owned()]
    );
    let rows = e2ee
        .to_device_messages(alice, phone, begin.to_device, inbox, 5)
        .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (&rows[0].sender, &rows[0].content),
        (&sender.to_owned(), &msg)
    );
    assert_eq!(e2ee.get_push_rules(alice).await?, Some((rules, position)));
    e2ee.delete_to_device_messages_up_to(alice, phone, inbox)
        .await?;
    assert_eq!(
        e2ee.to_device_messages(alice, phone, begin.to_device, inbox, 5)
            .await?,
        Vec::new()
    );
    Ok(())
}

#[tokio::test]
async fn pusher_changes_preserve_other_users_and_respect_the_issuing_token() -> Result<()> {
    let (_dir, url, db) = database().await;
    let e2ee: &dyn E2eeStore = &db;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let updated = Pusher {
        access_token: Some("keep".into()),
        profile_tag: Some("new".into()),
        data: json!({"url":"https://example.org/v2"}),
        ..pusher(alice, "phone", Some("old"))
    };
    e2ee.set_pusher(pusher(alice, "phone", Some("old"))).await?;
    e2ee.set_pusher(updated.clone()).await?;
    e2ee.set_pusher(pusher(alice, "legacy", None)).await?;
    e2ee.set_pusher(pusher(alice, "tablet", Some("other")))
        .await?;
    let mail = Pusher {
        kind: "email".into(),
        ..pusher(bob, "phone", None)
    };
    e2ee.set_pusher(mail.clone()).await?;
    db.close().await;
    let db = SqliteStore::connect(&url).await?;
    let e2ee: &dyn E2eeStore = &db;
    assert_eq!(e2ee.users_with_pushers().await?, [alice.to_owned()]);
    e2ee.delete_pushers_except_token(alice, Some("keep"))
        .await?;
    assert_eq!(e2ee.pushers(alice).await?, [updated]);
    e2ee.delete_pushers_except_token(alice, None).await?;
    assert_eq!(
        e2ee.users_with_pushers().await?,
        Vec::<ruma::OwnedUserId>::new()
    );
    assert_eq!(e2ee.pushers(bob).await?, [mail]);
    e2ee.delete_pusher(bob, "org.example", "phone").await?;
    assert_eq!(e2ee.pushers(bob).await?, Vec::new());
    Ok(())
}
