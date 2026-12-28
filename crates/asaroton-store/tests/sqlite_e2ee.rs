//! End-to-end encryption storage through the same trait as room sync and device management.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    DehydratedDeviceUpload, E2eeStore, KeyNews, NewPassword, NewUser, OneTimeKeyRow, Pusher,
    Result, SignOut, sqlite::SqliteStore,
};
use ruma::{DeviceId, UserId, device_id, user_id};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};

include!("fixtures/deactivation.rs");

#[tokio::test]
async fn a_deactivation_notes_what_is_left_to_do() {
    let (_dir, _url, store) = database().await;
    check_departures(&store).await;
}

include!("fixtures/user_keys.rs");

#[tokio::test]
async fn the_keys_of_users_are_read_and_changed_together() {
    let (_dir, _url, store) = database().await;
    check_user_keys(&store).await;
}

async fn database() -> (tempfile::TempDir, String, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("e2ee.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

fn account(user: &UserId) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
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
    db.create_user(account(alice)).await?;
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

    db.delete_devices(alice, &[a.to_owned()], &[]).await?;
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
async fn replacing_a_dehydrated_device_commits_the_inbox_and_keys_together() -> Result<()> {
    let (_dir, url, db) = database().await;
    let alice = user_id!("@alice:example.org");
    let phone = device_id!("PHONE");
    let a = device_id!("A");
    let b = device_id!("B");
    db.create_user(account(alice)).await?;
    db.create_device(alice, phone, Some("Phone")).await?;
    let algorithm = "signed_curve25519";
    let key = |id: &str| OneTimeKeyRow {
        algorithm: algorithm.to_owned(),
        key_id: id.to_owned(),
        key: json!({"key":id}),
    };
    let upload = |device: &DeviceId, id: &str| DehydratedDeviceUpload {
        user_id: alice.to_owned(),
        device_id: device.to_owned(),
        display_name: Some(id.to_owned()),
        device_data: json!({"encrypted":id}),
        device_keys: json!({"device_id":device,"keys":{"test":id}}),
        one_time_keys: vec![key(id)],
        fallback_keys: vec![key(&format!("{id}-fallback"))],
        news: KeyNews {
            device: Some(device.to_owned()),
            edu: json!({}),
            servers: Vec::new(),
        },
    };
    let first = db
        .replace_dehydrated_device(upload(a, "first"))
        .await?
        .unwrap();
    assert!(first.at.is_some() && first.removed.is_none());
    let msg = json!({"body":"waiting"});
    let at = db
        .add_to_device_message(alice, a, alice, "m.room.encrypted", &msg)
        .await?;
    let mut refresh = upload(a, "first");
    refresh.device_data = json!({"encrypted":"refreshed"});
    let same = db.replace_dehydrated_device(refresh).await?.unwrap();
    assert!(same.at.is_none() && same.removed.is_none());

    assert!(
        db.replace_dehydrated_device(upload(phone, "conflict"))
            .await?
            .is_none()
    );
    assert_eq!(
        db.get_device(alice, phone)
            .await?
            .unwrap()
            .display_name
            .as_deref(),
        Some("Phone")
    );
    let mut observer = SqliteConnection::connect(&url).await?;
    sqlx::query(
        "CREATE TRIGGER reject_device_key BEFORE INSERT ON device_keys
         BEGIN SELECT RAISE(ABORT, 'device key interrupted'); END",
    )
    .execute(&mut observer)
    .await?;
    for id in [a, b] {
        let result = db.replace_dehydrated_device(upload(id, "failed")).await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("device key interrupted")
        );
        assert_eq!(
            db.dehydrated_device(alice).await?,
            Some((a.to_owned(), json!({"encrypted":"refreshed"})))
        );
        assert_eq!(
            db.get_device(alice, a)
                .await?
                .unwrap()
                .display_name
                .as_deref(),
            Some("first")
        );
        assert!(db.get_device(alice, b).await?.is_none());
        assert_eq!(
            db.all_device_keys(alice).await?,
            [(a.to_owned(), upload(a, "first").device_keys)]
        );
        assert_eq!(
            db.count_one_time_keys(alice, a).await?,
            [(algorithm.to_owned(), 1)]
        );
        assert_eq!(db.claim_one_time_key(alice, b, algorithm).await?, None);
        let inbox = db.to_device_messages(alice, a, 0, at, 5).await?;
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].content, msg);
    }
    sqlx::query("DROP TRIGGER reject_device_key")
        .execute(&mut observer)
        .await?;
    assert_eq!(
        db.claim_one_time_key(alice, a, algorithm).await?,
        Some(key("first"))
    );
    assert_eq!(
        db.claim_one_time_key(alice, a, algorithm).await?,
        Some(key("first-fallback"))
    );

    let changed = db
        .replace_dehydrated_device(upload(b, "second"))
        .await?
        .unwrap();
    assert_eq!(changed.removed.as_deref(), Some(a));
    assert!(changed.at.is_some());
    assert!(db.get_device(alice, a).await?.is_none());
    assert_eq!(db.to_device_messages(alice, a, 0, at, 5).await?, []);
    assert_eq!(db.get_device_keys(alice, a).await?, None);
    assert_eq!(db.claim_one_time_key(alice, a, algorithm).await?, None);
    assert_eq!(
        db.dehydrated_device(alice).await?,
        Some((b.to_owned(), upload(b, "second").device_data))
    );
    assert_eq!(
        db.get_device_keys(alice, b).await?,
        Some(upload(b, "second").device_keys)
    );
    assert_eq!(
        db.claim_one_time_key(alice, b, algorithm).await?,
        Some(key("second"))
    );
    assert_eq!(
        db.claim_one_time_key(alice, b, algorithm).await?,
        Some(key("second-fallback"))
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
    db.create_user(account(alice)).await?;
    db.create_device(alice, phone, None).await?;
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
        e2ee.device_list_changes_since(
            ruma::user_id!("@viewer:lab.test"),
            begin.device_lists,
            change
        )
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

include!("fixtures/pusher_rejection.rs");

#[tokio::test]
async fn gateway_rejection_only_removes_the_unchanged_pusher() -> Result<()> {
    let (_dir, _url, db) = database().await;
    check_pusher_rejection(&db).await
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
    let new_password = |keep_token: Option<&str>| {
        Some(NewPassword {
            hash: "new".into(),
            keep_token: keep_token.map(str::to_owned),
        })
    };
    let how = SignOut {
        keep_device: Some(device_id!("ONE").to_owned()),
        new_password: new_password(Some("keep")),
    };
    db.sign_out(alice, &how, &[]).await?;
    assert_eq!(e2ee.pushers(alice).await?, [updated]);
    let how = SignOut {
        keep_device: None,
        new_password: new_password(None),
    };
    db.sign_out(alice, &how, &[]).await?;
    assert_eq!(
        e2ee.users_with_pushers().await?,
        Vec::<ruma::OwnedUserId>::new()
    );
    assert_eq!(e2ee.pushers(bob).await?, [mail]);
    e2ee.delete_pusher(bob, "org.example", "phone").await?;
    assert_eq!(e2ee.pushers(bob).await?, Vec::new());
    Ok(())
}
