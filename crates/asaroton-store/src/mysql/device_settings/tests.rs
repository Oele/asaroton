use ruma::{DeviceId, UserId, device_id, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate as asaroton_store;
use crate::{
    AccountDataStore, DehydratedDeviceUpload, E2eeStore, KeyNews, NewUser, OneTimeKeyRow, Pusher,
};

include!("../../../tests/fixtures/pusher_rejection.rs");

fn destination(user: &UserId, key: &str, token: Option<&str>) -> Pusher {
    Pusher {
        enabled: true,
        device_id: None,
        user_id: user.to_owned(),
        app_id: "org.example".into(),
        pushkey: key.into(),
        kind: "http".into(),
        app_display_name: "Client".into(),
        device_display_name: "Phone".into(),
        profile_tag: None,
        lang: "nl".into(),
        data: json!({"lang":"雪","flags":[1,null]}),
        access_token: token.map(str::to_owned),
    }
}

fn updated(user: &UserId) -> Pusher {
    Pusher {
        profile_tag: Some("updated".into()),
        ..destination(user, &"x".repeat(4097), Some("keep"))
    }
}

fn encrypted() -> Value {
    json!({"algorithm":"m.megolm.v1.aes-sha2","ciphertext":"local test payload"})
}

async fn write(db: &MySqlStore) {
    let store: &dyn E2eeStore = db;
    let user = user_id!("@owner:local.test");
    let other = user_id!("@other:local.test");
    let sender = user_id!("@sender:remote.test");
    let phone = device_id!("PHONE");
    let spare = device_id!("SPARE");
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
    db.create_device(user, phone, None).await.unwrap();
    db.create_device(user, spare, None).await.unwrap();
    assert!(
        store
            .set_dehydrated_device(user, device_id!("absent"), &json!({}))
            .await
            .is_err()
    );
    store
        .set_dehydrated_device(user, spare, &json!({"old":1}))
        .await
        .unwrap();
    store
        .set_dehydrated_device(user, phone, &encrypted())
        .await
        .unwrap();
    db.delete_devices(user, &[spare.to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(
        store.dehydrated_device(user).await.unwrap(),
        Some((phone.to_owned(), encrypted()))
    );
    db.delete_devices(user, &[phone.to_owned()], &[])
        .await
        .unwrap();
    db.create_device(user, phone, None).await.unwrap();
    assert!(store.dehydrated_device(user).await.unwrap().is_none());
    store
        .set_dehydrated_device(user, phone, &encrypted())
        .await
        .unwrap();

    let pusher = updated(user);
    store
        .set_pusher(destination(user, &pusher.pushkey, Some("old")))
        .await
        .unwrap();
    store.set_pusher(pusher.clone()).await.unwrap();
    store
        .set_pusher(destination(
            user,
            &format!("{} ", pusher.pushkey),
            Some("KEEP"),
        ))
        .await
        .unwrap();
    store
        .set_pusher(destination(user, "legacy", None))
        .await
        .unwrap();
    store
        .set_pusher(destination(other, &pusher.pushkey, None))
        .await
        .unwrap();
    for key in [&format!("{} ", pusher.pushkey), "legacy"] {
        store.delete_pusher(user, "org.example", key).await.unwrap();
    }
    assert_eq!(
        store.pushers(user).await.unwrap(),
        std::slice::from_ref(&pusher)
    );
    store
        .delete_pusher(other, "org.example", &pusher.pushkey)
        .await
        .unwrap();
    store
        .set_pusher(Pusher {
            kind: "email".into(),
            ..destination(other, "mail", None)
        })
        .await
        .unwrap();
    store
        .delete_pusher(other, "org.example", "mail")
        .await
        .unwrap();
    assert_eq!(store.pushers(other).await.unwrap(), Vec::<Pusher>::new());
    store
        .set_pusher(Pusher {
            kind: "email".into(),
            ..destination(other, "mail", None)
        })
        .await
        .unwrap();

    assert_eq!(
        store
            .add_device_list_change(user, Some(phone))
            .await
            .unwrap(),
        // After two devices of this account and one of the pushers' check that went.
        4
    );
    let at = store
        .add_to_device_message(user, phone, sender, "m.room.encrypted", &json!({"old":1}))
        .await
        .unwrap();
    let last = store
        .add_to_device_message(user, phone, sender, "m.room.encrypted", &encrypted())
        .await
        .unwrap();
    assert_eq!((at, last), (1, 2));
    store
        .delete_to_device_messages_up_to(user, phone, at)
        .await
        .unwrap();
    let previous = db.max_account_data_stream_id().await.unwrap();
    assert_eq!(
        store
            .set_push_rules(user, &json!({"global":{}}))
            .await
            .unwrap(),
        previous + 1
    );
}

fn upload(device: &DeviceId, data: &str) -> DehydratedDeviceUpload {
    let key = |id: &str| OneTimeKeyRow {
        algorithm: "alg".into(),
        key_id: id.into(),
        key: json!([device.as_str(), id]),
    };
    DehydratedDeviceUpload {
        user_id: user_id!("@recovery:local.test").to_owned(),
        device_id: device.to_owned(),
        display_name: Some(data.into()),
        device_data: json!({"encrypted":data}),
        device_keys: json!({"device_id":device.as_str()}),
        one_time_keys: vec![key("once")],
        fallback_keys: vec![key("fallback")],
        news: KeyNews {
            device: Some(device.to_owned()),
            edu: json!({}),
            servers: Vec::new(),
        },
    }
}

async fn check_replacement(db: &MySqlStore) {
    let store: &dyn E2eeStore = db;
    let user = user_id!("@recovery:local.test");
    let old = device_id!("OLD");
    let new = device_id!("NEW");
    let live = device_id!("LIVE");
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
    db.create_device(user, live, None).await.unwrap();
    let first = store
        .replace_dehydrated_device(upload(old, "first"))
        .await
        .unwrap()
        .unwrap();
    assert!(first.at.is_some() && first.removed.is_none());
    let last = store
        .add_to_device_message(user, old, user, "m.room.encrypted", &encrypted())
        .await
        .unwrap();
    let same = store
        .replace_dehydrated_device(upload(old, "second"))
        .await
        .unwrap()
        .unwrap();
    assert!(same.at.is_none() && same.removed.is_none());
    assert!(
        store
            .replace_dehydrated_device(upload(live, "conflict"))
            .await
            .unwrap()
            .is_none()
    );

    // Reject the final write, after the replacement has already staged its
    // encrypted data, one-time key and fallback key.
    sqlx::raw_sql(
        "CREATE TRIGGER reject_device_key BEFORE INSERT ON device_keys FOR EACH ROW
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rollback'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    for target in [old, new] {
        let mut rejected = upload(target, "rejected");
        rejected.device_keys = json!({"changed": true});
        rejected.one_time_keys[0].key_id = "rejected".into();
        rejected.fallback_keys[0].key = json!("rejected");
        let err = store.replace_dehydrated_device(rejected).await.unwrap_err();
        assert!(err.to_string().contains("fixture rollback"), "{err}");
    }
    sqlx::raw_sql("DROP TRIGGER reject_device_key")
        .execute(&db.pool)
        .await
        .unwrap();
    let saved = upload(old, "second");
    assert_eq!(
        store.dehydrated_device(user).await.unwrap(),
        Some((old.to_owned(), saved.device_data))
    );
    assert_eq!(
        store.get_device_keys(user, old).await.unwrap(),
        Some(saved.device_keys)
    );
    assert_eq!(
        store.count_one_time_keys(user, old).await.unwrap(),
        [("alg".to_owned(), 1)]
    );
    let inbox = store
        .to_device_messages(user, old, 0, last, 8)
        .await
        .unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].content, encrypted());
    assert!(db.get_device(user, new).await.unwrap().is_none());
    assert!(
        store
            .claim_one_time_key(user, new, "alg")
            .await
            .unwrap()
            .is_none()
    );

    let change = store
        .replace_dehydrated_device(upload(new, "third"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change.removed.as_deref(), Some(old));
    assert!(change.at.is_some());
    assert_eq!(
        store.get_device_keys(user, new).await.unwrap(),
        Some(upload(new, "third").device_keys)
    );
    assert!(db.get_device(user, old).await.unwrap().is_none());
    assert!(store.get_device_keys(user, old).await.unwrap().is_none());
    assert!(
        store
            .claim_one_time_key(user, old, "alg")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM to_device_messages WHERE stream_id=?")
            .bind(last)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    for id in ["once", "fallback"] {
        let key = store
            .claim_one_time_key(user, new, "alg")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(key.key, json!(["NEW", id]));
    }
}

async fn verify(db: &MySqlStore) {
    let store: &dyn E2eeStore = db;
    let user = user_id!("@owner:local.test");
    let other = user_id!("@other:local.test");
    let phone = device_id!("PHONE");
    assert_eq!(
        store.dehydrated_device(user).await.unwrap(),
        Some((phone.to_owned(), encrypted()))
    );
    assert_eq!(store.pushers(user).await.unwrap(), [updated(user)]);
    assert_eq!(store.users_with_pushers().await.unwrap(), [user.to_owned()]);
    assert_eq!(
        store.pushers(other).await.unwrap(),
        [Pusher {
            kind: "email".into(),
            ..destination(other, "mail", None)
        }]
    );
    // The device and both registrations (including the disabled one) stay gone.
    let recipient = user_id!("@push-rejection:example.org");
    assert!(db.get_device(recipient, phone).await.unwrap().is_none());
    assert_eq!(store.pushers(recipient).await.unwrap(), Vec::new());
    // The push rules immediately follow the deletion of the global ignore list.
    let ignore = db
        .account_data_since(recipient, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(ignore.data_type, "m.ignored_user_list");
    assert!(ignore.room_id.is_none() && ignore.is_deleted());
    let streams = db.stream_positions().await.unwrap();
    assert_eq!(
        (
            streams.to_device,
            streams.device_lists,
            streams.account_data
        ),
        // After the owner's key: a dehydrated device that is new, one that is gone, and the one in
        // its place. The uploads that failed have no news.
        (3, 7, ignore.stream_id + 1)
    );
    assert_eq!(
        store.get_push_rules(user).await.unwrap(),
        Some((json!({"global":{}}), streams.account_data))
    );
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 0, streams.device_lists)
            .await
            .unwrap(),
        [recipient, user, user_id!("@recovery:local.test")]
    );
    let rows = store
        .to_device_messages(user, phone, 0, streams.to_device, 8)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].stream_id, 2);
    assert_eq!(rows[0].sender, user_id!("@sender:remote.test"));
    assert_eq!(rows[0].content, encrypted());
    assert_eq!(
        store
            .to_device_messages(user, device_id!("SPARE"), 0, 2, 8)
            .await
            .unwrap(),
        Vec::<crate::ToDeviceMessage>::new()
    );
}

#[tokio::test]
#[ignore = "requires an isolated Oracle MySQL 8.4 device-settings fixture"]
async fn sync_inbox_and_device_settings_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_DEVICE_SETTINGS").as_deref() {
        Ok("1") => assert_eq!(db, "asaroton_device_settings_restored_test"),
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_device_settings_test", 0));
            let writer = MySqlStore::connect(&url, 2).await.unwrap();
            check_pusher_rejection(&writer).await.unwrap();
            write(&writer).await;
            check_replacement(&writer).await;
            writer.close().await;
        }
        _ => panic!("unexpected restore flag"),
    }
    let reader = crate::mysql::tests::read_only_store(&url).await;
    verify(&reader).await;
    reader.close().await;
}
