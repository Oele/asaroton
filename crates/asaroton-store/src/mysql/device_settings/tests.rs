use ruma::{UserId, device_id, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{E2eeStore, NewUser, Pusher};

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
    db.delete_device(user, spare).await.unwrap();
    assert_eq!(
        store.dehydrated_device(user).await.unwrap(),
        Some((phone.to_owned(), encrypted()))
    );
    db.delete_device(user, phone).await.unwrap();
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
    store
        .delete_pushers_except_token(user, Some("keep"))
        .await
        .unwrap();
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
        .delete_pushers_except_token(other, None)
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
        1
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
    assert_eq!(
        store
            .set_push_rules(user, &json!({"global":{}}))
            .await
            .unwrap(),
        1
    );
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
    let streams = db.stream_positions().await.unwrap();
    assert_eq!(
        (
            streams.to_device,
            streams.device_lists,
            streams.account_data
        ),
        (2, 1, 1)
    );
    assert_eq!(
        store.get_push_rules(user).await.unwrap(),
        Some((json!({"global":{}}), 1))
    );
    assert_eq!(
        store
            .device_list_changes_since(0, streams.device_lists)
            .await
            .unwrap(),
        [user.to_owned()]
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
            write(&writer).await;
            writer.close().await;
        }
        _ => panic!("unexpected restore flag"),
    }
    let reader = crate::mysql::tests::read_only_store(&url).await;
    verify(&reader).await;
    reader.close().await;
}
