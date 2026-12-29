use std::collections::BTreeMap;

use ruma::{
    DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId, device_id, event_id,
    server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, MySqlConnection};

use crate::mysql::{MIGRATOR, MySqlStore, migrations::CREATE_HISTORY, tests::read_only_store};
use crate::{FederationStore, NewUser, OutboxKind, ToDeviceMessage};

fn alice() -> &'static UserId {
    user_id!("@alice:test")
}

fn bob() -> &'static UserId {
    user_id!("@bob:test")
}

fn sender() -> &'static UserId {
    user_id!("@sender:remote.test")
}

fn device(suffix: &str) -> OwnedDeviceId {
    OwnedDeviceId::from(format!("{}{suffix}", "雪".repeat(1100)))
}

fn event_type() -> String {
    format!("org.example.{}\0Last", "雪".repeat(1100))
}

fn recipient(user: &UserId, device: &DeviceId, body: Value) -> (OwnedUserId, OwnedDeviceId, Value) {
    (user.to_owned(), device.to_owned(), body)
}

async fn remote(
    store: &MySqlStore,
    origin: &ServerName,
    id: &str,
    rows: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
) -> crate::Result<Option<i64>> {
    store
        .add_remote_to_device_messages(origin, id, sender(), &event_type(), rows)
        .await
}

async fn page(
    store: &MySqlStore,
    user: &UserId,
    dev: &DeviceId,
    since: i64,
    to: i64,
    limit: usize,
) -> Vec<ToDeviceMessage> {
    store
        .to_device_messages(user, dev, since, to, limit)
        .await
        .unwrap()
}

async fn seed_legacy(conn: &mut MySqlConnection) {
    conn.execute(CREATE_HISTORY).await.unwrap();
    for migration in MIGRATOR.iter().take_while(|m| m.version <= 18) {
        conn.execute(migration.sql.clone()).await.unwrap();
        sqlx::query("INSERT INTO asaroton_mysql_migrations (version,checksum,description,success) VALUES (?,?,?,TRUE)")
            .bind(migration.version)
            .bind(migration.checksum.as_ref())
            .bind(migration.description.as_ref())
            .execute(&mut *conn)
            .await.unwrap();
    }
    conn.execute("INSERT INTO users (user_id,created_ts) VALUES ('@legacy:test',1)")
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO devices (user_pk,device_id,created_ts) SELECT id,'legacy',1 FROM users",
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO to_device_messages (stream_id,device_pk,sender,event_type,content,created_ts)
        SELECT 37,id,'@sender:remote.test','org.example.old','{}',1 FROM devices",
    )
    .await
    .unwrap();
}

async fn seed_accounts(store: &MySqlStore) {
    for user in [alice(), bob()] {
        store
            .create_user(NewUser {
                user_id: user.to_owned(),
                password_hash: None,
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None,
            })
            .await
            .unwrap();
        store.create_device(user, &device("A"), None).await.unwrap();
    }
    store
        .create_device(alice(), &device("a"), None)
        .await
        .unwrap();
}

const CLIENT_KEY: &str = "to_device:retry\0X";

async fn deliver_and_retry(store: &MySqlStore, peer: &MySqlStore) {
    let a = device("A");
    let missing = device_id!("removed");
    let origin = server_name!("remote.test");
    let id = format!("{}\0X", "message".repeat(500));
    assert_eq!(store.stream_positions().await.unwrap().to_device, 37);
    assert_eq!(
        store
            .add_to_device_message(alice(), missing, sender(), "absent", &Value::Null)
            .await
            .unwrap(),
        0
    );
    for (n, expected) in [(1, 38), (2, 39)] {
        assert_eq!(
            store
                .add_to_device_message(alice(), &a, sender(), &event_type(), &json!(n))
                .await
                .unwrap(),
            expected
        );
    }
    let rows = vec![
        recipient(alice(), &a, json!([null, "雪"])),
        recipient(alice(), missing, json!("gone")),
        recipient(bob(), &a, Value::Null),
    ];
    let (one, two) = tokio::join!(
        remote(store, origin, &id, rows.clone()),
        remote(peer, origin, &id, rows)
    );
    let mut replies = [one.unwrap(), two.unwrap()];
    replies.sort();
    assert_eq!(replies, [None, Some(41)]);
    for (origin, id) in [
        (origin, id.to_lowercase()),
        (server_name!("other.test"), id.clone()),
    ] {
        assert_eq!(remote(store, origin, &id, vec![]).await.unwrap(), Some(0));
        assert_eq!(remote(store, origin, &id, vec![]).await.unwrap(), None);
    }
    let case = page(store, alice(), &a, 38, 40, 1).await;
    assert_eq!(case.len(), 1);
    assert_eq!((case[0].stream_id, &case[0].content), (39, &json!(2)));
    assert_eq!(
        page(store, alice(), &a, 39, 40, 10).await[0].content,
        json!([null, "雪"])
    );
    assert_eq!(
        page(store, bob(), &a, 40, 41, usize::MAX).await[0].content,
        Value::Null
    );
    assert_eq!(page(store, alice(), &a, 40, 40, 5).await, []);
    assert_eq!(page(store, alice(), &a, 0, i64::MAX, 0).await, []);

    sqlx::raw_sql("CREATE TRIGGER fail_second BEFORE INSERT ON to_device_messages FOR EACH ROW
        BEGIN IF JSON_UNQUOTE(NEW.content)='second' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rollback'; END IF; END")
        .execute(&store.pool).await.unwrap();
    // The first statement inserts Alice's message. Bob's message at the start of
    // the second statement fails, so the first insert and any claim must roll back.
    let mut retry = vec![recipient(alice(), &a, json!("first"))];
    retry.extend((1..super::DELIVERY_CHUNK).map(|_| recipient(alice(), missing, Value::Null)));
    retry.push(recipient(bob(), &a, json!("second")));
    assert!(remote(store, origin, "retry", retry.clone()).await.is_err());
    let error = store
        .add_client_to_device_messages(
            alice(),
            Some(&a),
            CLIENT_KEY,
            "local",
            retry.clone(),
            BTreeMap::new(),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("fixture rollback"), "{error}");
    assert_eq!(
        peer.get_txn_event(alice(), Some(&a), CLIENT_KEY)
            .await
            .unwrap(),
        None
    );
    assert_eq!(peer.stream_positions().await.unwrap().to_device, 41);
    assert_eq!(page(peer, alice(), &a, 41, i64::MAX, 10).await, []);
    sqlx::raw_sql("DROP TRIGGER fail_second")
        .execute(&store.pool)
        .await
        .unwrap();
    assert_eq!(
        remote(peer, origin, "retry", retry).await.unwrap(),
        Some(43)
    );
    sqlx::query("UPDATE federation_received_to_device SET received_ts=10 WHERE message_id='retry'")
        .execute(&store.pool)
        .await
        .unwrap();
    assert_eq!(store.prune_received_to_device(10).await.unwrap(), 0);
    assert_eq!(store.prune_received_to_device(11).await.unwrap(), 1);
    assert_eq!(
        remote(
            store,
            origin,
            "retry",
            vec![recipient(alice(), missing, Value::Null)]
        )
        .await
        .unwrap(),
        Some(0)
    );
    assert_eq!(remote(store, origin, "retry", vec![]).await.unwrap(), None);
}

async fn acknowledge(store: &MySqlStore) {
    let a = device("A");
    let small = device("a");
    store
        .delete_to_device_messages_up_to(alice(), &a, 39)
        .await
        .unwrap();
    let waiting = page(store, alice(), &a, 0, i64::MAX, 10).await;
    assert_eq!(
        waiting.iter().map(|m| m.stream_id).collect::<Vec<_>>(),
        [40, 42]
    );
    assert_eq!(
        store
            .add_to_device_message(
                alice(),
                &small,
                sender(),
                &event_type(),
                &json!({"variant":true})
            )
            .await
            .unwrap(),
        44
    );
    store
        .delete_devices(alice(), std::slice::from_ref(&a), &[])
        .await
        .unwrap();
    store.create_device(alice(), &a, None).await.unwrap();
    assert_eq!(page(store, alice(), &a, 0, i64::MAX, 10).await, []);
    assert_eq!(
        store
            .add_to_device_message(
                alice(),
                &a,
                sender(),
                &event_type(),
                &json!("new incarnation")
            )
            .await
            .unwrap(),
        45
    );
    store
        .delete_to_device_messages_up_to(alice(), &a, 42)
        .await
        .unwrap();
    store
        .delete_to_device_messages_up_to(bob(), &a, 41)
        .await
        .unwrap();
    let temporary = device_id!("temp");
    store.create_device(bob(), temporary, None).await.unwrap();
    assert_eq!(
        store
            .add_to_device_message(bob(), temporary, sender(), "temporary", &json!(false))
            .await
            .unwrap(),
        46
    );
    store
        .delete_to_device_messages_up_to(bob(), temporary, 46)
        .await
        .unwrap();
}

const BATCH_START: i64 = 46;
const BATCH_END: i64 = 303;

async fn batch_across_chunks(store: &MySqlStore, peer: &MySqlStore) {
    let temporary = device_id!("temp");
    let disappearing = device_id!("removed-during-delivery");
    store
        .create_device(bob(), disappearing, None)
        .await
        .unwrap();
    let mut deletion = peer.pool.begin().await.unwrap();
    sqlx::query("DELETE FROM devices WHERE device_id=?")
        .bind(disappearing.as_str().as_bytes())
        .execute(&mut *deletion)
        .await
        .unwrap();
    // Two pairs of missing recipients straddle the 128-row statement boundaries.
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    for index in 0..261 {
        if matches!(index, 127 | 128 | 255 | 256) {
            rows.push(recipient(bob(), disappearing, json!("removed")));
        } else {
            let payload = if index == 259 {
                (0..105).fold(json!("雪\0"), |child, _| Value::Array(vec![child]))
            } else {
                json!(index)
            };
            expected.push(payload.clone());
            rows.push(recipient(bob(), temporary, payload));
        }
    }
    let pending = remote(store, server_name!("remote.test"), "chunked", rows);
    tokio::pin!(pending);
    tokio::select! {
        result = &mut pending => panic!("delivery completed before the pending device deletion: {result:?}"),
        () = tokio::time::sleep(std::time::Duration::from_millis(40)) => {}
    }
    assert_eq!(
        peer.stream_positions().await.unwrap().to_device,
        BATCH_START
    );
    assert_eq!(
        page(peer, bob(), temporary, BATCH_START, i64::MAX, 10).await,
        []
    );
    deletion.commit().await.unwrap();
    assert_eq!(pending.await.unwrap(), Some(BATCH_END));
    let received = page(store, bob(), temporary, BATCH_START, BATCH_END, usize::MAX).await;
    assert_eq!(received.len(), expected.len());
    for ((message, content), position) in received.into_iter().zip(expected).zip(BATCH_START + 1..)
    {
        assert_eq!((message.stream_id, message.content), (position, content));
    }
    store
        .delete_to_device_messages_up_to(bob(), temporary, BATCH_END)
        .await
        .unwrap();
}

async fn deleted_after_lookup(store: &MySqlStore, peer: &MySqlStore) {
    let gone = device_id!("removed-after-lookup");
    let live = device_id!("temp");
    store.create_device(bob(), gone, None).await.unwrap();

    // Both sends have resolved their recipients before the other connection deletes one.
    let devices = store.list_devices(bob()).await.unwrap();
    for target in [gone, live] {
        assert!(
            devices
                .iter()
                .any(|d| d.device_id.as_str() == target.as_str())
        );
    }
    let rows = vec![
        recipient(bob(), gone, json!("removed")),
        recipient(bob(), live, json!("remote")),
    ];
    peer.delete_devices(bob(), &[gone.to_owned()], &[])
        .await
        .unwrap();

    for (target, position) in [(gone, 0), (live, BATCH_END + 1)] {
        assert_eq!(
            store
                .add_to_device_message(bob(), target, alice(), "local", &json!("local"))
                .await
                .unwrap(),
            position
        );
    }
    let origin = server_name!("remote.test");
    let id = "deleted-after-lookup";
    assert_eq!(
        remote(store, origin, id, rows.clone()).await.unwrap(),
        Some(BATCH_END + 2)
    );
    peer.create_device(bob(), gone, None).await.unwrap();
    assert_eq!(remote(peer, origin, id, rows).await.unwrap(), None);
    assert_eq!(page(peer, bob(), gone, 0, i64::MAX, 10).await, []);
    let received = page(peer, bob(), live, 0, i64::MAX, 10).await;
    assert_eq!(received.len(), 2);
    assert_eq!(received[0].content, json!("local"));
    assert_eq!(received[1].content, json!("remote"));
    // After acknowledging the sibling, even a row hidden by the device join
    // would cause the raw inbox maximum checked on reopen to change.
    store
        .delete_to_device_messages_up_to(bob(), live, BATCH_END + 2)
        .await
        .unwrap();
}

async fn client_delivery(store: &MySqlStore, peer: &MySqlStore) {
    async fn local(
        db: &MySqlStore,
        device: Option<&DeviceId>,
        messages: Vec<(OwnedUserId, OwnedDeviceId, Value)>,
    ) -> crate::Result<Option<i64>> {
        db.add_client_to_device_messages(
            alice(),
            device,
            CLIENT_KEY,
            "local",
            messages,
            BTreeMap::new(),
        )
        .await
    }

    let a = device("A");
    let temp = device_id!("temp");
    let rows = vec![recipient(bob(), temp, json!("local"))];
    let (one, two) = tokio::join!(
        local(store, Some(&a), rows.clone()),
        local(peer, Some(&a), rows.clone())
    );
    let mut replies = [one.unwrap(), two.unwrap()];
    replies.sort();
    assert_eq!(replies, [None, Some(BATCH_END + 3)]);

    // A device-less sender has its own scope, even when the last target disappeared.
    let gone = vec![recipient(bob(), device_id!("missing"), Value::Null)];
    assert_eq!(local(store, None, gone).await.unwrap(), Some(0));
    assert_eq!(local(peer, None, rows).await.unwrap(), None);
    let received = page(peer, bob(), temp, 0, i64::MAX, 10).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].sender, alice());
    assert_eq!(received[0].content, json!("local"));
    store
        .delete_to_device_messages_up_to(bob(), temp, BATCH_END + 3)
        .await
        .unwrap();
}

fn outbound(server: &ServerName, id: &str) -> Value {
    json!({
        "edu_type": "m.direct_to_device",
        "content": {
            "sender": alice(), "type": "m.test", "message_id": id,
            "messages": { (format!("@recipient:{server}")): {"*": {"id": id}} },
        }
    })
}

fn mixed_edus() -> BTreeMap<OwnedServerName, Value> {
    [
        (server_name!("one.test"), "first"),
        (server_name!("two.test"), "second"),
    ]
    .into_iter()
    .map(|(name, id)| (name.to_owned(), outbound(name, id)))
    .collect()
}

async fn mixed_delivery(store: &MySqlStore, peer: &MySqlStore) {
    let a = device("A");
    let temp = device_id!("temp");
    let send = || {
        store.add_client_to_device_messages(
            alice(),
            Some(&a),
            "to_device:mixed",
            "m.test",
            vec![recipient(bob(), temp, json!("mixed"))],
            mixed_edus(),
        )
    };
    // Fail after the local row and the first remote destination have been written.
    sqlx::raw_sql(
        "CREATE TRIGGER reject_second BEFORE INSERT ON federation_outbox FOR EACH ROW
         BEGIN IF JSON_UNQUOTE(JSON_EXTRACT(NEW.edu_json,'$.content.message_id'))='second'
         THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='outbox failure'; END IF; END",
    )
    .execute(&store.pool)
    .await
    .unwrap();
    let error = send().await.unwrap_err();
    assert!(error.to_string().contains("outbox failure"), "{error}");
    assert_eq!(
        peer.stream_positions().await.unwrap().to_device,
        BATCH_END + 3
    );
    assert_eq!(page(peer, bob(), temp, 0, i64::MAX, 10).await, []);
    assert_eq!(
        peer.get_txn_event(alice(), Some(&a), "to_device:mixed")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        peer.outbox_destinations().await.unwrap(),
        Vec::<OwnedServerName>::new()
    );
    sqlx::raw_sql("DROP TRIGGER reject_second")
        .execute(&store.pool)
        .await
        .unwrap();
    assert_eq!(send().await.unwrap(), Some(BATCH_END + 4));
    assert_eq!(send().await.unwrap(), None);
    let received = page(peer, bob(), temp, 0, i64::MAX, 10).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].content, json!("mixed"));
    store
        .delete_to_device_messages_up_to(bob(), temp, BATCH_END + 4)
        .await
        .unwrap();

    let name = server_name!("one.test");
    for (id, expected) in [("remote", Some(0)), ("duplicate", None)] {
        let queue = BTreeMap::from([(name.to_owned(), outbound(name, id))]);
        assert_eq!(
            peer.add_client_to_device_messages(
                alice(),
                Some(&a),
                "to_device:remote",
                "m.test",
                vec![],
                queue
            )
            .await
            .unwrap(),
            expected
        );
    }
}

async fn verify(store: &MySqlStore) {
    assert_eq!(
        store.stream_positions().await.unwrap().to_device,
        BATCH_END + 4
    );
    let a = device("A");
    for (scope, key) in [
        (Some(a.as_ref()), CLIENT_KEY),
        (None, CLIENT_KEY),
        (Some(a.as_ref()), "to_device:mixed"),
        (Some(a.as_ref()), "to_device:remote"),
    ] {
        assert_eq!(
            store
                .get_txn_event(alice(), scope, key)
                .await
                .unwrap()
                .as_deref(),
            Some(event_id!("$to_device"))
        );
    }
    for (name, edu) in mixed_edus() {
        let queued = store
            .outbox_for(&name, 0, 10, &["m.direct_to_device"])
            .await
            .unwrap();
        let mut expected = vec![OutboxKind::Edu(edu)];
        if name == server_name!("one.test") {
            expected.push(OutboxKind::Edu(outbound(&name, "remote")));
        }
        assert_eq!(
            queued.into_iter().map(|item| item.kind).collect::<Vec<_>>(),
            expected
        );
    }
    assert_eq!(store.max_to_device_stream_id().await.unwrap(), 45);
    for (user, dev, stream_id, content) in [
        (alice(), device("A"), 45, json!("new incarnation")),
        (alice(), device("a"), 44, json!({"variant":true})),
        (bob(), device("A"), 43, json!("second")),
    ] {
        assert_eq!(
            page(store, user, &dev, 0, i64::MAX, usize::MAX).await,
            [ToDeviceMessage {
                stream_id,
                sender: sender().to_owned(),
                event_type: event_type(),
                content
            }]
        );
    }
    let legacy = page(
        store,
        user_id!("@legacy:test"),
        device_id!("legacy"),
        0,
        i64::MAX,
        1,
    )
    .await;
    assert_eq!(legacy.len(), 1);
    assert_eq!(legacy[0].stream_id, 37);
    let mut known: Vec<(String,String)> = sqlx::query_as(
        "SELECT CONVERT(origin USING utf8mb4),CONVERT(message_id USING utf8mb4) FROM federation_received_to_device",
    ).fetch_all(&store.pool).await.unwrap();
    let id = format!("{}\0X", "message".repeat(500));
    let mut expected = vec![
        ("remote.test".to_owned(), id.to_lowercase()),
        ("other.test".to_owned(), id.clone()),
        ("remote.test".to_owned(), id),
        ("remote.test".to_owned(), "retry".to_owned()),
        ("remote.test".to_owned(), "chunked".to_owned()),
        ("remote.test".to_owned(), "deleted-after-lookup".to_owned()),
    ];
    expected.sort();
    known.sort();
    assert_eq!(known, expected);
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_to_device_test"]
async fn to_device_delivery_survives_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_TO_DEVICE").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_to_device_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_to_device_test", 0));
            seed_legacy(&mut conn).await;
            let store = MySqlStore::connect(&url, 3).await.unwrap();
            let peer = MySqlStore::connect(&url, 2).await.unwrap();
            seed_accounts(&store).await;
            deliver_and_retry(&store, &peer).await;
            acknowledge(&store).await;
            batch_across_chunks(&store, &peer).await;
            deleted_after_lookup(&store, &peer).await;
            client_delivery(&store, &peer).await;
            mixed_delivery(&store, &peer).await;
            peer.close().await;
            store.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_TO_DEVICE value"),
    };
    conn.close().await.unwrap();
    verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/to_device_numbers.rs"]
mod to_device_numbers;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_to_device_numbers_test"]
async fn messages_to_devices_are_numbered_from_where_the_server_says() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    to_device_numbers::check(&db).await;
    db.close().await;
}
