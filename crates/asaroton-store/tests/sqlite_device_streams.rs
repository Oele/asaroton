//! SQLite device-list cursors and durable, recipient-specific to-device delivery.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use asaroton_store::{
    FederationStore, NewUser, OutboxKind, Result, RoomStore, ToDeviceMessage,
    sqlite::{MIGRATOR, SqliteStore},
};
use ruma::{
    DeviceId, OwnedDeviceId, OwnedServerName, UserId, device_id, event_id, server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
use tempfile::{TempDir, tempdir};

async fn open() -> (TempDir, String, SqliteStore) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("store.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

async fn seed_devices(db: &SqliteStore, user: &UserId, devices: &[&DeviceId]) -> Result<()> {
    db.create_user(NewUser {
        user_id: user.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await?;
    for device in devices {
        db.create_device(user, device, None).await?;
    }
    Ok(())
}

// Model the service resolving a wildcard before a concurrent deletion commits.
async fn delete_after_selection(
    db: &SqliteStore,
    user: &UserId,
) -> Result<(OwnedDeviceId, OwnedDeviceId)> {
    seed_devices(db, user, &[device_id!("A"), device_id!("B")]).await?;
    let selected = db.list_devices(user).await?;
    assert_eq!(selected.len(), 2);
    let removed = &selected[0].device_id;
    let kept = &selected[1].device_id;
    // The device ID still exists on another account.
    seed_devices(db, user_id!("@bob:local.test"), &[removed]).await?;
    db.delete_devices(user, std::slice::from_ref(removed), &[])
        .await?;
    Ok((removed.clone(), kept.clone()))
}

async fn stored_devices(url: &str) -> Result<Vec<String>> {
    let mut conn = SqliteConnection::connect(url).await?;
    Ok(
        sqlx::query_scalar("SELECT device_id FROM to_device_messages ORDER BY stream_id")
            .fetch_all(&mut conn)
            .await?,
    )
}

#[path = "fixtures/old_txn_ids.rs"]
mod old_txn_ids;

#[tokio::test]
async fn old_transaction_ids_are_forgotten() {
    let (_dir, _url, db) = open().await;
    old_txn_ids::check(&db).await;
}

#[path = "fixtures/old_changes.rs"]
mod old_changes;

#[tokio::test]
async fn of_old_device_list_changes_the_last_ones_stay() {
    let (_dir, url, db) = open().await;
    old_changes::check(&db, async || SqliteStore::connect(&url).await.unwrap()).await;
}

#[tokio::test]
async fn local_to_device_skips_a_device_removed_after_selection() -> Result<()> {
    let (_dir, url, db) = open().await;
    let alice = user_id!("@alice:local.test");
    let (removed, kept) = delete_after_selection(&db, alice).await?;
    let skipped = db
        .add_to_device_message(alice, &removed, alice, "m.test", &json!("stale"))
        .await?;
    let sent = db
        .add_to_device_message(alice, &kept, alice, "m.test", &json!("live"))
        .await?;
    assert_eq!(stored_devices(&url).await?, [kept.as_str()]);
    assert_eq!((skipped, sent), (0, 1));
    assert_eq!(
        db.to_device_messages(alice, &kept, 0, sent, 1).await?[0].content,
        json!("live")
    );
    Ok(())
}

#[tokio::test]
async fn client_batch_rolls_back_with_its_marker_and_concurrent_retries_deliver_once() -> Result<()>
{
    let (_dir, url, a) = open().await;
    let b = SqliteStore::connect(&url).await?;
    let alice = user_id!("@alice:local.test");
    let bob = user_id!("@bob:local.test");
    let phone = Some(device_id!("PHONE"));
    let key = "to_device:retry";
    let da = device_id!("A");
    let db = device_id!("B");
    seed_devices(&a, alice, &[da]).await?;
    seed_devices(&a, bob, &[db]).await?;
    let batch = || {
        vec![
            (alice.to_owned(), da.to_owned(), json!("first")),
            (bob.to_owned(), db.to_owned(), json!("last")),
        ]
    };

    // Fail after the bulk insert, when the stream position is published.
    let mut conn = SqliteConnection::connect(&url).await?;
    sqlx::query(
        "CREATE TRIGGER reject_publish AFTER UPDATE OF position ON sync_stream_positions
         WHEN NEW.name = 'to_device' BEGIN SELECT RAISE(ABORT, 'queue interrupted'); END",
    )
    .execute(&mut conn)
    .await?;
    let error = a
        .add_client_to_device_messages(alice, phone, key, "m.test", batch(), BTreeMap::new())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("queue interrupted"), "{error}");
    assert_eq!(stored_devices(&url).await?, Vec::<String>::new());
    assert_eq!(b.get_txn_event(alice, phone, key).await?, None);
    assert_eq!(b.stream_positions().await?.to_device, 0);
    sqlx::query("DROP TRIGGER reject_publish")
        .execute(&mut conn)
        .await?;

    let (one, two) = tokio::join!(
        a.add_client_to_device_messages(alice, phone, key, "m.test", batch(), BTreeMap::new()),
        b.add_client_to_device_messages(alice, phone, key, "m.test", batch(), BTreeMap::new()),
    );
    let mut results = [one?, two?];
    results.sort_unstable();
    assert_eq!(results, [None, Some(2)]);
    assert_eq!(stored_devices(&url).await?, ["A", "B"]);
    assert_eq!(b.stream_positions().await?.to_device, 2);
    assert_eq!(
        b.get_txn_event(alice, phone, key).await?.as_deref(),
        Some(event_id!("$to_device"))
    );
    Ok(())
}

fn outgoing_edus() -> BTreeMap<OwnedServerName, Value> {
    [
        server_name!("one.example"),
        server_name!("two.example:8448"),
    ]
    .into_iter()
    .map(|server| {
        let recipient = format!("@bob:{server}");
        let edu = json!({
            "edu_type": "m.direct_to_device",
            "content": {
                "sender": "@alice:local.test", "type": "m.test", "message_id": server,
                "messages": { (recipient): {"*": {"text": "☀", "nested": [true, null]}} }
            }
        });
        (server.to_owned(), edu)
    })
    .collect()
}

async fn check_outgoing(db: &SqliteStore) -> Result<()> {
    let expected = outgoing_edus();
    assert_eq!(
        db.outbox_destinations().await?,
        expected.keys().cloned().collect::<Vec<_>>()
    );
    for (server, edu) in expected {
        let items = db.outbox_for(&server, 0, 10, &[]).await?;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].kind, OutboxKind::Edu(edu));
    }
    Ok(())
}

#[tokio::test]
async fn outbox_failure_rolls_back_both_destinations_local_delivery_and_claim() -> Result<()> {
    let (_dir, url, db) = open().await;
    let alice = user_id!("@alice:local.test");
    let device = device_id!("A");
    seed_devices(&db, alice, &[device]).await?;
    let key = "to_device:mixed";
    let send = || {
        db.add_client_to_device_messages(
            alice,
            Some(device),
            key,
            "m.test",
            vec![(alice.to_owned(), device.to_owned(), json!(1))],
            outgoing_edus(),
        )
    };
    let mut conn = SqliteConnection::connect(&url).await?;
    sqlx::query(
        "CREATE TRIGGER reject_outgoing AFTER INSERT ON federation_outbox
         WHEN (SELECT COUNT(*) FROM federation_outbox) = 2
         BEGIN SELECT RAISE(ABORT, 'outbox interrupted'); END",
    )
    .execute(&mut conn)
    .await?;
    let error = send().await.unwrap_err();
    assert!(error.to_string().contains("outbox interrupted"), "{error}");
    assert_eq!(
        db.outbox_destinations().await?,
        Vec::<OwnedServerName>::new()
    );
    assert_eq!(stored_devices(&url).await?, Vec::<String>::new());
    assert_eq!(db.get_txn_event(alice, Some(device), key).await?, None);
    assert_eq!(db.stream_positions().await?.to_device, 0);
    sqlx::query("DROP TRIGGER reject_outgoing")
        .execute(&mut conn)
        .await?;

    assert_eq!(send().await?, Some(1));
    assert_eq!(send().await?, None);
    assert_eq!(stored_devices(&url).await?, ["A"]);
    assert_eq!(db.stream_positions().await?.to_device, 1);
    check_outgoing(&db).await
}

#[tokio::test]
async fn empty_and_remote_only_sends_claim_the_key_without_advancing_sync() -> Result<()> {
    let (_dir, _url, db) = open().await;
    let alice = user_id!("@alice:local.test");
    let device = device_id!("A");
    seed_devices(&db, alice, &[device]).await?;
    let key = "to_device:empty";
    assert_eq!(
        db.add_client_to_device_messages(alice, None, key, "m.test", vec![], BTreeMap::new())
            .await?,
        Some(0)
    );
    let send = |scope| {
        db.add_client_to_device_messages(alice, scope, key, "m.test", vec![], outgoing_edus())
    };
    assert_eq!(send(None).await?, None);
    assert_eq!(
        db.outbox_destinations().await?,
        Vec::<OwnedServerName>::new()
    );
    assert_eq!(send(Some(device)).await?, Some(0));
    assert_eq!(send(Some(device)).await?, None);
    assert_eq!(db.stream_positions().await?.to_device, 0);
    check_outgoing(&db).await
}

#[tokio::test]
async fn remote_to_device_skips_removed_targets_and_claims_even_an_undeliverable_edu() -> Result<()>
{
    let (_dir, url, db) = open().await;
    let alice = user_id!("@alice:local.test");
    let (removed, kept) = delete_after_selection(&db, alice).await?;
    let origin = server_name!("remote.example");
    let sender = user_id!("@sender:remote.example");
    let stale = (alice.to_owned(), removed.clone(), json!("stale"));
    let live = (alice.to_owned(), kept.clone(), json!("live"));
    let mixed = || {
        db.add_remote_to_device_messages(
            origin,
            "mixed",
            sender,
            "m.test",
            vec![stale.clone(), live.clone()],
        )
    };
    let gone =
        || db.add_remote_to_device_messages(origin, "gone", sender, "m.test", vec![stale.clone()]);

    let mixed_result = mixed().await?;
    let gone_result = gone().await?;
    assert_eq!(stored_devices(&url).await?, [kept.as_str()]);
    assert_eq!(mixed_result, Some(1));
    assert_eq!(gone_result, Some(0));
    assert_eq!(
        db.to_device_messages(alice, &kept, 0, 1, 1).await?[0].content,
        json!("live")
    );

    db.create_device(alice, &removed, None).await?;
    assert_eq!(mixed().await?, None);
    assert_eq!(gone().await?, None);
    assert_eq!(stored_devices(&url).await?, [kept.as_str()]);
    assert_eq!(db.stream_positions().await?.to_device, 1);
    Ok(())
}

#[tokio::test]
async fn existing_session_can_retry_a_lost_page_and_ack_only_that_devices_messages_after_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("version8.db");
    let url = format!("sqlite://{}", path.display());
    let alice = user_id!("@alice:local.test");
    let bob = user_id!("@bob:local.test");
    let sender = user_id!("@remote:elsewhere.test");
    let a = device_id!("same-ID");
    let b = device_id!("another");
    let mut old = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    MIGRATOR.run_to(8, &mut old).await.unwrap();
    sqlx::query("INSERT INTO users (user_id, created_ts) VALUES (?, 1), (?, 1)")
        .bind(alice.as_str())
        .bind(bob.as_str())
        .execute(&mut old)
        .await
        .unwrap();
    sqlx::query("INSERT INTO devices (user_id, device_id, created_ts) VALUES (?, ?, 1), (?, ?, 1), (?, ?, 1)")
        .bind(alice.as_str()).bind(a.as_str()).bind(alice.as_str()).bind(b.as_str()).bind(bob.as_str()).bind(a.as_str()).execute(&mut old).await.unwrap();
    sqlx::query("INSERT INTO access_tokens (token, user_id, device_id, created_ts) VALUES ('before-upgrade', ?, ?, 1)")
        .bind(alice.as_str()).bind(a.as_str()).execute(&mut old).await.unwrap();
    // Model an existing client's token whose old rows have already been acknowledged.
    let old_cursor = 17;
    sqlx::query("UPDATE sync_stream_positions SET position = ? WHERE name = 'to_device'")
        .bind(old_cursor)
        .execute(&mut old)
        .await
        .unwrap();
    old.close().await.unwrap();

    let db = SqliteStore::connect(&url).await.unwrap();
    let bearer = db
        .get_access_token("before-upgrade")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bearer.user_id, alice);
    assert_eq!(bearer.device_id.as_deref(), Some(a));
    assert_eq!(db.stream_positions().await.unwrap().to_device, old_cursor);

    let mut batch = vec![
        (alice.to_owned(), b.to_owned(), json!({"for": "alice/B"})),
        (bob.to_owned(), a.to_owned(), json!({"for": "bob/A"})),
    ];
    for n in 1..=102 {
        batch.push((alice.to_owned(), a.to_owned(), json!({"n": n})));
    }
    let snapshot = db
        .add_remote_to_device_messages(
            server_name!("elsewhere.test"),
            "package",
            sender,
            "m.test",
            batch,
        )
        .await
        .unwrap()
        .unwrap();
    let first = db
        .to_device_messages(alice, a, old_cursor, snapshot, 100)
        .await
        .unwrap();
    assert_eq!(first.len(), 100);
    assert_eq!(first[0].content, json!({"n":1}));
    assert_eq!(first[99].content, json!({"n":100}));
    let ack = first[99].stream_id;
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    // Losing the first answer means the client still presents its previous token.
    assert_eq!(
        db.to_device_messages(alice, a, old_cursor, snapshot, 100)
            .await
            .unwrap(),
        first
    );
    let future = db
        .add_to_device_message(alice, a, alice, "m.new", &json!({"n":103}))
        .await
        .unwrap();
    db.delete_to_device_messages_up_to(alice, a, ack)
        .await
        .unwrap();
    db.delete_to_device_messages_up_to(alice, a, ack)
        .await
        .unwrap();
    let remainder = db
        .to_device_messages(alice, a, old_cursor, snapshot, 100)
        .await
        .unwrap();
    assert_eq!(
        remainder.iter().map(|m| &m.content).collect::<Vec<_>>(),
        [&json!({"n":101}), &json!({"n":102})]
    );
    assert!(
        remainder
            .iter()
            .all(|m| m.stream_id > ack && m.sender == sender && m.event_type == "m.test")
    );
    assert_eq!(
        db.to_device_messages(alice, a, snapshot, future, 1)
            .await
            .unwrap()[0]
            .content,
        json!({"n":103})
    );
    assert_eq!(
        db.to_device_messages(alice, a, old_cursor, future, 0)
            .await
            .unwrap(),
        Vec::<ToDeviceMessage>::new()
    );
    db.delete_devices(alice, &[a.to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(
        db.to_device_messages(alice, a, 0, future, 1).await.unwrap(),
        Vec::<ToDeviceMessage>::new()
    );
    assert_eq!(
        db.to_device_messages(alice, b, 0, future, 1).await.unwrap()[0].content,
        json!({"for":"alice/B"})
    );
    assert_eq!(
        db.to_device_messages(bob, a, 0, future, 1).await.unwrap()[0].content,
        json!({"for":"bob/A"})
    );
    db.delete_to_device_messages_up_to(alice, b, future)
        .await
        .unwrap();
    db.delete_to_device_messages_up_to(bob, a, future)
        .await
        .unwrap();
    assert_eq!(db.max_to_device_stream_id().await.unwrap(), 0);
    assert_eq!(db.stream_positions().await.unwrap().to_device, future);
}

#[tokio::test]
async fn duplicate_edus_are_atomic_per_origin_even_on_separate_connections() {
    let (_dir, url, a) = open().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    let origin = server_name!("remote.example");
    let sender = user_id!("@sender:remote.example");
    let alice = user_id!("@alice:local.test");
    let da = device_id!("A");
    let dz = device_id!("Z");
    seed_devices(&a, alice, &[da, dz]).await.unwrap();
    let contents = [
        json!({"emoji": "☀", "nested":[true, null]}),
        json!("string"),
        Value::Null,
        json!(false),
        json!(4),
    ];
    let batch = || {
        contents
            .iter()
            .map(|v| (alice.to_owned(), da.to_owned(), v.clone()))
            .collect()
    };
    let (one, two) = tokio::join!(
        a.add_remote_to_device_messages(origin, "repeat", sender, "m.test", batch()),
        b.add_remote_to_device_messages(origin, "repeat", sender, "m.test", batch()),
    );
    let mut allocated = [one.unwrap(), two.unwrap()];
    allocated.sort_unstable();
    assert_eq!(allocated, [None, Some(5)]);
    let got = a
        .to_device_messages(alice, da, 0, 5, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        got.into_iter().map(|m| m.content).collect::<Vec<_>>(),
        contents
    );

    let other = server_name!("other.example");
    assert_eq!(
        b.add_remote_to_device_messages(other, "repeat", sender, "m.test", vec![])
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        b.add_remote_to_device_messages(other, "repeat", sender, "m.test", batch())
            .await
            .unwrap(),
        None
    );
    assert_eq!(a.stream_positions().await.unwrap().to_device, 5);

    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_device BEFORE INSERT ON to_device_messages WHEN NEW.device_id = 'Z'
                 BEGIN SELECT RAISE(ABORT, 'queue interrupted'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let retry = || {
        vec![
            (alice.to_owned(), da.to_owned(), json!({"first":true})),
            (alice.to_owned(), dz.to_owned(), json!({"last":true})),
        ]
    };
    assert!(
        a.add_remote_to_device_messages(origin, "retry", sender, "m.test", retry())
            .await
            .is_err()
    );
    assert_eq!(b.max_to_device_stream_id().await.unwrap(), 5);
    assert_eq!(b.stream_positions().await.unwrap().to_device, 5);
    sqlx::query("DROP TRIGGER reject_device")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        b.add_remote_to_device_messages(origin, "retry", sender, "m.test", retry())
            .await
            .unwrap(),
        Some(7)
    );
    assert_eq!(b.prune_received_to_device(0).await.unwrap(), 0);
    assert_eq!(b.prune_received_to_device(i64::MAX).await.unwrap(), 3);
    assert_eq!(
        b.add_remote_to_device_messages(origin, "retry", sender, "m.test", retry())
            .await
            .unwrap(),
        Some(9)
    );
}

#[tokio::test]
async fn device_list_windows_and_prev_ids_exclude_unpublished_reservations_and_other_users() {
    let (_dir, url, db) = open().await;
    let alice = user_id!("@alice:local.test");
    let bob = user_id!("@bob:remote.test");
    let (device_a, device_b, device_c) = (device_id!("A"), device_id!("B"), device_id!("C"));
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("INSERT INTO users (user_id, created_ts) VALUES (?, 1)")
        .bind(alice.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    for device in [device_a, device_b, device_c] {
        sqlx::query("INSERT INTO devices (user_id, device_id, created_ts) VALUES (?, ?, 1)")
            .bind(alice.as_str())
            .bind(device.as_str())
            .execute(&mut conn)
            .await
            .unwrap();
    }
    assert_eq!(
        db.add_device_list_change(alice, Some(device_a))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        db.add_device_list_change(bob, Some(device_a))
            .await
            .unwrap(),
        2
    );
    assert_eq!(db.add_device_list_change(alice, None).await.unwrap(), 3);
    assert_eq!(
        db.device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 1, 2)
            .await
            .unwrap(),
        [bob.to_owned()]
    );
    assert_eq!(
        db.device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 2, 2)
            .await
            .unwrap(),
        Vec::<ruma::OwnedUserId>::new()
    );
    assert_eq!(db.previous_device_change(alice, 3).await.unwrap(), Some(1));
    assert_eq!(
        db.device_stream_ids(alice).await.unwrap(),
        [
            (device_a.to_owned(), 1),
            (device_b.to_owned(), 4),
            (device_c.to_owned(), 5)
        ]
    );
    assert_eq!(
        db.device_stream_ids(alice).await.unwrap(),
        [
            (device_a.to_owned(), 1),
            (device_b.to_owned(), 6),
            (device_c.to_owned(), 7)
        ]
    );
    assert_eq!(db.stream_positions().await.unwrap().device_lists, 3);
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), 3);
    assert_eq!(
        db.device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 3, 7)
            .await
            .unwrap(),
        Vec::<ruma::OwnedUserId>::new()
    );
    conn.close().await.unwrap();
    db.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    let second = SqliteStore::connect(&url).await.unwrap();
    let (position_b, position_c) = tokio::join!(
        reopened.add_device_list_change(alice, Some(device_b)),
        second.add_device_list_change(alice, Some(device_c))
    );
    let (position_b, position_c) = (position_b.unwrap(), position_c.unwrap());
    let mut positions = [position_b, position_c];
    positions.sort_unstable();
    assert_eq!(positions, [8, 9]);
    assert_eq!(
        reopened
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 3, 9)
            .await
            .unwrap(),
        [alice.to_owned()]
    );
    assert_eq!(
        reopened.previous_device_change(alice, 8).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        reopened.previous_device_change(alice, 9).await.unwrap(),
        Some(8)
    );
    assert_eq!(
        reopened.device_stream_ids(alice).await.unwrap(),
        [
            (device_a.to_owned(), 1),
            (device_b.to_owned(), position_b),
            (device_c.to_owned(), position_c)
        ]
    );
}

#[tokio::test]
async fn distinct_edus_commit_complete_contiguous_batches() {
    let (_dir, url, first) = open().await;
    let second = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@recipient:local.test");
    let device = device_id!("A");
    seed_devices(&first, user, &[device]).await.unwrap();
    let origin = server_name!("remote.example");
    let sender = user_id!("@sender:remote.example");
    let targets = || {
        (0..5)
            .map(|n| (user.to_owned(), device.to_owned(), json!(n)))
            .collect()
    };
    let (left, right) = tokio::join!(
        first.add_remote_to_device_messages(origin, "left", sender, "m.left", targets()),
        second.add_remote_to_device_messages(origin, "right", sender, "m.right", targets())
    );
    let (left, right) = (left.unwrap().unwrap(), right.unwrap().unwrap());
    assert_eq!((left.min(right), left.max(right)), (5, 10));
    let types = if left < right {
        ["m.left", "m.right"]
    } else {
        ["m.right", "m.left"]
    };
    for (since, ty) in [0, 5].into_iter().zip(types) {
        let messages = first
            .to_device_messages(user, device, since, since + 5, 5)
            .await
            .unwrap();
        assert_eq!(messages.len(), 5);
        for (n, item) in (0..5).zip(messages) {
            assert_eq!(item.stream_id, since + n + 1);
            assert_eq!(item.event_type, ty);
            assert_eq!(item.content, json!(n));
        }
    }
}

#[path = "fixtures/to_device_numbers.rs"]
mod to_device_numbers;

#[tokio::test]
async fn messages_to_devices_are_numbered_from_where_the_server_says() {
    let (_dir, _url, db) = open().await;
    to_device_numbers::check(&db).await;
}
