//! Shared stream positions, tombstones and per-user filters on real SQLite files.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::{AccountData, AccountDataStore, sqlite::SqliteStore};
use ruma::{room_id, user_id};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

async fn open() -> (TempDir, String, SqliteStore) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("store.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

#[tokio::test]
async fn global_room_and_push_updates_share_positions_and_report_deletions() {
    let (_dir, url, store) = open().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let room = room_id!("!room:example.org");
    assert_eq!(store.stream_positions().await.unwrap().account_data, 0);
    let global = store
        .set_account_data(alice, None, "org.example.tag", &json!({"é":true}))
        .await
        .unwrap();
    let local = store
        .set_account_data(alice, Some(room), "org.example.tag", &json!([]))
        .await
        .unwrap();
    let rules = store
        .set_push_rules(alice, &json!({"global":{}}))
        .await
        .unwrap();
    assert!(global < local && local < rules);
    assert_eq!(
        store.get_push_rules(alice).await.unwrap(),
        Some((json!({"global":{}}), rules))
    );
    assert_eq!(store.max_account_data_stream_id().await.unwrap(), rules);
    let all = store
        .account_data_of_type(alice, "org.example.tag")
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(
        (all[0].room_id.as_deref(), all[1].room_id.as_deref()),
        (None, Some(room))
    );
    assert_eq!(all[0].content, json!({"é":true}));
    assert_eq!(all[1].content, json!([]));
    let after_global = store.account_data_since(alice, global).await.unwrap();
    assert_eq!(after_global, vec![all[1].clone()]);
    assert_eq!(
        store.account_data_since(bob, 0).await.unwrap(),
        Vec::<AccountData>::new()
    );

    let deletion = store
        .delete_account_data(alice, Some(room), "org.example.tag")
        .await
        .unwrap()
        .unwrap();
    assert!(rules < deletion);
    assert!(
        store
            .get_account_data(alice, Some(room), "org.example.tag")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .delete_account_data(alice, Some(room), "org.example.tag")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .delete_account_data(alice, None, "absent")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store.stream_positions().await.unwrap().account_data,
        deletion
    );
    assert_eq!(
        store
            .account_data_of_type(alice, "org.example.tag")
            .await
            .unwrap(),
        vec![all[0].clone()]
    );
    store.close().await;

    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        reopened.stream_positions().await.unwrap().account_data,
        deletion
    );
    let page = reopened.account_data_since(alice, rules).await.unwrap();
    assert_eq!(page.len(), 1);
    assert!(page[0].is_deleted());
    assert_eq!(page[0].stream_id, deletion);
    reopened.erase_account_data(alice).await.unwrap();
    assert_eq!(reopened.max_account_data_stream_id().await.unwrap(), 0);
    assert_eq!(
        reopened.stream_positions().await.unwrap().account_data,
        deletion
    );
    reopened.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    let next = reopened
        .set_account_data(alice, None, "org.example.following", &json!(null))
        .await
        .unwrap();
    assert!(next > deletion);
    let page = reopened.account_data_since(alice, deletion).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].content, json!(null));
    assert!(!page[0].is_deleted());
}

#[tokio::test]
async fn concurrent_updates_and_push_rules_use_one_committed_order() {
    let (_dir, url, a) = open().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:example.org");
    let calls = (0..20).map(|i| {
        let store = if i % 2 == 0 { &a } else { &b };
        async move {
            let value = json!({"writer":i});
            let is_rules = i % 3 == 0;
            let position = if is_rules {
                store.set_push_rules(alice, &value).await.unwrap()
            } else {
                store
                    .set_account_data(alice, None, "m.direct", &value)
                    .await
                    .unwrap()
            };
            (position, is_rules, value)
        }
    });
    let mut outcomes = futures::future::join_all(calls).await;
    outcomes.sort_by_key(|row| row.0);
    assert_eq!(
        outcomes.iter().map(|row| row.0).collect::<Vec<_>>(),
        (1..=20).collect::<Vec<_>>()
    );
    let (pos, _, value) = outcomes.iter().rev().find(|row| row.1).unwrap();
    assert_eq!(
        a.get_push_rules(alice).await.unwrap(),
        Some((value.clone(), *pos))
    );
    let (pos, _, value) = outcomes.iter().rev().find(|row| !row.1).unwrap();
    let data = b
        .get_account_data(alice, None, "m.direct")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((data.content, data.stream_id), (value.clone(), *pos));
    let (d1, d2) = tokio::join!(
        a.delete_account_data(alice, None, "m.direct"),
        b.delete_account_data(alice, None, "m.direct")
    );
    let deletes: Vec<_> = [d1.unwrap(), d2.unwrap()].into_iter().flatten().collect();
    assert_eq!(deletes, vec![21]);
    assert_eq!(b.stream_positions().await.unwrap().account_data, 21);
}

#[tokio::test]
async fn failure_rolls_back_position_and_erasure_keeps_other_users_data() {
    let (_dir, url, store) = open().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let mut raw = SqliteConnection::connect(&url).await.unwrap();
    for who in [alice, bob] {
        store
            .set_account_data(who, None, "m.direct", &json!({"existing":true}))
            .await
            .unwrap();
        store.set_push_rules(who, &json!({})).await.unwrap();
        store.create_filter(who, &json!({"room":{}})).await.unwrap();
    }
    let before = store.stream_positions().await.unwrap().account_data;
    let mut paused = raw.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query(
        "UPDATE sync_stream_positions SET position = position + 1 WHERE name = 'account_data'",
    )
    .execute(&mut *paused)
    .await
    .unwrap();
    assert_eq!(store.stream_positions().await.unwrap().account_data, before);
    paused.rollback().await.unwrap();
    sqlx::query("CREATE TRIGGER fail_rules BEFORE UPDATE ON push_rules BEGIN SELECT RAISE(ABORT, 'test write fault'); END")
        .execute(&mut raw).await.unwrap();
    let old_rules = store.get_push_rules(alice).await.unwrap();
    assert!(
        store
            .set_push_rules(alice, &json!({"different":true}))
            .await
            .is_err()
    );
    assert_eq!(store.get_push_rules(alice).await.unwrap(), old_rules);
    sqlx::query("CREATE TRIGGER fail_data BEFORE UPDATE ON account_data BEGIN SELECT RAISE(ABORT, 'test write fault'); END")
        .execute(&mut raw).await.unwrap();
    assert!(
        store
            .set_account_data(alice, None, "m.direct", &json!({"bad":true}))
            .await
            .is_err()
    );
    assert!(
        store
            .delete_account_data(alice, None, "m.direct")
            .await
            .is_err()
    );
    assert_eq!(store.stream_positions().await.unwrap().account_data, before);
    let original = store
        .get_account_data(alice, None, "m.direct")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.content, json!({"existing":true}));
    sqlx::query("CREATE TRIGGER fail_erase BEFORE DELETE ON filters BEGIN SELECT RAISE(ABORT, 'test erase fault'); END")
        .execute(&mut raw).await.unwrap();
    assert!(store.erase_account_data(alice).await.is_err());
    assert_eq!(
        store
            .get_account_data(alice, None, "m.direct")
            .await
            .unwrap(),
        Some(original)
    );
    assert!(store.get_push_rules(alice).await.unwrap().is_some());
    assert!(store.get_filter(alice, 1).await.unwrap().is_some());
    sqlx::query("DROP TRIGGER fail_erase")
        .execute(&mut raw)
        .await
        .unwrap();
    store.erase_account_data(alice).await.unwrap();
    assert!(store.get_push_rules(alice).await.unwrap().is_none());
    assert!(store.get_filter(alice, 1).await.unwrap().is_none());
    assert_eq!(
        store.account_data_since(alice, 0).await.unwrap(),
        Vec::<AccountData>::new()
    );
    assert_eq!(store.account_data_since(bob, 0).await.unwrap().len(), 1);
    assert!(store.get_push_rules(bob).await.unwrap().is_some());
    assert_eq!(
        store.get_filter(bob, 1).await.unwrap(),
        Some(json!({"room":{}}))
    );
    assert_eq!(store.stream_positions().await.unwrap().account_data, before);
}

#[tokio::test]
async fn filter_ids_preserve_imported_ids_and_are_unique_per_account() {
    let (_dir, url, a) = open().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let mut raw = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("INSERT INTO filters VALUES (?, 150, '{}')")
        .bind(alice.as_str())
        .execute(&mut raw)
        .await
        .unwrap();
    let calls = (0..12).map(|i| {
        let store = if i % 2 == 0 { &a } else { &b };
        async move {
            let value = json!({"room":{"timeline":{"limit":i}}});
            let id = store.create_filter(alice, &value).await.unwrap();
            (id, value)
        }
    });
    let mut saved = futures::future::join_all(calls).await;
    saved.sort_by_key(|row| row.0);
    assert_eq!(
        saved.iter().map(|row| row.0).collect::<Vec<_>>(),
        (151..=162).collect::<Vec<_>>()
    );
    assert_eq!(a.create_filter(bob, &json!({})).await.unwrap(), 1);
    assert_eq!(b.get_filter(alice, 150).await.unwrap(), Some(json!({})));
    for (id, value) in saved {
        assert_eq!(a.get_filter(alice, id).await.unwrap(), Some(value));
        assert!(b.get_filter(bob, id).await.unwrap().is_none());
    }
    assert_eq!(b.stream_positions().await.unwrap().account_data, 0);
}
