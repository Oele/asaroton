use std::time::Duration;

use ruma::{OwnedRoomId, OwnedUserId, UserId, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};
use tokio::time::timeout;

use super::{AccountDataStore, MySqlStore, write_account_data};
use crate::{AccountData, StreamPositions};

async fn check_publication(writer: &MySqlStore, peer: &MySqlStore, reader: &MySqlStore) {
    let user = user_id!("@publisher:example.org");
    for (first, later, commit) in [("committed", "later", true), ("rolled-back", "last", false)] {
        let start = reader.stream_positions().await.unwrap().account_data;
        let mut tx = writer.pool.begin().await.unwrap();
        let held = write_account_data(&mut tx, user, None, first, &json!(1))
            .await
            .unwrap();
        assert_eq!(held, start + 1);
        let value = json!(2);
        let second = peer.set_account_data(user, None, later, &value);
        tokio::pin!(second);
        assert!(
            timeout(Duration::from_millis(100), &mut second)
                .await
                .is_err()
        );
        assert_eq!(reader.stream_positions().await.unwrap().account_data, start);
        assert_eq!(
            reader.account_data_since(user, start).await.unwrap(),
            Vec::<AccountData>::new()
        );
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let published = timeout(Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published, held + i64::from(commit));
        let changes = reader.account_data_since(user, start).await.unwrap();
        let names: Vec<_> = changes.iter().map(|r| r.data_type.as_str()).collect();
        if commit {
            assert_eq!(names, [first, later]);
        } else {
            assert_eq!(names, [later]);
        }
        assert_eq!(
            reader.stream_positions().await.unwrap().account_data,
            published
        );
    }
    reader.erase_account_data(user).await.unwrap();
}

async fn check_exact_account_data(store: &MySqlStore, user: &UserId, other: &UserId) {
    let prefix = "雪".repeat(1500);
    let room_a: OwnedRoomId = format!("!{prefix}A").try_into().unwrap();
    let room_b: OwnedRoomId = format!("!{prefix}a").try_into().unwrap();
    let kind = format!("{prefix}\0kindA ");
    let other_kind = format!("{prefix}\0kinda ");
    let some = json!({"snow":"雪\0❄","n":u64::MAX,"v":[1.25, null, false]});
    let ids = [
        store
            .set_account_data(user, None, &kind, &some)
            .await
            .unwrap(),
        store
            .set_account_data(user, Some(&room_a), &kind, &Value::Null)
            .await
            .unwrap(),
        store
            .set_account_data(user, Some(&room_b), &kind, &json!([]))
            .await
            .unwrap(),
        store
            .set_account_data(user, None, &other_kind, &json!("{}"))
            .await
            .unwrap(),
    ];
    store
        .set_account_data(other, None, &kind, &json!(false))
        .await
        .unwrap();
    assert_eq!(
        store
            .get_account_data(user, None, &kind)
            .await
            .unwrap()
            .unwrap()
            .content,
        some
    );
    assert_eq!(
        store
            .get_account_data(user, Some(&room_a), &kind)
            .await
            .unwrap()
            .unwrap()
            .content,
        Value::Null
    );
    assert_eq!(
        store
            .get_account_data(user, Some(&room_b), &kind)
            .await
            .unwrap()
            .unwrap()
            .content,
        json!([])
    );
    assert_eq!(
        store
            .get_account_data(user, None, &other_kind)
            .await
            .unwrap()
            .unwrap()
            .content,
        json!("{}")
    );
    assert!(
        store
            .get_account_data(user, None, kind.trim_end())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.account_data_of_type(user, &kind).await.unwrap().len(),
        3
    );
    let since = store
        .account_data_since(user, ids[0])
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.stream_id)
        .collect::<Vec<_>>();
    assert_eq!(since, ids[1..]);

    let deletion = store
        .delete_account_data(user, Some(&room_a), &kind)
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .get_account_data(user, Some(&room_a), &kind)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.account_data_of_type(user, &kind).await.unwrap().len(),
        2
    );
    assert_eq!(
        store
            .delete_account_data(user, Some(&room_a), &kind)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .delete_account_data(user, None, "missing")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store.stream_positions().await.unwrap().account_data,
        deletion
    );
    let tombstones = store.account_data_since(user, deletion - 1).await.unwrap();
    assert_eq!(tombstones.len(), 1);
    assert!(tombstones[0].is_deleted());
    assert_eq!(tombstones[0].room_id.as_deref(), Some(room_a.as_ref()));
    let updated = store
        .set_account_data(user, None, &kind, &json!(17))
        .await
        .unwrap();
    let rows = store.account_data_since(user, deletion).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].stream_id, &rows[0].content), (updated, &json!(17)));
    assert_eq!(
        store.account_data_of_type(user, &kind).await.unwrap().len(),
        2
    );
    store.set_push_rules(user, &Value::Null).await.unwrap();
    let high = store.set_push_rules(user, &some).await.unwrap();
    assert_eq!(store.max_account_data_stream_id().await.unwrap(), high);
    assert_eq!(
        store.get_push_rules(user).await.unwrap(),
        Some((some, high))
    );
}

async fn check_filters(
    store: &MySqlStore,
    peer: &MySqlStore,
    sql: &mut MySqlConnection,
    user: &UserId,
    other: &UserId,
) {
    let before = store.stream_positions().await.unwrap();
    sqlx::query("INSERT INTO filters (user_id,filter_id,filter_json) VALUES (?,90,'null')")
        .bind(user.as_str().as_bytes())
        .execute(&mut *sql)
        .await
        .unwrap();
    let tasks = (0..8).map(|i| {
        let source = if i % 2 == 0 { store } else { peer };
        async move {
            let value = json!({"index":i,"s":"雪"});
            (source.create_filter(user, &value).await.unwrap(), value)
        }
    });
    let mut created = futures::future::join_all(tasks).await;
    created.sort_by_key(|r| r.0);
    assert_eq!(
        created.iter().map(|r| r.0).collect::<Vec<_>>(),
        (91..=98).collect::<Vec<_>>()
    );
    assert_eq!(store.get_filter(user, 90).await.unwrap(), Some(Value::Null));
    for (id, value) in created {
        assert_eq!(store.get_filter(user, id).await.unwrap(), Some(value));
        assert_eq!(peer.get_filter(other, id).await.unwrap(), None);
    }
    assert_eq!(peer.create_filter(other, &json!(1)).await.unwrap(), 1);
    assert_eq!(store.stream_positions().await.unwrap(), before);

    sqlx::raw_sql("CREATE TRIGGER reject_filter_erasure BEFORE DELETE ON filters FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test filter erasure failure'")
        .execute(&mut *sql).await.unwrap();
    assert!(store.erase_account_data(user).await.is_err());
    assert!(store.get_push_rules(user).await.unwrap().is_some());
    assert_eq!(store.account_data_since(user, 0).await.unwrap().len(), 4);
    assert_eq!(store.get_filter(user, 90).await.unwrap(), Some(Value::Null));
    sqlx::raw_sql("DROP TRIGGER reject_filter_erasure")
        .execute(&mut *sql)
        .await
        .unwrap();
    store.erase_account_data(user).await.unwrap();
    assert_eq!(
        store.account_data_since(user, 0).await.unwrap(),
        Vec::<AccountData>::new()
    );
    assert_eq!(store.get_filter(user, 90).await.unwrap(), None);
    assert_eq!(store.get_push_rules(user).await.unwrap(), None);
    assert_eq!(store.get_filter(other, 1).await.unwrap(), Some(json!(1)));
    assert_eq!(store.create_filter(user, &json!({})).await.unwrap(), 1);
    assert_eq!(peer.stream_positions().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_account_data_test"]
async fn account_data_and_stream_publication() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut sql = MySqlConnection::connect(&url).await.unwrap();
    let database: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&mut sql)
        .await
        .unwrap();
    assert_eq!(database, "asaroton_account_data_test");
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()",
    )
    .fetch_one(&mut sql)
    .await
    .unwrap();
    assert_eq!(count, 0, "requires a fresh disposable database");

    let a = MySqlStore::connect(&url, 2).await.unwrap();
    let b = MySqlStore::connect(&url, 2).await.unwrap();
    let reader = MySqlStore::connect(&url, 1).await.unwrap();
    assert_eq!(
        reader.stream_positions().await.unwrap(),
        StreamPositions::default()
    );
    let (isolation, autocommit): (String, i64) =
        sqlx::query_as("SELECT @@transaction_isolation, CAST(@@autocommit AS SIGNED)")
            .fetch_one(&reader.pool)
            .await
            .unwrap();
    assert_eq!(isolation, "REPEATABLE-READ");
    assert_eq!(autocommit, 1);
    check_publication(&a, &b, &reader).await;
    let base = "x".repeat(4800);
    let alice: OwnedUserId = format!("@{base}a:example.org").try_into().unwrap();
    let bob: OwnedUserId = format!("@{base}b:example.org").try_into().unwrap();
    check_exact_account_data(&a, &alice, &bob).await;
    check_filters(&a, &b, &mut sql, &alice, &bob).await;

    let checkpoint = reader.stream_positions().await.unwrap();
    a.close().await;
    b.close().await;
    reader.close().await;
    let reopen = MySqlStore::connect(&url, 1).await.unwrap();
    assert_eq!(reopen.stream_positions().await.unwrap(), checkpoint);
    assert_eq!(reopen.get_filter(&bob, 1).await.unwrap(), Some(json!(1)));
    assert_eq!(
        reopen.account_data_since(&bob, 0).await.unwrap()[0].content,
        json!(false)
    );
    reopen.erase_account_data(&bob).await.unwrap();
    assert_eq!(reopen.max_account_data_stream_id().await.unwrap(), 0);
    assert_eq!(reopen.stream_positions().await.unwrap(), checkpoint);
    reopen.close().await;
}
