//! Exercise the same destination history and retry operations against real storage engines.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;

use asaroton_store::{
    DestinationOrder, DestinationPage, DestinationState, PostgresStore, RoomInfo,
    RoomSizeStatistics, Store,
};
use ruma::{RoomVersionId, event_id, room_id, server_name};

async fn check_delivery(store: &dyn Store) {
    let a = server_name!("a.test");
    let b = server_name!("b.test");
    let room_a = room_id!("!a:a.test").to_owned();
    let room_b = room_id!("!b:a.test").to_owned();
    let page = DestinationPage {
        offset: 0,
        limit: 1,
        descending: false,
    };
    let known = store.federation_destination(a).await.unwrap();
    assert!(known.is_none());
    store
        .enqueue_pdu(&[a.to_owned(), b.to_owned()], event_id!("$test"))
        .await
        .unwrap();
    let (page_one, total) = store
        .federation_destinations(".TEST", DestinationOrder::Name, page)
        .await
        .unwrap();
    assert_eq!((page_one.len(), total), (1, 2));
    assert_eq!(page_one[0].destination, "a.test");
    assert_eq!(page_one[0].retry_last_ts, 0);
    assert_eq!(page_one[0].last_successful_stream_ordering, None);
    let (literal, _) = store
        .federation_destinations("%", DestinationOrder::Name, page)
        .await
        .unwrap();
    assert!(literal.is_empty());

    let a_rows = store.outbox_for(a, 1, 1, &[]).await.unwrap();
    let b_rows = store.outbox_for(b, 1, 1, &[]).await.unwrap();
    let state = DestinationState {
        failure_ts: Some(1),
        retry_last_ts: Some(2),
        retry_interval_ms: 36000,
        last_failure: None,
        last_successful_ts: None,
    };
    store.set_destination_state(a, &state).await.unwrap();
    let (retries, _) = store
        .federation_destinations(
            "",
            DestinationOrder::RetryInterval,
            DestinationPage {
                descending: true,
                ..page
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (
            retries[0].destination.as_str(),
            retries[0].retry_interval,
            retries[0].failure_ts
        ),
        ("a.test", 36000, Some(1))
    );
    assert!(store.reset_destination_retry(a).await.unwrap());
    assert!(!store.reset_destination_retry(a).await.unwrap());
    assert!(!store.reset_destination_retry(b).await.unwrap());
    for room in [&room_a, &room_b] {
        let info = RoomInfo {
            room_id: room.clone(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(store.create_room(info).await.unwrap());
    }
    // One of them was deleted since the transaction was made.
    let deleted = room_id!("!deleted:a.test").to_owned();
    let settled = BTreeMap::from([(room_a.clone(), 45), (room_b.clone(), 50), (deleted, 60)]);
    store
        .acknowledge_transaction(a, &[a_rows[0].id, b_rows[0].id], &settled, 1000)
        .await
        .unwrap();
    assert_eq!(
        store.outbox_for(a, 1, 1, &[]).await.unwrap(),
        [] as [asaroton_store::OutboxItem; 0]
    );
    assert_eq!(store.outbox_for(b, 1, 1, &[]).await.unwrap().len(), 1);
    store
        .acknowledge_transaction(a, &[], &BTreeMap::from([(room_a, 20)]), 1050)
        .await
        .unwrap();
    assert_eq!(
        store.destination_state(a).await.unwrap().last_successful_ts,
        Some(1050)
    );
    assert_eq!(
        store
            .federation_destination(a)
            .await
            .unwrap()
            .unwrap()
            .last_successful_stream_ordering,
        Some(50)
    );
    let (first, total) = store.delivered_rooms(a, page).await.unwrap();
    assert_eq!(
        (first[0].room_id.as_str(), first[0].stream_ordering, total),
        ("!a:a.test", 45, 2)
    );
    let (second, _) = store
        .delivered_rooms(a, DestinationPage { offset: 1, ..page })
        .await
        .unwrap();
    assert_eq!(second[0].room_id, room_b.as_str());
    assert_eq!(store.delivered_rooms(b, page).await.unwrap().1, 0);
}

async fn check_maintenance(store: &dyn asaroton_store::Store) {
    use asaroton_store::TaskSelection;
    let room = room_id!("!task:test");
    assert!(
        store
            .claim_admin_task("one", room.as_str(), "purge", "one-owner")
            .await
            .unwrap()
    );
    store
        .finish_admin_task("one", "one-owner", "complete", Some("{}"), None)
        .await
        .unwrap();
    assert!(
        store
            .claim_admin_task("two", room.as_str(), "shutdown", "two-owner")
            .await
            .unwrap()
    );
    let mine = TaskSelection {
        actions: vec!["purge".into(), "shutdown".into()],
        statuses: vec!["active".into(), "complete".into()],
        resource: Some(room.to_string()),
        before: None,
    };
    let tasks = store.maintenance_tasks(&mine).await.unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(
        store
            .maintenance_tasks(&TaskSelection {
                before: Some(0),
                ..mine
            })
            .await
            .unwrap()
            .len(),
        0
    );
    let user = ruma::user_id!("@mod-target:test");
    assert!(
        store
            .claim_admin_task(
                "redact-active",
                user.as_str(),
                "redact_user",
                "redactor-owner"
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .claim_admin_task(
                "redact-same",
                user.as_str(),
                "redact_user",
                "redactor-owner"
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .finish_admin_task("redact-active", "wrong-owner", "failed", None, None)
            .await
            .unwrap()
    );
    assert!(
        store
            .finish_admin_task(
                "redact-active",
                "redactor-owner",
                "failed",
                None,
                Some("interrupted")
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .finish_admin_task("redact-active", "redactor-owner", "complete", None, None)
            .await
            .unwrap()
    );
    assert_eq!(
        store.owned_active_tasks().await.unwrap(),
        vec![("two".into(), "two-owner".into())]
    );
    let interrupted = store.room_task("redact-active").await.unwrap().unwrap();
    assert_eq!(interrupted.status, "failed");
    assert!(interrupted.failure.is_some());
    assert!(
        store
            .claim_admin_task("redact-new", user.as_str(), "redact_user", "redactor-owner")
            .await
            .unwrap()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn postgres_delivery_and_room_size(pool: sqlx::PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    check_delivery(&store).await;
    check_maintenance(&store).await;
    sqlx::query(
        "INSERT INTO rooms (room_id,room_version,created_ts)
         VALUES ('!small:test','10',0), ('!large:test','10',0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO events(stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,received_ts)
        SELECT i,'$test'||i,CASE WHEN i<4 THEN '!small:test' ELSE '!large:test' END,
           'm.test','@u:test',i,i,'{}',i FROM generate_series(1,60) i").execute(&pool).await.unwrap();
    sqlx::query("ANALYZE events").execute(&pool).await.unwrap();
    let rooms = store.largest_room_footprints().await.unwrap();
    assert_eq!(rooms.len(), 2);
    assert_eq!(rooms[0].room_id, "!large:test");
    assert!(rooms[0].estimated_size > rooms[1].estimated_size && rooms[1].estimated_size > 0);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let store = asaroton_store::sqlite::SqliteStore::connect(&format!(
        "sqlite://{}",
        directory.path().join("store").display()
    ))
    .await
    .unwrap();
    check_delivery(&store).await;
    check_maintenance(&store).await;
    let url = format!("sqlite://{}", directory.path().join("store").display());
    let mut conn = <sqlx::SqliteConnection as sqlx::Connection>::connect(&url)
        .await
        .unwrap();
    for (stream, room, payload) in [
        (1_i64, "!small:test", "{}"),
        (2, "!large:test", "{\"é\":\"☃\"}"),
    ] {
        sqlx::query("INSERT INTO rooms (room_id,room_version,created_ts) VALUES (?,'10',0)")
            .bind(room)
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO events(stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,received_ts)
            VALUES (?, ?, ?, 'm.test','@operator:test',1,1,?,1)")
            .bind(stream).bind(format!("$e{stream}")).bind(room).bind(payload).execute(&mut conn).await.unwrap();
    }
    let sizes = store.largest_room_footprints().await.unwrap();
    assert_eq!(sizes.len(), 2);
    assert_eq!(sizes[0].room_id, "!large:test");
    assert_eq!(sizes[0].estimated_size - sizes[1].estimated_size, 10);
    store.close().await;
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_admin_delivery_test"]
async fn mysql_delivery_and_room_size() {
    use sqlx::Connection;

    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = sqlx::MySqlConnection::connect(&url).await.unwrap();
    let identity: (String, i64) = sqlx::query_as(
        "SELECT DATABASE(),
        (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(identity, ("asaroton_admin_delivery_test".to_owned(), 0));
    let store = asaroton_store::mysql::MySqlStore::connect(&url, 1)
        .await
        .unwrap();
    check_delivery(&store).await;
    check_maintenance(&store).await;
    sqlx::query("INSERT INTO rooms (room_id,room_version,created_ts) VALUES ('!size:test','10',0)")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO state_groups(room_pk) SELECT id FROM rooms WHERE room_id='!size:test'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let rooms = store.largest_room_footprints().await.unwrap();
    assert_eq!(rooms.len(), 1);
    assert_eq!(rooms[0].room_id, "!size:test");
    assert!(rooms[0].estimated_size > 0);
    store.close().await;
}
