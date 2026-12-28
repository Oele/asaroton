#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]
use asaroton_store::sqlite::SqliteStore;
use asaroton_store::{OldHistory, RoomStore};
use sqlx::{Connection, SqliteConnection};
use tempfile::tempdir;
include!("fixtures/room_directory.rs");
include!("fixtures/user_directory.rs");

#[tokio::test]
async fn the_user_directory_has_the_members_of_open_rooms() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("users.sqlite").display());
    check_user_directory(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[tokio::test]
async fn directory_filters_state_and_pagination_match_postgres() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("rooms.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql(include_str!("fixtures/room_directory.sql"))
        .execute(&mut conn)
        .await
        .unwrap();
    check_directory(&store).await;
    assert_eq!(store.list_rooms(Some("élan"), 10, 0).await.unwrap().1, 1);
    assert_eq!(
        store
            .list_rooms(Some(&"%".repeat(10_000)), 10, 0)
            .await
            .unwrap()
            .1,
        3
    );
}

use asaroton_store::{FederationStore, OutboxKind};
use ruma::{device_id, event_id, room_id, server_name, user_id};
use serde_json::{Value, json};

fn receipt_edu() -> Value {
    json!({"edu_type":"m.receipt","content":{
        "!alpha:x":{"m.read":{"@a:x":{"event_ids":["$old","$tip"]},"@b:x":{"event_ids":["$keep"],"data":{"thread_id":"$old"}}}},
        "!beta:x":{"m.read":{"@a:x":{"event_ids":["$m"]}}}
    }})
}

async fn seed_purge(store: &SqliteStore, conn: &mut SqliteConnection) {
    sqlx::raw_sql(include_str!("fixtures/room_directory.sql"))
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("fixtures/room_purge.sql"))
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::raw_sql(
        "UPDATE event_stream_positions SET live=9;
         UPDATE sync_stream_positions SET position=4
          WHERE name IN ('receipts','thread_subscriptions','account_data');",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let dest = [server_name!("remote.test").to_owned()];
    for event in [event_id!("$old"), event_id!("$m")] {
        store.enqueue_pdu(&dest, event).await.unwrap();
    }
    for room in ["!alpha:x", "!beta:x"] {
        store.enqueue_edu(&dest,&json!({"edu_type":"m.typing","content":{"room_id":room,"user_id":"@a:x","typing":true}})).await.unwrap();
    }
    store.enqueue_edu(&dest, &receipt_edu()).await.unwrap();
}

async fn room_counts(conn: &mut SqliteConnection, room: &str) -> Vec<i64> {
    let mut counts = Vec::new();
    for table in [
        "rooms",
        "events",
        "state_groups",
        "room_memberships",
        "current_state_events",
        "room_aliases",
        "missing_events",
        "forward_extremities",
        "receipts",
        "account_data",
        "invite_state",
        "thread_subscriptions",
    ] {
        let n = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {table} WHERE room_id = ?"
        )))
        .bind(room)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        counts.push(n);
    }
    counts
}

#[tokio::test]
async fn room_removal_is_atomic_and_preserves_other_rooms_even_when_a_transaction_id_looks_like_an_event()
 {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("room.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    seed_purge(&store, &mut conn).await;
    let (a, b) = (room_id!("!alpha:x"), room_id!("!beta:x"));
    let a_before = room_counts(&mut conn, a.as_str()).await;
    let b_before = room_counts(&mut conn, b.as_str()).await;
    let queue = || store.outbox_for(server_name!("remote.test"), 99, 99, &[]);
    let queued = queue().await.unwrap();
    let tokens = store.stream_positions().await.unwrap();
    sqlx::query("CREATE TRIGGER reject_purge BEFORE DELETE ON rooms BEGIN SELECT RAISE(ABORT,'test rollback'); END")
        .execute(&mut conn).await.unwrap();
    assert!(store.purge_room(a).await.is_err());
    assert_eq!(room_counts(&mut conn, a.as_str()).await, a_before);
    assert_eq!(queue().await.unwrap(), queued);
    sqlx::query("DROP TRIGGER reject_purge")
        .execute(&mut conn)
        .await
        .unwrap();
    store.purge_room(a).await.unwrap();
    store.purge_room(a).await.unwrap();
    assert_eq!(
        room_counts(&mut conn, a.as_str()).await,
        vec![0; a_before.len()]
    );
    assert_eq!(room_counts(&mut conn, b.as_str()).await, b_before);
    assert_eq!(store.stream_positions().await.unwrap(), tokens);
    let groups: Vec<i64> = sqlx::query_scalar("SELECT state_group FROM state_groups_state")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(groups, vec![20]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM account_data WHERE room_id=''")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        1
    );
    let (user, dev) = (user_id!("@a:x"), Some(device_id!("dev")));
    assert_eq!(
        store
            .get_event_txn_id(event_id!("$old"), user, dev)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .get_event_txn_id(event_id!("$m"), user, dev)
            .await
            .unwrap(),
        Some("$old".into())
    );
    let final_queue = queue().await.unwrap();
    assert_eq!(final_queue.len(), 4);
    assert_eq!(
        final_queue[0].kind,
        OutboxKind::Pdu(event_id!("$m").to_owned())
    );
    // The room's queued event is kept in its row, whole.
    assert_eq!(final_queue[1].id, queued[0].id);
    let kept = json!({"pdu":"{}","room_id":"!alpha:x","user_id":null});
    let kept = json!({"edu_type":asaroton_store::KEPT_PDU,"content":kept});
    assert_eq!(final_queue[1].kind, OutboxKind::Edu(kept));
    let OutboxKind::Edu(typing) = &final_queue[2].kind else {
        panic!("expected typing")
    };
    assert_eq!(typing["content"]["room_id"], "!beta:x");
    let OutboxKind::Edu(receipts) = &final_queue[3].kind else {
        panic!("expected receipts")
    };
    assert_eq!(
        receipts["content"],
        json!({"!beta:x":receipt_edu()["content"]["!beta:x"]})
    );
    assert!(final_queue[3].id > queued.last().unwrap().id);
}

#[tokio::test]
async fn history_rollback_and_success_keep_state_extremities_cutoff_and_the_other_room() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("history.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    seed_purge(&store, &mut conn).await;
    let (a, b) = (room_id!("!alpha:x"), room_id!("!beta:x"));
    let before = room_counts(&mut conn, b.as_str()).await;
    let queued = store
        .outbox_for(server_name!("remote.test"), 99, 99, &[])
        .await
        .unwrap();
    let tokens = store.stream_positions().await.unwrap();
    sqlx::query("CREATE TRIGGER fail_event_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT,'test rollback'); END")
        .execute(&mut conn).await.unwrap();
    assert!(
        store
            .purge_history(a, &OldHistory::before(9))
            .await
            .is_err()
    );
    assert_eq!(
        store
            .outbox_for(server_name!("remote.test"), 99, 99, &[])
            .await
            .unwrap(),
        queued
    );
    assert_eq!(
        store
            .get_txn_event(user_id!("@a:x"), Some(device_id!("dev")), "send:alpha")
            .await
            .unwrap(),
        Some(event_id!("$old").to_owned())
    );
    sqlx::query("DROP TRIGGER fail_event_delete")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        store
            .purge_history(a, &OldHistory::before(9))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .purge_history(a, &OldHistory::before(9))
            .await
            .unwrap(),
        0
    );
    assert_eq!(room_counts(&mut conn, b.as_str()).await, before);
    assert_eq!(tokens, store.stream_positions().await.unwrap());
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT event_id FROM events WHERE room_id='!alpha:x' ORDER BY stream_ordering",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(ids, ["$n", "$p", "$a", "$tip", "$keep"]);
    let refs: Vec<String> =
        sqlx::query_scalar("SELECT event_id FROM receipts WHERE room_id='!alpha:x'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(refs, ["$tip"]);
    let subs: Vec<String> =
        sqlx::query_scalar("SELECT thread_root FROM thread_subscriptions WHERE room_id='!alpha:x'")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(subs, ["$tip"]);
    let remaining = store
        .outbox_for(server_name!("remote.test"), 99, 99, &[])
        .await
        .unwrap();
    assert_eq!(remaining.len(), 4);
    let OutboxKind::Edu(receipts) = &remaining[3].kind else {
        panic!("expected receipts")
    };
    assert_eq!(
        receipts["content"]["!alpha:x"],
        json!({"m.read":{"@a:x":{"event_ids":["$tip"]}}})
    );
    assert_eq!(
        receipts["content"]["!beta:x"],
        receipt_edu()["content"]["!beta:x"]
    );
    assert!(remaining[3].id > queued.last().unwrap().id);
}

#[path = "fixtures/room_purge.rs"]
mod room_purge;

#[tokio::test]
async fn what_goes_with_the_events_of_a_purge_matches_postgres() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("purge.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    for seed in [
        include_str!("fixtures/room_directory.sql"),
        include_str!("fixtures/room_purge.sql"),
    ] {
        sqlx::raw_sql(seed).execute(&mut conn).await.unwrap();
    }
    let conn = tokio::sync::Mutex::new(conn);
    room_purge::check(&store, async |sql| {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut *conn.lock().await)
            .await
            .unwrap()
    })
    .await;
}
