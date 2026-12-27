//! SQLite read receipts and the positions consumed by incremental sync.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{Receipt, sqlite::SqliteStore};
use ruma::{EventId, RoomId, UserId, event_id, room_id, user_id};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

async fn open() -> (TempDir, String, SqliteStore) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("receipts.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

fn receipt(
    room: &RoomId,
    user: &UserId,
    ty: &str,
    thread: Option<&str>,
    event: &EventId,
    ts: i64,
) -> Receipt {
    Receipt {
        room_id: room.to_owned(),
        user_id: user.to_owned(),
        receipt_type: ty.to_owned(),
        thread_id: thread.map(str::to_owned),
        event_id: event.to_owned(),
        data: json!({"ts": ts, "org.example.extra": "preserved"}),
        stream_id: 0,
    }
}

#[tokio::test]
async fn latest_submission_replaces_only_its_user_type_and_thread_and_survives_restart() {
    let (_dir, url, store) = open().await;
    let room = room_id!("!room:local.test");
    let other_room = room_id!("!other:local.test");
    let alice = user_id!("@alice:local.test");
    let bob = user_id!("@bob:remote.test");
    let earlier = event_id!("$earlier");
    let later = event_id!("$later");

    let first = store
        .set_receipt(receipt(room, alice, "m.read", None, later, 99))
        .await
        .unwrap()
        .unwrap();
    let mut expected = Vec::new();
    for mut r in [
        receipt(room, alice, "m.read.private", None, later, 100),
        receipt(room, alice, "m.read", Some("main"), later, 101),
        receipt(room, alice, "m.read", Some("$thread"), later, 102),
        receipt(room, bob, "m.read", None, later, 103),
        receipt(other_room, alice, "m.read", None, earlier, 104),
        // Neither event is known here: the later submission counts.
        receipt(room, alice, "m.read", None, earlier, 1),
    ] {
        r.stream_id = store.set_receipt(r.clone()).await.unwrap().unwrap();
        expected.push(r);
    }
    let latest = expected.last().unwrap().stream_id;
    assert_eq!(store.stream_positions().await.unwrap().receipts, latest);
    store.close().await;
    let db = SqliteStore::connect(&url).await.unwrap();

    assert_eq!(db.max_receipt_stream_id().await.unwrap(), latest);
    assert_eq!(db.receipts_since(first, 2).await.unwrap(), expected[..2]);
    assert_eq!(
        db.receipts_since(expected[1].stream_id, usize::MAX)
            .await
            .unwrap(),
        expected[2..]
    );
    assert_eq!(
        db.receipts_since(0, 0).await.unwrap(),
        Vec::<Receipt>::new()
    );
    assert_eq!(
        db.receipts_for_room(room, expected[2].stream_id)
            .await
            .unwrap(),
        [expected[3].clone(), expected[5].clone()]
    );
    assert_eq!(
        db.user_receipts(room, alice).await.unwrap(),
        [
            expected[0].clone(),
            expected[1].clone(),
            expected[2].clone(),
            expected[5].clone()
        ]
    );
    let candidates = [room.to_owned(), other_room.to_owned(), room.to_owned()];
    assert_eq!(
        db.rooms_with_receipts_since(&candidates, expected[4].stream_id)
            .await
            .unwrap(),
        [room.to_owned()]
    );
    assert_eq!(
        db.rooms_with_receipts_since(&[], 0).await.unwrap(),
        Vec::<ruma::OwnedRoomId>::new()
    );
}

#[tokio::test]
async fn badges_count_only_known_read_positions_in_the_same_room() {
    let (_dir, url, store) = open().await;
    let room = room_id!("!room:local.test");
    let user = user_id!("@remote:elsewhere.test");
    for (ty, thread, event) in [
        ("m.read", None, event_id!("$late")),
        ("m.read.private", Some("main"), event_id!("$known")),
        ("m.read", Some("$thread"), event_id!("$wrongroom")),
        ("org.example.receipt", None, event_id!("$custom")),
    ] {
        store
            .set_receipt(receipt(room, user, ty, thread, event, 1))
            .await
            .unwrap();
    }
    assert_eq!(store.user_read_positions(user).await.unwrap(), Vec::new());

    // Federation may deliver a receipt before we know which room owns its event.
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    for (id, event_room, position) in [
        ("$late", room.as_str(), 2),
        ("$known", room.as_str(), 3),
        ("$wrongroom", "!different:local.test", 7),
        ("$custom", room.as_str(), 8),
    ] {
        sqlx::query("INSERT INTO events
            (event_id, room_id, stream_ordering, event_type, sender, origin_server_ts, depth, json, received_ts)
            VALUES (?, ?, ?, 'm.room.message', '@author:local.test', 0, 1, '{}', 0)")
            .bind(id).bind(event_room).bind(position).execute(&mut conn).await.unwrap();
    }
    let mut positions = store.user_read_positions(user).await.unwrap();
    positions.sort();
    assert_eq!(
        positions,
        [
            (room.to_owned(), None, 2),
            (room.to_owned(), Some("main".into()), 3)
        ]
    );
}

#[tokio::test]
async fn two_writers_publish_distinct_committed_positions_and_failed_write_reuses_no_visible_position()
 {
    let (_dir, url, a) = open().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!room:local.test");
    let user = user_id!("@alice:local.test");
    let e = event_id!("$seen");
    let public = receipt(room, user, "m.read", None, e, 1);
    let private = receipt(room, user, "m.read.private", None, e, 2);
    let (a_pos, b_pos) = tokio::join!(
        a.set_receipt(public.clone()),
        b.set_receipt(private.clone())
    );
    let mut committed = [a_pos.unwrap().unwrap(), b_pos.unwrap().unwrap()];
    committed.sort_unstable();
    assert_eq!(committed, [1, 2]);
    assert_eq!(a.stream_positions().await.unwrap().receipts, 2);

    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    let mut tx = conn.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE sync_stream_positions SET position = 3 WHERE name = 'receipts'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE receipts SET stream_id = 3 WHERE stream_id = 2")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(a.stream_positions().await.unwrap().receipts, 2);
    assert_eq!(a.max_receipt_stream_id().await.unwrap(), 2);
    assert_eq!(a.receipts_since(2, 1).await.unwrap(), Vec::<Receipt>::new());
    tx.rollback().await.unwrap();

    sqlx::query(
        "CREATE TRIGGER reject_receipt BEFORE UPDATE ON receipts
                 BEGIN SELECT RAISE(ABORT, 'receipt write interrupted'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let next = receipt(room, user, "m.read", None, event_id!("$next"), 3);
    assert!(a.set_receipt(next).await.is_err());
    assert_eq!(b.stream_positions().await.unwrap().receipts, 2);
    assert_eq!(b.max_receipt_stream_id().await.unwrap(), 2);
    sqlx::query("DELETE FROM receipts")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(b.max_receipt_stream_id().await.unwrap(), 0);
    conn.close().await.unwrap();
    a.close().await;
    b.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(reopened.stream_positions().await.unwrap().receipts, 2);
    let mut next = public;
    next.stream_id = reopened.set_receipt(next.clone()).await.unwrap().unwrap();
    assert_eq!(next.stream_id, 3);
    assert_eq!(reopened.receipts_since(2, 1).await.unwrap(), [next]);
}

#[path = "fixtures/receipts_forward.rs"]
mod receipts_forward;

#[tokio::test]
async fn a_receipt_only_goes_forward() {
    let (_dir, _, store) = open().await;
    receipts_forward::check(&store).await;
}
