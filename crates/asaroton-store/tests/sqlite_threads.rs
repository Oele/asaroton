//! Thread subscriptions participate in SQLite sync snapshots, including after a restart.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{StreamPositions, ThreadSubscriptionStore, sqlite::SqliteStore};
use ruma::{event_id, room_id, user_id};

#[tokio::test]
async fn thread_cursor_and_unsubscribe_marker_survive_restart() {
    let lab = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", lab.path().join("threads.sqlite").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:example.test");
    let bob = user_id!("@bob:example.test");
    let room = room_id!("!room:example.test");
    let one = event_id!("$one");
    let two = event_id!("$two");

    assert_eq!(
        db.stream_positions().await.unwrap(),
        StreamPositions::default()
    );
    let before = db.subscribe_thread(alice, room, one, true).await.unwrap();
    let middle = db.subscribe_thread(bob, room, one, true).await.unwrap();
    let active = db.subscribe_thread(alice, room, two, false).await.unwrap();
    let after = db.unsubscribe_thread(alice, room, one, 27).await.unwrap();
    assert!(before < middle && middle < active && active < after);
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        db.stream_positions().await.unwrap(),
        StreamPositions {
            thread_subscriptions: after,
            ..StreamPositions::default()
        },
    );
    assert_eq!(db.max_thread_subscription_stream_id().await.unwrap(), after);
    let changes = db
        .thread_subscription_changes(alice, Some(before), None, 2, false)
        .await
        .unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        (
            changes[0].stream_id,
            changes[0].subscribed,
            changes[0].unsubscribed_at
        ),
        (after, false, Some(27))
    );
    assert_eq!(
        (
            changes[1].stream_id,
            changes[1].subscribed,
            changes[1].automatic
        ),
        (active, true, false)
    );
    assert_eq!(
        db.thread_subscription_changes(alice, Some(before), Some(after), 1, true)
            .await
            .unwrap(),
        vec![changes[1].clone()]
    );
    let bob_state = db
        .get_thread_subscription(bob, room, one)
        .await
        .unwrap()
        .unwrap();
    assert!(bob_state.automatic && bob_state.subscribed);
    assert!(db.subscribe_thread(alice, room, one, false).await.unwrap() > after);
    assert_eq!(
        db.get_thread_subscription(alice, room, one)
            .await
            .unwrap()
            .unwrap()
            .unsubscribed_at,
        None
    );
    db.close().await;
}
