//! Retry scheduling, stored outlier reads and room purges on a file-backed store.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    AwaitingAuth, EventState, OldHistory, PersistEvent, RoomInfo, RoomStore, sqlite::SqliteStore,
};
use ruma::{
    OwnedEventId, RoomId, RoomVersionId, event_id, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::json;

#[tokio::test]
async fn deliveries_keep_the_first_schedule_and_retries_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("auth.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!one:example.org");
    let other_room = room_id!("!two:example.org");
    let origin = server_name!("first.example");
    let first = event_id!("$first");
    let second = event_id!("$second");
    let other = event_id!("$other");
    store.await_auth(first, room, origin, 5, 20).await.unwrap();
    store
        .await_auth(first, other_room, server_name!("second.example"), 2, 1)
        .await
        .unwrap();
    store.await_auth(second, room, origin, 8, 5).await.unwrap();
    store
        .await_auth(other, other_room, origin, 6, 80)
        .await
        .unwrap();

    assert_eq!(store.events_awaiting_auth_due(1, 10).await.unwrap(), []);
    assert_eq!(
        store.events_awaiting_auth_due(5, 10).await.unwrap()[0].event_id,
        second
    );
    let oldest = AwaitingAuth {
        event_id: first.to_owned(),
        room_id: room.to_owned(),
        origin: origin.to_owned(),
        first_ts: 5,
        tries: 0,
    };
    assert_eq!(
        store.events_awaiting_auth_due(20, 1).await.unwrap(),
        std::slice::from_ref(&oldest)
    );
    assert_eq!(store.events_awaiting_auth_due(20, 0).await.unwrap(), []);
    assert!(store.events_awaiting_auth_due(20, -1).await.is_err());

    let peer = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::join!(
        store.reschedule_awaiting_auth(first, 90),
        peer.reschedule_awaiting_auth(first, 90),
    );
    a.unwrap();
    b.unwrap();
    peer.close().await;
    store.close().await;
    let store = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        store.events_awaiting_auth_due(89, 10).await.unwrap().len(),
        2
    );
    store.hasten_awaiting_auth(room, 10).await.unwrap();
    assert_eq!(
        store.events_awaiting_auth_due(5, 10).await.unwrap()[0].event_id,
        second
    );
    let due = store.events_awaiting_auth_due(10, 10).await.unwrap();
    assert_eq!(due.len(), 2);
    assert_eq!(due[0], AwaitingAuth { tries: 2, ..oldest });
    assert_eq!(due[1].event_id, second);
    store.forget_awaiting_auth(first).await.unwrap();
    store.forget_awaiting_auth(first).await.unwrap();
    let due = store.events_awaiting_auth_due(80, 10).await.unwrap();
    assert_eq!(
        due.iter().map(|a| &*a.event_id).collect::<Vec<_>>(),
        [other, second]
    );
}

async fn rejected_outlier(
    store: &SqliteStore,
    room: &RoomId,
    key: &SigningKey,
    depth: u32,
) -> OwnedEventId {
    let pdu = PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .depth(depth.into())
    .content(&json!({"msgtype": "m.text", "body": "pending"}))
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        key,
        server_name!("example.org"),
    )
    .unwrap()
    .with_rejected(true);
    let id = pdu.event_id().to_owned();
    store
        .persist_event(PersistEvent {
            pdu,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn reads_stored_outliers_in_order_and_purges_room_and_history_entries() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}",
        dir.path().join("pending-events.db").display()
    );
    let store = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!one:example.org");
    let other_room = room_id!("!two:example.org");
    let key = SigningKey::generate("k1").unwrap();
    let origin = server_name!("example.org");
    store
        .create_room(&RoomInfo {
            room_id: room.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 0,
        })
        .await
        .unwrap();
    let higher = rejected_outlier(&store, room, &key, 12).await;
    let lower = rejected_outlier(&store, room, &key, 9).await;
    let missing = event_id!("$missing");
    let other = event_id!("$other");
    for id in [&*higher, &*lower, missing] {
        store.await_auth(id, room, origin, 1, 5).await.unwrap();
    }
    store
        .await_auth(other, other_room, origin, 2, 5)
        .await
        .unwrap();
    let listed = store.set_aside_ids(room).await.unwrap();
    assert_eq!(listed, [&*lower, &*higher]);
    let events = store.get_events(&listed).await.unwrap();
    assert!(events.iter().all(|e| e.outlier && e.pdu.rejected()));
    assert_eq!(
        store.set_aside_ids(other_room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        store
            .purge_history(room, &OldHistory::before(i64::MAX))
            .await
            .unwrap(),
        2
    );
    let due = store.events_awaiting_auth_due(5, 10).await.unwrap();
    assert_eq!(
        due.iter().map(|a| &*a.event_id).collect::<Vec<_>>(),
        [missing, other]
    );
    store.purge_room(room).await.unwrap();
    let due = store.events_awaiting_auth_due(5, 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].event_id, other);
}

#[path = "fixtures/awaiting.rs"]
mod awaiting;

#[tokio::test]
async fn no_room_or_server_takes_the_whole_list() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("awaiting.db").display());
    awaiting::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
