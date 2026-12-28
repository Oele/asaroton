//! Normal event writes as seen by a second opener of the same SQLite file.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, EventState, PersistEvent, PersistedEvent, RoomInfo, StateStore, StoredEvent,
    sqlite::SqliteStore,
};
use ruma::{
    RoomVersionId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::json;
use tempfile::{TempDir, tempdir};

/// What a later write of the same event gives.
fn as_it_was(stored: &PersistedEvent) -> PersistedEvent {
    PersistedEvent {
        written: false,
        ..stored.clone()
    }
}

struct Room {
    _directory: TempDir,
    writer: SqliteStore,
    reader: SqliteStore,
    key: SigningKey,
    create: Pdu,
    group: i64,
}

fn signed(builder: PduBuilder, key: &SigningKey) -> Pdu {
    builder
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            key,
            server_name!("example.org"),
        )
        .unwrap()
}

fn write(pdu: &Pdu, state: EventState) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

fn accept_state(pdu: &Pdu, prev: Option<i64>) -> PersistEvent {
    let key = (
        StateEventType::from(pdu.event_type().to_string().as_str()),
        pdu.state_key().unwrap().to_owned(),
    );
    let delta = vec![(key, pdu.event_id().to_owned())];
    PersistEvent {
        current_state_delta: Some(CurrentStateDelta {
            upsert: delta.clone(),
            remove: vec![],
            left: vec![],
        }),
        forward_extremities: Some(vec![pdu.event_id().to_owned()]),
        ..write(pdu, EventState::New { prev, delta })
    }
}

impl Room {
    async fn open() -> Self {
        let directory = tempdir().unwrap();
        let url = format!(
            "sqlite://{}",
            directory.path().join("room.sqlite").display()
        );
        let writer = SqliteStore::connect(&url).await.unwrap();
        let reader = SqliteStore::connect(&url).await.unwrap();
        let room = room_id!("!test:example.org");
        let alice = user_id!("@alice:example.org");
        let key = SigningKey::generate("k1").unwrap();
        writer
            .create_room(&RoomInfo {
                room_id: room.to_owned(),
                room_version: RoomVersionId::V10,
                creator: Some(alice.to_owned()),
                is_public: false,
                created_ts: 1,
            })
            .await
            .unwrap();
        let create = signed(
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate)
                .room_id(room.to_owned())
                .state_key("")
                .content(&json!({"creator":alice, "room_version":"10"}))
                .unwrap(),
            &key,
        );
        let stored = writer
            .persist_event(accept_state(&create, None))
            .await
            .unwrap();
        Self {
            _directory: directory,
            writer,
            reader,
            key,
            create,
            group: stored.state_group.unwrap(),
        }
    }

    fn name(&self, name: &str, parent: &Pdu) -> Pdu {
        signed(
            PduBuilder::new(
                user_id!("@alice:example.org").to_owned(),
                TimelineEventType::RoomName,
            )
            .room_id(self.create.room_id().to_owned())
            .state_key("")
            .content(&json!({"name":name}))
            .unwrap()
            .prev_events(vec![parent.event_id().to_owned()])
            .auth_events(vec![self.create.event_id().to_owned()]),
            &self.key,
        )
    }
}

#[tokio::test]
async fn later_failure_rolls_back_the_batch_and_its_sync_position() {
    let room = Room::open().await;
    let id = room.create.room_id();
    let before = room.reader.stream_positions().await.unwrap().events;
    let first = room.name("First", &room.create);
    let second = room.name("Second", &first);
    let accepted = accept_state(&first, Some(room.group));
    let bad = accept_state(&second, Some(i64::MAX)); // No such parent state group.
    assert!(
        room.writer
            .persist_events(vec![accepted.clone(), bad])
            .await
            .is_err()
    );
    assert_eq!(room.reader.stream_positions().await.unwrap().events, before);
    assert_eq!(
        room.reader
            .have_events(&[first.event_id().to_owned(), second.event_id().to_owned()])
            .await
            .unwrap(),
        Vec::<ruma::OwnedEventId>::new()
    );
    assert_eq!(
        room.reader
            .current_state_event(id, &StateEventType::RoomName, "")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        room.reader.forward_extremities(id).await.unwrap(),
        [room.create.event_id().to_owned()]
    );

    // The federation batch may combine a placed event with an outlier.
    let batch = vec![accepted, write(&second, EventState::Outlier)];
    let stored = room.writer.persist_events(batch.clone()).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].event_id, first.event_id());
    assert_eq!(stored[1].event_id, second.event_id());
    assert!(stored[0].stream_ordering > before);
    assert!(stored[1].stream_ordering > stored[0].stream_ordering);
    assert!(stored[0].written && stored[1].written);
    assert_eq!(
        room.writer.persist_events(batch).await.unwrap(),
        stored.iter().map(as_it_was).collect::<Vec<_>>()
    );
    let upto = room.reader.stream_positions().await.unwrap().events;
    let visible = room
        .reader
        .room_events_since(id, before, upto, 10)
        .await
        .unwrap();
    assert_eq!(
        visible
            .iter()
            .map(StoredEvent::event_id)
            .collect::<Vec<_>>(),
        [first.event_id()]
    );
    assert_eq!(
        room.reader
            .current_state_event(id, &StateEventType::RoomName, "")
            .await
            .unwrap(),
        Some(first.event_id().to_owned())
    );
    assert!(
        room.reader
            .get_event(second.event_id())
            .await
            .unwrap()
            .unwrap()
            .outlier
    );
}

#[tokio::test]
async fn accepted_outlier_and_rejected_state_reenter_the_timeline_at_fresh_positions() {
    let room = Room::open().await;
    let id = room.create.room_id();
    let first = room.name("Fetched as an outlier", &room.create);
    let second = room.name("Initially rejected", &first);
    let initial = room
        .writer
        .persist_events(vec![
            write(&first, EventState::Outlier),
            write(
                &second.with_rejected(true),
                EventState::Existing(room.group),
            ),
        ])
        .await
        .unwrap();
    let cursor = room.reader.stream_positions().await.unwrap().events;
    assert!(
        room.reader
            .get_event(second.event_id())
            .await
            .unwrap()
            .unwrap()
            .pdu
            .rejected()
    );
    assert_eq!(
        room.reader
            .current_state_event(id, &StateEventType::RoomName, "")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        room.reader
            .room_events_since(id, 0, cursor, 10)
            .await
            .unwrap()
            .len(),
        1
    );

    assert!(initial[0].written && initial[1].written);
    // A failed placement cannot turn an already accepted auth outlier into a rejection.
    let refused = write(&first.with_rejected(true), EventState::Existing(room.group));
    assert_eq!(
        room.writer.persist_event(refused).await.unwrap(),
        as_it_was(&initial[0])
    );
    let old = room
        .reader
        .get_event(first.event_id())
        .await
        .unwrap()
        .unwrap();
    assert!(old.outlier && !old.pdu.rejected() && old.state_group.is_none());

    let promoted = room
        .writer
        .persist_event(accept_state(&first, Some(room.group)))
        .await
        .unwrap();
    assert!(promoted.stream_ordering > cursor);
    let first_group = promoted.state_group.unwrap();
    let accepted = accept_state(&second, Some(first_group));
    let recovered = room.writer.persist_event(accepted.clone()).await.unwrap();
    assert!(recovered.stream_ordering > promoted.stream_ordering);
    assert_eq!(
        room.writer.persist_event(accepted).await.unwrap(),
        as_it_was(&recovered)
    );
    let upto = room.reader.stream_positions().await.unwrap().events;
    let visible = room
        .reader
        .room_events_since(id, cursor, upto, 10)
        .await
        .unwrap();
    assert_eq!(
        visible
            .iter()
            .map(StoredEvent::event_id)
            .collect::<Vec<_>>(),
        [first.event_id(), second.event_id()]
    );
    assert!(visible.iter().all(|e| !e.outlier && !e.pdu.rejected()));
    assert_eq!(
        room.reader
            .current_state_event(id, &StateEventType::RoomName, "")
            .await
            .unwrap(),
        Some(second.event_id().to_owned())
    );
    assert_eq!(
        room.reader.forward_extremities(id).await.unwrap(),
        [second.event_id().to_owned()]
    );
}
