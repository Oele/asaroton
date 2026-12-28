//! A signed room timeline observed through independent writer and reader pools.
use std::time::Duration;

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, room_version, signing};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomVersionId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};
use tokio::time::timeout;

use super::{MySqlStore, events::persist_one};
use crate::{
    CurrentStateDelta, EventState, Membership, PersistEvent, PersistedEvent, RoomInfo, StateStore,
};

/// What a later write of the same event gives.
fn as_it_was(stored: &PersistedEvent) -> PersistedEvent {
    PersistedEvent {
        written: false,
        ..stored.clone()
    }
}

struct Timeline {
    key: SigningKey,
    create: Pdu,
    join: Pdu,
}

fn signed(key: &SigningKey, builder: PduBuilder, time: u32) -> Pdu {
    builder
        .origin_server_ts(MilliSecondsSinceUnixEpoch(time.into()))
        .depth(time.into())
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
        current_state_delta: None,
        forward_extremities: Some(vec![pdu.event_id().to_owned()]),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
    }
}

fn state_write(pdu: &Pdu, prev: Option<i64>) -> PersistEvent {
    let (kind, key) = pdu.state_tuple().unwrap();
    let delta = vec![((kind, key.to_owned()), pdu.event_id().to_owned())];
    PersistEvent {
        current_state_delta: Some(CurrentStateDelta {
            upsert: delta.clone(),
            remove: vec![],
            left: vec![],
        }),
        ..write(pdu, EventState::New { prev, delta })
    }
}

impl Timeline {
    fn new() -> Self {
        let room = room_id!("!timeline:example.org");
        let alice = user_id!("@alice:example.org");
        // Fixed test-only seed and event times make the signed rows reproducible after restore.
        let key = SigningKey::from_seed(&[0x42; 32], "timeline").unwrap();
        let create = signed(
            &key,
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate)
                .room_id(room.to_owned())
                .state_key("")
                .content(&json!({"creator":alice,"room_version":"10"}))
                .unwrap(),
            1,
        );
        let join = signed(
            &key,
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember)
                .room_id(room.to_owned())
                .state_key(alice.to_string())
                .prev_events([create.event_id().to_owned()])
                .auth_events([create.event_id().to_owned()])
                .content(&json!({"membership":"join","displayname":"Alice 雪"}))
                .unwrap(),
            2,
        );
        Self { key, create, join }
    }

    async fn persist(&self, store: &MySqlStore) -> (i64, i64) {
        assert!(
            store
                .create_room(RoomInfo {
                    room_id: self.create.room_id().to_owned(),
                    room_version: RoomVersionId::V10,
                    creator: Some(self.create.sender().to_owned()),
                    created_ts: 1,
                    is_public: false,
                })
                .await
                .unwrap()
        );

        let first = store
            .persist_timeline_event(&state_write(&self.create, None))
            .await
            .unwrap();
        assert_eq!(first.stream_ordering, 1);
        let create_group = first.state_group.unwrap();
        let join_write = state_write(&self.join, Some(create_group));
        let second = store.persist_timeline_event(&join_write).await.unwrap();
        assert_eq!(second.stream_ordering, 2);
        assert!(second.written);
        assert_eq!(
            store.persist_timeline_event(&join_write).await.unwrap(),
            as_it_was(&second)
        );
        let join_group = second.state_group.unwrap();
        assert_ne!(create_group, join_group);
        (create_group, join_group)
    }

    fn next_event(&self, parent: &Pdu, kind: TimelineEventType) -> PduBuilder {
        PduBuilder::new(self.join.sender().to_owned(), kind)
            .room_id(self.create.room_id().to_owned())
            .prev_events([parent.event_id().to_owned()])
            .auth_events([
                self.create.event_id().to_owned(),
                self.join.event_id().to_owned(),
            ])
    }

    fn message(&self, time: u32, body: &str, parent: &Pdu) -> Pdu {
        signed(
            &self.key,
            self.next_event(parent, TimelineEventType::RoomMessage)
                .content(&json!({"msgtype":"m.text","body":body}))
                .unwrap(),
            time,
        )
    }
    fn messages(&self) -> [Pdu; 2] {
        let early = self.message(3, "first 雪\0line", &self.join);
        let later = self.message(4, "next 💬", &early);
        [early, later]
    }
}

async fn check_batch_rollback(
    room: &Timeline,
    store: &MySqlStore,
    reader: &MySqlStore,
    group: i64,
) {
    let name = signed(
        &room.key,
        room.next_event(&room.join, TimelineEventType::RoomName)
            .state_key("")
            .content(&json!({"name":"rolled back"}))
            .unwrap(),
        9,
    );
    let invalid = room.message(10, "missing forward extremity", &name);
    let writes = [
        state_write(&name, Some(group)),
        PersistEvent {
            forward_extremities: Some(vec![ruma::event_id!("$absent").to_owned()]),
            ..write(&invalid, EventState::Existing(group))
        },
    ];
    assert!(matches!(
        store.persist_timeline_events(&writes).await,
        Err(crate::Error::NotFound("forward extremity"))
    ));
    let id = room.create.room_id();
    assert_eq!(reader.stream_positions().await.unwrap().events, 2);
    for pdu in [&name, &invalid] {
        assert!(reader.get_event(pdu.event_id()).await.unwrap().is_none());
    }
    assert_eq!(
        reader
            .current_state_event(id, &StateEventType::RoomName, "")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        reader.forward_extremities(id).await.unwrap(),
        [room.join.event_id().to_owned()]
    );
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM state_groups), (SELECT COUNT(*) FROM state_groups_state),
                (SELECT COUNT(*) FROM event_edges), (SELECT COUNT(*) FROM event_auth)",
    )
    .fetch_one(&reader.pool)
    .await
    .unwrap();
    assert_eq!(counts, (2, 2, 1, 1));
}

async fn check_publication(
    room: &Timeline,
    writer: &MySqlStore,
    peer: &MySqlStore,
    reader: &MySqlStore,
    group: i64,
    messages: &[Pdu; 2],
) {
    let [early, later] = messages;
    let writes = [
        write(early, EventState::Existing(group)),
        write(later, EventState::Existing(group)),
    ];
    let mut tx = writer.pool.begin().await.unwrap();
    let held = persist_one(&mut tx, &writes[0]).await.unwrap();
    assert_eq!(held.stream_ordering, 3);

    let second = peer.persist_timeline_event(&writes[1]);
    tokio::pin!(second);
    assert!(
        timeout(Duration::from_millis(100), &mut second)
            .await
            .is_err()
    );
    let id = room.create.room_id();
    assert_eq!(reader.stream_positions().await.unwrap().events, 2);
    assert!(reader.get_event(early.event_id()).await.unwrap().is_none());
    assert!(reader.get_event(later.event_id()).await.unwrap().is_none());
    let changes = reader.room_events_since(id, 2, i64::MAX, 10).await.unwrap();
    assert!(matches!(changes.as_slice(), []));
    assert_eq!(
        reader.forward_extremities(id).await.unwrap(),
        [room.join.event_id().to_owned()]
    );
    tx.commit().await.unwrap();
    let published = timeout(Duration::from_secs(10), second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.stream_ordering, 4);
    let events: &dyn crate::EventStore = reader;
    assert!(
        events.stream_position_reportable(crate::SyncStream::Events, published.stream_ordering)
    );
    timeout(
        Duration::from_secs(1),
        events.stream_position_settles(crate::SyncStream::Events, published.stream_ordering),
    )
    .await
    .unwrap();
    assert_eq!(reader.stream_positions().await.unwrap().events, 4);
    assert!(held.written && published.written);
    // Duplicate writes preserve both original positions and the final current-state projections.
    assert_eq!(
        writer.persist_timeline_events(&writes).await.unwrap(),
        [as_it_was(&held), as_it_was(&published)]
    );
    assert_eq!(reader.stream_positions().await.unwrap().events, 4);
}

async fn check_state(
    room: &Timeline,
    store: &MySqlStore,
    create_group: i64,
    join_group: i64,
    last: &Pdu,
) {
    let id = room.create.room_id();
    let alice = room.join.sender();
    let mut state = store.current_state(id).await.unwrap();
    assert_eq!(state.len(), 2);
    assert_eq!(
        store
            .current_state_event(id, &StateEventType::RoomCreate, "")
            .await
            .unwrap(),
        Some(room.create.event_id().to_owned())
    );
    assert_eq!(
        store
            .current_state_event(id, &StateEventType::RoomMember, alice.as_str())
            .await
            .unwrap(),
        Some(room.join.event_id().to_owned())
    );
    let keys = [
        (
            StateEventType::RoomMember,
            format!("{alice}{}", "雪".repeat(1500)),
        ),
        (StateEventType::RoomMember, alice.to_string()),
        (StateEventType::RoomMember, alice.to_string().to_uppercase()),
    ];
    let filtered = store
        .state_at_group_filtered(join_group, &keys)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].event_id.as_str(), room.join.event_id().as_str());
    let pdus = store.current_state_pdus_for(id, &keys).await.unwrap();
    assert_eq!(pdus.len(), 1);
    assert_eq!(pdus[0].event_id(), room.join.event_id());
    let mut historic = store.state_at_group(join_group).await.unwrap();
    let compare =
        |rows: &mut Vec<crate::CurrentStateEntry>| rows.sort_by(|a, b| a.event_id.cmp(&b.event_id));
    compare(&mut historic);
    compare(&mut state);
    assert_eq!(historic, state);
    let initial = store.state_at_group(create_group).await.unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(
        initial[0].event_id.as_str(),
        room.create.event_id().as_str()
    );
    assert_eq!(
        store
            .state_group_before(room.join.event_id())
            .await
            .unwrap(),
        Some(create_group)
    );
    assert_eq!(
        store.state_group_before(last.event_id()).await.unwrap(),
        Some(join_group)
    );
    let membership = Membership {
        room_id: id.to_owned(),
        user_id: alice.to_owned(),
        membership: MembershipState::Join,
        event_id: room.join.event_id().to_owned(),
        sender: alice.to_owned(),
        display_name: Some("Alice 雪".to_owned()),
        avatar_url: None,
        stream_ordering: 2,
        forgotten: false,
    };
    assert_eq!(
        store.get_membership(id, alice).await.unwrap(),
        Some(membership.clone())
    );
    assert_eq!(store.members(id, Some("join")).await.unwrap(), [membership]);
    assert_eq!(
        store.rooms_for_user(alice, "join").await.unwrap(),
        [id.to_owned()]
    );
    assert_eq!(
        store.forward_extremities(id).await.unwrap(),
        [last.event_id().to_owned()]
    );
    assert_eq!(
        store.missing_prev_events(id).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
}

async fn check_signed_rows(
    room: &Timeline,
    store: &MySqlStore,
    messages: &[Pdu; 2],
    join_group: i64,
) {
    let id = room.create.room_id();
    assert_eq!(store.stream_positions().await.unwrap().events, 4);
    let page = store.room_events_since(id, 0, 4, 10).await.unwrap();
    let raw: Vec<(i64, Vec<u8>, Vec<u8>)> = sqlx::query_as(
        "SELECT stream_ordering, event_id, CAST(json AS BINARY) FROM events ORDER BY stream_ordering",
    ).fetch_all(&store.pool).await.unwrap();
    assert_eq!((page.len(), raw.len()), (4, 4));
    let keys = room.key.public_key_map(server_name!("example.org"));
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    for (((position, bytes_id, bytes), event), original) in
        raw.iter()
            .zip(&page)
            .zip([&room.create, &room.join, &messages[0], &messages[1]])
    {
        assert_eq!(
            u64::try_from(*position).unwrap(),
            u64::from(original.depth())
        );
        assert_eq!(*position, event.stream_ordering);
        assert_eq!(bytes_id.as_slice(), original.event_id().as_str().as_bytes());
        assert_eq!(
            bytes.as_slice(),
            canonical::to_string(original.raw()).as_bytes()
        );
        assert_eq!(event.event_id(), original.event_id());
        assert_eq!(event.pdu.raw(), original.raw());
        assert!(matches!(
            signing::verify_event(&keys, event.pdu.raw(), &rules).unwrap(),
            ruma::signatures::Verified::All
        ));
        let found = store.get_event(original.event_id()).await.unwrap().unwrap();
        assert_eq!(found.event_id(), original.event_id());
        assert_eq!(found.pdu.raw(), original.raw());
    }
    for (after, upto, expected) in [(2, 3, &messages[0]), (3, 4, &messages[1])] {
        let page = store.room_events_since(id, after, upto, 1).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].event_id(), expected.event_id());
        assert_eq!(page[0].state_group, Some(join_group));
    }
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_timeline_test"]
async fn signed_timeline_is_atomic_and_survives_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let room = Timeline::new();
    let messages = room.messages();
    let restore = std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_TIMELINE");
    let (reopened, create_group, join_group) = match restore.as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_timeline_restored_test");
            let store = super::tests::read_only_store(&url).await;
            let mut groups = Vec::new();
            for state in [&room.create, &room.join] {
                groups.push(
                    store
                        .get_event(state.event_id())
                        .await
                        .unwrap()
                        .unwrap()
                        .state_group
                        .unwrap(),
                );
            }
            assert_ne!(groups[0], groups[1]);
            (store, groups[0], groups[1])
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_timeline_test", 0));
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            let reader = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            let (create_group, join_group) = room.persist(&writer).await;
            check_batch_rollback(&room, &writer, &reader, join_group).await;
            check_publication(&room, &writer, &peer, &reader, join_group, &messages).await;
            writer.close().await;
            reader.close().await;
            peer.close().await;
            (
                MySqlStore::connect(&url, 1).await.unwrap(),
                create_group,
                join_group,
            )
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_TIMELINE value"),
    };
    check_state(&room, &reopened, create_group, join_group, &messages[1]).await;
    check_signed_rows(&room, &reopened, &messages, join_group).await;
    reopened.close().await;
}
