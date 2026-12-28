//! Accepted SQLite timeline events, checkpoint visibility and signed event round trips.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version, signing};
use asaroton_store::{
    CurrentStateDelta, CurrentStateEntry, EventState, PersistEvent, PersistedEvent, RoomInfo,
    StateStore, sqlite::SqliteStore,
};
use ruma::{
    OwnedRoomId, RoomVersionId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

struct Fixture {
    _dir: TempDir,
    url: String,
    store: SqliteStore,
    room_id: OwnedRoomId,
    key: SigningKey,
    create: Pdu,
    group: i64,
}

impl Fixture {
    async fn open() -> Self {
        let dir = tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("store.db").display());
        let store = SqliteStore::connect(&url).await.unwrap();
        let room_id = room_id!("!test:example.org").to_owned();
        let alice = user_id!("@alice:example.org");
        let key = SigningKey::generate("k1").unwrap();
        store
            .create_room(&RoomInfo {
                room_id: room_id.clone(),
                room_version: RoomVersionId::V10,
                creator: Some(alice.to_owned()),
                is_public: false,
                created_ts: 1,
            })
            .await
            .unwrap();
        let create = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate)
            .room_id(room_id.clone())
            .state_key("")
            .content(&json!({"creator": alice, "room_version": "10"}))
            .unwrap()
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &key,
                server_name!("example.org"),
            )
            .unwrap();
        let delta = vec![(
            (StateEventType::RoomCreate, String::new()),
            create.event_id().to_owned(),
        )];
        let persisted = store
            .persist_timeline_event(&PersistEvent {
                pdu: create.clone(),
                state: EventState::New {
                    prev: None,
                    delta: delta.clone(),
                },
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: Some(CurrentStateDelta {
                    upsert: delta,
                    remove: vec![],
                    left: vec![],
                }),
                forward_extremities: Some(vec![create.event_id().to_owned()]),
            })
            .await
            .unwrap();
        assert_eq!(persisted.stream_ordering, 1);
        Self {
            _dir: dir,
            url,
            store,
            room_id,
            key,
            create,
            group: persisted.state_group.unwrap(),
        }
    }

    fn message(&self, body: &str) -> PersistEvent {
        let pdu = PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomMessage,
        )
        .room_id(self.room_id.clone())
        .content(&json!({"msgtype":"m.text", "body":body}))
        .unwrap()
        .prev_events(vec![self.create.event_id().to_owned()])
        .auth_events(vec![self.create.event_id().to_owned()])
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &self.key,
            server_name!("example.org"),
        )
        .unwrap();
        PersistEvent {
            forward_extremities: Some(vec![pdu.event_id().to_owned()]),
            pdu,
            state: EventState::Existing(self.group),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
        }
    }
}

#[tokio::test]
async fn appservice_cursors_survive_restart_independently() {
    let room = Fixture::open().await;
    assert_eq!(
        room.store.appservice_position("bridge").await.unwrap(),
        None
    );
    room.store
        .set_appservice_position("bridge", 21)
        .await
        .unwrap();
    room.store
        .set_appservice_position("Bridge", 9)
        .await
        .unwrap();
    room.store
        .set_appservice_position("bridge", 37)
        .await
        .unwrap();
    room.store.close().await;
    let db = SqliteStore::connect(&room.url).await.unwrap();
    assert_eq!(db.appservice_position("bridge").await.unwrap(), Some(37));
    assert_eq!(db.appservice_position("Bridge").await.unwrap(), Some(9));
    assert_eq!(db.event_position().await.unwrap(), 1);
}

#[tokio::test]
async fn replacing_forward_extremities_rolls_back_the_previous_set_on_error() {
    let room = Fixture::open().await;
    let initial = room.create.event_id().to_owned();
    let next = ruma::event_id!("$next").to_owned();
    let mut conn = SqliteConnection::connect(&room.url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_test_head BEFORE INSERT ON forward_extremities
                 WHEN NEW.event_id = '$next' BEGIN SELECT RAISE(ABORT, 'fixture failure'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        room.store
            .set_forward_extremities(&room.room_id, std::slice::from_ref(&next))
            .await
            .is_err()
    );
    assert_eq!(
        room.store.forward_extremities(&room.room_id).await.unwrap(),
        [initial]
    );
    sqlx::query("DROP TRIGGER reject_test_head")
        .execute(&mut conn)
        .await
        .unwrap();
    room.store
        .set_forward_extremities(&room.room_id, &[next.clone(), next.clone()])
        .await
        .unwrap();
    assert_eq!(
        room.store.forward_extremities(&room.room_id).await.unwrap(),
        [next]
    );
    room.store
        .set_forward_extremities(&room.room_id, &[])
        .await
        .unwrap();
    assert_eq!(
        room.store.forward_extremities(&room.room_id).await.unwrap(),
        [] as [ruma::OwnedEventId; 0]
    );
}

#[tokio::test]
async fn reserved_backfill_positions_survive_reopening_without_advancing_sync() {
    let room = Fixture::open().await;
    assert_eq!(
        room.store.reserve_backfill_orderings(0).await.unwrap(),
        [] as [i64; 0]
    );
    let slots = room.store.reserve_backfill_orderings(3).await.unwrap();
    assert_eq!(slots, [-1, -2, -3]);
    room.store.close().await;
    let db = SqliteStore::connect(&room.url).await.unwrap();
    let mut history = room.message("oldest");
    history.backfilled = true;
    history.stream_ordering = Some(slots[2]);
    history.forward_extremities = None;
    assert_eq!(db.persist_event(history).await.unwrap().stream_ordering, -3);
    assert_eq!(db.reserve_backfill_orderings(2).await.unwrap(), [-4, -5]);
    assert_eq!(db.stream_positions().await.unwrap().events, 1);
}

#[tokio::test]
async fn restart_preserves_signed_events_and_the_incremental_position() {
    let room = Fixture::open().await;
    let message = room.message("quote \" and e\u{301}");
    let stored = room.store.persist_timeline_event(&message).await.unwrap();
    let mut backfill = room.message("older");
    backfill.backfilled = true;
    backfill.forward_extremities = None;
    backfill.stream_ordering = Some(-40);
    assert_eq!(
        room.store
            .persist_timeline_event(&backfill)
            .await
            .unwrap()
            .stream_ordering,
        -40
    );
    assert!(stored.written);
    let as_it_was = PersistedEvent {
        written: false,
        ..stored
    };
    assert_eq!(
        room.store.persist_timeline_event(&message).await.unwrap(),
        as_it_was
    );
    let upto = room.store.event_position().await.unwrap();
    assert_eq!(upto, 2);
    room.store.close().await;
    let reopened = SqliteStore::connect(&room.url).await.unwrap();
    let next = room.message("after restart");
    assert_eq!(
        reopened
            .persist_timeline_event(&next)
            .await
            .unwrap()
            .stream_ordering,
        3
    );
    let mut older = room.message("another historical event");
    older.backfilled = true;
    older.forward_extremities = None;
    assert_eq!(
        reopened
            .persist_timeline_event(&older)
            .await
            .unwrap()
            .stream_ordering,
        -41
    );
    let page = reopened
        .room_events_since(&room.room_id, 1, upto, 50)
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].event_id(), message.pdu.event_id());
    assert_eq!(page[0].pdu.raw(), message.pdu.raw());
    let verified = signing::verify_event(
        &room.key.public_key_map(server_name!("example.org")),
        page[0].pdu.raw(),
        &room_version::rules(&RoomVersionId::V10).unwrap(),
    )
    .unwrap();
    assert!(matches!(verified, ruma::signatures::Verified::All));
    assert_eq!(
        reopened
            .get_event(backfill.pdu.event_id())
            .await
            .unwrap()
            .unwrap()
            .stream_ordering,
        -40
    );
    let following = reopened
        .room_events_since(
            &room.room_id,
            upto,
            reopened.event_position().await.unwrap(),
            50,
        )
        .await
        .unwrap();
    assert_eq!(following.len(), 1);
    assert_eq!(following[0].event_id(), next.pdu.event_id());
}

#[tokio::test]
async fn late_failure_rolls_back_event_state_graph_and_position() {
    let room = Fixture::open().await;
    let mut raw = SqliteConnection::connect(&room.url).await.unwrap();
    // Fail at the last step, after replacing the room's extremities.
    sqlx::query("CREATE TRIGGER fail_tip BEFORE INSERT ON forward_extremities BEGIN SELECT RAISE(ABORT, 'test fault'); END")
        .execute(&mut raw).await.unwrap();
    let alice = user_id!("@alice:example.org");
    let join = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.room_id.clone())
        .state_key(alice.to_string())
        .content(&json!({"membership":"join", "displayname":"Alice"}))
        .unwrap()
        .prev_events(vec![room.create.event_id().to_owned()])
        .auth_events(vec![room.create.event_id().to_owned()])
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &room.key,
            server_name!("example.org"),
        )
        .unwrap();
    let delta = vec![(
        (StateEventType::RoomMember, alice.to_string()),
        join.event_id().to_owned(),
    )];
    let write = PersistEvent {
        pdu: join.clone(),
        state: EventState::New {
            prev: Some(room.group),
            delta: delta.clone(),
        },
        current_state_delta: Some(CurrentStateDelta {
            upsert: delta,
            remove: vec![],
            left: vec![],
        }),
        forward_extremities: Some(vec![join.event_id().to_owned()]),
        backfilled: false,
        soft_failed: false,
        stream_ordering: None,
    };
    assert!(room.store.persist_timeline_event(&write).await.is_err());
    assert_eq!(room.store.event_position().await.unwrap(), 1);
    let counts: (i64,i64,i64,i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM state_groups), (SELECT count(*) FROM state_groups_state),
             (SELECT count(*) FROM current_state_events), (SELECT count(*) FROM room_memberships), (SELECT count(*) FROM event_edges), (SELECT count(*) FROM event_auth)")
        .fetch_one(&mut raw).await.unwrap();
    assert_eq!(counts, (1, 1, 1, 0, 0, 0));
    assert!(
        room.store
            .get_event(join.event_id())
            .await
            .unwrap()
            .is_none()
    );
    let tip: String = sqlx::query_scalar("SELECT event_id FROM forward_extremities")
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(tip, room.create.event_id().as_str());

    sqlx::query("DROP TRIGGER fail_tip")
        .execute(&mut raw)
        .await
        .unwrap();
    assert_eq!(
        room.store
            .persist_timeline_event(&write)
            .await
            .unwrap()
            .stream_ordering,
        2
    );
    let member: (String, String) =
        sqlx::query_as("SELECT membership, display_name FROM room_memberships")
            .fetch_one(&mut raw)
            .await
            .unwrap();
    assert_eq!(member, ("join".into(), "Alice".into()));
    let edges: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM event_edges), (SELECT count(*) FROM event_auth)",
    )
    .fetch_one(&mut raw)
    .await
    .unwrap();
    assert_eq!(edges, (1, 1));
}

#[tokio::test]
async fn independent_writers_never_share_a_position_or_publish_a_partial_write() {
    let room = Fixture::open().await;
    let second = SqliteStore::connect(&room.url).await.unwrap();
    let message = room.message("one event from two writers");
    let (a, b) = tokio::join!(
        room.store.persist_timeline_event(&message),
        second.persist_timeline_event(&message)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    // One of them wrote it, and the other found it.
    assert_ne!(a.written, b.written);
    assert_eq!(
        (a.event_id, a.stream_ordering, a.state_group),
        (b.event_id, b.stream_ordering, b.state_group)
    );
    assert_eq!(second.event_position().await.unwrap(), 2);
    let left = room.message("left");
    let right = room.message("right");
    let (a, b) = tokio::join!(
        room.store.persist_timeline_event(&left),
        second.persist_timeline_event(&right)
    );
    let mut positions = [a.unwrap().stream_ordering, b.unwrap().stream_ordering];
    positions.sort_unstable();
    assert_eq!(positions, [3, 4]);
    let page = second
        .room_events_since(&room.room_id, 2, 4, 2)
        .await
        .unwrap();
    assert_eq!(
        page.iter().map(|e| e.stream_ordering).collect::<Vec<_>>(),
        [3, 4]
    );
}

#[tokio::test]
async fn deleted_events_and_an_uncommitted_writer_do_not_move_a_clients_checkpoint() {
    let room = Fixture::open().await;
    let original = room.message("purged later");
    room.store.persist_timeline_event(&original).await.unwrap();
    let mut raw = SqliteConnection::connect(&room.url).await.unwrap();
    let mut writer = raw.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE event_stream_positions SET live = live + 1")
        .execute(&mut *writer)
        .await
        .unwrap();
    // An independent pool connection sees the earlier committed position.
    assert_eq!(room.store.event_position().await.unwrap(), 2);
    writer.rollback().await.unwrap();
    sqlx::query("DELETE FROM events WHERE event_id = ?")
        .bind(original.pdu.event_id().as_str())
        .execute(&mut raw)
        .await
        .unwrap();
    raw.close().await.unwrap();
    room.store.close().await;
    let reopened = SqliteStore::connect(&room.url).await.unwrap();
    assert_eq!(reopened.event_position().await.unwrap(), 2);
    let next = room.message("new after purge");
    assert_eq!(
        reopened
            .persist_timeline_event(&next)
            .await
            .unwrap()
            .stream_ordering,
        3
    );
    let found = reopened
        .room_events_since(&room.room_id, 2, 3, 5)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].event_id(), next.pdu.event_id());
}

impl Fixture {
    async fn set_topic(&self, parent: i64, old: &Pdu, topic: &str) -> (Pdu, i64) {
        let pdu = PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomTopic,
        )
        .room_id(self.room_id.clone())
        .state_key("")
        .content(&json!({"topic":topic}))
        .unwrap()
        .prev_events(vec![old.event_id().to_owned()])
        .auth_events(vec![self.create.event_id().to_owned()])
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &self.key,
            server_name!("example.org"),
        )
        .unwrap();
        let delta = vec![(
            (StateEventType::RoomTopic, String::new()),
            pdu.event_id().to_owned(),
        )];
        let stored = self
            .store
            .persist_timeline_event(&PersistEvent {
                pdu: pdu.clone(),
                state: EventState::New {
                    prev: Some(parent),
                    delta: delta.clone(),
                },
                current_state_delta: Some(CurrentStateDelta {
                    upsert: delta,
                    remove: vec![],
                    left: vec![],
                }),
                forward_extremities: Some(vec![pdu.event_id().to_owned()]),
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
            })
            .await
            .unwrap();
        (pdu, stored.state_group.unwrap())
    }
}

#[tokio::test]
async fn state_store_reads_inherited_and_current_state_at_each_revision() {
    let room = Fixture::open().await;
    let (a, first) = room.set_topic(room.group, &room.create, "first").await;
    let (b, second) = room.set_topic(first, &a, "second").await;
    let name = (StateEventType::RoomTopic, String::new());
    let latest = room.store.state_at_group(second).await.unwrap();
    assert_eq!(latest.len(), 2);
    assert!(
        latest
            .iter()
            .any(|entry| entry.event_id == room.create.event_id())
    );
    assert!(latest.iter().any(|entry| entry.event_id == b.event_id()));
    assert_eq!(
        room.store
            .state_at_group_filtered(first, std::slice::from_ref(&name))
            .await
            .unwrap()[0]
            .event_id,
        a.event_id()
    );
    assert_eq!(
        room.store.state_group_before(b.event_id()).await.unwrap(),
        Some(first)
    );
    assert_eq!(
        room.store
            .state_group_before(room.create.event_id())
            .await
            .unwrap(),
        None
    );
    let mut talk = room.message("ordinary event");
    talk.state = EventState::Existing(second);
    room.store.persist_timeline_event(&talk).await.unwrap();
    assert_eq!(
        room.store
            .state_group_before(talk.pdu.event_id())
            .await
            .unwrap(),
        Some(second)
    );
    assert_eq!(
        room.store.current_state(&room.room_id).await.unwrap(),
        latest
    );
    assert_eq!(
        room.store
            .current_state_event(&room.room_id, &name.0, &name.1)
            .await
            .unwrap()
            .as_deref(),
        Some(b.event_id())
    );
    assert_eq!(
        room.store
            .current_state_pdus(&room.room_id)
            .await
            .unwrap()
            .len(),
        2
    );
    let typed = room
        .store
        .current_state_pdus_of_type(&room.room_id, &StateEventType::RoomTopic)
        .await
        .unwrap();
    assert_eq!(typed.len(), 1);
    assert_eq!(typed[0].event_id(), b.event_id());
    let mut wanted = (0..1000)
        .map(|i| {
            (
                StateEventType::RoomMember,
                format!("@unknown{i}:example.org"),
            )
        })
        .collect::<Vec<_>>();
    wanted.push(name.clone());
    wanted.push(name.clone());
    let filtered = room
        .store
        .current_state_pdus_for(&room.room_id, &wanted)
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].event_id(), b.event_id());
    assert!(
        room.store
            .current_state_pdus_for(&room.room_id, &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        room.store
            .state_at_group_filtered(first, &[])
            .await
            .unwrap(),
        Vec::<CurrentStateEntry>::new()
    );

    let duplicates = vec![
        (name.clone(), b.event_id().to_owned()),
        (name.clone(), a.event_id().to_owned()),
    ];
    let branch = room
        .store
        .create_state_group(&room.room_id, Some(second), &duplicates)
        .await
        .unwrap();
    assert_eq!(
        room.store
            .state_at_group_filtered(branch, &wanted)
            .await
            .unwrap()[0]
            .event_id,
        a.event_id()
    );
    room.store
        .apply_current_state_delta(
            &room.room_id,
            &CurrentStateDelta {
                upsert: duplicates,
                remove: vec![name.clone()],
                left: vec![],
            },
        )
        .await
        .unwrap();
    assert!(
        room.store
            .current_state_event(&room.room_id, &name.0, &name.1)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        room.store.current_state(&room.room_id).await.unwrap().len(),
        1
    );
    assert_eq!(room.store.state_at_group(second).await.unwrap(), latest);
}

#[tokio::test]
async fn state_store_requires_the_same_room_and_exact_state_tuple() {
    let room = Fixture::open().await;
    let other = room_id!("!other:example.org");
    room.store
        .create_room(&RoomInfo {
            room_id: other.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 2,
        })
        .await
        .unwrap();
    let foreign = vec![(
        (StateEventType::RoomCreate, String::new()),
        room.create.event_id().to_owned(),
    )];
    assert!(
        room.store
            .create_state_group(other, Some(room.group), &vec![])
            .await
            .is_err()
    );
    assert!(
        room.store
            .create_state_group(other, None, &foreign)
            .await
            .is_err()
    );
    assert!(
        room.store
            .apply_current_state_delta(
                other,
                &CurrentStateDelta {
                    upsert: foreign,
                    remove: vec![],
                    left: vec![],
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        room.store.current_state(other).await.unwrap(),
        Vec::<CurrentStateEntry>::new()
    );

    let mismatch = vec![(
        (StateEventType::RoomTopic, String::new()),
        room.create.event_id().to_owned(),
    )];
    assert!(
        room.store
            .create_state_group(&room.room_id, Some(room.group), &mismatch)
            .await
            .is_err()
    );
    assert!(
        room.store
            .apply_current_state_delta(
                &room.room_id,
                &CurrentStateDelta {
                    upsert: mismatch,
                    remove: vec![(StateEventType::RoomCreate, String::new())],
                    left: vec![],
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        room.store.current_state(&room.room_id).await.unwrap().len(),
        1
    );
    let mut raw = SqliteConnection::connect(&room.url).await.unwrap();
    let groups: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM state_groups")
        .fetch_one(&mut raw)
        .await
        .unwrap();
    assert_eq!(groups, 1);
}
