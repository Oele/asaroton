//! SQLite read contracts used by incremental sync, push and federation.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeSet, HashMap};

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    Direction::{Backwards, Forwards},
    EventState, EventStore, PersistEvent, RoomInfo, StoredEvent,
    sqlite::SqliteStore,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId, RoomVersionId, events::TimelineEventType,
    room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

struct Fixture {
    _dir: TempDir,
    store: SqliteStore,
    url: String,
    key: SigningKey,
}

fn first_room() -> &'static RoomId {
    room_id!("!one:example.org")
}
fn second_room() -> &'static RoomId {
    room_id!("!two:example.org")
}

impl Fixture {
    async fn open() -> Self {
        let dir = tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("events.sqlite").display());
        let store = SqliteStore::connect(&url).await.unwrap();
        for room in [first_room(), second_room()] {
            store
                .create_room(&RoomInfo {
                    room_id: room.to_owned(),
                    room_version: RoomVersionId::V10,
                    creator: Some(user_id!("@alice:example.org").to_owned()),
                    is_public: false,
                    created_ts: 1,
                })
                .await
                .unwrap();
        }
        Self {
            _dir: dir,
            store,
            url,
            key: SigningKey::generate("k1").unwrap(),
        }
    }

    fn event(
        &self,
        room: &RoomId,
        label: &str,
        prev: &[&Pdu],
        auth: &[&Pdu],
        ty: TimelineEventType,
    ) -> Pdu {
        let member = ty == TimelineEventType::RoomMember;
        let builder = PduBuilder::new(user_id!("@alice:example.org").to_owned(), ty)
            .room_id(room.to_owned())
            .depth(8_u32.into())
            .origin_server_ts(MilliSecondsSinceUnixEpoch(100_u32.into()))
            .prev_events(prev.iter().map(|p| p.event_id().to_owned()))
            .auth_events(auth.iter().map(|p| p.event_id().to_owned()));
        let builder = if member {
            builder
                .state_key("@bob:example.org")
                .content(&json!({"membership": "invite","displayname":label}))
        } else {
            builder.content(&json!({"msgtype":"m.text","body":label}))
        }
        .unwrap();
        builder
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &self.key,
                server_name!("example.org"),
            )
            .unwrap()
    }

    fn message(&self, room: &RoomId, label: &str, prev: &[&Pdu], auth: &[&Pdu]) -> Pdu {
        self.event(room, label, prev, auth, TimelineEventType::RoomMessage)
    }

    async fn persist(&self, pdu: &Pdu, backfilled: bool) -> i64 {
        self.store
            .persist_event(PersistEvent {
                pdu: pdu.clone(),
                state: EventState::New {
                    prev: None,
                    delta: vec![],
                },
                soft_failed: false,
                backfilled,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: if backfilled {
                    None
                } else {
                    Some(vec![pdu.event_id().to_owned()])
                },
            })
            .await
            .unwrap()
            .stream_ordering
    }
}

fn ids(events: &[&Pdu]) -> Vec<OwnedEventId> {
    events.iter().map(|p| p.event_id().to_owned()).collect()
}

fn sorted<T: Ord>(rows: Vec<T>) -> BTreeSet<T> {
    rows.into_iter().collect()
}

fn positions(rows: Vec<StoredEvent>) -> Vec<i64> {
    rows.into_iter()
        .map(|event| event.stream_ordering)
        .collect()
}

async fn rejected(store: &SqliteStore, room: &RoomId, since: i64) -> Vec<StoredEvent> {
    let ids = store.rejected_timeline_ids(room, since, i64::MIN, 10);
    let ids = ids.await.unwrap();
    let mut events = store.get_events(&ids).await.unwrap();
    events.sort_by_key(|event| ids.iter().position(|id| id == event.event_id()));
    events
}

#[tokio::test]
async fn clearing_rejections_preserves_positions_and_survives_reopen() {
    let lab = Fixture::open().await;
    let room = first_room();
    let live = lab.message(room, "live", &[], &[]);
    let auth = lab.message(room, "auth", &[], &[]);
    let history = lab.message(room, "historical", &[], &[]);
    let elsewhere = lab.message(second_room(), "other room", &[], &[]);
    let entry = |pdu: &Pdu, outlier, backfilled| PersistEvent {
        pdu: pdu.with_rejected(true),
        state: if outlier {
            EventState::Outlier
        } else {
            EventState::New {
                prev: None,
                delta: vec![],
            }
        },
        soft_failed: false,
        backfilled,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    lab.store
        .persist_events(vec![
            entry(&live, false, false),
            entry(&auth, true, false),
            entry(&history, false, true),
            entry(&elsewhere, false, false),
        ])
        .await
        .unwrap();
    let listed = rejected(&lab.store, room, 0).await;
    let cutoff = listed.iter().map(|event| event.received_ts).max().unwrap();
    let recent: Vec<_> = listed
        .iter()
        .filter(|event| event.received_ts >= cutoff)
        .map(|event| event.stream_ordering)
        .collect();
    assert_eq!(positions(listed), [-1, 1]);
    assert_eq!(positions(rejected(&lab.store, room, cutoff).await), recent);
    assert_eq!(
        positions(rejected(&lab.store, room, cutoff + 1).await),
        Vec::<i64>::new()
    );

    let batch = ids(&[&live, &auth, &live]);
    assert_eq!(lab.store.clear_rejected(&batch).await.unwrap(), (2, true));
    lab.store.close().await;
    let store = SqliteStore::connect(&lab.url).await.unwrap();
    assert_eq!(store.clear_rejected(&batch).await.unwrap(), (0, false));
    assert_eq!(store.clear_rejected(&[]).await.unwrap(), (0, false));
    assert_eq!(positions(rejected(&store, room, 0).await), [-1]);
    assert_eq!(positions(rejected(&store, second_room(), 0).await), [3]);
    let restored = store.get_event(auth.event_id()).await.unwrap().unwrap();
    assert!(restored.outlier);
    assert!(!restored.pdu.rejected());
    assert_eq!(restored.stream_ordering, 2);
    assert_eq!(store.event_position().await.unwrap(), 3);
}

#[tokio::test]
async fn batched_ids_and_signed_positions_survive_reopening_the_database() {
    let lab = Fixture::open().await;
    assert_eq!(lab.store.max_stream_ordering().await.unwrap(), 0);
    let history = lab.message(first_room(), "before joining", &[], &[]);
    assert_eq!(lab.persist(&history, true).await, -1);
    assert_eq!(lab.store.max_stream_ordering().await.unwrap(), -1);
    assert_eq!(lab.store.event_position().await.unwrap(), 0);
    let live = lab.message(second_room(), "first live", &[], &[]);
    assert_eq!(lab.persist(&live, false).await, 1);

    lab.store.close().await;
    let store = SqliteStore::connect(&lab.url).await.unwrap();
    let mut batch: Vec<OwnedEventId> = (0..1200)
        .map(|i| format!("$missing{i}").try_into().unwrap())
        .collect();
    batch.extend(ids(&[&history, &live, &history]));
    let rows = store.get_events(&batch).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(sorted(positions(rows)), BTreeSet::from([-1, 1]));
    assert_eq!(
        sorted(store.have_events(&batch).await.unwrap()),
        sorted(ids(&[&history, &live]))
    );
    let mapped: HashMap<_, _> = store
        .rooms_of_events(&batch)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(mapped[history.event_id()], first_room());
    assert_eq!(mapped[live.event_id()], second_room());
    assert_eq!(
        store
            .event_at_stream_ordering(-1)
            .await
            .unwrap()
            .unwrap()
            .pdu
            .raw(),
        history.raw()
    );
    assert!(store.event_at_stream_ordering(0).await.unwrap().is_none());
    assert_eq!(
        store
            .stream_to_topological(history.event_id())
            .await
            .unwrap(),
        Some((8, -1))
    );
    assert_eq!(store.stream_to_topological(&batch[0]).await.unwrap(), None);
    assert_eq!(store.max_stream_ordering().await.unwrap(), 1);
    assert_eq!(
        positions(store.get_events(&[]).await.unwrap()),
        Vec::<i64>::new()
    );
}

#[tokio::test]
async fn sync_push_topological_and_timestamp_ranges_observe_their_own_visibility_rules() {
    let lab = Fixture::open().await;
    let room = first_room();
    let history = lab.message(room, "history", &[], &[]);
    let first = lab.message(room, "first", &[&history], &[]);
    let rejected = lab.message(room, "rejected", &[&first], &[]);
    let soft_failed = lab.message(second_room(), "soft failed", &[], &[]);
    let outlier = lab.message(room, "outlier", &[], &[]);
    let invite = lab.event(
        room,
        "out-of-band invite",
        &[],
        &[],
        TimelineEventType::RoomMember,
    );
    let last = lab.message(room, "last", &[], &[]);
    let mut positions_written = vec![];
    for e in [
        &history,
        &first,
        &rejected,
        &soft_failed,
        &outlier,
        &invite,
        &last,
    ] {
        positions_written.push(lab.persist(e, e.event_id() == history.event_id()).await);
    }
    assert_eq!(positions_written, vec![-1, 1, 2, 3, 4, 5, 6]);
    // The writer accepts timeline PDUs. Seed the four exceptional result
    // statuses that a federation receiver can store in the production schema.
    let mut db = SqliteConnection::connect(&lab.url).await.unwrap();
    sqlx::query("UPDATE events SET rejected=stream_ordering=2, soft_failed=stream_ordering=3, outlier=stream_ordering IN (4,5)")
        .execute(&mut db).await.unwrap();
    let store = &lab.store;
    assert_eq!(
        positions(store.events_after(i64::MIN, 10).await.unwrap()),
        vec![1, 6]
    );
    assert_eq!(positions(store.events_after(1, 1).await.unwrap()), vec![6]);
    assert_eq!(
        positions(store.events_for_push(0, 6, 10).await.unwrap()),
        vec![1, 5, 6]
    );
    assert_eq!(
        positions(store.events_for_push(1, 5, 1).await.unwrap()),
        vec![5]
    );
    assert_eq!(
        positions(
            store
                .room_events_in_range(room, -2, Some(1), Forwards, 10)
                .await
                .unwrap()
        ),
        vec![-1, 1]
    );
    assert_eq!(
        positions(
            store
                .room_events_in_range(room, 6, Some(-1), Backwards, 10)
                .await
                .unwrap()
        ),
        vec![1, -1]
    );
    assert_eq!(
        positions(
            store
                .room_events_in_range(room, -2, None, Forwards, 1)
                .await
                .unwrap()
        ),
        vec![-1]
    );
    assert_eq!(
        positions(store.room_events_topological(room, 6, 3).await.unwrap()),
        vec![1, 6, -1]
    );
    assert_eq!(
        store.room_event_count_in_range(room, -1, 1).await.unwrap(),
        2
    );
    assert_eq!(
        store.room_event_count_in_range(room, 2, 5).await.unwrap(),
        0
    );
    let rooms = [room.to_owned(), second_room().to_owned()];
    assert_eq!(
        store
            .rooms_with_events_in_range(&rooms, 2, 3)
            .await
            .unwrap(),
        vec![second_room().to_owned()]
    );
    assert_eq!(
        store.latest_stream_orderings(&rooms).await.unwrap(),
        HashMap::from([(room.to_owned(), 6)])
    );
    let newest = async |after, kind: &str| {
        let rooms = [(room.to_owned(), after), (second_room().to_owned(), 0)];
        (store.newest_of_types(&rooms, &[kind, "m.other"]).await).unwrap()
    };
    let sixth = HashMap::from([(room.to_owned(), 6)]);
    assert_eq!(newest(0, "m.room.member").await, HashMap::new());
    assert_eq!(newest(0, "m.room.message").await, sixth);
    assert_eq!(newest(5, "m.room.message").await, sixth);
    assert_eq!(newest(6, "m.room.message").await, HashMap::new());
    for (direction, pos) in [(Forwards, -1), (Backwards, 6)] {
        assert_eq!(
            store
                .event_at_timestamp(room, 100, direction)
                .await
                .unwrap()
                .unwrap()
                .stream_ordering,
            pos
        );
    }
    assert!(
        store
            .event_at_timestamp(room, 101, Forwards)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .event_at_timestamp(room, 99, Backwards)
            .await
            .unwrap()
            .is_none()
    );
    for (from, direction, limit, found) in [
        ((100, 1), Forwards, 10, vec![1, 6]),
        ((100, 1), Backwards, 10, vec![1, -1]),
        ((100, 1), Backwards, 1, vec![1]),
        ((99, 7), Forwards, 10, vec![-1, 1, 6]),
        ((100, 7), Forwards, 10, vec![]),
    ] {
        let page = store.events_by_time(room, from, direction, limit).await;
        assert_eq!(positions(page.unwrap()), found, "{from:?} {direction:?}");
    }
    assert_eq!(
        store.stream_to_topological(first.event_id()).await.unwrap(),
        Some((8, 1))
    );
    assert!(store.get_events(&ids(&[&invite])).await.unwrap()[0].outlier);
}

#[tokio::test]
async fn auth_diamond_extremities_and_out_of_order_predecessors_remain_room_scoped() {
    let lab = Fixture::open().await;
    let room = first_room();
    let base = lab.message(room, "base", &[], &[]);
    let earlier = lab.message(room, "late history", &[], &[]);
    let foreign = lab.message(second_room(), "other room", &[], &[]);
    let left = lab.message(room, "left", &[&earlier], &[&base, &foreign]);
    let right = lab.message(room, "right", &[&base], &[&base]);
    let tip = lab.message(room, "tip", &[&left, &right], &[&left, &right]);
    for pdu in [&base, &left, &right, &tip] {
        lab.persist(pdu, false).await;
    }
    let store = &lab.store;
    assert_eq!(store.forward_extremities(room).await.unwrap(), ids(&[&tip]));
    assert!(store.has_accepted_child(base.event_id()).await.unwrap());
    assert!(!store.has_accepted_child(tip.event_id()).await.unwrap());
    assert_eq!(
        store.missing_prev_events(room).await.unwrap(),
        ids(&[&earlier])
    );
    assert_eq!(
        store.backward_extremities(room).await.unwrap(),
        ids(&[&left])
    );
    assert_eq!(store.newest_gap(room, 0, 9).await.unwrap(), Some(2));
    assert_eq!(store.newest_gap(room, 2, 9).await.unwrap(), None);
    assert_eq!(
        store.backfill_points(room, 1).await.unwrap(),
        ids(&[&earlier])
    );
    assert_eq!(
        store.backfill_points(room, 0).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        sorted(store.auth_events_of(&ids(&[&left, &right])).await.unwrap()),
        sorted(ids(&[&base, &foreign]))
    );
    assert_eq!(
        sorted(store.auth_chain(&ids(&[&tip])).await.unwrap()),
        sorted(ids(&[&left, &right, &base, &foreign]))
    );
    // A formerly unknown leaf arrives in another room. The receiving room's
    // links must stay within its own graph, including reverse walks.
    lab.persist(&foreign, false).await;
    lab.persist(&earlier, true).await;
    assert_eq!(
        store.auth_events_of(&ids(&[&left])).await.unwrap(),
        ids(&[&base])
    );
    assert_eq!(
        sorted(store.auth_chain(&ids(&[&tip, &left])).await.unwrap()),
        sorted(ids(&[&left, &right, &base]))
    );
    let graph = store.auth_subgraph(&ids(&[&tip, &left])).await.unwrap();
    let pairs = [
        (&tip, &left),
        (&tip, &right),
        (&left, &base),
        (&right, &base),
    ]
    .map(|(a, b)| (a.event_id().to_owned(), b.event_id().to_owned()));
    assert_eq!(graph.len(), 4);
    assert_eq!(sorted(graph), BTreeSet::from(pairs));
    let citers = store.auth_citers(&ids(&[&base, &left]), 10).await.unwrap();
    let actual: BTreeSet<_> = citers
        .into_iter()
        .map(|c| (c.citer, c.cited, c.citer_is_cited))
        .collect();
    assert_eq!(
        actual,
        BTreeSet::from([
            (left.event_id().to_owned(), base.event_id().to_owned(), true),
            (
                right.event_id().to_owned(),
                base.event_id().to_owned(),
                true
            ),
            (tip.event_id().to_owned(), left.event_id().to_owned(), false)
        ])
    );
    assert_eq!(store.auth_citers(&ids(&[&base]), 1).await.unwrap().len(), 1);
    assert_eq!(
        store
            .auth_citers(&ids(&[&foreign]), 10)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        store.missing_prev_events(room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        store.backward_extremities(room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(store.newest_gap(room, 0, 9).await.unwrap(), None);
    assert_eq!(
        store.forward_extremities(second_room()).await.unwrap(),
        ids(&[&foreign])
    );
}

#[tokio::test]
async fn joined_room_with_only_an_outlier_predecessor_supplies_a_backfill_point() {
    let lab = Fixture::open().await;
    let room = first_room();
    let invite = lab.event(room, "invite", &[], &[], TimelineEventType::RoomMember);
    let successor = lab.message(room, "after join", &[&invite], &[&invite]);
    lab.persist(&invite, false).await;
    lab.persist(&successor, false).await;
    let mut db = SqliteConnection::connect(&lab.url).await.unwrap();
    sqlx::query("UPDATE events SET outlier=1, state_group=NULL WHERE event_id=?")
        .bind(invite.event_id().as_str())
        .execute(&mut db)
        .await
        .unwrap();
    assert_eq!(
        lab.store.missing_prev_events(room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(lab.store.newest_gap(room, 0, 9).await.unwrap(), Some(2));
    assert_eq!(
        lab.store.backfill_points(room, 1).await.unwrap(),
        ids(&[&invite])
    );
    assert_eq!(
        lab.store.backfill_points(second_room(), 1).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
}

#[tokio::test]
async fn history_goes_on_before_an_event_that_was_refused_or_could_not_be_checked() {
    let lab = Fixture::open().await;
    let room = first_room();
    let lost = ["before refused", "before unchecked"].map(|n| lab.message(room, n, &[], &[]));
    let refused = lab.message(room, "refused", &[&lost[0]], &[]);
    let unchecked = lab.message(room, "unchecked", &[&lost[1]], &[]);
    lab.persist(&refused.with_rejected(true), true).await;
    lab.persist(&unchecked.with_rejected(true), true).await;
    let mut db = SqliteConnection::connect(&lab.url).await.unwrap();
    sqlx::query("UPDATE events SET outlier=1, state_group=NULL WHERE event_id=?")
        .bind(unchecked.event_id().as_str())
        .execute(&mut db)
        .await
        .unwrap();
    assert_eq!(
        sorted(lab.store.backfill_points(room, 5).await.unwrap()),
        sorted(ids(&[&lost[0], &lost[1]]))
    );
}

#[tokio::test]
async fn federation_history_is_breadth_first_and_stops_at_known_history() {
    let lab = Fixture::open().await;
    let room = first_room();
    let base = lab.message(room, "base", &[], &[]);
    let left = lab.message(room, "left", &[&base], &[]);
    let right = lab.message(room, "right", &[&base], &[]);
    let foreign = lab.message(second_room(), "stored later", &[], &[]);
    let tip = lab.message(room, "tip", &[&left, &right, &foreign], &[]);
    for pdu in [&base, &left, &right, &tip, &foreign] {
        lab.persist(pdu, false).await;
    }
    let store = &lab.store;
    assert_eq!(
        positions(store.backfill_from(room, &ids(&[&tip]), 4).await.unwrap()),
        vec![4, 3, 2, 1]
    );
    assert_eq!(
        positions(store.backfill_from(room, &ids(&[&tip]), 2).await.unwrap()),
        vec![4, 3]
    );
    assert_eq!(
        positions(
            store
                .backfill_from(room, &ids(&[&foreign]), 4)
                .await
                .unwrap()
        ),
        Vec::<i64>::new()
    );
    assert_eq!(
        positions(
            store
                .missing_events_between(room, &ids(&[&left]), &ids(&[&tip]), 10, 8)
                .await
                .unwrap()
        ),
        vec![3, 1]
    );
    assert_eq!(
        positions(
            store
                .missing_events_between(room, &ids(&[&left, &right]), &ids(&[&tip]), 10, 8)
                .await
                .unwrap()
        ),
        Vec::<i64>::new()
    );
    assert_eq!(
        positions(
            store
                .missing_events_between(room, &[], &ids(&[&tip]), 2, 9)
                .await
                .unwrap()
        ),
        Vec::<i64>::new()
    );
    assert_eq!(
        positions(
            store
                .missing_events_between(second_room(), &[], &ids(&[&tip]), 10, 0)
                .await
                .unwrap()
        ),
        Vec::<i64>::new()
    );
}

#[path = "fixtures/gone_rooms.rs"]
mod gone_rooms;

#[tokio::test]
async fn a_deleted_room_leaves_its_users_the_event_they_left_with() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("gone.db").display());
    gone_rooms::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/leaving_room.rs"]
mod leaving_room;

#[tokio::test]
async fn a_deleted_room_is_gone_before_its_events_are() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("leaving.db").display());
    leaving_room::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/own_events.rs"]
mod own_events;

#[tokio::test]
async fn what_this_server_owes_the_others() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("own.db").display());
    own_events::check(&SqliteStore::connect(&url).await.unwrap(), async |sql| {
        let mut conn = SqliteConnection::connect(&url).await.unwrap();
        sqlx::query(sql).execute(&mut conn).await.unwrap();
    })
    .await;
}

#[path = "fixtures/event_forms.rs"]
mod event_forms;

#[tokio::test]
async fn an_event_is_stored_the_same_in_both_forms() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("forms.db").display());
    event_forms::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
