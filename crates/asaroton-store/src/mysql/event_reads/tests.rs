use std::collections::{BTreeSet, HashMap};

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, RoomId, RoomVersionId, event_id,
    events::TimelineEventType, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{
    Direction::{Backwards, Forwards},
    EventState, EventStore, PersistEvent, RoomInfo, StateStore, StoredEvent,
};

struct Fixture {
    create: Pdu,
    history: Pdu,
    rejected: Pdu,
    soft: Pdu,
    outlier: Pdu,
    invite: Pdu,
    tip: Pdu,
    upper: Pdu,
    lower: Pdu,
}

fn signed_v1(room: &RoomId, key: &SigningKey, local: &str, ty: &str) -> Pdu {
    // Older room versions carry an explicit opaque event ID inside the signed body.
    let mut raw = canonical::from_json_value(json!({
        "event_id":format!("${local}:example.org"), "room_id":room, "sender":"@alice:example.org",
        "type":ty,"content":{"body":local},"origin":"example.org","origin_server_ts":101,"depth":3,
        "prev_events":[],"auth_events":[]
    }))
    .unwrap();
    let rules = room_version::rules(&RoomVersionId::V1).unwrap();
    key.hash_and_sign_event(server_name!("example.org"), &mut raw, &rules)
        .unwrap();
    Pdu::from_canonical(raw, &rules).unwrap()
}

fn positions(rows: Vec<StoredEvent>) -> Vec<i64> {
    rows.into_iter()
        .map(|event| event.stream_ordering)
        .collect()
}

impl Fixture {
    fn new() -> Self {
        let prefix = "x".repeat(3300);
        let room = OwnedRoomId::try_from(format!("!{prefix}R:example.org")).unwrap();
        let other = OwnedRoomId::try_from(format!("!{prefix}r:example.org")).unwrap();
        let alice = user_id!("@alice:example.org");
        let key = SigningKey::from_seed(&[0x73; 32], "eventreads").unwrap();
        let rules = room_version::rules(&RoomVersionId::V10).unwrap();
        let sign = |pdu: PduBuilder, depth: u32| {
            pdu.room_id(room.clone())
                .depth(depth.into())
                .origin_server_ts(MilliSecondsSinceUnixEpoch(100u32.into()))
                .build(&rules, &key, server_name!("example.org"))
                .unwrap()
        };
        let message = |body: &str| {
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMessage)
                .content(&json!({"msgtype":"m.text","body":body}))
                .unwrap()
        };
        let create = sign(
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate)
                .state_key("")
                .content(&json!({"creator":alice,"room_version":"10"}))
                .unwrap(),
            1,
        );
        let after_create = |pdu: PduBuilder| pdu.prev_events([create.event_id().to_owned()]);
        let history = sign(after_create(message("history")), 90);
        let rejected = sign(after_create(message("rejected")), 20).with_rejected(true);
        let soft = signed_v1(&other, &key, "soft", "m.room.message");
        let outlier = sign(after_create(message("outlier")), 10);
        let invite = sign(
            after_create(
                PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember)
                    .state_key("@remote:example.org")
                    .content(&json!({"membership":"invite"}))
                    .unwrap(),
            ),
            11,
        );
        let tip = sign(
            message("tip")
                .prev_events([outlier.event_id().to_owned(), event_id!("$late").to_owned()]),
            60,
        );
        let long_type = format!("org.example.{}", "雪".repeat(1100));
        let upper = signed_v1(
            &other,
            &key,
            &format!("{prefix}X"),
            &format!("{long_type}X"),
        );
        let lower = signed_v1(
            &other,
            &key,
            &format!("{prefix}x"),
            &format!("{long_type}x"),
        );
        Self {
            create,
            history,
            rejected,
            soft,
            outlier,
            invite,
            tip,
            upper,
            lower,
        }
    }

    async fn persist(&self, store: &MySqlStore) {
        let main = self.create.room_id();
        let other = self.soft.room_id();
        for (room, version) in [(main, RoomVersionId::V10), (other, RoomVersionId::V1)] {
            assert!(
                store
                    .create_room(RoomInfo {
                        room_id: room.to_owned(),
                        creator: Some(self.create.sender().to_owned()),
                        room_version: version,
                        is_public: false,
                        created_ts: 1,
                    })
                    .await
                    .unwrap()
            );
        }
        let group = store
            .create_state_group(main, None, &Vec::new())
            .await
            .unwrap();
        let other_group = store
            .create_state_group(other, None, &Vec::new())
            .await
            .unwrap();
        assert_eq!(store.max_stream_ordering().await.unwrap(), 0);
        for (pos, pdu) in [
            (1, &self.create),
            (-1, &self.history),
            (2, &self.rejected),
            (3, &self.soft),
            (4, &self.outlier),
            (5, &self.invite),
            (6, &self.tip),
            (7, &self.upper),
            (8, &self.lower),
        ] {
            let state = if matches!(pos, 4 | 5) {
                EventState::Outlier
            } else {
                EventState::Existing(if pdu.room_id() == main {
                    group
                } else {
                    other_group
                })
            };
            let stored = store
                .persist_event(PersistEvent {
                    pdu: pdu.clone(),
                    state,
                    soft_failed: pos == 3,
                    backfilled: pos < 0,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
                .unwrap();
            assert_eq!(stored.stream_ordering, pos);
        }
    }

    async fn check_batch(&self, store: &MySqlStore) {
        let unknown = event_id!("$unknown");
        let ids = [
            self.upper.event_id().to_owned(),
            self.upper.event_id().to_owned(),
            unknown.to_owned(),
            self.invite.event_id().to_owned(),
        ];
        let rows = store.get_events(&ids).await.unwrap();
        assert_eq!(
            positions(rows).into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from([5, 7])
        );
        let expected = BTreeSet::from([
            self.upper.event_id().to_owned(),
            self.invite.event_id().to_owned(),
        ]);
        assert_eq!(
            store
                .have_events(&ids)
                .await
                .unwrap()
                .into_iter()
                .collect::<BTreeSet<_>>(),
            expected
        );
        assert_eq!(
            store
                .rooms_of_events(&ids)
                .await
                .unwrap()
                .into_iter()
                .collect::<HashMap<_, _>>(),
            HashMap::from([
                (
                    self.upper.event_id().to_owned(),
                    self.upper.room_id().to_owned()
                ),
                (
                    self.invite.event_id().to_owned(),
                    self.invite.room_id().to_owned()
                )
            ])
        );
        assert_eq!(
            positions(store.get_events(&[]).await.unwrap()),
            Vec::<i64>::new()
        );
        assert_eq!(store.max_stream_ordering().await.unwrap(), 8);
        assert!(store.event_at_stream_ordering(0).await.unwrap().is_none());
        for (pos, pdu) in [
            (-1, &self.history),
            (2, &self.rejected),
            (3, &self.soft),
            (4, &self.outlier),
            (5, &self.invite),
            (7, &self.upper),
            (8, &self.lower),
        ] {
            let row = store.event_at_stream_ordering(pos).await.unwrap().unwrap();
            assert_eq!(row.pdu.raw(), pdu.raw());
            assert_eq!(row.event_id(), pdu.event_id());
            assert_eq!(row.pdu.rejected(), pos == 2);
            assert_eq!(row.soft_failed, pos == 3);
            assert_eq!(row.outlier, matches!(pos, 4 | 5));
        }
        assert_eq!(
            store
                .stream_to_topological(self.history.event_id())
                .await
                .unwrap(),
            Some((90, -1))
        );
        assert_eq!(store.stream_to_topological(unknown).await.unwrap(), None);
    }

    async fn check_windows(&self, store: &MySqlStore) {
        let room = self.create.room_id();
        let other = self.soft.room_id();
        assert_eq!(
            positions(store.events_after(i64::MIN, usize::MAX).await.unwrap()),
            [1, 6, 7, 8]
        );
        assert_eq!(positions(store.events_after(1, 1).await.unwrap()), [6]);
        assert_eq!(
            positions(store.events_for_push(0, 6, 100).await.unwrap()),
            [1, 5, 6]
        );
        assert_eq!(
            positions(store.events_for_push(1, 5, 1).await.unwrap()),
            [5]
        );
        assert!(store.events_for_push(0, 6, -1).await.is_err());
        assert_eq!(
            positions(
                store
                    .room_events_in_range(room, -2, Some(1), Forwards, 10)
                    .await
                    .unwrap()
            ),
            [-1, 1]
        );
        assert_eq!(
            positions(
                store
                    .room_events_in_range(room, 6, Some(-1), Backwards, 10)
                    .await
                    .unwrap()
            ),
            [1, -1]
        );
        assert_eq!(
            positions(
                store
                    .room_events_in_range(room, 1, None, Forwards, 10)
                    .await
                    .unwrap()
            ),
            [6]
        );
        assert_eq!(
            positions(
                store
                    .room_events_in_range(room, 6, None, Backwards, 0)
                    .await
                    .unwrap()
            ),
            Vec::<i64>::new()
        );
        assert_eq!(
            positions(
                store
                    .room_events_topological(room, 6, usize::MAX)
                    .await
                    .unwrap()
            ),
            [6, -1, 1]
        );
        assert_eq!(
            store.room_event_count_in_range(room, -1, 1).await.unwrap(),
            2
        );
        assert_eq!(
            store.room_event_count_in_range(room, 2, 5).await.unwrap(),
            0
        );
        assert_eq!(
            store
                .event_at_timestamp(room, 100, Forwards)
                .await
                .unwrap()
                .unwrap()
                .stream_ordering,
            -1
        );
        assert_eq!(
            store
                .event_at_timestamp(room, 100, Backwards)
                .await
                .unwrap()
                .unwrap()
                .stream_ordering,
            6
        );
        assert!(
            store
                .event_at_timestamp(room, 101, Forwards)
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
        let rejected = store.event_at_stream_ordering(2).await.unwrap().unwrap();
        let since = async |at| store.rejected_timeline_ids(room, at, i64::MIN, 10).await;
        assert_eq!(
            since(rejected.received_ts).await.unwrap(),
            [rejected.event_id()]
        );
        assert_eq!(
            since(rejected.received_ts + 1).await.unwrap(),
            Vec::<OwnedEventId>::new()
        );
        assert_eq!(store.newest_gap(room, 0, 8).await.unwrap(), Some(6));
        assert_eq!(store.newest_gap(room, 6, 8).await.unwrap(), None);
        let rooms = [other.to_owned(), room.to_owned(), room.to_owned()];
        assert_eq!(
            store
                .rooms_with_events_in_range(&rooms, 2, 3)
                .await
                .unwrap(),
            [other.to_owned()]
        );
        assert_eq!(
            store.latest_stream_orderings(&rooms).await.unwrap(),
            HashMap::from([(room.to_owned(), 6), (other.to_owned(), 8)])
        );
        let kind = self.upper.event_type().to_string();
        let newest = async |after, types: &[&str]| {
            let rooms = [(room.to_owned(), 0), (other.to_owned(), after)];
            store.newest_of_types(&rooms, types).await.unwrap()
        };
        let seventh = HashMap::from([(other.to_owned(), 7)]);
        assert_eq!(newest(0, &[&kind]).await, seventh);
        assert_eq!(newest(6, &[&kind, "m.other"]).await, seventh);
        assert_eq!(newest(7, &[&kind]).await, HashMap::new());
        assert_eq!(newest(0, &[]).await, HashMap::new());
    }
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_event_reads_test"]
async fn event_pages_and_lookups_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables): (String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let fixture = Fixture::new();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_EVENT_READS").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_event_reads_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_event_reads_test", 0));
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            fixture.persist(&writer).await;
            writer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_EVENT_READS value"),
    };
    fixture.check_batch(&reader).await;
    fixture.check_windows(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/leaving_room.rs"]
mod leaving_room;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_leaving_room_test"]
async fn a_deleted_room_is_gone_before_its_events_are() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    leaving_room::check(&db).await;
    db.close().await;
}

#[path = "../../../tests/fixtures/gone_rooms.rs"]
mod gone_rooms;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_gone_rooms_test"]
async fn a_deleted_room_leaves_its_users_the_event_they_left_with() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    gone_rooms::check(&db).await;
    db.close().await;
}

#[path = "../../../tests/fixtures/own_events.rs"]
mod own_events;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_own_events_test"]
async fn what_this_server_owes_the_others() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    own_events::check(&db, async |sql| {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    })
    .await;
    db.close().await;
}

#[path = "../../../tests/fixtures/event_forms.rs"]
mod event_forms;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_event_forms_test"]
async fn an_event_is_stored_the_same_in_both_forms() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    event_forms::check(&db).await;
    db.close().await;
}
