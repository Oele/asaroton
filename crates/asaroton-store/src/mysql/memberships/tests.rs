use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedRoomId, OwnedUserId, RoomId, RoomVersionId, UserId,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection, Row as _};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{CurrentStateDelta, EventState, Membership, PersistEvent, RoomInfo};

struct Fixture {
    upper: OwnedRoomId,
    lower: OwnedRoomId,
    bob: OwnedUserId,
    other: OwnedUserId,
}

impl Fixture {
    fn new() -> Self {
        let prefix = "x".repeat(4_000);
        Self {
            upper: format!("!{prefix}R:example.org").try_into().unwrap(),
            lower: format!("!{prefix}r:example.org").try_into().unwrap(),
            bob: format!("@{prefix}b:[2001:db8::1]:8448").try_into().unwrap(),
            other: format!("@{prefix}B:[2001:db8::1]:8448").try_into().unwrap(),
        }
    }
}

fn member(room: &RoomId, user: &UserId, membership: &str, time: u32) -> PersistEvent {
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    let signer = SigningKey::from_seed(&[0x4a; 32], "members").unwrap();
    let mut content = json!({"membership": membership, "displayname":"Joined 雪\0!"});
    if time == 103 {
        // This valid signed event is deeper than MySQL's native JSON parser accepts.
        let mut nested = Value::Null;
        for _ in 0..103 {
            nested = Value::Array(vec![nested]);
        }
        content["org.example.nested"] = nested;
    }
    let pdu = PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomMember,
    )
    .room_id(room.to_owned())
    .state_key(user.to_string())
    .content(&content)
    .unwrap()
    .depth(time.into())
    .origin_server_ts(MilliSecondsSinceUnixEpoch(time.into()))
    .build(&rules, &signer, server_name!("example.org"))
    .unwrap();
    let (ty, key) = pdu.state_tuple().unwrap();
    let delta = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
    PersistEvent {
        pdu,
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
        forward_extremities: None,
    }
}

async fn populate(store: &MySqlStore, f: &Fixture) {
    for room in [&f.upper, &f.lower] {
        assert!(
            store
                .create_room(RoomInfo {
                    room_id: room.clone(),
                    room_version: RoomVersionId::V10,
                    creator: None,
                    created_ts: 1,
                    is_public: false
                })
                .await
                .unwrap()
        );
    }
    // Only the accepted invite counts for visibility. Auth outliers and
    // negative orderings are valid evidence even without a current projection.
    for (time, pos, membership) in [
        (100, -9, "join"),
        (101, -8, "invite"),
        (102, -7, "knock"),
        (103, -6, "invite"),
    ] {
        let mut old = member(&f.upper, &f.bob, membership, time);
        old.state = EventState::Outlier;
        old.current_state_delta = None;
        old.pdu = old.pdu.with_rejected(time == 100);
        old.soft_failed = time == 101;
        old.backfilled = true;
        old.stream_ordering = Some(pos);
        assert_eq!(store.persist_event(old).await.unwrap().stream_ordering, pos);
    }

    let alice = user_id!("@alice:example.org");
    let outsider = user_id!("@outsider:elsewhere.test");
    let events = [
        member(&f.upper, alice, "join", 1),
        member(&f.upper, &f.bob, "invite", 2),
        member(&f.upper, &f.bob, "join", 3),
        member(&f.upper, &f.other, "join", 4),
        member(&f.lower, alice, "join", 5),
        member(&f.lower, &f.bob, "join", 6),
        member(&f.lower, &f.other, "join", 7),
        member(&f.lower, &f.bob, "leave", 8),
        member(&f.upper, outsider, "JOIN", 9),
    ];
    let positions: Vec<_> = store
        .persist_events(events.into())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.stream_ordering)
        .collect();
    assert_eq!(positions, (1..=9).collect::<Vec<_>>());
    store.set_forgotten(&f.lower, &f.bob, true).await.unwrap();
    store.set_forgotten(&f.lower, &f.bob, false).await.unwrap();
    assert!(
        !store
            .get_membership(&f.lower, &f.bob)
            .await
            .unwrap()
            .unwrap()
            .forgotten
    );
    store.set_forgotten(&f.lower, &f.bob, true).await.unwrap();
    // Only who is out of a room forgets it.
    store.set_forgotten(&f.lower, &f.other, true).await.unwrap();
    let there = store.get_membership(&f.lower, &f.other).await.unwrap();
    assert!(!there.unwrap().forgotten);
    store
        .set_forgotten(room_id!("!absent:example.org"), &f.other, true)
        .await
        .unwrap();
}

fn positions(rows: &[Membership]) -> Vec<i64> {
    rows.iter().map(|m| m.stream_ordering).collect()
}

async fn check_current(store: &MySqlStore, f: &Fixture) {
    let alice = user_id!("@alice:example.org");
    let outsider = user_id!("@outsider:elsewhere.test");
    assert_eq!(
        store.servers_in_room(&f.upper).await.unwrap(),
        [
            f.bob.server_name().to_owned(),
            alice.server_name().to_owned()
        ]
    );
    assert_eq!(store.joined_member_count(&f.upper).await.unwrap(), 3);
    assert_eq!(store.joined_member_count(&f.lower).await.unwrap(), 2);
    assert_eq!(
        store.users_sharing_rooms_with(alice).await.unwrap(),
        [alice.to_owned(), f.other.clone(), f.bob.clone()]
    );
    assert_eq!(
        store.users_sharing_rooms_with(outsider).await.unwrap(),
        Vec::<OwnedUserId>::new()
    );
    let bob = store.memberships_for_user(&f.bob).await.unwrap();
    assert_eq!(positions(&bob), [3, 8]);
    assert_eq!(bob[0].display_name.as_deref(), Some("Joined 雪!"));
    assert_eq!(bob[0].membership.as_str(), "join");
    assert_eq!(bob[0].room_id, f.upper);
    assert!(!bob[0].forgotten);
    assert_eq!(bob[1].membership.as_str(), "leave");
    assert_eq!(bob[1].room_id, f.lower);
    assert!(bob[1].forgotten);
    assert_eq!(
        store.memberships_changed_since(&f.bob, 3).await.unwrap(),
        bob[1..]
    );
    assert_eq!(
        store.memberships_changed_since(&f.bob, 8).await.unwrap(),
        Vec::<Membership>::new()
    );
    let rooms = [
        f.upper.clone(),
        f.lower.clone(),
        f.upper.clone(),
        room_id!("!absent:example.org").to_owned(),
    ];
    assert_eq!(
        positions(&store.memberships_changed_in_rooms(&rooms, 3).await.unwrap()),
        [4, 5, 7, 8, 9]
    );
    assert_eq!(
        positions(
            &store
                .memberships_changed_in_rooms(&rooms[..1], 7)
                .await
                .unwrap()
        ),
        [9]
    );
    assert_eq!(
        store.memberships_changed_in_rooms(&[], 0).await.unwrap(),
        Vec::<Membership>::new()
    );
    assert_eq!(store.stream_positions().await.unwrap().events, 9);
}

async fn check_visibility(store: &MySqlStore, f: &Fixture) {
    let absent = room_id!("!absent:example.org");
    let rooms = [
        f.upper.clone(),
        f.lower.clone(),
        absent.to_owned(),
        f.upper.clone(),
    ];
    let first = store.first_member_positions(&f.bob, &rooms).await.unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[&f.upper], -6);
    assert_eq!(first[&f.lower], 6);
    let first = store
        .first_member_positions(&f.other, &rooms)
        .await
        .unwrap();
    assert_eq!(first[&f.upper], 4);
    assert_eq!(first[&f.lower], 7);
    // An invitation, a rejected join and a "JOIN" make nobody one who was joined.
    let outsider = user_id!("@outsider:elsewhere.test");
    for (user, joined) in [(&*f.bob, 2), (&*f.other, 2), (outsider, 0)] {
        let once = store.rooms_once_joined(user, &rooms).await.unwrap();
        assert_eq!(once.len(), joined, "{user}");
        assert!(!once.contains(absent));
    }
    assert_eq!(
        store
            .first_server_member_position(&f.upper, f.other.server_name())
            .await
            .unwrap(),
        Some(-6)
    );
    assert_eq!(
        store
            .first_server_member_position(&f.lower, f.bob.server_name())
            .await
            .unwrap(),
        Some(6)
    );
    for server in [
        server_name!("8448"),
        server_name!("[2001:db8::1]"),
        server_name!("elsewhere.test"),
    ] {
        assert_eq!(
            store
                .first_server_member_position(&f.upper, server)
                .await
                .unwrap(),
            None
        );
    }
    assert!(
        store
            .first_member_positions(&f.other, &[])
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 memberships fixture"]
async fn memberships_and_changes_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables):(String,i64)=sqlx::query_as("SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())")
        .fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let f = Fixture::new();
    let verify = std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_MEMBERSHIPS");
    let store = match verify.as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_memberships_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_memberships_test", 0));
            let original = MySqlStore::connect(&url, 1).await.unwrap();
            populate(&original, &f).await;
            original.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_MEMBERSHIPS value"),
    };
    check_current(&store, &f).await;
    check_visibility(&store, &f).await;
    store.close().await;
}

#[path = "../../../tests/fixtures/departures.rs"]
mod departures;
#[path = "../../../tests/fixtures/members_by_server.rs"]
mod members_by_server;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_departures_test"]
async fn who_is_put_out_of_a_room_has_left_it() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    departures::check(&db).await;
    members_by_server::check(&db).await;
    servers_come_from_their_index(&db).await;
    db.close().await;
}

/// The members of a room are not read to know its servers.
async fn servers_come_from_their_index(db: &MySqlStore) {
    // The one that the fixture leaves.
    let room = b"!Servers:example.org".as_slice();
    let explain = format!("EXPLAIN {}", super::SERVERS_IN_ROOM);
    let plan = sqlx::query(sqlx::AssertSqlSafe(explain))
        .bind(room)
        .bind(room)
        .fetch_all(&db.pool)
        .await
        .unwrap();
    let of_members: Vec<(String, String)> = plan
        .iter()
        .filter(|row| row.get::<Option<String>, _>("table").as_deref() == Some("m"))
        .map(|row| (row.get("key"), row.get("Extra")))
        .collect();
    let [(key, extra)] = of_members.as_slice() else {
        panic!("{of_members:?}");
    };
    assert_eq!(key, "room_memberships_server_idx");
    assert!(extra.contains("Using index"), "{extra}");
}
