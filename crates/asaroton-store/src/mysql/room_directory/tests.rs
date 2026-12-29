use std::collections::BTreeMap;

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, RoomId, RoomVersionId, event_id,
    events::TimelineEventType, room_alias_id, room_id, server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use crate as asaroton_store;
use crate::{
    AccountDataStore, CurrentStateDelta, EventState, FederationStore, OldHistory, OutboxKind,
    PersistEvent, Receipt, RoomAlias, RoomInfo, RoomStore, StateStore, ThreadSubscriptionStore,
    mysql::MySqlStore,
};
include!("../../../tests/fixtures/room_directory.rs");
include!("../../../tests/fixtures/user_directory.rs");

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_user_directory_test"]
async fn the_user_directory_has_the_members_of_open_rooms() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    check_user_directory(&db).await;
    db.close().await;
    state_is_looked_up(&url).await;
}

/// What is asked about a room does not cost more in a room with many members (tracker #495).
async fn state_is_looked_up(url: &str) {
    const MEMBERS: i64 = 500;
    // The counts are those of the one session.
    let db = MySqlStore::connect(url, 1).await.unwrap();
    for sql in [
        "INSERT INTO events (stream_ordering,event_id,room_pk,event_type,state_key,sender,
                             origin_server_ts,depth,topo,received_ts,json)
         WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<500)
         SELECT 1000+i, CONCAT('$many',i), (SELECT id FROM rooms WHERE room_id='!open:here.test'),
                'm.room.member', CONCAT('@many',i,':x'), CONCAT('@many',i,':x'), 1, 1, 1, 1, '{}'
           FROM n",
        "INSERT INTO current_state_events (room_pk,event_type,state_key,event_pk,membership)
         SELECT room_pk,event_type,state_key,id,'join' FROM events WHERE stream_ordering>1000",
        "UPDATE rooms SET is_public=TRUE",
        "ANALYZE TABLE events, current_state_events",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    let rows_read = async || {
        let along_an_index: Vec<(String, String)> = sqlx::query_as(
            "SHOW SESSION STATUS WHERE Variable_name IN ('Handler_read_next','Handler_read_prev')",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap();
        let counts = along_an_index
            .iter()
            .map(|(_, n)| n.parse::<i64>().unwrap());
        counts.sum::<i64>()
    };
    let room = [room_id!("!open:here.test").to_owned()];
    let by_name = crate::AdminRoomQuery {
        term: Some("term".into()),
        public: None,
        empty: None,
        order: crate::RoomOrder::Name,
        reverse: false,
        limit: 10,
        offset: 0,
    };
    let newest = async |after, ty| {
        let rooms = [(room[0].clone(), after)];
        db.newest_of_types(&rooms, &[ty]).await
    };
    let mut before = rows_read().await;
    for question in 0..10 {
        match question {
            0 => drop(db.public_rooms_text(None).await.unwrap()),
            1 => drop(db.public_rooms_text(Some(&room)).await.unwrap()),
            2 => drop(db.open_rooms(None).await.unwrap()),
            3 => drop(db.open_rooms(Some(&room)).await.unwrap()),
            4 => drop(db.list_rooms(Some("term"), 10, 0).await.unwrap()),
            5 => drop(db.latest_stream_orderings(&room).await.unwrap()),
            6 => drop(newest(0, "m.room.member").await.unwrap()),
            7 => drop(newest(1490, "m.none").await.unwrap()),
            // Read, but not to be decoded: the events above are not whole.
            8 => drop(db.room_events_topological(&room[0], i64::MAX, 10).await),
            _ => drop(
                crate::RoomStore::admin_rooms(&db, "here.test", &by_name)
                    .await
                    .unwrap(),
            ),
        }
        let after = rows_read().await;
        assert!(after - before < MEMBERS, "{question}: {}", after - before);
        before = after;
    }
    db.close().await;
}

struct Data {
    name: Pdu,
    old: Pdu,
    tip: Pdu,
    keep: Pdu,
    other: Pdu,
    other_tip: Pdu,
}

fn signed(
    room: &RoomId,
    ty: TimelineEventType,
    key: Option<&str>,
    data: &Value,
    n: u32,
    prev: &[OwnedEventId],
) -> Pdu {
    let signer = SigningKey::from_seed(&[61; 32], "directory").unwrap();
    let mut builder = PduBuilder::new(user_id!("@a:x").to_owned(), ty)
        .room_id(room.to_owned())
        .content(data)
        .unwrap()
        .depth(n.into())
        .origin_server_ts(MilliSecondsSinceUnixEpoch(n.into()))
        .prev_events(prev.iter().cloned());
    if let Some(key) = key {
        builder = builder.state_key(key);
    }
    builder
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &signer,
            server_name!("x"),
        )
        .unwrap()
}

fn fixture() -> (Data, Vec<Pdu>) {
    let a = room_id!("!alpha:x");
    let b = room_id!("!beta:x");
    let name = signed(
        a,
        TimelineEventType::RoomName,
        Some(""),
        &json!({"name":"Élan\0Group"}),
        1,
        &[],
    );
    let topic = signed(
        a,
        TimelineEventType::RoomTopic,
        Some(""),
        &json!({"topic":7}),
        2,
        &[name.event_id().to_owned()],
    );
    let alias = signed(
        a,
        TimelineEventType::RoomCanonicalAlias,
        Some(""),
        &json!({"alias":"#Public:x"}),
        3,
        &[topic.event_id().to_owned()],
    );
    let other = signed(
        b,
        TimelineEventType::RoomMessage,
        None,
        &json!({"msgtype":"m.text","body":"Chat"}),
        4,
        &[event_id!("$missing-beta").to_owned()],
    );
    let other_tip = signed(
        b,
        TimelineEventType::RoomRedaction,
        None,
        &json!({}),
        5,
        &[other.event_id().to_owned()],
    );
    let private = signed(
        room_id!("!new:x"),
        TimelineEventType::RoomName,
        Some("individual"),
        &json!({"name":"Other"}),
        6,
        &[],
    );
    let space = signed(
        room_id!("!new:x"),
        TimelineEventType::RoomCreate,
        Some(""),
        &json!({"type":"m.space"}),
        10,
        &[],
    );
    let old = signed(
        a,
        TimelineEventType::RoomMessage,
        None,
        &json!({"body":"old"}),
        7,
        &[event_id!("$missing-alpha").to_owned()],
    );
    let tip = signed(
        a,
        TimelineEventType::RoomMessage,
        None,
        &json!({"body":"tip"}),
        8,
        &[old.event_id().to_owned()],
    );
    let keep = signed(
        a,
        TimelineEventType::RoomMessage,
        None,
        &json!({"body":"keep"}),
        9,
        &[tip.event_id().to_owned()],
    );
    let encryption = signed(
        b,
        TimelineEventType::RoomEncryption,
        Some(""),
        &json!({}),
        11,
        &[other_tip.event_id().to_owned()],
    );
    let not_the_create = signed(
        b,
        TimelineEventType::RoomCreate,
        Some("not empty"),
        &json!({"type":"other"}),
        12,
        &[other_tip.event_id().to_owned()],
    );
    let events = vec![
        name.clone(),
        topic,
        alias,
        other.clone(),
        other_tip.clone(),
        private,
        old.clone(),
        tip.clone(),
        keep.clone(),
        space,
        encryption,
        not_the_create,
    ];
    (
        Data {
            name,
            old,
            tip,
            keep,
            other,
            other_tip,
        },
        events,
    )
}

fn metadata(room: &RoomId, public: bool, ts: i64) -> RoomInfo {
    RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: None,
        is_public: public,
        created_ts: ts,
    }
}

async fn seed(db: &MySqlStore, f: &Data, events: Vec<Pdu>) {
    let a = f.name.room_id();
    let b = f.other.room_id();
    let private = room_id!("!new:x");
    for r in [
        metadata(b, true, 10),
        metadata(a, true, 10),
        metadata(private, false, 20),
    ] {
        assert!(db.create_room(r).await.unwrap());
    }
    let mut groups = BTreeMap::new();
    for pdu in events {
        let room = pdu.room_id().to_owned();
        let delta: Vec<_> = pdu
            .state_tuple()
            .map(|(ty, key)| ((ty, key.to_owned()), pdu.event_id().to_owned()))
            .into_iter()
            .collect();
        let state = EventState::New {
            prev: groups.get(&room).copied(),
            delta: delta.clone(),
        };
        let head = if pdu.event_id() == f.keep.event_id() {
            f.tip.event_id()
        } else if pdu.room_id() == b && pdu.state_tuple().is_some() {
            f.other_tip.event_id()
        } else {
            pdu.event_id()
        };
        let ext = Some(vec![head.to_owned()]);
        let s = db
            .persist_timeline_event(&PersistEvent {
                pdu,
                state,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: Some(CurrentStateDelta {
                    upsert: delta,
                    remove: vec![],
                    left: vec![],
                }),
                forward_extremities: ext,
            })
            .await
            .unwrap();
        groups.insert(room, s.state_group.unwrap());
    }
    let user = user_id!("@a:x");
    for (room, alias) in [
        (private, room_alias_id!("#Hidden%_Alias:x")),
        (a, room_alias_id!("#alpha:x")),
        (b, room_alias_id!("#beta:x")),
    ] {
        db.create_alias(RoomAlias {
            room_id: room.to_owned(),
            alias: alias.to_owned(),
            creator: None,
        })
        .await
        .unwrap();
    }
    let one = vec![json!({"room":"first"})];
    for room in [a, b] {
        db.set_invite_state(room, user, &one, None).await.unwrap();
    }
    for room in [None, Some(a), Some(b)] {
        db.set_account_data(user, room, "scope", &json!({"which":room}))
            .await
            .unwrap();
    }
    for (event, who, thread) in [
        (&f.old, user, None),
        (
            &f.keep,
            user_id!("@thread:x"),
            Some(f.old.event_id().to_string()),
        ),
        (&f.tip, user_id!("@tip:x"), None),
        (&f.other, user, None),
    ] {
        db.set_receipt(Receipt {
            room_id: event.room_id().to_owned(),
            user_id: who.to_owned(),
            event_id: event.event_id().to_owned(),
            thread_id: thread,
            receipt_type: "m.read".into(),
            data: json!({"ts":12}),
            stream_id: 0,
        })
        .await
        .unwrap();
    }
    db.set_txn_event(user, None, "alpha", f.old.event_id(), Some("alpha-client"))
        .await
        .unwrap();
    db.set_txn_event(
        user,
        None,
        "beta",
        f.other.event_id(),
        Some(f.old.event_id().as_str()),
    )
    .await
    .unwrap();
    let dest = [server_name!("remote.test").to_owned()];
    for event in [&f.old, &f.other] {
        db.enqueue_pdu(&dest, event.event_id()).await.unwrap();
    }
    for room in [a, b] {
        db.enqueue_edu(
            &dest,
            &json!({"edu_type":"m.typing","content":{"room_id":room,"user_id":user,"typing":true}}),
        )
        .await
        .unwrap();
    }
    let mixed = json!({"edu_type":"m.receipt","content":{
        (a.as_str()):{"m.read":{"@a:x":{"event_ids":[f.old.event_id(),f.tip.event_id()]},"@thread:x":{"event_ids":[f.keep.event_id()],"data":{"thread_id":f.old.event_id()}}}},
        (b.as_str()):{"m.read":{"@a:x":{"event_ids":[f.other.event_id()]}}}}});
    db.enqueue_edu(&dest, &mixed).await.unwrap();
}

async fn seed_memberships(db: &MySqlStore, f: &Data) {
    for parent in [&f.keep, &f.other_tip] {
        let pdu = signed(
            parent.room_id(),
            TimelineEventType::RoomMember,
            Some("@a:x"),
            &json!({"membership":"join", "displayname":"Joined"}),
            10,
            &[parent.event_id().to_owned()],
        );
        let (ty, key) = pdu.state_tuple().unwrap();
        let delta = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
        let prev = db
            .get_event(parent.event_id())
            .await
            .unwrap()
            .unwrap()
            .state_group;
        db.persist_timeline_event(&PersistEvent {
            pdu,
            state: EventState::New {
                prev,
                delta: delta.clone(),
            },
            current_state_delta: Some(CurrentStateDelta {
                upsert: delta,
                remove: vec![],
                left: vec![],
            }),
            forward_extremities: None,
            backfilled: false,
            stream_ordering: None,
            soft_failed: false,
        })
        .await
        .unwrap();
    }
}

async fn remote_only(db: &MySqlStore) {
    let room = room_id!("!unregistered:remote.test");
    let user = user_id!("@a:x");
    let alias = room_alias_id!("#orphan:x");
    db.create_alias(RoomAlias {
        room_id: room.to_owned(),
        alias: alias.to_owned(),
        creator: None,
    })
    .await
    .unwrap();
    db.set_invite_state(room, user, &[json!({"type":"m.room.create"})], None)
        .await
        .unwrap();
    db.set_account_data(user, Some(room), "scope", &json!({"remote":true}))
        .await
        .unwrap();
    db.set_receipt(Receipt {
        room_id: room.to_owned(),
        user_id: user.to_owned(),
        event_id: event_id!("$foreign").to_owned(),
        receipt_type: "m.read".into(),
        thread_id: None,
        data: json!({}),
        stream_id: 0,
    })
    .await
    .unwrap();
    let root = event_id!("$foreign");
    db.subscribe_thread(user, room, root, false).await.unwrap();
    assert!(db.get_room(room).await.unwrap().is_none());
    db.purge_room(room).await.unwrap();
    assert!(
        db.get_thread_subscription(user, room, root)
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.get_alias(alias).await.unwrap().is_none());
    assert!(db.get_invite_state(room, user).await.unwrap().is_none());
    assert!(
        db.get_account_data(user, Some(room), "scope")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(db.receipts_for_room(room, 0).await.unwrap().len(), 0);
}

async fn verify_survivor(db: &MySqlStore, f: &Data) {
    let b = f.other.room_id();
    assert_eq!(
        db.get_membership(b, user_id!("@a:x"))
            .await
            .unwrap()
            .unwrap()
            .display_name
            .as_deref(),
        Some("Joined")
    );
    assert_eq!(db.get_room(b).await.unwrap(), Some(metadata(b, true, 10)));
    assert_eq!(
        db.get_event(f.other.event_id())
            .await
            .unwrap()
            .unwrap()
            .pdu
            .raw(),
        f.other.raw()
    );
    assert_eq!(
        db.forward_extremities(b).await.unwrap(),
        vec![f.other_tip.event_id().to_owned()]
    );
    assert_eq!(
        db.missing_prev_events(b).await.unwrap(),
        vec![event_id!("$missing-beta").to_owned()]
    );
    let user = user_id!("@a:x");
    assert_eq!(
        db.get_alias(room_alias_id!("#beta:x"))
            .await
            .unwrap()
            .unwrap()
            .room_id
            .as_str(),
        b.as_str()
    );
    assert_eq!(
        db.get_txn_event(user, None, "beta").await.unwrap(),
        Some(f.other.event_id().to_owned())
    );
    assert_eq!(
        db.get_event_txn_id(f.other.event_id(), user, None)
            .await
            .unwrap()
            .as_deref(),
        Some(f.old.event_id().as_str())
    );
    assert_eq!(db.receipts_for_room(b, 0).await.unwrap().len(), 1);
    assert_eq!(
        db.get_invite_state(b, user).await.unwrap(),
        Some(vec![json!({"room":"first"})])
    );
    for room in [None, Some(b)] {
        assert_eq!(
            db.get_account_data(user, room, "scope")
                .await
                .unwrap()
                .unwrap()
                .content,
            json!({"which":room})
        );
    }
}

async fn verify_gone(db: &MySqlStore, f: &Data) {
    verify_survivor(db, f).await;
    let a = f.name.room_id();
    let user = user_id!("@a:x");
    assert!(db.get_room(a).await.unwrap().is_none());
    assert!(db.get_membership(a, user).await.unwrap().is_none());
    for ev in [&f.name, &f.old, &f.tip, &f.keep] {
        assert!(db.get_event(ev.event_id()).await.unwrap().is_none());
    }
    assert!(
        db.get_alias(room_alias_id!("#alpha:x"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.get_account_data(user, Some(a), "scope")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(db.get_invite_state(a, user).await.unwrap(), None);
    assert_eq!(db.receipts_for_room(a, 0).await.unwrap().len(), 0);
    assert_eq!(db.get_txn_event(user, None, "alpha").await.unwrap(), None);
    let queue = db
        .outbox_for(server_name!("remote.test"), 10, 10, &[])
        .await
        .unwrap();
    assert_eq!(queue.len(), 3);
    assert_eq!(
        queue[0].kind,
        OutboxKind::Pdu(f.other.event_id().to_owned())
    );
    let OutboxKind::Edu(typing) = &queue[1].kind else {
        panic!("typing EDU")
    };
    assert_eq!(typing["content"]["room_id"], f.other.room_id().as_str());
    let OutboxKind::Edu(receipts) = &queue[2].kind else {
        panic!("receipt EDU")
    };
    assert_eq!(
        receipts["content"],
        json!({(f.other.room_id().as_str()):{"m.read":{"@a:x":{"event_ids":[f.other.event_id()]}}}})
    );
    assert_eq!(db.public_rooms_text(None).await.unwrap().len(), 1);
    assert_eq!(db.list_rooms(None, 10, 0).await.unwrap().1, 2);
}

async fn pagination(db: &MySqlStore) {
    // IDs with equal timestamps and a common prefix beyond max_sort_length.
    let prefix = "e".repeat(4200);
    let mut rooms = Vec::new();
    for suffix in ['b', 'a'] {
        let room = OwnedRoomId::try_from(format!("!{prefix}{suffix}:x")).unwrap();
        db.create_room(metadata(&room, true, 1)).await.unwrap();
        rooms.push(room);
    }
    assert_eq!(
        db.list_public_rooms(1, 0).await.unwrap()[0].room_id,
        rooms[1]
    );
    // Only the rooms asked for, each once, also when their IDs are longer than an index key.
    let wanted = [
        rooms[1].clone(),
        rooms[1].clone(),
        OwnedRoomId::try_from(format!("!{prefix}c:x")).unwrap(),
    ];
    let text = db.public_rooms_text(Some(&wanted)).await.unwrap();
    assert_eq!(text.len(), 1);
    assert_eq!(text[0].room_id, rooms[1]);
    assert_eq!(
        db.list_public_rooms(1, 1).await.unwrap()[0].room_id,
        rooms[0]
    );
    assert_eq!(
        db.list_rooms(Some(&prefix), 1, 1).await.unwrap().0[0].room_id,
        rooms[0]
    );
    for room in rooms {
        db.purge_room(&room).await.unwrap();
    }
    assert!(db.list_rooms(None, -1, 0).await.is_err());
    assert!(db.list_public_rooms(1, -1).await.is_err());
    assert_eq!(
        db.list_rooms(Some(&"%".repeat(10_000)), 1, i64::MAX)
            .await
            .unwrap()
            .1,
        3
    );
}

async fn exercise(db: &MySqlStore, f: &Data) {
    check_directory(db).await;
    pagination(db).await;
    remote_only(db).await;
    seed_memberships(db, f).await;
    let a = f.name.room_id();
    let user = user_id!("@a:x");
    let queue = || db.outbox_for(server_name!("remote.test"), 10, 10, &[]);
    let original = queue().await.unwrap();
    let b = f.other.room_id();
    let old = f.old.event_id();
    let tip = f.tip.event_id();
    db.unsubscribe_thread(user, a, old, 3).await.unwrap();
    db.subscribe_thread(user, a, tip, false).await.unwrap();
    db.subscribe_thread(user, b, old, true).await.unwrap();
    let tokens = db.stream_positions().await.unwrap();
    sqlx::raw_sql("CREATE TRIGGER stop_purge BEFORE DELETE ON events FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'").execute(&db.pool).await.unwrap();
    assert!(db.purge_history(a, &OldHistory::before(9)).await.is_err());
    assert_eq!(
        db.get_thread_subscription(user, a, old)
            .await
            .unwrap()
            .unwrap()
            .unsubscribed_at,
        Some(3)
    );
    assert_eq!(queue().await.unwrap(), original);
    assert!(db.get_event(f.old.event_id()).await.unwrap().is_some());
    sqlx::raw_sql("DROP TRIGGER stop_purge")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        db.purge_history(a, &OldHistory::before(9)).await.unwrap(),
        1
    );
    assert_eq!(
        db.purge_history(a, &OldHistory::before(9)).await.unwrap(),
        0
    );
    assert!(
        db.get_thread_subscription(user, a, old)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.get_thread_subscription(user, a, tip)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        db.forward_extremities(a).await.unwrap(),
        vec![f.tip.event_id().to_owned()]
    );
    assert!(db.get_event(f.old.event_id()).await.unwrap().is_none());
    for ev in [&f.name, &f.tip, &f.keep] {
        assert!(db.get_event(ev.event_id()).await.unwrap().is_some());
    }
    assert_eq!(db.get_txn_event(user, None, "alpha").await.unwrap(), None);
    assert_eq!(
        db.receipts_for_room(a, 0).await.unwrap()[0].event_id,
        f.tip.event_id().to_owned()
    );
    let partial = queue().await.unwrap();
    let old_ack = original.last().unwrap().id;
    let last = partial.last().unwrap();
    assert!(last.id > old_ack);
    db.delete_outbox_items(&[old_ack]).await.unwrap();
    let OutboxKind::Edu(receipts) = &last.kind else {
        panic!("receipt EDU")
    };
    assert_eq!(
        receipts["content"][a.as_str()],
        json!({"m.read":{"@a:x":{"event_ids":[f.tip.event_id()]}}})
    );
    verify_survivor(db, f).await;
    sqlx::raw_sql("CREATE TRIGGER stop_purge BEFORE DELETE ON rooms FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'").execute(&db.pool).await.unwrap();
    assert!(db.purge_room(a).await.is_err());
    assert!(
        db.get_thread_subscription(user, a, tip)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(queue().await.unwrap(), partial);
    assert_eq!(db.current_state(a).await.unwrap().len(), 4);
    sqlx::raw_sql("DROP TRIGGER stop_purge")
        .execute(&db.pool)
        .await
        .unwrap();
    db.purge_room(a).await.unwrap();
    db.purge_room(a).await.unwrap();
    assert!(
        db.get_thread_subscription(user, a, tip)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        db.get_thread_subscription(user, b, old)
            .await
            .unwrap()
            .unwrap()
            .automatic
    );
    assert_eq!(db.stream_positions().await.unwrap(), tokens);
    verify_gone(db, f).await;
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_directory_test"]
async fn directory_and_purge_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (schema,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let (f, events) = fixture();
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_DIRECTORY").as_deref() {
        Ok("1") => {
            assert_eq!(schema, "asaroton_directory_restored_test");
            let db = crate::mysql::tests::read_only_store(&url).await;
            verify_gone(&db, &f).await;
            db.close().await;
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((schema.as_str(), tables), ("asaroton_directory_test", 0));
            let db = MySqlStore::connect(&url, 2).await.unwrap();
            seed(&db, &f, events).await;
            exercise(&db, &f).await;
            db.close().await;
            let db = MySqlStore::connect(&url, 1).await.unwrap();
            verify_gone(&db, &f).await;
            db.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_DIRECTORY value"),
    }
}
