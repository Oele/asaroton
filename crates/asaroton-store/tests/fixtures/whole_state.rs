//! A state with more entries than one statement writes, whose rows are the same as when each was
//! written by itself: in a group, as the current state and in the memberships (tracker #690).
use std::collections::BTreeMap;

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, CurrentStateEntry, EventState, PersistEvent, RoomInfo, StateDelta, Store,
};
use ruma::{
    OwnedUserId, RoomId, RoomVersionId, UserId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::{Value, json};

const MEMBERS: usize = 2100;

fn event(room: &RoomId, kind: &str, state_key: &str, content: &Value) -> Pdu {
    PduBuilder::new(
        user_id!("@owner:example.org").to_owned(),
        TimelineEventType::from(kind),
    )
    .room_id(room.to_owned())
    .state_key(state_key)
    .content(content)
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x69; 32], "whole").unwrap(),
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

fn entry(pdu: &Pdu) -> ((StateEventType, String), ruma::OwnedEventId) {
    let (kind, key) = pdu.state_tuple().unwrap();
    ((kind, key.to_owned()), pdu.event_id().to_owned())
}

/// What is read, by key: the order in which a database gives it is its own.
fn by_key(read: Vec<CurrentStateEntry>) -> BTreeMap<(String, String), String> {
    let rows = read.len();
    let read: BTreeMap<_, _> = (read.into_iter())
        .map(|e| {
            (
                (e.event_type.to_string(), e.state_key),
                e.event_id.to_string(),
            )
        })
        .collect();
    assert_eq!(read.len(), rows);
    read
}

fn expected<'a>(pdus: impl IntoIterator<Item = &'a Pdu>) -> BTreeMap<(String, String), String> {
    (pdus.into_iter().map(entry))
        .map(|((kind, key), id)| ((kind.to_string(), key), id.to_string()))
        .collect()
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (
        room_id!("!whole:example.org"),
        room_id!("!Whole:example.org"),
    );
    for id in [room, other] {
        let info = RoomInfo {
            room_id: id.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
    }
    let users: Vec<OwnedUserId> = (0..MEMBERS)
        .map(|n| UserId::parse(format!("@Member{n}:server{}.test", n % 7)).unwrap())
        .collect();
    let member = |n: usize, name: &str| {
        let content =
            json!({ "membership": "join", "displayname": name, "avatar_url": "mxc://a/b" });
        event(room, "m.room.member", users[n].as_str(), &content)
    };
    // Names that together are more than one statement takes, and some that a column cannot hold.
    let long = "\u{1}".repeat(9000);
    let name = |n: usize| match n {
        0 => "quote\" back\\slash 雪\0nul".to_owned(),
        1000..1040 => format!("{long}{n}"),
        _ => format!("Member {n}"),
    };
    let first: Vec<Pdu> = (0..MEMBERS).map(|n| member(n, &name(n))).collect();
    let long_key = "雪".repeat(1100);
    let mut rest = vec![
        event(room, "m.room.topic", "", &json!({ "topic": "one" })),
        event(room, "m.room.topic", &long_key, &json!({ "topic": "two" })),
        event(room, "M.room.topic", "", &json!({ "topic": "three" })),
        // Names no membership, and is one of the state for all that.
        event(
            room,
            "m.room.member",
            "@odd:example.org",
            &json!({ "membership": 1 }),
        ),
    ];
    let replaced = event(room, "m.room.topic", "", &json!({ "topic": "replaced" }));
    let foreign = event(
        other,
        "m.room.member",
        "@other:example.org",
        &json!({ "membership": "join" }),
    );
    let mut told: Vec<&Pdu> = first.iter().chain(&rest).collect();
    told.extend([&replaced, &foreign]);
    let told = told.iter().map(|pdu| write(pdu, EventState::Outlier));
    let told = db.persist_events(told.collect()).await.unwrap();

    // Of a key that comes twice the last one counts.
    let mut state: StateDelta = vec![entry(&replaced)];
    state.extend(first.iter().chain(&rest).map(entry));
    let group = db.create_state_group(room, None, &state).await.unwrap();
    let whole = expected(first.iter().chain(&rest));
    assert_eq!(by_key(db.state_at_group(group).await.unwrap()), whole);

    // One entry that is not of the room, or that is no event at all, and none are written.
    let mut wrong = state.clone();
    wrong.push(entry(&foreign));
    assert!(db.create_state_group(room, None, &wrong).await.is_err());
    let delta = CurrentStateDelta {
        upsert: wrong,
        ..CurrentStateDelta::default()
    };
    assert!(db.apply_current_state_delta(room, &delta).await.is_err());
    assert_eq!(db.current_state(room).await.unwrap().len(), 0);
    assert!(db.get_membership(room, &users[0]).await.unwrap().is_none());

    // The room is new here: everybody counts from their own event.
    let bob = user_id!("@bob:here.test");
    let join = event(
        room,
        "m.room.member",
        bob.as_str(),
        &json!({ "membership": "join" }),
    );
    let mut upsert = state;
    upsert.push(entry(&join));
    let joined = db
        .persist_event(PersistEvent {
            current_state_delta: Some(CurrentStateDelta {
                upsert,
                ..CurrentStateDelta::default()
            }),
            ..write(&join, EventState::Existing(group))
        })
        .await
        .unwrap();
    rest.push(join);
    let whole = expected(first.iter().chain(&rest));
    assert_eq!(by_key(db.current_state(room).await.unwrap()), whole);
    let joined_members = i64::try_from(MEMBERS).unwrap() + 1;
    assert_eq!(db.joined_member_count(room).await.unwrap(), joined_members);
    for n in [0, 999, 1000, 1039, 1040, 1999, 2000, MEMBERS - 1] {
        let m = db.get_membership(room, &users[n]).await.unwrap().unwrap();
        assert_eq!(m.event_id, first[n].event_id());
        assert_eq!(m.sender, "@owner:example.org");
        assert_eq!(m.display_name, Some(name(n).replace('\0', "")));
        assert_eq!(m.avatar_url.as_deref(), Some("mxc://a/b"));
        assert_eq!(m.stream_ordering, told[n].stream_ordering);
    }
    let odd = user_id!("@odd:example.org");
    assert!(db.get_membership(room, odd).await.unwrap().is_none());

    // Another state: new events for some, which count from now on, the same ones for others, and
    // some that are not in it, also when they are told as well.
    let renamed: Vec<Pdu> = (0..1500).map(|n| member(n, "renamed")).collect();
    let events = renamed.iter().map(|pdu| write(pdu, EventState::Outlier));
    db.persist_events(events.collect()).await.unwrap();
    let note = event(room, "org.example.note", "", &json!({}));
    let gone = 2000..MEMBERS;
    let delta = CurrentStateDelta {
        upsert: (renamed.iter().chain(&first[1500..]).chain([&note]))
            .map(entry)
            .collect(),
        remove: first[gone.clone()].iter().map(|p| entry(p).0).collect(),
        left: vec![],
    };
    let changed = db
        .persist_event(PersistEvent {
            current_state_delta: Some(delta),
            ..write(&note, EventState::Existing(group))
        })
        .await
        .unwrap();
    assert!(changed.stream_ordering > joined.stream_ordering);
    rest.push(note);
    let now = renamed.iter().chain(&first[1500..2000]).chain(&rest);
    assert_eq!(by_key(db.current_state(room).await.unwrap()), expected(now));
    assert_eq!(db.joined_member_count(room).await.unwrap(), 2001);
    for (n, id, from) in [
        (0, renamed[0].event_id(), changed.stream_ordering),
        (1499, renamed[1499].event_id(), changed.stream_ordering),
        (1500, first[1500].event_id(), told[1500].stream_ordering),
        (1999, first[1999].event_id(), told[1999].stream_ordering),
    ] {
        let m = db.get_membership(room, &users[n]).await.unwrap().unwrap();
        assert_eq!((&*m.event_id, m.stream_ordering), (id, from), "{n}");
    }
    for n in gone {
        assert!(db.get_membership(room, &users[n]).await.unwrap().is_none());
    }
    // And the state of before is as it was.
    assert_eq!(
        by_key(db.state_at_group(group).await.unwrap()).len(),
        MEMBERS + 4
    );
}
