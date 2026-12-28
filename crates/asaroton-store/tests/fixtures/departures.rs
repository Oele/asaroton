//! State resolution takes a user of this server out of a room, and their leave is stored with the
//! event that brought it about. Every database has to come to the same end (tracker #483). So it has
//! with what a new name or picture leaves to be done in the rooms (tracker #724).
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{CurrentStateDelta, EventState, NewUser, PersistEvent, RoomInfo, Store};
use ruma::{
    RoomId, RoomVersionId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    room_id, server_name, user_id,
};
use serde_json::{Value, json};

fn state(
    room: &RoomId,
    sender: &UserId,
    kind: &str,
    key: &str,
    content: &Value,
    depth: u32,
) -> Pdu {
    PduBuilder::new(sender.to_owned(), TimelineEventType::from(kind))
        .room_id(room.to_owned())
        .state_key(key)
        .content(content)
        .unwrap()
        .depth(depth.into())
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &SigningKey::from_seed(&[0x53; 32], "departures").unwrap(),
            server_name!("example.org"),
        )
        .unwrap()
}

fn write(pdu: &Pdu, group: i64, delta: CurrentStateDelta) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state: EventState::Existing(group),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: Some(delta),
        forward_extremities: None,
    }
}

fn sets(pdu: &Pdu) -> CurrentStateDelta {
    let (kind, key) = pdu.state_tuple().unwrap();
    CurrentStateDelta {
        upsert: vec![((kind, key.to_owned()), pdu.event_id().to_owned())],
        ..CurrentStateDelta::default()
    }
}

pub(crate) async fn check(db: &dyn Store) {
    take_out(db, room_id!("!one:example.org"), false).await;
    take_out(db, room_id!("!several:example.org"), true).await;
    what_changed(db, room_id!("!noted:example.org")).await;
    replaced(db, room_id!("!replaced:example.org")).await;
    new_name(db, room_id!("!named:example.org")).await;
}

/// A new name or picture is noted with where the events are, until the last change is done.
async fn new_name(db: &dyn Store, room: &RoomId) {
    let zoe = user_id!("@zoe:example.org");
    let nobody = user_id!("@nobody:example.org");
    db.create_user(NewUser {
        user_id: zoe.to_owned(),
        password_hash: None,
        display_name: Some("Zoe".to_owned()),
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: Some(zoe.to_owned()),
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let said = async |depth| {
        let topic = json!({ "topic": depth });
        let pdu = state(room, zoe, "m.room.topic", "", &topic, depth);
        let event = PersistEvent {
            state: EventState::Outlier,
            current_state_delta: None,
            ..write(&pdu, 0, CurrentStateDelta::default())
        };
        db.persist_event(event).await.unwrap().stream_ordering
    };
    let none = asaroton_store::UnfinishedProfile {
        user_id: nobody.to_owned(),
        events_at: 0,
        change_no: 1,
        since_ts: 0,
    };
    let unfinished = async || db.unfinished_profiles().await.unwrap();
    let field = json!("a");
    db.set_profile_field(zoe, "org.example.a", Some(&field))
        .await
        .unwrap();
    db.set_profile(zoe, None, None).await.unwrap();
    db.set_profile(nobody, Some(Some("A")), None).await.unwrap();
    assert_eq!(unfinished().await, []);
    assert!(!db.profile_finished(&none).await.unwrap());

    let before = said(1).await;
    db.set_profile(zoe, Some(Some("Z")), None).await.unwrap();
    let after = said(2).await;
    let first = unfinished().await;
    assert_eq!(first.len(), 1);
    assert_eq!((&*first[0].user_id, first[0].change_no), (zoe, 1));
    assert!((before..after).contains(&first[0].events_at));
    assert!(first[0].since_ts > 0);

    let url = "mxc://example.org/a";
    db.set_profile(zoe, None, Some(Some(url))).await.unwrap();
    let last = said(3).await;
    let second = unfinished().await;
    assert_eq!((second.len(), second[0].change_no), (1, 2));
    assert!((after..last).contains(&second[0].events_at));
    let user = db.get_user(zoe).await.unwrap().unwrap();
    assert_eq!(user.display_name.as_deref(), Some("Z"));
    assert_eq!(user.avatar_url.as_deref(), Some(url));
    // What was done for the first change is not done for the second.
    assert!(!db.profile_finished(&first[0]).await.unwrap());
    assert_eq!(unfinished().await, second);
    assert!(db.profile_finished(&second[0]).await.unwrap());
    assert_eq!(unfinished().await, []);
}

/// What a state event replaced is found by the state before it, wherever that was set.
async fn replaced(db: &dyn Store, room: &RoomId) {
    let alice = user_id!("@alice:remote.test");
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: Some(alice.to_owned()),
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let mut depth = 0;
    let mut store = async |prev: Option<i64>, kind: &str, key: &str, content: Value| {
        depth += 1;
        let pdu = state(room, alice, kind, key, &content, depth);
        let delta = sets(&pdu);
        let event = PersistEvent {
            state: EventState::New {
                prev,
                delta: delta.upsert.clone(),
            },
            ..write(&pdu, 0, delta)
        };
        let group = db.persist_event(event).await.unwrap().state_group;
        (pdu.event_id().to_owned(), group)
    };
    let member = "m.room.member";
    let (joined, there) = store(None, member, "@a:b.test", json!({ "membership": "join" })).await;
    let (topic, group) = store(there, "m.room.topic", "", json!({ "topic": "a" })).await;
    // The same key of another type, and another key of the same type.
    let (note, group) = store(group, "org.example.note", "@a:b.test", json!({})).await;
    let other = json!({ "membership": "join" });
    let (other, group) = store(group, member, "@A:b.test", other).await;
    let named = json!({ "membership": "join", "displayname": "A" });
    let (named, group) = store(group, member, "@a:b.test", named).await;
    let left = json!({ "membership": "leave" });
    let (left, _) = store(group, member, "@a:b.test", left).await;
    // On another branch, that begins before all of these.
    let apart = json!({ "membership": "join", "displayname": "B" });
    let (apart, _) = store(there, member, "@a:b.test", apart).await;
    let outside = state(
        room,
        alice,
        member,
        "@a:b.test",
        &json!({ "membership": "ban" }),
        9,
    );
    let outside = PersistEvent {
        state: EventState::Outlier,
        current_state_delta: None,
        ..write(&outside, 0, CurrentStateDelta::default())
    };
    let unplaced = outside.pdu.event_id().to_owned();
    db.persist_event(outside).await.unwrap();

    let found = db.replaced_state(&[]).await.unwrap();
    assert!(found.is_empty());
    let all = [
        &joined, &topic, &note, &other, &named, &left, &apart, &unplaced,
    ]
    .map(Clone::clone);
    let mut found: Vec<_> = db.replaced_state(&all).await.unwrap().into_iter().collect();
    let mut expected = vec![
        (named.clone(), joined.clone()),
        (left, named.clone()),
        (apart, joined.clone()),
    ];
    found.sort_unstable();
    expected.sort_unstable();
    assert_eq!(found, expected);

    // Further back than is looked at first, from two branches at once.
    let mut group = group;
    let mut notes = Vec::new();
    for n in 0..100 {
        let (note, next) = store(group, "org.example.note", &n.to_string(), json!({})).await;
        notes.push(note);
        group = next;
    }
    let back = json!({ "membership": "join", "displayname": "C" });
    let (back, _) = store(group, member, "@a:b.test", back).await;
    let (unset, next) = store(group, member, "@c:b.test", json!({ "membership": "join" })).await;
    group = next;
    let (second, _) = store(group, "m.room.topic", "", json!({ "topic": "b" })).await;
    let (_, side) = store(there, "org.example.note", "side", json!({})).await;
    let aside = json!({ "membership": "join", "displayname": "D" });
    let (aside, _) = store(side, member, "@a:b.test", aside).await;
    let expected = [(back, named), (second, topic), (aside, joined)];
    let mut expected = std::collections::HashMap::from(expected);
    let mut all: Vec<_> = expected.keys().chain([&unset]).cloned().collect();
    assert_eq!(db.replaced_state(&all).await.unwrap(), expected);
    // And for more keys at once.
    for (n, note) in notes.into_iter().enumerate().take(10) {
        let (again, next) = store(group, "org.example.note", &n.to_string(), json!({})).await;
        group = next;
        all.push(again.clone());
        expected.insert(again, note);
    }
    assert_eq!(db.replaced_state(&all).await.unwrap(), expected);
}

/// Each write of a room's state is noted with the keys that it writes, whatever the state groups
/// say (they are all the same here); and who is in the room is counted without reading everybody.
async fn what_changed(db: &dyn Store, room: &RoomId) {
    let alice = user_id!("@alice:remote.test");
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: Some(alice.to_owned()),
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let group = db
        .create_state_group(room, None, &Vec::new())
        .await
        .unwrap();
    let changed = |since| {
        let mut keys = db.state_changed_since(room, since)?;
        keys.sort_unstable();
        Some(keys)
    };
    let key = |kind: StateEventType, key: &str| (kind, key.to_owned());
    let started = db.stream_positions().await.unwrap().events;
    assert_eq!(changed(started), Some(vec![]));
    assert_eq!(changed(0), None, "before what this process knows of");

    let users = [
        ("@gone:remote.test", "leave"),
        (alice.as_str(), "join"),
        ("@asked:remote.test", "invite"),
        ("@bob:remote.test", "join"),
        ("@out:remote.test", "ban"),
        ("@knocks:remote.test", "knock"),
    ];
    let mut at = Vec::new();
    for (depth, (user, membership)) in (1..).zip(users) {
        let content = json!({ "membership": membership });
        let pdu = state(room, alice, "m.room.member", user, &content, depth);
        let stored = db.persist_event(write(&pdu, group, sets(&pdu))).await;
        at.push(stored.unwrap().stream_ordering);
        let now = db.stream_positions().await.unwrap().events;
        let before = at[at.len().saturating_sub(2)].min(now - 1);
        assert_eq!(
            changed(before),
            Some(vec![key(StateEventType::RoomMember, user)])
        );
        assert_eq!(changed(now), Some(vec![]));
    }
    assert_eq!(db.member_counts(room).await.unwrap(), (2, 1));
    let elsewhere = room_id!("!nowhere:example.org");
    assert_eq!(db.member_counts(elsewhere).await.unwrap(), (0, 0));
    let first = async |memberships: &[&str], except: &UserId, limit| {
        let found = db.first_members(room, memberships, except, limit).await;
        let users = found.unwrap().into_iter().map(|m| m.user_id.to_string());
        users.collect::<Vec<_>>()
    };
    let nobody = user_id!("@nobody:remote.test");
    assert_eq!(
        first(&["join", "invite"], nobody, 2).await,
        [alice.as_str(), "@asked:remote.test"]
    );
    assert_eq!(
        first(&["join", "invite"], alice, 5).await,
        ["@asked:remote.test", "@bob:remote.test"]
    );
    assert_eq!(
        first(&["leave", "ban"], alice, 5).await,
        ["@gone:remote.test", "@out:remote.test"]
    );

    // State resolution sets one key and takes another away, with an event that is no state.
    let now = db.stream_positions().await.unwrap().events;
    let topic = state(room, alice, "m.room.topic", "", &json!({ "topic": "a" }), 8);
    let delta = CurrentStateDelta {
        remove: vec![key(StateEventType::RoomMember, "@bob:remote.test")],
        ..sets(&topic)
    };
    let said = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room.to_owned())
        .content(&json!({ "body": "a" }))
        .unwrap()
        .depth(9u32.into())
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &SigningKey::from_seed(&[0x53; 32], "departures").unwrap(),
            server_name!("example.org"),
        )
        .unwrap();
    let outlier = PersistEvent {
        state: EventState::Outlier,
        current_state_delta: None,
        ..write(&topic, group, CurrentStateDelta::default())
    };
    db.persist_event(outlier).await.unwrap();
    assert_eq!(changed(now), Some(vec![]), "it is no part of the state yet");
    let stored = db.persist_event(write(&said, group, delta)).await.unwrap();
    let mut both = vec![
        key(StateEventType::RoomMember, "@bob:remote.test"),
        key(StateEventType::RoomTopic, ""),
    ];
    both.sort_unstable();
    assert_eq!(changed(now), Some(both));
    assert_eq!(changed(stored.stream_ordering), Some(vec![]));

    // What gives no event a position counts for who has the newest one.
    let now = db.stream_positions().await.unwrap().events;
    let delta = CurrentStateDelta {
        remove: vec![key(StateEventType::RoomTopic, "")],
        ..CurrentStateDelta::default()
    };
    db.apply_current_state_delta(room, &delta).await.unwrap();
    assert_eq!(changed(now), None);
    assert_eq!(changed(now + 1), Some(vec![]));
}

/// `together`: the event is stored as one of several.
async fn take_out(db: &dyn Store, room: &RoomId, together: bool) {
    let alice = user_id!("@alice:remote.test");
    let bob = user_id!("@bob:example.org");
    let carol = user_id!("@carol:remote.test");
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: Some(alice.to_owned()),
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let group = db
        .create_state_group(room, None, &Vec::new())
        .await
        .unwrap();
    let join = json!({ "membership": "join" });
    for (user, depth) in [(alice, 1), (bob, 2), (carol, 3)] {
        let joined = state(room, user, "m.room.member", user.as_str(), &join, depth);
        let event = write(&joined, group, sets(&joined));
        db.persist_event(event).await.unwrap();
    }
    let since = db.stream_positions().await.unwrap().events;

    let member = |user: &UserId| (StateEventType::RoomMember, user.to_string());
    let gone = json!({ "membership": "leave" });
    let leave = state(room, bob, "m.room.member", bob.as_str(), &gone, 4);
    let closed = json!({ "join_rule": "invite" });
    let closing = state(room, alice, "m.room.join_rules", "", &closed, 3);
    let delta = CurrentStateDelta {
        remove: vec![member(bob), member(carol)],
        left: vec![leave.clone()],
        ..sets(&closing)
    };
    let event = write(&closing, group, delta);
    let topic = state(room, alice, "m.room.topic", "", &json!({ "topic": "b" }), 5);
    let stored = if together {
        let both = vec![event, write(&topic, group, sets(&topic))];
        let stored = db.persist_events(both).await.unwrap();
        assert_eq!(
            stored.len(),
            2,
            "one answer for each event that was asked for"
        );
        assert_eq!(stored[1].stream_ordering, since + 3);
        stored[0].stream_ordering
    } else {
        db.persist_event(event).await.unwrap().stream_ordering
    };
    assert_eq!(stored, since + 2, "the leave comes before the event");

    // Bob is told, by an event that can be read but is in no timeline.
    let told = db.memberships_changed_since(bob, since).await.unwrap();
    let told: Vec<_> = told.iter().filter(|m| m.room_id == room).collect();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].membership, MembershipState::Leave);
    assert_eq!(told[0].event_id, leave.event_id());
    assert_eq!(told[0].stream_ordering, since + 1);
    let read = db.event_at_stream_ordering(since + 1).await.unwrap();
    assert_eq!(read.unwrap().pdu.event_id(), leave.event_id());
    let positions = db.stream_positions().await.unwrap().events;
    assert_eq!(positions, since + if together { 3 } else { 2 });

    // Application services are told of it too, and of nothing else outside the timeline.
    let dave = user_id!("@dave:remote.test");
    let theirs = state(room, dave, "m.room.member", dave.as_str(), &join, 6);
    let invited = user_id!("@erin:example.org");
    let invite = json!({ "membership": "invite" });
    let ours = state(room, alice, "m.room.member", invited.as_str(), &invite, 6);
    let replaced = user_id!("@fred:example.org");
    let old = state(room, alice, "m.room.member", replaced.as_str(), &invite, 6);
    let new = state(room, alice, "m.room.member", replaced.as_str(), &gone, 7);
    for pdu in [&theirs, &ours, &old, &new] {
        let event = PersistEvent {
            state: EventState::Outlier,
            ..write(pdu, group, sets(pdu))
        };
        db.persist_event(event).await.unwrap();
    }
    let here = server_name!("example.org");
    let mut expected = vec![leave.event_id(), closing.event_id()];
    if together {
        expected.push(topic.event_id());
    }
    let last = since + if together { 3 } else { 2 };
    let events = async |after, upto, limit| {
        let events = db.events_for_appservices(after, upto, limit, here).await;
        let of_the_room = |e: &asaroton_store::StoredEvent| e.pdu.room_id() == room;
        let events: Vec<_> = events.unwrap().into_iter().filter(of_the_room).collect();
        let ids = events.iter().map(|e| e.event_id().to_owned());
        ids.collect::<Vec<_>>()
    };
    assert_eq!(events(since, Some(last), 100).await, expected);
    assert_eq!(events(since, Some(since + 1), 100).await, expected[..1]);
    assert_eq!(events(since, None, 1).await, expected[..1]);
    assert_eq!(events(since + 1, Some(last), 100).await, expected[1..]);
    expected.extend([ours.event_id(), new.event_id()]);
    assert_eq!(events(since, None, 100).await, expected);
    for user in [dave, invited, replaced] {
        let delta = CurrentStateDelta {
            remove: vec![member(user)],
            ..CurrentStateDelta::default()
        };
        db.apply_current_state_delta(room, &delta).await.unwrap();
    }

    // It is no part of the room's state, and who is not from here has nothing left.
    let current = db.current_state(room).await.unwrap();
    let mut keys: Vec<_> = current
        .iter()
        .filter(|entry| entry.event_type == StateEventType::RoomMember)
        .map(|entry| entry.state_key.as_str())
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, [alice.as_str()]);
    assert!(
        current
            .iter()
            .any(|entry| entry.event_id == closing.event_id())
    );
    assert!(
        current
            .iter()
            .all(|entry| entry.event_id != leave.event_id())
    );
    assert!(db.get_membership(room, carol).await.unwrap().is_none());
    assert_eq!(db.joined_member_count(room).await.unwrap(), 1);
    assert_eq!(
        db.servers_in_room(room).await.unwrap(),
        [server_name!("remote.test")]
    );
    for (server, there) in [
        (server_name!("remote.test"), true),
        (server_name!("test"), false),
        (bob.server_name(), false),
    ] {
        assert_eq!(db.server_in_room(room, server).await.unwrap(), there);
    }

    // A new join counts as any other.
    let back = state(room, bob, "m.room.member", bob.as_str(), &join, 9);
    let event = write(&back, group, sets(&back));
    db.persist_event(event).await.unwrap();
    let now = db.get_membership(room, bob).await.unwrap().unwrap();
    assert_eq!(now.membership, MembershipState::Join);
    assert_eq!(now.event_id, back.event_id());

    // The state at a gap comes in first, and a client can sync before the event that makes it the
    // room's: from that event on the memberships count, also those of who was not known yet.
    let kicked = state(room, alice, "m.room.member", bob.as_str(), &gone, 20);
    let came = state(room, dave, "m.room.member", dave.as_str(), &join, 21);
    for pdu in [&kicked, &came] {
        let event = PersistEvent {
            state: EventState::Outlier,
            current_state_delta: None,
            ..write(pdu, group, CurrentStateDelta::default())
        };
        db.persist_event(event).await.unwrap();
    }
    let since = db.stream_positions().await.unwrap().events;
    let after = state(
        room,
        alice,
        "m.room.topic",
        "",
        &json!({ "topic": "c" }),
        30,
    );
    let mut delta = sets(&after);
    for pdu in [&kicked, &came] {
        delta.upsert.extend(sets(pdu).upsert);
    }
    let at = db.persist_event(write(&after, group, delta)).await.unwrap();
    let rooms = [room.to_owned()];
    let changed = async |since| {
        let changed = db.memberships_changed_in_rooms(&rooms, since).await;
        let mut changed: Vec<_> = changed
            .unwrap()
            .into_iter()
            .map(|m| (m.user_id, m.stream_ordering))
            .collect();
        changed.sort_unstable();
        changed
    };
    let both = [bob, dave].map(|user| (user.to_owned(), at.stream_ordering));
    assert_eq!(changed(since).await, both);
    // One that is named again keeps its place.
    let name = state(room, alice, "m.room.name", "", &json!({ "name": "d" }), 31);
    let mut delta = sets(&name);
    delta.upsert.extend(sets(&came).upsert);
    db.persist_event(write(&name, group, delta)).await.unwrap();
    assert_eq!(changed(since).await, both);
    assert_eq!(changed(at.stream_ordering).await, []);
}
