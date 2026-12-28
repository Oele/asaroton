//! A deleted room is gone with the first step, and the rest of it goes in parts (tracker #649).
//! What is still there meanwhile is found by nobody, on every database.
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, Direction, Error, EventState, NewUser, PersistEvent, PushRecipient, Pusher,
    RedactionWindow, RoomInfo, RoomRemains, Store,
};
use ruma::{
    OwnedEventId, RoomId, RoomVersionId, UserId, device_id,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::{Value, json};

/// Three members' events, one message, and three replies to it.
const EVENTS: usize = 7;

fn build(
    room: &RoomId,
    sender: &UserId,
    key: Option<&str>,
    content: &Value,
    before: &[Pdu],
) -> Pdu {
    let kind = if key.is_some() {
        TimelineEventType::RoomMember
    } else {
        TimelineEventType::RoomMessage
    };
    let mut event = PduBuilder::new(sender.to_owned(), kind)
        .room_id(room.to_owned())
        .content(content)
        .unwrap()
        .prev_events(before.last().map(|e| e.event_id().to_owned()))
        .depth(u32::try_from(before.len() + 1).unwrap().into());
    if let Some(key) = key {
        event = event.state_key(key);
    }
    event
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::from_seed(&[0x67; 32], "leaving").unwrap(),
            server_name!("here.test"),
        )
        .unwrap()
}

fn info(room: &RoomId) -> RoomInfo {
    RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: true,
        created_ts: 1,
    }
}

fn event(pdu: &Pdu, group: Option<i64>) -> PersistEvent {
    let change = pdu
        .state_tuple()
        .map(|(kind, key)| vec![((kind, key.to_owned()), pdu.event_id().to_owned())]);
    let delta = change.clone().map(|upsert| CurrentStateDelta {
        upsert,
        ..CurrentStateDelta::default()
    });
    PersistEvent {
        pdu: pdu.clone(),
        state: match (change, group) {
            (Some(delta), prev) => EventState::New { prev, delta },
            (None, Some(group)) => EventState::Existing(group),
            (None, None) => EventState::Outlier,
        },
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: delta,
        forward_extremities: Some(vec![pdu.event_id().to_owned()]),
    }
}

/// A room with some history, whose state groups follow each other.
async fn fill(db: &dyn Store, room: &RoomId, members: &[&UserId]) -> Vec<Pdu> {
    assert!(db.create_room(info(room)).await.unwrap());
    let mut group = None;
    let mut events = Vec::new();
    for user in members {
        let join = json!({ "membership": "join" });
        let join = build(room, user, Some(user.as_str()), &join, &events);
        db.persist_event(event(&join, group)).await.unwrap();
        let stored = db.get_event(join.event_id()).await.unwrap().unwrap();
        group = stored.state_group;
        events.push(join);
    }
    for n in 0..EVENTS - members.len() {
        let mut content = json!({ "msgtype": "m.text", "body": format!("cassowary {n}") });
        if n > 0 {
            let first = events[members.len()].event_id();
            content["m.relates_to"] = json!({ "rel_type": "m.thread", "event_id": first });
        }
        let message = build(room, members[0], None, &content, &events);
        db.persist_event(event(&message, group)).await.unwrap();
        events.push(message);
    }
    events
}

/// What is to be found of a room, by every way to ask for it: a list that is empty for a room that
/// never was here.
async fn found(db: &dyn Store, room: &RoomId, events: &[Pdu], members: &[&UserId]) -> Vec<String> {
    let mut found = Vec::new();
    let mut note = |what: &str, number: usize| {
        if number > 0 {
            found.push(format!("{what}: {number}"));
        }
    };
    let ids: Vec<OwnedEventId> = events.iter().map(|e| e.event_id().to_owned()).collect();
    let (joins, thread) = ids.split_at(members.len());
    note("room", usize::from(db.room_exists(room).await.unwrap()));
    note("events", db.get_events(&ids).await.unwrap().len());
    let one = db.get_event(&ids[0]).await.unwrap();
    note("event", one.into_iter().count());
    let page = db.room_events_in_range(room, 0, None, Direction::Forwards, 99);
    note("messages", page.await.unwrap().len());
    let near = db.event_at_timestamp(room, 0, Direction::Forwards).await;
    note("timestamp", near.unwrap().into_iter().count());
    let forwards = Direction::Forwards;
    let replies = db.relations(
        room, &thread[0], None, None, false, None, None, forwards, 99,
    );
    note("relations", replies.await.unwrap().len());
    let back = db.backfill_from(room, &ids[EVENTS - 1..], 99).await;
    note("backfill", back.unwrap().len());
    let missing = db.missing_events_between(room, joins, &ids[EVENTS - 1..], 99, 0);
    note("missing events", missing.await.unwrap().len());
    note("tips", db.forward_extremities(room).await.unwrap().len());
    note("state", db.current_state(room).await.unwrap().len());
    let state = db.current_state_pdus(room).await.unwrap();
    note("state events", state.len());
    let kind = StateEventType::RoomMember;
    for user in members {
        let state = db.current_state_event(room, &kind, user.as_str()).await;
        note("state event", state.unwrap().into_iter().count());
        let member = db.get_membership(room, user).await.unwrap();
        note("membership", member.into_iter().count());
        let rooms = db.memberships_for_user(user).await.unwrap();
        note("room", rooms.iter().filter(|m| m.room_id == room).count());
        let new = db.memberships_changed_since(user, 0).await.unwrap();
        note("change", new.iter().filter(|m| m.room_id == room).count());
        let here = db.server_in_room(room, user.server_name()).await.unwrap();
        note("server", usize::from(here));
        let of_server = db.members_of_server(room, user.server_name(), 9).await;
        note("of the server", of_server.unwrap().len());
        let window = RedactionWindow {
            after_ts: None,
            before_ts: None,
            cursor: None,
            limit: 99,
        };
        let theirs = db.redaction_candidates(room, user, window).await;
        note("to redact", theirs.unwrap().len());
    }
    note("members", db.members(room, None).await.unwrap().len());
    let joined = db.joined_member_count(room).await.unwrap();
    note("joined", usize::try_from(joined).unwrap());
    let (joined, _) = db.member_counts(room).await.unwrap();
    note("joined and invited", usize::try_from(joined).unwrap());
    let nobody = user_id!("@nobody:here.test");
    let first = db.first_members(room, &["join"], nobody, 9).await.unwrap();
    note("first members", first.len());
    note("servers", db.servers_in_room(room).await.unwrap().len());
    let large = db.largest_servers_in_room(room, nobody.server_name(), 9);
    note("other servers", large.await.unwrap().len());
    let public = db.list_public_rooms(99, 0).await.unwrap();
    note(
        "public",
        public.iter().filter(|r| r.room_id == room).count(),
    );
    let (all, _) = db.list_rooms(None, 99, 0).await.unwrap();
    note("list", all.iter().filter(|r| r.room_id == room).count());
    found
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (room_id!("!leaving:here.test"), room_id!("!stays:here.test"));
    let (ann, ben) = (user_id!("@ann:here.test"), user_id!("@ben:there.test"));
    let cas = user_id!("@cas:there.test");
    let members = [ann, ben, cas];
    db.create_user(NewUser {
        user_id: ann.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    db.create_device(ann, device_id!("PHONE"), None)
        .await
        .unwrap();
    let pusher = Pusher {
        enabled: true,
        device_id: None,
        user_id: ann.to_owned(),
        app_id: "app".into(),
        pushkey: "key".into(),
        kind: "http".into(),
        app_display_name: String::new(),
        device_display_name: String::new(),
        profile_tag: None,
        lang: "en".into(),
        data: json!({}),
        access_token: None,
    };
    db.set_pusher(pusher.clone()).await.unwrap();
    let events = fill(db, room, &members).await;
    let stays = fill(db, other, &members).await;
    let before = found(db, room, &events, &members).await;
    assert_eq!(before.len(), 40, "{before:?}");
    let at = db.max_stream_ordering().await.unwrap();
    // A push that was chosen before the user was put out of the room, and is sent after that.
    let invitee = PushRecipient::Invitee {
        stream_ordering: at + 1,
        outlier: true,
    };
    let joins = async || {
        let joined = db.admin_membership_count(ann, 0, false).await;
        joined.unwrap()
    };
    assert_eq!(joins().await, 2);
    let nothing: [String; 0] = [];

    db.remove_room(room).await.unwrap();
    let is_gone = async || {
        assert_eq!(found(db, room, &events, &members).await, nothing);
        let push = db.push_is_current(&pusher, events[0].event_id(), invitee);
        assert!(!push.await.unwrap());
        assert_eq!(joins().await, 1);
        let shared = db.users_sharing_rooms_with(ann).await.unwrap();
        assert_eq!(shared.len(), 3, "by the other room: {shared:?}");
    };
    is_gone().await;
    // Nothing comes in, and the room is not made known again.
    let late = build(room, ben, None, &json!({ "body": "late" }), &events);
    let late = db.persist_event(event(&late, Some(1))).await;
    assert!(late.is_err(), "{late:?}");
    let again = db.create_room(info(room)).await;
    assert!(matches!(again, Err(Error::RoomIsLeaving)), "{again:?}");
    assert!(!db.room_exists(room).await.unwrap());
    assert!(db.room_is_leaving(room).await.unwrap());
    assert!(!db.room_is_leaving(other).await.unwrap());
    assert_eq!(db.rooms_left_over().await.unwrap(), [room.to_owned()]);

    // One row at a time, with a restart on the way.
    let mut steps = Vec::new();
    let mut at = Some(RoomRemains::default());
    while let Some(part) = at {
        at = db.remove_room_part(room, part, 1).await.unwrap();
        is_gone().await;
        steps.push(part);
        if steps.len() == 12 {
            at = Some(RoomRemains::default());
        }
        assert!(steps.len() < 99, "{steps:?}");
    }
    let is_event = |step: &&RoomRemains| matches!(step, RoomRemains::Events(_));
    let of_events = steps.iter().filter(is_event).count();
    assert!(of_events > EVENTS, "one by one: {steps:?}");
    assert!(!db.room_is_leaving(room).await.unwrap());
    assert_eq!(
        db.rooms_left_over().await.unwrap(),
        [] as [ruma::OwnedRoomId; 0]
    );
    // Who comes later finds nothing to do, also when the room is here again.
    let part = db.remove_room_part(room, RoomRemains::default(), 1).await;
    assert_eq!(part.unwrap(), None);
    let events = fill(db, room, &members).await;
    let part = db.remove_room_part(room, RoomRemains::default(), 1).await;
    assert_eq!(part.unwrap(), None);
    assert_eq!(found(db, room, &events, &members).await, before);
    assert_eq!(found(db, other, &stays, &members).await, before);
}
