//! The list of events that are to be looked at again: no room and no server holds up the others, one
//! server fills no more than its share, and what is purged is off the list. Every database has to say
//! the same.
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{EventState, HeldBan, OldHistory, PersistEvent, RoomInfo, Store};
use ruma::{
    OwnedEventId, RoomId, RoomVersionId, ServerName, UserId, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::json;

fn id(name: &str) -> OwnedEventId {
    OwnedEventId::try_from(format!("${name}")).unwrap()
}

fn message(room: &RoomId, body: &str) -> Pdu {
    PduBuilder::new(
        user_id!("@bob:far.test").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({ "msgtype": "m.text", "body": body }))
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x65; 32], "far").unwrap(),
        server_name!("far.test"),
    )
    .unwrap()
    .with_rejected(true)
}

pub(crate) async fn check(db: &dyn Store) {
    let (busy, quiet) = (room_id!("!busy:here.test"), room_id!("!quiet:here.test"));
    let (far, other) = (server_name!("far.test"), server_name!("other.test"));
    for id in [busy, quiet] {
        let info = RoomInfo {
            room_id: id.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
    }
    let listed = async |limit| -> Vec<OwnedEventId> {
        let due = db.events_awaiting_auth_due(100, limit).await.unwrap();
        due.into_iter().map(|row| row.event_id).collect()
    };
    let store = async |pdu: Pdu| -> OwnedEventId {
        let event = PersistEvent {
            pdu,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        db.persist_event(event).await.unwrap().event_id
    };
    let stored = store(message(busy, "set aside")).await;
    let mut rows = vec![(stored.clone(), busy, far, 1)];
    rows.extend((2..8).map(|at| (id(&format!("far{at}")), busy, far, at)));
    rows.push((id("other"), busy, other, 8));
    rows.push((id("quiet"), quiet, far, 9));
    rows.push((id("later"), quiet, far, 10));
    for (event, room, origin, at) in &rows {
        db.await_auth(event, room, origin, *at, 50).await.unwrap();
    }
    // One of each server, and of a server one of each room, before the next.
    let first = [stored.clone(), id("other"), id("quiet"), id("far2")];
    assert_eq!(listed(3).await, first[..3]);
    assert_eq!(listed(100).await.len(), rows.len());
    assert_eq!(listed(100).await[..4], first);
    assert_eq!(listed(100).await[4], id("later"));

    // The newest of that server stay, and what is stored or came from another one.
    db.limit_awaiting_auth(busy, far, 6).await.unwrap();
    assert_eq!(listed(100).await.len(), rows.len());
    db.limit_awaiting_auth(busy, far, 2).await.unwrap();
    let left = [
        stored,
        id("other"),
        id("quiet"),
        id("far6"),
        id("later"),
        id("far7"),
    ];
    assert_eq!(listed(100).await, left);

    assert_eq!(
        db.purge_history(busy, &OldHistory::before(i64::MAX))
            .await
            .unwrap(),
        1
    );
    let left = ["far6", "other", "quiet", "far7", "later"].map(id);
    assert_eq!(listed(100).await, left);
    db.purge_room(busy).await.unwrap();
    assert_eq!(listed(100).await, ["quiet", "later"].map(id));

    // Many servers in one room do not hold up another room.
    let crowded = room_id!("!crowded:here.test");
    for (at, name) in ["one", "two", "three"].into_iter().enumerate() {
        let origin = ServerName::parse(format!("{name}.test")).unwrap();
        let at = i64::try_from(at).unwrap();
        let event = id(name);
        db.await_auth(&event, crowded, &origin, at, 50)
            .await
            .unwrap();
    }
    let left = ["one", "quiet", "two", "three", "later"].map(id);
    assert_eq!(listed(100).await, left);

    // Of what is stored as rejected the first stay: what comes later builds on them. What was
    // accepted, is not stored, or came from another server or into another room does not count.
    let mut aside = Vec::new();
    for n in 0..5 {
        aside.push(store(message(quiet, &format!("aside {n}"))).await);
    }
    let accepted = store(message(quiet, "accepted").with_rejected(false)).await;
    let asked = [aside[0].clone(), accepted.clone(), id("not here")];
    let rejected = db.rejected_outliers(&asked).await.unwrap();
    assert_eq!(rejected, asked[..1]);
    for (at, event) in aside.iter().chain([&accepted]).enumerate() {
        let (origin, at) = (if at == 4 { other } else { far }, 20 + at);
        let at = i64::try_from(at).unwrap();
        db.await_auth(event, quiet, origin, at, 50).await.unwrap();
    }
    let before = listed(100).await;
    db.limit_set_aside(quiet, far, 4).await.unwrap();
    db.limit_set_aside(crowded, far, 0).await.unwrap();
    assert_eq!(listed(100).await, before);
    db.limit_set_aside(quiet, far, 2).await.unwrap();
    let mut left = before;
    left.retain(|event| *event != aside[2] && *event != aside[3]);
    assert_eq!(listed(100).await, left);
    held_bans(db).await;
}

/// One for each user of a room, and no more of them than the room may have.
async fn held_bans(db: &dyn Store) {
    let (room, other) = (room_id!("!held:here.test"), room_id!("!another:here.test"));
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let ban = |room: &RoomId, user: &UserId, depth| HeldBan {
        room_id: room.to_owned(),
        user_id: user.to_owned(),
        event_id: OwnedEventId::try_from(format!("$ban{depth}")).unwrap(),
        is_ban: true,
        depth,
        member_event: None,
    };
    let (mal, tim, pat) = (
        user_id!("@mal:far.test"),
        user_id!("@tim:far.test"),
        user_id!("@pat:far.test"),
    );
    let held = async |room: &RoomId, user| db.held_ban(room, user).await.unwrap();
    let first = ban(room, mal, 5);
    let kick = HeldBan {
        is_ban: false,
        member_event: Some(id("joined")),
        ..ban(room, mal, 9)
    };
    let elsewhere = ban(other, mal, 1);
    for ban in [&first, &elsewhere, &ban(room, tim, 7), &kick] {
        db.hold_ban(ban, 2).await.unwrap();
    }
    assert_eq!(held(room, mal).await, Some(kick.clone()));
    assert_eq!(held(other, mal).await, Some(elsewhere.clone()));
    assert_eq!(held(other, tim).await, None);
    // The one with the least depth makes place.
    db.hold_ban(&ban(room, pat, 8), 2).await.unwrap();
    assert_eq!(held(room, tim).await, None);
    let mut users = db.users_with_held_ban().await.unwrap();
    users.sort_unstable();
    let who = |room: &RoomId, user: &UserId| (room.to_owned(), user.to_owned());
    assert_eq!(users, [who(other, mal), who(room, mal), who(room, pat)]);
    // Another one has come in the place of this one.
    db.let_go_of_ban(&first).await.unwrap();
    assert_eq!(held(room, mal).await, Some(kick.clone()));
    db.let_go_of_ban(&kick).await.unwrap();
    assert_eq!(held(room, mal).await, None);
    db.purge_room(room).await.unwrap();
    assert_eq!(held(room, pat).await, None);
    assert_eq!(held(other, mal).await, Some(elsewhere));
}
