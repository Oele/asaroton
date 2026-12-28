//! What is kept of a deleted room for the users of this server who were in it (tracker #581), and
//! for the application services that are behind (tracker #616). Every database has to say the same.
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, room_version};
use asaroton_store::{
    CurrentStateDelta, EventState, NewUser, PersistEvent, RoomInfo, Store, StoredEvent, now_ts,
};
use ruma::{
    RoomId, RoomVersionId, UserId, device_id, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::json;

fn member(room: &RoomId, sender: &UserId, user: &UserId, membership: &str, depth: u32) -> Pdu {
    PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.to_owned())
        .state_key(user.as_str())
        .content(&json!({ "membership": membership, "reason": "Fermé \"ici\"" }))
        .unwrap()
        .depth(depth.into())
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::from_seed(&[0x67; 32], "gone").unwrap(),
            server_name!("here.test"),
        )
        .unwrap()
}

async fn open(db: &dyn Store, room: &RoomId) -> i64 {
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    db.create_state_group(room, None, &Vec::new())
        .await
        .unwrap()
}

async fn write(db: &dyn Store, group: i64, pdu: &Pdu) -> i64 {
    let (kind, key) = pdu.state_tuple().unwrap();
    let delta = CurrentStateDelta {
        upsert: vec![((kind, key.to_owned()), pdu.event_id().to_owned())],
        ..CurrentStateDelta::default()
    };
    let event = PersistEvent {
        pdu: pdu.clone(),
        state: EventState::Existing(group),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: Some(delta),
        forward_extremities: None,
    };
    db.persist_event(event).await.unwrap().stream_ordering
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (room_id!("!gone:here.test"), room_id!("!stays:here.test"));
    let (ann, ben) = (user_id!("@ann:here.test"), user_id!("@Ben:here.test"));
    let (forgot, bridged) = (user_id!("@cas:here.test"), user_id!("@dot:here.test"));
    let (stuck, far) = (user_id!("@eve:here.test"), user_id!("@far:there.test"));
    for user in [ann, ben, forgot, bridged, stuck] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
        if user != bridged {
            db.create_device(user, device_id!("PHONE"), None)
                .await
                .unwrap();
        }
    }
    let group = open(db, room).await;
    let elsewhere = open(db, other).await;
    for (n, user) in [ann, ben, forgot, bridged, stuck, far]
        .into_iter()
        .enumerate()
    {
        let depth = u32::try_from(n).unwrap();
        write(db, group, &member(room, user, user, "join", depth)).await;
    }
    write(db, elsewhere, &member(other, ann, ann, "join", 1)).await;
    write(db, elsewhere, &member(other, ann, ann, "leave", 2)).await;
    let left = member(room, ann, ann, "leave", 10);
    let left_at = write(db, group, &left).await;
    let banned = member(room, ann, ben, "ban", 11);
    let banned_at = write(db, group, &banned).await;
    for user in [forgot, bridged, far] {
        write(db, group, &member(room, user, user, "leave", 12)).await;
    }
    db.set_forgotten(room, forgot, true).await.unwrap();
    for id in [room, other] {
        let thread = left.event_id();
        db.subscribe_thread(ann, id, thread, false).await.unwrap();
    }

    let gone = async |user: &UserId, since| db.gone_rooms(user, since).await.unwrap();
    assert!(gone(ann, 0).await.is_empty(), "the room is still here");
    db.purge_room(room).await.unwrap();
    db.purge_room(room).await.unwrap();
    // The event itself, whole, at the position it had, and in no timeline.
    let is = |kept: &[StoredEvent], pdu: &Pdu, at: i64| {
        let [kept] = kept else {
            panic!("{kept:?}");
        };
        assert_eq!(kept.pdu.event_id(), pdu.event_id());
        assert_eq!(
            canonical::to_string(&kept.pdu.to_federation_json()),
            canonical::to_string(&pdu.to_federation_json())
        );
        assert_eq!((kept.stream_ordering, kept.outlier), (at, true));
    };
    is(&gone(ann, 0).await, &left, left_at);
    is(&gone(ann, left_at - 1).await, &left, left_at);
    is(&gone(ben, 0).await, &banned, banned_at);
    assert!(gone(ann, left_at).await.is_empty());
    // Who forgot it, who has no device, who could not be made to leave, another server's user.
    for user in [forgot, bridged, stuck, far, user_id!("@ben:here.test")] {
        assert!(gone(user, 0).await.is_empty(), "{user}");
    }
    // Nothing else of the room is to be found.
    assert!(!db.room_exists(room).await.unwrap());
    assert!(db.get_event(left.event_id()).await.unwrap().is_none());
    assert!(db.get_membership(room, ann).await.unwrap().is_none());
    let threads = db.thread_subscription_changes(ann, None, None, 10, false);
    let threads = threads.await.unwrap();
    let [thread] = &threads[..] else {
        panic!("{threads:?}");
    };
    assert_eq!(thread.room_id, other, "only of the room that is still here");

    // The room comes back and goes again: with Ann in it, nothing is kept; with a new leave, that.
    let group = open(db, room).await;
    write(db, group, &member(room, ann, ann, "join", 20)).await;
    db.purge_room(room).await.unwrap();
    assert!(gone(ann, 0).await.is_empty());
    is(&gone(ben, 0).await, &banned, banned_at);
    let group = open(db, room).await;
    let again = member(room, ann, ann, "leave", 31);
    let again_at = write(db, group, &again).await;
    db.purge_room(room).await.unwrap();
    is(&gone(ann, 0).await, &again, again_at);

    // Forgotten: once, by the user alone, and by no other room.
    assert!(!db.forget_gone_room(other, ann).await.unwrap());
    assert!(!db.forget_gone_room(room, forgot).await.unwrap());
    assert!(db.forget_gone_room(room, ann).await.unwrap());
    assert!(!db.forget_gone_room(room, ann).await.unwrap());
    assert!(gone(ann, 0).await.is_empty());
    assert_eq!(gone(ben, 0).await.len(), 1);

    // It goes with the account, and with time.
    db.deactivate_account(ben, false, &[]).await.unwrap();
    assert!(gone(ben, 0).await.is_empty());
    let now = now_ts();
    db.purge_room(other).await.unwrap();
    assert_eq!(db.prune_gone_rooms(now - 1000).await.unwrap(), 0);
    assert_eq!(gone(ann, 0).await.len(), 1);
    assert_eq!(db.prune_gone_rooms(now + 60_000).await.unwrap(), 1);
    assert!(gone(ann, 0).await.is_empty());

    for_services(db, bridged, far).await;
}

/// What application services that are behind have still to get, whoever left.
async fn for_services(db: &dyn Store, one: &UserId, two: &UserId) {
    let room = room_id!("!bridged:here.test");
    let group = open(db, room).await;
    let mut left = Vec::new();
    for (user, depth) in [(one, 1), (two, 3)] {
        write(db, group, &member(room, user, user, "join", depth)).await;
        let leave = member(room, user, user, "leave", depth + 1);
        left.push((write(db, group, &leave).await, leave));
    }
    let [(first, one), (second, two)] = &left[..] else {
        unreachable!()
    };
    let ids = [two.event_id().to_owned(), one.event_id().to_owned()];
    // The names of the services differ in letter case alone, and one has more than ASCII.
    db.keep_for_appservice("bridge", &ids).await.unwrap();
    db.keep_for_appservice("bridge", &ids).await.unwrap();
    db.keep_for_appservice("Bridge", &ids[1..]).await.unwrap();
    db.keep_for_appservice("br\u{fc}cke", &ids).await.unwrap();
    db.keep_for_appservice("nothing", &[]).await.unwrap();
    db.purge_room(room).await.unwrap();

    let kept = async |service: &str, after, upto, limit| {
        let kept = db.kept_for_appservice(service, after, upto, limit).await;
        kept.unwrap()
    };
    let positions = async |service: &str, after, upto, limit| -> Vec<i64> {
        let kept = kept(service, after, upto, limit).await;
        kept.iter().map(|e| e.stream_ordering).collect()
    };
    let all = kept("bridge", 0, i64::MAX, 10).await;
    assert_eq!(all.len(), 2);
    for (kept, (at, pdu)) in all.iter().zip(&left) {
        assert_eq!(
            (kept.stream_ordering, kept.pdu.event_id()),
            (*at, pdu.event_id())
        );
        assert_eq!(
            canonical::to_string(&kept.pdu.to_federation_json()),
            canonical::to_string(&pdu.to_federation_json())
        );
    }
    assert_eq!(positions("bridge", 0, i64::MAX, 1).await, [*first]);
    assert_eq!(positions("bridge", *first, i64::MAX, 10).await, [*second]);
    assert_eq!(positions("bridge", 0, *first, 10).await, [*first]);
    assert_eq!(positions("Bridge", 0, i64::MAX, 10).await, [*first]);
    assert_eq!(positions("br\u{fc}cke", 0, i64::MAX, 10).await.len(), 2);
    assert_eq!(positions("nothing", 0, i64::MAX, 10).await, [0; 0]);

    // A row goes once the service has had it. Of a service that is not there any more nobody
    // knows where it is: its rows go with time.
    db.set_appservice_position("bridge", *first).await.unwrap();
    assert_eq!(db.prune_gone_rooms(0).await.unwrap(), 1);
    assert_eq!(positions("bridge", 0, i64::MAX, 10).await, [*second]);
    assert_eq!(positions("Bridge", 0, i64::MAX, 10).await, [*first]);
    assert_eq!(db.prune_gone_rooms(now_ts() + 60_000).await.unwrap(), 4);
    for service in ["bridge", "Bridge", "br\u{fc}cke"] {
        assert_eq!(positions(service, 0, i64::MAX, 10).await, [0; 0]);
    }
}
