//! What counts for whether a participant may be in a call, and for whether an `OpenID` token proves
//! anything: the same answers from every database, whatever changed since they were given out.
use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, EventState, NewUser, PersistEvent, RoomInfo, RtcParticipant, RtcStanding,
    SignOut, Store,
};
use ruma::{
    RoomId, RoomVersionId, UserId, device_id, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::json;

async fn open(db: &dyn Store, room: &RoomId) -> i64 {
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let group = db.create_state_group(room, None, &Vec::new()).await;
    group.unwrap()
}

async fn member(db: &dyn Store, room: &RoomId, group: i64, user: &UserId, membership: &str) {
    let pdu = PduBuilder::new(user.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.to_owned())
        .state_key(user.as_str())
        .content(&json!({ "membership": membership }))
        .unwrap()
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::from_seed(&[0x63; 32], "calls").unwrap(),
            server_name!("here.test"),
        )
        .unwrap();
    let (kind, key) = pdu.state_tuple().unwrap();
    let delta = CurrentStateDelta {
        upsert: vec![((kind, key.to_owned()), pdu.event_id().to_owned())],
        ..CurrentStateDelta::default()
    };
    let event = PersistEvent {
        pdu,
        state: EventState::Existing(group),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: Some(delta),
        forward_extremities: None,
    };
    db.persist_event(event).await.unwrap();
}

fn participant(identity: &str, user: &UserId, room: &RoomId) -> RtcParticipant {
    RtcParticipant {
        lk_room: "Call".into(),
        lk_identity: identity.into(),
        user_id: user.to_owned(),
        device_id: None,
        room_id: room.to_owned(),
        issued_ts: 7,
    }
}

/// Cas has a phone and a tablet, and is in calls with both.
async fn devices(db: &dyn Store, room: &RoomId, group: i64) {
    let (cas, far) = (user_id!("@cas:here.test"), user_id!("@cas:there.test"));
    db.create_user(NewUser {
        user_id: cas.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    let (phone, tablet) = (device_id!("PHONE"), device_id!("Phone"));
    for device in [phone, tablet] {
        db.create_device(cas, device, None).await.unwrap();
    }
    for user in [cas, far] {
        member(db, room, group, user, "join").await;
    }
    let of = |identity: &str, device: Option<&ruma::DeviceId>| RtcParticipant {
        lk_room: "devices".into(),
        device_id: device.map(ToOwned::to_owned),
        ..participant(identity, cas, room)
    };
    let not_known = RtcParticipant {
        user_id: far.to_owned(),
        ..of("not known", None)
    };
    for p in [
        &of("phone", Some(phone)),
        &of("tablet", Some(tablet)),
        &of("before", None),
        &of("never there", Some(device_id!("OTHER"))),
        &not_known,
    ] {
        db.add_rtc_participant(p).await.unwrap();
    }
    for (token, device) in [("t1", Some(phone)), ("t2", Some(tablet)), ("t3", None)] {
        (db.add_openid_token(token, cas, device, None, 50).await).unwrap();
    }
    let gone = async || {
        let all = ["phone", "tablet", "before", "never there", "not known"];
        let mut found = db.rtc_standings("devices", &all).await.unwrap();
        assert_eq!(found.len(), all.len());
        assert!(found.iter().all(|s| s.is_joined && !s.is_deactivated));
        found.retain(|s| s.is_device_gone);
        let mut found: Vec<_> = found
            .into_iter()
            .map(|s| s.participant.lk_identity)
            .collect();
        found.sort();
        found
    };
    let token_of = async |token: &str| {
        let owner = db.openid_token_owner(token, 49).await.unwrap();
        owner.map(|owner| (owner.user_id, owner.device_id))
    };
    assert_eq!(gone().await, ["never there"]);
    assert_eq!(
        token_of("t1").await,
        Some((cas.to_owned(), Some(phone.to_owned())))
    );
    assert_eq!(token_of("t3").await, Some((cas.to_owned(), None)));

    // Those of which the device is not known count as those of the first that goes.
    db.delete_devices(cas, &[phone.to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(gone().await, ["never there", "phone"]);
    assert_eq!(token_of("t1").await, None);
    assert_eq!(db.attribute_rtc_participants(cas, phone).await.unwrap(), 1);
    assert_eq!(gone().await, ["before", "never there", "phone"]);
    assert_eq!(db.attribute_rtc_participants(cas, tablet).await.unwrap(), 0);
    let mut theirs = db.rtc_participants_of(cas).await.unwrap();
    theirs.sort_by(|a, b| a.lk_identity.cmp(&b.lk_identity));
    assert_eq!(
        theirs,
        [
            of("before", Some(phone)),
            of("never there", Some(device_id!("OTHER"))),
            of("phone", Some(phone)),
            of("tablet", Some(tablet)),
        ]
    );
    assert_eq!(db.rtc_participants_of(far).await.unwrap(), [not_known]);
    let mut here = db.rtc_participants_in(room).await.unwrap();
    here.retain(|p| p.lk_room == "devices");
    assert_eq!(here.len(), 5);

    // To renew a record changes nothing else of it, and makes none.
    let renewed = ["before", "tablet", "nobody"];
    db.renew_rtc_participants("devices", &renewed, 8)
        .await
        .unwrap();
    db.renew_rtc_participants("Devices", &["phone"], 8)
        .await
        .unwrap();
    db.renew_rtc_participants("devices", &[], 8).await.unwrap();
    theirs.retain(|p| renewed.contains(&p.lk_identity.as_str()));
    for p in &mut theirs {
        p.issued_ts = 8;
    }
    let mut now = db.rtc_participants_of(cas).await.unwrap();
    assert_eq!(now.len(), 4);
    now.retain(|p| p.issued_ts != 7);
    now.sort_by(|a, b| a.lk_identity.cmp(&b.lk_identity));
    assert_eq!(now, theirs);

    // Another token for the same participant, asked for by a device that is there.
    db.add_rtc_participant(&of("phone", Some(tablet)))
        .await
        .unwrap();
    assert_eq!(gone().await, ["before", "never there"]);
    db.sign_out(cas, &SignOut::default(), &[]).await.unwrap();
    assert_eq!(gone().await, ["before", "never there", "phone", "tablet"]);
    assert_eq!(token_of("t2").await, None);
    assert!(token_of("t3").await.is_some());
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (room_id!("!call:here.test"), room_id!("!Call:here.test"));
    let (ann, ben) = (user_id!("@ann:here.test"), user_id!("@ben:here.test"));
    let far = user_id!("@ann:there.test");
    for user in [ann, ben] {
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
    }
    let (group, group_of_other) = (open(db, room).await, open(db, other).await);
    for user in [ann, ben, far] {
        member(db, room, group, user, "join").await;
    }
    member(db, other, group_of_other, ann, "join").await;
    let issued = [
        participant("ann", ann, room),
        participant("Ann", ann, other),
        participant("ben", ben, room),
        participant("far", far, room),
    ];
    for p in &issued {
        db.add_rtc_participant(p).await.unwrap();
    }
    let elsewhere = RtcParticipant {
        lk_room: "call".into(),
        ..issued[0].clone()
    };
    db.add_rtc_participant(&elsewhere).await.unwrap();

    let standings = async |lk_room: &str, identities: &[&str]| {
        let mut found = db.rtc_standings(lk_room, identities).await.unwrap();
        found.sort_by(|a, b| a.participant.lk_identity.cmp(&b.participant.lk_identity));
        found
    };
    let one = async |identity: &str| {
        let mut found = standings("Call", &[identity]).await;
        assert_eq!(found.len(), 1, "{identity}");
        found.remove(0)
    };
    let good = |p: &RtcParticipant| RtcStanding {
        participant: p.clone(),
        is_device_gone: false,
        is_joined: true,
        is_deactivated: false,
        is_locked: false,
        is_suspended: false,
        is_shadow_banned: false,
    };
    let [of_ann, of_ann_there, of_ben, of_far] = &issued;
    assert_eq!(standings("Call", &[]).await, []);
    assert_eq!(standings("Call", &["nobody", "BEN", "an", ""]).await, []);
    assert_eq!(standings("nowhere", &["ann"]).await, []);
    assert_eq!(standings("call", &["ann", "ben"]).await, [good(&elsewhere)]);
    assert_eq!(
        standings("Call", &["far", "ann", "nobody", "Ann", "ben"]).await,
        [good(of_ann_there), good(of_ann), good(of_ben), good(of_far)]
    );

    // Each of what bars somebody, and of nobody else.
    db.set_locked(ann, true).await.unwrap();
    let locked = RtcStanding {
        is_locked: true,
        ..good(of_ann)
    };
    assert_eq!(one("ann").await, locked);
    db.set_locked(ann, false).await.unwrap();
    db.set_suspended(ann, true).await.unwrap();
    let suspended = RtcStanding {
        is_suspended: true,
        ..good(of_ann)
    };
    assert_eq!(one("ann").await, suspended);
    db.set_suspended(ann, false).await.unwrap();
    db.set_shadow_ban(ann, true).await.unwrap();
    let shadow_banned = RtcStanding {
        is_shadow_banned: true,
        ..good(of_ann)
    };
    assert_eq!(one("ann").await, shadow_banned);
    db.set_shadow_ban(ann, false).await.unwrap();
    assert_eq!(one("ann").await, good(of_ann));

    let away = |p: &RtcParticipant| RtcStanding {
        is_joined: false,
        ..good(p)
    };
    for membership in ["leave", "ban", "invite", "knock"] {
        member(db, room, group, ann, membership).await;
        assert_eq!(one("ann").await, away(of_ann), "{membership}");
    }
    member(db, room, group, far, "leave").await;
    assert_eq!(one("far").await, away(of_far));
    assert_eq!(one("Ann").await, good(of_ann_there));

    devices(db, room, group).await;

    for (token, user) in [("of ann", ann), ("of ben", ben), ("Of ben", ben)] {
        (db.add_openid_token(token, user, None, None, 50).await).unwrap();
    }
    db.deactivate_account(ben, false, &[]).await.unwrap();
    let deactivated = RtcStanding {
        is_deactivated: true,
        ..good(of_ben)
    };
    assert_eq!(one("ben").await, deactivated);
    let mut valid = Vec::new();
    for token in ["of ann", "of ben", "Of ben"] {
        valid.push(db.openid_token_owner(token, 49).await.unwrap().is_some());
    }
    assert_eq!(valid, [true, false, false]);

    // A room that is being removed has no members, however much of it is there still.
    db.remove_room(other).await.unwrap();
    assert_eq!(one("Ann").await, away(of_ann_there));
}
