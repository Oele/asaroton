//! Events that a room holds back: how many soft-failed sticky ones wait there, and how those that
//! were rejected are read, with the state before them. Every database has to say the same.
use asaroton_core::{
    Pdu, SigningKey,
    builder::PduBuilder,
    canonical, redaction, room_version,
    sticky::{Sticky, StickyMarker},
};
use asaroton_store::{EventState, PersistEvent, RoomInfo, Store, now_ts};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId, RoomVersionId, UserId,
    events::TimelineEventType, room_id,
};
use serde_json::json;

fn message(room: &RoomId, sender: &str, body: &str, sticky: bool) -> Pdu {
    let sender = UserId::parse(sender).unwrap();
    let server = sender.server_name().to_owned();
    let builder = PduBuilder::new(sender, TimelineEventType::RoomMessage)
        .room_id(room.to_owned())
        .origin_server_ts(MilliSecondsSinceUnixEpoch(now_ts().try_into().unwrap()))
        .content(&json!({ "msgtype": "m.text", "body": body }))
        .unwrap();
    let marker = Sticky {
        marker: StickyMarker::Stable,
        duration_ms: 600_000,
    };
    let builder = if sticky {
        builder.sticky(marker)
    } else {
        builder
    };
    builder
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::from_seed(&[0x68; 32], "held").unwrap(),
            &server,
        )
        .unwrap()
}

async fn room(db: &dyn Store, id: &RoomId) -> i64 {
    let info = RoomInfo {
        room_id: id.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    db.create_state_group(id, None, &vec![]).await.unwrap()
}

fn placed(pdu: Pdu, group: i64, soft_failed: bool, backfilled: bool) -> PersistEvent {
    PersistEvent {
        pdu,
        state: EventState::Existing(group),
        soft_failed,
        backfilled,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

pub(crate) async fn check(db: &dyn Store) {
    soft_failed_sticky(db).await;
    rejected(db).await;
    before_a_rejected_one(db).await;
}

/// 50 of a sender and 200 of a room, shared out over the servers.
async fn soft_failed_sticky(db: &dyn Store) {
    let (busy, other) = (room_id!("!busy:here.test"), room_id!("!other:here.test"));
    let (group, elsewhere) = (room(db, busy).await, room(db, other).await);
    let send = async |sender: &str, count: usize, soft_failed| -> Vec<OwnedEventId> {
        let kind = if soft_failed { "waiting" } else { "accepted" };
        let event = |n| message(busy, sender, &format!("{kind} {n}"), true);
        let events = (0..count).map(|n| placed(event(n), group, soft_failed, false));
        let stored = db.persist_events(events.collect()).await.unwrap();
        stored.into_iter().map(|event| event.event_id).collect()
    };
    let waiting = async || {
        let ids = db.soft_failed_sticky_ids(busy, now_ts()).await;
        ids.unwrap()
    };

    let accepted = send("@one:many.test", 3, false).await;
    let first = message(other, "@one:many.test", "in another room", true);
    let first = placed(first, elsewhere, true, false);
    let first = db.persist_event(first).await.unwrap().event_id;
    let quiet = send("@someone:quiet.test", 1, true).await;
    let one = send("@one:many.test", 55, true).await;
    assert_eq!(waiting().await, [&quiet[..], &one[5..]].concat());

    let mut many = one;
    for user in ["two", "three", "four", "five", "six"] {
        many.extend(send(&format!("@{user}:many.test"), 50, true).await);
    }
    let newest = &many[many.len() - 199..];
    assert_eq!(waiting().await, [&quiet[..], newest].concat());

    // Under more names it is still no more in all, and each name has its newest.
    let second = send("@one:second.test", 50, true).await;
    let third = send("@one:third.test", 50, true).await;
    let newest = &many[many.len() - 99..];
    let left = [&quiet[..], newest, &second, &third].concat();
    assert_eq!(left.len(), 200);
    assert_eq!(waiting().await, left);

    // Nothing of this touches what was accepted, or another room.
    let sticky = db.sticky_events(busy, now_ts(), 0, i64::MAX, 100).await;
    let sticky: Vec<_> = sticky.unwrap().into_iter().map(|e| e.pdu).collect();
    let ids: Vec<_> = sticky.iter().map(Pdu::event_id).collect();
    assert_eq!(ids, accepted);
    assert_eq!(
        db.soft_failed_sticky_ids(other, now_ts()).await.unwrap(),
        [first]
    );
}

async fn rejected(db: &dyn Store) {
    let here = room_id!("!rejected:here.test");
    let group = room(db, here).await;
    let event = |body: &str| message(here, "@one:many.test", body, false);
    let pdus: Vec<Pdu> = ["short", "é, longer", "third", "fourth"].map(event).into();
    let events = pdus.iter().enumerate();
    // The last is history that was fetched later.
    let events = events.map(|(n, pdu)| placed(pdu.with_rejected(true), group, false, n == 3));
    let stored = db.persist_events(events.collect()).await.unwrap();
    db.persist_event(placed(event("accepted"), group, false, false))
        .await
        .unwrap();
    let ids: Vec<_> = stored.iter().map(|event| event.event_id.clone()).collect();
    let found = async |since, after, limit| {
        let ids = db.rejected_timeline_ids(here, since, after, limit).await;
        ids.unwrap()
    };
    assert_eq!(found(0, 0, 10).await, ids[..3]);
    assert_eq!(found(0, 0, 2).await, ids[..2]);
    assert_eq!(found(0, stored[0].stream_ordering, 10).await, ids[1..3]);
    let all = [&ids[3..], &ids[..3]].concat();
    assert_eq!(found(0, i64::MIN, 10).await, all);
    assert_eq!(
        found(now_ts() + 60_000, 0, 10).await,
        Vec::<OwnedEventId>::new()
    );

    // The size is in bytes. What is kept of an event from before its redaction counts: here `{}`.
    let size = |pdu: &Pdu| i64::try_from(canonical::to_string(pdu.raw()).len()).unwrap();
    let rules = room_version::rules(&RoomVersionId::V11).unwrap();
    let redacted = redaction::redact_pdu(&pdus[2], &rules, None).unwrap();
    db.redact_event(&ids[2], &redacted).await.unwrap();
    let mut sizes: Vec<_> = pdus.iter().map(size).collect();
    sizes[2] = size(&redacted) + 2;
    let unknown = OwnedEventId::try_from("$unknown").unwrap();
    let mut asked = ids.clone();
    asked.push(unknown);
    let mut told = db.event_sizes(&asked).await.unwrap();
    told.sort_by_key(|(id, _)| ids.iter().position(|known| known == id));
    let expected: Vec<_> = ids.into_iter().zip(sizes).collect();
    assert_eq!(told, expected);
    assert_eq!(
        db.event_sizes(&[]).await.unwrap(),
        Vec::<(OwnedEventId, i64)>::new()
    );
}

/// A rejected state event is stored with the state before it, others with a group of their own.
async fn before_a_rejected_one(db: &dyn Store) {
    let here = room_id!("!states:here.test");
    let first = room(db, here).await;
    let second = db.create_state_group(here, Some(first), &vec![]).await;
    let second = second.unwrap();
    let topic = |topic: &str| {
        let sender = UserId::parse("@one:many.test").unwrap();
        let server = sender.server_name().to_owned();
        PduBuilder::new(sender, TimelineEventType::RoomTopic)
            .room_id(here.to_owned())
            .state_key("")
            .content(&json!({ "topic": topic }))
            .unwrap()
            .build(
                &room_version::rules(&RoomVersionId::V11).unwrap(),
                &SigningKey::from_seed(&[0x68; 32], "held").unwrap(),
                &server,
            )
            .unwrap()
    };
    let text = |body| message(here, "@one:many.test", body, false);
    for (pdu, before) in [
        (topic("accepted"), first),
        (topic("rejected").with_rejected(true), second),
        (text("accepted"), second),
        (text("rejected").with_rejected(true), second),
    ] {
        let event = placed(pdu, second, false, false);
        let id = db.persist_event(event).await.unwrap().event_id;
        assert_eq!(db.state_group_before(&id).await.unwrap(), Some(before));
    }
}
