//! A read receipt only goes forward, by the place that its event has here, whichever device or
//! server sends one last (tracker #584).
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{EventState, PersistEvent, Receipt, RoomInfo, Store};
use ruma::{
    EventId, RoomId, RoomVersionId, UserId, event_id, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::json;

fn message(room: &RoomId, sender: &UserId, depth: u32) -> Pdu {
    PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room.to_owned())
        .content(&json!({ "body": "read" }))
        .unwrap()
        .depth(depth.into())
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &SigningKey::from_seed(&[0x53; 32], "receipts").unwrap(),
            server_name!("example.org"),
        )
        .unwrap()
}

pub(crate) async fn check(db: &dyn Store) {
    let room = room_id!("!read:example.org");
    let elsewhere = room_id!("!elsewhere:example.org");
    let alice = user_id!("@alice:example.org");
    let mut places = Vec::new();
    for (room, depths) in [(room, 1..=3), (elsewhere, 4..=4)] {
        let info = RoomInfo {
            room_id: room.to_owned(),
            room_version: RoomVersionId::V10,
            creator: Some(alice.to_owned()),
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
        let none = Vec::new();
        let group = db.create_state_group(room, None, &none).await.unwrap();
        for depth in depths {
            let pdu = message(room, alice, depth);
            places.push(pdu.event_id().to_owned());
            let event = PersistEvent {
                pdu,
                state: EventState::Existing(group),
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            };
            db.persist_event(event).await.unwrap();
        }
    }
    let [first, second, third, foreign] = &places[..] else {
        panic!("four events");
    };
    let outlier = message(room, alice, 5);
    let event = PersistEvent {
        pdu: outlier.clone(),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    db.persist_event(event).await.unwrap();

    let receipt = |kind: &str, thread: Option<&str>, event: &EventId| Receipt {
        room_id: room.to_owned(),
        user_id: alice.to_owned(),
        receipt_type: kind.to_owned(),
        thread_id: thread.map(str::to_owned),
        event_id: event.to_owned(),
        data: json!({ "ts": 1 }),
        stream_id: 0,
    };
    let read = |kind: &'static str, thread: Option<&'static str>| async move {
        let all = db.user_receipts(room, alice).await.unwrap();
        let mut of_kind = all
            .into_iter()
            .filter(|r| r.receipt_type == kind && r.thread_id.as_deref() == thread);
        of_kind.next().map(|r| r.event_id)
    };

    // Forward, and not back: not to an older event, and nothing is told of the same one.
    let mut at = db.stream_positions().await.unwrap().receipts;
    for (event, forward) in [
        (second, true),
        (first, false),
        (second, false),
        (third, true),
        (first, false),
    ] {
        let stored = db.set_receipt(receipt("m.read", None, event)).await;
        let stored = stored.unwrap();
        assert_eq!(stored.is_some(), forward, "{event}");
        assert!(stored.is_none_or(|new| new > at));
        at = stored.unwrap_or(at);
        assert_eq!(db.max_receipt_stream_id().await.unwrap(), at);
    }
    assert_eq!(read("m.read", None).await.as_ref(), Some(third));

    // Each type and each thread is on its own.
    for (kind, thread) in [
        ("m.read.private", None),
        ("m.read", Some("main")),
        ("m.read", Some("$thread")),
    ] {
        let own = receipt(kind, thread, first);
        assert!(db.set_receipt(own).await.unwrap().is_some());
        assert_eq!(read(kind, thread).await.as_ref(), Some(first));
    }
    assert_eq!(read("m.read", None).await.as_ref(), Some(third));

    // Of an event that has no place in this room, it is not known what comes later.
    for unknown in [event_id!("$unknown"), foreign, outlier.event_id()] {
        for event in [unknown, first] {
            let last = receipt("m.read", None, event);
            assert!(db.set_receipt(last).await.unwrap().is_some(), "{event}");
        }
        assert_eq!(read("m.read", None).await.as_ref(), Some(first));
    }

    // Two devices at once.
    for round in 0..10 {
        let kind = format!("round {round}");
        let (one, other) = tokio::join!(
            db.set_receipt(receipt(&kind, None, first)),
            db.set_receipt(receipt(&kind, None, third)),
        );
        one.unwrap();
        assert!(other.unwrap().is_some());
        let all = db.user_receipts(room, alice).await.unwrap();
        let last = all.iter().find(|r| r.receipt_type == kind).unwrap();
        assert_eq!(&last.event_id, third);
    }
}
