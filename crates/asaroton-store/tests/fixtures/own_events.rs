//! What this server owes the others: its events after a position of the stream, its sticky
//! events of a room among more of others, and what is queued when a room is removed, which takes
//! in no events after that. Every database has to say the same (tracker #564, #565, #571, #610).
use asaroton_core::{
    Pdu, SigningKey,
    builder::PduBuilder,
    canonical, room_version,
    sticky::{Sticky, StickyMarker},
};
use asaroton_store::{
    Error, EventState, KEPT_PDU, OutboxKind, PersistEvent, RoomInfo, Store, now_ts,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedUserId, RoomId, RoomVersionId, events::TimelineEventType,
    room_id, server_name,
};
use serde_json::json;

fn message(room: &RoomId, sender: &str, body: &str, now: i64) -> Pdu {
    PduBuilder::new(
        OwnedUserId::try_from(sender).unwrap(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({ "msgtype": "m.text", "body": body }))
    .unwrap()
    .origin_server_ts(MilliSecondsSinceUnixEpoch(now.try_into().unwrap()))
    .sticky(Sticky {
        marker: StickyMarker::Stable,
        duration_ms: 600_000,
    })
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x64; 32], "own").unwrap(),
        server_name!("here.test"),
    )
    .unwrap()
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (room_id!("!one:here.test"), room_id!("!two:here.test"));
    let (us, there) = (server_name!("here.test"), server_name!("there.test"));
    let now = now_ts();
    let mut groups = Vec::new();
    for id in [room, other] {
        let info = RoomInfo {
            room_id: id.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
        groups.push(db.create_state_group(id, None, &Vec::new()).await.unwrap());
    }
    let store = async |sender: &str, body: &str, soft_failed: bool| {
        let id = if body == "elsewhere" { other } else { room };
        let pdu = message(id, sender, body, now);
        let saved = db
            .persist_event(PersistEvent {
                pdu: pdu.clone(),
                state: EventState::Existing(groups[usize::from(id == other)]),
                soft_failed,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await
            .unwrap();
        (pdu, saved.stream_ordering)
    };
    let (_, first) = store("@ann:here.test", "first", false).await;
    // Servers whose names end or begin as ours does.
    store("@bob:there.test", "not ours", false).await;
    store("@bob:nowhere.test", "not ours", false).await;
    store("@bob:here.test:8448", "not ours", false).await;
    store("@bob:HERE.test", "not ours", false).await;
    store("@ann:here.test", "failed", true).await;
    store("@ben:here.test", "elsewhere", false).await;
    let (last, at) = store("@ben:here.test", "last", false).await;

    let bodies = |events: Vec<asaroton_store::StoredEvent>| -> Vec<String> {
        let body = |e: &asaroton_store::StoredEvent| {
            serde_json::from_str::<serde_json::Value>(e.pdu.content().get()).unwrap()["body"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        events.iter().map(body).collect()
    };
    let after = async |from, received_by, limit| {
        let events = db.events_of_server(us, from, received_by, limit).await;
        bodies(events.unwrap())
    };
    let later = now_ts() + 1;
    assert_eq!(
        after(0, later, 10).await,
        ["first", "failed", "elsewhere", "last"]
    );
    assert_eq!(after(first, later, 2).await, ["elsewhere", "last"]);
    assert_eq!(after(first, later, 10).await[0], "failed");
    assert_eq!(after(at, later, 10).await, [""; 0]);
    assert_eq!(after(0, now - 1, 10).await, [""; 0]);

    let sticky = async |server, limit| {
        let events = db.sticky_events_of_server(room, now, server, limit).await;
        bodies(events.unwrap())
    };
    assert_eq!(sticky(us, 10).await, ["first", "last"]);
    assert_eq!(sticky(us, 1).await, ["first"]);
    assert_eq!(sticky(there, 10).await, ["not ours"]);
    let expired = db
        .sticky_events_of_server(room, now + 600_001, us, 10)
        .await;
    assert!(expired.unwrap().is_empty());

    // The room goes: what is queued of it is kept in its row, whole. An event of another room is
    // still looked up when it is sent. (Rows that carry something come after those that do not.)
    let (elsewhere, _) = store("@ann:here.test", "elsewhere", false).await;
    let to = [there.to_owned()];
    db.enqueue_pdu(&to, last.event_id()).await.unwrap();
    db.enqueue_pdu(&to, elsewhere.event_id()).await.unwrap();
    let before = db.outbox_for(there, 10, 10, &[]).await.unwrap();
    db.purge_room(room).await.unwrap();
    db.purge_room(room).await.unwrap();
    let queued = db.outbox_for(there, 10, 10, &[]).await.unwrap();
    assert_eq!(queued.len(), 2);
    assert_eq!(queued[0], before[1]);
    assert_eq!(queued[1].id, before[0].id);
    let pdu = canonical::to_string(&last.to_federation_json());
    let kept = json!({ "edu_type": KEPT_PDU, "content": { "pdu": pdu } });
    assert_eq!(queued[1].kind, OutboxKind::Edu(kept));
    assert!(db.get_event(last.event_id()).await.unwrap().is_none());

    // What another server says of the room after that is not stored.
    let late = PersistEvent {
        pdu: message(room, "@bob:there.test", "late", now),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    let refused = db.persist_event(late.clone()).await;
    assert!(matches!(refused, Err(Error::NotFound("room"))));
    let refused = db.persist_events(vec![late]).await;
    assert!(matches!(refused, Err(Error::NotFound("room"))));
}
