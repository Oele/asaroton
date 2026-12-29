//! An event can be held as values or as text. Its row says the same in either case, to the byte, and
//! so does what is sent of it: on every database.
use asaroton_core::{SigningKey, builder::PduBuilder, canonical, room_version};
use asaroton_store::{EventState, OutboxKind, PersistEvent, RoomInfo, Store};
use ruma::{RoomVersionId, events::TimelineEventType, room_id, server_name, user_id};
use serde_json::json;

pub(crate) async fn check(db: &dyn Store) {
    let (room, there) = (room_id!("!forms:here.test"), server_name!("there.test"));
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let group = (db.create_state_group(room, None, &Vec::new()).await).unwrap();
    let mut rows = Vec::new();
    for (number, as_text) in [(1, false), (2, true)] {
        let content = json!({
            "msgtype": "m.text",
            "body": format!("{number} \"\\/\u{8}\n\u{1f}\u{7f}\0 é日本語\u{2028}🎉"),
            "test.limits": [9_007_199_254_740_991_i64, -9_007_199_254_740_991_i64, 0],
            "test.\"é\\": { "": [{}, [], null, true] },
        });
        let unsigned = canonical::from_json_value(json!({ "age": 5 })).unwrap();
        let sender = user_id!("@a:here.test").to_owned();
        let pdu = PduBuilder::new(sender, TimelineEventType::RoomMessage)
            .room_id(room.to_owned())
            .content(&content)
            .unwrap()
            .unsigned(unsigned)
            .build(
                &room_version::rules(&RoomVersionId::V11).unwrap(),
                &SigningKey::from_seed(&[0x74; 32], "forms").unwrap(),
                server_name!("here.test"),
            )
            .unwrap();
        let mut signed = pdu.raw().clone();
        assert!(signed.remove("unsigned").is_some());
        let row = canonical::to_string(&signed);
        let held = if as_text {
            pdu.held_as_text().unwrap()
        } else {
            pdu
        };
        let event = PersistEvent {
            pdu: held.clone(),
            state: EventState::Existing(group),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        db.persist_event(event).await.unwrap();
        let read = db.get_event(held.event_id()).await.unwrap().unwrap().pdu;
        assert_eq!(read.text(), row);
        assert_eq!(read.content().get(), held.content().get());
        db.enqueue_pdu(&[there.to_owned()], held.event_id())
            .await
            .unwrap();
        rows.push(row);
    }
    // What is queued of a room that goes is the text of its rows.
    db.purge_room(room).await.unwrap();
    let queued = db.outbox_for(there, 10, 10, &[]).await.unwrap();
    let sent = queued.iter().map(|entry| match &entry.kind {
        OutboxKind::Edu(edu) => edu["content"]["pdu"].as_str().unwrap().to_owned(),
        OutboxKind::Pdu(id) => panic!("{id} is still looked up"),
    });
    assert_eq!(sent.collect::<Vec<_>>(), rows);
}
