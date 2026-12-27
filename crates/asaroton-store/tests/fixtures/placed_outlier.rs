//! A state event that is known before it has a place in its room, and gets one after others came
//! in. What finds events by a relation or a word has it at that place, on every database
//! (tracker #597).
use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    Direction, EventState, PersistEvent, RoomInfo, SearchFilter, SearchMode, SearchQuery, Store,
    StoredEvent,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomVersionId, UInt, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::{Value, json};

pub(crate) async fn check(db: &dyn Store) {
    let room = room_id!("!placed:here.test");
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V11,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let group = (db.create_state_group(room, None, &Vec::new()).await).unwrap();
    let store = async |kind: TimelineEventType, content: Value, state: EventState| {
        let is_name = kind == TimelineEventType::RoomName;
        let mut builder = PduBuilder::new(user_id!("@a:here.test").to_owned(), kind)
            .room_id(room.to_owned())
            .origin_server_ts(MilliSecondsSinceUnixEpoch(UInt::from(1u32)))
            .content(&content)
            .unwrap();
        if is_name {
            builder = builder.state_key("");
        }
        let rules = room_version::rules(&RoomVersionId::V11).unwrap();
        let key = SigningKey::from_seed(&[97; 32], "placed").unwrap();
        let event = PersistEvent {
            pdu: (builder.build(&rules, &key, server_name!("here.test"))).unwrap(),
            state,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        db.persist_event(event).await.unwrap()
    };
    let in_room = || EventState::Existing(group);
    let root = json!({ "msgtype": "m.text", "body": "the first" });
    let root = store(TimelineEventType::RoomMessage, root, in_room()).await;
    let about = json!({ "rel_type": "m.reference", "event_id": root.event_id });
    let name = json!({ "name": "walrus", "m.relates_to": about });
    let message = json!({ "msgtype": "m.text", "body": "walrus", "m.relates_to": about });

    let early = store(
        TimelineEventType::RoomName,
        name.clone(),
        EventState::Outlier,
    )
    .await;
    let message = store(TimelineEventType::RoomMessage, message, in_room()).await;
    let placed = store(TimelineEventType::RoomName, name, in_room()).await;
    assert_eq!(placed.event_id, early.event_id);
    assert!(placed.stream_ordering > message.stream_ordering);

    let newest_first = [placed.event_id, message.event_id];
    let ids = |events: Vec<StoredEvent>| -> Vec<_> {
        (events.iter().map(|ev| ev.event_id().to_owned())).collect()
    };
    let back = Direction::Backwards;
    let related = db.relations(
        room,
        &root.event_id,
        None,
        None,
        false,
        None,
        None,
        back,
        10,
    );
    assert_eq!(ids(related.await.unwrap()), newest_first);
    let query = SearchQuery {
        term: "walrus",
        mode: SearchMode::Word,
        min_length: 3,
        order_recent: true,
        offset: 0,
        limit: 10,
        filter: &SearchFilter::default(),
    };
    let (hits, _) = (db.search_events(&[room.to_owned()], &query).await).unwrap();
    let hits = hits.into_iter().map(|hit| hit.event).collect();
    assert_eq!(ids(hits), newest_first);
}
