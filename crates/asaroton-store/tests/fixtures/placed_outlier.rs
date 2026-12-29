//! A state event that is known before it has a place in its room, and gets one after others came
//! in. What finds events by a relation or a word has it at that place, on every database
//! (tracker #597); a word does not find it before that (tracker #767).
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
    let write = async |kind: TimelineEventType, content: Value, state, rejected| {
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
        let pdu = (builder.build(&rules, &key, server_name!("here.test"))).unwrap();
        let event = PersistEvent {
            pdu: pdu.with_rejected(rejected),
            state,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        db.persist_event(event).await.unwrap()
    };
    let store = async |kind, content, state| write(kind, content, state, false).await;
    let in_room = || EventState::Existing(group);
    let root = json!({ "msgtype": "m.text", "body": "the first" });
    let root = store(TimelineEventType::RoomMessage, root, in_room()).await;
    let about = json!({ "rel_type": "m.reference", "event_id": root.event_id });
    let name = json!({ "name": "walrus", "m.relates_to": about });
    let message = json!({ "msgtype": "m.text", "body": "walrus", "m.relates_to": about });

    let outlier = async || {
        let kind = TimelineEventType::RoomName;
        store(kind, name.clone(), EventState::Outlier).await
    };
    let early = outlier().await;
    assert!(early.written);
    assert!(!outlier().await.written);
    let query = SearchQuery {
        term: "walrus",
        mode: SearchMode::Word,
        min_length: 3,
        order_recent: true,
        offset: 0,
        limit: 10,
        counted: true,
        filter: &SearchFilter::default(),
    };
    let rooms = [room.to_owned()];
    let (hits, count) = db.search_events(&rooms, &query).await.unwrap();
    assert_eq!((hits.len(), count), (0, 0));
    let message = store(TimelineEventType::RoomMessage, message, in_room()).await;
    let placed = store(TimelineEventType::RoomName, name.clone(), in_room()).await;
    assert_eq!(placed.event_id, early.event_id);
    assert!(placed.stream_ordering > message.stream_ordering);
    assert!(placed.written);
    // It keeps its place from then on.
    let again = store(TimelineEventType::RoomName, name.clone(), in_room()).await;
    assert_eq!(again.stream_ordering, placed.stream_ordering);
    assert!(!again.written);

    // An event that is stored as rejected, and is accepted after all.
    let late = async |rejected| {
        let content = json!({ "msgtype": "m.text", "body": "judged twice" });
        write(TimelineEventType::RoomMessage, content, in_room(), rejected).await
    };
    let refused = late(true).await;
    assert!(refused.written);
    assert!(!late(true).await.written);
    let accepted = late(false).await;
    assert!(accepted.written);
    assert!(accepted.stream_ordering > refused.stream_ordering);
    assert_eq!(accepted.state_group, Some(group));
    for rejected in [false, true] {
        let again = late(rejected).await;
        assert!(!again.written);
        assert_eq!(again.stream_ordering, accepted.stream_ordering);
    }
    // An accepted outlier that fails when it is to be placed: nothing is written.
    let cited = async |state, rejected| {
        let content = json!({ "msgtype": "m.text", "body": "only cited" });
        write(TimelineEventType::RoomMessage, content, state, rejected).await
    };
    assert!(cited(EventState::Outlier, false).await.written);
    let failed = cited(in_room(), true).await;
    assert!(!failed.written);
    assert_eq!(failed.state_group, None);

    // Events that are accepted where they are: whether they have a place yet is told.
    for (state, placed) in [(in_room(), true), (EventState::Outlier, false)] {
        let content = json!({ "msgtype": "m.text", "body": format!("placed: {placed}") });
        let refused = write(TimelineEventType::RoomMessage, content, state, true).await;
        let refused = [refused.event_id];
        let accepted = db.clear_rejected(&refused).await.unwrap();
        assert_eq!(accepted, (1, placed));
        let accepted = db.clear_rejected(&refused).await.unwrap();
        assert_eq!(accepted, (0, false));
    }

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
    let (hits, count) = db.search_events(&rooms, &query).await.unwrap();
    assert_eq!(count, 2);
    let hits = hits.into_iter().map(|hit| hit.event).collect();
    assert_eq!(ids(hits), newest_first);
    let found = db.search_event_ids(&rooms, &query).await.unwrap();
    assert_eq!(found, newest_first);
    let (offset, limit) = (1, 1);
    let second = SearchQuery {
        offset,
        limit,
        ..query
    };
    let found = db.search_event_ids(&rooms, &second).await.unwrap();
    assert_eq!(found, newest_first[1..]);
    let offset = 2;
    let none = SearchQuery { offset, ..second };
    let found = db.search_event_ids(&rooms, &none).await.unwrap();
    assert_eq!(found, newest_first[offset..]);
}
