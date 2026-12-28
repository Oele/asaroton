//! A page between two positions has what lies between them, whether or not the far end is given,
//! in both directions, and nothing when the end comes before the beginning (tracker #689).
use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{Direction, EventState, PersistEvent, RoomInfo, Store, StoredEvent};
use ruma::{
    EventId, OwnedEventId, RoomId, RoomVersionId, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::json;

struct Sent<'a> {
    room: &'a RoomId,
    group: i64,
    to: Option<OwnedEventId>,
    backfilled: bool,
    soft_failed: bool,
}

async fn send(db: &dyn Store, body: &str, sent: Sent<'_>) -> (OwnedEventId, i64) {
    let mut content = json!({ "msgtype": "m.text", "body": body });
    if let Some(to) = sent.to {
        content["m.relates_to"] = json!({ "rel_type": "m.reference", "event_id": to });
    }
    let pdu = PduBuilder::new(
        user_id!("@ann:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(sent.room.to_owned())
    .content(&content)
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x68; 32], "pages").unwrap(),
        server_name!("example.org"),
    )
    .unwrap();
    let id = pdu.event_id().to_owned();
    let event = PersistEvent {
        pdu,
        state: EventState::Existing(sent.group),
        soft_failed: sent.soft_failed,
        backfilled: sent.backfilled,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    (id, db.persist_event(event).await.unwrap().stream_ordering)
}

/// `all` as a page of them is, by the plain rule. The far end belongs to it if `with_end`.
fn page(
    all: &[i64],
    from: Option<i64>,
    to: Option<i64>,
    direction: Direction,
    with_end: bool,
    limit: usize,
) -> Vec<i64> {
    let forwards = direction == Direction::Forwards;
    let before = |a: i64, b: i64| if forwards { a < b } else { a > b };
    let mut page: Vec<i64> = (all.iter().copied())
        .filter(|&at| from.is_none_or(|from| before(from, at)))
        .filter(|&at| to.is_none_or(|to| before(at, to) || (with_end && at == to)))
        .collect();
    page.sort_unstable();
    if !forwards {
        page.reverse();
    }
    page.truncate(limit);
    page
}

fn positions(events: &[StoredEvent]) -> Vec<i64> {
    events.iter().map(|e| e.stream_ordering).collect()
}

pub(crate) async fn check(db: &dyn Store) {
    let (room, other) = (
        room_id!("!pages:example.org"),
        room_id!("!Pages:example.org"),
    );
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
    let there = |to: Option<&OwnedEventId>| Sent {
        room,
        group: groups[0],
        to: to.cloned(),
        backfilled: false,
        soft_failed: false,
    };
    let (root, at) = send(db, "root", there(None)).await;
    let (mut all, mut direct, mut related) = (vec![at], Vec::new(), Vec::new());
    for n in 0..4 {
        let (id, at) = send(db, &format!("to the root {n}"), there(Some(&root))).await;
        all.push(at);
        direct.push(at);
        related.push(at);
        let elsewhere = Sent {
            room: other,
            group: groups[1],
            ..there(None)
        };
        send(db, &format!("elsewhere {n}"), elsewhere).await;
        let failed = Sent {
            soft_failed: true,
            ..there(Some(&root))
        };
        send(db, &format!("failed {n}"), failed).await;
        // What was said before, and to what relates to the root.
        let earlier = Sent {
            backfilled: true,
            ..there(Some(&id))
        };
        let (_, at) = send(db, &format!("earlier {n}"), earlier).await;
        all.push(at);
        related.push(at);
    }

    let mut ends = vec![None, Some(0)];
    ends.extend(all.iter().map(|&at| Some(at)));
    ends.extend([Some(i64::MIN + 1), Some(i64::MAX)]);
    for direction in [Direction::Forwards, Direction::Backwards] {
        for (&from, &to) in ends
            .iter()
            .flat_map(|from| ends.iter().map(move |to| (from, to)))
        {
            for limit in [2, 100] {
                let asked = (from, to, direction, limit);
                if let Some(from) = from {
                    let read = db.room_events_in_range(room, from, to, direction, limit);
                    let expected = page(&all, Some(from), to, direction, true, limit);
                    assert_eq!(positions(&read.await.unwrap()), expected, "{asked:?}");
                }
                for (recurse, all) in [(false, &direct), (true, &related)] {
                    let read = db
                        .relations(room, &root, None, None, recurse, from, to, direction, limit)
                        .await
                        .unwrap();
                    let expected = page(all, from, to, direction, true, limit);
                    assert_eq!(positions(&read), expected, "{recurse} {asked:?}");
                }
            }
        }
    }
    threads(db, room).await;
}

/// The newest come first, and neither end belongs to the page.
async fn threads(db: &dyn Store, room: &RoomId) {
    let (ann, ben) = (user_id!("@ann:example.org"), user_id!("@ben:example.org"));
    let (mut all, mut subscribed) = (Vec::new(), Vec::new());
    for n in 0..4 {
        let root = EventId::parse(format!("$thread{n}")).unwrap();
        let at = db.subscribe_thread(ann, room, &root, false).await.unwrap();
        all.push(at);
        subscribed.push(at);
        db.subscribe_thread(ben, room, &root, false).await.unwrap();
        let root = EventId::parse(format!("$left{n}")).unwrap();
        db.subscribe_thread(ann, room, &root, true).await.unwrap();
        all.push(db.unsubscribe_thread(ann, room, &root, 1).await.unwrap());
    }
    let mut ends = vec![None, Some(0), Some(i64::MAX)];
    ends.extend(all.iter().map(|&at| Some(at)));
    for (&above, &below) in ends.iter().flat_map(|a| ends.iter().map(move |b| (a, b))) {
        for (limit, only, all) in [(3, false, &all), (3, true, &subscribed), (99, false, &all)] {
            let read = db.thread_subscription_changes(ann, above, below, limit, only);
            let read: Vec<i64> = (read.await.unwrap().iter()).map(|t| t.stream_id).collect();
            let expected = page(all, below, above, Direction::Backwards, false, limit);
            assert_eq!(read, expected, "{above:?} {below:?} {limit} {only}");
        }
    }
}
