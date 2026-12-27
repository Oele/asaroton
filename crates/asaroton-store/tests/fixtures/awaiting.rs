//! The list of events that are to be looked at again: no room holds up the others, one server
//! fills no more than its share, and what is purged is off the list. Every database has to say
//! the same.
use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{EventState, OldHistory, PersistEvent, RoomInfo, Store};
use ruma::{
    OwnedEventId, RoomId, RoomVersionId, events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::json;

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
    let id = |name: &str| OwnedEventId::try_from(format!("${name}")).unwrap();
    let listed = async |limit| -> Vec<OwnedEventId> {
        let due = db.events_awaiting_auth_due(100, limit).await.unwrap();
        due.into_iter().map(|row| row.event_id).collect()
    };
    let stored = message(busy, "set aside");
    db.persist_event(PersistEvent {
        pdu: stored.clone(),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    })
    .await
    .unwrap();
    let stored = stored.event_id().to_owned();
    let mut rows = vec![(stored.clone(), busy, far, 1)];
    rows.extend((2..8).map(|at| (id(&format!("far{at}")), busy, far, at)));
    rows.push((id("other"), busy, other, 8));
    rows.push((id("quiet"), quiet, far, 9));
    rows.push((id("later"), quiet, far, 10));
    for (event, room, origin, at) in &rows {
        db.await_auth(event, room, origin, *at, 50).await.unwrap();
    }
    assert_eq!(listed(3).await, [stored.clone(), id("quiet"), id("far2")]);
    assert_eq!(listed(100).await.len(), rows.len());
    assert_eq!(listed(100).await[3], id("later"));

    // The newest of that server stay, and what is stored or came from another one.
    db.limit_awaiting_auth(busy, far, 6).await.unwrap();
    assert_eq!(listed(100).await.len(), rows.len());
    db.limit_awaiting_auth(busy, far, 2).await.unwrap();
    let left = [
        stored,
        id("quiet"),
        id("far6"),
        id("later"),
        id("far7"),
        id("other"),
    ];
    assert_eq!(listed(100).await, left);

    assert_eq!(
        db.purge_history(busy, &OldHistory::before(i64::MAX))
            .await
            .unwrap(),
        1
    );
    let left = ["far6", "quiet", "far7", "later", "other"].map(id);
    assert_eq!(listed(100).await, left);
    db.purge_room(busy).await.unwrap();
    assert_eq!(listed(100).await, ["quiet", "later"].map(id));
}
