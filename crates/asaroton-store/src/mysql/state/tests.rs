use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use crate::{
    CurrentStateDelta, EventState, PersistEvent, RoomInfo, StateDelta, StateStore,
    mysql::MySqlStore,
};

fn delta(pdu: &Pdu) -> StateDelta {
    let (ty, key) = pdu.state_tuple().unwrap();
    vec![((ty, key.to_owned()), pdu.event_id().to_owned())]
}

async fn append(
    store: &MySqlStore,
    key: &SigningKey,
    parent: Option<(&Pdu, i64)>,
    state_key: &str,
    time: u32,
) -> (Pdu, i64) {
    let alice = user_id!("@alice:example.org");
    let (ty, content) = if parent.is_some() {
        (
            TimelineEventType::from("org.example.state"),
            json!({"revision":time}),
        )
    } else {
        (
            TimelineEventType::RoomCreate,
            json!({"creator":alice, "room_version":"10"}),
        )
    };
    let pdu = PduBuilder::new(alice.to_owned(), ty)
        .room_id(room_id!("!state:example.org").to_owned())
        .state_key(state_key)
        .prev_events(parent.iter().map(|(p, _)| p.event_id().to_owned()))
        .content(&content)
        .unwrap()
        .origin_server_ts(MilliSecondsSinceUnixEpoch(time.into()))
        .depth(time.into())
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            key,
            server_name!("example.org"),
        )
        .unwrap();
    let stored = store
        .persist_timeline_event(&PersistEvent {
            pdu: pdu.clone(),
            state: EventState::New {
                prev: parent.map(|(_, g)| g),
                delta: delta(&pdu),
            },
            current_state_delta: Some(CurrentStateDelta {
                upsert: delta(&pdu),
                remove: Vec::new(),
                left: vec![],
            }),
            forward_extremities: None,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
        })
        .await
        .unwrap();
    (pdu, stored.state_group.unwrap())
}

async fn create_room(store: &MySqlStore, room: &RoomId) {
    assert!(
        store
            .create_room(RoomInfo {
                room_id: room.to_owned(),
                creator: Some(user_id!("@alice:example.org").to_owned()),
                room_version: RoomVersionId::V10,
                created_ts: 1,
                is_public: false,
            })
            .await
            .unwrap()
    );
}

async fn check_pdus(store: &MySqlStore, room: &RoomId, create: &EventId, first: &Pdu, last: &Pdu) {
    let all = store.current_state_pdus(room).await.unwrap();
    assert_eq!(
        all.iter()
            .map(crate::StoredEvent::event_id)
            .collect::<Vec<_>>(),
        [create, first.event_id(), last.event_id()]
    );
    let (ty, key) = first.state_tuple().unwrap();
    let typed = store.current_state_pdus_of_type(room, &ty).await.unwrap();
    assert_eq!(
        typed
            .iter()
            .map(crate::StoredEvent::event_id)
            .collect::<Vec<_>>(),
        [first.event_id(), last.event_id()]
    );
    let filter = [
        (ty.clone(), key.to_owned()),
        (ty, key.trim_end().to_owned()),
    ];
    let pdus = store.current_state_pdus_for(room, &filter).await.unwrap();
    assert_eq!(pdus.len(), 1);
    assert_eq!(pdus[0].event_id(), first.event_id());
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_state_test"]
async fn deep_branches_and_exact_state_keys() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    assert_eq!((db.as_str(), tables), ("asaroton_state_test", 0));
    raw.close().await.unwrap();

    let store = MySqlStore::connect(&url, 1).await.unwrap();
    let room = room_id!("!state:example.org");
    let other_room = room_id!("!other:example.org");
    create_room(&store, room).await;
    create_room(&store, other_room).await;
    let key = SigningKey::from_seed(&[0x43; 32], "state").unwrap();
    let (create, root) = append(&store, &key, None, "", 1).await;
    let prefix = "雪".repeat(1100);
    let lower = format!("{prefix}a");
    let upper = format!("{prefix}A ");
    let (old, from_old) = append(&store, &key, Some((&create, root)), &lower, 2).await;
    let (sibling, from_sibling) = append(&store, &key, Some((&old, from_old)), &upper, 3).await;
    let mut head = from_sibling;
    for _ in 0..1001 {
        head = store
            .create_state_group(room, Some(head), &Vec::new())
            .await
            .unwrap();
    }
    let (latest, tip) = append(&store, &key, Some((&sibling, head)), &lower, 4).await;
    store.close().await;

    let store = MySqlStore::connect(&url, 1).await.unwrap();
    assert_eq!(
        store.state_group_before(create.event_id()).await.unwrap(),
        None
    );
    assert_eq!(
        store.state_group_before(latest.event_id()).await.unwrap(),
        Some(head)
    );
    // Further back than one statement goes, and by the exact key.
    let asked = [&create, &old, &sibling, &latest].map(|pdu| pdu.event_id().to_owned());
    assert_eq!(
        store.replaced_state(&asked).await.unwrap(),
        std::collections::HashMap::from([(
            latest.event_id().to_owned(),
            old.event_id().to_owned()
        )])
    );
    let ty = StateEventType::from("org.example.state");
    let wanted = [(ty.clone(), lower.clone()), (ty.clone(), upper.clone())];
    let inherited = store.state_at_group_filtered(head, &wanted).await.unwrap();
    assert_eq!(inherited.len(), 2);
    assert_eq!(inherited[0].event_id, sibling.event_id());
    assert_eq!(inherited[1].event_id, old.event_id());
    let latest_state = store.state_at_group(tip).await.unwrap();
    assert_eq!(latest_state.len(), 3);
    assert_eq!(latest_state[2].event_id, latest.event_id());
    assert_eq!(store.current_state(room).await.unwrap(), latest_state);
    assert_eq!(
        store
            .current_state_event(room, &ty, &lower)
            .await
            .unwrap()
            .as_deref(),
        Some(latest.event_id())
    );
    assert_eq!(
        store
            .current_state_event(room, &ty, upper.trim_end())
            .await
            .unwrap(),
        None
    );
    check_pdus(&store, room, create.event_id(), &sibling, &latest).await;

    // A group cannot inherit from a different room or import a different room's event.
    assert!(
        store
            .create_state_group(other_room, Some(root), &Vec::new())
            .await
            .is_err()
    );
    assert!(
        store
            .create_state_group(other_room, None, &delta(&create))
            .await
            .is_err()
    );
    let mut change = CurrentStateDelta {
        upsert: delta(&old),
        remove: vec![(ty.clone(), upper.clone())],
        left: vec![],
    };
    change.upsert[0].0.0 = StateEventType::RoomTopic;
    assert!(
        store
            .apply_current_state_delta(room, &change)
            .await
            .is_err()
    );
    assert_eq!(store.current_state(room).await.unwrap(), latest_state);
    change.upsert = delta(&old);
    change.upsert.extend(delta(&sibling)); // Removal wins even when the tuple is also upserted.
    store
        .apply_current_state_delta(room, &change)
        .await
        .unwrap();
    assert_eq!(
        store.current_state_event(room, &ty, &upper).await.unwrap(),
        None
    );
    assert_eq!(
        store
            .current_state_event(room, &ty, &lower)
            .await
            .unwrap()
            .as_deref(),
        Some(old.event_id())
    );
    assert_eq!(store.state_at_group(tip).await.unwrap(), latest_state);
    store.close().await;
}

#[path = "../../../tests/fixtures/whole_state.rs"]
mod whole_state;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_whole_state_test"]
async fn a_whole_state_is_stored_as_it_was_row_by_row() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let store = MySqlStore::connect(&url, 2).await.unwrap();
    whole_state::check(&store).await;
    store.close().await;
}

#[path = "../../../tests/fixtures/branches.rs"]
mod branches;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_branches_test"]
async fn how_branches_differ_is_what_their_whole_states_have() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let store = MySqlStore::connect(&url, 2).await.unwrap();
    branches::check(&store).await;
    store.close().await;
}
