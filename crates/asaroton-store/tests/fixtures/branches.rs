//! How the states of groups differ is told as their whole states have it, on every database
//! (tracker #653).
use std::collections::HashMap;

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{CurrentStateEntry, EventState, PersistEvent, RoomInfo, StateGroupId, Store};
use ruma::{
    OwnedEventId, RoomVersionId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::json;

type State = HashMap<(StateEventType, String), OwnedEventId>;

async fn whole(db: &dyn Store, group: StateGroupId) -> State {
    let entries = db.state_at_group(group).await.unwrap().into_iter();
    entries
        .map(|e| ((e.event_type, e.state_key), e.event_id))
        .collect()
}

/// Whether they were found to meet.
async fn compare(db: &dyn Store, asked: &[StateGroupId]) -> bool {
    let Some(branches) = db.branches(asked).await.unwrap() else {
        return false;
    };
    assert_eq!(branches.changed.len(), asked.len());
    let meet = whole(db, branches.meet).await;
    for (group, changed) in asked.iter().zip(branches.changed) {
        let mut state = meet.clone();
        state.extend(changed);
        assert_eq!(state, whole(db, *group).await, "{group} of {asked:?}");
    }
    true
}

pub(crate) async fn check(db: &dyn Store) {
    let room = room_id!("!branches:example.org");
    let info = RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: None,
        is_public: false,
        created_ts: 1,
    };
    assert!(db.create_room(info).await.unwrap());
    let key = SigningKey::from_seed(&[0x6a; 32], "branches").unwrap();
    let mut events = Vec::new();
    let mut message = None;
    for n in 0..61 {
        // Some of one key, some whose keys differ in case only.
        let state_key = ["", "a", "A", "é", "@ann:example.org"][n % 5];
        let mut pdu = PduBuilder::new(
            user_id!("@ann:example.org").to_owned(),
            TimelineEventType::from(format!("org.example.{}", n % 4)),
        )
        .room_id(room.to_owned())
        .content(&json!({ "n": n }))
        .unwrap();
        if n < 60 {
            pdu = pdu.state_key(state_key);
        }
        let pdu = (pdu.build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &key,
            server_name!("example.org"),
        ))
        .unwrap();
        match pdu.state_tuple() {
            Some((ty, key)) => events.push(((ty, key.to_owned()), pdu.event_id().to_owned())),
            None => message = Some(pdu.event_id().to_owned()),
        }
        let event = PersistEvent {
            pdu,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        db.persist_event(event).await.unwrap();
    }
    let message = message.unwrap();

    // The same numbers each time, from a simple generator.
    let mut seed = 13_u64;
    let mut below = |n: usize| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        usize::try_from(seed >> 33).unwrap() % n
    };
    let mut groups: Vec<StateGroupId> = Vec::new();
    for n in 0..150_usize {
        let before = match below(15) {
            _ if n == 0 => None,
            0 => Some(below(n)),
            1 if n > 100 => None,
            _ => Some(n - 1 - below(n.min(3))),
        };
        let delta = (0..below(4)).map(|_| events[below(events.len())].clone());
        let delta = delta.collect();
        let before = before.map(|n| groups[n]);
        groups.push(db.create_state_group(room, before, &delta).await.unwrap());
    }
    // Of each group what was set last, and some keys by themselves.
    let mut keys: Vec<_> = events.iter().map(|(key, _)| key.clone()).collect();
    keys.push((StateEventType::from("org.example.none"), String::new()));
    for group in groups.iter().step_by(7) {
        let state = whole(db, *group).await;
        for entry in db.last_set(*group).await.unwrap() {
            let key = (entry.event_type, entry.state_key);
            assert_eq!(state.get(&key), Some(&entry.event_id), "{group}");
        }
        for keys in [&keys[3..5], &keys[..]] {
            let near = db.state_near(*group, keys).await.unwrap().unwrap();
            let there = db.state_at_group_filtered(*group, keys).await.unwrap();
            let set = |entries: Vec<CurrentStateEntry>| -> State {
                let entries = entries.into_iter();
                let entries = entries.map(|e| ((e.event_type, e.state_key), e.event_id));
                entries.collect()
            };
            assert_eq!(near.len(), there.len());
            assert_eq!(set(near), set(there), "{group}");
        }
    }
    let mut ids: Vec<OwnedEventId> = events.iter().map(|(_, id)| id.clone()).collect();
    ids.push(message.clone());
    ids.push("$none".try_into().unwrap());
    let places = db.places_of(&ids).await.unwrap();
    assert_eq!(places.len(), events.len());
    for entry in places {
        let there = ((entry.event_type, entry.state_key), entry.event_id);
        assert!(events.contains(&there), "{there:?}");
    }

    let mut met = 0;
    for _ in 0..80 {
        let asked: Vec<_> = (0..2 + below(4)).map(|_| groups[below(150)]).collect();
        met += usize::from(compare(db, &asked).await);
    }
    assert!((20..80).contains(&met), "{met}");
    assert!(db.branches(&[]).await.unwrap().is_none());
    assert!(compare(db, &groups[..1]).await);

    // Further back than one statement goes.
    let mut far = [groups[0], groups[0]];
    for n in 0..1300_usize {
        let way = usize::from(n % 3 == 0);
        let delta = vec![events[n % 60].clone()];
        let group = db.create_state_group(room, Some(far[way]), &delta).await;
        far[way] = group.unwrap();
    }
    assert!(compare(db, &far).await);
    assert!(compare(db, &[far[1], groups[0], far[0]]).await);

    // A group that is not there has no state, and nothing in common with others.
    assert_eq!(db.branches(&[far[0], 1 << 40]).await.unwrap(), None);
}
