//! Where branches come together, what differs between them gives the same as their whole states.
//! A build for tests works it out both ways each time (see `parted`); here it gets a lot to compare.

use std::{collections::HashSet, sync::atomic::Ordering};

use asaroton_core::state::StateMap;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::IndexedRandom};
use ruma::{
    OwnedEventId, OwnedUserId, RoomVersionId, api::client::room::create_room::v3::RoomPreset,
};
use serde_json::{Value, json};

use super::{
    After, Outcome,
    beyond_gap_tests::{MEMBER, Room, is},
};

const LEVELS: &str = "m.room.power_levels";

impl Room {
    async fn content(&self, id: &OwnedEventId) -> Value {
        let event = self.fed.services.store.get_event(id).await;
        event.unwrap().unwrap().pdu.content_as().unwrap()
    }

    /// The state after these events, where the branches that they are on come together.
    async fn state_after(&self, events: &[OwnedEventId]) -> StateMap {
        let mut afters = Vec::new();
        for event in events {
            let stored = self.fed.services.store.get_event(event).await;
            let group = stored.unwrap().unwrap().state_group;
            afters.push(After::Group(group.unwrap()));
        }
        let met = self.fed.state_where_meet(&self.id, afters, &self.rules);
        let (before, _) = met.await.unwrap();
        let place = self.fed.services.state_place_for_event(&self.id);
        let place = place.await.unwrap();
        let state = self.fed.whole_state(&place, &self.id, &before);
        state.await.unwrap()
    }
}

/// Users of another server do this and that, after any of the latest events.
async fn many_branches(version: RoomVersionId, pool: sqlx::PgPool) {
    let mut rng = StdRng::seed_from_u64(3);
    let last_counts = version == RoomVersionId::V1;
    let mut room = Room::of_version(version, pool, RoomPreset::PublicChat).await;
    let users: Vec<OwnedUserId> = (0..9)
        .map(|n| OwnedUserId::try_from(format!("@u{n}:remote.test")).unwrap())
        .collect();
    let levels = room.holds(LEVELS, "").await.unwrap();
    let mut levels = room.content(&levels).await;
    levels["users"][users[0].as_str()] = json!(99);
    levels["users"][users[1].as_str()] = json!(50);
    room.alice_sets(LEVELS, levels).await;
    for user in &users[..4] {
        room.does(user, MEMBER, user.as_str(), &is("join")).await;
    }

    let store = std::sync::Arc::clone(&room.fed.services.store);
    let mut events = store.forward_extremities(&room.id).await.unwrap();
    let mut outcomes = [0; 3];
    let mut joins: HashSet<OwnedEventId> = HashSet::new();
    for step in 0..160 {
        // An event in which branches meet has a state of its own, which goes back to no other.
        let many = if rng.random_ratio(1, 20) {
            rng.random_range(2..=5)
        } else {
            1
        };
        let latest = &events[events.len().saturating_sub(4)..];
        let prevs: Vec<OwnedEventId> = latest.choose_multiple(&mut rng, many).cloned().collect();
        let state = room.state_after(&prevs).await;
        if last_counts {
            let last = prevs.last().unwrap();
            let alone = room.state_after(std::slice::from_ref(last)).await;
            assert_eq!(state, alone);
            let twice = [last.clone(), latest[0].clone(), last.clone()];
            assert_eq!(room.state_after(&twice).await, alone);
        }
        let joined = |user: &&OwnedUserId| {
            let place = (MEMBER.into(), user.to_string());
            state.get(&place).is_some_and(|id| joins.contains(id))
        };
        let joined: Vec<&OwnedUserId> = users.iter().filter(joined).collect();
        let anybody = users.choose(&mut rng).unwrap();
        let one = (joined.choose(&mut rng).copied())
            .filter(|_| rng.random_bool(0.9))
            .unwrap_or(anybody);
        let other = users.choose(&mut rng).unwrap();
        // Mostly somebody who may do it.
        let power = &users[usize::from(rng.random_bool(0.3))];
        let (sender, kind, key, content) = match rng.random_range(0..12) {
            0..3 => (anybody, MEMBER, Some(anybody.as_str()), is("join")),
            3 if rng.random_bool(0.5) => (one, MEMBER, Some(one.as_str()), is("leave")),
            4 => (power, MEMBER, Some(other.as_str()), is("invite")),
            5 => {
                let kick = json!({ "membership": "leave", "reason": "kick" });
                (power, MEMBER, Some(other.as_str()), kick)
            }
            6 => (power, MEMBER, Some(other.as_str()), is("ban")),
            7 => {
                let place = (LEVELS.into(), String::new());
                let mut levels = room.content(&state[&place]).await;
                levels["users"][other.as_str()] = json!([0, 25, 50, 99][rng.random_range(0..4)]);
                levels["ban"] = json!([25, 50, 75][rng.random_range(0..3)]);
                (power, LEVELS, Some(""), levels)
            }
            8 => {
                let rule = ["public", "invite", "knock"][rng.random_range(0..3)];
                let rule = json!({ "join_rule": rule });
                (power, "m.room.join_rules", Some(""), rule)
            }
            9 => {
                let topic = json!({ "topic": step.to_string() });
                (power, "m.room.topic", Some(""), topic)
            }
            _ => {
                let hello = json!({ "msgtype": "m.text", "body": "hello" });
                (one, "m.room.message", None, hello)
            }
        };
        let event = room.event_after((sender, kind, key), &content, &prevs, &state);
        let outcome = match room.after_gap(&event, &state).await {
            Outcome::Accepted => 0,
            Outcome::SoftFailed => 1,
            Outcome::Rejected(_) => 2,
            Outcome::AlreadyKnown => panic!("it is new"),
        };
        outcomes[outcome] += 1;
        if kind == MEMBER && content["membership"] == "join" {
            joins.insert(event.event_id().to_owned());
        }
        events.push(event.event_id().to_owned());
    }
    let known = &room.fed.known_states;
    let resolved = known.by_differences.load(Ordering::Relaxed);
    let next = known.next_by_differences.load(Ordering::Relaxed);
    // It says nothing when hardly any was told by differences.
    assert!(resolved >= 30 && next >= 25, "{resolved} {next}");
    let [accepted, soft_failed, rejected] = outcomes;
    assert!(accepted >= 20 && rejected >= 20, "{outcomes:?}");
    // Where the last branch counts, the room mostly has the state that is before the next event.
    assert!(soft_failed >= 20 || last_counts, "{outcomes:?}");
}

/// There the state of the last branch counts, and it is the event's own.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn many_branches_of_version_1(pool: sqlx::PgPool) {
    many_branches(RoomVersionId::V1, pool).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn many_branches_of_version_10(pool: sqlx::PgPool) {
    many_branches(RoomVersionId::V10, pool).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn many_branches_of_version_11(pool: sqlx::PgPool) {
    many_branches(RoomVersionId::V11, pool).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn many_branches_of_version_12(pool: sqlx::PgPool) {
    many_branches(RoomVersionId::V12, pool).await;
}
