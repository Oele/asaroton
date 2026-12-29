//! Where branches come together, what differs between them gives the same as their whole states.
//! A build for tests works it out both ways each time (see `parted`); here it gets a lot to compare.

use std::{collections::HashSet, sync::atomic::Ordering};

use asaroton_core::{Pdu, state::StateMap};
use asaroton_store::StoredEvent;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::IndexedRandom};
use ruma::{
    OwnedEventId, OwnedUserId, RoomVersionId, UserId,
    api::client::room::create_room::v3::RoomPreset, user_id,
};
use serde_json::{Value, json};

use super::{
    After, Outcome,
    beyond_gap_tests::{JOIN_RULES, MEMBER, Room, gap, is},
};
use crate::{around::Before, join::resident_tests::create_room};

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

const TOPIC: &str = "m.room.topic";

type Written<'a> = (&'a UserId, &'a str, &'a str);

/// A room to which some state came late.
struct Late {
    room: Room,
    version: RoomVersionId,
    /// The state after the events that are missing here, with what came late.
    there: StateMap,
}

impl Late {
    /// A new public room of alice with a topic, a moderator of the other server, and one more
    /// member.
    async fn next_room(&mut self, moderator: &UserId, member: &UserId) {
        let room = &mut self.room;
        let (services, version) = (&room.fed.services, self.version.clone());
        room.id = create_room(services, &room.alice, version, RoomPreset::PublicChat).await;
        room.alice_sets(TOPIC, json!({ "topic": "first" })).await;
        self.moderator_has(moderator, 50).await;
        for user in [moderator, member] {
            let join = (user, MEMBER, user.as_str());
            self.now(join, &is("join")).await;
        }
        self.there = self.room.state().await;
    }

    async fn moderator_has(&mut self, moderator: &UserId, power: i64) {
        let levels = self.room.holds(LEVELS, "").await.unwrap();
        let mut levels = self.room.content(&levels).await;
        levels["users"][moderator.as_str()] = json!(power);
        self.room.alice_sets(LEVELS, levels).await;
    }

    async fn alice_closes(&mut self) {
        let rule = json!({ "join_rule": "invite" });
        self.room.alice_sets(JOIN_RULES, rule).await;
    }

    /// Something that happened in the gap.
    async fn missed(&mut self, (sender, kind, key): Written<'_>, content: &Value) -> Pdu {
        let place = (sender, kind, Some(key));
        let event = self.room.event(place, content, gap(), &self.there);
        self.room.in_gap(event.clone(), &mut self.there).await;
        event
    }

    /// Something that came since.
    async fn now(&mut self, (sender, kind, key): Written<'_>, content: &Value) {
        self.room.does(sender, kind, key, content).await;
    }

    /// The one event that no other builds on yet.
    async fn last(&self) -> StoredEvent {
        let store = &self.room.fed.services.store;
        let tips = store.forward_extremities(&self.room.id).await.unwrap();
        assert_eq!(tips.len(), 1);
        store.get_event(&tips[0]).await.unwrap().unwrap()
    }

    /// Whether the state of the room gets these, now that they come: `all` of them, or none.
    async fn gets(&self, late: &[&Pdu], all: bool, what: &str) {
        let Room { fed, id, rules, .. } = &self.room;
        let state = Before::Group(self.last().await.state_group.unwrap());
        let late: Vec<Pdu> = late.iter().copied().cloned().collect();
        let hold = fed.late_that_hold(id, rules, &state, &late).await.unwrap();
        let hold: Vec<_> = hold.iter().map(Pdu::event_id).collect();
        let mut wanted: Vec<_> = late.iter().map(Pdu::event_id).collect();
        wanted.retain(|_| all);
        assert_eq!(hold, wanted, "{what}, in version {}", self.version);
    }
}

/// What came late against what the room has by then, which had not seen it.
async fn what_came_late(version: RoomVersionId, pool: sqlx::PgPool) {
    let (bob, mal, new) = (
        user_id!("@bob:remote.test"),
        user_id!("@mal:remote.test"),
        user_id!("@new:remote.test"),
    );
    // There nothing is replaced.
    let replaces = version != RoomVersionId::V1;
    // There an event is judged by what it cites, also where that was replaced since.
    let of_version_12 = version == RoomVersionId::V12;
    let mut late = Late {
        room: Room::of_version(version.clone(), pool, RoomPreset::PublicChat).await,
        version,
        there: StateMap::new(),
    };
    let own = |user: &'static UserId| (user, MEMBER, user.as_str());
    let to_mal = (bob, MEMBER, mal.as_str());

    late.next_room(bob, mal).await;
    let ban = late.missed(to_mal, &is("ban")).await;
    let state = late.room.state().await;
    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let last = late.last().await.pdu;
    let place = (mal, "m.room.message", None);
    let said = late.room.event(place, &hello, last.event_id(), &state);
    let outcome = late.room.after_gap(&said, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let what = "a ban of somebody who only talked since";
    late.gets(&[&ban], replaces, what).await;

    late.next_room(bob, mal).await;
    let ban = late.missed(to_mal, &is("ban")).await;
    // Who takes it back knows it.
    let last = late.last().await.pdu;
    let place = (bob, MEMBER, Some(mal.as_str()));
    let back = late
        .room
        .event(place, &is("leave"), last.event_id(), &late.there);
    let outcome = late.room.after_gap(&back, &late.there).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    late.now(own(mal), &is("join")).await;
    let what = "a ban that was taken back since";
    late.gets(&[&ban], false, what).await;

    late.next_room(bob, mal).await;
    late.alice_closes().await;
    late.there = late.room.state().await;
    let kick = late.missed(to_mal, &is("leave")).await;
    late.now(own(mal), &is("leave")).await;
    late.now(to_mal, &is("invite")).await;
    late.now(own(mal), &is("join")).await;
    let what = "a leave of somebody who came back on an invitation";
    late.gets(&[&kick], false, what).await;

    late.next_room(bob, mal).await;
    late.alice_closes().await;
    late.there = late.room.state().await;
    let kick = late.missed(to_mal, &is("leave")).await;
    let renamed = json!({ "membership": "join", "displayname": "mal" });
    late.now(own(mal), &renamed).await;
    let what = "a leave of somebody who joined once more without one";
    late.gets(&[&kick], replaces, what).await;

    late.next_room(bob, mal).await;
    let kick = late.missed(to_mal, &is("leave")).await;
    late.now(own(mal), &is("leave")).await;
    late.now(own(mal), &is("join")).await;
    let what = "a leave of somebody who came back to a public room";
    late.gets(&[&kick], false, what).await;

    late.next_room(bob, mal).await;
    let topic = json!({ "topic": "in the gap" });
    let topic = late.missed((bob, TOPIC, ""), &topic).await;
    let what = "a topic that is newer than the one that is there";
    late.gets(&[&topic], replaces, what).await;
    let since = json!({ "topic": "since" });
    late.room.alice_sets(TOPIC, since).await;
    late.gets(&[&topic], false, "a topic that is older").await;

    late.next_room(bob, mal).await;
    let topic = json!({ "topic": "in the gap" });
    let topic = late.missed((bob, TOPIC, ""), &topic).await;
    let ban = late.missed(to_mal, &is("ban")).await;
    late.moderator_has(bob, 0).await;
    let both = [&topic, &ban];
    let what = "what somebody did who lost their power since";
    late.gets(&both, of_version_12, what).await;

    late.next_room(bob, mal).await;
    let join = late.missed(own(new), &is("join")).await;
    late.gets(&[&join], true, "a join").await;
    late.alice_closes().await;
    let what = "a join in a room that was closed since";
    late.gets(&[&join], !replaces || of_version_12, what).await;

    late.next_room(bob, mal).await;
    late.now(to_mal, &is("ban")).await;
    let ban = late.room.holds(MEMBER, mal.as_str()).await.unwrap();
    let ban = late.room.fed.services.store.get_event(&ban).await;
    let ban = ban.unwrap().unwrap().pdu;
    late.gets(&[&ban], false, "what is there already").await;
}

/// There the last branch counts, whatever it has.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_came_late_in_version_1(pool: sqlx::PgPool) {
    what_came_late(RoomVersionId::V1, pool).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_came_late_in_version_10(pool: sqlx::PgPool) {
    what_came_late(RoomVersionId::V10, pool).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_came_late_in_version_12(pool: sqlx::PgPool) {
    what_came_late(RoomVersionId::V12, pool).await;
}
