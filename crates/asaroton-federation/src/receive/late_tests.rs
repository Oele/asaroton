//! What was left out of the state after a gap comes into the room with an event of ours.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use asaroton_core::Pdu;
use asaroton_store::{EventState, PersistEvent};
use ruma::{
    OwnedEventId, UserId, api::client::room::create_room::v3::RoomPreset, events::StateEventType,
    user_id,
};
use serde_json::json;

use super::{
    MOST_JUDGED_AGAIN, Outcome,
    beyond_gap_tests::{MEMBER, Room, gap, is},
};
use crate::{around::state_map, join::resident_tests::Remote, left_out::LeftOutEvent};

/// A public room after a gap, with a moderator and a member of the other server. Returns what came
/// first after the gap.
async fn after_gap(pool: sqlx::PgPool, bob: &UserId, mal: &UserId) -> (Room, OwnedEventId) {
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let levels = json!({ "users": { room.alice.as_str(): 100, bob.as_str(): 50 } });
    room.alice_sets("m.room.power_levels", levels).await;
    for user in [bob, mal] {
        (room.does(user, MEMBER, user.as_str(), &is("join"))).await;
    }
    let state = room.state().await;
    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let first = room.event((bob, "m.room.message", None), &hello, gap(), &state);
    let outcome = room.after_gap(&first, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    (room, first.event_id().to_owned())
}

impl Room {
    /// These could not be checked, as the servers of their senders did not answer.
    async fn lacks(&self, first: &OwnedEventId, events: &[&Pdu]) {
        let events: HashMap<_, _> = (events.iter())
            .map(|event| {
                let silent = vec![event.sender().server_name().to_owned()];
                let left_out = LeftOutEvent::new(event, true, silent);
                (event.event_id().to_owned(), left_out)
            })
            .collect();
        let kept = (self.fed).keep_left_out_of_gap(&self.id, first, &self.remote.name, events);
        kept.await.unwrap();
        assert!(self.fed.knows_left_out(&self.id, first));
        assert_eq!(self.listed().await, std::slice::from_ref(first));
    }

    async fn listed(&self) -> Vec<OwnedEventId> {
        let store = &self.fed.services.store;
        store.set_aside_ids(&self.id).await.unwrap()
    }

    async fn tips(&self) -> Vec<OwnedEventId> {
        let store = &self.fed.services.store;
        store.forward_extremities(&self.id).await.unwrap()
    }

    /// A user of another server joins during the gap.
    async fn joined_in_gap(&mut self, user: &UserId) -> Pdu {
        let theirs = Remote::new(&self.fed.services, user.server_name().as_str()).await;
        let state = self.state().await;
        let ours = std::mem::replace(&mut self.remote, theirs);
        let place = (user, MEMBER, Some(user.as_str()));
        let join = self.event(place, &is("join"), gap(), &state);
        self.remote = ours;
        join
    }

    /// Waits until nothing of it is left out any more.
    async fn has_all(&self, first: &OwnedEventId) {
        for _ in 0..500 {
            if !self.fed.knows_left_out(&self.id, first) && self.listed().await.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("something is still left out");
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_late_ban_comes_in(pool: sqlx::PgPool) {
    let (bob, mal) = (user_id!("@bob:remote.test"), user_id!("@mal:remote.test"));
    let (mut room, first) = after_gap(pool, bob, mal).await;
    let state = room.state().await;
    let ban = room.event((bob, MEMBER, Some(mal.as_str())), &is("ban"), gap(), &state);
    room.lacks(&first, &[&ban]).await;
    room.fed.heard_from(&room.id, bob.server_name());
    room.has_all(&first).await;
    let id = ban.event_id().to_owned();
    assert_eq!(room.holds(MEMBER, mal.as_str()).await, Some(id));
    // An event of ours carries it, and ties up what came after the gap.
    let tips = room.tips().await;
    let tip = room.fed.services.store.get_event(&tips[0]).await;
    assert_eq!(
        (tips.len(), tip.unwrap().unwrap().pdu.sender()),
        (1, &*room.alice)
    );

    // The next time the room has it already, and nothing is sent.
    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let state = room.state().await;
    let next = room.event((bob, "m.room.message", None), &hello, &tips[0], &state);
    let outcome = room.after_gap(&next, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let next = next.event_id().to_owned();
    room.fed.late_state.clear();
    room.lacks(&next, &[&ban]).await;
    room.fed.heard_from(&room.id, bob.server_name());
    room.has_all(&next).await;
    assert_eq!(room.tips().await, [next]);
}

/// However many servers begin to answer, one after another.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn there_is_a_pause_between_our_events(pool: sqlx::PgPool) {
    let (bob, mal) = (user_id!("@bob:remote.test"), user_id!("@mal:remote.test"));
    let (one, two) = (user_id!("@one:one.test"), user_id!("@two:two.test"));
    let (mut room, first) = after_gap(pool, bob, mal).await;
    let joins = [room.joined_in_gap(one).await, room.joined_in_gap(two).await];
    room.lacks(&first, &[&joins[0], &joins[1]]).await;
    room.fed.heard_from(&room.id, one.server_name());
    let came = async || room.holds(MEMBER, one.as_str()).await.is_some();
    for _ in 0..500 {
        if came().await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(came().await);
    let tips = room.tips().await;
    room.fed.heard_from(&room.id, two.server_name());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(room.tips().await, tips);
    assert_eq!(room.holds(MEMBER, two.as_str()).await, None);
    // It waits for its time.
    assert!(room.fed.knows_left_out(&room.id, &first));
    assert_eq!(room.listed().await, [first]);
}

/// Who came in with what was left out wrote something that waited for it, and has no state here. To
/// take in what comes after that, what came late is looked at, and then the states of the branches:
/// each of the two takes a place for whole states, and there is one.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_event_after_one_that_waited_is_taken_in(pool: sqlx::PgPool) {
    let (bob, mal) = (user_id!("@bob:remote.test"), user_id!("@mal:remote.test"));
    let one = user_id!("@one:one.test");
    let (mut room, first) = after_gap(pool, bob, mal).await;
    let join = room.joined_in_gap(one).await;
    room.lacks(&first, &[&join]).await;
    room.fed.heard_from(&room.id, one.server_name());
    room.has_all(&first).await;

    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let state = room.state().await;
    let waited = room.event((one, "m.room.message", None), &hello, &first, &state);
    let next = room.event(
        (bob, "m.room.message", None),
        &hello,
        waited.event_id(),
        &state,
    );
    room.set_aside(waited).await;
    let taken = tokio::time::timeout(Duration::from_secs(20), room.after_gap(&next, &state));
    let outcome = taken.await.expect("it waits for itself");
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    // The state after it has who came in.
    let store = &room.fed.services.store;
    let next = store.get_event(next.event_id()).await.unwrap().unwrap();
    let after = store.state_at_group(next.state_group.unwrap()).await;
    let after = state_map(after.unwrap());
    let place = (StateEventType::RoomMember, one.to_string());
    assert_eq!(after.get(&place).map(|id| &**id), Some(join.event_id()));
}

/// A room can have any number of events that were refused for good reason. What was refused for want
/// of something that came now is judged again all the same, and that of which it is not known takes
/// turns.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_rests_on_what_came_is_judged_first(pool: sqlx::PgPool) {
    let (bob, mal) = (user_id!("@bob:remote.test"), user_id!("@mal:remote.test"));
    let one = user_id!("@one:one.test");
    let (mut room, _) = after_gap(pool, bob, mal).await;
    let mut state = room.state().await;
    let mut refused: Vec<Pdu> = Vec::new();
    for n in 0..2 * MOST_JUDGED_AGAIN {
        let key = n.to_string();
        refused.push(room.event((mal, "org.test.x", Some(&key)), &json!({}), gap(), &state));
    }
    // A ban that cites the join, and an unban that cites the ban.
    let join = room.joined_in_gap(one).await;
    let mut cited = join.event_id().to_owned();
    let mut first = Vec::new();
    for membership in ["ban", "leave"] {
        let place = (StateEventType::RoomMember, one.to_string());
        state.insert(place, cited);
        let place = (bob, MEMBER, Some(one.as_str()));
        let event = room.event(place, &is(membership), gap(), &state);
        cited = event.event_id().to_owned();
        first.push(cited.clone());
        refused.push(event);
    }
    let here: Vec<_> = (refused.iter().map(|event| event.event_id().to_owned())).collect();
    let stored = refused.into_iter().map(|event| PersistEvent {
        pdu: event.with_rejected(true),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    });
    let store = &room.fed.services.store;
    store.persist_events(stored.collect()).await.unwrap();

    let judged = async |came: &[Pdu]| -> HashSet<OwnedEventId> {
        let mut share = room.fed.fetched.share();
        let judged = room.fed.refused_before(&here, came, &mut share, 0).await;
        let judged: Vec<_> = judged.unwrap();
        assert_eq!(judged.len(), MOST_JUDGED_AGAIN);
        judged.iter().map(|p| p.event_id().to_owned()).collect()
    };
    let with_join = judged(std::slice::from_ref(&join)).await;
    assert!(first.iter().all(|id| with_join.contains(id)));
    assert_ne!(judged(&[]).await, judged(&[]).await);
    // As many as fit are all taken.
    let few = &here[here.len() - 5..];
    let mut share = room.fed.fetched.share();
    let all = room.fed.refused_before(few, &[], &mut share, 0).await;
    assert_eq!(all.unwrap().len(), 5);
}
