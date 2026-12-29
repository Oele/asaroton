//! A ban that cannot come into the state of the room yet counts for what its user says.

use asaroton_core::{Pdu, state::StateMap};
use ruma::{
    EventId, OwnedEventId, UInt, UserId, api::client::room::create_room::v3::RoomPreset,
    events::StateEventType, user_id,
};
use serde_json::{Value, json};

use super::{
    Arrival, Outcome,
    beyond_gap_tests::{MEMBER, Room, gap, is},
};
use crate::{Error, Federation, FederationConfig, Result, missing::StatesAfter};

const LEVELS: &str = "m.room.power_levels";

fn bob() -> &'static UserId {
    user_id!("@bob:remote.test")
}
fn mal() -> &'static UserId {
    user_id!("@mal:remote.test")
}
fn pal() -> &'static UserId {
    user_id!("@pal:remote.test")
}

/// The state with this event in the place of the user.
fn having(state: &StateMap, user: &UserId, event: &EventId) -> StateMap {
    let mut state = state.clone();
    let place = (StateEventType::RoomMember, user.to_string());
    state.insert(place, event.to_owned());
    state
}

/// A public room with a moderator and two members of the other server.
async fn room(pool: sqlx::PgPool) -> (Room, StateMap) {
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let levels = json!({ "users": { room.alice.as_str(): 100, bob().as_str(): 50 } });
    room.alice_sets(LEVELS, levels).await;
    for user in [bob(), mal(), pal()] {
        (room.does(user, MEMBER, user.as_str(), &is("join"))).await;
    }
    let state = room.state().await;
    (room, state)
}

impl Room {
    /// Somebody of the other server changes a membership, after what is not here.
    fn makes(&mut self, by: &UserId, user: &UserId, content: &Value, state: &StateMap) -> Pdu {
        self.event((by, MEMBER, Some(user.as_str())), content, gap(), state)
    }

    /// The server is asked for what is missing, in vain.
    async fn is_set_aside(&self, event: &Pdu, state: &StateMap) {
        let outcome = self.after_gap(event, state).await;
        assert!(matches!(outcome, Outcome::Rejected(_)), "{outcome:?}");
    }

    async fn pushed(&self, event: &Pdu) -> Result<Outcome> {
        let states = StatesAfter::default();
        let (from, arrival) = (&self.remote.name, Arrival::Pushed(&states, None));
        let event = event.clone();
        (self
            .fed
            .process_pdu_inner(from, event, &self.rules, false, arrival, None))
        .await
    }

    /// Whether what this user says is heard, `state` being what they know of the room.
    async fn hears(&mut self, user: &UserId, state: &StateMap) -> bool {
        let hello = json!({ "msgtype": "m.text", "body": "hello" });
        let message = self.event((user, "m.room.message", None), &hello, gap(), state);
        match self.after_gap(&message, state).await {
            Outcome::Accepted => true,
            Outcome::SoftFailed => false,
            outcome => panic!("{outcome:?}"),
        }
    }

    async fn held(&self) -> Option<OwnedEventId> {
        let held = self.fed.services.store.held_ban(&self.id, mal()).await;
        held.unwrap().map(|ban| ban.event_id)
    }
}

/// The member event of the user that is not here, and the state with it.
fn renamed(room: &mut Room, state: &StateMap) -> (Pdu, StateMap) {
    let named = json!({ "membership": "join", "displayname": "another name" });
    let event = room.makes(mal(), mal(), &named, state);
    let there = having(state, mal(), event.event_id());
    (event, there)
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn it_counts_until_it_is_in_the_state(pool: sqlx::PgPool) {
    let (mut room, state) = room(pool).await;
    let (member, there) = renamed(&mut room, &state);
    let ban = room.makes(bob(), mal(), &is("ban"), &there);
    assert!(room.hears(mal(), &state).await);
    room.is_set_aside(&ban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(ban.event_id()));
    assert!(!room.hears(mal(), &state).await && room.hears(pal(), &state).await);
    assert_eq!(room.state().await, state);

    // After a restart.
    let config = FederationConfig::default();
    room.fed = Federation::new(room.fed.services.clone(), config).unwrap();
    assert!(!room.hears(mal(), &state).await && room.hears(pal(), &state).await);
    // Nor does it end by what the user does, whatever branch brings that into the state.
    let named = json!({ "membership": "join", "displayname": "mal" });
    let other = room.makes(mal(), mal(), &named, &state);
    let mut branch = state.clone();
    room.in_gap(other.clone(), &mut branch).await;
    assert!(room.hears(pal(), &branch).await);
    let now = room.holds(MEMBER, mal().as_str()).await;
    assert_eq!(now.as_deref(), Some(other.event_id()));
    assert!(!room.hears(mal(), &branch).await);

    // The member event can be checked at last.
    room.in_gap(member, &mut state.clone()).await;
    let outcome = room.after_gap(&ban, &there).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let now = room.holds(MEMBER, mal().as_str()).await;
    assert_eq!(now.as_deref(), Some(ban.event_id()));
    assert_eq!(room.held().await, None);
    assert!(!room.hears(mal(), &state).await);
}

/// It is held while it waits for what comes before it too, and no longer than that.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_ban_that_is_refused_after_all_does_not_count(pool: sqlx::PgPool) {
    let (mut room, state) = room(pool).await;
    let ban = room.makes(bob(), mal(), &is("ban"), &state);
    let outcome = room.pushed(&ban).await;
    assert!(matches!(outcome, Err(Error::Rejected(_))), "{outcome:?}");
    assert_eq!(room.held().await.as_deref(), Some(ban.event_id()));
    assert!(!room.hears(mal(), &state).await);
    // Bob was no moderator any more when he did that.
    let levels = json!({ "users": { room.alice.as_str(): 100 } });
    let mut before = state.clone();
    let alice = room.alice_sets(LEVELS, levels).await;
    before.insert((LEVELS.into(), String::new()), alice);
    let outcome = room.after_gap(&ban, &before).await;
    assert!(matches!(outcome, Outcome::Rejected(_)), "{outcome:?}");
    assert_eq!(room.held().await, None);
    assert!(room.hears(mal(), &before).await);
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_keeps_it_out_has_to_be_the_member_event(pool: sqlx::PgPool) {
    let (mut room, state) = room(pool).await;
    let (_, there) = renamed(&mut room, &state);
    // Nobody without the power for it bans.
    let ban = room.makes(pal(), mal(), &is("ban"), &there);
    room.is_set_aside(&ban, &state).await;
    assert!(room.held().await.is_none() && room.hears(mal(), &state).await);
    // The power levels are not here.
    let mut other = state.clone();
    other.insert((LEVELS.into(), String::new()), gap().to_owned());
    let ban = room.makes(bob(), mal(), &is("ban"), &other);
    room.is_set_aside(&ban, &state).await;
    assert!(room.held().await.is_none() && room.hears(mal(), &state).await);
    // The member event was refused, and not for want of something.
    let theirs = json!({ "membership": "join", "displayname": "pal" });
    let refused = room
        .makes(pal(), mal(), &theirs, &state)
        .with_rejected(true);
    let there = having(&state, mal(), refused.event_id());
    room.in_gap(refused, &mut state.clone()).await;
    let ban = room.makes(bob(), mal(), &is("ban"), &there);
    room.is_set_aside(&ban, &state).await;
    assert!(room.held().await.is_none() && room.hears(mal(), &state).await);
    // No server takes one that is so large.
    let (_, there) = renamed(&mut room, &state);
    let large = json!({ "membership": "ban", "reason": "x".repeat(70_000) });
    let ban = room.makes(bob(), mal(), &large, &there);
    room.is_set_aside(&ban, &state).await;
    assert!(room.held().await.is_none() && room.hears(mal(), &state).await);

    // This one waits itself for the one before it.
    let (member, there) = renamed(&mut room, &there);
    room.is_set_aside(&member, &state).await;
    let ban = room.makes(bob(), mal(), &is("ban"), &there);
    room.is_set_aside(&ban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(ban.event_id()));
    assert!(!room.hears(mal(), &state).await);
    // Whoever loses the power for it had it then.
    let levels = json!({ "users": { room.alice.as_str(): 100 } });
    room.alice_sets(LEVELS, levels).await;
    assert!(!room.hears(mal(), &state).await);
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn who_comes_back_is_heard(pool: sqlx::PgPool) {
    let (mut room, state) = room(pool).await;
    let (_, there) = renamed(&mut room, &state);
    let ban = room.makes(bob(), mal(), &is("ban"), &there);
    let banned = having(&state, mal(), ban.event_id());
    let unban = room.makes(bob(), mal(), &is("leave"), &banned);
    let unbanned = having(&state, mal(), unban.event_id());
    let back = room.makes(mal(), mal(), &is("join"), &unbanned);
    room.is_set_aside(&ban, &state).await;
    // Nobody comes back from a ban.
    let join = room.makes(mal(), mal(), &is("join"), &banned);
    room.is_set_aside(&join, &state).await;
    assert!(!room.hears(mal(), &state).await);
    // They are out until they join.
    room.is_set_aside(&unban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(unban.event_id()));
    // An older one does not take its place again.
    room.is_set_aside(&ban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(unban.event_id()));
    room.is_set_aside(&back, &state).await;
    assert_eq!(room.held().await, None);
    assert!(room.hears(mal(), &state).await);

    // An invitation can cite something else that is not here, such as a knock.
    let knocked = having(&state, mal(), gap());
    let earlier = room.makes(bob(), mal(), &is("invite"), &knocked);
    let kick = room.makes(bob(), mal(), &is("leave"), &there);
    room.is_set_aside(&kick, &state).await;
    room.is_set_aside(&earlier, &state).await;
    assert!(!room.hears(mal(), &state).await);
    let join = room.makes(mal(), mal(), &is("join"), &knocked);
    room.is_set_aside(&join, &state).await;
    assert!(!room.hears(mal(), &state).await);
    let invitation = room.makes(bob(), mal(), &is("invite"), &knocked);
    room.is_set_aside(&invitation, &state).await;
    assert_eq!(room.held().await, None);
    assert!(room.hears(mal(), &state).await);

    // A membership that somebody gives them here ends it as well.
    let kick = room.makes(bob(), mal(), &is("leave"), &there);
    room.is_set_aside(&kick, &state).await;
    assert!(!room.hears(mal(), &state).await);
    let kick = room.makes(bob(), mal(), &is("leave"), &state);
    let outcome = room.after_gap(&kick, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let kicked = room.state().await;
    let join = room.makes(mal(), mal(), &is("join"), &kicked);
    let outcome = room.after_gap(&join, &kicked).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let joined = room.state().await;
    assert!(room.hears(mal(), &joined).await);
    assert_eq!(room.held().await, None);
}

/// The depth of an event is what its sender writes.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_cites_a_ban_comes_after_it(pool: sqlx::PgPool) {
    let (mut room, state) = room(pool).await;
    let (_, there) = renamed(&mut room, &state);
    let place = (bob(), MEMBER, Some(mal().as_str()));
    let ban = room.builder(place, &is("ban"), &[gap().to_owned()], &there);
    let ban = room.signed(ban.depth(UInt::MAX));
    room.is_set_aside(&ban, &state).await;
    let kick = room.makes(bob(), mal(), &is("leave"), &there);
    room.is_set_aside(&kick, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(ban.event_id()));

    let unban = room.makes(
        bob(),
        mal(),
        &is("leave"),
        &having(&state, mal(), ban.event_id()),
    );
    room.is_set_aside(&unban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(unban.event_id()));
    room.is_set_aside(&ban, &state).await;
    assert_eq!(room.held().await.as_deref(), Some(unban.event_id()));
    let back = room.makes(
        mal(),
        mal(),
        &is("join"),
        &having(&state, mal(), unban.event_id()),
    );
    room.is_set_aside(&back, &state).await;
    assert_eq!(room.held().await, None);
    assert!(room.hears(mal(), &state).await);
}
