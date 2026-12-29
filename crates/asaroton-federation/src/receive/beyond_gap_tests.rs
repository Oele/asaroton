//! Who is heard after a gap that stays, when the room's own state here does not have them
//! (`passes_beyond_gap`): what is new counts, and nothing that was replaced here comes back.

use std::{collections::HashMap, sync::Arc};

use asaroton_core::{Pdu, auth, builder::PduBuilder, room_version, state::StateMap};
use asaroton_service::Services;
use asaroton_store::{EventState, PersistEvent, PostgresStore};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId, RoomVersionId,
    UInt, UserId, api::client::room::create_room::v3::RoomPreset, event_id, events::StateEventType,
    room_version_rules::RoomVersionRules, user_id,
};
use serde_json::{Value, json, value::to_raw_value};

use super::{Arrival, Outcome};
use crate::{
    Federation, FederationConfig,
    around::state_map,
    join::resident_tests::{Remote, config, create_room, invite, register},
    missing::StatesAfter,
};

/// An event that is missing here.
pub(super) fn gap() -> &'static EventId {
    event_id!("$c29tZXRoaW5nLXRoYXQtaXMtbm90LWhlcmUtYXQtYWxsISE")
}

pub(super) const JOIN_RULES: &str = "m.room.join_rules";
pub(super) const MEMBER: &str = "m.room.member";

/// A room of alice, who is an admin, with users of another server.
pub(super) struct Room {
    pub(super) fed: Arc<Federation>,
    pub(super) rules: RoomVersionRules,
    pub(super) remote: Remote,
    pub(super) alice: OwnedUserId,
    pub(super) id: OwnedRoomId,
    /// When the last event was written: no two at the same moment.
    now: u64,
}

impl Room {
    pub(super) async fn new(pool: sqlx::PgPool, preset: RoomPreset) -> Self {
        Self::of_version(RoomVersionId::V11, pool, preset).await
    }

    pub(super) async fn of_version(
        version: RoomVersionId,
        pool: sqlx::PgPool,
        preset: RoomPreset,
    ) -> Self {
        let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
            .await
            .unwrap();
        let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
        let alice = register(&services, "alice").await;
        Self {
            rules: room_version::rules(&version).unwrap(),
            remote: Remote::new(&services, "remote.test").await,
            id: create_room(&services, &alice, version, preset).await,
            now: u64::from(MilliSecondsSinceUnixEpoch::now().get()) + 60_000,
            alice,
            fed,
        }
    }

    fn next_moment(&mut self) -> MilliSecondsSinceUnixEpoch {
        self.now += 1_000;
        MilliSecondsSinceUnixEpoch(UInt::try_from(self.now).unwrap())
    }

    pub(super) async fn state(&self) -> StateMap {
        let current = self.fed.services.store.current_state(&self.id);
        state_map(current.await.unwrap())
    }

    /// The event that holds in the room now.
    pub(super) async fn holds(&self, kind: &str, key: &str) -> Option<OwnedEventId> {
        let place = (StateEventType::from(kind), key.to_owned());
        self.state().await.get(&place).cloned()
    }

    /// Alice changes the state.
    pub(super) async fn alice_sets(&mut self, kind: &str, content: Value) -> OwnedEventId {
        let at = Some(self.next_moment());
        let services = &self.fed.services;
        let sent = services.send_state(&self.id, &self.alice, kind, "", content, at);
        sent.await.unwrap()
    }

    /// An event of a user of the other server, after `prev`, with its auth events out of `state`.
    pub(super) fn event(
        &mut self,
        (sender, kind, key): (&UserId, &str, Option<&str>),
        content: &Value,
        prev: &EventId,
        state: &StateMap,
    ) -> Pdu {
        self.event_after((sender, kind, key), content, &[prev.to_owned()], state)
    }

    pub(super) fn event_after(
        &mut self,
        place: (&UserId, &str, Option<&str>),
        content: &Value,
        prevs: &[OwnedEventId],
        state: &StateMap,
    ) -> Pdu {
        let event = self.builder(place, content, prevs, state);
        self.signed(event)
    }

    /// A redaction, which names its target where the version of the room has it.
    pub(super) fn redaction(
        &mut self,
        sender: &UserId,
        target: &EventId,
        prev: &EventId,
        state: &StateMap,
    ) -> Pdu {
        let place = (sender, "m.room.redaction", None);
        let event = self.builder(place, &json!({}), &[prev.to_owned()], state);
        self.signed(event.redacts(target.to_owned()))
    }

    pub(super) fn signed(&self, event: PduBuilder) -> Pdu {
        (event.build(&self.rules, &self.remote.key, &self.remote.name)).unwrap()
    }

    pub(super) fn builder(
        &mut self,
        (sender, kind, key): (&UserId, &str, Option<&str>),
        content: &Value,
        prevs: &[OwnedEventId],
        state: &StateMap,
    ) -> PduBuilder {
        let raw = to_raw_value(content).unwrap();
        let auth = auth::select_auth_events(&kind.into(), sender, key, &raw, state, &self.rules);
        let event = PduBuilder::new(sender.to_owned(), kind)
            .room_id(self.id.clone())
            .content(content)
            .unwrap()
            .depth(UInt::try_from(self.now / 1_000).unwrap())
            .origin_server_ts(self.next_moment())
            .prev_events(prevs.to_vec())
            .auth_events(auth.unwrap());
        match key {
            Some(key) => event.state_key(key),
            None => event,
        }
    }

    /// Takes in an event after a gap, `state` being what the other server says of the room there.
    pub(super) async fn after_gap(&self, event: &Pdu, state: &StateMap) -> Outcome {
        let states = StatesAfter {
            states: HashMap::from([(gap().to_owned(), state.clone())]),
            ..Default::default()
        };
        let arrival = Arrival::Fetched {
            states: &states,
            quiet: true,
        };
        let (from, event) = (&self.remote.name, event.clone());
        let taken = (self.fed).process_pdu_inner(from, event, &self.rules, false, arrival, None);
        taken.await.unwrap()
    }

    /// A user of the other server does something in the room as it is now.
    pub(super) async fn does(
        &mut self,
        user: &UserId,
        kind: &str,
        key: &str,
        content: &Value,
    ) -> Pdu {
        let store = Arc::clone(&self.fed.services.store);
        let last = store.forward_extremities(&self.id).await.unwrap();
        let state = self.state().await;
        let event = self.event((user, kind, Some(key)), content, &last[0], &state);
        let outcome = self.after_gap(&event, &state).await;
        assert!(matches!(outcome, Outcome::Accepted), "{kind}: {outcome:?}");
        event
    }

    /// Something that happened in the gap, as part of the `state` that the other server gives.
    pub(super) async fn in_gap(&self, event: Pdu, state: &mut StateMap) {
        let (kind, key) = event.state_tuple().unwrap();
        state.insert((kind, key.to_owned()), event.event_id().to_owned());
        self.set_aside(event).await;
    }

    /// Stores an event without a state.
    pub(super) async fn set_aside(&self, event: Pdu) {
        let event = PersistEvent {
            pdu: event,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        (self.fed.services.store.persist_event(event).await).unwrap();
    }
}

pub(super) fn is(membership: &str) -> Value {
    json!({ "membership": membership })
}

/// A public room with a moderator of the other server, which that one opened and alice closed
/// again. Returns the state before she did, and her join rules.
async fn closed_again(pool: sqlx::PgPool, moderator: &UserId) -> (Room, StateMap, OwnedEventId) {
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let name = moderator.as_str();
    room.does(moderator, MEMBER, name, &is("join")).await;
    let levels = json!({ "users": { room.alice.as_str(): 100, name: 50 }, "invite": 50 });
    room.alice_sets("m.room.power_levels", levels).await;
    (room.alice_sets(JOIN_RULES, json!({ "join_rule": "invite" }))).await;
    let public = json!({ "join_rule": "public" });
    room.does(moderator, JOIN_RULES, "", &public).await;
    let open = room.state().await;
    let closed = (room.alice_sets(JOIN_RULES, json!({ "join_rule": "invite" }))).await;
    (room, open, closed)
}

/// The resolution of two states puts the join rules of the one with the least power last. Those
/// of an admin still stand when a stranger's join comes from before them.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_room_that_was_closed_stays_closed(pool: sqlx::PgPool) {
    let (bob, mal, new) = (
        user_id!("@bob:remote.test"),
        user_id!("@mal:remote.test"),
        user_id!("@new:remote.test"),
    );
    let (mut room, open, closed) = closed_again(pool, bob).await;
    let join = room.event((mal, MEMBER, Some(mal.as_str())), &is("join"), gap(), &open);
    let outcome = room.after_gap(&join, &open).await;
    assert!(matches!(outcome, Outcome::SoftFailed), "{outcome:?}");
    assert_eq!(room.holds(MEMBER, mal.as_str()).await, None);
    assert_eq!(room.holds(JOIN_RULES, "").await, Some(closed.clone()));

    // Who was invited in the gap, and joined, is heard.
    let mut state = room.state().await;
    let place = (bob, MEMBER, Some(new.as_str()));
    let invitation = room.event(place, &is("invite"), gap(), &state);
    room.in_gap(invitation, &mut state).await;
    let join = room.event(
        (new, MEMBER, Some(new.as_str())),
        &is("join"),
        gap(),
        &state,
    );
    let joined = join.event_id().to_owned();
    room.in_gap(join, &mut state).await;
    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let message = room.event((new, "m.room.message", None), &hello, gap(), &state);
    let outcome = room.after_gap(&message, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    assert_eq!(room.holds(MEMBER, new.as_str()).await, Some(joined));
    assert_eq!(room.holds(JOIN_RULES, "").await, Some(closed));
}

/// Nor do new join rules count of somebody who is not in the room any more.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn who_left_does_not_open_the_room(pool: sqlx::PgPool) {
    let (bob, mal) = (user_id!("@bob:remote.test"), user_id!("@mal:remote.test"));
    let (mut room, open, closed) = closed_again(pool, bob).await;
    room.does(bob, MEMBER, bob.as_str(), &is("leave")).await;
    let mut state = open;
    let public = json!({ "join_rule": "public", "n": 2 });
    let rules = room.event((bob, JOIN_RULES, Some("")), &public, gap(), &state);
    room.in_gap(rules, &mut state).await;
    let join = room.event(
        (mal, MEMBER, Some(mal.as_str())),
        &is("join"),
        gap(),
        &state,
    );
    let outcome = room.after_gap(&join, &state).await;
    assert!(matches!(outcome, Outcome::SoftFailed), "{outcome:?}");
    assert_eq!(room.holds(MEMBER, mal.as_str()).await, None);
    assert_eq!(room.holds(JOIN_RULES, "").await, Some(closed));
}

/// An invitation is good for one stay.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn who_left_does_not_come_back_on_the_old_invitation(pool: sqlx::PgPool) {
    let mal = user_id!("@mal:remote.test");
    let mut room = Room::new(pool, RoomPreset::PrivateChat).await;
    invite(&room.fed.services, &room.id, &room.alice, mal).await;
    let mut invited = room.state().await;
    room.does(mal, MEMBER, mal.as_str(), &is("join")).await;
    let left = room.does(mal, MEMBER, mal.as_str(), &is("leave")).await;
    let left = Some(left.event_id().to_owned());

    let place = (mal, MEMBER, Some(mal.as_str()));
    let join = room.event(place, &is("join"), gap(), &invited);
    let outcome = room.after_gap(&join, &invited).await;
    assert!(matches!(outcome, Outcome::SoftFailed), "{outcome:?}");
    assert_eq!(room.holds(MEMBER, mal.as_str()).await, left);
    // Nor when such a join is part of the state that the other server gives.
    let again = json!({ "membership": "join", "displayname": "mal" });
    let join = room.event(place, &again, gap(), &invited);
    room.in_gap(join, &mut invited).await;
    let hello = json!({ "msgtype": "m.text", "body": "hello" });
    let message = room.event((mal, "m.room.message", None), &hello, gap(), &invited);
    let outcome = room.after_gap(&message, &invited).await;
    assert!(matches!(outcome, Outcome::SoftFailed), "{outcome:?}");
    assert_eq!(room.holds(MEMBER, mal.as_str()).await, left);
}
