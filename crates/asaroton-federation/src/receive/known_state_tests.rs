//! The state of a room is known from the events before (see `around`): it is not read again for
//! the next one, and what was written by something else is seen all the same.

use asaroton_core::Pdu;
use asaroton_store::{CurrentStateDelta, EventState, PersistEvent, StateGroupId};
use ruma::{
    OwnedEventId, UserId, api::client::room::create_room::v3::RoomPreset, events::StateEventType,
    user_id,
};
use serde_json::json;

use super::{
    Outcome,
    beyond_gap_tests::{MEMBER, Room, is},
};
use crate::{
    Error,
    around::{Before, Settled},
    hooks::Hooks,
    join::resident_tests::{create_room, register},
};

const NAME: &str = "m.room.name";

impl Room {
    pub(super) async fn group_of(&self, event: &Pdu) -> StateGroupId {
        let stored = self.fed.services.store.get_event(event.event_id()).await;
        stored.unwrap().unwrap().state_group.unwrap()
    }

    /// The places that are compared for an event after this one, if not all are.
    async fn compared_after(&self, event: &Pdu) -> Option<Vec<String>> {
        let before = Before::Group(self.group_of(event).await);
        let differences = self.fed.known_differences(&self.id, &before).await;
        let compared = differences.unwrap()?.into_iter();
        Some(compared.map(|compared| compared.place.1).collect())
    }

    /// What is known to change for the current state to become the one after this event.
    async fn changes_after(&self, event: &Pdu) -> Option<Vec<String>> {
        let before = Before::Group(self.group_of(event).await);
        let known = self.fed.known_changes(&self.id, &before, None).await;
        let known = known.unwrap()?;
        let new = known.upsert.into_iter().map(|(place, _)| place);
        Some(new.chain(known.remove).map(|(_, key)| key).collect())
    }

    /// How often what was known of the room's state did not hold.
    fn wrong(&self) -> usize {
        self.fed.known_states.wrong.lock().unwrap().unwrap()
    }

    /// Takes the room's name out of its current state, unseen by the store: who reads the whole
    /// state puts it back.
    async fn hide_name(&self, pool: &sqlx::PgPool) {
        (self.fed.known_states.wrong.lock().unwrap()).get_or_insert_default();
        assert!(self.holds(NAME, "").await.is_some());
        sqlx::query("DELETE FROM current_state_events WHERE room_id = $1 AND event_type = $2")
            .bind(self.id.to_string())
            .bind(NAME)
            .execute(pool)
            .await
            .unwrap();
    }

    async fn joins(&mut self, user: &UserId) -> Pdu {
        self.does(user, MEMBER, user.as_str(), &is("join")).await
    }

    /// An invitation to `user` that is not in the room's history here, as one is for a room that
    /// this server is not in.
    async fn invited_elsewhere(&mut self, user: &UserId, by: &UserId) {
        let state = self.state().await;
        let place = (by, MEMBER, Some(user.as_str()));
        let invite = self.event_after(place, &is("invite"), &[], &state);
        let key = (StateEventType::RoomMember, user.to_string());
        let write = PersistEvent {
            current_state_delta: Some(CurrentStateDelta {
                upsert: vec![(key, invite.event_id().to_owned())],
                ..CurrentStateDelta::default()
            }),
            pdu: invite,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            forward_extremities: None,
        };
        (self.fed.services.store.persist_event(write).await).unwrap();
    }
}

fn message() -> serde_json::Value {
    json!({ "msgtype": "m.text", "body": "hello" })
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn the_state_is_not_read_again_for_the_next_event(pool: sqlx::PgPool) {
    let users = ["@a:remote.test", "@b:remote.test", "@c:remote.test"];
    let [a, b, c] = users.map(|user| <&UserId>::try_from(user).unwrap());
    let mut room = Room::new(pool.clone(), RoomPreset::PublicChat).await;
    room.alice_sets(NAME, json!({ "name": "one" })).await;
    room.joins(a).await;
    let last = room.joins(b).await;
    assert_eq!(room.compared_after(&last).await, Some(vec![b.to_string()]));

    room.hide_name(&pool).await;
    assert_eq!(room.changes_after(&last).await, Some(vec![]));
    // A build for tests looks at all of it too, and mends it.
    let last = room.joins(c).await;
    assert_eq!(room.wrong(), 1);
    assert!(room.holds(NAME, "").await.is_some());
    let joined = Some(last.event_id().to_owned());
    assert_eq!(room.holds(MEMBER, c.as_str()).await, joined);
    let left = room.does(b, MEMBER, b.as_str(), &is("leave")).await;
    let gone = Some(left.event_id().to_owned());
    assert_eq!(room.holds(MEMBER, b.as_str()).await, gone);

    // An event of this server is after another state: that is read once.
    room.alice_sets("m.room.topic", json!({ "topic": "two" }))
        .await;
    room.hide_name(&pool).await;
    room.does(c, MEMBER, c.as_str(), &is("leave")).await;
    assert!(room.holds(NAME, "").await.is_some());
    assert!(room.holds("m.room.topic", "").await.is_some());
    assert_eq!(room.wrong(), 1);
}

/// Whoever wrote it: the room's state is that of its history again with the next event.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_something_else_wrote_is_compared(pool: sqlx::PgPool) {
    let (a, b, new) = (
        user_id!("@a:remote.test"),
        user_id!("@b:remote.test"),
        user_id!("@new:resident.test"),
    );
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    room.joins(a).await;
    let last = room.joins(b).await;
    assert!(room.compared_after(&last).await.is_some());
    room.invited_elsewhere(new, a).await;
    assert!(room.holds(MEMBER, new.as_str()).await.is_some());
    let mut compared = room.compared_after(&last).await.unwrap();
    compared.sort_unstable();
    assert_eq!(compared, [b.as_str(), new.as_str()]);
    room.does(b, MEMBER, b.as_str(), &is("leave")).await;
    assert_eq!(room.holds(MEMBER, new.as_str()).await, None);

    // While an event is taken in: after its state was read, and before it is stored.
    let store = std::sync::Arc::clone(&room.fed.services.store);
    let as_of = store.stream_positions().await.unwrap().events;
    room.invited_elsewhere(new, a).await;
    let last = room.joins(b).await;
    let known = &room.fed.known_states;
    let settled = Settled {
        group: room.group_of(&last).await,
        as_of,
        but: Vec::new(),
    };
    known.settle(&room.id, settled);
    let compared = room.compared_after(&last).await.unwrap();
    assert!(compared.iter().any(|key| key == new.as_str()));
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_message_on_another_branch_leaves_the_state_known(pool: sqlx::PgPool) {
    let (a, b, c) = (
        user_id!("@a:remote.test"),
        user_id!("@b:remote.test"),
        user_id!("@c:remote.test"),
    );
    let mut room = Room::new(pool.clone(), RoomPreset::PublicChat).await;
    room.alice_sets(NAME, json!({ "name": "one" })).await;
    room.joins(a).await;
    let fork = room.joins(b).await;
    let state = room.state().await;
    let join = room.joins(c).await;

    let says = (a, "m.room.message", None);
    let aside = room.event_after(says, &message(), &[fork.event_id().to_owned()], &state);
    let outcome = room.after_gap(&aside, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let joined = Some(join.event_id().to_owned());
    assert_eq!(room.holds(MEMBER, c.as_str()).await, joined);
    let store = std::sync::Arc::clone(&room.fed.services.store);
    let tips: Vec<OwnedEventId> = store.forward_extremities(&room.id).await.unwrap();
    assert_eq!(tips.len(), 2);

    room.hide_name(&pool).await;
    let state = room.state().await;
    let both = room.event_after(says, &message(), &tips, &state);
    let outcome = room.after_gap(&both, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let tips = store.forward_extremities(&room.id).await.unwrap();
    assert_eq!(tips, [both.event_id()]);
    assert_eq!(room.holds(MEMBER, c.as_str()).await, joined);
    // Not by comparing all of it: only the check of a build for tests saw that the name was gone.
    assert_eq!(room.wrong(), 1);
}

/// A store may number the groups of a room that was deleted and joined again as it did before.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_room_that_is_joined_again_is_looked_through_again(pool: sqlx::PgPool) {
    let (a, b) = (user_id!("@a:remote.test"), user_id!("@b:remote.test"));
    let mut room = Room::new(pool.clone(), RoomPreset::PublicChat).await;
    let last = room.joins(a).await;
    let group = room.group_of(&last).await;
    let fed = std::sync::Arc::clone(&room.fed);
    let store = &fed.services.store;

    let state = room.state().await;
    let events = store.current_state_pdus(&room.id).await.unwrap();
    let place = (b, MEMBER, Some(b.as_str()));
    let join = room.event_after(place, &is("join"), &[last.event_id().to_owned()], &state);
    store.purge_room(&room.id).await.unwrap();
    sqlx::query("SELECT setval('state_groups_id_seq', $1, false)")
        .bind(group)
        .execute(&pool)
        .await
        .unwrap();
    let version = ruma::RoomVersionId::V11;
    fed.persist_joined_room(
        &room.id,
        &version,
        &asaroton_core::room_version::rules(&version).unwrap(),
        Vec::new(),
        events.into_iter().map(|event| event.pdu).collect(),
        std::collections::HashMap::new(),
        join.clone(),
        ruma::server_name!("remote.test"),
    )
    .await
    .unwrap();
    assert_eq!(room.group_of(&join).await, group + 1);

    let bob = register(&fed.services, "bob").await;
    let other = create_room(&fed.services, &bob, version, RoomPreset::PublicChat).await;
    let other = store.current_state(&other).await.unwrap();
    sqlx::query(
        "UPDATE state_groups_state SET event_id = $1 WHERE state_group = $2 AND state_key = $3",
    )
    .bind(other[0].event_id.as_str())
    .bind(group)
    .bind(a.as_str())
    .execute(&pool)
    .await
    .unwrap();
    let before = fed.before_from_group(&room.id, group).await;
    assert!(matches!(before, Err(Error::Rejected(_))), "{before:?}");
}

/// In version 10 a redaction takes `invite` out of the power levels.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn redacted_power_levels_count_as_they_are_stored(pool: sqlx::PgPool) {
    let (a, new) = (user_id!("@a:remote.test"), user_id!("@new:remote.test"));
    let mut room = Room::of_version(ruma::RoomVersionId::V10, pool, RoomPreset::PublicChat).await;
    let levels = json!({ "users": { room.alice.as_str(): 100 }, "invite": 50 });
    let levels = room.alice_sets("m.room.power_levels", levels).await;
    room.joins(a).await;
    let services = std::sync::Arc::clone(&room.fed.services);
    let hooks = Hooks(std::sync::Arc::clone(&room.fed));
    services.set_federation(std::sync::Arc::new(hooks));
    let redacted = services.redact(&room.id, &room.alice, None, "txn", &levels, json!({}));
    redacted.await.unwrap();
    let named = json!({ "membership": "join", "displayname": "a" });
    room.does(a, MEMBER, a.as_str(), &named).await;
    room.does(a, MEMBER, new.as_str(), &is("invite")).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_group_with_an_event_that_is_not_stored_is_not_whole(pool: sqlx::PgPool) {
    let (a, b) = (user_id!("@a:remote.test"), user_id!("@b:remote.test"));
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let last = room.joins(a).await;
    let state = room.state().await;
    let place = (a, MEMBER, Some(b.as_str()));
    let event = room.event_after(place, &is("invite"), &[last.event_id().to_owned()], &state);
    let id = event.event_id().to_owned();
    let fed = std::sync::Arc::clone(&room.fed);
    fed.event_cache.reading().keep(&event);
    let delta = vec![((StateEventType::RoomMember, b.to_string()), id.clone())];
    let before = room.group_of(&last).await;
    let store = &fed.services.store;
    let group = store.create_state_group(&room.id, Some(before), &delta);
    let group = group.await.unwrap();
    fed.before_from_group(&room.id, group).await.unwrap();
    fed.event_cache.forget(&id);
    let place = fed.services.state_place_for_event(&room.id).await.unwrap();
    let state = fed.state_of_group(&place, &room.id, group).await.unwrap();
    assert!(!state.values().any(|held| *held == id));
}
