//! The state where branches come together is worked out once for all the events that cite them
//! (see `meetings`).

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
};

use asaroton_core::{Pdu, state::StateMap};
use asaroton_store::StateGroupId;
use ruma::{
    OwnedEventId, RoomVersionId, UserId, api::client::room::create_room::v3::RoomPreset,
    events::StateEventType, user_id,
};
use serde_json::json;

use super::{
    Outcome,
    beyond_gap_tests::{MEMBER, Room, is},
    written_tests::{POWER_LEVELS, last_event, room_with, takes_in_redaction},
};
use crate::around::state_map;

impl Room {
    async fn takes_in(&self, event: &Pdu, state: &StateMap) {
        let outcome = self.after_gap(event, state).await;
        assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    }

    /// `user` joins after these events. Returns the join.
    async fn joins_after(
        &mut self,
        user: &UserId,
        prevs: &[OwnedEventId],
        state: &StateMap,
    ) -> OwnedEventId {
        let place = (user, MEMBER, Some(user.as_str()));
        let join = self.event_after(place, &is("join"), prevs, state);
        self.takes_in(&join, state).await;
        join.event_id().to_owned()
    }

    async fn before(&self, event: &OwnedEventId) -> StateGroupId {
        let group = self.fed.services.store.state_group_before(event).await;
        group.unwrap().unwrap()
    }

    /// Whether `user` has a membership in the state before the event.
    async fn has_before(&self, event: &OwnedEventId, user: &UserId) -> bool {
        let group = self.before(event).await;
        let state = self.fed.services.store.state_at_group(group).await;
        let place = (StateEventType::RoomMember, user.to_string());
        state_map(state.unwrap()).contains_key(&place)
    }

    /// How often a state was known from an event before.
    fn found(&self) -> usize {
        (self.fed.event_cache.meetings.found).swap(0, Ordering::SeqCst)
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn branches_come_together_once_for_all_that_cite_them(pool: sqlx::PgPool) {
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let store = std::sync::Arc::clone(&room.fed.services.store);
    let start = store.forward_extremities(&room.id).await.unwrap();
    let state = room.state().await;
    let mut tips = Vec::new();
    for user in ["@a:remote.test", "@b:remote.test", "@c:remote.test"] {
        let user = <&UserId>::try_from(user).unwrap();
        tips.push(room.joins_after(user, &start, &state).await);
    }
    let state = room.state().await;
    room.found();

    // Two that join after the same two branches.
    let (d, e) = (user_id!("@d:remote.test"), user_id!("@e:remote.test"));
    let first = room.joins_after(d, &tips[..2], &state).await;
    assert_eq!(room.found(), 0);
    let turned = [tips[1].clone(), tips[0].clone()];
    let second = room.joins_after(e, &turned, &state).await;
    assert_ne!(room.found(), 0);
    let met = room.before(&first).await;
    assert_eq!(room.before(&second).await, met);

    // One that has seen a third branch, and one that has seen that and no other.
    let f = user_id!("@f:remote.test");
    let third = room.joins_after(f, &tips, &state).await;
    let all = room.before(&third).await;
    assert_ne!(all, met);
    assert_eq!(room.found(), 0);

    // Messages have the state before them as their own.
    let a = user_id!("@a:remote.test");
    let text = json!({ "msgtype": "m.text", "body": "hello" });
    for (prevs, group) in [(&tips[..], all), (&tips[..2], met)] {
        let message = room.event_after((a, "m.room.message", None), &text, prevs, &state);
        room.takes_in(&message, &state).await;
        let stored = store.get_event(message.event_id()).await.unwrap().unwrap();
        assert_eq!(stored.state_group, Some(group));
        assert_ne!(room.found(), 0);
    }

    // The resolution looked at the join of `a`: once that is written it is done again.
    room.fed.event_cache.forget(&tips[0]);
    let g = user_id!("@g:remote.test");
    let later = room.joins_after(g, &tips[..2], &state).await;
    assert_ne!(room.before(&later).await, met);
    for user in [a, d, e, f, g] {
        assert!(room.holds(MEMBER, user.as_str()).await.is_some(), "{user}");
    }
}

/// Up to room version 10, redacted power levels do not say who may invite, and then everyone may.
/// So an invitation of a user without power counts beside them once they are redacted.
async fn redacted_power_levels_count_where_branches_meet(pool: sqlx::PgPool, ours: bool) {
    let users = ["@a:remote.test", "@bob:remote.test", "@c:remote.test"];
    let [a, bob, c] = users.map(|user| <&UserId>::try_from(user).unwrap());
    let (d, new) = (user_id!("@d:remote.test"), user_id!("@new:remote.test"));
    let mut room = room_with(bob, RoomVersionId::V10, pool).await;
    room.does(a, MEMBER, a.as_str(), &is("join")).await;
    let users = json!({ room.alice.as_str(): 100, bob.as_str(): 100 });
    let fork = (room.alice_sets(POWER_LEVELS, json!({ "users": users }))).await;

    let state = room.state().await;
    let place = (a, MEMBER, Some(new.as_str()));
    let invite = room.event(place, &is("invite"), &fork, &state);
    let levels = json!({ "users": users, "invite": 50 });
    let levels = room.event((bob, POWER_LEVELS, Some("")), &levels, &fork, &state);
    room.takes_in(&invite, &state).await;
    room.takes_in(&levels, &state).await;
    let levels = levels.event_id().to_owned();
    let branches = [invite.event_id().to_owned(), levels.clone()];
    let state = room.state().await;
    let first = room.joins_after(c, &branches, &state).await;
    assert!(!room.has_before(&first, new).await);
    room.found();
    let again = room.joins_after(c, &branches, &state).await;
    assert_ne!(room.found(), 0);
    assert_eq!(room.before(&again).await, room.before(&first).await);

    if ours {
        let services = &room.fed.services;
        let redaction = services.redact(&room.id, &room.alice, None, "txn", &levels, json!({}));
        redaction.await.unwrap();
    } else {
        let last = last_event(&room).await;
        let redaction = room.redaction(bob, &levels, &last, &state);
        takes_in_redaction(&room, redaction, false).await;
    }
    room.found();
    let later = room.joins_after(d, &branches, &state).await;
    assert_eq!(room.found(), 0);
    assert!(room.has_before(&later, new).await);
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_redaction_of_our_own_counts_where_branches_meet(pool: sqlx::PgPool) {
    redacted_power_levels_count_where_branches_meet(pool, true).await;
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_redaction_of_another_server_counts_where_branches_meet(pool: sqlx::PgPool) {
    redacted_power_levels_count_where_branches_meet(pool, false).await;
}

/// The branches of a room that was deleted and joined again can have the numbers of the ones before.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn branches_meet_anew_in_a_room_that_is_joined_again(pool: sqlx::PgPool) {
    let users = ["@a:remote.test", "@b:remote.test", "@c:remote.test"];
    let [a, b, c] = users.map(|user| <&UserId>::try_from(user).unwrap());
    let (bob, d) = (user_id!("@bob:remote.test"), user_id!("@d:remote.test"));
    let mut room = room_with(bob, RoomVersionId::V11, pool.clone()).await;
    let (fed, store) = (Arc::clone(&room.fed), Arc::clone(&room.fed.services.store));
    let events = store.current_state_pdus(&room.id).await.unwrap();
    let start = last_event(&room).await;
    let state = room.state().await;
    let again = room.event((d, MEMBER, Some(d.as_str())), &is("join"), &start, &state);

    let mut before = Vec::new();
    let mut branches = Vec::new();
    for user in [a, b] {
        let join = room.event(
            (user, MEMBER, Some(user.as_str())),
            &is("join"),
            &start,
            &state,
        );
        room.takes_in(&join, &state).await;
        before.push(room.group_of(&join).await);
        branches.push(join.event_id().to_owned());
    }
    let state = room.state().await;
    room.joins_after(c, &branches, &state).await;
    let known = || (fed.event_cache.meetings).group_of(&room.id, before.iter().copied());
    assert!(known().is_some());
    store.remove_room(&room.id).await.unwrap();
    assert!((fed.services.remove_room_remains(&room.id).await).unwrap());
    assert_eq!(known(), None);

    fed.persist_joined_room(
        &room.id,
        &RoomVersionId::V11,
        &room.rules,
        Vec::new(),
        events.into_iter().map(|event| event.pdu).collect(),
        HashMap::new(),
        again.clone(),
        &room.remote.name,
    )
    .await
    .unwrap();
    let state = room.state().await;
    let mut branches = Vec::new();
    for (user, group) in [a, b].into_iter().zip(&before) {
        sqlx::query("SELECT setval('state_groups_id_seq', $1, false)")
            .bind(group)
            .execute(&pool)
            .await
            .unwrap();
        let last = again.event_id();
        let join = room.event(
            (user, MEMBER, Some(user.as_str())),
            &is("join"),
            last,
            &state,
        );
        room.takes_in(&join, &state).await;
        assert_eq!(room.group_of(&join).await, *group);
        branches.push(join.event_id().to_owned());
    }
    // On from where no group has a number yet.
    sqlx::query("SELECT setval('state_groups_id_seq', (SELECT max(id) FROM state_groups))")
        .execute(&pool)
        .await
        .unwrap();
    let state = room.state().await;
    room.found();
    let join = room.joins_after(c, &branches, &state).await;
    assert_eq!(room.found(), 0);
    for user in [a, b, d] {
        assert!(room.has_before(&join, user).await, "{user}");
    }
}
