//! The state where branches come together is worked out once for all the events that cite them
//! (see `meetings`).

use std::sync::atomic::Ordering;

use asaroton_core::{Pdu, state::StateMap};
use asaroton_store::StateGroupId;
use ruma::{OwnedEventId, UserId, api::client::room::create_room::v3::RoomPreset, user_id};
use serde_json::json;

use super::{
    Outcome,
    beyond_gap_tests::{MEMBER, Room, is},
};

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
