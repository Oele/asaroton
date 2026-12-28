//! Whole states are read a few at a time over all rooms (`asaroton_service::whole_states`); for
//! events there is one place in these builds.

use std::time::Duration;

use futures::future::join_all;
use ruma::{api::client::room::create_room::v3::RoomPreset, server_name, user_id};
use serde_json::json;
use tokio::time::timeout;

use super::{Outcome, beyond_gap_tests::Room};

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_event_where_branches_meet_has_a_place_of_its_own(pool: sqlx::PgPool) {
    let ann = user_id!("@ann:remote.test");
    let says = (ann, "m.room.message", None);
    let message = json!({ "msgtype": "m.text", "body": "hello" });
    let mut room = Room::new(pool, RoomPreset::PublicChat).await;
    let joined = json!({ "membership": "join" });
    room.does(ann, "m.room.member", ann.as_str(), &joined).await;
    let fork = room.holds("m.room.member", ann.as_str()).await.unwrap();
    let state = room.state().await;
    room.alice_sets("m.room.name", json!({ "name": "one" }))
        .await;
    let aside = room.event_after(says, &message, &[fork], &state);
    let outcome = room.after_gap(&aside, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let services = std::sync::Arc::clone(&room.fed.services);
    let tips = services.store.forward_extremities(&room.id).await.unwrap();
    assert_eq!(tips.len(), 2);
    let both = room.event_after(says, &message, &tips, &state);

    // It waits for another event, and for nothing else.
    let other_event = services.state_place_for_event(&room.id).await.unwrap();
    let _joins = join_all((0..8).map(|_| services.whole_states.for_join(1))).await;
    let servers = [server_name!("one.test"), server_name!("two.test")];
    let answers = (servers.iter().cycle().take(8))
        .map(|server| services.state_place_for_answer(&room.id, server));
    let _answers = join_all(answers).await;
    let soon = Duration::from_millis(200);
    assert!(timeout(soon, room.after_gap(&both, &state)).await.is_err());
    drop(other_event);
    let outcome = timeout(Duration::from_secs(20), room.after_gap(&both, &state)).await;
    let outcome = outcome.unwrap();
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let tips = services.store.forward_extremities(&room.id).await.unwrap();
    assert_eq!(tips, [both.event_id()]);
}
