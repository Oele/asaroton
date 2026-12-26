use std::{sync::Arc, time::Instant};

use asaroton_core::{
    builder::{EventRef, PduBuilder},
    room_version,
};
use asaroton_service::Services;
use asaroton_store::{EventState, PersistEvent, PostgresStore};
use ruma::{
    RoomVersionId, UInt, api::client::room::create_room::v3::RoomPreset, event_id,
    events::TimelineEventType, user_id,
};
use serde_json::json;

use crate::{
    Federation, FederationConfig,
    join::resident_tests::{Remote, config, create_room, join_template, register},
    receive::Arrival,
};

/// An event that is here as an accepted one, from the state of a join, is history too. A server
/// that takes too long to give what came before it says nothing about the event: others name it
/// as an auth event, and would be refused with it.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_accepted_event_stays_that_when_its_history_comes_too_late(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let remote = Remote::new(&services, "remote.test").await;
    let alice = register(&services, "alice").await;
    let bob = user_id!("@bob:remote.test");
    let version = RoomVersionId::V12;
    let rules = room_version::rules(&version).unwrap();
    let room_id = create_room(&services, &alice, version, RoomPreset::PublicChat).await;

    let template = join_template(&fed, &room_id, bob).await;
    let unknown = event_id!("$c29tZXRoaW5nLXRoYXQtaXMtbm90LWhlcmUtYXQtYWxsISE");
    let pdu = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMember)
        .room_id(room_id)
        .state_key(bob.as_str())
        .content(&json!({ "membership": "join" }))
        .unwrap()
        .depth(UInt::from(5_u8))
        .prev_events(EventRef::from_template(Some(&json!([unknown]))))
        .auth_events(EventRef::from_template(template.get("auth_events")))
        .build(&rules, &remote.key, &remote.name)
        .unwrap();
    services
        .store
        .persist_event(PersistEvent {
            pdu: pdu.clone(),
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();

    let until = Instant::now();
    fed.process_pdu_inner(
        &remote.name,
        pdu.clone(),
        &rules,
        true,
        Arrival::Alone { until },
        Some(-5),
    )
    .await
    .expect_err("the time is over");
    let id = pdu.event_id().to_owned();
    let known = fed.events_by_id(std::slice::from_ref(&id)).await.unwrap();
    assert!(!known[&id].rejected());
}
