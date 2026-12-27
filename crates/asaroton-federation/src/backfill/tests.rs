use std::{sync::Arc, time::Instant};

use asaroton_core::{
    Pdu,
    builder::{EventRef, PduBuilder},
    room_version,
};
use asaroton_service::Services;
use asaroton_store::{EventState, PersistEvent, PostgresStore};
use ruma::{
    EventId, RoomVersionId, UInt, api::client::room::create_room::v3::RoomPreset, event_id,
    events::TimelineEventType, room_version_rules::RoomVersionRules, user_id,
};
use serde_json::json;

use crate::{
    Federation, FederationConfig,
    join::resident_tests::{Remote, config, create_room, join_template, register},
    missing::StatesAfter,
    receive::{Arrival, Outcome},
};

/// Bob's join of a room here, which names `prev` as what came before it and, if given, `auth` as
/// one more of its auth events. It is here as an accepted event outside the room's history, as
/// from the state of a join or an invitation.
async fn accepted_outlier(
    fed: &Arc<Federation>,
    rules: &RoomVersionRules,
    prev: &EventId,
    auth: Option<&EventId>,
) -> (Remote, Pdu) {
    let services = &fed.services;
    let remote = Remote::new(services, "remote.test").await;
    let alice = register(services, "alice").await;
    let bob = user_id!("@bob:remote.test");
    let room_id = create_room(services, &alice, RoomVersionId::V12, RoomPreset::PublicChat).await;
    let template = join_template(fed, &room_id, bob).await;
    let mut auth_events = template["auth_events"].as_array().unwrap().clone();
    auth_events.extend(auth.map(|id| json!(id)));
    let pdu = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMember)
        .room_id(room_id)
        .state_key(bob.as_str())
        .content(&json!({ "membership": "join" }))
        .unwrap()
        .depth(UInt::from(5_u8))
        .prev_events(EventRef::from_template(Some(&json!([prev]))))
        .auth_events(EventRef::from_template(Some(&json!(auth_events))))
        .build(rules, &remote.key, &remote.name)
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
    (remote, pdu)
}

async fn federation(pool: sqlx::PgPool) -> Arc<Federation> {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    Federation::new(services, FederationConfig::default()).unwrap()
}

async fn assert_accepted(fed: &Federation, pdu: &Pdu) {
    let id = pdu.event_id().to_owned();
    let known = fed.events_by_id(std::slice::from_ref(&id)).await.unwrap();
    assert!(!known[&id].rejected());
}

/// An event that is here as an accepted one is history too. A server that takes too long to give
/// what came before it says nothing about the event: others name it as an auth event, and would
/// be refused with it.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_accepted_event_stays_that_when_its_history_comes_too_late(pool: sqlx::PgPool) {
    let fed = federation(pool).await;
    let rules = room_version::rules(&RoomVersionId::V12).unwrap();
    let unknown = event_id!("$c29tZXRoaW5nLXRoYXQtaXMtbm90LWhlcmUtYXQtYWxsISE");
    let (remote, pdu) = accepted_outlier(&fed, &rules, unknown, None).await;

    let until = Instant::now();
    let arrival = Arrival::Alone { until };
    fed.process_pdu_inner(&remote.name, pdu.clone(), &rules, true, arrival, Some(-5))
        .await
        .expect_err("the time is over");
    assert_accepted(&fed, &pdu).await;
}

/// Nor does it become a rejected one when an auth event cannot be had, but it is tried again.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_accepted_event_that_cannot_be_checked_is_tried_again(pool: sqlx::PgPool) {
    let fed = federation(pool).await;
    let rules = room_version::rules(&RoomVersionId::V12).unwrap();
    let unknown = event_id!("$c29tZXRoaW5nLXRoYXQtaXMtbm90LWhlcmUtYXQtYWxsISE");
    let (remote, pdu) = accepted_outlier(&fed, &rules, unknown, Some(unknown)).await;

    let states = StatesAfter::default();
    let arrival = Arrival::Fetched {
        states: &states,
        quiet: true,
    };
    let outcome = fed
        .process_pdu_inner(&remote.name, pdu.clone(), &rules, false, arrival, None)
        .await
        .unwrap();
    assert!(matches!(outcome, Outcome::Rejected(_)));
    assert_accepted(&fed, &pdu).await;
    let due = fed.services.store.events_awaiting_auth_due(i64::MAX, 10);
    let due: Vec<_> = (due.await.unwrap().into_iter())
        .map(|e| e.event_id)
        .collect();
    assert_eq!(due, [pdu.event_id()]);
}
