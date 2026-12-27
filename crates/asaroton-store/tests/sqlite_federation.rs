//! Exercise the federation sender's durable store contract against a real SQLite file.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    DestinationState, DiscoveryEntry, EventState, FederationStore, OutboxItem, OutboxKind,
    PersistEvent, RoomInfo, sqlite::SqliteStore,
};
use ruma::{
    OwnedEventId, RoomVersionId, ServerName, event_id, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, SqliteConnection};
use tempfile::tempdir;

include!("fixtures/discovery.rs");

#[tokio::test]
async fn old_results_of_discovery_are_forgotten() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    check_prune_discovery(&SqliteStore::connect(&url).await.unwrap()).await;
}

async fn pending(db: &SqliteStore, server: &ServerName) -> Vec<OutboxItem> {
    db.outbox_for(server, usize::MAX, usize::MAX, &[])
        .await
        .unwrap()
}

fn typing(room: &str, user: &str, active: bool) -> Value {
    json!({"edu_type":"m.typing","content":{"room_id":room,"user_id":user,"typing":active}})
}

#[tokio::test]
async fn retry_reopens_the_same_batch_and_acknowledges_only_selected_items() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let destinations = [
        server_name!("one.test").to_owned(),
        server_name!("two.test:8448").to_owned(),
    ];
    let [one, two] = &destinations;
    let urgent = json!({"edu_type":"m.direct_to_device","content":{"id":7}});
    let receipt = json!({"edu_type":"m.receipt","content":{"n":2}});
    let first = event_id!("$first");
    let later = event_id!("$later");
    for id in [first, later] {
        db.enqueue_pdu(&destinations, id).await.unwrap();
    }
    for edu in [&receipt, &urgent] {
        db.enqueue_edu(&destinations, edu).await.unwrap();
    }
    let retry = DestinationState {
        failure_ts: Some(1),
        retry_last_ts: Some(2),
        retry_interval_ms: 600_000,
        last_successful_ts: Some(0),
        last_failure: Some("remote unavailable".into()),
    };
    db.set_destination_state(one, &retry).await.unwrap();
    let urgent_first = ["m.direct_to_device"];
    let batch = db.outbox_for(one, 1, 1, &urgent_first).await.unwrap();
    let all_other = pending(&db, two).await;
    assert_eq!(batch[0].kind, OutboxKind::Pdu(first.to_owned()));
    assert_eq!(batch[1].kind, OutboxKind::Edu(urgent));
    assert_eq!(batch.len(), 2);
    assert_eq!(all_other.len(), 4);
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(db.outbox_destinations().await.unwrap(), destinations);
    assert_eq!(db.destination_state(one).await.unwrap(), retry);
    assert_eq!(
        db.destination_state(two).await.unwrap(),
        DestinationState::default()
    );
    // The federation sender derives its transaction ID from the IDs and timestamps. Both survive.
    assert_eq!(
        db.outbox_for(one, 1, 1, &urgent_first).await.unwrap(),
        batch
    );
    let ids: Vec<_> = batch.iter().map(|r| r.id).collect();
    db.delete_outbox_items(&ids).await.unwrap();
    db.delete_outbox_items(&ids).await.unwrap();
    let remaining: Vec<_> = pending(&db, one)
        .await
        .into_iter()
        .map(|r| r.kind)
        .collect();
    assert_eq!(
        remaining,
        vec![OutboxKind::Pdu(later.to_owned()), OutboxKind::Edu(receipt)]
    );
    assert_eq!(pending(&db, two).await, all_other);
    let ids: Vec<_> = pending(&db, one).await.into_iter().map(|r| r.id).collect();
    db.delete_outbox_items(&ids).await.unwrap();
    assert_eq!(db.outbox_destinations().await.unwrap(), vec![two.clone()]);
    db.delete_outbox_items(&all_other.iter().map(|r| r.id).collect::<Vec<_>>())
        .await
        .unwrap();
    db.enqueue_pdu(std::slice::from_ref(two), first)
        .await
        .unwrap();
    assert!(pending(&db, two).await[0].id > all_other.iter().map(|r| r.id).max().unwrap());
}

#[tokio::test]
async fn a_failed_fanout_leaves_every_old_update_and_no_partial_new_pdu() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let dest = [
        server_name!("one.test").to_owned(),
        server_name!("two.test").to_owned(),
    ];
    let old = typing("!r:local.test", "@a:local.test", true);
    let new = typing("!r:local.test", "@a:local.test", false);
    db.enqueue_edu(&dest, &old).await.unwrap();
    let previous = [pending(&db, &dest[0]).await, pending(&db, &dest[1]).await];
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_second BEFORE INSERT ON federation_outbox
        WHEN NEW.destination = 'two.test' BEGIN SELECT RAISE(ABORT, 'unavailable'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(db.enqueue_edu(&dest, &new).await.is_err());
    assert!(db.enqueue_pdu(&dest, event_id!("$x")).await.is_err());
    for (server, expected) in dest.iter().zip(&previous) {
        assert_eq!(&pending(&db, server).await, expected);
    }
    sqlx::query("DROP TRIGGER fail_second")
        .execute(&mut conn)
        .await
        .unwrap();
    let second = SqliteStore::connect(&url).await.unwrap();
    let other_room = typing("!s:local.test", "@a:local.test", true);
    let (a, b) = tokio::join!(
        db.enqueue_edu(&dest, &new),
        second.enqueue_edu(&dest, &other_room)
    );
    a.unwrap();
    b.unwrap();
    let old_ids: Vec<_> = previous.iter().map(|r| r[0].id).collect();
    second.delete_outbox_items(&old_ids).await.unwrap();
    for server in &dest {
        let remaining: Vec<_> = pending(&db, server)
            .await
            .into_iter()
            .map(|r| r.kind)
            .collect();
        assert_eq!(remaining.len(), 2);
        assert!(remaining.contains(&OutboxKind::Edu(new.clone())));
        assert!(remaining.contains(&OutboxKind::Edu(other_room.clone())));
    }
    let both = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::join!(db.enqueue_edu(&dest, &old), both.enqueue_edu(&dest, &new));
    a.unwrap();
    b.unwrap();
    let rows = pending(&db, &dest[0]).await;
    assert_eq!(rows.len(), 2);
    let winner = &rows[1].kind;
    assert!(*winner == OutboxKind::Edu(old) || *winner == OutboxKind::Edu(new));
    assert_eq!(pending(&db, &dest[1]).await[1].kind, *winner);
}

#[tokio::test]
async fn presence_replacement_leaves_other_subjects_and_multiuser_batches_intact() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let dest = [
        server_name!("one.test").to_owned(),
        server_name!("two.test").to_owned(),
    ];
    let update = |user: &str, state: &str| json!({"user_id":user,"presence":state});
    let presence =
        |updates: Vec<Value>| json!({"edu_type":"m.presence","content":{"push":updates}});
    let old = presence(vec![update("@a:local.test", "online")]);
    let other = presence(vec![update("@b:local.test", "online")]);
    let multi = presence(vec![
        update("@a:local.test", "unavailable"),
        update("@b:local.test", "unavailable"),
    ]);
    let new = presence(vec![update("@a:local.test", "offline")]);
    for edu in [&old, &other, &multi] {
        db.enqueue_edu(&dest, edu).await.unwrap();
    }
    db.enqueue_edu(&dest[..1], &new).await.unwrap();
    for (server, expected) in dest
        .iter()
        .zip([vec![&other, &multi, &new], vec![&old, &other, &multi]])
    {
        let got: Vec<_> = pending(&db, server)
            .await
            .into_iter()
            .map(|r| r.kind)
            .collect();
        assert_eq!(
            got,
            expected
                .into_iter()
                .cloned()
                .map(OutboxKind::Edu)
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn dead_queue_pruning_keeps_newest_existing_pdu_per_room_and_destination() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let destinations = [
        server_name!("dead.test").to_owned(),
        server_name!("also-dead.test").to_owned(),
        server_name!("recovering.test").to_owned(),
        server_name!("healthy.test").to_owned(),
    ];
    let local = user_id!("@admin:local.test");
    let key = SigningKey::generate("lab").unwrap();
    let mut newest: Vec<OwnedEventId> = vec![];
    for room in [room_id!("!one:local.test"), room_id!("!two:local.test")] {
        db.create_room(&RoomInfo {
            room_id: room.to_owned(),
            creator: Some(local.to_owned()),
            room_version: RoomVersionId::V10,
            created_ts: 1,
            is_public: false,
        })
        .await
        .unwrap();
        let create = PduBuilder::new(local.to_owned(), TimelineEventType::RoomCreate)
            .room_id(room.to_owned())
            .state_key("")
            .content(&json!({"creator":local,"room_version":"10"}))
            .unwrap()
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &key,
                local.server_name(),
            )
            .unwrap();
        let message = PduBuilder::new(local.to_owned(), TimelineEventType::RoomMessage)
            .room_id(room.to_owned())
            .prev_events(vec![create.event_id().to_owned()])
            .content(&json!({"body":"last","msgtype":"m.text"}))
            .unwrap()
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &key,
                local.server_name(),
            )
            .unwrap();
        let mut state = EventState::New {
            prev: None,
            delta: vec![(
                (ruma::events::StateEventType::RoomCreate, String::new()),
                create.event_id().to_owned(),
            )],
        };
        newest.push(message.event_id().to_owned());
        for pdu in [create, message] {
            let item = db
                .persist_timeline_event(&PersistEvent {
                    pdu,
                    state,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
                .unwrap();
            db.enqueue_pdu(&destinations, &item.event_id).await.unwrap();
            state = EventState::Existing(item.state_group.unwrap());
        }
    }
    db.enqueue_pdu(&destinations, event_id!("$gone"))
        .await
        .unwrap();
    db.enqueue_edu(&destinations, &json!({"edu_type":"m.receipt","content":{}}))
        .await
        .unwrap();
    for (server, when) in destinations.iter().zip([1, 1, 100]) {
        db.set_destination_state(
            server,
            &DestinationState {
                failure_ts: Some(when),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    assert_eq!(db.prune_dead_outbox(100).await.unwrap(), 8);
    assert_eq!(db.prune_dead_outbox(100).await.unwrap(), 0);
    for server in &destinations[..2] {
        assert_eq!(
            pending(&db, server)
                .await
                .into_iter()
                .map(|r| r.kind)
                .collect::<Vec<_>>(),
            newest
                .iter()
                .cloned()
                .map(OutboxKind::Pdu)
                .collect::<Vec<_>>()
        );
    }
    for server in &destinations[2..] {
        assert_eq!(pending(&db, server).await.len(), 6);
    }
}

#[tokio::test]
async fn inbound_replay_answers_discovery_and_invitations_survive_restart() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("fed.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let (one, two) = (server_name!("one.test"), server_name!("two.test"));
    let first = json!({"pdus":{"$some":{}}});
    let second = json!({"pdus":{"$other":{"error":"gone"}}});
    db.store_received_transaction(one, "t", &first)
        .await
        .unwrap();
    db.store_received_transaction(two, "t", &second)
        .await
        .unwrap();
    let entry = DiscoveryEntry {
        server_name: one.to_owned(),
        host: "fed.one.test".into(),
        port: 8448,
        host_header: "one.test".into(),
        tls_name: "one.test".into(),
        expires_ts: 123,
    };
    db.set_discovery(&entry).await.unwrap();
    let (room, user) = (room_id!("!r:local.test"), user_id!("@a:local.test"));
    let state = vec![json!({"type":"m.room.name","content":{"name":"private"}})];
    db.set_invite_state(room, user, &state, None).await.unwrap();
    db.close().await;
    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        db.received_transaction(one, "t").await.unwrap(),
        Some(first)
    );
    assert_eq!(
        db.received_transaction(two, "t").await.unwrap(),
        Some(second.clone())
    );
    assert_eq!(db.get_discovery(one).await.unwrap(), Some(entry));
    assert_eq!(db.get_invite_state(room, user).await.unwrap(), Some(state));
    db.delete_invite_state(room, user).await.unwrap();
    assert_eq!(db.get_invite_state(room, user).await.unwrap(), None);
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query(
        "UPDATE federation_received_transactions SET received_ts=123 WHERE origin='one.test'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(db.prune_received_transactions(123).await.unwrap(), 0);
    assert_eq!(db.prune_received_transactions(124).await.unwrap(), 1);
    assert_eq!(db.received_transaction(one, "t").await.unwrap(), None);
    assert_eq!(
        db.received_transaction(two, "t").await.unwrap(),
        Some(second)
    );
}
