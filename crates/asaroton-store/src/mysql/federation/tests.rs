use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedServerName, RoomVersionId, ServerName, event_id,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{
    DestinationState, DiscoveryEntry, EventState, FederationStore, OutboxItem, OutboxKind,
    PersistEvent, RoomInfo,
};

use crate as asaroton_store;

include!("../../../tests/fixtures/discovery.rs");

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_discovery_test"]
async fn old_results_of_discovery_are_forgotten() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    check_prune_discovery(&db).await;
    db.close().await;
}

fn servers() -> [OwnedServerName; 2] {
    [
        server_name!("one.test").to_owned(),
        server_name!("two.test:8448").to_owned(),
    ]
}

fn typing(active: bool) -> Value {
    json!({"edu_type":"m.typing","content":{"room_id":"!r:local.test","user_id":"@a:local.test","typing":active}})
}

async fn pending(db: &MySqlStore, server: &ServerName) -> Vec<OutboxItem> {
    db.outbox_for(server, usize::MAX, usize::MAX, &[])
        .await
        .unwrap()
}

fn retry() -> DestinationState {
    DestinationState {
        failure_ts: Some(100),
        retry_last_ts: Some(200),
        retry_interval_ms: 36000,
        last_successful_ts: Some(42),
        last_failure: Some("retry 雪".into()),
    }
}

fn urgent() -> Value {
    json!({"edu_type":"m.direct_to_device","content":{"seq":77}})
}

fn discovery() -> DiscoveryEntry {
    DiscoveryEntry {
        server_name: server_name!("one.test").to_owned(),
        host: "fed.one.test".into(),
        port: 64444,
        host_header: "one.test:64444".into(),
        tls_name: "one.test".into(),
        expires_ts: 5678,
    }
}

async fn check_replacement(db: &MySqlStore, peer: &MySqlStore) {
    let dest = servers();
    let old = typing(true);
    let new = typing(false);
    db.enqueue_edu(&dest, &old).await.unwrap();
    let old_ids = [
        pending(db, &dest[0]).await[0].id,
        pending(db, &dest[1]).await[0].id,
    ];
    // Fail the second insert after the first old update was replaced in the transaction.
    sqlx::raw_sql(
        "CREATE TRIGGER reject_fanout BEFORE INSERT ON federation_outbox FOR EACH ROW
        BEGIN IF NEW.destination_pk=(SELECT id FROM federation_destinations WHERE destination='two.test:8448')
        THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='synthetic queue failure'; END IF; END",
    )
    .execute(&db.pool)
    .await.unwrap();
    assert!(db.enqueue_edu(&dest, &new).await.is_err());
    assert!(db.enqueue_pdu(&dest, event_id!("$rollback")).await.is_err());
    sqlx::raw_sql("DROP TRIGGER reject_fanout")
        .execute(&db.pool)
        .await
        .unwrap();
    for (server, id) in dest.iter().zip(old_ids) {
        let batch = pending(db, server).await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            (batch[0].id, &batch[0].kind),
            (id, &OutboxKind::Edu(old.clone()))
        );
    }
    let reversed = [dest[1].clone(), dest[0].clone()];
    let (a, b) = tokio::join!(
        db.enqueue_edu(&dest, &old),
        peer.enqueue_edu(&reversed, &new)
    );
    a.unwrap();
    b.unwrap();
    peer.delete_outbox_items(&old_ids).await.unwrap();
    let left = pending(db, &dest[0]).await;
    let right = pending(db, &dest[1]).await;
    assert_eq!((left.len(), right.len()), (1, 1));
    assert_eq!(left[0].kind, right[0].kind);
    assert!(left[0].kind == OutboxKind::Edu(old) || left[0].kind == OutboxKind::Edu(new));
    db.delete_outbox_items(&[left[0].id, right[0].id])
        .await
        .unwrap();
}

async fn queue(db: &MySqlStore) {
    let dest = servers();
    for event in [event_id!("$first"), event_id!("$last")] {
        db.enqueue_pdu(&dest, event).await.unwrap();
    }
    let receipt = json!({"edu_type":"m.receipt","content":{"n":2}});
    let priority = urgent();
    for edu in [&receipt, &priority] {
        db.enqueue_edu(&dest, edu).await.unwrap();
    }
    let presence = |names: &[&str], n: i32| {
        json!({"edu_type":"m.presence","content":{"push":
        names.iter().map(|name| json!({"user_id":name,"seq":n})).collect::<Vec<_>>()}})
    };
    for edu in [
        presence(&["a"], 1),
        presence(&["a", "b"], 2),
        presence(&["a"], 3),
    ] {
        db.enqueue_edu(&dest[..1], &edu).await.unwrap();
    }
    let edus = db.outbox_for(&dest[0], 0, usize::MAX, &[]).await.unwrap();
    let expected = [
        receipt.clone(),
        priority,
        presence(&["a", "b"], 2),
        presence(&["a"], 3),
    ];
    assert_eq!(
        edus.iter().map(|row| row.kind.clone()).collect::<Vec<_>>(),
        expected.map(OutboxKind::Edu)
    );
    assert_eq!(
        db.outbox_for(&dest[0], 0, 1, &["M.DIRECT_TO_DEVICE"])
            .await
            .unwrap()[0]
            .kind,
        OutboxKind::Edu(receipt)
    );
    assert_eq!(db.outbox_for(&dest[0], 2, 0, &[]).await.unwrap().len(), 2);
    db.set_destination_state(&dest[0], &retry()).await.unwrap();
}

async fn pruning(db: &MySqlStore) {
    let destinations = [
        server_name!("dead.test").to_owned(),
        server_name!("threshold.test").to_owned(),
    ];
    let local = user_id!("@alice:local.test");
    let key = SigningKey::from_seed(&[99; 32], "prune").unwrap();
    let mut newest = Vec::new();
    for room in [room_id!("!one:local.test"), room_id!("!two:local.test")] {
        db.create_room(RoomInfo {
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
            .origin_server_ts(MilliSecondsSinceUnixEpoch(1u32.into()))
            .depth(1u32.into())
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &key,
                local.server_name(),
            )
            .unwrap();
        let latest = PduBuilder::new(local.to_owned(), TimelineEventType::RoomMessage)
            .room_id(room.to_owned())
            .prev_events([create.event_id().to_owned()])
            .auth_events([create.event_id().to_owned()])
            .content(&json!({"msgtype":"m.text","body":"newest"}))
            .unwrap()
            .origin_server_ts(MilliSecondsSinceUnixEpoch(2u32.into()))
            .depth(2u32.into())
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &key,
                local.server_name(),
            )
            .unwrap();
        let mut state = EventState::New {
            prev: None,
            delta: vec![],
        };
        newest.push(OutboxKind::Pdu(latest.event_id().to_owned()));
        for pdu in [create, latest] {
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
    db.enqueue_pdu(&destinations, event_id!("$unavailable"))
        .await
        .unwrap();
    db.enqueue_edu(&destinations, &urgent()).await.unwrap();
    // MySQL itself cannot read JSON of more than 100 levels.
    let deep = (0..120).fold(json!(1), |inside, _| json!([inside]));
    for kind in ["m.direct_to_device", "m.device_list_update"] {
        let edu = json!({"edu_type":kind,"content":{"user_id":local,"deep":deep}});
        db.enqueue_edu(&destinations, &edu).await.unwrap();
        if kind == "m.device_list_update" {
            newest.push(OutboxKind::Edu(edu));
        }
    }
    for (server, ts) in destinations.iter().zip([10, 99]) {
        db.set_destination_state(
            server,
            &DestinationState {
                failure_ts: Some(ts),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    assert_eq!(db.prune_dead_outbox(99).await.unwrap(), 5);
    assert_eq!(db.prune_dead_outbox(99).await.unwrap(), 0);
    assert_eq!(
        pending(db, &destinations[0])
            .await
            .into_iter()
            .map(|row| row.kind)
            .collect::<Vec<_>>(),
        newest
    );
    assert_eq!(pending(db, &destinations[1]).await.len(), 8);
}

fn response() -> Value {
    json!({"pdus":{"$kept":{"value":"雪\u{0000}"}}})
}
fn invite() -> Vec<Value> {
    vec![json!({"type":"m.room.name","content":{"name":"invitée"}})]
}
fn txn_id() -> String {
    format!("{}A", "prefix".repeat(900))
}

async fn caches(db: &MySqlStore, peer: &MySqlStore) {
    let [one, two] = servers();
    let id = txn_id();
    db.store_received_transaction(&one, "expire", &json!(1))
        .await
        .unwrap();
    sqlx::query(
        "UPDATE federation_received_transactions SET received_ts=123 WHERE transaction_id='expire'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    db.store_received_transaction(&one, "expire", &json!(2))
        .await
        .unwrap();
    assert_eq!(
        db.received_transaction(&one, "expire").await.unwrap(),
        Some(json!(2))
    );
    assert_eq!(db.prune_received_transactions(123).await.unwrap(), 0);
    assert_eq!(db.prune_received_transactions(124).await.unwrap(), 1);
    db.store_received_transaction(&one, &id, &response())
        .await
        .unwrap();
    db.store_received_transaction(&two, &id, &Value::Null)
        .await
        .unwrap();
    db.store_received_transaction(&one, &id.to_lowercase(), &json!(3))
        .await
        .unwrap();
    db.set_discovery(&DiscoveryEntry {
        port: 0,
        ..discovery()
    })
    .await
    .unwrap();
    db.set_discovery(&discovery()).await.unwrap();
    let (room, user) = (room_id!("!remote:local.test"), user_id!("@u:local.test"));
    let first = vec![json!({"seq":1})];
    let last = invite();
    let (a, b) = tokio::join!(
        db.set_invite_state(room, user, &first, None),
        peer.set_invite_state(room, user, &last, None)
    );
    a.unwrap();
    b.unwrap();
    let got = db.get_invite_state(room, user).await.unwrap().unwrap();
    assert!(got == first || got == last);
    db.delete_invite_state(room, user).await.unwrap();
    assert_eq!(db.get_invite_state(room, user).await.unwrap(), None);
    db.set_invite_state(room, user, &last, None).await.unwrap();
}

async fn verify(db: &MySqlStore) -> Vec<OutboxItem> {
    let [one, two] = servers();
    let batch = db
        .outbox_for(&one, 1, 1, &["m.direct_to_device"])
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(
        batch[0].kind,
        OutboxKind::Pdu(event_id!("$first").to_owned())
    );
    assert_eq!(batch[1].kind, OutboxKind::Edu(urgent()));
    assert_eq!(pending(db, &one).await.len(), 6);
    assert_eq!(pending(db, &two).await.len(), 4);
    assert_eq!(db.destination_state(&one).await.unwrap(), retry());
    assert_eq!(
        db.destination_state(&two).await.unwrap(),
        DestinationState::default()
    );
    assert_eq!(
        db.destination_state(server_name!("unseen.test"))
            .await
            .unwrap(),
        DestinationState::default()
    );
    assert_eq!(
        db.outbox_destinations().await.unwrap(),
        [
            server_name!("dead.test").to_owned(),
            one.clone(),
            server_name!("threshold.test").to_owned(),
            two.clone()
        ]
    );
    assert_eq!(pending(db, server_name!("dead.test")).await.len(), 3);
    assert_eq!(pending(db, server_name!("threshold.test")).await.len(), 8);
    let id = txn_id();
    assert_eq!(
        db.received_transaction(&one, &id).await.unwrap(),
        Some(response())
    );
    assert_eq!(
        db.received_transaction(&two, &id).await.unwrap(),
        Some(Value::Null)
    );
    assert_eq!(
        db.received_transaction(&one, &id.to_lowercase())
            .await
            .unwrap(),
        Some(json!(3))
    );
    assert_eq!(db.received_transaction(&one, "expire").await.unwrap(), None);
    assert_eq!(db.get_discovery(&one).await.unwrap(), Some(discovery()));
    assert_eq!(db.get_discovery(&two).await.unwrap(), None);
    assert_eq!(
        db.get_invite_state(room_id!("!remote:local.test"), user_id!("@u:local.test"))
            .await
            .unwrap(),
        Some(invite())
    );
    batch
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_federation_test"]
async fn queues_and_federation_state_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (schema, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    )
    .fetch_one(&mut conn)
    .await.unwrap();
    conn.close().await.unwrap();
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_FEDERATION").as_deref() {
        Ok("1") => {
            assert_eq!(schema, "asaroton_federation_restored_test");
            let db = crate::mysql::tests::read_only_store(&url).await;
            verify(&db).await;
            db.close().await;
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((schema.as_str(), tables), ("asaroton_federation_test", 0));
            let db = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            check_replacement(&db, &peer).await;
            queue(&db).await;
            pruning(&db).await;
            caches(&db, &peer).await;
            let before = verify(&db).await;
            db.close().await;
            peer.close().await;
            let fresh = MySqlStore::connect(&url, 1).await.unwrap();
            assert_eq!(verify(&fresh).await, before);
            fresh.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_FEDERATION value"),
    }
}
