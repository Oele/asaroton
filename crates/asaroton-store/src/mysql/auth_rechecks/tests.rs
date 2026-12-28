use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId, RoomVersionId, event_id,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{AwaitingAuth, EventState, OldHistory, PersistEvent, RoomInfo, RoomStore};

fn outlier(room: &RoomId, depth: u32) -> Pdu {
    PduBuilder::new(
        user_id!("@sender:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .depth(depth.into())
    .origin_server_ts(MilliSecondsSinceUnixEpoch(depth.into()))
    .content(&json!({"body":"pending","msgtype":"m.text"}))
    .unwrap()
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x32; 32], "retry").unwrap(),
        server_name!("example.org"),
    )
    .unwrap()
    .with_rejected(true)
}

async fn save(db: &MySqlStore, pdu: &Pdu) {
    db.persist_event(PersistEvent {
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
}

fn service_id(suffix: &str) -> String {
    format!("{}{}", "雪".repeat(1500), suffix)
}

async fn write(db: &MySqlStore, peer: &MySqlStore) {
    let room = room_id!("!keep:example.org");
    let other = room_id!("!remove:example.org");
    let unknown = room_id!("!unseen:example.org");
    let origin = server_name!("origin.example");
    for id in [room, other] {
        db.create_room(RoomInfo {
            room_id: id.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 0,
        })
        .await
        .unwrap();
    }
    let pending = outlier(room, 7);
    let absent = event_id!("$missing");
    db.await_auth(pending.event_id(), room, origin, 5, 20)
        .await
        .unwrap();
    db.await_auth(
        pending.event_id(),
        other,
        server_name!("other.example"),
        1,
        1,
    )
    .await
    .unwrap();
    db.await_auth(absent, room, origin, 8, 5).await.unwrap();
    assert_eq!(db.events_awaiting_auth_due(1, 10).await.unwrap(), []);
    assert_eq!(
        db.events_awaiting_auth_due(5, 10).await.unwrap()[0].event_id,
        absent
    );
    assert_eq!(
        db.events_awaiting_auth_due(20, 1).await.unwrap()[0].event_id,
        pending.event_id()
    );
    assert_eq!(
        db.set_aside_ids(room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    save(db, &pending).await;

    let (a, b) = tokio::join!(
        db.reschedule_awaiting_auth(pending.event_id(), 90),
        peer.reschedule_awaiting_auth(pending.event_id(), 90)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(db.events_awaiting_auth_due(89, 10).await.unwrap().len(), 1);
    db.hasten_awaiting_auth(room, 10).await.unwrap();
    assert_eq!(
        db.events_awaiting_auth_due(5, 10).await.unwrap()[0].event_id,
        absent
    );

    let purged = outlier(other, 12);
    save(db, &purged).await;
    db.await_auth(purged.event_id(), other, origin, 3, 5)
        .await
        .unwrap();
    let wrong = outlier(other, 14);
    save(db, &wrong).await;
    db.await_auth(wrong.event_id(), unknown, origin, 4, 5)
        .await
        .unwrap();
    assert_eq!(
        db.set_aside_ids(unknown).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        db.purge_history(other, &OldHistory::before(i64::MAX))
            .await
            .unwrap(),
        2
    );
    assert!(
        db.events_awaiting_auth_due(10, 10)
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.event_id == wrong.event_id())
    );
    db.purge_room(unknown).await.unwrap();
    db.await_auth(event_id!("$temporary"), room, origin, 1, 1)
        .await
        .unwrap();
    db.forget_awaiting_auth(event_id!("$temporary"))
        .await
        .unwrap();
    db.forget_awaiting_auth(event_id!("$temporary"))
        .await
        .unwrap();
    db.set_appservice_position(&service_id("A"), 123)
        .await
        .unwrap();
    db.set_appservice_position(&service_id("a"), 43)
        .await
        .unwrap();
    db.set_appservice_position(&service_id("A "), 19)
        .await
        .unwrap();
    db.set_appservice_position(&service_id("A"), -4)
        .await
        .unwrap();
}

async fn verify(db: &MySqlStore) {
    let room = room_id!("!keep:example.org");
    let pending = outlier(room, 7);
    let expected = AwaitingAuth {
        event_id: pending.event_id().to_owned(),
        room_id: room.to_owned(),
        origin: server_name!("origin.example").to_owned(),
        first_ts: 5,
        tries: 2,
    };
    let due = db.events_awaiting_auth_due(i64::MAX, 10).await.unwrap();
    assert_eq!(due.len(), 2);
    assert_eq!(due[0], expected);
    assert_eq!(due[1].event_id, event_id!("$missing"));
    assert_eq!(
        db.events_awaiting_auth_due(10, 1).await.unwrap(),
        [expected]
    );
    assert_eq!(db.events_awaiting_auth_due(10, 0).await.unwrap(), []);
    assert!(db.events_awaiting_auth_due(10, -1).await.is_err());
    let aside = db.set_aside_ids(room).await.unwrap();
    let events = db.get_events(&aside).await.unwrap();
    assert_eq!(events.len(), 1);
    assert!(events[0].outlier && events[0].pdu.rejected());
    assert_eq!(
        events[0].pdu.to_federation_json(),
        pending.to_federation_json()
    );
    for (suffix, position) in [
        ("A", Some(-4)),
        ("a", Some(43)),
        ("A ", Some(19)),
        ("a ", None),
    ] {
        assert_eq!(
            db.appservice_position(&service_id(suffix)).await.unwrap(),
            position
        );
    }
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 retry queue fixture"]
async fn pending_events_and_consumers_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (database,tables):(String,i64)=sqlx::query_as("SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())").fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_PENDING").as_deref() {
        Ok("1") => {
            assert_eq!(database, "asaroton_pending_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((database.as_str(), tables), ("asaroton_pending_test", 0));
            let db = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            write(&db, &peer).await;
            peer.close().await;
            db.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_PENDING value"),
    };
    verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/awaiting.rs"]
mod awaiting;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_awaiting_test"]
async fn no_room_or_server_takes_the_whole_list() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    awaiting::check(&db).await;
    db.close().await;
}
