use std::time::Duration;

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId,
    RoomVersionId, UserId, event_id, events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};
use tokio::time::timeout;

use super::{MySqlStore, Receipt, write_receipt};
use crate::{EventState, PersistEvent, RoomInfo};

fn receipt(
    room: &RoomId,
    user: &UserId,
    ty: &str,
    thread: Option<&str>,
    event: &EventId,
    ts: i64,
) -> Receipt {
    Receipt {
        room_id: room.to_owned(),
        user_id: user.to_owned(),
        receipt_type: ty.into(),
        thread_id: thread.map(str::to_owned),
        event_id: event.to_owned(),
        data: json!({"ts":ts, "extension":{"value":"雪\0❄", "n":u64::MAX}}),
        stream_id: -999, // Only the store assigns this field.
    }
}

fn signed_events(room: &RoomId) -> (Pdu, Pdu) {
    let author = user_id!("@author:example.org");
    let signing_key = SigningKey::from_seed(&[0x72; 32], "receipts").unwrap();
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    let sign = |builder: PduBuilder, time: u32| {
        builder
            .room_id(room.to_owned())
            .origin_server_ts(MilliSecondsSinceUnixEpoch(time.into()))
            .depth(time.into())
            .build(&rules, &signing_key, server_name!("example.org"))
            .unwrap()
    };
    let create = sign(
        PduBuilder::new(author.to_owned(), TimelineEventType::RoomCreate)
            .state_key("")
            .content(&json!({"creator":author,"room_version":"10"}))
            .unwrap(),
        1,
    );
    let next = sign(
        PduBuilder::new(author.to_owned(), TimelineEventType::RoomMessage)
            .prev_events([create.event_id().to_owned()])
            .auth_events([create.event_id().to_owned()])
            .content(&json!({"msgtype":"m.text","body":"read"}))
            .unwrap(),
        2,
    );
    (create, next)
}

async fn publish_events(store: &MySqlStore, first: &Pdu, next: &Pdu) {
    let room = first.room_id();
    assert!(
        store
            .create_room(RoomInfo {
                room_id: room.to_owned(),
                room_version: RoomVersionId::V10,
                creator: Some(first.sender().to_owned()),
                created_ts: 1,
                is_public: false,
            })
            .await
            .unwrap()
    );
    let write = |pdu: &Pdu, state| PersistEvent {
        pdu: pdu.clone(),
        state,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    };
    let written = store
        .persist_timeline_event(&write(
            first,
            EventState::New {
                prev: None,
                delta: vec![(
                    (ruma::events::StateEventType::RoomCreate, String::new()),
                    first.event_id().to_owned(),
                )],
            },
        ))
        .await
        .unwrap();
    assert_eq!(written.stream_ordering, 1);
    assert_eq!(
        store
            .persist_timeline_event(&write(
                next,
                EventState::Existing(written.state_group.unwrap())
            ))
            .await
            .unwrap()
            .stream_ordering,
        2
    );
}

async fn check_publication(writer: &MySqlStore, peer: &MySqlStore, reader: &MySqlStore) {
    let room = room_id!("!publication:example.org");
    let user = user_id!("@writer:example.org");
    let event = event_id!("$late");
    for (held, later, commit) in [
        ("committed", "following", true),
        ("rolled back", "last", false),
    ] {
        let start = reader.stream_positions().await.unwrap().receipts;
        let pending = receipt(room, user, held, None, event, 1);
        let mut tx = writer.pool.begin().await.unwrap();
        assert_eq!(
            write_receipt(&mut tx, &pending).await.unwrap(),
            Some(start + 1)
        );
        let waiting = peer.set_receipt(receipt(room, user, later, None, event, 2));
        tokio::pin!(waiting);
        assert!(
            timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err()
        );
        assert_eq!(reader.stream_positions().await.unwrap().receipts, start);
        assert_eq!(reader.max_receipt_stream_id().await.unwrap(), start);
        assert_eq!(
            reader.receipts_since(start, 100).await.unwrap(),
            Vec::<Receipt>::new()
        );
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let last = waiting.await.unwrap().unwrap();
        assert_eq!(last, start + 1 + i64::from(commit));
        let receipts = reader.receipts_since(start, 10).await.unwrap();
        let types: Vec<_> = receipts.iter().map(|r| r.receipt_type.as_str()).collect();
        if commit {
            assert_eq!(types, [held, later]);
        } else {
            assert_eq!(types, [later]);
        }
    }
}

async fn check_rollback(
    raw: &mut MySqlConnection,
    store: &MySqlStore,
    reader: &MySqlStore,
    previous: &Receipt,
) {
    let start = reader.stream_positions().await.unwrap().receipts;
    // Fail the public write between reserving its stream position and replacing the receipt.
    sqlx::raw_sql(
        "CREATE TRIGGER reject_receipt BEFORE UPDATE ON receipts FOR EACH ROW
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='receipt fixture rejection'",
    )
    .execute(&mut *raw)
    .await
    .unwrap();
    let mut attempted = previous.clone();
    attempted.event_id = event_id!("$next").to_owned();
    assert!(store.set_receipt(attempted).await.is_err());
    sqlx::raw_sql("DROP TRIGGER reject_receipt")
        .execute(raw)
        .await
        .unwrap();
    assert_eq!(reader.stream_positions().await.unwrap().receipts, start);
    assert_eq!(reader.max_receipt_stream_id().await.unwrap(), start);
    assert!(
        reader
            .user_receipts(&previous.room_id, &previous.user_id)
            .await
            .unwrap()
            .contains(previous)
    );
}

struct Fixture {
    room: OwnedRoomId,
    other_room: OwnedRoomId,
    alice: OwnedUserId,
    bob: OwnedUserId,
    lower: String,
    create: Pdu,
    message: Pdu,
    values: [Receipt; 10],
}

impl Fixture {
    fn new() -> Self {
        let prefix = "x".repeat(3300);
        let room = OwnedRoomId::try_from(format!("!{prefix}A:example.org")).unwrap();
        let other_room = OwnedRoomId::try_from(format!("!{prefix}a:example.org")).unwrap();
        let alice = OwnedUserId::try_from(format!("@{prefix}a:example.org")).unwrap();
        let bob = OwnedUserId::try_from(format!("@{prefix}b:example.org")).unwrap();
        let long = "雪".repeat(1100);
        let upper = format!("{long}X ");
        let lower = format!("{long}x ");
        let unknown = OwnedEventId::try_from(format!("${long}missing")).unwrap();
        let (create, message) = signed_events(&room);
        let early = create.event_id();
        let late = message.event_id();

        let mut values = [
            receipt(&room, &alice, "m.read", None, late, 99),
            receipt(&room, &alice, "m.read.private", None, late, 100),
            receipt(&room, &alice, "m.read", Some("main"), early, 101),
            receipt(&room, &alice, "m.read", Some(&upper), &unknown, 102),
            receipt(&room, &alice, "m.read", Some(&lower), late, 103),
            receipt(&other_room, &alice, "m.read.private", None, early, 104),
            receipt(&room, &bob, "m.read", None, early, 105),
            receipt(&room, &alice, &upper, None, early, 106),
            receipt(&room, &alice, &lower, None, early, 107),
            // The last submission replaces the unthreaded public one, as the events are not known yet.
            receipt(&room, &alice, "m.read", None, early, 1),
        ];
        let extension = (0..105).fold(json!("retained"), |value, _| {
            serde_json::Value::Array(vec![value])
        });
        values[7].data["org.example.deep"] = extension;
        for (pos, receipt) in (1..).zip(&mut values) {
            receipt.stream_id = pos;
        }
        Self {
            room,
            other_room,
            alice,
            bob,
            lower,
            create,
            message,
            values,
        }
    }

    async fn persist(&self, writer: &MySqlStore, reader: &MySqlStore) {
        assert_eq!(reader.max_receipt_stream_id().await.unwrap(), 0);
        for expected in &self.values {
            let mut receipt = expected.clone();
            receipt.stream_id = -999;
            if expected.stream_id == 10 {
                receipt.thread_id = Some(String::new());
            }
            assert_eq!(
                writer.set_receipt(receipt).await.unwrap(),
                Some(expected.stream_id)
            );
        }
        assert_eq!(
            reader.user_read_positions(&self.alice).await.unwrap(),
            Vec::new()
        );
        publish_events(writer, &self.create, &self.message).await;
    }

    async fn verify(&self, reader: &MySqlStore) {
        let Self {
            room,
            other_room,
            alice,
            bob,
            lower,
            values,
            ..
        } = self;
        assert_eq!(
            reader.user_read_positions(alice).await.unwrap(),
            [
                (room.clone(), None, 2),
                (room.clone(), Some("main".into()), 1),
                (room.clone(), Some(lower.clone()), 2),
                (room.clone(), None, 1),
            ]
        );
        assert_eq!(
            reader.receipts_for_room_through(room, 2, 5).await.unwrap(),
            values[2..5]
        );
        assert_eq!(
            reader.receipts_for_room_through(room, 5, 5).await.unwrap(),
            Vec::<Receipt>::new()
        );
        assert_eq!(
            reader.receipts_for_room(room, 7).await.unwrap(),
            values[7..]
        );
        assert_eq!(reader.receipts_since(1, 2).await.unwrap(), values[1..3]);
        assert_eq!(reader.receipts_since(1, 9).await.unwrap(), values[1..]);
        assert_eq!(
            reader.receipts_since(0, 0).await.unwrap(),
            Vec::<Receipt>::new()
        );
        assert_eq!(
            reader.user_receipts(room, bob).await.unwrap(),
            [values[6].clone()]
        );
        let candidates = [other_room.clone(), room.clone(), room.clone()];
        assert_eq!(
            reader
                .rooms_with_receipts_since(&candidates, 1)
                .await
                .unwrap(),
            [room.clone(), other_room.clone()]
        );
        assert_eq!(
            reader
                .rooms_with_receipts_since(&candidates, 6)
                .await
                .unwrap(),
            std::slice::from_ref(room)
        );
        assert_eq!(
            reader.rooms_with_receipts_since(&[], 0).await.unwrap(),
            Vec::<OwnedRoomId>::new()
        );

        assert_eq!(reader.max_receipt_stream_id().await.unwrap(), 13);
        assert_eq!(reader.stream_positions().await.unwrap().receipts, 13);
        assert_eq!(
            reader.receipts_since(0, usize::MAX).await.unwrap().len(),
            12
        );
        assert_eq!(
            reader.user_receipts(room, alice).await.unwrap(),
            values
                .iter()
                .skip(1)
                .filter(|r| r.user_id == *alice && r.room_id == *room)
                .cloned()
                .collect::<Vec<_>>()
        );
        let tail = reader.receipts_since(10, usize::MAX).await.unwrap();
        assert_eq!(
            tail.iter()
                .map(|r| (r.stream_id, r.receipt_type.as_str()))
                .collect::<Vec<_>>(),
            [(11, "committed"), (12, "following"), (13, "last")]
        );
    }
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_receipts_test"]
async fn receipt_publication_and_reads_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables): (String,i64)= sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    let fixture = Fixture::new();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_RECEIPTS").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_receipts_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_receipts_test", 0));
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            let reader = MySqlStore::connect(&url, 1).await.unwrap();
            fixture.persist(&writer, &reader).await;
            check_publication(&writer, &peer, &reader).await;
            check_rollback(&mut raw, &writer, &reader, &fixture.values[9]).await;
            writer.close().await;
            peer.close().await;
            reader.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_RECEIPTS value"),
    };
    raw.close().await.unwrap();
    fixture.verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/receipts_forward.rs"]
mod receipts_forward;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_receipts_forward_test"]
async fn a_receipt_only_goes_forward() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    receipts_forward::check(&db).await;
    db.close().await;
}
