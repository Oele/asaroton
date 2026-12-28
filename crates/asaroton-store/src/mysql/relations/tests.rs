use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, redaction, room_version};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId, UserId, event_id,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, MySqlConnection};

use crate::mysql::{MIGRATOR, MySqlStore, migrations::CREATE_HISTORY};
use crate::{Direction, EventState, PersistEvent, StoredEvent, ThreadSummary};

fn event(
    room: &RoomId,
    sender: &UserId,
    time: u32,
    kind: TimelineEventType,
    content: &Value,
) -> Pdu {
    PduBuilder::new(sender.to_owned(), kind)
        .room_id(room.to_owned())
        .origin_server_ts(MilliSecondsSinceUnixEpoch(time.into()))
        .depth(time.into())
        .content(content)
        .unwrap()
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &SigningKey::from_seed(&[65; 32], "relation").unwrap(),
            server_name!("x"),
        )
        .unwrap()
}

fn reply(room: &RoomId, sender: &UserId, time: u32, kind: &str, target: &EventId) -> Pdu {
    event(
        room,
        sender,
        time,
        TimelineEventType::RoomMessage,
        &json!({"m.relates_to":{"rel_type":kind,"event_id":target},"body":"reply"}),
    )
}

fn fixture() -> Vec<Pdu> {
    let a = room_id!("!relations:x");
    let b = room_id!("!foreign:x");
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let carol = user_id!("@carol:x");
    let root = event(
        a,
        alice,
        1,
        TimelineEventType::RoomMessage,
        &json!({"body":"old root"}),
    );
    let nested = (0..108).fold(json!(true), |v, _| Value::Array(vec![v]));
    let deep = event(
        a,
        bob,
        2,
        TimelineEventType::RoomMessage,
        &json!({"nested":nested,
        "m.relates_to":{"rel_type":"m.thread","event_id":root.event_id()}}),
    );
    let direct = reply(a, bob, 3, "m.reference", root.event_id());
    let grand = reply(a, carol, 4, "m.replace", direct.event_id());
    let third = reply(a, bob, 5, "m.annotation", grand.event_id());
    let fourth = reply(a, carol, 6, "m.annotation", third.event_id());
    let other = event(
        a,
        carol,
        7,
        TimelineEventType::RoomMessage,
        &json!({"body":"second root"}),
    );
    let other_reply = reply(a, alice, 8, "m.thread", other.event_id());
    let foreign = reply(b, carol, 9, "m.thread", root.event_id());
    let promoted = reply(a, carol, 10, "m.thread", root.event_id());
    let redacted = reply(a, bob, 11, "m.annotation", root.event_id());
    vec![
        root,
        deep,
        direct,
        grand,
        third,
        fourth,
        other,
        other_reply,
        foreign,
        promoted,
        redacted,
    ]
}

fn write(pdu: &Pdu) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state: EventState::New {
            prev: None,
            delta: vec![],
        },
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

async fn legacy(conn: &mut MySqlConnection, events: &[Pdu]) {
    conn.execute(CREATE_HISTORY).await.unwrap();
    for migration in MIGRATOR.iter().take_while(|m| m.version <= 12) {
        conn.execute(migration.sql.clone()).await.unwrap();
        sqlx::query("INSERT INTO asaroton_mysql_migrations (version,checksum,description,success) VALUES (?,?,?,TRUE)")
            .bind(migration.version).bind(migration.checksum.as_ref()).bind(migration.description.as_ref())
            .execute(&mut *conn).await.unwrap();
    }
    for room in [room_id!("!relations:x"), room_id!("!foreign:x")] {
        sqlx::query("INSERT INTO rooms (room_id,room_version,created_ts) VALUES (?,'10',1)")
            .bind(room.as_str().as_bytes())
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let root_room: i64 = sqlx::query_scalar("SELECT id FROM rooms WHERE room_id='!relations:x'")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO state_groups (room_pk) VALUES (?)")
        .bind(root_room)
        .execute(&mut *conn)
        .await
        .unwrap();
    let group: i64 = sqlx::query_scalar("SELECT id FROM state_groups WHERE room_pk=?")
        .bind(root_room)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    for (pos, pdu) in [1i64, 2].into_iter().zip(&events[..2]) {
        sqlx::query("INSERT INTO events
            (room_pk,event_id,stream_ordering,event_type,sender,origin_server_ts,depth,topo,received_ts,json,state_group)
            VALUES (?,?,?,'m.room.message',?,?,?,?,?,?,?)")
            .bind(root_room).bind(pdu.event_id().as_str().as_bytes()).bind(pos).bind(pdu.sender().as_str().as_bytes())
            .bind(pos).bind(pos).bind(pos).bind(pos).bind(canonical::to_string(pdu.raw())).bind(group)
            .execute(&mut *conn).await.unwrap();
    }
    sqlx::query("UPDATE sync_stream_positions SET position=2 WHERE name='events'")
        .execute(&mut *conn)
        .await
        .unwrap();
}

async fn upgrade(url: &str, conn: &mut MySqlConnection, events: &[Pdu]) -> MySqlStore {
    legacy(conn, events).await;
    // A corrupt legacy PDU fails the migration instead of silently publishing
    // an incomplete index. A clean retry reuses the already committed table.
    sqlx::query("INSERT INTO events (room_pk,event_id,stream_ordering,event_type,sender,origin_server_ts,depth,topo,received_ts,json)
        SELECT id,'$damaged',-1,'m.room.message','@bob:x',1,1,1,1,'{' FROM rooms WHERE room_id='!relations:x'")
        .execute(&mut *conn).await.unwrap();
    assert!(matches!(
        MySqlStore::connect(url, 1).await,
        Err(crate::Error::Json(_))
    ));
    let success: bool =
        sqlx::query_scalar("SELECT success FROM asaroton_mysql_migrations WHERE version=14")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(!success);
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event_relations")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(count, 0);
    sqlx::query("DELETE FROM events WHERE event_id='$damaged'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let db = MySqlStore::connect(url, 1).await.unwrap();
    let rows = db.relation_summary(events[0].event_id()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event_id, events[1].event_id());
    db
}

fn positions(rows: Vec<StoredEvent>) -> Vec<i64> {
    rows.into_iter().map(|e| e.stream_ordering).collect()
}
fn threads(rows: Vec<ThreadSummary>) -> Vec<(i64, i64)> {
    rows.into_iter()
        .map(|t| (t.root.stream_ordering, t.latest_stream_ordering))
        .collect()
}

async fn populate(db: &MySqlStore, events: &[Pdu]) {
    for pdu in &events[2..9] {
        db.persist_timeline_event(&write(pdu)).await.unwrap();
    }
    let pdu = &events[9];
    let rejected = PersistEvent {
        state: EventState::Outlier,
        ..write(&pdu.with_rejected(true))
    };
    let form = db.persist_event(rejected).await.unwrap();
    assert_eq!(form.stream_ordering, 10);
    assert_eq!(
        db.relation_summary(events[0].event_id())
            .await
            .unwrap()
            .len(),
        2
    );
    let placed = db.persist_event(write(pdu)).await.unwrap();
    assert_eq!(placed.stream_ordering, 11);
    let redacted = &events[10];
    db.persist_timeline_event(&write(redacted)).await.unwrap();
    assert_eq!(
        db.relation_summary(events[0].event_id())
            .await
            .unwrap()
            .len(),
        4
    );
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    db.redact_event(
        redacted.event_id(),
        &redaction::redact_pdu(redacted, &rules, None).unwrap(),
    )
    .await
    .unwrap();
    db.redact_event(
        events[6].event_id(),
        &redaction::redact_pdu(&events[6], &rules, None).unwrap(),
    )
    .await
    .unwrap();
    let missing = reply(
        events[0].room_id(),
        user_id!("@bob:x"),
        12,
        "m.annotation",
        event_id!("$unknown"),
    );
    db.persist_timeline_event(&write(&missing)).await.unwrap();
    let malformed = event(
        events[0].room_id(),
        user_id!("@bob:x"),
        13,
        TimelineEventType::RoomMessage,
        &json!({"m.relates_to":{"event_id":events[0].event_id(),"rel_type":17}}),
    );
    db.persist_timeline_event(&write(&malformed)).await.unwrap();
}

async fn verify(db: &MySqlStore, events: &[Pdu]) {
    let room = events[0].room_id();
    let root = events[0].event_id();
    let direct = db
        .relations(
            room,
            root,
            None,
            None,
            false,
            None,
            None,
            Direction::Forwards,
            16,
        )
        .await
        .unwrap();
    assert_eq!(direct[0].pdu.raw(), events[1].raw());
    assert_eq!(positions(direct), [2, 3, 11]);
    assert_eq!(
        positions(
            db.relations(
                room,
                root,
                None,
                None,
                true,
                None,
                None,
                Direction::Forwards,
                16
            )
            .await
            .unwrap()
        ),
        [2, 3, 4, 5, 11]
    );
    assert_eq!(
        positions(
            db.relations(
                room,
                root,
                Some("m.annotation"),
                Some("m.room.message"),
                true,
                Some(3),
                Some(5),
                Direction::Forwards,
                1
            )
            .await
            .unwrap()
        ),
        [5]
    );
    assert_eq!(
        positions(
            db.relations(
                room,
                root,
                None,
                None,
                true,
                Some(11),
                Some(3),
                Direction::Backwards,
                2
            )
            .await
            .unwrap()
        ),
        [5, 4]
    );
    assert_eq!(
        db.relations(
            events[8].room_id(),
            root,
            None,
            None,
            true,
            None,
            None,
            Direction::Forwards,
            8
        )
        .await
        .unwrap()
        .len(),
        0
    );
    let summaries = db
        .relation_summaries(&[
            root.to_owned(),
            events[6].event_id().to_owned(),
            root.to_owned(),
        ])
        .await
        .unwrap();
    assert_eq!(summaries.len(), 2);
    assert_eq!(
        summaries[root]
            .iter()
            .map(|r| r.stream_ordering)
            .collect::<Vec<_>>(),
        [2, 3, 11]
    );
    let first = &summaries[root][0];
    assert_eq!(
        (
            first.rel_type.as_str(),
            first.event_type.as_str(),
            first.sender.as_str(),
            first.origin_server_ts
        ),
        ("m.thread", "m.room.message", "@bob:x", 2)
    );
    assert_eq!(
        summaries[events[6].event_id()][0].event_id,
        events[7].event_id()
    );
    assert_eq!(
        db.relation_summary(event_id!("$unknown"))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        threads(db.threads(room, None, None, 10).await.unwrap()),
        [(1, 11), (7, 8)]
    );
    assert_eq!(
        threads(
            db.threads(room, Some(user_id!("@bob:x")), None, 10)
                .await
                .unwrap()
        ),
        [(1, 11)]
    );
    assert_eq!(
        threads(
            db.threads(room, Some(user_id!("@alice:x")), None, 1)
                .await
                .unwrap()
        ),
        [(1, 11)]
    );
    let page = db.threads(room, None, Some(11), 5).await.unwrap();
    assert!(page[0].root.redacted);
    assert_eq!(threads(page), [(7, 8)]);
    assert_eq!(db.threads(room, None, Some(8), 10).await.unwrap().len(), 0);
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_relations_test"]
async fn relations_and_threads_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (schema,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    let events = fixture();
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_RELATIONS").as_deref() {
        Ok("1") => {
            assert_eq!(schema, "asaroton_relations_restored_test");
            let db = crate::mysql::tests::read_only_store(&url).await;
            verify(&db, &events).await;
            db.close().await;
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((schema.as_str(), tables), ("asaroton_relations_test", 0));
            let db = upgrade(&url, &mut conn, &events).await;
            populate(&db, &events).await;
            verify(&db, &events).await;
            db.close().await;
            let db = MySqlStore::connect(&url, 1).await.unwrap();
            verify(&db, &events).await;
            db.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_RELATIONS value"),
    }
    conn.close().await.unwrap();
}

#[path = "../../../tests/fixtures/placed_outlier.rs"]
mod placed_outlier;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_placed_test"]
async fn an_event_that_gets_its_place_later_is_found_there() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    placed_outlier::check(&db).await;
    db.close().await;
}

#[path = "../../../tests/fixtures/bounded_pages.rs"]
mod bounded_pages;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_pages_test"]
async fn a_page_has_what_lies_between_its_ends() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    bounded_pages::check(&db).await;
    db.close().await;
}
