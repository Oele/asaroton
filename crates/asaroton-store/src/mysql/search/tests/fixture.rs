use super::queries::{search, word};
use crate::mysql::{MIGRATOR, MySqlStore, migrations::CREATE_HISTORY};
use crate::{EventState, EventStore, OldHistory, PersistEvent, RoomInfo, RoomStore};
use asaroton_core::{Pdu, SigningKey, canonical, redaction, room_version};
use ruma::{EventId, OwnedEventId, RoomId, RoomVersionId, UserId, room_id, server_name, user_id};
use serde_json::{Value, json};
use sqlx::{Executor, MySqlConnection};

pub(super) fn main_room() -> &'static RoomId {
    room_id!("!search:test")
}
pub(super) fn other_room() -> &'static RoomId {
    room_id!("!Search:test")
}
fn purge_room() -> &'static RoomId {
    room_id!("!purge:test")
}
pub(super) fn alice() -> &'static UserId {
    user_id!("@alice:test")
}
pub(super) fn bob() -> &'static UserId {
    user_id!("@bob:test")
}

pub(super) fn id(ts: i64) -> OwnedEventId {
    // These signed V1 IDs differ only beyond the default InnoDB sort prefix.
    let local = match ts {
        10 | 11 => format!("{}{}", "雪".repeat(1100), if ts == 10 { 'X' } else { 'x' }),
        _ => format!("search-{ts}"),
    };
    format!("${local}:test").try_into().unwrap()
}

fn signed(ts: i64, room: &RoomId, sender: &UserId, kind: &str, content: Value) -> Pdu {
    let mut raw = json!({
        "event_id":id(ts),"room_id":room,"sender":sender,"type":kind,
        "origin":"test","origin_server_ts":ts,"depth":ts,"prev_events":[],"auth_events":[]
    });
    raw["content"] = content;
    if matches!(kind, "m.room.name" | "m.room.topic") {
        raw["state_key"] = json!("");
    }
    let rules = room_version::rules(&RoomVersionId::V1).unwrap();
    let key = SigningKey::from_seed(&[0x76; 32], "search").unwrap();
    let mut raw = canonical::from_json_value(raw).unwrap();
    key.hash_and_sign_event(server_name!("test"), &mut raw, &rules)
        .unwrap();
    Pdu::from_canonical(raw, &rules).unwrap()
}

fn message(ts: i64, room: &RoomId, sender: &UserId, body: &str) -> Pdu {
    signed(
        ts,
        room,
        sender,
        "m.room.message",
        json!({"body":body,"msgtype":"m.text"}),
    )
}

pub(super) fn legacy_pdu() -> Pdu {
    let deep = (0..108).fold(json!("unrelatedneedle"), |leaf, _| Value::Array(vec![leaf]));
    signed(
        2,
        main_room(),
        alice(),
        "m.room.message",
        json!({"body":"red\u{0}wood archive","msgtype":"m.text","unrelated":deep}),
    )
}

pub(super) async fn legacy(conn: &mut MySqlConnection) {
    conn.execute(CREATE_HISTORY).await.unwrap();
    for migration in MIGRATOR.iter().take_while(|m| m.version <= 15) {
        conn.execute(migration.sql.clone()).await.unwrap();
        sqlx::query("INSERT INTO asaroton_mysql_migrations (version,checksum,description,success) VALUES (?,?,?,TRUE)")
            .bind(migration.version).bind(migration.checksum.as_ref()).bind(migration.description.as_ref())
            .execute(&mut *conn).await.unwrap();
    }
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT version FROM asaroton_mysql_migrations WHERE success ORDER BY version",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(versions, (1..=15).collect::<Vec<_>>());
    let room = sqlx::query("INSERT INTO rooms (room_id,room_version,created_ts) VALUES (?,'1',1)")
        .bind(main_room().as_str().as_bytes())
        .execute(&mut *conn)
        .await
        .unwrap()
        .last_insert_id();
    let group = sqlx::query("INSERT INTO state_groups (room_pk) VALUES (?)")
        .bind(room)
        .execute(&mut *conn)
        .await
        .unwrap()
        .last_insert_id();
    let invalid = signed(1, main_room(), alice(), "m.room.message", json!({"body":5}));
    for (pos, pdu) in [(1i64, invalid), (2, legacy_pdu())] {
        sqlx::query("INSERT INTO events
            (room_pk,event_id,stream_ordering,event_type,sender,origin_server_ts,depth,topo,received_ts,json,state_group)
            VALUES (?,?,?,'m.room.message',?,?,?,?,?,?,?)")
            .bind(room).bind(pdu.event_id().as_str().as_bytes()).bind(pos).bind(pdu.sender().as_str().as_bytes())
            .bind(pos).bind(pos).bind(pos).bind(pos).bind(canonical::to_string(pdu.raw())).bind(group)
            .execute(&mut *conn).await.unwrap();
    }
    sqlx::query("UPDATE sync_stream_positions SET position=2 WHERE name='events'")
        .execute(&mut *conn)
        .await
        .unwrap();
}

fn write(pdu: Pdu) -> PersistEvent {
    PersistEvent {
        pdu,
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

async fn value(db: &MySqlStore, event: &EventId) -> Option<String> {
    let bytes = event.as_str().as_bytes();
    sqlx::query_scalar(
        "SELECT CONVERT(s.value USING utf8mb4) FROM event_search s JOIN events e ON e.id=s.event_pk
                      WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=?",
    )
    .bind(bytes)
    .bind(bytes)
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn check_backfill(db: &MySqlStore, events: &dyn EventStore) {
    let room = [main_room().to_owned()];
    let filter = crate::SearchFilter::default();
    let base = word("redwood", &filter);
    assert_eq!(search(events, &room, &base).await, (vec![2], 1));
    let substring = crate::SearchQuery {
        term: "dwoo",
        mode: crate::SearchMode::Substring,
        ..base
    };
    assert_eq!(search(events, &room, &substring).await, (vec![], 0));
    assert_eq!(value(db, &id(2)).await, None);
    events
        .persist_event(write(message(
            10,
            main_room(),
            alice(),
            "red fox running running",
        )))
        .await
        .unwrap();
    assert_eq!(value(db, &id(10)).await, None);
    assert_eq!(events.search_backfill_batch(0, 0).await.unwrap(), (0, None));
    events.set_search_plaintext(true);
    assert_eq!(
        events.search_backfill_batch(0, 1).await.unwrap(),
        (0, Some(1))
    );
    assert_eq!(
        events.search_backfill_batch(1, 1).await.unwrap(),
        (1, Some(2))
    );
    assert_eq!(
        events.search_backfill_batch(2, 1).await.unwrap(),
        (1, Some(3))
    );
    assert_eq!(
        events.search_backfill_batch(3, 10).await.unwrap(),
        (0, None)
    );
    assert_eq!(value(db, &id(2)).await.as_deref(), Some("redwood archive"));
    assert_eq!(search(events, &room, &substring).await, (vec![2], 1));
}

pub(super) async fn upgrade_and_write(db: &MySqlStore) {
    let events: &dyn EventStore = db;
    check_backfill(db, events).await;
    let room = main_room();
    for r in [other_room(), purge_room()] {
        assert!(
            db.create_room(RoomInfo {
                room_id: r.to_owned(),
                creator: None,
                room_version: RoomVersionId::V1,
                is_public: false,
                created_ts: 1
            })
            .await
            .unwrap()
        );
    }
    let target = id(10);
    let additional = [
        message(11, room, bob(), "blue fox jumps"),
        message(12, room, alice(), "quieter red fox"),
        message(13, room, bob(), "runner Café 10%_ today"),
        signed(
            14,
            room,
            bob(),
            "m.room.topic",
            json!({"topic":"search topic"}),
        ),
        signed(
            15,
            room,
            alice(),
            "m.room.message",
            json!({"body":"original clipping","msgtype":"m.text",
            "m.relates_to":{"rel_type":"m.replace","event_id":target},
            "m.new_content":{"body":"wind www.site.test","msgtype":"m.video","url":"nested"}}),
        ),
        signed(
            16,
            room,
            alice(),
            "m.room.message",
            json!({"body":"sun https://site.test","msgtype":"m.image","url":null}),
        ),
        message(17, other_room(), alice(), "foreign fox"),
        signed(
            18,
            room,
            bob(),
            "m.room.name",
            json!({"name":"search title"}),
        ),
    ];
    events
        .persist_events(additional.into_iter().map(write).collect())
        .await
        .unwrap();
    assert_eq!(value(db, &id(11)).await.as_deref(), Some("blue fox jumps"));
    check_visibility(db, events).await;
    events.set_search_plaintext(false);
    events
        .persist_event(write(message(30, room, alice(), "unretainedmarker")))
        .await
        .unwrap();
    assert_eq!(value(db, &id(30)).await, None);
}

async fn check_visibility(db: &MySqlStore, events: &dyn EventStore) {
    let room = main_room();
    let rooms = [room.to_owned()];
    let filters = crate::SearchFilter::default();
    let hidden = message(20, room, alice(), "redactedmarker");
    events.persist_event(write(hidden.clone())).await.unwrap();
    assert_eq!(
        search(events, &rooms, &word("redactedmarker", &filters)).await,
        (vec![20], 1)
    );
    let rules = room_version::rules(&RoomVersionId::V1).unwrap();
    events
        .redact_event(
            hidden.event_id(),
            &redaction::redact_pdu(&hidden, &rules, None).unwrap(),
        )
        .await
        .unwrap();
    // A later failure in the same event batch also rolls back the first search document.
    let batch = vec![
        write(message(40, room, alice(), "rolledbackmarker")),
        write(message(41, room_id!("!absent:test"), alice(), "absentroom")),
    ];
    assert!(events.persist_events(batch).await.is_err());
    assert!(events.get_event(&id(40)).await.unwrap().is_none());
    assert_eq!(
        search(events, &rooms, &word("rolledbackmarker", &filters)).await,
        (vec![], 0)
    );
    let reaccepted = message(21, room, alice(), "reacceptedmarker");
    let still_soft = PersistEvent {
        soft_failed: true,
        ..write(message(22, room, alice(), "softmarker"))
    };
    let remains_rejected = message(23, room, alice(), "rejectedmarker").with_rejected(true);
    events
        .persist_events(vec![
            write(reaccepted.clone().with_rejected(true)),
            still_soft,
            write(remains_rejected),
        ])
        .await
        .unwrap();
    assert_eq!(
        search(events, &rooms, &word("reacceptedmarker", &filters)).await,
        (vec![], 0)
    );
    assert_eq!(
        events
            .clear_rejected(&[reaccepted.event_id().to_owned()])
            .await
            .unwrap(),
        (1, true)
    );
    let moving = message(24, room, bob(), "movedmarker");
    let outlier = events
        .persist_event(PersistEvent {
            state: EventState::Outlier,
            ..write(moving.clone())
        })
        .await
        .unwrap();
    let moved = events.persist_event(write(moving)).await.unwrap();
    assert!(moved.stream_ordering > outlier.stream_ordering);
    let (hits, count) = events
        .search_events(&rooms, &word("movedmarker", &filters))
        .await
        .unwrap();
    assert_eq!(
        (
            hits.iter()
                .map(|h| h.event.stream_ordering)
                .collect::<Vec<_>>(),
            count
        ),
        (vec![moved.stream_ordering], 1)
    );
    let purge = purge_room();
    let written = events
        .persist_events(vec![
            write(message(25, purge, alice(), "purgedmarker")),
            write(message(26, purge, alice(), "roompurgedmarker")),
        ])
        .await
        .unwrap();
    assert_eq!(
        db.purge_history(purge, &OldHistory::before(written[1].stream_ordering))
            .await
            .unwrap(),
        1
    );
    let rooms = [purge.to_owned()];
    assert_eq!(
        search(events, &rooms, &word("purgedmarker", &filters)).await,
        (vec![], 0)
    );
    assert_eq!(
        search(events, &rooms, &word("roompurgedmarker", &filters)).await,
        (vec![26], 1)
    );
    db.purge_room(purge).await.unwrap();
}
