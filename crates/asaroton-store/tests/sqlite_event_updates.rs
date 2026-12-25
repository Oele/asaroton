//! Updates to an already persisted event across independent SQLite connections.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, redaction, room_version};
use asaroton_store::{EventState, PersistEvent, RoomInfo, StateStore, sqlite::SqliteStore};
use ruma::{RoomVersionId, event_id, events::TimelineEventType, room_id, server_name, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

async fn stored(state: EventState) -> (TempDir, String, SqliteStore, Pdu) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("events.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!test:example.org");
    let sender = user_id!("@alice:example.org");
    store
        .create_room(&RoomInfo {
            room_id: room.to_owned(),
            room_version: RoomVersionId::V11,
            creator: Some(sender.to_owned()),
            is_public: false,
            created_ts: 1,
        })
        .await
        .unwrap();
    let event = PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room.to_owned())
        .content(&json!({"body":"hello", "msgtype":"m.text",
                         "m.relates_to":{"rel_type":"m.thread", "event_id":"$root"}}))
        .unwrap()
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::generate("k1").unwrap(),
            server_name!("example.org"),
        )
        .unwrap();
    store
        .persist_event(PersistEvent {
            pdu: event.clone(),
            state,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();
    (dir, url, store, event)
}

#[tokio::test]
async fn repeated_redaction_forgets_the_content_and_signers_update_what_is_left() {
    let (_dir, url, writer, event) = stored(EventState::New {
        prev: None,
        delta: vec![],
    })
    .await;
    let reader = SqliteStore::connect(&url).await.unwrap();
    let id = event.event_id();
    let root = event_id!("$root");
    let before = reader.get_event(id).await.unwrap().unwrap();
    assert_eq!(reader.relation_summary(root).await.unwrap()[0].event_id, id);
    let rules = room_version::rules(&RoomVersionId::V11).unwrap();
    for reason in ["first", "second"] {
        let because = canonical::from_json_value(json!({"content":{"reason":reason}})).unwrap();
        let redacted = redaction::redact_pdu_because(&event, &rules, Some(because)).unwrap();
        writer.redact_event(id, &redacted).await.unwrap();
        let visible = reader.get_event(id).await.unwrap().unwrap();
        assert!(visible.redacted);
        assert_eq!(visible.pdu.raw(), redacted.raw());
        assert_eq!(visible.stream_ordering, before.stream_ordering);
        assert_eq!(visible.state_group, before.state_group);
        assert!(reader.relation_summary(root).await.unwrap().is_empty());
    }
    let (a, b) = tokio::join!(
        writer.add_event_signature(id, "policy.test", "ed25519:a", "old"),
        reader.add_event_signature(id, "policy.test", "ed25519:b", "b"),
    );
    a.unwrap();
    b.unwrap();
    writer
        .add_event_signature(id, "policy.test", "ed25519:a", "a")
        .await
        .unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    let (visible, original): (String, String) =
        sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = ?")
            .bind(id.as_str())
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let visible: Value = serde_json::from_str(&visible).unwrap();
    let mut expected = canonical::to_json_value(event.raw().clone());
    expected["signatures"]["policy.test"] = json!({"ed25519:a":"a", "ed25519:b":"b"});
    // Of the event from before only the thread is left.
    assert_eq!(
        serde_json::from_str::<Value>(&original).unwrap(),
        json!({"content":{"m.relates_to":{"rel_type":"m.thread", "event_id":"$root"}}})
    );
    assert_eq!(visible["signatures"], expected["signatures"]);
    assert_eq!(visible["content"], json!({}));
    assert_eq!(
        visible["unsigned"]["redacted_because"]["content"]["reason"],
        "second"
    );

    // Repeating the same signature must also succeed when updates would be refused.
    sqlx::query(
        "CREATE TRIGGER forbid_rewrite BEFORE UPDATE ON events BEGIN
                 SELECT RAISE(ABORT, 'unexpected rewrite'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    writer
        .add_event_signature(id, "policy.test", "ed25519:a", "a")
        .await
        .unwrap();
}

#[tokio::test]
async fn de_outlier_attaches_state_without_advancing_the_stream() {
    let (_dir, url, writer, event) = stored(EventState::Outlier).await;
    let reader = SqliteStore::connect(&url).await.unwrap();
    let id = event.event_id();
    let room = event.room_id();
    let before = reader.get_event(id).await.unwrap().unwrap();
    assert!(before.outlier);
    assert!(before.state_group.is_none());
    assert!(
        reader
            .room_events_since(room, 0, before.stream_ordering, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let group = writer
        .create_state_group(room, None, &Vec::new())
        .await
        .unwrap();
    writer.de_outlier(id, group).await.unwrap();
    let visible = reader
        .room_events_since(room, 0, before.stream_ordering, 10)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].event_id(), id);
    assert!(!visible[0].outlier);
    assert_eq!(visible[0].state_group, Some(group));
    assert_eq!(visible[0].received_ts, before.received_ts);
    assert_eq!(visible[0].stream_ordering, before.stream_ordering);
    assert_eq!(
        reader.event_position().await.unwrap(),
        before.stream_ordering
    );

    let missing = event_id!("$missing");
    writer.de_outlier(missing, group).await.unwrap();
    writer
        .add_event_signature(missing, "policy.test", "ed25519:a", "a")
        .await
        .unwrap();
    writer.redact_event(missing, &event).await.unwrap();
    assert!(reader.get_event(missing).await.unwrap().is_none());
}
