//! Sticky event delivery and reauthorization through SQLite's ordinary event writer.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::{
    SigningKey,
    builder::PduBuilder,
    room_version,
    sticky::{Sticky, StickyMarker},
};
use asaroton_store::{
    EventState, PersistEvent, RoomInfo, RoomStore, StateStore, now_ts, sqlite::SqliteStore,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId, RoomVersionId, UInt, UserId,
    events::TimelineEventType, room_id, server_name, user_id,
};
use serde_json::json;
use tempfile::{TempDir, tempdir};

struct Room {
    _dir: TempDir,
    store: SqliteStore,
    id: &'static RoomId,
    key: SigningKey,
    group: i64,
    now: i64,
}

const DURATION: i64 = 600_000;

impl Room {
    async fn new() -> Self {
        let dir = tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("store.db").display());
        let store = SqliteStore::connect(&url).await.unwrap();
        let id = room_id!("!sticky:example.org");
        let now = now_ts();
        store
            .create_room(&RoomInfo {
                room_id: id.to_owned(),
                room_version: RoomVersionId::V10,
                creator: Some(user_id!("@alice:example.org").to_owned()),
                is_public: false,
                created_ts: now,
            })
            .await
            .unwrap();
        let group = store
            .create_state_group(id, None, &Vec::new())
            .await
            .unwrap();
        Self {
            _dir: dir,
            store,
            id,
            key: SigningKey::generate("k1").unwrap(),
            group,
            now,
        }
    }

    fn message(&self, sender: &UserId, body: &str, timestamp: i64) -> PersistEvent {
        let pdu = PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMessage)
            .room_id(self.id.to_owned())
            .content(&json!({"msgtype": "m.text", "body": body}))
            .unwrap()
            .origin_server_ts(MilliSecondsSinceUnixEpoch(
                UInt::try_from(timestamp).unwrap(),
            ))
            .sticky(Sticky {
                marker: StickyMarker::Unstable,
                duration_ms: DURATION,
            })
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &self.key,
                server_name!("example.org"),
            )
            .unwrap();
        PersistEvent {
            pdu,
            state: EventState::Existing(self.group),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        }
    }
}

#[tokio::test]
async fn reauthorization_gets_one_new_position_and_keeps_the_original_expiry() {
    let room = Room::new().await;
    let db = &room.store;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let sent = room.now - 60_000;
    let mut pending = room.message(alice, "pending", sent);
    pending.soft_failed = true;
    let first = db.persist_event(pending).await.unwrap();
    assert!(
        db.sticky_events(room.id, room.now, 0, i64::MAX, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let candidates = db.soft_failed_sticky_ids(room.id, room.now).await.unwrap();
    assert_eq!(candidates, [first.event_id]);
    let ev = &db.get_event(&candidates[0]).await.unwrap().unwrap();

    let marker = db
        .persist_event(room.message(bob, "intervening", room.now))
        .await
        .unwrap();
    let (a, b) = tokio::try_join!(
        db.accept_soft_failed_sticky(ev),
        db.accept_soft_failed_sticky(ev),
    )
    .unwrap();
    let positions: Vec<_> = a.into_iter().chain(b).collect();
    assert_eq!(positions, [marker.stream_ordering + 1]);
    let at = positions[0];
    assert_eq!(db.event_position().await.unwrap(), at);
    assert_eq!(
        db.soft_failed_sticky_ids(room.id, room.now).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    let found = db
        .sticky_events(room.id, sent + DURATION - 1, marker.stream_ordering, at, 1)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].event_id(), ev.event_id());
    assert_eq!(found[0].stream_ordering, at);
    assert_eq!(found[0].received_ts, ev.received_ts);
    assert!(!found[0].soft_failed);
    assert!(
        db.sticky_events(room.id, sent + DURATION, marker.stream_ordering, at, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(db.prune_expired_sticky(sent + DURATION).await.unwrap(), 1);
    assert!(db.get_event(ev.event_id()).await.unwrap().is_some());

    let mut failed = room.message(bob, "another pending", room.now);
    failed.soft_failed = true;
    db.persist_event(failed).await.unwrap();
    db.purge_room(room.id).await.unwrap();
    assert_eq!(db.prune_expired_sticky(i64::MAX).await.unwrap(), 0);
}

#[tokio::test]
async fn the_sender_cap_evicts_oldest_first_and_expired_rows_stay_out_of_sync() {
    let room = Room::new().await;
    let db = &room.store;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let mut events = vec![room.message(bob, "other sender", room.now)];
    for n in 0..51 {
        events.push(room.message(alice, &format!("alice {n}"), room.now));
    }
    let ids = db.persist_events(events).await.unwrap();
    db.persist_event(room.message(alice, "expired on arrival", room.now - 2 * DURATION))
        .await
        .unwrap();
    let mut outlier = room.message(bob, "outlier", room.now);
    outlier.state = EventState::Outlier;
    db.persist_event(outlier).await.unwrap();
    let mut rejected = room.message(bob, "rejected", room.now);
    rejected.pdu = rejected.pdu.with_rejected(true);
    db.persist_event(rejected).await.unwrap();
    let mut failed = room.message(alice, "waiting", room.now);
    failed.soft_failed = true;
    db.persist_event(failed).await.unwrap();

    let found = db
        .sticky_events(room.id, room.now, 0, i64::MAX, 100)
        .await
        .unwrap();
    let expected: Vec<_> = ids[..1]
        .iter()
        .chain(&ids[2..])
        .map(|e| e.event_id.as_str())
        .collect();
    assert_eq!(
        found
            .iter()
            .map(|e| e.event_id().as_str())
            .collect::<Vec<_>>(),
        expected
    );
    let later = room.now + DURATION;
    assert_eq!(
        db.soft_failed_sticky_ids(room.id, later).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        db.prune_expired_sticky(room.now + DURATION).await.unwrap(),
        52
    );
    assert_eq!(
        db.prune_expired_sticky(room.now + DURATION).await.unwrap(),
        0
    );
}

#[path = "fixtures/held_back.rs"]
mod held_back;

#[tokio::test]
async fn a_room_holds_back_so_many_events() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("held.db").display());
    held_back::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
