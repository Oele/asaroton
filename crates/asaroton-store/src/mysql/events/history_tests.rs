//! Exercise placement transitions and both allocation directions on independent pools.
use std::time::Duration;

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, canonical, room_version};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomVersionId, events::TimelineEventType, room_id, server_name,
    user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{EventState, PersistEvent, PersistedEvent, RoomInfo};

/// What a later write of the same event gives.
fn as_it_was(stored: &PersistedEvent) -> PersistedEvent {
    PersistedEvent {
        written: false,
        ..stored.clone()
    }
}

fn message(depth: u32, prev: Option<&Pdu>) -> Pdu {
    let ids = prev.map(|pdu| pdu.event_id().to_owned());
    PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room_id!("!history:example.org").to_owned())
    .content(&json!({"msgtype":"m.text","body":format!("event {depth} 雪")}))
    .unwrap()
    .prev_events(ids.clone())
    .auth_events(ids)
    .origin_server_ts(MilliSecondsSinceUnixEpoch(depth.into()))
    .depth(depth.into())
    .build(
        &room_version::rules(&RoomVersionId::V10).unwrap(),
        &SigningKey::from_seed(&[0x47; 32], "history").unwrap(),
        server_name!("example.org"),
    )
    .unwrap()
}

fn write(pdu: &Pdu, state: EventState) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

fn history(pdu: &Pdu, group: i64, pos: Option<i64>) -> PersistEvent {
    PersistEvent {
        backfilled: true,
        stream_ordering: pos,
        ..write(pdu, EventState::Existing(group))
    }
}

async fn signed_row(store: &MySqlStore, pdu: &Pdu) -> (i64, i64, Vec<u8>) {
    sqlx::query_as("SELECT id, received_ts, CAST(json AS BINARY) FROM events WHERE event_id=?")
        .bind(pdu.event_id().as_str().as_bytes())
        .fetch_one(&store.pool)
        .await
        .unwrap()
}

async fn promotions(store: &MySqlStore, peer: &MySqlStore, root: &Pdu, group: i64) {
    let auth = message(2, Some(root));
    let outlier = store
        .persist_event(write(&auth, EventState::Outlier))
        .await
        .unwrap();
    assert_eq!((outlier.stream_ordering, outlier.state_group), (2, None));
    assert!(outlier.written);
    let before = signed_row(store, &auth).await;
    assert_eq!(
        before.2.as_slice(),
        canonical::to_string(auth.raw()).as_bytes()
    );
    assert!(matches!(
        store
            .persist_timeline_event(&write(&auth, EventState::Existing(group)))
            .await,
        Err(crate::Error::Refused(_))
    ));
    // Failing timeline auth cannot replace an accepted outlier that other auth relies on.
    let rejected = write(&auth.with_rejected(true), EventState::Existing(group));
    assert_eq!(
        store.persist_event(rejected).await.unwrap(),
        as_it_was(&outlier)
    );
    let known = store.get_event(auth.event_id()).await.unwrap().unwrap();
    assert!(known.outlier);
    assert!(!known.pdu.rejected());
    assert_eq!(store.stream_positions().await.unwrap().events, 2);
    // Duplicate senders may supply more signatures. Promotion keeps the original signed bytes.
    let amended = auth.with_signature("elsewhere.test", "ed25519:new", "AQID".into());
    let place = write(&amended, EventState::Existing(group));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let (a, b) = tokio::join!(
        store.persist_event(place.clone()),
        peer.persist_event(place)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    // One of them placed it, and the other found it there.
    let (placed, found) = if a.written { (a, b) } else { (b, a) };
    assert!(placed.written);
    assert_eq!(found, as_it_was(&placed));
    assert_eq!(
        (placed.stream_ordering, placed.state_group),
        (3, Some(group))
    );
    assert_eq!(signed_row(store, &auth).await, before);
    let counts: (i64,i64) = sqlx::query_as("SELECT (SELECT COUNT(*) FROM event_edges WHERE event_pk=?), (SELECT COUNT(*) FROM event_auth WHERE event_pk=?)")
        .bind(before.0).bind(before.0).fetch_one(&store.pool).await.unwrap();
    assert_eq!(counts, (1, 1));

    let refused = message(3, Some(&auth));
    let bad = refused.with_rejected(true);
    let first = store
        .persist_event(write(&bad, EventState::Outlier))
        .await
        .unwrap();
    let before = signed_row(store, &bad).await;
    assert_eq!(first.stream_ordering, 4);
    let placed = store
        .persist_event(write(&bad, EventState::Existing(group)))
        .await
        .unwrap();
    assert_eq!(placed.stream_ordering, 5);
    assert!(first.written && placed.written);
    let known = store.get_event(bad.event_id()).await.unwrap().unwrap();
    assert!(known.pdu.rejected());
    assert!(!known.outlier);
    assert_eq!(
        store
            .persist_event(write(&bad, EventState::Existing(group)))
            .await
            .unwrap(),
        as_it_was(&placed)
    );
    let live = store
        .room_events_since(root.room_id(), 3, 5, 10)
        .await
        .unwrap();
    assert!(matches!(live.as_slice(), []));
    let accepted = store
        .persist_event(write(&refused, EventState::Existing(group)))
        .await
        .unwrap();
    assert_eq!(accepted.stream_ordering, 6);
    assert_eq!(signed_row(store, &refused).await, before);
    let visible = store
        .room_events_since(root.room_id(), 5, 6, 1)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].event_id(), refused.event_id());
}

async fn in_place(store: &MySqlStore, root: &Pdu, group: i64) {
    let pdu = message(4, Some(root));
    store
        .persist_event(write(&pdu.with_rejected(true), EventState::Outlier))
        .await
        .unwrap();
    let id = pdu.event_id();
    assert_eq!(
        store
            .clear_rejected(&[id.to_owned(), id.to_owned()])
            .await
            .unwrap(),
        (1, false)
    );
    assert_eq!(
        store.clear_rejected(&[id.to_owned()]).await.unwrap(),
        (0, false)
    );
    let known = store.get_event(id).await.unwrap().unwrap();
    assert_eq!(known.stream_ordering, 7);
    assert!(!known.pdu.rejected());
    assert!(known.outlier);
    store.de_outlier(id, group).await.unwrap();
    let known = store.get_event(id).await.unwrap().unwrap();
    assert!(!known.outlier);
    assert_eq!(known.state_group, Some(group));
    assert_eq!(known.stream_ordering, 7);
    let soft = message(5, Some(&pdu));
    store
        .persist_event(PersistEvent {
            soft_failed: true,
            ..write(&soft, EventState::Existing(group))
        })
        .await
        .unwrap();
    let visible = store
        .room_events_since(root.room_id(), 6, 8, 2)
        .await
        .unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].event_id(), id);
    assert_eq!(store.stream_positions().await.unwrap().events, 8);
}

async fn backfill(store: &MySqlStore, peer: &MySqlStore, root: &Pdu, group: i64) {
    assert_eq!(
        store.reserve_backfill_orderings(0).await.unwrap(),
        Vec::<i64>::new()
    );
    let (a, b) = tokio::join!(
        store.reserve_backfill_orderings(2),
        peer.reserve_backfill_orderings(2)
    );
    let mut slots = [a.unwrap(), b.unwrap()];
    slots.sort_unstable_by_key(|s| std::cmp::Reverse(s[0]));
    assert_eq!(slots, [vec![-1, -2], vec![-3, -4]]);
    let early = message(10, Some(root));
    let late = message(11, Some(&early));
    let batch = vec![
        history(&early, group, Some(-4)),
        history(&late, group, Some(-3)),
    ];
    let committed = store.persist_events(batch.clone()).await.unwrap();
    assert_eq!(
        (committed[0].stream_ordering, committed[1].stream_ordering),
        (-4, -3)
    );
    assert!(committed[0].written && committed[1].written);
    assert_eq!(
        store.persist_events(batch).await.unwrap(),
        committed.iter().map(as_it_was).collect::<Vec<_>>()
    );
    let rolled = message(12, None);
    assert!(
        store
            .persist_events(vec![
                history(&rolled, group, None),
                history(&message(13, Some(&rolled)), group, Some(-4))
            ])
            .await
            .is_err()
    );
    assert!(store.get_event(rolled.event_id()).await.unwrap().is_none());
    let added = store
        .persist_event(history(&rolled, group, None))
        .await
        .unwrap();
    assert_eq!(added.stream_ordering, -5);
    let moving = message(14, Some(&late));
    let outlier = write(&moving, EventState::Outlier);
    store.persist_event(outlier).await.unwrap();
    let before = signed_row(store, &moving).await;
    let moved = store
        .persist_event(history(&moving, group, Some(-2)))
        .await
        .unwrap();
    assert_eq!(moved.stream_ordering, -2);
    assert_eq!(signed_row(store, &moving).await, before);
    assert!(
        store
            .persist_event(history(&message(15, None), group, Some(0)))
            .await
            .is_err()
    );
    assert_eq!(store.stream_positions().await.unwrap().events, 9);
}

async fn populate(url: &str) -> MySqlStore {
    let store = MySqlStore::connect(url, 1).await.unwrap();
    let peer = MySqlStore::connect(url, 1).await.unwrap();
    let root = message(1, None);
    store
        .create_room(RoomInfo {
            room_id: root.room_id().to_owned(),
            room_version: RoomVersionId::V10,
            creator: Some(root.sender().to_owned()),
            created_ts: 1,
            is_public: false,
        })
        .await
        .unwrap();
    let group = store
        .persist_event(write(
            &root,
            EventState::New {
                prev: None,
                delta: vec![],
            },
        ))
        .await
        .unwrap()
        .state_group
        .unwrap();
    promotions(&store, &peer, &root, group).await;
    in_place(&store, &root, group).await;
    backfill(&store, &peer, &root, group).await;
    let held = message(15, None).with_rejected(true);
    store
        .persist_event(PersistEvent {
            state: EventState::Outlier,
            ..history(&held, group, Some(-1))
        })
        .await
        .unwrap();
    peer.close().await;
    store.close().await;
    let reopened = MySqlStore::connect(url, 1).await.unwrap();
    assert_eq!(reopened.reserve_backfill_orderings(1).await.unwrap(), [-6]);
    reopened
}

async fn check_history(store: &MySqlStore) {
    let root = message(1, None);
    let promoted = message(2, Some(&root));
    let refused = message(3, Some(&promoted));
    let pinned = message(4, Some(&root));
    let early = message(10, Some(&root));
    let late = message(11, Some(&early));
    let moved = message(14, Some(&late));
    let soft = message(5, Some(&pinned));
    let held = message(15, None);
    for (pdu, ordering) in [
        (&root, 1),
        (&promoted, 3),
        (&refused, 6),
        (&pinned, 7),
        (&soft, 8),
        (&early, -4),
        (&late, -3),
        (&message(12, None), -5),
        (&moved, -2),
        (&held, -1),
    ] {
        let row = store.get_event(pdu.event_id()).await.unwrap().unwrap();
        assert_eq!(row.stream_ordering, ordering);
        assert_eq!(row.pdu.raw(), pdu.raw());
        assert_eq!(row.pdu.rejected(), ordering == -1);
        assert_eq!(row.outlier, ordering == -1);
        assert_eq!(row.soft_failed, ordering == 8);
        assert_eq!(row.state_group.is_none(), ordering == -1);
        assert!(row.received_ts > 0);
        let signed = signed_row(store, pdu).await;
        assert_eq!(signed.1, row.received_ts);
        assert_eq!(
            signed.2.as_slice(),
            canonical::to_string(pdu.raw()).as_bytes()
        );
    }
    let floor: i64 =
        sqlx::query_scalar("SELECT position FROM event_backfill_position WHERE singleton=1")
            .fetch_one(&store.pool)
            .await
            .unwrap();
    assert_eq!(floor, -6);
    assert_eq!(store.stream_positions().await.unwrap().events, 9);
    let positions: Vec<_> = store
        .room_events_since(root.room_id(), i64::MIN, 9, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.stream_ordering)
        .collect();
    assert_eq!(positions, [1, 3, 6, 7]);
}

#[tokio::test]
#[ignore = "requires a private MySQL 8.4 event-history fixture"]
async fn outliers_promotions_and_reserved_backfill_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let restore = std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_HISTORY");
    let store = match restore.as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_history_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_history_test", 0));
            populate(&url).await
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_HISTORY value"),
    };
    check_history(&store).await;
    store.close().await;
}
