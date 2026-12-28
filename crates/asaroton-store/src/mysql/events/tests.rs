use std::collections::BTreeSet;

use asaroton_core::{
    Pdu, SigningKey,
    builder::PduBuilder,
    room_version,
    sticky::{Sticky, StickyMarker},
};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{Error, EventState, PersistEvent, PersistedEvent, RoomInfo};

fn builder(room: &RoomId, prev: &[&Pdu], auth: &[&Pdu]) -> PduBuilder {
    PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(room.to_owned())
    .content(&json!({"msgtype":"m.text","body":"graph"}))
    .unwrap()
    .prev_events(prev.iter().map(|pdu| pdu.event_id().to_owned()))
    .auth_events(auth.iter().map(|pdu| pdu.event_id().to_owned()))
}

fn sign(builder: PduBuilder, depth: u32) -> Pdu {
    let key = SigningKey::from_seed(&[0x25; 32], "graph").unwrap();
    builder
        .depth(depth.into())
        .origin_server_ts(MilliSecondsSinceUnixEpoch(depth.into()))
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &key,
            server_name!("example.org"),
        )
        .unwrap()
}

fn write(pdu: &Pdu) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state: EventState::New {
            prev: None,
            delta: vec![],
        },
        current_state_delta: None,
        forward_extremities: None,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
    }
}

async fn unsupported(store: &MySqlStore, room: &RoomId) {
    let event = sign(builder(room, &[], &[]), 4);
    let sticky = sign(
        builder(room, &[], &[]).sticky(Sticky {
            marker: StickyMarker::Stable,
            duration_ms: 50,
        }),
        5,
    );
    for input in [
        PersistEvent {
            backfilled: true,
            ..write(&event)
        },
        PersistEvent {
            state: EventState::Outlier,
            ..write(&event)
        },
        PersistEvent {
            stream_ordering: Some(12),
            ..write(&event)
        },
        PersistEvent {
            soft_failed: true,
            ..write(&event)
        },
        write(&event.with_rejected(true)),
        write(&sticky),
    ] {
        assert!(matches!(
            store.persist_timeline_event(&input).await,
            Err(Error::Refused(_))
        ));
        assert!(
            store
                .get_event(input.pdu.event_id())
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(store.stream_positions().await.unwrap().events, 0);
}

async fn cross_room(store: &MySqlStore, known: &Pdu, other: &RoomId) {
    let room = known.room_id();
    // Check predecessors and auth edges independently, both before and after the
    // target arrives. A dangling auth reference never counts as a missing prev.
    // An event that names a known one of another room is refused. One that is named
    // from another room before it arrives is not (tracker #484).
    for auth_only in [false, true] {
        let start = store.stream_positions().await.unwrap().events;
        let pending = sign(builder(other, &[], &[]), if auth_only { 60 } else { 61 });
        let (prev, auth) = if auth_only {
            (vec![], vec![known])
        } else {
            (vec![known], vec![])
        };
        let wrong = sign(builder(other, &prev, &auth), 70);
        assert!(matches!(
            store.persist_timeline_event(&write(&wrong)).await,
            Err(Error::Refused(_))
        ));
        assert!(store.get_event(wrong.event_id()).await.unwrap().is_none());
        assert_eq!(store.stream_positions().await.unwrap().events, start);
        let (prev, auth) = if auth_only {
            (vec![known], vec![&pending])
        } else {
            (vec![&pending], vec![known])
        };
        let same_room = sign(builder(room, &prev, &auth), 80);
        let accepted = store
            .persist_timeline_event(&write(&same_room))
            .await
            .unwrap();
        assert_eq!(accepted.stream_ordering, start + 1);
        let missing = store.missing_prev_events(room).await.unwrap();
        assert_eq!(missing.contains(&pending.event_id().to_owned()), !auth_only);
        let arrived = store
            .persist_timeline_event(&write(&pending))
            .await
            .unwrap();
        assert_eq!(arrived.stream_ordering, start + 2);
        let kept = store.get_event(pending.event_id()).await.unwrap().unwrap();
        assert_eq!(kept.pdu.room_id(), other);
        for id in [room, other] {
            assert_eq!(
                store.missing_prev_events(id).await.unwrap(),
                Vec::<ruma::OwnedEventId>::new()
            );
        }
    }
}

async fn check_links(store: &MySqlStore, root: &Pdu, child: &Pdu, late: &Pdu) {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT 'prev', CONVERT(p.prev_event_id USING utf8mb4) FROM event_edges p
         JOIN events e ON e.id=p.event_pk WHERE e.event_id=?
         UNION ALL SELECT 'auth', CONVERT(a.auth_event_id USING utf8mb4) FROM event_auth a
         JOIN events e ON e.id=a.event_pk WHERE e.event_id=?",
    )
    .bind(child.event_id().as_str().as_bytes())
    .bind(child.event_id().as_str().as_bytes())
    .fetch_all(&store.pool)
    .await
    .unwrap();
    let expected = ["prev", "auth"]
        .into_iter()
        .flat_map(|edge| [root, late].map(|pdu| (edge.to_owned(), pdu.event_id().to_string())))
        .collect::<BTreeSet<_>>();
    assert_eq!(rows.len(), expected.len());
    assert_eq!(rows.into_iter().collect::<BTreeSet<_>>(), expected);
    for (pdu, depth, topo) in [(root, 10, 10), (child, 101, 11), (late, 99, 11)] {
        let actual: (i64, i64) = sqlx::query_as("SELECT depth,topo FROM events WHERE event_id=?")
            .bind(pdu.event_id().as_str().as_bytes())
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(actual, (depth, topo));
    }
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_graph_test"]
async fn graph_room_identity_and_missing_predecessors() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut conn).await.unwrap();
    assert_eq!((db.as_str(), tables), ("asaroton_graph_test", 0));
    conn.close().await.unwrap();
    let store = MySqlStore::connect(&url, 1).await.unwrap();
    let room = room_id!("!Graph:example.org");
    let other = room_id!("!graph:example.org");
    for id in [room, other] {
        assert!(
            store
                .create_room(RoomInfo {
                    room_id: id.to_owned(),
                    room_version: RoomVersionId::V10,
                    creator: Some(user_id!("@alice:example.org").to_owned()),
                    created_ts: 1,
                    is_public: false,
                })
                .await
                .unwrap()
        );
    }
    unsupported(&store, room).await;
    let root = sign(
        PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomCreate,
        )
        .room_id(room.to_owned())
        .state_key("")
        .content(&json!({"creator":"@alice:example.org","room_version":"10"}))
        .unwrap(),
        10,
    );
    let late = sign(builder(room, &[&root], &[&root]), 99);
    let child = sign(builder(room, &[&root, &late], &[&root, &late]), 101);
    store
        .persist_timeline_events(&[write(&root), write(&child)])
        .await
        .unwrap();
    assert_eq!(
        store.missing_prev_events(room).await.unwrap(),
        vec![late.event_id().to_owned()]
    );
    let position = store.persist_timeline_event(&write(&late)).await.unwrap();
    assert_eq!(position.stream_ordering, 3);
    assert!(position.written);
    assert_eq!(
        store.persist_timeline_event(&write(&late)).await.unwrap(),
        PersistedEvent {
            written: false,
            ..position
        }
    );
    assert_eq!(
        store.missing_prev_events(room).await.unwrap(),
        Vec::<ruma::OwnedEventId>::new()
    );
    cross_room(&store, &root, other).await;
    store.close().await;
    let reopened = MySqlStore::connect(&url, 1).await.unwrap();
    check_links(&reopened, &root, &child, &late).await;
    assert_eq!(reopened.stream_positions().await.unwrap().events, 7);
    reopened.close().await;
}
