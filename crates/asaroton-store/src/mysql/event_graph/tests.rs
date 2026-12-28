use std::collections::BTreeSet;

use asaroton_core::{Pdu, SigningKey, canonical, room_version};
use ruma::{OwnedEventId, RoomId, RoomVersionId, room_id, server_name, user_id};
use serde_json::json;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, Row, types::Json};

use super::MySqlStore;
use crate::{AuthCiter, EventState, PersistEvent, RoomInfo, StateStore, StoredEvent};

const DEEP: usize = 1005;

fn id(local: &str) -> OwnedEventId {
    format!("${local}:example.org").try_into().unwrap()
}

fn ids(locals: &[&str]) -> Vec<OwnedEventId> {
    locals.iter().map(|local| id(local)).collect()
}

fn set<T: Ord>(values: impl IntoIterator<Item = T>) -> BTreeSet<T> {
    values.into_iter().collect()
}

fn stored_ids(rows: &[StoredEvent]) -> Vec<OwnedEventId> {
    rows.iter().map(|row| row.event_id().to_owned()).collect()
}

fn gap(suffix: char) -> String {
    format!("{}{}", "雪".repeat(1100), suffix)
}

fn deep(n: usize) -> String {
    format!("d{n}")
}

fn signed(
    room: &RoomId,
    local: &str,
    prev: &[&str],
    auth: &[&str],
    depth: usize,
    key: &SigningKey,
) -> Pdu {
    // V1 carries the opaque event ID in the signed body, including IDs for
    // events that have yet to arrive when their edges are stored.
    let links = |locals: &[&str]| {
        ids(locals)
            .into_iter()
            .map(|id| json!([id, {}]))
            .collect::<Vec<_>>()
    };
    let mut body = json!({
        "event_id":id(local), "room_id":room, "sender":"@alice:example.org",
        "type":"m.room.message", "content":{"body":local}, "origin":"example.org",
        "origin_server_ts":123, "depth":depth, "prev_events":links(prev), "auth_events":links(auth),
    });
    if local == "outlier" {
        body["type"] = json!("m.room.topic");
        body["state_key"] = json!("");
    }
    let rules = room_version::rules(&RoomVersionId::V1).unwrap();
    let mut raw = canonical::from_json_value(body).unwrap();
    key.hash_and_sign_event(server_name!("example.org"), &mut raw, &rules)
        .unwrap();
    Pdu::from_canonical(raw, &rules)
        .unwrap()
        .with_rejected(local == "rejected")
}

fn request(pdu: Pdu, state: EventState) -> PersistEvent {
    PersistEvent {
        pdu,
        state,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

async fn create_room(store: &MySqlStore, room: &RoomId) -> i64 {
    assert!(
        store
            .create_room(RoomInfo {
                room_id: room.to_owned(),
                creator: Some(user_id!("@alice:example.org").to_owned()),
                room_version: RoomVersionId::V1,
                is_public: false,
                created_ts: 1,
            })
            .await
            .unwrap()
    );
    store
        .create_state_group(room, None, &Vec::new())
        .await
        .unwrap()
}

async fn prepare(store: &MySqlStore) {
    let room = room_id!("!graph:example.org");
    let other = room_id!("!chain:example.org");
    let group = create_room(store, room).await;
    let deep_group = create_room(store, other).await;
    let key = SigningKey::from_seed(&[0x41; 32], "graph").unwrap();
    let upper = gap('X');
    let lower = gap('x');
    let nodes: &[(&str, &[&str], &[&str], usize)] = &[
        ("root", &[], &[], 9),
        ("outlier", &["root", "outlier-gap"], &["root"], 10),
        ("left", &["root", &lower, &upper], &["root", &upper], 11),
        ("right", &["outlier", &upper], &["root", &lower], 4),
        ("tip", &["left", "right"], &["left", "right"], 13),
        ("rejected", &["rejected-gap"], &[], 14),
        ("c1", &["c2"], &["c2"], 15),
        ("c2", &["c1"], &["c1"], 16),
    ];
    let mut events = Vec::new();
    for &(local, prev, auth, depth) in nodes {
        let state = if local == "outlier" {
            EventState::Outlier
        } else {
            EventState::Existing(group)
        };
        events.push(request(signed(room, local, prev, auth, depth, &key), state));
    }
    store.persist_events(events).await.unwrap();
    let mut chain = Vec::new();
    for i in 0..DEEP {
        let parent = i.checked_sub(1).map(deep);
        let refs: Vec<_> = parent.as_deref().into_iter().collect();
        chain.push(request(
            signed(other, &deep(i), &refs, &refs, i, &key),
            EventState::Existing(deep_group),
        ));
    }
    store.persist_events(chain).await.unwrap();
    store
        .set_forward_extremities(room, &ids(&["root"]))
        .await
        .unwrap();
    store.set_forward_extremities(room, &[]).await.unwrap();
    assert_eq!(
        store.forward_extremities(room).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    store
        .set_forward_extremities(room, &ids(&["left", "tip", "tip"]))
        .await
        .unwrap();
    for invalid in ["d0", "unknown"] {
        assert!(
            store
                .set_forward_extremities(room, &ids(&["root", invalid]))
                .await
                .is_err()
        );
        assert_eq!(
            set(store.forward_extremities(room).await.unwrap()),
            set(ids(&["left", "tip"]))
        );
    }
}

/// Two rooms name an event before it arrives, in a third.
async fn prepare_claims(store: &MySqlStore) {
    let key = SigningKey::from_seed(&[0x41; 32], "graph").unwrap();
    for (room, local, names) in [
        (room_id!("!claim:example.org"), "claim", &["later"][..]),
        (room_id!("!rival:example.org"), "rival", &["later"][..]),
        (room_id!("!home:example.org"), "later", &[][..]),
        (room_id!("!home:example.org"), "next", &["later"][..]),
    ] {
        let group = if store.get_room(room).await.unwrap().is_none() {
            create_room(store, room).await
        } else {
            store
                .create_state_group(room, None, &Vec::new())
                .await
                .unwrap()
        };
        let event = signed(room, local, names, names, 5, &key);
        store
            .persist_event(request(event, EventState::Existing(group)))
            .await
            .unwrap();
    }
}

async fn check_claims(store: &MySqlStore) {
    let stored = store.get_event(&id("later")).await.unwrap().unwrap();
    assert_eq!(stored.pdu.room_id(), "!home:example.org");
    for (local, named) in [
        ("claim", vec![]),
        ("rival", vec![]),
        ("next", ids(&["later"])),
    ] {
        assert_eq!(store.auth_events_of(&ids(&[local])).await.unwrap(), named);
        assert_eq!(store.auth_chain(&ids(&[local])).await.unwrap(), named);
    }
    for room in [
        room_id!("!claim:example.org"),
        room_id!("!rival:example.org"),
        room_id!("!home:example.org"),
    ] {
        let none = Vec::<OwnedEventId>::new();
        assert_eq!(store.missing_prev_events(room).await.unwrap(), none);
        assert_eq!(store.backward_extremities(room).await.unwrap(), none);
    }
    let walked = store
        .backfill_from(room_id!("!claim:example.org"), &ids(&["claim"]), 10)
        .await
        .unwrap();
    assert_eq!(stored_ids(&walked), ids(&["claim"]));
}

async fn check_gaps(store: &MySqlStore) {
    let room = room_id!("!graph:example.org");
    assert_eq!(
        set(store.forward_extremities(room).await.unwrap()),
        set(ids(&["left", "tip"]))
    );
    assert_eq!(
        set(store.backward_extremities(room).await.unwrap()),
        set(ids(&["left", "right", "rejected"]))
    );
    let (upper, lower) = (gap('X'), gap('x'));
    assert_eq!(
        store.backfill_points(room, usize::MAX).await.unwrap(),
        ids(&[&upper, &lower, "outlier", "rejected-gap"])
    );
    assert_eq!(
        store.backfill_points(room, 1).await.unwrap(),
        ids(&[&upper])
    );
    assert_eq!(
        store.backfill_points(room, 0).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
    for name in [&*upper, "outlier", "root"] {
        assert!(store.has_accepted_child(&id(name)).await.unwrap());
    }
    for name in ["rejected-gap", "outlier-gap", "tip"] {
        assert!(!store.has_accepted_child(&id(name)).await.unwrap());
    }
}

async fn check_auth(store: &MySqlStore) {
    let (upper, lower) = (gap('X'), gap('x'));
    let seeds = ids(&["tip", "tip", "absent"]);
    assert_eq!(
        set(store.auth_events_of(&seeds).await.unwrap()),
        set(ids(&["left", "right"]))
    );
    assert_eq!(
        set(store.auth_chain(&seeds).await.unwrap()),
        set(ids(&["root", "left", "right", &upper, &lower]))
    );
    let expected = [
        ("tip", "left"),
        ("tip", "right"),
        ("left", "root"),
        ("left", &upper),
        ("right", "root"),
        ("right", &lower),
    ]
    .map(|(s, t)| (id(s), id(t)));
    assert_eq!(
        set(store.auth_subgraph(&seeds).await.unwrap()),
        set(expected)
    );
    let arcs = store
        .auth_citers(&ids(&[&upper, &upper, "left"]), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        set(arcs),
        set([
            AuthCiter {
                citer: id("left"),
                cited: id(&upper),
                citer_is_cited: true
            },
            AuthCiter {
                citer: id("tip"),
                cited: id("left"),
                citer_is_cited: false
            }
        ])
    );
    assert_eq!(
        store.auth_citers(&ids(&["root"]), 1).await.unwrap().len(),
        1
    );
    assert_eq!(
        store.auth_citers(&seeds, 0).await.unwrap(),
        Vec::<AuthCiter>::new()
    );
    assert_eq!(
        set(store.auth_subgraph(&ids(&["c1"])).await.unwrap()),
        set([(id("c1"), id("c2")), (id("c2"), id("c1"))])
    );
    assert_eq!(
        store.auth_events_of(&[]).await.unwrap(),
        Vec::<OwnedEventId>::new()
    );
}

async fn check_history(store: &MySqlStore) {
    let room = room_id!("!graph:example.org");
    let latest = ids(&["tip", "d0", "absent", "tip"]);
    let rows = store.backfill_from(room, &latest, 20).await.unwrap();
    assert_eq!(stored_ids(&rows), ids(&["tip", "right", "left", "root"]));
    let expected = signed(
        room,
        "tip",
        &["left", "right"],
        &["left", "right"],
        13,
        &SigningKey::from_seed(&[0x41; 32], "graph").unwrap(),
    );
    assert_eq!(rows[0].pdu.raw(), expected.raw());
    assert!(
        store
            .backfill_from(room, &latest, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        stored_ids(&store.backfill_from(room, &latest, 2).await.unwrap()),
        ids(&["tip", "right"])
    );
    assert_eq!(
        stored_ids(
            &store
                .missing_events_between(room, &ids(&["root"]), &latest, 5, 0)
                .await
                .unwrap()
        ),
        ids(&["right", "left"])
    );
    assert_eq!(
        stored_ids(
            &store
                .missing_events_between(room, &[], &latest, 10, 9)
                .await
                .unwrap()
        ),
        ids(&["left", "root"])
    );
    assert_eq!(
        stored_ids(
            &store
                .missing_events_between(room, &[], &ids(&["right"]), 3, 0)
                .await
                .unwrap()
        ),
        ids(&["root"])
    );
    assert!(
        store
            .missing_events_between(room, &[], &ids(&["d1"]), 10, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        stored_ids(
            &store
                .missing_events_between(room, &[], &ids(&["c1"]), usize::MAX, 0)
                .await
                .unwrap()
        ),
        ids(&["c2"])
    );
    assert_eq!(
        stored_ids(
            &store
                .backfill_from(room, &ids(&["c1"]), usize::MAX)
                .await
                .unwrap()
        ),
        ids(&["c1", "c2"])
    );
}

async fn check_deep_chain(store: &MySqlStore) {
    let room = room_id!("!chain:example.org");
    let newest = [id(&deep(DEEP - 1))];
    let chain: Vec<_> = (0..DEEP).rev().map(|n| id(&deep(n))).collect();
    assert_eq!(
        stored_ids(&store.backfill_from(room, &newest, DEEP).await.unwrap()),
        chain
    );
    let ancestors = set(chain.iter().skip(1).cloned());
    assert_eq!(set(store.auth_chain(&newest).await.unwrap()), ancestors);
    // Batched multi-seed lookups use the same complete IDs as a single-root walk.
    assert_eq!(set(store.auth_events_of(&chain).await.unwrap()), ancestors);
    assert_eq!(store.auth_citers(&chain, 300).await.unwrap().len(), 300);
    citers_are_found_by_their_index(store).await;
}

/// MySQL is left no other way to find who cites the citers.
async fn citers_are_found_by_their_index(store: &MySqlStore) {
    let explain = format!("EXPLAIN {}", super::auth::auth_citers_query());
    let plan = sqlx::query(AssertSqlSafe(explain))
        .bind(Json(ids(&["root"])))
        .bind(10)
        .fetch_all(&store.pool)
        .await
        .unwrap();
    let ways: Vec<(String, Option<String>)> = plan
        .iter()
        .filter(|row| row.get::<String, _>("select_type") == "DEPENDENT SUBQUERY")
        .map(|row| (row.get("table"), row.get("possible_keys")))
        .collect();
    let only = |table: &str, index: &str| (table.to_owned(), Some(index.to_owned()));
    assert_eq!(ways, [only("x", "auth_dependents"), only("c", "PRIMARY")]);
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_event_graph_test"]
async fn federation_graph_survives_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables): (String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_EVENT_GRAPH").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_event_graph_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_event_graph_test", 0));
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            prepare(&writer).await;
            prepare_claims(&writer).await;
            writer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_EVENT_GRAPH value"),
    };
    check_gaps(&reader).await;
    check_auth(&reader).await;
    check_history(&reader).await;
    check_deep_chain(&reader).await;
    check_claims(&reader).await;
    reader.close().await;
}
