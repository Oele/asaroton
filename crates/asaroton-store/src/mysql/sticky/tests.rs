use asaroton_core::{
    Pdu, SigningKey,
    builder::PduBuilder,
    canonical, redaction, room_version,
    sticky::{MAX_STICKY_MS, Sticky, StickyMarker},
};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId, UserId, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{EventState, PersistEvent, RoomInfo, StateStore, now_ts};

fn primary() -> &'static RoomId {
    room_id!("!Sticky:example.org")
}
fn secondary() -> &'static RoomId {
    room_id!("!sticky:example.org")
}
fn alice() -> &'static UserId {
    user_id!("@alice:example.org")
}
fn bob() -> &'static UserId {
    user_id!("@bob:example.org")
}

fn pdu(
    room: &RoomId,
    sender: &UserId,
    body: &str,
    sent: i64,
    marker: Option<Sticky>,
    target: Option<&Pdu>,
) -> Pdu {
    let mut content = json!({"msgtype":"m.text","body":body});
    if let Some(parent) = target {
        content["m.relates_to"] = json!({"event_id":parent.event_id(),"rel_type":"m.reference"});
    }
    let mut builder = PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room.to_owned())
        .origin_server_ts(MilliSecondsSinceUnixEpoch(sent.try_into().unwrap()))
        .content(&content)
        .unwrap();
    if let Some(marker) = marker {
        builder = builder.sticky(marker);
    }
    if body == "state" {
        builder = builder.state_key("");
    }
    builder
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::from_seed(&[0x4b; 32], "sticky").unwrap(),
            server_name!("example.org"),
        )
        .unwrap()
}

fn stable(duration_ms: i64) -> Sticky {
    Sticky {
        marker: StickyMarker::Stable,
        duration_ms,
    }
}
fn unstable() -> Sticky {
    Sticky {
        marker: StickyMarker::Unstable,
        duration_ms: MAX_STICKY_MS,
    }
}
fn write(pdu: &Pdu, group: i64) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state: EventState::Existing(group),
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}
async fn room(store: &MySqlStore, room: &RoomId) -> i64 {
    assert!(
        store
            .create_room(RoomInfo {
                room_id: room.to_owned(),
                room_version: RoomVersionId::V11,
                creator: None,
                created_ts: 1,
                is_public: false
            })
            .await
            .unwrap()
    );
    store.create_state_group(room, None, &vec![]).await.unwrap()
}

async fn reauthorization(store: &MySqlStore, peer: &MySqlStore, base: i64, group: i64) {
    let root = pdu(
        primary(),
        alice(),
        "root",
        base,
        Some(stable(MAX_STICKY_MS * 2)),
        None,
    );
    let queued = pdu(
        primary(),
        bob(),
        "pending",
        base - 5_000,
        Some(unstable()),
        None,
    );
    let bad = pdu(primary(), bob(), "rejected", base, Some(unstable()), None).with_rejected(true);
    let outlier = pdu(primary(), bob(), "outlier", base, Some(unstable()), None);
    assert!(
        store
            .persist_timeline_event(&write(&root, group))
            .await
            .is_err()
    );
    let committed = store
        .persist_events(vec![
            write(&root, group),
            PersistEvent {
                soft_failed: true,
                ..write(&queued, group)
            },
            write(&bad, group),
            PersistEvent {
                state: EventState::Outlier,
                ..write(&outlier, group)
            },
        ])
        .await
        .unwrap();
    assert_eq!(committed.len(), 4);
    assert_eq!(
        store
            .sticky_events(primary(), base, 0, 4, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    let pending = store.soft_failed_sticky_ids(primary(), base).await.unwrap();
    let pending = store.get_events(&pending).await.unwrap();
    assert_eq!(pending.len(), 1);
    let pending = &pending[0];
    assert_eq!(pending.event_id(), queued.event_id());
    assert_eq!(
        store
            .persist_event(write(&outlier, group))
            .await
            .unwrap()
            .stream_ordering,
        5
    );
    let (a, b) = tokio::join!(
        store.accept_soft_failed_sticky(pending),
        peer.accept_soft_failed_sticky(pending)
    );
    let mut won = [a.unwrap(), b.unwrap()];
    won.sort_unstable();
    assert_eq!(won, [None, Some(6)]);
    let row = store.get_event(queued.event_id()).await.unwrap().unwrap();
    assert_eq!(row.received_ts, pending.received_ts);
    assert_eq!(row.pdu.raw(), queued.raw());
    assert_eq!(row.stream_ordering, 6);
    let rows = store
        .sticky_events(primary(), base - 5_000 + MAX_STICKY_MS, 5, 6, 1)
        .await
        .unwrap();
    assert!(matches!(rows.as_slice(), []));
}

fn redacted(pdu: &Pdu, reason: &str) -> Pdu {
    let because = canonical::from_json_value(json!({"content":{"reason":reason}})).unwrap();
    redaction::redact_pdu_because(
        pdu,
        &room_version::rules(&RoomVersionId::V11).unwrap(),
        Some(because),
    )
    .unwrap()
}
async fn updates(store: &MySqlStore, peer: &MySqlStore, base: i64, group: i64) {
    let root = pdu(
        primary(),
        alice(),
        "root",
        base,
        Some(stable(MAX_STICKY_MS * 2)),
        None,
    );
    let relation = pdu(primary(), alice(), "related 雪", base, None, Some(&root));
    let dbrow = store.persist_event(write(&relation, group)).await.unwrap();
    assert_eq!(dbrow.stream_ordering, 7);
    let id = relation.event_id();
    let before = store.get_event(id).await.unwrap().unwrap();
    assert_eq!(
        store.relation_summary(root.event_id()).await.unwrap().len(),
        1
    );
    let other = redacted(
        &pdu(secondary(), alice(), "unrelated", base, None, None),
        "wrong room",
    );
    let wrong_room = Pdu::from_canonical_trusted(
        other.raw().clone(),
        &room_version::rules(&RoomVersionId::V11).unwrap(),
        id.to_owned(),
    )
    .unwrap();
    assert!(store.redact_event(id, &wrong_room).await.is_err());
    assert_eq!(
        store.get_event(id).await.unwrap().unwrap().pdu.raw(),
        relation.raw()
    );
    let initial_redaction = redacted(&relation, "first");
    let (a, b) = tokio::join!(
        store.redact_event(id, &initial_redaction),
        peer.add_event_signature(id, "policy.test", "ed25519:a", "old")
    );
    a.unwrap();
    b.unwrap();
    let (a, b) = tokio::join!(
        store.add_event_signature(id, "policy.test", "ed25519:a", "a"),
        peer.add_event_signature(id, "policy.test", "ed25519:b", "b")
    );
    a.unwrap();
    b.unwrap();
    store
        .redact_event(id, &redacted(&relation, "second"))
        .await
        .unwrap();
    let final_row = store.get_event(id).await.unwrap().unwrap();
    assert_eq!(final_row.received_ts, before.received_ts);
    assert_eq!(final_row.state_group, before.state_group);
    assert_eq!(final_row.stream_ordering, before.stream_ordering);
}
async fn remaining(store: &MySqlStore, base: i64, first: i64, second: i64) {
    let short = Some(stable(600_000));
    let failed = pdu(primary(), bob(), "short failed", base, short, None);
    let recent = pdu(primary(), alice(), "short active", base, short, None);
    let expired = pdu(
        primary(),
        alice(),
        "expired",
        base - 2 * MAX_STICKY_MS,
        Some(unstable()),
        None,
    );
    let state = pdu(primary(), bob(), "state", base, Some(unstable()), None);
    let other = pdu(
        secondary(),
        alice(),
        "other sender",
        base,
        Some(unstable()),
        None,
    );
    let mut batch = vec![
        PersistEvent {
            soft_failed: true,
            ..write(&failed, first)
        },
        write(&recent, first),
        write(&expired, first),
        write(&state, first),
        write(&other, second),
    ];
    for n in 0..51 {
        batch.push(write(
            &pdu(
                secondary(),
                bob(),
                &format!("capped {n}"),
                base,
                Some(unstable()),
                None,
            ),
            second,
        ));
    }
    let keep = pdu(
        primary(),
        bob(),
        "still pending",
        base,
        Some(unstable()),
        None,
    );
    batch.push(PersistEvent {
        soft_failed: true,
        ..write(&keep, first)
    });
    store.persist_events(batch).await.unwrap();
    assert_eq!(store.prune_expired_sticky(base + 600_000).await.unwrap(), 2);
    assert_eq!(store.prune_expired_sticky(base + 600_000).await.unwrap(), 0);
    let rolled = pdu(
        primary(),
        alice(),
        "batch rollback",
        base,
        Some(unstable()),
        None,
    );
    let invalid = pdu(primary(), alice(), "invalid state", base, None, None);
    assert!(
        store
            .persist_events(vec![write(&rolled, first), write(&invalid, i64::MAX)])
            .await
            .is_err()
    );
    assert!(store.get_event(rolled.event_id()).await.unwrap().is_none());
}

async fn verify(store: &MySqlStore) {
    let base: i64 =
        sqlx::query_scalar("SELECT origin_server_ts FROM events WHERE stream_ordering=1")
            .fetch_one(&store.pool)
            .await
            .unwrap();
    let root = pdu(
        primary(),
        alice(),
        "root",
        base,
        Some(stable(MAX_STICKY_MS * 2)),
        None,
    );
    let relation = pdu(primary(), alice(), "related 雪", base, None, Some(&root));
    let visible = store.get_event(relation.event_id()).await.unwrap().unwrap();
    let expected = redacted(&relation, "second")
        .with_signature("policy.test", "ed25519:a", "a".into())
        .with_signature("policy.test", "ed25519:b", "b".into());
    assert!(visible.redacted);
    assert_eq!(visible.pdu.raw(), expected.raw());
    let (original, remaining): (String, i64) = sqlx::query_as(
        "SELECT original_json,(SELECT COUNT(*) FROM event_relations WHERE event_pk=e.id) FROM events e WHERE e.event_id=?"
    ).bind(relation.event_id().as_str().as_bytes()).fetch_one(&store.pool).await.unwrap();
    assert_eq!(
        original,
        crate::kept_of_redacted(&canonical::to_string(relation.raw()))
    );
    assert!(!original.contains("related"));
    assert_eq!(remaining, 0);
    let active = store
        .sticky_events(primary(), base, 0, i64::MAX, 100)
        .await
        .unwrap();
    assert_eq!(
        active.iter().map(|e| e.stream_ordering).collect::<Vec<_>>(),
        [1, 5, 6]
    );
    assert_eq!(active[0].event_id(), root.event_id());
    let page = store.sticky_events(primary(), base, 1, 6, 1).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].stream_ordering, 5);
    let pending = store.soft_failed_sticky_ids(primary(), base).await.unwrap();
    let pending = store.get_events(&pending).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].stream_ordering, 64);
    let other = store
        .sticky_events(secondary(), base, 0, i64::MAX, 100)
        .await
        .unwrap();
    assert_eq!(
        other.iter().map(|e| e.stream_ordering).collect::<Vec<_>>(),
        std::iter::once(12).chain(14..=63).collect::<Vec<_>>()
    );
    assert!(matches!(
        store
            .sticky_events(primary(), base + MAX_STICKY_MS, 0, 64, 100)
            .await
            .unwrap()
            .as_slice(),
        []
    ));
    assert_eq!(store.stream_positions().await.unwrap().events, 64);
}
#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 sticky fixture"]
async fn sticky_and_event_updates_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String, i64) = sqlx::query_as("SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())")
        .fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_STICKY").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_sticky_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_sticky_test", 0));
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            let first = room(&writer, primary()).await;
            let second = room(&writer, secondary()).await;
            let base = now_ts() - 60_000;
            reauthorization(&writer, &peer, base, first).await;
            updates(&writer, &peer, base, first).await;
            remaining(&writer, base, first, second).await;
            peer.close().await;
            writer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_STICKY value"),
    };
    verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/held_back.rs"]
mod held_back;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_held_back_test"]
async fn a_room_holds_back_so_many_events() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    held_back::check(&db).await;
    db.close().await;
}
