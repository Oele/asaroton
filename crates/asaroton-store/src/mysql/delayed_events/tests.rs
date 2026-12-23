use std::collections::HashMap;

use asaroton_core::sticky::{Sticky, StickyMarker};
use ruma::{OwnedDeviceId, OwnedEventId, UserId, room_id, user_id};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{DelayedEvent, DelayedEventFinalised, DelayedEventStore, Result};

fn alice() -> &'static UserId {
    user_id!("@alice:test")
}

fn bob() -> &'static UserId {
    user_id!("@bob:test")
}

// Exceed InnoDB's index and sort-prefix lengths. Pairs differ only at the end.
fn long(suffix: &str) -> String {
    format!("{}{}", "雪".repeat(1100), suffix)
}

fn pending(id: &str, user: &UserId) -> DelayedEvent {
    DelayedEvent {
        delay_id: id.into(),
        user_id: user.to_owned(),
        device_id: None,
        room_id: room_id!("!delayed:test").to_owned(),
        event_type: "m.room.message".into(),
        state_key: None,
        content: json!({"msgtype":"m.text","body":"later 雪","data":[true,null,2]}),
        delay_ms: 20,
        running_since: 100,
        txn_id: None,
        finalised: None,
        sticky: None,
    }
}

fn sent_event(suffix: &str) -> OwnedEventId {
    format!("${}:test", long(suffix)).try_into().unwrap()
}

async fn verify_mappings(db: &dyn DelayedEventStore) -> Result<()> {
    let a = sent_event("A");
    let b = sent_event("a");
    let mut ids: Vec<_> = (0..160)
        .map(|n| OwnedEventId::try_from(format!("$unknown{n}:test")).unwrap())
        .collect();
    ids.extend([b.clone(), a.clone(), a.clone()]);
    assert_eq!(
        db.delay_ids_for_events(alice(), &ids).await?,
        HashMap::from([(a, long("A"))])
    );
    assert_eq!(
        db.delay_ids_for_events(bob(), &ids).await?,
        HashMap::from([(b, long("a"))])
    );
    assert_eq!(db.delay_ids_for_events(alice(), &[]).await?, HashMap::new());
    Ok(())
}

async fn claim_outcome_and_prune(store: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let a = pending(&long("A"), alice());
    let b = pending(&long("a"), bob());
    store.add_delayed_event(&a).await?;
    peer.add_delayed_event(&b).await?;
    let (left, right) = tokio::join!(
        store.finalise_delayed_event(&a.delay_id, 7),
        peer.finalise_delayed_event(&a.delay_id, 7)
    );
    assert_ne!(left?, right?);
    assert_eq!(store.get_delayed_event(&a.delay_id).await?, None);
    assert!(!store.restart_delayed_event(&a.delay_id, 100).await?);
    let error = json!({"errcode":"M_FORBIDDEN","nested":[null,"雪"]});
    store
        .record_delayed_event_outcome(&a.delay_id, None, Some(&error))
        .await?;
    assert_eq!(
        peer.get_delayed_event_any(&a.delay_id)
            .await?
            .unwrap()
            .finalised,
        Some(DelayedEventFinalised {
            ts: 7,
            event_id: None,
            error: Some(error)
        })
    );
    peer.unfinalise_delayed_event(&a.delay_id).await?;
    assert_eq!(
        store.get_delayed_event(&a.delay_id).await?.as_ref(),
        Some(&a)
    );
    assert!(store.finalise_delayed_event(&a.delay_id, 8).await?);

    sqlx::raw_sql(
        "CREATE TRIGGER fail_delay_mapping BEFORE INSERT ON event_delay_ids
                   FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture mapping failure'",
    )
    .execute(&store.pool)
    .await?;
    let event = sent_event("A");
    assert!(
        store
            .record_delayed_event_outcome(&a.delay_id, Some(&event), None)
            .await
            .is_err()
    );
    assert_eq!(
        peer.get_delayed_event_any(&a.delay_id)
            .await?
            .unwrap()
            .finalised,
        Some(DelayedEventFinalised {
            ts: 8,
            event_id: None,
            error: None
        })
    );
    assert_eq!(
        peer.delay_ids_for_events(alice(), std::slice::from_ref(&event))
            .await?,
        HashMap::new()
    );
    sqlx::raw_sql("DROP TRIGGER fail_delay_mapping")
        .execute(&store.pool)
        .await?;
    store
        .record_delayed_event_outcome(&a.delay_id, Some(&event), None)
        .await?;
    assert_eq!(
        peer.get_delayed_event_any(&a.delay_id)
            .await?
            .unwrap()
            .finalised,
        Some(DelayedEventFinalised {
            ts: 8,
            event_id: Some(event.to_string()),
            error: None
        })
    );
    assert!(peer.finalise_delayed_event(&b.delay_id, 9).await?);
    peer.record_delayed_event_outcome(&b.delay_id, Some(&sent_event("a")), None)
        .await?;

    for (id, user, ts) in [
        ("extra", alice(), 10),
        ("keep", alice(), 11),
        ("cutoff", bob(), 10),
    ] {
        store.add_delayed_event(&pending(id, user)).await?;
        assert!(store.finalise_delayed_event(id, ts).await?);
    }
    // A tie on timestamp must keep the lowest complete ID, even when both
    // values have the same MySQL sort prefix and its row was inserted last.
    let first = long("tie-A");
    let last = long("tie-a");
    for id in [&last, &first] {
        store
            .add_delayed_event(&pending(id, user_id!("@charlie:test")))
            .await?;
        assert!(store.finalise_delayed_event(id, 10).await?);
    }
    assert_eq!(store.prune_finalised_delayed_events(10, 1).await?, 4);
    for id in [&a.delay_id, &b.delay_id, "extra", &last] {
        assert_eq!(peer.get_delayed_event_any(id).await?, None);
    }
    assert!(peer.get_delayed_event_any(&first).await?.is_some());
    assert!(peer.get_delayed_event_any("keep").await?.is_some());
    assert!(peer.get_delayed_event_any("cutoff").await?.is_some());
    assert_eq!(store.prune_finalised_delayed_events(12, 10).await?, 3);
    verify_mappings(peer).await
}

fn transaction(id: &str, user: &UserId, device_suffix: Option<&str>) -> DelayedEvent {
    DelayedEvent {
        txn_id: Some(long("txn-A")),
        device_id: device_suffix.map(|s| OwnedDeviceId::from(long(s))),
        ..pending(id, user)
    }
}

async fn schedule_transactions(
    store: &dyn DelayedEventStore,
    peer: &dyn DelayedEventStore,
) -> Result<()> {
    let a = transaction("first", alice(), Some("D"));
    let b = transaction("second", alice(), Some("D"));
    let (first, second) = tokio::join!(store.add_delayed_event(&a), peer.add_delayed_event(&b));
    let winner = match (first, second) {
        (Ok(()), Err(e)) if e.is_unique_violation() => a,
        (Err(e), Ok(())) if e.is_unique_violation() => b,
        result => panic!("expected exactly one transaction reservation: {result:?}"),
    };
    assert!(store.finalise_delayed_event(&winner.delay_id, 777).await?);
    for event in [
        transaction("other-device", alice(), Some("d")),
        transaction("no-device", alice(), None),
        transaction("other-user", bob(), Some("D")),
    ] {
        store.add_delayed_event(&event).await?;
        assert!(store.finalise_delayed_event(&event.delay_id, 777).await?);
    }
    let empty_device = DelayedEvent {
        device_id: Some(OwnedDeviceId::from("")),
        ..transaction("empty-device", alice(), None)
    };
    assert!(
        peer.add_delayed_event(&empty_device)
            .await
            .unwrap_err()
            .is_unique_violation()
    );
    let alternate = DelayedEvent {
        txn_id: Some(long("txn-a")),
        ..transaction("txn-case", alice(), Some("D"))
    };
    store.add_delayed_event(&alternate).await?;
    assert!(
        store
            .finalise_delayed_event(&alternate.delay_id, 778)
            .await?
    );
    Ok(())
}

async fn verify_transactions(store: &dyn DelayedEventStore) -> Result<()> {
    let txn = long("txn-A");
    let upper = OwnedDeviceId::from(long("D"));
    let lower = OwnedDeviceId::from(long("d"));
    let winner = store
        .delayed_event_by_txn(alice(), Some(&upper), &txn)
        .await?
        .unwrap();
    assert!(matches!(winner.delay_id.as_str(), "first" | "second"));
    assert_eq!(winner.finalised.unwrap().ts, 777);
    for (user, device, tx, expected) in [
        (alice(), Some(lower.as_ref()), &txn, "other-device"),
        (alice(), None, &txn, "no-device"),
        (alice(), Some(ruma::device_id!("")), &txn, "no-device"),
        (bob(), Some(upper.as_ref()), &txn, "other-user"),
        (alice(), Some(upper.as_ref()), &long("txn-a"), "txn-case"),
    ] {
        assert_eq!(
            store
                .delayed_event_by_txn(user, device, tx)
                .await?
                .unwrap()
                .delay_id,
            expected
        );
    }
    assert_eq!(
        store
            .delayed_event_by_txn(bob(), Some(&lower), &txn)
            .await?,
        None
    );
    Ok(())
}

fn sticky_state(id: &str, user: &UserId) -> DelayedEvent {
    DelayedEvent {
        event_type: long("State"),
        state_key: Some(long("Key")),
        sticky: Some(Sticky {
            marker: StickyMarker::Stable,
            duration_ms: 300,
        }),
        ..pending(id, user)
    }
}

fn schedules() -> Vec<DelayedEvent> {
    vec![
        sticky_state("status", alice()),
        sticky_state("same-tuple", bob()),
        DelayedEvent {
            state_key: Some(long("key")),
            delay_ms: 30,
            ..sticky_state("other-key", alice())
        },
        DelayedEvent {
            event_type: long("state"),
            delay_ms: 40,
            ..sticky_state("other-type", bob())
        },
        DelayedEvent {
            room_id: room_id!("!Delayed:test").to_owned(),
            delay_ms: 50,
            ..sticky_state("other-room", bob())
        },
        DelayedEvent {
            event_type: long("State"),
            delay_ms: 10,
            sticky: Some(Sticky {
                marker: StickyMarker::Unstable,
                duration_ms: 10,
            }),
            ..pending("timeline", alice())
        },
    ]
}

fn ids(events: &[DelayedEvent]) -> Vec<&str> {
    events.iter().map(|e| e.delay_id.as_str()).collect()
}

async fn schedule_state(store: &dyn DelayedEventStore) -> Result<()> {
    assert_eq!(store.next_delayed_event_due().await?, None);
    for event in schedules() {
        store.add_delayed_event(&event).await?;
    }
    assert_eq!(store.next_delayed_event_due().await?, Some(110));
    assert_eq!(store.due_delayed_events(109).await?, []);
    assert_eq!(ids(&store.due_delayed_events(110).await?), ["timeline"]);
    assert!(store.restart_delayed_event("timeline", 150).await?);
    assert!(store.restart_delayed_event("timeline", 150).await?);
    // Restarted: no longer due, so the worker's claim leaves it alone.
    assert!(!store.finalise_due_delayed_event("timeline", 150).await?);
    assert_eq!(store.next_delayed_event_due().await?, Some(120));
    assert_eq!(store.count_delayed_state_events().await?, 5);
    let room = room_id!("!delayed:test");
    assert_eq!(
        store
            .remove_delayed_state_events(room, &long("State"), &long("Key"))
            .await?,
        2
    );
    assert_eq!(
        store
            .remove_delayed_state_events(room, &long("State"), &long("Key"))
            .await?,
        0
    );
    Ok(())
}

async fn verify_schedules(store: &dyn DelayedEventStore) -> Result<()> {
    assert_eq!(store.count_delayed_state_events().await?, 3);
    assert_eq!(store.next_delayed_event_due().await?, Some(130));
    assert_eq!(
        ids(&store.due_delayed_events(159).await?),
        ["other-key", "other-type", "other-room"]
    );
    assert_eq!(
        ids(&store.due_delayed_events(160).await?),
        ["other-key", "other-type", "other-room", "timeline"]
    );
    for mut event in schedules() {
        if matches!(event.delay_id.as_str(), "status" | "same-tuple") {
            assert_eq!(store.get_delayed_event(&event.delay_id).await?, None);
            assert!(
                store
                    .get_delayed_event_any(&event.delay_id)
                    .await?
                    .unwrap()
                    .finalised
                    .is_some()
            );
        } else {
            if event.delay_id == "timeline" {
                event.running_since = 150;
            }
            assert_eq!(
                store.get_delayed_event(&event.delay_id).await?.as_ref(),
                Some(&event)
            );
        }
    }
    // Same-millisecond creation order is deliberately unspecified by the trait.
    let alice_events = store.delayed_events_for_user(alice()).await?;
    let mut pending = ids(&alice_events);
    pending.sort_unstable();
    assert_eq!(pending, ["other-key", "timeline"]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_delayed_events_test"]
async fn delayed_events_survive_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name,tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await?;
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_DELAYED_EVENTS").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_delayed_events_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_delayed_events_test", 0));
            let store = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            claim_outcome_and_prune(&store, &peer).await?;
            schedule_transactions(&store, &peer).await?;
            schedule_state(&store).await?;
            store.close().await;
            peer.close().await;
            MySqlStore::connect(&url, 1).await?
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_DELAYED_EVENTS value"),
    };
    conn.close().await?;
    verify_mappings(&reader).await?;
    verify_transactions(&reader).await?;
    verify_schedules(&reader).await?;
    reader.close().await;
    Ok(())
}
