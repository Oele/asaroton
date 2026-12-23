//! Persisted scheduling, send claims and per-sender sync metadata for delayed events.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use std::collections::HashMap;

use asaroton_core::sticky::{Sticky, StickyMarker};
use asaroton_store::{DelayedEvent, DelayedEventFinalised, DelayedEventStore, sqlite::SqliteStore};
use ruma::{device_id, event_id, room_id, user_id};
use serde_json::json;

async fn database() -> (tempfile::TempDir, String, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("delayed.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

fn pending(id: &str) -> DelayedEvent {
    DelayedEvent {
        delay_id: id.into(),
        user_id: user_id!("@alice:example.org").to_owned(),
        device_id: None,
        room_id: room_id!("!room:example.org").to_owned(),
        event_type: "m.room.message".into(),
        state_key: None,
        content: json!({"msgtype": "m.text", "body": "gepland", "nested": [true, null, 2]}),
        delay_ms: 20,
        running_since: 100,
        txn_id: None,
        finalised: None,
        sticky: None,
    }
}

fn ids(events: &[DelayedEvent]) -> Vec<&str> {
    events.iter().map(|event| event.delay_id.as_str()).collect()
}

#[tokio::test]
async fn transaction_ids_are_unique_per_sender_and_device_and_survive_reopen()
-> asaroton_store::Result<()> {
    let (_dir, url, first) = database().await;
    let second = SqliteStore::connect(&url).await?;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let tablet = device_id!("TABLET");
    let with_txn = |id| DelayedEvent {
        txn_id: Some("txn".into()),
        ..pending(id)
    };
    let a = with_txn("a");
    let b = with_txn("b");
    let (a_write, b_write) =
        tokio::join!(first.add_delayed_event(&a), second.add_delayed_event(&b));
    let winner = match (a_write, b_write) {
        (Ok(()), Err(conflict)) => {
            assert!(conflict.is_unique_violation());
            a
        }
        (Err(conflict), Ok(())) => {
            assert!(conflict.is_unique_violation());
            b
        }
        other => panic!("expected exactly one reservation, received {other:?}"),
    };
    let device_entry = DelayedEvent {
        device_id: Some(tablet.to_owned()),
        ..with_txn("tablet")
    };
    let bob_entry = DelayedEvent {
        user_id: bob.to_owned(),
        ..with_txn("bob")
    };
    first.add_delayed_event(&device_entry).await?;
    second.add_delayed_event(&bob_entry).await?;
    assert!(first.finalise_delayed_event(&winner.delay_id, 200).await?);
    first.close().await;
    second.close().await;

    let db = SqliteStore::connect(&url).await?;
    let retry = db.delayed_event_by_txn(alice, None, "txn").await?.unwrap();
    assert_eq!(retry.delay_id, winner.delay_id);
    assert_eq!(retry.finalised.unwrap().ts, 200);
    assert_eq!(
        db.delayed_event_by_txn(alice, Some(tablet), "txn").await?,
        Some(device_entry)
    );
    assert_eq!(
        db.delayed_event_by_txn(bob, None, "txn").await?,
        Some(bob_entry)
    );
    assert!(
        db.delayed_event_by_txn(bob, Some(tablet), "txn")
            .await?
            .is_none()
    );
    assert_eq!(ids(&db.delayed_events_for_user(alice).await?), ["tablet"]);
    Ok(())
}

#[tokio::test]
async fn one_sender_claims_the_event_and_its_sync_annotation_survives_pruning()
-> asaroton_store::Result<()> {
    let (_dir, url, db) = database().await;
    let other = SqliteStore::connect(&url).await?;
    let event = event_id!("$sent:example.org");
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    db.add_delayed_event(&pending("send")).await?;
    let (a, b) = tokio::join!(
        db.finalise_delayed_event("send", 42),
        other.finalise_delayed_event("send", 42)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(db.get_delayed_event("send").await?.is_none());
    assert!(!db.restart_delayed_event("send", 100).await?);

    let error = json!({"errcode":"M_FORBIDDEN","error":"send failed","details":["nested",null]});
    other
        .record_delayed_event_outcome("send", None, Some(&error))
        .await?;
    let cancelled = db.get_delayed_event_any("send").await?.unwrap();
    assert_eq!(
        cancelled.finalised,
        Some(DelayedEventFinalised {
            ts: 42,
            error: Some(error),
            event_id: None
        })
    );
    other.unfinalise_delayed_event("send").await?;
    assert_eq!(db.get_delayed_event("send").await?, Some(pending("send")));
    assert!(db.finalise_delayed_event("send", 43).await?);
    db.record_delayed_event_outcome("send", Some(event), None)
        .await?;
    let sent = other.get_delayed_event_any("send").await?.unwrap();
    assert_eq!(
        sent.finalised,
        Some(DelayedEventFinalised {
            ts: 43,
            error: None,
            event_id: Some(event.to_string())
        })
    );
    assert_eq!(db.prune_finalised_delayed_events(44, 10).await?, 1);
    assert!(db.get_delayed_event_any("send").await?.is_none());
    db.close().await;
    other.close().await;
    let reopened = SqliteStore::connect(&url).await?;
    let requests = [
        event.to_owned(),
        event_id!("$other:example.org").to_owned(),
        event.to_owned(),
    ];
    assert_eq!(
        reopened.delay_ids_for_events(alice, &requests).await?,
        HashMap::from([(event.to_owned(), "send".into())])
    );
    assert!(
        reopened
            .delay_ids_for_events(bob, &requests)
            .await?
            .is_empty()
    );
    assert!(reopened.delay_ids_for_events(alice, &[]).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn pruning_applies_age_and_newest_count_per_sender_and_preserves_pending_events()
-> asaroton_store::Result<()> {
    let (_dir, _url, db) = database().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    for (name, who, ts) in [
        ("expired", alice, 9),
        ("surplus", alice, 10),
        ("second", alice, 11),
        ("newest", alice, 12),
        ("on-cutoff", bob, 10),
    ] {
        db.add_delayed_event(&DelayedEvent {
            user_id: who.to_owned(),
            ..pending(name)
        })
        .await?;
        assert!(db.finalise_delayed_event(name, ts).await?);
    }
    db.add_delayed_event(&pending("pending")).await?;
    assert_eq!(db.prune_finalised_delayed_events(10, 2).await?, 2);
    for id in ["expired", "surplus"] {
        assert!(db.get_delayed_event_any(id).await?.is_none());
    }
    for id in ["second", "newest", "on-cutoff"] {
        assert!(db.get_delayed_event_any(id).await?.is_some());
    }
    assert_eq!(db.prune_finalised_delayed_events(10, 0).await?, 3);
    assert_eq!(
        db.get_delayed_event("pending").await?,
        Some(pending("pending"))
    );
    Ok(())
}

#[tokio::test]
async fn scheduling_restart_and_state_replacement_respect_due_time_and_state_tuple()
-> asaroton_store::Result<()> {
    let (_dir, url, db) = database().await;
    let room = room_id!("!room:example.org");
    assert_eq!(db.next_delayed_event_due().await?, None);
    let status = DelayedEvent {
        state_key: Some("slot".into()),
        event_type: "example.status".into(),
        sticky: Some(Sticky {
            marker: StickyMarker::Stable,
            duration_ms: 300,
        }),
        ..pending("status")
    };
    let other_key = DelayedEvent {
        delay_id: "other-key".into(),
        state_key: Some(String::new()),
        delay_ms: 30,
        ..status.clone()
    };
    let other_room = DelayedEvent {
        delay_id: "other-room".into(),
        room_id: room_id!("!other:example.org").to_owned(),
        delay_ms: 40,
        ..status.clone()
    };
    let timeline = DelayedEvent {
        sticky: Some(Sticky {
            marker: StickyMarker::Unstable,
            duration_ms: 10,
        }),
        event_type: "example.status".into(),
        delay_ms: 10,
        ..pending("timeline")
    };
    for event in [&other_room, &status, &other_key, &timeline] {
        db.add_delayed_event(event).await?;
    }
    db.close().await;
    let db = SqliteStore::connect(&url).await?;
    assert_eq!(
        db.get_delayed_event("status").await?.as_ref(),
        Some(&status)
    );
    assert_eq!(
        db.get_delayed_event("timeline").await?.as_ref(),
        Some(&timeline)
    );
    assert_eq!(db.count_delayed_state_events().await?, 3);
    assert_eq!(db.next_delayed_event_due().await?, Some(110));
    assert_eq!(
        db.due_delayed_events(109).await?,
        Vec::<DelayedEvent>::new()
    );
    assert_eq!(
        ids(&db.due_delayed_events(120).await?),
        ["timeline", "status"]
    );
    assert!(db.restart_delayed_event("timeline", 150).await?);
    assert_eq!(db.next_delayed_event_due().await?, Some(120));
    assert_eq!(
        db.remove_delayed_state_events(room, "example.status", "slot")
            .await?,
        1
    );
    assert_eq!(
        db.remove_delayed_state_events(room, "example.status", "slot")
            .await?,
        0
    );
    assert_eq!(db.count_delayed_state_events().await?, 2);
    let due = db.due_delayed_events(160).await?;
    assert_eq!(ids(&due), ["other-key", "other-room", "timeline"]);
    assert_eq!(due[2].running_since, 150);
    Ok(())
}

#[tokio::test]
async fn the_worker_claims_an_event_only_while_it_is_still_due() -> asaroton_store::Result<()> {
    let (_dir, _url, store) = database().await;
    store.add_delayed_event(&pending("leave")).await?; // due at 120
    assert!(!store.finalise_due_delayed_event("leave", 119).await?);
    assert!(store.restart_delayed_event("leave", 115).await?); // due at 135
    assert!(!store.finalise_due_delayed_event("leave", 120).await?);
    assert_eq!(
        store
            .get_delayed_event_any("leave")
            .await?
            .unwrap()
            .finalised,
        None
    );
    assert!(store.finalise_due_delayed_event("leave", 135).await?);
    assert!(!store.finalise_due_delayed_event("leave", 200).await?);
    let finalised = store
        .get_delayed_event_any("leave")
        .await?
        .unwrap()
        .finalised;
    assert_eq!(finalised.map(|f| f.ts), Some(135));
    Ok(())
}
