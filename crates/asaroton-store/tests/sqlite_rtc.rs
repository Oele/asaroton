//! `OpenID` token expiry, `MatrixRTC` participants and delegated leaves.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    DelayedEvent, DelayedEventStore, DelegatedLeave, OpenIdOwner, RtcParticipant, RtcStore,
    sqlite::SqliteStore,
};
use ruma::{room_id, user_id};
use serde_json::json;

#[tokio::test]
async fn token_expiry_and_participant_refresh_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("rtc.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let room = room_id!("!call:x");
    let service = "https://calls.x/Livekit/jwt/";
    db.add_openid_token("one", alice, None, None, 25)
        .await
        .unwrap();
    db.add_openid_token("two", bob, None, Some(service), 50)
        .await
        .unwrap();
    assert!(
        db.add_openid_token("one", bob, None, None, 50)
            .await
            .is_err()
    );
    assert_eq!(
        db.openid_token_owner("one", 24).await.unwrap(),
        Some(OpenIdOwner {
            user_id: alice.to_owned(),
            device_id: None,
            audience: None,
        })
    );
    assert_eq!(db.openid_token_owner("one", 25).await.unwrap(), None);
    assert_eq!(db.purge_expired_openid_tokens(25).await.unwrap(), 1);
    let participant = RtcParticipant {
        lk_room: "sfu".to_owned(),
        lk_identity: "desktop".to_owned(),
        user_id: alice.to_owned(),
        device_id: Some("PHONE".into()),
        room_id: room.to_owned(),
        issued_ts: 12,
    };
    db.add_rtc_participant(&participant).await.unwrap();
    let refreshed = RtcParticipant {
        user_id: bob.to_owned(),
        device_id: None,
        issued_ts: 19,
        ..participant.clone()
    };
    db.add_rtc_participant(&refreshed).await.unwrap();
    let other = RtcParticipant {
        lk_room: "other".into(),
        ..participant
    };
    db.add_rtc_participant(&other).await.unwrap();
    db.close().await;
    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        db.openid_token_owner("two", 25).await.unwrap(),
        Some(OpenIdOwner {
            user_id: bob.to_owned(),
            device_id: None,
            audience: Some(service.to_owned()),
        })
    );
    assert_eq!(
        db.rtc_participant("sfu", "desktop").await.unwrap().as_ref(),
        Some(&refreshed)
    );
    assert_eq!(
        db.rtc_participants_for(room, alice).await.unwrap(),
        std::slice::from_ref(&other)
    );
    assert_eq!(
        db.rtc_participants_for(room, bob).await.unwrap(),
        [refreshed]
    );
    assert_eq!(db.purge_rtc_participants_before(12).await.unwrap(), 0);
    let mut slots = db.rtc_slots_since(room, 0).await.unwrap();
    slots.sort_unstable();
    assert_eq!(slots, [("other".to_owned(), 12), ("sfu".to_owned(), 19)]);
    let mut slots = db.rtc_slots_since(room, 13).await.unwrap();
    assert_eq!(slots.pop(), Some(("sfu".to_owned(), 19)));
    assert_eq!(slots, []);
    let elsewhere = db.rtc_slots_since(room_id!("!other:x"), 0).await.unwrap();
    assert_eq!(elsewhere, []);
    assert_eq!(db.purge_rtc_participants_before(19).await.unwrap(), 1);
    assert_eq!(db.rtc_participants_for(room, alice).await.unwrap(), []);
    db.remove_rtc_participant("sfu", "desktop").await.unwrap();
    assert_eq!(db.rtc_participant("sfu", "desktop").await.unwrap(), None);
}

#[tokio::test]
async fn delegated_leave_replacement_and_pruning_are_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("leaves.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let pending = DelayedEvent {
        delay_id: "first".into(),
        user_id: user_id!("@alice:x").to_owned(),
        device_id: None,
        room_id: room_id!("!call:x").to_owned(),
        event_type: "m.call.member".into(),
        state_key: Some("alice".into()),
        content: json!({}),
        delay_ms: 10,
        running_since: 1,
        txn_id: None,
        finalised: None,
        sticky: None,
    };
    let leave = DelegatedLeave {
        delay_id: "first".into(),
        user_id: pending.user_id.clone(),
        room_id: pending.room_id.clone(),
        lk_room: "call".into(),
        lk_identity: "alice".into(),
        created_ts: 4,
        connected_ts: None,
    };
    db.add_delayed_event(&pending).await.unwrap();
    assert!(db.add_delegated_leave(&leave).await.unwrap());
    let second = DelegatedLeave {
        delay_id: "second".into(),
        created_ts: 7,
        ..leave.clone()
    };
    assert!(!db.add_delegated_leave(&second).await.unwrap());
    assert_eq!(
        db.delegated_leave_for("call", "alice").await.unwrap(),
        Some(leave.clone())
    );
    db.add_delayed_event(&DelayedEvent {
        delay_id: "second".into(),
        ..pending.clone()
    })
    .await
    .unwrap();
    assert!(db.add_delegated_leave(&second).await.unwrap());
    assert!(!db.remove_delegated_leave("first").await.unwrap());
    db.mark_delegated_leave_connected("second", 10)
        .await
        .unwrap();
    let second = DelegatedLeave {
        connected_ts: Some(10),
        ..second
    };
    let third = DelegatedLeave {
        delay_id: "third".into(),
        lk_identity: "phone".into(),
        ..leave
    };
    db.add_delayed_event(&DelayedEvent {
        delay_id: "third".into(),
        ..pending
    })
    .await
    .unwrap();
    assert!(db.add_delegated_leave(&third).await.unwrap());
    let peer = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(peer.delegated_leaves().await.unwrap(), [third, second]);
    assert!(db.finalise_delayed_event("second", 9).await.unwrap());
    assert_eq!(db.prune_finalised_delayed_events(10, 100).await.unwrap(), 1);
    assert_eq!(
        peer.delegated_leave_for("call", "alice").await.unwrap(),
        None
    );
    assert!(peer.remove_delegated_leave("third").await.unwrap());
    assert_eq!(db.delegated_leaves().await.unwrap(), []);
}

#[path = "fixtures/call_standings.rs"]
mod call_standings;

#[tokio::test]
async fn who_may_be_in_a_call() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("standings.db").display());
    call_standings::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
