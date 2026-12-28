use std::time::Duration;

use ruma::{OwnedRoomId, OwnedUserId, room_id, user_id};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{
    DelayedEvent, DelayedEventStore, DelegatedLeave, OpenIdOwner, Result, RtcParticipant, RtcStore,
};

fn long(suffix: &str) -> String {
    format!("{}\0{suffix}", "雪".repeat(1500))
}

fn participant(lk_room: &str, identity: &str, ts: i64) -> RtcParticipant {
    RtcParticipant {
        lk_room: long(lk_room),
        lk_identity: long(identity),
        user_id: user_id!("@alice:test").to_owned(),
        device_id: Some(long("Phone").into()),
        room_id: room_id!("!room:test").to_owned(),
        issued_ts: ts,
    }
}

fn transferred(mut p: RtcParticipant) -> RtcParticipant {
    p.user_id = user_id!("@Bob:test").to_owned();
    p.device_id = None;
    p.room_id = room_id!("!ROOM:test").to_owned();
    p
}

fn owner(user_id: &OwnedUserId, audience: Option<String>) -> OpenIdOwner {
    OpenIdOwner {
        user_id: user_id.clone(),
        device_id: None,
        audience,
    }
}

async fn tokens_and_participants(store: &dyn RtcStore) -> Result<()> {
    let a = participant("Room", "A", 9);
    let b = participant("Room", "a", 10);
    store
        .add_openid_token(&long("A"), &a.user_id, None, Some(&long("Service")), 10)
        .await?;
    assert!(
        store
            .add_openid_token(&long("A"), user_id!("@other:test"), None, None, 100)
            .await
            .unwrap_err()
            .is_unique_violation()
    );
    assert_eq!(
        store.openid_token_owner(&long("A"), 9).await?,
        Some(owner(&a.user_id, Some(long("Service"))))
    );
    assert_eq!(store.openid_token_owner(&long("A"), 10).await?, None);
    store
        .add_openid_token(&long("a"), &b.user_id, None, None, 100)
        .await?;
    store
        .add_openid_token(
            &long("a "),
            user_id!("@Bob:test"),
            None,
            Some(&long("b")),
            101,
        )
        .await?;
    assert_eq!(store.purge_expired_openid_tokens(10).await?, 1);
    assert_eq!(store.purge_expired_openid_tokens(10).await?, 0);

    for p in [
        &a,
        &b,
        &participant("room", "A", 10),
        &participant("other", "A", 9),
    ] {
        store.add_rtc_participant(p).await?;
    }
    let refreshed = transferred(participant("Room", "A", 12));
    store.add_rtc_participant(&refreshed).await?;
    store.add_rtc_participant(&refreshed).await?;
    let mut slots = store.rtc_slots_since(&b.room_id, 10).await?;
    slots.sort_unstable();
    assert_eq!(slots, [(long("Room"), 10), (long("room"), 10)]);
    let slots = store.rtc_slots_since(&refreshed.room_id, 12).await?;
    assert_eq!(slots, [(long("Room"), 12)]);
    let other = participant("other", "A", 9);
    assert!(
        store
            .rtc_participant(&other.lk_room, &other.lk_identity)
            .await?
            .is_some()
    );
    assert_eq!(store.purge_rtc_participants_before(10).await?, 1);
    assert_eq!(
        store
            .rtc_participant(&other.lk_room, &other.lk_identity)
            .await?,
        None
    );
    store
        .remove_rtc_participant(&long("room"), &long("A"))
        .await?;
    store
        .remove_rtc_participant(&long("room"), &long("A"))
        .await?;
    Ok(())
}

fn leave(id: &str, lk_room: &str, identity: &str, ts: i64) -> DelegatedLeave {
    DelegatedLeave {
        delay_id: long(id),
        user_id: user_id!("@alice:test").to_owned(),
        room_id: room_id!("!room:test").to_owned(),
        lk_room: long(lk_room),
        lk_identity: long(identity),
        created_ts: ts,
        connected_ts: None,
    }
}

fn pending(leave: &DelegatedLeave) -> DelayedEvent {
    DelayedEvent {
        delay_id: leave.delay_id.clone(),
        user_id: leave.user_id.clone(),
        device_id: None,
        room_id: leave.room_id.clone(),
        event_type: "m.rtc.member".into(),
        state_key: Some(leave.user_id.to_string()),
        content: json!({}),
        delay_ms: 10,
        running_since: 1,
        txn_id: None,
        finalised: None,
        sticky: None,
    }
}

fn final_leaves() -> [DelegatedLeave; 2] {
    let mut second = leave("a", "new room", "id ", 30);
    second.user_id = user_id!("@Bob:test").to_owned();
    second.room_id = room_id!("!ROOM:test").to_owned();
    let mut first = leave("A", "new room", "id", 30);
    first.connected_ts = Some(44);
    [first, second]
}

async fn competing_delegations(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let left = leave("race-A", "room", "racer", 7);
    let right = leave("race-a", "room", "racer", 8);
    for l in [&left, &right] {
        db.add_delayed_event(&pending(l)).await?;
    }
    let (a, b) = tokio::join!(
        db.add_delegated_leave(&left),
        peer.add_delegated_leave(&right)
    );
    assert!(a? && b?);
    let winner = db
        .delegated_leave_for(&left.lk_room, &left.lk_identity)
        .await?
        .unwrap();
    assert!(winner == left || winner == right);
    assert_eq!(
        peer.delegated_leaves().await?,
        std::slice::from_ref(&winner)
    );
    assert!(peer.remove_delegated_leave(&winner.delay_id).await?);
    assert!(!db.remove_delegated_leave(&winner.delay_id).await?);
    Ok(())
}

async fn replace_delegation(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let a = leave("A", "Room", "id", 1);
    let mut b = leave("a", "Room", "id", 2);
    b.user_id = user_id!("@Bob:test").to_owned();
    b.room_id = room_id!("!ROOM:test").to_owned();
    db.add_delayed_event(&pending(&a)).await?;
    db.add_delayed_event(&pending(&b)).await?;
    assert!(db.add_delegated_leave(&a).await?);
    peer.mark_delegated_leave_connected(&a.delay_id, 15).await?;
    let connected = DelegatedLeave {
        connected_ts: Some(15),
        ..a.clone()
    };

    // The target disappears in a separate uncommitted transaction. A replacement
    // must wait for that transaction while the previous registration is usable.
    let disappearing = leave("vanished", "Room", "id", 20);
    db.add_delayed_event(&pending(&disappearing)).await?;
    let mut deletion = db.pool.begin().await?;
    sqlx::query("DELETE FROM delayed_events WHERE delay_hash=UNHEX(SHA2(?,256)) AND delay_id=?")
        .bind(disappearing.delay_id.as_bytes())
        .bind(disappearing.delay_id.as_bytes())
        .execute(&mut *deletion)
        .await?;
    let replacement = peer.add_delegated_leave(&disappearing);
    tokio::pin!(replacement);
    tokio::select! {
        result = &mut replacement => panic!("replacement ignored pending delete: {result:?}"),
        () = tokio::time::sleep(Duration::from_millis(40)) => {}
    }
    assert_eq!(
        db.delegated_leaves().await?,
        std::slice::from_ref(&connected)
    );
    deletion.commit().await?;
    assert!(!replacement.await?);

    sqlx::raw_sql(
        "CREATE TRIGGER reject_test_delegation BEFORE INSERT ON rtc_delegated_leaves
         FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rollback'",
    )
    .execute(&db.pool)
    .await?;
    assert!(peer.add_delegated_leave(&b).await.is_err());
    sqlx::raw_sql("DROP TRIGGER reject_test_delegation")
        .execute(&db.pool)
        .await?;
    assert_eq!(peer.delegated_leaves().await?, [connected]);
    assert!(db.add_delegated_leave(&b).await?);
    assert_eq!(peer.delegated_leaves().await?, std::slice::from_ref(&b));

    let [first, second] = final_leaves();
    // B moves onto A's current participant while keeping B's Matrix owner.
    let occupied = DelegatedLeave {
        lk_room: second.lk_room.clone(),
        lk_identity: second.lk_identity.clone(),
        ..first.clone()
    };
    assert!(db.add_delegated_leave(&occupied).await?);
    let reassigned = DelegatedLeave {
        user_id: a.user_id.clone(),
        room_id: a.room_id.clone(),
        ..second.clone()
    };
    assert!(peer.add_delegated_leave(&reassigned).await?);
    assert!(db.add_delegated_leave(&reassigned).await?);
    assert_eq!(
        db.delegated_leave_for(&second.lk_room, &second.lk_identity)
            .await?,
        Some(second)
    );
    assert_eq!(
        db.delegated_leave_for(&b.lk_room, &b.lk_identity).await?,
        None
    );
    assert!(!db.remove_delegated_leave(&first.delay_id).await?);
    assert!(db.add_delegated_leave(&first).await?);

    let temporary = leave("prune", "room", "pruned", 39);
    db.add_delayed_event(&pending(&temporary)).await?;
    assert!(db.finalise_delayed_event(&temporary.delay_id, 67).await?);
    assert!(peer.add_delegated_leave(&temporary).await?);
    assert_eq!(db.prune_finalised_delayed_events(67, 1).await?, 0);
    assert_eq!(db.prune_finalised_delayed_events(68, 1).await?, 1);
    assert_eq!(
        peer.delegated_leave_for(&temporary.lk_room, &temporary.lk_identity)
            .await?,
        None
    );
    peer.mark_delegated_leave_connected(&temporary.delay_id, 99)
        .await?;
    assert!(!db.remove_delegated_leave(&temporary.delay_id).await?);
    Ok(())
}

async fn verify(db: &dyn RtcStore) -> Result<()> {
    let alice: OwnedUserId = user_id!("@alice:test").into();
    let bob: OwnedUserId = user_id!("@Bob:test").into();
    assert_eq!(db.openid_token_owner(&long("A"), 0).await?, None);
    assert_eq!(
        db.openid_token_owner(&long("a"), 99).await?,
        Some(owner(&alice, None))
    );
    assert_eq!(
        db.openid_token_owner(&long("a "), 100).await?,
        Some(owner(&bob, Some(long("b"))))
    );
    assert_eq!(db.openid_token_owner(&long("a "), 101).await?, None);
    let b = participant("Room", "a", 10);
    let a = transferred(participant("Room", "A", 12));
    assert_eq!(
        db.rtc_participant(&a.lk_room, &a.lk_identity).await?,
        Some(a.clone())
    );
    assert_eq!(
        db.rtc_participant(&long("room"), &a.lk_identity).await?,
        None
    );
    assert_eq!(
        db.rtc_participants_for(&a.room_id, &bob).await?,
        std::slice::from_ref(&a)
    );
    let room: OwnedRoomId = room_id!("!room:test").into();
    assert_eq!(db.rtc_participants_for(&room, &alice).await?, [b]);
    assert_eq!(db.rtc_participants_for(&room, &bob).await?, []);
    assert_eq!(db.rtc_participants_for(&a.room_id, &alice).await?, []);
    let expected = final_leaves();
    assert_eq!(db.delegated_leaves().await?, expected);
    for row in expected {
        assert_eq!(
            db.delegated_leave_for(&row.lk_room, &row.lk_identity)
                .await?,
            Some(row)
        );
    }
    Ok(())
}

#[path = "../../../tests/fixtures/call_standings.rs"]
mod call_standings;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_call_standings_test"]
async fn who_may_be_in_a_call() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    call_standings::check(&db).await;
    db.close().await;
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 RTC database"]
async fn rtc_state_survives_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn)
    .await?;
    conn.close().await?;
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_RTC").as_deref() {
        Ok("1") => assert_eq!(name, "asaroton_rtc_restored_test"),
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_rtc_test", 0));
            let store = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            tokens_and_participants(&store).await?;
            competing_delegations(&store, &peer).await?;
            replace_delegation(&store, &peer).await?;
            peer.close().await;
            store.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_RTC"),
    }
    let reader = read_only_store(&url).await;
    verify(&reader).await?;
    reader.close().await;
    Ok(())
}
