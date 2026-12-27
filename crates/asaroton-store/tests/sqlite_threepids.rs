//! Email verification codes are not stored until the mail is delivered.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    NewUser, RegistrationEmail, ThreepidBinding, ThreepidConfirmation, ThreepidDelivery,
    ThreepidIssue, ThreepidPurpose, ThreepidSession, ThreepidStore, UserThreepid, now_ts,
    sqlite::SqliteStore,
};
use ruma::{UserId, user_id};

const MAIL: &str = "Alice@example.org";

async fn database() -> (tempfile::TempDir, String, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("store.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    (dir, url, store)
}

fn proof(sid: &str, purpose: ThreepidPurpose) -> ThreepidSession {
    let now = now_ts();
    ThreepidSession {
        purpose,
        sid: sid.into(),
        client_secret: "client".into(),
        medium: "email".into(),
        address: MAIL.into(),
        token_hash: "original-digest".into(),
        send_attempt: 1,
        next_link: Some("https://example.org/verified".into()),
        created_ts: now,
        last_sent_ts: now,
        expires_ts: now + 60_000,
        validated_at: None,
        failures: 0,
    }
}

fn account(id: &UserId) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some("password".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

async fn start(
    db: &SqliteStore,
    proof: &ThreepidSession,
) -> asaroton_store::Result<ThreepidDelivery> {
    let ThreepidIssue::Send(delivery) = db.put_threepid_session(proof.clone(), 0).await? else {
        panic!("mail delivery should have been reserved");
    };
    Ok(delivery)
}

#[tokio::test]
async fn competing_requests_reuse_only_delivered_codes_and_cancelled_resends_keep_the_original()
-> asaroton_store::Result<()> {
    use ThreepidConfirmation::{Confirmed, WrongCode};
    let (dir, url, db) = database().await;
    #[cfg(unix)]
    let peer = {
        let alias = dir.path().join("alias.db");
        std::os::unix::fs::symlink(dir.path().join("store.db"), &alias).unwrap();
        SqliteStore::connect(&format!("sqlite://{}", alias.display())).await?
    };
    #[cfg(not(unix))]
    let peer = SqliteStore::connect(&url).await?;
    let original = proof("first", ThreepidPurpose::Add);
    let initial = start(&db, &original).await?;
    for _ in 0..2 {
        assert!(matches!(
            peer.put_threepid_session(original.clone(), 0).await?,
            ThreepidIssue::InFlight
        ));
    }
    assert!(peer.threepid_session("first").await?.is_none());
    initial.rollback().await?;
    let interrupted = start(&peer, &original).await?;
    drop(interrupted);
    assert!(db.threepid_session("first").await?.is_none());
    start(&db, &original).await?.commit().await?;
    assert_eq!(
        peer.threepid_session_for("client", "email", MAIL).await?,
        Some(original.clone())
    );
    assert!(
        matches!(peer.put_threepid_session(original.clone(),0).await?,ThreepidIssue::Reuse(sid) if sid == "first")
    );

    let newer = ThreepidSession {
        sid: "different".into(),
        token_hash: "next-digest".into(),
        send_attempt: 2,
        created_ts: 0,
        ..original.clone()
    };
    assert!(
        matches!(peer.put_threepid_session(newer.clone(),60_000).await?,ThreepidIssue::RetryAfter(duration) if !duration.is_zero())
    );
    let failed = start(&db, &newer).await?;
    assert_eq!(failed.sid, "first");
    assert_eq!(
        peer.threepid_session("first").await?,
        Some(original.clone())
    );
    let (confirm, rollback) = tokio::join!(
        peer.confirm_threepid_session("first", "client", "wrong", 5),
        failed.rollback()
    );
    rollback?;
    assert_eq!(confirm?, WrongCode);
    let dropped = start(&db, &newer).await?;
    drop(dropped);
    assert_eq!(
        peer.confirm_threepid_session("first", "client", "next-digest", 5)
            .await?,
        WrongCode
    );
    let saved = peer.threepid_session("first").await?.unwrap();
    assert_eq!(saved.failures, 2);
    assert_eq!(saved.token_hash, original.token_hash);
    start(&db, &newer).await?.commit().await?;
    assert_eq!(
        peer.threepid_session("first").await?.unwrap().created_ts,
        original.created_ts
    );
    assert_eq!(
        peer.confirm_threepid_session("first", "client", "next-digest", 5)
            .await?,
        Confirmed(original.next_link.clone())
    );
    assert!(
        matches!(db.put_threepid_session(ThreepidSession { send_attempt:3, ..newer },0).await?,ThreepidIssue::Reuse(sid) if sid == "first")
    );
    peer.close().await;
    db.close().await;
    let db = SqliteStore::connect(&url).await?;
    assert!(
        db.threepid_session("first")
            .await?
            .unwrap()
            .validated_at
            .is_some()
    );
    drop(dir);
    Ok(())
}

#[tokio::test]
async fn a_mail_on_its_way_holds_up_nothing_but_another_for_the_same_proof()
-> asaroton_store::Result<()> {
    let (_dir, _url, db) = database().await;
    let (_separate_dir, _separate_url, other) = database().await;
    let primary = proof("id", ThreepidPurpose::Registration);
    let held = start(&db, &primary).await?;
    // The identical session in a different database has no reservation.
    start(&other, &primary).await?.commit().await?;
    let different = ThreepidSession {
        client_secret: "other".into(),
        sid: "second".into(),
        ..primary
    };
    // Nor has another proof in this one, and anything else can be written.
    start(&db, &different).await?.commit().await?;
    db.create_user(account(user_id!("@carol:example.org")))
        .await?;
    held.commit().await?;
    assert!(db.threepid_session("id").await?.is_some());
    Ok(())
}

#[tokio::test]
async fn a_code_given_back_while_the_next_is_on_its_way_stands() -> asaroton_store::Result<()> {
    let (_dir, _url, db) = database().await;
    let first = proof("first", ThreepidPurpose::Add);
    start(&db, &first).await?.commit().await?;
    let next = ThreepidSession {
        token_hash: "next-digest".into(),
        send_attempt: 2,
        ..first.clone()
    };
    let sending = start(&db, &next).await?;
    assert_eq!(
        db.confirm_threepid_session("first", "client", &first.token_hash, 5)
            .await?,
        ThreepidConfirmation::Confirmed(first.next_link.clone())
    );
    sending.commit().await?;
    let session = db.threepid_session("first").await?.unwrap();
    assert!(session.validated_at.is_some());
    assert_eq!(session.token_hash, first.token_hash);
    Ok(())
}

#[tokio::test]
async fn only_a_confirmed_proof_for_the_right_purpose_binds_a_mailbox() -> asaroton_store::Result<()>
{
    use ThreepidBinding::{Bound, InUse, Unconfirmed, UnknownOrExpired};
    let (_dir, _url, db) = database().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    db.create_user(account(alice)).await?;
    let add = proof("add", ThreepidPurpose::Add);
    let signup = ThreepidSession {
        purpose: ThreepidPurpose::Registration,
        sid: "new".into(),
        ..add.clone()
    };
    start(&db, &add).await?.commit().await?;
    start(&db, &signup).await?.commit().await?;
    assert_eq!(
        db.threepid_session_for_purpose("client", "email", MAIL, ThreepidPurpose::Registration)
            .await?,
        Some(signup)
    );
    assert_eq!(
        db.bind_validated_threepid(alice, "new", "client").await?,
        UnknownOrExpired
    );
    assert_eq!(
        db.bind_validated_threepid(alice, "add", "client").await?,
        Unconfirmed
    );
    assert_eq!(
        db.confirm_threepid_session("new", "client", &add.token_hash, 1)
            .await?,
        ThreepidConfirmation::Confirmed(add.next_link.clone())
    );
    db.create_user_with_registration_evidence(
        account(bob),
        None,
        None,
        Some(RegistrationEmail::ClassicSession {
            sid: "new",
            client_secret: "client",
        }),
    )
    .await?
    .unwrap();
    assert_eq!(
        db.threepid_owner("email", MAIL).await?.as_deref(),
        Some(bob)
    );
    assert!(!db.delete_legacy_email_alias(bob, MAIL).await?);
    assert!(
        db.threepid_owner("email", "alice@example.org")
            .await?
            .is_none()
    );
    assert_eq!(
        db.confirm_threepid_session("add", "client", &add.token_hash, 1)
            .await?,
        ThreepidConfirmation::Confirmed(add.next_link)
    );
    assert_eq!(
        db.bind_validated_threepid(alice, "add", "client").await?,
        InUse
    );
    assert!(db.threepid_session("add").await?.is_some());
    let original = db.user_threepids(bob).await?;
    assert_eq!(
        db.bind_validated_threepid(bob, "add", "client").await?,
        Bound
    );
    assert_eq!(db.user_threepids(bob).await?, original);
    assert!(db.threepid_session("add").await?.is_none());
    assert!(!db.delete_user_threepid(alice, "email", MAIL).await?);
    db.delete_user_threepids(bob).await?;
    let address = UserThreepid {
        user_id: alice.to_owned(),
        medium: "email".into(),
        address: "alice@example.org".into(),
        validated_at: 3,
        added_at: 5,
    };
    assert!(db.add_user_threepid(address.clone()).await?);
    assert!(!db.add_user_threepid(address.clone()).await?);
    assert_eq!(db.user_threepids(alice).await?, [address]);
    assert!(
        db.delete_legacy_email_alias(alice, "alice@example.org")
            .await?
    );
    Ok(())
}

#[tokio::test]
async fn failure_limit_expiration_and_purge_apply_to_the_current_attempt()
-> asaroton_store::Result<()> {
    use ThreepidConfirmation::{TooManyFailures, UnknownOrExpired, WrongCode};
    let (_dir, _url, db) = database().await;
    let first = proof("first", ThreepidPurpose::Add);
    start(&db, &first).await?.commit().await?;
    assert_eq!(
        db.confirm_threepid_session("first", "wrong", &first.token_hash, 1)
            .await?,
        UnknownOrExpired
    );
    assert_eq!(
        db.confirm_threepid_session("first", "client", "wrong", 1)
            .await?,
        WrongCode
    );
    assert_eq!(
        db.confirm_threepid_session("first", "client", &first.token_hash, 1)
            .await?,
        TooManyFailures
    );
    db.delete_threepid_session("first").await?;
    let expired = ThreepidSession {
        expires_ts: 3,
        ..first.clone()
    };
    start(&db, &expired).await?.commit().await?;
    assert_eq!(
        db.confirm_threepid_session("first", "client", &first.token_hash, 1)
            .await?,
        UnknownOrExpired
    );
    let live = ThreepidSession {
        sid: "fresh".into(),
        ..first
    };
    start(&db, &live).await?.commit().await?;
    assert!(db.threepid_session("first").await?.is_none());
    db.purge_expired_threepid_sessions(live.expires_ts - 1)
        .await?;
    assert_eq!(db.threepid_session("fresh").await?, Some(live.clone()));
    db.purge_expired_threepid_sessions(live.expires_ts).await?;
    assert!(db.threepid_session("fresh").await?.is_none());
    Ok(())
}
