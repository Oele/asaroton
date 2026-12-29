#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    AccountEmailStore, Error, NewDeviceSession, NewUser, now_ts, sqlite::SqliteStore,
};
use ruma::{UserId, device_id, user_id};
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

const MAIL: &str = "One@example.org";

async fn accounts() -> (TempDir, String, SqliteStore) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("account.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    for user in [user_id!("@alice:test"), user_id!("@bob:test")] {
        store
            .create_user(NewUser {
                user_id: user.to_owned(),
                password_hash: Some("initial".into()),
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None,
            })
            .await
            .unwrap();
    }
    (dir, url, store)
}

async fn verify(db: &SqliteStore, user: &UserId, address: &str, digest: &str) {
    let now = now_ts();
    assert!(
        db.put_email_verification(user, address, digest, now + 60_000)
            .await
            .unwrap()
    );
    assert!(
        db.confirm_email_address(user, address, digest, now)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn verification_has_one_owner_and_revokes_competing_or_superseded_proofs() {
    let (_dir, url, a) = accounts().await;
    let b = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    let now = now_ts();
    let expires = now + 60_000;
    assert!(
        !a.put_email_verification(alice, MAIL, "already-expired", now)
            .await
            .unwrap()
    );
    assert!(
        a.put_email_verification(alice, MAIL, "previous", expires)
            .await
            .unwrap()
    );
    assert!(
        a.put_email_verification(alice, MAIL, "a", expires)
            .await
            .unwrap()
    );
    assert!(
        b.put_email_verification(bob, MAIL, "b", expires)
            .await
            .unwrap()
    );
    assert!(
        !a.confirm_email_address(alice, MAIL, "previous", now)
            .await
            .unwrap()
    );
    assert!(
        !a.confirm_email_address(alice, MAIL, "a", expires)
            .await
            .unwrap()
    );
    let (a_won, b_won) = tokio::join!(
        a.confirm_email_address(alice, MAIL, "a", now),
        b.confirm_email_address(bob, MAIL, "b", now)
    );
    assert_ne!(a_won.as_ref().unwrap(), b_won.as_ref().unwrap());
    let winner = if a_won.unwrap() { alice } else { bob };
    assert_eq!(b.verified_email_addresses(winner).await.unwrap(), [MAIL]);
    assert!(
        b.verified_email_owner("one@example.org")
            .await
            .unwrap()
            .is_none()
    );

    a.remove_email_address(winner, MAIL).await.unwrap();
    assert!(
        !a.confirm_email_address(alice, MAIL, "a", now)
            .await
            .unwrap()
    );
    assert!(!b.confirm_email_address(bob, MAIL, "b", now).await.unwrap());
    verify(&a, alice, MAIL, "new-owner").await;
    assert!(b.put_email_reset(MAIL, "reset", expires).await.unwrap());
    a.set_suspended(alice, true).await.unwrap();
    assert!(matches!(
        a.remove_email_address(alice, MAIL).await,
        Err(Error::Refused(_))
    ));
    assert_eq!(
        b.claim_email_reset("reset", now).await.unwrap().as_deref(),
        Some(alice)
    );
    a.set_password_hash(alice, Some("changed")).await.unwrap();
    assert!(
        b.finish_email_reset(alice, "reset", "too-late", now, &[])
            .await
            .unwrap()
            .is_none()
    );
    a.set_locked(alice, true).await.unwrap();
    assert!(b.active_credential_version(alice).await.unwrap().is_none());
    assert!(b.verified_email_owner(MAIL).await.unwrap().is_none());
    assert!(!b.put_email_reset(MAIL, "locked", expires).await.unwrap());
}

#[tokio::test]
async fn reset_claim_rechecks_address_ownership_even_after_removal_and_reattachment() {
    let (_dir, _url, db) = accounts().await;
    let alice = user_id!("@alice:test");
    verify(&db, alice, MAIL, "verify").await;
    let now = now_ts();
    let expires = now + 60_000;
    assert!(db.put_email_reset(MAIL, "initial", expires).await.unwrap());
    assert!(
        db.claim_email_reset("initial", expires)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.claim_email_reset("initial", now)
            .await
            .unwrap()
            .as_deref(),
        Some(alice)
    );
    assert!(
        db.finish_email_reset(alice, "initial", "too-late", expires, &[])
            .await
            .unwrap()
            .is_none()
    );
    db.remove_email_address(alice, MAIL).await.unwrap();
    verify(&db, alice, MAIL, "rebind").await;
    assert!(
        db.finish_email_reset(alice, "initial", "too-late", now, &[])
            .await
            .unwrap()
            .is_none()
    );
    db.deactivate_account(alice, false, &[]).await.unwrap();
    assert!(db.verified_email_owner(MAIL).await.unwrap().is_none());
    assert!(
        !db.put_email_verification(alice, MAIL, "inactive", expires)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn reset_commits_password_device_cleanup_and_proof_consumption_together() {
    let (_dir, url, db) = accounts().await;
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    let other_mail = "two@example.org";
    verify(&db, alice, MAIL, "one").await;
    verify(&db, alice, other_mail, "two").await;
    let now = now_ts();
    let expires = now + 60_000;
    for (user, access, refresh) in [(alice, "a", "ra"), (bob, "b", "rb")] {
        db.create_device_session(NewDeviceSession {
            user_id: user,
            device_id: device_id!("D"),
            display_name: None,
            access_token: access,
            access_expires_ts: None,
            refresh_token: Some(refresh),
        })
        .await
        .unwrap();
    }
    assert!(db.put_email_reset(MAIL, "old", expires).await.unwrap());
    assert!(
        db.put_email_reset(other_mail, "current", expires)
            .await
            .unwrap()
    );
    assert!(db.claim_email_reset("old", now).await.unwrap().is_none());
    let reader = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::join!(
        db.claim_email_reset("current", now),
        reader.claim_email_reset("current", now)
    );
    assert_eq!(
        a.unwrap().into_iter().chain(b.unwrap()).collect::<Vec<_>>(),
        [alice.to_owned()]
    );
    assert!(
        db.finish_email_reset(bob, "current", "wrong", now, &[])
            .await
            .unwrap()
            .is_none()
    );
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("
        INSERT INTO device_keys SELECT user_id,'D','{}',1 FROM users;
        INSERT INTO pushers (user_id,app_id,pushkey,kind,app_display_name,device_display_name,lang,data,created_ts)
            SELECT user_id,'app','key','http','app','desktop','en','{}',1 FROM users;
        CREATE TRIGGER hold_keys BEFORE DELETE ON device_keys BEGIN SELECT RAISE(ABORT,'held'); END;
    ").execute(&mut conn).await.unwrap();
    assert!(
        db.finish_email_reset(alice, "current", "new", now, &[])
            .await
            .is_err()
    );
    assert_eq!(
        reader.get_password_credential(alice).await.unwrap(),
        Some(("initial".into(), 0))
    );
    assert!(reader.get_access_token("a").await.unwrap().is_some());
    assert!(
        reader
            .get_device(alice, device_id!("D"))
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("DROP TRIGGER hold_keys")
        .execute(&mut conn)
        .await
        .unwrap();

    let result = reader
        .finish_email_reset(alice, "current", "new", now, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.revoked_access_tokens, ["a"]);
    assert_eq!(result.deleted_devices, [device_id!("D").to_owned()]);
    assert_eq!(
        db.get_password_credential(alice).await.unwrap(),
        Some(("new".into(), 1))
    );
    assert!(db.get_refresh_token("ra").await.unwrap().is_none());
    assert!(
        db.finish_email_reset(alice, "current", "again", now, &[])
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.get_access_token("b").await.unwrap().is_some());
    assert!(db.get_refresh_token("rb").await.unwrap().is_some());
    for sql in [
        "SELECT user_id FROM device_keys",
        "SELECT user_id FROM pushers",
    ] {
        let remaining: Vec<String> = sqlx::query_scalar(sql).fetch_all(&mut conn).await.unwrap();
        assert_eq!(remaining, [bob.as_str()]);
    }
}

#[path = "fixtures/email_in_any_case.rs"]
mod email_in_any_case;

#[tokio::test]
async fn an_address_is_the_same_in_whatever_case() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("case.sqlite").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    email_in_any_case::check(&store, async |user, address| {
        let mut db = SqliteConnection::connect(&url).await.unwrap();
        sqlx::query("INSERT INTO user_threepids VALUES (?, 'email', ?, 1, 1)")
            .bind(user.as_str())
            .bind(address)
            .execute(&mut db)
            .await
            .unwrap();
    })
    .await;
}
