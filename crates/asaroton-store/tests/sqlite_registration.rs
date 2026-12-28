#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::{Error, NewDeviceSession, NewUser, RegistrationEmail, sqlite::SqliteStore};
use ruma::{UserId, device_id, user_id};
use sqlx::SqlitePool;

const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const ADDRESS: &str = "Alice@example.org";

fn account(user: &UserId) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: Some("initial".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

async fn database() -> (tempfile::TempDir, SqliteStore, SqlitePool) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("registration.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let pool = SqlitePool::connect(&url).await.unwrap();
    (dir, store, pool)
}

async fn registration_proof(pool: &SqlitePool) {
    sqlx::query(
        "INSERT INTO threepid_sessions
                 (sid, client_secret, medium, address, token_hash, send_attempt, created_ts,
                  last_sent_ts, expires_ts, validated_at, purpose)
                 VALUES ('sid','client','email',?,'hash',1,10,10,?,23,'registration')",
    )
    .bind(ADDRESS)
    .bind(i64::MAX)
    .execute(pool)
    .await
    .unwrap();
}

fn proof() -> RegistrationEmail<'static> {
    RegistrationEmail::ClassicSession {
        sid: "sid",
        client_secret: "client",
    }
}

#[tokio::test]
async fn registration_attaches_evidence_and_redeems_it_only_on_success() {
    let (_dir, store, pool) = database().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let terms = ("revision 2", "https://example.org/terms");
    store.create_user(account(bob)).await.unwrap();
    store
        .issue_registration_invitation(DIGEST, 60_000)
        .await
        .unwrap();
    registration_proof(&pool).await;

    let register = |id, terms, evidence| {
        store.create_user_with_registration_evidence(
            account(id),
            Some(DIGEST),
            Some(terms),
            Some(evidence),
        )
    };
    assert!(matches!(
        register(bob, terms, proof()).await,
        Err(Error::AlreadyExists("user"))
    ));
    assert!(register(alice, ("", terms.1), proof()).await.is_err());
    let wrong = RegistrationEmail::ClassicSession {
        sid: "sid",
        client_secret: "wrong",
    };
    assert!(matches!(
        register(alice, terms, wrong).await,
        Err(Error::InvalidRegistrationEmailProof)
    ));

    for (field, invalid, valid) in [
        ("purpose", "'add'", "'registration'"),
        ("medium", "'other'", "'email'"),
        ("validated_at", "NULL", "23"),
        ("expires_ts", "0", "9223372036854775807"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE threepid_sessions SET {field} = {invalid}"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            register(alice, terms, proof()).await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE threepid_sessions SET {field} = {valid}"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
    assert!(!store.user_exists(alice).await.unwrap());
    let created = register(alice, terms, proof()).await.unwrap().unwrap();
    assert_eq!(created.user_id, alice);
    let joined: (String, String, i64, i64, i64, bool) = sqlx::query_as(
        "SELECT a.version, a.url, a.accepted_ts, t.validated_at, t.added_at, u.email_signup
         FROM registration_terms_acceptances a JOIN user_threepids t USING(user_id)
         JOIN users u USING(user_id) WHERE t.medium = 'email' AND t.address = ?",
    )
    .bind(ADDRESS)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((joined.0.as_str(), joined.1.as_str()), terms);
    assert_eq!(joined.3, 23);
    assert!(joined.2 > 23 && joined.4 >= joined.2 && joined.5);
    assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM threepid_sessions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn a_registration_that_crosses_a_deadline_rolls_back_all_evidence() {
    let alice = user_id!("@alice:example.org");
    // Force the deadline to pass after initial validation, without depending on host speed.
    for table in ["registration_invitations", "threepid_sessions"] {
        let (_dir, store, pool) = database().await;
        store
            .issue_registration_invitation(DIGEST, 60_000)
            .await
            .unwrap();
        registration_proof(&pool).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER expire_during_binding AFTER INSERT ON user_threepids
             BEGIN UPDATE {table} SET expires_ts = 0; END",
        )))
        .execute(&pool)
        .await
        .unwrap();
        let result = store
            .create_user_with_registration_evidence(
                account(alice),
                Some(DIGEST),
                Some(("v1", "https://example.org")),
                Some(proof()),
            )
            .await;
        if table == "registration_invitations" {
            assert!(result.unwrap().is_none());
        } else {
            assert!(matches!(result, Err(Error::InvalidRegistrationEmailProof)));
        }
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
            (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM registration_terms_acceptances),
            (SELECT COUNT(*) FROM user_threepids), (SELECT COUNT(*) FROM threepid_sessions)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0, 0, 1));
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
    }
}

#[tokio::test]
async fn a_live_invitation_can_be_claimed_only_once() {
    let (_dir, store, _pool) = database().await;
    for lifetime in [-1, 0, i64::MAX] {
        assert!(matches!(
            store.issue_registration_invitation(DIGEST, lifetime).await,
            Err(Error::Refused(_))
        ));
    }
    assert!(
        store
            .issue_registration_invitation("invalid digest", 60_000)
            .await
            .is_err()
    );
    store
        .issue_registration_invitation(DIGEST, 60_000)
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        store.create_user_with_invitation(account(user_id!("@alice:example.org")), DIGEST),
        store.create_user_with_invitation(account(user_id!("@bob:example.org")), DIGEST),
    );
    assert_ne!(a.unwrap().is_some(), b.unwrap().is_some());
    assert_eq!(store.count_users().await.unwrap(), 1);
}

#[tokio::test]
async fn email_login_rechecks_exact_mailbox_ownership_and_password_revision() {
    let (dir, store, pool) = database().await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let verified = RegistrationEmail::VerifiedAddress(ADDRESS);
    store
        .create_user_with_registration_evidence(account(alice), None, None, Some(verified))
        .await
        .unwrap()
        .unwrap();
    store
        .issue_registration_invitation(DIGEST, 60_000)
        .await
        .unwrap();
    assert!(matches!(
        store
            .create_user_with_registration_evidence(
                account(bob),
                Some(DIGEST),
                None,
                Some(verified)
            )
            .await,
        Err(Error::RegistrationEmailInUse)
    ));
    assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
    store.create_user(account(bob)).await.unwrap();
    pool.close().await;
    store.close().await;
    let url = format!("sqlite://{}", dir.path().join("registration.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let pool = SqlitePool::connect(&url).await.unwrap();
    assert!(
        store
            .get_email_password_credential("alice@example.org")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.get_email_password_credential(ADDRESS).await.unwrap(),
        Some((alice.to_owned(), "initial".into(), 0))
    );

    let session = |user, token| NewDeviceSession {
        user_id: user,
        device_id: device_id!("DEVICE"),
        display_name: None,
        access_token: token,
        access_expires_ts: None,
        refresh_token: None,
    };
    store
        .create_device_session_for_email(session(alice, "first"), ADDRESS, 0)
        .await
        .unwrap();
    store
        .set_password_hash(alice, Some("second"))
        .await
        .unwrap();
    assert!(matches!(
        store
            .create_device_session_for_email(session(alice, "stale-password"), ADDRESS, 0)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    assert_eq!(
        store.get_email_password_credential(ADDRESS).await.unwrap(),
        Some((alice.to_owned(), "second".into(), 1))
    );

    sqlx::query("UPDATE user_threepids SET user_id = ? WHERE address = ?")
        .bind(bob.as_str())
        .bind(ADDRESS)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store
            .create_device_session_for_email(session(alice, "stale-owner"), ADDRESS, 1)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    for token in ["stale-owner", "stale-password"] {
        assert!(store.get_access_token(token).await.unwrap().is_none());
    }
    store
        .create_device_session_for_email(session(bob, "new-owner"), ADDRESS, 0)
        .await
        .unwrap();
    store.set_password_hash(bob, None).await.unwrap();
    assert!(
        store
            .get_email_password_credential(ADDRESS)
            .await
            .unwrap()
            .is_none()
    );
}

#[path = "fixtures/guest_upgrade.rs"]
mod guest_upgrade;

#[tokio::test]
async fn a_guest_becomes_an_ordinary_user() {
    let (_dir, store, _pool) = database().await;
    guest_upgrade::check(&store).await;
}

#[path = "fixtures/whose_database.rs"]
mod whose_database;

#[tokio::test]
async fn a_database_is_for_one_server() {
    let (_dir, store, _pool) = database().await;
    whose_database::check(&store).await;
}

#[path = "fixtures/servers_own.rs"]
mod servers_own;

#[tokio::test]
async fn an_account_becomes_the_servers_own_while_nobody_has_it() {
    let (_dir, store, _pool) = database().await;
    servers_own::check(&store).await;
}
