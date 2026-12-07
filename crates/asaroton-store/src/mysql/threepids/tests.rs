use std::time::Duration;

use ruma::{UserId, user_id};
use sqlx::{Connection, Executor, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{
    NewUser, RegistrationEmail, Result, ThreepidBinding, ThreepidConfirmation, ThreepidDelivery,
    ThreepidIssue, ThreepidPurpose, ThreepidSession, ThreepidStore, UserThreepid, now_ts,
};

fn address(suffix: &str) -> String {
    format!("{}{suffix}@example.test", "a".repeat(3300))
}

fn account(user: &UserId) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: Some("fixture-password-hash".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

fn proof(sid: &str, address: &str, purpose: ThreepidPurpose) -> ThreepidSession {
    let now = now_ts();
    ThreepidSession {
        sid: sid.into(),
        client_secret: "test-client".into(),
        medium: "email".into(),
        address: address.into(),
        purpose,
        token_hash: "original-digest".into(),
        send_attempt: 1,
        next_link: Some("https://example.test/verified".into()),
        created_ts: now,
        last_sent_ts: now,
        expires_ts: i64::MAX,
        validated_at: None,
        failures: 0,
    }
}

async fn reserve(db: &MySqlStore, session: &ThreepidSession) -> Result<ThreepidDelivery> {
    let ThreepidIssue::Send(delivery) = db.put_threepid_session(session.clone(), 0).await? else {
        panic!("expected a mail delivery reservation")
    };
    Ok(delivery)
}

async fn confirm(db: &MySqlStore, session: &ThreepidSession) -> Result<()> {
    assert_eq!(
        db.confirm_threepid_session(&session.sid, &session.client_secret, &session.token_hash, 3)
            .await?,
        ThreepidConfirmation::Confirmed(session.next_link.clone())
    );
    Ok(())
}

async fn delivery(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let initial = proof("first", &address("W"), ThreepidPurpose::Add);
    let held = reserve(db, &initial).await?;
    assert_eq!(peer.threepid_session("first").await?, None);
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(3),
            peer.put_threepid_session(initial.clone(), 0)
        )
        .await
        .unwrap()?,
        ThreepidIssue::InFlight
    ));
    let independent = proof("independent", &address("other"), ThreepidPurpose::Add);
    tokio::time::timeout(Duration::from_secs(3), reserve(peer, &independent))
        .await
        .unwrap()?
        .rollback()
        .await?;
    held.rollback().await?;
    let interrupted = reserve(peer, &initial).await?;
    drop(interrupted);
    // Cancellation closes a physical connection. Wait for the engine to observe
    // that close before requiring a new reservation from another pool.
    let send = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match db.put_threepid_session(initial.clone(), 0).await? {
                ThreepidIssue::InFlight => tokio::time::sleep(Duration::from_millis(10)).await,
                ThreepidIssue::Send(send) => return Ok::<_, crate::Error>(send),
                _ => panic!("a cancelled delivery must not publish the proposed code"),
            }
        }
    })
    .await
    .unwrap()?;
    send.commit().await?;
    assert_eq!(peer.threepid_session("first").await?, Some(initial.clone()));
    assert!(
        matches!(peer.put_threepid_session(initial.clone(), 0).await?, ThreepidIssue::Reuse(sid) if sid == "first")
    );
    let resend = ThreepidSession {
        sid: "proposal".into(),
        token_hash: "replacement-digest".into(),
        send_attempt: 2,
        created_ts: 0,
        ..initial.clone()
    };
    assert!(
        matches!(peer.put_threepid_session(resend.clone(), 600_000).await?, ThreepidIssue::RetryAfter(d) if !d.is_zero())
    );
    let proposed = reserve(db, &resend).await?;
    assert_eq!(proposed.sid, "first");
    assert_eq!(peer.threepid_session("first").await?, Some(initial.clone()));
    proposed.rollback().await?;
    assert_eq!(
        peer.confirm_threepid_session("first", "test-client", &resend.token_hash, 3)
            .await?,
        ThreepidConfirmation::WrongCode
    );
    reserve(peer, &resend).await?.commit().await?;
    let active = db.threepid_session("first").await?.unwrap();
    assert_eq!(
        (active.created_ts, active.failures),
        (initial.created_ts, 0)
    );
    confirm(db, &active).await?;
    Ok(())
}

async fn bind_and_register(db: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    let signup = user_id!("@signup:test");
    db.create_user(account(alice)).await?;
    db.create_user(account(bob)).await?;
    let email = address("A");
    let add = proof("add", &email, ThreepidPurpose::Add);
    let registration = proof("signup", &email, ThreepidPurpose::Registration);
    reserve(db, &add).await?.commit().await?;
    reserve(peer, &registration).await?.commit().await?;
    assert_eq!(
        peer.threepid_session_for("test-client", "email", &email)
            .await?,
        Some(add.clone())
    );
    assert_eq!(
        db.threepid_session_for_purpose(
            "test-client",
            "email",
            &email,
            ThreepidPurpose::Registration
        )
        .await?,
        Some(registration.clone())
    );
    assert_eq!(
        db.bind_validated_threepid(alice, "signup", "test-client")
            .await?,
        ThreepidBinding::UnknownOrExpired
    );
    assert_eq!(
        db.bind_validated_threepid(alice, "add", "test-client")
            .await?,
        ThreepidBinding::Unconfirmed
    );
    confirm(db, &registration).await?;
    db.create_user_with_registration_evidence(
        account(signup),
        None,
        None,
        Some(RegistrationEmail::ClassicSession {
            sid: "signup",
            client_secret: "test-client",
        }),
    )
    .await?
    .unwrap();
    confirm(peer, &add).await?;
    assert_eq!(
        db.bind_validated_threepid(bob, "add", "test-client")
            .await?,
        ThreepidBinding::InUse
    );
    let original = db.user_threepids(signup).await?;
    assert_eq!(
        peer.bind_validated_threepid(signup, "add", "test-client")
            .await?,
        ThreepidBinding::Bound
    );
    assert_eq!(db.user_threepids(signup).await?, original);
    assert!(!db.delete_legacy_email_alias(signup, &email).await?);

    let exact = address("a");
    let distinct = proof("exact", &exact, ThreepidPurpose::Add);
    reserve(peer, &distinct).await?.commit().await?;
    confirm(db, &distinct).await?;
    sqlx::raw_sql("CREATE TRIGGER reject_test_consume BEFORE DELETE ON threepid_sessions FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rollback'")
        .execute(&db.pool).await?;
    assert!(
        peer.bind_validated_threepid(alice, "exact", "test-client")
            .await
            .is_err()
    );
    assert_eq!(db.threepid_owner("email", &exact).await?, None);
    assert!(
        db.threepid_session("exact")
            .await?
            .unwrap()
            .validated_at
            .is_some()
    );
    sqlx::raw_sql("DROP TRIGGER reject_test_consume")
        .execute(&db.pool)
        .await?;
    let (a, b) = tokio::join!(
        db.bind_validated_threepid(alice, "exact", "test-client"),
        peer.bind_validated_threepid(alice, "exact", "test-client")
    );
    assert!(matches!(
        (a?, b?),
        (ThreepidBinding::Bound, ThreepidBinding::UnknownOrExpired)
            | (ThreepidBinding::UnknownOrExpired, ThreepidBinding::Bound)
    ));
    Ok(())
}

async fn expiry_and_unlink(db: &MySqlStore) -> Result<()> {
    let mut expired = proof("expired", "expired@example.test", ThreepidPurpose::Add);
    expired.expires_ts = 3;
    reserve(db, &expired).await?.commit().await?;
    assert_eq!(
        db.confirm_threepid_session("expired", "test-client", &expired.token_hash, 3)
            .await?,
        ThreepidConfirmation::UnknownOrExpired
    );
    db.purge_expired_threepid_sessions(3).await?;
    assert_eq!(db.threepid_session("expired").await?, None);
    let limited = proof("limited", "limit@example.test", ThreepidPurpose::Add);
    reserve(db, &limited).await?.commit().await?;
    assert_eq!(
        db.confirm_threepid_session("limited", "wrong", &limited.token_hash, 1)
            .await?,
        ThreepidConfirmation::UnknownOrExpired
    );
    assert_eq!(
        db.confirm_threepid_session("limited", "test-client", "bad", 1)
            .await?,
        ThreepidConfirmation::WrongCode
    );
    assert_eq!(
        db.confirm_threepid_session("limited", "test-client", &limited.token_hash, 1)
            .await?,
        ThreepidConfirmation::TooManyFailures
    );
    db.delete_threepid_session("limited").await?;
    let bob = user_id!("@bob:test");
    let temp = UserThreepid {
        user_id: bob.to_owned(),
        medium: "email".into(),
        address: "temp@example.test".into(),
        validated_at: 1,
        added_at: 2,
    };
    assert!(db.add_user_threepid(temp.clone()).await?);
    assert!(!db.add_user_threepid(temp.clone()).await?);
    assert!(db.delete_legacy_email_alias(bob, &temp.address).await?);
    assert!(db.add_user_threepid(temp.clone()).await?);
    assert!(
        !db.delete_user_threepid(user_id!("@alice:test"), "email", &temp.address)
            .await?
    );
    db.delete_user_threepids(bob).await?;
    assert_eq!(db.user_threepids(bob).await?, []);
    Ok(())
}

// A process may exit after an ALTER commits and before marking the migration
// complete. Preserve a verification session that existed before that upgrade.
async fn interrupted_index_upgrade(conn: &mut MySqlConnection) -> Result<()> {
    conn.execute(crate::mysql::migrations::CREATE_HISTORY)
        .await?;
    for migration in crate::mysql::MIGRATOR
        .iter()
        .take_while(|m| m.version <= 27)
    {
        sqlx::query("INSERT INTO asaroton_mysql_migrations (version,checksum,description,success) VALUES (?,?,?,?)")
            .bind(migration.version)
            .bind(migration.checksum.as_ref())
            .bind(migration.description.as_ref())
            .bind(migration.version < 27)
            .execute(&mut *conn).await?;
        if migration.version == 27 {
            sqlx::query("INSERT INTO threepid_sessions (sid,client_secret,medium,address,token_hash,send_attempt,
                created_ts,last_sent_ts,expires_ts,validated_at,purpose)
                VALUES ('legacy','fixture','email','legacy@example.test','legacy-hash',3,5,7,9223372036854775807,9,'registration')")
                .execute(&mut *conn).await?;
        }
        conn.execute(migration.sql.clone()).await?;
    }
    Ok(())
}

async fn verify(db: &MySqlStore) -> Result<()> {
    for (suffix, owner) in [
        ("A", user_id!("@signup:test")),
        ("a", user_id!("@alice:test")),
    ] {
        let mail = address(suffix);
        assert_eq!(
            db.threepid_owner("email", &mail).await?.as_deref(),
            Some(owner)
        );
        assert_eq!(db.user_threepids(owner).await?.len(), 1);
        assert_eq!(
            db.get_email_password_credential(&mail).await?.unwrap().0,
            owner.to_owned()
        );
    }
    let legacy = db.threepid_session("legacy").await?.unwrap();
    assert_eq!(legacy.purpose, ThreepidPurpose::Registration);
    assert_eq!(
        (legacy.send_attempt, legacy.created_ts, legacy.validated_at),
        (3, 5, Some(9))
    );
    let saved = db
        .threepid_session_for("test-client", "email", &address("W"))
        .await?
        .unwrap();
    assert_eq!(
        (saved.sid.as_str(), saved.send_attempt, saved.failures),
        ("first", 2, 0)
    );
    assert!(saved.validated_at.is_some());
    assert_eq!(saved.token_hash, "replacement-digest");
    for id in ["add", "signup", "exact", "limited", "expired", "proposal"] {
        assert_eq!(db.threepid_session(id).await?, None);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 database"]
async fn threepid_sessions_survive_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await?;
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_THREEPIDS").as_deref() {
        Ok("1") => assert_eq!(name, "asaroton_threepids_restored_test"),
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_threepids_test", 0));
            interrupted_index_upgrade(&mut conn).await?;
            let db = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 3).await?;
            delivery(&db, &peer).await?;
            bind_and_register(&db, &peer).await?;
            expiry_and_unlink(&db).await?;
            peer.close().await;
            db.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_THREEPIDS"),
    }
    conn.close().await?;
    let reader = read_only_store(&url).await;
    verify(&reader).await?;
    reader.close().await;
    Ok(())
}
