use ruma::{DeviceId, UserId, device_id, user_id};
use serde_json::json;
use sqlx::{Connection, MySqlConnection, Row};

use super::{Binding, insert_address};
use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{
    AccountEmailStore, Error, NewDeviceSession, NewUser, OneTimeKeyRow, Pusher, RegistrationEmail,
    Result, ThreepidStore, Ts, UserThreepid, now_ts,
};

const MAIL: &str = "One@example.invalid";
const OTHER_MAIL: &str = "other@example.invalid";
const MOVED: &str = "two@example.invalid";
const PENDING: &str = "unconfirmed@example.invalid";
const INITIAL: &str = "synthetic-old-hash";
const REPLACED: &str = "synthetic-reset-hash";
const BOB_HASH: &str = "synthetic-other-hash";

fn alice() -> &'static UserId {
    user_id!("@alice:test")
}
fn bob() -> &'static UserId {
    user_id!("@bob:test")
}

// Exercise full, byte-exact storage with an opaque proof identifier beyond the InnoDB key width.
fn opaque(suffix: &str) -> String {
    format!("{}{suffix}", "a3f7".repeat(900))
}

async fn bind(
    db: &dyn AccountEmailStore,
    user: &UserId,
    address: &str,
    digest: &str,
    expiry: Ts,
) -> Result<()> {
    assert!(
        db.put_email_verification(user, address, digest, expiry)
            .await?
    );
    assert!(
        db.confirm_email_address(user, address, digest, now_ts())
            .await?
    );
    assert!(
        !db.confirm_email_address(user, address, digest, now_ts())
            .await?
    );
    Ok(())
}

async fn session(
    db: &MySqlStore,
    user: &UserId,
    device: &DeviceId,
    access: &str,
    refresh: &str,
) -> Result<()> {
    db.create_device_session(NewDeviceSession {
        user_id: user,
        device_id: device,
        display_name: None,
        access_token: access,
        access_expires_ts: None,
        refresh_token: Some(refresh),
    })
    .await
    .map(drop)
}

async fn seed(db: &MySqlStore) -> Result<()> {
    let device = device_id!("PHONE");
    for (user, access, refresh) in [
        (alice(), "fixture-a", "fixture-ra"),
        (bob(), "fixture-b", "fixture-rb"),
    ] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: Some(INITIAL.into()),
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
        session(db, user, device, access, refresh).await?;
        db.set_device_keys(
            user,
            device,
            &json!({"user_id":user,"device_id":device,"keys":{}}),
        )
        .await?;
        let key = OneTimeKeyRow {
            algorithm: "signed_curve25519".into(),
            key_id: "fixture".into(),
            key: json!({"key":"ZmFrZQ"}),
        };
        db.add_one_time_keys(user, device, std::slice::from_ref(&key))
            .await?;
        db.set_fallback_keys(user, device, std::slice::from_ref(&key))
            .await?;
        db.add_to_device_message(
            user,
            device,
            user,
            "org.example.notice",
            &json!({"ordinal":1}),
        )
        .await?;
        db.set_dehydrated_device(user, device, &json!({"algorithm":"org.example.fixture"}))
            .await?;
        db.set_pusher(Pusher {
            enabled: true,
            device_id: None,
            user_id: user.to_owned(),
            app_id: "fixture.app".into(),
            pushkey: "fixture-destination".into(),
            kind: "http".into(),
            app_display_name: "Test Client".into(),
            device_display_name: "Phone".into(),
            profile_tag: None,
            lang: "en".into(),
            data: json!({"url":"https://push.example.invalid"}),
            access_token: Some(access.into()),
        })
        .await?;
    }
    session(
        db,
        alice(),
        device_id!("SPARE"),
        "fixture-spare",
        "fixture-r-spare",
    )
    .await?;
    Ok(())
}

async fn competing_bindings(
    db: &dyn AccountEmailStore,
    peer: &dyn AccountEmailStore,
    expiry: Ts,
) -> Result<()> {
    let first = opaque("A");
    let second = opaque("a");
    assert!(
        !db.put_email_verification(alice(), MAIL, "expired", now_ts())
            .await?
    );
    assert!(
        db.put_email_verification(alice(), MAIL, "superseded", expiry)
            .await?
    );
    assert!(
        db.put_email_verification(alice(), MAIL, &first, expiry)
            .await?
    );
    assert!(
        peer.put_email_verification(bob(), MAIL, &second, expiry)
            .await?
    );
    assert!(
        !peer
            .confirm_email_address(alice(), MAIL, "superseded", now_ts())
            .await?
    );
    assert!(
        !peer
            .confirm_email_address(alice(), MAIL, &second, now_ts())
            .await?
    );
    assert!(
        !peer
            .confirm_email_address(alice(), OTHER_MAIL, &first, now_ts())
            .await?
    );
    assert_eq!(peer.claim_email_reset(&first, now_ts()).await?, None);
    let (a, b) = tokio::try_join!(
        db.confirm_email_address(alice(), MAIL, &first, now_ts()),
        peer.confirm_email_address(bob(), MAIL, &second, now_ts())
    )?;
    assert_ne!(a, b);
    let winner = if a { alice() } else { bob() };
    assert_eq!(
        peer.verified_email_owner(MAIL).await?.as_deref(),
        Some(winner)
    );
    assert_eq!(peer.verified_email_owner(OTHER_MAIL).await?, None);
    db.remove_email_address(winner, MAIL).await?;
    assert!(
        !peer
            .confirm_email_address(alice(), MAIL, &first, now_ts())
            .await?
    );
    assert!(
        !peer
            .confirm_email_address(bob(), MAIL, &second, now_ts())
            .await?
    );
    bind(db, alice(), MAIL, "verify-a", expiry).await?;
    bind(db, bob(), OTHER_MAIL, "verify-b", expiry).await?;
    bind(db, alice(), MOVED, "verify-mobile", expiry).await?;
    Ok(())
}

async fn check_reassignment(db: &MySqlStore, peer: &MySqlStore, expiry: Ts) -> Result<()> {
    assert!(db.put_email_reset(MOVED, "before-move", expiry).await?);
    assert_eq!(
        peer.claim_email_reset("before-move", now_ts())
            .await?
            .as_deref(),
        Some(alice())
    );
    db.remove_email_address(alice(), MOVED).await?;
    bind(peer, bob(), MOVED, "bind-to-b", expiry).await?;
    assert_eq!(
        db.finish_email_reset(alice(), "before-move", "unused", now_ts(), &[])
            .await?,
        None
    );
    assert_eq!(
        db.finish_email_reset(bob(), "before-move", "unused", now_ts(), &[])
            .await?,
        None
    );
    peer.remove_email_address(bob(), MOVED).await?;
    bind(db, alice(), MOVED, "bind-again", expiry).await?;
    assert_eq!(
        peer.finish_email_reset(alice(), "before-move", "unused", now_ts(), &[])
            .await?,
        None
    );

    assert!(
        peer.put_email_reset(OTHER_MAIL, "before-password-change", expiry)
            .await?
    );
    assert_eq!(
        db.claim_email_reset("before-password-change", now_ts())
            .await?
            .as_deref(),
        Some(bob())
    );
    db.set_password_hash(bob(), Some(BOB_HASH)).await?;
    assert_eq!(
        peer.finish_email_reset(bob(), "before-password-change", "unused", now_ts(), &[])
            .await?,
        None
    );
    peer.set_locked(bob(), true).await?;
    assert_eq!(db.active_credential_version(bob()).await?, None);
    assert_eq!(db.verified_email_owner(OTHER_MAIL).await?, None);
    assert!(!db.put_email_reset(OTHER_MAIL, "locked", expiry).await?);
    peer.set_locked(bob(), false).await?;
    db.set_suspended(alice(), true).await?;
    assert!(matches!(
        peer.remove_email_address(alice(), MOVED).await,
        Err(Error::Refused(_))
    ));
    assert_eq!(
        peer.verified_email_owner(MOVED).await?.as_deref(),
        Some(alice())
    );
    db.set_suspended(alice(), false).await?;
    Ok(())
}

async fn device_data(db: &MySqlStore, user: &UserId, exists: bool) -> Result<()> {
    let phone = device_id!("PHONE");
    assert_eq!(db.get_device(user, phone).await?.is_some(), exists);
    assert_eq!(db.get_device_keys(user, phone).await?.is_some(), exists);
    let one_time = db.count_one_time_keys(user, phone).await?;
    let fallback = db.unused_fallback_algorithms(user, phone).await?;
    if exists {
        assert_eq!(one_time, [("signed_curve25519".into(), 1)]);
        assert_eq!(fallback, ["signed_curve25519"]);
    } else {
        assert_eq!(one_time, []);
        assert_eq!(fallback, Vec::<String>::new());
    }
    assert_eq!(
        db.to_device_messages(user, phone, 0, i64::MAX, 10)
            .await?
            .len(),
        usize::from(exists)
    );
    assert_eq!(db.pushers(user).await?.len(), usize::from(exists));
    assert_eq!(db.dehydrated_device(user).await?.is_some(), exists);
    Ok(())
}

async fn finish_reset(db: &MySqlStore, peer: &MySqlStore, expiry: Ts) -> Result<()> {
    let reset = opaque("reset-A");
    assert!(
        !db.put_email_reset("missing@example.invalid", "missing", expiry)
            .await?
    );
    assert!(db.put_email_reset(MAIL, "previous", expiry).await?);
    assert!(peer.put_email_reset(MOVED, &reset, expiry).await?);
    assert_eq!(peer.claim_email_reset("previous", now_ts()).await?, None);
    assert_eq!(
        peer.claim_email_reset(&opaque("reset-a"), now_ts()).await?,
        None
    );
    assert_eq!(peer.claim_email_reset(&reset, expiry).await?, None);
    let (a, b) = tokio::try_join!(
        db.claim_email_reset(&reset, now_ts()),
        peer.claim_email_reset(&reset, now_ts())
    )?;
    assert_eq!(
        a.into_iter().chain(b).collect::<Vec<_>>(),
        [alice().to_owned()]
    );
    assert_eq!(
        db.finish_email_reset(bob(), &reset, "unused", now_ts(), &[])
            .await?,
        None
    );
    assert_eq!(
        db.finish_email_reset(alice(), &reset, "unused", expiry, &[])
            .await?,
        None
    );

    sqlx::raw_sql(
        "CREATE TRIGGER fail_reset_cleanup BEFORE DELETE ON devices FOR EACH ROW
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture device cleanup failure'",
    )
    .execute(&db.pool)
    .await?;
    assert!(
        db.finish_email_reset(alice(), &reset, REPLACED, now_ts(), &[])
            .await
            .is_err()
    );
    assert_eq!(
        peer.get_password_credential(alice()).await?,
        Some((INITIAL.into(), 0))
    );
    assert!(peer.get_access_token("fixture-a").await?.is_some());
    assert!(peer.get_refresh_token("fixture-ra").await?.is_some());
    assert_eq!(peer.list_devices(alice()).await?.len(), 2);
    device_data(peer, alice(), true).await?;
    sqlx::raw_sql("DROP TRIGGER fail_reset_cleanup")
        .execute(&db.pool)
        .await?;
    let (a, b) = tokio::try_join!(
        db.finish_email_reset(alice(), &reset, REPLACED, now_ts(), &[]),
        peer.finish_email_reset(alice(), &reset, REPLACED, now_ts(), &[])
    )?;
    assert_ne!(a.is_some(), b.is_some());
    let mut result = a.or(b).unwrap();
    result.revoked_access_tokens.sort();
    result.deleted_devices.sort();
    assert_eq!(result.revoked_access_tokens, ["fixture-a", "fixture-spare"]);
    assert_eq!(
        result.deleted_devices,
        [
            device_id!("PHONE").to_owned(),
            device_id!("SPARE").to_owned()
        ]
    );
    assert_eq!(db.claim_email_reset(&reset, now_ts()).await?, None);
    assert_eq!(
        db.finish_email_reset(alice(), &reset, "unused", now_ts(), &[])
            .await?,
        None
    );

    // Keep an unrelated pending verification in the dump; Bob's sessions remain active.
    assert!(
        db.put_email_verification(bob(), PENDING, &opaque("pending"), i64::MAX)
            .await?
    );
    Ok(())
}

async fn verify(db: &MySqlStore) -> Result<()> {
    let email: &dyn AccountEmailStore = db;
    assert_eq!(email.active_credential_version(alice()).await?, Some(1));
    assert_eq!(email.active_credential_version(bob()).await?, Some(1));
    assert_eq!(
        db.get_password_credential(alice()).await?,
        Some((REPLACED.into(), 1))
    );
    assert_eq!(
        db.get_password_credential(bob()).await?,
        Some((BOB_HASH.into(), 1))
    );
    assert_eq!(
        email.verified_email_addresses(alice()).await?,
        [MAIL, MOVED]
    );
    assert_eq!(email.verified_email_addresses(bob()).await?, [OTHER_MAIL]);
    for (address, user) in [(MAIL, alice()), (MOVED, alice()), (OTHER_MAIL, bob())] {
        assert_eq!(
            email.verified_email_owner(address).await?.as_deref(),
            Some(user)
        );
    }
    assert_eq!(email.verified_email_owner(PENDING).await?, None);
    for token in ["fixture-a", "fixture-spare"] {
        assert!(db.get_access_token(token).await?.is_none());
    }
    for token in ["fixture-ra", "fixture-r-spare"] {
        assert!(db.get_refresh_token(token).await?.is_none());
    }
    assert_eq!(
        db.get_access_token("fixture-b").await?.unwrap().user_id,
        bob()
    );
    assert_eq!(
        db.get_refresh_token("fixture-rb").await?.unwrap().user_id,
        bob()
    );
    device_data(db, alice(), false).await?;
    device_data(db, bob(), true).await?;
    let proofs: Vec<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
        "SELECT p.address,p.digest FROM account_email_proofs p JOIN users u ON u.id=p.user_pk
         WHERE u.user_id=? AND p.purpose='verify' AND NOT p.claimed",
    )
    .bind(bob().as_str().as_bytes())
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(
        proofs,
        [(
            PENDING.as_bytes().to_owned(),
            opaque("pending").into_bytes()
        )]
    );

    // Restored databases need these triggers for the next ownership or credential
    // change, even though this verification connection cannot perform a write.
    let triggers: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT TRIGGER_NAME, EVENT_MANIPULATION, EVENT_OBJECT_TABLE FROM information_schema.TRIGGERS
         WHERE TRIGGER_SCHEMA=DATABASE() AND ACTION_TIMING='AFTER' AND TRIGGER_NAME IN
         ('email_address_attached','email_address_removed','email_credential_change') ORDER BY TRIGGER_NAME",
    )
    .fetch_all(&db.pool)
    .await?;
    assert_eq!(
        triggers,
        [
            (
                "email_address_attached".into(),
                "INSERT".into(),
                "user_threepids".into()
            ),
            (
                "email_address_removed".into(),
                "DELETE".into(),
                "user_threepids".into()
            ),
            (
                "email_credential_change".into(),
                "UPDATE".into(),
                "users".into()
            ),
        ]
    );

    let counts = sqlx::query(
        "SELECT (SELECT COUNT(*) FROM users) AS users, (SELECT COUNT(*) FROM user_threepids) AS bindings,
                (SELECT COUNT(*) FROM devices) AS devices, (SELECT COUNT(*) FROM access_tokens) AS access_tokens,
                (SELECT COUNT(*) FROM refresh_tokens) AS refresh_tokens, (SELECT COUNT(*) FROM device_keys) AS device_keys,
                (SELECT COUNT(*) FROM one_time_keys) AS one_time_keys, (SELECT COUNT(*) FROM fallback_keys) AS fallback_keys,
                (SELECT COUNT(*) FROM to_device_messages) AS inbox, (SELECT COUNT(*) FROM dehydrated_devices) AS dehydrated,
                (SELECT COUNT(*) FROM pushers) AS pushers, (SELECT COUNT(*) FROM account_email_proofs) AS proofs,
                (SELECT COUNT(*) FROM email_address_locks) AS mailbox_locks",
    ).fetch_one(&db.pool).await?;
    assert_eq!(counts.try_get::<i64, _>("users")?, 2);
    assert_eq!(counts.try_get::<i64, _>("bindings")?, 3);
    assert_eq!(counts.try_get::<i64, _>("mailbox_locks")?, 4);
    for counter in [
        "devices",
        "access_tokens",
        "refresh_tokens",
        "device_keys",
        "one_time_keys",
        "fallback_keys",
        "inbox",
        "dehydrated",
        "pushers",
        "proofs",
    ] {
        assert_eq!(counts.try_get::<i64, _>(counter)?, 1, "{counter}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_account_email_test"]
async fn account_email_survives_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await?;
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_ACCOUNT_EMAIL").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_account_email_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_account_email_test", 0));
            let db = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            let expiry = now_ts() + 600_000;
            seed(&db).await?;
            competing_bindings(&db, &peer, expiry).await?;
            check_reassignment(&db, &peer, expiry).await?;
            finish_reset(&db, &peer, expiry).await?;
            peer.close().await;
            db.close().await;
            MySqlStore::connect(&url, 1).await?
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_ACCOUNT_EMAIL value"),
    };
    conn.close().await?;
    verify(&reader).await?;
    reader.close().await;
    Ok(())
}

/// While one address is being added, others can be. Who wants the same one waits, and sees it then.
async fn addresses_beside_each_other(db: &MySqlStore) -> Result<()> {
    let (user, eve) = (user_id!("@ann:test"), user_id!("@eve:test"));
    let pk: i64 = sqlx::query_scalar("SELECT id FROM users WHERE user_id=?")
        .bind(user.as_str().as_bytes())
        .fetch_one(&db.pool)
        .await?;
    let mut tx = db.pool.begin().await?;
    let added = insert_address(&mut tx, pk, b"email", b"seat@example.org", 1, 1).await?;
    assert!(matches!(added, Binding::Inserted));

    let second = db.clone();
    let same = tokio::spawn(async move {
        let new = NewUser {
            user_id: eve.to_owned(),
            password_hash: Some("hash".into()),
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        };
        let address = Some(RegistrationEmail::VerifiedAddress("Seat@example.org"));
        second
            .create_user_with_registration_evidence(new, None, None, address)
            .await
    });
    let others = async {
        for n in 0..12 {
            let address = UserThreepid {
                user_id: user_id!("@bob:test").to_owned(),
                medium: "email".into(),
                address: format!("beside{n}@example.org"),
                validated_at: 1,
                added_at: 1,
            };
            assert!(db.add_user_threepid(address).await?);
        }
        Ok::<_, Error>(())
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(20), others).await;
    waited.expect("an address waits for another one")?;
    assert!(!same.is_finished());
    tx.commit().await?;
    let same = same.await.unwrap();
    assert!(
        matches!(same, Err(Error::RegistrationEmailInUse)),
        "{same:?}"
    );
    Ok(())
}

#[path = "../../../tests/fixtures/email_in_any_case.rs"]
mod email_in_any_case;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_email_in_any_case_test"]
async fn an_address_is_the_same_in_whatever_case() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    email_in_any_case::check(&db, async |user, address| {
        sqlx::query(
            "INSERT INTO user_threepids (user_pk,medium,address,validated_at,added_at)
             SELECT id,'email',?,1,1 FROM users WHERE user_id=?",
        )
        .bind(address.as_bytes())
        .bind(user.as_str().as_bytes())
        .execute(&db.pool)
        .await
        .unwrap();
    })
    .await;
    addresses_beside_each_other(&db).await.unwrap();
    db.close().await;
}
