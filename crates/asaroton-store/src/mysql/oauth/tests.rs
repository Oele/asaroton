use std::time::Duration;

use ruma::{device_id, user_id};
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{AccountEmailStore, NewDeviceSession, NewUser, OauthStore, Result};

const FUTURE_SECONDS: f64 = 4_102_444_800.25;
const FUTURE_MILLIS: i64 = 4_102_444_800_250;
const SCOPE: &str = "openid urn:matrix:client:api:*";
const BINARY: &[u8] = &[0, 0xff, 0x80, b' ', 0];

fn opaque(suffix: &str) -> String {
    format!("{}\0{suffix}", "鍵Aa".repeat(900))
}

async fn seed_devices(db: &MySqlStore) -> Result<()> {
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    let phone = device_id!("Phone");
    for user in [alice, bob] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await?;
    }
    db.create_device(bob, phone, None).await?;
    db.create_oauth_device_session(
        NewDeviceSession {
            user_id: alice,
            device_id: phone,
            display_name: None,
            access_token: "fixture-oauth-access",
            access_expires_ts: None,
            refresh_token: None,
        },
        "Fixture-α",
        SCOPE,
        0,
    )
    .await?;
    Ok(())
}

async fn concurrent_updates(a: &dyn OauthStore, b: &dyn OauthStore) -> Result<()> {
    let kind = "session";
    assert!(
        a.oauth_kv_insert(kind, "expired", b"stale", Some(0.0))
            .await?
    );
    for key in ["once", "expired"] {
        let (left, right) = tokio::join!(
            a.oauth_kv_insert(kind, key, b"left", None),
            b.oauth_kv_insert(kind, key, b"right", None),
        );
        let (left, right) = (left?, right?);
        assert_ne!(left, right);
        let winner: &[u8] = if left { b"left" } else { b"right" };
        assert_eq!(a.oauth_kv_get(kind, key).await?.as_deref(), Some(winner));
        let (left, right) = tokio::join!(
            a.oauth_kv_replace(kind, key, winner, b"A", None),
            b.oauth_kv_replace(kind, key, winner, b"B", None),
        );
        let (left, right) = (left?, right?);
        assert_ne!(left, right);
        let after_replace: &[u8] = if left { b"A" } else { b"B" };
        let (left, right) = tokio::join!(a.oauth_kv_take(kind, key), b.oauth_kv_take(kind, key));
        let taken: Vec<_> = [left?, right?].into_iter().flatten().collect();
        assert_eq!(taken, [after_replace.to_vec()]);
        assert_eq!(b.oauth_kv_get(kind, key).await?, None);
    }
    Ok(())
}

async fn exercise_values(store: &dyn OauthStore) -> Result<()> {
    for (key, expiry, visible) in [
        ("past", f64::NEG_INFINITY, None),
        ("future", f64::INFINITY, Some(BINARY)),
    ] {
        assert!(
            store
                .oauth_kv_insert("deadline", key, BINARY, Some(expiry))
                .await?
        );
        assert_eq!(
            store.oauth_kv_get("deadline", key).await?.as_deref(),
            visible
        );
        store.oauth_kv_delete("deadline", key).await?;
    }

    let kind = opaque("Code");
    let key = opaque("Key");
    assert!(
        store
            .oauth_kv_insert(&kind, &key, b"stale", Some(0.0))
            .await?
    );
    assert_eq!(store.oauth_kv_get(&kind, &key).await?, None);
    assert!(
        !store
            .oauth_kv_replace(&kind, &key, b"stale", BINARY, None)
            .await?
    );
    assert_eq!(store.oauth_kv_take(&kind, &key).await?, None);
    assert!(
        store
            .oauth_kv_insert(&kind, &key, BINARY, Some(FUTURE_SECONDS))
            .await?
    );
    assert!(
        !store
            .oauth_kv_insert(&kind, &key, b"duplicate", None)
            .await?
    );
    assert!(
        !store
            .oauth_kv_replace(&kind, &key, &BINARY[..4], b"mismatch", None)
            .await?
    );
    assert!(
        store
            .oauth_kv_replace(&kind, &key, BINARY, BINARY, Some(FUTURE_SECONDS))
            .await?
    );
    assert!(
        store
            .oauth_kv_replace(&kind, &key, BINARY, b"invalid expiry", Some(f64::NAN))
            .await
            .is_err()
    );
    assert!(
        store
            .oauth_kv_insert(&kind, "invalid", b"invalid expiry", Some(f64::NAN))
            .await
            .is_err()
    );

    // Distinguish full identifiers past InnoDB's direct index length, along both axes.
    assert!(
        store
            .oauth_kv_insert(&opaque("code"), &key, b"", None)
            .await?
    );
    assert!(
        store
            .oauth_kv_insert(&kind, &opaque("key"), b"case", None)
            .await?
    );
    assert!(
        store
            .oauth_kv_insert(&kind, &opaque("Key "), b"removed", None)
            .await?
    );
    store.oauth_kv_delete(&kind, &opaque("Key ")).await?;
    store.oauth_kv_delete(&kind, &opaque("Key ")).await?;

    assert!(
        store
            .oauth_kv_insert("clock", "expired", b"old", None)
            .await?
    );
    assert!(
        store
            .oauth_kv_replace("clock", "expired", b"old", b"new", Some(0.0))
            .await?
    );
    assert_eq!(store.oauth_kv_get("clock", "expired").await?, None);
    assert!(
        store
            .oauth_kv_insert("clock", "reusable", b"old", Some(0.0))
            .await?
    );
    // Replacing an expired entry works without a preceding take or purge.
    assert!(
        store
            .oauth_kv_insert("clock", "reusable", b"fresh", None)
            .await?
    );
    Ok(())
}

async fn purge_with_active_proof(db: &MySqlStore, peer: &dyn OauthStore) -> Result<()> {
    for name in ["finished", "held", "live"] {
        let address = format!("{name}@example.invalid");
        assert!(
            db.put_email_verification(user_id!("@alice:test"), &address, name, FUTURE_MILLIS)
                .await?
        );
    }
    // Move the two expired fixtures past their deadline without a wall-clock sleep.
    sqlx::query("UPDATE account_email_proofs SET expires_ts=0 WHERE digest IN ('finished','held')")
        .execute(&db.pool)
        .await?;
    let mut tx = db.pool.begin().await?;
    let _: i64 = sqlx::query_scalar(
        "SELECT id FROM account_email_proofs WHERE digest_hash=UNHEX(SHA2('held',256)) AND digest='held' FOR UPDATE",
    )
    .fetch_one(&mut *tx)
    .await?;
    tokio::time::timeout(Duration::from_secs(3), peer.oauth_kv_purge_expired())
        .await
        .expect("purge should skip the in-use proof")?;
    let proofs: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT digest FROM account_email_proofs ORDER BY digest")
            .fetch_all(&db.pool)
            .await?;
    assert_eq!(proofs, [b"held".to_vec(), b"live".to_vec()]);
    tx.commit().await?;
    peer.oauth_kv_purge_expired().await?;
    Ok(())
}

async fn verify(db: &MySqlStore) -> Result<()> {
    let store: &dyn OauthStore = db;
    let alice = user_id!("@alice:test");
    let phone = device_id!("Phone");
    assert_eq!(
        store.device_oauth(alice, phone).await?,
        Some((Some("Fixture-α".into()), Some(SCOPE.into())))
    );
    assert_eq!(
        store.device_oauth(user_id!("@bob:test"), phone).await?,
        Some((None, None))
    );
    assert_eq!(store.device_oauth(alice, device_id!("phone")).await?, None);

    let kind = opaque("Code");
    let key = opaque("Key");
    assert_eq!(
        store.oauth_kv_get(&kind, &key).await?.as_deref(),
        Some(BINARY)
    );
    assert_eq!(
        store.oauth_kv_get(&opaque("code"), &key).await?,
        Some(vec![])
    );
    assert_eq!(
        store.oauth_kv_get(&kind, &opaque("key")).await?,
        Some(b"case".to_vec())
    );
    assert_eq!(store.oauth_kv_get(&kind, &opaque("Key ")).await?, None);
    assert_eq!(store.oauth_kv_get(&kind, "invalid").await?, None);
    assert_eq!(store.oauth_kv_get("session", "once").await?, None);
    assert_eq!(store.oauth_kv_get("clock", "expired").await?, None);
    assert_eq!(
        store.oauth_kv_get("clock", "reusable").await?,
        Some(b"fresh".to_vec())
    );
    let counts: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM lithostroton_store), (SELECT COUNT(*) FROM users),
                (SELECT COUNT(*) FROM devices), (SELECT COUNT(*) FROM access_tokens),
                (SELECT COUNT(*) FROM email_address_locks)",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(counts, (4, 2, 2, 1, 3));
    let proofs: Vec<Vec<u8>> = sqlx::query_scalar("SELECT digest FROM account_email_proofs")
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(proofs, [b"live".to_vec()]);
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_oauth_kv_test"]
async fn oauth_entries_survive_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn)
    .await?;
    conn.close().await?;
    let db = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_OAUTH_KV").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_oauth_kv_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_oauth_kv_test", 0));
            let db = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            seed_devices(&db).await?;
            exercise_values(&db).await?;
            concurrent_updates(&db, &peer).await?;
            purge_with_active_proof(&db, &peer).await?;
            peer.close().await;
            db.close().await;
            MySqlStore::connect(&url, 1).await?
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_OAUTH_KV value"),
    };
    verify(&db).await?;
    db.close().await;
    Ok(())
}

#[path = "../../../tests/fixtures/oauth_devices.rs"]
mod oauth_devices;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_oauth_devices_test"]
async fn the_devices_of_an_account_come_with_their_apps() -> Result<()> {
    let db = MySqlStore::connect(&std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap(), 2).await?;
    oauth_devices::check(&db).await;
    db.close().await;
    Ok(())
}
