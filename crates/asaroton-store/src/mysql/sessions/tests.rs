use std::time::Duration;

use ruma::{DeviceId, UserId, device_id, user_id};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{Error, NewDeviceSession, NewUser, SignOut, TokenGrant};

fn session<'a>(
    user: &'a UserId,
    device: &'a DeviceId,
    display: Option<&'a str>,
    access: &'a str,
    refresh: Option<&'a str>,
) -> NewDeviceSession<'a> {
    NewDeviceSession {
        user_id: user,
        device_id: device,
        display_name: display,
        access_token: access,
        access_expires_ts: None,
        refresh_token: refresh,
    }
}

async fn duplicate_and_replace(a: &MySqlStore, b: &MySqlStore, user: &UserId, device: &DeviceId) {
    // A second login to the same device may update its display name and takes the
    // place of the first. The device keeps its creation time.
    let old = a.get_device(user, device).await.unwrap().unwrap();
    let login = session(user, device, Some("second name"), "Second", None);
    assert_eq!(b.create_device_session(login).await.unwrap(), ["Bearer"]);
    assert!(a.get_access_token("Bearer").await.unwrap().is_none());
    assert!(a.get_refresh_token("Refresh").await.unwrap().is_none());
    let login = session(user, device, None, "Bearer", Some("Refresh"));
    assert_eq!(a.create_device_session(login).await.unwrap(), ["Second"]);
    let second = a.get_device(user, device).await.unwrap().unwrap();
    assert_eq!(second.created_ts, old.created_ts);
    assert_eq!(second.display_name.as_deref(), Some("second name"));
    let failure = a
        .create_device_session(session(
            user,
            device,
            Some("must roll back"),
            "expired",
            Some("new refresh"),
        ))
        .await
        .unwrap_err();
    assert!(failure.is_unique_violation());
    assert_eq!(a.get_device(user, device).await.unwrap().unwrap(), second);
    assert!(a.get_refresh_token("new refresh").await.unwrap().is_none());
    assert!(a.get_access_token("Bearer").await.unwrap().is_some());

    let d1 = device_id!("race-a");
    let d2 = device_id!("race-b");
    let (left, right) = tokio::join!(
        a.create_device_session(session(user, d1, None, "shared bearer", Some("left"))),
        b.create_device_session(session(user, d2, None, "shared bearer", Some("right"))),
    );
    let (won, lost, winner_refresh, loser_refresh) = match (left, right) {
        (Ok(_), Err(e)) if e.is_unique_violation() => (d1, d2, "left", "right"),
        (Err(e), Ok(_)) if e.is_unique_violation() => (d2, d1, "right", "left"),
        other => panic!("expected exactly one committed login: {other:?}"),
    };
    let bearer = b.get_access_token("shared bearer").await.unwrap().unwrap();
    assert_eq!(bearer.device_id.as_deref(), Some(won));
    assert_eq!(bearer.refresh_token.as_deref(), Some(winner_refresh));
    assert!(b.get_device(user, lost).await.unwrap().is_none());
    assert!(b.get_refresh_token(loser_refresh).await.unwrap().is_none());
    // Duplicate refresh fails before the new bearer is inserted.
    assert!(
        b.create_device_session(session(
            user,
            lost,
            None,
            "new bearer",
            Some(winner_refresh)
        ))
        .await
        .unwrap_err()
        .is_unique_violation()
    );
    assert!(b.get_access_token("new bearer").await.unwrap().is_none());
    b.delete_devices(user, &[won.to_owned()], &[])
        .await
        .unwrap();
    assert!(a.get_device(user, won).await.unwrap().is_none());
    assert!(a.get_access_token("shared bearer").await.unwrap().is_none());
    assert!(a.get_refresh_token(winner_refresh).await.unwrap().is_none());
}

async fn password_recheck(a: &MySqlStore, raw: &mut MySqlConnection, user: &UserId) {
    let device = device_id!("new");
    let mut tx = raw.begin().await.unwrap();
    sqlx::query("UPDATE users SET password_hash='new hash', credential_version=credential_version+1 WHERE user_id=?")
        .bind(user.as_str().as_bytes()).execute(&mut *tx).await.unwrap();
    let login = a.create_device_session_for_password(
        session(user, device, None, "stale", Some("stale refresh")),
        0,
    );
    tokio::pin!(login);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut login)
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    assert!(matches!(login.await, Err(Error::StalePasswordCredential)));
    assert!(a.get_device(user, device).await.unwrap().is_none());
    sqlx::query("UPDATE users SET is_locked=TRUE WHERE user_id=?")
        .bind(user.as_str().as_bytes())
        .execute(&mut *raw)
        .await
        .unwrap();
    assert!(matches!(
        a.create_device_session_for_password(session(user, device, None, "locked", None), 1)
            .await,
        Err(Error::AccountLocked)
    ));
    a.create_device_session(session(user, device, None, "unchecked", None))
        .await
        .unwrap();
    a.delete_access_token("unchecked").await.unwrap();
    assert!(a.get_access_token("unchecked").await.unwrap().is_none());
    sqlx::query("UPDATE users SET is_locked=FALSE, is_deactivated=TRUE WHERE user_id=?")
        .bind(user.as_str().as_bytes())
        .execute(&mut *raw)
        .await
        .unwrap();
    assert!(matches!(
        a.create_device_session(session(user, device, None, "inactive", None))
            .await,
        Err(Error::AccountDeactivated)
    ));
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_sessions_test"]
async fn classic_sessions_are_atomic_and_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (database, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    assert_eq!((database.as_str(), tables), ("asaroton_sessions_test", 0));

    let a = MySqlStore::connect(&url, 1).await.unwrap();
    let b = MySqlStore::connect(&url, 1).await.unwrap();
    let user = user_id!("@Alice:example.org");
    let long_device = format!("{} ", "雪".repeat(1100));
    let device = <&DeviceId>::from(long_device.as_str());
    a.create_user(NewUser {
        user_id: user.to_owned(),
        password_hash: Some("initial".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    a.create_device_session_for_password(
        session(user, device, Some("first"), "Bearer", Some("Refresh")),
        0,
    )
    .await
    .unwrap();
    a.touch_device(user, device, Some("127.0.0.1"), Some("fixture"))
        .await
        .unwrap();
    b.touch_device(user, device, None, None).await.unwrap();
    let mut expired = session(
        user,
        device_id!("expiry"),
        None,
        "expired",
        Some("expired refresh"),
    );
    expired.access_expires_ts = Some(1);
    a.create_device_session(expired).await.unwrap();
    assert!(a.get_access_token("expired").await.unwrap().is_some());
    assert!(
        a.access_token_for_refresh_token("expired refresh")
            .await
            .unwrap()
            .is_none()
    );
    duplicate_and_replace(&a, &b, user, device).await;
    password_recheck(&a, &mut raw, user).await;
    a.close().await;
    b.close().await;

    let a = MySqlStore::connect(&url, 1).await.unwrap();
    let access = a.get_access_token("Bearer").await.unwrap().unwrap();
    assert_eq!(access.user_id, user);
    assert_eq!(access.device_id.as_deref(), Some(device));
    assert_eq!(access.refresh_token.as_deref(), Some("Refresh"));
    assert_eq!(access.grant, TokenGrant::Classic);
    assert_eq!(
        a.access_token_for_refresh_token("Refresh").await.unwrap(),
        Some(access)
    );
    assert!(a.get_access_token("bearer").await.unwrap().is_none());
    assert!(a.get_refresh_token("Refresh ").await.unwrap().is_none());
    let refresh = a.get_refresh_token("Refresh").await.unwrap().unwrap();
    assert_eq!(refresh.user_id, user);
    assert_eq!(refresh.device_id, device);
    assert_eq!(refresh.grant, TokenGrant::Classic);
    let stored = a.get_device(user, device).await.unwrap().unwrap();
    assert_eq!(stored.last_seen_ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(stored.last_seen_user_agent.as_deref(), Some("fixture"));
    assert!(stored.last_seen_ts.is_some());
    assert_eq!(a.list_devices(user).await.unwrap().len(), 3);
    let how = SignOut {
        keep_device: Some(device.to_owned()),
        new_password: None,
    };
    assert_eq!(a.sign_out(user, &how, &[]).await.unwrap().devices.len(), 2);
    assert!(a.get_access_token("Bearer").await.unwrap().is_some());
    assert!(a.get_refresh_token("Refresh").await.unwrap().is_some());
    assert!(a.get_access_token("expired").await.unwrap().is_none());
    assert!(
        a.get_refresh_token("expired refresh")
            .await
            .unwrap()
            .is_none()
    );
    a.delete_device_tokens(user, device).await.unwrap();
    assert!(a.get_access_token("Bearer").await.unwrap().is_none());
    assert!(a.get_access_token("Second").await.unwrap().is_none());
    assert!(a.get_refresh_token("Refresh").await.unwrap().is_none());
    assert!(a.get_device(user, device).await.unwrap().is_some());
    a.close().await;
}

mod oauth;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_oauth_sessions_test"]
async fn oauth_sessions_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name, tables): (String,i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_OAUTH_SESSIONS").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_oauth_sessions_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_oauth_sessions_test", 0));
            let store = MySqlStore::connect(&url, 3).await.unwrap();
            oauth::issue(&store).await;
            oauth::email_session(&store).await;
            oauth::rotate(&store, &mut conn).await;
            store.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_OAUTH_SESSIONS value"),
    };
    conn.close().await.unwrap();
    oauth::verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/credential_version.rs"]
mod credential_version;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_credential_version_test"]
async fn an_approval_holds_for_the_credentials_it_was_given_with() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    let other = MySqlStore::connect(&url, 2).await.unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    credential_version::check(&db, &other, async |sql| {
        sqlx::raw_sql(sql).execute(&mut raw).await.unwrap();
    })
    .await;
    db.close().await;
    other.close().await;
}
