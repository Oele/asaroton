#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::{Error, NewDeviceSession, NewUser, TokenGrant, sqlite::SqliteStore};
use ruma::{DeviceId, UserId, device_id, user_id};
use sqlx::{Connection, SqliteConnection};

fn user(id: &UserId) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some("first hash".into()),
        display_name: Some("Alice".into()),
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

fn session<'a>(
    id: &'a UserId,
    device: &'a DeviceId,
    access: &'a str,
    refresh: Option<&'a str>,
) -> NewDeviceSession<'a> {
    NewDeviceSession {
        user_id: id,
        device_id: device,
        display_name: Some("Desktop"),
        access_token: access,
        access_expires_ts: Some(123_456),
        refresh_token: refresh,
    }
}

#[tokio::test]
async fn classic_session_and_device_survive_reopen_and_revoke_together() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("accounts.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let id = user_id!("@alice:example.org");
    let device = device_id!("A");
    let account = db.create_user(user(id)).await.unwrap();
    assert!(matches!(
        db.create_user(user(id)).await,
        Err(Error::AlreadyExists("user"))
    ));
    db.create_user(NewUser {
        is_guest: true,
        ..user(user_id!("@guest:example.org"))
    })
    .await
    .unwrap();
    db.create_user(NewUser {
        appservice_id: Some("bridge".into()),
        ..user(user_id!("@bot:example.org"))
    })
    .await
    .unwrap();
    assert_eq!(db.count_users().await.unwrap(), 1);
    assert!(db.user_exists(id).await.unwrap());
    assert_eq!(db.get_user(id).await.unwrap().unwrap(), account);
    let profile = serde_json::json!({"m.test.field": {"text": "één", "flag": true}});
    let mut profile_writer = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE users SET profile_fields = ?, is_suspended = 1 WHERE user_id = ?")
        .bind(profile.to_string())
        .bind(id.as_str())
        .execute(&mut profile_writer)
        .await
        .unwrap();
    profile_writer.close().await.unwrap();
    db.upgrade_password_hash(id, "first hash", "upgraded", 0)
        .await
        .unwrap();
    assert_eq!(
        db.get_password_credential(id).await.unwrap(),
        Some(("upgraded".into(), 0))
    );
    db.create_device_session_for_password(session(id, device, "access", Some("refresh")), 0)
        .await
        .unwrap();
    db.touch_device(id, device, Some("127.0.0.1"), Some("test"))
        .await
        .unwrap();
    db.touch_device(id, device, None, None).await.unwrap();
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    let saved = db.get_user(id).await.unwrap().unwrap();
    assert_eq!(&saved.profile_fields, profile.as_object().unwrap());
    assert!(saved.is_suspended);
    let bearer = db.get_access_token("access").await.unwrap().unwrap();
    assert_eq!(bearer.user_id, id);
    assert_eq!(bearer.device_id.as_deref(), Some(device));
    assert_eq!(bearer.expires_ts, Some(123_456));
    assert_eq!(bearer.refresh_token.as_deref(), Some("refresh"));
    assert_eq!(bearer.grant, TokenGrant::Classic);
    let refresh = db.get_refresh_token("refresh").await.unwrap().unwrap();
    assert_eq!(refresh.user_id, id);
    assert_eq!(refresh.device_id, device);
    assert_eq!(refresh.grant, TokenGrant::Classic);
    let details = db.get_device(id, device).await.unwrap().unwrap();
    assert_eq!(details.last_seen_ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(details.last_seen_user_agent.as_deref(), Some("test"));
    assert!(details.last_seen_ts.is_some());
    assert_eq!(db.list_devices(id).await.unwrap(), vec![details]);

    // Signing in to the device again takes the place of the first time.
    let again = session(id, device, "again", Some("again-ref"));
    assert_eq!(db.create_device_session(again).await.unwrap(), ["access"]);
    assert!(db.get_access_token("access").await.unwrap().is_none());
    assert!(db.get_refresh_token("refresh").await.unwrap().is_none());
    assert!(db.get_access_token("again").await.unwrap().is_some());

    db.create_device_session(session(id, device_id!("B"), "other", None))
        .await
        .unwrap();
    db.delete_devices(id, &[device.to_owned()], &[])
        .await
        .unwrap();
    assert!(db.get_access_token("again").await.unwrap().is_none());
    assert!(db.get_refresh_token("again-ref").await.unwrap().is_none());
    assert!(db.get_device(id, device).await.unwrap().is_none());
    assert!(db.get_access_token("other").await.unwrap().is_some());
}

#[tokio::test]
async fn failed_session_rolls_back_device_and_refresh_while_preserving_old_bearer() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("accounts.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let id = user_id!("@alice:example.org");
    db.create_user(user(id)).await.unwrap();
    db.create_device_session(session(id, device_id!("A"), "same", None))
        .await
        .unwrap();
    let failure = db
        .create_device_session(session(id, device_id!("B"), "same", Some("new")))
        .await
        .unwrap_err();
    assert!(failure.is_unique_violation());
    assert!(db.get_device(id, device_id!("B")).await.unwrap().is_none());
    assert!(db.get_refresh_token("new").await.unwrap().is_none());
    assert_eq!(
        db.get_access_token("same")
            .await
            .unwrap()
            .unwrap()
            .device_id
            .as_deref(),
        Some(device_id!("A"))
    );
}

#[tokio::test]
async fn stale_hash_and_locked_or_deactivated_account_cannot_finish_password_login() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("accounts.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let id = user_id!("@alice:example.org");
    let make = || session(id, device_id!("A"), "access", Some("refresh"));
    db.create_user(user(id)).await.unwrap();
    let (_, old_version) = db.get_password_credential(id).await.unwrap().unwrap();
    // Hold the writer across issuance so the password check must use the committed version.
    let mut changer = SqliteConnection::connect(&url).await.unwrap();
    let mut tx = changer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    sqlx::query("UPDATE users SET password_hash = 'changed', credential_version = 1")
        .execute(&mut *tx)
        .await
        .unwrap();
    let (issued, commit) = tokio::join!(
        db.create_device_session_for_password(make(), old_version),
        tx.commit()
    );
    commit.unwrap();
    assert!(matches!(issued, Err(Error::StalePasswordCredential)));
    db.upgrade_password_hash(id, "first hash", "obsolete", old_version)
        .await
        .unwrap();
    assert_eq!(
        db.get_password_credential(id).await.unwrap(),
        Some(("changed".into(), 1))
    );
    sqlx::query("UPDATE users SET is_locked = 1")
        .execute(&mut changer)
        .await
        .unwrap();
    assert!(matches!(
        db.create_device_session_for_password(make(), 1).await,
        Err(Error::AccountLocked)
    ));
    db.set_password_hash(id, None).await.unwrap();
    assert!(matches!(
        db.create_device_session_for_password(make(), 2).await,
        Err(Error::StalePasswordCredential)
    ));
    sqlx::query("UPDATE users SET is_deactivated = 1")
        .execute(&mut changer)
        .await
        .unwrap();
    assert!(matches!(
        db.create_device_session(make()).await,
        Err(Error::AccountDeactivated)
    ));
    assert!(db.get_device(id, device_id!("A")).await.unwrap().is_none());
    assert!(db.get_access_token("access").await.unwrap().is_none());
    assert!(db.get_refresh_token("refresh").await.unwrap().is_none());
}

#[tokio::test]
async fn acknowledging_a_refresh_retires_only_the_matching_predecessor_and_its_access() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("accounts.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let id = user_id!("@alice:example.org");
    db.create_user(user(id)).await.unwrap();
    for (device, access, refresh) in [
        (device_id!("A0"), "a0", "r0"),
        (device_id!("A"), "a1", "r1"),
        (device_id!("B"), "b0", "s0"),
        (device_id!("A1"), "oauth", "oauth-ref"),
    ] {
        db.create_device_session(session(id, device, access, Some(refresh)))
            .await
            .unwrap();
    }
    let mut seed = SqliteConnection::connect(&url).await.unwrap();
    // Three pairs of one device, which signing in to it again would not leave.
    sqlx::raw_sql(
        "UPDATE access_tokens SET device_id = 'A' WHERE device_id IN ('A0', 'A1');
         UPDATE refresh_tokens SET device_id = 'A' WHERE device_id IN ('A0', 'A1');",
    )
    .execute(&mut seed)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE refresh_tokens SET next_token = 'r1' WHERE token IN ('r0','s0','oauth-ref')",
    )
    .execute(&mut seed)
    .await
    .unwrap();
    sqlx::query("UPDATE refresh_tokens SET oauth_client_id = 'client', oauth_scope = 'scope' WHERE token = 'oauth-ref'")
        .execute(&mut seed).await.unwrap();
    assert_eq!(
        db.revoke_refresh_token_predecessor("r1").await.unwrap(),
        vec!["a0"]
    );
    assert_eq!(
        db.revoke_refresh_token_predecessor("r1").await.unwrap(),
        Vec::<String>::new()
    );
    assert!(db.get_refresh_token("r0").await.unwrap().is_none());
    for (access, refresh) in [("a1", "r1"), ("b0", "s0"), ("oauth", "oauth-ref")] {
        assert!(db.get_access_token(access).await.unwrap().is_some());
        assert!(db.get_refresh_token(refresh).await.unwrap().is_some());
    }
    assert_eq!(
        db.get_refresh_token("oauth-ref")
            .await
            .unwrap()
            .unwrap()
            .grant,
        TokenGrant::Oauth {
            client_id: "client".into(),
            scope: "scope".into()
        }
    );
}
