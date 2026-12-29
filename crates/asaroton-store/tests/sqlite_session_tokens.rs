#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::{
    AccessToken, Error, NewDeviceSession, NewUser, OAUTH_ADMIN_SCOPE, RefreshRotation,
    RefreshToken, RotatedTokens, TokenGrant, sqlite::SqliteStore,
};
use ruma::{device_id, user_id};
use sqlx::{Connection, SqliteConnection};
use tempfile::{TempDir, tempdir};

async fn open() -> (TempDir, String, SqliteStore) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("sessions.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    store
        .create_user(NewUser {
            user_id: user_id!("@alice:test").to_owned(),
            password_hash: None,
            is_admin: true,
            is_guest: false,
            display_name: None,
            appservice_id: None,
        })
        .await
        .unwrap();
    (dir, url, store)
}

fn session<'a>(access: &'a str, refresh: &'a str) -> NewDeviceSession<'a> {
    NewDeviceSession {
        user_id: user_id!("@alice:test"),
        device_id: device_id!("A"),
        display_name: None,
        access_token: access,
        access_expires_ts: None,
        refresh_token: Some(refresh),
    }
}

fn rotated(result: RefreshRotation) -> RotatedTokens {
    let RefreshRotation::Rotated(pair) = result else {
        panic!("expected successful rotation");
    };
    pair
}

#[tokio::test]
async fn rotation_retries_share_a_pair_and_acknowledgement_survives_reopen() {
    let (_dir, url, db) = open().await;
    let device = session("first-access", "first-refresh");
    let user = device.user_id;
    let device_id = device.device_id;
    let original = db
        .create_device(user, device_id, Some("Desktop"))
        .await
        .unwrap();
    db.create_device_session(device).await.unwrap();
    let peer = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::join!(
        db.rotate_refresh_token("first-refresh", "next-a", "refresh-a", 60_000),
        peer.rotate_refresh_token("first-refresh", "next-b", "refresh-b", 60_000),
    );
    let pair = rotated(a.unwrap());
    assert_eq!(pair, rotated(b.unwrap()));
    let access = db
        .access_token_for_refresh_token(&pair.refresh_token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(access.token, pair.access_token);
    assert_eq!(access.grant, TokenGrant::Classic);
    db.update_device(user, device_id, None).await.unwrap();
    assert_eq!(
        db.get_device(user, device_id)
            .await
            .unwrap()
            .unwrap()
            .created_ts,
        original.created_ts
    );

    // Loss of the first response can span a restart and even the expiry of its access token.
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE access_tokens SET expires_ts = 0 WHERE token = ?")
        .bind(&pair.access_token)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        db.access_token_for_refresh_token(&pair.refresh_token)
            .await
            .unwrap()
            .is_none()
    );
    db.close().await;
    let renewal = rotated(
        peer.rotate_refresh_token("first-refresh", "renewed", "unused", 60_000)
            .await
            .unwrap(),
    );
    assert_eq!(renewal.refresh_token, pair.refresh_token);
    assert_eq!(renewal.access_token, "renewed");
    let next = rotated(
        peer.rotate_refresh_token(&pair.refresh_token, "last-access", "last-refresh", 60_000)
            .await
            .unwrap(),
    );
    assert_eq!(next.revoked_access_tokens, ["first-access"]);
    assert!(
        peer.get_refresh_token("first-refresh")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        peer.get_access_token("first-access")
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        peer.rotate_refresh_token("first-refresh", "no", "no", 60_000)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    ));
}

#[tokio::test]
async fn device_grant_replacement_and_admin_refresh_follow_current_account_policy() {
    let (_dir, url, db) = open().await;
    let client = "console";
    let trusted = [client.to_owned()];
    let device = session("admin-a", "admin-r");
    let user = device.user_id;
    let id = device.device_id;
    db.create_device(user, id, Some("Terminal")).await.unwrap();
    db.create_oauth_device_session(session("old-a", "old-r"), client, "read", 0)
        .await
        .unwrap();
    assert!(matches!(
        db.create_oauth_device_session(session("wrong", "wrong-r"), client, "read", 1)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    assert!(db.get_access_token("old-a").await.unwrap().is_some());
    assert!(
        db.oauth_admin_client_allowed(user, client, &trusted)
            .await
            .unwrap()
    );
    assert_eq!(
        db.create_admin_oauth_device_session(device, client, OAUTH_ADMIN_SCOPE, 0, &trusted)
            .await
            .unwrap(),
        ["old-a"]
    );
    assert!(db.get_refresh_token("old-r").await.unwrap().is_none());
    assert_eq!(
        db.get_device(user, id)
            .await
            .unwrap()
            .unwrap()
            .display_name
            .as_deref(),
        Some("Terminal")
    );
    let state = db
        .oauth_admin_access_token_state("admin-a", user, id, client, &trusted)
        .await
        .unwrap()
        .unwrap();
    assert!(state.admin_eligible && state.refreshable);
    assert!(!state.expired);
    assert!(matches!(
        db.rotate_refresh_token("admin-r", "a", "r", 60_000)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    ));
    let pair = rotated(
        db.rotate_admin_refresh_token("admin-r", client, "a", "r", 60_000, &trusted)
            .await
            .unwrap(),
    );
    assert_eq!(
        db.get_access_token(&pair.access_token)
            .await
            .unwrap()
            .unwrap()
            .grant,
        TokenGrant::Oauth {
            client_id: client.into(),
            scope: OAUTH_ADMIN_SCOPE.into()
        }
    );
    // A cached response to a retry must be subject to the same current policy.
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE users SET is_suspended = 1 WHERE user_id = ?")
        .bind(user.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        !db.oauth_admin_client_allowed(user, client, &trusted)
            .await
            .unwrap()
    );
    assert!(matches!(
        db.rotate_admin_refresh_token("admin-r", client, "unused", "unused-r", 60_000, &trusted)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    ));
    let state = db
        .oauth_admin_access_token_state("admin-a", user, id, client, &trusted)
        .await
        .unwrap()
        .unwrap();
    assert!(state.is_suspended && !state.admin_eligible);
}

#[tokio::test]
async fn directly_issued_token_pairs_check_grants_expiry_and_account_state() {
    let (_dir, url, db) = open().await;
    let refresh = RefreshToken {
        token: "manual-r".into(),
        user_id: user_id!("@alice:test").to_owned(),
        device_id: device_id!("A").to_owned(),
        created_ts: 1,
        expires_ts: Some(1),
        next_token: None,
        grant: TokenGrant::LegacyOauth,
    };
    let access = AccessToken {
        token: "manual-a".into(),
        user_id: refresh.user_id.clone(),
        device_id: Some(refresh.device_id.clone()),
        created_ts: 2,
        expires_ts: None,
        refresh_token: Some(refresh.token.clone()),
        puppets_user_id: None,
        grant: refresh.grant.clone(),
    };
    db.create_refresh_token(refresh.clone()).await.unwrap();
    db.create_access_token(access.clone()).await.unwrap();
    assert_eq!(
        db.access_token_for_refresh_token(&refresh.token)
            .await
            .unwrap(),
        Some(access.clone())
    );
    assert!(matches!(
        db.rotate_refresh_token(&refresh.token, "new-a", "new-r", 60_000)
            .await
            .unwrap(),
        RefreshRotation::Expired
    ));
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE users SET is_deactivated = 1 WHERE user_id = ?")
        .bind(refresh.user_id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        db.create_access_token(AccessToken {
            token: "later-a".into(),
            ..access
        })
        .await,
        Err(Error::AccountDeactivated)
    ));
    assert!(matches!(
        db.create_refresh_token(RefreshToken {
            token: "later-r".into(),
            ..refresh
        })
        .await,
        Err(Error::AccountDeactivated)
    ));
}

#[path = "fixtures/credential_version.rs"]
mod credential_version;

#[tokio::test]
async fn an_approval_holds_for_the_credentials_it_was_given_with() {
    let (_dir, url, store) = open().await;
    let other = SqliteStore::connect(&url).await.unwrap();
    let mut raw = SqliteConnection::connect(&url).await.unwrap();
    credential_version::check(&store, &other, async |sql| {
        sqlx::raw_sql(sql).execute(&mut raw).await.unwrap();
    })
    .await;
}
