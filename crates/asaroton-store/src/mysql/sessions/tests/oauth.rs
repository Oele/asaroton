use std::time::Duration;

use ruma::{device_id, user_id};
use sqlx::{Connection, MySqlConnection};

use super::{MySqlStore, session};
use crate::{
    AccessToken, Error, NewUser, OAUTH_ADMIN_SCOPE, RefreshRotation, RefreshToken, TokenGrant,
    UserStore,
};

const CLIENT: &str = "FixtureClient";

pub(super) async fn issue(db: &dyn UserStore) {
    let user = user_id!("@oauth:test");
    let device = device_id!("OAuthDevice");
    let trusted = [CLIENT.to_owned()];
    db.create_user(NewUser {
        user_id: user.to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: true,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    let original = db.create_device(user, device, Some("first")).await.unwrap();
    db.update_device(user, device, None).await.unwrap();
    db.update_device(user, device, None).await.unwrap();
    db.touch_device(user, device, Some("127.0.0.1"), Some("test"))
        .await
        .unwrap();
    let grant = TokenGrant::LegacyOauth;
    db.create_refresh_token(RefreshToken {
        token: "raw-r".into(),
        user_id: user.to_owned(),
        device_id: device.to_owned(),
        created_ts: 3,
        expires_ts: None,
        next_token: None,
        grant: grant.clone(),
    })
    .await
    .unwrap();
    db.create_access_token(AccessToken {
        token: "raw-a".into(),
        user_id: user.to_owned(),
        device_id: Some(device.to_owned()),
        created_ts: 4,
        expires_ts: None,
        refresh_token: Some("raw-r".into()),
        puppets_user_id: None,
        grant,
    })
    .await
    .unwrap();
    assert_eq!(
        db.get_access_token("raw-a").await.unwrap().unwrap().grant,
        TokenGrant::LegacyOauth
    );
    assert_eq!(
        db.create_oauth_device_session(
            session(
                user,
                device,
                Some("ordinary"),
                "ordinary-a",
                Some("ordinary-r")
            ),
            CLIENT,
            "openid",
            Some(0)
        )
        .await
        .unwrap(),
        vec!["raw-a"]
    );
    assert!(db.get_refresh_token("raw-r").await.unwrap().is_none());
    assert!(matches!(
        db.create_oauth_device_session(
            session(user, device, None, "bogus", None),
            CLIENT,
            OAUTH_ADMIN_SCOPE,
            None
        )
        .await,
        Err(Error::AdminGrantDenied)
    ));
    assert!(
        db.oauth_admin_client_allowed(user, CLIENT, &trusted)
            .await
            .unwrap()
    );
    assert!(
        !db.oauth_admin_client_allowed(user, "fixtureclient", &trusted)
            .await
            .unwrap()
    );
    assert!(matches!(
        db.create_admin_oauth_device_session(
            session(user, device, None, "no-refresh", None),
            CLIENT,
            OAUTH_ADMIN_SCOPE,
            None,
            &trusted
        )
        .await,
        Err(Error::AdminGrantDenied)
    ));
    assert_eq!(
        db.create_admin_oauth_device_session(
            session(user, device, Some("admin"), "admin-a", Some("admin-r")),
            CLIENT,
            OAUTH_ADMIN_SCOPE,
            Some(0),
            &trusted
        )
        .await
        .unwrap(),
        vec!["ordinary-a"]
    );
    let stored = db.get_device(user, device).await.unwrap().unwrap();
    assert_eq!(stored.created_ts, original.created_ts);
    assert_eq!(stored.last_seen_user_agent.as_deref(), Some("test"));
    // A login on another device leaves the OAuth credentials. A duplicate new token
    // rolls the entire subsequent OAuth replacement back.
    let classic = device_id!("Classic");
    db.create_device_session(session(user, classic, None, "classic-a", Some("classic-r")))
        .await
        .unwrap();
    db.create_device_session(session(user, device_id!("Other"), None, "occupied", None))
        .await
        .unwrap();
    assert!(
        db.create_oauth_device_session(
            session(user, device, Some("lost"), "occupied", Some("lost-r")),
            CLIENT,
            "openid",
            None
        )
        .await
        .unwrap_err()
        .is_unique_violation()
    );
    assert!(db.get_refresh_token("lost-r").await.unwrap().is_none());
    assert!(db.get_refresh_token("admin-r").await.unwrap().is_some());
}

pub(super) async fn email_session(db: &dyn UserStore) {
    let user = user_id!("@email-session:test");
    let device = device_id!("EmailDevice");
    let mailbox = "verified@example.test";
    db.create_user_with_registration_evidence(
        NewUser {
            user_id: user.to_owned(),
            password_hash: Some("fixture hash".into()),
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        },
        None,
        None,
        Some(crate::RegistrationEmail::VerifiedAddress(mailbox)),
    )
    .await
    .unwrap()
    .unwrap();
    let candidate = || session(user, device, None, "email-a", Some("email-r"));
    assert!(matches!(
        db.create_device_session_for_email(candidate(), "VERIFIED@example.test", 0)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    assert!(matches!(
        db.create_device_session_for_email(candidate(), mailbox, 1)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    assert!(db.get_device(user, device).await.unwrap().is_none());
    db.create_device_session_for_email(candidate(), mailbox, 0)
        .await
        .unwrap();
}

pub(super) async fn rotate(db: &MySqlStore, raw: &mut MySqlConnection) {
    let user = user_id!("@oauth:test");
    let trusted = [CLIENT.to_owned()];
    assert_eq!(
        db.rotate_refresh_token("admin-r", "unused", "unused-r", 100)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );
    assert_eq!(
        db.rotate_admin_refresh_token("classic-r", CLIENT, "unused", "unused-r", 100, &trusted)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );
    assert_eq!(
        db.rotate_admin_refresh_token("admin-r", CLIENT, "unused", "unused-r", 100, &[])
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );
    let mut tx = raw.begin().await.unwrap();
    sqlx::query("UPDATE users SET is_suspended=TRUE WHERE user_id=?")
        .bind(user.as_str().as_bytes())
        .execute(&mut *tx)
        .await
        .unwrap();
    let waiting =
        db.rotate_admin_refresh_token("admin-r", CLIENT, "unused", "unused-r", 100, &trusted);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut waiting)
            .await
            .is_err()
    );
    tx.commit().await.unwrap();
    assert_eq!(waiting.await.unwrap(), RefreshRotation::Unknown);
    assert!(
        !db.oauth_admin_client_allowed(user, CLIENT, &trusted)
            .await
            .unwrap()
    );
    sqlx::query("UPDATE users SET is_suspended=FALSE WHERE user_id=?")
        .bind(user.as_str().as_bytes())
        .execute(&mut *raw)
        .await
        .unwrap();
    let (first, retry) = tokio::join!(
        db.rotate_admin_refresh_token("admin-r", CLIENT, "next-a", "next-r", i64::MAX, &trusted),
        db.rotate_admin_refresh_token("admin-r", CLIENT, "next-a", "next-r", i64::MAX, &trusted),
    );
    let first = first.unwrap();
    assert!(
        matches!(&first,RefreshRotation::Rotated(pair) if pair.access_token=="next-a" && pair.refresh_token=="next-r")
    );
    assert_eq!(retry.unwrap(), first);
    assert_eq!(
        db.revoke_refresh_token_predecessor("next-r").await.unwrap(),
        vec!["admin-a"]
    );
}

pub(super) async fn verify(db: &dyn UserStore) {
    let user = user_id!("@oauth:test");
    let dev = device_id!("OAuthDevice");
    let trusted = [CLIENT.to_owned()];
    assert_eq!(
        db.get_device(user, dev)
            .await
            .unwrap()
            .unwrap()
            .display_name
            .as_deref(),
        Some("admin")
    );
    for revoked in ["admin-a", "raw-a", "ordinary-a", "unused"] {
        assert!(db.get_access_token(revoked).await.unwrap().is_none());
    }
    assert!(db.get_refresh_token("admin-r").await.unwrap().is_none());
    let email_token = db.get_access_token("email-a").await.unwrap().unwrap();
    assert_eq!(email_token.user_id, user_id!("@email-session:test"));
    assert_eq!(
        email_token.device_id.as_deref(),
        Some(device_id!("EmailDevice"))
    );
    let token = db.get_access_token("next-a").await.unwrap().unwrap();
    assert_eq!(token.refresh_token.as_deref(), Some("next-r"));
    assert_eq!(
        token.grant,
        TokenGrant::Oauth {
            client_id: CLIENT.into(),
            scope: OAUTH_ADMIN_SCOPE.into()
        }
    );
    assert_eq!(
        db.get_refresh_token("next-r").await.unwrap().unwrap().grant,
        token.grant
    );
    assert_eq!(
        db.get_access_token("classic-a")
            .await
            .unwrap()
            .unwrap()
            .grant,
        TokenGrant::Classic
    );
    let current = db
        .oauth_admin_access_token_state("next-a", user, dev, CLIENT, &trusted)
        .await
        .unwrap()
        .unwrap();
    assert!(current.admin_eligible && current.refreshable && !current.expired);
    let untrusted = db
        .oauth_admin_access_token_state("next-a", user, dev, CLIENT, &[])
        .await
        .unwrap()
        .unwrap();
    assert!(!untrusted.admin_eligible);
    assert!(
        db.oauth_admin_access_token_state("next-a", user, dev, "fixtureclient", &trusted)
            .await
            .unwrap()
            .is_none()
    );
}
