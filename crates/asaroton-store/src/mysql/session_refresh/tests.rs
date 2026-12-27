use ruma::{DeviceId, device_id, user_id};
use sqlx::{Connection, MySqlConnection};

use super::MySqlStore;
use crate::{Error, NewDeviceSession, NewUser, RefreshRotation, RotatedTokens, TokenGrant};

fn rotated(result: RefreshRotation) -> RotatedTokens {
    match result {
        RefreshRotation::Rotated(pair) => pair,
        other => panic!("expected a rotated pair, got {other:?}"),
    }
}

async fn issue(store: &MySqlStore, device: &DeviceId, access: &str, refresh: &str) {
    store
        .create_device_session(NewDeviceSession {
            user_id: user_id!("@alice:example.org"),
            device_id: device,
            display_name: None,
            access_token: access,
            access_expires_ts: None,
            refresh_token: Some(refresh),
        })
        .await
        .unwrap();
}

async fn race_for_first_pair(a: &MySqlStore, b: &MySqlStore, old: &str) -> RotatedTokens {
    issue(a, device_id!("雪 "), "old bearer", old).await;
    assert_eq!(
        b.rotate_refresh_token(old.trim_end(), "unused", "unused", 60000)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );
    let (left, right) = tokio::join!(
        a.rotate_refresh_token(old, "Bearer", "Refresh ", 60000),
        b.rotate_refresh_token(old, "bearer", "refresh ", 60000)
    );
    let pair = rotated(left.unwrap());
    assert_eq!(pair, rotated(right.unwrap()));
    assert_eq!(pair.user_id, user_id!("@alice:example.org"));
    assert_eq!(pair.device_id, device_id!("雪 "));
    assert_eq!(pair.revoked_access_tokens, Vec::<String>::new());
    assert!(pair.access_expires_ts.is_some());
    let (absent_access, absent_refresh) = match pair.access_token.as_str() {
        "Bearer" => {
            assert_eq!(pair.refresh_token, "Refresh ");
            ("bearer", "refresh ")
        }
        "bearer" => {
            assert_eq!(pair.refresh_token, "refresh ");
            ("Bearer", "Refresh ")
        }
        other => panic!("unexpected bearer {other}"),
    };
    assert!(a.get_access_token(absent_access).await.unwrap().is_none());
    assert!(a.get_refresh_token(absent_refresh).await.unwrap().is_none());
    assert_eq!(
        a.get_refresh_token(old).await.unwrap().unwrap().next_token,
        Some(pair.refresh_token.clone())
    );
    assert!(b.get_access_token("old bearer").await.unwrap().is_some());
    pair
}

async fn check_chain(store: &MySqlStore, old: &str, pair: &RotatedTokens) {
    let source = &pair.refresh_token;
    assert_eq!(
        &rotated(
            store
                .rotate_refresh_token(old, "unused", "unused", 500)
                .await
                .unwrap()
        ),
        pair
    );

    // This write fails after acknowledging the original login and inserting the next
    // refresh. All three changes must roll back together.
    assert!(
        store
            .rotate_refresh_token(source, &pair.access_token, "rolled back", 1000)
            .await
            .unwrap_err()
            .is_unique_violation()
    );
    assert!(
        store
            .get_refresh_token("rolled back")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_refresh_token(source)
            .await
            .unwrap()
            .unwrap()
            .next_token
            .is_none()
    );
    assert!(
        store
            .get_access_token("old bearer")
            .await
            .unwrap()
            .is_some()
    );
    assert!(store.get_refresh_token(old).await.unwrap().is_some());
    assert_eq!(
        store
            .revoke_refresh_token_predecessor(source.trim_end())
            .await
            .unwrap(),
        Vec::<String>::new()
    );

    let next = rotated(
        store
            .rotate_refresh_token(source, "expired bearer", "third", -1)
            .await
            .unwrap(),
    );
    assert_eq!(next.revoked_access_tokens, ["old bearer"]);
    assert!(
        store
            .get_access_token("old bearer")
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_refresh_token(old).await.unwrap().is_none());
    assert_eq!(
        store
            .rotate_refresh_token(old, "unused", "unused", 1)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );

    // Its expired bearer is replaced without creating another successor.
    let renewed = rotated(
        store
            .rotate_refresh_token(source, "renewed", "unused", 60000)
            .await
            .unwrap(),
    );
    assert_eq!(renewed.refresh_token, "third");
    assert_eq!(renewed.access_token, "renewed");
    assert_eq!(renewed.revoked_access_tokens, Vec::<String>::new());
    assert_eq!(
        store
            .get_access_token("renewed")
            .await
            .unwrap()
            .unwrap()
            .grant,
        TokenGrant::Classic
    );
    assert_eq!(
        store
            .revoke_refresh_token_predecessor("third")
            .await
            .unwrap(),
        [pair.access_token.as_str()]
    );
    assert_eq!(
        store
            .revoke_refresh_token_predecessor("third")
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert!(
        store
            .get_access_token(&pair.access_token)
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_refresh_token(source).await.unwrap().is_none());
    assert!(store.get_refresh_token("third").await.unwrap().is_some());
}

async fn check_grant_and_status(store: &MySqlStore, raw: &mut MySqlConnection) {
    let device = device_id!("scope");
    issue(store, device, "scope bearer", "scope refresh").await;
    sqlx::query("UPDATE refresh_tokens SET oauth_client_id='Client', oauth_scope='read' WHERE token='scope refresh'")
        .execute(&mut *raw).await.unwrap();
    let pair = rotated(
        store
            .rotate_refresh_token(
                "scope refresh",
                "scope successor bearer",
                "scope successor",
                60000,
            )
            .await
            .unwrap(),
    );
    assert_eq!(
        store
            .get_access_token(&pair.access_token)
            .await
            .unwrap()
            .unwrap()
            .grant,
        TokenGrant::Oauth {
            client_id: "Client".into(),
            scope: "read".into()
        }
    );
    sqlx::query("UPDATE refresh_tokens SET oauth_client_id='client' WHERE token='scope successor'")
        .execute(&mut *raw)
        .await
        .unwrap();
    assert_eq!(
        store
            .revoke_refresh_token_predecessor("scope successor")
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert!(
        store
            .get_refresh_token("scope refresh")
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("UPDATE refresh_tokens SET oauth_client_id='Client' WHERE token='scope successor'")
        .execute(&mut *raw)
        .await
        .unwrap();
    // The original bearer is classic; it never shared the predecessor's recorded grant.
    assert_eq!(
        store
            .revoke_refresh_token_predecessor("scope successor")
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert!(
        store
            .get_refresh_token("scope refresh")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_access_token("scope bearer")
            .await
            .unwrap()
            .is_some()
    );
    sqlx::query("UPDATE refresh_tokens SET oauth_scope=? WHERE token='scope successor'")
        .bind(crate::OAUTH_ADMIN_SCOPE)
        .execute(&mut *raw)
        .await
        .unwrap();
    assert_eq!(
        store
            .rotate_refresh_token("scope successor", "unused", "unused", 1)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    );
    sqlx::query("UPDATE refresh_tokens SET expires_ts=0 WHERE token='third'")
        .execute(&mut *raw)
        .await
        .unwrap();
    assert_eq!(
        store
            .rotate_refresh_token("third", "unused", "unused", 1)
            .await
            .unwrap(),
        RefreshRotation::Expired
    );
    sqlx::query("UPDATE users SET is_deactivated=TRUE")
        .execute(raw)
        .await
        .unwrap();
    assert!(matches!(
        store
            .rotate_refresh_token("third", "unused", "unused", 1)
            .await,
        Err(Error::AccountDeactivated)
    ));
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_refresh_test"]
async fn rotation_retries_and_acknowledgement_are_atomic() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    assert_eq!((db.as_str(), tables), ("asaroton_refresh_test", 0));
    let a = MySqlStore::connect(&url, 1).await.unwrap();
    let b = MySqlStore::connect(&url, 1).await.unwrap();
    a.create_user(NewUser {
        user_id: user_id!("@alice:example.org").to_owned(),
        password_hash: Some("initial".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    let old = format!("{} ", "雪".repeat(1100));
    let pair = race_for_first_pair(&a, &b, &old).await;
    a.close().await;
    b.close().await;
    let reopened = MySqlStore::connect(&url, 1).await.unwrap();
    check_chain(&reopened, &old, &pair).await;
    check_grant_and_status(&reopened, &mut raw).await;
    reopened.close().await;
}
