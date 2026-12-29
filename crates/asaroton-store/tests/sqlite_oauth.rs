#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{ExternalIdentityStore, NewUser, OauthStore, UserStore, sqlite::SqliteStore};
use ruma::{device_id, user_id};

#[tokio::test]
async fn expired_oauth_records_can_be_replaced_and_live_values_can_only_be_taken_once() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("oauth.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let second = SqliteStore::connect(&url).await.unwrap();
    let kind = "test";
    let key = "session";
    assert!(
        store
            .oauth_kv_insert(kind, key, b"expired", Some(0.0))
            .await
            .unwrap()
    );
    assert_eq!(store.oauth_kv_get(kind, key).await.unwrap(), None);
    assert!(
        !store
            .oauth_kv_replace(kind, key, b"expired", b"new", None)
            .await
            .unwrap()
    );
    assert_eq!(store.oauth_kv_take(kind, key).await.unwrap(), None);
    assert!(
        store
            .oauth_kv_insert(kind, key, b"old", None)
            .await
            .unwrap()
    );
    assert!(
        !store
            .oauth_kv_insert(kind, key, b"other", None)
            .await
            .unwrap()
    );
    let (a, b) = tokio::join!(
        store.oauth_kv_replace(kind, key, b"old", b"next", None),
        second.oauth_kv_replace(kind, key, b"old", b"next", None)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(
        store
            .oauth_kv_replace(kind, key, b"next", b"wrong", Some(f64::NAN))
            .await
            .is_err()
    );
    assert!(
        store
            .oauth_kv_insert(kind, "Session", &[0, 255], None)
            .await
            .unwrap()
    );
    assert!(
        store
            .oauth_kv_insert("TEST", key, b"", Some(0.0))
            .await
            .unwrap()
    );
    store.oauth_kv_purge_expired().await.unwrap();
    store.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::join!(
        reopened.oauth_kv_take(kind, key),
        second.oauth_kv_take(kind, key)
    );
    let taken: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
    assert_eq!(taken, [b"next".to_vec()]);
    assert_eq!(
        reopened.oauth_kv_get(kind, "Session").await.unwrap(),
        Some(vec![0, 255])
    );
    reopened.oauth_kv_delete(kind, "Session").await.unwrap();
    let conn = sqlx::SqlitePool::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM lithostroton_store")
        .fetch_one(&conn)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn identity_links_follow_the_exact_owner_account_and_credential_revision() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("identities.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let second = SqliteStore::connect(&url).await.unwrap();
    let users: &dyn UserStore = &store;
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    for user in [alice, bob] {
        users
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
    let device = device_id!("A");
    assert_eq!(store.device_oauth(alice, device).await.unwrap(), None);
    users.create_device(alice, device, None).await.unwrap();
    assert_eq!(
        store.device_oauth(alice, device).await.unwrap(),
        Some((None, None))
    );
    let (a, b) = tokio::join!(
        store.link_external_identity(alice, "Issuer", "subject", 0),
        second.link_external_identity(bob, "Issuer", "subject", 0),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a, b);
    let (owner, other) = if a { (alice, bob) } else { (bob, alice) };
    assert!(
        store
            .link_external_identity(owner, "Issuer", "subject", 0)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .lookup_external_identity("issuer", "subject")
            .await
            .unwrap(),
        None
    );
    assert!(
        !store
            .unlink_external_identity(other, "Issuer", "subject", 0)
            .await
            .unwrap()
    );
    users
        .set_password_hash(owner, Some("changed"))
        .await
        .unwrap();
    assert!(
        !store
            .unlink_external_identity(owner, "Issuer", "subject", 0)
            .await
            .unwrap()
    );
    users.set_locked(owner, true).await.unwrap();
    assert_eq!(
        store.external_identities_for(owner, false).await.unwrap(),
        [("Issuer".into(), "subject".into())]
    );
    assert_eq!(
        store
            .external_identity_owner("Issuer", "subject", false)
            .await
            .unwrap()
            .unwrap()
            .0,
        owner
    );
    assert_eq!(
        store
            .lookup_external_identity("Issuer", "subject")
            .await
            .unwrap(),
        None
    );
    users.set_locked(owner, false).await.unwrap();
    assert_eq!(
        second
            .lookup_external_identity("Issuer", "subject")
            .await
            .unwrap(),
        Some((owner.to_owned(), None, 1))
    );
    assert_eq!(
        store.linked_external_identities(owner).await.unwrap(),
        [("Issuer".into(), "subject".into())]
    );
    users.deactivate_account(owner, false, &[]).await.unwrap();
    users.set_deactivated(owner, false).await.unwrap();
    assert_eq!(
        second
            .lookup_external_identity("Issuer", "subject")
            .await
            .unwrap(),
        None
    );
    assert!(
        store
            .link_external_identity(other, "Issuer", "subject", 0)
            .await
            .unwrap()
    );
    assert!(
        store
            .unlink_external_identity(other, "Issuer", "subject", 0)
            .await
            .unwrap()
    );
}

#[path = "fixtures/oauth_devices.rs"]
mod oauth_devices;

#[tokio::test]
async fn the_devices_of_an_account_come_with_their_apps() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("devices.db").display());
    oauth_devices::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
