use std::time::Duration;

use ruma::{OwnedUserId, UserId, user_id};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};
use tokio::time::timeout;

use super::{MySqlStore, insert_user, lock_account_id, lock_login_account};
use crate::{Error, NewUser};

fn new_user(id: &UserId, admin: bool) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some("legacy-HASH ".into()),
        display_name: Some("Alice 雪".into()),
        is_admin: admin,
        is_guest: false,
        appservice_id: None,
    }
}

async fn check_signups(a: &MySqlStore, b: &MySqlStore, user: &UserId, other: &UserId) {
    // Independent signups with a several-kilobyte common prefix need not wait for each other.
    let mut held = a.pool.begin().await.unwrap();
    let pending = insert_user(&mut held, new_user(user, true)).await.unwrap();
    assert!(pending.is_admin);
    let ordinary = timeout(
        Duration::from_secs(3),
        b.create_user(new_user(other, false)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!ordinary.is_admin);
    assert_eq!(b.get_user(user).await.unwrap(), None);
    assert!(!b.user_exists(user).await.unwrap());
    assert_eq!(b.count_users().await.unwrap(), 1);
    held.rollback().await.unwrap();

    let new = new_user(user, true);
    let (one, two) = tokio::join!(a.create_user(new.clone()), b.create_user(new));
    let created = match (one, two) {
        (Ok(u), Err(Error::AlreadyExists("user"))) | (Err(Error::AlreadyExists("user")), Ok(u)) => {
            u
        }
        results => panic!("expected exactly one registration: {results:?}"),
    };
    assert!(created.is_admin);
    assert_eq!(created.user_id, user);
    assert_eq!(created.display_name.as_deref(), Some("Alice 雪"));
    assert_eq!(a.get_user(user).await.unwrap(), Some(created));
    assert_eq!(a.get_user(other).await.unwrap(), Some(ordinary));
    assert!(b.user_exists(user).await.unwrap());

    let mut guest = new_user(user_id!("@guest:example.org"), false);
    guest.is_guest = true;
    guest.password_hash = None;
    let mut appservice = new_user(user_id!("@appservice:example.org"), false);
    appservice.appservice_id = Some("bridge".into());
    let guest = a.create_user(guest).await.unwrap();
    let appservice = b.create_user(appservice).await.unwrap();
    assert!(guest.is_guest);
    assert_eq!(
        a.get_password_credential(&guest.user_id).await.unwrap(),
        None
    );
    assert_eq!(appservice.appservice_id.as_deref(), Some("bridge"));
    assert_eq!(b.count_users().await.unwrap(), 2);
}

async fn check_credentials(a: &MySqlStore, b: &MySqlStore, user: &UserId) {
    assert_eq!(
        a.get_password_credential(user).await.unwrap(),
        Some(("legacy-HASH ".into(), 0))
    );
    for (old, version) in [("legacy-hash ", 0), ("legacy-HASH", 0), ("legacy-HASH ", 1)] {
        a.upgrade_password_hash(user, old, "wrong", version)
            .await
            .unwrap();
    }
    assert_eq!(
        a.get_password_hash(user).await.unwrap().as_deref(),
        Some("legacy-HASH ")
    );
    a.upgrade_password_hash(user, "legacy-HASH ", "upgraded", 0)
        .await
        .unwrap();
    assert_eq!(
        a.get_password_credential(user).await.unwrap(),
        Some(("upgraded".into(), 0))
    );

    let mut login = a.pool.begin().await.unwrap();
    let id = lock_login_account(&mut login, user, Some(0)).await.unwrap();
    let reset = b.set_password_hash(user, Some("replacement"));
    tokio::pin!(reset);
    assert!(
        timeout(Duration::from_millis(100), &mut reset)
            .await
            .is_err()
    );
    assert_eq!(
        a.get_password_credential(user).await.unwrap(),
        Some(("upgraded".into(), 0))
    );
    login.commit().await.unwrap();
    reset.await.unwrap();
    assert_eq!(
        b.get_password_credential(user).await.unwrap(),
        Some(("replacement".into(), 1))
    );
    b.upgrade_password_hash(user, "replacement", "stale", 0)
        .await
        .unwrap();
    let mut login = b.pool.begin().await.unwrap();
    assert!(matches!(
        lock_login_account(&mut login, user, Some(0)).await,
        Err(Error::StalePasswordCredential)
    ));
    assert_eq!(
        lock_login_account(&mut login, user, Some(1)).await.unwrap(),
        id
    );
    login.commit().await.unwrap();

    // A login queued behind a password change reads whatever was committed
    // after the lock became available on its own physical connection.
    for commit in [false, true] {
        let mut write = a.pool.begin().await.unwrap();
        sqlx::query("UPDATE users SET password_hash=NULL, credential_version=credential_version+1 WHERE id=?")
            .bind(id).execute(&mut *write).await.unwrap();
        let mut check = b.pool.begin().await.unwrap();
        let mut result = Box::pin(lock_login_account(&mut check, user, Some(1)));
        assert!(
            timeout(Duration::from_millis(100), &mut result)
                .await
                .is_err()
        );
        if commit {
            write.commit().await.unwrap();
            assert!(matches!(result.await, Err(Error::StalePasswordCredential)));
        } else {
            write.rollback().await.unwrap();
            assert_eq!(result.await.unwrap(), id);
        }
        check.commit().await.unwrap();
    }
    assert_eq!(a.get_password_credential(user).await.unwrap(), None);
    // Even the matching current revision cannot authenticate a removed password.
    let mut check = a.pool.begin().await.unwrap();
    assert!(matches!(
        lock_login_account(&mut check, user, Some(2)).await,
        Err(Error::StalePasswordCredential)
    ));
    assert_eq!(
        lock_login_account(&mut check, user, None).await.unwrap(),
        id
    );
    check.commit().await.unwrap();
    a.set_password_hash(user, Some("again")).await.unwrap();
    a.set_password_hash(user, Some("again")).await.unwrap();
    assert_eq!(
        a.get_password_credential(user).await.unwrap(),
        Some(("again".into(), 4))
    );
}

async fn check_status(store: &MySqlStore, user: &UserId) {
    let identity = user.as_str().as_bytes();
    sqlx::query(
        "UPDATE users SET is_suspended=TRUE, avatar_url='mxc://example.org/a',
                 profile_fields=?, is_locked=TRUE WHERE user_id=?",
    )
    .bind(sqlx::types::Json(json!({"field":[3,"雪"]})))
    .bind(identity)
    .execute(&store.pool)
    .await
    .unwrap();
    let mut lock = store.pool.begin().await.unwrap();
    assert!(matches!(
        lock_login_account(&mut lock, user, Some(4)).await,
        Err(Error::AccountLocked)
    ));
    assert!(matches!(
        lock_login_account(&mut lock, user, Some(3)).await,
        Err(Error::StalePasswordCredential)
    ));
    let id = lock_login_account(&mut lock, user, None).await.unwrap();
    lock.commit().await.unwrap();
    sqlx::query("UPDATE users SET is_locked=FALSE WHERE id=?")
        .bind(id)
        .execute(&store.pool)
        .await
        .unwrap();
    let mut lock = store.pool.begin().await.unwrap();
    assert_eq!(
        lock_login_account(&mut lock, user, Some(4)).await.unwrap(),
        id
    );
    lock.commit().await.unwrap();

    sqlx::query("UPDATE users SET is_deactivated=TRUE WHERE id=?")
        .bind(id)
        .execute(&store.pool)
        .await
        .unwrap();
    let mut lock = store.pool.begin().await.unwrap();
    assert!(matches!(
        lock_login_account(&mut lock, user, Some(1)).await,
        Err(Error::AccountDeactivated)
    ));
    assert!(matches!(
        lock_login_account(&mut lock, user, None).await,
        Err(Error::AccountDeactivated)
    ));
    assert_eq!(lock_account_id(&mut lock, user).await.unwrap(), Some(id));
    let absent = user_id!("@missing:example.org");
    assert_eq!(lock_account_id(&mut lock, absent).await.unwrap(), None);
    assert!(matches!(
        lock_login_account(&mut lock, absent, Some(0)).await,
        Err(Error::StalePasswordCredential)
    ));
    assert!(matches!(
        lock_login_account(&mut lock, absent, None).await,
        Err(Error::AccountDeactivated)
    ));
    lock.commit().await.unwrap();
    store
        .set_password_hash(absent, Some("unused"))
        .await
        .unwrap();
    store
        .upgrade_password_hash(user, "again", "wrong", 4)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_accounts_test"]
async fn account_creation_and_password_credentials() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut connection = MySqlConnection::connect(&url).await.unwrap();
    let db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(db, "asaroton_accounts_test");
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    assert_eq!(count, 0, "requires a fresh disposable database");
    let a = MySqlStore::connect(&url, 2).await.unwrap();
    let b = MySqlStore::connect(&url, 2).await.unwrap();
    let prefix = "a".repeat(4096);
    let user: OwnedUserId = format!("@{prefix}A:example.org").try_into().unwrap();
    let other: OwnedUserId = format!("@{prefix}a:example.org").try_into().unwrap();
    check_signups(&a, &b, &user, &other).await;
    check_credentials(&a, &b, &user).await;
    check_status(&a, &user).await;
    a.close().await;
    b.close().await;

    let reopen = MySqlStore::connect(&url, 1).await.unwrap();
    let saved = reopen.get_user(&user).await.unwrap().unwrap();
    assert_eq!(saved.user_id, user);
    assert!(saved.is_deactivated && saved.is_admin && saved.is_suspended);
    assert_eq!(saved.avatar_url.as_deref(), Some("mxc://example.org/a"));
    assert_eq!(saved.profile_fields.get("field"), Some(&json!([3, "雪"])));
    assert!(!reopen.get_user(&other).await.unwrap().unwrap().is_admin);
    assert_eq!(
        reopen.get_password_credential(&user).await.unwrap(),
        Some(("again".into(), 4))
    );
    assert_eq!(reopen.count_users().await.unwrap(), 2);
    reopen.close().await;
}
