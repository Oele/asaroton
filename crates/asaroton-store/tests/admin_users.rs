//! Administrative account browsing on a private database with real profile and device changes.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{AdminUserOrder, AdminUserQuery, NewUser, UserStore, sqlite::SqliteStore};
use ruma::{device_id, user_id};

#[tokio::test]
async fn account_filters_keep_domains_out_of_name_search_and_count_off_page_matches() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::connect(&format!(
        "sqlite://{}",
        dir.path().join("directory.db").display()
    ))
    .await
    .unwrap();
    let first = user_id!("@parrot:birds.example:8448");
    let second = user_id!("@raven:birds.example:8448");
    for (id, name, admin) in [(first, "Wing_Tip", true), (second, "Wing Tip", false)] {
        db.create_user(NewUser {
            user_id: id.to_owned(),
            password_hash: None,
            display_name: Some(name.into()),
            is_admin: admin,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    }
    let mut q = AdminUserQuery {
        limit: 1,
        ..Default::default()
    };
    let (page, total) = db.admin_users(&q).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(page[0].user.user_id, first);
    q.offset = 9;
    let (page, total) = db.admin_users(&q).await.unwrap();
    assert_eq!(total, 2);
    assert!(page.is_empty());
    q.offset = 0;
    q.name = Some("birds.example".into());
    assert_eq!(db.admin_users(&q).await.unwrap().1, 0);
    q.name = Some("G_T".into());
    assert_eq!(db.admin_users(&q).await.unwrap().1, 1);
    q.name = None;
    q.user_id = Some("birds.example".into());
    assert_eq!(db.admin_users(&q).await.unwrap().1, 2);
    q.admins = Some(false);
    let (page, total) = db.admin_users(&q).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(page[0].user.user_id, second);
    q.admins = None;
    db.create_device(first, device_id!("TEAL"), None)
        .await
        .unwrap();
    db.touch_device(
        first,
        device_id!("TEAL"),
        Some("127.0.0.1"),
        Some("local-fixture"),
    )
    .await
    .unwrap();
    q.order = AdminUserOrder::LastSeen;
    q.reverse = true;
    let (page, _) = db.admin_users(&q).await.unwrap();
    assert_eq!(page[0].user.user_id, first);
    assert!(page[0].last_seen_ts.is_some());
    db.set_locked(first, true).await.unwrap();
    assert_eq!(db.admin_users(&q).await.unwrap().1, 1);
    q.locked = true;
    q.exact_id = Some(first.to_owned());
    assert_eq!(db.admin_users(&q).await.unwrap().1, 1);
}
