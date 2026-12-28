//! Account profile sync, administrative queries and deactivation on a shared SQLite file.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{Error, NewDeviceSession, NewUser, UserListQuery, sqlite::SqliteStore};
use ruma::{UserId, device_id, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, SqliteConnection};
use tempfile::TempDir;

async fn fixture() -> (TempDir, String, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("accounts.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    (dir, url, db)
}

fn account(user: &UserId) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: Some("initial".into()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

#[tokio::test]
async fn profile_fields_are_literal_keys_and_sync_tracks_the_last_change_of_each() {
    let (_dir, url, db) = fixture().await;
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    db.create_user(account(alice)).await.unwrap();
    db.set_profile(alice, Some(Some("Alice")), Some(Some("mxc://x/face")))
        .await
        .unwrap();
    db.set_profile(alice, Some(None), None).await.unwrap();
    let other = SqliteStore::connect(&url).await.unwrap();
    let key = r#"a.b["quoted"]"#;
    let value = json!({"values": [true, 2, null]});
    let (a, b) = tokio::join!(
        db.set_profile_field(alice, key, Some(&value)),
        other.set_profile_field(alice, "second", Some(&Value::Null)),
    );
    a.unwrap();
    b.unwrap();
    let saved = other.get_user(alice).await.unwrap().unwrap();
    assert_eq!(saved.display_name, None);
    assert_eq!(saved.avatar_url.as_deref(), Some("mxc://x/face"));
    assert_eq!(saved.profile_fields.len(), 2);
    assert_eq!(saved.profile_fields[key], value);
    assert_eq!(saved.profile_fields["second"], Value::Null);
    db.set_profile_field(alice, "second", None).await.unwrap();
    assert!(
        !db.get_user(alice)
            .await
            .unwrap()
            .unwrap()
            .profile_fields
            .contains_key("second")
    );
    assert!(matches!(
        db.set_profile_field(bob, key, None).await,
        Err(Error::NotFound("user"))
    ));

    let first = db.record_profile_update(alice, key).await.unwrap();
    let next = other
        .record_profile_update(bob, "avatar_url")
        .await
        .unwrap();
    let last = db.record_profile_update(alice, key).await.unwrap();
    assert!(first < next && next < last);
    assert_eq!(
        other.stream_positions().await.unwrap().profile_updates,
        last
    );
    assert_eq!(
        db.profile_updates_between(first, last, None).await.unwrap(),
        [
            (bob.to_owned(), "avatar_url".to_owned()),
            (alice.to_owned(), key.to_owned())
        ]
    );
    assert_eq!(
        other
            .profile_updates_between(next, last, Some(&[key.to_owned()]))
            .await
            .unwrap(),
        [(alice.to_owned(), key.to_owned())]
    );
    assert_eq!(
        db.profile_updates_between(0, next, Some(&[]))
            .await
            .unwrap(),
        []
    );
}

#[tokio::test]
async fn admin_listing_applies_flags_name_and_page_to_the_same_filtered_set() {
    let (_dir, _url, db) = fixture().await;
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let guest = user_id!("@guest:x");
    db.create_user(NewUser {
        display_name: Some("Ångström_1".into()),
        ..account(alice)
    })
    .await
    .unwrap();
    db.create_user(account(bob)).await.unwrap();
    db.create_user(NewUser {
        is_guest: true,
        ..account(guest)
    })
    .await
    .unwrap();
    db.set_admin(alice, true).await.unwrap();
    db.set_locked(alice, true).await.unwrap();
    db.set_suspended(alice, true).await.unwrap();
    let mut query = UserListQuery {
        limit: 10,
        name: Some(r"ångstr_m\_1".into()),
        ..UserListQuery::default()
    };
    let (page, total) = db.list_users(&query).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(page[0].user_id, alice);
    assert!(page[0].is_locked && page[0].is_admin && page[0].is_suspended);
    query.name = None;
    query.offset = 1;
    query.limit = 1;
    let (page, total) = db.list_users(&query).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(page[0].user_id, bob);
    db.set_deactivated(bob, true).await.unwrap();
    assert_eq!(db.list_users(&query).await.unwrap(), (vec![], 1));
    query.include_deactivated = true;
    query.include_guests = true;
    assert_eq!(db.list_users(&query).await.unwrap().1, 3);
    query.admins_only = true;
    assert_eq!(db.list_users(&query).await.unwrap(), (vec![], 1));
    query.offset = -1;
    assert!(db.list_users(&query).await.is_err());
}

#[tokio::test]
async fn deactivation_revokes_all_addresses_sessions_and_messages_or_rolls_back() {
    let (_dir, url, db) = fixture().await;
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let device = device_id!("A");
    for (user, token, refresh) in [
        (alice, "alice-token", "alice-refresh"),
        (bob, "bob-token", "bob-refresh"),
    ] {
        db.create_user(account(user)).await.unwrap();
        db.create_device_session(NewDeviceSession {
            user_id: user,
            device_id: device,
            display_name: None,
            access_token: token,
            refresh_token: Some(refresh),
            access_expires_ts: None,
        })
        .await
        .unwrap();
        db.add_to_device_message(user, device, bob, "example", &json!({}))
            .await
            .unwrap();
    }
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    // Simulate legacy rows without a device so the account cleanup must remove
    // them even though the device deletion trigger cannot match them.
    sqlx::raw_sql(
        "UPDATE to_device_messages SET device_id = 'OLD';
        INSERT INTO user_threepids VALUES ('@alice:x','email','alice@test',1,1);
        INSERT INTO external_oidc_identities (issuer, subject, user_id)
        VALUES ('https://idp.example','alice-subject','@alice:x');
        CREATE TRIGGER stop_delete BEFORE DELETE ON to_device_messages
        BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(db.deactivate_account(alice, false, &[]).await.is_err());
    assert!(db.get_access_token("alice-token").await.unwrap().is_some());
    assert!(
        db.get_refresh_token("alice-refresh")
            .await
            .unwrap()
            .is_some()
    );
    assert!(db.get_device(alice, device).await.unwrap().is_some());
    assert!(
        db.get_email_password_credential("alice@test")
            .await
            .unwrap()
            .is_some()
    );
    assert!(!db.get_user(alice).await.unwrap().unwrap().is_deactivated);
    sqlx::query("DROP TRIGGER stop_delete")
        .execute(&mut conn)
        .await
        .unwrap();
    db.set_deactivated(alice, true).await.unwrap();
    assert!(db.get_user(alice).await.unwrap().unwrap().is_deactivated);
    assert!(db.get_password_credential(alice).await.unwrap().is_none());
    assert!(
        db.get_email_password_credential("alice@test")
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.get_access_token("alice-token").await.unwrap().is_none());
    assert!(
        db.get_refresh_token("alice-refresh")
            .await
            .unwrap()
            .is_none()
    );
    assert!(db.get_device(alice, device).await.unwrap().is_none());
    let address_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM user_threepids")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(address_count, 0);
    // A linked external identity is a sign-in route too: deactivation removes it.
    let identity_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM external_oidc_identities")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(identity_count, 0);
    assert_eq!(
        db.to_device_messages(alice, device_id!("OLD"), 0, i64::MAX, 10)
            .await
            .unwrap(),
        []
    );
    assert_eq!(
        db.to_device_messages(bob, device_id!("OLD"), 0, i64::MAX, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(db.get_access_token("bob-token").await.unwrap().is_some());
    db.set_deactivated(alice, false).await.unwrap();
    assert!(!db.get_user(alice).await.unwrap().unwrap().is_deactivated);
    assert!(db.get_password_credential(alice).await.unwrap().is_none());
}

#[tokio::test]
async fn each_erasure_keeps_its_event_position_and_timestamp() {
    let (_dir, url, db) = fixture().await;
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    for user in [alice, bob] {
        db.create_user(account(user)).await.unwrap();
    }
    db.deactivate_account(alice, true, &[]).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    let first: i64 =
        sqlx::query_scalar("UPDATE erased_users SET erased_ts = 55 RETURNING erased_ts")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(first, 55);
    sqlx::query(
        "INSERT INTO events
        (stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,received_ts)
        VALUES (12,'$msg','!r:x','m.room.message','@bob:x',1,1,'{}',1)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    db.deactivate_account(alice, true, &[]).await.unwrap();
    db.deactivate_account(bob, true, &[]).await.unwrap();
    db.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    let erased = reopened.erased_users().await.unwrap();
    assert_eq!(erased[0].ts, 55);
    let mut erased: Vec<_> = erased.into_iter().map(|e| (e.user_id, e.at)).collect();
    erased.sort();
    assert_eq!(
        erased,
        [
            (alice.to_owned(), 0),
            (alice.to_owned(), 12),
            (bob.to_owned(), 12)
        ]
    );
}
