//! The devices of an account come in one read with the app that each was let in for, and with
//! which of them is the dehydrated one: on every database alike.
use asaroton_store::{NewDeviceSession, NewUser, Store};
use ruma::{DeviceId, UserId, device_id, user_id};
use serde_json::json;

fn ann() -> &'static UserId {
    user_id!("@ann:here.test")
}

/// The devices of a user by ID, with the app and whether it is the dehydrated one.
async fn devices(db: &dyn Store, user: &UserId) -> Vec<(String, Option<String>, bool)> {
    let mut found = db.oauth_devices(user).await.unwrap();
    let mut listed = db.list_devices(user).await.unwrap();
    found.sort_by(|a, b| a.device.device_id.cmp(&b.device.device_id));
    listed.sort_by(|a, b| a.device_id.cmp(&b.device_id));
    assert!(found.iter().map(|d| &d.device).eq(&listed));
    found
        .into_iter()
        .map(|d| (d.device.device_id.into(), d.client_id, d.dehydrated))
        .collect()
}

fn row(device: &str, app: Option<&str>, dehydrated: bool) -> (String, Option<String>, bool) {
    (device.to_owned(), app.map(str::to_owned), dehydrated)
}

/// Ann signs in, and gets the tokens `access` and `refresh`.
async fn sign_in(
    db: &dyn Store,
    device: &DeviceId,
    app: Option<&str>,
    access: &str,
    refresh: &str,
) {
    let session = NewDeviceSession {
        user_id: ann(),
        device_id: device,
        display_name: None,
        access_token: access,
        access_expires_ts: None,
        refresh_token: Some(refresh),
    };
    match app {
        Some(app) => db.create_oauth_device_session(session, app, "openid", 0),
        None => db.create_device_session(session),
    }
    .await
    .unwrap();
}

/// Leaves a device for Ann, in place of the one that was there.
async fn dehydrate(db: &dyn Store, user: &UserId, device: &DeviceId) {
    let data = json!({"algorithm": "org.example.fixture"});
    db.create_device(user, device, None).await.unwrap();
    db.set_dehydrated_device(user, device, &data).await.unwrap();
}

pub(crate) async fn check(db: &dyn Store) {
    let bob = user_id!("@bob:here.test");
    let (phone, kept, next) = (device_id!("PHONE"), device_id!("KEPT"), device_id!("NEXT"));
    for user in [ann(), bob] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
        assert_eq!(devices(db, user).await, []);
    }
    sign_in(db, phone, None, "a", "b").await;
    sign_in(db, device_id!("DESK"), Some("console"), "c", "d").await;
    dehydrate(db, ann(), kept).await;
    // Another user has one with the ID of an ordinary device of hers, and that has her tokens.
    dehydrate(db, bob, phone).await;

    let desk = row("DESK", Some("console"), false);
    let ordinary = row("PHONE", None, false);
    assert_eq!(
        devices(db, ann()).await,
        [desk.clone(), row("KEPT", None, true), ordinary.clone()]
    );
    assert_eq!(devices(db, bob).await, [row("PHONE", None, true)]);

    // Another takes its place.
    dehydrate(db, ann(), next).await;
    db.delete_devices(ann(), &[kept.to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(
        devices(db, ann()).await,
        [desk.clone(), row("NEXT", None, true), ordinary.clone()]
    );

    // Who signs in with its ID has a session as any other: until the device is gone, whichever
    // of the tokens is left.
    for app in [None, Some("console")] {
        sign_in(db, next, app, "e", "f").await;
        let signed_in = [desk.clone(), row("NEXT", app, false), ordinary.clone()];
        assert_eq!(devices(db, ann()).await, signed_in);
        db.delete_access_token("e").await.unwrap();
        assert_eq!(devices(db, ann()).await, signed_in);
    }
    let left = db.dehydrated_device(ann()).await.unwrap();
    assert_eq!(left.map(|(device, _)| device).as_deref(), Some(next));
    db.delete_devices(ann(), &[next.to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(devices(db, ann()).await, [desk, ordinary]);
}
