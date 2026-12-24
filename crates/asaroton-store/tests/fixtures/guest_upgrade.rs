//! A guest becomes an ordinary user (tracker #487).
use asaroton_store::{Error, NewDeviceSession, NewUser, RegistrationEmail, Store};
use ruma::{UserId, device_id, user_id};

const DIGEST: &str = "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8";

fn account(user: &UserId, is_guest: bool) -> NewUser {
    NewUser {
        user_id: user.to_owned(),
        password_hash: (!is_guest).then(|| "hers".to_owned()),
        display_name: Some("Shown".to_owned()),
        is_admin: false,
        is_guest,
        appservice_id: None,
    }
}

pub(crate) async fn check(store: &dyn Store) {
    let (guest, gone) = (user_id!("@17:example.org"), user_id!("@18:example.org"));
    let ann = user_id!("@ann:example.org");
    for (user, is_guest) in [(guest, true), (gone, true), (ann, false)] {
        store.create_user(account(user, is_guest)).await.unwrap();
    }
    store.set_deactivated(gone, true).await.unwrap();
    store
        .create_device_session(NewDeviceSession {
            user_id: guest,
            device_id: device_id!("KIOSK"),
            display_name: None,
            access_token: "guest's",
            access_expires_ts: None,
            refresh_token: None,
        })
        .await
        .unwrap();
    let lifetime = 60_000;
    store
        .issue_registration_invitation(DIGEST, lifetime)
        .await
        .unwrap();
    let terms = Some(("2", "https://example.org/terms"));
    let email = Some(RegistrationEmail::VerifiedAddress("guest@example.org"));

    // Only a guest who may log in, and only with an invitation that is good.
    for user in [ann, gone, user_id!("@nobody:example.org")] {
        let refused = store
            .upgrade_guest(user, "new", Some(DIGEST), terms, email)
            .await;
        assert!(matches!(refused, Err(Error::AlreadyExists(_))), "{user}");
    }
    let unknown = "0".repeat(64);
    let refused = store
        .upgrade_guest(guest, "new", Some(&unknown), terms, email)
        .await;
    assert_eq!(refused.unwrap(), None);
    assert!(store.get_user(guest).await.unwrap().unwrap().is_guest);
    assert_eq!(store.get_password_credential(guest).await.unwrap(), None);
    assert_eq!(store.registered_terms(guest).await.unwrap(), None);
    let hers = store.get_password_credential(ann).await.unwrap();
    assert_eq!(hers, Some(("hers".to_owned(), 0)));

    let before = store.get_user(guest).await.unwrap().unwrap();
    let upgraded = store
        .upgrade_guest(guest, "new", Some(DIGEST), terms, email)
        .await
        .unwrap()
        .unwrap();
    assert!(before.is_guest && !upgraded.is_guest);
    assert_eq!(before.display_name, upgraded.display_name);
    assert_eq!(before.created_ts, upgraded.created_ts);
    assert_eq!(store.get_user(guest).await.unwrap(), Some(upgraded));
    let credential = store.get_password_credential(guest).await.unwrap();
    assert_eq!(credential, Some(("new".to_owned(), 1)));
    let (accepted, _) = store.registered_terms(guest).await.unwrap().unwrap();
    assert_eq!(accepted, "2");
    let owner = store
        .get_email_password_credential("guest@example.org")
        .await
        .unwrap();
    assert_eq!(owner, Some((guest.to_owned(), "new".to_owned(), 1)));
    assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
    let kept = store.get_access_token("guest's").await.unwrap().unwrap();
    assert_eq!(kept.user_id, guest);

    // Once.
    let again = store.upgrade_guest(guest, "newer", None, None, None).await;
    assert!(matches!(again, Err(Error::AlreadyExists(_))));
    let credential = store.get_password_credential(guest).await.unwrap();
    assert_eq!(credential, Some(("new".to_owned(), 1)));

    // Without any evidence, on a server that asks for none.
    let other = user_id!("@19:example.org");
    store.create_user(account(other, true)).await.unwrap();
    let upgraded = store.upgrade_guest(other, "new", None, None, None).await;
    assert!(!upgraded.unwrap().unwrap().is_guest);
}
