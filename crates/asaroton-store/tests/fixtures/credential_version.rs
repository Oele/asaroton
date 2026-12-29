//! The credential version of an account goes up in the transaction that changes its credentials,
//! and what was approved with an earlier version makes no session: on every database alike.
use std::time::Duration;

use asaroton_store::{
    Error, NewDeviceSession, NewPassword, NewUser, OAUTH_ADMIN_SCOPE, SignOut, Store, now_ts,
};
use ruma::{DeviceId, UserId, device_id, user_id};

const ADDRESS: &str = "ann@mail.test";
const CLIENT: &str = "console";

fn ann() -> &'static UserId {
    user_id!("@ann:here.test")
}

fn desk() -> &'static DeviceId {
    device_id!("DESK")
}

/// Makes a session in one of the two ways of the sign-in pages.
async fn sign_in(db: &dyn Store, admin: bool, version: i64) -> Result<(), Error> {
    let session = NewDeviceSession {
        user_id: ann(),
        device_id: desk(),
        display_name: None,
        access_token: "access",
        access_expires_ts: None,
        refresh_token: Some("refresh"),
    };
    if admin {
        let trusted = [CLIENT.to_owned()];
        db.create_admin_oauth_device_session(session, CLIENT, OAUTH_ADMIN_SCOPE, version, &trusted)
            .await?;
    } else {
        db.create_oauth_device_session(session, CLIENT, "openid", version)
            .await?;
    }
    Ok(())
}

async fn version(db: &dyn Store) -> i64 {
    let user = db.get_user(ann()).await.unwrap().unwrap();
    user.credential_version
}

async fn no_session(db: &dyn Store, when: &str) {
    assert_eq!(db.get_device(ann(), desk()).await.unwrap(), None, "{when}");
    assert_eq!(db.get_access_token("access").await.unwrap(), None, "{when}");
    assert_eq!(
        db.get_refresh_token("refresh").await.unwrap(),
        None,
        "{when}"
    );
}

async fn recover_by_mail(db: &dyn Store) {
    let until = now_ts() + 60_000;
    assert!(db.put_email_reset(ADDRESS, "reset", until).await.unwrap());
    let claimed = db.claim_email_reset("reset", now_ts()).await.unwrap();
    assert_eq!(claimed.as_deref(), Some(ann()));
    let done = db
        .finish_email_reset(ann(), "reset", "recovered", now_ts(), &[])
        .await
        .unwrap();
    assert!(done.is_some());
}

/// `db` and `other` have connections of their own to one database, and `raw` runs a statement on a
/// third.
pub(crate) async fn check(
    db: &dyn Store,
    other: &dyn Store,
    mut raw: impl AsyncFnMut(&'static str),
) {
    db.create_user(NewUser {
        user_id: ann().to_owned(),
        password_hash: Some("first".into()),
        display_name: None,
        is_admin: true,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    let until = now_ts() + 60_000;
    let put = db.put_email_verification(ann(), ADDRESS, "verify", until);
    assert!(put.await.unwrap());
    let confirmed = db.confirm_email_address(ann(), ADDRESS, "verify", now_ts());
    assert!(confirmed.await.unwrap());

    let sign_out = async |keep: Option<&DeviceId>, hash: Option<&str>| {
        let how = SignOut {
            keep_device: keep.map(ToOwned::to_owned),
            new_password: hash.map(|hash| NewPassword {
                hash: hash.to_owned(),
                keep_token: None,
            }),
        };
        db.sign_out(ann(), &how, &[]).await.unwrap();
    };
    let device = [desk().to_owned()];
    for change in [
        "a new password",
        "a new password, and every other device signed out",
        "a reset by an administrator, with a sign-out",
        "a recovery by mail",
        "a sign-out of every device",
    ] {
        let before = version(db).await;
        match change {
            "a new password" => db.set_password_hash(ann(), Some("second")).await.unwrap(),
            "a new password, and every other device signed out" => {
                sign_out(Some(device_id!("PHONE")), Some("third")).await;
            }
            "a reset by an administrator, with a sign-out" => sign_out(None, Some("fourth")).await,
            "a recovery by mail" => recover_by_mail(db).await,
            _ => sign_out(None, None).await,
        }
        let after = version(other).await;
        assert!(after > before, "{change}");
        for admin in [false, true] {
            let refused = sign_in(other, admin, before).await;
            assert!(
                matches!(refused, Err(Error::StalePasswordCredential)),
                "{change}"
            );
            no_session(db, change).await;
            sign_in(other, admin, after).await.unwrap();
            let gone = db.delete_devices(ann(), &device, &[]).await.unwrap();
            assert_eq!(gone.devices, device, "{change}");
        }
    }
    // Signed out everywhere, with the password as it was.
    let credential = db.get_password_credential(ann()).await.unwrap();
    assert_eq!(
        credential,
        Some(("recovered".to_owned(), version(db).await))
    );

    // Whoever reads a new password reads its version with it.
    let start = version(db).await;
    let write = async {
        for n in 1..=20 {
            let hash = format!("password {n}");
            if n % 2 == 0 {
                db.set_password_hash(ann(), Some(&hash)).await.unwrap();
            } else {
                sign_out(None, Some(&hash)).await;
            }
        }
    };
    let read = async {
        loop {
            let read = other.get_password_credential(ann()).await.unwrap();
            let (hash, version) = read.unwrap();
            if version > start {
                assert_eq!(hash, format!("password {}", version - start));
            }
            if version == start + 20 {
                break;
            }
        }
    };
    tokio::join!(write, read);

    // The password was checked, and a change of it is under way when the session is made: that
    // waits for the change, and is refused.
    for admin in [false, true] {
        let checked = version(db).await;
        raw("BEGIN").await;
        raw(
            "UPDATE users SET password_hash='later', credential_version=credential_version+1
              WHERE user_id='@ann:here.test'",
        )
        .await;
        let session = sign_in(other, admin, checked);
        tokio::pin!(session);
        let waited = tokio::time::timeout(Duration::from_millis(200), &mut session).await;
        assert!(
            waited.is_err(),
            "it did not wait for the change: {waited:?}"
        );
        raw("COMMIT").await;
        assert!(matches!(session.await, Err(Error::StalePasswordCredential)));
        no_session(db, "after a change that was under way").await;
    }

    // Both at once, on a connection each. A session from before a sign-out goes with it, and
    // there is none after it.
    for round in 0..20 {
        let checked = version(db).await;
        let hash = (round % 2 == 0).then_some("both at once");
        let (session, ()) =
            tokio::join!(sign_in(other, round % 4 < 2, checked), sign_out(None, hash));
        assert!(
            matches!(session, Ok(()) | Err(Error::StalePasswordCredential)),
            "{session:?}"
        );
        no_session(db, "after a sign-out").await;
    }

    let before = version(db).await;
    db.deactivate_account(ann(), false, &[]).await.unwrap();
    assert!(version(other).await > before);
    let refused = sign_in(other, false, before).await;
    assert!(matches!(refused, Err(Error::AccountDeactivated)));
    let refused = sign_in(other, true, before).await;
    assert!(matches!(refused, Err(Error::AdminGrantDenied)));
    // Nor when the account is given back.
    db.set_deactivated(ann(), false).await.unwrap();
    for admin in [false, true] {
        let refused = sign_in(other, admin, before).await;
        assert!(matches!(refused, Err(Error::StalePasswordCredential)));
    }
    no_session(db, "after a deactivation").await;
}
