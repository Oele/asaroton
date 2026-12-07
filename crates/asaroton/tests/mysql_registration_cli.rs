//! Exercise the real invitation CLI, redemption and a persistent classic session on Oracle MySQL.
#![cfg(feature = "mysql-pilot")]
#![allow(clippy::unwrap_used)]

use std::{path::Path, process::Command};

use asaroton_auth::{hash_password, verify_password};
use asaroton_service::account::registration_invitation_digest;
use asaroton_store::{
    Error, NewDeviceSession, NewUser, RefreshRotation, UserStore, mysql::MySqlStore,
};
use ruma::{UserId, device_id, user_id};
use sqlx::{Connection, MySqlConnection};

const PASSWORD: &str = "local registration fixture";

fn account(id: &UserId, hash: &str) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some(hash.to_owned()),
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

fn issue(config: &Path) -> String {
    let binary = std::env::var_os("ASAROTON_MYSQL_TEST_CLI")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_asaroton").into());
    let output = Command::new(binary)
        .arg("--config")
        .arg(config)
        .args(["registration-token", "--valid-for-seconds", "86400"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "registration-token failed with {}",
        output.status
    );
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    let token = stdout.strip_suffix('\n').unwrap();
    let random = token.strip_prefix("reg_").unwrap();
    assert!(random.len() == 40 && random.bytes().all(|c| c.is_ascii_alphanumeric()));
    let digest = registration_invitation_digest(token);
    assert!(!String::from_utf8_lossy(&output.stderr).contains(token));
    digest
}

async fn redeem(store: &dyn UserStore, peer: &dyn UserStore, spent: &str, spare: &str) {
    let hash = hash_password(PASSWORD).unwrap();
    let first = user_id!("@first:cli.test");
    let second = user_id!("@second:cli.test");
    let existing = user_id!("@existing:cli.test");
    store.create_user(account(existing, &hash)).await.unwrap();
    assert!(matches!(
        store
            .create_user_with_invitation(account(existing, &hash), spent)
            .await,
        Err(Error::AlreadyExists("user"))
    ));
    assert!(store.registration_invitation_valid(spent).await.unwrap());

    let (a, b) = tokio::join!(
        store.create_user_with_invitation(account(first, &hash), spent),
        peer.create_user_with_invitation(account(second, &hash), spent)
    );
    let winner = match (a.unwrap(), b.unwrap()) {
        (Some(user), None) | (None, Some(user)) => user.user_id,
        _ => panic!("a single invitation must create exactly one account"),
    };
    assert!(!store.registration_invitation_valid(spent).await.unwrap());
    assert!(store.registration_invitation_valid(spare).await.unwrap());
    let (phc, version) = store
        .get_password_credential(&winner)
        .await
        .unwrap()
        .unwrap();
    assert!(verify_password(&phc, PASSWORD));
    let device = device_id!("REGISTRATION");
    store
        .create_device_session_for_password(
            NewDeviceSession {
                user_id: &winner,
                device_id: device,
                display_name: Some("CLI registration fixture"),
                access_token: "local-access-before-refresh",
                access_expires_ts: None,
                refresh_token: Some("local-source-refresh"),
            },
            version,
        )
        .await
        .unwrap();
    let rotation = store
        .rotate_refresh_token(
            "local-source-refresh",
            "local-successor-access",
            "local-successor-refresh",
            86_400_000,
        )
        .await
        .unwrap();
    let RefreshRotation::Rotated(pair) = rotation else {
        panic!("refresh did not issue a successor")
    };
    assert_eq!(pair.user_id, winner);
    assert_eq!(pair.device_id, device);
    assert!(
        pair.access_token == "local-successor-access"
            && pair.refresh_token == "local-successor-refresh"
    );
    assert_eq!(
        store
            .rotate_refresh_token(
                "local-source-refresh",
                "local-retry-access",
                "local-retry-refresh",
                86_400_000
            )
            .await
            .unwrap(),
        RefreshRotation::Rotated(pair)
    );
}

async fn check(store: &dyn UserStore, raw: &mut MySqlConnection) {
    let (spare, count): (String, i64) = sqlx::query_as(
        "SELECT CONVERT(MIN(digest) USING utf8mb4), COUNT(*) FROM registration_invitations",
    )
    .fetch_one(&mut *raw)
    .await
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(spare.len(), 64);
    assert!(store.registration_invitation_valid(&spare).await.unwrap());
    assert_eq!(store.count_users().await.unwrap(), 2);
    let a = store.get_user(user_id!("@first:cli.test")).await.unwrap();
    let b = store.get_user(user_id!("@second:cli.test")).await.unwrap();
    let winner = match (a, b) {
        (Some(user), None) | (None, Some(user)) => user.user_id,
        _ => panic!("wrong number of redeemed accounts on reopen"),
    };
    let (hash, _) = store
        .get_password_credential(&winner)
        .await
        .unwrap()
        .unwrap();
    assert!(verify_password(&hash, PASSWORD));
    let device = device_id!("REGISTRATION");
    let entry = store
        .get_access_token("local-successor-access")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.user_id, winner);
    assert_eq!(entry.device_id.as_deref(), Some(device));
    assert_eq!(
        entry.refresh_token.as_deref(),
        Some("local-successor-refresh")
    );
    assert_eq!(store.list_devices(&winner).await.unwrap().len(), 1);
    assert!(
        store
            .get_access_token("local-retry-access")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_refresh_token("local-retry-refresh")
            .await
            .unwrap()
            .is_none()
    );
    let source = store
        .get_refresh_token("local-source-refresh")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        source.next_token.as_deref(),
        Some("local-successor-refresh")
    );
    assert_eq!(
        store
            .get_refresh_token("local-successor-refresh")
            .await
            .unwrap()
            .unwrap()
            .user_id,
        winner
    );
}

#[tokio::test]
#[ignore = "requires an isolated Oracle MySQL 8.4 CLI fixture"]
async fn invitation_cli_and_password_session_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (database, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut raw)
    .await
    .unwrap();
    match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_CLI").as_deref() {
        Ok("1") => assert_eq!(database, "asaroton_cli_registration_restored_test"),
        Err(std::env::VarError::NotPresent) => {
            assert_eq!(
                (database.as_str(), tables),
                ("asaroton_cli_registration_test", 0)
            );
            let dir = tempfile::tempdir().unwrap();
            let config = dir.path().join("asaroton.toml");
            std::fs::write(
                &config,
                format!(
                    "server_name = \"cli.test\"\ndatabase_url = {}\n",
                    toml::Value::String(url.clone())
                ),
            )
            .unwrap();
            let spent = issue(&config);
            let spare = issue(&config);
            assert_ne!(spent, spare);
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            redeem(&writer, &peer, &spent, &spare).await;
            writer.close().await;
            peer.close().await;
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_CLI value"),
    }
    let store = MySqlStore::connect(&url, 1).await.unwrap();
    check(&store, &mut raw).await;
    store.close().await;
    raw.close().await.unwrap();
}
