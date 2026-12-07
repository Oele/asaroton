//! Run the SQLite pilot's migration command on a real earlier schema, then recover the snapshot.
#![cfg(feature = "sqlite-pilot")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    NewUser, UserStore,
    sqlite::{MIGRATOR, SqliteStore},
};
use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
use std::{path::Path, process::Command};

fn checked(cmd: &mut Command) -> String {
    let result = cmd.output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

async fn history(db: &mut SqliteConnection) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success ORDER BY version")
        .fetch_all(db)
        .await
        .unwrap()
}

#[tokio::test]
async fn registration_token_command_issues_a_single_use_sqlite_invitation() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}",
        directory.path().join("accounts.sqlite").display()
    );
    let config = directory.path().join("server.toml");
    std::fs::write(
        &config,
        format!("server_name = \"example.test\"\ndatabase_url = \"{url}\"\n"),
    )
    .unwrap();
    let output = checked(
        Command::new(env!("CARGO_BIN_EXE_asaroton"))
            .env("RUST_LOG", "off")
            .arg("--config")
            .arg(config)
            .args(["registration-token", "--valid-for-seconds", "900"]),
    );
    let token = output.trim();
    assert!(token.starts_with("reg_"));
    let digest = asaroton_service::account::registration_invitation_digest(token);
    let db = SqliteStore::connect(&url).await.unwrap();
    let users: &dyn UserStore = &db;
    assert!(users.registration_invitation_valid(&digest).await.unwrap());
    let account = NewUser {
        user_id: ruma::user_id!("@invitee:example.test").to_owned(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    };
    assert!(
        users
            .create_user_with_invitation(account, &digest)
            .await
            .unwrap()
            .is_some()
    );
    assert!(!users.registration_invitation_valid(&digest).await.unwrap());
}

#[tokio::test]
async fn migrate_preserves_last_write_and_backup_recovers_previous_schema() {
    let directory = tempfile::tempdir().unwrap();
    let live_path = directory.path().join("live.sqlite");
    let archive_path = directory.path().join("archive.sqlite");
    let url = format!("sqlite://{}?mode=rw", live_path.display());
    let binary = env!("CARGO_BIN_EXE_asaroton");
    let versions =
        checked(Command::new(binary).args(["migration-versions", "--database", "sqlite"]));
    let expected: Vec<i64> = versions
        .trim()
        .split(',')
        .map(|n| n.parse().unwrap())
        .collect();
    let embedded: Vec<_> = MIGRATOR
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| m.version)
        .collect();
    assert_eq!(expected, embedded);
    assert!(expected.len() > 1);
    let last_event = "$last-before-migrate";
    let mut before = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&live_path)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    MIGRATOR.run_to(1, &mut before).await.unwrap();
    sqlx::query(
        "INSERT INTO events(stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,received_ts)
         VALUES(1,?,'!lab:example.test','m.room.message','@writer:example.test',1,1,'{}',1)",
    ).bind(last_event).execute(&mut before).await.unwrap();
    before.close().await.unwrap();

    let backup = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/sqlite-backup.py");
    checked(
        Command::new("python3")
            .arg("-I")
            .arg(backup)
            .arg(&live_path)
            .arg(&archive_path),
    );
    let config = directory.path().join("server.toml");
    std::fs::write(
        &config,
        format!("server_name = \"example.test\"\ndatabase_url = \"{url}\"\n"),
    )
    .unwrap();
    for _ in 0..2 {
        checked(
            Command::new(binary)
                .arg("--config")
                .arg(&config)
                .arg("migrate"),
        );
    }

    for (db, versions) in [(&live_path, expected), (&archive_path, vec![1])] {
        let mut connection = SqliteConnection::connect_with(
            &SqliteConnectOptions::new().filename(db).read_only(true),
        )
        .await
        .unwrap();
        assert_eq!(history(&mut connection).await, versions);
        let recovered: String =
            sqlx::query_scalar("SELECT event_id FROM events WHERE stream_ordering = 1")
                .fetch_one(&mut connection)
                .await
                .unwrap();
        assert_eq!(recovered, last_event);
        connection.close().await.unwrap();
    }
}
