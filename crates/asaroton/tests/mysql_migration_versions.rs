//! The pilot exposes its upgrade manifest before connecting to a homeserver database.
#![cfg(feature = "mysql-pilot")]
#![allow(clippy::unwrap_used)]

use std::process::Command;

#[test]
fn cli_lists_the_mysql_migrations_independently_of_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = |database: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_asaroton"));
        command
            .current_dir(dir.path())
            .env("ASAROTON_CONFIG", dir.path().join("missing.toml"))
            .arg("migration-versions");
        if let Some(database) = database {
            command.args(["--database", database]);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let mysql = asaroton_store::mysql::MIGRATOR
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| m.version.to_string())
        .collect::<Vec<_>>()
        .join(",");
    assert_ne!(mysql, "");
    assert_eq!(manifest(Some("mysql")), format!("{mysql}\n"));
    assert_eq!(manifest(None), manifest(Some("postgres")));
}
