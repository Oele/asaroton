//! The CLI's signing identity survives reopening the pilot database.
#![cfg(feature = "sqlite-pilot")]
#![allow(clippy::unwrap_used)]

use asaroton_core::SigningKey;
use asaroton_store::{KeyStore, sqlite::SqliteStore};
use std::process::{Child, Command, Stdio};

fn output(child: Child) -> String {
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[tokio::test]
async fn show_key_prints_the_same_stored_identity_across_processes() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("server.sqlite").display());
    let config = dir.path().join("server.toml");
    std::fs::write(
        &config,
        format!("server_name = \"example.test\"\ndatabase_url = \"{url}\"\n"),
    )
    .unwrap();

    let show = |explicit: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_asaroton"));
        if explicit {
            cmd.env("ASAROTON_CONFIG", dir.path().join("missing.toml"))
                .arg("--config")
                .arg(&config);
        } else {
            cmd.env("ASAROTON_CONFIG", &config);
        }
        cmd.env("RUST_LOG", "off")
            .arg("show-key")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let first = show(true);
    let second = show(false);
    let first = output(first);
    assert_eq!(output(second), first);
    assert_eq!(output(show(false)), first);

    let store = SqliteStore::connect(&url).await.unwrap();
    let keys = store.local_signing_keys().await.unwrap();
    assert_eq!(keys.len(), 1);
    let stored = &keys[0];
    assert!(stored.expired_ts.is_none());
    let version = stored.key_id.as_str().strip_prefix("ed25519:").unwrap();
    let key = SigningKey::from_base64_seed(&stored.seed_b64, version).unwrap();
    assert_eq!(
        first,
        format!("{} {}\n", stored.key_id, key.public_key_base64())
    );
}
