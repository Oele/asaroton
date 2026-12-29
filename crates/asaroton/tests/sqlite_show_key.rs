//! The CLI prints the signing identity in the SQLite database, and makes neither.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::SigningKey;
use asaroton_store::{KeyStore, LocalSigningKey, sqlite::SqliteStore};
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
async fn show_key_prints_the_stored_identity_and_makes_none() {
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
    assert!(!show(true).wait().unwrap().success());
    assert!(!dir.path().join("server.sqlite").exists());

    let store = SqliteStore::connect(&url).await.unwrap();
    assert!(!show(true).wait().unwrap().success());
    assert_eq!(store.local_signing_keys().await.unwrap(), []);

    let seed_b64 = "A".repeat(43);
    let key = SigningKey::from_base64_seed(&seed_b64, "first").unwrap();
    let stored = LocalSigningKey {
        key_id: "ed25519:first".try_into().unwrap(),
        seed_b64,
        created_ts: 1,
        expired_ts: None,
    };
    store.add_local_signing_key(stored.clone()).await.unwrap();
    let identity = format!("ed25519:first {}\n", key.public_key_base64());
    for explicit in [true, false] {
        assert_eq!(output(show(explicit)), identity);
    }
    assert_eq!(store.local_signing_keys().await.unwrap(), [stored]);
}
