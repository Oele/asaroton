//! Redactions that are stored before or after the event they redact.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::sqlite::SqliteStore;
use tempfile::tempdir;

#[path = "fixtures/waiting_redactions.rs"]
mod waiting_redactions;

#[tokio::test]
async fn an_event_and_its_redaction_meet_in_any_order() {
    let dir = tempdir().unwrap();
    let url = format!(
        "sqlite://{}",
        dir.path().join("redactions.sqlite").display()
    );
    waiting_redactions::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
