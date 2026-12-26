//! Changes to events already stored at a stream position.

use asaroton_core::{Pdu, canonical};
use ruma::EventId;
use sqlx::SqliteConnection;

use super::SqliteStore;
use crate::{Result, StateGroupId, types::with_event_signature};

/// Replace an event by its redacted form.
pub(super) async fn write_redacted(
    conn: &mut SqliteConnection,
    event_id: &EventId,
    redacted: &Pdu,
) -> Result<()> {
    let current: Option<String> = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
        .bind(event_id.as_str())
        .fetch_optional(&mut *conn)
        .await?;
    let mut thread = crate::redactions::ThreadSearch::new(current.as_deref().unwrap_or_default());
    while let Some(id) = thread.next() {
        let found = sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = ?")
            .bind(id.as_str())
            .fetch_optional(&mut *conn)
            .await?;
        thread.follow(found);
    }
    // The SQLite relation index excludes rows with an original_json. Setting that and
    // replacing the visible JSON removes the relation in the same write.
    sqlx::query(
        "UPDATE events SET original_json = COALESCE(original_json, ?), json = ?
         WHERE event_id = ?",
    )
    .bind(thread.kept())
    .bind(canonical::to_string(redacted.raw()))
    .bind(event_id.as_str())
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM event_media WHERE event_id = ?")
        .bind(event_id.as_str())
        .execute(&mut *conn)
        .await?;
    // The event that this one redacted holds a copy of it.
    for target in crate::redactions::named_targets(current.as_deref().unwrap_or_default()) {
        let json: Option<String> = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
            .bind(&target)
            .fetch_optional(&mut *conn)
            .await?;
        if let Some(json) =
            json.and_then(|json| crate::redactions::with_redacted_redaction(&json, redacted))
        {
            sqlx::query("UPDATE events SET json = ? WHERE event_id = ?")
                .bind(json)
                .bind(&target)
                .execute(&mut *conn)
                .await?;
        }
    }
    // What was sent with a delay is kept there for some days, for its sender.
    sqlx::query(
        "UPDATE delayed_events SET content = '{}'
          WHERE delay_id = (SELECT delay_id FROM event_delay_ids WHERE event_id = ?)",
    )
    .bind(event_id.as_str())
    .execute(&mut *conn)
    .await?;
    // Lists of members show the name and the picture from here.
    if let Some(user) = redacted.state_key() {
        sqlx::query(
            "UPDATE room_memberships SET display_name = NULL, avatar_url = NULL
              WHERE room_id = ? AND user_id = ? AND event_id = ?",
        )
        .bind(redacted.room_id().as_str())
        .bind(user)
        .bind(event_id.as_str())
        .execute(conn)
        .await?;
    }
    Ok(())
}

impl SqliteStore {
    pub async fn redact_event(&self, event_id: &EventId, redacted: &Pdu) -> Result<()> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        write_redacted(&mut tx, event_id, redacted).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()> {
        // Acquire the writer before reading so independent signers keep each other's keys.
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let json: Option<String> = sqlx::query_scalar("SELECT json FROM events WHERE event_id = ?")
            .bind(event_id.as_str())
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(json) = json
            && let Some(json) = with_event_signature(&json, event_id, server, key_id, signature)?
        {
            sqlx::query("UPDATE events SET json = ? WHERE event_id = ?")
                .bind(json)
                .bind(event_id.as_str())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn de_outlier(&self, event_id: &EventId, state_group: StateGroupId) -> Result<()> {
        sqlx::query("UPDATE events SET outlier = 0, state_group = ? WHERE event_id = ?")
            .bind(state_group)
            .bind(event_id.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }
}
