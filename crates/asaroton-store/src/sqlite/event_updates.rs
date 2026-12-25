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
    // The SQLite relation index excludes rows with an original_json. Saving the
    // original and replacing the visible JSON removes the relation in the same write.
    sqlx::query(
        "UPDATE events SET original_json = COALESCE(original_json, json), json = ?
         WHERE event_id = ?",
    )
    .bind(canonical::to_string(redacted.raw()))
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
        let row: Option<(String, Option<String>)> =
            sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = ?")
                .bind(event_id.as_str())
                .fetch_optional(&mut *tx)
                .await?;
        if let Some((json, original)) = row {
            let signed =
                |json: &str| with_event_signature(json, event_id, server, key_id, signature);
            let json = signed(&json)?;
            let original = original.as_deref().map(signed).transpose()?.flatten();
            if json.is_some() || original.is_some() {
                sqlx::query(
                    "UPDATE events SET json = COALESCE(?, json), original_json = COALESCE(?, original_json)
                     WHERE event_id = ?",
                )
                .bind(json)
                .bind(original)
                .bind(event_id.as_str())
                .execute(&mut *tx)
                .await?;
            }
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
