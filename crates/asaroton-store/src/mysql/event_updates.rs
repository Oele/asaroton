//! Redaction and countersigning of stored events.
use asaroton_core::{Pdu, canonical};
use ruma::EventId;
use sqlx::{MySql, Transaction};

use super::{MySqlStore, streams};
use crate::{Error, Result, SyncStream, types::with_event_signature};

/// Replace the client-visible event and remove what the indexes and the list of members have of
/// it. The caller holds the event stream's lock.
pub(super) async fn write_redacted(
    tx: &mut Transaction<'_, MySql>,
    event_id: &EventId,
    redacted: &Pdu,
) -> Result<()> {
    let id = event_id.as_str().as_bytes();
    let row: Option<(i64, Vec<u8>, String)> = sqlx::query_as(
        "SELECT e.id,r.room_id,e.json FROM events e JOIN rooms r ON r.id=e.room_pk
         WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=? FOR UPDATE",
    )
    .bind(id)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((pk, room, current)) = row else {
        return Ok(());
    };
    if redacted.event_id() != event_id || room != redacted.room_id().as_str().as_bytes() {
        return Err(Error::Refused(
            "redaction does not match stored event and room".into(),
        ));
    }
    let mut thread = crate::redactions::ThreadSearch::new(&current);
    while let Some(id) = thread.next() {
        let id = id.as_str().as_bytes();
        let found = sqlx::query_as(
            "SELECT json,original_json FROM events WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=?",
        )
        .bind(id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?;
        thread.follow(found);
    }
    // The caller's copy may predate a concurrent countersignature.
    // Keep the durable signature container on the new visible form.
    let mut visible = redacted.raw().clone();
    if let Some(signatures) = canonical::from_stored(&current)?.remove("signatures") {
        visible.insert("signatures".to_owned(), signatures);
    }
    sqlx::query("UPDATE events SET original_json=COALESCE(original_json,?), json=? WHERE id=?")
        .bind(thread.kept())
        .bind(canonical::to_string(&visible))
        .bind(pk)
        .execute(&mut **tx)
        .await?;
    for remove in [
        "DELETE FROM event_search WHERE event_pk=?",
        "DELETE FROM event_relations WHERE event_pk=?",
        "DELETE FROM event_media WHERE event_pk=?",
        "UPDATE room_memberships SET display_name=NULL, avatar_url=NULL WHERE event_pk=?",
    ] {
        sqlx::query(remove).bind(pk).execute(&mut **tx).await?;
    }
    // The event that this one redacted holds a copy of it.
    for target in crate::redactions::named_targets(&current) {
        let held: Option<(i64, String)> = sqlx::query_as(
            "SELECT id,json FROM events WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=? FOR UPDATE",
        )
        .bind(target.as_bytes())
        .bind(target.as_bytes())
        .fetch_optional(&mut **tx)
        .await?;
        let Some((target, json)) = held else { continue };
        if let Some(json) = crate::redactions::with_redacted_redaction(&json, redacted) {
            sqlx::query("UPDATE events SET json=? WHERE id=?")
                .bind(json)
                .bind(target)
                .execute(&mut **tx)
                .await?;
        }
    }
    // What was sent with a delay is kept there for some days, for its sender.
    sqlx::query(
        "UPDATE delayed_events d JOIN event_delay_ids s
           ON d.delay_hash=UNHEX(SHA2(s.delay_id,256)) AND d.delay_id=s.delay_id
         SET d.content='{}' WHERE s.event_hash=UNHEX(SHA2(?,256)) AND s.event_id=?",
    )
    .bind(id)
    .bind(id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl MySqlStore {
    pub async fn redact_event(&self, event_id: &EventId, redacted: &Pdu) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        write_redacted(&mut tx, event_id, redacted).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Add or replace one server/key signature.
    pub async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()> {
        let id = event_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let row: Option<(i64, String)> = sqlx::query_as(
            "SELECT id,json FROM events WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=? FOR UPDATE",
        )
        .bind(id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((pk, json)) = row
            && let Some(json) = with_event_signature(&json, event_id, server, key_id, signature)?
        {
            sqlx::query("UPDATE events SET json=? WHERE id=?")
                .bind(json)
                .bind(pk)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}
