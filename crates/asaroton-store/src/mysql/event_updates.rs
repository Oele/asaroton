//! Redaction and countersigning preserve the first complete signed PDU.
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
    // The caller's copy may predate a concurrent countersignature.
    // Keep the durable signature container on the new visible form.
    let mut visible = redacted.raw().clone();
    if let Some(signatures) = canonical::from_str(&current)?.remove("signatures") {
        visible.insert("signatures".to_owned(), signatures);
    }
    sqlx::query("UPDATE events SET original_json=COALESCE(original_json,json), json=? WHERE id=?")
        .bind(canonical::to_string(&visible))
        .bind(pk)
        .execute(&mut **tx)
        .await?;
    for remove in [
        "DELETE FROM event_search WHERE event_pk=?",
        "DELETE FROM event_relations WHERE event_pk=?",
        "UPDATE room_memberships SET display_name=NULL, avatar_url=NULL WHERE event_pk=?",
    ] {
        sqlx::query(remove).bind(pk).execute(&mut **tx).await?;
    }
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

    /// Add or replace one server/key signature on the visible and original JSON.
    pub async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()> {
        let id = event_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let row: Option<(i64, String, Option<String>)> = sqlx::query_as(
            "SELECT id,json,original_json FROM events WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=? FOR UPDATE"
        ).bind(id).bind(id).fetch_optional(&mut *tx).await?;
        if let Some((pk, visible, original)) = row {
            let signed =
                |json: &str| with_event_signature(json, event_id, server, key_id, signature);
            let visible = signed(&visible)?;
            let original = original.as_deref().map(signed).transpose()?.flatten();
            if visible.is_some() || original.is_some() {
                sqlx::query("UPDATE events SET json=COALESCE(?,json),original_json=COALESCE(?,original_json) WHERE id=?")
                    .bind(visible).bind(original).bind(pk).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }
}
