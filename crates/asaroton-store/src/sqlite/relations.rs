//! Relation rows used to bundle edits, annotations and threads with their targets.

use std::collections::HashMap;

use ruma::{EventId, OwnedEventId, OwnedUserId};
use sqlx::{Row, types::Json};

use super::SqliteStore;
use crate::{Error, RelationRow, Result};

impl SqliteStore {
    /// Relations pointing at one event, oldest stream position first.
    pub async fn relation_summary(&self, event_id: &EventId) -> Result<Vec<RelationRow>> {
        Ok(self
            .relation_summaries(&[event_id.to_owned()])
            .await?
            .remove(event_id)
            .unwrap_or_default())
    }

    /// Group each matching relation under its target, preserving stream order.
    pub async fn relation_summaries(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, Vec<RelationRow>>> {
        let mut summaries: HashMap<_, Vec<_>> = HashMap::new();
        if event_ids.is_empty() {
            return Ok(summaries);
        }
        let rows = sqlx::query(
            "SELECT relation_target, event_id, relation_type, event_type, sender, origin_server_ts, stream_ordering
             FROM events WHERE relation_target IN (SELECT value FROM json_each(?))
               AND relation_type IS NOT NULL AND original_json IS NULL AND NOT rejected AND NOT soft_failed
             ORDER BY stream_ordering",
        )
        .bind(Json(event_ids))
        .fetch_all(&self.pool)
        .await?;
        let bad_id = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
        for row in rows {
            let target = OwnedEventId::try_from(row.try_get::<String, _>("relation_target")?)
                .map_err(bad_id)?;
            summaries.entry(target).or_default().push(RelationRow {
                event_id: OwnedEventId::try_from(row.try_get::<String, _>("event_id")?)
                    .map_err(bad_id)?,
                rel_type: row.try_get("relation_type")?,
                event_type: row.try_get("event_type")?,
                sender: OwnedUserId::try_from(row.try_get::<String, _>("sender")?)
                    .map_err(bad_id)?,
                origin_server_ts: row.try_get("origin_server_ts")?,
                stream_ordering: row.try_get("stream_ordering")?,
            });
        }
        Ok(summaries)
    }
}
