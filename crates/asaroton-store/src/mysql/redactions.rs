//! Redactions that wait for the event they redact (see `crate::redactions`). The caller holds
//! the event stream's lock, so that of an event and its redaction the later one finds the other.

use ruma::{EventId, OwnedEventId};
use sqlx::{AssertSqlSafe, MySql, Transaction, types::Json};

use super::{event_updates::write_redacted, events::EVENT_COLUMNS, sticky::record_sticky, streams};
use crate::postgres::EventRow;
use crate::redactions::{
    Settled, WaitingReach, WaitingRow, can_be_filed, is_waited_for_already, judge,
};
use crate::{
    EventState, PersistEvent, PersistedEvent, RedactionRule, Result, SyncStream, parse_ids,
};

#[cfg(test)]
mod tests;

/// The last step of a write: apply the redactions that waited for the event, and the event
/// itself if it is a redaction. `pk` is the event's own key.
pub(super) async fn settle_event(
    tx: &mut Transaction<'_, MySql>,
    pk: i64,
    ev: &PersistEvent,
    redaction: Option<RedactionRule>,
    stored: &mut PersistedEvent,
) -> Result<()> {
    let own = stored.event_id.as_str().as_bytes();
    let waited_for: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM waiting_redactions
                         WHERE redacts_hash=UNHEX(SHA2(?,256)) AND redacts=?)",
    )
    .bind(own)
    .bind(own)
    .fetch_one(&mut **tx)
    .await?;
    if waited_for {
        let live = !ev.backfilled && !matches!(ev.state, EventState::Outlier);
        let settled = settle_target(tx, &stored.event_id, live).await?;
        stored.redacted = settled.redacted;
        stored.released = settled.released;
    }
    let (Some(rule), Some(target)) = (redaction, RedactionRule::target(ev)) else {
        return Ok(());
    };
    let mut done = Vec::new();
    if can_be_filed(target) {
        let bytes = target.as_str().as_bytes();
        let waiting: Vec<WaitingReach> = sqlx::query_as(
            "SELECT w.reach, CONVERT(r.room_id USING utf8mb4), CONVERT(e.sender USING utf8mb4)
               FROM waiting_redactions w
               JOIN events e ON e.id=w.event_pk JOIN rooms r ON r.id=e.room_pk
              WHERE w.redacts_hash=UNHEX(SHA2(?,256)) AND w.redacts=?",
        )
        .bind(bytes)
        .bind(bytes)
        .fetch_all(&mut **tx)
        .await?;
        if !is_waited_for_already(&ev.pdu, rule.reach, &waiting)? {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_pk,redacts,reach) VALUES (?,?,?)
                 ON DUPLICATE KEY UPDATE event_pk=waiting_redactions.event_pk",
            )
            .bind(pk)
            .bind(bytes)
            .bind(rule.reach.as_str())
            .execute(&mut **tx)
            .await?;
        }
        done = settle_target(tx, target, false).await?.done;
    }
    if rule.hold_back && !done.contains(&stored.event_id) {
        sqlx::query("UPDATE events SET soft_failed=TRUE WHERE id=?")
            .bind(pk)
            .execute(&mut **tx)
            .await?;
        stored.held_back = true;
    }
    Ok(())
}

/// Apply the redactions that came while these events, accepted now, were rejected.
pub(super) async fn settle_accepted(
    tx: &mut Transaction<'_, MySql>,
    event_ids: &[OwnedEventId],
) -> Result<()> {
    let waited_for: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT ids.id FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
           JOIN waiting_redactions w ON w.redacts_hash=UNHEX(SHA2(CAST(ids.id AS BINARY),256))
            AND w.redacts=CAST(ids.id AS BINARY)",
    )
    .bind(Json(event_ids))
    .fetch_all(&mut **tx)
    .await?;
    for id in parse_ids::<OwnedEventId>(waited_for) {
        settle_target(tx, &id, false).await?;
    }
    Ok(())
}

/// Judge the redactions that wait for `target`, if that is here. Those that were held back get
/// a place in the stream after it if it is `live`: clients are past the place they have.
async fn settle_target(
    tx: &mut Transaction<'_, MySql>,
    target: &EventId,
    live: bool,
) -> Result<Settled> {
    let mut settled = Settled::default();
    let bytes = target.as_str().as_bytes();
    let row: Option<EventRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.id=e.room_pk
         WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=?"
    )))
    .bind(bytes)
    .bind(bytes)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(settled);
    };
    let waiting: Vec<WaitingRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS}, w.reach FROM waiting_redactions w
         JOIN events e ON e.id=w.event_pk JOIN rooms r ON r.id=e.room_pk
         WHERE w.redacts_hash=UNHEX(SHA2(?,256)) AND w.redacts=?
         ORDER BY e.stream_ordering"
    )))
    .bind(bytes)
    .bind(bytes)
    .fetch_all(&mut **tx)
    .await?;
    let verdict = judge(row, waiting)?;
    if let Some(redacted) = &verdict.redacted {
        write_redacted(tx, target, redacted).await?;
    }
    for id in verdict.settled() {
        let id = id.as_str().as_bytes();
        sqlx::query(
            "DELETE w FROM waiting_redactions w JOIN events e ON e.id=w.event_pk
              WHERE e.event_hash=UNHEX(SHA2(?,256)) AND e.event_id=?",
        )
        .bind(id)
        .bind(id)
        .execute(&mut **tx)
        .await?;
    }
    settled.redacted = verdict.redacted;
    for redaction in verdict.done {
        if redaction.soft_failed {
            let id = redaction.event_id().as_str().as_bytes();
            let (pk, room): (i64, i64) = sqlx::query_as(
                "SELECT id,room_pk FROM events WHERE event_hash=UNHEX(SHA2(?,256)) AND event_id=?",
            )
            .bind(id)
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
            let mut position = redaction.stream_ordering;
            if live && position > 0 {
                position = streams::advance(tx, SyncStream::Events).await?;
                settled.released.push((redaction.pdu.clone(), position));
            }
            sqlx::query("UPDATE events SET soft_failed=FALSE, stream_ordering=? WHERE id=?")
                .bind(position)
                .bind(pk)
                .execute(&mut **tx)
                .await?;
            record_sticky(tx, pk, room, None, false).await?;
        }
        settled.done.push(redaction.event_id().to_owned());
    }
    Ok(settled)
}
