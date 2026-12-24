//! Redactions that wait for the event they redact (see `crate::redactions`).

use ruma::{EventId, OwnedEventId};
use sqlx::{AssertSqlSafe, SqliteConnection, types::Json};

use super::{event_updates::write_redacted, sticky::record_sticky, streams};
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::redactions::{Settled, Verdict, WaitingRow, can_be_filed, judge};
use crate::{
    EventState, PersistEvent, PersistedEvent, RedactionRule, Result, SyncStream, parse_ids,
};

/// The last step of a write: apply the redactions that waited for the event, and the event
/// itself if it is a redaction.
pub(super) async fn settle_event(
    conn: &mut SqliteConnection,
    ev: &PersistEvent,
    redaction: Option<RedactionRule>,
    stored: &mut PersistedEvent,
) -> Result<()> {
    let live = !ev.backfilled && !matches!(ev.state, EventState::Outlier);
    let settled = settle_target(conn, &stored.event_id, live).await?;
    stored.redacted = settled.redacted;
    stored.released = settled.released;
    let (Some(rule), Some(target)) = (redaction, RedactionRule::target(ev)) else {
        return Ok(());
    };
    let mut done = Vec::new();
    if can_be_filed(target) {
        sqlx::query(
            "INSERT INTO waiting_redactions (event_id, redacts, reach) VALUES (?, ?, ?)
             ON CONFLICT (event_id) DO NOTHING",
        )
        .bind(stored.event_id.as_str())
        .bind(target.as_str())
        .bind(rule.reach.as_str())
        .execute(&mut *conn)
        .await?;
        done = settle_target(conn, target, false).await?.done;
    }
    if rule.hold_back && !done.contains(&stored.event_id) {
        sqlx::query("UPDATE events SET soft_failed = 1 WHERE event_id = ?")
            .bind(stored.event_id.as_str())
            .execute(conn)
            .await?;
        stored.held_back = true;
    }
    Ok(())
}

/// Apply the redactions that came while these events, accepted now, were rejected.
pub(super) async fn settle_accepted(
    conn: &mut SqliteConnection,
    event_ids: &[OwnedEventId],
) -> Result<()> {
    let waited_for = sqlx::query_scalar(
        "SELECT DISTINCT redacts FROM waiting_redactions
          WHERE redacts IN (SELECT value FROM json_each(?))",
    )
    .bind(Json(event_ids))
    .fetch_all(&mut *conn)
    .await?;
    for id in parse_ids::<OwnedEventId>(waited_for) {
        settle_target(conn, &id, false).await?;
    }
    Ok(())
}

/// Judge the redactions that wait for `target`, if that is here. Those that were held back get
/// a place in the stream after it if it is `live`: clients are past the place they have.
async fn settle_target(
    conn: &mut SqliteConnection,
    target: &EventId,
    live: bool,
) -> Result<Settled> {
    let mut settled = Settled::default();
    let waiting: Vec<WaitingRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS}, w.reach FROM waiting_redactions w
           JOIN events e ON e.event_id = w.event_id JOIN rooms r ON r.room_id = e.room_id
          WHERE w.redacts = ? ORDER BY e.stream_ordering"
    )))
    .bind(target.as_str())
    .fetch_all(&mut *conn)
    .await?;
    if waiting.is_empty() {
        return Ok(settled);
    }
    let row: Option<EventRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM events e JOIN rooms r ON r.room_id = e.room_id
          WHERE e.event_id = ?"
    )))
    .bind(target.as_str())
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(settled);
    };
    let Verdict { redacted, done } = judge(row, waiting)?;
    if let Some(redacted) = &redacted {
        write_redacted(conn, target, redacted).await?;
    }
    settled.redacted = redacted;
    for redaction in done {
        let id = redaction.event_id();
        sqlx::query("DELETE FROM waiting_redactions WHERE event_id = ?")
            .bind(id.as_str())
            .execute(&mut *conn)
            .await?;
        if redaction.soft_failed {
            let mut position = redaction.stream_ordering;
            if live && position > 0 {
                position = streams::advance(conn, SyncStream::Events).await?;
                settled.released.push((redaction.pdu.clone(), position));
            }
            sqlx::query(
                "UPDATE events SET soft_failed = 0, stream_ordering = ? WHERE event_id = ?",
            )
            .bind(position)
            .bind(id.as_str())
            .execute(&mut *conn)
            .await?;
            record_sticky(conn, &redaction.pdu, position, redaction.received_ts, false).await?;
        }
        settled.done.push(id.to_owned());
    }
    Ok(settled)
}
