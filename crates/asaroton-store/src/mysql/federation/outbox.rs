use ruma::{EventId, OwnedEventId, OwnedServerName, ServerName};
use serde_json::Value;
use sqlx::{AssertSqlSafe, MySqlConnection, types::Json};

use super::{MySqlStore, lock_server};
use crate::mysql::json_text;
use crate::{Error, FederationStore, OutboxItem, OutboxKind, QueuedEvent, Result, Ts, now_ts};

/// A typing update supersedes the same room and user. A single-user presence
/// update can supersede another single-user update, but never a multi-user batch.
fn replacement_key(edu: &Value) -> Result<Option<Vec<u8>>> {
    let Some(kind) = edu.get("edu_type").and_then(Value::as_str) else {
        return Ok(None);
    };
    let subject = match kind {
        "m.typing" => edu
            .pointer("/content/room_id")
            .and_then(Value::as_str)
            .zip(edu.pointer("/content/user_id").and_then(Value::as_str))
            .map(|(room, user)| vec![kind, room, user]),
        "m.presence" => edu
            .pointer("/content/push")
            .and_then(Value::as_array)
            .and_then(|entries| {
                let [entry] = entries.as_slice() else {
                    return None;
                };
                Some(vec![kind, entry.get("user_id")?.as_str()?])
            }),
        _ => None,
    };
    Ok(subject
        .map(|parts| serde_json::to_vec(&parts))
        .transpose()?)
}

#[derive(Clone, Copy)]
pub(super) enum Payload<'a> {
    Pdu(&'a EventId),
    Edu(&'a Value),
}

pub(super) async fn insert(
    conn: &mut MySqlConnection,
    destination: i64,
    payload: Payload<'_>,
    subject: Option<&[u8]>,
    now: Ts,
) -> Result<()> {
    let (event, edu, edu_type) = match payload {
        Payload::Pdu(event) => (Some(event.as_str().as_bytes()), None, None),
        Payload::Edu(edu) => (
            None,
            Some(Json(edu)),
            edu.get("edu_type")
                .and_then(Value::as_str)
                .map(str::as_bytes),
        ),
    };
    // Give every update a fresh ID. A delayed ACK of an older transaction
    // cannot delete the replacement that still needs to be delivered.
    sqlx::query(
        "INSERT INTO federation_outbox
        (destination_pk,event_id,edu_json,edu_type,replacement_key,created_ts) VALUES (?,?,?,?,?,?)",
    )
    .bind(destination)
    .bind(event)
    .bind(edu)
    .bind(edu_type)
    .bind(subject)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn enqueue(
    store: &MySqlStore,
    destinations: &[OwnedServerName],
    payload: Payload<'_>,
) -> Result<()> {
    if destinations.is_empty() {
        return Ok(());
    }
    let subject = match payload {
        Payload::Pdu(_) => None,
        Payload::Edu(edu) => replacement_key(edu)?,
    };
    // Lock overlapping fan-outs in the same order. No snapshot read occurs
    // before acquiring all their locks, so each replacement sees the last commit.
    let mut names: Vec<_> = destinations.iter().collect();
    names.sort_unstable();
    let mut tx = store.pool.begin().await?;
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        ids.push(lock_server(&mut tx, name).await?);
    }
    let now = now_ts();
    for destination in ids {
        if let Some(subject) = &subject {
            let old: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM federation_outbox WHERE destination_pk=?
                 AND replacement_hash=UNHEX(SHA2(?,256)) AND replacement_key=?",
            )
            .bind(destination)
            .bind(subject)
            .bind(subject)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(old) = old {
                sqlx::query("DELETE FROM federation_outbox WHERE id=?")
                    .bind(old)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        insert(&mut tx, destination, payload, subject.as_deref(), now).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct QueueRow {
    id: i64,
    event_id: Option<String>,
    edu_json: Option<String>,
    created_ts: i64,
    json: Option<String>,
    room_id: Option<String>,
    stream_ordering: Option<i64>,
}

pub(super) async fn read(
    store: &MySqlStore,
    name: &ServerName,
    max_pdus: usize,
    max_edus: usize,
    first_edu_types: &[&str],
) -> Result<Vec<OutboxItem>> {
    let name_bytes = name.as_str().as_bytes();
    let rows = sqlx::query_as::<_, QueueRow>(
        "WITH dest AS (
            SELECT id FROM federation_destinations WHERE destination_hash=UNHEX(SHA2(?,256)) AND destination=?
         ), pdus AS (
            SELECT o.id, o.event_id, o.edu_json, o.created_ts,
                   0 AS kind_order, 0 AS priority FROM federation_outbox o JOIN dest ON dest.id=o.destination_pk
            WHERE o.is_edu=0 ORDER BY o.id LIMIT ?
         ), edus AS (
            SELECT o.id, o.event_id, o.edu_json, o.created_ts,
                   1 AS kind_order, CASE WHEN JSON_CONTAINS(CONVERT(? USING utf8mb4),
                       JSON_QUOTE(CONVERT(o.edu_type USING utf8mb4))) THEN 0 ELSE 1 END AS priority
            FROM federation_outbox o JOIN dest ON dest.id=o.destination_pk
            WHERE o.is_edu=1 ORDER BY priority,o.id LIMIT ?
         ) SELECT q.id, CONVERT(q.event_id USING utf8mb4) AS event_id, q.edu_json, q.created_ts,
                  e.json, CONVERT(r.room_id USING utf8mb4) AS room_id, e.stream_ordering
           FROM (SELECT * FROM pdus UNION ALL SELECT * FROM edus) q
           LEFT JOIN events e ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id
           LEFT JOIN rooms r ON r.id=e.room_pk
           ORDER BY q.kind_order,q.priority,q.id",
    )
    .bind(name_bytes)
    .bind(name_bytes)
    .bind(i64::try_from(max_pdus).unwrap_or(i64::MAX))
    .bind(Json(first_edu_types))
    .bind(i64::try_from(max_edus).unwrap_or(i64::MAX))
    .fetch_all(&store.pool)
    .await?;
    rows.into_iter()
        .map(|row| {
            let kind = match (row.event_id, row.edu_json) {
                (Some(id), None) => OutboxKind::Pdu(
                    OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?,
                ),
                // Null when it cannot be read: the sender leaves it out, and goes on.
                (None, Some(edu)) => {
                    OutboxKind::Edu(serde_json::from_str(&edu).unwrap_or_default())
                }
                _ => return Err(Error::Corrupt("invalid federation outbox payload".into())),
            };
            Ok(OutboxItem {
                id: row.id,
                destination: name.to_owned(),
                kind,
                event: QueuedEvent::read(row.json, row.room_id, row.stream_ordering),
                created_ts: row.created_ts,
            })
        })
        .collect()
}

pub(super) async fn prune(store: &MySqlStore, failing_since: Ts) -> Result<u64> {
    // Read without locks, as ranking the queue takes a while and reads every destination. What
    // is found goes by its own key after that; an enqueue in between is not among it.
    let user = json_text("q.edu_json", "$.content.user_id");
    // Of a kept event. One without it, or of which it cannot be read, is on its own and stays.
    let room = json_text("q.edu_json", "$.content.room_id");
    let kept = crate::KEPT_PDU;
    let dead: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT ranked.id FROM (
            SELECT q.id, e.room_pk, q.edu_type IN ('m.device_list_update','m.signing_key_update')
                    OR (q.edu_type='{kept}' AND ({user} IS NOT NULL OR {room} IS NULL)) AS stays,
                q.edu_type='m.direct_to_device' AND q.created_ts>=? AS waits,
                ROW_NUMBER() OVER (
                    PARTITION BY q.destination_pk, e.room_pk, q.edu_type, {user},
                        IF(q.edu_type='{kept}', COALESCE({room}, q.id), NULL) ORDER BY q.id DESC
                ) AS place,
                u.id IS NOT NULL AND ROW_NUMBER() OVER (
                    PARTITION BY q.destination_pk, e.room_pk, u.id ORDER BY q.id DESC
                )=1 AS newest_membership
            FROM federation_outbox q JOIN federation_destinations d ON d.id=q.destination_pk
            LEFT JOIN events e ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id
            LEFT JOIN users u ON e.event_type='m.room.member'
                AND u.user_hash=UNHEX(SHA2(e.state_key,256)) AND u.user_id=e.state_key
            WHERE d.failure_ts < ?
         ) ranked
         WHERE ranked.waits IS NOT TRUE AND NOT ranked.newest_membership
           AND (ranked.place>1 OR (ranked.room_pk IS NULL AND NOT COALESCE(ranked.stays,FALSE)))"
    )))
    .bind(failing_since)
    .bind(failing_since)
    .fetch_all(&store.pool)
    .await?;
    for ids in dead.chunks(1000) {
        store.delete_outbox_items(ids).await?;
    }
    Ok(dead.len() as u64)
}
