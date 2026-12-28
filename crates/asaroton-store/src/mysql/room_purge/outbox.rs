use std::collections::HashSet;

use ruma::RoomId;
use serde_json::Value;
use sqlx::{MySql, Transaction, types::Json};

use super::SELECTED;
use crate::{
    OldHistory, Result,
    room_receipts::{receipt_targets, remove_receipts},
};

pub(super) async fn prune(
    tx: &mut Transaction<'_, MySql>,
    room: &RoomId,
    pk: Option<i64>,
    history: Option<&OldHistory<'_>>,
) -> Result<()> {
    let high: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id),0) FROM federation_outbox")
        .fetch_one(&mut **tx)
        .await?;
    // Use the producer's full-byte destination lock order, before locking or
    // replacing queue records. In-flight acknowledgments identify only old IDs.
    let mut destinations: Vec<(Vec<u8>, i64)> = sqlx::query_as(
        "SELECT d.destination,d.id FROM federation_destinations d WHERE EXISTS(
          SELECT 1 FROM federation_outbox q WHERE q.destination_pk=d.id AND q.id<=?
          AND q.is_edu AND (q.edu_type='m.receipt' OR (? AND q.edu_type='m.typing')))",
    )
    .bind(high)
    .bind(history.is_none())
    .fetch_all(&mut **tx)
    .await?;
    destinations.sort_unstable();
    for (_, dest) in destinations {
        sqlx::query("SELECT id FROM federation_destinations WHERE id=? FOR SHARE")
            .bind(dest)
            .fetch_one(&mut **tx)
            .await?;
        let mut after = 0;
        loop {
            let rows: Vec<(i64, Vec<u8>, Json<Value>, i64)> = sqlx::query_as(
                "SELECT id,edu_type,edu_json,created_ts FROM federation_outbox
                 WHERE destination_pk=? AND is_edu AND id>? AND id<=?
                 AND (edu_type='m.receipt' OR (? AND edu_type='m.typing'))
                 ORDER BY id LIMIT 64",
            )
            .bind(dest)
            .bind(after)
            .bind(high)
            .bind(history.is_none())
            .fetch_all(&mut **tx)
            .await?;
            if rows.is_empty() {
                break;
            }
            for (id, kind, Json(mut edu), ts) in rows {
                after = id;
                let requeue = if kind == b"m.typing" {
                    if edu.pointer("/content/room_id").and_then(Value::as_str)
                        != Some(room.as_str())
                    {
                        continue;
                    }
                    false
                } else {
                    let Some(content) = edu.get_mut("content").and_then(Value::as_object_mut)
                    else {
                        continue;
                    };
                    let Some(receipts) = content.get_mut(room.as_str()) else {
                        continue;
                    };
                    if let Some(old) = history {
                        let targets = receipt_targets(receipts);
                        let sql=format!("SELECT CONVERT(e.event_id USING utf8mb4)
                            FROM events e JOIN JSON_TABLE(?, '$[*]' COLUMNS(
                              id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) w
                              ON e.event_hash=UNHEX(SHA2(CAST(w.id AS BINARY),256)) AND e.event_id=CAST(w.id AS BINARY)
                            WHERE {SELECTED}");
                        let deleted: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                            .bind(Json(&targets))
                            .bind(pk)
                            .bind(old.after)
                            .bind(old.before)
                            .bind(old.older_than)
                            .bind(old.preserve_server)
                            .bind(old.preserve_server)
                            .fetch_all(&mut **tx)
                            .await?;
                        if deleted.is_empty() {
                            continue;
                        }
                        remove_receipts(receipts, &deleted.into_iter().collect::<HashSet<_>>());
                        if receipts.as_object().is_some_and(serde_json::Map::is_empty) {
                            content.remove(room.as_str());
                        }
                    } else {
                        content.remove(room.as_str());
                    }
                    !content.is_empty()
                };
                let deleted = sqlx::query("DELETE FROM federation_outbox WHERE id=?")
                    .bind(id)
                    .execute(&mut **tx)
                    .await?;
                if requeue && deleted.rows_affected() != 0 {
                    sqlx::query(
                        "INSERT INTO federation_outbox(destination_pk,edu_type,edu_json,created_ts)
                        VALUES (?,'m.receipt',?,?)",
                    )
                    .bind(dest)
                    .bind(Json(&edu))
                    .bind(ts)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// Sets aside the events of a room that are queued for other servers ([`KEPT_PDU`](crate::KEPT_PDU)).
pub(super) async fn keep_events(tx: &mut Transaction<'_, MySql>, pk: i64) -> Result<()> {
    // Looked up without a lock on the queues of all rooms.
    let queued: Vec<i64> = sqlx::query_scalar(
        "SELECT q.id FROM federation_outbox q
           JOIN events e ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id
          WHERE e.room_pk=?",
    )
    .bind(pk)
    .fetch_all(&mut **tx)
    .await?;
    super::by_ids(
        tx,
        &format!(
            "UPDATE {{part}} STRAIGHT_JOIN federation_outbox q FORCE INDEX (PRIMARY)
                 ON q.id=part.id STRAIGHT_JOIN events e FORCE INDEX (event_identity)
                 ON e.event_hash=UNHEX(SHA2(q.event_id,256)) AND e.event_id=q.event_id
                 STRAIGHT_JOIN rooms r ON r.id=e.room_pk
                SET q.event_id=NULL, q.edu_type='{0}',
                    q.edu_json=JSON_OBJECT('edu_type','{0}','content',JSON_OBJECT(
                        'pdu',e.json,'room_id',CONVERT(r.room_id USING utf8mb4),
                        'user_id',CASE WHEN e.event_type='m.room.member'
                            THEN CONVERT(e.state_key USING utf8mb4) END))",
            crate::KEPT_PDU
        ),
        &queued,
    )
    .await?;
    Ok(())
}
