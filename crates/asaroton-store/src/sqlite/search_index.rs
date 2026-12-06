//! Optional plaintext for substring matching. The FTS index is maintained by SQLite triggers.

use std::sync::atomic::Ordering;

use sqlx::{SqliteConnection, types::Json};

use super::SqliteStore;
use crate::Result;

impl SqliteStore {
    pub fn set_search_plaintext(&self, enabled: bool) {
        self.search_plaintext.store(enabled, Ordering::Relaxed);
    }

    pub async fn search_backfill_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<(usize, Option<i64>)> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        // Even a message with a non-string body advances the cursor, so a caller
        // can continue past a batch containing no indexable text.
        let last: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(stream_ordering) FROM (
                SELECT e.stream_ordering FROM events e LEFT JOIN event_search s ON s.stream_ordering = e.stream_ordering
                WHERE e.stream_ordering > ? AND NOT e.rejected AND NOT e.soft_failed AND e.original_json IS NULL
                  AND e.event_type IN ('m.room.message', 'm.room.name', 'm.room.topic') AND s.value IS NULL
                ORDER BY e.stream_ordering LIMIT ?
             )",
        )
        .bind(after)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_one(&mut *tx)
        .await?;
        let Some(last) = last else {
            tx.commit().await?;
            return Ok((0, None));
        };
        let updated = sqlx::query(
            "UPDATE event_search AS s SET value = src.text FROM event_search_source src
             WHERE s.stream_ordering = src.stream_ordering AND s.stream_ordering > ? AND s.stream_ordering <= ?
               AND s.value IS NULL",
        )
        .bind(after)
        .bind(last)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((
            usize::try_from(updated.rows_affected()).unwrap_or(usize::MAX),
            Some(last),
        ))
    }
}

pub(super) async fn retain_plaintext(conn: &mut SqliteConnection, positions: &[i64]) -> Result<()> {
    sqlx::query(
        "UPDATE event_search AS s SET value = src.text FROM event_search_source src
         WHERE s.stream_ordering IN (SELECT value FROM json_each(?))
           AND s.stream_ordering = src.stream_ordering AND s.value IS NULL",
    )
    .bind(Json(positions))
    .execute(conn)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::sqlite::{MIGRATOR, SqliteStore};
    use ruma::event_id;
    use serde_json::json;
    use sqlx::{Connection, SqliteConnection};

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn legacy_rows_are_indexed_without_plaintext_and_backfill_advances_past_invalid_fields() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("search.db").display()
        );
        let mut raw = SqliteConnection::connect(&url).await.unwrap();
        MIGRATOR.run_to(23, &mut raw).await.unwrap();
        let body = "red\0wood walking literal\\u0000";
        for (pos, id, body, rejected) in [
            (1, "$invalid", json!(5), false),
            (2, "$old", json!(body), false),
            (3, "$rejected", json!("reaccepted"), true),
        ] {
            sqlx::query("INSERT INTO events
                (stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,rejected,received_ts)
                VALUES (?,?,'!room:x','m.room.message','@user:x',10,1,?,?,11)")
                .bind(pos).bind(id).bind(json!({"content":{"body":body}}).to_string()).bind(rejected)
                .execute(&mut raw).await.unwrap();
        }
        let db = SqliteStore::connect(&url).await.unwrap();
        let word: (i64, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT f.rowid, f.text, s.value FROM event_search_fts f
             JOIN event_search s ON s.stream_ordering = f.rowid WHERE event_search_fts MATCH 'redwood AND walked'",
        ).fetch_one(&mut raw).await.unwrap();
        assert_eq!(word, (2, None, None));
        assert_eq!(db.search_backfill_batch(0, 1).await.unwrap(), (0, Some(1)));
        assert_eq!(db.search_backfill_batch(1, 1).await.unwrap(), (1, Some(2)));
        assert_eq!(db.search_backfill_batch(2, 1).await.unwrap(), (0, None));
        let retained: String =
            sqlx::query_scalar("SELECT value FROM event_search WHERE event_id = '$old'")
                .fetch_one(&mut raw)
                .await
                .unwrap();
        assert_eq!(retained, body.replace('\0', ""));
        db.set_search_plaintext(true);
        db.clear_rejected(&[event_id!("$rejected").to_owned()])
            .await
            .unwrap();
        let reaccepted: String =
            sqlx::query_scalar("SELECT value FROM event_search WHERE event_id = '$rejected'")
                .fetch_one(&mut raw)
                .await
                .unwrap();
        assert_eq!(reaccepted, "reaccepted");

        sqlx::query("UPDATE events SET stream_ordering = 7 WHERE event_id = '$old'")
            .execute(&mut raw)
            .await
            .unwrap();
        let pos: i64 = sqlx::query_scalar(
            "SELECT rowid FROM event_search_fts WHERE event_search_fts MATCH 'redwood'",
        )
        .fetch_one(&mut raw)
        .await
        .unwrap();
        assert_eq!(pos, 7);
        sqlx::query("UPDATE events SET original_json=json WHERE event_id = '$old'")
            .execute(&mut raw)
            .await
            .unwrap();
        sqlx::query("DELETE FROM events WHERE event_id = '$rejected'")
            .execute(&mut raw)
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM event_search_fts WHERE event_search_fts MATCH 'redwood OR reaccepted'")
            .fetch_one(&mut raw).await.unwrap();
        assert_eq!(count, 0);
    }
}
