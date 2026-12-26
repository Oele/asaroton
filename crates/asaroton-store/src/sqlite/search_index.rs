//! Optional plaintext for substring matching. The FTS index is maintained by SQLite triggers.

use std::sync::atomic::Ordering;

use sqlx::{SqliteConnection, types::Json};

use super::SqliteStore;
use crate::Result;

/// How many pages of the index one step merges, more or less.
const MERGE_PAGES: i64 = if cfg!(test) { 20 } else { 500 };
/// A merge writes the whole index anew, so one round of it starts at most once a day. A clock that
/// was set back does not hold it up.
const MERGE_DUE: &str =
    "SELECT m.active FROM search_index_merge m JOIN background_control c ON c.singleton=1
    WHERE c.enabled AND (m.active OR (m.deleted AND abs(unixepoch()-m.started_ts)>=86400))";
/// How often one round starts anew because of messages that came in meanwhile. Each time its steps
/// get twice as large, so that in the end one step does it all.
const MERGE_RESTARTS: i64 = 14;

/// What the index's own record of its parts says: see `fts5StructureDecode` in `SQLite`.
struct Parts {
    /// How many there are, the one that a merge is writing included.
    count: u64,
    /// How many of them are being merged into that one.
    merging: u64,
    /// Whether any holds deleted rows. The words of a deleted row can be nowhere else.
    deleted: bool,
}

impl Parts {
    fn read(record: &[u8]) -> Option<Self> {
        // Four bytes that change with every write come first.
        let mut at = record.get(4..)?;
        let counted = at.strip_prefix(&[0xff, 0, 0, 1]);
        at = counted.unwrap_or(at);
        let mut next = || -> Option<u64> {
            let mut value = 0u64;
            for _ in 0..8 {
                let (byte, rest) = at.split_first()?;
                at = rest;
                value = (value << 7) | u64::from(byte & 0x7f);
                if byte & 0x80 == 0 {
                    return Some(value);
                }
            }
            let (byte, rest) = at.split_first()?;
            at = rest;
            Some((value << 8) | u64::from(*byte))
        };
        let (levels, count, _written) = (next()?, next()?, next()?);
        let mut parts = Self {
            count,
            merging: 0,
            deleted: false,
        };
        for _ in 0..levels {
            parts.merging = parts.merging.max(next()?);
            for _ in 0..next()? {
                let (_id, _first, _last) = (next()?, next()?, next()?);
                if counted.is_some() {
                    let (_oldest, _newest) = (next()?, next()?);
                    parts.deleted |= next()? > 0;
                    let (_deleted_rows, _rows) = (next()?, next()?);
                }
            }
        }
        Some(parts)
    }

    async fn of_index(conn: &mut SqliteConnection) -> Result<Self> {
        let record: Vec<u8> =
            sqlx::query_scalar("SELECT block FROM event_search_fts_data WHERE id=10")
                .fetch_one(conn)
                .await?;
        Self::read(&record).ok_or_else(|| {
            crate::Error::Corrupt("the record of the search index cannot be read".into())
        })
    }
}

impl SqliteStore {
    /// Deleting a row of the index leaves its words in the file, until the parts that hold them
    /// are merged. See <https://sqlite.org/fts5.html#the_merge_command>.
    pub async fn search_forget_step(&self) -> Result<bool> {
        // Look first without the writer.
        let due: Option<bool> = sqlx::query_scalar(MERGE_DUE)
            .fetch_optional(&self.readers)
            .await?;
        if due.is_none() {
            return Ok(false);
        }
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let due: Option<bool> = sqlx::query_scalar(MERGE_DUE)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(active) = due else {
            return Ok(false);
        };
        if !active {
            // What is deleted from here on may miss this round, and marks the row for the next.
            sqlx::query(
                "UPDATE search_index_merge SET deleted=FALSE,active=TRUE,restarts=-1,started_ts=unixepoch()",
            )
            .execute(&mut *tx)
            .await?;
        }
        let (again, mut restarts): (bool, i64) =
            sqlx::query_as("SELECT deleted,restarts FROM search_index_merge")
                .fetch_one(&mut *tx)
                .await?;
        let mut parts = Parts::of_index(&mut tx).await?;
        let mut wrote = false;
        if parts.deleted {
            // `SQLite` goes on with a merge of all parts but the one it writes, also one that it
            // began by itself before this round. If messages came
            // in since, there are more, and it starts with all of them again.
            if parts.merging == 0 || parts.merging + 1 != parts.count {
                restarts += 1;
            }
            if restarts <= MERGE_RESTARTS {
                wrote = merge_all(&mut tx, MERGE_PAGES << restarts.max(0)).await?;
                parts = Parts::of_index(&mut tx).await?;
            }
        }
        // Rows that were deleted during this round are for the next, once all is merged.
        let done = !parts.deleted || (again && parts.merging == 0);
        sqlx::query("UPDATE search_index_merge SET active=?,deleted=?,restarts=?")
            .bind(!done && wrote)
            .bind(again || (!done && !wrote))
            .bind(restarts)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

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

/// One step of a merge of all parts of the index. False when there was nothing to merge, which
/// `SQLite` tells by fewer than two changes.
async fn merge_all(conn: &mut SqliteConnection, pages: i64) -> Result<bool> {
    let changes = "SELECT total_changes()";
    let before: i64 = sqlx::query_scalar(changes).fetch_one(&mut *conn).await?;
    // The minus sign says that it is to be all parts.
    sqlx::query("INSERT INTO event_search_fts(event_search_fts,rank) VALUES('merge',?)")
        .bind(-pages)
        .execute(&mut *conn)
        .await?;
    let after: i64 = sqlx::query_scalar(changes).fetch_one(&mut *conn).await?;
    Ok(after - before >= 2)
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
    use super::{MERGE_PAGES, Parts, merge_all};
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

    #[allow(clippy::unwrap_used)]
    async fn add(raw: &mut SqliteConnection, pos: i64, body: String) {
        sqlx::query("INSERT INTO events
            (stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,received_ts)
            VALUES (?,?,'!room:x','m.room.message','@user:x',10,1,?,11)")
            .bind(pos).bind(format!("${pos}")).bind(json!({"content":{"body":body}}).to_string())
            .execute(raw).await.unwrap();
    }

    #[allow(clippy::unwrap_used)]
    async fn redact(raw: &mut SqliteConnection, pos: i64) {
        sqlx::query("UPDATE events SET original_json='{}',json='{}' WHERE stream_ordering=?")
            .bind(pos)
            .execute(raw)
            .await
            .unwrap();
    }

    /// Whether the word is in the file, not whether a search finds it.
    #[allow(clippy::unwrap_used)]
    async fn held(raw: &mut SqliteConnection, word: &str) -> bool {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM event_search_fts_data WHERE instr(block,CAST(? AS BLOB))>0)",
        )
        .bind(word)
        .fetch_one(raw)
        .await
        .unwrap()
    }

    /// Messages that arrive between the steps of a merge must not end it halfway.
    #[tokio::test]
    async fn messages_that_come_in_do_not_stop_a_merge() {
        for parts in [1, 2, 3, 5] {
            for arriving in [0, 1, 2, 3, 5] {
                let restarts = merged_away(parts, arriving, false).await;
                assert_eq!(
                    restarts > 0,
                    arriving > 0,
                    "{parts} parts, {arriving} arriving"
                );
            }
        }
    }

    /// `SQLite` begins merges by itself as well. A round may find one that has all parts already.
    #[tokio::test]
    async fn a_merge_that_was_under_way_is_gone_on_with() {
        for parts in [2, 3, 5] {
            for arriving in [0, 1, 3] {
                merged_away(parts, arriving, true).await;
            }
        }
    }

    /// Deletes a message from an index of `parts` parts and has them merged, with so many
    /// messages `arriving` after every step. `begun`: a merge of all parts is under way already.
    /// Returns how often the merge had to start anew.
    #[allow(clippy::unwrap_used)]
    async fn merged_away(parts: usize, arriving: usize, begun: bool) -> i64 {
        let case = format!("{parts} parts, {arriving} arriving, begun: {begun}");
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("search.db").display()
        );
        let db = SqliteStore::connect(&url).await.unwrap();
        let mut raw = SqliteConnection::connect(&url).await.unwrap();
        assert!(db.search_forget_step().await.unwrap());
        let mut last = 0;
        let mut message = async |raw: &mut SqliteConnection, more: &str| {
            last += 1;
            let words: Vec<String> = (0..150)
                .map(|n| format!("w{}x{n}", (last * 7919 + n * 104_729) % 1_000_003))
                .collect();
            add(raw, last, format!("{}{more}", words.join(" "))).await;
        };
        sqlx::query("BEGIN").execute(&mut raw).await.unwrap();
        for n in 1..=300 {
            message(&mut raw, if n == 150 { " 7secret zsecret" } else { "" }).await;
        }
        sqlx::query("COMMIT").execute(&mut raw).await.unwrap();
        sqlx::query("INSERT INTO event_search_fts(event_search_fts) VALUES('optimize')")
            .execute(&mut raw)
            .await
            .unwrap();
        for _ in 1..parts {
            message(&mut raw, "").await;
        }
        redact(&mut raw, 150).await;
        if begun {
            assert!(merge_all(&mut raw, MERGE_PAGES).await.unwrap());
            let now = Parts::of_index(&mut raw).await.unwrap();
            assert!(now.deleted && now.merging + 1 == now.count, "{case}");
        }
        sqlx::query("UPDATE search_index_merge SET started_ts=0")
            .execute(&mut raw)
            .await
            .unwrap();
        assert!(held(&mut raw, "zsecret").await);
        let mut steps = 0;
        while db.search_forget_step().await.unwrap() {
            steps += 1;
            assert!(steps < 150, "{case}: no end");
            for _ in 0..arriving {
                message(&mut raw, "").await;
            }
        }
        assert!(steps > 3, "{case}: {steps} steps say little");
        let (active, deleted, restarts): (bool, bool, i64) =
            sqlx::query_as("SELECT active,deleted,restarts FROM search_index_merge")
                .fetch_one(&mut raw)
                .await
                .unwrap();
        assert!(!active && !deleted, "{case}");
        // The first word of the index is out after one step, the last one only at the end.
        for word in ["7secret", "zsecret"] {
            assert!(
                !held(&mut raw, word).await,
                "{case}: {word} is still there after {steps} steps"
            );
        }
        restarts
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn the_words_of_a_deleted_message_leave_the_index() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("search.db").display()
        );
        let db = SqliteStore::connect(&url).await.unwrap();
        let mut raw = SqliteConnection::connect(&url).await.unwrap();
        let rounds = async || {
            let mut steps = 0;
            while db.search_forget_step().await.unwrap() {
                steps += 1;
                assert!(steps < 1000, "the merge does not end");
            }
            steps
        };
        // A new database has the row that a migrated one has: one round, with nothing to do.
        assert_eq!(rounds().await, 1);
        for pos in 1..=400 {
            let secret = match pos {
                200 => " 7first",
                300 => " 8second",
                _ => "",
            };
            add(
                &mut raw,
                pos,
                format!("word{pos} common text{}{secret}", pos % 7),
            )
            .await;
        }
        assert_eq!(rounds().await, 0, "nothing was deleted");
        redact(&mut raw, 200).await;
        assert!(
            held(&mut raw, "7first").await,
            "SQLite forgets by itself: this can all go"
        );
        assert_eq!(rounds().await, 0, "a round was less than a day ago");
        let a_day_later = "UPDATE search_index_merge SET started_ts=started_ts-86400";
        sqlx::query(a_day_later).execute(&mut raw).await.unwrap();
        sqlx::query("UPDATE background_control SET enabled=FALSE")
            .execute(&mut raw)
            .await
            .unwrap();
        assert_eq!(rounds().await, 0, "background work is switched off");
        sqlx::query("UPDATE background_control SET enabled=TRUE")
            .execute(&mut raw)
            .await
            .unwrap();
        assert!(rounds().await > 0);
        assert!(!held(&mut raw, "7first").await);
        assert!(held(&mut raw, "8second").await);
        // One deleted message in an index that is a single part.
        redact(&mut raw, 300).await;
        sqlx::query(a_day_later).execute(&mut raw).await.unwrap();
        assert!(rounds().await > 0);
        assert!(!held(&mut raw, "8second").await);
        // The rest is still found.
        let found: Vec<i64> = sqlx::query_scalar(
            "SELECT rowid FROM event_search_fts WHERE event_search_fts MATCH 'word199 OR word200 OR word201 OR word300' ORDER BY rowid",
        )
        .fetch_all(&mut raw)
        .await
        .unwrap();
        assert_eq!(found, [199, 201]);
    }
}
