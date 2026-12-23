//! Persist word positions without retaining searchable plaintext unless requested.
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Deserializer, de::IgnoredAny};
use serde_json::value::RawValue;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, types::Json};

use super::{MySqlStore, search_words::tokens, streams};
use crate::{Result, SyncStream, types::SEARCH_LINK_PATTERN};

const ELIGIBLE: &str = "e.event_type IN ('m.room.message','m.room.name','m.room.topic')
    AND NOT e.rejected AND NOT e.soft_failed AND e.original_json IS NULL";

static LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(SEARCH_LINK_PATTERN)
        .unwrap_or_else(|err| panic!("invalid search link pattern: {err}"))
});

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow)]
    content: Option<&'a RawValue>,
}

// RawValue and IgnoredAny skip unrelated JSON without imposing serde_json::Value's
// recursion limit on a signed event. A present url counts even when it is JSON null.
#[derive(Deserialize)]
struct Content<'a> {
    #[serde(borrow)]
    body: Option<&'a RawValue>,
    #[serde(borrow)]
    name: Option<&'a RawValue>,
    #[serde(borrow)]
    topic: Option<&'a RawValue>,
    #[serde(borrow)]
    msgtype: Option<&'a RawValue>,
    #[serde(default, deserialize_with = "present")]
    url: bool,
    #[serde(borrow, rename = "m.relates_to")]
    relation: Option<&'a RawValue>,
    #[serde(borrow, rename = "m.new_content")]
    replacement: Option<&'a RawValue>,
}

fn present<'de, D: Deserializer<'de>>(de: D) -> std::result::Result<bool, D::Error> {
    IgnoredAny::deserialize(de)?;
    Ok(true)
}

#[derive(Deserialize)]
struct Relation<'a> {
    #[serde(borrow)]
    rel_type: Option<&'a RawValue>,
}

fn object(raw: Option<&RawValue>) -> Option<&str> {
    raw.map(RawValue::get).filter(|s| s.starts_with('{'))
}

fn string(raw: Option<&RawValue>) -> Option<String> {
    raw.filter(|v| v.get().starts_with('"'))
        .and_then(|v| serde_json::from_str(v.get()).ok())
}

struct Document {
    text: String,
    msgtype: Option<String>,
    has_url: bool,
    has_link: bool,
}

impl Document {
    fn parse(event_type: &[u8], json: &str) -> Result<Option<Self>> {
        let event: Event<'_> = serde_json::from_str(json)?;
        let Some(content) = object(event.content) else {
            return Ok(None);
        };
        let content: Content<'_> = serde_json::from_str(content)?;
        // The text index uses the outer body/name/topic. Only the displayed
        // message type and link filter look inside m.new_content on an edit.
        let text = match event_type {
            b"m.room.message" => string(content.body),
            b"m.room.name" => string(content.name),
            b"m.room.topic" => string(content.topic),
            _ => None,
        };
        let Some(text) = text else {
            return Ok(None);
        };
        let relation: Option<Relation<'_>> = object(content.relation)
            .map(serde_json::from_str)
            .transpose()?;
        let replacement: Option<Content<'_>> =
            if relation.and_then(|r| string(r.rel_type)).as_deref() == Some("m.replace") {
                object(content.replacement)
                    .map(serde_json::from_str)
                    .transpose()?
            } else {
                None
            };
        let shown = replacement.as_ref().unwrap_or(&content);
        Ok(Some(Self {
            text: text.replace('\0', ""),
            msgtype: string(shown.msgtype),
            has_url: content.url,
            has_link: string(shown.body).is_some_and(|body| LINK.is_match(&body)),
        }))
    }
}

/// What the search index holds of an event, for a conversion.
pub(crate) struct Indexed {
    /// The words as a JSON array, in their order.
    pub(crate) terms: String,
    pub(crate) msgtype: Option<String>,
    pub(crate) has_url: bool,
    pub(crate) has_link: bool,
}

pub(crate) fn search_document(event_type: &str, json: &str) -> Result<Option<Indexed>> {
    let Some(document) = Document::parse(event_type.as_bytes(), json)? else {
        return Ok(None);
    };
    Ok(Some(Indexed {
        terms: serde_json::to_string(&tokens(&document.text))?,
        msgtype: document.msgtype,
        has_url: document.has_url,
        has_link: document.has_link,
    }))
}

async fn remove(conn: &mut MySqlConnection, pk: i64) -> Result<()> {
    sqlx::query("DELETE FROM event_search WHERE event_pk=?")
        .bind(pk)
        .execute(conn)
        .await?;
    Ok(())
}

async fn write(conn: &mut MySqlConnection, pk: i64, doc: &Document, retain: bool) -> Result<()> {
    sqlx::query(
        "INSERT INTO event_search (event_pk, value, msgtype, has_url, has_link)
         VALUES (?,?,?,?,?) AS incoming ON DUPLICATE KEY UPDATE
         value=COALESCE(incoming.value,event_search.value), msgtype=incoming.msgtype,
         has_url=incoming.has_url, has_link=incoming.has_link",
    )
    .bind(pk)
    .bind(retain.then_some(doc.text.as_str()))
    .bind(doc.msgtype.as_deref().map(str::as_bytes))
    .bind(doc.has_url)
    .bind(doc.has_link)
    .execute(&mut *conn)
    .await?;
    sqlx::query("DELETE FROM event_search_terms WHERE event_pk=?")
        .bind(pk)
        .execute(&mut *conn)
        .await?;
    let words = tokens(&doc.text);
    if !words.is_empty() {
        sqlx::query(
            "INSERT INTO event_search_terms (event_pk,position,term_hash)
             SELECT ?, words.ord-1, UNHEX(SHA2(CAST(words.term AS BINARY),256))
             FROM JSON_TABLE(?, '$[*]' COLUMNS(ord FOR ORDINALITY,
                 term LONGTEXT CHARACTER SET utf8mb4 PATH '$')) words",
        )
        .bind(pk)
        .bind(Json(words))
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// Refresh the projection inside the transaction that changes the event verdict
/// or stream position. Only the signed event already stored under this PK is read.
pub(super) async fn refresh(conn: &mut MySqlConnection, pk: i64, retain: bool) -> Result<()> {
    let sql =
        format!("SELECT e.event_type,e.json FROM events e WHERE e.id=? AND {ELIGIBLE} FOR UPDATE");
    let row: Option<(Vec<u8>, String)> = sqlx::query_as(AssertSqlSafe(sql))
        .bind(pk)
        .fetch_optional(&mut *conn)
        .await?;
    if let Some((ty, json)) = row
        && let Some(doc) = Document::parse(&ty, &json)?
    {
        return write(conn, pk, &doc, retain).await;
    }
    remove(conn, pk).await
}

/// Atomically index existing eligible signed events before migration 16 can
/// succeed. A retry preserves any plaintext that was already retained.
pub(super) async fn backfill(conn: &mut MySqlConnection) -> Result<()> {
    let mut tx = conn.begin().await?;
    streams::lock(&mut tx, SyncStream::Events).await?;
    let clear = format!(
        "DELETE s FROM event_search s JOIN events e ON e.id=s.event_pk WHERE NOT ({ELIGIBLE})"
    );
    sqlx::query(AssertSqlSafe(clear)).execute(&mut *tx).await?;
    let mut after = 0;
    loop {
        let sql = format!(
            "SELECT e.id,e.event_type,e.json FROM events e
                           WHERE e.id>? AND {ELIGIBLE} ORDER BY e.id LIMIT 128 FOR UPDATE"
        );
        let rows: Vec<(i64, Vec<u8>, String)> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(after)
            .fetch_all(&mut *tx)
            .await?;
        if rows.is_empty() {
            break;
        }
        for (pk, ty, json) in rows {
            if let Some(doc) = Document::parse(&ty, &json)? {
                write(&mut tx, pk, &doc, false).await?;
            } else {
                remove(&mut tx, pk).await?;
            }
            after = pk;
        }
    }
    tx.commit().await?;
    Ok(())
}

impl MySqlStore {
    /// Explicitly retain plaintext on eligible rows. Invalid fields still advance
    /// the cursor, including when a whole batch has no indexable text.
    pub async fn search_backfill_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<(usize, Option<i64>)> {
        let mut tx = self.pool.begin().await?;
        streams::lock(&mut tx, SyncStream::Events).await?;
        let sql = format!(
            "SELECT e.id,e.stream_ordering,e.event_type,e.json,s.event_pk IS NOT NULL
            FROM events e LEFT JOIN event_search s ON s.event_pk=e.id
            WHERE e.stream_ordering>? AND {ELIGIBLE} AND s.value IS NULL
            ORDER BY e.stream_ordering LIMIT ? FOR UPDATE"
        );
        let rows: Vec<(i64, i64, Vec<u8>, String, bool)> = sqlx::query_as(AssertSqlSafe(sql))
            .bind(after)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await?;
        let last = rows.last().map(|row| row.1);
        let mut written = 0;
        for (pk, _, ty, json, indexed) in rows {
            if let Some(doc) = Document::parse(&ty, &json)? {
                if indexed {
                    sqlx::query("UPDATE event_search SET value=? WHERE event_pk=?")
                        .bind(doc.text)
                        .bind(pk)
                        .execute(&mut *tx)
                        .await?;
                } else {
                    write(&mut tx, pk, &doc, true).await?;
                }
                written += 1;
            }
        }
        tx.commit().await?;
        Ok((written, last))
    }
}

#[cfg(test)]
mod tests;
