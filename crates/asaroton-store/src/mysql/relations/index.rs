use asaroton_core::Pdu;
use ruma::EventId;
use serde::Deserialize;
use serde_json::value::RawValue;
use sqlx::{Connection, MySqlConnection};

use super::super::streams;
use crate::{Result, SyncStream};

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow)]
    content: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Content<'a> {
    #[serde(rename = "m.relates_to", borrow)]
    relation: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Relation {
    event_id: String,
    rel_type: String,
}

fn relation(content: &str) -> Result<Option<Relation>> {
    if !content.trim_start().starts_with('{') {
        return Ok(None);
    }
    // serde skips unknown fields with IgnoredAny. A deeply nested unrelated
    // field never goes through MySQL's native JSON parser or serde_json::Value.
    let parsed: Content<'_> = serde_json::from_str(content)?;
    let value = parsed
        .relation
        .and_then(|raw| serde_json::from_str::<Relation>(raw.get()).ok());
    Ok(value.filter(|r| {
        !r.event_id.contains('\0')
            && !r.rel_type.contains('\0')
            && EventId::parse(&r.event_id).is_ok()
    }))
}

/// `(target, relation type)` from an event's stored JSON, for a conversion.
pub(crate) fn relation_of_json(json: &str) -> Result<Option<(String, String)>> {
    let event: Event<'_> = serde_json::from_str(json)?;
    let found = event.content.map(|raw| relation(raw.get())).transpose()?;
    Ok(found.flatten().map(|r| (r.event_id, r.rel_type)))
}

async fn insert(conn: &mut MySqlConnection, event_pk: i64, data: Relation) -> Result<()> {
    sqlx::query("INSERT INTO event_relations (event_pk,target_id,relation_type) VALUES (?,?,?)")
        .bind(event_pk)
        .bind(data.event_id.as_bytes())
        .bind(data.rel_type.as_bytes())
        .execute(conn)
        .await?;
    Ok(())
}

pub(in crate::mysql) async fn index_event(
    conn: &mut MySqlConnection,
    event_pk: i64,
    pdu: &Pdu,
) -> Result<()> {
    if let Some(data) = relation(pdu.content().get())? {
        insert(conn, event_pk, data).await?;
    }
    Ok(())
}

/// Migration 14 builds the projection from original v12/v13 event storage.
/// A failed backfill rolls back and the migration's existing DDL may be retried.
pub(in crate::mysql) async fn backfill(conn: &mut MySqlConnection) -> Result<()> {
    let mut tx = conn.begin().await?;
    streams::lock(&mut tx, SyncStream::Events).await?;
    sqlx::query("DELETE FROM event_relations")
        .execute(&mut *tx)
        .await?;
    let mut after = 0;
    loop {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id,json FROM events WHERE id>? AND original_json IS NULL ORDER BY id LIMIT 128",
        )
        .bind(after)
        .fetch_all(&mut *tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        for (id, json) in rows {
            after = id;
            let event: Event<'_> = serde_json::from_str(&json)?;
            if let Some(content) = event.content
                && let Some(data) = relation(content.get())?
            {
                insert(&mut tx, id, data).await?;
            }
        }
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Event, relation};

    #[test]
    fn unrelated_fields_above_the_generic_json_recursion_limit_do_not_hide_a_relation() {
        let deep = format!("{}0{}", "[".repeat(300), "]".repeat(300));
        let raw = format!(
            r#"{{"outer":{deep},"content":{{"nested":{deep},"m.relates_to":{{"more":{deep},"event_id":"$root","rel_type":"m.thread"}}}}}}"#
        );
        let event: Event<'_> = serde_json::from_str(&raw).unwrap();
        let data = relation(event.content.unwrap().get()).unwrap().unwrap();
        assert_eq!(
            (data.event_id.as_str(), data.rel_type.as_str()),
            ("$root", "m.thread")
        );
    }
}
