//! What Synapse had still to send when it stopped.

use anyhow::Result;
use asaroton_core::sticky::StickyMarker;
use futures::StreamExt;
use serde_json::{Value, json};

use super::{
    Importer,
    administration::{number, text},
    to_jsonb,
};

/// Synapse 1.128 keeps the content of a scheduled event as bytes: a row as JSON has them in
/// hexadecimal.
fn content(row: &Value) -> Value {
    let written = text(row, "content").unwrap_or("{}");
    let Some(digits) = written.strip_prefix("\\x") else {
        return to_jsonb(written);
    };
    let byte = |at| u8::from_str_radix(digits.get(at..at + 2)?, 16).ok();
    let bytes: Vec<u8> = (0..digits.len()).step_by(2).filter_map(byte).collect();
    to_jsonb(&String::from_utf8_lossy(&bytes))
}

impl Importer {
    /// Messages between devices, such as room keys, for servers that did not answer. This server
    /// sends them in the same order.
    pub(super) async fn messages_to_other_servers(&self) -> Result<()> {
        // On a rehearsal copy that was imported before, they are there.
        let known: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM federation_outbox WHERE kind = 'edu')",
        )
        .fetch_one(&self.dst)
        .await?;
        if known {
            println!("messages between devices for other servers: there are some already");
            return Ok(());
        }
        let mut rows = sqlx::query_as::<_, (String, String, i64)>(
            "SELECT destination, messages_json, queued_ts FROM device_federation_outbox
              ORDER BY stream_id",
        )
        .fetch(&self.src);
        let (mut n, mut unreadable) = (0u64, 0u64);
        while let Some(row) = rows.next().await {
            let (destination, content, queued) = row?;
            let content = to_jsonb(&content);
            if !content.get("messages").is_some_and(Value::is_object) {
                unreadable += 1;
                continue;
            }
            n += sqlx::query(
                "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
                 VALUES ($1, 'edu', $2, $3)",
            )
            .bind(destination)
            .bind(json!({ "edu_type": "m.direct_to_device", "content": content }))
            .bind(queued)
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("messages between devices for other servers: {n}, {unreadable} unreadable");
        Ok(())
    }

    /// Events that a client scheduled, to send them later or to put that off again and again: the
    /// end of a call, for when the client is gone. One whose time has passed is sent as soon as
    /// this server starts.
    pub(super) async fn scheduled_events(&self) -> Result<()> {
        let mut n = 0u64;
        for row in self.rows_of("delayed_events").await? {
            // One that Synapse was sending, and one with a time of its own, for which there is no
            // place here.
            if row["is_processed"] == true || !row["origin_server_ts"].is_null() {
                continue;
            }
            let user = format!(
                "@{}:{}",
                text(&row, "user_localpart").unwrap_or_default(),
                self.server_name
            );
            let delay = number(&row, "delay").unwrap_or(0);
            let since = number(&row, "send_ts").unwrap_or(self.now) - delay;
            let sticky = number(&row, "sticky_duration_ms");
            n += sqlx::query(
                "INSERT INTO delayed_events (delay_id, user_id, device_id, room_id, event_type, state_key,
                                             content, delay_ms, running_since, created_ts,
                                             sticky_marker, sticky_duration_ms)
                 SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $9, $10, $11
                  WHERE $2 = ANY($12) AND $4 = ANY($13) ON CONFLICT DO NOTHING",
            )
            .bind(text(&row, "delay_id"))
            .bind(user)
            .bind(text(&row, "device_id"))
            .bind(text(&row, "room_id"))
            .bind(text(&row, "event_type"))
            .bind(text(&row, "state_key"))
            .bind(content(&row))
            .bind(delay)
            .bind(since)
            // The only name that Synapse has for it.
            .bind(sticky.map(|_| StickyMarker::Unstable.key()))
            .bind(sticky)
            .bind(&self.active_users)
            .bind(&self.rooms)
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        println!("scheduled events: {n}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scheduled_event_has_its_content_as_text_or_as_bytes() {
        let expected = json!({"body": "caf\u{e9}"});
        for written in [r#"{"body":"café"}"#, r"\x7b22626f6479223a22636166c3a9227d"] {
            assert_eq!(
                content(&json!({ "content": written })),
                expected,
                "{written}"
            );
        }
    }
}
