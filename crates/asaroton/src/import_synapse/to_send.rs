//! What Synapse had still to send when it stopped.

use anyhow::Result;
use futures::StreamExt;
use serde_json::{Value, json};

use super::{Importer, to_jsonb};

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
            let done = sqlx::query(
                "INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
                 VALUES ($1, 'edu', $2, $3)",
            )
            .bind(destination)
            .bind(json!({ "edu_type": "m.direct_to_device", "content": content }))
            .bind(queued)
            .execute(&self.dst)
            .await;
            match done {
                Ok(_) => n += 1,
                // One with a character that a jsonb column cannot hold.
                Err(sqlx::Error::Database(_)) => unreadable += 1,
                Err(e) => return Err(e.into()),
            }
        }
        println!("messages between devices for other servers: {n}, {unreadable} unreadable");
        Ok(())
    }
}
