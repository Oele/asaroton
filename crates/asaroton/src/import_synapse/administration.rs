//! What the administrators of the server set, and the reports that wait for them.

use anyhow::Result;
use asaroton_service::account::registration_invitation_digest;
use serde_json::{Value, json};

use super::Importer;

pub(super) fn text<'a>(row: &'a Value, column: &str) -> Option<&'a str> {
    row.get(column).and_then(Value::as_str)
}

pub(super) fn number(row: &Value, column: &str) -> Option<i64> {
    row.get(column).and_then(Value::as_i64)
}

impl Importer {
    pub(super) async fn administration(&self) -> Result<()> {
        let counts = [
            ("shadow bans", self.shadow_bans().await?),
            ("account types", self.account_types().await?),
            ("rate limits", self.rate_limits().await?),
            ("blocked rooms", self.blocked_rooms().await?),
            ("registration tokens", self.registration_tokens().await?),
            ("reports", self.reports().await?),
        ];
        let counts = counts.map(|(what, n)| format!("{what} {n}")).join(", ");
        println!("administration: {counts}");
        Ok(())
    }

    /// Synapse lets nobody sign in whose account waits for approval. Here a lock does that, and an
    /// administrator can take it away.
    pub(super) async fn accounts_to_approve(&self) -> Result<()> {
        // Without a word on it, it does not wait.
        let users: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM users u
              WHERE deactivated = 0 AND (to_jsonb(u)->>'approved')::boolean IS FALSE ORDER BY name",
        )
        .fetch_all(&self.src)
        .await?;
        if users.is_empty() {
            return Ok(());
        }
        sqlx::query("UPDATE users SET is_locked = TRUE WHERE user_id = ANY($1)")
            .bind(&users)
            .execute(&self.dst)
            .await?;
        println!(
            "accounts that wait for approval, and are locked for that: {}. To let one in: PUT /_synapse/admin/v2/users/<user ID> with {{\"locked\": false}}",
            users.len()
        );
        for user in users {
            println!("  {user}");
        }
        Ok(())
    }

    async fn shadow_bans(&self) -> Result<u64> {
        let users: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM users u WHERE (to_jsonb(u)->>'shadow_banned')::boolean",
        )
        .fetch_all(&self.src)
        .await?;
        let done = sqlx::query(
            "INSERT INTO admin_shadow_bans (user_id) SELECT UNNEST($1::text[]) ON CONFLICT DO NOTHING",
        )
        .bind(&users)
        .execute(&self.dst)
        .await?;
        Ok(done.rows_affected())
    }

    async fn account_types(&self) -> Result<u64> {
        let (users, kinds): (Vec<String>, Vec<String>) = sqlx::query_as::<_, (String, String)>(
            "SELECT name, user_type FROM users WHERE user_type IN ('support', 'bot')",
        )
        .fetch_all(&self.src)
        .await?
        .into_iter()
        .unzip();
        let done = sqlx::query(
            "INSERT INTO admin_account_types (user_id, kind)
             SELECT * FROM UNNEST($1::text[], $2::text[]) ON CONFLICT DO NOTHING",
        )
        .bind(&users)
        .bind(&kinds)
        .execute(&self.dst)
        .await?;
        Ok(done.rows_affected())
    }

    async fn rate_limits(&self) -> Result<u64> {
        let mut n = 0;
        for row in self.rows_of("ratelimit_override").await? {
            // Zero is no limit, here as there.
            let limit = |column| number(&row, column).unwrap_or(0).max(0);
            n += sqlx::query(
                "INSERT INTO admin_account_rates (user_id, messages_per_second, burst_count)
                 VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            )
            .bind(text(&row, "user_id"))
            .bind(limit("messages_per_second"))
            .bind(limit("burst_count"))
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        Ok(n)
    }

    async fn blocked_rooms(&self) -> Result<u64> {
        let mut n = 0;
        for row in self.rows_of("blocked_rooms").await? {
            n += sqlx::query(
                "INSERT INTO admin_room_blocks (room_id, operator_id) VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
            )
            .bind(text(&row, "room_id"))
            .bind(text(&row, "user_id"))
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        Ok(n)
    }

    async fn registration_tokens(&self) -> Result<u64> {
        let mut n = 0;
        for row in self.rows_of("registration_tokens").await? {
            let token = text(&row, "token").unwrap_or_default();
            n += sqlx::query(
                "INSERT INTO admin_registration_tokens (digest, token, uses_allowed, expiry_time, completed)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
            )
            .bind(registration_invitation_digest(token))
            .bind(token)
            .bind(number(&row, "uses_allowed"))
            .bind(number(&row, "expiry_time"))
            .bind(number(&row, "completed").unwrap_or(0))
            .execute(&self.dst)
            .await?
            .rows_affected();
        }
        Ok(n)
    }

    /// In the form in which this server stores a report that it receives.
    async fn reports(&self) -> Result<u64> {
        let mut n = 0;
        for (kind, table) in [
            ("event", "event_reports"),
            ("room", "room_reports"),
            ("user", "user_reports"),
        ] {
            let mut rows = self.rows_of(table).await?;
            rows.sort_by_key(|row| number(row, "id"));
            for row in rows {
                let mut report = json!({
                    "reason": row["reason"],
                    "received_ts": row["received_ts"],
                    "user_id": row["user_id"],
                });
                for column in ["room_id", "event_id", "target_user_id"] {
                    if let Some(id) = text(&row, column) {
                        report[column] = id.into();
                    }
                }
                if let Some(event) = text(&row, "event_id") {
                    let sender: Option<String> =
                        sqlx::query_scalar("SELECT sender FROM events WHERE event_id = $1")
                            .bind(event)
                            .fetch_optional(&self.src)
                            .await?;
                    report["sender"] = sender.into();
                    let content: Value = text(&row, "content")
                        .and_then(|content| serde_json::from_str(content).ok())
                        .unwrap_or_default();
                    report["score"] = content["score"].clone();
                }
                // On a rehearsal copy that was imported before, it can be there already.
                n += sqlx::query(
                    "INSERT INTO moderation_reports (kind, received_ts, reporter, room_id, target_user_id, payload)
                     SELECT $1, $2, $3, $4, $5, $6 WHERE NOT EXISTS
                         (SELECT 1 FROM moderation_reports WHERE kind = $1 AND received_ts = $2 AND payload = $6)",
                )
                .bind(kind)
                .bind(number(&row, "received_ts").unwrap_or(self.now))
                .bind(text(&row, "user_id").unwrap_or_default())
                .bind(text(&row, "room_id"))
                .bind(text(&row, "target_user_id"))
                .bind(report.to_string())
                .execute(&self.dst)
                .await?
                .rows_affected();
            }
        }
        Ok(n)
    }
}
