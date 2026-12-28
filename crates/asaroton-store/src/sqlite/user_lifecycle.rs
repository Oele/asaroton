//! Local profiles, account lifecycle and the administrator's user listing.

use ruma::{OwnedServerName, OwnedUserId, UserId};
use serde_json::{Map, Value};
use sqlx::{AssertSqlSafe, types::Json};

use super::{
    SqliteStore, accounts::record_news_of_deleted, room_directory::search_pattern, streams::advance,
};
use crate::{
    DeletedDevices, Erasure, Error, Result, SyncStream, UnfinishedDeparture, UnfinishedProfile,
    User, UserListQuery,
    account_rows::{USER_COLUMNS, UserRow, decode_departure, decode_unfinished_profile, erasures},
    now_ts,
};

impl SqliteStore {
    pub async fn set_profile(
        &self,
        user_id: &UserId,
        display_name: Option<Option<&str>>,
        avatar_url: Option<Option<&str>>,
    ) -> Result<()> {
        if display_name.is_none() && avatar_url.is_none() {
            return Ok(());
        }
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(
            "UPDATE users SET display_name = CASE WHEN ? THEN ? ELSE display_name END,
                              avatar_url = CASE WHEN ? THEN ? ELSE avatar_url END WHERE user_id = ?",
        )
        .bind(display_name.is_some())
        .bind(display_name.flatten())
        .bind(avatar_url.is_some())
        .bind(avatar_url.flatten())
        .bind(user_id.as_str())
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO unfinished_profiles (user_id, events_at, change_no, since_ts)
                 SELECT user_id, (SELECT live FROM event_stream_positions WHERE singleton = 1), 1, ?2
                   FROM users WHERE user_id = ?1
                 ON CONFLICT (user_id) DO UPDATE SET events_at = excluded.events_at,
                        change_no = unfinished_profiles.change_no + 1, since_ts = excluded.since_ts",
        )
        .bind(user_id.as_str())
        .bind(now_ts())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn unfinished_profiles(&self) -> Result<Vec<UnfinishedProfile>> {
        let rows = sqlx::query_as(
            "SELECT user_id, events_at, change_no, since_ts FROM unfinished_profiles
             ORDER BY since_ts, user_id",
        )
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(decode_unfinished_profile).collect()
    }

    pub async fn profile_finished(&self, profile: &UnfinishedProfile) -> Result<bool> {
        let done = sqlx::query(
            "DELETE FROM unfinished_profiles
             WHERE user_id = ? AND events_at = ? AND change_no = ? AND since_ts = ?",
        )
        .bind(profile.user_id.as_str())
        .bind(profile.events_at)
        .bind(profile.change_no)
        .bind(profile.since_ts)
        .execute(&self.writer)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    pub async fn set_profile_field(
        &self,
        user: &UserId,
        key: &str,
        value: Option<&Value>,
    ) -> Result<()> {
        // A field name is a literal JSON object key, including any quotes, dots or brackets.
        // Keep the read and replacement under the writer lock so independent updates compose.
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let Json(mut fields): Json<Map<String, Value>> =
            sqlx::query_scalar("SELECT profile_fields FROM users WHERE user_id = ?")
                .bind(user.as_str())
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(Error::NotFound("user"))?;
        if let Some(value) = value {
            fields.insert(key.to_owned(), value.clone());
        } else {
            fields.remove(key);
        }
        sqlx::query("UPDATE users SET profile_fields = ? WHERE user_id = ?")
            .bind(Json(fields))
            .bind(user.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn record_profile_update(&self, user: &UserId, field: &str) -> Result<i64> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let position = advance(&mut tx, SyncStream::ProfileUpdates).await?;
        sqlx::query(
            "INSERT INTO profile_updates (user_id, field_id, stream_id) VALUES (?, ?, ?)
             ON CONFLICT (user_id, field_id) DO UPDATE SET stream_id = excluded.stream_id",
        )
        .bind(user.as_str())
        .bind(field)
        .bind(position)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(position)
    }

    pub async fn profile_updates_between(
        &self,
        since: i64,
        until: i64,
        fields: Option<&[String]>,
    ) -> Result<Vec<(OwnedUserId, String)>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT user_id, field_id FROM profile_updates WHERE stream_id > ?1 AND stream_id <= ?2
               AND (?3 IS NULL OR field_id IN (SELECT value FROM json_each(?3))) ORDER BY stream_id",
        )
        .bind(since)
        .bind(until)
        .bind(fields.map(Json))
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|(user, field)| {
                let id = OwnedUserId::try_from(user)
                    .map_err(|e| Error::Corrupt(format!("profile_updates.user_id: {e}")))?;
                Ok((id, field))
            })
            .collect()
    }

    pub async fn deactivate_account(
        &self,
        user: &UserId,
        erase: bool,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        // Serialize deactivation with issuing sessions and binding login addresses.
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let devices =
            sqlx::query_scalar("DELETE FROM devices WHERE user_id = ? RETURNING device_id")
                .bind(user.as_str())
                .fetch_all(&mut *tx)
                .await?;
        for statement in [
            "UPDATE users SET is_deactivated = 1, password_hash = NULL,
                              credential_version = credential_version + 1 WHERE user_id = ?",
            "DELETE FROM user_threepids WHERE user_id = ?",
            // No sign-in route survives: not its linked external identities either.
            "DELETE FROM external_oidc_identities WHERE user_id = ?",
            "DELETE FROM access_tokens WHERE user_id = ?",
            "DELETE FROM refresh_tokens WHERE user_id = ?",
            "DELETE FROM to_device_messages WHERE user_id = ?",
            "DELETE FROM device_keys WHERE user_id = ?",
            "DELETE FROM one_time_keys WHERE user_id = ?",
            "DELETE FROM fallback_keys WHERE user_id = ?",
            "DELETE FROM pushers WHERE user_id = ?",
            "DELETE FROM gone_rooms WHERE user_id = ?",
            "DELETE FROM openid_tokens WHERE user_id = ?",
        ] {
            sqlx::query(statement)
                .bind(user.as_str())
                .execute(&mut *tx)
                .await?;
        }
        if erase {
            sqlx::query(
                "INSERT INTO erased_users (user_id, erased_at, erased_ts)
                 SELECT user_id, (SELECT COALESCE(MAX(stream_ordering), 0) FROM events), ?2
                   FROM users WHERE user_id = ?1
                 ON CONFLICT DO NOTHING",
            )
            .bind(user.as_str())
            .bind(now_ts())
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "INSERT INTO unfinished_departures (user_id, erase, since_ts)
             SELECT user_id, ?2, ?3 FROM users WHERE user_id = ?1
             ON CONFLICT (user_id) DO UPDATE SET since_ts = excluded.since_ts,
                    erase = unfinished_departures.erase OR excluded.erase",
        )
        .bind(user.as_str())
        .bind(erase)
        .bind(now_ts())
        .execute(&mut *tx)
        .await?;
        let gone = record_news_of_deleted(&mut tx, user, devices, servers).await?;
        tx.commit().await?;
        Ok(gone)
    }

    pub async fn set_deactivated(&self, user: &UserId, deactivated: bool) -> Result<()> {
        if deactivated {
            self.deactivate_account(user, false, &[]).await?;
            return Ok(());
        }
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        for statement in [
            "UPDATE users SET is_deactivated = 0 WHERE user_id = ?",
            "DELETE FROM unfinished_departures WHERE user_id = ?",
        ] {
            sqlx::query(statement)
                .bind(user.as_str())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn unfinished_departures(&self) -> Result<Vec<UnfinishedDeparture>> {
        let rows = sqlx::query_as(
            "SELECT user_id, erase, since_ts FROM unfinished_departures ORDER BY since_ts, user_id",
        )
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter().map(decode_departure).collect()
    }

    pub async fn departure_finished(&self, departure: &UnfinishedDeparture) -> Result<()> {
        sqlx::query(
            "DELETE FROM unfinished_departures WHERE user_id = ? AND erase = ? AND since_ts = ?",
        )
        .bind(departure.user_id.as_str())
        .bind(departure.erase)
        .bind(departure.since_ts)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    pub async fn erased_users(&self) -> Result<Vec<Erasure>> {
        let rows = sqlx::query_as("SELECT user_id, erased_at, erased_ts FROM erased_users")
            .fetch_all(&self.readers)
            .await?;
        Ok(erasures(rows))
    }

    pub async fn set_admin(&self, user: &UserId, admin: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_admin = ? WHERE user_id = ?")
            .bind(admin)
            .bind(user.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn mark_servers_own(&self, user: &UserId, mark: &str) -> Result<bool> {
        let marked = sqlx::query(
            "UPDATE users SET appservice_id = ? WHERE user_id = ? AND appservice_id IS NULL
                 AND password_hash IS NULL AND NOT is_admin AND NOT is_guest AND NOT is_deactivated",
        )
        .bind(mark)
        .bind(user.as_str())
        .execute(&self.writer)
        .await?;
        Ok(marked.rows_affected() == 1)
    }

    pub async fn set_locked(&self, user: &UserId, locked: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_locked = ? WHERE user_id = ?")
            .bind(locked)
            .bind(user.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn set_suspended(&self, user: &UserId, suspended: bool) -> Result<()> {
        sqlx::query("UPDATE users SET is_suspended = ? WHERE user_id = ?")
            .bind(suspended)
            .bind(user.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn list_users(&self, query: &UserListQuery) -> Result<(Vec<User>, i64)> {
        if query.limit < 0 || query.offset < 0 {
            return Err(Error::Refused("negative user page limit or offset".into()));
        }
        let pattern = query.name.as_deref().map(search_pattern);
        let filter = "WHERE (?1 IS NULL OR user_id REGEXP ?1 OR (display_name IS NOT NULL AND display_name REGEXP ?1))
                        AND (?2 OR NOT is_guest) AND (?3 OR NOT is_deactivated) AND (NOT ?4 OR is_admin)";
        let mut tx = self.readers.begin().await?;
        let rows: Vec<UserRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} FROM users {filter} ORDER BY user_id LIMIT ?5 OFFSET ?6"
        )))
        .bind(&pattern)
        .bind(query.include_guests)
        .bind(query.include_deactivated)
        .bind(query.admins_only)
        .bind(query.limit)
        .bind(query.offset)
        .fetch_all(&mut *tx)
        .await?;
        let total = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM users {filter}"
        )))
        .bind(pattern)
        .bind(query.include_guests)
        .bind(query.include_deactivated)
        .bind(query.admins_only)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((
            rows.into_iter()
                .map(User::try_from)
                .collect::<Result<_>>()?,
            total,
        ))
    }
}
