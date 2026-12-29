//! Verified account addresses and email verification codes.

use std::{
    collections::HashSet,
    hash::{BuildHasher, RandomState},
    sync::{LazyLock, Mutex, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};
use sqlx::{Row, SqlitePool, sqlite::SqliteRow};

use super::{SqliteStore, account_email::held_in_another_case};
use crate::{
    Error, Result, ThreepidBinding, ThreepidConfirmation, ThreepidDelivery, ThreepidIssue,
    ThreepidPurpose, ThreepidSession, ThreepidStore, ThreepidTransaction, Ts, UserThreepid,
    account_rows::emails_same_but_for_case, now_ts,
};

// A process-keyed fingerprint covers the same session tuple as PostgreSQL's advisory
// lock. Only fingerprints for active requests are retained, never addresses or secrets.
static FINGERPRINT: LazyLock<RandomState> = LazyLock::new(RandomState::new);
static DELIVERIES: LazyLock<Mutex<HashSet<u64>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

/// A code whose mail is on its way. It is written once the mail is delivered: there is one
/// writer, which everything else that is stored needs too.
#[derive(Debug)]
pub(crate) struct Delivery {
    writer: SqlitePool,
    session: ThreepidSession,
    _reservation: Reservation,
}

impl Delivery {
    pub(crate) async fn commit(self) -> Result<()> {
        let session = self.session;
        // An earlier code of the session may have been given back meanwhile: that stands.
        sqlx::query("INSERT INTO threepid_sessions (sid, client_secret, medium, address, token_hash,
            send_attempt, next_link, created_ts, last_sent_ts, expires_ts, validated_at, failures, purpose)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (client_secret, medium, address, purpose) DO UPDATE SET
                sid = excluded.sid, token_hash = excluded.token_hash, send_attempt = excluded.send_attempt,
                next_link = excluded.next_link, created_ts = excluded.created_ts, last_sent_ts = excluded.last_sent_ts,
                expires_ts = excluded.expires_ts, validated_at = excluded.validated_at, failures = excluded.failures
            WHERE threepid_sessions.validated_at IS NULL
               OR threepid_sessions.expires_ts <= round(unixepoch('subsec') * 1000)")
            .bind(session.sid).bind(session.client_secret).bind(session.medium).bind(session.address).bind(session.token_hash)
            .bind(session.send_attempt).bind(session.next_link).bind(session.created_ts).bind(session.last_sent_ts)
            .bind(session.expires_ts).bind(session.validated_at).bind(session.failures).bind(session.purpose.as_str())
            .execute(&self.writer).await?;
        Ok(())
    }
}

// Lets one request at a time send a mail for a proof. A database has one process.
#[derive(Debug)]
struct Reservation(u64);

impl Reservation {
    fn acquire(database: &str, session: &ThreepidSession) -> Option<Self> {
        let key = FINGERPRINT.hash_one((
            database,
            &session.client_secret,
            &session.medium,
            &session.address,
            session.purpose.as_str(),
        ));
        let inserted = DELIVERIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key);
        if inserted { Some(Self(key)) } else { None }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        DELIVERIES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

fn decode_user(value: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(value).map_err(|e| Error::Corrupt(format!("user_threepids.user_id: {e}")))
}

fn decode_session(row: &SqliteRow) -> Result<ThreepidSession> {
    Ok(ThreepidSession {
        purpose: match row.try_get::<&str, _>("purpose")? {
            "add" => ThreepidPurpose::Add,
            "registration" => ThreepidPurpose::Registration,
            _ => return Err(Error::Corrupt("unknown threepid session purpose".into())),
        },
        sid: row.try_get("sid")?,
        client_secret: row.try_get("client_secret")?,
        medium: row.try_get("medium")?,
        address: row.try_get("address")?,
        token_hash: row.try_get("token_hash")?,
        send_attempt: row.try_get("send_attempt")?,
        next_link: row.try_get("next_link")?,
        created_ts: row.try_get("created_ts")?,
        last_sent_ts: row.try_get("last_sent_ts")?,
        expires_ts: row.try_get("expires_ts")?,
        validated_at: row.try_get("validated_at")?,
        failures: row.try_get("failures")?,
    })
}

#[async_trait]
impl ThreepidStore for SqliteStore {
    async fn threepid_owner(&self, medium: &str, address: &str) -> Result<Option<OwnedUserId>> {
        let owner = sqlx::query_scalar(
            "SELECT user_id FROM user_threepids WHERE medium = ? AND address = ?",
        )
        .bind(medium)
        .bind(address)
        .fetch_optional(&self.readers)
        .await?;
        owner.map(decode_user).transpose()
    }

    async fn email_in_any_case(&self, address: &str) -> Result<Vec<(String, OwnedUserId)>> {
        let found = sqlx::query_as(
            "SELECT address, user_id FROM user_threepids
              WHERE medium = 'email' AND lower(address) = ?",
        )
        .bind(address.to_ascii_lowercase())
        .fetch_all(&self.readers)
        .await?;
        emails_same_but_for_case(found, address)
    }

    async fn emails_on_several_accounts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT 1 FROM user_threepids WHERE medium = 'email'
                  GROUP BY lower(address) HAVING count(DISTINCT user_id) > 1)",
        )
        .fetch_one(&self.readers)
        .await?)
    }

    async fn user_threepids(&self, user: &UserId) -> Result<Vec<UserThreepid>> {
        let rows = sqlx::query(
            "SELECT medium, address, validated_at, added_at FROM user_threepids
                                WHERE user_id = ? ORDER BY added_at, medium, address",
        )
        .bind(user.as_str())
        .fetch_all(&self.readers)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(UserThreepid {
                    user_id: user.to_owned(),
                    medium: row.try_get("medium")?,
                    address: row.try_get("address")?,
                    validated_at: row.try_get("validated_at")?,
                    added_at: row.try_get("added_at")?,
                })
            })
            .collect()
    }

    async fn add_user_threepid(&self, t: UserThreepid) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        if t.medium == "email" && held_in_another_case(&mut tx, &t.address).await? {
            return Ok(false);
        }
        let written = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (medium, address) DO NOTHING",
        )
        .bind(t.user_id.as_str())
        .bind(t.medium)
        .bind(t.address)
        .bind(t.validated_at)
        .bind(t.added_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(written.rows_affected() != 0)
    }

    async fn bind_validated_threepid(
        &self,
        user: &UserId,
        sid: &str,
        client_secret: &str,
    ) -> Result<ThreepidBinding> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let account: Option<(bool, bool)> =
            sqlx::query_as("SELECT is_deactivated, is_locked FROM users WHERE user_id = ?")
                .bind(user.as_str())
                .fetch_optional(&mut *tx)
                .await?;
        match account {
            None | Some((true, _)) => return Err(Error::AccountDeactivated),
            Some((false, true)) => return Err(Error::AccountLocked),
            Some((false, false)) => {}
        }
        let proof: Option<(String, String, Option<Ts>)> = sqlx::query_as(
            "SELECT medium, address, validated_at FROM threepid_sessions
             WHERE sid = ? AND client_secret = ? AND purpose = 'add'
               AND expires_ts > round(unixepoch('subsec') * 1000)",
        )
        .bind(sid)
        .bind(client_secret)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((medium, address, validated_at)) = proof else {
            return Ok(ThreepidBinding::UnknownOrExpired);
        };
        let Some(validated_at) = validated_at else {
            return Ok(ThreepidBinding::Unconfirmed);
        };
        if medium == "email" && held_in_another_case(&mut tx, &address).await? {
            return Ok(ThreepidBinding::InUse);
        }
        let bound = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (medium, address) DO UPDATE
             SET validated_at = user_threepids.validated_at WHERE user_threepids.user_id = excluded.user_id",
        ).bind(user.as_str()).bind(medium).bind(address).bind(validated_at).bind(now_ts()).execute(&mut *tx).await?;
        if bound.rows_affected() == 0 {
            return Ok(ThreepidBinding::InUse);
        }
        let consumed = sqlx::query("DELETE FROM threepid_sessions WHERE sid = ? AND expires_ts > round(unixepoch('subsec') * 1000)")
            .bind(sid).execute(&mut *tx).await?;
        if consumed.rows_affected() == 0 {
            return Ok(ThreepidBinding::UnknownOrExpired);
        }
        tx.commit().await?;
        Ok(ThreepidBinding::Bound)
    }

    async fn delete_user_threepid(
        &self,
        user: &UserId,
        medium: &str,
        address: &str,
    ) -> Result<bool> {
        let deleted = sqlx::query(
            "DELETE FROM user_threepids WHERE user_id = ? AND medium = ? AND address = ?",
        )
        .bind(user.as_str())
        .bind(medium)
        .bind(address)
        .execute(&self.writer)
        .await?;
        Ok(deleted.rows_affected() != 0)
    }

    async fn delete_legacy_email_alias(&self, user: &UserId, lower_address: &str) -> Result<bool> {
        let deleted = sqlx::query("DELETE FROM user_threepids WHERE user_id = ?1 AND medium = 'email'
             AND address = ?2 AND EXISTS (SELECT 1 FROM users WHERE user_id = ?1 AND NOT email_signup)")
            .bind(user.as_str()).bind(lower_address).execute(&self.writer).await?;
        Ok(deleted.rows_affected() != 0)
    }

    async fn delete_user_threepids(&self, user: &UserId) -> Result<()> {
        sqlx::query("DELETE FROM user_threepids WHERE user_id = ?")
            .bind(user.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn threepid_session_for_purpose(
        &self,
        client_secret: &str,
        medium: &str,
        address: &str,
        purpose: ThreepidPurpose,
    ) -> Result<Option<ThreepidSession>> {
        let row = sqlx::query(
            "SELECT * FROM threepid_sessions
            WHERE client_secret = ? AND medium = ? AND address = ? AND purpose = ?",
        )
        .bind(client_secret)
        .bind(medium)
        .bind(address)
        .bind(purpose.as_str())
        .fetch_optional(&self.readers)
        .await?;
        row.as_ref().map(decode_session).transpose()
    }

    async fn threepid_session(&self, sid: &str) -> Result<Option<ThreepidSession>> {
        let row = sqlx::query("SELECT * FROM threepid_sessions WHERE sid = ?")
            .bind(sid)
            .fetch_optional(&self.readers)
            .await?;
        row.as_ref().map(decode_session).transpose()
    }

    async fn put_threepid_session(
        &self,
        mut session: ThreepidSession,
        min_resend_ms: i64,
    ) -> Result<ThreepidIssue> {
        let database: String =
            sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .fetch_one(&self.readers)
                .await?;
        let Some(reservation) = Reservation::acquire(&database, &session) else {
            return Ok(ThreepidIssue::InFlight);
        };
        // Only read here: the one writer is not kept while the mail is on its way.
        let current = sqlx::query(
            "SELECT sid, expires_ts, validated_at, send_attempt, last_sent_ts, created_ts,
             CAST(round(unixepoch('subsec') * 1000) AS INTEGER) AS now_ms FROM threepid_sessions
             WHERE client_secret = ? AND medium = ? AND address = ? AND purpose = ?",
        )
        .bind(&session.client_secret)
        .bind(&session.medium)
        .bind(&session.address)
        .bind(session.purpose.as_str())
        .fetch_optional(&self.readers)
        .await?;
        if let Some(row) = current {
            let now: Ts = row.try_get("now_ms")?;
            if row.try_get::<Ts, _>("expires_ts")? > now {
                let sid: String = row.try_get("sid")?;
                if row.try_get::<Option<Ts>, _>("validated_at")?.is_some()
                    || session.send_attempt <= row.try_get::<i64, _>("send_attempt")?
                {
                    return Ok(ThreepidIssue::Reuse(sid));
                }
                let next_send = row
                    .try_get::<Ts, _>("last_sent_ts")?
                    .saturating_add(min_resend_ms);
                if next_send > now {
                    return Ok(ThreepidIssue::RetryAfter(Duration::from_millis(
                        next_send.abs_diff(now),
                    )));
                }
                session.sid = sid;
                session.created_ts = row.try_get("created_ts")?;
            }
        }
        Ok(ThreepidIssue::Send(ThreepidDelivery {
            sid: session.sid.clone(),
            transaction: ThreepidTransaction::Sqlite(Box::new(Delivery {
                writer: self.writer.clone(),
                session,
                _reservation: reservation,
            })),
        }))
    }

    async fn confirm_threepid_session(
        &self,
        sid: &str,
        client_secret: &str,
        token_hash: &str,
        max_failures: i32,
    ) -> Result<ThreepidConfirmation> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let proof: Option<(bool, Option<String>, Option<Ts>, i32)> = sqlx::query_as(
            "SELECT token_hash = ?, next_link, validated_at, failures FROM threepid_sessions
             WHERE sid = ? AND client_secret = ? AND expires_ts > round(unixepoch('subsec') * 1000)",
        ).bind(token_hash).bind(sid).bind(client_secret).fetch_optional(&mut *tx).await?;
        let Some((matches, next_link, validated_at, failures)) = proof else {
            return Ok(ThreepidConfirmation::UnknownOrExpired);
        };
        if validated_at.is_some() {
            return Ok(ThreepidConfirmation::Confirmed(next_link));
        }
        if failures >= max_failures {
            return Ok(ThreepidConfirmation::TooManyFailures);
        }
        let result = if matches {
            sqlx::query("UPDATE threepid_sessions SET validated_at = CAST(round(unixepoch('subsec') * 1000) AS INTEGER) WHERE sid = ?")
                .bind(sid).execute(&mut *tx).await?;
            ThreepidConfirmation::Confirmed(next_link)
        } else {
            sqlx::query("UPDATE threepid_sessions SET failures = failures + 1 WHERE sid = ?")
                .bind(sid)
                .execute(&mut *tx)
                .await?;
            ThreepidConfirmation::WrongCode
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn delete_threepid_session(&self, sid: &str) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE sid = ?")
            .bind(sid)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    async fn purge_expired_threepid_sessions(&self, now: Ts) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE expires_ts <= ?")
            .bind(now)
            .execute(&self.writer)
            .await?;
        Ok(())
    }
}
