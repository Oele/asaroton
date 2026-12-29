//! Email addresses on accounts, and their verification.

use std::borrow::Cow;

use async_trait::async_trait;
use ruma::{OwnedUserId, UserId};
use sqlx::{PgConnection, Row};

use super::{
    PostgresStore,
    account_email::{held_in_another_case, lock_email_address, lock_owned_mailboxes},
};
use crate::{
    Error, RegistrationEmail, Result, ThreepidBinding, ThreepidConfirmation, ThreepidDelivery,
    ThreepidIssue, ThreepidPurpose, ThreepidSession, ThreepidStore, Ts, UserThreepid,
    account_rows::emails_same_but_for_case, now_ts,
};

const SESSION_COLUMNS: &str = "sid, client_secret, medium, address, token_hash, send_attempt, \
     next_link, created_ts, last_sent_ts, expires_ts, validated_at, failures, purpose";

fn session_from(r: &sqlx::postgres::PgRow) -> Result<ThreepidSession> {
    Ok(ThreepidSession {
        purpose: match r.try_get::<&str, _>("purpose")? {
            "add" => ThreepidPurpose::Add,
            "registration" => ThreepidPurpose::Registration,
            _ => return Err(Error::Corrupt("unknown threepid session purpose".into())),
        },
        sid: r.get("sid"),
        client_secret: r.get("client_secret"),
        medium: r.get("medium"),
        address: r.get("address"),
        token_hash: r.get("token_hash"),
        send_attempt: r.get("send_attempt"),
        next_link: r.get("next_link"),
        created_ts: r.get("created_ts"),
        last_sent_ts: r.get("last_sent_ts"),
        expires_ts: r.get("expires_ts"),
        validated_at: r.get("validated_at"),
        failures: r.get("failures"),
    })
}

fn user_id(s: String) -> Result<OwnedUserId> {
    OwnedUserId::try_from(s).map_err(|e| Error::Corrupt(format!("user_threepids.user_id: {e}")))
}

// All address writes lock the account (here newly inserted), then the optional classic
// proof, then the exact mailbox. The caller commits terms and invitation in the same transaction.
pub(super) async fn attach_registration_email(
    conn: &mut PgConnection,
    user: &UserId,
    email: RegistrationEmail<'_>,
) -> Result<()> {
    let (address, validated_at) = match email {
        RegistrationEmail::VerifiedAddress(address) => (Cow::Borrowed(address), None),
        RegistrationEmail::ClassicSession { sid, client_secret } => {
            let (address, validated_at): (String, Ts) = sqlx::query_as(
                "WITH proof AS MATERIALIZED (
                    SELECT address, validated_at, expires_ts FROM threepid_sessions
                    WHERE sid = $1 AND client_secret = $2 AND purpose = 'registration' AND medium = 'email'
                    FOR UPDATE
                 )
                 SELECT address, validated_at FROM proof WHERE validated_at IS NOT NULL
                 AND expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000",
            )
            .bind(sid)
            .bind(client_secret)
            .fetch_optional(&mut *conn)
            .await?
            .ok_or(Error::InvalidRegistrationEmailProof)?;
            (Cow::Owned(address), Some(validated_at))
        }
    };
    lock_email_address(conn, &address).await?;
    if held_in_another_case(conn, &address).await? {
        return Err(Error::RegistrationEmailInUse);
    }
    let bound = sqlx::query(
        "WITH added AS (SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS now_ms)
         INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
         SELECT $1, 'email', $2, COALESCE($3, now_ms), now_ms FROM added
         ON CONFLICT (medium, address) DO NOTHING",
    )
    .bind(user.as_str())
    .bind(&*address)
    .bind(validated_at)
    .execute(&mut *conn)
    .await?;
    if bound.rows_affected() == 0 {
        return Err(Error::RegistrationEmailInUse);
    }
    sqlx::query("UPDATE users SET email_signup = TRUE WHERE user_id = $1")
        .bind(user.as_str())
        .execute(&mut *conn)
        .await?;
    if let RegistrationEmail::ClassicSession { sid, .. } = email {
        // Waiting for the mailbox lock or the ownership row may have crossed the deadline.
        let consumed = sqlx::query(
            "DELETE FROM threepid_sessions WHERE sid = $1
             AND expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000",
        )
        .bind(sid)
        .execute(conn)
        .await?;
        if consumed.rows_affected() == 0 {
            return Err(Error::InvalidRegistrationEmailProof);
        }
    }
    Ok(())
}

#[async_trait]
impl ThreepidStore for PostgresStore {
    async fn threepid_owner(&self, medium: &str, address: &str) -> Result<Option<OwnedUserId>> {
        let row =
            sqlx::query("SELECT user_id FROM user_threepids WHERE medium = $1 AND address = $2")
                .bind(medium)
                .bind(address)
                .fetch_optional(&self.pool)
                .await?;
        row.map(|r| user_id(r.get(0))).transpose()
    }

    async fn email_in_any_case(&self, address: &str) -> Result<Vec<(String, OwnedUserId)>> {
        let found = sqlx::query_as(
            "SELECT address, user_id FROM user_threepids
              WHERE medium = 'email' AND lower(address COLLATE \"C\") = $1",
        )
        .bind(address.to_ascii_lowercase())
        .fetch_all(&self.pool)
        .await?;
        emails_same_but_for_case(found, address)
    }

    async fn emails_on_several_accounts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT 1 FROM user_threepids WHERE medium = 'email'
                  GROUP BY lower(address COLLATE \"C\") HAVING count(DISTINCT user_id) > 1) shared",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    async fn user_threepids(&self, user: &UserId) -> Result<Vec<UserThreepid>> {
        let rows = sqlx::query(
            "SELECT user_id, medium, address, validated_at, added_at FROM user_threepids
              WHERE user_id = $1 ORDER BY added_at",
        )
        .bind(user.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                Ok(UserThreepid {
                    user_id: user_id(r.get(0))?,
                    medium: r.get(1),
                    address: r.get(2),
                    validated_at: r.get(3),
                    added_at: r.get(4),
                })
            })
            .collect()
    }

    async fn add_user_threepid(&self, t: UserThreepid) -> Result<bool> {
        let mut tx = self.begin().await?;
        sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR SHARE")
            .bind(t.user_id.as_str())
            .execute(&mut *tx)
            .await?;
        if t.medium == "email" {
            lock_email_address(&mut tx, &t.address).await?;
            if held_in_another_case(&mut tx, &t.address).await? {
                return Ok(false);
            }
        }
        let done = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (medium, address) DO NOTHING",
        )
        .bind(t.user_id.as_str())
        .bind(&t.medium)
        .bind(&t.address)
        .bind(t.validated_at)
        .bind(t.added_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(done.rows_affected() == 1)
    }

    async fn bind_validated_threepid(
        &self,
        user: &UserId,
        sid: &str,
        client_secret: &str,
    ) -> Result<ThreepidBinding> {
        let mut tx = self.begin().await?;
        // Deactivation takes the account lock before removing its addresses.
        let account: Option<(bool, bool)> = sqlx::query_as(
            "SELECT is_deactivated, is_locked FROM users WHERE user_id = $1 FOR SHARE",
        )
        .bind(user.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        match account {
            None | Some((true, _)) => return Err(Error::AccountDeactivated),
            Some((false, true)) => return Err(Error::AccountLocked),
            Some((false, false)) => {}
        }

        let proof = sqlx::query(
            "SELECT medium, address, validated_at, expires_ts FROM threepid_sessions
             WHERE sid = $1 AND client_secret = $2 AND purpose = 'add' FOR UPDATE",
        )
        .bind(sid)
        .bind(client_secret)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(proof) = proof else {
            return Ok(ThreepidBinding::UnknownOrExpired);
        };
        let now = now_ts();
        if proof.get::<Ts, _>("expires_ts") <= now {
            return Ok(ThreepidBinding::UnknownOrExpired);
        }
        let Some(validated_at) = proof.get::<Option<Ts>, _>("validated_at") else {
            return Ok(ThreepidBinding::Unconfirmed);
        };
        let medium: &str = proof.get("medium");
        let address: &str = proof.get("address");
        if medium == "email" {
            lock_email_address(&mut tx, address).await?;
            if held_in_another_case(&mut tx, address).await? {
                return Ok(ThreepidBinding::InUse);
            }
        }
        // A conflict may be a competing transaction's new row. The same owner is a
        // successful confirmation; a different owner's row is never modified.
        let bound = sqlx::query(
            "INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (medium, address) DO UPDATE SET validated_at = user_threepids.validated_at
             WHERE user_threepids.user_id = EXCLUDED.user_id",
        )
        .bind(user.as_str())
        .bind(medium)
        .bind(address)
        .bind(validated_at)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if bound.rows_affected() == 0 {
            return Ok(ThreepidBinding::InUse);
        }
        // Waiting for the address above may have taken the proof past its deadline.
        let consumed =
            sqlx::query("DELETE FROM threepid_sessions WHERE sid = $1 AND expires_ts > $2")
                .bind(sid)
                .bind(now_ts())
                .execute(&mut *tx)
                .await?;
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
        let mut tx = self.begin().await?;
        sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE")
            .bind(user.as_str())
            .execute(&mut *tx)
            .await?;
        if medium == "email" {
            lock_email_address(&mut tx, address).await?;
        }
        let done = sqlx::query(
            "DELETE FROM user_threepids WHERE user_id = $1 AND medium = $2 AND address = $3",
        )
        .bind(user.as_str())
        .bind(medium)
        .bind(address)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(done.rows_affected() > 0)
    }

    async fn delete_legacy_email_alias(&self, user: &UserId, lower_address: &str) -> Result<bool> {
        let mut tx = self.begin().await?;
        let legacy: Option<bool> = sqlx::query_scalar(
            "SELECT NOT email_signup FROM users WHERE user_id = $1 FOR NO KEY UPDATE",
        )
        .bind(user.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if legacy != Some(true) {
            return Ok(false);
        }
        lock_email_address(&mut tx, lower_address).await?;
        let deleted = sqlx::query(
            "DELETE FROM user_threepids WHERE user_id = $1 AND medium = 'email' AND address = $2",
        )
        .bind(user.as_str())
        .bind(lower_address)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(deleted.rows_affected() != 0)
    }

    async fn delete_user_threepids(&self, user: &UserId) -> Result<()> {
        let mut tx = self.begin().await?;
        sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR NO KEY UPDATE")
            .bind(user.as_str())
            .execute(&mut *tx)
            .await?;
        lock_owned_mailboxes(&mut tx, user).await?;
        sqlx::query("DELETE FROM user_threepids WHERE user_id = $1")
            .bind(user.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn threepid_session_for_purpose(
        &self,
        client_secret: &str,
        medium: &str,
        address: &str,
        purpose: ThreepidPurpose,
    ) -> Result<Option<ThreepidSession>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SESSION_COLUMNS} FROM threepid_sessions
              WHERE client_secret = $1 AND medium = $2 AND address = $3 AND purpose = $4"
        )))
        .bind(client_secret)
        .bind(medium)
        .bind(address)
        .bind(purpose.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(session_from).transpose()
    }

    async fn threepid_session(&self, sid: &str) -> Result<Option<ThreepidSession>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SESSION_COLUMNS} FROM threepid_sessions WHERE sid = $1"
        )))
        .bind(sid)
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(session_from).transpose()
    }

    async fn put_threepid_session(
        &self,
        mut session: ThreepidSession,
        min_resend_ms: i64,
    ) -> Result<ThreepidIssue> {
        let mut tx = self.begin().await?;
        // A first request has no row to lock. This lock spans the bounded mail delivery
        // too, so another request cannot report a code as sent before delivery completes.
        let reserved = sqlx::query_scalar::<_, bool>(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array(
                 'threepid_mail'::text, $1::text, $2::text, $3::text, $4::text)::text, 0))",
        )
        .bind(&session.client_secret)
        .bind(&session.medium)
        .bind(&session.address)
        .bind(session.purpose.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if !reserved {
            return Ok(ThreepidIssue::InFlight);
        }
        let current = sqlx::query(
            "WITH current_proof AS MATERIALIZED (
                SELECT sid, expires_ts, validated_at, send_attempt, last_sent_ts, created_ts
                FROM threepid_sessions
                WHERE client_secret = $1 AND medium = $2 AND address = $3 AND purpose = $4
                FOR UPDATE
             )
             SELECT *, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS now_ms
             FROM current_proof",
        )
        .bind(&session.client_secret)
        .bind(&session.medium)
        .bind(&session.address)
        .bind(session.purpose.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = current {
            let now: Ts = row.get("now_ms");
            if row.get::<Ts, _>("expires_ts") > now {
                let sid: String = row.get("sid");
                if row.get::<Option<Ts>, _>("validated_at").is_some()
                    || session.send_attempt <= row.get::<i64, _>("send_attempt")
                {
                    tx.commit().await?;
                    return Ok(ThreepidIssue::Reuse(sid));
                }
                let next_send = row
                    .get::<Ts, _>("last_sent_ts")
                    .saturating_add(min_resend_ms);
                if next_send > now {
                    tx.commit().await?;
                    return Ok(ThreepidIssue::RetryAfter(std::time::Duration::from_millis(
                        next_send.abs_diff(now),
                    )));
                }
                session.sid = sid;
                session.created_ts = row.get("created_ts");
            }
        }
        sqlx::query(
            "INSERT INTO threepid_sessions (sid, client_secret, medium, address,
                 token_hash, send_attempt, next_link, created_ts, last_sent_ts, expires_ts,
                 validated_at, failures, purpose)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT (client_secret, medium, address, purpose) DO UPDATE SET
                 sid = EXCLUDED.sid, token_hash = EXCLUDED.token_hash,
                 send_attempt = EXCLUDED.send_attempt, next_link = EXCLUDED.next_link,
                 created_ts = EXCLUDED.created_ts, last_sent_ts = EXCLUDED.last_sent_ts,
                 expires_ts = EXCLUDED.expires_ts, validated_at = EXCLUDED.validated_at,
                 failures = EXCLUDED.failures",
        )
        .bind(&session.sid)
        .bind(&session.client_secret)
        .bind(&session.medium)
        .bind(&session.address)
        .bind(&session.token_hash)
        .bind(session.send_attempt)
        .bind(&session.next_link)
        .bind(session.created_ts)
        .bind(session.last_sent_ts)
        .bind(session.expires_ts)
        .bind(session.validated_at)
        .bind(session.failures)
        .bind(session.purpose.as_str())
        .execute(&mut *tx)
        .await?;
        Ok(ThreepidIssue::Send(ThreepidDelivery {
            sid: session.sid,
            transaction: crate::ThreepidTransaction::Postgres(tx),
        }))
    }

    async fn confirm_threepid_session(
        &self,
        sid: &str,
        client_secret: &str,
        token_hash: &str,
        max_failures: i32,
    ) -> Result<ThreepidConfirmation> {
        let mut tx = self.begin().await?;
        let row = sqlx::query(
            "WITH proof AS MATERIALIZED (
                SELECT token_hash, next_link, validated_at, expires_ts, failures FROM threepid_sessions
                WHERE sid = $1 AND client_secret = $2 FOR UPDATE
             )
             SELECT token_hash = $3 AS matches, next_link, validated_at, failures FROM proof
             WHERE expires_ts > EXTRACT(EPOCH FROM clock_timestamp()) * 1000",
        )
        .bind(sid)
        .bind(client_secret)
        .bind(token_hash)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(ThreepidConfirmation::UnknownOrExpired);
        };
        if row.get::<Option<Ts>, _>("validated_at").is_some() {
            return Ok(ThreepidConfirmation::Confirmed(row.get("next_link")));
        }
        if row.get::<i32, _>("failures") >= max_failures {
            return Ok(ThreepidConfirmation::TooManyFailures);
        }
        let result = if row.get::<bool, _>("matches") {
            sqlx::query("UPDATE threepid_sessions SET validated_at = FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint WHERE sid = $1")
                .bind(sid)
                .execute(&mut *tx)
                .await?;
            ThreepidConfirmation::Confirmed(row.get("next_link"))
        } else {
            sqlx::query("UPDATE threepid_sessions SET failures = failures + 1 WHERE sid = $1")
                .bind(sid)
                .execute(&mut *tx)
                .await?;
            ThreepidConfirmation::WrongCode
        };
        tx.commit().await?;
        Ok(result)
    }

    async fn delete_threepid_session(&self, sid: &str) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE sid = $1")
            .bind(sid)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn purge_expired_threepid_sessions(&self, now: Ts) -> Result<()> {
        sqlx::query("DELETE FROM threepid_sessions WHERE expires_ts <= $1")
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
