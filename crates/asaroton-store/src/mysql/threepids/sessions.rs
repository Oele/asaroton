//! Verification-code issuance, resend and validation.
use std::time::Duration;

use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};

use super::{Delivery, MySqlStore, database_time};
use crate::{
    Error, Result, ThreepidConfirmation, ThreepidDelivery, ThreepidIssue, ThreepidPurpose,
    ThreepidSession, ThreepidTransaction, Ts,
};

const COLUMNS: &str =
    "CONVERT(sid USING utf8mb4) AS sid,CONVERT(client_secret USING utf8mb4) AS client_secret,
    CONVERT(medium USING utf8mb4) AS medium,CONVERT(address USING utf8mb4) AS address,
    CONVERT(purpose USING utf8mb4) AS purpose,CONVERT(token_hash USING utf8mb4) AS token_hash,
    send_attempt,next_link,created_ts,last_sent_ts,expires_ts,validated_at,failures";
const SCOPE: &str = "secret_hash=UNHEX(SHA2(?,256)) AND medium_hash=UNHEX(SHA2(?,256))
    AND address_hash=UNHEX(SHA2(?,256)) AND purpose=? AND client_secret=? AND medium=? AND address=?";

fn decode(row: &MySqlRow) -> Result<ThreepidSession> {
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

pub(super) async fn for_scope(
    store: &MySqlStore,
    secret: &str,
    medium: &str,
    address: &str,
    purpose: ThreepidPurpose,
) -> Result<Option<ThreepidSession>> {
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM threepid_sessions WHERE {SCOPE}"
    )))
    .bind(secret.as_bytes())
    .bind(medium.as_bytes())
    .bind(address.as_bytes())
    .bind(purpose.as_str().as_bytes())
    .bind(secret.as_bytes())
    .bind(medium.as_bytes())
    .bind(address.as_bytes())
    .fetch_optional(&store.pool)
    .await?;
    row.as_ref().map(decode).transpose()
}

pub(super) async fn for_sid(store: &MySqlStore, sid: &str) -> Result<Option<ThreepidSession>> {
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM threepid_sessions WHERE sid_hash=UNHEX(SHA2(?,256)) AND sid=?"
    )))
    .bind(sid.as_bytes())
    .bind(sid.as_bytes())
    .fetch_optional(&store.pool)
    .await?;
    row.as_ref().map(decode).transpose()
}

#[derive(sqlx::FromRow)]
struct StoredSession {
    id: i64,
    sid: String,
    expires_ts: Ts,
    validated_at: Option<Ts>,
    send_attempt: i64,
    last_sent_ts: Ts,
    created_ts: Ts,
}

async fn lock_current(
    conn: &mut MySqlConnection,
    session: &ThreepidSession,
) -> Result<Option<StoredSession>> {
    // All issuers own the named scope lock. Find its committed ID first:
    // locking a missing secondary key would hold a gap across mail delivery
    // and block independent first requests. Confirmation and deletion may race.
    let pk: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT id FROM threepid_sessions WHERE {SCOPE}"
    )))
    .bind(session.client_secret.as_bytes())
    .bind(session.medium.as_bytes())
    .bind(session.address.as_bytes())
    .bind(session.purpose.as_str().as_bytes())
    .bind(session.client_secret.as_bytes())
    .bind(session.medium.as_bytes())
    .bind(session.address.as_bytes())
    .fetch_optional(&mut *conn)
    .await?;
    let Some(pk) = pk else {
        return Ok(None);
    };
    Ok(sqlx::query_as::<_,StoredSession>(
        "SELECT id,CONVERT(sid USING utf8mb4) AS sid,expires_ts,validated_at,send_attempt,last_sent_ts,created_ts
         FROM threepid_sessions WHERE id=? FOR UPDATE",
    )
    .bind(pk)
    .fetch_optional(conn)
    .await?)
}

pub(super) async fn put(
    store: &MySqlStore,
    mut session: ThreepidSession,
    min_resend_ms: i64,
) -> Result<ThreepidIssue> {
    let Some(mut delivery) = Delivery::reserve(store, &session).await? else {
        return Ok(ThreepidIssue::InFlight);
    };
    let current = lock_current(delivery.connection(), &session).await?;
    if let Some(old) = &current {
        let now = database_time(delivery.connection()).await?;
        if old.expires_ts > now {
            if old.validated_at.is_some() || session.send_attempt <= old.send_attempt {
                delivery.rollback().await?;
                return Ok(ThreepidIssue::Reuse(old.sid.clone()));
            }
            let next_send = old.last_sent_ts.saturating_add(min_resend_ms);
            if next_send > now {
                delivery.rollback().await?;
                return Ok(ThreepidIssue::RetryAfter(Duration::from_millis(
                    next_send.abs_diff(now),
                )));
            }
            session.sid.clone_from(&old.sid);
            session.created_ts = old.created_ts;
        }
    }
    // Only the exact scope may be rotated. A duplicate SID belonging to a
    // different scope must fail without modifying its existing proof.
    if let Some(old) = current {
        sqlx::query(
            "UPDATE threepid_sessions SET sid=?,token_hash=?,send_attempt=?,next_link=?,created_ts=?,last_sent_ts=?,
             expires_ts=?,validated_at=?,failures=? WHERE id=?",
        )
        .bind(session.sid.as_bytes())
        .bind(session.token_hash.as_bytes())
        .bind(session.send_attempt)
        .bind(session.next_link.as_deref())
        .bind(session.created_ts)
        .bind(session.last_sent_ts)
        .bind(session.expires_ts)
        .bind(session.validated_at)
        .bind(session.failures)
        .bind(old.id)
        .execute(delivery.connection())
        .await?;
    } else {
        sqlx::query(
            "INSERT INTO threepid_sessions (sid,client_secret,medium,address,purpose,token_hash,send_attempt,
             next_link,created_ts,last_sent_ts,expires_ts,validated_at,failures) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(session.sid.as_bytes())
        .bind(session.client_secret.as_bytes())
        .bind(session.medium.as_bytes())
        .bind(session.address.as_bytes())
        .bind(session.purpose.as_str().as_bytes())
        .bind(session.token_hash.as_bytes())
        .bind(session.send_attempt)
        .bind(session.next_link.as_deref())
        .bind(session.created_ts)
        .bind(session.last_sent_ts)
        .bind(session.expires_ts)
        .bind(session.validated_at)
        .bind(session.failures)
        .execute(delivery.connection())
        .await?;
    }
    Ok(ThreepidIssue::Send(ThreepidDelivery {
        sid: session.sid,
        transaction: ThreepidTransaction::MySql(delivery),
    }))
}

#[derive(sqlx::FromRow)]
struct Confirmation {
    id: i64,
    matches: bool,
    next_link: Option<String>,
    validated_at: Option<Ts>,
    expires_ts: Ts,
    failures: i32,
}

pub(super) async fn confirm(
    store: &MySqlStore,
    sid: &str,
    secret: &str,
    token: &str,
    max_failures: i32,
) -> Result<ThreepidConfirmation> {
    let mut tx = store.pool.begin().await?;
    let row = sqlx::query_as::<_,Confirmation>(
        "SELECT id,token_hash=? AS matches,next_link,validated_at,expires_ts,failures
         FROM threepid_sessions WHERE sid_hash=UNHEX(SHA2(?,256)) AND sid=? AND client_secret=? FOR UPDATE",
    )
    .bind(token.as_bytes())
    .bind(sid.as_bytes())
    .bind(sid.as_bytes())
    .bind(secret.as_bytes())
    .fetch_optional(&mut *tx)
    .await?;
    let Some(proof) = row else {
        return Ok(ThreepidConfirmation::UnknownOrExpired);
    };
    let now = database_time(&mut tx).await?;
    if proof.expires_ts <= now {
        return Ok(ThreepidConfirmation::UnknownOrExpired);
    }
    if proof.validated_at.is_some() {
        return Ok(ThreepidConfirmation::Confirmed(proof.next_link));
    }
    if proof.failures >= max_failures {
        return Ok(ThreepidConfirmation::TooManyFailures);
    }
    let outcome = if proof.matches {
        sqlx::query("UPDATE threepid_sessions SET validated_at=? WHERE id=?")
            .bind(now)
            .bind(proof.id)
            .execute(&mut *tx)
            .await?;
        ThreepidConfirmation::Confirmed(proof.next_link)
    } else {
        sqlx::query("UPDATE threepid_sessions SET failures=failures+1 WHERE id=?")
            .bind(proof.id)
            .execute(&mut *tx)
            .await?;
        ThreepidConfirmation::WrongCode
    };
    tx.commit().await?;
    Ok(outcome)
}
