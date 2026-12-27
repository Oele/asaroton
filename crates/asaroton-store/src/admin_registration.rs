//! Reusable registration invitations. Their quota includes unexpired UIA reservations.
use async_trait::async_trait;
use serde::Serialize;

use crate::Result;

#[derive(sqlx::FromRow, Serialize)]
pub struct RegistrationToken {
    pub token: String,
    pub uses_allowed: Option<i64>,
    pub expiry_time: Option<i64>,
    pub pending: i64,
    pub completed: i64,
}

impl std::fmt::Debug for RegistrationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistrationToken")
            .field("pending", &self.pending)
            .field("completed", &self.completed)
            .finish_non_exhaustive()
    }
}

#[async_trait]
pub trait AdminRegistrationStore: Send + Sync {
    async fn admin_registration_tokens(
        &self,
        digest: Option<&str>,
        valid: Option<bool>,
    ) -> Result<Vec<RegistrationToken>>;
    async fn create_admin_registration_token(
        &self,
        digest: &str,
        token: &str,
        uses: Option<i64>,
        expiry: Option<i64>,
    ) -> Result<bool>;
    async fn update_admin_registration_token(
        &self,
        digest: &str,
        uses: Option<Option<i64>>,
        expiry: Option<Option<i64>>,
    ) -> Result<()>;
    async fn delete_admin_registration_token(&self, digest: &str) -> Result<bool>;
    /// None means this digest does not name a managed invitation.
    async fn reserve_registration_token(
        &self,
        digest: &str,
        session_hash: &str,
        deadline: i64,
    ) -> Result<Option<bool>>;
    /// Gives back a place that was reserved, when the registration came to nothing.
    async fn release_registration_token(&self, digest: &str, session_hash: &str) -> Result<()>;
}

const PENDING: &str = "(SELECT COUNT(*) FROM admin_registration_claims c WHERE c.digest=t.digest AND c.expires_ts>:now)";
const VALID: &str = "(t.expiry_time IS NULL OR t.expiry_time>:now) AND (t.uses_allowed IS NULL OR t.completed+:pending<t.uses_allowed)";

macro_rules! backend {
    ($module:ident,$store:ty,$database:ident,$pool:ident,$write:literal,$clock:literal,$lock:literal,$pg:literal) => {
        pub(crate) mod $module {
            use super::*;
            use sqlx::{AssertSqlSafe, $database, Transaction};

            fn sql(template: &str) -> AssertSqlSafe<String> {
                let expanded = template
                    .replace(":valid", VALID)
                    .replace(":pending", PENDING)
                    .replace(":now", $clock);
                if !$pg {
                    return AssertSqlSafe(expanded);
                }
                let mut sql = String::new();
                for (i, piece) in expanded.split('?').enumerate() {
                    if i > 0 {
                        sql.push_str(&format!("${i}"));
                    }
                    sql.push_str(piece);
                }
                AssertSqlSafe(sql)
            }

            // Serialize quota changes and claims. SQLite takes the writer lock at BEGIN.
            pub(crate) async fn locked(
                tx: &mut Transaction<'_, $database>,
                digest: &str,
            ) -> Result<bool> {
                Ok(sqlx::query_scalar::<_, String>(sql(concat!(
                    "SELECT digest FROM admin_registration_tokens WHERE digest=?",
                    $lock
                )))
                .bind(digest)
                .fetch_optional(&mut **tx)
                .await?
                .is_some())
            }

            pub(crate) async fn spend(
                tx: &mut Transaction<'_, $database>,
                digest: &str,
                session: Option<&str>,
            ) -> Result<bool> {
                // A failed final check rolls the caller's new account and its evidence back together.
                let allowed = if let Some(session) = session {
                    let reserved = sqlx::query(sql(
                        "DELETE FROM admin_registration_claims
                         WHERE digest=? AND session_hash=? AND expires_ts>:now",
                    ))
                    .bind(digest)
                    .bind(session)
                    .execute(&mut **tx)
                    .await?;
                    if reserved.rows_affected() == 0 {
                        return Ok(false);
                    }
                    "UPDATE admin_registration_tokens SET completed=completed+1 WHERE digest=? AND (expiry_time IS NULL OR expiry_time>:now)"
                } else {
                    "UPDATE admin_registration_tokens AS t SET completed=completed+1 WHERE digest=? AND :valid"
                };
                Ok(sqlx::query(sql(allowed))
                    .bind(digest)
                    .execute(&mut **tx)
                    .await?
                    .rows_affected()
                    == 1)
            }

            #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
            #[async_trait]
            impl AdminRegistrationStore for $store {
                async fn admin_registration_tokens(
                    &self,
                    digest: Option<&str>,
                    valid: Option<bool>,
                ) -> Result<Vec<RegistrationToken>> {
                    let mut query = String::from(
                        "SELECT token,uses_allowed,expiry_time,completed,:pending AS pending FROM admin_registration_tokens t WHERE 1=1",
                    );
                    if digest.is_some() {
                        query.push_str(" AND digest=?");
                    }
                    match valid {
                        Some(true) => query.push_str(" AND (:valid)"),
                        Some(false) => query.push_str(" AND NOT (:valid)"),
                        None => (),
                    }
                    query.push_str(" ORDER BY token");
                    let mut q = sqlx::query_as::<_, RegistrationToken>(sql(&query));
                    if let Some(digest) = digest {
                        q = q.bind(digest);
                    }
                    Ok(q.fetch_all(&self.$pool).await?)
                }

                async fn create_admin_registration_token(
                    &self,
                    digest: &str,
                    token: &str,
                    uses: Option<i64>,
                    expiry: Option<i64>,
                ) -> Result<bool> {
                    let result = sqlx::query(sql(
                        "INSERT INTO admin_registration_tokens(digest,token,uses_allowed,expiry_time,completed)
                         SELECT ?,?,?,?,0 WHERE NOT EXISTS (SELECT 1 FROM registration_invitations WHERE digest=?)",
                    ))
                    .bind(digest)
                    .bind(token)
                    .bind(uses)
                    .bind(expiry)
                    .bind(digest)
                    .execute(&self.$pool)
                    .await;
                    match result {
                        Ok(r) => Ok(r.rows_affected() == 1),
                        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(false),
                        Err(e) => Err(e.into()),
                    }
                }
                async fn update_admin_registration_token(
                    &self,
                    digest: &str,
                    uses: Option<Option<i64>>,
                    expiry: Option<Option<i64>>,
                ) -> Result<()> {
                    sqlx::query(sql("UPDATE admin_registration_tokens SET uses_allowed=CASE WHEN ? THEN ? ELSE uses_allowed END, expiry_time=CASE WHEN ? THEN ? ELSE expiry_time END WHERE digest=?"))
                                .bind(uses.is_some()).bind(uses.flatten()).bind(expiry.is_some()).bind(expiry.flatten()).bind(digest).execute(&self.$pool).await?;
                    Ok(())
                }
                async fn delete_admin_registration_token(&self, digest: &str) -> Result<bool> {
                    Ok(
                        sqlx::query(sql("DELETE FROM admin_registration_tokens WHERE digest=?"))
                            .bind(digest)
                            .execute(&self.$pool)
                            .await?
                            .rows_affected()
                            == 1,
                    )
                }
                async fn reserve_registration_token(
                    &self,
                    digest: &str,
                    session: &str,
                    deadline: i64,
                ) -> Result<Option<bool>> {
                    let mut tx = self.$pool.begin_with($write).await?;
                    if !locked(&mut tx, digest).await? {
                        return Ok(None);
                    }
                    sqlx::query(sql(
                        "DELETE FROM admin_registration_claims WHERE digest=? AND expires_ts<=:now",
                    ))
                    .bind(digest)
                    .execute(&mut *tx)
                    .await?;
                    let existing: Option<String> = sqlx::query_scalar(sql(
                        "SELECT digest FROM admin_registration_claims WHERE session_hash=?",
                    ))
                    .bind(session)
                    .fetch_optional(&mut *tx)
                    .await?;
                    if let Some(existing) = existing {
                        let same = existing == digest;
                        tx.commit().await?;
                        return Ok(Some(same));
                    }
                    let reservation = sqlx::query(sql(
                        "INSERT INTO admin_registration_claims(session_hash,digest,expires_ts)
                         SELECT ?,t.digest,? FROM admin_registration_tokens t
                         WHERE t.digest=? AND (:valid) AND ?>:now",
                    ))
                    .bind(session)
                    .bind(deadline)
                    .bind(digest)
                    .bind(deadline)
                    .execute(&mut *tx)
                    .await?;
                    tx.commit().await?;
                    Ok(Some(reservation.rows_affected() == 1))
                }
                async fn release_registration_token(
                    &self,
                    digest: &str,
                    session: &str,
                ) -> Result<()> {
                    sqlx::query(sql(
                        "DELETE FROM admin_registration_claims WHERE digest=? AND session_hash=?",
                    ))
                    .bind(digest)
                    .bind(session)
                    .execute(&self.$pool)
                    .await?;
                    Ok(())
                }
            }
        }
    };
}

backend!(
    pg,
    crate::postgres::PostgresStore,
    Postgres,
    pool,
    "BEGIN",
    "CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000) AS BIGINT)",
    " FOR UPDATE",
    true
);
#[cfg(feature = "sqlite")]
backend!(
    lite,
    crate::sqlite::SqliteStore,
    Sqlite,
    writer,
    "BEGIN IMMEDIATE",
    "CAST(round(unixepoch('subsec')*1000) AS INTEGER)",
    "",
    false
);
#[cfg(feature = "mysql")]
backend!(
    my,
    crate::mysql::MySqlStore,
    MySql,
    pool,
    "START TRANSACTION",
    "(TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(3)) DIV 1000)",
    " FOR UPDATE",
    false
);
