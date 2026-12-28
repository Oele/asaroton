//! An individual administrator-set expiry can be paired with mailbox-confirmed renewal.
use async_trait::async_trait;
use ruma::UserId;

use crate::Result;

#[async_trait]
pub trait RenewalStore: Send + Sync {
    async fn configure_validity(&self, user: &UserId, deadline: i64, mail: bool) -> Result<()>;
    async fn due_renewals(&self, now: i64, through: i64) -> Result<Vec<String>>;
    async fn reserve_renewal_mail(
        &self,
        user: &UserId,
        claim: &RenewalMail<'_>,
    ) -> Result<RenewalRequest>;
    async fn renewal_mail_sent(&self, digest: &str) -> Result<()>;
    async fn confirm_renewal(
        &self,
        digest: &str,
        now: i64,
        next_deadline: i64,
    ) -> Result<Option<String>>;
}

/// What comes of the request for a renewal mail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewalRequest {
    /// The link is noted. The mail goes to this address.
    SendTo(String),
    /// The account does not expire.
    NoDeadline,
    /// It does, but later than [`RenewalMail::through`].
    TooEarly,
    /// It has no email address, or is locked or deactivated.
    NoAddress,
    /// The administrator has set that it gets none.
    MailsAreOff,
    /// It was asked for before. A user can do that again at this time, the server only for
    /// another deadline.
    AskedBefore(i64),
}

pub struct RenewalMail<'a> {
    pub digest: &'a str,
    pub now: i64,
    pub retry_after: i64,
    pub expires: i64,
    pub through: i64,
    pub user_requested: bool,
}

impl std::fmt::Debug for RenewalMail<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RenewalMail")
            .field("expires", &self.expires)
            .field("user_requested", &self.user_requested)
            .finish_non_exhaustive()
    }
}

macro_rules! renewal_store {
    ($module:ident,$store:ty,$database:ident,$reader:ident,$writer:ident,$pk:literal,$uk:literal,$account:literal,$uid:literal,$address:literal,$pg:literal,$ignore:literal,$suffix:literal,$begin:literal,$lock:literal) => {
        mod $module {
            use super::*;
            use sqlx::AssertSqlSafe;
            use std::fmt::Write;

            fn sql(template: &str) -> AssertSqlSafe<String> {
                let expanded = template.replace(":account", $account).replace(":pk", $pk)
                    .replace(":uk", $uk).replace(":uid", $uid).replace(":address", $address);
                if !$pg { return AssertSqlSafe(expanded); }
                let mut out = String::new();
                for (i, section) in expanded.split('?').enumerate() {
                    if i != 0 { let _ = write!(out, "${i}"); }
                    out.push_str(section);
                }
                AssertSqlSafe(out)
            }

            #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
            #[async_trait]
            impl RenewalStore for $store {
                async fn configure_validity(&self, user: &UserId, deadline: i64, mail: bool) -> Result<()> {
                    // Every writer takes the validity row before editing its outstanding link.
                    let mut tx = self.$writer.begin_with($begin).await?;
                    sqlx::query(sql(concat!("INSERT INTO admin_account_validity (:pk,deadline) VALUES ((:account),?) ",$suffix)))
                        .bind(user.as_str()).bind(user.as_str()).bind(deadline).execute(&mut *tx).await?;
                    sqlx::query(sql("DELETE FROM account_renewals WHERE :pk=(:account) AND
                        (NOT ? OR token_deadline<>? OR sent_for<>?)"))
                        .bind(user.as_str()).bind(user.as_str()).bind(mail).bind(deadline).bind(deadline).execute(&mut *tx).await?;
                    if mail {
                        sqlx::query(sql(concat!("INSERT INTO account_renewals (:pk) VALUES ((:account)) ",$ignore)))
                            .bind(user.as_str()).bind(user.as_str()).execute(&mut *tx).await?;
                    }
                    tx.commit().await?;
                    Ok(())
                }

                async fn due_renewals(&self, now: i64, through: i64) -> Result<Vec<String>> {
                    Ok(sqlx::query_scalar(sql("SELECT :uid FROM account_renewals r
                        JOIN admin_account_validity v ON v.:pk=r.:pk JOIN users u ON u.:uk=r.:pk
                        WHERE NOT u.is_locked AND NOT u.is_deactivated AND v.deadline<=?
                        AND (r.sent_for IS NULL OR r.sent_for<>v.deadline) AND r.retry_after<=?
                        AND EXISTS(SELECT 1 FROM user_threepids p WHERE p.:pk=r.:pk AND p.medium='email')
                        ORDER BY r.retry_after,v.deadline,r.:pk LIMIT 32"))
                        .bind(through).bind(now).fetch_all(&self.$reader).await?)
                }

                async fn reserve_renewal_mail(&self, user: &UserId, claim: &RenewalMail<'_>) -> Result<RenewalRequest> {
                    let mut tx = self.$writer.begin_with($begin).await?;
                    let deadline: Option<i64> = sqlx::query_scalar(sql(concat!(
                        "SELECT deadline FROM admin_account_validity WHERE :pk=(:account)",$lock)))
                        .bind(user.as_str()).bind(user.as_str()).fetch_optional(&mut *tx).await?;
                    let Some(deadline) = deadline else { return Ok(RenewalRequest::NoDeadline); };
                    if deadline > claim.through { return Ok(RenewalRequest::TooEarly); }
                    let address: Option<(String, i64)> = sqlx::query_as(sql(
                        "SELECT :address, p.added_at FROM user_threepids p JOIN users u ON p.:pk=u.:uk
                        WHERE p.:pk=(:account) AND p.medium='email' AND NOT u.is_deactivated AND NOT u.is_locked
                        ORDER BY p.added_at,p.address LIMIT 1"))
                        .bind(user.as_str()).bind(user.as_str()).fetch_optional(&mut *tx).await?;
                    let Some((address, added_at)) = address else { return Ok(RenewalRequest::NoAddress); };
                    let changed=sqlx::query(sql("UPDATE account_renewals SET token_digest=?,recipient=?,address_added=?,
                        token_deadline=?,token_expires=?,retry_after=? WHERE :pk=(:account) AND retry_after<=?
                        AND (? OR sent_for IS NULL OR sent_for<>?)"))
                        .bind(claim.digest).bind(&address).bind(added_at).bind(deadline).bind(claim.expires)
                        .bind(claim.retry_after).bind(user.as_str()).bind(user.as_str()).bind(claim.now)
                        .bind(claim.user_requested).bind(deadline).execute(&mut *tx).await?.rows_affected();
                    if changed == 1 {
                        tx.commit().await?;
                        return Ok(RenewalRequest::SendTo(address));
                    }
                    let again: Option<i64> = sqlx::query_scalar(sql(
                        "SELECT retry_after FROM account_renewals WHERE :pk=(:account)"))
                        .bind(user.as_str()).bind(user.as_str()).fetch_optional(&mut *tx).await?;
                    Ok(again.map_or(RenewalRequest::MailsAreOff, RenewalRequest::AskedBefore))
                }

                async fn renewal_mail_sent(&self, digest: &str) -> Result<()> {
                    sqlx::query(sql("UPDATE account_renewals SET sent_for=token_deadline WHERE token_digest=?"))
                        .bind(digest).execute(&self.$writer).await?;
                    Ok(())
                }

                async fn confirm_renewal(&self, digest: &str, now: i64, next_deadline: i64) -> Result<Option<String>> {
                    // Identify the owner first. All token, mailbox and expiry conditions are checked
                    // again under the same validity-row lock used by a concurrent operator update.
                    let owner: Option<String> = sqlx::query_scalar(sql("SELECT :uid FROM account_renewals r
                        JOIN users u ON u.:uk=r.:pk WHERE r.token_digest=?")).bind(digest)
                        .fetch_optional(&self.$writer).await?;
                    let Some(owner) = owner else { return Ok(None); };
                    let mut tx = self.$writer.begin_with($begin).await?;
                    let deadline: Option<i64> = sqlx::query_scalar(sql(concat!(
                        "SELECT deadline FROM admin_account_validity WHERE :pk=(:account)",$lock)))
                        .bind(&owner).bind(&owner).fetch_optional(&mut *tx).await?;
                    let Some(deadline) = deadline else { return Ok(None); };
                    let affected = sqlx::query(sql("UPDATE account_renewals SET token_digest=NULL,recipient=NULL,
                        address_added=NULL,token_deadline=NULL,token_expires=NULL,retry_after=0,sent_for=NULL
                        WHERE :pk=(:account) AND token_digest=? AND token_expires>? AND token_deadline=?
                        AND EXISTS (SELECT 1 FROM user_threepids p JOIN users u ON u.:uk=p.:pk
                            WHERE p.:pk=account_renewals.:pk AND p.medium='email' AND p.address=account_renewals.recipient
                            AND p.added_at=account_renewals.address_added AND NOT u.is_deactivated AND NOT u.is_locked)"))
                        .bind(&owner).bind(&owner).bind(digest).bind(now).bind(deadline).execute(&mut *tx).await?.rows_affected();
                    if affected == 0 { return Ok(None); }
                    sqlx::query(sql("UPDATE admin_account_validity SET deadline=? WHERE :pk=(:account)"))
                        .bind(next_deadline).bind(&owner).bind(&owner).execute(&mut *tx).await?;
                    tx.commit().await?;
                    Ok(Some(owner))
                }
            }
        }
    };
}

// The two bound account values are identical. MySQL additionally uses the indexed ID hash.
renewal_store!(
    pg,
    crate::PostgresStore,
    Postgres,
    pool,
    pool,
    "user_id",
    "user_id",
    "SELECT user_id FROM users WHERE user_id=? AND user_id=?",
    "u.user_id",
    "p.address",
    true,
    "ON CONFLICT (user_id) DO NOTHING",
    "ON CONFLICT (user_id) DO UPDATE SET deadline=EXCLUDED.deadline",
    "BEGIN",
    " FOR UPDATE"
);
#[cfg(feature = "sqlite")]
renewal_store!(
    sqlite,
    crate::sqlite::SqliteStore,
    Sqlite,
    readers,
    writer,
    "user_id",
    "user_id",
    "SELECT user_id FROM users WHERE user_id=? AND user_id=?",
    "u.user_id",
    "p.address",
    false,
    "ON CONFLICT (user_id) DO NOTHING",
    "ON CONFLICT (user_id) DO UPDATE SET deadline=EXCLUDED.deadline",
    "BEGIN IMMEDIATE",
    ""
);
#[cfg(feature = "mysql")]
renewal_store!(
    mysql,
    crate::mysql::MySqlStore,
    MySql,
    pool,
    pool,
    "user_pk",
    "id",
    "SELECT id FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
    "CONVERT(u.user_id USING utf8mb4)",
    "CONVERT(p.address USING utf8mb4)",
    false,
    "ON DUPLICATE KEY UPDATE user_pk=account_renewals.user_pk",
    "AS incoming ON DUPLICATE KEY UPDATE deadline=incoming.deadline",
    "BEGIN",
    " FOR UPDATE"
);
