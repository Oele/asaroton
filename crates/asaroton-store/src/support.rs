//! An operator needs both a current administrative session and a user-approved diagnostic ticket.
use async_trait::async_trait;
use serde::Serialize;

#[derive(sqlx::FromRow)]
pub struct SupportRequest {
    pub request_id: String,
    pub account_id: String,
    pub operator_id: String,
    pub operator_session: String,
    pub reason: String,
    pub phase: String,
    pub requested_ts: i64,
    pub expires_ts: i64,
    pub decided_ts: Option<i64>,
    pub issued_ts: Option<i64>,
    pub closed_ts: Option<i64>,
    pub closed_by: Option<String>,
}

#[derive(Debug, sqlx::FromRow, Serialize)]
pub struct SupportRead {
    pub read_ts: i64,
    pub operation: String,
    pub room_id: Option<String>,
}

#[derive(Clone)]
pub enum SupportUpdate<'a> {
    Approve,
    Decline(&'a str),
    Issue(&'a str),
    Revoke(&'a str),
}

impl std::fmt::Debug for SupportRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SupportRequest")
            .field("request_id", &self.request_id)
            .field("phase", &self.phase)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SupportUpdate<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Approve => "Approve",
            Self::Decline(_) => "Decline",
            Self::Issue(_) => "Issue",
            Self::Revoke(_) => "Revoke",
        })
    }
}

#[async_trait]
pub trait SupportStore: Send + Sync {
    async fn create_support_request(&self, request: &SupportRequest) -> crate::Result<()>;
    async fn support_request(&self, id: &str) -> crate::Result<Option<SupportRequest>>;
    async fn account_support_requests(&self, account: &str) -> crate::Result<Vec<SupportRequest>>;
    async fn update_support_request(
        &self,
        id: &str,
        change: SupportUpdate<'_>,
        now: i64,
    ) -> crate::Result<bool>;
    async fn record_support_read(
        &self,
        id: &str,
        ticket_digest: &str,
        read: &SupportRead,
    ) -> crate::Result<bool>;
    async fn support_reads(&self, id: &str) -> crate::Result<Vec<SupportRead>>;
}

pub(crate) const COLUMNS: &str = "SELECT request_id,account_id,operator_id,operator_session,reason,phase,requested_ts,expires_ts,decided_ts,issued_ts,closed_ts,closed_by FROM support_requests";

macro_rules! support_store {
    ($store:ident,$driver:ident,$reader:ident,$writer:ident) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::SupportStore for $store {
            async fn create_support_request(&self, r: &crate::SupportRequest) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new("INSERT INTO support_requests(request_id,account_id,operator_id,operator_session,reason,phase,requested_ts,expires_ts) VALUES (");
                q.push_bind(&r.request_id).push(",").push_bind(&r.account_id).push(",").push_bind(&r.operator_id)
                    .push(",").push_bind(&r.operator_session).push(",").push_bind(&r.reason).push(",'pending',")
                    .push_bind(r.requested_ts).push(",").push_bind(r.expires_ts).push(")");
                q.build().execute(&self.$writer).await?;
                Ok(())
            }

            async fn support_request(&self, id: &str) -> crate::Result<Option<crate::SupportRequest>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(crate::support::COLUMNS);
                q.push(" WHERE request_id=").push_bind(id);
                Ok(q.build_query_as().fetch_optional(&self.$reader).await?)
            }

            async fn account_support_requests(&self, account: &str) -> crate::Result<Vec<crate::SupportRequest>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(crate::support::COLUMNS);
                q.push(" WHERE account_id=").push_bind(account).push(" ORDER BY requested_ts DESC,request_id DESC LIMIT 100");
                Ok(q.build_query_as().fetch_all(&self.$reader).await?)
            }

            async fn update_support_request(&self, id: &str, change: crate::SupportUpdate<'_>, now: i64) -> crate::Result<bool> {
                use crate::SupportUpdate::*;
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE support_requests SET ");
                let previous = match change {
                    Approve => {
                        q.push("phase='approved',decided_ts=").push_bind(now);
                        "('pending')"
                    }
                    Decline(actor) => {
                        q.push("phase='declined',decided_ts=").push_bind(now).push(",closed_ts=").push_bind(now).push(",closed_by=").push_bind(actor);
                        "('pending')"
                    }
                    Issue(digest) => {
                        q.push("phase='issued',issued_ts=").push_bind(now).push(",ticket_digest=").push_bind(digest);
                        "('approved')"
                    }
                    Revoke(actor) => {
                        q.push("phase='revoked',ticket_digest=NULL,closed_ts=").push_bind(now).push(",closed_by=").push_bind(actor);
                        "('pending','approved','issued')"
                    }
                };
                q.push(" WHERE request_id=").push_bind(id).push(" AND phase IN ").push(previous).push(" AND expires_ts>").push_bind(now);
                Ok(q.build().execute(&self.$writer).await?.rows_affected()==1)
            }

            async fn record_support_read(&self, id: &str, digest: &str, read: &crate::SupportRead) -> crate::Result<bool> {
                // Commit an audit record only for a currently valid ticket. A diagnostic result may
                // leave the process only after this succeeds, including when a revoke races the read.
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new("INSERT INTO support_reads(request_id,read_ts,operation,room_id) SELECT request_id,");
                q.push_bind(read.read_ts).push(",").push_bind(&read.operation).push(",").push_bind(read.room_id.as_deref())
                    .push(" FROM support_requests WHERE request_id=").push_bind(id).push(" AND ticket_digest=").push_bind(digest)
                    .push(" AND phase='issued' AND expires_ts>").push_bind(read.read_ts);
                Ok(q.build().execute(&self.$writer).await?.rows_affected()==1)
            }

            async fn support_reads(&self, id: &str) -> crate::Result<Vec<crate::SupportRead>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new("SELECT read_ts,operation,room_id FROM support_reads WHERE request_id=");
                q.push_bind(id).push(" ORDER BY seq DESC LIMIT 100");
                Ok(q.build_query_as().fetch_all(&self.$reader).await?)
            }
        }
    };
}
pub(crate) use support_store;
