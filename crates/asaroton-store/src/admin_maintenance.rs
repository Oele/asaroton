//! Queries against the local operator task journal.
use async_trait::async_trait;

use crate::{AdminRoomTask, Result};

#[derive(Debug, Default)]
pub struct TaskSelection {
    pub actions: Vec<String>,
    pub statuses: Vec<String>,
    pub resource: Option<String>,
    pub before: Option<i64>,
}

#[derive(Debug, sqlx::FromRow)]
pub struct RedactionCandidate {
    pub event_id: String,
    pub sent_ms: i64,
    pub stream: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct RedactionWindow {
    pub after_ts: Option<i64>,
    pub before_ts: Option<i64>,
    pub cursor: Option<(i64, i64)>,
    pub limit: i64,
}

#[async_trait]
pub trait MaintenanceStore: Send + Sync {
    /// Room and user jobs share a journal. Matrix room IDs and user IDs occupy disjoint namespaces.
    async fn claim_admin_task(
        &self,
        id: &str,
        resource: &str,
        action: &str,
        owner: &str,
    ) -> Result<bool>;
    /// Keeps how far an active task is as its outcome.
    async fn note_admin_task(&self, id: &str, owner: &str, outcome: &str) -> Result<()>;
    /// Without an outcome, the one that was noted last stays.
    async fn finish_admin_task(
        &self,
        id: &str,
        owner: &str,
        status: &str,
        outcome: Option<&str>,
        failure: Option<&str>,
    ) -> Result<bool>;
    async fn owned_active_tasks(&self) -> Result<Vec<(String, String)>>;
    async fn redaction_candidates(
        &self,
        room: &ruma::RoomId,
        user: &ruma::UserId,
        window: RedactionWindow,
    ) -> Result<Vec<RedactionCandidate>>;
    async fn maintenance_tasks(&self, query: &TaskSelection) -> Result<Vec<AdminRoomTask>>;
}

macro_rules! implement_queries {
    ($store:ty, $db:ty, $read:ident, $write:ident, $select:literal, $end_room:literal) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait]
        impl MaintenanceStore for $store {
            async fn claim_admin_task(&self, id: &str, resource: &str, action: &str, owner: &str) -> Result<bool> {
                let mut insert = sqlx::QueryBuilder::<$db>::new(
                    "INSERT INTO admin_room_tasks(task_id, room_id, active_room, action, task_owner, status, updated_ms) VALUES (",
                );
                insert.push_bind(id).push(", ").push_bind(resource).push(", ").push_bind(resource)
                    .push(", ").push_bind(action).push(", ").push_bind(owner)
                    .push(", 'active', ").push_bind(crate::now_ts()).push(")");
                match insert.build().execute(&self.$write).await {
                    Ok(_) => Ok(true),
                    Err(sqlx::Error::Database(e)) if e.is_unique_violation() => Ok(false),
                    Err(e) => Err(e.into()),
                }
            }

            async fn note_admin_task(&self, id: &str, owner: &str, outcome: &str) -> Result<()> {
                let mut sql = sqlx::QueryBuilder::<$db>::new("UPDATE admin_room_tasks SET outcome=");
                sql.push_bind(outcome).push(" WHERE task_id=").push_bind(id)
                    .push(" AND task_owner=").push_bind(owner).push(" AND status='active'");
                sql.build().execute(&self.$write).await?;
                Ok(())
            }

            async fn finish_admin_task(&self, id: &str, owner: &str, status: &str,
                outcome: Option<&str>, failure: Option<&str>) -> Result<bool> {
                let mut sql = sqlx::QueryBuilder::<$db>::new("UPDATE admin_room_tasks SET status=");
                sql.push_bind(status).push(", outcome=COALESCE(").push_bind(outcome).push(", outcome)")
                    .push(", failure=").push_bind(failure).push(", updated_ms=").push_bind(crate::now_ts())
                    .push(", active_room=NULL WHERE task_id=").push_bind(id)
                    .push(" AND task_owner=").push_bind(owner)
                    .push(" AND status='active' AND active_room IS NOT NULL");
                Ok(sql.build().execute(&self.$write).await?.rows_affected() == 1)
            }

            async fn owned_active_tasks(&self) -> Result<Vec<(String, String)>> {
                Ok(sqlx::query_as("SELECT task_id, task_owner FROM admin_room_tasks WHERE active_room IS NOT NULL AND task_owner IS NOT NULL")
                    .fetch_all(&self.$read).await?)
            }

            async fn redaction_candidates(
                &self,
                room: &ruma::RoomId,
                user: &ruma::UserId,
                window: RedactionWindow,
            ) -> Result<Vec<RedactionCandidate>> {
                let mut query = sqlx::QueryBuilder::<$db>::new($select);
                query
                    .push_bind(room.as_str())
                    .push($end_room)
                    .push(" AND e.sender = ")
                    .push_bind(user.as_str());
                query.push(" AND NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier AND e.original_json IS NULL
                                     AND e.event_type <> 'm.room.redaction'");
                if let Some(after) = window.after_ts {
                    query.push(" AND e.origin_server_ts >= ").push_bind(after);
                }
                if let Some(before) = window.before_ts {
                    query.push(" AND e.origin_server_ts <= ").push_bind(before);
                }
                if let Some((sent, stream)) = window.cursor {
                    query
                        .push(" AND (e.origin_server_ts, e.stream_ordering) < (")
                        .push_bind(sent)
                        .push(", ")
                        .push_bind(stream)
                        .push(")");
                }
                query
                    .push(" ORDER BY e.origin_server_ts DESC, e.stream_ordering DESC LIMIT ")
                    .push_bind(window.limit);
                Ok(query
                    .build_query_as()
                    .fetch_all(&self.$read)
                    .await?)
            }

            async fn maintenance_tasks(&self, selection: &TaskSelection) -> Result<Vec<AdminRoomTask>> {
                let mut sql = sqlx::QueryBuilder::<$db>::new(
                    "SELECT task_id, room_id, action, status, updated_ms, outcome, failure
                             FROM admin_room_tasks WHERE 1=1",
                );
                for (column, values) in [
                    ("action", &selection.actions),
                    ("status", &selection.statuses),
                ] {
                    if !values.is_empty() {
                        sql.push(" AND ").push(column).push(" IN (");
                        let mut parameters = sql.separated(", ");
                        for value in values {
                            parameters.push_bind(value);
                        }
                        sql.push(")");
                    }
                }
                if let Some(resource) = &selection.resource {
                    sql.push(" AND room_id = ").push_bind(resource);
                }
                if let Some(before) = selection.before {
                    sql.push(" AND updated_ms <= ").push_bind(before);
                }
                sql.push(" ORDER BY updated_ms, task_id");
                Ok(sql
                    .build_query_as()
                    .fetch_all(&self.$read)
                    .await?)
            }
        }
    };
}

implement_queries!(
    crate::PostgresStore,
    sqlx::Postgres,
    pool,
    pool,
    "SELECT e.event_id, e.origin_server_ts AS sent_ms, e.stream_ordering AS stream FROM events e
       JOIN rooms r ON r.room_id = e.room_id WHERE e.room_id = ",
    ""
);
#[cfg(feature = "sqlite")]
implement_queries!(
    crate::sqlite::SqliteStore,
    sqlx::Sqlite,
    readers,
    writer,
    "SELECT e.event_id, e.origin_server_ts AS sent_ms, e.stream_ordering AS stream FROM events e
       JOIN rooms r ON r.room_id = e.room_id WHERE e.room_id = ",
    ""
);
#[cfg(feature = "mysql")]
implement_queries!(crate::mysql::MySqlStore, sqlx::MySql, pool, pool,
    "SELECT CONVERT(e.event_id USING utf8mb4) AS event_id, e.origin_server_ts AS sent_ms, e.stream_ordering AS stream
     FROM events e WHERE e.room_pk=(SELECT r.id FROM rooms r JOIN (SELECT ",
    " AS target) a ON r.room_hash=UNHEX(SHA2(a.target,256)) AND r.room_id=a.target)");
