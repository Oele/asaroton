//! Durable, operator-requested maintenance for the room and user directory read paths.
use async_trait::async_trait;
use serde::Serialize;

#[derive(Debug, PartialEq, Eq, sqlx::FromRow, Serialize)]
pub struct BackgroundJob {
    pub job_name: String,
    pub phase: String,
    pub requested_ts: i64,
    pub cursor_pos: i64,
    pub end_pos: i64,
    pub item_count: i64,
    pub elapsed_ms: i64,
    pub mismatches: i64,
    pub repaired: i64,
    pub failure: Option<String>,
}

#[async_trait]
pub trait BackgroundStore: Send + Sync {
    async fn background_enabled(&self) -> crate::Result<bool>;
    async fn set_background_enabled(&self, enabled: bool) -> crate::Result<()>;
    async fn background_jobs(&self) -> crate::Result<Vec<BackgroundJob>>;
    async fn enqueue_background_job(&self, job: &str) -> crate::Result<bool>;
    /// Write down how far a job is that is not done by [`Self::background_step`]: its phase,
    /// positions, counts and time.
    async fn record_background_job(&self, job: &BackgroundJob) -> crate::Result<()>;
    /// Do at most one batch with an exclusive database lock, including its checkpoint.
    async fn background_step(&self) -> crate::Result<bool>;
}

pub(crate) const JOBS: &str = "SELECT job_name,phase,requested_ts,cursor_pos,end_pos,item_count,elapsed_ms,mismatches,repaired,failure FROM background_jobs";

#[derive(sqlx::FromRow)]
pub(crate) struct DirectoryEntry {
    pub(crate) position: i64,
    expected_user: Option<String>,
    member_json: Option<String>,
    pub(crate) actual_user: Option<String>,
    membership: Option<String>,
    display_name: Option<String>,
    avatar_url: Option<String>,
}

#[derive(Debug)]
pub(crate) enum Comparison {
    Skip,
    Matches,
    Repair,
    Unresolved,
}

pub(crate) struct DirectoryProfile {
    pub(crate) name: Option<String>,
    pub(crate) avatar: Option<String>,
}

impl DirectoryProfile {
    /// Apply the membership writer's exact text normalization to the effective PDU.
    /// Redaction changes the effective JSON, so the saved original is never used here.
    pub(crate) fn from_member(raw: &str, user: &str) -> Option<Self> {
        let pdu: serde_json::Value = asaroton_core::canonical::value_from_stored(raw).ok()?;
        if pdu["state_key"].as_str() != Some(user)
            || pdu["type"] != "m.room.member"
            || pdu["content"]["membership"] != "join"
        {
            return None;
        }
        let text = |key: &str| pdu["content"][key].as_str().map(|s| s.replace('\0', ""));
        Some(Self {
            name: text("displayname"),
            avatar: text("avatar_url"),
        })
    }
}

impl DirectoryEntry {
    pub(crate) fn check(&self) -> Comparison {
        let profile = self
            .expected_user
            .as_deref()
            .zip(self.member_json.as_deref())
            .and_then(|(user, raw)| DirectoryProfile::from_member(raw, user));
        let actual = self.membership.as_deref() == Some("join");
        match (profile, actual) {
            (None, false) => Comparison::Skip,
            (Some(p), true) if self.actual_user == self.expected_user => {
                if p.name == self.display_name && p.avatar == self.avatar_url {
                    Comparison::Matches
                } else {
                    Comparison::Repair
                }
            }
            _ => Comparison::Unresolved,
        }
    }
}

pub(crate) const LOCK_CURRENT: &str = "SELECT e.json FROM events e
    JOIN current_state_events c ON c.room_id=e.room_id AND c.event_type=e.event_type AND c.state_key=e.state_key AND c.event_id=e.event_id
    JOIN room_memberships m ON m.room_id=c.room_id AND m.user_id=c.state_key AND m.event_id=c.event_id
    WHERE e.event_type='m.room.member' AND m.membership='join' AND e.stream_ordering=";
pub(crate) const CHECK_EVENT: &str = " AND EXISTS (SELECT 1 FROM events e WHERE e.event_id=room_memberships.event_id AND e.room_id=room_memberships.room_id AND e.stream_ordering=";

#[cfg(feature = "mysql")]
pub(crate) const MYSQL_LOCK_CURRENT: &str = "SELECT e.json FROM events e
    JOIN current_state_events c ON c.event_pk=e.id AND c.room_pk=e.room_pk AND c.event_type=e.event_type AND c.state_key=e.state_key
    JOIN room_memberships m ON m.event_pk=e.id AND m.room_pk=c.room_pk AND m.user_id=c.state_key
    WHERE e.event_type='m.room.member' AND m.membership='join' AND e.stream_ordering=";
#[cfg(feature = "mysql")]
pub(crate) const MYSQL_CHECK_EVENT: &str = " AND EXISTS (SELECT 1 FROM events e WHERE e.id=room_memberships.event_pk AND e.room_pk=room_memberships.room_pk AND e.stream_ordering=";

// Scanning by stream position bounds database work even when a large history has very
// few current memberships. Only an applicable current member PDU is transferred.
pub(crate) const fn directory_sql() -> &'static str {
    "SELECT e.stream_ordering AS position,c.state_key AS expected_user,
        CASE WHEN c.state_key IS NOT NULL THEN e.json END AS member_json,
        m.user_id AS actual_user,m.membership,m.display_name,m.avatar_url
     FROM events e
     LEFT JOIN current_state_events c ON e.event_type='m.room.member'
        AND c.room_id=e.room_id AND c.event_type=e.event_type AND c.state_key=e.state_key AND c.event_id=e.event_id
     LEFT JOIN room_memberships m ON e.event_type='m.room.member'
        AND m.room_id=e.room_id AND m.user_id=e.state_key AND m.event_id=e.event_id
     WHERE 1=1"
}

#[cfg(feature = "mysql")]
pub(crate) const fn mysql_directory_sql() -> &'static str {
    "SELECT e.stream_ordering AS position,CONVERT(c.state_key USING utf8mb4) AS expected_user,
        CASE WHEN c.event_pk IS NOT NULL THEN e.json END AS member_json,
        CONVERT(m.user_id USING utf8mb4) AS actual_user,m.membership,m.display_name,m.avatar_url
     FROM events e
     LEFT JOIN current_state_events c ON e.event_type='m.room.member' AND c.event_pk=e.id
     LEFT JOIN room_memberships m ON e.event_type='m.room.member' AND m.event_pk=e.id
     WHERE 1=1"
}

pub(crate) struct Step {
    pub(crate) cursor: i64,
    pub(crate) checked: i64,
    pub(crate) mismatches: i64,
    pub(crate) repaired: i64,
    pub(crate) done: bool,
}

impl Step {
    pub(crate) fn directory(cursor: i64, end: i64, batch: &[DirectoryEntry]) -> Self {
        let last = batch.last().map_or(cursor, |row| row.position);
        Self {
            cursor: last,
            checked: 0,
            mismatches: 0,
            repaired: 0,
            done: batch.len() < 128 || last >= end,
        }
    }
    fn table(cursor: i64, count: i64) -> Self {
        Self {
            cursor: cursor + 1,
            checked: 1,
            mismatches: 0,
            repaired: 0,
            done: cursor + 1 >= count,
        }
    }
}

const PG_ANALYZE: [&str; 8] = [
    "ANALYZE events",
    "ANALYZE room_memberships",
    "ANALYZE current_state_events",
    "ANALYZE state_groups",
    "ANALYZE receipts",
    "ANALYZE event_search",
    "ANALYZE forward_extremities",
    "ANALYZE missing_events",
];
pub(crate) async fn analyze_postgres(
    conn: &mut sqlx::PgConnection,
    _pool: &sqlx::PgPool,
    cursor: i64,
) -> crate::Result<Step> {
    let i = usize::try_from(cursor)
        .ok()
        .and_then(|i| PG_ANALYZE.get(i))
        .ok_or_else(|| crate::Error::Corrupt("Invalid PostgreSQL maintenance cursor".into()))?;
    sqlx::query(*i).execute(conn).await?;
    Ok(Step::table(cursor, 8))
}
#[cfg(feature = "sqlite")]
pub(crate) async fn analyze_sqlite(
    conn: &mut sqlx::SqliteConnection,
    _pool: &sqlx::SqlitePool,
    cursor: i64,
) -> crate::Result<Step> {
    // These indexes are used by the live state, membership and storage-size reads.
    const TABLES: [&str; 4] = [
        "ANALYZE events",
        "ANALYZE current_state_events",
        "ANALYZE room_memberships",
        "ANALYZE state_groups",
    ];
    let command = usize::try_from(cursor)
        .ok()
        .and_then(|i| TABLES.get(i))
        .ok_or_else(|| crate::Error::Corrupt("Invalid SQLite maintenance cursor".into()))?;
    sqlx::query(*command).execute(conn).await?;
    Ok(Step::table(cursor, 4))
}
#[cfg(feature = "mysql")]
pub(crate) async fn analyze_mysql(
    _conn: &mut sqlx::MySqlConnection,
    pool: &sqlx::MySqlPool,
    cursor: i64,
) -> crate::Result<Step> {
    use sqlx::{Connection, Row};
    const TABLES: [&str; 4] = [
        "ANALYZE TABLE events",
        "ANALYZE TABLE current_state_events",
        "ANALYZE TABLE room_memberships",
        "ANALYZE TABLE state_groups",
    ];
    let command = usize::try_from(cursor)
        .ok()
        .and_then(|i| TABLES.get(i))
        .ok_or_else(|| crate::Error::Corrupt("Invalid MySQL maintenance cursor".into()))?;
    // ANALYZE TABLE commits implicitly. Keep the queue-row lock on the original connection.
    // A restart before that checkpoint can safely repeat this idempotent ANALYZE.
    let mut statistics = sqlx::MySqlConnection::connect_with(&pool.connect_options()).await?;
    let statuses = sqlx::query(*command).fetch_all(&mut statistics).await?;
    let mut ok = false;
    for row in statuses {
        let kind: String = row.try_get("Msg_type")?;
        let text: String = row.try_get("Msg_text")?;
        if kind == "error" {
            return Err(crate::Error::Corrupt(
                "MySQL could not analyze a room statistics table".into(),
            ));
        }
        ok |= kind == "status" && text == "OK";
    }
    if !ok {
        return Err(crate::Error::Corrupt(
            "MySQL did not confirm updated room statistics".into(),
        ));
    }
    Ok(Step::table(cursor, 4))
}

macro_rules! background_store {
    ($store:ident,$driver:ident,$reader:ident,$writer:ident,$directory:ident,$analyze:ident,$table_count:literal,$lock_sql:ident,$check:ident,$lock:literal) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::BackgroundStore for $store {
            async fn background_enabled(&self) -> crate::Result<bool> {
                Ok(
                    sqlx::query_scalar("SELECT enabled FROM background_control WHERE singleton=1")
                        .fetch_one(&self.$reader)
                        .await?,
                )
            }
            async fn set_background_enabled(&self, enabled: bool) -> crate::Result<()> {
                let mut q =
                    sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_control SET enabled=");
                q.push_bind(enabled).push(" WHERE singleton=1");
                q.build().execute(&self.$writer).await?;
                Ok(())
            }
            async fn background_jobs(&self) -> crate::Result<Vec<crate::BackgroundJob>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(crate::background::JOBS);
                q.push(" ORDER BY requested_ts,job_name");
                Ok(q.build_query_as().fetch_all(&self.$reader).await?)
            }
            async fn enqueue_background_job(&self, name: &str) -> crate::Result<bool> {
                let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "UPDATE background_jobs SET phase='queued',cursor_pos=0,item_count=0,elapsed_ms=0,mismatches=0,repaired=0,failure=NULL,end_pos=",
                );
                if name == "regenerate_directory" {
                    q.push("(SELECT COALESCE(MAX(stream_ordering),0) FROM events)");
                } else {
                    q.push_bind($table_count);
                }
                q.push(",requested_ts=")
                    .push_bind(crate::now_ts())
                    .push(" WHERE job_name=")
                    .push_bind(name)
                    .push(" AND phase IN ('idle','complete','failed')");
                Ok(q.build().execute(&self.$writer).await?.rows_affected() == 1)
            }
            async fn record_background_job(&self, job: &crate::BackgroundJob) -> crate::Result<()> {
                let mut q =
                    sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_jobs SET phase=");
                q.push_bind(&job.phase)
                    .push(",cursor_pos=")
                    .push_bind(job.cursor_pos)
                    .push(",end_pos=")
                    .push_bind(job.end_pos)
                    .push(",item_count=")
                    .push_bind(job.item_count)
                    .push(",elapsed_ms=")
                    .push_bind(job.elapsed_ms)
                    .push(",mismatches=")
                    .push_bind(job.mismatches)
                    .push(" WHERE job_name=")
                    .push_bind(&job.job_name);
                q.build().execute(&self.$writer).await?;
                Ok(())
            }
            async fn background_step(&self) -> crate::Result<bool> {
                use crate::background::{DirectoryEntry, Step};
                use sqlx::Acquire as _;
                // No writer lock while idle, including on SQLite.
                let pending:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM background_jobs j JOIN background_control c ON c.singleton=1 WHERE c.enabled AND j.job_name IN ('populate_stats_process_rooms','regenerate_directory') AND j.phase IN ('queued','active'))")
                                    .fetch_one(&self.$reader).await?;
                if !pending {
                    return Ok(false);
                }
                let mut tx = self.$writer.begin().await?;
                // This writes a fixed row even when two server instances see the same work.
                // SQLite acquires its write lock before reading any transaction snapshot.
                sqlx::query("UPDATE background_control SET enabled=enabled WHERE singleton=1")
                    .execute(&mut *tx)
                    .await?;
                let mut pick = sqlx::QueryBuilder::<sqlx::$driver>::new(crate::background::JOBS);
                pick.push(" WHERE (SELECT enabled FROM background_control WHERE singleton=1) AND job_name IN ('populate_stats_process_rooms','regenerate_directory') AND phase IN ('active','queued') ORDER BY CASE phase WHEN 'active' THEN 0 ELSE 1 END, requested_ts,job_name LIMIT 1");
                let Some(job) = pick
                    .build_query_as::<crate::BackgroundJob>()
                    .fetch_optional(&mut *tx)
                    .await?
                else {
                    tx.rollback().await?;
                    return Ok(false);
                };
                let begin = std::time::Instant::now();
                let mut batch = tx.begin().await?;
                let result: crate::Result<Step> = async {
                    if job.job_name == "populate_stats_process_rooms" {
                        crate::background::$analyze(&mut batch, &self.$writer, job.cursor_pos).await
                    } else {
                        let mut q =
                            sqlx::QueryBuilder::<sqlx::$driver>::new(crate::background::$directory());
                        if job.phase == "active" {
                            q.push(" AND e.stream_ordering>").push_bind(job.cursor_pos);
                        }
                        q.push(" AND e.stream_ordering<=")
                            .push_bind(job.end_pos)
                            .push(" ORDER BY e.stream_ordering LIMIT 128");
                        let rows = q
                            .build_query_as::<DirectoryEntry>()
                            .fetch_all(&mut *batch)
                            .await?;
                        let mut step = Step::directory(job.cursor_pos, job.end_pos, &rows);
                        for row in &rows {
                            use crate::background::{Comparison, DirectoryProfile};
                            match row.check() {
                                Comparison::Skip => continue,
                                Comparison::Matches => (),
                                Comparison::Unresolved => step.mismatches += 1,
                                Comparison::Repair => {
                                    let user = row.actual_user.as_deref().ok_or_else(|| {
                                        crate::Error::Corrupt("Missing membership projection owner.".into())
                                    })?;
                                    // Lock effective PDU, current state and the exact projected member together.
                                    // SQLite already has the writer transaction. The other engines re-read
                                    // this triple with row locks, also excluding a concurrent redaction.
                                    let mut read = sqlx::QueryBuilder::<sqlx::$driver>::new(
                                        crate::background::$lock_sql,
                                    );
                                    read.push_bind(row.position)
                                        .push(" AND m.user_id=")
                                        .push_bind(user)
                                        .push($lock);
                                    let Some(raw): Option<String> = read
                                        .build_query_scalar()
                                        .fetch_optional(&mut *batch)
                                        .await?
                                    else {
                                        // An actual membership update superseded this version since the scan.
                                        continue;
                                    };
                                    if let Some(profile) = DirectoryProfile::from_member(&raw, user) {
                                        let mut write = sqlx::QueryBuilder::<sqlx::$driver>::new(
                                            "UPDATE room_memberships SET display_name=",
                                        );
                                        write
                                            .push_bind(profile.name)
                                            .push(",avatar_url=")
                                            .push_bind(profile.avatar)
                                            .push(" WHERE membership='join' AND user_id=")
                                            .push_bind(user)
                                            .push(crate::background::$check)
                                            .push_bind(row.position)
                                            .push(")");
                                        let changed =
                                            write.build().execute(&mut *batch).await?.rows_affected();
                                        if changed == 1 {
                                            step.repaired += 1;
                                        } else {
                                            step.mismatches += 1;
                                        }
                                    } else {
                                        step.mismatches += 1;
                                    }
                                }
                            }
                            step.checked += 1;
                        }
                        Ok(step)
                    }
                }
                .await;
                let elapsed = i64::try_from(begin.elapsed().as_millis())
                    .unwrap_or(i64::MAX)
                    .max(1);
                match result {
                    Ok(step) => {
                        batch.commit().await?;
                        let errors = job.mismatches.saturating_add(step.mismatches);
                        let (phase, failure) = if !step.done {
                            ("active", None)
                        } else if errors > 0 {
                            (
                                "failed",
                                Some("Directory membership entries differ from current room state."),
                            )
                        } else {
                            ("complete", None)
                        };
                        let mut q =
                            sqlx::QueryBuilder::<sqlx::$driver>::new("UPDATE background_jobs SET phase=");
                        q.push_bind(phase)
                            .push(",cursor_pos=")
                            .push_bind(step.cursor)
                            .push(",item_count=item_count+")
                            .push_bind(step.checked)
                            .push(",repaired=repaired+")
                            .push_bind(step.repaired)
                            .push(",mismatches=")
                            .push_bind(errors)
                            .push(",elapsed_ms=elapsed_ms+")
                            .push_bind(elapsed)
                            .push(",failure=")
                            .push_bind(failure)
                            .push(" WHERE job_name=")
                            .push_bind(&job.job_name);
                        q.build().execute(&mut *tx).await?;
                    }
                    Err(error) => {
                        batch.rollback().await?;
                        if error.is_transient() {
                            tx.rollback().await?;
                            return Err(error);
                        }
                        tracing::warn!(%error, job=%job.job_name, "maintenance batch failed");
                        let mut q = sqlx::QueryBuilder::<sqlx::$driver>::new(
                            "UPDATE background_jobs SET phase='failed', failure='The database could not finish this maintenance step.', elapsed_ms=elapsed_ms+",
                        );
                        q.push_bind(elapsed)
                            .push(" WHERE job_name=")
                            .push_bind(&job.job_name);
                        q.build().execute(&mut *tx).await?;
                    }
                }
                tx.commit().await?;
                Ok(true)
            }
        }
    };
}
pub(crate) use background_store;
