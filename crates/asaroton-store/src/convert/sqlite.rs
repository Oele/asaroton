use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, Row as _, SqliteConnection,
    sqlite::{SqliteConnectOptions, SqliteLockingMode},
};
use tokio::sync::mpsc::Sender;

use super::{
    Batches, Counters, Engine, Row, Value,
    counters::{ROWS, STREAMS},
    sql::{Backend, Write},
    tables::{Kind, Table},
};
use crate::{Error, Result};

/// What SQLite allows in one statement.
const MAX_VARIABLES: usize = 32766;

/// How long another program may take to let go of the file.
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) struct SqliteEngine(SqliteConnection);

/// Refuse a file that is not there, as opening it would make one.
pub(super) async fn check_present(url: &str, what: &str) -> Result<()> {
    let named: SqliteConnectOptions = url.parse()?;
    let path = named.get_filename();
    if !tokio::fs::try_exists(path).await.map_err(sqlx::Error::Io)? {
        return Err(Error::Refused(format!(
            "there is no {what} {}",
            path.display()
        )));
    }
    Ok(())
}

/// Refuse a source that is not there, and a source in use. Every open connection to a database in
/// WAL mode keeps a shared lock on the file, which a connection that wants the file for itself runs
/// into.
pub(super) async fn check_source(url: &str) -> Result<()> {
    check_present(url, "source database").await?;
    let options = crate::sqlite::file_options(url)
        .await?
        .locking_mode(SqliteLockingMode::Exclusive)
        .busy_timeout(PROBE_TIMEOUT);
    let probe = async {
        let mut alone = options.connect().await?;
        sqlx::query("SELECT COUNT(*) FROM sqlite_schema")
            .execute(&mut alone)
            .await?;
        alone.close().await
    };
    match probe.await {
        Err(sqlx::Error::Database(error)) if is_busy(error.code().as_deref()) => {
            Err(Error::Refused(
                "something else has the source open: stop Asaroton and whatever else uses the \
                 database first"
                    .into(),
            ))
        }
        other => Ok(other?),
    }
}

/// The low byte of an extended result code is the primary one.
fn is_busy(code: Option<&str>) -> bool {
    const SQLITE_BUSY: i32 = 5;
    code.and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| code & 0xff == SQLITE_BUSY)
}

impl SqliteEngine {
    /// Open a database file that is there already.
    pub(super) async fn open(url: &str) -> Result<Self> {
        let options = crate::sqlite::file_options(url).await?;
        // A batch may take longer than what counts as slow for a server.
        Ok(Self(options.disable_statement_logging().connect().await?))
    }
}

#[async_trait]
impl Engine for SqliteEngine {
    fn backend(&self) -> Backend {
        Backend::Sqlite
    }

    async fn run(&mut self, sql: &str) -> Result<()> {
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut self.0)
            .await?;
        Ok(())
    }

    async fn number(&mut self, sql: &str) -> Result<i64> {
        Ok(sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&mut self.0)
            .await?)
    }

    async fn word(&mut self, sql: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_optional(&mut self.0)
            .await?)
    }

    async fn migrations(&mut self) -> Result<Vec<(i64, Vec<u8>)>> {
        Ok(sqlx::query_as(
            "SELECT version,checksum FROM _sqlx_migrations WHERE success ORDER BY version",
        )
        .fetch_all(&mut self.0)
        .await?)
    }

    async fn other_connections(&mut self) -> Result<i64> {
        // `check_source` found none, and the snapshot keeps others from writing.
        Ok(0)
    }

    async fn begin_snapshot(&mut self) -> Result<()> {
        self.run("BEGIN IMMEDIATE").await
    }

    async fn read(&mut self, table: &Table, out: Sender<Vec<Row>>) -> Result<()> {
        let sql = table.select(Backend::Sqlite);
        let mut batches = Batches::new(out);
        let mut rows = sqlx::query(AssertSqlSafe(sql)).fetch(&mut self.0);
        while let Some(row) = rows.try_next().await? {
            let mut values = Vec::with_capacity(table.columns.len());
            for (at, column) in table.columns.iter().enumerate() {
                values.push(match column.kind {
                    Kind::Int => row.try_get::<Option<i64>, _>(at)?.map(Value::Int),
                    Kind::Bool => row
                        .try_get::<Option<i64>, _>(at)?
                        .map(|flag| Value::Bool(flag != 0)),
                    Kind::Text => row.try_get::<Option<String>, _>(at)?.map(Value::Text),
                    Kind::Json => row.try_get::<Option<String>, _>(at)?.map(Value::Json),
                    Kind::Bytes => row.try_get::<Option<Vec<u8>>, _>(at)?.map(Value::Bytes),
                });
            }
            batches.push(values).await?;
        }
        batches.finish().await
    }

    async fn write(&mut self, write: &Write, rows: &[Row]) -> Result<u64> {
        let columns: Vec<String> = write
            .columns
            .iter()
            .enumerate()
            .map(|(at, (_, column))| format!("column{} AS {}", at + 1, column.name))
            .collect();
        let row = format!("({})", vec!["?"; write.columns.len()].join(","));
        let mut written = 0;
        for rows in rows.chunks(MAX_VARIABLES / write.columns.len()) {
            let sql = write.with(&format!(
                "(SELECT {} FROM (VALUES {})) v",
                columns.join(","),
                vec![row.as_str(); rows.len()].join(",")
            ));
            let mut query = sqlx::query(AssertSqlSafe(sql));
            for row in rows {
                for (at, _) in &write.columns {
                    query = match &row[*at] {
                        Value::Null => query.bind(None::<i64>),
                        Value::Int(number) => query.bind(number),
                        Value::Bool(flag) => query.bind(i64::from(*flag)),
                        Value::Text(text) | Value::Json(text) => query.bind(text),
                        Value::Bytes(bytes) => query.bind(bytes),
                    };
                }
            }
            written += query.execute(&mut self.0).await?.rows_affected();
        }
        Ok(written)
    }

    async fn counters(&mut self) -> Result<Counters> {
        let (live, backfill) =
            sqlx::query_as("SELECT live,backfill FROM event_stream_positions WHERE singleton=1")
                .fetch_one(&mut self.0)
                .await?;
        let mut counters = Counters {
            backfill,
            ..Counters::default()
        };
        for ((name, _), number) in STREAMS.iter().zip(&mut counters.streams) {
            *number = if *name == "events" {
                live
            } else {
                sqlx::query_scalar("SELECT position FROM sync_stream_positions WHERE name=?")
                    .bind(name)
                    .fetch_one(&mut self.0)
                    .await?
            };
        }
        for (row, number) in ROWS.iter().zip(&mut counters.rows) {
            let sql = if row.kept_on_sqlite {
                format!(
                    "SELECT COALESCE(MAX(seq),0) FROM sqlite_sequence WHERE name='{}'",
                    row.table
                )
            } else {
                format!("SELECT COALESCE(MAX(rowid),0) FROM {}", row.table)
            };
            *number = self.number(&sql).await?;
        }
        Ok(counters)
    }

    async fn set_counters(&mut self, counters: &Counters) -> Result<()> {
        sqlx::query("UPDATE event_stream_positions SET live=?,backfill=? WHERE singleton=1")
            .bind(counters.streams[0])
            .bind(counters.backfill)
            .execute(&mut self.0)
            .await?;
        for ((name, _), number) in STREAMS.iter().zip(counters.streams).skip(1) {
            sqlx::query("UPDATE sync_stream_positions SET position=? WHERE name=?")
                .bind(number)
                .bind(name)
                .execute(&mut self.0)
                .await?;
        }
        for (row, number) in ROWS.iter().zip(counters.rows) {
            if row.kept_on_sqlite {
                sqlx::query("DELETE FROM sqlite_sequence WHERE name=?")
                    .bind(row.table)
                    .execute(&mut self.0)
                    .await?;
                sqlx::query("INSERT INTO sqlite_sequence (name,seq) VALUES (?,?)")
                    .bind(row.table)
                    .bind(number)
                    .execute(&mut self.0)
                    .await?;
            }
        }
        Ok(())
    }

    async fn analyze(&mut self) -> Result<()> {
        self.run("ANALYZE").await
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(self.0.close().await?)
    }
}
