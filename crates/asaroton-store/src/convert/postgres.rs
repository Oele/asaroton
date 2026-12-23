use async_trait::async_trait;
use futures::TryStreamExt;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, PgConnection, Postgres, Row as _,
    postgres::{PgArguments, PgConnectOptions},
    query::Query,
};
use tokio::sync::mpsc::Sender;

use super::{
    Batches, Counters, Engine, Row, Value,
    counters::{BACKFILL_SEQUENCE, ROWS, STREAMS},
    sql::{Backend, Write},
    tables::{Kind, Table},
};
use crate::Result;

pub(super) struct PostgresEngine(PgConnection);

impl PostgresEngine {
    pub(super) async fn open(url: &str) -> Result<Self> {
        // A batch may take longer than what counts as slow for a server.
        let options: PgConnectOptions = url.parse()?;
        Ok(Self(options.disable_statement_logging().connect().await?))
    }

    async fn last_number(&mut self, sequence: &str) -> Result<i64> {
        // A sequence that is new, or set to go on from some number (`RESTART WITH`, as the import
        // from Synapse does), names the number it will give out next.
        let sql = format!(
            "SELECT CASE WHEN is_called THEN last_value ELSE last_value -
                 (SELECT seqincrement FROM pg_sequence WHERE seqrelid = '{sequence}'::regclass)
             END FROM {sequence}"
        );
        Ok(sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&mut self.0)
            .await?)
    }

    async fn set_last_number(&mut self, sequence: &str, number: i64) -> Result<()> {
        // A sequence that gave out nothing yet stays as the migrations made it.
        if number != 0 {
            sqlx::query("SELECT setval($1::regclass,$2)")
                .bind(sequence)
                .bind(number)
                .execute(&mut self.0)
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Engine for PostgresEngine {
    fn backend(&self) -> Backend {
        Backend::Postgres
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
        self.number(
            "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
             AND backend_type='client backend' AND pid<>pg_backend_pid()",
        )
        .await
    }

    async fn begin_snapshot(&mut self) -> Result<()> {
        self.run("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
    }

    async fn read(&mut self, table: &Table, out: Sender<Vec<Row>>) -> Result<()> {
        let sql = table.select(Backend::Postgres);
        let mut batches = Batches::new(out);
        let mut rows = sqlx::query(AssertSqlSafe(sql)).fetch(&mut self.0);
        while let Some(row) = rows.try_next().await? {
            let mut values = Vec::with_capacity(table.columns.len());
            for (at, column) in table.columns.iter().enumerate() {
                values.push(match column.kind {
                    Kind::Int => row.try_get::<Option<i64>, _>(at)?.map(Value::Int),
                    Kind::Bool => row.try_get::<Option<bool>, _>(at)?.map(Value::Bool),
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
        let arrays: Vec<String> = write
            .columns
            .iter()
            .enumerate()
            .map(|(at, (_, column))| {
                let kind = match column.kind {
                    Kind::Int => "int8",
                    Kind::Bool => "bool",
                    Kind::Text | Kind::Json => "text",
                    Kind::Bytes => "bytea",
                };
                format!("${}::{kind}[]", at + 1)
            })
            .collect();
        let sql = write.with(&format!(
            "UNNEST({}) AS v({})",
            arrays.join(","),
            write.names()
        ));
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (at, column) in &write.columns {
            query = bind(query, column.kind, rows, *at);
        }
        Ok(query.execute(&mut self.0).await?.rows_affected())
    }

    async fn counters(&mut self) -> Result<Counters> {
        let mut counters = Counters {
            backfill: self.last_number(BACKFILL_SEQUENCE).await?,
            ..Counters::default()
        };
        for ((_, sequence), number) in STREAMS.iter().zip(&mut counters.streams) {
            *number = self.last_number(sequence).await?;
        }
        for (row, number) in ROWS.iter().zip(&mut counters.rows) {
            *number = self.last_number(row.sequence).await?;
        }
        Ok(counters)
    }

    async fn set_counters(&mut self, counters: &Counters) -> Result<()> {
        self.set_last_number(BACKFILL_SEQUENCE, counters.backfill)
            .await?;
        for ((_, sequence), number) in STREAMS.iter().zip(counters.streams) {
            self.set_last_number(sequence, number).await?;
        }
        for (row, number) in ROWS.iter().zip(counters.rows) {
            self.set_last_number(row.sequence, number).await?;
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

/// Bind one column of all rows as an array.
fn bind<'q>(
    query: Query<'q, Postgres, PgArguments>,
    kind: Kind,
    rows: &'q [Row],
    at: usize,
) -> Query<'q, Postgres, PgArguments> {
    let values = rows.iter().map(|row| &row[at]);
    match kind {
        Kind::Int => query.bind(
            values
                .map(|v| match v {
                    Value::Int(number) => Some(*number),
                    _ => None,
                })
                .collect::<Vec<Option<i64>>>(),
        ),
        Kind::Bool => query.bind(
            values
                .map(|v| match v {
                    Value::Bool(flag) => Some(*flag),
                    _ => None,
                })
                .collect::<Vec<Option<bool>>>(),
        ),
        Kind::Text | Kind::Json => query.bind(
            values
                .map(|v| match v {
                    Value::Text(text) | Value::Json(text) => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<Option<&'q str>>>(),
        ),
        Kind::Bytes => query.bind(
            values
                .map(|v| match v {
                    Value::Bytes(bytes) => Some(bytes.as_slice()),
                    _ => None,
                })
                .collect::<Vec<Option<&'q [u8]>>>(),
        ),
    }
}
