use std::fmt::Write as _;

use async_trait::async_trait;
use futures::TryStreamExt;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, MySqlConnection, Row as _,
    mysql::MySqlConnectOptions,
};
use tokio::sync::mpsc::Sender;

use super::{
    Batches, Counters, Engine, Row, Value,
    counters::{ROWS, STREAMS},
    sql::{Backend, Write},
    tables::{Kind, Table},
};
use crate::{Error, Result};

pub(super) struct MySqlEngine(MySqlConnection);

impl MySqlEngine {
    pub(super) async fn open(url: &str) -> Result<Self> {
        // A batch may take longer than what counts as slow for a server.
        let options: MySqlConnectOptions = url.parse()?;
        let mut conn = options.disable_statement_logging().connect().await?;
        // The time limits are for a side that waits for the other database. The last setting
        // makes MySQL look up the current AUTO_INCREMENT, not one it has kept for a day.
        sqlx::raw_sql(
            "SET SESSION transaction_isolation='REPEATABLE-READ', SESSION autocommit=1,
                 SESSION net_write_timeout=3600, SESSION net_read_timeout=3600,
                 SESSION information_schema_stats_expiry=0",
        )
        .execute(&mut conn)
        .await?;
        Ok(Self(conn))
    }
}

/// Matrix IDs are kept as bytes, other text as text: both are read as bytes.
fn text(row: &sqlx::mysql::MySqlRow, at: usize) -> Result<Option<String>> {
    row.try_get_unchecked::<Option<Vec<u8>>, _>(at)?
        .map(String::from_utf8)
        .transpose()
        .map_err(|error| Error::Corrupt(error.to_string()))
}

#[async_trait]
impl Engine for MySqlEngine {
    fn backend(&self) -> Backend {
        Backend::MySql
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
        let row = sqlx::query(AssertSqlSafe(sql))
            .fetch_optional(&mut self.0)
            .await?;
        Ok(match row {
            Some(row) => text(&row, 0)?,
            None => None,
        })
    }

    async fn migrations(&mut self) -> Result<Vec<(i64, Vec<u8>)>> {
        Ok(sqlx::query_as(
            "SELECT version,checksum FROM asaroton_mysql_migrations WHERE success ORDER BY version",
        )
        .fetch_all(&mut self.0)
        .await?)
    }

    async fn other_connections(&mut self) -> Result<i64> {
        self.number(
            "SELECT COUNT(*) FROM information_schema.processlist
             WHERE db=DATABASE() AND id<>CONNECTION_ID()",
        )
        .await
    }

    async fn begin_snapshot(&mut self) -> Result<()> {
        self.run("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            .await
    }

    async fn read(&mut self, table: &Table, out: Sender<Vec<Row>>) -> Result<()> {
        let sql = table.select(Backend::MySql);
        let mut batches = Batches::new(out);
        let mut rows = sqlx::query(AssertSqlSafe(sql)).fetch(&mut self.0);
        while let Some(row) = rows.try_next().await? {
            let mut values = Vec::with_capacity(table.columns.len());
            for (at, column) in table.columns.iter().enumerate() {
                values.push(match column.kind {
                    Kind::Int => row.try_get_unchecked::<Option<i64>, _>(at)?.map(Value::Int),
                    Kind::Bool => row
                        .try_get_unchecked::<Option<i64>, _>(at)?
                        .map(|flag| Value::Bool(flag != 0)),
                    Kind::Text => text(&row, at)?.map(Value::Text),
                    Kind::Json => text(&row, at)?.map(Value::Json),
                    Kind::Bytes => row
                        .try_get_unchecked::<Option<Vec<u8>>, _>(at)?
                        .map(Value::Bytes),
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
            .map(|(at, (_, column))| {
                let kind = match column.kind {
                    Kind::Int | Kind::Bool => "BIGINT",
                    // Compare exactly: neither case, accents nor spaces at the end are ignored.
                    _ => "LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin",
                };
                // Without the last words a value that does not fit silently becomes NULL.
                format!("`{}` {kind} PATH '$[{at}]' ERROR ON ERROR", column.name)
            })
            .collect();
        let sql = write.with(&format!(
            "JSON_TABLE(?,'$[*]' COLUMNS({})) v",
            columns.join(",")
        ));
        Ok(sqlx::query(AssertSqlSafe(sql))
            .bind(document(write, rows)?)
            .execute(&mut self.0)
            .await?
            .rows_affected())
    }

    async fn counters(&mut self) -> Result<Counters> {
        let mut counters = Counters {
            backfill: self
                .number("SELECT position FROM event_backfill_position WHERE singleton=1")
                .await?,
            ..Counters::default()
        };
        for ((name, _), number) in STREAMS.iter().zip(&mut counters.streams) {
            *number = sqlx::query_scalar("SELECT position FROM sync_stream_positions WHERE name=?")
                .bind(name)
                .fetch_one(&mut self.0)
                .await?;
            if *name == "device_lists" {
                // Numbers may have been set aside for changes that were not written.
                let reserved = self
                    .number("SELECT position FROM device_list_reservations WHERE singleton=1")
                    .await?;
                *number = reserved.max(*number);
            }
        }
        for (row, number) in ROWS.iter().zip(&mut counters.rows) {
            *number = self
                .number(&format!(
                    "SELECT CAST(COALESCE(auto_increment,1) AS SIGNED)-1 FROM information_schema.tables
                     WHERE table_schema=DATABASE() AND table_name='{}'",
                    row.table
                ))
                .await?;
        }
        Ok(counters)
    }

    async fn set_counters(&mut self, counters: &Counters) -> Result<()> {
        for ((name, _), number) in STREAMS.iter().zip(counters.streams) {
            sqlx::query("UPDATE sync_stream_positions SET position=? WHERE name=?")
                .bind(number)
                .bind(name)
                .execute(&mut self.0)
                .await?;
        }
        sqlx::query("UPDATE event_backfill_position SET position=? WHERE singleton=1")
            .bind(counters.backfill)
            .execute(&mut self.0)
            .await?;
        for (row, number) in ROWS.iter().zip(counters.rows) {
            self.run(&format!(
                "ALTER TABLE {} AUTO_INCREMENT={}",
                row.table,
                number + 1
            ))
            .await?;
        }
        Ok(())
    }

    async fn analyze(&mut self) -> Result<()> {
        let tables: Vec<&str> = super::tables::TABLES
            .iter()
            .filter(|table| table.inserted(Backend::MySql))
            .map(|table| table.stored(Backend::MySql))
            .chain(["event_relations", "event_search", "event_search_terms"])
            .collect();
        self.run(&format!("ANALYZE TABLE {}", tables.join(",")))
            .await
    }

    async fn close(self: Box<Self>) -> Result<()> {
        Ok(self.0.close().await?)
    }
}

/// The rows as a JSON array of arrays, with the columns that the statement uses.
fn document(write: &Write, rows: &[Row]) -> Result<String> {
    let mut out = String::from("[");
    for (n, row) in rows.iter().enumerate() {
        out.push_str(if n == 0 { "[" } else { ",[" });
        for (n, (at, _)) in write.columns.iter().enumerate() {
            if n > 0 {
                out.push(',');
            }
            match &row[*at] {
                Value::Null => out.push_str("null"),
                Value::Int(number) => {
                    let _ = write!(out, "{number}");
                }
                Value::Bool(flag) => out.push(if *flag { '1' } else { '0' }),
                Value::Text(text) | Value::Json(text) => {
                    out.push_str(&serde_json::to_string(text)?);
                }
                Value::Bytes(bytes) => {
                    out.push('"');
                    for byte in bytes {
                        let _ = write!(out, "{byte:02x}");
                    }
                    out.push('"');
                }
            }
        }
        out.push(']');
    }
    out.push(']');
    Ok(out)
}
