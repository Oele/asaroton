//! Copy everything from one Asaroton database into another, of any supported kind.
//!
//! The rows go over in one logical shape ([`tables`]). What a database can work out from them (the
//! search index, relations) is made anew. Afterwards both databases are read completely and
//! compared, table by table, and so are the numbers they go on counting from.
//!
//! The server must be stopped. The source is only read. The target must be empty; until the
//! comparison has succeeded it carries a mark that keeps the server from starting on it.

mod counters;
mod derive;
mod digest;
#[cfg(feature = "mysql")]
mod mysql;
mod postgres;
mod sql;
#[cfg(feature = "sqlite")]
mod sqlite;
mod tables;
#[cfg(all(test, feature = "sqlite", feature = "mysql"))]
mod tests;

use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::mpsc::{self, Receiver, Sender};

use self::{
    counters::Counters,
    digest::Summary,
    sql::{Backend, Write},
    tables::{REFERENCES, TABLES, Table},
};
use crate::{Error, Result, Store, UNFINISHED_CONVERSION};

#[derive(Clone, Debug, PartialEq)]
enum Value {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
    Json(String),
    Bytes(Vec<u8>),
}

type Row = Vec<Value>;

/// One database, on a connection of its own.
#[async_trait]
trait Engine: Send {
    fn backend(&self) -> Backend;
    async fn run(&mut self, sql: &str) -> Result<()>;
    async fn number(&mut self, sql: &str) -> Result<i64>;
    async fn word(&mut self, sql: &str) -> Result<Option<String>>;
    /// The migrations that were applied, with their checksums.
    async fn migrations(&mut self) -> Result<Vec<(i64, Vec<u8>)>>;
    async fn other_connections(&mut self) -> Result<i64>;
    /// Begin a transaction in which all tables are read as they are now.
    async fn begin_snapshot(&mut self) -> Result<()>;
    async fn read(&mut self, table: &Table, out: Sender<Vec<Row>>) -> Result<()>;
    /// Run one statement over the rows and tell how many it wrote.
    async fn write(&mut self, write: &Write, rows: &[Row]) -> Result<u64>;
    async fn counters(&mut self) -> Result<Counters>;
    async fn set_counters(&mut self, counters: &Counters) -> Result<()>;
    async fn analyze(&mut self) -> Result<()>;
    async fn close(self: Box<Self>) -> Result<()>;
}

/// Collects rows into batches of a size that every database takes in one statement.
struct Batches {
    out: Sender<Vec<Row>>,
    rows: Vec<Row>,
    bytes: usize,
}

const BATCH_ROWS: usize = 2000;
const BATCH_BYTES: usize = 4 << 20;
/// How many batches go into one transaction of the target.
const BATCHES_PER_COMMIT: usize = 32;

impl Batches {
    fn new(out: Sender<Vec<Row>>) -> Self {
        Self {
            out,
            rows: Vec::new(),
            bytes: 0,
        }
    }

    async fn push(&mut self, values: Vec<Option<Value>>) -> Result<()> {
        let row: Row = values
            .into_iter()
            .map(|value| value.unwrap_or(Value::Null))
            .collect();
        self.bytes += row
            .iter()
            .map(|value| match value {
                Value::Text(text) | Value::Json(text) => text.len(),
                Value::Bytes(bytes) => bytes.len() * 2,
                _ => 8,
            })
            .sum::<usize>();
        self.rows.push(row);
        if self.rows.len() == BATCH_ROWS || self.bytes >= BATCH_BYTES {
            self.send().await?;
        }
        Ok(())
    }

    async fn send(&mut self) -> Result<()> {
        self.bytes = 0;
        self.out
            .send(std::mem::take(&mut self.rows))
            .await
            // The side that writes has failed, and says why.
            .map_err(|_| Error::Refused("the rows are no longer taken".into()))
    }

    async fn finish(mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        self.send().await
    }
}

/// What a conversion reports while it is under way.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Progress<'a> {
    /// All rows of a table are in the target.
    Copied { table: &'a str, rows: u64 },
    /// All tables are in the target, which is now read back.
    Comparing,
}

fn backend_of(url: &str) -> Result<Backend> {
    let scheme = url.split(':').next().unwrap_or_default();
    match scheme {
        "postgres" | "postgresql" => Ok(Backend::Postgres),
        "sqlite" if cfg!(feature = "sqlite") => Ok(Backend::Sqlite),
        "mysql" if cfg!(feature = "mysql") => Ok(Backend::MySql),
        "sqlite" | "mysql" => Err(Error::Refused(format!(
            "this Asaroton was built without support for {scheme}"
        ))),
        _ => Err(Error::Refused(
            "expected a postgres://, sqlite:// or mysql:// database URL".into(),
        )),
    }
}

async fn open(url: &str) -> Result<Box<dyn Engine>> {
    Ok(match backend_of(url)? {
        #[cfg(feature = "sqlite")]
        Backend::Sqlite => Box::new(sqlite::SqliteEngine::open(url).await?),
        #[cfg(feature = "mysql")]
        Backend::MySql => Box::new(mysql::MySqlEngine::open(url).await?),
        _ => Box::new(postgres::PostgresEngine::open(url).await?),
    })
}

/// Bring the target's schema up to date with the store's own code, which also refuses a target
/// that an earlier conversion left unfinished. One with something in it, which may be of an older
/// version, stays as it is.
async fn prepare(url: &str) -> Result<()> {
    let mut found = open(url).await?;
    if found.migrations().await.is_ok() {
        if let Ok(marks) = found.number(&unfinished_marks()).await {
            crate::check_conversion_finished(marks)?;
        }
        check_empty(found.as_mut(), false).await?;
    }
    found.close().await?;
    match backend_of(url)? {
        #[cfg(feature = "sqlite")]
        Backend::Sqlite => {
            let store = crate::sqlite::SqliteStore::connect(url).await?;
            store.close().await;
        }
        #[cfg(feature = "mysql")]
        Backend::MySql => {
            let store = crate::mysql::MySqlStore::connect(url, 1).await?;
            store.close().await;
        }
        _ => {
            let store = crate::postgres::PostgresStore::connect(url, 1).await?;
            store.migrate().await?;
            store.pool().close().await;
        }
    }
    Ok(())
}

fn migrator(backend: Backend) -> &'static sqlx::migrate::Migrator {
    match backend {
        #[cfg(feature = "sqlite")]
        Backend::Sqlite => &crate::sqlite::MIGRATOR,
        #[cfg(feature = "mysql")]
        Backend::MySql => &crate::mysql::MIGRATOR,
        _ => &crate::postgres::MIGRATOR,
    }
}

/// Copy the Asaroton database at `from` into the empty database at `to`, and compare the two.
/// Returns the number of rows copied.
pub async fn convert(from: &str, to: &str, report: &(dyn Fn(Progress<'_>) + Sync)) -> Result<u64> {
    if from == to {
        return Err(Error::Refused(
            "the source and the target are the same database".into(),
        ));
    }
    backend_of(to)?;
    #[cfg(feature = "sqlite")]
    if backend_of(from)? == Backend::Sqlite {
        sqlite::check_source(from).await?;
    }
    let mut source = open(from).await?;
    check_source(source.as_mut()).await?;
    source.begin_snapshot().await?;
    let counters = source.counters().await?;
    if backend_of(to)? == Backend::MySql && source.backend() != Backend::MySql {
        check_references(source.as_mut()).await?;
    }

    prepare(to).await?;
    let mut target = open(to).await?;
    check_empty(target.as_mut(), true).await?;
    target
        .run(&format!(
            "INSERT INTO server_settings (name,value) VALUES ('{UNFINISHED_CONVERSION}','{}')",
            crate::now_ts()
        ))
        .await?;

    let mut copied = Vec::with_capacity(TABLES.len());
    for table in TABLES {
        let summary = in_table(table, copy(source.as_mut(), target.as_mut(), table).await)?;
        report(Progress::Copied {
            table: table.name,
            rows: summary.rows,
        });
        copied.push(summary);
    }
    target.set_counters(&counters).await?;
    source.run("COMMIT").await?;

    report(Progress::Comparing);
    target.analyze().await?;
    compare(target.as_mut(), &copied, &counters).await?;
    if let Some(difference) = counters.difference(&source.counters().await?, true) {
        return Err(Error::Refused(format!(
            "the source changed during the conversion ({difference}); stop Asaroton first, and \
             begin again with a new target"
        )));
    }
    source.close().await?;
    target
        .run(&format!(
            "DELETE FROM server_settings WHERE name='{UNFINISHED_CONVERSION}'"
        ))
        .await?;
    target.close().await?;
    Ok(copied.iter().map(|summary| summary.rows).sum())
}

/// Whether a database can be the target: reachable, with the schema of this version (which is
/// made if there is none), and empty.
pub async fn check_target(url: &str) -> Result<()> {
    prepare(url).await?;
    let mut target = open(url).await?;
    check_empty(target.as_mut(), true).await?;
    target.close().await
}

fn in_table<T>(table: &Table, result: Result<T>) -> Result<T> {
    result.map_err(|error| Error::Converting {
        table: table.name,
        error: Box::new(error),
    })
}

fn unfinished_marks() -> String {
    format!("SELECT COUNT(*) FROM server_settings WHERE name='{UNFINISHED_CONVERSION}'")
}

/// Whether a database has the schema of this version, which is not made here if there is none.
pub async fn check_schema(url: &str) -> Result<()> {
    #[cfg(feature = "sqlite")]
    if backend_of(url)? == Backend::Sqlite {
        sqlite::check_present(url, "database").await?;
    }
    let mut found = open(url).await?;
    check_version(found.as_mut(), "database").await?;
    found.close().await
}

async fn check_version(database: &mut dyn Engine, what: &str) -> Result<()> {
    let name = database.backend().name();
    let applied = database.migrations().await.map_err(|error| {
        Error::Refused(format!(
            "the {what} is not an Asaroton database on {name}: {error}"
        ))
    })?;
    let known: Vec<(i64, Vec<u8>)> = migrator(database.backend())
        .iter()
        .map(|migration| (migration.version, migration.checksum.to_vec()))
        .collect();
    if applied != known {
        return Err(Error::Refused(format!(
            "the {what}'s schema is not the one of this version of Asaroton: run `migrate` on it \
             first, or use the version that it belongs to"
        )));
    }
    Ok(())
}

async fn check_source(source: &mut dyn Engine) -> Result<()> {
    check_version(source, "source").await?;
    if source.number(&unfinished_marks()).await? > 0 {
        return Err(Error::Refused(
            "the source is itself the result of an unfinished conversion".into(),
        ));
    }
    let leaving = source.number("SELECT COUNT(*) FROM deleted_rooms").await?;
    if leaving > 0 {
        return Err(Error::Refused(format!(
            "{leaving} deleted rooms are not all gone from the source: let Asaroton run on it until \
             its hourly clean-up has removed them"
        )));
    }
    let others = others_after_waiting(source).await?;
    if others > 0 {
        return Err(Error::Refused(format!(
            "{others} other connections to the source are open: stop Asaroton and whatever else \
             uses the database first"
        )));
    }
    Ok(())
}

/// How many other connections there are, once those of a server that has just stopped have had the
/// time to go: a busy database notices a little later that its client is gone.
async fn others_after_waiting(source: &mut dyn Engine) -> Result<i64> {
    const PATIENCE: Duration = Duration::from_secs(5);
    let begun = Instant::now();
    loop {
        let others = source.other_connections().await?;
        if others == 0 || begun.elapsed() >= PATIENCE {
            return Ok(others);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `MySQL` refuses a row that refers to something missing. Say so before anything is written.
async fn check_references(source: &mut dyn Engine) -> Result<()> {
    for (table, column, parent, key, room) in REFERENCES {
        let (same_room, where_else) = match room {
            Some(room) => (format!("AND p.room_id={room}"), " for the same room"),
            None => (String::new(), ""),
        };
        let missing = format!(
            "FROM {table} t WHERE t.{column} IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM {parent} p WHERE p.{key}=t.{column} {same_room})"
        );
        let count = source.number(&format!("SELECT COUNT(*) {missing}")).await?;
        if count > 0 {
            let example = source
                .word(&format!(
                    "SELECT CAST(t.{column} AS TEXT) {missing} LIMIT 1"
                ))
                .await?
                .unwrap_or_default();
            return Err(Error::Refused(format!(
                "{count} rows of {table} refer to something that is not in {parent}{where_else} \
                 (such as {example}); MySQL cannot hold them"
            )));
        }
    }
    Ok(())
}

/// `whole`: with every table. An older schema lacks some.
async fn check_empty(target: &mut dyn Engine, whole: bool) -> Result<()> {
    let backend = target.backend();
    for table in TABLES.iter().filter(|table| !table.seeded) {
        let stored = table.stored(backend);
        let rows = target
            .number(&format!(
                "SELECT COUNT(*) FROM (SELECT 1 FROM {stored} LIMIT 1) x"
            ))
            .await;
        let rows = match rows {
            Err(Error::Database(sqlx::Error::Database(_))) if !whole => 0,
            rows => rows?,
        };
        if rows > 0 {
            return Err(Error::Refused(format!(
                "the target already has something in {stored}: use an empty database"
            )));
        }
    }
    Ok(())
}

/// Copy one table, and return the summary of the rows as the source gave them.
async fn copy(source: &mut dyn Engine, target: &mut dyn Engine, table: &Table) -> Result<Summary> {
    let (out, batches) = mpsc::channel(4);
    let (read, written) = tokio::join!(source.read(table, out), write_all(target, table, batches));
    // If the writer failed, the reader only says that nobody took its rows.
    let summary = written?;
    read?;
    Ok(summary)
}

async fn write_all(
    target: &mut dyn Engine,
    table: &Table,
    mut batches: Receiver<Vec<Row>>,
) -> Result<Summary> {
    let backend = target.backend();
    let writes = table.writes(backend);
    let mut summary = Summary::default();
    target.run("BEGIN").await?;
    if table.seeded {
        target
            .run(&format!("DELETE FROM {}", table.stored(backend)))
            .await?;
    }
    let mut in_transaction = 0;
    while let Some(mut rows) = batches.recv().await {
        for row in &rows {
            summary.add(row);
        }
        if let Some(derived) = table.shape(backend).derived {
            for row in &mut rows {
                let more = (derived.of)(&derive::Fields {
                    columns: table.columns,
                    row,
                })?;
                row.extend(more);
            }
        }
        for write in &writes {
            let written = target.write(write, &rows).await?;
            if write.main && written != rows.len() as u64 {
                return Err(Error::Refused(format!(
                    "{written} of {} rows could be written: the others refer to something that is \
                     not in the source",
                    rows.len()
                )));
            }
        }
        in_transaction += 1;
        if in_transaction == BATCHES_PER_COMMIT {
            in_transaction = 0;
            target.run("COMMIT").await?;
            target.run("BEGIN").await?;
        }
    }
    target.run("COMMIT").await?;
    Ok(summary)
}

async fn summarise(engine: &mut dyn Engine, table: &Table) -> Result<Summary> {
    let (out, mut batches) = mpsc::channel::<Vec<Row>>(4);
    let add = async {
        let mut summary = Summary::default();
        while let Some(rows) = batches.recv().await {
            for row in &rows {
                summary.add(row);
            }
        }
        summary
    };
    let (read, summary) = tokio::join!(engine.read(table, out), add);
    read?;
    Ok(summary)
}

/// Read the whole target back and hold it against what the source gave.
async fn compare(target: &mut dyn Engine, copied: &[Summary], counters: &Counters) -> Result<()> {
    for (table, expected) in TABLES.iter().zip(copied) {
        let found = in_table(table, summarise(target, table).await)?;
        if found != *expected {
            return in_table(
                table,
                Err(Error::Refused(if found.rows == expected.rows {
                    "the rows in the target differ from the source".into()
                } else {
                    format!(
                        "the target has {} rows, the source {}",
                        found.rows, expected.rows
                    )
                })),
            );
        }
    }
    let exact = target.backend() != Backend::Sqlite;
    match counters.difference(&target.counters().await?, exact) {
        Some(difference) => Err(Error::Refused(format!(
            "the target would not go on counting where the source ends ({difference})"
        ))),
        None => Ok(()),
    }
}
