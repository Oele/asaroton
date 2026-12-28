//! Experimental file-backed SQLite storage. Only the implemented operations are exposed.

mod account_data;
mod account_email;
mod accounts;
mod auth_rechecks;
mod backup;
mod delayed_events;
mod device_streams;
mod e2ee;
mod event_reads;
mod event_store;
mod event_updates;
mod events;
mod external_identities;
mod federation;
mod keys;
mod media;
crate::event_resign::resign_store!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    CANDIDATES,
    "key_id",
    ""
);
crate::forget_redacted::forget_redacted_store!(SqliteStore, Sqlite, readers, writer);
crate::event_media::event_media_store!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    String,
    events::record_named_files,
    "event_id",
    "e.event_id=n.event_id JOIN rooms h ON h.room_id=e.room_id",
    "instr",
    (
        "events t WHERE t.event_id=e.relation_target",
        "e.relation_type",
        "room_id"
    ),
    ("m.server_name=", "m.media_id=", "")
);
crate::background::background_store!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    directory_sql,
    analyze_sqlite,
    4_i64,
    LOCK_CURRENT,
    CHECK_EVENT,
    ""
);
crate::support::support_store!(SqliteStore, Sqlite, readers, writer);
crate::experimental::experimental_store!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    " ON CONFLICT (user_id) DO UPDATE SET msc3881=EXCLUDED.msc3881"
);
crate::server_name::server_name_store!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    " ON CONFLICT (name) DO UPDATE SET value=EXCLUDED.value",
    "substr(user_id,instr(user_id,':')+1)",
    ("", "")
);
crate::admin_media::impl_admin_media!(
    SqliteStore,
    Sqlite,
    readers,
    writer,
    "server_name",
    "media_id",
    "BIGINT",
    "user_id=",
    "",
    ("server_name=", "media_id=", "")
);
mod oauth;
mod receipts;
mod redactions;
mod registration;
mod relations;
mod room_directory;
mod room_purge;
mod rooms;
mod rtc;
mod search;
mod search_index;
mod session_tokens;
mod signing_keys;
mod state;
mod sticky;
mod streams;
mod thread_subscriptions;
pub(crate) mod threepids;
mod user_lifecycle;
mod users;

use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{SqlitePool, migrate::Migrator};

use crate::{Result, error::sqlite_contention};

/// How long to wait for another process that holds the lock on the file.
const BUSY_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a write waits for the writes before it. All of them share one connection, and on a
/// slow disk one commit can take seconds: as long as the other backends wait for a connection.
const WRITE_QUEUE_TIMEOUT: Duration = Duration::from_secs(30);

/// Another process may be opening the file as well, and making or changing its tables, which on
/// a slow disk takes longer than a write: `open` is tried again for as long as a write waits.
async fn while_opening<T, F>(open: impl Fn() -> F) -> Result<T>
where
    F: Future<Output = sqlx::Result<T>>,
{
    let retry_until = tokio::time::Instant::now() + WRITE_QUEUE_TIMEOUT;
    loop {
        match open().await {
            Err(sqlx::Error::Database(error))
                if error.try_downcast_ref().is_some_and(sqlite_contention)
                    && tokio::time::Instant::now() < retry_until =>
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            opened => return Ok(opened?),
        }
    }
}

/// How many rows a clean-up looks at in one go. Few, so that the log stays short: see
/// [`SqliteStore::write_back`].
const PART: i64 = 100;

/// Immutable SQLite schema revisions, also exposed for the CLI migration manifest.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations-sqlite");

/// The store on SQLite.
#[derive(Clone, Debug)]
pub struct SqliteStore {
    // Queue local writes in SQLx before competing for SQLite's file lock.
    pub(super) writer: SqlitePool,
    pub(super) readers: SqlitePool,
    search_plaintext: Arc<AtomicBool>,
    state_changes: crate::state_changes::StateChanges,
    own_name: crate::event_media::OwnName,
}

impl crate::Store for SqliteStore {
    fn migrate(&self) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(self.migrate_schema())
    }
}

impl SqliteStore {
    /// Open a local database file and apply the SQLite migrations. An explicit
    /// `sqlite:<path>` or `sqlite://<path>` is required. The default opens or creates
    /// the file, while `?mode=rw` requires it to exist.
    pub async fn connect(database_url: &str) -> Result<Self> {
        let options = file_options(database_url).await?;
        // Simultaneous connections can both try to switch a fresh file to WAL.
        // SQLite may report BUSY immediately in that case, before its busy handler.
        let writer = while_opening(|| {
            SqlitePoolOptions::new()
                .max_connections(1)
                .acquire_timeout(WRITE_QUEUE_TIMEOUT)
                .connect_with(options.clone())
        })
        .await?;
        let store = Self {
            writer,
            readers: SqlitePoolOptions::new()
                .max_connections(4)
                .connect_lazy_with(options.pragma("query_only", "ON")),
            search_plaintext: Arc::default(),
            state_changes: crate::state_changes::StateChanges::default(),
            own_name: crate::event_media::OwnName::default(),
        };
        store.migrate_schema().await?;
        if tracing::enabled!(target: "asaroton::storage_timing", tracing::Level::TRACE) {
            let (journal_mode, synchronous): (String, i64) = sqlx::query_as(
                "SELECT journal_mode, synchronous FROM pragma_journal_mode, pragma_synchronous",
            )
            .fetch_one(&store.writer)
            .await?;
            tracing::trace!(target: "asaroton::storage_timing", %journal_mode, synchronous, "SQLite durability settings");
        }
        Ok(store)
    }

    async fn migrate_schema(&self) -> Result<()> {
        // SQLite's SQLx migrator does not take a migration lock. Reserve the writer
        // before reading applied versions, including when two openers race on a new file.
        let mut tx = while_opening(|| self.writer.begin_with("BEGIN IMMEDIATE")).await?;
        MIGRATOR.run_direct(None, &mut *tx, false).await?;
        let marks = sqlx::query_scalar("SELECT COUNT(*) FROM server_settings WHERE name=?")
            .bind(crate::UNFINISHED_CONVERSION)
            .fetch_one(&mut *tx)
            .await?;
        crate::check_conversion_finished(marks)?;
        tx.commit().await?;
        Ok(())
    }

    /// Writes back what is in the log, on a connection for readers. Nobody waits for that. A
    /// commit does the same once the log has 1000 pages, and then all other writes wait for it:
    /// seconds on a slow disk, after a clean-up that changed pages all over the database.
    pub(super) async fn write_back(&self) -> Result<()> {
        sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
            .execute(&self.readers)
            .await?;
        Ok(())
    }

    /// Wait for leased connections and close both pools.
    pub async fn close(&self) {
        tokio::join!(self.writer.close(), self.readers.close());
    }
}

pub(crate) async fn file_options(database_url: &str) -> Result<SqliteConnectOptions> {
    let path = database_url
        .strip_prefix("sqlite://")
        .or_else(|| database_url.strip_prefix("sqlite:"))
        .ok_or_else(|| sqlx::Error::Configuration("expected a sqlite: database URL".into()))?;
    let (path, mode) = path
        .split_once('?')
        .map_or((path, None), |(path, mode)| (path, Some(mode)));
    let create = match mode {
        None | Some("mode=rwc") => true,
        Some("mode=rw") => false,
        Some(_) => {
            return Err(sqlx::Error::Configuration(
                "expected a local SQLite file with mode=rw or mode=rwc".into(),
            )
            .into());
        }
    };
    let options: SqliteConnectOptions = database_url.parse()?;
    // SQLx percent-decodes the filename. SQLite treats an empty name, :memory:
    // and a nested file: URI specially, including after percent decoding.
    let name = options.get_filename().as_os_str().as_encoded_bytes();
    if path.is_empty() || name == b":memory:" || name.starts_with(b"file:") {
        return Err(
            sqlx::Error::Configuration("expected a local SQLite database file".into()).into(),
        );
    }

    if create {
        // SQLite inherits the database mode for its WAL and shared-memory files.
        // Use O_EXCL so opening an existing installation preserves its permissions.
        let mut file = tokio::fs::OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        file.mode(0o600);
        match file.open(options.get_filename()).await {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(sqlx::Error::Io(error).into()),
        }
    }
    Ok(options
        .create_if_missing(false)
        .with_regexp()
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(BUSY_TIMEOUT))
}

/// Settle what an event was sent for, in the transaction that stores it.
async fn settle_sent(
    conn: &mut sqlx::SqliteConnection,
    sent: &crate::SentAs,
    event: &ruma::EventId,
) -> crate::Result<()> {
    match sent {
        crate::SentAs::Request {
            user_id,
            device_id,
            txn_key,
            client_txn_id,
        } => {
            rooms::record_txn(
                conn,
                user_id,
                device_id.as_deref(),
                txn_key,
                event,
                Some(client_txn_id),
            )
            .await
        }
        crate::SentAs::Delayed { delay_id, now, due } => {
            if delayed_events::sent(conn, delay_id, event, *now, *due).await? {
                Ok(())
            } else {
                Err(crate::Error::NotPending)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_write_waits_for_a_slow_one() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::connect(&format!(
            "sqlite://{}",
            dir.path().join("slow.db").display()
        ))
        .await?;
        let slow = db.writer.acquire().await?;
        let release = async {
            tokio::time::sleep(BUSY_TIMEOUT + Duration::from_millis(500)).await;
            drop(slow);
        };
        let (reserved, ()) = tokio::join!(db.reserve_backfill_orderings(1), release);
        reserved?;
        Ok(())
    }

    #[tokio::test]
    async fn a_page_is_read_between_its_ends() -> Result<()> {
        use crate::Direction::{Backwards, Forwards};
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("plan.db").display());
        let db = SqliteStore::connect(&url).await?;
        let mut queries = vec![(
            thread_subscriptions::CHANGES.to_owned(),
            "thread_subscriptions_stream_idx (user_id=? AND stream_id>? AND stream_id<?)",
        )];
        for direction in [Forwards, Backwards] {
            queries.push((
                event_reads::range_query(direction),
                "events_room_stream_idx (room_id=? AND stream_ordering>? AND stream_ordering<?)",
            ));
            queries.push((
                relations::relations_query(false, direction),
                "event_relations_target_idx (relation_target=? AND stream_ordering>? AND stream_ordering<?)",
            ));
        }
        for (query, bounded) in queries {
            let explain = sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {query}"));
            let plan: Vec<(i64, i64, i64, String)> =
                sqlx::query_as(explain).fetch_all(&db.writer).await?;
            assert!(
                plan.iter().any(|(.., step)| step.ends_with(bounded)),
                "{plan:?}"
            );
            assert!(
                plan.iter().all(|(.., step)| !step.contains("TEMP B-TREE")),
                "{plan:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn opening_waits_for_another_that_makes_the_tables() -> Result<()> {
        use sqlx::Connection as _;
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("new.db").display());
        let options = file_options(&url).await?;
        let mut first = sqlx::SqliteConnection::connect_with(&options).await?;
        let migration = first.begin_with("BEGIN IMMEDIATE").await?;
        let finish = async {
            tokio::time::sleep(BUSY_TIMEOUT + Duration::from_millis(500)).await;
            migration.commit().await
        };
        let (opened, finished) = tokio::join!(SqliteStore::connect(&url), finish);
        finished?;
        assert_eq!(opened?.count_users().await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_full_disk_is_a_passing_failure() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::connect(&format!(
            "sqlite://{}",
            dir.path().join("full.db").display()
        ))
        .await?;
        let write = |name: &'static str| {
            sqlx::query("INSERT INTO server_settings (name,value) VALUES (?,?)")
                .bind(name)
                .bind("x".repeat(100_000))
                .execute(&db.writer)
        };
        // As many pages as there are now, as if the disk had no room for another.
        sqlx::query("PRAGMA max_page_count=1")
            .execute(&db.writer)
            .await?;
        let full = crate::Error::from(write("full").await.unwrap_err());
        assert!(full.to_string().contains("full"), "{full}");
        assert!(full.is_transient(), "{full}");
        sqlx::query("PRAGMA max_page_count=1000000")
            .execute(&db.writer)
            .await?;
        write("full").await?;
        let twice = crate::Error::from(write("full").await.unwrap_err());
        assert!(twice.is_unique_violation(), "{twice}");
        assert!(!twice.is_transient(), "{twice}");
        Ok(())
    }

    #[tokio::test]
    async fn mutations_queue_in_order_while_reads_continue() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::connect(&format!(
            "sqlite://{}",
            dir.path().join("queue.db").display()
        ))
        .await?;
        // Reserve just the connection. A mutation that bypasses the queue could still
        // take SQLite's file lock and commit before either of the queued writes.
        let lease = db.writer.acquire().await?;
        let first = db.reserve_backfill_orderings(1);
        let second = db.reserve_backfill_orderings(1);
        tokio::pin!(first, second);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(db.event_position().await?, 0);
        drop(lease);
        let (a, b) = tokio::try_join!(first, second)?;
        assert_eq!((a, b), (vec![-1], vec![-2]));
        Ok(())
    }

    #[tokio::test]
    async fn pooled_connections_use_the_same_durability_and_lock_settings() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::connect(&format!(
            "sqlite://{}",
            dir.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let mut writer = db.writer.acquire().await.unwrap();
        let mut a = db.readers.acquire().await.unwrap();
        let mut b = db.readers.acquire().await.unwrap();
        for (connection, reader) in [(&mut *writer, false), (&mut *a, true), (&mut *b, true)] {
            let query_only: bool = sqlx::query_scalar("PRAGMA query_only")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            assert_eq!(query_only, reader);
            let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            let foreign_keys: bool = sqlx::query_scalar("PRAGMA foreign_keys")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            let wait_ms: i64 = sqlx::query_scalar("PRAGMA busy_timeout")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            let durability: i64 = sqlx::query_scalar("PRAGMA synchronous")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            assert_eq!(mode, "wal");
            assert!(foreign_keys);
            assert_eq!(wait_ms, 2000);
            assert_eq!(durability, 2); // FULL
        }
    }
}
