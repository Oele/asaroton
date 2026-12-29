//! PostgreSQL backend.

/// A row source for a statement whose effect may be lost when the database server crashes: its
/// commit does not wait until the disk has it, which on a busy disk takes seconds. `PostgreSQL`
/// loses at most the last three `wal_writer_delay` of such commits (0.6 s), and never part of one.
///
/// It holds for the whole transaction that the statement is part of, so nothing else may be in
/// there that has to last.
macro_rules! unflushed {
    () => {
        "set_config('synchronous_commit', 'off', true)"
    };
}
pub(crate) use unflushed;

mod account_data;
mod account_email;
mod backup;
mod delayed_events;
mod e2ee;
mod events;
mod external_identities;
mod federation;
mod keys;
mod media;
crate::event_resign::resign_store!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    CANDIDATES,
    "key_id",
    " FOR UPDATE"
);
crate::forget_redacted::forget_redacted_store!(PostgresStore, Postgres, pool, pool);
crate::event_media::event_media_store!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    String,
    events::record_named_files,
    "event_id",
    "e.event_id=n.event_id JOIN rooms h ON h.room_id=e.room_id",
    "strpos",
    (
        "event_relations r JOIN events t ON t.event_id=r.relates_to WHERE r.event_id=e.event_id",
        "r.rel_type",
        "room_id"
    ),
    ("m.server_name=", "m.media_id=", "")
);
crate::background::background_store!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    directory_sql,
    analyze_postgres,
    8_i64,
    LOCK_CURRENT,
    CHECK_EVENT,
    " FOR UPDATE"
);
crate::support::support_store!(PostgresStore, Postgres, pool, pool);
crate::experimental::experimental_store!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    " ON CONFLICT (user_id) DO UPDATE SET msc3881=EXCLUDED.msc3881"
);
crate::server_name::server_name_store!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    " ON CONFLICT (name) DO UPDATE SET value=EXCLUDED.value",
    "substr(user_id,strpos(user_id,':')+1)",
    ("", "")
);
crate::admin_media::impl_admin_media!(
    PostgresStore,
    Postgres,
    pool,
    pool,
    "server_name",
    "media_id",
    "BIGINT",
    "user_id=",
    concat!(" FROM ", unflushed!()),
    ("server_name=", "media_id=", "")
);
mod oauth;
mod room_turns;
mod rooms;
mod rtc;
mod search;
mod state;
mod streams;
mod thread_subscriptions;
mod threepids;
mod users;

#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) use events::{
    ANNOTATIONS_READ, MAX_SOFT_FAILED_STICKY, MAX_STICKY_PER_SENDER, annotation_keys_in,
};
pub use events::{relation_of, search_text_of};
pub(crate) use events::{relation_of_json, search_text_of_json};

use std::time::Duration;

use asaroton_core::{Pdu, room_version};
use futures::future::BoxFuture;
use ruma::RoomVersionId;
use sqlx::{
    Connection, PgPool, Postgres, migrate::Migrate, pool::PoolConnection, postgres::PgPoolOptions,
};

use crate::{Error, Result, StoredEvent};

/// Embedded migrations, applied by [`PostgresStore::migrate`].
/// The schema migrations. A migration that has been applied anywhere is immutable: sqlx stores
/// a checksum of each file and refuses to start on a database where one differs, comments
/// included. `applied_migrations_are_unchanged` below pins those checksums.
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// The PostgreSQL implementation of [`crate::Store`].
#[derive(Clone, Debug)]
pub struct PostgresStore {
    pub(super) pool: PgPool,
    /// Keep the plain text of searchable events (substring search).
    search_plaintext: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Which stream positions can be handed out (see [`streams`]); set up at first use.
    streams: std::sync::Arc<tokio::sync::OnceCell<streams::Streams>>,
    room_turns: std::sync::Arc<room_turns::RoomTurns>,
    state_changes: crate::state_changes::StateChanges,
    own_name: crate::event_media::OwnName,
}

impl PostgresStore {
    /// Connect to the database. Does not run migrations; call [`crate::Store::migrate`].
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(30))
            // The planner cannot know how far a recursion goes and guesses millions of rows. For
            // those PostgreSQL compiles the statement: some 200 ms, where it takes a few to run.
            // Set here and not as an option of the connection: a connection pooler refuses those.
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET jit = off").execute(conn).await?;
                    Ok(())
                })
            })
            // A connection keeps its buffers as large as they once had to be: many megabytes after
            // the whole state of a very large room. This does nothing to those that did not grow.
            .after_release(|conn, _| {
                Box::pin(async move {
                    conn.shrink_buffers();
                    Ok(true)
                })
            })
            .connect(url)
            .await?;
        Ok(Self {
            pool,
            search_plaintext: std::sync::Arc::default(),
            streams: std::sync::Arc::default(),
            room_turns: std::sync::Arc::default(),
            state_changes: crate::state_changes::StateChanges::default(),
            own_name: crate::event_media::OwnName::default(),
        })
    }

    /// Wrap an existing pool (used by tests).
    pub fn from_pool(pool: PgPool) -> Self {
        Self {
            pool,
            search_plaintext: std::sync::Arc::default(),
            streams: std::sync::Arc::default(),
            room_turns: std::sync::Arc::default(),
            state_changes: crate::state_changes::StateChanges::default(),
            own_name: crate::event_media::OwnName::default(),
        }
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The highest number in each stream, as the database has it right now. Not what a sync
    /// may be told: see [`streams`].
    async fn committed_positions(&self) -> Result<crate::StreamPositions> {
        use sqlx::Row;
        let row = sqlx::query(
            "SELECT (SELECT COALESCE(MAX(stream_ordering), 0) FROM events) AS events,
                    GREATEST((SELECT COALESCE(MAX(stream_id), 0) FROM account_data),
                             (SELECT COALESCE(MAX(stream_id), 0) FROM push_rules)) AS account_data,
                    (SELECT COALESCE(MAX(stream_id), 0) FROM receipts) AS receipts,
                    (SELECT COALESCE(MAX(stream_id), 0) FROM to_device_messages) AS to_device,
                    (SELECT COALESCE(MAX(stream_id), 0) FROM device_list_changes) AS device_lists,
                    (SELECT COALESCE(MAX(stream_id), 0) FROM thread_subscriptions) AS thread_subscriptions,
                    (SELECT COALESCE(MAX(stream_id), 0) FROM profile_updates) AS profile_updates",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(crate::StreamPositions {
            events: row.get("events"),
            account_data: row.get("account_data"),
            receipts: row.get("receipts"),
            to_device: row.get("to_device"),
            device_lists: row.get("device_lists"),
            thread_subscriptions: row.get("thread_subscriptions"),
            profile_updates: row.get("profile_updates"),
        })
    }

    /// The bookkeeping of writes under way, told at first use where each stream stands.
    ///
    /// Each stream starts from the last number its sequence gave out, not from the highest
    /// number among its rows. Rows get deleted (delivered to-device messages, a room that is
    /// removed), and a position that was handed to a client before a restart must not turn
    /// out to lie ahead of where the server thinks it is afterwards.
    pub(crate) async fn streams(&self) -> Result<&streams::Streams> {
        use sqlx::Row;

        use crate::SyncStream as Stream;
        self.streams
            .get_or_try_init(|| async {
                let rows = self.committed_positions().await?;
                let given_out = |sequence: &str| {
                    format!(
                        "(SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM {sequence})"
                    )
                };
                let sql = format!(
                    "SELECT {}, {}, {}, {}, {}, {}, {}",
                    given_out("events_stream_seq"),
                    given_out("account_data_seq"),
                    given_out("receipts_seq"),
                    given_out("to_device_seq"),
                    given_out("device_lists_seq"),
                    given_out("thread_subscriptions_seq"),
                    given_out("profile_updates_seq"),
                );
                let seq = sqlx::query(sqlx::AssertSqlSafe(sql))
                    .fetch_one(&self.pool)
                    .await?;
                let streams = streams::Streams::default();
                for (n, (stream, in_rows)) in [
                    (Stream::Events, rows.events),
                    (Stream::AccountData, rows.account_data),
                    (Stream::Receipts, rows.receipts),
                    (Stream::ToDevice, rows.to_device),
                    (Stream::DeviceLists, rows.device_lists),
                    (Stream::ThreadSubscriptions, rows.thread_subscriptions),
                    (Stream::ProfileUpdates, rows.profile_updates),
                ]
                .into_iter()
                .enumerate()
                {
                    streams.seed(stream, in_rows.max(seq.get::<i64, _>(n)));
                }
                Ok(streams)
            })
            .await
    }

    /// Begins a transaction on a connection from the pool. Every transaction of the store
    /// starts here, and none with the pool's own `begin`.
    ///
    /// It begins in a task of its own, because a caller may be dropped at any moment (a
    /// request that reads or waits ends wherever it is when its client hangs up) and sqlx
    /// 0.9.0 cannot take that between sending BEGIN and reading the answer. It counts the
    /// transaction only once the answer is in, and a transaction it has not counted is one
    /// it does not roll back: the connection went back into the pool inside a transaction.
    /// The next user's statements then ran in a transaction nobody was going to commit, so
    /// that a row written and acknowledged was not there for any other connection, until a
    /// later user of that connection happened to commit (PostgreSQL: "there is already a
    /// transaction in progress") or to roll back.
    ///
    /// The task is not dropped with the caller. It sees BEGIN through, and a transaction that
    /// nobody is waiting for any more is rolled back like any other that is dropped.
    ///
    /// Fixed in sqlx by <https://github.com/launchbadge/sqlx/pull/4394>, which is in no
    /// release yet. With a release that has it, the pool's `begin` can be called directly.
    pub(crate) async fn begin(&self) -> Result<sqlx::Transaction<'static, sqlx::Postgres>> {
        let pool = self.pool.clone();
        tokio::spawn(async move { pool.begin().await })
            .await
            .map_err(|e| Error::Interrupted(e.to_string()))?
            .map_err(Into::into)
    }

    /// Writes one row of a sync stream. `statement` runs the statement on the connection it
    /// is given and returns the number the row got, or `None` when it wrote no row.
    ///
    /// The write is registered for as long as it is under way (see [`streams`]), and it runs
    /// in a task of its own: a request that is dropped while its statement is with the
    /// database would end the registration, and the row would then appear below a position
    /// that had been reported in the meantime.
    pub(crate) async fn write_to_stream<F>(
        &self,
        stream: crate::SyncStream,
        statement: F,
    ) -> Result<Option<i64>>
    where
        F: for<'c> FnOnce(&'c mut sqlx::PgConnection) -> BoxFuture<'c, Result<Option<i64>>>
            + Send
            + 'static,
    {
        self.change_with_stream(stream, |position| *position, statement)
            .await
    }

    /// The same for a change that rows of a stream are only a part of. `position` says which
    /// number the last of them got.
    pub(crate) async fn change_with_stream<T, F>(
        &self,
        stream: crate::SyncStream,
        position: fn(&T) -> Option<i64>,
        change: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: for<'c> FnOnce(&'c mut sqlx::PgConnection) -> BoxFuture<'c, Result<T>> + Send + 'static,
    {
        let store = self.clone();
        tokio::spawn(async move {
            // The streams before the connection: setting them up needs the pool itself. The
            // connection before the registration: waiting for one is no part of the write.
            let streams = store.streams().await?;
            let mut conn = store.pool.acquire().await?;
            let mut writing = streams.writing(stream);
            let changed = change(&mut conn).await?;
            if let Some(position) = position(&changed) {
                writing.wrote(position);
            }
            Ok(changed)
        })
        .await
        .map_err(|e| Error::Interrupted(e.to_string()))?
    }

    /// The position in each stream that a sync can be told: the highest one below which no
    /// write is still under way.
    pub(crate) async fn settled_positions(&self) -> Result<crate::StreamPositions> {
        use crate::SyncStream as Stream;
        // The numbers first, the writes under way second: in that order, every row up to the
        // answer is visible to what the caller reads next.
        let at = self.committed_positions().await?;
        let streams = self.streams().await?;
        Ok(crate::StreamPositions {
            events: streams.settled(Stream::Events, at.events),
            account_data: streams.settled(Stream::AccountData, at.account_data),
            receipts: streams.settled(Stream::Receipts, at.receipts),
            to_device: streams.settled(Stream::ToDevice, at.to_device),
            device_lists: streams.settled(Stream::DeviceLists, at.device_lists),
            thread_subscriptions: streams
                .settled(Stream::ThreadSubscriptions, at.thread_subscriptions),
            profile_updates: streams.settled(Stream::ProfileUpdates, at.profile_updates),
        })
    }
}

/// A cancelled or failed migration can leave a session-level advisory lock or planner setting.
/// A successful migration releases both before returning the connection to the pool.
struct MigrationSession {
    connection: PoolConnection<Postgres>,
    finished: bool,
}

impl Drop for MigrationSession {
    fn drop(&mut self) {
        if !self.finished {
            self.connection.close_on_drop();
        }
    }
}

impl crate::Store for PostgresStore {
    fn migrate(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut session = MigrationSession {
                connection: self.pool.acquire().await?,
                finished: false,
            };
            let conn = &mut *session.connection;
            // Use SQLx's own (reentrant) lock across the pending check and the migration phases.
            conn.lock().await?;
            conn.ensure_migrations_table("_sqlx_migrations").await?;
            let applied: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM _sqlx_migrations WHERE version = 38 AND success)",
            )
            .fetch_one(&mut *conn)
            .await?;
            if !applied {
                MIGRATOR.run_direct(Some(37), conn, false).await?;
                // In 0038 a nested loop can rebuild the OAuth scope aggregate for every device.
                // Keep the published migration and its checksum intact.
                let nestloop: String = sqlx::query_scalar("SHOW enable_nestloop")
                    .fetch_one(&mut *conn)
                    .await?;
                sqlx::query("SET enable_nestloop = off")
                    .execute(&mut *conn)
                    .await?;
                MIGRATOR.run_direct(Some(38), conn, false).await?;
                sqlx::query("SELECT set_config('enable_nestloop', $1, false)")
                    .bind(nestloop)
                    .execute(&mut *conn)
                    .await?;
            }
            // Validate every checksum, including on an already-current database. Later migrations
            // use the original planner setting.
            MIGRATOR.run_direct(None, conn, false).await?;
            let marks = sqlx::query_scalar("SELECT count(*) FROM server_settings WHERE name=$1")
                .bind(crate::UNFINISHED_CONVERSION)
                .fetch_one(&mut *conn)
                .await?;
            conn.unlock().await?;
            session.finished = true;
            crate::check_conversion_finished(marks)
        })
    }
}

/// A row of the `events` table joined with its room version, ready to decode.
#[derive(sqlx::FromRow)]
pub(crate) struct EventRow {
    stream_ordering: i64,
    event_id: String,
    room_version: String,
    json: String,
    state_group: Option<i64>,
    rejected: bool,
    soft_failed: bool,
    outlier: bool,
    original_json: Option<String>,
    received_ts: i64,
}

/// Column list for `EventRow` queries; `e` is the events alias, `r` the rooms alias.
pub(crate) const EVENT_COLUMNS: &str = "e.stream_ordering, e.event_id, r.room_version, e.json, \
     e.state_group, e.rejected, e.soft_failed, e.outlier, e.original_json, e.received_ts";

impl EventRow {
    pub(crate) fn version(&self) -> Result<RoomVersionId> {
        RoomVersionId::try_from(self.room_version.as_str())
            .map_err(|e| Error::Corrupt(format!("room version: {e}")))
    }
}

impl TryFrom<EventRow> for StoredEvent {
    type Error = Error;

    fn try_from(row: EventRow) -> Result<Self> {
        let rules = room_version::rules(&row.version()?)?;
        let event_id = ruma::OwnedEventId::try_from(row.event_id.as_str())
            .map_err(|e| Error::Corrupt(format!("event id: {e}")))?;
        let raw = asaroton_core::canonical::from_stored(&row.json)?;
        let pdu = Pdu::from_canonical_trusted(raw, &rules, event_id)?.with_rejected(row.rejected);
        Ok(StoredEvent {
            pdu,
            stream_ordering: row.stream_ordering,
            state_group: row.state_group,
            soft_failed: row.soft_failed,
            outlier: row.outlier,
            redacted: row.original_json.is_some(),
            redacted_thread: row
                .original_json
                .as_deref()
                .and_then(crate::types::redacted_thread),
            received_ts: row.received_ts,
        })
    }
}

pub(crate) fn strings<I, S>(ids: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    ids.into_iter().map(|s| s.as_ref().to_owned()).collect()
}

/// Settle what an event was sent for, in the transaction that stores it.
async fn settle_sent(
    conn: &mut sqlx::PgConnection,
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
    use std::fmt::Write as _;

    use super::MIGRATOR;

    /// Changing an applied migration, even a comment in it, makes the server refuse to start
    /// on every existing database ("migration N was previously applied but has been
    /// modified"). A fresh database does not notice, so no other test and no Complement run
    /// does either: the rename from tessera rewrote a comment in two of these files and was
    /// only caught, and rolled back, on the first live host. The old name stays in those
    /// comments for good. Add a line here for each new migration; never change an existing one.
    #[test]
    fn applied_migrations_are_unchanged() {
        let expected: &[(i64, &str)] = &[
            (
                1,
                "8f594feb661cf7c470201ee22db5ef05d75e6435806679b10f7059ecc8e5b16dda8a6806cb41c70bdb500a0b8c571f25",
            ),
            (
                2,
                "3911e4aaa1d62cf182c63294541c68d135340fa8e8a82e462eeffe5e2ff040dc68a43bc726d0c83b5fa33ccbfaecca99",
            ),
            (
                3,
                "18bf7fc07aadb38028eab1217bea34297f35aa5f110b4e35741f877ea6e72a990d47ac73fd3dcf8ff2afbd4bfd06369e",
            ),
            (
                4,
                "42ebcea848cadd992b897200663b78a9c81d1e9f899d9c9df6947f1d761c1edc0b65527fce002117ab97c1ce5bfa21e9",
            ),
            (
                5,
                "f5c2906cf05daa8e38c4e339445309ebd645534a585f06adc8854610cbc4c566dc99ab5021cc00aed35e248911f0474b",
            ),
            (
                6,
                "bb9de232eec960f3aba0c926fa34fb9c4ec4b1ee921e2fa9080b18267c37b3fdb367ac1d0c579a2e2c4aca63936725f1",
            ),
            (
                7,
                "0a1c7e4fda955a93bdc6881c1628d16fc46f11e1b2e1c984f03d5d5ddf54d4b35ab5421de8159c4c942bff2055a3192b",
            ),
            (
                8,
                "8f9e133ca7eaa034bc4c59db0b50f04e3d3c4c85b7bfad9b958e017491ce06c9ee56b8d23692e93e1ecdc156a62b4d58",
            ),
            (
                9,
                "9b61ab45039609069f7322f05a6ea944a295ce395783d5a4d17b09bd77c139473babb72e30c77e22c71de5d23e839c0e",
            ),
            (
                10,
                "5cfb1cd682ae2a40e676ecc1cb92d70f1943791bddbd465dcfb1910c21eb4bd082cd12cf971cc80de3a5c8c0c5ac270a",
            ),
            (
                11,
                "0d76d2fce542f0e515ce98de5fd84c4181d4c20d92cf7bc065c0b6236633115fb35d1a80f4bbf3fd5b12426d587627cf",
            ),
            (
                12,
                "f09838405e3e2410220bbffa22fd52230ca1e3943b4476150cebae7635b3165cc1ae227422ea2524518ff1257bad9f02",
            ),
            (
                13,
                "95652d4cf1abe73fa295d4c2eddcd9869a77ae8a68213372b4830e424e62fba21903f4df4a8000e3d079ece441c80d09",
            ),
            (
                14,
                "af882e8f26d2fa155401980d494f04376ea258842b99c899eec014133c640ed56edb84efec252c24b43b5db078c8f7a3",
            ),
            (
                15,
                "934ac66b71d597f7dec5e26c863ffa3379e7d797203d02c8985ce2a2a9e251502facef9913a2295e9a2e7f1fa5819f64",
            ),
            (
                16,
                "2afb04f35fb106dca6bbb9dcc10bd5f4885551caf8194ee567eca5b57a763d1724595db5e021db057c538a3a7a5e28f0",
            ),
            (
                17,
                "bd85bccf4f34c8105234d9f7751d63f87d9ab6df8b3c868058ffcf4aca291ef3699bbbe0bfd72091f38cd2ea07f428ac",
            ),
            (
                18,
                "20c0d820cf20c26bc4f5fdaca48e560dadbc5ee95256771d406638de4d34ad734a16e3a08f7af10a35bb97747d7c393f",
            ),
            (
                19,
                "b09e4dd889f198a6ce71d31227a3dfcf98c9231380dbf00e4d47e8848fab2ec5a9e9053ebc8d16e084d81024744853e2",
            ),
            (
                20,
                "d7b2e1624540e268479fa742be074fb74d51962824f1cb3b1d4686b43bba425ba0f04642321eabd7a22e0a4f508cbe51",
            ),
            (
                21,
                "a774749609d1b2086e6e96605af104ec3d4aeee84f55d4662845dedd87a8e4364196766b09d3a21115fca8e8a15bc726",
            ),
            (
                22,
                "a9e0f230e1b93e76ac4baa91195ff981d85684881772f4b0b04abe93e00658ece93fad57cc388c7e69d489e91f69b5f7",
            ),
            (
                23,
                "b360bee6506a3bb21e17140f55e47a70ff0947269a79f82665d690fa6b48838788cc45194d462bb5d18cd68970bb8c2d",
            ),
            (
                24,
                "a1a154b0da9c412492d781759322a3550549e30e8edd3bd407d4a4477012ca3670231ce9c770d558d9b99beb66520c56",
            ),
            (
                25,
                "4e717ac93b2724871799e0c9c56d5f9dc9d1357ec3029bf4493f896cdc6a0ee3c38916f9f97b7e71261c8d26fe7a6e54",
            ),
            (
                26,
                "25812d45e0e7e2358a607dfd08f20be0609584fe7e81e7def107aab6b05564b9ea192f0938d7f26c0e236c975f71c4c0",
            ),
            (
                27,
                "1f1c7d45dc05452e4bc4d853d870b2fd7bc9da98fbebacc78a5af1e062b592da38a665cc4372447812e512c7959a6d78",
            ),
            (
                28,
                "2d05132d1434929d3208d195528d9f5053dc88cdce15d93b35cb2be97cd66fbb0483b61f08f499c41b9f5b3645480de1",
            ),
            (
                29,
                "635e38284163e065479d57e0ba74c3b4419167f57a4a0f55186bd3d1a6aa7de39e84be52cf76e08454d9f5299f78abaf",
            ),
            (
                30,
                "12183d94c3ff3ffd5ef357951ca6bd88df619df488af2cfac9579cc3f207081012c706f3cecef814243750eb57474bd7",
            ),
            (
                31,
                "a698787273716f2ee9f766b61de9473c481b29d1a21026cc0048e2d351b2e36047f1cf1d3336fa5095a37bdab2da2515",
            ),
            (
                32,
                "28b429d92c71f6025d21b04dfa76afb76ecd4fd2741ff97019f7b792aa100df277416f658b37f8f70fd00bf005b76651",
            ),
            (
                33,
                "5fdc5719b53e8a1e39bbbbd5dcc3d06cf5e09fbb0af115e04e2fa858d4f35d95bf907a6628947e73a2f1bbd7f3f3d2a4",
            ),
            (
                34,
                "9f6817c2df8f685948d5b0f64d082dd6865764db91cc006f4358caabb636ae16af6c28a630fab93383b95f7670f430f4",
            ),
            (
                35,
                "949f573d7a580d0a94bf6b7d594718eb7f1dac976f6462bce62af64e46e351196ec9c2bf51421e4f548129653fe70dbd",
            ),
            (
                36,
                "23117acadb61b8fddb506504686bf702e2c3984508276342d883501c01b157108402a756ca9be0cb70c1b8c15688807c",
            ),
            (
                37,
                "1c62d343ccd3008513365e6613176ed7c9442f01b5d3243436e9b0b00bc40b81bda0f1188f33e7e2881d7b411014f72a",
            ),
            (
                38,
                "b174e692ea6a9a0f2332e7dc22720839a002f4fd945b02fc05b809e4f0a0c51ddccd0a0707cf5cf67650280e345801d7",
            ),
            (
                39,
                "9ca58098a7fd5af6b1ae964a96519983375aedff429b7d9379f369b871a995aa32ac4167e86044c1fc4801deadd436d9",
            ),
            (
                40,
                "95bc2c160e975207e9c27b2e7e2676bb93a4128139f9bc72c7cb7a9d5a38873555eeb5ef4907e8e1fb07df69a05a056b",
            ),
            (
                41,
                "64661c70d1474d4d6c77cf4d0301f734e06368344cb1f55af51227bc45c1756a171590de6e0439e24f41dfca81948e4f",
            ),
            (
                42,
                "50191d012185a0d0032597142e19358987760946bd93163e4e353aa714b70491f823ee9c1b76b1293f17040f6fd7a1c1",
            ),
            (
                43,
                "ec324e8b0c3a0844067e793bbe896330936219830c513d403d5435384784d4488ed048281ba104f0b78b894908885f48",
            ),
            (
                44,
                "0db764ddaef4d902a99143e39c2c5ecb6a4d9ce4dbaef8a99f30e1df686ffa9b77b72ab359875bc0758b2d4ed38a334f",
            ),
            (
                45,
                "b3de1d8dcf61fa6c507fa5c7aeaf586424bac37f9cf642ca64c0d73c28c59f57f563cb2e1a571a95815c95c12f52a849",
            ),
            (
                46,
                "a04d7c142a7b7d99af195dd4fc6f61f77bdb4518c35875c1129d0f83b610002a2f69c1b6d87f40243bd2ae3fa7743be2",
            ),
            (
                47,
                "c1609262f487777b2160c921efc9cf98d4c3de94879922b69f7a8f6ef9e754c11def6df6cf0f1ebb13cc2446716aa7ca",
            ),
            (
                48,
                "dd2666cec6113fdb09581dd1cbbcba43640b3aafd01655801cea8df02d3b3bb080aba20cfffd46c2936d6c8e21aff0d4",
            ),
            (
                49,
                "2c6e9e500b40c3c85c49f520dd5bb25cfacebd0ad98ed1c4e08e452f5ef5b45f0d7e5e0e1998700a86818935e5ab0d02",
            ),
            (
                50,
                "70cc35f7d3d9305e4390dcc51bb5cc63ad223fc39b16c8402b5941211df55a6d82853c97ac0efd51a0394268aa3bcb7b",
            ),
            (
                51,
                "c8c9fa34522980a6a4eaa876dbee4a287328a4b400e15b7250b8f7b1d320444f9b9e7a3aacbf6061ea313ffe45f2036e",
            ),
            (
                52,
                "ef445625949eb4339bde4b8a7b47eda1c6e9b678a614d0e20f44d0820660e7876ec02dd08d529663799658f198612f96",
            ),
            (
                53,
                "09419c35ae19ec366a8b3a41e12b6f6191c88503e0e6686b8846f14e3d791c3f5c922104b75277d9c60126f25c9b84c3",
            ),
            (
                54,
                "d0ac714832f720038381d27be18b88c103fd78ade2b349e1dc52584a76f723067b43e926891bd54c3a2c928023b5970e",
            ),
            (
                55,
                "1c9ea018c42a049e644b24552da4f60c524672fe60a9852e96eae51c25a45a790b83c90cbd7cb3b9e7725aba1060d5cb",
            ),
            (
                56,
                "685c249cf532f5c247b4eb468d444a0ce8fe031dfba2dfc23db7f038ed4dbc08acbfdb80a77553c332e67bf839da14f6",
            ),
            (
                57,
                "c9da0af36c9270fa6cd0a0026c06a75812a64dfb8fbf4471c302a61b26510ac76e78dbdadcc522a251dff3fb0383f1ea",
            ),
            (
                58,
                "eff5d72a70fb75342b4bbe967fe2f532372077c675539c8dec4394685e933a753b345af0cb1ff5de6772817a720b6a6d",
            ),
            (
                59,
                "716bb6e9951343ca370f15f5f843b7e34908631b8df0895a364980fc1047c9245ed4c11e9e18e918fef16a576ff6c0c4",
            ),
            (
                60,
                "c03bd4224fa26edba5bb9e6df245851cb1d3fc7856d88c4f67846b9b60e27f1048748ef71b4ee48b3ea15b958a5a4879",
            ),
            (
                61,
                "5e4ed733287cec62899fa04f0a17f1310c3c11f62735db5ce2690421df62a7224b70cc0f63a8c150c0c1c61060c9779a",
            ),
            (
                62,
                "b44d6d53763c20dfec8aff3912ac4f1e0bbabfcb980742ec691d1d59ebb37abc0097eedac1f91e7f3fe33420252d5990",
            ),
            (
                63,
                "15cd9e8bf704e206e542ca35b5e42c761283bed52ac3b758cc1fa397b8b2330af8c868ba98c86550dfde35a9f00d481a",
            ),
            (
                64,
                "3c4784a98be4eeb2e20a27adf73ecfe7f0388595206b3bb920e4318134e1b1f74308f8d8fb217a276544bb94cdb3edaf",
            ),
            (
                65,
                "45c780b0330667fb477edacc5c1230765d8ff72d917f9d24dc4868ece613db56b997af9e5a3c3421d2ad5e4f9907dd7f",
            ),
            (
                66,
                "7f13cb57fb9fabf2970ecdd4d3589ba84fe0862dcfb73145d6407a1f817a890fee0637af0dbe5614643acfab8c02042b",
            ),
            (
                67,
                "c359d004671d00e4416f4cac0e18aef39c01e4ec1b8c1232c09ff4be4a609f92001c0a2d5fc2f618690e672b5543808f",
            ),
            (
                68,
                "0e42d01be87fa06b4a905beda5f7b978fa0fa965ebda833bb3161d76775eeef8affaea390f8e2c3eed8eabe594f89896",
            ),
            (
                69,
                "6159f059c62b8d299f20fce726b9059551d0db240fdb638925315a78240a95b95110de1f660d4649ec23c15b1f1c0660",
            ),
            (
                70,
                "3a02a0c7387620aad6651b2b4a5a576ee818b85603dc9a472ccd9c04597f1011ab5c714f90bfc9141591790590c1862d",
            ),
            (
                71,
                "fc5fa844633bb2cc5d64c3af2884e310ccd890af32b38132ff629e182885fa41b8f8c6af31c471efc87ed70f9262ee53",
            ),
            (
                72,
                "b02823fa0f359c0398999b160a62bd6d7f599786ec02f0da80f743a2187cbedcc1e1f4d79fe235199dcc020e5ac24186",
            ),
            (
                73,
                "b046803df439ae77a5cd4dca35c270d0e0a280e658d31cb2bf8edfe0c49371819b24d89feb1b3b2c00854c16d6f56406",
            ),
            (
                74,
                "2ecdf97473345430a0df3178dbc69254cba30d16efd9b44104ebbc683773f9db40a4bd23a4fbe20857b37fa738f50769",
            ),
            (
                76,
                "cb16dcabb01ad36d12e2c3fb3d2f23a452755f3570ddcd318f29e3b981a79701eebb8f451eeb534b662c1c125ae501a8",
            ),
            (
                77,
                "04e2206c6d65b6a0dd4da627fbb8e3acb76e3d42a2bdec3e9a14d852273a985faf369c5dabda5713a184e034fb0a2f49",
            ),
            (
                78,
                "588e845844e3a6f802947c6429fc3fe176885740b98755cb1d001842c737766c3b3b1d8c4cb4102223db09aadf47da82",
            ),
            (
                79,
                "e04c477f60a299271fa01fbf707ecd2be31382080d76a180d58affd5f0953899d7d3f81290f4cc636192e3a95f6f43e8",
            ),
            (
                80,
                "84c645115d3eaa8f152a1e84bd1f96123037fea22c9e48776b0afe6e7f46fc04aa42a793aa7763749154ef7ca6e2f5c3",
            ),
            (
                81,
                "eb1134aee8510f58bc0ee5c7e0ff93574b144b547c1fc13d39d8df7e281cf3f9cadbf4a8012c9efa00b322d20f6c0e9f",
            ),
        ];
        let actual: Vec<(i64, String)> = MIGRATOR
            .iter()
            .map(|m| {
                let hex = m.checksum.iter().fold(String::new(), |mut s, b| {
                    let _ = write!(s, "{b:02x}");
                    s
                });
                (m.version, hex)
            })
            .collect();
        for (version, checksum) in expected {
            let found = actual.iter().find(|(v, _)| v == version);
            assert_eq!(
                found.map(|(_, c)| c.as_str()),
                Some(*checksum),
                "migration {version} differs from the one existing databases have applied"
            );
        }
        assert_eq!(
            actual.len(),
            expected.len(),
            "a new migration needs its checksum added to this test"
        );
    }
}
