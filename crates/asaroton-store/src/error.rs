//! Storage errors.

/// Errors from the storage layer.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Database failure.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    /// Migration failure.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),

    /// A stored row could not be turned back into a protocol object.
    #[error("corrupt stored data: {0}")]
    Corrupt(String),

    /// Protocol-level error while decoding stored events.
    #[error(transparent)]
    Core(#[from] asaroton_core::Error),

    /// JSON failure.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// A write that was running in a task of its own did not come back.
    #[error("the write did not finish: {0}")]
    Interrupted(String),

    /// The requested row does not exist.
    #[error("not found: {0}")]
    NotFound(&'static str),

    /// Administrative OAuth issuance was refused by the current account or client policy.
    #[error("administrative OAuth grant denied")]
    AdminGrantDenied,

    /// The account no longer accepts new credentials.
    #[error("account is deactivated")]
    AccountDeactivated,

    /// The account is locked against password login.
    #[error("account is locked")]
    AccountLocked,

    /// The password changed or was removed after verification.
    #[error("password credential is no longer current")]
    StalePasswordCredential,

    /// The verified registration address already belongs to an account.
    #[error("registration email address already in use")]
    RegistrationEmailInUse,

    /// The classic signup proof is unavailable, expired, or unconfirmed.
    #[error("invalid registration email proof")]
    InvalidRegistrationEmailProof,

    /// A uniqueness constraint was violated (user exists, alias taken, ...).
    #[error("already exists: {0}")]
    AlreadyExists(&'static str),

    /// A write that would break what the stored data holds to, such as an event linked to
    /// events of another room.
    #[error("refused: {0}")]
    Refused(String),

    /// A room with this ID was deleted, and not all of it is gone.
    #[error("the room is still being removed")]
    RoomIsLeaving,

    /// The delayed event was sent, cancelled or restarted in the meantime.
    #[error("the delayed event is no longer pending")]
    NotPending,

    /// A conversion between databases failed in one of the tables.
    #[error("table {table}: {error}")]
    Converting {
        table: &'static str,
        error: Box<Error>,
    },
}

impl Error {
    /// Whether this is a passing failure that trying again later may well get past: the pool
    /// timed out or closed, the connection or the disk failed, a write did not finish, or
    /// the database reported a lock conflict or other transient condition. Data and constraint
    /// errors, corrupt rows and "not found" are not: they would fail the same way every time.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Error::Database(db) => match db {
                sqlx::Error::PoolTimedOut
                | sqlx::Error::PoolClosed
                | sqlx::Error::Io(_)
                | sqlx::Error::Tls(_)
                | sqlx::Error::WorkerCrashed => true,
                sqlx::Error::Database(d) => {
                    #[cfg(feature = "sqlite")]
                    if let Some(sqlite) = d.try_downcast_ref::<sqlx::sqlite::SqliteError>() {
                        return sqlite_primary_code(sqlite).is_some_and(transient_sqlite_code);
                    }
                    #[cfg(feature = "mysql")]
                    if let Some(mysql) = d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                        && transient_mysql_number(mysql.number())
                    {
                        return true;
                    }
                    d.code().is_some_and(|c| transient_sqlstate(&c))
                }
                _ => false,
            },
            Error::Interrupted(_) => true,
            _ => false,
        }
    }
}

impl Error {
    /// Whether the database had no room for what was written. That says nothing about what it was,
    /// and a smaller write may still go well.
    #[must_use]
    pub fn is_full(&self) -> bool {
        let Error::Database(sqlx::Error::Database(d)) = self else {
            return false;
        };
        #[cfg(feature = "sqlite")]
        if let Some(sqlite) = d.try_downcast_ref::<sqlx::sqlite::SqliteError>() {
            return sqlite_primary_code(sqlite) == Some(13);
        }
        #[cfg(feature = "mysql")]
        if let Some(mysql) = d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
            return matches!(mysql.number(), 1021 | 1114);
        }
        d.code().is_some_and(|code| code == "53100")
    }
}

/// Another connection has the lock: BUSY or LOCKED.
#[cfg(feature = "sqlite")]
pub(crate) fn sqlite_contention(error: &sqlx::sqlite::SqliteError) -> bool {
    sqlite_primary_code(error).is_some_and(|code| matches!(code, 5 | 6))
}

/// The low byte of an extended result, so that conditions such as `BUSY_SNAPSHOT` count as
/// what they are a kind of.
#[cfg(feature = "sqlite")]
fn sqlite_primary_code(error: &sqlx::sqlite::SqliteError) -> Option<u32> {
    use sqlx::error::DatabaseError as _;
    Some(error.code()?.parse::<u32>().ok()? & 0xff)
}

/// Whether a primary result of `SQLite` says something of the moment and not of the data: BUSY,
/// LOCKED, NOMEM, READONLY, INTERRUPT, IOERR, FULL, CANTOPEN and PROTOCOL.
#[cfg(feature = "sqlite")]
fn transient_sqlite_code(code: u32) -> bool {
    matches!(code, 5..=10 | 13..=15)
}

/// Whether a `MySQL` error is a passing condition that its SQLSTATE does not tell: most have the
/// general `HY000`.
#[cfg(feature = "mysql")]
fn transient_mysql_number(number: u16) -> bool {
    matches!(
        number,
        // Reading or writing a file failed, the disk or a table is full.
        1021 | 1024 | 1026 | 1030 | 1114 | 1180 | 1878 | 3675
        // Out of memory, connections, locks or transactions.
        | 1037 | 1038 | 1041 | 1203 | 1206 | 1226 | 1637 | 3015 | 3985
        // Somebody else holds a lock.
        | 1205 | 1689 | 3572
        // The server takes no writes at the moment, or ended the statement or the session.
        | 1290 | 1317 | 1836 | 1874 | 3024 | 3169 | 3989
    )
}

/// Whether an SQLSTATE is a passing condition worth a retry: class 08 connection exception, 53
/// insufficient resources, 58 system error; 25006 read-only (the database is a standby at the
/// moment), 25P03 and 25P04 a transaction that idled or took too long, 40001 serialization
/// failure, 40P01 deadlock, 55P03 lock not available, 57014 statement cancelled or timed out,
/// 57P01-57P05 shutdown, cannot connect now, idle timeout.
fn transient_sqlstate(code: &str) -> bool {
    code.starts_with("08")
        || code.starts_with("53")
        || code.starts_with("58")
        || matches!(
            code,
            "25006" | "25P03" | "25P04" | "40001" | "40P01" | "55P03" | "57014"
        )
        || code.starts_with("57P")
}

/// Result alias for the storage layer.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether the underlying error is a unique-constraint violation.
    pub fn is_unique_violation(&self) -> bool {
        match self {
            Self::Database(sqlx::Error::Database(db)) => db.is_unique_violation(),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, transient_sqlstate};

    #[test]
    fn transient_postgres_conditions_and_pool_failures_are_transient() {
        for code in [
            "08006", "25006", "25P03", "25P04", "40001", "40P01", "53300", "55P03", "57014",
            "57P01", "58030",
        ] {
            assert!(transient_sqlstate(code), "{code}");
        }
        for code in ["22P05", "23505", "42P01", "XX000"] {
            assert!(!transient_sqlstate(code), "{code}");
        }
        assert!(Error::Database(sqlx::Error::PoolTimedOut).is_transient());
        assert!(Error::Interrupted("cancelled".into()).is_transient());
        assert!(!Error::Corrupt("bad row".into()).is_transient());
        assert!(!Error::Database(sqlx::Error::RowNotFound).is_transient());
    }
}
