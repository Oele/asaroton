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
    /// the database reported a lock conflict or other transient condition. Data and constraint errors, corrupt rows
    /// and "not found" are not: they would fail the same way every time.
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
                        return sqlite_contention(sqlite);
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

#[cfg(feature = "sqlite")]
pub(crate) fn sqlite_contention(error: &sqlx::sqlite::SqliteError) -> bool {
    use sqlx::error::DatabaseError as _;
    // The low byte of an extended result is its primary code (BUSY or LOCKED),
    // so conditions such as BUSY_SNAPSHOT are also retried.
    error
        .code()
        .and_then(|code| code.parse::<u32>().ok())
        .is_some_and(|code| matches!(code & 0xff, 5 | 6))
}

/// Whether a Postgres SQLSTATE is a passing condition worth a retry: class 08 connection
/// exception, 53 insufficient resources, 58 system error; 40001 serialization failure, 40P01
/// deadlock, 55P03 lock not available, 57P01-57P05 shutdown, cannot connect now, idle timeout.
fn transient_sqlstate(code: &str) -> bool {
    code.starts_with("08")
        || code.starts_with("53")
        || code.starts_with("58")
        || matches!(code, "40001" | "40P01" | "55P03")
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
            "08006", "40001", "40P01", "53300", "55P03", "57P01", "58030",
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
