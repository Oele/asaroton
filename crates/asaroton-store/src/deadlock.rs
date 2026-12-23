//! What a MySQL write does after a deadlock: wait a moment and run again. The attribute
//! [`retry_deadlocks`](asaroton_store_macros::retry_deadlocks) puts this around the store's methods.
use std::time::Duration;

pub(crate) use tokio::time::sleep;

use crate::Error;

/// After this many deadlocks the caller gets the error. One transaction of each deadlock goes
/// on, so that even a crowd with one lock in common is through before.
const MOST: u32 = 16;

/// The deadlocks that one call has met.
#[derive(Debug, Default)]
pub(crate) struct Deadlocks(u32);

impl Deadlocks {
    /// How long to wait before the next run, or `None` if `result` is what the caller gets.
    pub(crate) fn wait<T>(&mut self, result: &crate::Result<T>) -> Option<Duration> {
        if !result.as_ref().is_err_and(is_deadlock) {
            return None;
        }
        if self.0 == MOST {
            tracing::warn!(deadlocks = self.0, "a write keeps running into deadlocks");
            return None;
        }
        self.0 += 1;
        tracing::debug!(deadlocks = self.0, "write tried again after a deadlock");
        // Those that met here must not meet again: a random time, up to 64 ms after a few.
        let most = 2_u64 << self.0.min(5);
        Some(Duration::from_millis(rand::random_range(1..=most)))
    }
}

/// `InnoDB` chose this transaction to end a deadlock, and has rolled all of it back.
fn is_deadlock(error: &Error) -> bool {
    /// `ER_LOCK_DEADLOCK`
    const DEADLOCK: u16 = 1213;
    let Error::Database(sqlx::Error::Database(error)) = error else {
        return false;
    };
    error
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .is_some_and(|error| error.number() == DEADLOCK)
}
