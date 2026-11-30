//! Incoming transactions that failed on a local error, and the bound on answering them with
//! an error (tracker issue 114).
//!
//! A transaction that meets a local error (the database pool timed out, a write did not
//! finish) is answered with 500, so that its sender sends it again: the spec has a sender
//! retry a transaction until it gets a 200. A failure that does not go away, say a bug that
//! makes the store refuse one event every time, would then hold up everything that server has
//! for this one, for good. So once a transaction has failed [`ATTEMPTS`] times and its first
//! failure is the retry window ago (ten minutes unless configured), its next attempt is taken
//! in as it can be, as before issue 114: an event that fails is reported to the sender as
//! refused, an EDU that fails is dropped.
//!
//! Both conditions have to hold. A sender that tries again every few seconds keeps getting
//! the error for the whole window, so that a database that is overloaded for some minutes
//! loses nothing; one that waits long between attempts still gets a few of them.
//!
//! What is counted lives in the process: a restart starts the count anew.

use std::time::{Duration, Instant};

use dashmap::DashMap;
use ruma::{OwnedServerName, ServerName};

/// How many attempts at a transaction fail on a local error at least before it is taken in
/// without what fails.
pub(crate) const ATTEMPTS: u32 = 3;
/// How long after its first failure a transaction is still failed on a local error, unless
/// `federation.local_failure_retry_secs` says otherwise.
pub(crate) const WINDOW: Duration = Duration::from_mins(10);
/// A transaction whose sender stopped trying is forgotten after this long.
const FORGET_AFTER: Duration = Duration::from_hours(24);
/// At most this many transactions are remembered. Every sender has one transaction to this
/// server under way at a time, so this is far more than are ever failing at once; when it is
/// reached, a transaction that fails for the first time is taken in without what fails.
const MAX_REMEMBERED: usize = 10_000;

/// The incoming transactions that failed on a local error: how often, and the first time when.
#[derive(Debug, Default)]
pub(crate) struct FailedTransactions(DashMap<(OwnedServerName, String), (u32, Instant)>);

impl FailedTransactions {
    /// Whether a local error may still fail this attempt at the transaction (and have it
    /// answered with an error). Not once it has failed [`ATTEMPTS`] times and the first of
    /// those is `window` ago: then it is to be taken in without what fails.
    pub(crate) fn may_fail(
        &self,
        origin: &ServerName,
        txn_id: &str,
        window: Duration,
        now: Instant,
    ) -> bool {
        match self.0.get(&(origin.to_owned(), txn_id.to_owned())) {
            Some(entry) => {
                let (count, first) = *entry;
                count < ATTEMPTS || now.saturating_duration_since(first) < window
            }
            None => self.0.len() < MAX_REMEMBERED,
        }
    }

    /// Note an attempt that failed on a local error. Returns how many have failed so far, and
    /// how long ago the first did.
    pub(crate) fn failed(
        &self,
        origin: &ServerName,
        txn_id: &str,
        now: Instant,
    ) -> (u32, Duration) {
        let mut entry = self
            .0
            .entry((origin.to_owned(), txn_id.to_owned()))
            .or_insert((0, now));
        entry.0 += 1;
        (entry.0, now.saturating_duration_since(entry.1))
    }

    /// Forget a transaction that was answered with 200. Returns how many attempts at it had
    /// failed, and how long ago the first did.
    pub(crate) fn forget(
        &self,
        origin: &ServerName,
        txn_id: &str,
        now: Instant,
    ) -> Option<(u32, Duration)> {
        self.0
            .remove(&(origin.to_owned(), txn_id.to_owned()))
            .map(|(_, (count, first))| (count, now.saturating_duration_since(first)))
    }

    /// Forget the transactions whose senders stopped trying.
    pub(crate) fn prune(&self, now: Instant) {
        self.0
            .retain(|_, (_, first)| now.saturating_duration_since(*first) < FORGET_AFTER);
    }
}

#[cfg(test)]
mod tests {
    use ruma::server_name;

    use super::*;

    const MINUTE: Duration = Duration::from_mins(1);

    #[test]
    fn a_transaction_is_failed_until_it_has_failed_often_and_long_enough() {
        let failed = FailedTransactions::default();
        let origin = server_name!("remote.example");
        let start = Instant::now();
        assert!(failed.may_fail(origin, "t", WINDOW, start), "a new one");

        // A sender that tries again at once: three failures in no time are not enough.
        for n in 1..=ATTEMPTS {
            assert_eq!(failed.failed(origin, "t", start).0, n);
            assert!(failed.may_fail(origin, "t", WINDOW, start + MINUTE));
        }
        assert!(failed.may_fail(origin, "t", WINDOW, start + 9 * MINUTE));
        // Long enough as well: the next attempt is taken in without what fails.
        assert!(!failed.may_fail(origin, "t", WINDOW, start + 10 * MINUTE));
        // Another transaction of the same server is a transaction of its own.
        assert!(failed.may_fail(origin, "u", WINDOW, start + 10 * MINUTE));
        assert!(failed.may_fail(
            server_name!("other.example"),
            "t",
            WINDOW,
            start + 10 * MINUTE
        ));
    }

    #[test]
    fn a_sender_that_waits_long_still_gets_its_attempts() {
        let failed = FailedTransactions::default();
        let origin = server_name!("remote.example");
        let start = Instant::now();
        failed.failed(origin, "t", start);
        failed.failed(origin, "t", start + 20 * MINUTE);
        assert!(
            failed.may_fail(origin, "t", WINDOW, start + 40 * MINUTE),
            "two failures, however long ago, are not enough"
        );
        assert_eq!(
            failed.failed(origin, "t", start + 40 * MINUTE),
            (3, 40 * MINUTE)
        );
        assert!(!failed.may_fail(origin, "t", WINDOW, start + 60 * MINUTE));
    }

    #[test]
    fn a_transaction_that_succeeds_is_forgotten() {
        let failed = FailedTransactions::default();
        let origin = server_name!("remote.example");
        let start = Instant::now();
        for _ in 0..ATTEMPTS {
            failed.failed(origin, "t", start);
        }
        assert_eq!(
            failed.forget(origin, "t", start + MINUTE),
            Some((ATTEMPTS, MINUTE))
        );
        assert_eq!(failed.forget(origin, "t", start + MINUTE), None);
        // A later failure under the same ID starts the count anew.
        assert_eq!(failed.failed(origin, "t", start + 20 * MINUTE).0, 1);
        assert!(failed.may_fail(origin, "t", WINDOW, start + 40 * MINUTE));
    }

    #[test]
    fn what_is_remembered_is_bounded() {
        let failed = FailedTransactions::default();
        let origin = server_name!("remote.example");
        let start = Instant::now();
        failed.failed(origin, "old", start);
        failed.failed(origin, "new", start + 23 * 60 * MINUTE);
        failed.prune(start + 24 * 60 * MINUTE);
        assert_eq!(failed.forget(origin, "old", start), None, "pruned a day on");
        assert!(failed.forget(origin, "new", start).is_some());

        for n in 0..MAX_REMEMBERED {
            failed.failed(origin, &n.to_string(), start);
        }
        assert!(
            !failed.may_fail(origin, "one more", WINDOW, start),
            "a full table takes a new failure in without what fails"
        );
        assert!(
            failed.may_fail(origin, "0", WINDOW, start),
            "one it remembers is still counted"
        );
    }
}
