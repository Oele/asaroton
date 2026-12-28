//! What failed on a local error in incoming transactions, and the bound on answering those with
//! an error (tracker issues 114 and 727).
//!
//! A transaction that meets a local error (the database pool timed out, a write did not
//! finish) is answered with 500, so that its sender sends it again: the spec has a sender
//! retry a transaction until it gets a 200. A failure that does not go away, say a bug that
//! makes the store refuse one event every time, would then hold up everything that server has
//! for this one, for good. So an event or EDU is left out when it fails after [`ATTEMPTS`]
//! failures and [`WINDOW`] has passed since the first failure of that server.
//!
//! Only a failure counts at which the database takes another write. An outage is over at some
//! time, and until then nothing is left out, however long it takes.
//!
//! Each event and EDU is counted by itself, and not the transaction: Synapse 1.167 sends one that
//! gets a 500 some eleven times in nine minutes, and then the same events and EDUs under
//! another ID.
//!
//! What is counted lives in the process: a restart starts the count anew.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use dashmap::DashMap;
use ruma::{OwnedServerName, ServerName};
use sha2::{Digest, Sha256};

/// How many times an event or EDU fails on a local error at least before it is left out.
pub(crate) const ATTEMPTS: u32 = 3;
/// How long the transactions of a server are at least still failed on a local error, unless
/// `federation.local_failure_retry_secs` says otherwise. This is for a lock or a slow moment that
/// only some writes meet. Synapse has tried some seven times by then.
pub(crate) const WINDOW: Duration = Duration::from_mins(5);
/// The failures of a server that does not come back are forgotten after this long.
const FORGET_AFTER: Duration = Duration::from_hours(24);
/// At most this many events and EDUs of one server are remembered, two transactions full. Then its
/// oldest goes, so that no server pushes out what is known of another.
const MAX_OF_SERVER: usize = 300;
/// ... and of all servers together. Beyond that a failure is not counted, so that the
/// transaction goes on being answered with an error.
const MAX_REMEMBERED: usize = 100_000;

/// An event or EDU: a digest of the event's ID, or of the text of the EDU.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Part([u8; 32]);

impl Part {
    pub(crate) fn of(id_or_text: &str) -> Self {
        Self(Sha256::digest(id_or_text.as_bytes()).into())
    }
}

/// What failed of one server since the last transaction of it that was answered with 200.
#[derive(Debug)]
struct Failures {
    first: Instant,
    /// How often each part failed, the oldest first.
    parts: Vec<(Part, u32)>,
}

#[derive(Debug, Default)]
pub(crate) struct FailedParts {
    of: DashMap<OwnedServerName, Failures>,
    total: AtomicUsize,
}

impl FailedParts {
    /// Whether a part that failed again is left out: it had failed [`ATTEMPTS`] times before, and
    /// `window` has passed since the first failure of this server.
    pub(crate) fn is_to_blame(
        &self,
        origin: &ServerName,
        part: Part,
        window: Duration,
        now: Instant,
    ) -> bool {
        self.of.get(origin).is_some_and(|failed| {
            let often = |&(of, times): &(Part, u32)| of == part && times >= ATTEMPTS;
            failed.parts.iter().any(often) && now.saturating_duration_since(failed.first) >= window
        })
    }

    /// Counts a failure of a part. Returns how often it has failed so far, and how long ago the
    /// first failure of this server was.
    pub(crate) fn failed(&self, origin: &ServerName, part: Part, now: Instant) -> (u32, Duration) {
        let mut failed = self.of.entry(origin.to_owned()).or_insert(Failures {
            first: now,
            parts: Vec::new(),
        });
        let since = now.saturating_duration_since(failed.first);
        if let Some((_, times)) = failed.parts.iter_mut().find(|(of, _)| *of == part) {
            *times += 1;
            return (*times, since);
        }
        if failed.parts.len() >= MAX_OF_SERVER {
            failed.parts.remove(0);
        } else if self.total.fetch_add(1, Ordering::Relaxed) >= MAX_REMEMBERED {
            self.total.fetch_sub(1, Ordering::Relaxed);
            return (1, since);
        }
        failed.parts.push((part, 1));
        (1, since)
    }

    /// Forgets what failed of a server, one of whose transactions was answered with 200. Returns
    /// how long ago the first failure was.
    pub(crate) fn forget(&self, origin: &ServerName, now: Instant) -> Option<Duration> {
        let (_, failed) = self.of.remove(origin)?;
        self.total.fetch_sub(failed.parts.len(), Ordering::Relaxed);
        Some(now.saturating_duration_since(failed.first))
    }

    /// Forgets the failures of long ago.
    pub(crate) fn prune(&self, now: Instant) {
        self.of.retain(|_, failed| {
            let keep = now.saturating_duration_since(failed.first) < FORGET_AFTER;
            if !keep {
                self.total.fetch_sub(failed.parts.len(), Ordering::Relaxed);
            }
            keep
        });
    }
}

/// The write that tells whether the database takes any. There is one at a time, and those that
/// wait for it go by how it ended.
#[derive(Debug, Default)]
pub(crate) struct TestWrite(tokio::sync::Mutex<Option<(Instant, bool)>>);

impl TestWrite {
    pub(crate) async fn goes_well(&self, write: impl Future<Output = bool>) -> bool {
        let asked = Instant::now();
        let mut last = self.0.lock().await;
        match *last {
            Some((ended, well)) if ended >= asked => well,
            _ => {
                let well = write.await;
                *last = Some((Instant::now(), well));
                well
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use ruma::server_name;

    use super::*;

    const MINUTE: Duration = Duration::from_mins(1);

    #[test]
    fn a_part_is_to_blame_when_it_has_failed_often_and_long_enough() {
        let failed = FailedParts::default();
        let (origin, part) = (server_name!("remote.example"), Part::of("$a"));
        let start = Instant::now();
        let to_blame =
            |part, minutes| failed.is_to_blame(origin, part, WINDOW, start + minutes * MINUTE);
        for n in 1..=ATTEMPTS {
            assert!(!to_blame(part, 60), "after {} failures", n - 1);
            assert_eq!(failed.failed(origin, part, start).0, n);
        }
        assert!(!to_blame(part, 4));
        assert!(to_blame(part, 5));

        // Another part has to fail as often, but the time counts for all of the server.
        let other = Part::of("$b");
        for n in 1..=ATTEMPTS {
            assert!(!to_blame(other, 60));
            assert_eq!(
                failed.failed(origin, other, start + 5 * MINUTE),
                (n, 5 * MINUTE)
            );
        }
        assert!(to_blame(other, 5));
        let elsewhere = server_name!("other.example");
        assert!(!failed.is_to_blame(elsewhere, part, WINDOW, start + 60 * MINUTE));
    }

    #[test]
    fn a_transaction_that_is_done_starts_the_count_anew() {
        let failed = FailedParts::default();
        let [origin, other] = [server_name!("a.example"), server_name!("b.example")];
        let (part, start) = (Part::of("$a"), Instant::now());
        for _ in 0..ATTEMPTS {
            failed.failed(origin, part, start);
            failed.failed(other, part, start);
        }
        assert_eq!(failed.forget(origin, start + MINUTE), Some(MINUTE));
        assert_eq!(failed.forget(origin, start + MINUTE), None);
        assert!(!failed.is_to_blame(origin, part, WINDOW, start + 9 * MINUTE));
        assert!(failed.is_to_blame(other, part, WINDOW, start + 9 * MINUTE));
        assert_eq!(
            failed.failed(origin, part, start + 9 * MINUTE),
            (1, Duration::ZERO)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn many_failures_at_once_make_one_write() {
        let (test, writes) = (TestWrite::default(), AtomicUsize::new(0));
        for (round, well) in [(1, false), (2, true)] {
            let write = || {
                test.goes_well(async {
                    writes.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(MINUTE).await;
                    well
                })
            };
            let all = futures::future::join_all((0..9).map(|_| write())).await;
            assert_eq!(all, [well; 9]);
            assert_eq!(writes.load(Ordering::Relaxed), round);
        }
    }

    #[test]
    fn what_is_remembered_is_bounded() {
        let failed = FailedParts::default();
        let [origin, other] = [server_name!("a.example"), server_name!("b.example")];
        let start = Instant::now();
        let part = |n: usize| Part::of(&n.to_string());
        for n in 0..=MAX_OF_SERVER {
            failed.failed(origin, part(n), start);
        }
        assert_eq!(failed.failed(origin, part(1), start).0, 2);
        assert_eq!(
            failed.failed(origin, part(0), start).0,
            1,
            "the oldest went"
        );
        assert_eq!(failed.total.load(Ordering::Relaxed), MAX_OF_SERVER);
        failed.prune(start + FORGET_AFTER);
        assert_eq!(failed.forget(origin, start), None);
        assert_eq!(failed.total.load(Ordering::Relaxed), 0);

        failed.failed(origin, part(0), start);
        failed.total.store(MAX_REMEMBERED, Ordering::Relaxed);
        for _ in 0..=ATTEMPTS {
            assert_eq!(failed.failed(other, part(0), start).0, 1, "not counted");
        }
        assert!(!failed.is_to_blame(other, part(0), Duration::ZERO, start));
        assert_eq!(failed.failed(origin, part(0), start).0, 2, "one it knows");
    }
}
