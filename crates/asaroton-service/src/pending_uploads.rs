//! The media IDs that users reserved (`/media/v1/create`) and that no file came for yet. How many
//! a user may have at once is counted here, from the start of the server on.

use std::{collections::HashMap, time::Duration};

use asaroton_store::Ts;
use ruma::{OwnedUserId, UserId};

use crate::{Error, Result};

/// Reserved IDs that a user may have at once.
const MOST_PENDING: usize = 100;
/// How long a request may wait for a file that is still to come. A reverse proxy in front commonly
/// gives up after a minute.
const LONGEST_WAIT: Duration = Duration::from_secs(50);

#[derive(Debug)]
pub(crate) struct PendingUploads {
    /// Per user, until when each of their IDs is good.
    until: dashmap::DashMap<OwnedUserId, HashMap<String, Ts>>,
    /// The IDs whose files come, for those who wait for one.
    arrived: tokio::sync::broadcast::Sender<String>,
}

impl Default for PendingUploads {
    fn default() -> Self {
        Self {
            until: dashmap::DashMap::new(),
            arrived: tokio::sync::broadcast::Sender::new(64),
        }
    }
}

impl PendingUploads {
    /// Counts an ID that `user` reserves at `now`.
    pub(crate) fn add(&self, user: &UserId, media_id: &str, now: Ts, until: Ts) -> Result<()> {
        let mut theirs = self.until.entry(user.to_owned()).or_default();
        theirs.retain(|_, until| *until > now);
        if theirs.len() >= MOST_PENDING {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::LimitExceeded(
                    ruma::api::error::LimitExceededErrorData::new(),
                ),
                http::StatusCode::TOO_MANY_REQUESTS,
                "Too many uploads are pending. Finish some of them first.",
            ));
        }
        theirs.insert(media_id.to_owned(), until);
        Ok(())
    }

    /// The file came, or the ID could not be reserved after all.
    pub(crate) fn done(&self, user: &UserId, media_id: &str) {
        if let Some(mut theirs) = self.until.get_mut(user) {
            theirs.remove(media_id);
        }
        // An error means that nobody waits.
        let _ = self.arrived.send(media_id.to_owned());
    }

    /// Forgets what is no longer good at `now`.
    pub(crate) fn sweep(&self, now: Ts) {
        self.until.retain(|_, theirs| {
            theirs.retain(|_, until| *until > now);
            !theirs.is_empty()
        });
    }

    /// To wait for a file, for `wait` at most. To be made before looking whether the file is there:
    /// one that comes right after the look is not missed.
    pub(crate) fn arrivals(&self, wait: Duration) -> Arrivals {
        Arrivals {
            until: tokio::time::Instant::now() + wait.min(LONGEST_WAIT),
            arrived: self.arrived.subscribe(),
        }
    }
}

pub(crate) struct Arrivals {
    until: tokio::time::Instant,
    arrived: tokio::sync::broadcast::Receiver<String>,
}

impl Arrivals {
    /// Waits until there is reason to look for this file again; `false` when the time is over.
    pub(crate) async fn may_have(&mut self, media_id: &str) -> bool {
        // Who fell behind looks again.
        let theirs = async { while self.arrived.recv().await.is_ok_and(|id| id != media_id) {} };
        tokio::time::timeout_at(self.until, theirs).await.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use ruma::user_id;

    use super::*;

    #[test]
    fn a_user_reserves_so_many_at_once() {
        let pending = PendingUploads::default();
        let alice = user_id!("@alice:example.org");
        for n in 0..MOST_PENDING {
            pending.add(alice, &n.to_string(), 0, 10).unwrap();
        }
        let refused = pending.add(alice, "more", 9, 19);
        assert!(matches!(
            refused,
            Err(Error::Matrix { status, .. }) if status == http::StatusCode::TOO_MANY_REQUESTS
        ));
        assert!(
            pending
                .add(user_id!("@bob:example.org"), "bobs", 9, 19)
                .is_ok()
        );
        pending.done(alice, "7");
        assert!(pending.add(alice, "more", 9, 19).is_ok());
        assert!(pending.add(alice, "even more", 9, 19).is_err());
        // Those that were not used in time make room.
        assert!(pending.add(alice, "even more", 10, 20).is_ok());
        pending.sweep(19);
        assert_eq!(pending.until.len(), 1);
    }

    #[tokio::test]
    async fn who_waits_gets_the_file_when_it_comes() {
        let pending = PendingUploads::default();
        let alice = user_id!("@alice:example.org");
        let coming = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            // Another file, and then the one.
            pending.done(alice, "other");
            tokio::time::sleep(Duration::from_millis(50)).await;
            pending.done(alice, "one");
        };
        let mut arrivals = pending.arrivals(Duration::from_secs(20));
        let started = std::time::Instant::now();
        let (came, ()) = tokio::join!(arrivals.may_have("one"), coming);
        assert!(came);
        assert!(started.elapsed() >= Duration::from_millis(100));

        // One that came before the wait began is told as well.
        let mut arrivals = pending.arrivals(Duration::from_millis(20));
        pending.done(alice, "one");
        assert!(arrivals.may_have("one").await);
        assert!(!arrivals.may_have("one").await);
    }
}
