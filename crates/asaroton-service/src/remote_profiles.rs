//! Profiles of other servers' users, remembered for a few minutes.
//!
//! Sync reports the profile fields of local users only (MSC4429), so a client that shows a
//! status next to a name asks for the field of everybody else, one request per field, again
//! for each room it opens, and gets a 404 for most (Element Web, tracker #448). Each of these
//! was a request to the user's own server, and a server that does not answer kept the client
//! waiting for its full time limit every time.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use ruma::{OwnedUserId, UserId};
use serde_json::Value;
use tokio::{sync::OnceCell, time::Instant};

use crate::{Error, Result, Services};

/// How long a profile is good for a client that asks for one of its custom fields.
const REMEMBER_ANSWER: Duration = Duration::from_mins(5);
/// The same for a failure: shorter, as the server may be back at any time.
const REMEMBER_FAILURE: Duration = Duration::from_mins(2);
/// How many users' profiles are remembered.
const MOST_PROFILES: NonZeroUsize = NonZeroUsize::new(2000).unwrap();
/// A profile that is larger than this as JSON is handed out but not kept: together they could
/// otherwise fill more than a hundred megabytes.
const LARGEST_KEPT: usize = 16 * 1024;

/// Whether an answer from a few minutes ago will do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    /// Ask the user's server now, or wait for the answer to a request that is under way.
    Now,
    /// An answer that is remembered will do.
    Recent,
}

/// One server's answer, or its failure, and when it came.
#[derive(Debug)]
struct Known {
    at: Instant,
    answer: Result<Value>,
}

impl Known {
    fn is_recent(&self) -> bool {
        let good_for = if self.answer.is_ok() {
            REMEMBER_ANSWER
        } else {
            REMEMBER_FAILURE
        };
        self.at.elapsed() < good_for
    }
}

/// The answers by user. A cell without a value is a request under way.
#[derive(Debug)]
pub(crate) struct RemoteProfiles(
    std::sync::Mutex<lru::LruCache<OwnedUserId, Arc<OnceCell<Known>>>>,
);

impl Default for RemoteProfiles {
    fn default() -> Self {
        Self(std::sync::Mutex::new(lru::LruCache::new(MOST_PROFILES)))
    }
}

impl RemoteProfiles {
    fn lock(&self) -> std::sync::MutexGuard<'_, lru::LruCache<OwnedUserId, Arc<OnceCell<Known>>>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn cell(&self, user_id: &UserId, freshness: Freshness) -> Arc<OnceCell<Known>> {
        let mut cells = self.lock();
        if let Some(cell) = cells.get(user_id)
            && cell
                .get()
                .is_none_or(|known| freshness == Freshness::Recent && known.is_recent())
        {
            return Arc::clone(cell);
        }
        let cell = Arc::new(OnceCell::new());
        cells.put(user_id.to_owned(), Arc::clone(&cell));
        cell
    }

    /// The profile as remembered or as `ask` gives it. Requests for the same user at the same
    /// time share one `ask`; when the one that runs it is dropped, the next takes over.
    async fn get<F>(
        &self,
        user_id: &UserId,
        freshness: Freshness,
        ask: impl FnOnce() -> F,
    ) -> Result<Value>
    where
        F: Future<Output = Result<Value>>,
    {
        let cell = self.cell(user_id, freshness);
        let known = cell
            .get_or_init(|| async {
                let answer = ask().await;
                Known {
                    at: Instant::now(),
                    answer,
                }
            })
            .await;
        if let Ok(profile) = &known.answer
            && profile.to_string().len() > LARGEST_KEPT
        {
            let mut cells = self.lock();
            if cells.peek(user_id).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                cells.pop(user_id);
            }
        }
        match &known.answer {
            Ok(profile) => Ok(profile.clone()),
            Err(error) => Err(again(error)),
        }
    }
}

/// The same failure for another request.
fn again(error: &Error) -> Error {
    match error {
        Error::Matrix {
            kind,
            status,
            message,
        } => Error::matrix(kind.clone(), *status, message.clone()),
        Error::Custom {
            errcode,
            status,
            message,
        } => Error::custom(errcode.clone(), *status, message.clone()),
        Error::Relayed { status, body } => Error::Relayed {
            status: *status,
            body: body.clone(),
        },
        other => Error::internal(other.to_string()),
    }
}

impl Services {
    /// The profile of a user of another server.
    pub async fn remote_profile(&self, user_id: &UserId, freshness: Freshness) -> Result<Value> {
        self.remote_profiles
            .get(user_id, freshness, || async {
                self.federation().remote_profile(user_id).await
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ruma::user_id;
    use serde_json::json;

    use super::*;

    /// A server that counts how often it is asked and takes a second to answer.
    #[derive(Default)]
    struct Server(AtomicUsize);

    impl Server {
        fn asked(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }

        async fn answer(&self) -> Result<Value> {
            let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(json!({ "answer": n }))
        }

        fn failure(&self) -> std::future::Ready<Result<Value>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err(Error::not_found("No such user.")))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_remembered_for_a_while_unless_a_fresh_one_is_asked_for() {
        let (profiles, server) = (RemoteProfiles::default(), Server::default());
        let bob = user_id!("@bob:remote.test");
        let get = |freshness| profiles.get(bob, freshness, || server.answer());

        assert_eq!(
            get(Freshness::Recent).await.ok(),
            Some(json!({ "answer": 1 }))
        );
        assert_eq!(
            get(Freshness::Recent).await.ok(),
            Some(json!({ "answer": 1 }))
        );
        // A fresh answer is asked for, and is what the others get from then on.
        assert_eq!(get(Freshness::Now).await.ok(), Some(json!({ "answer": 2 })));
        assert_eq!(
            get(Freshness::Recent).await.ok(),
            Some(json!({ "answer": 2 }))
        );
        tokio::time::advance(REMEMBER_ANSWER).await;
        assert_eq!(
            get(Freshness::Recent).await.ok(),
            Some(json!({ "answer": 3 }))
        );
        // Another user's profile is another matter.
        let carol = user_id!("@carol:remote.test");
        let other = profiles.get(carol, Freshness::Recent, || server.answer());
        assert_eq!(other.await.ok(), Some(json!({ "answer": 4 })));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_is_remembered_too_and_comes_back_as_it_was() {
        let (profiles, server) = (RemoteProfiles::default(), Server::default());
        let bob = user_id!("@bob:remote.test");
        for _ in 0..3 {
            let answer = profiles
                .get(bob, Freshness::Recent, || server.failure())
                .await;
            assert!(
                matches!(&answer, Err(Error::Matrix { status, .. }) if *status == http::StatusCode::NOT_FOUND),
                "{answer:?}"
            );
        }
        assert_eq!(server.asked(), 1);
        tokio::time::advance(REMEMBER_FAILURE).await;
        let answer = profiles
            .get(bob, Freshness::Recent, || server.answer())
            .await;
        assert_eq!(answer.ok(), Some(json!({ "answer": 2 })));
    }

    #[tokio::test(start_paused = true)]
    async fn requests_at_the_same_time_share_one_question() {
        let (profiles, server) = (RemoteProfiles::default(), Server::default());
        let bob = user_id!("@bob:remote.test");
        let get = |freshness| profiles.get(bob, freshness, || server.answer());
        let (a, b, c) = tokio::join!(
            get(Freshness::Recent),
            get(Freshness::Recent),
            get(Freshness::Now)
        );
        let one = Some(json!({ "answer": 1 }));
        assert_eq!((a.ok(), b.ok(), c.ok()), (one.clone(), one.clone(), one));
        assert_eq!(server.asked(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_is_dropped_leaves_the_question_to_the_next() {
        let (profiles, server) = (RemoteProfiles::default(), Server::default());
        let bob = user_id!("@bob:remote.test");
        let get = || profiles.get(bob, Freshness::Recent, || server.answer());
        let gave_up = tokio::time::timeout(Duration::from_millis(100), get()).await;
        assert!(gave_up.is_err());
        assert_eq!(get().await.ok(), Some(json!({ "answer": 2 })));
    }

    #[tokio::test]
    async fn a_very_large_profile_is_handed_out_but_not_kept() {
        let profiles = RemoteProfiles::default();
        let bob = user_id!("@bob:remote.test");
        let large = json!({ "org.example.long": "x".repeat(LARGEST_KEPT) });
        let answer = profiles
            .get(bob, Freshness::Recent, || async { Ok(large.clone()) })
            .await;
        assert_eq!(answer.ok(), Some(large));
        assert!(profiles.lock().is_empty());
    }
}
