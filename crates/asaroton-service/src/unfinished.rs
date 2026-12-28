//! Work in many steps of which the database holds that it is not finished: what a stop of the
//! server breaks off, or a failure leaves, is gone on with.
//!
//! The request that asks for it notes it in the database, in one transaction with the change that
//! it belongs to, and goes on with it at once. A worker does what is left then.

use std::{collections::HashMap, sync::Arc, time::Duration};

use asaroton_store::{Ts, now_ts};
use ruma::{OwnedUserId, UserId};
use tokio::sync::Notify;

use crate::{Result, Services, keep_going::keep_going};

/// How long the request waits for it. Longer only when other servers keep it waiting, or with
/// very many rooms: it then goes on without the request.
const ASKED_WITHIN: Duration = Duration::from_secs(20);
/// How long the worker waits before it tries again; twice as long each time.
const RETRY: Duration = Duration::from_secs(10);
const LONGEST_RETRY: Duration = Duration::from_secs(3600);
/// What this often and for this long could not be done stays as it is.
const TRIES: u32 = 3;
const TRIED_FOR_MS: i64 = 24 * 3600 * 1000;

/// What is still to be done for one user.
pub(crate) trait Unfinished: Send + Sync + Sized + 'static {
    /// What the log calls it.
    const WHAT: &'static str;

    fn user_id(&self) -> &UserId;
    fn since_ts(&self) -> Ts;

    /// Wakes the worker.
    fn wake(services: &Services) -> &Notify;

    /// All of it that the database holds.
    fn all(services: &Services) -> impl Future<Output = Result<Vec<Self>>> + Send;

    /// Goes on with what there is to do for this user, and says whether nothing is left. Never
    /// twice at the same time for one user.
    fn go_on(services: &Services, user_id: &UserId) -> impl Future<Output = Result<bool>> + Send;

    /// Leaves it at what could be done.
    fn give_up(&self, services: &Services) -> impl Future<Output = Result<()>> + Send;
}

impl Services {
    /// Does what was just noted for this user. What goes wrong is for the worker, and no reason
    /// to say that it was not done.
    pub(crate) async fn finish_now<T: Unfinished>(self: &Arc<Self>, user_id: &UserId) {
        let (services, user) = (Arc::clone(self), user_id.to_owned());
        let rest = tokio::spawn(async move {
            if !go_on::<T>(&services, &user).await {
                T::wake(&services).notify_one();
            }
        });
        let _ = tokio::time::timeout(ASKED_WITHIN, rest).await;
    }
}

/// Whether nothing is left to be done for this user.
async fn go_on<T: Unfinished>(services: &Services, user_id: &UserId) -> bool {
    // The request and the worker do not do the same twice.
    let _turn = services.txn_turn(user_id, None, T::WHAT).await;
    T::go_on(services, user_id).await.unwrap_or_else(|error| {
        tracing::warn!(what = T::WHAT, %user_id, %error, "this is not finished yet and will be retried");
        false
    })
}

/// Finishes what is not finished, that from before the start first.
pub(crate) fn start_worker<T: Unfinished>(services: Arc<Services>) {
    keep_going(T::WHAT, services, |services| async move {
        let mut tried: HashMap<OwnedUserId, u32> = HashMap::new();
        let mut pause = RETRY;
        loop {
            let left = match T::all(&services).await {
                Ok(unfinished) => {
                    let mut left = false;
                    for one in unfinished {
                        left |= !take_up(&services, &one, &mut tried).await;
                    }
                    left
                }
                Err(error) => {
                    tracing::warn!(what = T::WHAT, %error, "looking up what is not finished will be retried");
                    true
                }
            };
            if services.closing.has_begun() {
                return;
            }
            if !left {
                tried.clear();
                pause = LONGEST_RETRY;
            }
            tokio::select! {
                () = T::wake(&services).notified() => pause = RETRY,
                () = tokio::time::sleep(pause) => pause = (2 * pause).min(LONGEST_RETRY),
            }
        }
    });
}

/// Whether this one needs no further look.
async fn take_up<T: Unfinished>(
    services: &Services,
    one: &T,
    tried: &mut HashMap<OwnedUserId, u32>,
) -> bool {
    if go_on::<T>(services, one.user_id()).await {
        return true;
    }
    let tries = tried.entry(one.user_id().to_owned()).or_default();
    *tries += 1;
    if *tries < TRIES || now_ts() - one.since_ts() < TRIED_FOR_MS {
        return false;
    }
    match one.give_up(services).await {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(what = T::WHAT, user_id = %one.user_id(), %error, "giving up on this failed");
            false
        }
    }
}
