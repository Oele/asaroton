//! Refresh tokens that come back after they were replaced.
//!
//! A refresh token is good until the one that replaces it, or an access token that came with
//! that one, is used. If it still comes back after that, two have it who should not both have
//! it, and the session is ended (RFC 9700, section 4.14). It is known by its line: the tokens
//! of a session that replace each other begin alike, and the newest of them is stored.

use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};

use asaroton_store::{RefreshToken, now_ts};
use lru::LruCache;

use crate::{Result, Services};

/// Two parts of an app that refresh at the same moment do not end their session: for so long
/// after a token was exchanged, it is refused if it comes back, and no more.
const GRACE: Duration = Duration::from_secs(30);

/// How many tokens are remembered for that.
const MOST: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

/// The refresh tokens that were exchanged last, and when.
#[derive(Debug)]
pub(crate) struct Exchanged(parking_lot::Mutex<LruCache<String, Instant>>);

impl Default for Exchanged {
    fn default() -> Self {
        Self(parking_lot::Mutex::new(LruCache::new(MOST)))
    }
}

impl Exchanged {
    pub(crate) fn add(&self, token: &str) {
        self.0.lock().put(token.to_owned(), Instant::now());
    }

    fn lately(&self, token: &str) -> bool {
        (self.0.lock().peek(token)).is_some_and(|at| at.elapsed() < GRACE)
    }
}

impl Services {
    /// The newest refresh token of the session in which `token`, which is not stored, was
    /// replaced. None when it never was a refresh token of a session that goes on.
    pub async fn replaced_by(&self, token: &str) -> Result<Option<RefreshToken>> {
        let Some(line) = asaroton_auth::refresh_line(token) else {
            return Ok(None);
        };
        // What was exchanged just before a restart is not known any more.
        if self.exchanged.lately(token) || self.started_at.elapsed() < GRACE {
            return Ok(None);
        }
        let newest = self.store.newest_of_refresh_line(line).await?;
        Ok(newest.filter(|newest| newest.expires_ts.is_none_or(|ts| ts > now_ts())))
    }
}
