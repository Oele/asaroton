//! Nonces for what a holder of the registration secret asks.
//!
//! Anybody can have a nonce, so that none is kept: it has in it when it was made, and a
//! signature. Remembered are those that were used, which takes the secret.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use asaroton_auth::token::{generate_session_id, same_secret};
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use sha2::Sha256;

/// How long a nonce is good for.
const LIFE: Duration = Duration::from_mins(1);

/// The nonces of this process.
pub(crate) struct Nonces {
    key: String,
    start: Instant,
    used: Mutex<HashMap<String, Instant>>,
}

impl Default for Nonces {
    fn default() -> Self {
        Self {
            key: asaroton_auth::generate_token("nonce"),
            start: Instant::now(),
            used: Mutex::default(),
        }
    }
}

impl Nonces {
    pub(crate) fn make(&self) -> String {
        self.make_at(Instant::now())
    }

    fn make_at(&self, now: Instant) -> String {
        let at = now.saturating_duration_since(self.start).as_millis();
        let text = format!("{at}_{}", generate_session_id());
        let signature = self.sign(&text);
        format!("{text}_{signature}")
    }

    fn sign(&self, text: &str) -> String {
        // A key of any length will do.
        let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(self.key.as_bytes()) else {
            return generate_session_id();
        };
        mac.update(text.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// Whether this nonce can still be used.
    pub(crate) fn is_good(&self, nonce: &str) -> bool {
        self.is_good_at(nonce, Instant::now()) && !self.used.lock().contains_key(nonce)
    }

    fn is_good_at(&self, nonce: &str, now: Instant) -> bool {
        let Some((text, signature)) = nonce.rsplit_once('_') else {
            return false;
        };
        let made = text.split_once('_').and_then(|(at, _)| at.parse().ok());
        same_secret(signature, &self.sign(text))
            && made.is_some_and(|at| {
                now.saturating_duration_since(self.start + Duration::from_millis(at)) < LIFE
            })
    }

    /// Uses it, for a request that has the secret. False if that cannot be (any more).
    pub(crate) fn take(&self, nonce: &str) -> bool {
        let now = Instant::now();
        let mut used = self.used.lock();
        used.retain(|_, at| now.saturating_duration_since(*at) < LIFE);
        self.is_good_at(nonce, now) && used.insert(nonce.to_owned(), now).is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_nonce_is_good_once_and_for_a_minute() {
        let nonces = Nonces::default();
        let nonce = nonces.make();
        assert_ne!(nonce, nonces.make());
        assert!(nonces.is_good(&nonce) && nonces.is_good(&nonce));
        assert!(nonces.take(&nonce));
        assert!(!nonces.is_good(&nonce) && !nonces.take(&nonce));

        let now = Instant::now();
        let nonce = nonces.make_at(now);
        assert!(nonces.is_good_at(&nonce, now + LIFE / 2));
        assert!(!nonces.is_good_at(&nonce, now + LIFE));
    }

    #[test]
    fn a_nonce_that_was_not_made_here_is_not() {
        let nonces = Nonces::default();
        let nonce = nonces.make();
        assert!(!Nonces::default().is_good(&nonce));
        let later = format!("9{nonce}");
        for other in ["", "_", "0__", "unissued", &nonce[1..], later.as_str()] {
            assert!(!nonces.is_good(other), "{other}");
        }
    }
}
