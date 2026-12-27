//! The keys of servers that send us a request while we know nothing of them.
//!
//! Such a server looks up a profile or joins a first room. Until it has shown its key, all there is
//! is a name. So its keys are kept in memory, for as many servers as fit, and only some are looked
//! for at the same time. They come into the database when the server signs an event for us.

use std::{collections::HashMap, time::Duration};

use asaroton_store::{RemoteVerifyKey, now_ts};
use parking_lot::Mutex;
use ruma::{
    OwnedServerName, OwnedServerSigningKeyId, ServerName,
    signatures::{PublicKeyMap, PublicKeySet},
};
use tokio::sync::Semaphore;

use crate::{
    Error, Federation, Result,
    keys::{lacking_keys, vouching_keys},
};

/// How many of these servers are remembered.
const MAX_VISITORS: usize = 1000;
/// The keys of one, as they are kept: a normal server has a few hundred bytes.
const MAX_VISITOR_BYTES: usize = 64 * 1024;
/// Of how many the keys are looked for at the same time, and how long a request waits for that.
const MAX_SEARCHES: usize = 200;
const MAX_WAIT: Duration = Duration::from_secs(10);

pub(crate) struct Visitors {
    keys: Mutex<HashMap<OwnedServerName, Vec<RemoteVerifyKey>>>,
    searches: Semaphore,
}

impl Default for Visitors {
    fn default() -> Self {
        Self {
            keys: Mutex::default(),
            searches: Semaphore::new(MAX_SEARCHES),
        }
    }
}

impl Visitors {
    fn get(&self, server: &ServerName) -> Vec<RemoteVerifyKey> {
        self.keys.lock().get(server).cloned().unwrap_or_default()
    }

    fn remember(&self, server: &ServerName, found: Vec<RemoteVerifyKey>) {
        if found.iter().map(|k| k.key_json.len()).sum::<usize>() > MAX_VISITOR_BYTES {
            return;
        }
        let mut keys = self.keys.lock();
        // Whoever is forgotten is asked again.
        if keys.len() >= MAX_VISITORS && !keys.contains_key(server) {
            keys.clear();
        }
        keys.insert(server.to_owned(), found);
    }

    /// Forgets the keys that would have to be fetched again.
    pub(crate) fn prune(&self) {
        let now = now_ts();
        let fresh = |k: &RemoteVerifyKey| k.valid_until_ts > now;
        self.keys.lock().retain(|_, keys| keys.iter().any(fresh));
    }
}

impl Federation {
    /// The key that a request of `origin` says it is signed with.
    pub(crate) async fn request_key(
        &self,
        origin: &ServerName,
        key_id: &OwnedServerSigningKeyId,
    ) -> Result<PublicKeyMap> {
        crate::check_server(&self.services, origin)?;
        let now = now_ts();
        let wanted = [key_id.to_string()];
        let held = self.cached_keys(origin, &wanted).await?;
        let keys = if lacking_keys(&wanted, &held, now).is_empty() {
            vouching_keys(origin, held, now)?
        } else if *origin == self.services.config.server_name
            || !held.is_empty()
            || !self.stored_keys(origin).await?.is_empty()
        {
            let named = std::slice::from_ref(key_id);
            self.public_keys_for(origin, named, now).await?
        } else {
            self.visitor_key(origin, key_id, now).await?
        };
        Ok(PublicKeyMap::from([(origin.to_string(), keys)]))
    }

    async fn visitor_key(
        &self,
        origin: &ServerName,
        key_id: &OwnedServerSigningKeyId,
        now: i64,
    ) -> Result<PublicKeySet> {
        let wanted = [key_id.to_string()];
        let mut held = self.visitors.get(origin);
        if !self.to_look_for(origin, &wanted, &held, now)?.is_empty() {
            let _turn = self.services.key_search_turn(origin).await;
            held = self.visitors.get(origin);
            let need = self.to_look_for(origin, &wanted, &held, now)?;
            if !need.is_empty() {
                let place = tokio::time::timeout(MAX_WAIT, self.visitors.searches.acquire());
                let Ok(_place) = place.await else {
                    // Its other requests, which wait for this one, do not wait as long again.
                    self.pause_search(origin, Duration::ZERO, None);
                    return Err(Error::NoKeys(origin.to_owned()));
                };
                held = self.look_for_keys(origin, &need, now, false).await?;
                self.visitors.remember(origin, held.clone());
            }
        }
        held.retain(|k| k.key_id == *key_id);
        vouching_keys(origin, held, now)
    }
}
