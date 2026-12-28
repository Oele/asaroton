//! Server signing keys: publishing ours, fetching and caching other servers', and building
//! the public-key maps that signature verification needs.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::{Duration, Instant},
};

use asaroton_core::Pdu;
use asaroton_store::{RemoteVerifyKey, now_ts};
use futures::{StreamExt, TryStreamExt};
use ruma::{
    CanonicalJsonObject, MilliSecondsSinceUnixEpoch, OwnedServerName, OwnedServerSigningKeyId,
    ServerName, UInt,
    api::federation::discovery::{
        OldVerifyKey, ServerSigningKeys, VerifyKey, get_remote_server_keys,
    },
    room_version_rules::RoomVersionRules,
    serde::Base64,
    signatures::{PublicKeyMap, PublicKeySet},
};

use crate::{Error, Federation, Result};

/// The largest key response that is taken from a server: they are a few KB.
const MAX_KEY_DOCUMENT_BYTES: usize = 64 * 1024;
/// What the keys of one response may take in the database.
const MAX_STORED_KEY_BYTES: usize = 1024 * 1024;
/// What all the keys of one server may take there, those it no longer has included.
const MAX_STORED_SERVER_KEY_BYTES: usize = 4 * 1024 * 1024;

/// How long a key that could not be found is not looked for again.
pub(crate) const KEY_MISS_TTL: Duration = Duration::from_mins(10);
/// How long none of a server's keys are looked for after a search that did not find all it was
/// for. That brings all the keys there are, whichever it was for, so another one a moment later
/// would find the same. It is ten times as long as the search took, within these bounds.
const MIN_SEARCH_PAUSE: Duration = Duration::from_secs(5);
const MAX_SEARCH_PAUSE: Duration = Duration::from_mins(1);
/// How long it is known that a server did not answer for its keys: longer than the search for them
/// can be put off.
pub(crate) const SILENT_TTL: Duration = Duration::from_hours(1);

/// The keys of a server are not looked for until then.
pub(crate) struct SearchPause {
    pub(crate) until: Instant,
    unasked: Option<String>,
}

/// How many servers are asked for their keys at the same time for a room that is being joined.
const GATHER_PARALLEL: usize = 64;

/// Where the check of an event gets the keys of other servers.
#[derive(Clone, Copy)]
pub(crate) enum KeySource<'a> {
    /// The database, and the servers themselves and the notaries for what is not in there.
    Ask,
    /// What [`Federation::gather_keys`] came back with. Nobody is asked again.
    Gathered(&'a GatheredKeys),
}

/// The keys that a set of events was signed with, as far as they could be had, and why not for
/// a server that could not be asked for them now.
#[derive(Default)]
pub(crate) struct GatheredKeys(HashMap<OwnedServerName, (Vec<RemoteVerifyKey>, Option<String>)>);

impl GatheredKeys {
    /// As [`Federation::public_keys_for`] answers for these keys, without asking anyone.
    fn keys_for(
        &self,
        server: &ServerName,
        key_ids: &[OwnedServerSigningKeyId],
        at: i64,
    ) -> Result<PublicKeySet> {
        let found = self.0.get(server);
        let named = (found.into_iter().flat_map(|(keys, _)| keys))
            .filter(|key| key_ids.contains(&key.key_id))
            .cloned()
            .collect();
        vouching_keys(server, named, at).map_err(|e| match found {
            Some((_, Some(why))) => Error::Transport(server.to_owned(), why.clone()),
            _ => e,
        })
    }

    /// Whether the server could not be asked for them now.
    fn not_asked(&self, server: &ServerName) -> bool {
        matches!(self.0.get(server), Some((_, Some(_))))
    }
}

/// Those of `keys` that vouch for a signature made at `at`; an error when none does.
///
/// A key only vouches for what was signed while it was valid: a retired key up to the moment it
/// was retired, any other key up to the end of the validity its server last stated for it. (A
/// caller that does not hold the signature to a time passes 0.)
pub(crate) fn vouching_keys(
    server: &ServerName,
    mut keys: Vec<RemoteVerifyKey>,
    at: i64,
) -> Result<PublicKeySet> {
    keys.retain(|k| vouches_at(k, at));
    if keys.is_empty() {
        return Err(Error::NoKeys(server.to_owned()));
    }
    let mut set = PublicKeySet::new();
    for k in keys {
        if let Ok(b) = Base64::parse(&k.verify_key_b64) {
            set.insert(k.key_id.to_string(), b);
        }
    }
    Ok(set)
}

/// Those of `wanted` that a fetch could still supply or refresh: they are not in `held`, or only
/// in a copy whose stated validity has run out before `at`. (A retired key does not change any
/// more.)
pub(crate) fn lacking_keys(wanted: &[String], held: &[RemoteVerifyKey], at: i64) -> Vec<String> {
    let stale = |k: &RemoteVerifyKey| k.expired_ts.is_none() && k.valid_until_ts < at;
    wanted
        .iter()
        .filter(|id| !held.iter().any(|k| k.key_id.as_str() == *id && !stale(k)))
        .cloned()
        .collect()
}

/// The keys an event names for `server`. Servers change keys; an event from before the change
/// can only be checked with the key of its day. A policy server's signature is no server key
/// and is not looked for (it is checked against the room's `m.room.policy` key in step 7 of the
/// checks on receipt); its server may be this one.
pub(crate) fn named_keys(
    event: &CanonicalJsonObject,
    server: &ServerName,
) -> Vec<OwnedServerSigningKeyId> {
    event
        .get("signatures")
        .and_then(|s| s.as_object())
        .and_then(|s| s.get(server.as_str()))
        .and_then(|s| s.as_object())
        .into_iter()
        .flat_map(|by_key| by_key.keys())
        .filter(|id| id.as_str() != asaroton_core::policy::KEY_ID)
        .filter_map(|id| id.as_str().try_into().ok())
        .collect()
}

/// The time at which the keys of an event's signatures must have been valid. Room versions 5
/// and later hold a signature to that: the time the event states. Earlier versions accept any
/// key the server has ever published.
pub(crate) fn signed_at(pdu: &Pdu, rules: &RoomVersionRules) -> i64 {
    if rules.enforce_key_validity {
        i64::try_from(u64::from(pdu.origin_server_ts().0)).unwrap_or(0)
    } else {
        0
    }
}

/// Check that a key document carries a valid signature of the notary it came from, made with
/// one of the notary's keys that we know.
fn signed_by_notary(
    document: &CanonicalJsonObject,
    notary: &ServerName,
    notary_keys: &PublicKeySet,
) -> Result<()> {
    let mut to_verify = document.clone();
    let mut checkable = false;
    if let Some(ruma::CanonicalJsonValue::Object(signatures)) = to_verify.get_mut("signatures") {
        signatures.retain(|entity, _| entity == notary.as_str());
        if let Some(ruma::CanonicalJsonValue::Object(by_key)) = signatures.get_mut(notary.as_str())
        {
            by_key.retain(|key_id, _| notary_keys.contains_key(key_id));
            checkable = !by_key.is_empty();
        }
    }
    if !checkable {
        return Err(Error::Protocol(format!(
            "no signature of {notary} made with a key we know"
        )));
    }
    let mut map = PublicKeyMap::new();
    map.insert(notary.to_string(), notary_keys.clone());
    asaroton_core::signing::verify_json(&map, &to_verify)
        .map_err(|e| Error::Protocol(format!("signature of {notary} does not verify: {e}")))
}

/// How long our published keys are valid for. Spec recommends at most a week.
fn our_key_validity() -> Duration {
    Duration::from_hours(24 * 7)
}

/// The servers whose signatures an event needs.
fn signing_servers(event: &Pdu, rules: &RoomVersionRules) -> BTreeSet<OwnedServerName> {
    let mut servers =
        asaroton_core::signing::required_signing_servers(event.raw(), rules).unwrap_or_default();
    // Of an event that turns out to be redacted, the sender's server must have signed even where
    // the full event does not need it (see `parse_and_verify_with`).
    servers.insert(event.sender().server_name().to_owned());
    servers
}

impl Federation {
    /// Our `/_matrix/key/v2/server` response: current and expired keys, signed by us.
    pub async fn our_server_keys(&self) -> Result<CanonicalJsonObject> {
        let services = &self.services;
        let valid_until =
            now_ts() + i64::try_from(our_key_validity().as_millis()).unwrap_or(i64::MAX);
        let mut verify_keys = BTreeMap::new();
        verify_keys.insert(
            services.signing_key.key_id().clone(),
            VerifyKey::new(services.signing_key.public_key()),
        );
        let mut old_verify_keys = BTreeMap::new();
        for k in services.store.local_signing_keys().await? {
            if let Some(expired) = k.expired_ts
                && let Ok(key) = asaroton_core::SigningKey::from_base64_seed(
                    &k.seed_b64,
                    k.key_id.as_str().trim_start_matches("ed25519:"),
                )
            {
                old_verify_keys.insert(
                    k.key_id.clone(),
                    OldVerifyKey::new(ms(expired), key.public_key()),
                );
            }
        }
        let mut keys = ServerSigningKeys::new(services.config.server_name.clone(), ms(valid_until));
        keys.verify_keys = verify_keys;
        keys.old_verify_keys = old_verify_keys;
        let mut obj = asaroton_core::canonical::from_serialize(&keys)?;
        services
            .signing_key
            .sign_json(&services.config.server_name, &mut obj)?;
        Ok(obj)
    }

    /// [`Self::public_keys_for`] for this server itself: its present key, and those of `key_ids`
    /// that it had before. Our events from before a change of key come back from other servers when
    /// a room is joined again. The database is not asked for a signature with the present key.
    async fn our_public_keys(
        &self,
        key_ids: &[OwnedServerSigningKeyId],
        at: i64,
    ) -> Result<PublicKeySet> {
        let present = &self.services.signing_key;
        let mut set = PublicKeySet::new();
        set.insert(present.key_id().to_string(), present.public_key());
        if key_ids.is_empty() || key_ids.contains(present.key_id()) {
            return Ok(set);
        }
        for old in self.services.store.local_signing_keys().await? {
            if key_ids.contains(&old.key_id)
                && old.expired_ts.is_some_and(|expired| expired >= at)
                && let Ok(key) = asaroton_core::SigningKey::from_base64_seed(
                    &old.seed_b64,
                    old.key_id.key_name().as_str(),
                )
            {
                set.insert(old.key_id.to_string(), key.public_key());
            }
        }
        Ok(set)
    }

    /// Public keys of `server_name` for checking a signature made at `min_valid_until`.
    ///
    /// `key_ids` names the keys the signature at hand was made with. A server changes keys
    /// over time, and an old event is signed with the key of its day: asking only for "the
    /// server's keys" finds the current one and leaves the old event unverifiable. When a
    /// named key is not cached, the server itself is asked first and then the notaries,
    /// which keep the keys they have seen, also of servers that no longer publish them or
    /// no longer exist. A key that was no longer valid at `min_valid_until` is not returned.
    pub async fn public_keys_for(
        &self,
        server_name: &ServerName,
        key_ids: &[OwnedServerSigningKeyId],
        min_valid_until: i64,
    ) -> Result<PublicKeySet> {
        // This is also the first step of inbound X-Matrix authentication. A cached
        // key from before a change of policy must not let a former partner back in.
        crate::check_server(&self.services, server_name)?;
        if server_name == self.services.config.server_name {
            return self.our_public_keys(key_ids, min_valid_until).await;
        }
        // What names no key of the server has no signature of it to check.
        if key_ids.is_empty() {
            return Ok(PublicKeySet::new());
        }
        let wanted: Vec<String> = key_ids.iter().map(ToString::to_string).collect();
        let mut cached = self.cached_keys(server_name, &wanted).await?;
        let mut need = self.to_look_for(server_name, &wanted, &cached, min_valid_until);
        if need.as_ref().is_ok_and(|need| !need.is_empty()) {
            // One at a time looks for the keys of a server: the next finds what came of it.
            let _turn = self.services.key_search_turn(server_name).await;
            cached = self.cached_keys(server_name, &wanted).await?;
            need = self.to_look_for(server_name, &wanted, &cached, min_valid_until);
            if let Ok(ids) = &need
                && !ids.is_empty()
            {
                let found = self
                    .look_for_keys(server_name, ids, min_valid_until, true)
                    .await;
                cached = self.cached_keys(server_name, &wanted).await?;
                need = found.map(|_| Vec::new());
            }
        }
        vouching_keys(server_name, cached, min_valid_until).map_err(|e| need.err().unwrap_or(e))
    }

    /// The keys that are worth looking for: those of `wanted` that are not in `held`, or in a
    /// copy that does not reach to `at`. When that was done a moment ago without success, the
    /// error is what came of it.
    pub(crate) fn to_look_for(
        &self,
        server_name: &ServerName,
        wanted: &[String],
        held: &[RemoteVerifyKey],
        at: i64,
    ) -> Result<Vec<String>> {
        let need = lacking_keys(wanted, held, at);
        let missed = |id: &String| {
            self.key_misses
                .get(&(server_name.to_owned(), id.clone()))
                .is_some_and(|at| at.elapsed() < KEY_MISS_TTL)
        };
        if need.is_empty() {
            return Ok(need);
        }
        if need.iter().all(missed) {
            return Err(Error::NoKeys(server_name.to_owned()));
        }
        match self.search_pauses.get(server_name) {
            Some(pause) if pause.until > Instant::now() => Err(match &pause.unasked {
                Some(why) => Error::Transport(server_name.to_owned(), why.clone()),
                None => Error::NoKeys(server_name.to_owned()),
            }),
            _ => Ok(need),
        }
    }

    /// After a search that took so long without finding all it was for. `unasked` says why nobody
    /// could be asked, when that is how it went.
    pub(crate) fn pause_search(
        &self,
        server_name: &ServerName,
        took: Duration,
        unasked: Option<String>,
    ) {
        let pause = (took.saturating_mul(10)).clamp(MIN_SEARCH_PAUSE, MAX_SEARCH_PAUSE);
        let until = Instant::now() + pause;
        let pause = SearchPause { until, unasked };
        self.search_pauses.insert(server_name.to_owned(), pause);
    }

    /// [`Self::fetch_server_keys`], which remembers what it did not find. Without this every
    /// event signed with an unobtainable key would start a round of requests to its server and
    /// the notaries.
    pub(crate) async fn look_for_keys(
        &self,
        server_name: &ServerName,
        wanted: &[String],
        at: i64,
        store: bool,
    ) -> Result<Vec<RemoteVerifyKey>> {
        let started = Instant::now();
        let found = self.fetch_server_keys(server_name, wanted, at, store).await;
        // Of a database that does not answer nothing is learned about the keys.
        if found.as_ref().is_err_and(Error::is_local) {
            return found;
        }
        let lacking = lacking_keys(wanted, found.as_deref().unwrap_or_default(), at);
        if !lacking.is_empty() {
            let unasked = match &found {
                Err(Error::Transport(_, why)) => Some(why.clone()),
                Err(e) if e.may_pass() => Some(e.to_string()),
                _ => None,
            };
            self.pause_search(server_name, started.elapsed(), unasked);
        }
        // Somebody answered: a key that was not among what they have, or in a copy no fresher
        // than ours, can wait longer.
        if found.is_ok() {
            for id in wanted {
                let key = (server_name.to_owned(), id.clone());
                if lacking.contains(id) {
                    self.key_misses.insert(key, Instant::now());
                } else {
                    self.key_misses.remove(&key);
                }
            }
        }
        found
    }

    /// The keys for checking `events`, which can be the thousands that make up a room: every
    /// server they name is asked once for what we lack, many servers at the same time.
    ///
    /// The members of an old room are on many servers that are long gone. Asked for on the way,
    /// event by event, each of those cost its time limit again for every event of its users,
    /// one after the other: joining a large room took eleven minutes (tracker #447).
    ///
    /// With `until` nobody is waited for after that, and the keys that are here by then have to
    /// do.
    pub(crate) async fn gather_keys(
        &self,
        events: impl Iterator<Item = Pdu>,
        rules: &RoomVersionRules,
        until: Option<Instant>,
    ) -> Result<GatheredKeys> {
        let started = Instant::now();
        // The latest event tells how long a key must have been valid to do for all of them.
        let mut wanted: BTreeMap<OwnedServerName, (BTreeSet<OwnedServerSigningKeyId>, i64)> =
            BTreeMap::new();
        for pdu in events {
            for server in signing_servers(&pdu, rules) {
                let named = named_keys(pdu.raw(), &server);
                // Our own key needs no asking, and one from a server we do not deal with
                // counts for nothing, also when it is still stored.
                if named.is_empty()
                    || server == self.services.config.server_name
                    || crate::check_server(&self.services, &server).is_err()
                {
                    continue;
                }
                let (ids, at) = wanted.entry(server).or_default();
                ids.extend(named);
                *at = signed_at(&pdu, rules).max(*at);
            }
        }
        let asked = wanted.len();
        let found: HashMap<_, _> = futures::stream::iter(wanted)
            .map(|(server, (ids, at))| async move {
                let ids: Vec<_> = ids.into_iter().collect();
                let asked = self.public_keys_for(&server, &ids, at);
                let asked = match until {
                    Some(until) => tokio::time::timeout_at(until.into(), asked).await.ok(),
                    None => Some(asked.await),
                };
                let unasked = match asked {
                    Some(Err(e)) if e.is_local() => return Err(e),
                    Some(Err(e)) if e.may_pass() => Some(e.to_string()),
                    None => Some("no time left to ask for its keys".to_owned()),
                    // None that reaches to the latest event may still be enough for others.
                    _ => None,
                };
                let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
                let keys = self.cached_keys(&server, &ids).await?;
                Ok((server, (keys, unasked)))
            })
            .buffer_unordered(GATHER_PARALLEL)
            .try_collect()
            .await?;
        tracing::info!(
            servers = asked,
            without_keys = found.values().filter(|(keys, _)| keys.is_empty()).count(),
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "gathered the signing keys for a room"
        );
        Ok(GatheredKeys(found))
    }

    /// The servers for want of whose answer an event could not be checked with the `gathered` keys,
    /// whatever a notary said: that it has no keys of a server says nothing about the event, when
    /// the server itself was not heard. None for an event that was checked and refused.
    pub(crate) fn gave_no_answer(
        &self,
        gathered: &GatheredKeys,
        event: &Pdu,
        rules: &RoomVersionRules,
    ) -> Vec<OwnedServerName> {
        let mut servers = signing_servers(event, rules);
        servers.retain(|server| {
            let named = named_keys(event.raw(), server);
            let at = signed_at(event, rules);
            !named.is_empty()
                && (self.silent_servers.contains_key(server) || gathered.not_asked(server))
                && gathered.keys_for(server, &named, at).is_err()
        });
        servers.into_iter().collect()
    }

    /// [`Self::public_keys_for`] from the given source.
    pub(crate) async fn public_keys_from(
        &self,
        source: KeySource<'_>,
        server_name: &ServerName,
        key_ids: &[OwnedServerSigningKeyId],
        at: i64,
    ) -> Result<PublicKeySet> {
        match source {
            KeySource::Gathered(keys) if server_name != self.services.config.server_name => {
                keys.keys_for(server_name, key_ids, at)
            }
            _ => self.public_keys_for(server_name, key_ids, at).await,
        }
    }

    pub(crate) async fn cached_keys(
        &self,
        server_name: &ServerName,
        wanted: &[String],
    ) -> Result<Vec<RemoteVerifyKey>> {
        Ok(if wanted.is_empty() {
            self.services.store.remote_verify_keys(server_name).await?
        } else {
            self.services
                .store
                .remote_verify_keys_for(server_name, wanted)
                .await?
        })
    }

    /// Fetch keys from the server itself and, when that fails or does not yield every key in
    /// `wanted`, from the configured notaries. Each response is verified. All that came is
    /// returned, and with `store` it is stored as well.
    async fn fetch_server_keys(
        &self,
        server_name: &ServerName,
        wanted: &[String],
        min_valid_until: i64,
        store: bool,
    ) -> Result<Vec<RemoteVerifyKey>> {
        // A denied subject must not be looked up through an allowed notary either.
        crate::check_server(&self.services, server_name)?;
        let mut found = Vec::new();
        // Whether a notary said that it has none. Otherwise an error that may pass counts.
        let mut nobody_has_them = false;
        let mut last_err = Error::NoKeys(server_name.to_owned());
        // A server that answers with something else than its keys (it has another name now, say)
        // is one that has none for us, like one that is gone.
        let direct = match self.fetch_keys_direct(server_name).await {
            Ok(keys) => self.take_keys(server_name, server_name, keys, store).await,
            Err(e) => Err(e),
        };
        if direct.as_ref().is_err_and(Error::may_pass) {
            self.silent_servers
                .insert(server_name.to_owned(), Instant::now());
        } else {
            self.silent_servers.remove(server_name);
        }
        match direct {
            Ok(keys) => {
                found.extend(keys);
                if vouch_for_all(&found, wanted, min_valid_until) {
                    return Ok(found);
                }
                tracing::debug!(server = %server_name, ?wanted, "the server does not publish this key any more, asking notaries");
            }
            Err(e) if e.is_local() => return Err(e),
            Err(e) => {
                tracing::debug!(server = %server_name, error = %e, "direct key fetch failed, trying notaries");
                if e.may_pass() {
                    last_err = Error::Transport(server_name.to_owned(), e.to_string());
                }
            }
        }
        for notary in &self.services.config.trusted_key_servers {
            if notary == server_name {
                continue;
            }
            match self
                .fetch_keys_from_notary(notary, server_name, min_valid_until)
                .await
            {
                Ok(list) => {
                    // What a notary says about another server counts because the notary
                    // signs it. Its own keys come from the notary itself.
                    let notary_keys = match self.notary_own_keys(notary).await {
                        Ok(keys) => keys,
                        Err(e) => {
                            tracing::warn!(%notary, error = %e, "cannot check this notary's answers: its own keys are unavailable");
                            if !last_err.may_pass() {
                                last_err = e;
                            }
                            continue;
                        }
                    };
                    // A notary returns every key response it holds for the server; one that
                    // does not check out must not cost us the others.
                    for keys in list {
                        if let Err(e) = signed_by_notary(&keys, notary, &notary_keys) {
                            tracing::warn!(server = %server_name, %notary, error = %e, "ignoring a key response that the notary has not validly signed");
                            continue;
                        }
                        match self.take_keys(server_name, notary, keys, store).await {
                            Ok(keys) => found.extend(keys),
                            Err(e) if e.is_local() => return Err(e),
                            Err(e) => {
                                tracing::debug!(server = %server_name, %notary, error = %e, "ignoring a key response from the notary");
                            }
                        }
                    }
                    if !found.is_empty() && vouch_for_all(&found, wanted, min_valid_until) {
                        return Ok(found);
                    }
                    nobody_has_them = true;
                }
                Err(e) if last_err.may_pass() => {
                    tracing::debug!(server = %server_name, %notary, error = %e, "a notary could not be asked");
                }
                Err(e) => last_err = e,
            }
        }
        if !found.is_empty() {
            Ok(found)
        } else if nobody_has_them {
            Err(Error::NoKeys(server_name.to_owned()))
        } else {
            Err(last_err)
        }
    }

    pub(crate) async fn fetch_keys_direct(
        &self,
        server_name: &ServerName,
    ) -> Result<CanonicalJsonObject> {
        let resp = self
            .client
            .get_json(server_name, "/_matrix/key/v2/server")
            .await?;
        asaroton_core::canonical::from_json_value(resp).map_err(Into::into)
    }

    async fn fetch_keys_from_notary(
        &self,
        notary: &ServerName,
        server_name: &ServerName,
        min_valid_until: i64,
    ) -> Result<Vec<CanonicalJsonObject>> {
        let req =
            get_remote_server_keys::v2::Request::new(server_name.to_owned(), ms(min_valid_until));
        let resp = self.client.send_unauthenticated(notary, req).await?;
        resp.server_keys
            .into_iter()
            .map(|raw| asaroton_core::canonical::from_str(raw.json().get()).map_err(Into::into))
            .collect()
    }

    /// Verify a `ServerSigningKeys` response against itself and give its keys, as they are stored.
    pub(crate) fn checked_keys(
        server_name: &ServerName,
        fetched_from: &ServerName,
        keys: &CanonicalJsonObject,
    ) -> Result<Vec<RemoteVerifyKey>> {
        let key_json = asaroton_core::canonical::to_string(keys);
        if key_json.len() > MAX_KEY_DOCUMENT_BYTES {
            return Err(Error::Protocol(format!(
                "the key response of {server_name} is too large: {} bytes",
                key_json.len()
            )));
        }
        let parsed: ServerSigningKeys =
            serde_json::from_value(asaroton_core::canonical::to_json_value(keys.clone()))?;
        if parsed.server_name != server_name {
            return Err(Error::Protocol(format!(
                "key response for {} was for {}",
                server_name, parsed.server_name
            )));
        }
        // The response must be signed by one of the keys it advertises.
        let mut set = PublicKeySet::new();
        for (id, k) in &parsed.verify_keys {
            set.insert(id.to_string(), k.key.clone());
        }
        let mut map = PublicKeyMap::new();
        map.insert(server_name.to_string(), set);
        // A notary passes the response on with its own signature (and those of notaries it
        // got it from) added; only the origin server's signature is checked here.
        let mut to_verify = keys.clone();
        if let Some(ruma::CanonicalJsonValue::Object(sigs)) = to_verify.get_mut("signatures") {
            sigs.retain(|entity, _| entity == server_name.as_str());
        }
        asaroton_core::signing::verify_json(&map, &to_verify)
            .map_err(|e| Error::Protocol(format!("server key response not validly signed: {e}")))?;

        // Spec: a key is valid until the lesser of the stated validity and seven days from
        // now; the copy is refreshed at half of that. (Without the cap, a server stating a year
        // was believed for half a year, and not asked again before: tracker #136.)
        let valid_until = i64::try_from(u64::from(parsed.valid_until_ts.0)).unwrap_or(i64::MAX);
        let now = now_ts();
        let effective_valid_until = refresh_at(valid_until, now);
        // A response that has run out is what a notary keeps of a key the server has since
        // replaced. It is stored with the validity it really had: enough for events signed
        // back then, and a newer event signed with it prompts a fresh look at the server.
        // (The store never lowers a validity it already holds, so a notary's stale copy of a
        // key that is still current does no harm.)
        let stored_valid_until = if valid_until <= now {
            valid_until
        } else {
            effective_valid_until
        };
        // Every key is stored with the document. A server has a few keys.
        let count = parsed.verify_keys.len() + parsed.old_verify_keys.len();
        if count.saturating_mul(key_json.len()) > MAX_STORED_KEY_BYTES {
            return Err(Error::Protocol(format!(
                "the key response of {server_name} is too large: {count} keys in {} bytes",
                key_json.len()
            )));
        }
        let mut rows = Vec::new();
        for (id, k) in &parsed.verify_keys {
            rows.push(RemoteVerifyKey {
                server_name: server_name.to_owned(),
                key_id: id.clone(),
                verify_key_b64: k.key.encode(),
                valid_until_ts: stored_valid_until,
                expired_ts: None,
                fetched_ts: now,
                fetched_from: fetched_from.to_owned(),
                key_json: key_json.clone(),
            });
        }
        for (id, k) in &parsed.old_verify_keys {
            rows.push(RemoteVerifyKey {
                server_name: server_name.to_owned(),
                key_id: id.clone(),
                verify_key_b64: k.key.encode(),
                valid_until_ts: effective_valid_until,
                expired_ts: Some(i64::try_from(u64::from(k.expired_ts.0)).unwrap_or(i64::MAX)),
                fetched_ts: now,
                fetched_from: fetched_from.to_owned(),
                key_json: key_json.clone(),
            });
        }
        Ok(rows)
    }

    /// The keys in a `ServerSigningKeys` response, verified against itself, and with `store`
    /// stored.
    pub(crate) async fn take_keys(
        &self,
        server_name: &ServerName,
        fetched_from: &ServerName,
        keys: CanonicalJsonObject,
        store: bool,
    ) -> Result<Vec<RemoteVerifyKey>> {
        let rows = Self::checked_keys(server_name, fetched_from, &keys)?;
        if store {
            self.store_keys(server_name, &rows).await?;
        }
        Ok(rows)
    }

    async fn store_keys(&self, server_name: &ServerName, rows: &[RemoteVerifyKey]) -> Result<()> {
        // Keys that a server no longer has are kept, for the events they signed: up to a limit.
        let _turn = self.services.server_keys_turn(server_name).await;
        let held = self.services.store.remote_verify_keys(server_name).await?;
        let kept = held
            .iter()
            .filter(|k| !rows.iter().any(|r| r.key_id == k.key_id));
        let kept: usize = kept.map(|k| k.key_json.len()).sum();
        let new: usize = rows.iter().map(|k| k.key_json.len()).sum();
        if kept + new > MAX_STORED_SERVER_KEY_BYTES {
            return Err(Error::Protocol(format!(
                "{server_name} has more keys here than are kept for one server"
            )));
        }
        let rows = rows.to_vec();
        self.services.store.store_remote_verify_keys(rows).await?;
        Ok(())
    }

    /// The keys of a notary itself, for checking its signature on what it hands out. Only
    /// the notary is asked: who vouches for a notary's key is not a question for a notary.
    async fn notary_own_keys(&self, notary: &ServerName) -> Result<PublicKeySet> {
        let now = now_ts();
        let mut cached = self.services.store.remote_verify_keys(notary).await?;
        if cached.is_empty() || cached.iter().all(|k| k.valid_until_ts < now) {
            let keys = self.fetch_keys_direct(notary).await?;
            self.take_keys(notary, notary, keys, true).await?;
            cached = self.services.store.remote_verify_keys(notary).await?;
        }
        let mut set = PublicKeySet::new();
        for k in cached {
            if let Ok(b) = Base64::parse(&k.verify_key_b64) {
                set.insert(k.key_id.to_string(), b);
            }
        }
        Ok(set)
    }
}

fn ms(ts: i64) -> MilliSecondsSinceUnixEpoch {
    MilliSecondsSinceUnixEpoch(UInt::try_from(ts.max(0)).unwrap_or(UInt::MAX))
}

/// Servers whose keys an incoming event needs, with the event's own timestamp as the
/// minimum validity.
pub fn event_signature_servers(event: &CanonicalJsonObject) -> Vec<OwnedServerName> {
    event
        .get("signatures")
        .and_then(|s| s.as_object())
        .map(|m| {
            m.keys()
                .filter_map(|k| OwnedServerName::try_from(k.as_str()).ok())
                .collect()
        })
        .unwrap_or_default()
}

/// Seven days: a key document vouches for its keys no longer than this past the moment it was
/// fetched, whatever it states (the specification's bound).
const MAX_VOUCHED_MS: i64 = 7 * 24 * 3600 * 1000;

/// When a copy of a key document stating validity up to `stated`, fetched at `now`, is due for
/// a refresh: halfway to the lesser of `stated` and seven days on.
fn refresh_at(stated: i64, now: i64) -> i64 {
    let until = stated.min(now.saturating_add(MAX_VOUCHED_MS));
    now + (until - now).max(0) / 2
}

/// Until when a cached key is vouched for by the document it came in: what the server stated,
/// and never more than seven days past the fetch (the specification's bound, whatever the
/// stored refresh time says). This is not `valid_until_ts`, which is when the copy is due for
/// a refresh.
fn vouched_until(key: &RemoteVerifyKey) -> i64 {
    let bound = key.fetched_ts.saturating_add(MAX_VOUCHED_MS);
    serde_json::from_str::<serde_json::Value>(&key.key_json)
        .ok()
        .and_then(|doc| doc.get("valid_until_ts")?.as_i64())
        .map_or(key.valid_until_ts, |stated| {
            stated.min(bound).max(key.valid_until_ts)
        })
        .min(bound)
}

/// Whether `keys` has every key in `wanted` in a copy that vouches for a signature made at `at`
/// (trivially so when none is named). A server that has replaced a key without listing the old
/// one leaves us with a copy that has run out; a notary may hold one that reaches further.
fn vouch_for_all(keys: &[RemoteVerifyKey], wanted: &[String], at: i64) -> bool {
    wanted.iter().all(|id| {
        keys.iter()
            .any(|k| k.key_id.as_str() == id && vouches_at(k, at))
    })
}

/// Whether the key vouches for a signature made at `at`: a retired key up to the moment it
/// was retired, any other key to the end of its stated validity.
fn vouches_at(key: &RemoteVerifyKey, at: i64) -> bool {
    key.expired_ts.unwrap_or_else(|| vouched_until(key)) >= at
}

#[cfg(test)]
mod validity_tests {
    use super::*;

    fn key(stated: i64, refresh_at: i64, fetched: i64, expired: Option<i64>) -> RemoteVerifyKey {
        RemoteVerifyKey {
            server_name: ruma::server_name!("example.org").to_owned(),
            key_id: "ed25519:k".try_into().unwrap_or_else(|_| unreachable!()),
            verify_key_b64: String::new(),
            valid_until_ts: refresh_at,
            expired_ts: expired,
            fetched_ts: fetched,
            fetched_from: ruma::server_name!("example.org").to_owned(),
            key_json: format!(r#"{{"server_name":"example.org","valid_until_ts":{stated}}}"#),
        }
    }

    #[test]
    fn a_key_vouches_to_the_end_of_its_stated_validity() {
        const DAY: i64 = 24 * 3600 * 1000;
        // Fetched at 100 days with a stated validity of one more day; due for a refresh at
        // half of that. It vouches for the whole day, not just the half.
        let fresh = key(101 * DAY, 100 * DAY + DAY / 2, 100 * DAY, None);
        assert!(vouches_at(&fresh, 100 * DAY + DAY / 2 + 1));
        assert!(vouches_at(&fresh, 101 * DAY));
        assert!(!vouches_at(&fresh, 101 * DAY + 1));
        // A server that states a year is believed for seven days, and asked again after
        // three and a half (tracker #136: it was believed for half the year).
        assert_eq!(refresh_at(465 * DAY, 100 * DAY), 100 * DAY + 7 * DAY / 2);
        let generous = key(465 * DAY, refresh_at(465 * DAY, 100 * DAY), 100 * DAY, None);
        assert!(vouches_at(&generous, 107 * DAY));
        assert!(!vouches_at(&generous, 107 * DAY + 1));
        // A copy stored before the cap, due for a refresh half a year on, is bounded too.
        let stored_before = key(465 * DAY, 282 * DAY, 100 * DAY, None);
        assert!(!vouches_at(&stored_before, 107 * DAY + 1));
        // A short stated validity is halved as before.
        assert_eq!(refresh_at(101 * DAY, 100 * DAY), 100 * DAY + DAY / 2);
        // One that has run out is due at once.
        assert_eq!(refresh_at(99 * DAY, 100 * DAY), 100 * DAY);
        // A retired key vouches up to its retirement, whatever its document states.
        let retired = key(101 * DAY, 100 * DAY, 100 * DAY, Some(50 * DAY));
        assert!(vouches_at(&retired, 50 * DAY));
        assert!(!vouches_at(&retired, 50 * DAY + 1));
        // A caller that does not tie the signature to a time asks about time zero.
        assert!(vouches_at(&retired, 0) && vouches_at(&fresh, 0));
        // A document that cannot be read leaves the stored value.
        let mut unreadable = key(0, 100 * DAY, 100 * DAY, None);
        unreadable.key_json = "not json".into();
        assert!(vouches_at(&unreadable, 100 * DAY) && !vouches_at(&unreadable, 100 * DAY + 1));
    }
}
