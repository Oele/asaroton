//! Answering as a notary (`/_matrix/key/v2/query`): the keys of other servers, with our signature,
//! for whoever asks.
//!
//! An answer is ready within ten seconds, and has what is there by then. A server that joins a
//! large room asks for the keys of a thousand servers at once, and most of those are in the
//! database when we are in that room too. For what is not, the server itself is asked, and no
//! other notary: whoever asks us can do that as well, and two notaries that name each other would
//! go round in circles. A server is asked once in ten minutes at most, whatever it answers.
//!
//! What a server that we know nothing of answers is kept in memory for that time. Its keys come
//! into the database when it signs something that this server has to check.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_store::RemoteVerifyKey;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, join_all},
};
use parking_lot::Mutex;
use ruma::{
    CanonicalJsonObject, OwnedServerName, ServerName,
    api::federation::discovery::ServerSigningKeys, serde::Raw,
};
use tokio::sync::Semaphore;

use crate::{Error, Federation, Result, keys::KEY_MISS_TTL};

/// How many servers of one request are answered for, the first of them when it names more.
/// Servers send a thousand names at a time, some twice that.
const MAX_SERVERS: usize = 2048;
/// How many of those are asked for their keys. The rest is answered for with what is stored.
const MAX_ASKED: usize = 100;
/// How many servers are asked at the same time, over all requests. Nobody waits for a place.
const MAX_ASKED_AT_ONCE: usize = 200;
/// How many servers that we know nothing of are asked, and remembered, in ten minutes.
const MAX_STRANGERS: usize = 1000;
/// How long a server has to answer.
const ASK_TIME: Duration = Duration::from_secs(8);
/// After how long a request gets what is there, and how much of that goes into reading what is
/// stored.
const ANSWER_TIME: Duration = Duration::from_secs(9);
const READ_TIME: Duration = Duration::from_secs(4);
/// The key documents in one answer: a normal one is a few hundred bytes.
const MAX_ANSWER_BYTES: usize = 4 * 1024 * 1024;

/// What a request wants to know of one server.
#[derive(Debug)]
pub struct NotaryQuery {
    pub server: OwnedServerName,
    /// The keys it names, if any: one that is not held is looked for, whatever else is.
    pub key_ids: Vec<String>,
    /// Until when the keys should be valid.
    pub valid_until: i64,
}

/// The key document of a server that we know nothing of, when it has one. Of a server that we
/// know it is in the database once this is ready.
type Reply = Shared<BoxFuture<'static, Option<String>>>;

/// The servers that were asked in the last ten minutes, and when.
#[derive(Default)]
struct Asked(Mutex<HashMap<OwnedServerName, (Instant, Reply)>>);

impl Asked {
    /// The reply of `server`, which `ask` asks when nobody did. `None` when it may not be asked
    /// because `limit` others were.
    fn reply(
        &self,
        server: &ServerName,
        limit: usize,
        ask: impl FnOnce() -> Option<Reply>,
    ) -> Option<Reply> {
        let mut asked = self.0.lock();
        if let Some((at, reply)) = asked.get(server)
            && at.elapsed() < KEY_MISS_TTL
        {
            return Some(reply.clone());
        }
        asked.remove(server);
        if asked.len() >= limit {
            asked.retain(|_, (at, _)| at.elapsed() < KEY_MISS_TTL);
        }
        if asked.len() >= limit {
            return None;
        }
        let reply = ask()?;
        asked.insert(server.to_owned(), (Instant::now(), reply.clone()));
        Some(reply)
    }

    fn prune(&self) {
        let mut asked = self.0.lock();
        asked.retain(|_, (at, _)| at.elapsed() < KEY_MISS_TTL);
    }
}

/// What was asked lately on behalf of others.
pub(crate) struct Notary {
    /// Servers of which keys are stored.
    known: Asked,
    strangers: Asked,
    places: Arc<Semaphore>,
}

impl Default for Notary {
    fn default() -> Self {
        Self {
            known: Asked::default(),
            strangers: Asked::default(),
            places: Arc::new(Semaphore::new(MAX_ASKED_AT_ONCE)),
        }
    }
}

impl Notary {
    pub(crate) fn prune(&self) {
        self.known.prune();
        self.strangers.prune();
    }
}

/// An answer in the making.
#[derive(Default)]
struct Answer {
    seen: HashSet<String>,
    bytes: usize,
    documents: Vec<Raw<ServerSigningKeys>>,
}

impl Answer {
    fn is_full(&self) -> bool {
        self.bytes >= MAX_ANSWER_BYTES
    }

    fn push(&mut self, document: &CanonicalJsonObject) -> Result<()> {
        let text = asaroton_core::canonical::to_string(document);
        self.bytes += text.len();
        let raw = serde_json::value::RawValue::from_string(text)?;
        self.documents.push(Raw::from_json(raw));
        Ok(())
    }
}

impl Federation {
    /// The key documents of one server, as [`Self::notary_answer`] has them.
    pub async fn notary_answer_for(
        &self,
        query: NotaryQuery,
    ) -> Result<Vec<Raw<ServerSigningKeys>>> {
        crate::check_server(&self.services, &query.server)?;
        self.notary_answer(vec![query]).await
    }

    /// The key documents of the servers that are named, as far as they can be had in time.
    pub async fn notary_answer(
        &self,
        queries: Vec<NotaryQuery>,
    ) -> Result<Vec<Raw<ServerSigningKeys>>> {
        let started = Instant::now();
        let mut answer = Answer::default();
        let mut asked = Vec::new();
        for query in queries.into_iter().take(MAX_SERVERS) {
            if started.elapsed() > READ_TIME || answer.is_full() {
                break;
            }
            let server = &query.server;
            if crate::check_server(&self.services, server).is_err() {
                continue;
            }
            if *server == self.services.config.server_name {
                answer.push(&self.our_server_keys().await?)?;
                continue;
            }
            let held = self.stored_for_others(server).await?;
            let will_do = held.iter().any(|k| k.valid_until_ts >= query.valid_until)
                && query
                    .key_ids
                    .iter()
                    .all(|id| held.iter().any(|k| k.key_id.as_str() == id));
            let known = !held.is_empty();
            if !will_do
                && asked.len() < MAX_ASKED
                && let Some(reply) = self.ask_for_others(server, known)
            {
                match reply.peek() {
                    None => {
                        asked.push((query.server, known, reply));
                        continue;
                    }
                    Some(document) => self.add_signed(&mut answer, document.clone())?,
                }
            }
            self.add_signed(&mut answer, held.into_iter().map(|k| k.key_json))?;
        }
        let replies = join_all(asked.iter().map(|(_, _, reply)| reply.clone()));
        let _ = tokio::time::timeout_at((started + ANSWER_TIME).into(), replies).await;
        for (server, known, reply) in asked {
            if known {
                let held = self.stored_for_others(&server).await?;
                self.add_signed(&mut answer, held.into_iter().map(|k| k.key_json))?;
            } else {
                self.add_signed(&mut answer, reply.peek().cloned().flatten())?;
            }
        }
        Ok(answer.documents)
    }

    /// The stored keys of a server. Ones that cannot be read do not cost whoever asks the rest.
    async fn stored_for_others(&self, server: &ServerName) -> Result<Vec<RemoteVerifyKey>> {
        match self.services.store.remote_verify_keys(server).await {
            Ok(held) => Ok(held),
            Err(e) => {
                let e = Error::from(e);
                if e.is_local() {
                    return Err(e);
                }
                tracing::warn!(%server, error = %e, "cannot read the stored keys of this server");
                Ok(Vec::new())
            }
        }
    }

    /// Adds key documents (all keys of one fetch have the same). Our own signature is what makes
    /// one a notary's answer, and servers that check it (Synapse does) refuse one without.
    fn add_signed(
        &self,
        answer: &mut Answer,
        documents: impl IntoIterator<Item = String>,
    ) -> Result<()> {
        for document in documents {
            if answer.is_full() {
                break;
            }
            if !answer.seen.contains(&document)
                && let Ok(mut object) = asaroton_core::canonical::from_str(&document)
            {
                self.services
                    .signing_key
                    .sign_json(&self.services.config.server_name, &mut object)?;
                answer.push(&object)?;
                answer.seen.insert(document);
            }
        }
        Ok(())
    }

    /// The reply of a server to the question for its keys: a recent one, or it is asked now.
    fn ask_for_others(&self, server: &ServerName, known: bool) -> Option<Reply> {
        let ask = || {
            let place = Arc::clone(&self.notary.places).try_acquire_owned().ok()?;
            let (fed, server) = (self.self_arc(), server.to_owned());
            // On its own: a request that ends early leaves the reply to the next.
            let asking = tokio::spawn(async move {
                let _place = place;
                let fetched = fed.fetch_for_others(&server, known);
                match tokio::time::timeout(ASK_TIME, fetched).await {
                    Ok(Ok(document)) => document,
                    Ok(Err(error)) => {
                        tracing::debug!(%server, %error, "no keys for the server that asked");
                        None
                    }
                    Err(_) => None,
                }
            });
            Some(asking.map(|reply| reply.ok().flatten()).boxed().shared())
        };
        if known {
            self.notary.known.reply(server, usize::MAX, ask)
        } else {
            self.notary.strangers.reply(server, MAX_STRANGERS, ask)
        }
    }

    async fn fetch_for_others(&self, server: &ServerName, known: bool) -> Result<Option<String>> {
        let keys = self.fetch_keys_direct(server).await?;
        if known {
            self.store_fetched_keys(server, server, keys).await?;
            return Ok(None);
        }
        let mut keys = Self::checked_keys(server, server, keys)?;
        Ok(keys.pop().map(|key| key.key_json))
    }
}
