//! The events between what we have of a room and an event that is pushed to us.
//!
//! After an outage a server may send only the newest event of a room. What came before it is
//! asked for with `/get_missing_events`, and taken in oldest first as if it had been pushed:
//! clients then get the missed messages in their place, before the event that led to them.
//! An answer holds some twenty events, so this goes on in rounds, each walking back from the
//! last, until everything the event builds on is here, the other server has no more to give or
//! the [`Allowance`] is used up. What is still missing then stays a gap: the oldest event that was fetched is taken in with the
//! state the other server gives for that point, sync says `limited` there, and a client gets
//! the events before it by paging back.
//!
//! Everything is asked for before the room is locked, so that a slow server does not hold up
//! what is sent in the room here. The lock is then taken for one event at a time, and each is
//! looked up again first: another transaction may have brought it in meanwhile.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    time::{Duration, Instant},
};

use asaroton_core::{Pdu, auth};
use asaroton_service::txn::TxnTurn;
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, RoomId, ServerName, UInt,
    api::federation::{authorization::get_event_authorization, event::get_missing_events},
    events::TimelineEventType,
    room_version_rules::RoomVersionRules,
    state_res::StateMap,
};
use serde_json::{Value, value::RawValue};

use crate::{
    Error, Federation, Result,
    client::{MAX_SMALL_LONG_RESPONSE_BYTES, REQUEST_TIMEOUT},
    left_out::{self, LeftOutEvents},
    policy::AskedAhead,
    receive::{
        AUTH_MISS_TTL, Arrival, Lacking, LeftOut, auth_event_ids, is_join_via, room_event_object,
    },
};

/// What the events that are missing in a room may take in memory together. An ordinary event
/// takes some 5 KB.
const MAX_MISSING_MEMORY: usize = 256 * 1024 * 1024;

/// How many events one request asks for: the most that this server gives in an answer.
const PER_REQUEST: usize = 20;
/// How many events are fetched for one transaction.
const MAX_EVENTS: usize = 500;
/// How long the requests for one transaction may take together, after the first.
const MAX_TIME: Duration = Duration::from_secs(10);
/// How often the state at a gap, or auth events, are asked for in one room for one
/// transaction. A gap needs it once for every branch that the room had there.
const MAX_LOOKUPS: usize = 20;
/// How long the state at gaps and auth events may take to fetch, for one transaction or for one
/// event that is looked at again.
pub(crate) const MAX_STATE_TIME: Duration = Duration::from_mins(5);
/// How long a server outside a room may take, in one transaction, to show how the senders of its
/// events came in. Not again for every event it sends along, as with the rest.
const MAX_LOOKING: Duration = Duration::from_secs(15);
/// How much of that is for the auth chain in one answer. Some servers take long to put it
/// together, and still give single events at once.
const CHAIN_TIME: Duration = Duration::from_secs(5);
/// How many auth events it may show for one event, and how large an auth chain it may give for
/// that. A member event cites the one before it, so every change of a name counts.
const MAX_SHOWN: usize = 500;
const MAX_SHOWN_BYTES: usize = 4 * 1024 * 1024;
/// How many state events are taken in above a gap that stays. Each has the states on both
/// sides of the gap resolved, which is most of what an event can cost.
const MAX_STATE_EVENTS: usize = 30;
/// Of the events fetched for one pushed event, the newest so many notify devices.
const MOST_NOTIFYING: usize = 10;
/// How many earlier member events of a user are followed back to the join.
const MAX_MEMBER_EVENTS: usize = 20;

/// The room's state after events that we do not have in their place, going by what another server
/// gave.
#[derive(Default)]
pub(crate) struct StatesAfter {
    pub(crate) states: HashMap<OwnedEventId, StateMap<OwnedEventId>>,
    /// What could not be checked of them.
    pub(crate) left_out: LeftOutEvents,
}

impl StatesAfter {
    fn add(
        &mut self,
        prev: OwnedEventId,
        (state, left_out): (StateMap<OwnedEventId>, LeftOutEvents),
    ) {
        self.states.insert(prev, state);
        left_out::add(&mut self.left_out, left_out);
    }
}

/// What may still be asked for on behalf of the events of one transaction. A server that
/// never closes the gap costs us this once, and not again for every event it sends along.
pub(crate) struct Allowance {
    events: usize,
    time: Duration,
    lookups: usize,
    memory: usize,
    /// For the state at gaps and auth events, of all rooms together.
    states: Duration,
    /// For a server outside the room: see [`MAX_LOOKING`]. For all rooms together.
    looking: Duration,
    /// Whether the room that is being worked on has had its first request.
    asked: bool,
    /// Whether the server did not answer one of the requests.
    pub(crate) silent: bool,
    /// What the policy servers said of these events, as far as they were asked already.
    pub(crate) asked_ahead: HashMap<OwnedEventId, AskedAhead>,
}

impl Default for Allowance {
    fn default() -> Self {
        Self {
            events: MAX_EVENTS,
            time: MAX_TIME,
            lookups: MAX_LOOKUPS,
            memory: MAX_MISSING_MEMORY,
            states: MAX_STATE_TIME,
            looking: MAX_LOOKING,
            asked: false,
            silent: false,
            asked_ahead: HashMap::new(),
        }
    }
}

impl Allowance {
    /// Go on with the events of another room. Whatever the rooms before it used up, one
    /// request is made for it: without that its events would be refused.
    pub(crate) fn next_room(&mut self) {
        self.lookups = MAX_LOOKUPS;
        self.memory = MAX_MISSING_MEMORY;
        self.asked = false;
    }

    /// Go on with another event of the same server, in a later look at events that wait. What was
    /// asked for the ones before it counts, but not how its sender came into the room: each event
    /// has to show that by itself.
    pub(crate) fn next_event(&mut self) {
        self.next_room();
        self.looking = MAX_LOOKING;
    }

    /// Whether another event would get less than it may need.
    pub(crate) fn is_used_up(&self) -> bool {
        self.events == 0 || self.time.is_zero() || self.states.is_zero()
    }

    /// How many events the next request may ask for and, unless it is the room's first, how
    /// long it may take. `None` when nothing more is to be asked.
    fn request(&mut self) -> Option<(usize, Option<Duration>)> {
        if !std::mem::replace(&mut self.asked, true) {
            return Some((PER_REQUEST, None));
        }
        (self.events > 0 && !self.time.is_zero())
            .then(|| (PER_REQUEST.min(self.events), Some(self.time)))
    }

    /// Whether the state at a gap or auth events may be asked for once more.
    fn lookup(&mut self) -> bool {
        let left = self.lookups > 0 && !self.states.is_zero();
        self.lookups = self.lookups.saturating_sub(1);
        left
    }
}

/// What was done for a pushed event before the room is locked for it.
#[derive(Default)]
pub(crate) struct Prepared {
    /// The state after those of its prev events that are here without.
    pub(crate) states: StatesAfter,
    /// Why some of what it builds on is not here, when that may be had later.
    pub(crate) waits: Option<String>,
    /// Whether anything was asked for or waited for, which takes time: the event itself may be here
    /// by now.
    pub(crate) asked: bool,
    /// What the policy server said of it, if that was asked already.
    pub(crate) asked_ahead: Option<AskedAhead>,
    /// Held until the event is stored, so that the next to miss it finds it here.
    turn: Option<TxnTurn>,
}

impl Prepared {
    /// Something else is waited for before the room is locked. Nobody else waits for that too.
    pub(crate) fn will_wait(&mut self) {
        self.asked = true;
        self.turn = None;
    }
}

impl Federation {
    /// Fetch and store what the pushed event `pdu` builds on and we do not have. The caller
    /// does not hold the room's lock.
    ///
    /// A fetched event that is refused is left out; the pushed event is then refused for want
    /// of its prev events. A local error (the database did not answer) is passed on instead:
    /// it says nothing about either event, and the pushed one is to be tried again rather
    /// than refused.
    pub(crate) async fn fetch_missing(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<Prepared> {
        let room_id = pdu.room_id();
        if self.prevs_without_state(pdu).await?.is_empty()
            && !self.lacks_auth_events(pdu, rules).await?
        {
            return Ok(Prepared::default());
        }
        // Nothing is fetched on behalf of an event that is refused in any case.
        if auth::check_size_limits(pdu).is_err()
            || !self
                .foreign_links(room_id, std::slice::from_ref(pdu))
                .await?
                .is_empty()
        {
            return Ok(Prepared::default());
        }
        if !self.may_fill_gap(origin, pdu, rules, allowance).await? {
            tracing::info!(event_id = %pdu.event_id(), %room_id, %origin, "not fetching what an event builds on: its server is not in the room, and the event does not show that it was");
            return Ok(Prepared::default());
        }
        // The events of several servers can come with the same gap below them: the first
        // fetches it and the others find it filled. They wait for a slow server only so long:
        // fetching the same events twice does no harm.
        let turn = self.services.missing_events_turn(room_id);
        let turn = tokio::time::timeout(REQUEST_TIMEOUT, turn).await.ok();
        let (missed, mut waits) = self.missed_events(origin, pdu, rules, allowance).await?;
        let quiet = missed.len().saturating_sub(MOST_NOTIFYING);
        let total = missed.len();
        let mut failed = 0usize;
        for (n, p) in missed.into_iter().enumerate() {
            match self
                .take_in_missed(origin, &p, rules, allowance, n < quiet)
                .await
            {
                Ok(()) => {}
                Err(e) if e.is_local() => {
                    tracing::debug!(event_id = %p.event_id(), error = %e, "processing a fetched event failed on a local error");
                    return Err(e);
                }
                Err(e) => {
                    // One line for them all: when the state at a gap cannot be had, every
                    // event above it fails.
                    if failed == 0 {
                        tracing::warn!(event_id = %p.event_id(), %room_id, error = %e, "processing fetched event failed");
                    }
                    failed += 1;
                    if e.may_pass() {
                        waits.get_or_insert_with(|| e.to_string());
                    }
                }
            }
        }
        if failed > 1 {
            tracing::warn!(%origin, %room_id, failed, total, "events that were fetched for a pushed event could not be processed");
        }
        // Without its prev events the event is refused: nothing more is asked for it.
        let states = if self.not_stored(pdu.prev_events()).await?.is_empty() {
            self.states_and_auth_events(origin, pdu, rules, allowance)
                .await
                .or_else(|e| {
                    if e.is_local() {
                        return Err(e);
                    }
                    if e.may_pass() {
                        waits.get_or_insert_with(|| e.to_string());
                    }
                    Ok(StatesAfter::default())
                })?
        } else {
            StatesAfter::default()
        };
        Ok(Prepared {
            states,
            waits,
            asked: true,
            asked_ahead: None,
            turn,
        })
    }

    /// Whether `origin` may tell us what `pdu` builds on: the events before it, and the room's
    /// state there. A server in the room may. Of any other we may have missed how it came in; the
    /// event then has to come from there itself, and to show how its sender came in.
    pub(crate) async fn may_fill_gap(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<bool> {
        // Our own event comes back this way when another server has let one of us in.
        if self.services.is_local(pdu.sender())
            || (self.services.store)
                .server_in_room(pdu.room_id(), origin)
                .await?
        {
            return Ok(true);
        }
        // Or it is the join of someone whom that server let in.
        if pdu.sender().server_name() != origin && !is_join_via(pdu, origin) {
            return Ok(false);
        }
        if allowance.looking.is_zero() {
            return Ok(false);
        }
        let started = Instant::now();
        let shown = self.shows_how_it_came_in(origin, pdu, rules);
        let shown = tokio::time::timeout(allowance.looking, shown).await;
        allowance.looking = allowance.looking.saturating_sub(started.elapsed());
        match shown {
            Ok(Err(e)) if !e.is_local() => {
                tracing::debug!(event_id = %pdu.event_id(), %origin, error = %e, "an auth event of a server outside the room could not be had");
                // A server that does not answer is not waited for again.
                if e.is_no_answer() {
                    allowance.looking = Duration::ZERO;
                    allowance.silent = true;
                }
                Ok(false)
            }
            Ok(shown) => shown,
            Err(_) => Ok(false),
        }
    }

    /// Whether `pdu` is allowed by its auth events, and those by theirs, back to events that we
    /// have. The ones we lack are only looked at here, and not stored: the join among them is one
    /// of the events that are missing, and still has to take its place in the timeline.
    async fn shows_how_it_came_in(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<bool> {
        let room_id = pdu.room_id();
        let mut stored: HashMap<OwnedEventId, Pdu> = HashMap::new();
        let mut fetched: HashMap<OwnedEventId, Pdu> = HashMap::new();
        let mut chain: Option<HashMap<OwnedEventId, Box<RawValue>>> = None;
        let mut look = vec![pdu.clone()];
        while let Some(event) = look.pop() {
            let ids = auth_event_ids(&event, room_id, rules);
            stored.extend(self.events_by_id(&ids).await?);
            for id in ids {
                if stored.contains_key(&id) || fetched.contains_key(&id) {
                    continue;
                }
                if fetched.len() >= MAX_SHOWN {
                    return Ok(false);
                }
                if chain.is_none() {
                    chain = Some(self.unchecked_auth_chain(origin, pdu, rules).await?);
                }
                let auth_event = match chain.as_mut().and_then(|chain| chain.remove(&id)) {
                    Some(raw) => {
                        let raw = raw.get();
                        self.verified_event_of_room(origin, raw, room_id, rules, "event_auth", None)
                            .await?
                    }
                    None => self.fetch_event(origin, &id, rules).await?,
                };
                look.push(auth_event.clone());
                fetched.insert(id, auth_event);
            }
        }
        if (stored.values().chain(fetched.values())).any(|p| p.rejected() || p.room_id() != room_id)
        {
            return Ok(false);
        }
        let fetch = |id: &ruma::EventId| stored.get(id).or_else(|| fetched.get(id)).cloned();
        Ok(fetched.values().chain([pdu]).all(|event| {
            auth::check_size_limits(event).is_ok()
                && auth::check_state_independent(event, rules, fetch).is_ok()
                && auth::check_against_auth_events(event, rules, fetch).is_ok()
        }))
    }

    /// The auth chain of `pdu` as `origin` gives it, by event ID and with no signature checked.
    /// Nothing when it does not give one: some servers have the events, but not the chain.
    async fn unchecked_auth_chain(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<HashMap<OwnedEventId, Box<RawValue>>> {
        let request = get_event_authorization::v1::Request::new(
            pdu.room_id().to_owned(),
            pdu.event_id().to_owned(),
        );
        let answer = self
            .client
            .send_with_timeout(origin, request, CHAIN_TIME, Some(MAX_SHOWN_BYTES))
            .await;
        let chain = match answer {
            Ok(answer) => answer.auth_chain,
            Err(e @ Error::Discovery(..)) => return Err(e),
            Err(e) if e.is_local() => return Err(e),
            Err(_) => Vec::new(),
        };
        Ok(chain
            .into_iter()
            .filter_map(|raw| {
                let event = room_event_object(raw.get(), rules).ok()?;
                let event = Pdu::from_canonical(event, rules).ok()?;
                Some((event.event_id().to_owned(), raw))
            })
            .collect())
    }

    /// The events between what we have of the room and `pdu`, oldest first, as far as
    /// `origin` hands them over and the allowance goes. And why it did not answer, or one of them
    /// could not be checked, if that may pass.
    async fn missed_events(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<(Vec<Pdu>, Option<String>)> {
        let room_id = pdu.room_id();
        let mut unanswered = None;
        let mut found: HashMap<OwnedEventId, Pdu> = HashMap::new();
        let mut missing = self.not_stored(pdu.prev_events()).await?;
        if missing.is_empty() {
            return Ok((Vec::new(), None));
        }
        let earliest = self.services.store.forward_extremities(room_id).await?;
        let our_join = self.our_join(room_id).await?;
        let mut latest = vec![pdu.event_id().to_owned()];
        while !missing.is_empty()
            && !latest.is_empty()
            && let Some((limit, time)) = allowance.request()
        {
            let mut req =
                get_missing_events::v1::Request::new(room_id.to_owned(), earliest.clone(), latest);
            req.limit = UInt::try_from(limit).unwrap_or(UInt::MAX);
            req.min_depth = UInt::from(0u32);
            let started = Instant::now();
            let asking = self.ask_for_missing(origin, room_id, req, rules, allowance);
            let answer = match time {
                None => asking.await,
                Some(time) => tokio::time::timeout(time, asking)
                    .await
                    .unwrap_or_else(|_| {
                        Err(Error::Transport(
                            origin.to_owned(),
                            "no answer in the time that is left".into(),
                        ))
                    }),
            };
            allowance.time = allowance.time.saturating_sub(started.elapsed());
            let (answer, given, waits) = match answer {
                Ok(answer) => answer,
                Err(e) if e.is_local() => return Err(e),
                Err(e) => {
                    tracing::warn!(%origin, %room_id, found = found.len(), error = %e, "get_missing_events failed");
                    allowance.silent |= e.is_no_answer();
                    unanswered = unanswered.or(e.may_pass().then(|| e.to_string()));
                    break;
                }
            };
            unanswered = unanswered.or(waits);
            let ids: Vec<OwnedEventId> = answer.iter().map(|p| p.event_id().to_owned()).collect();
            // An event that is stored outside the timeline, as part of a state, still has to
            // take its place in it.
            let placed: HashSet<OwnedEventId> = self
                .services
                .store
                .get_events(&ids)
                .await?
                .into_iter()
                .filter(|e| !e.outlier)
                .map(|e| e.event_id().to_owned())
                .collect();
            let mut cited: Vec<OwnedEventId> = Vec::new();
            let before = found.len();
            for p in answer {
                let id = p.event_id().to_owned();
                // History from before we came into the room is not news here. An event that was
                // written while we joined does lead there. The depth alone does not tell: there
                // are rooms where a server has set it back to 0.
                let old = our_join.as_ref().is_some_and(|join| {
                    p.depth() < join.depth() && p.origin_server_ts() < join.origin_server_ts()
                });
                if old && !pdu.prev_events().contains(&id) {
                    continue;
                }
                if !placed.contains(&id) && !found.contains_key(&id) {
                    cited.extend(p.prev_events().iter().cloned());
                    found.insert(id, p);
                }
            }
            missing.extend(self.not_stored(&cited).await?);
            missing.retain(|id| !found.contains_key(id));
            // The other server walks back by itself, until its answer is full or it meets what we
            // have. One that gives far less than was asked for has no more. (Not every server
            // fills an answer up to our limit, so half of that counts as full.)
            if found.len() == before || given * 2 < limit {
                break;
            }
            // The next request walks back from the events whose prev events are still missing.
            latest = found
                .values()
                .filter(|p| p.prev_events().iter().any(|id| missing.contains(id)))
                .map(|p| p.event_id().to_owned())
                .collect();
        }
        let mut events = oldest_first(found.into_values());
        if !missing.is_empty() {
            leave_out_older_state(&mut events, pdu.prev_events());
        }
        if missing.is_empty() {
            tracing::debug!(%origin, %room_id, event_id = %pdu.event_id(), fetched = events.len(), "fetched the events that a pushed event builds on");
        } else {
            tracing::info!(%origin, %room_id, event_id = %pdu.event_id(), fetched = events.len(), still_missing = missing.len(), events_left = allowance.events, "a gap stays before a pushed event: not all it builds on could be fetched");
        }
        Ok((events, unanswered))
    }

    /// One `/get_missing_events` request: the events of the answer that are in order, how many it
    /// held, and why one of them could not be checked now, if that may pass.
    async fn ask_for_missing(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        request: get_missing_events::v1::Request,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<(Vec<Pdu>, usize, Option<String>)> {
        // A server that gives more than was asked for pays for it out of the allowance.
        let most = allowance.events.max(PER_REQUEST);
        let mut answer = self
            .client
            .send_with_timeout(
                origin,
                request,
                REQUEST_TIMEOUT,
                Some(MAX_SMALL_LONG_RESPONSE_BYTES),
            )
            .await?
            .events;
        answer.truncate(most);
        let given = answer.len();
        allowance.events = allowance.events.saturating_sub(given);
        let mut events = Vec::with_capacity(given);
        let mut left_out = LeftOut::default();
        let mut waits = None;
        for raw in answer {
            match self
                .verified_event_of_room(
                    origin,
                    raw.get(),
                    room_id,
                    rules,
                    "get_missing_events",
                    None,
                )
                .await
            {
                Ok(p) => {
                    let memory = asaroton_core::canonical::memory_of(p.raw());
                    let Some(left) = allowance.memory.checked_sub(memory) else {
                        tracing::warn!(%origin, %room_id, "not taking in the rest of the missing events: they are too large together");
                        break;
                    };
                    allowance.memory = left;
                    events.push(p);
                }
                Err(e) if e.is_local() => return Err(e),
                Err(e) => {
                    left_out.note(&e);
                    waits = waits.or(e.may_pass().then(|| e.to_string()));
                }
            }
        }
        left_out.report(origin, room_id, "get_missing_events");
        Ok((events, given, waits))
    }

    /// Take in one of the events that a pushed event builds on; what those before it brought
    /// is stored by now.
    async fn take_in_missed(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
        quiet: bool,
    ) -> Result<()> {
        let states = self
            .states_and_auth_events(origin, pdu, rules, allowance)
            .await;
        let _guard = self.services.lock_room(pdu.room_id()).await;
        if states.as_ref().is_err_and(|e| !e.is_local()) {
            self.weigh_member_event(pdu, rules).await;
        }
        let states = states?;
        if self.is_placed(pdu).await? {
            return Ok(());
        }
        let arrival = Arrival::Fetched {
            states: &states,
            quiet,
        };
        self.process_pdu_inner(origin, pdu.clone(), rules, false, arrival, None)
            .await?;
        Ok(())
    }

    /// Ask for what has to be here to process `pdu` and is not: the state after prev events that
    /// are missing or are here without, and auth events. Auth events that cannot be had are no
    /// error: the event is then set aside when it is processed.
    pub(crate) async fn states_and_auth_events(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<StatesAfter> {
        let room_id = pdu.room_id();
        let mut states = StatesAfter::default();
        let without_state = self.prevs_without_state(pdu).await?;
        let missing = self.not_stored(&without_state).await?;
        let (missing, placed): (Vec<_>, Vec<_>) = without_state
            .into_iter()
            .partition(|id| missing.contains(id));
        // The state at a gap comes with its auth chain, which holds most auth events.
        for prev in missing {
            let state = self
                .state_after_gap(origin, room_id, &prev, rules, allowance)
                .await?;
            states.add(prev, state);
        }
        if self.lacks_auth_events(pdu, rules).await? {
            if allowance.lookup() {
                let started = Instant::now();
                let ensured =
                    self.ensure_auth_events(origin, room_id, pdu, rules, 0, AUTH_MISS_TTL);
                let ensured = (tokio::time::timeout(allowance.states, ensured).await)
                    .unwrap_or_else(|_| Err(Error::Rejected("it takes too long".into())));
                allowance.states = allowance.states.saturating_sub(started.elapsed());
                if let Err(e) = ensured {
                    if e.is_local() {
                        return Err(e);
                    }
                    tracing::debug!(event_id = %pdu.event_id(), %origin, error = %e, "auth events could not be obtained");
                }
            }
            // An event that is set aside needs no state.
            if self.lacks_auth_events(pdu, rules).await? {
                return Ok(states);
            }
        }
        for prev in placed {
            let state = self
                .state_after_gap(origin, room_id, &prev, rules, allowance)
                .await?;
            states.add(prev, state);
        }
        Ok(states)
    }

    /// The room's state after an event, from `origin`, if it may still be asked for, and what could
    /// not be checked of it.
    async fn state_after_gap(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
        allowance: &mut Allowance,
    ) -> Result<(StateMap<OwnedEventId>, LeftOutEvents)> {
        if !allowance.lookup() {
            return Err(Error::Waits(format!(
                "{origin} is not asked for more now, and the state at {event_id} is missing"
            )));
        }
        let started = Instant::now();
        let state = self
            .fetch_state_after(
                origin,
                room_id,
                event_id,
                rules,
                allowance.states,
                Lacking::Waits,
            )
            .await;
        allowance.states = allowance.states.saturating_sub(started.elapsed());
        match state {
            Ok(state) => Ok(state),
            Err(e) => {
                // A server that does not answer is not waited for again.
                if e.is_no_answer() {
                    allowance.lookups = 0;
                    allowance.silent = true;
                }
                Err(e)
            }
        }
    }

    /// The prev events of `pdu` after which only another server can tell the room's state: we do
    /// not have them, or have them without state, and one of their own prev events as well (see
    /// `state_before_event`).
    pub(crate) async fn prevs_without_state(&self, pdu: &Pdu) -> Result<Vec<OwnedEventId>> {
        let store = &self.services.store;
        let stored = store.get_events(pdu.prev_events()).await?;
        let mut without = Vec::new();
        for id in pdu.prev_events() {
            let known = match stored.iter().find(|e| e.event_id() == id) {
                None => false,
                Some(prev) => {
                    prev.state_group.is_some()
                        || prev.pdu.room_id() != pdu.room_id()
                        || self.groups_before(&prev.pdu).await?.is_some()
                }
            };
            if !known {
                without.push(id.clone());
            }
        }
        Ok(without)
    }

    async fn lacks_auth_events(&self, pdu: &Pdu, rules: &RoomVersionRules) -> Result<bool> {
        let mut needed = auth_event_ids(pdu, pdu.room_id(), rules);
        needed.retain(|id| !self.event_cache.holds(id));
        Ok(!needed.is_empty() && !self.not_stored(&needed).await?.is_empty())
    }

    /// Those of the events that we do not have.
    pub(crate) async fn not_stored(&self, ids: &[OwnedEventId]) -> Result<HashSet<OwnedEventId>> {
        let mut missing: HashSet<OwnedEventId> = ids.iter().cloned().collect();
        if !missing.is_empty() {
            for id in self.services.store.have_events(ids).await? {
                missing.remove(&id);
            }
        }
        Ok(missing)
    }

    /// Whether the event has its place in the timeline. In rooms of version 1 and 2, where the
    /// sender chooses the ID, there can be an event of another room with the same one: then
    /// this one is refused.
    pub(crate) async fn is_placed(&self, pdu: &Pdu) -> Result<bool> {
        let Some(stored) = self.services.store.get_event(pdu.event_id()).await? else {
            return Ok(false);
        };
        if stored.pdu.room_id() != pdu.room_id() {
            return Err(Error::Rejected(
                "an event of another room has the same ID".into(),
            ));
        }
        Ok(!stored.outlier)
    }

    /// The join that began our stay in the room, going by the member of ours who has been in
    /// it longest. A member event cites the one before it, which leads from the last change of
    /// a profile back to the join.
    async fn our_join(&self, room_id: &RoomId) -> Result<Option<Pdu>> {
        let store = &self.services.store;
        let ours = store.members_of_server(room_id, self.server_name(), 1);
        let Some(longest) = ours.await?.into_iter().next() else {
            return Ok(None);
        };
        let mut join = self
            .events_by_id(&[longest.event_id])
            .await?
            .into_values()
            .next();
        for _ in 0..MAX_MEMBER_EVENTS {
            let Some(later) = &join else { break };
            let cited = self.events_by_id(later.auth_events()).await?;
            let Some(earlier) = cited
                .into_values()
                .find(|e| e.state_key() == later.state_key() && is_join(e))
            else {
                break;
            };
            join = Some(earlier);
        }
        Ok(join)
    }
}

/// The events in the order in which they build on one another. Where that leaves a choice,
/// between branches, the depth and the time that their servers gave them decide. Events that
/// build on themselves are left out (event IDs of the first room versions do not rule it out).
pub(crate) fn oldest_first(events: impl IntoIterator<Item = Pdu>) -> Vec<Pdu> {
    type Place = (UInt, MilliSecondsSinceUnixEpoch, OwnedEventId);
    let events = events.into_iter().map(|p| (p.event_id().to_owned(), p));
    let mut events: HashMap<OwnedEventId, Pdu> = events.collect();
    let place = |p: &Pdu| -> Place { (p.depth(), p.origin_server_ts(), p.event_id().to_owned()) };
    let mut waits_for: HashMap<OwnedEventId, usize> = HashMap::new();
    let mut next: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
    let mut ready: BTreeSet<Place> = BTreeSet::new();
    for (id, p) in &events {
        let here = p.prev_events().iter().filter(|i| events.contains_key(*i));
        let mut count = 0;
        for prev in here {
            next.entry(prev.clone()).or_default().push(id.clone());
            count += 1;
        }
        if count == 0 {
            ready.insert(place(p));
        }
        waits_for.insert(id.clone(), count);
    }
    let mut sorted = Vec::with_capacity(events.len());
    while let Some((_, _, id)) = ready.pop_first() {
        for later in next.remove(&id).unwrap_or_default() {
            if let Some(count) = waits_for.get_mut(&later) {
                *count -= 1;
                if *count == 0
                    && let Some(p) = events.get(&later)
                {
                    ready.insert(place(p));
                }
            }
        }
        sorted.extend(events.remove(&id));
    }
    sorted
}

/// Keep the newest events with no more than [`MAX_STATE_EVENTS`] state events among them, and
/// those in `needed`.
fn leave_out_older_state(events: &mut Vec<Pdu>, needed: &[OwnedEventId]) {
    let mut seen = 0;
    let last_left_out = events.iter().rposition(|p| {
        seen += usize::from(p.is_state());
        seen > MAX_STATE_EVENTS
    });
    if let Some(last) = last_left_out {
        let newer = events.split_off(last + 1);
        events.retain(|p| needed.iter().any(|id| id == p.event_id()));
        events.extend(newer);
    }
}

fn is_join(pdu: &Pdu) -> bool {
    pdu.event_type() == &TimelineEventType::RoomMember
        && serde_json::from_str::<Value>(pdu.content().get())
            .is_ok_and(|c| c.get("membership").and_then(Value::as_str) == Some("join"))
}

#[cfg(test)]
mod tests {
    use asaroton_core::{canonical, room_version};
    use ruma::RoomVersionId;
    use serde_json::json;

    use super::*;

    fn event(id: &str, depth: u32, prev_events: &[&str]) -> (OwnedEventId, Pdu) {
        let id = OwnedEventId::try_from(id).unwrap();
        let json = json!({
            "type": "m.room.message", "room_id": "!r:x", "sender": "@a:x", "content": {},
            "origin_server_ts": 1, "depth": depth, "prev_events": prev_events, "auth_events": [],
        });
        let rules = room_version::rules(&RoomVersionId::V11).unwrap();
        let raw = canonical::from_json_value(json).unwrap();
        let pdu = Pdu::from_canonical_trusted(raw, &rules, id.clone()).unwrap();
        (id, pdu)
    }

    fn order(events: impl IntoIterator<Item = (OwnedEventId, Pdu)>) -> Vec<String> {
        let sorted = oldest_first(events.into_iter().map(|(_, p)| p));
        sorted.iter().map(|p| p.event_id().to_string()).collect()
    }

    #[test]
    fn a_gap_is_not_followed_by_too_much_state() {
        let state = |n: usize| {
            let json = json!({
                "type": "m.room.topic", "state_key": "", "room_id": "!r:x", "sender": "@a:x",
                "content": {}, "origin_server_ts": 1, "depth": n, "prev_events": [], "auth_events": [],
            });
            let rules = room_version::rules(&RoomVersionId::V11).unwrap();
            let raw = canonical::from_json_value(json).unwrap();
            let id = OwnedEventId::try_from(format!("$state{n}")).unwrap();
            Pdu::from_canonical_trusted(raw, &rules, id).unwrap()
        };
        let message = |n: usize| event(&format!("$message{n}"), 1, &[]).1;
        let mut events: Vec<Pdu> = (0..MAX_STATE_EVENTS + 5)
            .flat_map(|n| [state(n), message(n)])
            .collect();
        let needed = message(2).event_id().to_owned();
        leave_out_older_state(&mut events, &[needed]);
        assert_eq!(events.len(), 1 + 2 * MAX_STATE_EVENTS + 1);
        let first: Vec<&str> = events[..3].iter().map(|p| p.event_id().as_str()).collect();
        assert_eq!(first, ["$message2", "$message4", "$state5"]);

        let mut messages: Vec<Pdu> = (0..MAX_EVENTS).map(message).collect();
        leave_out_older_state(&mut messages, &[]);
        assert_eq!(messages.len(), MAX_EVENTS);
    }

    #[test]
    fn events_follow_what_they_build_on() {
        // A fork after $1, joined by $5; `$gone` is not among them.
        let fork = [
            event("$5", 5, &["$3", "$4"]),
            event("$4", 3, &["$2"]),
            event("$3", 4, &["$1"]),
            event("$2", 2, &["$1", "$1"]),
            event("$1", 1, &["$gone"]),
        ];
        assert_eq!(order(fork), ["$1", "$2", "$4", "$3", "$5"]);
        // Whatever the depths say.
        let reset = [
            event("$1", 90, &[]),
            event("$2", 0, &["$1"]),
            event("$3", 0, &["$2"]),
        ];
        assert_eq!(order(reset), ["$1", "$2", "$3"]);
        let circle = [
            event("$a", 1, &["$b"]),
            event("$b", 1, &["$a"]),
            event("$c", 1, &[]),
        ];
        assert_eq!(order(circle), ["$c"]);
    }

    #[test]
    fn every_room_gets_one_request_and_the_rest_is_shared() {
        let mut allowance = Allowance::default();
        assert_eq!(allowance.request(), Some((PER_REQUEST, None)));
        assert_eq!(allowance.request(), Some((PER_REQUEST, Some(MAX_TIME))));
        allowance.events = 7;
        assert_eq!(allowance.request(), Some((7, Some(MAX_TIME))));
        allowance.events = 0;
        assert_eq!(
            allowance.request(),
            None,
            "nor for the next event of the room"
        );
        allowance.next_room();
        assert_eq!(allowance.request(), Some((PER_REQUEST, None)));
        assert_eq!(allowance.request(), None);
        allowance.looking = Duration::ZERO;
        allowance.next_event();
        assert_eq!(allowance.looking, MAX_LOOKING);
        assert!(allowance.is_used_up(), "its events are");

        let mut allowance = Allowance::default();
        assert!(allowance.request().is_some());
        allowance.time = Duration::ZERO;
        assert_eq!(allowance.request(), None, "the time is up");
    }

    #[test]
    fn lookups_run_out() {
        let mut allowance = Allowance::default();
        assert_eq!((0..100).filter(|_| allowance.lookup()).count(), MAX_LOOKUPS);
        allowance.next_room();
        assert!(allowance.lookup());
    }
}
