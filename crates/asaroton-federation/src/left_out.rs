//! What was left out of the state of a room is looked at again.
//!
//! The state of a room that is joined comes from the server it is joined through, and each of its
//! events counts by the signature of the server that sent it. Where that server does not answer
//! just then, and no notary has its keys, the event cannot be checked and is left out, with all
//! that rests on it. Its user would not be in the room here until something about them changes:
//! what they say is refused, and their server gets nothing of ours.
//!
//! So those servers are asked again for their keys, a few times, with long pauses: most of the
//! servers that do not answer are gone for good, and an old room can have thousands of them. One
//! that sends something in the room has its events looked at right away, and after ever longer
//! pauses when that was in vain, however much it sends. An event that was checked and refused is not
//! among these.
//!
//! What passes becomes part of the room's state (`Services::bring_in_state`), and what was
//! rejected meanwhile for want of it is judged again. The events themselves are kept in memory.
//! After a restart the server that the room was joined through is asked for them once more.
//!
//! The same goes for the state after a gap, which another server tells: there it can be a ban that
//! could not be checked. But the room had a state here before, and has gone on since. So what is
//! late is compared with what the room has by then, as if it was there on a branch that comes
//! together with the room now (`Federation::late_that_hold`), and it may replace something.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::{
    Pdu, room_version,
    state::{StateMap, state_map_from_pdus},
};
use asaroton_store::{AwaitingAuth, RoomInfo, StateGroupId, StoredEvent, now_ts};
use futures::StreamExt;
use ruma::{
    CanonicalJsonObject, EventId, OwnedEventId, OwnedRoomId, OwnedServerName, RoomId, ServerName,
    api::federation::event::{get_room_state, get_room_state_ids},
    events::TimelineEventType,
    room_version_rules::RoomVersionRules,
};
use serde_json::Value;

use crate::{
    Error, Federation, Result,
    around::{Before, state_map},
    join::{MAX_ASKING, auth_events_first, is_join},
    keys::KeySource,
    receive::{STATE_FETCH_PARALLEL, auth_event_ids, event_object, room_event_object},
    recheck::{delay_after, millis},
};

/// How often the servers are asked again. The pauses are four times as long each time: with the
/// first after two minutes, the last is after almost three hours.
const TRIES: i32 = 4;
/// What the events of one room that was joined may take in memory.
const MOST_KEPT: usize = 32 * 1024 * 1024;
/// The same for one gap, for how many gaps of a room that goes, and for all rooms together: the
/// other servers choose how many gaps there are. This is not of the amount for what is fetched
/// (`answers`): that holds things for minutes, counts nothing of up to 4 MiB, and has nothing left
/// for the newest when it is full. Here it is the oldest that goes.
const MOST_KEPT_OF_GAP: usize = 4 * 1024 * 1024;
const MOST_GAPS: usize = 4;
const MOST_KEPT_OF_GAPS: usize = 32 * 1024 * 1024;
/// What a gap counts for beside its events.
const COST_OF_GAP: usize = 16 * 1024;
/// How many events are asked for after a restart that the state after a gap lacks here.
const MOST_ASKED: usize = 1_000;
/// How many gaps are looked at at the same time, and how long other servers are asked for one.
pub(crate) const LOOKS_AT_GAPS: usize = 4;
const MAX_ASKING_FOR_GAP: Duration = Duration::from_mins(1);

/// An event that could not be checked.
#[derive(Clone)]
pub(crate) struct LeftOutEvent {
    text: Arc<str>,
    /// Whether it is part of the room's state, and not only something the state rests on.
    in_state: bool,
    /// Who did not answer for its signature. Nobody, when it only waits for others of these.
    silent: Vec<OwnedServerName>,
}

impl LeftOutEvent {
    pub(crate) fn new(event: &Pdu, in_state: bool, silent: Vec<OwnedServerName>) -> Self {
        Self {
            text: event.text().into(),
            in_state,
            silent,
        }
    }
}

pub(crate) type LeftOutEvents = HashMap<OwnedEventId, LeftOutEvent>;

/// Those of the events that fit in so much, the smallest first: who writes much pushes out their
/// own.
fn that_fit(events: LeftOutEvents, mut left: usize) -> LeftOutEvents {
    let mut events: Vec<_> = events.into_iter().collect();
    events.sort_by_key(|(_, event)| event.text.len());
    let fit = events.into_iter().map_while(|(id, event)| {
        left = left.checked_sub(event.text.len())?;
        Some((id, event))
    });
    fit.collect()
}

/// As many as are kept of one gap.
pub(crate) fn of_a_gap(events: LeftOutEvents) -> LeftOutEvents {
    that_fit(events, MOST_KEPT_OF_GAP)
}

/// Adds what is left out of another state there.
pub(crate) fn add(all: &mut LeftOutEvents, more: LeftOutEvents) {
    for (id, mut event) in more {
        event.in_state |= all.get(&id).is_some_and(|held| held.in_state);
        all.insert(id, event);
    }
}

/// What was left out of the state of a room at one point of it.
pub(crate) struct LeftOut {
    /// Our join, or the first event after a gap, and where that is in the stream.
    at: OwnedEventId,
    placed_at: i64,
    /// When that was.
    since: i64,
    /// Who told the state there.
    via: OwnedServerName,
    after_gap: bool,
    events: LeftOutEvents,
    /// All that did not answer for one of them.
    silent: HashSet<OwnedServerName>,
    /// Those that sent something in the room since.
    heard: HashMap<OwnedServerName, Heard>,
    /// One look at a time.
    turn: Arc<tokio::sync::Mutex<()>>,
}

/// The looks at what waits for one server because it sent something.
#[derive(Default)]
struct Heard {
    looks: i32,
    /// When the next may come. Unknown while one is under way.
    next: Option<Instant>,
}

impl LeftOut {
    fn new(at: &StoredEvent, via: &ServerName, after_gap: bool, events: LeftOutEvents) -> Self {
        let most = if after_gap {
            MOST_KEPT_OF_GAP
        } else {
            MOST_KEPT
        };
        let mut left_out = Self {
            at: at.event_id().to_owned(),
            placed_at: at.stream_ordering,
            since: at.received_ts,
            via: via.to_owned(),
            after_gap,
            events: that_fit(events, most),
            silent: HashSet::new(),
            heard: HashMap::new(),
            turn: Arc::default(),
        };
        left_out.note_silent();
        left_out
    }

    fn note_silent(&mut self) {
        let silent = self.events.values().flat_map(|event| &event.silent);
        self.silent = silent.cloned().collect();
    }

    /// Whether to look at what waits for a server, now that it sent something: not while that is
    /// going on, nor too soon after it was in vain. If so, it is going on from now until
    /// [`Self::end_look`].
    fn begin_look(&mut self, server: &ServerName, now: Instant) -> bool {
        if !self.silent.contains(server) {
            return false;
        }
        if let Some(heard) = self.heard.get(server)
            && heard.next.is_none_or(|next| now < next)
        {
            return false;
        }
        let heard = self.heard.entry(server.to_owned()).or_default();
        heard.looks += 1;
        heard.next = None;
        true
    }

    /// The pauses are as long as those between the tries: `first`, and then four times as long
    /// each time.
    fn end_look(&mut self, server: &ServerName, first: Duration, now: Instant) {
        if let Some(heard) = self.heard.get_mut(server) {
            heard.next = Some(now + delay_after(first, 2 * (heard.looks - 1)));
        }
    }
}

/// What a gap takes.
struct Gap {
    room_id: OwnedRoomId,
    at: OwnedEventId,
    since: i64,
    via: OwnedServerName,
    cost: usize,
}

impl Gap {
    fn of(room_id: &RoomId, left_out: &LeftOut) -> Option<Self> {
        let texts = left_out.events.values().map(|event| event.text.len());
        left_out.after_gap.then(|| Self {
            room_id: room_id.to_owned(),
            at: left_out.at.clone(),
            since: left_out.since,
            via: left_out.via.clone(),
            cost: COST_OF_GAP + texts.sum::<usize>(),
        })
    }

    /// The one to forget when these are too many: the oldest of the server whose gaps take the
    /// most, so that a server that tells of many pushes out its own.
    fn to_forget(gaps: Vec<Self>) -> Option<Self> {
        let mut by_server: HashMap<OwnedServerName, (usize, Self)> = HashMap::new();
        for gap in gaps {
            let cost = gap.cost;
            match by_server.entry(gap.via.clone()) {
                Entry::Vacant(first) => {
                    first.insert((cost, gap));
                }
                Entry::Occupied(mut held) => {
                    let (sum, oldest) = held.get_mut();
                    *sum += cost;
                    if gap.since < oldest.since {
                        *oldest = gap;
                    }
                }
            }
        }
        let most = by_server.into_values().max_by_key(|(sum, _)| *sum);
        most.map(|(_, oldest)| oldest)
    }
}

/// One look at what was left out of a room.
#[derive(Default)]
struct Look {
    /// What is looked at.
    events: LeftOutEvents,
    /// What waits on.
    waiting: HashSet<OwnedEventId>,
    /// What is not valid, and what rests on that.
    refused: HashSet<OwnedEventId>,
}

/// State of a room that came later than what goes with it: the events in between are stored with a
/// state that lacks it.
#[derive(Default)]
pub(crate) struct LateStates {
    /// In the order of the stream.
    of: Vec<LateState>,
    /// How often the room got state after a gap, and when it got some last.
    times: i32,
    pub(crate) since: Option<Instant>,
}

struct LateState {
    at: OwnedEventId,
    placed_at: i64,
    after_gap: bool,
    state: Arc<StateMap>,
    /// Their state groups, each with the one that has all of it.
    whole: HashMap<StateGroupId, StateGroupId>,
}

/// Whether the event takes somebody out of the room.
fn puts_out(event: &Pdu) -> bool {
    let content = event.content_as::<Value>().ok();
    let membership = content.as_ref().and_then(|c| c["membership"].as_str());
    event.event_type() == &TimelineEventType::RoomMember
        && matches!(membership, Some("leave" | "ban"))
}

impl Federation {
    /// Notes what was left out of a room that was joined through `via`, for later. Caller holds the
    /// room lock.
    pub(crate) async fn keep_left_out(
        &self,
        room_id: &RoomId,
        join: &Pdu,
        via: &ServerName,
        events: LeftOutEvents,
    ) -> Result<()> {
        let store = &self.services.store;
        // What the room lacked before no longer matters: this join brought the state afresh.
        for left_out in self.forget_left_out(room_id) {
            store.forget_awaiting_auth(&left_out).await?;
        }
        self.late_state.remove(room_id);
        let mut set_aside = self.one_by_one(store.set_aside_ids(room_id).await?).await?;
        while let Some(listed) = set_aside.next().await? {
            if self.is_join_of_ours(&listed) {
                store.forget_awaiting_auth(listed.event_id()).await?;
            }
        }
        if events.is_empty() {
            return Ok(());
        }
        let Some(join) = store.get_event(join.event_id()).await? else {
            return Ok(());
        };
        let left_out = LeftOut::new(&join, via, false, events);
        tracing::info!(%room_id, events = left_out.events.len(), servers = left_out.silent.len(), "part of a joined room could not be checked, as servers do not answer. They are asked again later");
        self.list_left_out(room_id, left_out).await
    }

    /// The same for the state that `via` told of a room after a gap. `first` is the first event
    /// after it.
    pub(crate) async fn keep_left_out_of_gap(
        &self,
        room_id: &RoomId,
        first: &EventId,
        via: &ServerName,
        events: LeftOutEvents,
    ) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let first = self.services.store.get_event(first).await?;
        // One that was refused and has no state here leaves nothing to build on.
        let Some(first) = first.filter(|first| !first.outlier) else {
            return Ok(());
        };
        let left_out = LeftOut::new(&first, via, true, events);
        tracing::info!(%room_id, events = left_out.events.len(), servers = left_out.silent.len(), "part of the state after a gap could not be checked, as servers do not answer. They are asked again later");
        self.list_left_out(room_id, left_out).await
    }

    /// On the list of events that wait, the join or the first event after the gap stands for it.
    async fn list_left_out(&self, room_id: &RoomId, left_out: LeftOut) -> Result<()> {
        let store = &self.services.store;
        let (at, via) = (left_out.at.clone(), left_out.via.clone());
        self.add_left_out(room_id, left_out).await?;
        // It may have waited there for something else.
        store.forget_awaiting_auth(&at).await?;
        if self.knows_left_out(room_id, &at) {
            let first = self.next_recheck_ts(0);
            store
                .await_auth(&at, room_id, &via, now_ts(), first)
                .await?;
        }
        Ok(())
    }

    async fn add_left_out(&self, room_id: &RoomId, left_out: LeftOut) -> Result<()> {
        for forgotten in self.make_place_for(room_id, left_out) {
            let store = &self.services.store;
            store.forget_awaiting_auth(&forgotten).await?;
        }
        Ok(())
    }

    /// Adds it to those of the room. Gives what had to go for it, which can be itself.
    fn make_place_for(&self, room_id: &RoomId, left_out: LeftOut) -> Vec<OwnedEventId> {
        let mut forgotten = Vec::new();
        {
            let mut here = self.left_out.entry(room_id.to_owned()).or_default();
            here.retain(|other| other.at != left_out.at);
            here.push(left_out);
            let gaps: Vec<Gap> = here.iter().filter_map(|l| Gap::of(room_id, l)).collect();
            if gaps.len() > MOST_GAPS
                && let Some(gap) = Gap::to_forget(gaps)
            {
                here.retain(|other| other.at != gap.at);
                forgotten.push(gap.at);
            }
        }
        loop {
            let mut gaps = Vec::new();
            for room in &self.left_out {
                gaps.extend(room.iter().filter_map(|l| Gap::of(room.key(), l)));
            }
            if gaps.iter().map(|gap| gap.cost).sum::<usize>() <= MOST_KEPT_OF_GAPS {
                return forgotten;
            }
            let Some(gap) = Gap::to_forget(gaps) else {
                return forgotten;
            };
            tracing::info!(room_id = %gap.room_id, via = %gap.via, "part of the state after a gap stays out: too much waits for servers that do not answer");
            self.take_left_out(&gap.room_id, &gap.at);
            forgotten.push(gap.at);
        }
    }

    /// Takes one off the list of a room.
    fn take_left_out(&self, room_id: &RoomId, at: &EventId) -> Option<LeftOut> {
        let mut here = self.left_out.get_mut(room_id)?;
        let index = here.iter().position(|left_out| left_out.at == *at)?;
        let left_out = here.remove(index);
        drop(here);
        (self.left_out).remove_if(room_id, |_, here| here.is_empty());
        Some(left_out)
    }

    /// Nothing that was left out of this room matters any more. Gives what stands for it on the
    /// list of events that wait.
    pub(crate) fn forget_left_out(&self, room_id: &RoomId) -> Vec<OwnedEventId> {
        let here = self.left_out.remove(room_id);
        let here = here.into_iter().flat_map(|(_, here)| here);
        here.map(|left_out| left_out.at).collect()
    }

    fn with_left_out<T>(
        &self,
        room_id: &RoomId,
        at: &EventId,
        f: impl FnOnce(&mut LeftOut) -> T,
    ) -> Option<T> {
        let mut here = self.left_out.get_mut(room_id)?;
        here.iter_mut().find(|l| l.at == *at).map(f)
    }

    /// Whether this is with what a user of this server came into the room. On the list of events
    /// that wait it stands for what was left out then.
    pub(crate) fn is_join_of_ours(&self, event: &StoredEvent) -> bool {
        !event.outlier && self.services.is_local(event.pdu.sender()) && is_join(&event.pdu)
    }

    /// Whether an event stands for what was left out of the state there.
    pub(crate) fn knows_left_out(&self, room_id: &RoomId, at: &EventId) -> bool {
        self.with_left_out(room_id, at, |_| ()).is_some()
    }

    /// Whether an event was listed before this process started. Then it is not known any more
    /// whether it stands for something that was left out.
    pub(crate) fn may_stand_for_left_out(&self, row: &AwaitingAuth) -> bool {
        row.first_ts < now_ts() - millis(self.services.started_at.elapsed())
    }

    /// The next try for what was left out at `at` is due.
    pub(crate) async fn look_again_at_left_out(
        &self,
        row: &AwaitingAuth,
        at: StoredEvent,
    ) -> Result<()> {
        let store = &self.services.store;
        if !self.we_are_in_room(&row.room_id).await? {
            // Whoever joins again gets the state afresh.
            self.take_left_out(&row.room_id, &row.event_id);
            return Ok(store.forget_awaiting_auth(&row.event_id).await?);
        }
        let tried = row.tries + 1;
        let last = tried >= TRIES;
        if last {
            store.forget_awaiting_auth(&row.event_id).await?;
        } else {
            let next = self.next_recheck_ts(2 * tried);
            store.reschedule_awaiting_auth(&row.event_id, next).await?;
        }
        // Thousands of servers that do not answer take their time, one room after the other.
        let (fed, via) = (self.self_arc(), row.origin.clone());
        tokio::spawn(async move {
            let (room_id, id) = (at.pdu.room_id(), at.event_id());
            let after_gap = !fed.is_join_of_ours(&at);
            let turns = if after_gap {
                &fed.gap_turns
            } else {
                &fed.left_out_turn
            };
            let _turn = turns.acquire().await;
            let looked = async {
                if !fed.knows_left_out(room_id, id) {
                    let left_out = if after_gap {
                        fed.ask_for_left_out_of_gap(&at, &via).await?
                    } else {
                        fed.ask_for_left_out(&at, &via).await?
                    };
                    fed.add_left_out(room_id, left_out).await?;
                }
                if after_gap && !last && !fed.may_bring_in(room_id) {
                    return Ok(());
                }
                fed.take_in_left_out(room_id, id, None).await
            };
            if let Err(error) = looked.await {
                tracing::warn!(%room_id, %error, after_gap, "looking again at what was left out of a room failed");
            }
            if last && let Some(left_out) = fed.take_left_out(room_id, id) {
                let (events, servers) = (left_out.events.len(), left_out.silent.len());
                if after_gap {
                    tracing::info!(%room_id, events, servers, "part of the state after a gap stays out: its servers do not answer");
                } else {
                    tracing::info!(%room_id, events, servers, "part of a joined room stays out: its servers do not answer");
                }
            }
        });
        Ok(())
    }

    /// A server sent something in a room. If it did not answer when we joined that room, or after a
    /// gap, what was left out for that is looked at now, and what it sent is judged again.
    pub(crate) fn heard_from(&self, room_id: &RoomId, server: &ServerName) {
        // Mostly nothing waits, and this is asked for every event.
        if !self.left_out.contains_key(room_id) {
            return;
        }
        let may_bring_in = self.may_bring_in(room_id);
        let mut looks = Vec::new();
        if let Some(mut here) = self.left_out.get_mut(room_id) {
            for left_out in here.iter_mut() {
                if (may_bring_in || !left_out.after_gap)
                    && left_out.begin_look(server, Instant::now())
                {
                    looks.push(left_out.at.clone());
                }
            }
        }
        if looks.is_empty() {
            return;
        }
        tracing::debug!(%room_id, %server, "looking again at what was left out of a room, as its server sent something");
        let (fed, room_id, server) = (self.self_arc(), room_id.to_owned(), server.to_owned());
        tokio::spawn(async move {
            for at in looks {
                if let Err(error) = fed.take_in_left_out(&room_id, &at, Some(&server)).await {
                    tracing::warn!(%room_id, %server, %error, "looking again at what was left out of a room failed");
                }
                let first = fed.first_recheck_delay();
                fed.with_left_out(&room_id, &at, |left_out| {
                    left_out.end_look(&server, first, Instant::now());
                });
            }
        });
    }

    /// Whether a room may get state after a gap now. An event of ours carries it each time. However
    /// many servers begin to answer, one after another, there is a pause in between, which gets
    /// longer.
    fn may_bring_in(&self, room_id: &RoomId) -> bool {
        self.late_state.get(room_id).is_none_or(|late| {
            let pause = delay_after(self.first_recheck_delay(), 2 * (late.times - 1));
            late.times == 0 || late.since.is_none_or(|since| since.elapsed() >= pause)
        })
    }

    /// What this server lacks of the state at our join, from the server we joined through.
    async fn ask_for_left_out(&self, join: &StoredEvent, via: &ServerName) -> Result<LeftOut> {
        let room_id = join.pdu.room_id();
        let rules = self.rules_of(room_id).await?;
        let ask = get_room_state::v1::Request::new(join.event_id().to_owned(), room_id.to_owned());
        let given = self.client.send_long(via, ask).await?;
        let mut events = HashMap::new();
        // An event of the state that others rest on is in both.
        let parts = [(given.auth_chain, false), (given.pdus, true)];
        for (raw, in_state) in parts
            .into_iter()
            .flat_map(|(part, in_state)| part.into_iter().map(move |raw| (raw, in_state)))
        {
            let read = room_event_object(raw.get(), &rules);
            let read = read.and_then(|event| Ok(Pdu::from_canonical(event, &rules)?));
            if let Ok(event) = read {
                let silent = Vec::new();
                let left_out = LeftOutEvent::new(&event, in_state, silent);
                events.insert(event.event_id().to_owned(), left_out);
            }
            tokio::task::yield_now().await;
        }
        let ids: Vec<OwnedEventId> = events.keys().cloned().collect();
        let lacking: HashSet<_> = self.to_be_judged(&ids).await?.into_iter().collect();
        events.retain(|id, _| lacking.contains(id));
        Ok(LeftOut::new(join, via, false, events))
    }

    /// The same for the state after a gap, from the server that told it. `first` is the first event
    /// after it.
    async fn ask_for_left_out_of_gap(
        &self,
        first: &StoredEvent,
        via: &ServerName,
    ) -> Result<LeftOut> {
        let room_id = first.pdu.room_id();
        let rules = &self.rules_of(room_id).await?;
        let ask =
            get_room_state_ids::v1::Request::new(first.event_id().to_owned(), room_id.to_owned());
        let given = self.client.send_long(via, ask).await?;
        let in_state: HashSet<OwnedEventId> = given.pdu_ids.into_iter().collect();
        let mut ids = given.auth_chain_ids;
        ids.extend(in_state.iter().cloned());
        let mut lacking = self.to_be_judged(&ids).await?;
        lacking.truncate(MOST_ASKED);
        let mut given = futures::stream::iter(lacking)
            .map(|id: OwnedEventId| async move {
                let event = self.ask_for_event(via, &id, rules).await;
                let event = event.and_then(|event| Ok(Pdu::from_canonical(event, rules)?));
                (id, event)
            })
            .buffer_unordered(STATE_FETCH_PARALLEL);
        let mut events = HashMap::new();
        let mut memory = 0;
        while let Some((id, event)) = given.next().await {
            if let Ok(event) = event
                && *event.event_id() == *id
            {
                let left_out = LeftOutEvent::new(&event, in_state.contains(&id), Vec::new());
                memory += left_out.text.len();
                events.insert(id, left_out);
            }
            if memory > MOST_KEPT_OF_GAP {
                break;
            }
        }
        drop(given);
        Ok(LeftOut::new(first, via, true, events))
    }

    /// Those of the events that are not here, or that are outside the timeline and were refused. A
    /// client that asks for history brings them too, while what they cite cannot be checked. Those
    /// come last: a room can have many that were refused for good reason.
    async fn to_be_judged(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let mut lacking: Vec<_> = self.not_stored(ids).await?.into_iter().collect();
        lacking.sort_unstable();
        let mut refused = self.services.store.rejected_outliers(ids).await?;
        refused.sort_unstable();
        lacking.append(&mut refused);
        Ok(lacking)
    }

    async fn rules_of(&self, room_id: &RoomId) -> Result<RoomVersionRules> {
        let room = self.services.store.get_room(room_id).await?;
        let room = room.ok_or_else(|| Error::Rejected("the room is gone".into()))?;
        Ok(room_version::rules(&room.room_version)?)
    }

    /// Checks what was left out of a room at `at` as far as that can be done now, and brings what
    /// passes into the room. With `from` nobody but that server is asked for anything.
    async fn take_in_left_out(
        &self,
        room_id: &RoomId,
        at: &EventId,
        from: Option<&ServerName>,
    ) -> Result<()> {
        let store = &self.services.store;
        let Some(room) = store.get_room(room_id).await? else {
            self.left_out.remove(room_id);
            return Ok(());
        };
        let rules = room_version::rules(&room.room_version)?;
        let Some(turn) = self.with_left_out(room_id, at, |l| Arc::clone(&l.turn)) else {
            return Ok(());
        };
        let _turn = turn.lock().await;
        let mut look = Look::default();
        let begun = self.with_left_out(room_id, at, |left_out| {
            for (id, event) in &left_out.events {
                if from.is_none_or(|from| event.silent.iter().all(|server| server == from)) {
                    look.events.insert(id.clone(), event.clone());
                } else {
                    look.waiting.insert(id.clone());
                }
            }
            (left_out.via.clone(), left_out.after_gap)
        });
        let Some((via, after_gap)) = begun else {
            return Ok(());
        };
        // Another gap of the room may have been looked at just now.
        if after_gap && from.is_some() && !self.may_bring_in(room_id) {
            return Ok(());
        }

        let until = Instant::now()
            + if after_gap {
                MAX_ASKING_FOR_GAP
            } else {
                MAX_ASKING
            };
        let checked = self
            .check_left_out(&room, &rules, &via, &mut look, until)
            .await?;
        let found = self
            .store_left_out(room_id, &rules, &via, checked, &mut look, until)
            .await?;
        if !found.is_empty() {
            let accepted = found.len();
            let ids: Vec<OwnedEventId> = found.iter().map(|e| e.event_id().to_owned()).collect();
            // One that came by itself meanwhile may have been rejected then.
            self.clear_rejected(&ids).await?;
            let mut state = found;
            state.retain(|event| {
                let event = look.events.get(event.event_id());
                event.is_some_and(|event| event.in_state)
            });

            let _guard = self.services.lock_room(room_id).await;
            let noted = self.with_left_out(room_id, at, |left_out| {
                self.note_late_state(room_id, left_out, &state);
                left_out.since
            });
            let Some(since) = noted else {
                // The room was joined anew, or left.
                return Ok(());
            };
            let judged = state.clone();
            if after_gap {
                state = self.late_that_hold_now(room_id, &rules, state).await?;
            }
            let brought_in = (self.services)
                .bring_in_state(room_id, &state, after_gap)
                .await?;
            for event in &judged {
                self.was_accepted(event).await;
            }
            if brought_in
                && after_gap
                && let Some(mut late) = self.late_state.get_mut(room_id)
            {
                late.times += 1;
            }
            self.recheck_rejected(room_id, &rules, since).await?;
            tracing::info!(%room_id, accepted, state = state.len(), waiting = look.waiting.len(), after_gap, "what was left out of a room could be checked now");
        }
        if self.note_looked_at(room_id, at, look) {
            store.forget_awaiting_auth(at).await?;
        }
        Ok(())
    }

    /// Which of these state events, which came late, the room gets. Caller holds the room lock.
    async fn late_that_hold_now(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        late: Vec<Pdu>,
    ) -> Result<Vec<Pdu>> {
        if late.is_empty() {
            return Ok(late);
        }
        let ctx = self.services.room_context(room_id, &[]).await?;
        if let Some(group) = ctx.state_group {
            return self
                .late_that_hold(room_id, rules, &Before::Group(group), &late)
                .await;
        }
        let _place = self.services.state_place_for_branches(room_id, 2).await?;
        let now = state_map(self.services.store.current_state(room_id).await?);
        self.late_that_hold(room_id, rules, &Before::Whole(now), &late)
            .await
    }

    /// Verifies the events of `look`, with the keys that can be had until then. Gives those that
    /// pass, and notes what waits on and what is refused.
    async fn check_left_out(
        &self,
        room: &RoomInfo,
        rules: &RoomVersionRules,
        via: &ServerName,
        look: &mut Look,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        // There can be more servers than there is time for. Those that were silent a while ago come
        // after the ones that were not asked yet.
        let mut parts = [Vec::new(), Vec::new()];
        for event in look.events.values() {
            let object = event_object(&event.text)?;
            let was_silent = |server| self.silent_servers.contains_key(server);
            parts[usize::from(event.silent.iter().any(was_silent))]
                .push((Pdu::from_canonical(object.clone(), rules)?, object));
        }
        let mut checked = Vec::new();
        for events in parts.into_iter().filter(|part| !part.is_empty()) {
            checked.extend(
                self.check_part_of_left_out(room, rules, via, look, events, until)
                    .await?,
            );
        }
        Ok(checked)
    }

    async fn check_part_of_left_out(
        &self,
        room: &RoomInfo,
        rules: &RoomVersionRules,
        via: &ServerName,
        look: &mut Look,
        events: Vec<(Pdu, CanonicalJsonObject)>,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        let room_id = &room.room_id;
        let of_all = events.iter().map(|(event, _)| event.clone());
        let keys = self.gather_keys(of_all, rules, Some(until)).await?;
        let version = Some(&room.room_version);
        let mut checked = Vec::new();
        for (event, object) in events {
            let id = event.event_id();
            let source = KeySource::Gathered(&keys);
            let verified = self
                .parse_and_verify_with(source, via, object, rules, "join_state", version)
                .await;
            let silent = match verified {
                Ok(event) if event.room_id() == room_id => {
                    checked.push(event);
                    Vec::new()
                }
                Err(e) if e.is_local() => return Err(e),
                _ => {
                    let silent = self.gave_no_answer(&keys, &event, rules);
                    if silent.is_empty() {
                        tracing::info!(%room_id, event_id = %id, sender = %event.sender(), "an event that was left out of a room stays out: it is not valid");
                        look.refused.insert(id.to_owned());
                    } else {
                        look.waiting.insert(id.to_owned());
                    }
                    silent
                }
            };
            if let Some(event) = look.events.get_mut(id) {
                event.silent = silent;
            }
            // Nothing in here waits, and there can be thousands of these.
            tokio::task::yield_now().await;
        }
        Ok(checked)
    }

    /// Stores those of the `checked` events that can be judged by what they rest on, for which `via`
    /// is asked until then. Gives the ones that are accepted.
    async fn store_left_out(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        via: &ServerName,
        checked: Vec<Pdu>,
        look: &mut Look,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        let mut accepted = Vec::new();
        for event in auth_events_first(checked) {
            let id = event.event_id().to_owned();
            let rests_on = |those: &HashSet<OwnedEventId>| {
                let mut cited = event.auth_events().iter();
                cited.any(|id| those.contains(id))
            };
            if rests_on(&look.refused) {
                look.refused.insert(id);
                continue;
            }
            // `via` is asked for what is not here while there is time. What needs nothing of it is
            // stored in any case, so that each look gets further than the one before.
            let in_time = Instant::now() < until;
            let needed = auth_event_ids(&event, room_id, rules);
            if rests_on(&look.waiting) || (!in_time && !self.not_stored(&needed).await?.is_empty())
            {
                look.waiting.insert(id);
                continue;
            }
            match self.keep_state_event(via, room_id, event, rules).await {
                Ok(Some(event)) if !event.rejected() => accepted.push(event),
                Ok(_) => {
                    look.refused.insert(id);
                }
                Err(e) if e.is_local() => return Err(e),
                Err(e) if e.may_pass() => {
                    look.waiting.insert(id);
                }
                Err(e) => {
                    tracing::info!(%room_id, event_id = %id, error = %e, "an event that was left out of a room stays out");
                    look.refused.insert(id);
                }
            }
        }
        Ok(accepted)
    }

    /// Keeps what waits on after a look at it. Whether that is nothing.
    fn note_looked_at(&self, room_id: &RoomId, at: &EventId, look: Look) -> bool {
        let done = self.with_left_out(room_id, at, |left_out| {
            for (id, event) in look.events {
                if !look.waiting.contains(&id) {
                    left_out.events.remove(&id);
                } else if let Some(kept) = left_out.events.get_mut(&id) {
                    *kept = event;
                }
            }
            left_out.note_silent();
            left_out.events.is_empty()
        });
        let done = done == Some(true);
        if done {
            self.take_left_out(room_id, at);
        }
        done
    }

    fn note_late_state(&self, room_id: &RoomId, left_out: &LeftOut, found: &[Pdu]) {
        let after_gap = left_out.after_gap;
        // Nobody is put out of what they were let into meanwhile.
        let found = (found.iter()).filter(|event| !after_gap || !puts_out(event));
        let found = state_map_from_pdus(found);
        let mut late = self.late_state.entry(room_id.to_owned()).or_default();
        late.since = Some(Instant::now());
        if let Some(earlier) = late.of.iter_mut().find(|late| late.at == left_out.at) {
            let mut state = (*earlier.state).clone();
            state.extend(found);
            earlier.state = Arc::new(state);
            earlier.whole.clear();
            return;
        }
        let place = late
            .of
            .partition_point(|l| l.placed_at < left_out.placed_at);
        let new = LateState {
            at: left_out.at.clone(),
            placed_at: left_out.placed_at,
            after_gap,
            state: Arc::new(found),
            whole: HashMap::new(),
        };
        late.of.insert(place, new);
        let gaps = late.of.iter().filter(|late| late.after_gap).count();
        if gaps > MOST_GAPS
            && let Some(oldest) = late.of.iter().position(|late| late.after_gap)
        {
            late.of.remove(oldest);
        }
    }

    /// The state after the event at `at` in the stream, which is stored with `group`: with what was
    /// left out before that, when we joined or after a gap, and came since.
    pub(crate) async fn with_late_state(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        group: StateGroupId,
        at: i64,
    ) -> Result<StateGroupId> {
        let late: Vec<_> = match self.late_state.get(room_id) {
            Some(late) => (late.of.iter())
                .filter(|late| at >= late.placed_at)
                .map(|late| (late.at.clone(), late.after_gap, Arc::clone(&late.state)))
                .collect(),
            None => return Ok(group),
        };
        let mut group = group;
        for (at, after_gap, state) in late {
            let known = self.late_state.get(room_id).and_then(|late| {
                let late = late.of.iter().find(|late| late.at == at)?;
                late.whole.get(&group).copied()
            });
            if let Some(whole) = known {
                group = whole;
                continue;
            }
            let lacking = if after_gap {
                self.lacking_after_gap(room_id, rules, group, &state)
                    .await?
            } else {
                self.lacking_since_join(group, &state).await?
            };
            let whole = if lacking.is_empty() {
                group
            } else {
                let lacking = lacking.into_iter().collect();
                let store = &self.services.store;
                store
                    .create_state_group(room_id, Some(group), &lacking)
                    .await?
            };
            if let Some(mut late) = self.late_state.get_mut(room_id)
                && let Some(late) = late.of.iter_mut().find(|late| late.at == at)
                && Arc::ptr_eq(&late.state, &state)
            {
                late.whole.insert(group, whole);
            }
            group = whole;
        }
        Ok(group)
    }

    /// What was left out when we joined, but for the places in which something came since.
    async fn lacking_since_join(&self, group: StateGroupId, state: &StateMap) -> Result<StateMap> {
        let keys: Vec<_> = state.keys().cloned().collect();
        let mut lacking = state.clone();
        let store = &self.services.store;
        for entry in store.state_at_group_filtered(group, &keys).await? {
            lacking.remove(&(entry.event_type, entry.state_key));
        }
        Ok(lacking)
    }

    /// What was left out after a gap, as far as it holds in the state of this group.
    async fn lacking_after_gap(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        group: StateGroupId,
        state: &StateMap,
    ) -> Result<StateMap> {
        let ids: Vec<OwnedEventId> = state.values().cloned().collect();
        let late: Vec<Pdu> = self.events_by_id(&ids).await?.into_values().collect();
        let hold = self
            .late_that_hold(room_id, rules, &Before::Group(group), &late)
            .await?;
        Ok(state_map_from_pdus(&hold))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use asaroton_core::builder::{EventRef, PduBuilder};
    use asaroton_service::Services;
    use asaroton_store::PostgresStore;
    use ruma::{
        OwnedUserId, RoomVersionId, api::client::room::create_room::v3::RoomPreset, event_id,
        events::TimelineEventType, server_name,
    };
    use serde_json::json;

    use super::*;
    use crate::{
        FederationConfig,
        join::{
            asking_tests::silent_server,
            resident_tests::{Remote, config, create_room, join_template, register},
        },
    };

    /// A room can have more servers that are gone than there is time for. Each look at it gets
    /// further all the same (tracker #694).
    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_look_whose_time_is_over_stores_what_it_could_check(pool: sqlx::PgPool) {
        let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
            .await
            .unwrap();
        let (via, asked) = silent_server().await;
        let config = FederationConfig {
            insecure_http_servers: vec![via.clone()],
            ..Default::default()
        };
        let fed = Federation::new(Arc::clone(&services), config).unwrap();
        let remote = Remote::new(&services, "remote.test").await;
        let alice = register(&services, "alice").await;
        let version = RoomVersionId::V12;
        let rules = room_version::rules(&version).unwrap();
        let room_id = create_room(&services, &alice, version, RoomPreset::PublicChat).await;
        let mut joins = Vec::new();
        for (name, lacking) in [("bob", None), ("carol", Some("$is-not-here"))] {
            let user = OwnedUserId::try_from(format!("@{name}:remote.test")).unwrap();
            let template = join_template(&fed, &room_id, &user).await;
            let mut auth_events = template["auth_events"].as_array().unwrap().clone();
            auth_events.extend(lacking.map(|id| json!(id)));
            let join = PduBuilder::new(user.clone(), TimelineEventType::RoomMember)
                .room_id(room_id.clone())
                .state_key(user.as_str())
                .content(&json!({ "membership": "join" }))
                .unwrap()
                .prev_events(EventRef::from_template(template.get("prev_events")))
                .auth_events(EventRef::from_template(Some(&json!(auth_events))))
                .build(&rules, &remote.key, &remote.name)
                .unwrap();
            joins.push(join);
        }
        let ids: Vec<_> = joins
            .iter()
            .map(|join| join.event_id().to_owned())
            .collect();

        let mut look = Look::default();
        let over = Instant::now();
        let stored = fed
            .store_left_out(&room_id, &rules, &via, joins, &mut look, over)
            .await
            .unwrap();
        let stored: Vec<_> = stored.iter().map(Pdu::event_id).collect();
        assert_eq!(stored, [&ids[0]]);
        assert_eq!(look.waiting, HashSet::from([ids[1].clone()]));
        assert_eq!(look.refused, HashSet::new());
        assert_eq!(asked.load(Ordering::Relaxed), 0, "there is no time to ask");
    }

    #[test]
    fn a_server_that_tells_of_many_gaps_pushes_out_its_own() {
        let gap = |at: &str, since, via: &str, cost| Gap {
            room_id: ruma::room_id!("!room").to_owned(),
            at: EventId::parse(at).unwrap(),
            since,
            via: ServerName::parse(via).unwrap(),
            cost,
        };
        let gaps = vec![
            gap("$first", 1, "one.test", 50),
            gap("$second", 2, "many.test", 20),
            gap("$third", 3, "many.test", 20),
            gap("$fourth", 4, "many.test", 20),
        ];
        let forgotten = Gap::to_forget(gaps).unwrap();
        assert_eq!(forgotten.at, *event_id!("$second"));
        assert!(Gap::to_forget(Vec::new()).is_none());
    }

    #[test]
    fn a_server_that_sends_much_is_looked_at_with_pauses() {
        let (server, other) = (server_name!("talks.test"), server_name!("other.test"));
        let event = LeftOutEvent {
            text: "{}".into(),
            in_state: true,
            silent: vec![server.to_owned()],
        };
        let mut left_out = LeftOut {
            at: event_id!("$join").to_owned(),
            placed_at: 1,
            since: 1,
            via: other.to_owned(),
            after_gap: false,
            events: HashMap::from([(event_id!("$left-out").to_owned(), event)]),
            silent: HashSet::new(),
            heard: HashMap::new(),
            turn: Arc::default(),
        };
        left_out.note_silent();
        let first = Duration::from_mins(2);
        let mut now = Instant::now();
        assert!(!left_out.begin_look(other, now), "nothing waits for it");
        for pause in [2, 8, 32] {
            assert!(left_out.begin_look(server, now));
            assert!(
                !left_out.begin_look(server, now + Duration::from_hours(1)),
                "one is going on"
            );
            now += Duration::from_secs(5);
            left_out.end_look(server, first, now);
            now += Duration::from_secs(pause * 60 - 1);
            assert!(!left_out.begin_look(server, now), "too soon");
            now += Duration::from_secs(1);
        }
        left_out.events.clear();
        left_out.note_silent();
        assert!(!left_out.begin_look(server, now), "nothing waits any more");
    }
}
