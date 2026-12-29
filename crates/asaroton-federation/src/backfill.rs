//! Outbound backfill: fetch older history from other servers when clients paginate past
//! what we hold.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::{Pdu, pdu::id_and_prev_events};
use asaroton_service::places::Places;
use asaroton_store::{Direction, RoomInfo};
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedServerName, RoomId, ServerName, UInt, UserId,
    api::federation::backfill::get_backfill,
};
use tokio::sync::OwnedSemaphorePermit;

use crate::{
    Federation, Result,
    keys::KeySource,
    missing::{Allowance, oldest_first},
    receive::{Arrival, of_room, room_event_object},
    sender::servers_except_self,
};

/// Servers asked at most in one backfill.
const MOST_SERVERS_ASKED: usize = 5;
/// From how many points in the history one request goes back.
const MOST_POINTS: usize = 5;

/// How long one server may take over its answer.
const ANSWER_TIME: Duration = Duration::from_secs(60);
/// How long the keys for its events may take to come.
const KEYS_TIME: Duration = Duration::from_mins(2);
/// How long all of it may take: the servers that are asked, and what their events build on.
const ASK_TIME: Duration = Duration::from_mins(5);
/// Requests to other servers for history at once: each answer may take 16 MiB.
const ASKED_AT_ONCE: usize = 32;
/// Of which for one user.
const ASKED_AT_ONCE_PER_USER: usize = 4;
/// How long an event that a server gave and that could not be taken in is passed over.
const PASSED_FOR: Duration = Duration::from_hours(1);
/// How many such events are remembered.
const MOST_PASSED: usize = 10_000;

/// The history that is being asked of other servers.
pub(crate) struct History {
    pub(crate) places: Places,
    /// When nothing was found for a room, for those who waited for that.
    nothing_found: dashmap::DashMap<OwnedRoomId, Instant>,
    /// What a server gave as history and could not be taken in (nobody has the key that an event
    /// was signed with, for one): the history goes on beyond it.
    passed: dashmap::DashMap<(OwnedServerName, OwnedEventId), Passed>,
}

struct Passed {
    at: Instant,
    prev_events: Vec<OwnedEventId>,
}

impl History {
    /// What came before an event that `server` gave and that could not be taken in.
    fn beyond(&self, server: &ServerName, id: &EventId) -> Option<Vec<OwnedEventId>> {
        let passed = self.passed.get(&(server.to_owned(), id.to_owned()))?;
        (passed.at.elapsed() < PASSED_FOR).then(|| passed.prev_events.clone())
    }

    fn pass(&self, server: &ServerName, id: OwnedEventId, prev_events: Vec<OwnedEventId>) {
        if self.passed.len() >= MOST_PASSED {
            self.passed
                .retain(|_, passed| passed.at.elapsed() < PASSED_FOR);
        }
        if self.passed.len() < MOST_PASSED {
            let at = Instant::now();
            let passed = Passed { at, prev_events };
            self.passed.insert((server.to_owned(), id), passed);
        }
    }
}

impl Default for History {
    fn default() -> Self {
        Self {
            places: Places::new(ASKED_AT_ONCE, ASKED_AT_ONCE_PER_USER),
            nothing_found: dashmap::DashMap::new(),
            passed: dashmap::DashMap::new(),
        }
    }
}

impl Federation {
    /// Fetch up to `limit` older events for the room from any other server in it, store them
    /// as backfilled history, and return how many new events were stored. The `user` who asks
    /// has seen all that is here from before the position `below`: nothing.
    ///
    /// One at a time in a room: whoever waited for another has their answer. Who stops waiting
    /// lets go of everything. The user's own place comes before the turn of the room, so that who
    /// waits behind their own slow rooms holds up nobody in this one.
    pub async fn backfill_room(
        self: &Arc<Self>,
        user: &UserId,
        room_id: &RoomId,
        limit: usize,
        below: i64,
    ) -> Result<usize> {
        let asked = Instant::now();
        let of_user = self.history.places.of_one(user).await?;
        let turn = self.services.backfill_turn(room_id).await;
        let store = &self.services.store;
        let fetched = store
            .room_events_in_range(room_id, below, None, Direction::Backwards, 1)
            .await?;
        if !fetched.is_empty() {
            return Ok(fetched.len());
        }
        let nothing_found = &self.history.nothing_found;
        if nothing_found.get(room_id).is_some_and(|at| *at > asked) {
            return Ok(0);
        }
        let room = room_id.to_owned();
        self.see_through(of_user, async move |federation| {
            let _turn = turn;
            let stored = federation.ask_for_history(&room, limit).await;
            let nothing_found = &federation.history.nothing_found;
            if matches!(stored, Ok(1..)) {
                nothing_found.remove(&room);
            } else {
                if nothing_found.len() >= 1_000 {
                    nothing_found.retain(|_, at| at.elapsed() < Duration::from_secs(3_600));
                }
                nothing_found.insert(room, Instant::now());
            }
            stored
        })
        .await
    }

    /// Asks other servers for history on behalf of a user who has a place for it, once there is
    /// one of the common places.
    ///
    /// What they send is stored, event after event, each with the steps that follow it. The
    /// request that wants it only reads and ends when its client hangs up, so this gets a task
    /// of its own that is seen through. It takes the places along, and counts as a write: a
    /// server that stops waits for it.
    async fn see_through<T, F>(
        self: &Arc<Self>,
        of_user: OwnedSemaphorePermit,
        work: impl FnOnce(Arc<Self>) -> F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let common = self.history.places.common().await?;
        let write = self.services.closing.write();
        let work = work(Arc::clone(self));
        let done = tokio::spawn(async move {
            let _held = (of_user, common, write);
            work.await
        });
        (done.await).map_err(|e| asaroton_service::Error::internal(e.to_string()))?
    }

    async fn ask_for_history(&self, room_id: &RoomId, limit: usize) -> Result<usize> {
        let until = Instant::now() + ASK_TIME;
        let services = &self.services;
        if (services.store.backfill_points(room_id, 1).await?).is_empty() {
            return Ok(0);
        }
        // The servers with the most members first: the likeliest to hold the history. They
        // were asked in the order of their names, and the first that answered with anything
        // new ended the search: a server whose name sorted first could end everyone's history
        // (tracker #150).
        let servers = services
            .largest_servers_in_room(room_id, MOST_SERVERS_ASKED)
            .await?;
        let room = services.store.get_room(room_id).await?.ok_or_else(|| {
            crate::Error::Protocol("This room is not known to this server.".into())
        })?;
        let limit = limit.clamp(1, 100);
        for server in servers {
            // Once more when its answer got us further, but had nothing to show.
            let mut before = Vec::new();
            for _ in 0..MOST_POINTS {
                let (from, wanted) = self.points_to_go_on_from(&server, room_id).await?;
                // Nothing is left to ask it when it gave all of them before and none could be taken in.
                if from.is_empty() || from == before || Instant::now() >= until {
                    break;
                }
                before.clone_from(&from);
                let asked = self.ask_from(&server, &room, from, wanted, limit, until);
                let stored = asked.await?;
                // An answer of which nothing could be stored (all of it rejected) is no answer:
                // the next server is asked.
                if stored > 0 {
                    return Ok(stored);
                }
            }
        }
        Ok(0)
    }

    /// Where the history that is here stops, oldest first, and what fills the gaps there: those
    /// events themselves, or what they name when they are here without a place in the history.
    /// An event that `server` gave before and could not be taken in is passed over.
    async fn points_to_go_on_from(
        &self,
        server: &ServerName,
        room_id: &RoomId,
    ) -> Result<(Vec<OwnedEventId>, HashSet<OwnedEventId>)> {
        let store = &self.services.store;
        // The gaps in the timeline itself; the prev events of outlier state events (a join's
        // auth chain reaches back to the room's creation) are not history.
        let points = store.backfill_points(room_id, 4 * MOST_POINTS).await?;
        let (mut from, mut seen) = (Vec::new(), HashSet::new());
        for point in points {
            let mut look = vec![point];
            while let Some(id) = look.pop() {
                if from.len() == MOST_POINTS {
                    break;
                }
                if !seen.insert(id.clone()) {
                    continue;
                }
                if let Some(prevs) = self.history.beyond(server, &id) {
                    look.extend(prevs);
                } else if self.placed(std::slice::from_ref(&id)).await?.is_empty() {
                    from.push(id);
                }
            }
        }
        let mut wanted: HashSet<OwnedEventId> = from.iter().cloned().collect();
        for stored in store.get_events(&from).await? {
            wanted.extend(stored.pdu.prev_events().iter().cloned());
        }
        Ok((from, wanted))
    }

    /// Those of the events that have their place in the history here.
    async fn placed(&self, ids: &[OwnedEventId]) -> Result<HashSet<OwnedEventId>> {
        let stored = self.services.store.get_events(ids).await?;
        let placed = stored.into_iter().filter(|e| !e.outlier);
        Ok(placed.map(|e| e.event_id().to_owned()).collect())
    }

    /// Asks one server for what came before `from`, and stores it if it fills one of the gaps:
    /// an event in `wanted`, or one that can be reached from there. Returns how much was stored.
    async fn ask_from(
        &self,
        server: &ServerName,
        room: &RoomInfo,
        from: Vec<OwnedEventId>,
        wanted: HashSet<OwnedEventId>,
        limit: usize,
        until: Instant,
    ) -> Result<usize> {
        let services = &self.services;
        let room_id = &*room.room_id;
        let rules = asaroton_core::room_version::rules(&room.room_version)?;
        let left = until.saturating_duration_since(Instant::now());
        let req = get_backfill::v1::Request::new(
            room_id.to_owned(),
            from,
            UInt::try_from(limit).unwrap_or(UInt::MAX),
        );
        // At most 100 events of 64 KiB, not the 512 MiB of a join (#156).
        let resp = match self
            .client
            .send_with_timeout(
                server,
                req,
                left.min(ANSWER_TIME),
                Some(crate::client::MAX_SMALL_LONG_RESPONSE_BYTES),
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(%server, error = %e, "backfill request failed");
                return Ok(0);
            }
        };
        let raw = || {
            resp.pdus
                .iter()
                .take(limit)
                .map(|raw| room_event_object(raw.get(), &rules))
        };
        // What the answer reaches, going by all of it: one event in it that cannot be verified
        // is no end of the history.
        let mut given: HashMap<_, _> = (resp.pdus.iter().take(limit).map(|raw| raw.get()))
            .filter(|json| json.len() <= crate::receive::MAX_EVENT_TEXT)
            .filter_map(|json| id_and_prev_events(json, &rules).ok())
            .collect();
        let mut look: Vec<_> = wanted.iter().cloned().collect();
        let mut reached = wanted;
        while let Some(id) = look.pop() {
            let prevs = given.get(&id).into_iter().flatten();
            look.extend(prevs.filter(|id| reached.insert((*id).clone())).cloned());
        }
        // The keys for all of it at once, each server asked once: one by one those of servers
        // that are gone can take all the time there is, and nothing would be stored.
        let events = raw().filter_map(|event| Pdu::from_canonical(event.ok()?, &rules).ok());
        let events = events.filter(|pdu| pdu.room_id() == room_id);
        let keys_until = until.min(Instant::now() + KEYS_TIME);
        let keys = self.gather_keys(events, &rules, Some(keys_until)).await?;
        let mut new: Vec<Pdu> = Vec::new();
        let mut left_out = crate::receive::LeftOut::default();
        for event in raw() {
            let verified = async {
                let (keys, version) = (KeySource::Gathered(&keys), Some(&room.room_version));
                let pdu = self
                    .parse_and_verify_with(keys, server, event?, &rules, "backfill", version)
                    .await?;
                of_room(pdu, room_id)
            };
            match verified.await {
                Ok(p) => new.push(p),
                Err(e) => left_out.note(&e),
            }
        }
        left_out.report(server, room_id, "backfill");
        // Outliers we already hold (from a join's auth chain) still need to become history.
        let ids: Vec<OwnedEventId> = new.iter().map(|p| p.event_id().to_owned()).collect();
        let placed = self.placed(&ids).await?;
        new.retain(|p| !placed.contains(p.event_id()));
        let connects = |p: &Pdu| reached.contains(p.event_id());
        let deepest = new.iter().filter(|p| connects(p)).map(Pdu::depth).max();
        if !new.is_empty() && deepest.is_none() {
            tracing::debug!(%server, %room_id, "backfill answer does not reach back from where we asked");
            return Ok(0);
        }
        // What does not connect can be older than an event that the answer lacks. If not, it is no
        // history but something new, which is to come in as that.
        new.retain(|p| connects(p) || Some(p.depth()) < deepest);
        // Oldest first for processing, whatever depth their servers wrote; the reserved
        // orderings run the other way so the oldest event ends up earliest in the stream.
        let new = oldest_first(new);
        let mut orderings = services.store.reserve_backfill_orderings(new.len()).await?;
        orderings.reverse();
        let newest = orderings.iter().copied().max().unwrap_or(i64::MIN);
        let _arriving = services.arriving_history.begin(room_id, newest);
        let mut stored = 0usize;
        for (p, so) in new.into_iter().zip(orderings) {
            if Instant::now() >= until {
                tracing::debug!(%server, %room_id, "storing the history takes too long: the rest is left");
                return Ok(stored);
            }
            let arrival = Arrival::Alone { until };
            match self
                .process_pdu_inner(server, p.clone(), &rules, true, arrival, Some(so))
                .await
            {
                Ok(crate::receive::Outcome::Rejected(reason)) => {
                    tracing::debug!(event_id = %p.event_id(), %reason, "backfilled event rejected");
                }
                Ok(_) => stored += 1,
                Err(e) => {
                    tracing::warn!(event_id = %p.event_id(), error = %e, "backfill processing failed");
                    // The history does not go on past what may be taken in the next time.
                    if e.is_local() || e.may_pass() {
                        given.remove(p.event_id());
                    }
                }
            }
        }
        given.retain(|id, _| reached.contains(id));
        let ids: Vec<_> = given.keys().cloned().collect();
        let placed = self.placed(&ids).await?;
        for (id, prev_events) in given {
            if !placed.contains(&id) {
                self.history.pass(server, id, prev_events);
            }
        }
        Ok(stored)
    }

    /// The event nearest to a moment that other servers in the room know of, stored as history.
    pub(crate) async fn event_near(
        self: &Arc<Self>,
        user: &UserId,
        room_id: &RoomId,
        ts: u64,
        dir: Direction,
    ) -> Result<Option<(OwnedEventId, u64)>> {
        let room = room_id.to_owned();
        let of_user = self.history.places.of_one(user).await?;
        self.see_through(of_user, async move |federation| {
            federation.ask_for_event_near(&room, ts, dir).await
        })
        .await
    }

    async fn ask_for_event_near(
        &self,
        room_id: &RoomId,
        ts: u64,
        dir: Direction,
    ) -> Result<Option<(OwnedEventId, u64)>> {
        use ruma::api::federation::event::get_event_by_timestamp;
        let until = Instant::now() + ASK_TIME;
        let services = &self.services;
        let servers = servers_except_self(
            services.store.servers_in_room(room_id).await?,
            &services.config.server_name,
        );
        let Some(room) = services.store.get_room(room_id).await? else {
            return Ok(None);
        };
        let rules = asaroton_core::room_version::rules(&room.room_version)?;
        let ts_ms =
            ruma::MilliSecondsSinceUnixEpoch(ruma::UInt::try_from(ts).unwrap_or(ruma::UInt::MAX));
        let rdir = match dir {
            Direction::Forwards => ruma::api::Direction::Forward,
            Direction::Backwards => ruma::api::Direction::Backward,
        };
        let mut best: Option<(OwnedServerName, ruma::OwnedEventId, u64)> = None;
        for server in servers.iter().take(5) {
            let req = get_event_by_timestamp::v1::Request::new(room_id.to_owned(), ts_ms, rdir);
            match self.client.send_small(server, req).await {
                Ok(resp) => {
                    let t = u64::from(resp.origin_server_ts.0);
                    let better = match &best {
                        None => true,
                        Some((_, _, bt)) => match dir {
                            Direction::Forwards => t < *bt,
                            Direction::Backwards => t > *bt,
                        },
                    };
                    if better {
                        best = Some((server.clone(), resp.event_id, t));
                    }
                }
                Err(e) => tracing::debug!(%server, error = %e, "remote timestamp lookup failed"),
            }
        }
        let Some((server, event_id, t)) = best else {
            return Ok(None);
        };
        // An event of another room is no answer.
        match services.store.get_event(&event_id).await? {
            Some(stored) if stored.pdu.room_id() != room_id => return Ok(None),
            Some(stored) if !stored.outlier => return Ok(Some((event_id, t))),
            _ => {}
        }
        // Store the event so the client can fetch it afterwards.
        let pdu = self
            .fetch_event(&server, &event_id, &rules)
            .await
            .map_err(asaroton_service::Error::from)?;
        if pdu.room_id() != room_id {
            return Ok(None);
        }
        // As history, when something here builds on it or it is from further back.
        if !services.store.has_accepted_child(&event_id).await? {
            let tips = services.store.forward_extremities(room_id).await?;
            let tips = services.store.get_events(&tips).await?;
            if tips.iter().all(|tip| tip.pdu.depth() < pdu.depth()) {
                // Newer than all that is here: it is on its way to us, and comes in as if it
                // had been pushed.
                let (event, mut allowance) = (pdu.raw().clone(), Allowance::default());
                let taken = self.handle_incoming_pdu(&server, room_id, event, &mut allowance);
                return match Box::pin(taken).await {
                    Ok(_) => Ok(Some((event_id, t))),
                    Err(e) => {
                        tracing::warn!(%event_id, error = %e, "could not take in a new event that was found by its time");
                        Ok(None)
                    }
                };
            }
            if !self.placed(pdu.prev_events()).await?.is_empty() {
                // The first of a gap, or a new one on a branch of its own: that shows when what
                // comes after it is here, or when it is pushed.
                return Ok(None);
            }
        }
        let ordering = services.store.reserve_backfill_orderings(1).await?.pop();
        match self
            .process_pdu_inner(
                &server,
                pdu,
                &rules,
                true,
                Arrival::Alone { until },
                ordering,
            )
            .await
        {
            Ok(_) => Ok(Some((event_id, t))),
            Err(e) => {
                tracing::warn!(%event_id, error = %e, "could not store remotely found event");
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests;
