//! State resolution over the stored auth graph, reading only the part the result depends on.
//!
//! State resolution (v2) is given the auth chain of every state map, and uses them for one
//! thing only: the *auth difference*, the events in some of those chains but not in all. The
//! full chain of a state map is most of a large room (every member's membership history),
//! while the difference lies in a small part of it.
//!
//! The auth chain of an event is what the spec says it is: "all of E's auth events, all of
//! their auth events, and so on recursively". The auth links are the stored ones
//! (`event_auth`), and for the events of the maps that the cache holds, the auth events it
//! knows: the same ones for a stored event, and the only ones of the event being processed,
//! which is not stored yet. (An event that is neither stored nor in a map has no links here;
//! resolution meets none, as the auth events of an event are stored before it is processed.)
//! With
//!
//! * `U` the events in every map (the values of the unconflicted state map),
//! * `D_i` the other events of map `i`,
//! * `L(X)` the events reached from the events of `X` over one link or more,
//!
//! the chain of map `i` is `K ∪ V_i`, with `K = L(U)` and `V_i = L(D_i)`. Let `C = ∪ V_i` and
//! `R = C ∩ K`. Outside `C` an event is in a chain only through `K`, so in all of them or in
//! none: never in the difference. Inside `C` an event is in chain `i` exactly when it is in
//! `V_i` or in `R`. So the chains `V_i ∪ R` put every event of `C` in the same chains as the
//! full ones do, and no other event in any: the difference is the same set, and state
//! resolution, which uses the chains for nothing else, gives the same state.
//!
//! `C` is read as the stored links below the conflicted events, with the cached links of the
//! maps' events met there and the stored links below those in turn. An event in every `V_i`
//! is in every chain whether in `R` or not, so `R` is worked out only for the rest of `C`
//! (called *open* below), which in a fork is a handful of events: the ones replaced on one
//! branch, and what is new on one. An open event is in `K` exactly when some event that an
//! event of `U` cites (`A_U`) is it or reaches it. A walk goes upwards from the open events,
//! to the events citing them: over stored links, and over the cached links of the maps' other
//! events. An event in `A_U` puts the events it lies above in `K`; those the walk runs out
//! without reaching from there are not. Only an event cited itself can lie between `A_U` and
//! the open event on a path, so the walk does not go on from the many events that cite but
//! are never cited (messages). The cache knows `A_U` for the unconflicted events it holds,
//! which saves steps. An event with more citers than the walk may read (one that every
//! message cites) is looked up in `A_U` read in full instead. Should the walk still grow too
//! large (a fork resolved deep in the past, where everything since cites the events in
//! question), `K` is read in full. The answer is exact either way.
//!
//! Room version 12 adds the *conflicted state subgraph* to the events resolved: the events on
//! a path of auth links from one conflicted event to another. Those lie in the conflicted
//! events and `C`, whose links are all read, so it is worked out in memory from those links
//! (see [`on_auth_paths`]) and handed to the resolution. Its full conflicted set is the
//! conflicted state set, the subgraph and the auth difference together, so for an open event
//! in the first two it does not matter whether it is in `K`: it is not walked for, and counts
//! as in the difference. The difference these chains give is then the true one plus some of
//! those events, and the full conflicted set, and with it the state, is the same. (In a long
//! chain of one member's changes between two conflicted events, every open event is such an
//! event, and the walk, which would go up from all of them, is not needed at all.)
//!
//! Then only the events the resolution reads are loaded: the conflicted events and everything
//! below them (which holds the auth difference, the conflicted state subgraph, and every auth
//! event and power level event the resolution walks from there), and the unconflicted events
//! their auth checks look up. Should the resolution still ask for an event that is not
//! loaded, that is loaded and the resolution run again, so its answer never depends on what
//! happened to be in the cache.
//!
//! The maps can also be given without the places in which all of them have the same event, with
//! something that tells what is there ([`Shared`]): in a large room nearly everything is. Of `U`
//! the above asks two things: whether some event is in it (one that cites an open event), and the
//! events in some places. The places are those that an event of the full conflicted set needs for
//! its auth checks, and its own: what is in `U` there replaces it in the end. With these in the
//! maps the resolution asks for the same events as with whole ones, and gives the same in every
//! place. All of `U` is needed only where the walk gives up, or meets an event that very many
//! cite.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use asaroton_core::{Pdu, state};
use asaroton_store::{AuthCiter, EventStore};
use async_trait::async_trait;
use parking_lot::Mutex;
use ruma::{
    EventId, OwnedEventId, RoomId,
    events::StateEventType,
    room_version_rules::RoomVersionRules,
    state_res::{StateMap, utils::event_id_set::EventIdSet},
};

use crate::{Result, around::Place, event_cache::Reading};

type Link = (OwnedEventId, OwnedEventId);

/// The reads state resolution makes of a room's auth graph (see [`EventStore`] for each).
#[async_trait]
pub(crate) trait AuthGraph: Send + Sync {
    /// [`EventStore::auth_subgraph`].
    async fn subgraph(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Link>>;
    /// [`EventStore::auth_events_of`].
    async fn cited_by(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>>;
    /// [`EventStore::auth_citers`].
    async fn citers(
        &self,
        ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> asaroton_store::Result<Vec<AuthCiter>>;
    /// [`EventStore::auth_chain`].
    async fn chain(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>>;
    /// The stored events among `ids`.
    async fn events(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Pdu>>;
}

#[async_trait]
impl<S: EventStore + ?Sized> AuthGraph for S {
    async fn subgraph(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Link>> {
        self.auth_subgraph(ids).await
    }
    async fn cited_by(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>> {
        self.auth_events_of(ids).await
    }
    async fn citers(
        &self,
        ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> asaroton_store::Result<Vec<AuthCiter>> {
        self.auth_citers(ids, scan_limit).await
    }
    async fn chain(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>> {
        self.auth_chain(ids).await
    }
    async fn events(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Pdu>> {
        Ok(self
            .get_events(ids)
            .await?
            .into_iter()
            .map(|e| e.pdu)
            .collect())
    }
}

/// What the states to resolve have in common, when their maps have no more than the places in which
/// they differ. What it says of such a place counts for nothing.
#[async_trait]
pub(crate) trait Shared: Send + Sync {
    /// What is in these places.
    async fn at(&self, places: &[Place]) -> Result<StateMap<OwnedEventId>>;
    /// The state events among these, each with its place.
    async fn places_of(&self, ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, Place)>>;
    /// Some of it: what was set last, before the states parted.
    async fn last(&self) -> Result<StateMap<OwnedEventId>>;
    /// All of it.
    async fn all(&self) -> Result<Arc<StateMap<OwnedEventId>>>;
}

/// [`Shared`] beside the maps that it belongs to.
#[derive(Clone, Copy)]
struct Rest<'a> {
    shared: &'a dyn Shared,
    maps: &'a [StateMap<OwnedEventId>],
}

impl Rest<'_> {
    fn has_place(&self, place: &Place) -> bool {
        !self.maps.iter().any(|map| map.contains_key(place))
    }

    /// Those of these events that are in it.
    async fn holds(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        let mut events = self.shared.places_of(ids).await?;
        events.retain(|(_, place)| self.has_place(place));
        let places: HashSet<&Place> = events.iter().map(|(_, place)| place).collect();
        let places: Vec<Place> = places.into_iter().cloned().collect();
        if places.is_empty() {
            return Ok(Vec::new());
        }
        let there = self.shared.at(&places).await?;
        events.retain(|(id, place)| there.get(place) == Some(id));
        Ok(events.into_iter().map(|(id, _)| id).collect())
    }

    async fn last(&self) -> Result<Vec<OwnedEventId>> {
        Ok(self.events(&self.shared.last().await?))
    }

    async fn all(&self) -> Result<Vec<OwnedEventId>> {
        Ok(self.events(&*self.shared.all().await?))
    }

    fn events(&self, state: &StateMap<OwnedEventId>) -> Vec<OwnedEventId> {
        let here = state.iter().filter(|(place, _)| self.has_place(place));
        here.map(|(_, id)| id.clone()).collect()
    }
}

/// Where state resolution finds events: the federation's event cache, by way of [`Loaded`].
pub(crate) trait EventCache: Sync {
    fn cached(&self, id: &EventId) -> Option<Pdu>;
    fn holds(&self, id: &EventId) -> bool;
    fn keep(&self, pdu: Pdu);
}

/// Events that must be found whatever the cache holds (the event being processed, which is not
/// stored yet), in front of the cache: the cache is emptied wholesale now and then, and a clear
/// during a resolution would otherwise drop such an event from it (tracker #127). They are as their
/// senders wrote them, also one whose redaction came before it: after this resolution it is read as
/// it is stored.
pub(crate) struct Pinned<'a> {
    pub pinned: &'a [Pdu],
    pub cache: &'a dyn EventCache,
}

impl EventCache for Pinned<'_> {
    fn cached(&self, id: &EventId) -> Option<Pdu> {
        self.pinned
            .iter()
            .find(|p| p.event_id() == id)
            .cloned()
            .or_else(|| self.cache.cached(id))
    }
    fn holds(&self, id: &EventId) -> bool {
        self.pinned.iter().any(|p| p.event_id() == id) || self.cache.holds(id)
    }
    fn keep(&self, pdu: Pdu) {
        self.cache.keep(pdu);
    }
}

/// The federation's event cache during one resolution, which finds all that it loaded, and all that
/// was there when it asked: the cache itself does not take in what was written since the resolution
/// began, and can be emptied at any time.
pub(crate) struct Loaded<'a> {
    reading: Reading<'a>,
    events: Mutex<HashMap<OwnedEventId, Pdu>>,
}

impl<'a> Loaded<'a> {
    pub(crate) fn before(reading: Reading<'a>) -> Self {
        Self {
            reading,
            events: Mutex::default(),
        }
    }
}

impl EventCache for Loaded<'_> {
    fn cached(&self, id: &EventId) -> Option<Pdu> {
        let loaded = self.events.lock().get(id).cloned();
        loaded.or_else(|| self.reading.cache().get(id))
    }
    fn holds(&self, id: &EventId) -> bool {
        let mut events = self.events.lock();
        if events.contains_key(id) {
            return true;
        }
        let Some(event) = self.reading.cache().get(id) else {
            return false;
        };
        events.insert(id.to_owned(), event);
        true
    }
    fn keep(&self, pdu: Pdu) {
        self.reading.keep(&pdu);
        self.events.lock().insert(pdu.event_id().to_owned(), pdu);
    }
}

#[cfg(test)]
impl EventCache for dashmap::DashMap<OwnedEventId, Pdu> {
    fn cached(&self, id: &EventId) -> Option<Pdu> {
        self.get(id).map(|p| p.clone())
    }
    fn holds(&self, id: &EventId) -> bool {
        self.contains_key(id)
    }
    fn keep(&self, pdu: Pdu) {
        self.insert(pdu.event_id().to_owned(), pdu);
    }
}

/// How far the walk up from the undecided events may go before the full auth chain of the
/// unconflicted state is read instead: auth links read, events visited, and steps (one query
/// each; a long membership history is climbed a step at a time).
#[derive(Clone, Copy, Debug)]
pub(crate) struct WalkLimits {
    pub(crate) scanned: usize,
    pub(crate) visited: usize,
    pub(crate) steps: usize,
}

impl Default for WalkLimits {
    fn default() -> Self {
        Self {
            scanned: 50_000,
            visited: 20_000,
            steps: 64,
        }
    }
}

/// What working out the chains took, for the log and for tests.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ChainStats {
    /// Events in every state map.
    pub(crate) unconflicted: usize,
    /// Events in some state maps but not all (the conflicted state set).
    pub(crate) conflicted: usize,
    /// The auth chains of those: `C`.
    pub(crate) below_conflicted: usize,
    /// Events of `C` not in all of their chains: the ones whose place in the unconflicted
    /// state's chain had to be found.
    pub(crate) open: usize,
    /// Of those, the ones the walk had to go up from: neither cited by an unconflicted event
    /// the cache holds nor below such an event in `C`.
    pub(crate) walked_for: usize,
    /// Store reads of the links below the conflicted events (more than one when cached links
    /// lead to events whose stored links were not read with the others).
    pub(crate) below_reads: usize,
    /// Events the walk visited, and auth links it looked at.
    pub(crate) walk_visited: usize,
    pub(crate) walk_scanned: usize,
    /// Of those links, the ones read from the store (each event's citers are read once).
    pub(crate) walk_read: usize,
    /// Whether the walk read the auth events of the unconflicted events the cache does not
    /// hold (it needs them only to settle a much-cited event).
    pub(crate) read_unconflicted_links: bool,
    /// Whether the walk gave up and the unconflicted state's full chain was read.
    pub(crate) full_chain: bool,
    /// Open events not walked for because they are resolved anyway: in the conflicted state
    /// set or the conflicted state subgraph (room version 12).
    pub(crate) skipped: usize,
    /// Time spent reading the links below the conflicted events, and in the walk (with the
    /// full chain read when it gave up).
    pub(crate) below_time: std::time::Duration,
    pub(crate) walk_time: std::time::Duration,
}

/// The auth chains to give state resolution, and what they were made from.
#[derive(Debug)]
pub(crate) struct Chains {
    /// For each state map, in order: `V_i ∪ R`.
    pub(crate) per_map: Vec<EventIdSet<OwnedEventId>>,
    /// The auth difference, the same for these chains as for the full ones.
    pub(crate) auth_difference: HashSet<OwnedEventId>,
    /// The events in some state maps but not all.
    pub(crate) conflicted: HashSet<OwnedEventId>,
    /// `C`: the auth chains of `conflicted`.
    pub(crate) below_conflicted: HashSet<OwnedEventId>,
    /// The conflicted state subgraph, when asked for (room version 12): the one the
    /// resolution is to be given, as the open events in it were not walked for.
    pub(crate) subgraph: Option<EventIdSet<OwnedEventId>>,
    pub(crate) stats: ChainStats,
}

/// Auth links held in memory: those read from the store, and the cached ones of events of
/// the maps.
#[derive(Debug, Default)]
struct Links {
    out: HashMap<OwnedEventId, Vec<OwnedEventId>>,
}

impl Links {
    fn add(&mut self, from: OwnedEventId, to: OwnedEventId) {
        let out = self.out.entry(from).or_default();
        if !out.contains(&to) {
            out.push(to);
        }
    }

    /// The events reached from `starts` over one link or more; with `reflexive`, the starts
    /// themselves too.
    fn reach<'a>(
        &self,
        starts: impl IntoIterator<Item = &'a OwnedEventId>,
        reflexive: bool,
    ) -> HashSet<OwnedEventId> {
        let mut seen: HashSet<OwnedEventId> = HashSet::new();
        let mut stack: Vec<&OwnedEventId> = Vec::new();
        for s in starts {
            if reflexive {
                if seen.insert(s.clone()) {
                    stack.push(s);
                }
            } else {
                stack.push(s);
            }
        }
        while let Some(id) = stack.pop() {
            for next in self.out.get(id).into_iter().flatten() {
                if seen.insert(next.clone()) {
                    stack.push(next);
                }
            }
        }
        seen
    }
}

/// The auth chains state resolution needs for `maps` (see the module documentation).
/// With `subgraph` (state resolution v2.1, room version 12), the conflicted state subgraph is
/// worked out too, and the open events in it or in the conflicted state set are not walked for.
/// With `shared` the maps have only the places in which they differ.
pub(crate) async fn auth_chains<G: AuthGraph + ?Sized>(
    graph: &G,
    maps: &[StateMap<OwnedEventId>],
    shared: Option<&dyn Shared>,
    cache: &dyn EventCache,
    limits: WalkLimits,
    subgraph: bool,
) -> Result<Chains> {
    let mut stats = ChainStats::default();

    // U and the D_i: a (key, event) pair in every map is unconflicted.
    let Some((first, others)) = maps.split_first() else {
        return Ok(Chains {
            per_map: Vec::new(),
            auth_difference: HashSet::new(),
            conflicted: HashSet::new(),
            below_conflicted: HashSet::new(),
            subgraph: subgraph.then(EventIdSet::new),
            stats,
        });
    };
    let unconflicted_pairs: HashMap<&(StateEventType, String), &OwnedEventId> = first
        .iter()
        .filter(|(k, v)| others.iter().all(|m| m.get(*k) == Some(*v)))
        .collect();
    let unconflicted: HashSet<&OwnedEventId> = unconflicted_pairs.values().copied().collect();
    let differing: Vec<HashSet<OwnedEventId>> = maps
        .iter()
        .map(|m| {
            m.iter()
                .filter(|(k, v)| unconflicted_pairs.get(k) != Some(v))
                .map(|(_, id)| id.clone())
                .collect()
        })
        .collect();
    let conflicted: HashSet<OwnedEventId> = differing.iter().flatten().cloned().collect();
    stats.unconflicted = unconflicted.len();
    stats.conflicted = conflicted.len();
    if conflicted.is_empty() {
        // The same state every time: there is nothing to resolve, nor any difference.
        return Ok(Chains {
            per_map: maps.iter().map(|_| EventIdSet::new()).collect(),
            auth_difference: HashSet::new(),
            conflicted,
            below_conflicted: HashSet::new(),
            subgraph: subgraph.then(EventIdSet::new),
            stats,
        });
    }

    // The auth events the cache knows for events of the maps: their links, like the stored
    // ones (the same ones, for a stored event; for the event being processed, its only ones).
    let cached: HashMap<&OwnedEventId, Pdu> = maps
        .iter()
        .flat_map(|m| m.values())
        .filter_map(|id| cache.cached(id).map(|p| (id, p)))
        .collect();

    // C, and each V_i in it.
    let below_started = std::time::Instant::now();
    let links = links_below(graph, &conflicted, &cached, &mut stats).await?;
    stats.below_time = below_started.elapsed();
    let below: Vec<HashSet<OwnedEventId>> =
        differing.iter().map(|d| links.reach(d, false)).collect();
    let below_conflicted: HashSet<OwnedEventId> = below.iter().flatten().cloned().collect();
    let open: HashSet<OwnedEventId> = below_conflicted
        .iter()
        .filter(|id| !below.iter().all(|b| b.contains(*id)))
        .cloned()
        .collect();
    stats.below_conflicted = below_conflicted.len();
    stats.open = open.len();

    // Room version 12 resolves the conflicted state subgraph and the conflicted state set
    // whatever the auth difference: whether an open event among them is in `K` changes
    // nothing, so it is not walked for (it counts as not in `K`, so it is in the difference
    // these chains give, beside the events of the true one). The subgraph lies in the
    // conflicted events and `C`, whose links are all read: it is worked out from those, and
    // the resolution is given this one.
    let subgraph = subgraph.then(|| {
        let mut set = EventIdSet::new();
        for id in on_auth_paths(&conflicted, |id| links.out.get(id).cloned()) {
            set.insert(id);
        }
        set
    });
    let resolved_anyway = |id: &OwnedEventId| {
        subgraph
            .as_ref()
            .is_some_and(|sub| conflicted.contains(id) || sub.contains(id))
    };
    let walked: HashSet<OwnedEventId> = open
        .iter()
        .filter(|id| !resolved_anyway(id))
        .cloned()
        .collect();
    stats.skipped = open.len() - walked.len();

    // R, for the open events: those in K, the unconflicted part of every chain.
    let mut in_unconflicted_chain: HashSet<OwnedEventId> = HashSet::new();
    if !walked.is_empty() {
        let walked: Vec<OwnedEventId> = walked.into_iter().collect();
        let mut uncached: Vec<OwnedEventId> = Vec::new();
        let mut direct: HashSet<&OwnedEventId> = HashSet::new();
        for id in &unconflicted {
            match cached.get(*id) {
                Some(p) => direct.extend(p.auth_events()),
                None => uncached.push((*id).clone()),
            }
        }
        // The cached links of the maps' other events, reversed: a path from A_U down to an
        // open event can go through one (one not stored, that a stored event cites).
        let mut cached_citers: HashMap<&OwnedEventId, Vec<&OwnedEventId>> = HashMap::new();
        for (id, p) in &cached {
            if !unconflicted.contains(id) {
                for a in p.auth_events() {
                    cached_citers.entry(a).or_default().push(*id);
                }
            }
        }
        let rest = shared.map(|shared| Rest { shared, maps });
        let walk = Walk {
            undecided: &walked,
            unconflicted: &unconflicted,
            rest,
            uncached: &uncached,
            direct: &direct,
            cached_citers: &cached_citers,
            links: &links,
            limits,
        };
        let walk_started = std::time::Instant::now();
        in_unconflicted_chain = if let Some(found) = walk.run(graph, &mut stats).await? {
            found
        } else {
            stats.full_chain = true;
            let rest = match rest {
                Some(rest) => rest.all().await?,
                None => Vec::new(),
            };
            let all = unconflicted.into_iter().chain(&rest).collect();
            let full = chain_of(graph, &all, &cached).await?;
            walked.into_iter().filter(|id| full.contains(id)).collect()
        };
        stats.walk_time = walk_started.elapsed();
    }

    let per_map = below
        .into_iter()
        .map(|b| {
            let mut set = EventIdSet::new();
            for id in b.into_iter().chain(in_unconflicted_chain.iter().cloned()) {
                set.insert(id);
            }
            set
        })
        .collect();
    let auth_difference = open
        .into_iter()
        .filter(|id| !in_unconflicted_chain.contains(id))
        .collect();
    Ok(Chains {
        per_map,
        auth_difference,
        conflicted,
        below_conflicted,
        subgraph,
        stats,
    })
}

/// The links below the conflicted events: the stored ones, read from the store, and the
/// cached ones of the maps' events among them, with the stored links below those read in turn
/// (the event being processed is not stored: its auth events and their chains are found only
/// so). One read, unless cached links lead to events whose stored links it did not hold.
async fn links_below<G: AuthGraph + ?Sized>(
    graph: &G,
    conflicted: &HashSet<OwnedEventId>,
    cached: &HashMap<&OwnedEventId, Pdu>,
    stats: &mut ChainStats,
) -> Result<Links> {
    let mut links = Links::default();
    let mut seen: HashSet<OwnedEventId> = HashSet::new();
    // Events whose stored links are in `links`: those a read started from, and everything it
    // reached, whose links it read too.
    let mut read: HashSet<OwnedEventId> = HashSet::new();
    let mut queue: Vec<OwnedEventId> = conflicted.iter().cloned().collect();
    loop {
        let mut unread: Vec<OwnedEventId> = Vec::new();
        while let Some(id) = queue.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            if let Some(p) = cached.get(&id) {
                for a in p.auth_events() {
                    links.add(id.clone(), a.clone());
                    queue.push(a.clone());
                }
            }
            if !read.contains(&id) {
                unread.push(id);
            }
        }
        if unread.is_empty() {
            return Ok(links);
        }
        stats.below_reads += 1;
        for (from, to) in graph.subgraph(&unread).await? {
            read.insert(from.clone());
            read.insert(to.clone());
            links.add(from, to.clone());
            queue.push(to);
        }
        read.extend(unread);
    }
}

/// The walk up from the open events, which decides which of them are in `K`.
struct Walk<'a> {
    undecided: &'a [OwnedEventId],
    /// `U`.
    unconflicted: &'a HashSet<&'a OwnedEventId>,
    /// The part of `U` that the maps leave out.
    rest: Option<Rest<'a>>,
    /// The events of `U` the cache does not hold, whose stored links are read only when
    /// needed.
    uncached: &'a [OwnedEventId],
    /// The cached auth events of the events of `U` the cache holds: part of `A_U`.
    direct: &'a HashSet<&'a OwnedEventId>,
    /// The cached links of the maps' events not in `U`, reversed: for each event, those of
    /// them citing it.
    cached_citers: &'a HashMap<&'a OwnedEventId, Vec<&'a OwnedEventId>>,
    /// The links below the conflicted events.
    links: &'a Links,
    limits: WalkLimits,
}

impl Walk<'_> {
    /// The undecided events in `K`; `None` when finding out would go past the limits.
    ///
    /// An undecided event is in `K` when it is in `A_U` (an unconflicted event cites it) or
    /// lies below an event in `A_U`. Every visited event carries the set of undecided events
    /// it lies above (it reaches them, or is one). The walk goes from events to the events
    /// citing them, one step for all at a time: over stored links, and over the cached links
    /// of the maps' other events. An event in `A_U` (known from the cache, or an event of `U`
    /// turns up among its citers) puts every undecided event it lies above in `K`, and so is
    /// everything below those in `C`. When no event is left to walk from, the undecided
    /// events not found are not in `K`.
    ///
    /// The citers of an event are all read before it is judged by them. When there are more
    /// than the limit allows (an event every message cites), the stored links of the
    /// unconflicted events the cache does not hold are read, which settles such an event if
    /// it is in `A_U` (as the much-cited ones usually are); otherwise the walk gives up.
    async fn run<G: AuthGraph + ?Sized>(
        &self,
        graph: &G,
        stats: &mut ChainStats,
    ) -> Result<Option<HashSet<OwnedEventId>>> {
        let k = self.undecided.len();
        let index: HashMap<&OwnedEventId, usize> = self
            .undecided
            .iter()
            .enumerate()
            .map(|(i, id)| (id, i))
            .collect();
        let mut found = Bits::new(k);
        let mut above: HashMap<OwnedEventId, Bits> = HashMap::new();
        for (i, id) in self.undecided.iter().enumerate() {
            let mut b = Bits::new(k);
            b.set(i);
            above.insert(id.clone(), b);
            if self.direct.contains(id) {
                found.set(i);
            }
        }
        // A_U as read from the store, once it is.
        let mut stored_cited: HashSet<OwnedEventId> = HashSet::new();
        let mut all_cited_read = self.uncached.is_empty() && self.rest.is_none();
        // The events that were set last before the states parted cite what everything cites.
        let mut last_unread = self.rest;
        // Citers that are in the part of `U` left out, of those that were looked up.
        let mut in_rest: HashSet<OwnedEventId> = HashSet::new();
        let mut looked_up: HashSet<OwnedEventId> = HashSet::new();
        let mut frontier: Vec<OwnedEventId> = self.undecided.to_vec();
        let mut scanned = 0usize;
        let mut steps = 0usize;
        // The citers of the events whose citers were read in full: an event comes back to
        // the frontier when it lies above more undecided events than before, and its citers
        // are the same. Answers cut short by the limit are not kept.
        let mut known_citers: HashMap<OwnedEventId, Vec<AuthCiter>> = HashMap::new();
        loop {
            for id in &frontier {
                self.settle_if_cited(id, &above, &stored_cited, &index, &mut found);
            }
            frontier.retain(|id| above.get(id).is_some_and(|b| !b.minus(&found).is_empty()));
            if steps == 0 {
                stats.walked_for = frontier.len();
            }
            if frontier.is_empty() {
                break;
            }
            if let Some(rest) = last_unread.take() {
                let mut last = rest.last().await?;
                last.extend_from_slice(self.uncached);
                stored_cited.extend(graph.cited_by(&last).await?);
                continue;
            }
            steps += 1;
            if above.len() > self.limits.visited || steps > self.limits.steps {
                stats.walk_visited = above.len();
                stats.walk_scanned = scanned;
                return Ok(None);
            }
            let remaining = self.limits.scanned.saturating_sub(scanned);
            let answer = self
                .citers(graph, &frontier, remaining, &mut known_citers, stats)
                .await?;
            if answer.len() > remaining {
                if all_cited_read {
                    stats.walk_visited = above.len();
                    stats.walk_scanned = scanned + answer.len();
                    return Ok(None);
                }
                let cited = match &self.rest {
                    Some(rest) => graph.cited_by(&rest.all().await?).await?,
                    None => graph.cited_by(self.uncached).await?,
                };
                stored_cited.extend(cited);
                all_cited_read = true;
                stats.read_unconflicted_links = true;
                continue;
            }
            scanned += answer.len();
            if let Some(rest) = &self.rest {
                let new = answer.iter().map(|c| &c.citer);
                let new = new.filter(|id| {
                    !self.unconflicted.contains(id) && looked_up.insert((*id).clone())
                });
                let new: Vec<OwnedEventId> = new.cloned().collect();
                in_rest.extend(rest.holds(&new).await?);
            }
            // Only an event cited itself (over a stored link or a cached one) can lie inside
            // a path.
            let mut up: Vec<Link> = Vec::new();
            for c in answer {
                if self.unconflicted.contains(&&c.citer) || in_rest.contains(&c.citer) {
                    // A stored link from U: the cited event is in A_U.
                    if let Some(bits) = above.get(&c.cited) {
                        self.settle(bits, &index, &mut found);
                    }
                } else if c.citer_is_cited
                    || self.direct.contains(&c.citer)
                    || self.cached_citers.contains_key(&c.citer)
                {
                    up.push((c.citer, c.cited));
                }
            }
            for id in &frontier {
                for citer in self.cached_citers.get(id).into_iter().flatten() {
                    up.push(((*citer).clone(), id.clone()));
                }
            }
            let mut next: Vec<OwnedEventId> = Vec::new();
            let mut queued: HashSet<OwnedEventId> = HashSet::new();
            for (citer, cited_id) in up {
                let Some(add) = above.get(&cited_id).map(|b| b.minus(&found)) else {
                    continue;
                };
                if add.is_empty() {
                    continue;
                }
                let entry = above.entry(citer.clone()).or_insert_with(|| Bits::new(k));
                if entry.absorb(&add) && queued.insert(citer.clone()) {
                    next.push(citer);
                }
            }
            // Settled on arrival when known to be in A_U, so not walked from.
            for id in &next {
                self.settle_if_cited(id, &above, &stored_cited, &index, &mut found);
            }
            frontier = next;
        }
        stats.walk_visited = above.len();
        stats.walk_scanned = scanned;
        let found = self
            .undecided
            .iter()
            .enumerate()
            .filter(|(i, _)| found.get(*i))
            .map(|(_, id)| id.clone())
            .collect();
        Ok(Some(found))
    }

    /// The citers of `frontier`, as one read of them with room for `remaining` links would
    /// give them (more than `remaining` when there are more): the ones known from earlier
    /// steps, and the rest read from the store and kept when complete.
    async fn citers<G: AuthGraph + ?Sized>(
        &self,
        graph: &G,
        frontier: &[OwnedEventId],
        remaining: usize,
        known: &mut HashMap<OwnedEventId, Vec<AuthCiter>>,
        stats: &mut ChainStats,
    ) -> Result<Vec<AuthCiter>> {
        let (have, ask): (Vec<&OwnedEventId>, Vec<&OwnedEventId>) =
            frontier.iter().partition(|id| known.contains_key(*id));
        let mut answer: Vec<AuthCiter> = have
            .iter()
            .flat_map(|id| known[*id].iter().cloned())
            .collect();
        if answer.len() > remaining || ask.is_empty() {
            return Ok(answer);
        }
        let ask: Vec<OwnedEventId> = ask.into_iter().cloned().collect();
        let read = graph.citers(&ask, remaining - answer.len() + 1).await?;
        stats.walk_read += read.len();
        if answer.len() + read.len() <= remaining {
            for id in &ask {
                known.entry(id.clone()).or_default();
            }
            for c in &read {
                known.entry(c.cited.clone()).or_default().push(c.clone());
            }
        }
        answer.extend(read);
        Ok(answer)
    }

    /// Settle what `id` lies above if it is known to be in `A_U`: read from the store, or
    /// from the cache.
    fn settle_if_cited(
        &self,
        id: &OwnedEventId,
        above: &HashMap<OwnedEventId, Bits>,
        stored_cited: &HashSet<OwnedEventId>,
        index: &HashMap<&OwnedEventId, usize>,
        found: &mut Bits,
    ) {
        if (stored_cited.contains(id) || self.direct.contains(id))
            && let Some(bits) = above.get(id)
        {
            self.settle(bits, index, found);
        }
    }

    /// Mark the undecided events `lying_below` an event in `A_U` as in `K`, with the
    /// undecided events below them.
    fn settle(&self, lying_below: &Bits, index: &HashMap<&OwnedEventId, usize>, found: &mut Bits) {
        let starts: Vec<&OwnedEventId> = lying_below.ones().map(|i| &self.undecided[i]).collect();
        for id in self.links.reach(starts, true) {
            if let Some(&i) = index.get(&id) {
                found.set(i);
            }
        }
    }
}

/// The auth chain of `events` in full (`K`, for the unconflicted events): their stored
/// chain, and the cached links of the maps' events in it or among them, with the stored
/// chains below those in turn.
pub(crate) async fn chain_of<G: AuthGraph + ?Sized>(
    graph: &G,
    events: &HashSet<&OwnedEventId>,
    cached: &HashMap<&OwnedEventId, Pdu>,
) -> Result<HashSet<OwnedEventId>> {
    let mut reached: HashSet<OwnedEventId> = HashSet::new();
    let mut expanded: HashSet<&OwnedEventId> = HashSet::new();
    let mut from: Vec<OwnedEventId> = events.iter().map(|id| (*id).clone()).collect();
    while !from.is_empty() {
        reached.extend(graph.chain(&from).await?);
        from.clear();
        for (id, p) in cached {
            if (events.contains(id) || reached.contains(*id)) && expanded.insert(id) {
                for a in p.auth_events() {
                    if reached.insert(a.clone()) {
                        from.push(a.clone());
                    }
                }
            }
        }
    }
    Ok(reached)
}

/// A set of indices into the undecided events.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Bits(Vec<u64>);

impl Bits {
    fn new(len: usize) -> Self {
        Self(vec![0; len.div_ceil(64)])
    }
    fn set(&mut self, i: usize) {
        self.0[i / 64] |= 1 << (i % 64);
    }
    fn get(&self, i: usize) -> bool {
        self.0[i / 64] & (1 << (i % 64)) != 0
    }
    fn is_empty(&self) -> bool {
        self.0.iter().all(|w| *w == 0)
    }
    fn minus(&self, other: &Bits) -> Bits {
        Bits(self.0.iter().zip(&other.0).map(|(a, b)| a & !b).collect())
    }
    /// Add `other`'s members; whether any was new.
    fn absorb(&mut self, other: &Bits) -> bool {
        let mut grew = false;
        for (a, b) in self.0.iter_mut().zip(&other.0) {
            let merged = *a | b;
            grew |= merged != *a;
            *a = merged;
        }
        grew
    }
    fn ones(&self) -> impl Iterator<Item = usize> + '_ {
        self.0.iter().enumerate().flat_map(|(w, bits)| {
            (0..64)
                .filter(move |b| bits & (1 << b) != 0)
                .map(move |b| w * 64 + b)
        })
    }
}

/// What resolving took, for the log and for tests, and what it looked at.
#[derive(Clone, Debug, Default)]
pub(crate) struct ResolveStats {
    pub(crate) chains: ChainStats,
    /// Events read from the store.
    pub(crate) loaded: usize,
    /// How often the resolution ran again because it asked for an event not loaded yet.
    pub(crate) reruns: usize,
    /// Events the run that gave the answer asked for and did not find: ones that are not
    /// stored (auth events never obtained).
    pub(crate) unavailable: usize,
    /// The events it asked for. With the maps and the links between the events they make the answer.
    pub(crate) looked_at: HashSet<OwnedEventId>,
    /// Time spent loading events from the store, and in the resolution itself (every run).
    pub(crate) load_time: std::time::Duration,
    pub(crate) resolve_time: std::time::Duration,
}

/// Resolve `maps`, room version 2 and later. With `shared` they have only the places in which they
/// differ, and so has the result: beside those only what comes in a place where none has anything.
pub(crate) async fn resolve<G: AuthGraph + ?Sized>(
    graph: &G,
    room_id: &RoomId,
    rules: &RoomVersionRules,
    maps: &[StateMap<OwnedEventId>],
    shared: Option<&dyn Shared>,
    cache: &dyn EventCache,
    limits: WalkLimits,
) -> Result<(StateMap<OwnedEventId>, ResolveStats)> {
    let subgraph = matches!(
        &rules.state_res,
        ruma::room_version_rules::StateResolutionVersion::V2(v2)
            if v2.consider_conflicted_state_subgraph
    );
    let chains = auth_chains(graph, maps, shared, cache, limits, subgraph).await?;
    let mut stats = ResolveStats {
        chains: chains.stats,
        ..ResolveStats::default()
    };

    // The full conflicted set lies in the conflicted events and the chains below them (the
    // auth difference in the chains, the conflicted state subgraph in both), and so do the
    // auth events of its events and the power levels events the ordering walks back through
    // from those. Room versions whose create event is not in
    // auth chains still need it: it names the creators, who outrank everyone when events are
    // ordered.
    let mut wanted: Vec<OwnedEventId> = chains
        .conflicted
        .iter()
        .chain(&chains.below_conflicted)
        .cloned()
        .collect();
    if let Ok(create_id) = asaroton_core::pdu::create_event_id_for_room(room_id) {
        wanted.push(create_id);
    }
    let load_started = std::time::Instant::now();
    stats.loaded += load(graph, cache, wanted).await?;
    let mut maps = Cow::Borrowed(maps);
    let mut filled = StateMap::new();
    if let Some(shared) = shared {
        fill(shared, &chains, rules, cache, &mut maps, &mut filled).await?;
    }

    // The iterative auth checks look up the state events each event of the full conflicted
    // set needs in the state built so far, which before room version 12 starts out as the
    // unconflicted state; and the ordering starts from its power levels event.
    let mut looked_up: Vec<OwnedEventId> = Vec::new();
    let power_levels = (StateEventType::RoomPowerLevels, String::new());
    for id in chains.conflicted.iter().chain(&chains.auth_difference) {
        let Some(p) = cache.cached(id) else { continue };
        let keys = needed_by(&p, rules);
        for m in &*maps {
            looked_up.extend(keys.iter().filter_map(|k| m.get(k)).cloned());
        }
    }
    looked_up.extend(maps.iter().filter_map(|m| m.get(&power_levels)).cloned());
    stats.loaded += load(graph, cache, looked_up).await?;
    stats.load_time += load_started.elapsed();

    // Events asked for that turned out not to be stored (an auth event never obtained).
    let mut absent: HashSet<OwnedEventId> = HashSet::new();
    loop {
        let resolve_started = std::time::Instant::now();
        let (result, missed) = {
            let missed = parking_lot::Mutex::new(HashSet::new());
            let looked_at = parking_lot::Mutex::new(&mut stats.looked_at);
            let fetch = |id: &EventId| {
                {
                    let mut looked_at = looked_at.lock();
                    if !looked_at.contains(id) {
                        looked_at.insert(id.to_owned());
                    }
                }
                let p = cache.cached(id);
                if p.is_none() {
                    missed.lock().insert(id.to_owned());
                }
                p
            };
            let result =
                state::resolve(rules, &maps, chains.per_map.clone(), fetch, |conflicted| {
                    // The subgraph the open events were left unwalked by, worked out from the
                    // same conflicted events.
                    debug_assert!(
                        conflicted.values().flatten().collect::<HashSet<_>>()
                            == chains.conflicted.iter().collect::<HashSet<_>>(),
                        "the resolution's conflicted state set differs from the chains'"
                    );
                    Some(
                        chains
                            .subgraph
                            .clone()
                            .unwrap_or_else(|| conflicted_state_subgraph(&fetch, conflicted)),
                    )
                });
            (result, missed.into_inner())
        };
        stats.resolve_time += resolve_started.elapsed();
        stats.unavailable = missed.len();
        let missed: Vec<OwnedEventId> = missed
            .into_iter()
            .filter(|id| !absent.contains(id))
            .collect();
        let differing = |mut state: StateMap<OwnedEventId>| {
            state.retain(|place, _| !filled.contains_key(place));
            state
        };
        if missed.is_empty() {
            return Ok((differing(result?), stats));
        }
        let load_started = std::time::Instant::now();
        stats.loaded += load(graph, cache, missed.iter().cloned()).await?;
        stats.load_time += load_started.elapsed();
        let (now_held, not_stored): (Vec<OwnedEventId>, Vec<OwnedEventId>) =
            missed.into_iter().partition(|id| cache.holds(id));
        absent.extend(not_stored);
        if now_held.is_empty() {
            return Ok((differing(result?), stats));
        }
        if let Some(shared) = shared {
            fill(shared, &chains, rules, cache, &mut maps, &mut filled).await?;
        }
        tracing::debug!(
            count = now_held.len(),
            "state resolution asked for events that were not loaded; resolving again"
        );
        stats.reruns += 1;
    }
}

/// Adds to each of the maps what they share in the places that the resolution asks for: those that
/// the events of the full conflicted set need for their auth checks, those of these events
/// themselves, and the power levels.
async fn fill(
    shared: &dyn Shared,
    chains: &Chains,
    rules: &RoomVersionRules,
    cache: &dyn EventCache,
    maps: &mut Cow<'_, [StateMap<OwnedEventId>]>,
    filled: &mut StateMap<OwnedEventId>,
) -> Result<()> {
    let mut places = HashSet::from([(StateEventType::RoomPowerLevels, String::new())]);
    let events = chains.conflicted.iter().chain(&chains.auth_difference);
    for id in events.chain(chains.subgraph.iter().flat_map(EventIdSet::iter)) {
        let Some(p) = cache.cached(id) else { continue };
        places.extend(p.state_tuple().map(|(ty, key)| (ty, key.to_owned())));
        places.extend(needed_by(&p, rules));
    }
    places.retain(|place| !maps.iter().any(|map| map.contains_key(place)));
    let places: Vec<Place> = places.into_iter().collect();
    if places.is_empty() {
        return Ok(());
    }
    let there = shared.at(&places).await?;
    for map in maps.to_mut() {
        map.extend(there.clone());
    }
    filled.extend(there);
    Ok(())
}

/// The places that the auth checks of an event look at.
fn needed_by(event: &Pdu, rules: &RoomVersionRules) -> Vec<Place> {
    ruma::state_res::auth_types_for_event(
        event.event_type(),
        event.sender(),
        event.state_key(),
        event.content(),
        &rules.authorization,
    )
    .unwrap_or_default()
}

/// Load the events among `ids` the cache does not hold; how many were found.
async fn load<G: AuthGraph + ?Sized>(
    graph: &G,
    cache: &dyn EventCache,
    ids: impl IntoIterator<Item = OwnedEventId>,
) -> Result<usize> {
    let missing: Vec<OwnedEventId> = ids
        .into_iter()
        .filter(|id| !cache.holds(id))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if missing.is_empty() {
        return Ok(0);
    }
    let events = graph.events(&missing).await?;
    let n = events.len();
    for p in events {
        cache.keep(p);
    }
    Ok(n)
}

/// The *conflicted state subgraph* of state resolution v2.1 (room version 12), as the spec
/// defines it: "Starting from an event in the conflicted state set and following
/// `auth_events` edges may lead to another event in the conflicted state set. The union of
/// all such paths between any pair of events in the conflicted state set (including
/// endpoints) forms a subgraph of the original `auth_event` graph". Auth links only, of the
/// events `fetch` finds (one it does not find has no links that can be followed).
pub(crate) fn conflicted_state_subgraph(
    fetch: &impl Fn(&EventId) -> Option<Pdu>,
    conflicted: &StateMap<Vec<OwnedEventId>>,
) -> EventIdSet<OwnedEventId> {
    let ends: HashSet<OwnedEventId> = conflicted.values().flatten().cloned().collect();
    let mut set = EventIdSet::new();
    for id in on_auth_paths(&ends, |id| fetch(id).map(|p| p.auth_events().to_vec())) {
        set.insert(id);
    }
    set
}

/// The events on a path of one auth link or more from one of `ends` to another, the two
/// included. Such a path starts at an end, so it lies in what is reached from the ends: one
/// walk down from the ends notes the links met, reversed, and one walk up those from the ends
/// finds the events that reach an end. On a path are the events that reach an end over one
/// link or more (each is reached from an end, or is one), and the ends reached from another
/// end. Each event below the ends is looked at once and each of its links once, both ways.
pub(crate) fn on_auth_paths(
    ends: &HashSet<OwnedEventId>,
    auth_events: impl Fn(&EventId) -> Option<Vec<OwnedEventId>>,
) -> HashSet<OwnedEventId> {
    let mut citers: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
    let mut seen: HashSet<OwnedEventId> = ends.clone();
    let mut stack: Vec<OwnedEventId> = ends.iter().cloned().collect();
    while let Some(id) = stack.pop() {
        for a in auth_events(&id).into_iter().flatten() {
            let cited_by = citers.entry(a.clone()).or_default();
            if !cited_by.contains(&id) {
                cited_by.push(id.clone());
            }
            if seen.insert(a.clone()) {
                stack.push(a);
            }
        }
    }
    let mut on_path: HashSet<OwnedEventId> = HashSet::new();
    let mut stack: Vec<&OwnedEventId> = ends.iter().collect();
    while let Some(id) = stack.pop() {
        for c in citers.get(id).into_iter().flatten() {
            if on_path.insert(c.clone()) {
                stack.push(c);
            }
        }
    }
    // An end some end reaches: the cited ends (`citers` holds an event only when cited).
    on_path.extend(ends.iter().filter(|e| citers.contains_key(*e)).cloned());
    on_path
}

#[cfg(test)]
mod tests;
