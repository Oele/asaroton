//! State resolution over the stored auth graph, reading only the part the result depends on.
//!
//! State resolution (v2) is given the auth chain of every state map, and uses them for one
//! thing only: the *auth difference*, the events in some of those chains but not in all. The
//! full chain of a state map is most of a large room (every member's membership history),
//! while the difference lies in a small part of it. With
//!
//! * `U` the events in every map (the values of the unconflicted state map),
//! * `D_i` the other events of map `i`,
//! * `AC(X)` the union of the auth chains of the events in `X`: the events reached from `X`
//!   over one auth link or more,
//!
//! the full chain of map `i` is `AC(U) ∪ AC(D_i)`. Let `C = ∪ AC(D_i)` and `R = C ∩ AC(U)`.
//! Outside `C` an event is in a full chain only through `AC(U)`, so in all of them or in
//! none: never in the difference. Inside `C` an event is in full chain `i` exactly when it is
//! in `AC(D_i)` or in `R`. So the chains `AC(D_i) ∪ R` put every event of `C` in the same
//! chains as the full ones do, and no other event in any: the difference is the same set,
//! and state resolution, which uses the chains for nothing else, gives the same state.
//!
//! An event in every `AC(D_i)` is in every chain whether in `R` or not, so `R` is worked out
//! only for the rest of `C` (called *open* below), which in a fork is a handful of events:
//! the ones replaced on one branch, and what is new on one. An event `c` is in `AC(U)`
//! exactly when some event that an event of `U` cites (`A_U`) is `c` or reaches `c` over
//! auth links. The cache knows `A_U` for the unconflicted events it holds, which settles some
//! open events at once, with everything below them in `C`. From the others a walk goes
//! upwards, to the events citing them: an event cited by an event of `U` is in `A_U`, and
//! puts the events it lies above in `AC(U)`; those the walk runs out without reaching from
//! there are not. Only an event cited itself can lie between `A_U` and `c` on a path, so the
//! walk does not go on from the many events that cite but are never cited (messages). An
//! event with more citers than the walk may read (one that every message cites) is looked up
//! in `A_U` read in full instead. Should the walk still grow too large (a fork resolved deep
//! in the past, where everything since cites the events in question), the full chain of `U`
//! is read, as before. The answer is exact either way.
//!
//! The graph is the stored auth links, and for the events of the maps the cache holds, the
//! auth events it knows for them: the same links for a stored event, and the only ones for
//! the event being processed, which is not stored yet.
//!
//! Then only the events the resolution reads are loaded: the conflicted events, everything
//! below them (which holds the auth difference and every auth event and power level event
//! the resolution walks from there), and the unconflicted events their auth checks look up.
//! Should the resolution still ask for an event that is not loaded, that is loaded and the
//! resolution run again, so its answer never depends on what happened to be in the cache.

use std::collections::{HashMap, HashSet};

use asaroton_core::{Pdu, state};
use asaroton_store::{AuthCiter, EventStore};
use async_trait::async_trait;
use ruma::{
    EventId, OwnedEventId, RoomId,
    events::StateEventType,
    room_version_rules::RoomVersionRules,
    state_res::{StateMap, utils::event_id_set::EventIdSet},
};

use crate::Result;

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

/// Where state resolution finds events: the federation's event cache.
pub(crate) trait EventCache: Sync {
    fn cached(&self, id: &EventId) -> Option<Pdu>;
    fn holds(&self, id: &EventId) -> bool;
    fn keep(&self, pdu: Pdu);
}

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
    /// Of those, the ones the walk ran for: neither cited by an unconflicted event the cache
    /// holds nor below such an event in `C`.
    pub(crate) walked_for: usize,
    /// Events the walk visited, and auth links it looked at.
    pub(crate) walk_visited: usize,
    pub(crate) walk_scanned: usize,
    /// Whether the walk read the auth events of the unconflicted events the cache does not
    /// hold (it needs them only to settle a much-cited event).
    pub(crate) read_unconflicted_links: bool,
    /// Whether the walk gave up and the unconflicted state's full chain was read.
    pub(crate) full_chain: bool,
}

/// The auth chains to give state resolution, and what they were made from.
#[derive(Debug)]
pub(crate) struct Chains {
    /// For each state map, in order: `AC(D_i) ∪ R`.
    pub(crate) per_map: Vec<EventIdSet<OwnedEventId>>,
    /// The auth difference, the same for these chains as for the full ones.
    pub(crate) auth_difference: HashSet<OwnedEventId>,
    /// The events in some state maps but not all.
    pub(crate) conflicted: HashSet<OwnedEventId>,
    /// `C`: the auth chains of `conflicted`.
    pub(crate) below_conflicted: HashSet<OwnedEventId>,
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
        self.out.entry(from).or_default().push(to);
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
pub(crate) async fn auth_chains<G: AuthGraph + ?Sized>(
    graph: &G,
    maps: &[StateMap<OwnedEventId>],
    cache: &dyn EventCache,
    limits: WalkLimits,
) -> Result<Chains> {
    let mut stats = ChainStats::default();

    // U and the D_i: a (key, event) pair in every map is unconflicted.
    let Some((first, others)) = maps.split_first() else {
        return Ok(Chains {
            per_map: Vec::new(),
            auth_difference: HashSet::new(),
            conflicted: HashSet::new(),
            below_conflicted: HashSet::new(),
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
            stats,
        });
    }

    // The auth events the cache knows for events of the maps are links as much as the
    // stored ones: the same ones for a stored event, and the only ones for an event not
    // stored yet (the one being processed).
    let cached: HashMap<&OwnedEventId, Pdu> = maps
        .iter()
        .flat_map(|m| m.values())
        .filter_map(|id| cache.cached(id).map(|p| (id, p)))
        .collect();
    let cached_links = |id: &OwnedEventId| cached.get(id).map(Pdu::auth_events);

    // The graph below the conflicted events. A cached link can lead to events whose stored
    // links have not been read yet; those are read in another round.
    let mut links = Links::default();
    let mut expanded: HashSet<OwnedEventId> = HashSet::new();
    let mut with_cached_links: HashSet<OwnedEventId> = HashSet::new();
    let mut start: HashSet<OwnedEventId> = conflicted.clone();
    for id in &conflicted {
        start.extend(cached_links(id).into_iter().flatten().cloned());
    }
    while !start.is_empty() {
        let ids: Vec<OwnedEventId> = start.drain().collect();
        for (from, to) in graph.subgraph(&ids).await? {
            expanded.insert(to.clone());
            links.add(from, to);
        }
        expanded.extend(ids);
        for id in links.reach(&conflicted, true) {
            if let Some(auth) = cached_links(&id)
                && with_cached_links.insert(id.clone())
            {
                for a in auth {
                    links.add(id.clone(), a.clone());
                    if !expanded.contains(a) {
                        start.insert(a.clone());
                    }
                }
            }
        }
    }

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

    // R, for the open events.
    let mut in_unconflicted_chain: HashSet<OwnedEventId> = HashSet::new();
    if !open.is_empty() {
        // A_U, as far as the cache knows it: the auth events of the unconflicted events it
        // holds. Those of the others are read only if the walk needs them.
        let mut cited = Cited::default();
        let mut uncached: Vec<OwnedEventId> = Vec::new();
        for id in &unconflicted {
            match cached_links(id) {
                Some(auth) => cited.cached.extend(auth),
                None => uncached.push((*id).clone()),
            }
        }
        let direct: Vec<&OwnedEventId> = open.iter().filter(|id| cited.contains(id)).collect();
        in_unconflicted_chain = links
            .reach(direct, true)
            .into_iter()
            .filter(|id| open.contains(id))
            .collect();
        let undecided: Vec<OwnedEventId> = open
            .iter()
            .filter(|id| !in_unconflicted_chain.contains(*id))
            .cloned()
            .collect();
        stats.walked_for = undecided.len();
        if !undecided.is_empty() {
            let conflicted_links: HashMap<&OwnedEventId, &[OwnedEventId]> = conflicted
                .iter()
                .filter_map(|id| cached_links(id).map(|auth| (id, auth)))
                .collect();
            let walk = Walk {
                undecided: &undecided,
                unconflicted: &unconflicted,
                uncached: &uncached,
                cached: &conflicted_links,
                links: &links,
                limits,
            };
            match walk.run(graph, cited, &mut stats).await? {
                Some(found) => in_unconflicted_chain.extend(found),
                None => {
                    stats.full_chain = true;
                    let full = full_chain(graph, &unconflicted, &cached).await?;
                    in_unconflicted_chain
                        .extend(undecided.into_iter().filter(|id| full.contains(id)));
                }
            }
        }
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
        stats,
    })
}

/// The walk up from the open events that being cited by the unconflicted state did not
/// settle.
struct Walk<'a> {
    undecided: &'a [OwnedEventId],
    /// `U`.
    unconflicted: &'a HashSet<&'a OwnedEventId>,
    /// The events of `U` the cache does not hold, whose auth events are read only when needed.
    uncached: &'a [OwnedEventId],
    /// The cached links of the conflicted events (an event not stored yet has no others).
    cached: &'a HashMap<&'a OwnedEventId, &'a [OwnedEventId]>,
    links: &'a Links,
    limits: WalkLimits,
}

impl Walk<'_> {
    /// The undecided events in the unconflicted state's auth chain, or `None` when finding
    /// out would go past the limits. `cited` is `A_U` as far as it is known.
    ///
    /// Every visited event carries the set of undecided events it lies above (it reaches
    /// them over auth links, or is one). The walk goes from events to the events citing
    /// them, one step for all at a time. An event is in `A_U` when it is known to be, or
    /// when an event of `U` turns up among its citers; then every undecided event it lies
    /// above is in `U`'s chain, and so is everything below those in `C`. When no event is
    /// left to walk from, the undecided events not found are not in the chain.
    ///
    /// The citers of an event are all read before it is judged by them. When there are more
    /// than the limit allows (an event every message cites), the auth events of the
    /// unconflicted events the cache does not hold are read, which settles such an event if
    /// it is in `A_U` (as the much-cited ones usually are); otherwise the walk gives up.
    async fn run<G: AuthGraph + ?Sized>(
        &self,
        graph: &G,
        mut cited: Cited<'_>,
        stats: &mut ChainStats,
    ) -> Result<Option<HashSet<OwnedEventId>>> {
        let k = self.undecided.len();
        let index: HashMap<&OwnedEventId, usize> = self
            .undecided
            .iter()
            .enumerate()
            .map(|(i, id)| (id, i))
            .collect();
        // Citers by a cached link, and the events cited by one: an event cited only that way
        // (by the event not stored yet) may still lie on a path.
        let mut cached_citers: HashMap<&OwnedEventId, Vec<&OwnedEventId>> = HashMap::new();
        for (from, tos) in self.cached {
            for to in *tos {
                cached_citers.entry(to).or_default().push(from);
            }
        }
        let mut found = Bits::new(k);
        let mut above: HashMap<OwnedEventId, Bits> = HashMap::new();
        for (i, id) in self.undecided.iter().enumerate() {
            let mut b = Bits::new(k);
            b.set(i);
            above.insert(id.clone(), b);
        }
        let mut frontier: Vec<OwnedEventId> = self.undecided.to_vec();
        let mut scanned = 0usize;
        let mut steps = 0usize;
        let mut all_cited_read = self.uncached.is_empty();
        let gave_up = |stats: &mut ChainStats, visited: usize, scanned: usize| {
            stats.walk_visited = visited;
            stats.walk_scanned = scanned;
            Ok(None)
        };
        loop {
            for id in &frontier {
                if cited.contains(id) {
                    let newly = above[id].minus(&found);
                    self.settle(&newly, &index, &mut found);
                }
            }
            frontier.retain(|id| above.get(id).is_some_and(|b| !b.minus(&found).is_empty()));
            if frontier.is_empty() {
                break;
            }
            steps += 1;
            if above.len() > self.limits.visited || steps > self.limits.steps {
                return gave_up(stats, above.len(), scanned);
            }
            let remaining = self.limits.scanned.saturating_sub(scanned);
            let answer = graph.citers(&frontier, remaining + 1).await?;
            if answer.len() > remaining {
                if all_cited_read {
                    return gave_up(stats, above.len(), scanned + answer.len());
                }
                cited.stored.extend(graph.cited_by(self.uncached).await?);
                all_cited_read = true;
                stats.read_unconflicted_links = true;
                continue;
            }
            scanned += answer.len();
            // Only an event cited itself can lie inside a path: by a stored event, by an
            // unconflicted one, or by a cached link.
            let mut up: Vec<Link> = Vec::new();
            for c in answer {
                if self.unconflicted.contains(&&c.citer) {
                    // The cited event is in A_U.
                    if let Some(bits) = above.get(&c.cited) {
                        let newly = bits.minus(&found);
                        self.settle(&newly, &index, &mut found);
                    }
                } else if c.citer_is_cited
                    || cited.contains(&c.citer)
                    || cached_citers.contains_key(&c.citer)
                {
                    up.push((c.citer, c.cited));
                }
            }
            for w in &frontier {
                for c in cached_citers.get(w).into_iter().flatten() {
                    up.push(((*c).clone(), w.clone()));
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
                if !entry.absorb(&add) {
                    continue;
                }
                if cited.contains(&citer) {
                    let newly = entry.minus(&found);
                    self.settle(&newly, &index, &mut found);
                } else if queued.insert(citer.clone()) {
                    next.push(citer);
                }
            }
            frontier = next;
        }
        stats.walk_visited = above.len();
        stats.walk_scanned = scanned;
        Ok(Some(
            self.undecided
                .iter()
                .enumerate()
                .filter(|(i, _)| found.get(*i))
                .map(|(_, id)| id.clone())
                .collect(),
        ))
    }

    /// Mark the undecided events `newly` as in the chain, with the undecided events below them.
    fn settle(&self, newly: &Bits, index: &HashMap<&OwnedEventId, usize>, found: &mut Bits) {
        let starts: Vec<&OwnedEventId> = newly.ones().map(|i| &self.undecided[i]).collect();
        for id in self.links.reach(starts, true) {
            if let Some(&i) = index.get(&id) {
                found.set(i);
            }
        }
    }
}

/// `AC(U)` in full, the way it was always computed: the stored chain, with the cached links.
async fn full_chain<G: AuthGraph + ?Sized>(
    graph: &G,
    unconflicted: &HashSet<&OwnedEventId>,
    cached: &HashMap<&OwnedEventId, Pdu>,
) -> Result<HashSet<OwnedEventId>> {
    let mut reached: HashSet<OwnedEventId> = HashSet::new();
    let mut followed: HashSet<&OwnedEventId> = HashSet::new();
    let mut start: Vec<OwnedEventId> = Vec::new();
    for id in unconflicted {
        match cached.get(*id) {
            Some(p) => {
                followed.insert(id);
                start.extend(p.auth_events().iter().cloned());
                reached.extend(p.auth_events().iter().cloned());
            }
            None => start.push((*id).clone()),
        }
    }
    while !start.is_empty() {
        reached.extend(graph.chain(&start).await?);
        start.clear();
        // Events reached whose cached links lead further (an event not stored yet).
        for (id, p) in cached {
            if reached.contains(*id) && followed.insert(id) {
                for a in p.auth_events() {
                    if reached.insert(a.clone()) {
                        start.push(a.clone());
                    }
                }
            }
        }
    }
    Ok(reached)
}

/// `A_U` as far as it is known: the auth events of the unconflicted events the cache holds,
/// and, once read, those of the others.
#[derive(Debug, Default)]
struct Cited<'a> {
    cached: HashSet<&'a OwnedEventId>,
    stored: HashSet<OwnedEventId>,
}

impl Cited<'_> {
    fn contains(&self, id: &OwnedEventId) -> bool {
        self.cached.contains(id) || self.stored.contains(id)
    }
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

/// What resolving took, for the log and for tests.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ResolveStats {
    pub(crate) chains: ChainStats,
    /// Events read from the store.
    pub(crate) loaded: usize,
    /// How often the resolution ran again because it asked for an event not loaded yet.
    pub(crate) reruns: usize,
    /// Events the run that gave the answer asked for and did not find: ones that are not
    /// stored (auth events never obtained).
    pub(crate) unavailable: usize,
}

/// Resolve `maps`, room version 2 and later.
pub(crate) async fn resolve<G: AuthGraph + ?Sized>(
    graph: &G,
    room_id: &RoomId,
    rules: &RoomVersionRules,
    maps: &[StateMap<OwnedEventId>],
    cache: &dyn EventCache,
    limits: WalkLimits,
) -> Result<(StateMap<OwnedEventId>, ResolveStats)> {
    let chains = auth_chains(graph, maps, cache, limits).await?;
    let mut stats = ResolveStats {
        chains: chains.stats,
        ..ResolveStats::default()
    };

    // The full conflicted set lies in the conflicted events and the chains below them, and so
    // do the auth events of its events and the power levels events the ordering walks back
    // through from those. Room versions whose create event is not in auth chains still need
    // it: it names the creators, who outrank everyone when events are ordered.
    let mut wanted: Vec<OwnedEventId> = chains
        .conflicted
        .iter()
        .chain(&chains.below_conflicted)
        .cloned()
        .collect();
    if let Ok(create_id) = asaroton_core::pdu::create_event_id_for_room(room_id) {
        wanted.push(create_id);
    }
    stats.loaded += load(graph, cache, wanted).await?;

    // The iterative auth checks look up the state events each event of the full conflicted
    // set needs in the state built so far, which before room version 12 starts out as the
    // unconflicted state; and the ordering starts from its power levels event.
    let mut looked_up: Vec<OwnedEventId> = Vec::new();
    let power_levels = (StateEventType::RoomPowerLevels, String::new());
    for id in chains.conflicted.iter().chain(&chains.auth_difference) {
        let Some(p) = cache.cached(id) else { continue };
        let keys = ruma::state_res::auth_types_for_event(
            p.event_type(),
            p.sender(),
            p.state_key(),
            p.content(),
            &rules.authorization,
        )
        .unwrap_or_default();
        for m in maps {
            looked_up.extend(keys.iter().filter_map(|k| m.get(k)).cloned());
        }
    }
    looked_up.extend(maps.iter().filter_map(|m| m.get(&power_levels)).cloned());
    stats.loaded += load(graph, cache, looked_up).await?;

    // Events asked for that turned out not to be stored (an auth event never obtained).
    let mut absent: HashSet<OwnedEventId> = HashSet::new();
    loop {
        let (result, missed) = {
            let missed = parking_lot::Mutex::new(HashSet::new());
            let fetch = |id: &EventId| {
                let p = cache.cached(id);
                if p.is_none() {
                    missed.lock().insert(id.to_owned());
                }
                p
            };
            let result = state::resolve(rules, maps, chains.per_map.clone(), fetch, |conflicted| {
                Some(conflicted_state_subgraph(&fetch, conflicted))
            });
            (result, missed.into_inner())
        };
        stats.unavailable = missed.len();
        let missed: Vec<OwnedEventId> = missed
            .into_iter()
            .filter(|id| !absent.contains(id))
            .collect();
        if missed.is_empty() {
            return Ok((result?, stats));
        }
        stats.loaded += load(graph, cache, missed.iter().cloned()).await?;
        let (now_held, not_stored): (Vec<OwnedEventId>, Vec<OwnedEventId>) =
            missed.into_iter().partition(|id| cache.holds(id));
        absent.extend(not_stored);
        if now_held.is_empty() {
            return Ok((result?, stats));
        }
        tracing::debug!(
            count = now_held.len(),
            "state resolution asked for events that were not loaded; resolving again"
        );
        stats.reruns += 1;
    }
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

/// Room v12: events reachable from the conflicted state set via `auth_events` /
/// `prev_events` that are themselves part of the conflicted set, plus the set itself.
fn conflicted_state_subgraph(
    fetch: &impl Fn(&EventId) -> Option<Pdu>,
    conflicted: &StateMap<Vec<OwnedEventId>>,
) -> EventIdSet<OwnedEventId> {
    let mut set: EventIdSet<OwnedEventId> = EventIdSet::new();
    let members: HashSet<OwnedEventId> = conflicted.values().flatten().cloned().collect();
    let mut stack: Vec<OwnedEventId> = members.iter().cloned().collect();
    while let Some(id) = stack.pop() {
        if !set.insert(id.clone()) {
            continue;
        }
        if let Some(p) = fetch(&id) {
            for next in p.auth_events().iter().chain(p.prev_events()) {
                if members.contains(next) && !set.contains(next) {
                    stack.push(next.clone());
                }
            }
        }
    }
    set
}

#[cfg(test)]
mod tests;
