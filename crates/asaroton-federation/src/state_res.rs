//! State resolution over the stored auth graph, reading only the part the result depends on.
//!
//! State resolution (v2) is given the auth chain of every state map, and uses them for one
//! thing only: the *auth difference*, the events in some of those chains but not in all. The
//! full chain of a state map is most of a large room (every member's membership history),
//! while the difference lies in a small part of it.
//!
//! The chain of a map is what this server has always given resolution, and must keep giving
//! it, since other servers' resolutions agree with it (Complement's MSC4297 test): the events
//! reached from the map's events over stored auth links (`event_auth`), and the auth events
//! the cache knows for the map's events, but not what lies below those. For a stored event
//! these are among its stored links anyway; for the event being processed, which is not
//! stored yet, they are its only ones. (The spec's auth chain of such an event would also
//! hold the chains of its auth events; see `docs/spec-coverage.md`.) With
//!
//! * `U` the events in every map (the values of the unconflicted state map),
//! * `D_i` the other events of map `i`,
//! * `S(X)` the events reached from `X` over one stored link or more, and `A(X)` the auth
//!   events the cache knows for the events of `X`,
//!
//! the chain of map `i` is `K ∪ V_i`, with `K = S(U) ∪ A(U)` and `V_i = S(D_i) ∪ A(D_i)`.
//! Let `C = ∪ V_i` and `R = C ∩ K`. Outside `C` an event is in a chain only through `K`, so
//! in all of them or in none: never in the difference. Inside `C` an event is in chain `i`
//! exactly when it is in `V_i` or in `R`. So the chains `V_i ∪ R` put every event of `C` in
//! the same chains as the full ones do, and no other event in any: the difference is the
//! same set, and state resolution, which uses the chains for nothing else, gives the same
//! state.
//!
//! An event in every `V_i` is in every chain whether in `R` or not, so `R` is worked out only
//! for the rest of `C` (called *open* below), which in a fork is a handful of events: the
//! ones replaced on one branch, and what is new on one. An open event is in `A(U)` when the
//! cache says so. It is in `S(U)` exactly when some event that an event of `U` cites over a
//! stored link (`A_U`) is it or reaches it over stored links. A walk goes upwards from the
//! open events, to the events citing them over stored links: an event cited by an event of
//! `U` is in `A_U`, and puts the events it lies above in `S(U)`; those the walk runs out
//! without reaching from there are not. Only an event cited itself can lie between `A_U` and
//! the open event on a path, so the walk does not go on from the many events that cite but
//! are never cited (messages). The cache knows `A_U` for the unconflicted events it holds,
//! which saves steps; an event of `U` whose cached auth events a decision rests on is
//! checked to be stored (else they are no stored links), and the walk done again without it
//! if not. An event with more citers than the walk may read (one that every message cites)
//! is looked up in `A_U` read in full instead. Should the walk still grow too large (a fork
//! resolved deep in the past, where everything since cites the events in question), `K` is
//! read in full, as before. The answer is exact either way.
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
    /// [`EventStore::have_events`]: which of `ids` are stored.
    async fn stored(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>>;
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
    async fn stored(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>> {
        self.have_events(ids).await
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
    /// Of those, the ones the walk had to go up from: neither cited by an unconflicted event
    /// the cache holds nor below such an event in `C`.
    pub(crate) walked_for: usize,
    /// Events the walk visited, and auth links it looked at.
    pub(crate) walk_visited: usize,
    pub(crate) walk_scanned: usize,
    /// Whether the walk read the auth events of the unconflicted events the cache does not
    /// hold (it needs them only to settle a much-cited event).
    pub(crate) read_unconflicted_links: bool,
    /// Whether the walk gave up and the unconflicted state's full chain was read.
    pub(crate) full_chain: bool,
    /// Unconflicted events whose cached auth events a decision rested on and which turned
    /// out not to be stored (each makes the walk run again without them).
    pub(crate) unstored_witnesses: usize,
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

    // The auth events the cache knows for events of the maps. Only directly: they are part
    // of a map's chain, but the chain does not go on from them (for a stored event they are
    // its stored links anyway; for the event being processed they are all there is).
    let cached: HashMap<&OwnedEventId, Pdu> = maps
        .iter()
        .flat_map(|m| m.values())
        .filter_map(|id| cache.cached(id).map(|p| (id, p)))
        .collect();
    let cached_links = |id: &OwnedEventId| cached.get(id).map(Pdu::auth_events);

    // V_i: the stored chain of D_i, and the cached auth events of its events.
    let mut links = Links::default();
    let start: Vec<OwnedEventId> = conflicted.iter().cloned().collect();
    for (from, to) in graph.subgraph(&start).await? {
        links.add(from, to);
    }
    let below: Vec<HashSet<OwnedEventId>> = differing
        .iter()
        .map(|d| {
            let mut v = links.reach(d, false);
            for id in d {
                v.extend(cached_links(id).into_iter().flatten().cloned());
            }
            v
        })
        .collect();
    let below_conflicted: HashSet<OwnedEventId> = below.iter().flatten().cloned().collect();
    let open: HashSet<OwnedEventId> = below_conflicted
        .iter()
        .filter(|id| !below.iter().all(|b| b.contains(*id)))
        .cloned()
        .collect();
    stats.below_conflicted = below_conflicted.len();
    stats.open = open.len();

    // R, for the open events: those in K, the unconflicted part of every chain.
    let mut in_unconflicted_chain: HashSet<OwnedEventId> = HashSet::new();
    if !open.is_empty() {
        let open: Vec<OwnedEventId> = open.iter().cloned().collect();
        let mut uncached: Vec<OwnedEventId> = Vec::new();
        let mut direct: HashSet<&OwnedEventId> = HashSet::new();
        for id in &unconflicted {
            match cached_links(id) {
                Some(auth) => direct.extend(auth),
                None => uncached.push((*id).clone()),
            }
        }
        // Cached auth events stand for stored links only when the event citing them is
        // stored, which is checked for the ones a decision rests on; one that is not is left
        // out and the walk done again.
        let mut not_stored: HashSet<OwnedEventId> = HashSet::new();
        loop {
            let mut evidence: HashMap<&OwnedEventId, &OwnedEventId> = HashMap::new();
            for id in &unconflicted {
                if not_stored.contains(*id) {
                    continue;
                }
                for a in cached_links(id).into_iter().flatten() {
                    evidence.entry(a).or_insert(*id);
                }
            }
            let walk = Walk {
                undecided: &open,
                unconflicted: &unconflicted,
                uncached: &uncached,
                direct: &direct,
                evidence: &evidence,
                links: &links,
                limits,
            };
            let Some((found, witnesses)) = walk.run(graph, &mut stats).await? else {
                stats.full_chain = true;
                let full = full_chain(graph, &unconflicted, &cached).await?;
                in_unconflicted_chain = open.into_iter().filter(|id| full.contains(id)).collect();
                break;
            };
            if witnesses.is_empty() {
                in_unconflicted_chain = found;
                break;
            }
            let asked: Vec<OwnedEventId> = witnesses.into_iter().collect();
            let stored: HashSet<OwnedEventId> = graph.stored(&asked).await?.into_iter().collect();
            let missing: Vec<OwnedEventId> =
                asked.into_iter().filter(|w| !stored.contains(w)).collect();
            if missing.is_empty() {
                in_unconflicted_chain = found;
                break;
            }
            stats.unstored_witnesses += missing.len();
            not_stored.extend(missing);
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

/// The walk up from the open events, which decides which of them are in `K`.
struct Walk<'a> {
    undecided: &'a [OwnedEventId],
    /// `U`.
    unconflicted: &'a HashSet<&'a OwnedEventId>,
    /// The events of `U` the cache does not hold, whose stored links are read only when
    /// needed.
    uncached: &'a [OwnedEventId],
    /// The cached auth events of the events of `U` the cache holds: in `K` themselves.
    direct: &'a HashSet<&'a OwnedEventId>,
    /// The same, each with an event of `U` citing it, standing for a stored link of that
    /// event (so also putting what lies below in `K`) once it is known to be stored.
    evidence: &'a HashMap<&'a OwnedEventId, &'a OwnedEventId>,
    /// The stored links below the conflicted events.
    links: &'a Links,
    limits: WalkLimits,
}

impl Walk<'_> {
    /// The undecided events in `K`, with the events of `U` that decision takes to be stored
    /// (their cached auth events stood for stored links); `None` when finding out would go
    /// past the limits.
    ///
    /// An undecided event is in `K` when an unconflicted event the cache holds cites it, or
    /// when it lies below, over stored links, an event that an unconflicted event cites
    /// over a stored link (`A_U`). Every visited event carries the set of undecided events it
    /// lies above (it reaches them over stored links, or is one). The walk goes from events
    /// to the events citing them over stored links, one step for all at a time. An event in
    /// `A_U` (known from the cache, or an event of `U` turns up among its citers) puts every
    /// undecided event it lies above in `K`, and so is everything below those in `C`. When
    /// no event is left to walk from, the undecided events not found are not in `K`.
    ///
    /// The citers of an event are all read before it is judged by them. When there are more
    /// than the limit allows (an event every message cites), the stored links of the
    /// unconflicted events the cache does not hold are read, which settles such an event if
    /// it is in `A_U` (as the much-cited ones usually are); otherwise the walk gives up.
    async fn run<G: AuthGraph + ?Sized>(
        &self,
        graph: &G,
        stats: &mut ChainStats,
    ) -> Result<Option<(HashSet<OwnedEventId>, HashSet<OwnedEventId>)>> {
        let k = self.undecided.len();
        let index: HashMap<&OwnedEventId, usize> = self
            .undecided
            .iter()
            .enumerate()
            .map(|(i, id)| (id, i))
            .collect();
        let mut found = Bits::new(k);
        let mut witnesses: HashSet<OwnedEventId> = HashSet::new();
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
        let mut all_cited_read = self.uncached.is_empty();
        let mut frontier: Vec<OwnedEventId> = self.undecided.to_vec();
        let mut scanned = 0usize;
        let mut steps = 0usize;
        loop {
            for id in &frontier {
                self.settle_if_cited(
                    id,
                    &above,
                    &stored_cited,
                    &index,
                    &mut found,
                    &mut witnesses,
                );
            }
            frontier.retain(|id| above.get(id).is_some_and(|b| !b.minus(&found).is_empty()));
            if steps == 0 {
                stats.walked_for = frontier.len();
            }
            if frontier.is_empty() {
                break;
            }
            steps += 1;
            if above.len() > self.limits.visited || steps > self.limits.steps {
                stats.walk_visited = above.len();
                stats.walk_scanned = scanned;
                return Ok(None);
            }
            let remaining = self.limits.scanned.saturating_sub(scanned);
            let answer = graph.citers(&frontier, remaining + 1).await?;
            if answer.len() > remaining {
                if all_cited_read {
                    stats.walk_visited = above.len();
                    stats.walk_scanned = scanned + answer.len();
                    return Ok(None);
                }
                stored_cited.extend(graph.cited_by(self.uncached).await?);
                all_cited_read = true;
                stats.read_unconflicted_links = true;
                continue;
            }
            scanned += answer.len();
            // Only an event cited itself (over a stored link) can lie inside a path.
            let mut up: Vec<Link> = Vec::new();
            for c in answer {
                if self.unconflicted.contains(&&c.citer) {
                    // A stored link from U: the cited event is in A_U.
                    if let Some(bits) = above.get(&c.cited) {
                        self.settle(bits, &index, &mut found);
                    }
                } else if c.citer_is_cited {
                    up.push((c.citer, c.cited));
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
                self.settle_if_cited(
                    id,
                    &above,
                    &stored_cited,
                    &index,
                    &mut found,
                    &mut witnesses,
                );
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
        Ok(Some((found, witnesses)))
    }

    /// Settle what `id` lies above if it is known to be in `A_U`: read from the store, or
    /// from the cache (then the citing event is noted, to be checked for being stored).
    fn settle_if_cited(
        &self,
        id: &OwnedEventId,
        above: &HashMap<OwnedEventId, Bits>,
        stored_cited: &HashSet<OwnedEventId>,
        index: &HashMap<&OwnedEventId, usize>,
        found: &mut Bits,
        witnesses: &mut HashSet<OwnedEventId>,
    ) {
        let witness = if stored_cited.contains(id) {
            None
        } else if let Some(w) = self.evidence.get(id) {
            Some(*w)
        } else {
            return;
        };
        let Some(bits) = above.get(id) else { return };
        if self.settle(bits, index, found)
            && let Some(w) = witness
        {
            witnesses.insert(w.clone());
        }
    }

    /// Mark the undecided events `lying_below` an event in `A_U` as in `K`, with the
    /// undecided events below them; whether any was not marked before.
    fn settle(
        &self,
        lying_below: &Bits,
        index: &HashMap<&OwnedEventId, usize>,
        found: &mut Bits,
    ) -> bool {
        let starts: Vec<&OwnedEventId> = lying_below.ones().map(|i| &self.undecided[i]).collect();
        let mut marked = false;
        for id in self.links.reach(starts, true) {
            if let Some(&i) = index.get(&id)
                && !found.get(i)
            {
                found.set(i);
                marked = true;
            }
        }
        marked
    }
}

/// `K` in full, the way it was always computed: the stored chain of the unconflicted
/// events, and the auth events the cache knows for them.
async fn full_chain<G: AuthGraph + ?Sized>(
    graph: &G,
    unconflicted: &HashSet<&OwnedEventId>,
    cached: &HashMap<&OwnedEventId, Pdu>,
) -> Result<HashSet<OwnedEventId>> {
    let ids: Vec<OwnedEventId> = unconflicted.iter().map(|id| (*id).clone()).collect();
    let mut reached: HashSet<OwnedEventId> = graph.chain(&ids).await?.into_iter().collect();
    for id in unconflicted {
        if let Some(p) = cached.get(*id) {
            reached.extend(p.auth_events().iter().cloned());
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
    // do (but for the case below) the auth events of its events and the power levels events
    // the ordering walks back through from those. Room versions whose create event is not in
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
    stats.loaded += load(graph, cache, wanted).await?;
    // The auth events of the full conflicted set's events, which its sorting and auth checks
    // read: mostly in the chains already, but not those of the cached auth events of an event
    // not stored yet.
    let cited: Vec<OwnedEventId> = chains
        .conflicted
        .iter()
        .chain(&chains.auth_difference)
        .filter_map(|id| cache.cached(id))
        .flat_map(|p| p.auth_events().to_vec())
        .collect();
    stats.loaded += load(graph, cache, cited).await?;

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
