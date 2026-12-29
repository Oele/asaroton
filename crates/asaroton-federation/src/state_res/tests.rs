//! Differential tests: the chains [`auth_chains`] works out give the same auth difference, and
//! state resolution the same state, as the full auth chains the spec defines, over many
//! generated rooms with forks. Those are computed here directly: for each map, everything
//! reached from its events over auth events, of stored events and of the map events not stored
//! (which the cache knows) alike. And tests of the conflicted state subgraph against its
//! definition.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use asaroton_core::{Pdu, SigningKey, auth, builder::PduBuilder, room_version, state};
use asaroton_store::{AuthCiter, EventState, PersistEvent, PostgresStore, RoomInfo, RoomStore};
use async_trait::async_trait;
use dashmap::DashMap;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::IndexedRandom};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId, RoomVersionId, UInt,
    UserId,
    events::{StateEventType, TimelineEventType},
    room_version_rules::RoomVersionRules,
    server_name,
    state_res::{StateMap, utils::event_id_set::EventIdSet},
};
use serde_json::{Value, json};

use super::{
    AuthGraph, Link, Loaded, Pinned, Shared, WalkLimits, auth_chains, conflicted_state_subgraph,
    resolve,
};
use crate::{around::Place, event_cache::EventCache};

// ---------------------------------------------------------------- an auth graph in memory

/// The auth graph as the store holds it: links only for stored events.
#[derive(Debug, Default)]
struct MemGraph {
    links: HashMap<OwnedEventId, Vec<OwnedEventId>>,
    citers: HashMap<OwnedEventId, Vec<OwnedEventId>>,
    events: HashMap<OwnedEventId, Pdu>,
}

impl MemGraph {
    fn store(&mut self, pdu: Pdu) {
        let id = pdu.event_id().to_owned();
        for a in pdu.auth_events() {
            self.links.entry(id.clone()).or_default().push(a.clone());
            self.citers.entry(a.clone()).or_default().push(id.clone());
        }
        self.events.insert(id, pdu);
    }

    fn reach(&self, starts: &[OwnedEventId]) -> HashSet<OwnedEventId> {
        let mut seen = HashSet::new();
        let mut stack: Vec<&OwnedEventId> = starts.iter().collect();
        while let Some(id) = stack.pop() {
            for a in self.links.get(id).into_iter().flatten() {
                if seen.insert(a.clone()) {
                    stack.push(a);
                }
            }
        }
        seen
    }
}

#[async_trait]
impl AuthGraph for MemGraph {
    async fn subgraph(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Link>> {
        let mut nodes = self.reach(ids);
        nodes.extend(ids.iter().cloned());
        Ok(nodes
            .iter()
            .flat_map(|n| {
                self.links
                    .get(n)
                    .into_iter()
                    .flatten()
                    .map(move |a| (n.clone(), a.clone()))
            })
            .collect())
    }
    async fn cited_by(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>> {
        Ok(ids
            .iter()
            .flat_map(|id| self.links.get(id).into_iter().flatten().cloned())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect())
    }
    async fn citers(
        &self,
        ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> asaroton_store::Result<Vec<AuthCiter>> {
        let ids: HashSet<&OwnedEventId> = ids.iter().collect();
        Ok(ids
            .into_iter()
            .flat_map(|id| {
                self.citers
                    .get(id)
                    .into_iter()
                    .flatten()
                    .map(|citer| AuthCiter {
                        citer: citer.clone(),
                        cited: id.clone(),
                        citer_is_cited: self.citers.contains_key(citer),
                    })
            })
            .take(scan_limit)
            .collect())
    }
    async fn chain(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<OwnedEventId>> {
        Ok(self.reach(ids).into_iter().collect())
    }
    async fn events(&self, ids: &[OwnedEventId]) -> asaroton_store::Result<Vec<Pdu>> {
        Ok(ids
            .iter()
            .collect::<HashSet<_>>()
            .into_iter()
            .filter_map(|id| self.events.get(id).cloned())
            .collect())
    }
}

// ---------------------------------------------------------------- generated rooms

/// One line of a room's history: its state, and the event to continue from.
#[derive(Clone, Debug)]
struct Branch {
    state: HashMap<(StateEventType, String), Pdu>,
    ids: StateMap<OwnedEventId>,
    tip: Vec<OwnedEventId>,
    depth: u32,
}

/// A room built event by event, with every event checked against the state of its own
/// branch (an event that fails is left out, as a server would reject it).
struct History {
    rules: RoomVersionRules,
    version: RoomVersionId,
    key: SigningKey,
    room_id: Option<OwnedRoomId>,
    admin: OwnedUserId,
    users: Vec<OwnedUserId>,
    /// Every event, in the order made.
    order: Vec<Pdu>,
    ts: u64,
    rng: StdRng,
}

fn content_of(p: &Pdu) -> Value {
    serde_json::from_str(p.content().get()).unwrap_or(Value::Null)
}

fn member_key(u: &UserId) -> (StateEventType, String) {
    (StateEventType::RoomMember, u.to_string())
}

fn pl_key() -> (StateEventType, String) {
    (StateEventType::RoomPowerLevels, String::new())
}

impl History {
    fn new(seed: u64, version: RoomVersionId, users: usize) -> (History, Branch) {
        let mut rng = StdRng::seed_from_u64(seed);
        let rules = room_version::rules(&version).unwrap();
        let room_id = (rules.room_id_format == ruma::room_version_rules::RoomIdFormatVersion::V1)
            .then(|| {
                OwnedRoomId::try_from(format!("!r{}:example.org", rng.random::<u64>())).unwrap()
            });
        let admin: OwnedUserId = "@admin:example.org".try_into().unwrap();
        let users = (0..users)
            .map(|i| OwnedUserId::try_from(format!("@u{i}:example.org")).unwrap())
            .collect();
        let mut room = History {
            rules,
            version,
            key: SigningKey::generate("k1").unwrap(),
            room_id,
            admin,
            users,
            order: Vec::new(),
            ts: 1_700_000_000_000 + seed * 1000,
            rng,
        };
        let mut b = Branch {
            state: HashMap::new(),
            ids: StateMap::new(),
            tip: Vec::new(),
            depth: 0,
        };
        let admin = room.admin.clone();
        let mut create = json!({ "room_version": room.version.as_str() });
        if !room.rules.authorization.use_room_create_sender {
            create["creator"] = json!(admin);
        }
        let c = room
            .send(
                &mut b,
                &admin,
                TimelineEventType::RoomCreate,
                Some(""),
                create,
            )
            .unwrap();
        room.room_id = Some(c.room_id().to_owned());
        room.send(
            &mut b,
            &admin,
            TimelineEventType::RoomMember,
            Some(admin.as_str()),
            json!({ "membership": "join" }),
        )
        .unwrap();
        let mut pl = json!({
            "users_default": 0, "state_default": 50, "events_default": 0,
            "invite": 0, "kick": 50, "ban": 50, "redact": 50, "users": {}
        });
        if !room.rules.authorization.explicitly_privilege_room_creators {
            pl["users"][admin.as_str()] = json!(100);
        }
        room.send(
            &mut b,
            &admin,
            TimelineEventType::RoomPowerLevels,
            Some(""),
            pl,
        )
        .unwrap();
        room.send(
            &mut b,
            &admin,
            TimelineEventType::RoomJoinRules,
            Some(""),
            json!({ "join_rule": "public" }),
        )
        .unwrap();
        (room, b)
    }

    /// Build an event on `b`; `None` when the auth rules refuse it there.
    fn send(
        &mut self,
        b: &mut Branch,
        sender: &UserId,
        ty: TimelineEventType,
        state_key: Option<&str>,
        content: Value,
    ) -> Option<Pdu> {
        let obj = asaroton_core::canonical::from_json_value(content).ok()?;
        let raw =
            serde_json::value::RawValue::from_string(asaroton_core::canonical::to_string(&obj))
                .ok()?;
        let auth_ids =
            auth::select_auth_events(&ty, sender, state_key, &raw, &b.ids, &self.rules).ok()?;
        // Sometimes the same millisecond, so that ties are broken by event ID.
        self.ts += self.rng.random_range(0..1500);
        let mut builder = PduBuilder::new(sender.to_owned(), ty)
            .content_object(obj)
            .depth(UInt::from(b.depth + 1))
            .prev_events(b.tip.clone())
            .auth_events(auth_ids)
            .origin_server_ts(MilliSecondsSinceUnixEpoch(UInt::new(self.ts)?));
        if let Some(k) = state_key {
            builder = builder.state_key(k);
        }
        let is_create = b.tip.is_empty();
        if let Some(room_id) = &self.room_id
            && !(is_create && self.room_id_is_create_hash())
        {
            builder = builder.room_id(room_id.clone());
        }
        let pdu = builder
            .build(&self.rules, &self.key, server_name!("example.org"))
            .ok()?;
        auth::check_against_state(&pdu, &self.rules, &b.state).ok()?;
        if let Some((ty, key)) = pdu.state_tuple() {
            b.state.insert((ty.clone(), key.to_owned()), pdu.clone());
            b.ids
                .insert((ty, key.to_owned()), pdu.event_id().to_owned());
        }
        b.tip = vec![pdu.event_id().to_owned()];
        b.depth += 1;
        self.order.push(pdu.clone());
        Some(pdu)
    }

    fn room_id_is_create_hash(&self) -> bool {
        self.rules.room_id_format == ruma::room_version_rules::RoomIdFormatVersion::V2
    }

    fn membership(b: &Branch, u: &UserId) -> Option<String> {
        b.state
            .get(&member_key(u))
            .and_then(|p| content_of(p)["membership"].as_str().map(str::to_owned))
    }

    fn level(&self, b: &Branch, u: &UserId) -> i64 {
        if self.rules.authorization.explicitly_privilege_room_creators && *u == self.admin {
            return i64::MAX;
        }
        let pl = b.state.get(&pl_key()).map(content_of).unwrap_or_default();
        pl["users"][u.as_str()]
            .as_i64()
            .unwrap_or_else(|| pl["users_default"].as_i64().unwrap_or(0))
    }

    fn joined(b: &Branch, among: &[OwnedUserId]) -> Vec<OwnedUserId> {
        among
            .iter()
            .filter(|u| Self::membership(b, u).as_deref() == Some("join"))
            .cloned()
            .collect()
    }

    fn everyone(&self) -> Vec<OwnedUserId> {
        let mut all = self.users.clone();
        all.push(self.admin.clone());
        all
    }

    /// A moderator or the admin, joined on `b`.
    fn moderator(&mut self, b: &Branch) -> Option<OwnedUserId> {
        let mods: Vec<OwnedUserId> = Self::joined(b, &self.everyone())
            .into_iter()
            .filter(|u| self.level(b, u) >= 50)
            .collect();
        mods.choose(&mut self.rng).cloned()
    }

    /// One random thing happening on `b`; whether an event came of it.
    fn act(&mut self, b: &mut Branch) -> Option<Pdu> {
        let users = self.users.clone();
        let roll = self.rng.random_range(0..100);
        let user = users.choose(&mut self.rng)?.clone();
        let membership = Self::membership(b, &user);
        let member = TimelineEventType::RoomMember;
        match roll {
            0..28 => {
                // Join, through an invitation when the room is invite-only.
                let invite_only = b
                    .state
                    .get(&(StateEventType::RoomJoinRules, String::new()))
                    .is_some_and(|p| content_of(p)["join_rule"] == "invite");
                if membership.as_deref() == Some("join") || membership.as_deref() == Some("ban") {
                    return None;
                }
                if invite_only && membership.as_deref() != Some("invite") {
                    let inviter = Self::joined(b, &self.everyone())
                        .choose(&mut self.rng)?
                        .clone();
                    self.send(
                        b,
                        &inviter,
                        member.clone(),
                        Some(user.as_str()),
                        json!({ "membership": "invite" }),
                    )?;
                }
                self.send(
                    b,
                    &user,
                    member,
                    Some(user.as_str()),
                    json!({ "membership": "join", "displayname": format!("{user} {}", self.ts) }),
                )
            }
            28..38 => self.send(
                b,
                &user,
                member,
                Some(user.as_str()),
                json!({ "membership": "leave" }),
            ),
            38..46 => {
                let m = self.moderator(b)?;
                self.send(
                    b,
                    &m,
                    member,
                    Some(user.as_str()),
                    json!({ "membership": "leave", "reason": "kick" }),
                )
            }
            46..51 => {
                let m = self.moderator(b)?;
                self.send(
                    b,
                    &m,
                    member,
                    Some(user.as_str()),
                    json!({ "membership": "ban" }),
                )
            }
            51..55 => {
                if membership.as_deref() != Some("ban") {
                    return None;
                }
                let m = self.moderator(b)?;
                self.send(
                    b,
                    &m,
                    member,
                    Some(user.as_str()),
                    json!({ "membership": "leave" }),
                )
            }
            55..65 => {
                // Power levels: by the admin mostly, sometimes by a moderator (who may only
                // change what is below them, so is refused at times).
                let sender = if self.rng.random_bool(0.7) {
                    self.admin.clone()
                } else {
                    self.moderator(b)?
                };
                let mut pl = b.state.get(&pl_key()).map(content_of).unwrap_or_default();
                if self.rng.random_bool(0.8) {
                    let level = *[0, 0, 25, 50, 50, 75, 100].choose(&mut self.rng)?;
                    if level == 0 && self.rng.random_bool(0.5) {
                        if let Some(users) = pl["users"].as_object_mut() {
                            users.remove(user.as_str());
                        }
                    } else {
                        pl["users"][user.as_str()] = json!(level);
                    }
                } else {
                    let field = *["kick", "ban", "invite", "state_default", "events_default"]
                        .choose(&mut self.rng)?;
                    pl[field] = json!(*[0, 25, 50, 75].choose(&mut self.rng)?);
                }
                self.send(b, &sender, TimelineEventType::RoomPowerLevels, Some(""), pl)
            }
            65..69 => {
                let rule = if self.rng.random_bool(0.5) {
                    "public"
                } else {
                    "invite"
                };
                let sender = self.moderator(b)?;
                self.send(
                    b,
                    &sender,
                    TimelineEventType::RoomJoinRules,
                    Some(""),
                    json!({ "join_rule": rule }),
                )
            }
            69..77 => self.send(
                b,
                &user,
                member,
                Some(user.as_str()),
                json!({ "membership": "join", "displayname": format!("{user} at {}", self.ts) }),
            ),
            77..83 => {
                let sender = Self::joined(b, &self.everyone())
                    .choose(&mut self.rng)?
                    .clone();
                let ts = self.ts;
                self.send(
                    b,
                    &sender,
                    TimelineEventType::RoomTopic,
                    Some(""),
                    json!({ "topic": format!("topic {ts}") }),
                )
            }
            83..89 => {
                let inviter = Self::joined(b, &self.everyone())
                    .choose(&mut self.rng)?
                    .clone();
                self.send(
                    b,
                    &inviter,
                    member,
                    Some(user.as_str()),
                    json!({ "membership": "invite" }),
                )
            }
            _ => {
                let sender = Self::joined(b, &self.everyone())
                    .choose(&mut self.rng)?
                    .clone();
                self.send(
                    b,
                    &sender,
                    TimelineEventType::RoomMessage,
                    None,
                    json!({ "msgtype": "m.text", "body": "hi" }),
                )
            }
        }
    }
}

/// A generated fork, as resolution meets it.
struct Case {
    rules: RoomVersionRules,
    room_id: OwnedRoomId,
    version: RoomVersionId,
    maps: Vec<StateMap<OwnedEventId>>,
    /// Stored events, in order, with the rejection some of them were stored with.
    stored: Vec<Pdu>,
    /// Events of the maps that are cached and not stored: the event being processed (in the
    /// first map), and at times other events of the maps, which no server has but which test
    /// the cached links in every position (cited by stored events, or in every map).
    unstored: Vec<Pdu>,
    /// What can be fetched at all: stored and unstored. Missing events are neither.
    known: HashMap<OwnedEventId, Pdu>,
    missing: usize,
}

fn generate(seed: u64) -> Case {
    let mut rng = StdRng::seed_from_u64(seed ^ 0x5eed);
    let version = [
        RoomVersionId::V6,
        RoomVersionId::V10,
        RoomVersionId::V11,
        RoomVersionId::V12,
    ]
    .choose(&mut rng)
    .unwrap()
    .clone();
    let users = rng.random_range(4..24);
    let (mut room, mut base) = History::new(seed, version.clone(), users);

    // A shared history, with points to fork from.
    let mut points = vec![base.clone()];
    for _ in 0..rng.random_range(3..70) {
        room.act(&mut base);
        if rng.random_bool(0.25) {
            points.push(base.clone());
        }
    }
    // Changes just before the newest point, which the events of the branches do not see
    // and the iterative auth checks of older events do.
    if rng.random_bool(0.3) {
        let admin = room.admin.clone();
        room.send(
            &mut base,
            &admin,
            TimelineEventType::RoomJoinRules,
            Some(""),
            json!({ "join_rule": "invite" }),
        );
    }
    if rng.random_bool(0.3) {
        for _ in 0..30 {
            let made = room.act(&mut base);
            if made.is_some_and(|p| *p.event_type() == TimelineEventType::RoomPowerLevels) {
                break;
            }
        }
    }
    points.push(base.clone());

    // Branches, from those points or from each other (forks of forks), each going its own way.
    let mut branches: Vec<Branch> = Vec::new();
    let count = *[2, 2, 2, 3, 3, 4].choose(&mut rng).unwrap();
    while branches.len() < count {
        let from = if !branches.is_empty() && rng.random_bool(0.3) {
            branches.choose(&mut rng).unwrap().clone()
        } else {
            points.choose(&mut rng).unwrap().clone()
        };
        let mut b = from;
        for _ in 0..rng.random_range(0..14) {
            room.act(&mut b);
        }
        branches.push(b);
    }

    // The event being processed, at the head of the first branch, is not stored yet.
    let mut unstored: Vec<Pdu> = Vec::new();
    if rng.random_bool(0.35) {
        unstored.extend((0..40).find_map(|_| room.act(&mut branches[0]).filter(Pdu::is_state)));
    }
    let maps: Vec<StateMap<OwnedEventId>> = branches.iter().map(|b| b.ids.clone()).collect();
    if rng.random_bool(0.15) {
        let in_some: Vec<&OwnedEventId> = maps
            .iter()
            .flat_map(|m| m.values())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        for _ in 0..rng.random_range(1..3) {
            let id = *in_some.choose(&mut rng).unwrap();
            let p = room.order.iter().find(|p| p.event_id() == id).unwrap();
            if !p.is_create() && !unstored.iter().any(|u| u.event_id() == id) {
                unstored.push(p.clone());
            }
        }
    }

    // Some events are missing (an auth event never obtained), some stored as rejected.
    let in_maps: HashSet<&OwnedEventId> = maps.iter().flat_map(|m| m.values()).collect();
    let mut missing_ids: HashSet<OwnedEventId> = HashSet::new();
    let mut rejected_ids: HashSet<OwnedEventId> = HashSet::new();
    let others: Vec<&Pdu> = room
        .order
        .iter()
        .filter(|p| !p.is_create() && !in_maps.contains(&p.event_id().to_owned()))
        .collect();
    if rng.random_bool(0.2) {
        for _ in 0..rng.random_range(1..4) {
            if let Some(p) = others.choose(&mut rng) {
                missing_ids.insert(p.event_id().to_owned());
            }
        }
    }
    if rng.random_bool(0.2) {
        for _ in 0..rng.random_range(1..3) {
            if let Some(p) = others.choose(&mut rng) {
                rejected_ids.insert(p.event_id().to_owned());
            }
        }
    }
    let unstored_ids: HashSet<OwnedEventId> =
        unstored.iter().map(|p| p.event_id().to_owned()).collect();
    let mut stored = Vec::new();
    let mut known = HashMap::new();
    for p in &room.order {
        let id = p.event_id().to_owned();
        if missing_ids.contains(&id) {
            continue;
        }
        let p = p.with_rejected(rejected_ids.contains(&id));
        known.insert(id.clone(), p.clone());
        if !unstored_ids.contains(&id) {
            stored.push(p);
        }
    }
    Case {
        rules: room.rules.clone(),
        room_id: room.room_id.clone().unwrap(),
        version,
        maps,
        stored,
        unstored,
        known,
        missing: missing_ids.len(),
    }
}

impl Case {
    /// The auth chain of each map as the spec defines it: everything reached from the map's
    /// events over auth events, of every event known (stored, or not stored and cached).
    fn full_chains(&self) -> Vec<HashSet<OwnedEventId>> {
        self.maps
            .iter()
            .map(|m| {
                let mut seen = HashSet::new();
                let mut stack: Vec<&OwnedEventId> = m.values().collect();
                while let Some(id) = stack.pop() {
                    for a in self
                        .known
                        .get(id)
                        .map(Pdu::auth_events)
                        .into_iter()
                        .flatten()
                    {
                        if seen.insert(a.clone()) {
                            stack.push(a);
                        }
                    }
                }
                seen
            })
            .collect()
    }

    /// The auth chain of each map the way resolution computed it before tracker #129:
    /// everything reached over the auth events of stored events, and the auth events of the
    /// map's events not stored, but not what lies below those.
    fn old_chains(&self) -> Vec<HashSet<OwnedEventId>> {
        let stored: HashMap<OwnedEventId, &Pdu> = self
            .stored
            .iter()
            .map(|p| (p.event_id().to_owned(), p))
            .collect();
        self.maps
            .iter()
            .map(|m| {
                let mut seen = HashSet::new();
                let mut stack: Vec<&OwnedEventId> = m.values().collect();
                while let Some(id) = stack.pop() {
                    for a in stored
                        .get(id)
                        .map(|p| p.auth_events())
                        .into_iter()
                        .flatten()
                    {
                        if seen.insert(a.clone()) {
                            stack.push(a);
                        }
                    }
                }
                for p in &self.unstored {
                    if m.values().any(|v| v == p.event_id()) {
                        seen.extend(p.auth_events().iter().cloned());
                    }
                }
                seen
            })
            .collect()
    }

    /// State resolution as it was before tracker #129: the old chains, and a conflicted state
    /// subgraph that held no more than the conflicted events.
    fn resolve_as_before(&self) -> Result<StateMap<OwnedEventId>, String> {
        let fetch = |id: &ruma::EventId| self.known.get(id).cloned();
        state::resolve(
            &self.rules,
            &self.maps,
            to_id_sets(&self.old_chains()),
            fetch,
            |c| Some(c.values().flatten().cloned().collect()),
        )
        .map_err(|e| e.to_string())
    }

    fn graph(&self) -> MemGraph {
        let mut g = MemGraph::default();
        for p in &self.stored {
            g.store(p.clone());
        }
        g
    }

    /// A cache holding only the events not stored.
    fn cold_cache(&self) -> DashMap<OwnedEventId, Pdu> {
        let cache = DashMap::new();
        for p in &self.unstored {
            cache.insert(p.event_id().to_owned(), p.clone());
        }
        cache
    }

    /// State resolution with the given chains, every known event fetchable.
    /// The conflicted state set's events, and the conflicted state subgraph worked out over
    /// every event the case knows (the reference).
    fn conflicted_and_subgraph(&self) -> (HashSet<OwnedEventId>, HashSet<OwnedEventId>) {
        let mut set: StateMap<Vec<OwnedEventId>> = StateMap::new();
        let keys: BTreeSet<_> = self.maps.iter().flat_map(|m| m.keys()).collect();
        for key in keys {
            let values: Vec<Option<&OwnedEventId>> = self.maps.iter().map(|m| m.get(key)).collect();
            if values.iter().all(|v| *v == values[0]) {
                continue;
            }
            let mut differing: Vec<OwnedEventId> = values.into_iter().flatten().cloned().collect();
            differing.sort();
            differing.dedup();
            set.insert(key.clone(), differing);
        }
        let fetch = |id: &ruma::EventId| self.known.get(id).cloned();
        let subgraph = conflicted_state_subgraph(&fetch, &set)
            .iter()
            .cloned()
            .collect();
        (set.into_values().flatten().collect(), subgraph)
    }

    /// The maps without most of the places in which they have the same, and what has the rest.
    fn by_differences(&self, seed: u64) -> (Vec<StateMap<OwnedEventId>>, Rest<'_>) {
        let mut rng = StdRng::seed_from_u64(seed ^ 0xd1ff);
        let mut state = StateMap::new();
        let mut left_out: HashSet<&Place> = HashSet::new();
        let places: BTreeSet<&Place> = self.maps.iter().flat_map(|m| m.keys()).collect();
        for place in places {
            let first = self.maps[0].get(place);
            let stored = |id| !self.unstored.iter().any(|p| p.event_id() == id);
            if let Some(id) = first
                && self.maps.iter().all(|m| m.get(place) == first)
                && stored(id)
                && rng.random_bool(0.9)
            {
                left_out.insert(place);
                state.insert(place.clone(), id.clone());
            } else if let Some(id) = self.maps.choose(&mut rng).unwrap().get(place) {
                // What was there where they parted: that no longer counts.
                state.insert(place.clone(), id.clone());
            }
        }
        let part = |m: &StateMap<OwnedEventId>| {
            let part = m.iter().filter(|(place, _)| !left_out.contains(place));
            part.map(|(place, id)| (place.clone(), id.clone()))
                .collect()
        };
        let rest = Rest {
            case: self,
            state: Arc::new(state),
            all: AtomicUsize::new(0),
        };
        (self.maps.iter().map(part).collect(), rest)
    }

    fn resolve_with(
        &self,
        chains: Vec<EventIdSet<OwnedEventId>>,
    ) -> Result<StateMap<OwnedEventId>, String> {
        let fetch = |id: &ruma::EventId| self.known.get(id).cloned();
        state::resolve(&self.rules, &self.maps, chains, fetch, |c| {
            Some(conflicted_state_subgraph(&fetch, c))
        })
        .map_err(|e| e.to_string())
    }
}

/// What the maps of a case leave out, in memory.
struct Rest<'a> {
    case: &'a Case,
    state: Arc<StateMap<OwnedEventId>>,
    /// How often all of it was asked for.
    all: AtomicUsize,
}

#[async_trait]
impl Shared for Rest<'_> {
    async fn at(&self, places: &[Place]) -> crate::Result<StateMap<OwnedEventId>> {
        let there = (places.iter()).filter_map(|p| Some((p.clone(), self.state.get(p)?.clone())));
        Ok(there.collect())
    }
    async fn places_of(&self, ids: &[OwnedEventId]) -> crate::Result<Vec<(OwnedEventId, Place)>> {
        let place = |id: &OwnedEventId| {
            let (ty, key) = self.case.known.get(id)?.state_tuple()?;
            Some((id.clone(), (ty, key.to_owned())))
        };
        Ok(ids.iter().filter_map(place).collect())
    }
    async fn last(&self) -> crate::Result<StateMap<OwnedEventId>> {
        let some = self
            .state
            .iter()
            .filter(|(_, id)| id.as_bytes()[1] % 8 == 0);
        Ok(some
            .map(|(place, id)| (place.clone(), id.clone()))
            .collect())
    }
    async fn all(&self) -> crate::Result<Arc<StateMap<OwnedEventId>>> {
        self.all.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.state))
    }
}

fn auth_difference<'a>(
    chains: impl IntoIterator<Item = &'a HashSet<OwnedEventId>>,
) -> BTreeSet<OwnedEventId> {
    let chains: Vec<&HashSet<OwnedEventId>> = chains.into_iter().collect();
    let all: HashSet<&OwnedEventId> = chains.iter().flat_map(|c| c.iter()).collect();
    all.into_iter()
        .filter(|id| !chains.iter().all(|c| c.contains(*id)))
        .cloned()
        .collect()
}

fn to_set(chain: &EventIdSet<OwnedEventId>) -> HashSet<OwnedEventId> {
    chain.iter().cloned().collect()
}

fn to_id_sets(chains: &[HashSet<OwnedEventId>]) -> Vec<EventIdSet<OwnedEventId>> {
    chains
        .iter()
        .map(|c| {
            let mut s = EventIdSet::new();
            for id in c {
                s.insert(id.clone());
            }
            s
        })
        .collect()
}

/// What the cases covered, so that a run that tests nothing shows.
#[derive(Debug, Default)]
struct Coverage {
    cases: usize,
    with_difference: usize,
    difference_events: usize,
    walked: usize,
    full_chain: usize,
    /// Runs with walk limits too small to finish, where the full chain was read instead.
    cut_short: usize,
    /// Runs with small limits that read `A_U`, and of those the ones that then finished.
    read_unconflicted_links: usize,
    small_limit_finished: usize,
    unstored: usize,
    unstored_in_every_map: usize,
    /// Runs in which the links below the conflicted events took more than one read (cached
    /// links led to events whose stored links the first did not hold).
    several_below_reads: usize,
    /// Cases whose auth difference, or resolved state, differs from what resolution gave
    /// before tracker #129 (seeds of the latter, and how many of those are room version 12).
    difference_unlike_before: usize,
    state_unlike_before: Vec<u64>,
    state_unlike_before_v12: usize,
    missing: usize,
    /// Walks that took citers they had read before from what they kept.
    citers_reused: usize,
    /// Room version 12 runs that left open events unwalked, and of those the ones whose
    /// difference then held more than the true one.
    skipped: usize,
    skipped_differs: usize,
    resolution_errors: usize,
    reruns: usize,
    /// Events loaded by `resolve`, and stored in the rooms, over all runs.
    loaded: usize,
    stored: usize,
    states_differing_from_a_map: usize,
    /// Of the runs with what differs only, those that needed the rest as well.
    all_needed: usize,
}

/// Check one case against `graph` (the in-memory one, or the store holding the same events).
async fn check_case<G: AuthGraph + ?Sized>(seed: u64, case: &Case, graph: &G, cov: &mut Coverage) {
    let full = case.full_chains();
    let expected = auth_difference(&full);
    let expected_state = case.resolve_with(to_id_sets(&full));
    if auth_difference(&case.old_chains()) != expected {
        cov.difference_unlike_before += 1;
    }
    if case.resolve_as_before() != expected_state {
        cov.state_unlike_before.push(seed);
        cov.state_unlike_before_v12 += usize::from(case.version == RoomVersionId::V12);
    }

    let (differences, rest) = case.by_differences(seed);
    let small = WalkLimits {
        scanned: 6,
        visited: 100,
        steps: 64,
    };
    for (limits, warm) in [
        (WalkLimits::default(), false),
        // The cache holding every event, as for a room in use.
        (WalkLimits::default(), true),
        // A walk that may look at nothing: the full chain of the unconflicted state instead.
        (
            WalkLimits {
                scanned: 0,
                visited: 0,
                steps: 0,
            },
            false,
        ),
        // A walk cut short somewhere on the way.
        (
            WalkLimits {
                scanned: 3,
                visited: 4,
                steps: 64,
            },
            false,
        ),
        // A walk allowed one step only.
        (
            WalkLimits {
                steps: 1,
                ..WalkLimits::default()
            },
            false,
        ),
        // A walk that meets more citers than it may read, and reads A_U instead.
        (small, false),
        (small, true),
    ] {
        let fill = || {
            let cache = case.cold_cache();
            if warm {
                for (id, p) in &case.known {
                    cache.insert(id.clone(), p.clone());
                }
            }
            cache
        };
        let cache = fill();
        let chains = auth_chains(graph, &case.maps, None, &cache, limits, false)
            .await
            .unwrap();
        let per_map: Vec<HashSet<OwnedEventId>> = chains.per_map.iter().map(to_set).collect();
        assert_eq!(
            auth_difference(&per_map),
            expected,
            "seed {seed} ({}), limits {limits:?}, warm {warm}: auth difference",
            case.version
        );
        assert_eq!(
            chains
                .auth_difference
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            expected,
            "seed {seed}: the auth difference reported"
        );
        // The new chains are parts of the full ones.
        for (new, old) in per_map.iter().zip(&full) {
            assert!(
                new.is_subset(old),
                "seed {seed}: a chain beyond the full one"
            );
        }
        assert_eq!(
            case.resolve_with(chains.per_map.clone()),
            expected_state,
            "seed {seed} ({}), limits {limits:?}: resolved state",
            case.version
        );
        if limits.scanned == WalkLimits::default().scanned
            && limits.steps == WalkLimits::default().steps
        {
            cov.walked += usize::from(chains.stats.walked_for > 0);
            // Events that came back to the frontier had their citers from the earlier read.
            cov.citers_reused += usize::from(chains.stats.walk_read < chains.stats.walk_scanned);
            cov.full_chain += usize::from(chains.stats.full_chain);
        } else {
            cov.cut_short += usize::from(chains.stats.full_chain);
        }
        cov.several_below_reads += usize::from(chains.stats.below_reads > 1);
        if limits.scanned == small.scanned && !warm {
            cov.read_unconflicted_links += usize::from(chains.stats.read_unconflicted_links);
            cov.small_limit_finished +=
                usize::from(chains.stats.read_unconflicted_links && !chains.stats.full_chain);
        }

        // Room version 12: the open events resolved anyway (in the conflicted state set or
        // the conflicted state subgraph) are not walked for. The subgraph is the spec's, and
        // the difference differs from the true one only by such events, so the full
        // conflicted set, and with it the state, is the same.
        if case.version == RoomVersionId::V12 {
            let cache = fill();
            let chains = auth_chains(graph, &case.maps, None, &cache, limits, true)
                .await
                .unwrap();
            let (conflicted, reference) = case.conflicted_and_subgraph();
            let subgraph: HashSet<OwnedEventId> =
                to_set(chains.subgraph.as_ref().expect("the subgraph asked for"));
            assert_eq!(
                subgraph, reference,
                "seed {seed}, limits {limits:?}, warm {warm}: conflicted state subgraph"
            );
            let per_map: Vec<HashSet<OwnedEventId>> = chains.per_map.iter().map(to_set).collect();
            let got = auth_difference(&per_map);
            assert!(
                expected.is_subset(&got),
                "seed {seed}, limits {limits:?}, warm {warm}: an event of the true difference left out"
            );
            let outside = |d: &BTreeSet<OwnedEventId>| -> BTreeSet<OwnedEventId> {
                d.iter()
                    .filter(|id| !conflicted.contains(*id) && !subgraph.contains(*id))
                    .cloned()
                    .collect()
            };
            assert_eq!(
                outside(&got),
                outside(&expected),
                "seed {seed}, limits {limits:?}, warm {warm}: the difference beyond the resolved-anyway events"
            );
            assert_eq!(
                case.resolve_with(chains.per_map.clone()),
                expected_state,
                "seed {seed}, limits {limits:?}, warm {warm}: resolved state with the reduced walk"
            );
            cov.skipped += usize::from(chains.stats.skipped > 0);
            cov.skipped_differs += usize::from(got != expected);
        }

        // The whole of it: loading only what it needs.
        let cache = fill();
        let (resolved, stats) = match resolve(
            graph,
            &case.room_id,
            &case.rules,
            &case.maps,
            None,
            &cache,
            limits,
        )
        .await
        {
            Ok((resolved, stats)) => (Ok(resolved), Some(stats)),
            Err(e) => (Err(e.to_string()), None),
        };
        match (&resolved, &expected_state) {
            (Ok(a), Ok(b)) => assert_eq!(a, b, "seed {seed} ({}): resolve", case.version),
            (Err(_), Err(_)) => {}
            _ => panic!("seed {seed}: resolve gave {resolved:?}, expected {expected_state:?}"),
        }
        // The same from what differs, and of the same events: those are what a remembered answer
        // rests on.
        let cache = fill();
        let (room_id, rules) = (&case.room_id, &case.rules);
        let shared: Option<&dyn Shared> = Some(&rest);
        let found = resolve(graph, room_id, rules, &differences, shared, &cache, limits).await;
        match (found, &expected_state) {
            (Ok((found, by_differences)), Ok(expected)) => {
                let mut state = (*rest.state).clone();
                for place in differences.iter().flat_map(|map| map.keys()) {
                    state.remove(place);
                }
                state.extend(found);
                let case = format!("seed {seed} ({}), {limits:?}, warm {warm}", case.version);
                assert_eq!(&state, expected, "{case}: from the differences");
                let whole = stats.as_ref().unwrap();
                assert_eq!(by_differences.looked_at, whole.looked_at, "{case}");
                assert_eq!(by_differences.unavailable, whole.unavailable, "{case}");
                if limits.steps == WalkLimits::default().steps && limits.scanned > small.scanned {
                    cov.all_needed += rest.all.load(Ordering::Relaxed);
                }
            }
            (Err(_), Err(_)) => {}
            (found, _) => panic!("seed {seed}: from the differences: {found:?}"),
        }
        rest.all.store(0, Ordering::Relaxed);
        if let Some(stats) = &stats {
            cov.reruns += stats.reruns;
            cov.loaded += stats.loaded;
            cov.stored += case.stored.len();
        }
        // The run that gave the answer found every event it asked for that is stored: it
        // missed exactly those a run with every event at hand misses.
        if let Some(stats) = stats {
            let asked = parking_lot::Mutex::new(HashSet::new());
            let fetch = |id: &ruma::EventId| {
                asked.lock().insert(id.to_owned());
                case.known.get(id).cloned()
            };
            // The conflicted state subgraph is handed to the resolution, worked out from the
            // links read for the chains: what working it out looks up is not asked by it.
            let known = |id: &ruma::EventId| case.known.get(id).cloned();
            let _ = state::resolve(&case.rules, &case.maps, to_id_sets(&full), fetch, |c| {
                Some(conflicted_state_subgraph(&known, c))
            });
            let unknown = asked
                .into_inner()
                .into_iter()
                .filter(|id| !case.known.contains_key(id))
                .count();
            assert_eq!(stats.unavailable, unknown, "seed {seed}: events not loaded");
        }
    }

    cov.cases += 1;
    cov.with_difference += usize::from(!expected.is_empty());
    cov.difference_events += expected.len();
    cov.unstored += usize::from(!case.unstored.is_empty());
    cov.unstored_in_every_map += usize::from(case.unstored.iter().any(|p| {
        case.maps
            .iter()
            .all(|m| m.values().any(|v| v == p.event_id()))
    }));
    cov.missing += usize::from(case.missing > 0);
    match &expected_state {
        Ok(s) => cov.states_differing_from_a_map += usize::from(case.maps.iter().all(|m| m != s)),
        Err(_) => cov.resolution_errors += 1,
    }
}

#[tokio::test]
async fn chains_give_the_full_chains_auth_difference_and_resolution() {
    let mut cov = Coverage::default();
    for seed in 0..600 {
        let case = generate(seed);
        let graph = case.graph();
        check_case(seed, &case, &graph, &mut cov).await;
    }
    eprintln!("{cov:#?}");
    assert_eq!(cov.cases, 600);
    // The cases must exercise what they are for.
    assert!(cov.with_difference > 200, "{cov:?}");
    assert!(cov.walked > 50, "{cov:?}");
    assert!(cov.skipped > 20, "{cov:?}");
    assert!(cov.citers_reused > 10, "{cov:?}");
    assert!(cov.skipped_differs > 0, "{cov:?}");
    assert!(cov.unstored > 100, "{cov:?}");
    assert!(cov.unstored_in_every_map > 10, "{cov:?}");
    assert!(cov.several_below_reads > 0, "{cov:?}");
    assert!(cov.difference_unlike_before > 20, "{cov:?}");
    assert!(cov.cut_short > 300, "{cov:?}");
    assert!(cov.small_limit_finished > 20, "{cov:?}");
    assert!(cov.missing > 50, "{cov:?}");
    assert!(cov.states_differing_from_a_map > 50, "{cov:?}");
}

/// What a resolution loads counts for it, also when the federation's cache does not take it in:
/// here every event was written since the resolution began.
#[tokio::test]
async fn what_was_written_meanwhile_is_loaded_all_the_same() {
    for seed in 0..100 {
        let case = generate(seed);
        let (graph, limits) = (case.graph(), WalkLimits::default());
        let (room, rules, maps) = (&case.room_id, &case.rules, &case.maps);
        let cold = case.cold_cache();
        let expected = resolve(&graph, room, rules, maps, None, &cold, limits).await;

        let events = EventCache::default();
        let loaded = Loaded::before(events.reading());
        for id in case.known.keys() {
            events.forget(id);
        }
        let cache = Pinned {
            pinned: &case.unstored,
            cache: &loaded,
        };
        let resolved = resolve(&graph, room, rules, maps, None, &cache, limits).await;
        let state = |result: crate::Result<_>| {
            let state = result.map(|(state, _)| state);
            state.map_err(|e: crate::Error| e.to_string())
        };
        assert_eq!(state(resolved), state(expected), "seed {seed}");
        assert!(case.known.keys().all(|id| !events.holds(id)));
    }
}

/// The federation's cache can be emptied by what a resolution loads itself. What it had when the
/// resolution asked is found all the same, and the resolution does not run again for it.
#[tokio::test]
async fn a_cache_that_is_emptied_meanwhile_gives_the_same_in_as_many_runs() {
    let mut emptied = 0;
    for seed in 0..300 {
        let case = generate(seed);
        let graph = case.graph();
        let (conflicted, _) = case.conflicted_and_subgraph();
        let unstored = |id: &OwnedEventId| case.unstored.iter().any(|p| p.event_id() == id);
        let mut there: Vec<_> = conflicted.into_iter().filter(|id| !unstored(id)).collect();
        there.sort_unstable();
        there.truncate(3);
        let mut outcomes = Vec::new();
        for most in [usize::MAX, there.len()] {
            let events = EventCache::of_at_most(most);
            for id in &there {
                events.reading().keep(&case.known[id]);
            }
            assert!(there.iter().all(|id| events.holds(id)));
            let loaded = Loaded::before(events.reading());
            let cache = Pinned {
                pinned: &case.unstored,
                cache: &loaded,
            };
            let limits = WalkLimits::default();
            let (room, rules, maps) = (&case.room_id, &case.rules, &case.maps);
            let resolved = resolve(&graph, room, rules, maps, None, &cache, limits).await;
            let resolved = resolved.map(|(state, stats)| (state, stats.reruns));
            outcomes.push(resolved.map_err(|e| e.to_string()));
            emptied += usize::from(!there.is_empty() && !there.iter().any(|id| events.holds(id)));
        }
        assert_eq!(outcomes[0], outcomes[1], "seed {seed}");
    }
    assert!(emptied > 100, "{emptied}");
}

/// Tracker #127: the event being processed is found through `Pinned` even when the event cache
/// no longer holds it (the cache is emptied wholesale now and then). Pinned with an empty cache
/// resolves as with the unstored events cached; with neither, the unstored events are missing.
#[tokio::test]
async fn pinned_events_resolve_as_if_cached() {
    let (mut same, mut with_unstored, mut differ_without) = (0usize, 0usize, 0usize);
    for seed in 0..300 {
        let case = generate(seed);
        let graph = case.graph();
        let limits = WalkLimits::default();
        let cached = case.cold_cache();
        let with_cache = resolve(
            &graph,
            &case.room_id,
            &case.rules,
            &case.maps,
            None,
            &cached,
            limits,
        )
        .await
        .map(|(r, _)| r)
        .map_err(|e| e.to_string());
        let empty: DashMap<OwnedEventId, Pdu> = DashMap::new();
        let pinned = Pinned {
            pinned: &case.unstored,
            cache: &empty,
        };
        let with_pins = resolve(
            &graph,
            &case.room_id,
            &case.rules,
            &case.maps,
            None,
            &pinned,
            limits,
        )
        .await
        .map(|(r, _)| r)
        .map_err(|e| e.to_string());
        assert_eq!(
            with_pins, with_cache,
            "seed {seed}: pinned must resolve as cached"
        );
        same += 1;
        if !case.unstored.is_empty() {
            with_unstored += 1;
            let bare: DashMap<OwnedEventId, Pdu> = DashMap::new();
            let without = resolve(
                &graph,
                &case.room_id,
                &case.rules,
                &case.maps,
                None,
                &bare,
                limits,
            )
            .await
            .map(|(r, _)| r)
            .map_err(|e| e.to_string());
            differ_without += usize::from(without != with_cache);
        }
    }
    eprintln!(
        "same {same}, with unstored events {with_unstored}, different without pins {differ_without}"
    );
    assert!(with_unstored > 50, "the cases must have unstored events");
    assert!(
        differ_without > 0,
        "losing the unstored events must matter in some case"
    );
}

/// Events made by hand, with whatever auth events a case needs (no server would accept
/// most of them; state resolution's graph reads do not care).
struct Handmade {
    rules: RoomVersionRules,
    key: SigningKey,
    room_id: OwnedRoomId,
}

impl Handmade {
    fn new() -> Self {
        Self {
            rules: room_version::rules(&RoomVersionId::V10).unwrap(),
            key: SigningKey::generate("k1").unwrap(),
            room_id: OwnedRoomId::try_from("!handmade:example.org").unwrap(),
        }
    }

    fn make(&self, state_key: &str, auth: Vec<OwnedEventId>) -> Pdu {
        self.make_after(state_key, auth, Vec::new())
    }

    fn make_after(&self, state_key: &str, auth: Vec<OwnedEventId>, prev: Vec<OwnedEventId>) -> Pdu {
        PduBuilder::new(
            OwnedUserId::try_from("@admin:example.org").unwrap(),
            TimelineEventType::from("org.example.test"),
        )
        .state_key(state_key)
        .room_id(self.room_id.clone())
        .content(&json!({ "name": state_key }))
        .unwrap()
        .prev_events(prev)
        .auth_events(auth)
        .depth(UInt::from(1u32))
        .build(&self.rules, &self.key, server_name!("example.org"))
        .unwrap()
    }
}

// ---------------------------------------------------------------- the conflicted state subgraph

/// The conflicted state subgraph of hand-built graphs: `edges` are (event, its auth events)
/// from later to earlier, `conflicted` the conflicted state set.
fn subgraph_of(edges: &[(&str, &[&str])], conflicted: &[&str], expected: &[&str]) {
    let hand = Handmade::new();
    let mut made: HashMap<String, Pdu> = HashMap::new();
    // Earliest first, so that every auth event is made before the events citing it.
    for (name, auth) in edges.iter().rev() {
        let auth = auth
            .iter()
            .map(|a| made[*a].event_id().to_owned())
            .collect();
        made.insert((*name).to_owned(), hand.make(name, auth));
    }
    let names: HashMap<OwnedEventId, String> = made
        .iter()
        .map(|(n, p)| (p.event_id().to_owned(), n.clone()))
        .collect();
    let by_id: HashMap<OwnedEventId, Pdu> = made
        .values()
        .map(|p| (p.event_id().to_owned(), p.clone()))
        .collect();
    let fetch = |id: &ruma::EventId| by_id.get(id).cloned();
    let set: StateMap<Vec<OwnedEventId>> = conflicted
        .iter()
        .map(|c| {
            (
                (StateEventType::from("org.example.test"), (*c).to_owned()),
                vec![made[*c].event_id().to_owned()],
            )
        })
        .collect();
    let got: BTreeSet<String> = conflicted_state_subgraph(&fetch, &set)
        .iter()
        .map(|id| names[id].clone())
        .collect();
    let expected: BTreeSet<String> = expected.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(got, expected, "edges {edges:?}, conflicted {conflicted:?}");
}

#[test]
fn the_subgraph_holds_the_events_on_auth_paths_between_conflicted_events() {
    // A path through events that are not conflicted; what lies below the last conflicted
    // event, and a branch that reaches no conflicted event, are not on it.
    subgraph_of(
        &[
            ("c1", &["x", "w"]),
            ("x", &["y"]),
            ("w", &["base"]),
            ("y", &["c2"]),
            ("c2", &["below"]),
            ("below", &["base"]),
            ("base", &[]),
        ],
        &["c1", "c2"],
        &["c1", "x", "y", "c2"],
    );
    // A diamond: both ways down from one conflicted event to the other.
    subgraph_of(
        &[
            ("c1", &["a", "b"]),
            ("a", &["c2"]),
            ("b", &["c2"]),
            ("c2", &["base"]),
            ("base", &[]),
        ],
        &["c1", "c2"],
        &["c1", "a", "b", "c2"],
    );
    // No path: both reach the same event, but neither reaches the other.
    subgraph_of(
        &[
            ("c1", &["a"]),
            ("c2", &["b"]),
            ("a", &["base"]),
            ("b", &["base"]),
            ("base", &[]),
        ],
        &["c1", "c2"],
        &[],
    );
    // Paths through a conflicted event, and one conflicted event on no path.
    subgraph_of(
        &[
            ("c1", &["c2"]),
            ("lone", &["base"]),
            ("c2", &["x"]),
            ("x", &["c3", "base"]),
            ("c3", &["base"]),
            ("base", &[]),
        ],
        &["c1", "c2", "c3", "lone"],
        &["c1", "c2", "x", "c3"],
    );

    // Only auth links make a path, not prev events (which the old subgraph also followed):
    // c1 comes after y, which cites c2.
    let hand = Handmade::new();
    let c2 = hand.make("c2", vec![]);
    let y = hand.make("y", vec![c2.event_id().to_owned()]);
    let c1 = hand.make_after("c1", vec![], vec![y.event_id().to_owned()]);
    let by_id: HashMap<OwnedEventId, Pdu> = [&c1, &c2, &y]
        .into_iter()
        .map(|p| (p.event_id().to_owned(), p.clone()))
        .collect();
    let set: StateMap<Vec<OwnedEventId>> = [&c1, &c2]
        .into_iter()
        .map(|p| {
            (
                (
                    StateEventType::from("org.example.test"),
                    p.state_key().unwrap().to_owned(),
                ),
                vec![p.event_id().to_owned()],
            )
        })
        .collect();
    let fetch = |id: &ruma::EventId| by_id.get(id).cloned();
    assert!(conflicted_state_subgraph(&fetch, &set).is_empty());
}

/// The events on auth paths between `ends`, by the definition: every path from an end
/// (enumerated one by one) that comes to another end, with every event on it.
fn paths_between_by_definition(
    links: &HashMap<OwnedEventId, Vec<OwnedEventId>>,
    ends: &HashSet<OwnedEventId>,
) -> HashSet<OwnedEventId> {
    fn walk(
        path: &mut Vec<OwnedEventId>,
        links: &HashMap<OwnedEventId, Vec<OwnedEventId>>,
        ends: &HashSet<OwnedEventId>,
        out: &mut HashSet<OwnedEventId>,
    ) {
        let last = path.last().unwrap().clone();
        if path.len() > 1 && ends.contains(&last) {
            out.extend(path.iter().cloned());
        }
        for next in links.get(&last).into_iter().flatten() {
            path.push(next.clone());
            walk(path, links, ends, out);
            path.pop();
        }
    }
    let mut out = HashSet::new();
    for e in ends {
        walk(&mut vec![e.clone()], links, ends, &mut out);
    }
    out
}

/// The subgraph worked out against the definition, on many random auth graphs: events citing
/// earlier ones, some of them unknown (no links to follow), and a few conflicted events.
#[test]
fn the_subgraph_matches_its_definition_on_random_graphs() {
    let mut rng = StdRng::seed_from_u64(4297);
    let (mut cases, mut with_paths, mut through_others, mut with_unknown) = (0, 0, 0, 0);
    for _ in 0..5000 {
        let n = rng.random_range(2..18);
        let ids: Vec<OwnedEventId> = (0..n)
            .map(|i| OwnedEventId::try_from(format!("$e{i}")).unwrap())
            .collect();
        let density = rng.random_range(1..4);
        let unknown: HashSet<usize> = (0..n).filter(|_| rng.random_bool(0.08)).collect();
        let mut links: HashMap<OwnedEventId, Vec<OwnedEventId>> = HashMap::new();
        for i in 1..n {
            if unknown.contains(&i) {
                continue;
            }
            let mut auth: Vec<OwnedEventId> = Vec::new();
            for _ in 0..rng.random_range(0..=density) {
                let j = rng.random_range(0..i);
                if !auth.contains(&ids[j]) {
                    auth.push(ids[j].clone());
                }
            }
            links.insert(ids[i].clone(), auth);
        }
        let ends: HashSet<OwnedEventId> = (0..rng.random_range(1..6))
            .map(|_| ids[rng.random_range(0..n)].clone())
            .collect();
        let expected = paths_between_by_definition(&links, &ends);
        let got = super::on_auth_paths(&ends, |id| links.get(id).cloned());
        assert_eq!(got, expected, "links {links:?}, ends {ends:?}");
        cases += 1;
        with_paths += usize::from(!expected.is_empty());
        through_others += usize::from(expected.iter().any(|e| !ends.contains(e)));
        with_unknown += usize::from(
            links
                .values()
                .flatten()
                .any(|a| unknown.iter().any(|u| ids[*u] == *a)),
        );
    }
    eprintln!(
        "{cases} graphs, {with_paths} with paths, {through_others} through events not conflicted, {with_unknown} citing unknown events"
    );
    assert!(with_paths > 1500 && through_others > 600 && with_unknown > 1000);
}

/// MSC4297's "Problem B", which Complement's
/// `TestMSC4297StateResolutionV2_1_includes_conflicted_subgraph` plays: power levels PL1, PL2
/// (by Alice, giving Bob 50) and PL3 (by Bob, giving Charlie 50) in a row; Zara and Eve join
/// after PL3 on two branches, and a server that missed PL2 and PL3 claims for Eve's later
/// events the state with PL1. PL2 is in every auth chain, so not in the auth difference; it
/// lies on the auth path from PL3 to PL1, both conflicted, so it is in the conflicted state
/// subgraph, and with it PL3 passes the iterative auth checks: the state keeps PL3. Without
/// PL2, PL3 fails against PL1 (Bob has no power there) and the room would go back to PL1.
#[tokio::test]
async fn problem_b_of_msc4297_keeps_the_newest_power_levels() {
    let (mut h, mut b) = History::new(4297, RoomVersionId::V12, 6);
    let admin = h.admin.clone();
    let [alice, bob, charlie, zara, eve] = [0, 1, 2, 3, 4].map(|i| h.users[i].clone());
    let member = TimelineEventType::RoomMember;
    let pl = |users: Value| {
        json!({ "users_default": 0, "state_default": 50, "events_default": 0,
            "invite": 0, "kick": 50, "ban": 50, "redact": 50, "users": users })
    };
    let pl1 = h
        .send(
            &mut b,
            &admin,
            TimelineEventType::RoomPowerLevels,
            Some(""),
            pl(json!({ alice.as_str(): 100 })),
        )
        .unwrap();
    for u in [&alice, &bob, &charlie] {
        h.send(
            &mut b,
            u,
            member.clone(),
            Some(u.as_str()),
            json!({ "membership": "join" }),
        )
        .unwrap();
    }
    let at_charlie = b.clone();
    let pl2 = h
        .send(
            &mut b,
            &alice,
            TimelineEventType::RoomPowerLevels,
            Some(""),
            pl(json!({ alice.as_str(): 100, bob.as_str(): 50 })),
        )
        .unwrap();
    let pl3 = h
        .send(
            &mut b,
            &bob,
            TimelineEventType::RoomPowerLevels,
            Some(""),
            pl(json!({ alice.as_str(): 100, bob.as_str(): 50, charlie.as_str(): 50 })),
        )
        .unwrap();
    let mut zara_branch = b.clone();
    h.send(
        &mut zara_branch,
        &zara,
        member.clone(),
        Some(zara.as_str()),
        json!({ "membership": "join" }),
    )
    .unwrap();
    let mut eve_branch = b.clone();
    h.send(
        &mut eve_branch,
        &eve,
        member.clone(),
        Some(eve.as_str()),
        json!({ "membership": "join" }),
    )
    .unwrap();
    let at_eve_join = eve_branch.clone();
    let mut last = None;
    for i in 0..5 {
        last = h.send(
            &mut eve_branch,
            &eve,
            member.clone(),
            Some(eve.as_str()),
            json!({ "membership": "join", "displayname": format!("Eve {i}") }),
        );
    }
    // The event being processed: Eve's last change, not stored yet.
    let x = last.unwrap();
    let before_x = h.order.iter().rev().nth(1).unwrap().event_id().to_owned();
    // The state the other server claims before x: PL1 and the members before PL2, without
    // the creator, with Eve's membership before x; then the state after x.
    let mut claimed = at_charlie.ids.clone();
    claimed.retain(|(ty, key), _| !(ty == &StateEventType::RoomMember && key == admin.as_str()));
    claimed.insert(member_key(&eve), before_x);
    claimed.insert(pl_key(), pl1.event_id().to_owned());
    let mut after = claimed;
    after.insert(member_key(&eve), x.event_id().to_owned());
    let maps = vec![after, zara_branch.ids.clone(), at_eve_join.ids.clone()];

    let known: HashMap<OwnedEventId, Pdu> = h
        .order
        .iter()
        .map(|p| (p.event_id().to_owned(), p.clone()))
        .collect();
    let fetch = |id: &ruma::EventId| known.get(id).cloned();
    let power_levels = |state: &StateMap<OwnedEventId>| {
        let id = state.get(&pl_key()).unwrap();
        [&pl1, &pl2, &pl3]
            .iter()
            .position(|p| p.event_id() == id)
            .map(|i| format!("PL{}", i + 1))
    };

    // The spec's auth chains: everything reached over auth events, x's too.
    let chains: Vec<HashSet<OwnedEventId>> = maps
        .iter()
        .map(|m| {
            let mut seen = HashSet::new();
            let mut stack: Vec<OwnedEventId> = m.values().cloned().collect();
            while let Some(id) = stack.pop() {
                for a in known.get(&id).map(Pdu::auth_events).into_iter().flatten() {
                    if seen.insert(a.clone()) {
                        stack.push(a.clone());
                    }
                }
            }
            seen
        })
        .collect();
    assert!(chains.iter().all(|c| c.contains(pl2.event_id())));
    assert!(!auth_difference(&chains).contains(pl2.event_id()));
    let set: StateMap<Vec<OwnedEventId>> = [(
        pl_key(),
        vec![pl1.event_id().to_owned(), pl3.event_id().to_owned()],
    )]
    .into();
    assert!(conflicted_state_subgraph(&fetch, &set).contains(pl2.event_id()));
    let by_spec = state::resolve(&h.rules, &maps, to_id_sets(&chains), fetch, |c| {
        Some(conflicted_state_subgraph(&fetch, c))
    })
    .unwrap();
    assert_eq!(power_levels(&by_spec).as_deref(), Some("PL3"));
    // Without the subgraph's events between the conflicted ones (as the old subgraph had
    // it), the room goes back to PL1: what Complement saw.
    let without = state::resolve(&h.rules, &maps, to_id_sets(&chains), fetch, |c| {
        Some(c.values().flatten().cloned().collect())
    })
    .unwrap();
    assert_eq!(power_levels(&without).as_deref(), Some("PL1"));

    // And so does resolve, with x not stored and only x cached, or everything cached.
    let mut graph = MemGraph::default();
    for p in h.order.iter().filter(|p| p.event_id() != x.event_id()) {
        graph.store(p.clone());
    }
    for warm in [false, true] {
        let cache: DashMap<OwnedEventId, Pdu> = DashMap::new();
        cache.insert(x.event_id().to_owned(), x.clone());
        if warm {
            for (id, p) in &known {
                cache.insert(id.clone(), p.clone());
            }
        }
        let reduced = auth_chains(&graph, &maps, None, &cache, WalkLimits::default(), false)
            .await
            .unwrap();
        let per_map: Vec<HashSet<OwnedEventId>> = reduced.per_map.iter().map(to_set).collect();
        assert_eq!(
            auth_difference(&per_map),
            auth_difference(&chains),
            "warm {warm}"
        );
        let (resolved, _) = resolve(
            &graph,
            h.room_id.as_deref().unwrap(),
            &h.rules,
            &maps,
            None,
            &cache,
            WalkLimits::default(),
        )
        .await
        .unwrap();
        assert_eq!(resolved, by_spec, "warm {warm}");
    }
}

/// The chains of a hand-built case, with the events of `unstored` cached and not stored,
/// against the spec's chains over all of them: the auth difference must be `expected`, with
/// the cache holding only those events or every event, and with the walk or the full chain
/// of the unconflicted events.
async fn hand_case(
    stored: &[&Pdu],
    unstored: &[&Pdu],
    maps: &[StateMap<OwnedEventId>],
    expected: &[&Pdu],
) {
    let mut graph = MemGraph::default();
    for p in stored {
        graph.store((*p).clone());
    }
    let known: HashMap<OwnedEventId, Pdu> = stored
        .iter()
        .chain(unstored)
        .map(|p| (p.event_id().to_owned(), (*p).clone()))
        .collect();
    let reference: Vec<HashSet<OwnedEventId>> = maps
        .iter()
        .map(|m| {
            let mut seen = HashSet::new();
            let mut stack: Vec<&OwnedEventId> = m.values().collect();
            while let Some(id) = stack.pop() {
                for a in known.get(id).map(Pdu::auth_events).into_iter().flatten() {
                    if seen.insert(a.clone()) {
                        stack.push(a);
                    }
                }
            }
            seen
        })
        .collect();
    let expected: BTreeSet<OwnedEventId> =
        expected.iter().map(|p| p.event_id().to_owned()).collect();
    assert_eq!(auth_difference(&reference), expected, "the reference");
    let nothing = WalkLimits {
        scanned: 0,
        visited: 0,
        steps: 0,
    };
    for warm in [false, true] {
        for limits in [WalkLimits::default(), nothing] {
            let cache: DashMap<OwnedEventId, Pdu> = DashMap::new();
            for p in if warm { stored } else { &[] }.iter().chain(unstored) {
                cache.insert(p.event_id().to_owned(), (*p).clone());
            }
            let chains = auth_chains(&graph, maps, None, &cache, limits, false)
                .await
                .unwrap();
            let per_map: Vec<HashSet<OwnedEventId>> = chains.per_map.iter().map(to_set).collect();
            assert_eq!(
                auth_difference(&per_map),
                expected,
                "warm {warm}, {limits:?}: {:?}",
                chains.stats
            );
            assert_eq!(
                chains
                    .auth_difference
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>(),
                expected
            );
        }
    }
}

/// Cached links count like stored ones, also where the walk must follow them: built by hand,
/// as no server has most of these events (an unconflicted event not stored, or a map's event
/// not stored that a stored event cites), but the walk must not depend on that.
#[tokio::test]
async fn cached_links_reach_as_far_as_stored_ones() {
    let hand = Handmade::new();
    let make = |state_key: &str, auth: Vec<OwnedEventId>| hand.make(state_key, auth);
    let id = |p: &Pdu| p.event_id().to_owned();
    let key_of = |k: &str| (StateEventType::from("org.example.test"), k.to_owned());
    let map = |pairs: &[(&str, &Pdu)]| -> StateMap<OwnedEventId> {
        pairs.iter().map(|(k, p)| (key_of(k), id(p))).collect()
    };

    // a <- y <- w <- u, which is in both maps and not stored; w <- d1 in the first map,
    // a <- d2 in the second. Both chains hold w, y and a: through u's cached link w is in
    // the second chain, and so is what lies below w.
    let ev_a = make("a", vec![]);
    let ev_y = make("y", vec![id(&ev_a)]);
    let ev_w = make("w", vec![id(&ev_y)]);
    let ev_u = make("u", vec![id(&ev_w)]);
    let d1 = make("d1", vec![id(&ev_w)]);
    let d2 = make("d2", vec![id(&ev_a)]);
    let maps = [
        map(&[("u", &ev_u), ("k", &d1)]),
        map(&[("u", &ev_u), ("k", &d2)]),
    ];
    hand_case(&[&ev_a, &ev_y, &ev_w, &d1, &d2], &[&ev_u], &maps, &[]).await;

    // The same with d1 citing y: the walk up from y meets w, which no stored event cites, but
    // u's cached link does.
    let d1 = make("d1", vec![id(&ev_y)]);
    let maps = [
        map(&[("u", &ev_u), ("k", &d1)]),
        map(&[("u", &ev_u), ("k", &d2)]),
    ];
    hand_case(&[&ev_a, &ev_y, &ev_w, &d1, &d2], &[&ev_u], &maps, &[]).await;
    // Without u, y is in the first chain only.
    let maps = [map(&[("k", &d1)]), map(&[("k", &d2)])];
    hand_case(&[&ev_a, &ev_y, &ev_w, &d1, &d2], &[], &maps, &[&ev_y]).await;

    // a <- o <- d, in the second map and not stored, which the stored unconflicted event v
    // cites; a <- e in the first map. Only d's cached link puts o below v: the walk up from
    // o goes through d.
    let ev_o = make("o", vec![id(&ev_a)]);
    let ev_d = make("d", vec![id(&ev_o)]);
    let ev_v = make("v", vec![id(&ev_d)]);
    let ev_e = make("e", vec![id(&ev_a)]);
    let maps = [
        map(&[("v", &ev_v), ("k", &ev_e)]),
        map(&[("v", &ev_v), ("k", &ev_d)]),
    ];
    hand_case(&[&ev_a, &ev_o, &ev_v, &ev_e], &[&ev_d], &maps, &[]).await;
    // Without v, o is in the second chain only.
    let maps = [map(&[("k", &ev_e)]), map(&[("k", &ev_d)])];
    hand_case(&[&ev_a, &ev_o, &ev_e], &[&ev_d], &maps, &[&ev_o]).await;
}

/// The store's answers to the reads the chains make are those of the in-memory graph over
/// the same events, and the chains and resolution worked out over the store are right.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn the_store_answers_like_the_graph_and_resolves_alike(pool: sqlx::PgPool) {
    let store = PostgresStore::from_pool(pool);
    let mut cov = Coverage::default();
    let mut rng = StdRng::seed_from_u64(7);
    for seed in 10_000..10_080 {
        let case = generate(seed);
        store
            .create_room(RoomInfo {
                room_id: case.room_id.clone(),
                room_version: case.version.clone(),
                creator: None,
                is_public: false,
                created_ts: 0,
            })
            .await
            .unwrap();
        for p in &case.stored {
            persist_outlier(&store, p.clone()).await;
        }
        let mem = case.graph();

        // Each read, on random sets of events (some unknown).
        let mut ids: Vec<OwnedEventId> = case.known.keys().cloned().collect();
        ids.sort();
        for _ in 0..5 {
            let amount = rng.random_range(1..8);
            let pick: Vec<OwnedEventId> = ids
                .choose_multiple(&mut rng, amount)
                .cloned()
                .chain(std::iter::once(OwnedEventId::try_from("$unknown").unwrap()))
                .collect();
            assert_eq!(
                sorted(store.subgraph(&pick).await.unwrap()),
                sorted(mem.subgraph(&pick).await.unwrap()),
                "seed {seed}: subgraph"
            );
            assert_eq!(
                sorted(store.cited_by(&pick).await.unwrap()),
                sorted(mem.cited_by(&pick).await.unwrap()),
                "seed {seed}: cited_by"
            );
            assert_eq!(
                sorted(AuthGraph::chain(&store, &pick).await.unwrap()),
                sorted(mem.chain(&pick).await.unwrap()),
                "seed {seed}: chain"
            );
            let (s, m) = (
                store.citers(&pick, 100_000).await.unwrap(),
                mem.citers(&pick, 100_000).await.unwrap(),
            );
            assert_eq!(sorted(s), sorted(m.clone()), "seed {seed}: citers");
            // A limit below what there is: no more than the limit is read.
            if m.len() > 1 {
                let s = store.citers(&pick, m.len() - 1).await.unwrap();
                assert_eq!(s.len(), m.len() - 1, "seed {seed}: citers limit");
            }
        }

        // The reference, the spec's chain of each map, is what the store's chain query gives
        // with the cached links of the maps' events (as the full chain of the unconflicted
        // events is read when the walk gives up).
        let cache = case.cold_cache();
        let cached: HashMap<&OwnedEventId, Pdu> = case
            .maps
            .iter()
            .flat_map(|m| m.values())
            .filter_map(|id| cache.get(id).map(|p| (id, p.clone())))
            .collect();
        for (m, full) in case.maps.iter().zip(case.full_chains()) {
            let ids: HashSet<&OwnedEventId> = m.values().collect();
            let chain = super::chain_of(&store, &ids, &cached).await.unwrap();
            assert_eq!(chain, full, "seed {seed}: the store's chain");
        }

        check_case(seed, &case, &store, &mut cov).await;
    }
    eprintln!("{cov:#?}");
    assert!(cov.with_difference > 20, "{cov:?}");
}

fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
    v.sort();
    v
}

async fn persist_outlier(store: &PostgresStore, pdu: Pdu) {
    asaroton_store::EventStore::persist_event(
        store,
        PersistEvent {
            pdu,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        },
    )
    .await
    .unwrap();
}

// ---------------------------------------------------------------- measuring a large room

/// A large room: `members` members joining over time, many of them with a membership history
/// (leaving and coming back, new display names, kicks, bans), power level and join rule
/// changes along the way, and messages. Then two branches that each change a little state;
/// the newest event of the first is the one being processed (not stored).
fn big_room(
    version: RoomVersionId,
    members: usize,
    messages_per_join: usize,
    seed: u64,
) -> (History, Vec<Branch>, Pdu) {
    let (mut h, mut b) = History::new(seed, version, members + 10);
    let mut rng = StdRng::seed_from_u64(seed);
    let admin = h.admin.clone();
    let users = h.users.clone();
    let member = TimelineEventType::RoomMember;
    let set = |h: &mut History, b: &mut Branch, by: &UserId, who: &UserId, content: Value| {
        h.send(
            b,
            by,
            TimelineEventType::RoomMember,
            Some(who.as_str()),
            content,
        )
    };
    let power = |h: &mut History, b: &mut Branch, who: &UserId, level: i64| {
        let mut pl = b.state.get(&pl_key()).map(content_of).unwrap();
        pl["users"][who.as_str()] = json!(level);
        let admin = h.admin.clone();
        h.send(b, &admin, TimelineEventType::RoomPowerLevels, Some(""), pl)
            .expect("power levels");
    };
    let rule = |h: &mut History, b: &mut Branch, rule: &str| {
        let admin = h.admin.clone();
        h.send(
            b,
            &admin,
            TimelineEventType::RoomJoinRules,
            Some(""),
            json!({ "join_rule": rule }),
        )
        .expect("join rules");
    };
    let mut joined: Vec<OwnedUserId> = vec![admin.clone()];
    let say = |h: &mut History, b: &mut Branch, rng: &mut StdRng, joined: &[OwnedUserId]| {
        let sender = joined.choose(rng).unwrap().clone();
        h.send(
            b,
            &sender,
            TimelineEventType::RoomMessage,
            None,
            json!({ "msgtype": "m.text", "body": "hello" }),
        );
    };
    for u in &users[..5] {
        set(&mut h, &mut b, u, u, json!({ "membership": "join" })).unwrap();
        power(&mut h, &mut b, u, 50);
        joined.push(u.clone());
    }
    let mods: Vec<OwnedUserId> = users[..5].to_vec();
    let mut invite_only = false;
    for (i, u) in users.iter().enumerate().take(members).skip(5) {
        if i % 700 == 0 {
            let who = users[rng.random_range(5..30.min(i))].clone();
            power(&mut h, &mut b, &who, *[0, 25, 50].choose(&mut rng).unwrap());
        }
        if i == 1500 || i == 3500 {
            rule(&mut h, &mut b, "invite");
            invite_only = true;
        }
        if i == 1800 || i == 3700 {
            rule(&mut h, &mut b, "public");
            invite_only = false;
        }
        if invite_only {
            let m = mods.choose(&mut rng).unwrap().clone();
            set(&mut h, &mut b, &m, u, json!({ "membership": "invite" })).expect("invite");
        }
        set(
            &mut h,
            &mut b,
            u,
            u,
            json!({ "membership": "join", "displayname": format!("user {i}") }),
        )
        .expect("join");
        joined.push(u.clone());
        for _ in 0..messages_per_join {
            say(&mut h, &mut b, &mut rng, &joined);
        }
    }
    // Histories.
    for _ in 0..members * 2 / 5 {
        let u = users[rng.random_range(5..members)].clone();
        let m = mods.choose(&mut rng).unwrap().clone();
        let leave = json!({ "membership": "leave" });
        let join = json!({ "membership": "join", "displayname": format!("{u} again {}", h.ts) });
        match rng.random_range(0..4) {
            0 => {
                set(&mut h, &mut b, &u, &u, leave);
                set(&mut h, &mut b, &u, &u, join);
            }
            1 => {
                for n in 0..rng.random_range(1..4) {
                    let name =
                        json!({ "membership": "join", "displayname": format!("{u} {n} {}", h.ts) });
                    set(&mut h, &mut b, &u, &u, name);
                }
            }
            2 => {
                set(&mut h, &mut b, &m, &u, leave);
                set(&mut h, &mut b, &u, &u, join);
            }
            _ => {
                set(&mut h, &mut b, &m, &u, json!({ "membership": "ban" }));
                set(&mut h, &mut b, &m, &u, leave);
                set(&mut h, &mut b, &u, &u, join);
            }
        }
        for _ in 0..messages_per_join {
            say(&mut h, &mut b, &mut rng, &joined);
        }
    }
    // The fork.
    let pick = |rng: &mut StdRng| users[rng.random_range(5..members)].clone();
    let mut first = b.clone();
    let mut second = b;
    for _ in 0..2 {
        let u = pick(&mut rng);
        set(
            &mut h,
            &mut first,
            &u,
            &u,
            json!({ "membership": "join", "displayname": "renamed" }),
        );
    }
    let u = pick(&mut rng);
    set(&mut h, &mut first, &u, &u, json!({ "membership": "leave" }));
    let (m, u) = (mods[1].clone(), pick(&mut rng));
    set(
        &mut h,
        &mut first,
        &m,
        &u,
        json!({ "membership": "leave", "reason": "kick" }),
    );
    let promoted = pick(&mut rng);
    power(&mut h, &mut second, &promoted, 50);
    for u in &users[members..members + 2] {
        set(&mut h, &mut second, u, u, json!({ "membership": "join" })).expect("join");
    }
    let (m, u) = (mods[2].clone(), pick(&mut rng));
    set(&mut h, &mut second, &m, &u, json!({ "membership": "ban" }));
    let u = pick(&mut rng);
    let processed = h
        .send(
            &mut first,
            &u,
            member,
            Some(u.as_str()),
            json!({ "membership": "join", "displayname": "being processed" }),
        )
        .expect("the processed event");
    (h, vec![first, second], processed)
}

/// `resolve_states` with full chains, as it was before they were reduced: the stored chain of
/// every map's events and of the auth events the cache knows for them, with those, every event
/// in them loaded. (The cached auth events are those of the event being processed, which is
/// not stored; nothing below them is cached and not stored, so these are the spec's chains.)
async fn full_chain_resolve(
    store: &PostgresStore,
    cache: &DashMap<OwnedEventId, Pdu>,
    room_id: &ruma::RoomId,
    rules: &RoomVersionRules,
    maps: &[StateMap<OwnedEventId>],
) -> (StateMap<OwnedEventId>, usize, std::time::Duration) {
    let started = std::time::Instant::now();
    let mut chains: Vec<EventIdSet<OwnedEventId>> = Vec::new();
    let mut all_ids: HashSet<OwnedEventId> = HashSet::new();
    for m in maps {
        let ids: Vec<OwnedEventId> = m.values().cloned().collect();
        let cited: HashSet<OwnedEventId> = ids
            .iter()
            .filter_map(|id| cache.get(id).map(|p| p.auth_events().to_vec()))
            .flatten()
            .collect();
        let start: Vec<OwnedEventId> = ids.iter().chain(&cited).cloned().collect();
        let chain = asaroton_store::EventStore::auth_chain(store, &start)
            .await
            .unwrap();
        let mut set = EventIdSet::new();
        for id in chain.into_iter().chain(cited) {
            all_ids.insert(id.clone());
            set.insert(id);
        }
        all_ids.extend(ids);
        chains.push(set);
    }
    if let Ok(create_id) = asaroton_core::pdu::create_event_id_for_room(room_id) {
        all_ids.insert(create_id);
    }
    let missing: Vec<OwnedEventId> = all_ids
        .into_iter()
        .filter(|id| !cache.contains_key(id))
        .collect();
    let loaded = asaroton_store::EventStore::get_events(store, &missing)
        .await
        .unwrap();
    let count = loaded.len();
    for e in loaded {
        cache.insert(e.pdu.event_id().to_owned(), e.pdu);
    }
    let chains_and_loading = started.elapsed();
    let fetch = |id: &ruma::EventId| cache.get(id).map(|p| p.clone());
    let resolved = state::resolve(rules, maps, chains, fetch, |c| {
        Some(conflicted_state_subgraph(&fetch, c))
    })
    .unwrap();
    (resolved, count, chains_and_loading)
}

fn median(mut v: Vec<std::time::Duration>) -> std::time::Duration {
    v.sort();
    v[v.len() / 2]
}

/// Old and new side by side on a large room (run on purpose: `--run-ignored only`; the
/// numbers mean most in a release build).
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
#[ignore = "a measurement, not a check: builds a room of some 38,000 events"]
async fn measure_a_large_room(pool: sqlx::PgPool) {
    let store = PostgresStore::from_pool(pool);
    let members: usize = std::env::var("BIG_ROOM_MEMBERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000);
    let built = std::time::Instant::now();
    // Room version 10 by default; 12 (BIG_ROOM_VERSION=12) adds the conflicted state subgraph.
    let version = match std::env::var("BIG_ROOM_VERSION").as_deref() {
        Ok("12") => RoomVersionId::V12,
        _ => RoomVersionId::V10,
    };
    let (h, branches, processed) = big_room(version, members, 4, 1);
    let room_id = h.room_id.clone().unwrap();
    eprintln!(
        "built {} events ({members} members, room version {}) in {:?}",
        h.order.len(),
        h.version,
        built.elapsed()
    );
    store
        .create_room(RoomInfo {
            room_id: room_id.clone(),
            room_version: h.version.clone(),
            creator: None,
            is_public: false,
            created_ts: 0,
        })
        .await
        .unwrap();
    let stored: Vec<Pdu> = h
        .order
        .iter()
        .filter(|p| p.event_id() != processed.event_id())
        .cloned()
        .collect();
    for chunk in stored.chunks(1000) {
        asaroton_store::EventStore::persist_events(
            &store,
            chunk
                .iter()
                .map(|p| PersistEvent {
                    pdu: p.clone(),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .collect(),
        )
        .await
        .unwrap();
    }
    sqlx::query("ANALYZE").execute(store.pool()).await.unwrap();
    eprintln!("stored in {:?}", built.elapsed());

    let maps: Vec<StateMap<OwnedEventId>> = branches.iter().map(|b| b.ids.clone()).collect();
    let unconflicted = maps[0]
        .iter()
        .filter(|(k, v)| maps[1].get(*k) == Some(*v))
        .count();
    eprintln!(
        "state maps of {} and {} events, {unconflicted} the same",
        maps[0].len(),
        maps[1].len()
    );
    // Cold: only the event being processed is cached. Warm: the current state is cached too,
    // as it is for a room that is in use.
    for warm in [false, true] {
        let fill = || {
            let cache: DashMap<OwnedEventId, Pdu> = DashMap::new();
            cache.insert(processed.event_id().to_owned(), processed.clone());
            if warm {
                for b in &branches {
                    for p in b.state.values() {
                        cache.insert(p.event_id().to_owned(), p.clone());
                    }
                }
            }
            cache
        };
        let (mut old_total, mut old_part, mut new_total, mut new_part) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut old_loaded, mut new_stats) = (0, None);
        let rounds: usize = std::env::var("BIG_ROOM_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(7);
        for _ in 0..rounds {
            let cache = fill();
            let started = std::time::Instant::now();
            let (old_state, loaded, part) =
                full_chain_resolve(&store, &cache, &room_id, &h.rules, &maps).await;
            old_total.push(started.elapsed());
            old_part.push(part);
            old_loaded = loaded;

            let cache = fill();
            let started = std::time::Instant::now();
            let chains = auth_chains(&store, &maps, None, &cache, WalkLimits::default(), false)
                .await
                .unwrap();
            new_part.push(started.elapsed());
            let cache = fill();
            let started = std::time::Instant::now();
            let (new_state, stats) = resolve(
                &store,
                &room_id,
                &h.rules,
                &maps,
                None,
                &cache,
                WalkLimits::default(),
            )
            .await
            .unwrap();
            new_total.push(started.elapsed());
            new_stats = Some((stats, chains.auth_difference.len()));
            assert_eq!(old_state, new_state);
        }
        let (stats, difference) = new_stats.unwrap();
        eprintln!(
            "{}: full chains: {:?} for resolve_states, {:?} of it chains and loading, {old_loaded} events loaded",
            if warm { "warm cache" } else { "cold cache" },
            median(old_total),
            median(old_part),
        );
        eprintln!(
            "{}: new: {:?} for resolve_states, {:?} for the chains alone, {} events loaded, {} reruns; auth difference {difference}; {:?}",
            if warm { "warm cache" } else { "cold cache" },
            median(new_total),
            median(new_part),
            stats.loaded,
            stats.reruns,
            stats.chains,
        );
    }
}
