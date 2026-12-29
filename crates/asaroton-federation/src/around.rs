//! The state of a room before a received event and now, read no further than the event needs.
//!
//! To check an event takes a handful of state events, and what it changes is mostly its own
//! place. The state of a room can have an event for each of a hundred thousand members. So
//! neither state is read as a whole while it is known that the two are the same: the group whose
//! state was the current one is remembered for each room ([`Known::settle`]), with a position of the
//! events stream that was handed out before the current state was looked at. The store tells which
//! places were written since then, by whatever wrote them (`state_changed_since`), and only those are
//! compared again. When it cannot tell, or the event comes after another state, all is compared.
//!
//! A place that was written and that the store does not tell of would stay as it is until all is
//! compared again. So a build with debug assertions, as every test and lab runs one, compares all of
//! it each time as well ([`Federation::quick_changes`]).

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet, VecDeque},
};

use asaroton_core::{
    Pdu, auth,
    policy::RoomPolicy,
    state::{StateMap, state_map_from_pdus},
};
use asaroton_service::{rooms::power::StatePdus, whole_states::StatePlace};
use asaroton_store::{CurrentStateDelta, CurrentStateEntry, StateGroupId};
use ruma::{OwnedEventId, RoomId, events::StateEventType, room_version_rules::RoomVersionRules};

use crate::{Error, Federation, Result};

/// The type and state key of a state event.
pub(crate) type Place = (StateEventType, String);

/// Of how many rooms something is remembered. Beyond that it begins anew.
const MAX_ROOMS: usize = 10_000;

/// Of how many groups of one room is remembered that they were looked through. History that is
/// fetched in one go makes a group for each state event in it, on top of one another.
const MAX_GROUPS: usize = 32;

/// How many events are asked for in one query.
const BATCH: usize = 10_000;

/// The state before an event.
#[derive(Debug)]
pub(crate) enum Before {
    /// That of a group. It was looked through once (see [`Federation::state_of_group`]).
    Group(StateGroupId),
    /// One that has no group.
    Whole(StateMap),
}

impl Before {
    pub(crate) fn group(&self) -> Option<StateGroupId> {
        match self {
            Self::Group(group) => Some(*group),
            Self::Whole(_) => None,
        }
    }
}

/// A place whose event was looked up in the state before an event and in the current one.
#[derive(Debug)]
pub(crate) struct Compared {
    pub place: Place,
    pub then: Option<OwnedEventId>,
    pub now: Option<OwnedEventId>,
}

/// What is known of the states of rooms from the events before.
#[derive(Debug, Default)]
pub(crate) struct Known {
    rooms: dashmap::DashMap<ruma::OwnedRoomId, KnownRoom>,
    /// How often what was known did not hold, in a test that brings that about. In any other test
    /// it is a failure (`None`).
    #[cfg(test)]
    pub(crate) wrong: std::sync::Mutex<Option<usize>>,
    /// How often branches were resolved by what differs between them, and how often that told what
    /// becomes of the current state.
    #[cfg(test)]
    pub(crate) by_differences: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) next_by_differences: std::sync::atomic::AtomicUsize,
}

#[derive(Debug, Default)]
struct KnownRoom {
    /// Groups of which every event is stored, and is of this room. The newest are last.
    whole: VecDeque<StateGroupId>,
    settled: Option<Settled>,
}

/// The group whose state was the current one, for who read it as of a position.
#[derive(Clone, Debug)]
pub(crate) struct Settled {
    pub group: StateGroupId,
    pub as_of: i64,
    /// But for these places.
    pub but: Vec<Place>,
}

impl Known {
    #[cfg(test)]
    pub(crate) fn was_wrong(&self) {
        let mut wrong = self.wrong.lock().unwrap();
        let times = (wrong.as_mut()).expect("what was known of the room's state does not hold");
        *times += 1;
    }

    fn change(&self, room_id: &RoomId, change: impl FnOnce(&mut KnownRoom)) {
        if self.rooms.len() >= MAX_ROOMS && !self.rooms.contains_key(room_id) {
            self.rooms.clear();
        }
        change(&mut self.rooms.entry(room_id.to_owned()).or_default());
    }

    fn is_whole(&self, room_id: &RoomId, group: StateGroupId) -> bool {
        (self.rooms.get(room_id)).is_some_and(|room| room.whole.contains(&group))
    }

    /// Notes that every event of `group` is stored, and of this room.
    fn note_whole(&self, room_id: &RoomId, group: StateGroupId) {
        self.change(room_id, |room| {
            if !room.whole.contains(&group) {
                room.whole.push_back(group);
            }
            if room.whole.len() > MAX_GROUPS {
                room.whole.pop_front();
            }
        });
    }

    /// The room is joined, and gets a state that does not come from the events before. State groups
    /// go only when their room is deleted, and the way back into a deleted room is a join: so that is
    /// where the number of a group that was known can have become that of another one.
    pub(crate) fn forget(&self, room_id: &RoomId) {
        self.rooms.remove(room_id);
    }

    /// Which state the current one is, but for what was written after that.
    pub(crate) fn settled(&self, room_id: &RoomId) -> Option<Settled> {
        self.rooms.get(room_id)?.settled.clone()
    }

    /// The current state is that of the group, for who read it as of `as_of`: a position that was
    /// handed out before the current state was read. What was written while an event was taken in is
    /// above it, the event's own state too, and is looked at again.
    pub(crate) fn settle(&self, room_id: &RoomId, settled: Settled) {
        if self.is_whole(room_id, settled.group) {
            self.change(room_id, |room| room.settled = Some(settled));
        }
    }

    /// An event of the room was stored now that comes after the state `before`, and `group` has the
    /// state with it.
    pub(crate) fn stored(&self, room_id: &RoomId, before: &Before, group: StateGroupId) {
        let whole = match before {
            Before::Group(before) => self.is_whole(room_id, *before),
            // It was looked through when it was worked out.
            Before::Whole(_) => true,
        };
        if whole {
            self.note_whole(room_id, group);
        }
    }
}

/// Events of one state of the room, read when they are asked for.
pub(crate) struct Places<'a> {
    fed: &'a Federation,
    room_id: &'a RoomId,
    /// `None`: of the current state.
    before: Option<&'a Before>,
    asked: HashSet<Place>,
    events: StatePdus,
}

impl<'a> Places<'a> {
    /// Of the current state.
    pub(crate) fn now(fed: &'a Federation, room_id: &'a RoomId) -> Self {
        Self {
            fed,
            room_id,
            before: None,
            asked: HashSet::new(),
            events: HashMap::new(),
        }
    }

    /// Of the state before an event.
    pub(crate) fn before(fed: &'a Federation, room_id: &'a RoomId, before: &'a Before) -> Self {
        Self {
            before: Some(before),
            ..Self::now(fed, room_id)
        }
    }

    /// Reads what is in these places.
    pub(crate) async fn read(&mut self, places: impl IntoIterator<Item = Place>) -> Result<()> {
        let mut new: Vec<Place> = places.into_iter().collect();
        new.sort_unstable();
        new.dedup();
        new.retain(|place| !self.asked.contains(place));
        if new.is_empty() {
            return Ok(());
        }
        let store = &self.fed.services.store;
        let events: Vec<Pdu> = match self.before {
            None => {
                let stored = store.current_state_pdus_for(self.room_id, &new).await?;
                stored.into_iter().map(|event| event.pdu).collect()
            }
            Some(before) => {
                let ids: Vec<OwnedEventId> = match before {
                    Before::Group(group) => {
                        let there = store.state_at_group_filtered(*group, &new).await?;
                        there.into_iter().map(|entry| entry.event_id).collect()
                    }
                    Before::Whole(state) => (new.iter())
                        .filter_map(|place| state.get(place).cloned())
                        .collect(),
                };
                self.fed.events_by_id(&ids).await?.into_values().collect()
            }
        };
        for event in events {
            if let Some((ty, key)) = event.state_tuple() {
                self.events.insert((ty, key.to_owned()), event);
            }
        }
        self.asked.extend(new);
        Ok(())
    }

    /// What is in this place.
    pub(crate) async fn get(&mut self, place: Place) -> Result<Option<&Pdu>> {
        self.read([place.clone()]).await?;
        Ok(self.events.get(&place))
    }

    /// The events that were read.
    pub(crate) fn events(&self) -> &StatePdus {
        &self.events
    }

    /// Whether this state allows the event.
    pub(crate) async fn allow(
        &mut self,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<asaroton_core::Result<()>> {
        self.allow_with(&HashMap::new(), pdu, rules).await
    }

    /// The same with `changes` made to it.
    pub(crate) async fn allow_with(
        &mut self,
        changes: &StatePdus,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<asaroton_core::Result<()>> {
        let mut wanted = match auth::auth_types(pdu, rules) {
            Ok(wanted) => wanted,
            Err(e) => return Ok(Err(e)),
        };
        wanted.push((StateEventType::RoomCreate, String::new()));
        // Those are the places that the check looks at. Should it look at another one, that is
        // read, and the check done again.
        loop {
            self.read(wanted).await?;
            let unread = RefCell::new(Vec::new());
            let verdict = auth::check_state_dependent(pdu, rules, |ty, key| {
                let place = (ty.clone(), key.to_owned());
                if let Some(change) = changes.get(&place) {
                    return Some(change.clone());
                }
                if !self.asked.contains(&place) {
                    unread.borrow_mut().push(place);
                    return None;
                }
                self.events.get(&place).cloned()
            });
            wanted = unread.into_inner();
            if wanted.is_empty() {
                return Ok(verdict);
            }
        }
    }

    /// The policy server that the room uses, by the current state (see
    /// [`asaroton_core::policy::in_use`]).
    pub(crate) async fn policy(&mut self) -> Result<Option<RoomPolicy>> {
        let place = (StateEventType::RoomPolicy, String::new());
        let named = self.get(place).await?;
        let Some(policy) = named.and_then(|event| RoomPolicy::from_content(event.content())) else {
            return Ok(None);
        };
        let store = &self.fed.services.store;
        let there = store.server_in_room(self.room_id, policy.via()).await?;
        Ok(there.then_some(policy))
    }
}

/// A state as the event in each place.
pub(crate) fn state_map(entries: Vec<CurrentStateEntry>) -> StateMap {
    (entries.into_iter())
        .map(|entry| ((entry.event_type, entry.state_key), entry.event_id))
        .collect()
}

/// What has to change for the state `now` to become `next`.
pub(crate) fn changes(now: &StateMap, next: &StateMap) -> CurrentStateDelta {
    let new = next.iter().filter(|(place, id)| now.get(place) != Some(id));
    let gone = now.keys().filter(|place| !next.contains_key(place));
    CurrentStateDelta {
        upsert: new.map(|(place, id)| (place.clone(), id.clone())).collect(),
        remove: gone.cloned().collect(),
        ..CurrentStateDelta::default()
    }
}

/// The places with another outcome in the one than in the other.
pub(crate) fn differing(one: &CurrentStateDelta, other: &CurrentStateDelta) -> Vec<Place> {
    let outcomes = |delta: &CurrentStateDelta| -> HashSet<(Place, Option<OwnedEventId>)> {
        let new = (delta.upsert.iter()).map(|(place, id)| (place.clone(), Some(id.clone())));
        let gone = delta.remove.iter().map(|place| (place.clone(), None));
        new.chain(gone).collect()
    };
    let places = outcomes(one)
        .symmetric_difference(&outcomes(other))
        .map(|(place, _)| place.clone())
        .collect::<HashSet<Place>>();
    let mut places: Vec<Place> = places.into_iter().collect();
    places.sort_unstable();
    places
}

impl Federation {
    /// The state of a group. The first time it is looked through (see [`Self::events_of_room`]).
    pub(crate) async fn state_of_group(
        &self,
        _place: &StatePlace,
        room_id: &RoomId,
        group: StateGroupId,
    ) -> Result<StateMap> {
        let state = state_map(self.services.store.state_at_group(group).await?);
        if self.known_states.is_whole(room_id, group) {
            return Ok(state);
        }
        let events = state.len();
        let state = self.events_of_room(room_id, state).await?;
        if state.len() == events {
            self.known_states.note_whole(room_id, group);
        }
        Ok(state)
    }

    /// The state before an event, whole.
    pub(crate) async fn whole_state(
        &self,
        place: &StatePlace,
        room_id: &RoomId,
        before: &Before,
    ) -> Result<StateMap> {
        match before {
            Before::Group(group) => self.state_of_group(place, room_id, *group).await,
            Before::Whole(state) => Ok(state.clone()),
        }
    }

    /// The state before an event that comes after the state of `group`. An event that is not stored
    /// is no part of it: then it is another state than that of the group, which is said nowhere.
    pub(crate) async fn before_from_group(
        &self,
        room_id: &RoomId,
        group: StateGroupId,
    ) -> Result<Before> {
        if !self.known_states.is_whole(room_id, group) {
            let place = self.services.state_place_for_event(room_id).await?;
            self.state_of_group(&place, room_id, group).await?;
        }
        Ok(Before::Group(group))
    }

    /// The events of `state` that are stored. What leads to a state keeps the rooms apart. Should an
    /// event have been stored with another room's state all the same, nothing is built on it.
    pub(crate) async fn events_of_room(
        &self,
        room_id: &RoomId,
        mut state: StateMap,
    ) -> Result<StateMap> {
        let ids: Vec<OwnedEventId> = state.values().cloned().collect();
        let mut here: HashSet<OwnedEventId> = HashSet::with_capacity(ids.len());
        for ids in ids.chunks(BATCH) {
            for (id, room) in self.services.store.rooms_of_events(ids).await? {
                if room != room_id {
                    return Err(Error::Rejected(format!(
                        "the state before it has {id}, an event of another room"
                    )));
                }
                here.insert(id);
            }
        }
        state.retain(|_, id| here.contains(id));
        Ok(state)
    }

    /// What has to change for the current state to become the one after an event: that `before` it,
    /// with the event `own` in its place. `None` if that is not known without comparing all.
    pub(crate) async fn quick_changes(
        &self,
        room_id: &RoomId,
        before: &Before,
        own: Option<&(Place, OwnedEventId)>,
    ) -> Result<Option<CurrentStateDelta>> {
        let mut known = self.known_changes(room_id, before, own).await?;
        if !cfg!(debug_assertions) {
            return Ok(known);
        }
        // Something may be written between the two: then they are the same the second time.
        for last in [false, true] {
            let Some(changes) = known else {
                return Ok(None);
            };
            let all = self.all_changes(room_id, before, own).await?;
            let places = differing(&changes, &all);
            if places.is_empty() {
                return Ok(Some(changes));
            }
            if last {
                self.known_was_wrong(room_id, before, &places);
                return Ok(Some(all));
            }
            known = self.known_changes(room_id, before, own).await?;
        }
        Ok(None)
    }

    /// `places` were written since the state of the room was known, and nothing told of it. The labs
    /// look for this line (`scripts/fedlab.py`).
    fn known_was_wrong(&self, room_id: &RoomId, before: &Before, places: &[Place]) {
        let settled = self.known_states.settled(room_id);
        tracing::error!(
            %room_id, ?before, ?settled, ?places,
            "what was known of the room's state does not hold"
        );
        #[cfg(test)]
        self.known_states.was_wrong();
    }

    /// The same as [`Self::quick_changes`] by what the store tells of, and nothing else.
    pub(crate) async fn known_changes(
        &self,
        room_id: &RoomId,
        before: &Before,
        own: Option<&(Place, OwnedEventId)>,
    ) -> Result<Option<CurrentStateDelta>> {
        let Some(places) = self.known_differences(room_id, before).await? else {
            return Ok(None);
        };
        let mut delta = CurrentStateDelta::default();
        for Compared { place, then, now } in places {
            if then == now || own.is_some_and(|(own, _)| *own == place) {
                continue;
            }
            match then {
                Some(id) => delta.upsert.push((place, id)),
                None => delta.remove.push(place),
            }
        }
        if let Some((place, id)) = own {
            let store = &self.services.store;
            let now = store.current_state_event(room_id, &place.0, &place.1);
            if now.await?.as_ref() != Some(id) {
                delta.upsert.push((place.clone(), id.clone()));
            }
        }
        Ok(Some(delta))
    }

    /// The same by comparing all of both states.
    async fn all_changes(
        &self,
        room_id: &RoomId,
        before: &Before,
        own: Option<&(Place, OwnedEventId)>,
    ) -> Result<CurrentStateDelta> {
        let place = self.services.state_place_for_event(room_id).await?;
        let mut after = self.whole_state(&place, room_id, before).await?;
        if let Some((place, id)) = own {
            after.insert(place.clone(), id.clone());
        }
        let now = state_map(self.services.store.current_state(room_id).await?);
        Ok(changes(&now, &after))
    }

    /// The places where the current state may differ from the one before an event. `None` if that is
    /// not known.
    pub(crate) async fn known_differences(
        &self,
        room_id: &RoomId,
        before: &Before,
    ) -> Result<Option<Vec<Compared>>> {
        let Before::Group(group) = before else {
            return Ok(None);
        };
        let store = &self.services.store;
        let settled = self.known_states.settled(room_id);
        let Some(settled) = settled.filter(|settled| settled.group == *group) else {
            return Ok(None);
        };
        let Some(mut places) = store.state_changed_since(room_id, settled.as_of) else {
            return Ok(None);
        };
        places.retain(|place| !settled.but.contains(place));
        let few = settled.but.is_empty();
        places.extend(settled.but);
        if places.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let then = if few {
            store.state_at_group_filtered(*group, &places).await?
        } else if let Some(then) = store.state_near(*group, &places).await? {
            then
        } else {
            return Ok(None);
        };
        let mut then = state_map(then);
        let now = store.current_state_pdus_for(room_id, &places).await?;
        let mut now = state_map_from_pdus(now.iter().map(|event| &event.pdu));
        let compared = places.into_iter().map(|place| Compared {
            then: then.remove(&place),
            now: now.remove(&place),
            place,
        });
        Ok(Some(compared.collect()))
    }
}
