//! The states of branches of a room, told by what differs between them.
//!
//! Branches mostly parted a little while ago, and since then each has changed a few places. The
//! state of a large room has an entry for everybody who ever was in it. So the store is asked where
//! the branches have their last state group in common, and what each has changed since then
//! ([`StateStore::branches`](asaroton_store::StateStore::branches)). Resolving them takes that, and
//! some places of what they share, which are looked up as they are asked for.
//!
//! What they share is read whole, once, when looking places up would take longer, or when that is
//! what somebody needs. When they have nothing in common near by, their whole states have to tell.
//!
//! A build with debug assertions, as every test and lab runs one, reads the whole states each time
//! as well and resolves those ([`Federation::resolve_parted`]).

use std::{collections::HashMap, sync::Arc};

use asaroton_core::{
    Pdu,
    state::{StateMap, needs_state_res_v1, state_map_from_pdus},
};
use asaroton_service::whole_states::StatePlace;
use asaroton_store::{Branches, CurrentStateEntry, StateGroupId, StoredEvent};
use async_trait::async_trait;
use parking_lot::Mutex;
use ruma::{OwnedEventId, RoomId, room_version_rules::RoomVersionRules};
use tokio::sync::OnceCell;

use crate::{
    Federation, Result,
    around::{Before, Place, changes, state_map},
    receive::{LookedAt, NextState, Settles, without_spare},
    state_res::Shared,
    tips::States,
};

/// How many places are looked up one by one of what the branches share, over all.
const MOST_PLACES: usize = 1_000;

/// The states of some branches.
pub(crate) struct Parted<'a> {
    /// Of each branch what it has in every place in which one of them differs from the others. They
    /// can have the same in some.
    pub states: States,
    /// The group that each of them comes from.
    pub from: Vec<StateGroupId>,
    /// The rest.
    pub shared: Common<'a>,
}

/// The state of the group in which the branches parted.
pub(crate) struct Common<'a> {
    fed: &'a Federation,
    room_id: &'a RoomId,
    pub group: StateGroupId,
    /// What is known to be in some places of it, or not to be there.
    known: Mutex<HashMap<Place, Option<OwnedEventId>>>,
    /// All of it, with the place for reading that.
    all: OnceCell<(StatePlace, Arc<StateMap>)>,
}

fn entry(entry: CurrentStateEntry) -> (Place, OwnedEventId) {
    ((entry.event_type, entry.state_key), entry.event_id)
}

#[async_trait]
impl Shared for Common<'_> {
    async fn at(&self, places: &[Place]) -> Result<StateMap> {
        if self.all.get().is_none() {
            let (unknown, over) = {
                let known = self.known.lock();
                let unknown = places.iter().filter(|place| !known.contains_key(*place));
                let unknown: Vec<Place> = unknown.cloned().collect();
                let over = known.len() + unknown.len() > MOST_PLACES;
                (unknown, over)
            };
            if !unknown.is_empty() {
                let store = &self.fed.services.store;
                let near = if over {
                    None
                } else {
                    store.state_near(self.group, &unknown).await?
                };
                match near {
                    Some(near) => {
                        let mut known = self.known.lock();
                        known.extend(unknown.into_iter().map(|place| (place, None)));
                        known.extend(near.into_iter().map(entry).map(|(at, id)| (at, Some(id))));
                    }
                    None => {
                        self.all().await?;
                    }
                }
            }
        }
        if let Some((_, all)) = self.all.get() {
            let there = places.iter().filter_map(|place| all.get_key_value(place));
            return Ok(there.map(|(at, id)| (at.clone(), id.clone())).collect());
        }
        let known = self.known.lock();
        let there = (places.iter())
            .filter_map(|place| Some((place.clone(), known.get(place)?.clone()?)))
            .collect();
        Ok(there)
    }

    async fn places_of(&self, ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, Place)>> {
        let events = self.fed.services.store.places_of(ids).await?;
        let events = events.into_iter().map(entry);
        Ok(events.map(|(place, id)| (id, place)).collect())
    }

    async fn last(&self) -> Result<StateMap> {
        let last = self.fed.services.store.last_set(self.group).await?;
        Ok(state_map(last))
    }

    async fn all(&self) -> Result<Arc<StateMap>> {
        let read = async || {
            let place = self.fed.services.state_place_for_event(self.room_id);
            let place = place.await?;
            let store = &self.fed.services.store;
            let all = state_map(store.state_at_group(self.group).await?);
            Ok::<_, crate::Error>((place, Arc::new(all)))
        };
        let (_, all) = self.all.get_or_try_init(read).await?;
        Ok(Arc::clone(all))
    }
}

impl<'a> Common<'a> {
    fn new(fed: &'a Federation, room_id: &'a RoomId, group: StateGroupId) -> Self {
        Self {
            fed,
            room_id,
            group,
            known: Mutex::default(),
            all: OnceCell::new(),
        }
    }
}

/// An event that is being taken in, with what is known of the room.
#[derive(Clone, Copy)]
pub(crate) struct Taken<'a> {
    pub pdu: &'a Pdu,
    /// Its own place, if it is a state event.
    pub own: Option<&'a (Place, OwnedEventId)>,
    /// The tips of the room with it, and those of them that are stored.
    pub tips: &'a [OwnedEventId],
    pub others: &'a [StoredEvent],
    /// A position that was handed out before anything was read.
    pub as_of: i64,
}

impl Parted<'_> {
    /// Makes sure that all of them tell what they have in these places.
    pub(crate) async fn tell(&mut self, places: impl IntoIterator<Item = Place>) -> Result<()> {
        let maps = &mut self.states.maps;
        let mut places: Vec<Place> = places.into_iter().collect();
        places.retain(|place| !maps.iter().any(|map| map.contains_key(place)));
        for (place, id) in self.shared.at(&places).await? {
            for map in maps.iter_mut() {
                map.insert(place.clone(), id.clone());
            }
        }
        Ok(())
    }

    /// The whole state that has these events in the places in which the branches differ.
    pub(crate) async fn whole(&self, state: &StateMap) -> Result<StateMap> {
        Ok(self.with_rest(&*self.shared.all().await?, state))
    }

    fn with_rest(&self, all: &StateMap, state: &StateMap) -> StateMap {
        let mut whole = all.clone();
        for place in self.states.maps.iter().flat_map(|map| map.keys()) {
            whole.remove(place);
        }
        whole.extend(state.iter().map(|(at, id)| (at.clone(), id.clone())));
        whole
    }
}

impl Federation {
    /// The states of these groups of a room by what differs. `None` when they do not go back to one
    /// group near by.
    pub(crate) async fn parted<'a>(
        &'a self,
        room_id: &'a RoomId,
        groups: &[StateGroupId],
    ) -> Result<Option<Parted<'a>>> {
        let Some(Branches { meet, changed }) = self.services.store.branches(groups).await? else {
            return Ok(None);
        };
        let shared = Common::new(self, room_id, meet);
        // What one of them changed and another did not is there as it was.
        let mut places: Vec<Place> = changed.iter().flat_map(HashMap::keys).cloned().collect();
        places.sort_unstable();
        places.dedup();
        places.retain(|place| !changed.iter().all(|changed| changed.contains_key(place)));
        let before = shared.at(&places).await?;
        let mut states = States::default();
        for (group, changed) in groups.iter().zip(changed) {
            let mut map = before.clone();
            map.extend(changed);
            states.push(Some(*group), map);
        }
        Ok(Some(Parted {
            states,
            from: groups.to_vec(),
            shared,
        }))
    }

    /// What the state of the room has where these branches come together, in the places in which
    /// they differ, and in others where something came that none of them has.
    pub(crate) async fn resolve_parted(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        parted: &Parted<'_>,
        pinned: &[Pdu],
    ) -> Result<(StateMap, Option<LookedAt>)> {
        let maps = parted.states.maps.as_slice();
        if let [only] = maps {
            return Ok((only.clone(), None));
        }
        #[cfg(test)]
        (self.known_states.by_differences).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let shared: Option<&dyn Shared> = Some(&parted.shared);
        let mut found = self
            .resolve_states(room_id, rules, maps, shared, pinned)
            .await?;
        if cfg!(debug_assertions) {
            let agree = async |state: &StateMap| {
                self.whole_states_agree(room_id, rules, parted, pinned, state)
                    .await
            };
            if !agree(&found.0).await? {
                // An event may have been written between the two: then it is there the second time.
                found = self
                    .resolve_states(room_id, rules, maps, shared, pinned)
                    .await?;
                if !agree(&found.0).await? {
                    self.differences_were_wrong(room_id, &parted.from);
                }
            }
        }
        Ok(found)
    }

    /// Which of these state events, which came late, belong in a state and are not there: those that
    /// win where it meets a branch that has them. In rooms of version 1 the last branch counts,
    /// whatever it has, so there they only fill places that are empty.
    pub(crate) async fn late_that_hold(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        state: &Before,
        late: &[Pdu],
    ) -> Result<Vec<Pdu>> {
        let mut hold = state_map_from_pdus(late);
        let places: Vec<Place> = hold.keys().cloned().collect();
        let (there, shared) = match state {
            Before::Group(group) => {
                let shared = Common::new(self, room_id, *group);
                (shared.at(&places).await?, Some(shared))
            }
            Before::Whole(all) => (all.clone(), None),
        };
        hold.retain(|place, id| there.get(place) != Some(id));
        if needs_state_res_v1(rules) {
            hold.retain(|place, _| !there.contains_key(place));
        } else if !hold.is_empty() {
            let mut states = States::default();
            let mut with_late = there.clone();
            with_late.extend(hold.clone());
            states.push(state.group(), there);
            states.push(None, with_late);
            let resolved = match shared {
                Some(shared) => {
                    let from = vec![shared.group; 2];
                    let parted = Parted {
                        states,
                        from,
                        shared,
                    };
                    self.resolve_parted(room_id, rules, &parted, late).await?.0
                }
                None => self.resolve_all(room_id, rules, &states, late).await?,
            };
            hold.retain(|place, id| resolved.get(place) == Some(id));
        }
        let mut late = late.to_vec();
        late.retain(|event| hold.values().any(|id| id == event.event_id()));
        Ok(late)
    }

    /// The labs look for this line (`scripts/fedlab.py`).
    #[cfg_attr(not(test), expect(clippy::unused_self))]
    pub(crate) fn differences_were_wrong(&self, room_id: &RoomId, groups: &[StateGroupId]) {
        tracing::error!(%room_id, ?groups, "what was known of the room's state does not hold");
        #[cfg(test)]
        self.known_states.was_wrong();
    }

    /// Whether the whole states of the branches are what they are told to be, and `state` comes out
    /// of them.
    async fn whole_states_agree(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        parted: &Parted<'_>,
        pinned: &[Pdu],
        state: &StateMap,
    ) -> Result<bool> {
        // What was read whole keeps its place, and there is one. What is read here for the check
        // is not kept, so that all goes on as without it.
        let another = Common::new(self, room_id, parted.shared.group);
        let shared = match parted.shared.all.get() {
            Some(_) => &parted.shared,
            None => &another,
        };
        let all = shared.all().await?;
        let mut states = States::default();
        for (group, told) in parted.from.iter().zip(&parted.states.maps) {
            let mut whole = state_map(self.services.store.state_at_group(*group).await?);
            for event in pinned {
                if let Some((ty, key)) = event.state_tuple() {
                    let place = (ty, key.to_owned());
                    if told.get(&place).is_some_and(|id| id == event.event_id()) {
                        whole.insert(place, event.event_id().to_owned());
                    }
                }
            }
            if whole != parted.with_rest(&all, told) {
                return Ok(false);
            }
            states.push(None, whole);
        }
        let expected = self.resolve_all(room_id, rules, &states, pinned).await?;
        Ok(expected == parted.with_rest(&all, state))
    }

    /// What becomes of the room with an event that leaves it with several branches, from what differs
    /// between them and the current state. `None` when that is not known without the whole states.
    pub(crate) async fn next_by_differences(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        before: &Before,
        event: Taken<'_>,
    ) -> Result<Option<NextState>> {
        let store = &self.services.store;
        let Some(before) = before.group() else {
            return Ok(None);
        };
        // The current state is that of this group, but for these places.
        let Some(settled) = self.known_states.settled(room_id) else {
            return Ok(None);
        };
        let Some(mut written) = store.state_changed_since(room_id, settled.as_of) else {
            return Ok(None);
        };
        written.extend(settled.but);
        written.sort_unstable();
        written.dedup();

        // The branches, each once and in the order of their whole states (`new_current_state`):
        // in rooms of version 1 the last one counts. That of the event goes first. After a state
        // event it is none of the others, whatever its group is.
        let mut groups = vec![before];
        let apart = usize::from(event.own.is_some());
        for tip in event.tips {
            let other = event.others.iter().find(|other| other.event_id() == tip);
            let Some(group) = other.and_then(|other| other.state_group) else {
                continue;
            };
            if let Some(at) = groups[apart..].iter().position(|there| *there == group) {
                groups.remove(apart + at);
            }
            groups.push(group);
        }
        groups.push(settled.group);
        let Some(mut parted) = self.parted(room_id, &groups).await? else {
            return Ok(None);
        };
        let own = event.own.map(|(place, _)| place);
        parted.tell(written.iter().chain(own).cloned()).await?;
        parted.from.pop();
        parted.states.groups.pop();
        let mut now = parted.states.maps.pop().unwrap_or_default();
        let mut pinned: &[Pdu] = &[];
        let States { maps, groups } = &mut parted.states;
        if let (Some((place, id)), Some(map), Some(group)) =
            (event.own, maps.first_mut(), groups.first_mut())
        {
            map.insert(place.clone(), id.clone());
            *group = None;
            pinned = std::slice::from_ref(event.pdu);
        }

        let resolved = self.resolve_parted(room_id, rules, &parted, pinned).await?;
        let (state, looked_at) = resolved;
        let states = &parted.states;
        for stored in store.current_state_pdus_for(room_id, &written).await? {
            if let Some((ty, key)) = stored.pdu.state_tuple() {
                let place = (ty, key.to_owned());
                written.retain(|written| *written != place);
                now.insert(place, stored.pdu.event_id().to_owned());
            }
        }
        // What is left of those is no longer there.
        for place in &written {
            now.remove(place);
        }
        let group = states.group_of(&state);
        if let Some(group) = group {
            let met = self.met(states, looked_at);
            self.remember_meeting(room_id, met.as_ref(), group);
        }
        let own_group = event.own.is_none().then_some(before);
        #[cfg(test)]
        (self.known_states.next_by_differences).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(NextState {
            delta: changes(&now, &state),
            tips: without_spare(event.tips, event.others, states, &state, own_group),
            settles: Settles::near(states, &state, event.as_of),
        }))
    }
}
