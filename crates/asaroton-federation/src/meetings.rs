//! Where branches of a room come together: which state group came out of which.
//!
//! Every event that cites the same branches asks for the same state, and to work that out takes the
//! whole state of each branch. So the answer is remembered, as numbers of groups only, and only when
//! what came out is that of a group.
//!
//! It follows from three things. The states of the branches: a group keeps its state. The version of
//! the room, which it keeps. And the events that the resolution looked at, which can change: a
//! redaction takes most of the content away, one that was rejected passes its checks later on.
//! Whoever writes an event has it taken out of the [event cache](crate::event_cache), and by the
//! same call an answer for which it was looked at counts no more. If one was not here to be looked
//! at, the answer is not remembered. The links between the events, by which the chains are found,
//! stay what they are.
//!
//! In a room of version 1 the order of the branches counts too: there nothing is remembered.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::{BuildHasher, RandomState},
    sync::atomic::{AtomicU64, Ordering},
};

use asaroton_store::StateGroupId;
use parking_lot::Mutex;
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId};

/// Of how many rooms answers are remembered. Beyond that it begins anew.
const MAX_ROOMS: usize = 500;
/// How many of one room. The oldest goes.
const MAX_ANSWERS: usize = 8;
/// An answer for which more events were looked at is not remembered.
const MAX_LOOKED_AT: usize = 1_000;
/// Over how many places the events are spread that note when one was written. An answer that shares
/// one with another event is only worked out once more than it need be.
const PLACES: usize = 16_384;

#[derive(Debug)]
pub(crate) struct Meetings {
    rooms: Mutex<HashMap<OwnedRoomId, VecDeque<Answer>>>,
    /// Counts what is written.
    now: AtomicU64,
    /// When an event was written last, of those whose ID has the number's place as hash.
    written: Box<[AtomicU64]>,
    /// What was looked at before this does not count.
    all_written: AtomicU64,
    hasher: RandomState,
    /// How often an answer was there.
    #[cfg(test)]
    pub(crate) found: std::sync::atomic::AtomicUsize,
}

/// What an answer rests on.
#[derive(Clone, Debug)]
pub(crate) struct Met {
    /// The branches, in order.
    groups: Vec<StateGroupId>,
    /// When the events were looked at, or before that.
    as_of: u64,
    /// The places of the events that were looked at.
    looked_at: Vec<usize>,
}

#[derive(Debug)]
struct Answer {
    met: Met,
    group: StateGroupId,
}

impl Default for Meetings {
    fn default() -> Self {
        Self {
            rooms: Mutex::default(),
            now: AtomicU64::new(0),
            written: (0..PLACES).map(|_| AtomicU64::new(0)).collect(),
            all_written: AtomicU64::new(0),
            hasher: RandomState::new(),
            #[cfg(test)]
            found: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl Meetings {
    /// To be asked for before a resolution looks at events.
    pub(crate) fn now(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    /// The group whose state is that of the room where branches with these states come together.
    pub(crate) fn group_of(
        &self,
        room_id: &RoomId,
        groups: impl IntoIterator<Item = StateGroupId>,
    ) -> Option<StateGroupId> {
        let groups = in_order(groups);
        let mut rooms = self.rooms.lock();
        let answers = rooms.get_mut(room_id)?;
        answers.retain(|answer| self.holds(&answer.met));
        let answer = answers.iter().find(|answer| answer.met.groups == groups)?;
        #[cfg(test)]
        self.found.fetch_add(1, Ordering::SeqCst);
        Some(answer.group)
    }

    /// What an answer for these branches rests on, `looked_at` being the events that the resolution
    /// asked for, all of them after `as_of`.
    pub(crate) fn met(
        &self,
        groups: impl IntoIterator<Item = StateGroupId>,
        looked_at: &HashSet<OwnedEventId>,
        as_of: u64,
    ) -> Option<Met> {
        (looked_at.len() <= MAX_LOOKED_AT).then(|| Met {
            groups: in_order(groups),
            as_of,
            looked_at: looked_at.iter().map(|id| self.place(id)).collect(),
        })
    }

    /// The state that came out is that of `group`.
    pub(crate) fn remember(&self, room_id: &RoomId, met: Met, group: StateGroupId) {
        let mut rooms = self.rooms.lock();
        if rooms.len() >= MAX_ROOMS && !rooms.contains_key(room_id) {
            rooms.clear();
        }
        let answers = rooms.entry(room_id.to_owned()).or_default();
        answers.retain(|answer| answer.met.groups != met.groups);
        answers.push_back(Answer { met, group });
        if answers.len() > MAX_ANSWERS {
            answers.pop_front();
        }
    }

    /// The event was written, or may have been.
    pub(crate) fn written(&self, id: &EventId) {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.written[self.place(id)].fetch_max(now, Ordering::SeqCst);
    }

    /// A room was deleted or is joined anew: the number of a group may be that of another one now.
    pub(crate) fn forget(&self) {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.all_written.fetch_max(now, Ordering::SeqCst);
        self.rooms.lock().clear();
    }

    /// Whether nothing was written since that it rests on.
    fn holds(&self, met: &Met) -> bool {
        let before = |written: &AtomicU64| written.load(Ordering::SeqCst) <= met.as_of;
        before(&self.all_written) && (met.looked_at.iter()).all(|at| before(&self.written[*at]))
    }

    fn place(&self, id: &EventId) -> usize {
        let place = self.hasher.hash_one(id) % PLACES as u64;
        usize::try_from(place).unwrap_or_default()
    }
}

fn in_order(groups: impl IntoIterator<Item = StateGroupId>) -> Vec<StateGroupId> {
    let mut groups: Vec<StateGroupId> = groups.into_iter().collect();
    groups.sort_unstable();
    groups.dedup();
    groups
}

#[cfg(test)]
mod tests {
    use ruma::{event_id, room_id};

    use super::*;

    fn events(ids: &[&EventId]) -> HashSet<OwnedEventId> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    #[test]
    fn an_answer_holds_until_an_event_it_rests_on_is_written() {
        let (room, other) = (room_id!("!r:x"), room_id!("!other:x"));
        let (one, two) = (event_id!("$one"), event_id!("$two"));
        let meetings = Meetings::default();
        // One that does not share its place with those two.
        let unrelated = (0..100)
            .map(|n| OwnedEventId::try_from(format!("$n{n}")).unwrap())
            .find(|id| {
                ![one, two]
                    .map(|id| meetings.place(id))
                    .contains(&meetings.place(id))
            })
            .unwrap();
        let met = |groups: [StateGroupId; 2]| {
            let met = meetings.met(groups, &events(&[one, two]), meetings.now());
            met.unwrap()
        };
        meetings.remember(room, met([7, 5]), 9);
        meetings.written(&unrelated);
        assert_eq!(meetings.group_of(room, [5, 7, 5]), Some(9));
        assert_eq!(meetings.group_of(room, [5, 7, 6]), None);
        assert_eq!(meetings.group_of(room, [5]), None);
        assert_eq!(meetings.group_of(other, [5, 7]), None);
        meetings.written(two);
        assert_eq!(meetings.group_of(room, [5, 7]), None);

        // Written while the answer was worked out.
        let before = met([5, 7]);
        meetings.written(one);
        meetings.remember(room, before, 9);
        assert_eq!(meetings.group_of(room, [5, 7]), None);

        let before = met([5, 7]);
        meetings.remember(room, before.clone(), 10);
        assert_eq!(meetings.group_of(room, [5, 7]), Some(10));
        meetings.forget();
        assert_eq!(meetings.group_of(room, [5, 7]), None);
        meetings.remember(room, before, 10);
        assert_eq!(meetings.group_of(room, [5, 7]), None);
    }

    #[test]
    fn it_remembers_a_few_answers_of_many_rooms() {
        let meetings = Meetings::default();
        let met = |n| meetings.met([n, n + 1], &HashSet::new(), 0).unwrap();
        let room = room_id!("!r:x");
        let most = StateGroupId::try_from(MAX_ANSWERS).unwrap();
        for n in 0..=most {
            meetings.remember(room, met(n), 100 + n);
        }
        assert_eq!(meetings.group_of(room, [0, 1]), None);
        assert_eq!(meetings.group_of(room, [1, 2]), Some(101));
        assert_eq!(meetings.group_of(room, [most, most + 1]), Some(100 + most));
        for n in 0..=MAX_ROOMS {
            let room = OwnedRoomId::try_from(format!("!r{n}:x")).unwrap();
            meetings.remember(&room, met(1), 1);
        }
        assert!(meetings.rooms.lock().len() <= MAX_ROOMS);

        let id = |n| OwnedEventId::try_from(format!("$n{n}")).unwrap();
        let many: HashSet<OwnedEventId> = (0..=MAX_LOOKED_AT).map(id).collect();
        assert!(meetings.met([1, 2], &many, 0).is_none());
    }
}
