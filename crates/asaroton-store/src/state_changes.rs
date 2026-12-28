//! Which state of which room changed lately.
//!
//! A sync has to say what changed in a room's current state since the client's position. The
//! state groups do not tell: the current state also changes without a new group for the room's
//! newest event (state resolution, state that arrives later, a leave that only this server
//! has). Comparing the whole state each time finds everything, and in a room with thousands of
//! members it is thousands of rows for each client and each message.
//!
//! So every write of the current state is noted here, with the keys it writes. All of them go
//! through the functions of the stores that store events, change a room's state or purge a room.
//! A write is noted before it is committed ([`StateChanges::write`]), and counts for every reader
//! until its place among the positions of the events stream is known ([`Noted::done`]). That
//! place lies above every position that a reader had before the write was over: a reader that did
//! not see the change yet asks again from below it.
//!
//! What is not known here is said to be unknown (`None`), and the reader compares everything:
//! positions from before this process, and those that lie before what is kept.
//!
//! All of this lives in the process: Asaroton runs as one process per database.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use ruma::{OwnedRoomId, RoomId, events::StateEventType};

use crate::types::{EventState, PersistEvent, PersistedEvent};

/// The type and state key of a state event.
type Key = (StateEventType, String);

/// With more keys than this, all of a room's state counts as changed.
const MOST_KEYS: usize = 500;

/// How many keys are kept, of all rooms together.
const MOST_KEPT: usize = 50_000;

/// A write that ended without a word (an error, a caller that was dropped) may have been
/// committed in that moment, or be so later: when the disk has stalled, the database goes on with
/// it once the disk does. Disks were seen to stall for a minute. So the write counts as under way
/// for as long as one that hangs does (`PATIENCE` in `postgres::streams`).
const UNSURE: Duration = Duration::from_mins(2);

/// What a write changes in a room.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Changed {
    Keys(HashSet<Key>),
    Everything,
}

impl Changed {
    fn add(&mut self, keys: impl IntoIterator<Item = Key>) {
        if let Self::Keys(all) = self {
            all.extend(keys);
            if all.len() > MOST_KEYS {
                *self = Self::Everything;
            }
        }
    }

    /// How much of [`MOST_KEPT`] it takes.
    fn weight(&self) -> usize {
        match self {
            Self::Keys(keys) => keys.len().max(1),
            Self::Everything => 1,
        }
    }
}

#[derive(Debug)]
struct UnderWay {
    rooms: Vec<(OwnedRoomId, Changed)>,
    /// When it ended without a word.
    unsure_since: Option<Instant>,
}

#[derive(Debug, Default)]
struct State {
    /// The first position that was handed out. What changed up to there is not known.
    first: Option<i64>,
    /// The highest place among the changes that are no longer kept.
    dropped: i64,
    /// The highest position that was handed out or written.
    reached: i64,
    next: u64,
    under_way: BTreeMap<u64, UnderWay>,
    /// The changes of each room with their places, which never go down.
    done: HashMap<OwnedRoomId, VecDeque<(i64, Changed)>>,
    /// The rooms of `done` in the order of their changes, oldest first.
    order: VecDeque<OwnedRoomId>,
    kept: usize,
}

impl State {
    /// Gives a write its place: `position`, or right above what was reached when that is no
    /// lower. A reader may have passed the position by then without seeing the change.
    fn place(&mut self, rooms: Vec<(OwnedRoomId, Changed)>, position: i64) {
        let place = position.max(self.reached.saturating_add(1));
        self.reached = self.reached.max(position);
        for (room, changed) in rooms {
            self.kept += changed.weight();
            self.order.push_back(room.clone());
            self.done
                .entry(room)
                .or_default()
                .push_back((place, changed));
        }
        while self.kept > MOST_KEPT {
            let Some(room) = self.order.pop_front() else {
                break;
            };
            let Some(changes) = self.done.get_mut(&room) else {
                continue;
            };
            if let Some((place, changed)) = changes.pop_front() {
                self.kept -= changed.weight();
                self.dropped = self.dropped.max(place);
            }
            if changes.is_empty() {
                self.done.remove(&room);
            }
        }
    }

    /// Gives the writes that ended without a word their places when their time is over.
    fn settle(&mut self) {
        let over: Vec<u64> = self
            .under_way
            .iter()
            .filter(|(_, write)| write.unsure_since.is_some_and(|at| at.elapsed() >= UNSURE))
            .map(|(number, _)| *number)
            .collect();
        for number in over {
            if let Some(write) = self.under_way.remove(&number) {
                self.place(write.rooms, 0);
            }
        }
    }
}

/// See the module documentation.
#[derive(Clone, Debug, Default)]
pub(crate) struct StateChanges(Arc<Mutex<State>>);

impl StateChanges {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `position` is handed out as the end of the events stream. To be called before anything
    /// is read as of that position.
    pub(crate) fn handed_out(&self, position: i64) {
        let mut state = self.state();
        state.first.get_or_insert(position);
        state.reached = state.reached.max(position);
    }

    /// The position as of which state is read from now on, for who asks for the changes after it
    /// ([`Self::since`]). A write that is not over gets its place above it, and is told of. One that
    /// is over can be told of all the same. `None` as long as no position was handed out.
    pub(crate) fn now(&self) -> Option<i64> {
        let state = self.state();
        state.first.map(|_| state.reached)
    }

    /// Notes what storing these events changes. To be called before the transaction begins, and
    /// the returned value kept until it is over.
    pub(crate) fn write(&self, events: &[PersistEvent]) -> Noted {
        let mut rooms: Vec<(OwnedRoomId, Changed)> = Vec::new();
        for event in events {
            let delta = event.current_state_delta.as_ref();
            // Storing it can also move an event that is part of the state to a new position.
            let itself = (delta.is_some()
                || !(event.backfilled || matches!(event.state, EventState::Outlier)))
            .then(|| event.pdu.state_tuple())
            .flatten()
            .map(|(ty, key)| (ty, key.to_owned()));
            let keys: Vec<Key> = delta
                .into_iter()
                .flat_map(|d| d.upsert.iter().map(|(key, _)| key).chain(&d.remove))
                .cloned()
                .chain(itself)
                .collect();
            if keys.is_empty() {
                continue;
            }
            let room = event.pdu.room_id();
            let at = rooms.iter().position(|(id, _)| id == room);
            let at = at.unwrap_or_else(|| {
                rooms.push((room.to_owned(), Changed::Keys(HashSet::new())));
                rooms.len() - 1
            });
            rooms[at].1.add(keys);
        }
        self.note(rooms)
    }

    /// The same for a write that may change any state of the room.
    pub(crate) fn write_all(&self, room: &RoomId) -> Noted {
        self.note(vec![(room.to_owned(), Changed::Everything)])
    }

    fn note(&self, rooms: Vec<(OwnedRoomId, Changed)>) -> Noted {
        let number = (!rooms.is_empty()).then(|| {
            let mut state = self.state();
            state.settle();
            state.next += 1;
            let number = state.next;
            let write = UnderWay {
                rooms,
                unsure_since: None,
            };
            state.under_way.insert(number, write);
            number
        });
        Noted {
            changes: self.clone(),
            number,
        }
    }

    /// The state keys of `room` that may have changed for who read its state as of position
    /// `since`; `None` if that is not known.
    pub(crate) fn since(&self, room: &RoomId, since: i64) -> Option<Vec<Key>> {
        let mut state = self.state();
        state.settle();
        let known = |first: i64| since > first.max(state.dropped);
        if !state.first.is_some_and(known) {
            return None;
        }
        let under_way = state
            .under_way
            .values()
            .flat_map(|write| &write.rooms)
            .filter(|(id, _)| id == room)
            .map(|(_, changed)| changed);
        let done = state
            .done
            .get(room)
            .into_iter()
            .flat_map(|changes| changes.iter().rev())
            .take_while(|(place, _)| *place > since)
            .map(|(_, changed)| changed);
        let mut all = Changed::Keys(HashSet::new());
        for changed in under_way.chain(done) {
            match changed {
                Changed::Keys(keys) => all.add(keys.iter().cloned()),
                Changed::Everything => return None,
            }
        }
        match all {
            Changed::Keys(keys) => Some(keys.into_iter().collect()),
            Changed::Everything => None,
        }
    }
}

/// The highest position among events that were stored together.
pub(crate) fn highest(stored: &[PersistedEvent]) -> i64 {
    stored.iter().map(|e| e.stream_ordering).max().unwrap_or(0)
}

/// A write of state that is under way.
#[must_use]
pub(crate) struct Noted {
    changes: StateChanges,
    number: Option<u64>,
}

impl Noted {
    /// The write is committed. `position` is the highest that it gave to an event.
    pub(crate) fn done(mut self, position: i64) {
        if let Some(number) = self.number.take() {
            let mut state = self.changes.state();
            if let Some(write) = state.under_way.remove(&number) {
                state.place(write.rooms, position);
            }
        }
    }
}

impl Drop for Noted {
    fn drop(&mut self) {
        if let Some(number) = self.number
            && let Some(write) = self.changes.state().under_way.get_mut(&number)
        {
            write.unsure_since = Some(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic() -> Vec<Key> {
        vec![(StateEventType::RoomTopic, String::new())]
    }

    fn write(changes: &StateChanges, room: &RoomId, keys: Vec<Key>) -> Noted {
        let mut changed = Changed::Keys(HashSet::new());
        changed.add(keys);
        changes.note(vec![(room.to_owned(), changed)])
    }

    fn members(range: std::ops::Range<usize>) -> Vec<Key> {
        range
            .map(|n| (StateEventType::RoomMember, format!("@user{n}:example.org")))
            .collect()
    }

    #[test]
    fn a_change_is_told_to_who_read_before_it() {
        let changes = StateChanges::default();
        let (room, other) = (
            ruma::owned_room_id!("!a:b.c"),
            ruma::owned_room_id!("!d:b.c"),
        );
        changes.handed_out(10);
        write(&changes, &room, topic()).done(11);
        assert_eq!(changes.since(&room, 10), None);
        changes.handed_out(12);
        write(&changes, &room, members(0..1)).done(13);
        assert_eq!(changes.since(&room, 11), Some(members(0..1)));
        assert_eq!(changes.since(&room, 13), Some(vec![]));
        assert_eq!(changes.since(&other, 11), Some(vec![]));
    }

    #[test]
    fn who_reads_now_is_told_of_all_that_is_not_over() {
        let changes = StateChanges::default();
        let room = ruma::owned_room_id!("!a:b.c");
        assert_eq!(changes.now(), None);
        changes.handed_out(10);
        write(&changes, &room, topic()).done(12);
        let now = changes.now().unwrap();
        assert_eq!((now, changes.since(&room, now)), (12, Some(vec![])));

        // A write with a lower number is committed before the read, and one after it.
        let before = write(&changes, &room, members(0..1));
        assert_eq!(changes.now(), Some(now));
        assert_eq!(changes.since(&room, now), Some(members(0..1)));
        before.done(11);
        assert_eq!(changes.since(&room, now), Some(members(0..1)));
        changes.handed_out(20);
        let now = changes.now().unwrap();
        assert_eq!((now, changes.since(&room, now)), (20, Some(vec![])));
        write(&changes, &room, topic()).done(15);
        assert_eq!(changes.since(&room, now), Some(topic()));
    }

    /// A reader has position 12 when the write that got number 12 is not over: it asks again
    /// from 12, and is told.
    #[test]
    fn a_write_that_ends_late_is_placed_after_who_missed_it() {
        let changes = StateChanges::default();
        let room = ruma::owned_room_id!("!a:b.c");
        changes.handed_out(1);
        let late = write(&changes, &room, topic());
        changes.handed_out(12);
        assert_eq!(changes.since(&room, 12), Some(topic()));
        late.done(12);
        assert_eq!(changes.since(&room, 12), Some(topic()));
        changes.handed_out(13);
        assert_eq!(changes.since(&room, 13), Some(vec![]));
    }

    #[test]
    fn a_write_without_a_position_or_an_outcome_counts() {
        let changes = StateChanges::default();
        let room = ruma::owned_room_id!("!a:b.c");
        changes.handed_out(1);
        changes.handed_out(5);
        write(&changes, &room, topic()).done(-3);
        assert_eq!(changes.since(&room, 5), Some(topic()));
        assert_eq!(changes.since(&room, 6), Some(vec![]));
        drop(write(&changes, &room, topic()));
        assert_eq!(changes.since(&room, 1000), Some(topic()));
    }

    #[test]
    fn many_changes_are_the_whole_state() {
        let changes = StateChanges::default();
        let room = ruma::owned_room_id!("!a:b.c");
        changes.handed_out(1);
        write(&changes, &room, members(0..MOST_KEYS)).done(2);
        write(&changes, &room, members(MOST_KEYS..MOST_KEYS + 1)).done(3);
        assert_eq!(changes.since(&room, 2).map(|keys| keys.len()), Some(1));
        changes.write_all(&room).done(4);
        assert_eq!(changes.since(&room, 2), None);
        assert_eq!(changes.since(&room, 4), Some(vec![]));
        write(&changes, &room, members(0..MOST_KEYS + 1)).done(5);
        assert_eq!(changes.since(&room, 4), None);
    }

    #[test]
    fn what_is_not_kept_is_not_known() {
        let changes = StateChanges::default();
        let (room, other) = (
            ruma::owned_room_id!("!a:b.c"),
            ruma::owned_room_id!("!d:b.c"),
        );
        changes.handed_out(1);
        write(&changes, &other, topic()).done(2);
        let writes = i64::try_from(MOST_KEPT / MOST_KEYS).unwrap();
        for n in 0..writes {
            write(&changes, &room, members(0..MOST_KEYS)).done(3 + n);
        }
        assert_eq!(changes.since(&other, 2), None);
        assert_eq!(changes.since(&other, 3), Some(vec![]));
        let state = changes.state();
        assert!(state.kept <= MOST_KEPT && !state.done.contains_key(&other));
    }
}
