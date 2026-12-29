//! Where the newest event is that moves a room up in a client's list (`bump_stamp`).
//!
//! A room can be without one for as long as it has: in a space people only come and go, and one
//! that was joined through another server may not even have its first event here. So how far a
//! room was looked through is remembered with what was found, and the next question goes back
//! no further than that.
//!
//! What is remembered can be of an event that was redacted or purged since. That does no harm:
//! something did happen in the room then, and the number does not go back. What a stalled write
//! stores after its time is passed over, as sync does (`store/src/postgres/streams.rs`).

use std::{collections::HashMap, num::NonZeroUsize};

use asaroton_store::StreamOrdering;
use lru::LruCache;
use ruma::OwnedRoomId;

use crate::{Result, Services};

/// The types of those events.
const TYPES: &[&str] = &[
    "m.room.create",
    "m.room.message",
    "m.room.encrypted",
    "m.sticker",
    "m.call.invite",
    "m.poll.start",
    "m.beacon_info",
];

/// Of how many rooms it is remembered; one that is left out is read from its beginning again.
const MOST_ROOMS: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Known {
    looked_up_to: StreamOrdering,
    /// None when there was none so far.
    newest: Option<StreamOrdering>,
}

/// See the module.
#[derive(Debug)]
pub(crate) struct Bumps(parking_lot::Mutex<Rooms>);

#[derive(Debug)]
struct Rooms {
    known: LruCache<OwnedRoomId, Known>,
    times_forgotten: u64,
}

impl Default for Bumps {
    fn default() -> Self {
        Self(parking_lot::Mutex::new(Rooms {
            known: LruCache::new(MOST_ROOMS),
            times_forgotten: 0,
        }))
    }
}

impl Bumps {
    /// What is known of these rooms, and a number that is another one once anything is forgotten.
    fn of(&self, rooms: &[OwnedRoomId]) -> (Vec<Option<Known>>, u64) {
        let mut all = self.0.lock();
        let known = rooms.iter().map(|room| all.known.get(room).copied());
        (known.collect(), all.times_forgotten)
    }

    /// Remembers this, unless something was forgotten since `times_forgotten` was asked for: what
    /// was read before that may be out of date.
    fn keep(&self, found: Vec<(OwnedRoomId, Known)>, times_forgotten: u64) {
        let mut all = self.0.lock();
        if all.times_forgotten != times_forgotten {
            return;
        }
        for (room, now) in found {
            let before = all.known.peek(&room);
            if before.is_none_or(|before| before.looked_up_to < now.looked_up_to) {
                all.known.put(room, now);
            }
        }
    }

    /// Forgets all rooms: something in one of them is no longer as it was read. That happens too
    /// seldom to keep apart which.
    pub(crate) fn forget(&self) {
        let mut all = self.0.lock();
        all.known.clear();
        all.times_forgotten += 1;
    }
}

impl Services {
    /// To be called after events are accepted that were stored as rejected and stay where they
    /// are in their room: they count from now on. Everything else that is taken after all (an
    /// outlier, what was held back or soft-failed) gets a new position, or one below zero, when
    /// it gets its place.
    pub fn read_bumps_again(&self) {
        self.bumps.forget();
    }

    /// The position of the newest event in each of these rooms that moves the room up; without
    /// the rooms that have none. History that was fetched from another server is no activity: its
    /// positions, below zero, say nothing about when.
    ///
    /// `settled` is a position up to which everything is stored.
    pub(super) async fn newest_bumps(
        &self,
        rooms: &[OwnedRoomId],
        settled: StreamOrdering,
    ) -> Result<HashMap<OwnedRoomId, StreamOrdering>> {
        if rooms.is_empty() {
            return Ok(HashMap::new());
        }
        let (known, times_forgotten) = self.bumps.of(rooms);
        let after = |known: &Option<Known>| known.map_or(0, |known| known.looked_up_to);
        let asked: Vec<(OwnedRoomId, StreamOrdering)> = (rooms.iter().cloned())
            .zip(known.iter().map(after))
            .collect();
        let mut newest = self.store.newest_of_types(&asked, TYPES).await?;
        let mut found = Vec::new();
        for (room, known) in rooms.iter().zip(known) {
            if let Some(at) = known.and_then(|known| known.newest) {
                newest.entry(room.clone()).or_insert(at);
            }
            let newest = newest.get(room).copied();
            // One that came after `settled` can have others before it that were not looked at.
            if newest.is_none_or(|at| at <= settled) {
                let known = Known {
                    looked_up_to: settled,
                    newest,
                };
                found.push((room.clone(), known));
            }
        }
        self.bumps.keep(found, times_forgotten);
        Ok(newest)
    }
}

#[cfg(test)]
mod tests {
    use ruma::room_id;

    use super::*;

    #[test]
    fn a_room_is_remembered_until_it_is_forgotten() {
        let bumps = Bumps::default();
        let rooms = [
            room_id!("!a:x.test").to_owned(),
            room_id!("!b:x.test").to_owned(),
        ];
        let known = |looked_up_to, newest| Known {
            looked_up_to,
            newest,
        };
        let (none, times) = bumps.of(&rooms);
        assert_eq!(none, [None, None]);
        bumps.keep(vec![(rooms[0].clone(), known(5, Some(3)))], times);
        assert_eq!(bumps.of(&rooms).0, [Some(known(5, Some(3))), None]);
        // An answer that took longer does not take it back.
        bumps.keep(vec![(rooms[0].clone(), known(4, None))], times);
        assert_eq!(bumps.of(&rooms).0, [Some(known(5, Some(3))), None]);
        bumps.keep(vec![(rooms[0].clone(), known(9, Some(8)))], times);
        assert_eq!(bumps.of(&rooms).0, [Some(known(9, Some(8))), None]);
        // Nor does one that began before a room was forgotten, or an event accepted: what it read
        // may be of a room that is gone, or without that event.
        bumps.forget();
        bumps.keep(vec![(rooms[1].clone(), known(9, None))], times);
        assert_eq!(bumps.of(&rooms).0, [None, None]);
    }
}
