//! How many whole states of rooms are read at once, over all rooms.
//!
//! The state of a room has an entry for everybody who ever was in it. In a room of a hundred
//! thousand people that is tens of megabytes as event IDs, and hundreds of megabytes with the
//! events. So whoever needs all of it takes a place first, if the room is not small.
//!
//! What can wait for one another has places of its own: events that come in, joins to rooms on other
//! servers, and answers to other servers. The first take their place with the room locked, and wait
//! for nothing then. The others take theirs before they lock a room, and never with one locked. A
//! place is given back when what holds it is dropped, however that comes about.
//!
//! An answer keeps its place until its text is written, and not until the other server has read
//! that: for a room of 130,000 members some 80 MiB, which a proxy in front takes over at once.
//!
//! In a build with debug assertions, as every test and lab runs one, every state takes a place, and
//! there is one for all events. Who would wait for a second place with the first is found by that.

use std::{sync::Arc, time::Duration};

use ruma::{OwnedServerName, RoomId, ServerName};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    Error, Result, Services,
    places::{Places, take},
};

/// A state of so many entries is small: it is read without a place.
const SMALL: usize = 1_000;
/// One of more entries than this is large.
const MIDDLING: usize = 20_000;
/// How many are read at once that are neither small nor large. They never wait for a large one.
const MIDDLING_AT_ONCE: usize = 8;
const LARGE_AT_ONCE: usize = 2;
/// For the states of so many branches a large room takes all of those: they are in memory together.
const MANY_BRANCHES: usize = 5;
/// The same for answers to other servers, which are read in parts and take less.
const LARGE_ANSWERS_AT_ONCE: usize = 4;
/// How long a join of a user of another server waits for a place, before it is made. That server
/// has to be there still when it gets the state, which takes a while as well: this one waits three
/// minutes in all for such an answer.
const PATIENCE: Duration = Duration::from_mins(2);

/// The places for reading whole states, by what they are read for.
#[derive(Debug)]
pub struct WholeStates {
    events: BySize<Arc<Semaphore>>,
    joins: BySize<Arc<Semaphore>>,
    answers: BySize<Places<OwnedServerName>>,
    small: usize,
    /// How many places there are for events in large rooms.
    all_large: u32,
    /// See [`PATIENCE`]; tests have less.
    pub patience: Duration,
}

#[derive(Debug)]
struct BySize<T> {
    middling: T,
    large: T,
}

impl<T> BySize<T> {
    fn of(&self, entries: usize) -> &T {
        if entries > MIDDLING {
            &self.large
        } else {
            &self.middling
        }
    }
}

/// Leave to read the whole state of a room, for as long as it is kept in memory.
#[derive(Debug)]
#[must_use]
pub struct StatePlace {
    _taken: Vec<OwnedSemaphorePermit>,
}

impl Default for WholeStates {
    fn default() -> Self {
        if cfg!(debug_assertions) {
            Self::new(0, (1, 1))
        } else {
            Self::new(SMALL, (MIDDLING_AT_ONCE, LARGE_AT_ONCE))
        }
    }
}

impl WholeStates {
    fn new(small: usize, for_events: (usize, usize)) -> Self {
        let places = |(middling, large)| BySize {
            middling: Arc::new(Semaphore::new(middling)),
            large: Arc::new(Semaphore::new(large)),
        };
        Self {
            events: places(for_events),
            joins: places((MIDDLING_AT_ONCE, LARGE_AT_ONCE)),
            // One server leaves places for the others.
            answers: BySize {
                middling: Places::new(MIDDLING_AT_ONCE, MIDDLING_AT_ONCE / 2),
                large: Places::new(LARGE_ANSWERS_AT_ONCE, LARGE_ANSWERS_AT_ONCE / 2),
            },
            small,
            all_large: u32::try_from(for_events.1).unwrap_or(u32::MAX),
            patience: PATIENCE,
        }
    }

    /// For an event that comes in, or for what follows from it. The room is locked: who has such a
    /// place asks nothing of another server, and waits for no other room and no second place: who
    /// needs all of them gets them at once, in turn.
    async fn for_event(&self, entries: usize, branches: usize) -> Result<StatePlace> {
        let mut taken = Vec::new();
        if entries > self.small {
            let all = entries > MIDDLING && branches >= MANY_BRANCHES;
            let count = if all { self.all_large } else { 1 };
            taken.push(take(Arc::clone(self.events.of(entries)), count).await?);
        }
        Ok(StatePlace { _taken: taken })
    }

    /// For the state that comes with a join over another server. It is taken before the room is
    /// locked, and never with a room locked.
    pub async fn for_join(&self, entries: usize) -> Result<StatePlace> {
        let mut taken = Vec::new();
        if entries > self.small {
            taken.push(take(Arc::clone(self.joins.of(entries)), 1).await?);
        }
        Ok(StatePlace { _taken: taken })
    }

    /// For an answer to another server.
    async fn for_answer(&self, server: &ServerName, entries: usize) -> Result<StatePlace> {
        let mut taken = Vec::new();
        if entries > self.small {
            let places = self.answers.of(entries);
            taken.push(places.of_one(server).await?);
            taken.push(places.common().await?);
        }
        Ok(StatePlace { _taken: taken })
    }
}

impl Services {
    /// A place to read the whole state of a room for an event that comes in (see
    /// [`WholeStates::for_event`]).
    pub async fn state_place_for_event(&self, room_id: &RoomId) -> Result<StatePlace> {
        self.state_place_for_branches(room_id, 1).await
    }

    /// The same to read the states of so many branches.
    pub async fn state_place_for_branches(
        &self,
        room_id: &RoomId,
        branches: usize,
    ) -> Result<StatePlace> {
        let entries = self.state_size(room_id).await?;
        self.whole_states.for_event(entries, branches).await
    }

    /// A place to read the whole state of a room for an answer to `server`. No room is locked by
    /// who waits for it.
    pub async fn state_place_for_answer(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<StatePlace> {
        let entries = self.state_size(room_id).await?;
        self.whole_states.for_answer(server, entries).await
    }

    /// The same for the answer to a join of a user of `server`, which is not made yet. Refuses the
    /// join when no place comes free for long: nobody may be waiting for the answer by then. An
    /// answer without the members takes little, however many there are: it is never a large one.
    pub async fn state_place_for_join_of(
        &self,
        room_id: &RoomId,
        server: &ServerName,
        without_members: bool,
    ) -> Result<StatePlace> {
        let place = async {
            let entries = self.state_size(room_id).await?;
            let entries = entries.min(if without_members { MIDDLING } else { entries });
            self.whole_states.for_answer(server, entries).await
        };
        let place = tokio::time::timeout(self.whole_states.patience, place).await;
        place.unwrap_or_else(|_| {
            Err(Error::limit_exceeded(
                self.whole_states.patience,
                "This homeserver is busy with other large rooms. Try again later.",
            ))
        })
    }

    /// How many entries the state of a room has, as far as that makes a difference here. An earlier
    /// state has about as many as the current one: entries are replaced, and seldom removed.
    async fn state_size(&self, room_id: &RoomId) -> Result<usize> {
        let most = i64::try_from(MIDDLING + 1).unwrap_or(i64::MAX);
        let entries = self.store.current_state_size(room_id, most).await?;
        Ok(usize::try_from(entries).unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use std::{future::Future, time::Duration};

    use ruma::server_name;

    use super::*;

    async fn waits(place: impl Future<Output = Result<StatePlace>>) -> bool {
        tokio::time::timeout(Duration::from_millis(20), place)
            .await
            .is_err()
    }

    #[tokio::test]
    async fn a_smaller_state_does_not_wait_for_larger_ones() {
        let states = WholeStates::new(SMALL, (MIDDLING_AT_ONCE, LARGE_AT_ONCE));
        let large: Vec<_> = futures::future::join_all(
            (0..LARGE_AT_ONCE).map(|_| states.for_event(MIDDLING + 1, 1)),
        )
        .await;
        assert!(waits(states.for_event(MIDDLING + 1, 1)).await);
        assert!(!waits(states.for_event(MIDDLING, 1)).await);
        let middling: Vec<_> = futures::future::join_all(
            (0..MIDDLING_AT_ONCE).map(|_| states.for_event(SMALL + 1, 1)),
        )
        .await;
        assert!(waits(states.for_event(SMALL + 1, 1)).await);
        assert!(!waits(states.for_event(SMALL, 1)).await);
        // What is read for something else has places of its own.
        let (one, other) = (server_name!("one.test"), server_name!("other.test"));
        assert!(!waits(states.for_join(MIDDLING + 1)).await);
        assert!(!waits(states.for_answer(one, MIDDLING + 1)).await);
        drop(large);
        assert!(!waits(states.for_event(MIDDLING + 1, 1)).await);
        drop(middling);
        assert!(!waits(states.for_event(SMALL + 1, 1)).await);

        // One server does not take all places for answers.
        let half = LARGE_ANSWERS_AT_ONCE / 2;
        let of = |server| {
            let places = (0..half).map(|_| states.for_answer(server, MIDDLING + 1));
            futures::future::join_all(places)
        };
        let first = of(one).await;
        assert!(waits(states.for_answer(one, MIDDLING + 1)).await);
        let _second = of(other).await;
        drop(first);
        assert!(waits(states.for_answer(other, MIDDLING + 1)).await);
        assert!(!waits(states.for_answer(one, MIDDLING + 1)).await);
    }

    #[tokio::test]
    async fn many_branches_of_a_large_room_take_all_places() {
        let states = WholeStates::new(SMALL, (MIDDLING_AT_ONCE, LARGE_AT_ONCE));
        let (large, many) = (MIDDLING + 1, MANY_BRANCHES);
        let few = states.for_event(large, many - 1).await.unwrap();
        assert!(!waits(states.for_event(large, many - 1)).await);
        assert!(waits(states.for_event(large, many)).await);
        drop(few);
        let all = states.for_event(large, many).await.unwrap();
        assert!(waits(states.for_event(large, 1)).await);
        assert!(!waits(states.for_event(MIDDLING, many)).await);
        drop(all);
        assert!(!waits(states.for_event(large, many)).await);
        // With one place, as in a build with debug assertions, that is all.
        let states = WholeStates::new(0, (1, 1));
        assert!(!waits(states.for_event(large, many)).await);
    }
}
