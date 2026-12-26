//! Older history of a room while it is being stored.
//!
//! What another server gives of it is stored from the oldest event on, each under a position that
//! was set aside for it below everything the room had. Until the last is there, a page read back
//! from the newest events would go from those that were there to the few that are stored already,
//! and a client that goes on from its end would never see what was still to come in between.

use std::{
    hash::{BuildHasher as _, RandomState},
    sync::atomic::{AtomicU64, Ordering},
};

use asaroton_store::{Direction, StoredEvent};
use ruma::{OwnedRoomId, RoomId};

use crate::{Result, Services};

/// Counters of what began and ended, each for the rooms that fall to it.
const COUNTERS: usize = 256;
/// How often a page is read again because history began or ended to be stored meanwhile, before
/// its reader takes the room's turn.
const READ_AGAIN: usize = 3;

/// The rooms whose history is being stored now.
#[derive(Debug)]
pub struct ArrivingHistory {
    /// By room the newest position that is still to be filled, or was just now.
    newest: dashmap::DashMap<OwnedRoomId, i64>,
    /// Go up whenever one is added or removed.
    changes: [AtomicU64; COUNTERS],
    /// Tells which of them is a room's.
    counter: RandomState,
}

impl Default for ArrivingHistory {
    fn default() -> Self {
        Self {
            newest: dashmap::DashMap::new(),
            changes: std::array::from_fn(|_| AtomicU64::new(0)),
            counter: RandomState::new(),
        }
    }
}

/// A room's history is being stored for as long as this lives.
#[derive(Debug)]
pub struct Arriving<'a> {
    all: &'a ArrivingHistory,
    room_id: OwnedRoomId,
}

impl ArrivingHistory {
    /// To be called before the first event is stored, by who has the room's turn
    /// ([`Services::backfill_turn`]); `newest` is the highest of the positions.
    pub fn begin(&self, room_id: &RoomId, newest: i64) -> Arriving<'_> {
        self.newest.insert(room_id.to_owned(), newest);
        self.changes(room_id).fetch_add(1, Ordering::SeqCst);
        Arriving {
            all: self,
            room_id: room_id.to_owned(),
        }
    }

    fn changes(&self, room_id: &RoomId) -> &AtomicU64 {
        let hash = usize::try_from(self.counter.hash_one(room_id) % COUNTERS as u64);
        &self.changes[hash.unwrap_or(0)]
    }

    /// The position up to which the room's events are not all there yet.
    pub(crate) fn until(&self, room_id: &RoomId) -> Option<i64> {
        self.newest.get(room_id).map(|newest| *newest)
    }
}

impl Drop for Arriving<'_> {
    fn drop(&mut self) {
        self.all.newest.remove(&self.room_id);
        self.all
            .changes(&self.room_id)
            .fetch_add(1, Ordering::SeqCst);
    }
}

/// Whether a page may leave out events that are still to be stored at or below `arriving`. It has
/// `limit` events at most from the position `from` on, and does not go beyond `to`.
fn may_have_a_hole(
    page: &[StoredEvent],
    arriving: i64,
    from: i64,
    to: Option<i64>,
    direction: Direction,
    limit: usize,
) -> bool {
    match direction {
        Direction::Backwards => {
            to.is_none_or(|to| to <= arriving)
                && (page.len() < limit
                    || page.last().is_some_and(|e| e.stream_ordering <= arriving))
        }
        Direction::Forwards => from <= arriving,
    }
}

impl Services {
    /// A page of a room's events, as [`asaroton_store::RoomStore::room_events_in_range`] gives
    /// it. Where it reaches into history that is being stored, that is waited for.
    pub(crate) async fn page_without_holes(
        &self,
        room_id: &RoomId,
        from: i64,
        to: Option<i64>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        let read = || {
            self.store
                .room_events_in_range(room_id, from, to, direction, limit)
        };
        let changes = self.arriving_history.changes(room_id);
        for _ in 0..READ_AGAIN {
            let before = changes.load(Ordering::SeqCst);
            let arriving = self.arriving_history.until(room_id);
            let page = read().await?;
            if arriving.is_some_and(|a| may_have_a_hole(&page, a, from, to, direction, limit)) {
                break;
            }
            if changes.load(Ordering::SeqCst) == before {
                return Ok(page);
            }
        }
        // Nothing is stored while this has the turn.
        let _turn = self.backfill_turn(room_id).await;
        Ok(read().await?)
    }
}
