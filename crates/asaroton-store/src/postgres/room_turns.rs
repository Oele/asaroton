//! One write of events at a time in a room.
//!
//! An event and the redaction of it can come in at the same moment, one with history that is
//! fetched and the other from the room's own servers. In two transactions side by side neither
//! would find the other, and the redaction would never be applied (tracker #461). Writes to
//! one room hardly ever meet otherwise. `SQLite` and `MySQL` write one after the other anyway.
//!
//! This lives in the process: Asaroton runs as one process per database.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use ruma::{OwnedRoomId, RoomId};
use tokio::sync::{Mutex as Turn, OwnedMutexGuard};

use crate::PersistEvent;

#[derive(Debug, Default)]
pub(super) struct RoomTurns(Mutex<HashMap<OwnedRoomId, Arc<Turn<()>>>>);

/// The turn of one room, for as long as this lives.
pub(super) struct RoomTurn<'a> {
    turns: &'a RoomTurns,
    room: OwnedRoomId,
    held: Option<OwnedMutexGuard<()>>,
}

impl RoomTurns {
    fn rooms(&self) -> MutexGuard<'_, HashMap<OwnedRoomId, Arc<Turn<()>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait for the turn in every room these events are in.
    pub(super) async fn take(&self, events: &[PersistEvent]) -> Vec<RoomTurn<'_>> {
        // Always in the same order, so that two that want the same rooms cannot wait for each
        // other.
        let rooms: BTreeSet<&RoomId> = events.iter().map(|ev| ev.pdu.room_id()).collect();
        let mut turns = Vec::with_capacity(rooms.len());
        for room in rooms {
            turns.push(self.take_one(room).await);
        }
        turns
    }

    async fn take_one(&self, room: &RoomId) -> RoomTurn<'_> {
        let turn = Arc::clone(self.rooms().entry(room.to_owned()).or_default());
        // Made before the wait, so that a write dropped while it waits tidies up as well.
        let mut taken = RoomTurn {
            turns: self,
            room: room.to_owned(),
            held: None,
        };
        taken.held = Some(turn.lock_owned().await);
        taken
    }
}

impl Drop for RoomTurn<'_> {
    fn drop(&mut self) {
        // Let go first, then forget the room, unless someone else has it or waits for it.
        self.held = None;
        let mut rooms = self.turns.rooms();
        if (rooms.get(&self.room)).is_some_and(|turn| Arc::strong_count(turn) == 1) {
            rooms.remove(&self.room);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ruma::room_id;

    use super::RoomTurns;

    #[tokio::test]
    async fn a_room_has_one_writer_and_is_forgotten_afterwards() {
        let turns = RoomTurns::default();
        let (a, b) = (room_id!("!a:example.org"), room_id!("!b:example.org"));
        let first = turns.take_one(a).await;
        let other = turns.take_one(b).await;
        let soon = Duration::from_millis(20);
        assert!(
            tokio::time::timeout(soon, turns.take_one(a)).await.is_err(),
            "the room has a writer"
        );
        drop(first);
        drop(turns.take_one(a).await);
        drop(other);
        assert!(turns.rooms().is_empty());
    }
}
