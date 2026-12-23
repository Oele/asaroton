//! A resident can send us events as soon as it accepts our join, before we have
//! received the state or committed our membership. Keep the transaction in its
//! original request until the join finishes, then check the room as usual.

use std::time::Duration;

use dashmap::{DashMap, mapref::entry::Entry};
use ruma::{OwnedRoomId, RoomId};
use tokio::sync::{Semaphore, watch};

use crate::{Error, Result};

/// Bound the number of transactions retained while waiting for remote joins.
const MAX_WAITING: usize = 16;
/// One budget per transaction, leaving time for processing before a sender retries.
const JOIN_WAIT: Duration = Duration::from_secs(60);

pub(crate) struct RemoteJoins {
    rooms: DashMap<OwnedRoomId, watch::Sender<()>>,
    slots: Semaphore,
}

impl Default for RemoteJoins {
    fn default() -> Self {
        Self {
            rooms: DashMap::new(),
            slots: Semaphore::new(MAX_WAITING),
        }
    }
}

pub(crate) struct Joining<'a> {
    joins: &'a RemoteJoins,
    room_id: &'a RoomId,
}

impl Drop for Joining<'_> {
    fn drop(&mut self) {
        // Dropping the only sender wakes all subscribers, even on cancellation.
        // A later attempt to join the same room gets a separate channel.
        self.joins.rooms.remove(self.room_id);
    }
}

impl RemoteJoins {
    /// Take the room for a join; `None` when there is one already.
    pub(crate) fn begin<'a>(&'a self, room_id: &'a RoomId) -> Option<Joining<'a>> {
        let Entry::Vacant(slot) = self.rooms.entry(room_id.to_owned()) else {
            return None;
        };
        slot.insert(watch::Sender::new(()));
        Some(Joining {
            joins: self,
            room_id,
        })
    }

    /// Wait until the join of this room that is going on, if any, has ended, however it ends.
    pub(crate) async fn ended(&self, room_id: &RoomId) {
        let join = self.rooms.get(room_id).map(|join| join.subscribe());
        if let Some(mut join) = join {
            let _ = join.changed().await;
        }
    }

    pub(crate) async fn wait<'a>(
        &self,
        rooms: impl Iterator<Item = &'a OwnedRoomId>,
    ) -> Result<()> {
        self.wait_with_timeout(rooms, JOIN_WAIT).await
    }

    async fn wait_with_timeout<'a>(
        &self,
        rooms: impl Iterator<Item = &'a OwnedRoomId>,
        timeout: Duration,
    ) -> Result<()> {
        // Subscribe to every affected join before waiting. Never hold a map
        // guard, room lock or database connection across this wait.
        let pending: Vec<_> = rooms
            .filter_map(|room_id| {
                self.rooms
                    .get(room_id)
                    .map(|join| (room_id, join.subscribe()))
            })
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let _slot = self.slots.try_acquire().map_err(|_| retry_later())?;
        tokio::time::timeout(timeout, async {
            for (room_id, mut done) in pending {
                tracing::debug!(%room_id, "waiting for a remote join before processing incoming events");
                let _ = done.changed().await;
            }
        })
        .await
        .map_err(|_| retry_later())
    }
}

fn retry_later() -> Error {
    Error::Service(asaroton_service::Error::matrix(
        ruma::api::error::ErrorKind::Unknown,
        http::StatusCode::SERVICE_UNAVAILABLE,
        "A room join is still in progress. Please retry this transaction.",
    ))
}

#[cfg(test)]
mod tests;
