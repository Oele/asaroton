//! Rooms that an administrator deleted. Nothing is left of such a room but, for a while, the event
//! that ended the membership of each user who was in it (`gone_rooms` in the store). A client that
//! was away when the room went is told with it that the user left, as of any other room.

use std::{sync::Arc, time::Duration};

use asaroton_store::{Membership, StoredEvent, now_ts};
use ruma::{OwnedUserId, UserId, events::room::member::MembershipState};

use super::timeline::membership_of;
use crate::{Result, Services, sync::SyncToken};

/// A client that stays away longer keeps the room.
const KEPT_MS: i64 = 90 * 24 * 3600 * 1000;
const PRUNE_EVERY: Duration = Duration::from_secs(6 * 3600);

impl Services {
    /// Adds the memberships that ended after `since` in rooms that are gone, for a sync: as those
    /// of rooms that were forgotten, which a client hears of once if it has the room, and not at
    /// all in a first sync. A room of another server can have come back: the membership it has now
    /// is the one that counts, so `list` is read first.
    pub(crate) async fn add_gone_rooms(
        &self,
        user: &UserId,
        since: Option<SyncToken>,
        list: &mut Vec<Membership>,
    ) -> Result<()> {
        let Some(since) = since else {
            return Ok(());
        };
        for leave in self.store.gone_rooms(user, since.events).await? {
            let room_id = leave.pdu.room_id();
            if !list.iter().any(|m| m.room_id == *room_id) {
                list.push(Membership {
                    room_id: room_id.to_owned(),
                    user_id: user.to_owned(),
                    membership: MembershipState::from(membership_of(&leave)),
                    event_id: leave.pdu.event_id().to_owned(),
                    sender: OwnedUserId::from(leave.pdu.sender()),
                    display_name: None,
                    avatar_url: None,
                    stream_ordering: leave.stream_ordering,
                    forgotten: true,
                });
            }
        }
        Ok(())
    }

    /// The event of a membership, also when its room was deleted since `m` was read.
    pub(crate) async fn membership_event(&self, m: &Membership) -> Result<Option<StoredEvent>> {
        if let Some(event) = self.store.get_event(&m.event_id).await? {
            return Ok(Some(event));
        }
        let gone = (self.store)
            .gone_rooms(&m.user_id, m.stream_ordering - 1)
            .await?;
        Ok(gone.into_iter().find(|e| *e.event_id() == m.event_id))
    }
}

/// Forgets the rooms that went long ago.
pub fn start_worker(services: Arc<Services>) {
    tokio::spawn(async move {
        loop {
            match services.store.prune_gone_rooms(now_ts() - KEPT_MS).await {
                Ok(0) => {}
                Ok(n) => tracing::debug!(n, "the last of old deleted rooms was removed"),
                Err(error) => {
                    tracing::warn!(%error, "removing the last of old deleted rooms failed")
                }
            }
            tokio::select! {
                () = services.closing.begun() => return,
                () = tokio::time::sleep(PRUNE_EVERY) => {}
            }
        }
    });
}
