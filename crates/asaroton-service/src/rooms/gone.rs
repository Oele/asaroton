//! Rooms that an administrator deleted. Nothing is left of such a room but, for a while, the event
//! that ended the membership of each user who was in it (`gone_rooms` in the store). A client that
//! was away when the room went is told with it that the user left, as of any other room. So is an
//! application service that was behind (`appservice_leaves`).

use std::{sync::Arc, time::Duration};

use asaroton_store::{Membership, StoredEvent, now_ts};
use ruma::{OwnedEventId, OwnedUserId, RoomId, UserId, events::room::member::MembershipState};

use super::timeline::membership_of;
use crate::{Result, Services, keep_going::keep_going, sync::SyncToken};

/// A client, an application service or another server that stays away longer keeps the room.
pub const KEPT_MS: i64 = 90 * 24 * 3600 * 1000;
const PRUNE_EVERY: Duration = Duration::from_hours(6);
/// Events that are read at once.
const LEAVES: usize = 100;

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

    /// Keeps, for each application service, the events that ended a membership in a room that is
    /// about to go, as far as it is interested in them and has not had them. The room is locked,
    /// and still has its aliases: they can be what makes a service interested.
    pub(crate) async fn keep_leaves_for_appservices(&self, room_id: &RoomId) -> Result<()> {
        let mut behind = Vec::new();
        for a in self.appservices.all().iter().filter(|a| a.url.is_some()) {
            // One without a position is new here, and is told what happens from now on.
            if let Some(position) = self.store.appservice_position(&a.id).await? {
                behind.push((a, position));
            }
        }
        let Some(first) = behind.iter().map(|(_, position)| *position).min() else {
            return Ok(());
        };
        let mut ended = self.store.members(room_id, None).await?;
        // A membership never counts from before its event.
        ended.retain(|m| {
            matches!(m.membership, MembershipState::Leave | MembershipState::Ban)
                && m.stream_ordering > first
        });
        for (a, position) in behind {
            let mut interest = self.appservice_interest(a, room_id).await?;
            let ids: Vec<OwnedEventId> = (ended.iter())
                .filter(|m| m.stream_ordering > position)
                .map(|m| m.event_id.clone())
                .collect();
            for ids in ids.chunks(LEAVES) {
                let mut kept = Vec::new();
                for leave in self.store.get_events(ids).await? {
                    let user = leave.pdu.state_key().map(<&UserId>::try_from);
                    let ours = user.is_some_and(|u| u.is_ok_and(|u| self.is_local(u)));
                    // As in `events_for_appservices`.
                    if leave.stream_ordering > position
                        && !leave.soft_failed
                        && (ours || !leave.outlier)
                        && self
                            .appservice_interested_in_event(a, &mut interest, &leave)
                            .await?
                    {
                        kept.push(leave.event_id().to_owned());
                    }
                }
                self.store.keep_for_appservice(&a.id, &kept).await?;
            }
        }
        Ok(())
    }
}

/// Forgets the rooms that went long ago.
pub fn start_worker(services: Arc<Services>) {
    keep_going("old deleted rooms", services, |services| async move {
        loop {
            match services.store.prune_gone_rooms(now_ts() - KEPT_MS).await {
                Ok(0) => {}
                Ok(n) => tracing::debug!(n, "the last of old deleted rooms was removed"),
                Err(error) => {
                    tracing::warn!(%error, "removing the last of old deleted rooms failed");
                }
            }
            tokio::select! {
                () = services.closing.begun() => return,
                () = tokio::time::sleep(PRUNE_EVERY) => {}
            }
        }
    });
}
