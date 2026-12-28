//! Invitations and knocks of users of this server in rooms it is not in, ended from the room's
//! side.
//!
//! Without the room's state this server cannot tell who may kick there. It believes the user
//! themself and who invited them. Anyone else can refuse a knock or ban the user, but not take an
//! invitation back (see `invited_local_user_leaving`). They have to name the invitation or the
//! knock as it is stored here, so that nothing older can undo a newer one, and are believed when
//! they are on the server that sent the invitation or took the knock, which is in the room and
//! does know. For users of other servers that one is asked: it gives no way to leave to who is out
//! already.

use std::time::Duration;

use asaroton_core::Pdu;
use asaroton_service::Notification;
use asaroton_store::{CurrentStateDelta, EventState, Membership, PersistEvent, SyncStream};
use ruma::{
    OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId,
    events::room::member::MembershipState,
};

use crate::{Error, Federation, Result};

/// When the server is asked, counted from the event and then from the question before. The event
/// can come here before it gets there.
const ASKED_AFTER: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(13),
    Duration::from_secs(105),
];
/// How many invitations and knocks are asked about at once. The next event is ignored.
const MAX_ASKED_ABOUT: usize = 100;

/// The invitations and knocks that a server is being asked about.
pub(crate) type AskedAbout = dashmap::DashSet<(OwnedRoomId, OwnedUserId)>;

impl Federation {
    /// Whether `pdu`, sent by neither the user nor who invited them, ends the user's invitation
    /// or knock. When only another server can tell, that is asked in the background, and `pdu`
    /// taken in when it says so.
    pub(crate) async fn ended_by_the_room(&self, member: &Membership, pdu: &Pdu) -> Result<bool> {
        if !pdu.auth_events().contains(&member.event_id) {
            return Ok(false);
        }
        let room_id = pdu.room_id();
        let there = if member.membership == MembershipState::Invite {
            Some(member.sender.server_name().to_owned())
        } else {
            (self.services.store)
                .knocked_via(room_id, &member.user_id)
                .await?
        };
        let Some(there) = there.filter(|server| *server != self.services.config.server_name) else {
            return Ok(false);
        };
        if pdu.sender().server_name() == there {
            return Ok(true);
        }
        let about = (room_id.to_owned(), member.user_id.clone());
        if self.asked_about.len() < MAX_ASKED_ABOUT && self.asked_about.insert(about.clone()) {
            let federation = self.self_arc();
            let (member, pdu) = (member.clone(), pdu.clone());
            tokio::spawn(async move {
                if let Err(error) = federation.ask_whether_ended(&there, &member, &pdu).await {
                    tracing::warn!(room_id = %about.0, user_id = %about.1, %error, "could not take in the end of an invitation or a knock");
                }
                federation.asked_about.remove(&about);
            });
        }
        Ok(false)
    }

    async fn ask_whether_ended(
        &self,
        there: &OwnedServerName,
        member: &Membership,
        pdu: &Pdu,
    ) -> Result<()> {
        let (room_id, user_id) = (pdu.room_id(), &member.user_id);
        for after in ASKED_AFTER {
            tokio::time::sleep(after).await;
            if !self.still_pending(room_id, member).await? {
                return Ok(());
            }
            match self.leave_template(user_id, room_id, there).await {
                Err(Error::RemoteError {
                    status: http::StatusCode::FORBIDDEN | http::StatusCode::NOT_FOUND,
                    ..
                }) => {
                    self.end_pending(member, pdu).await?;
                    return Ok(());
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!(%room_id, %user_id, server = %there, %error, "no answer on whether an invitation or a knock has ended");
                }
            }
        }
        tracing::info!(%room_id, %user_id, server = %there, event_id = %pdu.event_id(), "the end of an invitation or a knock was not confirmed: ignored");
        Ok(())
    }

    async fn still_pending(&self, room_id: &RoomId, member: &Membership) -> Result<bool> {
        let now = (self.services.store)
            .get_membership(room_id, &member.user_id)
            .await?;
        Ok(now.is_some_and(|now| now.event_id == member.event_id)
            && !self.we_are_in_room(room_id).await?)
    }

    /// Stores `pdu` as what ended the invitation or the knock `member`: an outlier, as there is
    /// no room state to authorise it against, that updates that user's membership. Not when the
    /// user has joined or was invited anew meanwhile; returns whether it was done.
    pub(crate) async fn end_pending(&self, member: &Membership, pdu: &Pdu) -> Result<bool> {
        let services = &self.services;
        let (room_id, user_id): (_, &UserId) = (pdu.room_id(), &member.user_id);
        let _guard = services.lock_room(room_id).await;
        if !self.still_pending(room_id, member).await? {
            return Ok(false);
        }
        let at = self.store_membership_alone(pdu, true).await?;
        let _ = services.store.delete_invite_state(room_id, user_id).await;
        services.unread_may_be_lower(user_id);
        let wake = vec![Notification::User {
            user_id: user_id.to_owned(),
        }];
        services.wake_when_reportable(SyncStream::Events, at, wake);
        tracing::debug!(event_id = %pdu.event_id(), "stored membership change for invited user");
        Ok(true)
    }

    /// Stores the membership event `pdu` as an outlier: this server is not in the room, or the
    /// event has yet to come with the room's history. With `counts` it is the user's membership
    /// from here on. Returns its position in the event stream.
    pub(crate) async fn store_membership_alone(&self, pdu: &Pdu, counts: bool) -> Result<i64> {
        let key = pdu.state_tuple().filter(|_| counts);
        let stored = self.services.store.persist_event(PersistEvent {
            pdu: pdu.clone(),
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: key.map(|(ty, key)| CurrentStateDelta {
                upsert: vec![((ty, key.to_owned()), pdu.event_id().to_owned())],
                ..CurrentStateDelta::default()
            }),
            forward_extremities: None,
        });
        let stored = stored.await;
        self.event_cache.forget(pdu.event_id());
        if counts {
            // The room's state is another, and its tips are the same.
            self.services.forget_room_context(pdu.room_id());
        }
        Ok(stored?.stream_ordering)
    }
}
