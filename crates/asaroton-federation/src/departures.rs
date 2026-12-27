//! Users of this server whose membership a room's new state no longer has.
//!
//! State resolution can take a membership away without putting another in its place. Someone
//! joins a public room while an admin on another server closes it: neither event saw the other,
//! the closed door holds, and the join is no part of the room's state any more. An invitation
//! that the room itself does not know ends in the same way as soon as this server gets to see
//! the room. There is no event then that says so, and a client that is told nothing goes on
//! showing the room, or the invitation, for good (tracker #468, #483).
//!
//! So this server writes that event itself: a leave of the user, which stays here.

use asaroton_core::{
    Pdu,
    builder::{EventRef, PduBuilder},
};
use asaroton_service::Notification;
use asaroton_store::{CurrentStateDelta, SyncStream};
use ruma::{
    OwnedUserId, RoomId, UInt, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    room_version_rules::RoomVersionRules,
};
use serde_json::{Value, json};

use crate::{Federation, Result};

/// The content of the event with which a user of this server leaves a room.
pub(crate) fn leave_content(reason: Option<&str>) -> Value {
    let mut content = json!({ "membership": "leave" });
    if let Some(reason) = reason {
        content["reason"] = json!(reason);
    }
    content
}

impl Federation {
    /// Adds the leaves of the users of this server whose membership `delta` removes. Returns
    /// who they are, for [`Self::wake_departed`].
    pub(crate) async fn add_departures(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        delta: &mut CurrentStateDelta,
    ) -> Vec<OwnedUserId> {
        let mut users = Vec::new();
        for (ty, key) in &delta.remove {
            if *ty != StateEventType::RoomMember {
                continue;
            }
            let Ok(user) = OwnedUserId::try_from(key.as_str()) else {
                continue;
            };
            if !self.services.is_local(&user) {
                continue;
            }
            let leave = self
                .leave_after_membership(&user, room_id, rules, None, |m| {
                    *m != MembershipState::Leave
                })
                .await;
            match leave {
                Ok(Some(leave)) => {
                    tracing::info!(%room_id, user_id = %user, "the room's state no longer has a membership of a user of this server; noted as a leave");
                    delta.left.push(leave);
                    users.push(user);
                }
                Ok(None) => {}
                // What is at hand is an event of the room, or someone's join: not to be
                // lost for this.
                Err(error) => {
                    tracing::warn!(%room_id, user_id = %user, %error, "a membership is gone from the room's state, and the user could not be told");
                }
            }
        }
        users
    }

    /// Wakes the syncs of users who are out of a room since the write at `position`.
    pub(crate) fn wake_departed(&self, users: Vec<OwnedUserId>, position: i64) {
        if !users.is_empty() {
            for user in &users {
                self.services.unread_may_be_lower(user);
            }
            let wake = users
                .into_iter()
                .map(|user_id| Notification::User { user_id })
                .collect();
            self.services
                .wake_when_reportable(SyncStream::Events, position, wake);
        }
    }

    /// A leave of `user`, for `reason`, that comes after the membership this server has of them,
    /// when that is one of the `wanted`.
    pub(crate) async fn leave_after_membership(
        &self,
        user: &UserId,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        reason: Option<&str>,
        wanted: impl Fn(&MembershipState) -> bool,
    ) -> Result<Option<Pdu>> {
        let services = &self.services;
        let Some(member) = services.store.get_membership(room_id, user).await? else {
            return Ok(None);
        };
        if !wanted(&member.membership) {
            return Ok(None);
        }
        let Some(last) = services.store.get_event(&member.event_id).await? else {
            return Ok(None);
        };
        let after = vec![EventRef::to(&last.pdu, rules)];
        let leave = PduBuilder::new(user.to_owned(), TimelineEventType::RoomMember)
            .room_id(room_id.to_owned())
            .state_key(user.as_str())
            .content(&leave_content(reason))?
            .depth(last.pdu.depth().saturating_add(UInt::from(1u32)))
            .prev_events(after.clone())
            .auth_events(after)
            .build(rules, &services.signing_key, &services.config.server_name)?;
        Ok(Some(leave))
    }
}
