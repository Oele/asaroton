//! Server notices: messages from the server to a user, delivered in a dedicated room the
//! user cannot decline (Synapse-compatible `send_server_notice`).

use std::collections::HashSet;

use asaroton_auth::Sender;
use asaroton_store::{Membership, NewUser};
use ruma::{
    OwnedUserId, RoomId, UserId,
    api::error::ErrorKind,
    events::{StateEventType, room::member::MembershipState},
};
use serde_json::{Value, json};

use crate::{Error, Result, Services, rooms::create::CreateRoomRequest};

/// The room tag by which clients show a server notices room as one.
const TAG: &str = "m.server_notice";

impl Services {
    /// The server notices user, if notices are enabled.
    pub fn server_notices_user(&self) -> Option<OwnedUserId> {
        let cfg = self.config.server_notices.as_ref()?;
        OwnedUserId::try_from(format!(
            "@{}:{}",
            cfg.user_localpart, self.config.server_name
        ))
        .ok()
    }

    async fn ensure_notices_user(&self) -> Result<OwnedUserId> {
        let user = self
            .server_notices_user()
            .ok_or_else(|| Error::forbidden("Server notices are not enabled."))?;
        let _turn = self.txn_turn(&user, None, "ensure-notices-user").await;
        if self.store.get_user(&user).await?.is_none() {
            let name = self
                .config
                .server_notices
                .as_ref()
                .map(|c| c.display_name.clone());
            self.store
                .create_user(NewUser {
                    user_id: user.clone(),
                    password_hash: None,
                    display_name: name,
                    is_admin: false,
                    is_guest: false,
                    appservice_id: None,
                })
                .await?;
        }
        Ok(user)
    }

    /// Whether `room_id` is a room for notices to `user`: made by the account that sends them,
    /// which is still in it, with nobody else there and nobody else to talk. The
    /// `m.server_notice` tag says nothing about that: tags are the user's own.
    async fn is_room_for_notices(
        &self,
        sender: &UserId,
        user: &UserId,
        room_id: &RoomId,
    ) -> Result<bool> {
        let made_by = self.store.get_room(room_id).await?.and_then(|r| r.creator);
        if made_by.as_deref() != Some(sender) || !self.is_joined(room_id, sender).await? {
            return Ok(false);
        }
        let others = self
            .store
            .members(room_id, None)
            .await?
            .into_iter()
            .any(|m| {
                m.user_id != sender
                    && m.user_id != user
                    && matches!(
                        m.membership,
                        MembershipState::Join | MembershipState::Invite
                    )
            });
        if others {
            return Ok(false);
        }
        let levels = self
            .store
            .current_state_event(room_id, &StateEventType::RoomPowerLevels, "")
            .await?;
        let Some(id) = levels else {
            return Ok(false);
        };
        let levels = self.store.get_event(&id).await?;
        Ok(levels.is_some_and(|levels| {
            serde_json::from_str::<Value>(levels.pdu.content().get())
                .ok()
                .and_then(|content| content.get("users_default")?.as_i64())
                .is_some_and(|level| level < 0)
        }))
    }

    /// The user's server notices room, and what they are in it. If there are more, the one that
    /// they are in, and the newest of those.
    async fn server_notice_room_for(
        &self,
        sender: &UserId,
        user: &UserId,
    ) -> Result<Option<Membership>> {
        let senders: HashSet<_> = (self.store.rooms_for_user(sender, "join").await?)
            .into_iter()
            .collect();
        let mut found = self.store.memberships_for_user(user).await?;
        found.retain(|m| senders.contains(&m.room_id));
        found.sort_by_key(|m| {
            let rank = match m.membership {
                MembershipState::Join => 0,
                MembershipState::Invite => 1,
                _ => 2,
            };
            (rank, std::cmp::Reverse(m.stream_ordering))
        });
        for membership in found {
            if self
                .is_room_for_notices(sender, user, &membership.room_id)
                .await?
            {
                return Ok(Some(membership));
            }
        }
        Ok(None)
    }

    /// Error if `user` is invited to `room_id` and that is their server notices room: that
    /// invitation cannot be declined.
    pub async fn require_declinable(&self, room_id: &RoomId, user: &UserId) -> Result<()> {
        let Some(sender) = self.server_notices_user() else {
            return Ok(());
        };
        let invited = (self.store.get_membership(room_id, user).await?)
            .is_some_and(|m| m.membership == MembershipState::Invite);
        if invited && self.is_room_for_notices(&sender, user, room_id).await? {
            return Err(Error::matrix(
                ErrorKind::CannotLeaveServerNoticeRoom,
                http::StatusCode::FORBIDDEN,
                "Your account cannot decline this invitation.",
            ));
        }
        Ok(())
    }

    async fn tag_notice_room(&self, user: &UserId, room_id: &RoomId) -> Result<()> {
        let _turn = self.room_tags_turn(user, room_id).await;
        let mut content = self
            .store
            .get_account_data(user, Some(room_id), "m.tag")
            .await?
            .map_or_else(|| json!({ "tags": {} }), |a| a.content);
        if !content.get("tags").is_some_and(Value::is_object) {
            content["tags"] = json!({});
        }
        content["tags"][TAG] = json!({});
        self.store
            .set_account_data(user, Some(room_id), "m.tag", &content)
            .await?;
        Ok(())
    }

    /// Send a notice to `target`, creating or re-inviting to their notices room as needed.
    pub async fn send_server_notice(
        &self,
        operator: &Sender,
        target: &UserId,
        event_type: &str,
        state_key: Option<&str>,
        content: Value,
        txn_id: Option<&str>,
    ) -> Result<ruma::OwnedEventId> {
        if self.config.server_notices.is_none() {
            return Err(Error::invalid_param(
                "Enable server notices before sending one.",
            ));
        }
        if !self.is_local(target) {
            return Err(Error::invalid_param(
                "A server notice needs a local recipient.",
            ));
        }
        let device = operator.device_id.as_deref();
        let key = txn_id.map(|t| format!("admin-notice:{t}"));
        let _request = if let Some(key) = key.as_deref() {
            let turn = self.txn_turn(&operator.user_id, device, key).await;
            if let Some(sent) = self
                .store
                .get_txn_event(&operator.user_id, device, key)
                .await?
            {
                return Ok(sent);
            }
            Some(turn)
        } else {
            None
        };
        // Different POSTs must remain independent even if their millisecond timestamps coincide.
        let txn = match key.as_deref() {
            Some(key) => json!(["admin-notice", operator.user_id, device, key]).to_string(),
            None => format!("admin-notice-{:032x}", rand::random::<u128>()),
        };
        let event = self
            .notice_into_room(target, event_type, state_key, content, &txn)
            .await?;
        if let Some(key) = key.as_deref() {
            self.store
                .set_txn_event(&operator.user_id, device, key, &event, None)
                .await?;
        }
        Ok(event)
    }

    /// Send a notice from the server itself, with no operator behind it (an alert about a
    /// report, for one).
    pub async fn deliver_server_notice(
        &self,
        target: &UserId,
        event_type: &str,
        content: Value,
    ) -> Result<ruma::OwnedEventId> {
        if self.config.server_notices.is_none() {
            return Err(Error::invalid_param(
                "Enable server notices before sending one.",
            ));
        }
        if !self.is_local(target) {
            return Err(Error::invalid_param(
                "A server notice needs a local recipient.",
            ));
        }
        let txn = format!("server-notice-{:032x}", rand::random::<u128>());
        self.notice_into_room(target, event_type, None, content, &txn)
            .await
    }

    /// Deliver a notice into `target`'s notices room, making or re-inviting to it as needed.
    async fn notice_into_room(
        &self,
        target: &UserId,
        event_type: &str,
        state_key: Option<&str>,
        content: Value,
        txn: &str,
    ) -> Result<ruma::OwnedEventId> {
        let notices_user = self.ensure_notices_user().await?;
        if self.store.get_user(target).await?.is_none() {
            return Err(Error::not_found("Unknown local user."));
        }
        if notices_user == target {
            return Err(Error::invalid_param(
                "A server notice needs another recipient than the account that sends it.",
            ));
        }
        // One notice at a time for a user: two that find no room for notices would each
        // make one.
        let _turn = self.txn_turn(target, None, "notice").await;
        let room_id = match self.server_notice_room_for(&notices_user, target).await? {
            Some(there) => {
                let room = there.room_id;
                if !matches!(
                    there.membership,
                    MembershipState::Join | MembershipState::Invite
                ) {
                    self.invite_user(&room, &notices_user, target, None, false)
                        .await?;
                }
                // Until they join, the tag is the server's to set: it may have stopped before.
                if there.membership != MembershipState::Join {
                    self.tag_notice_room(target, &room).await?;
                }
                room
            }
            None => {
                let name = self
                    .config
                    .server_notices
                    .as_ref()
                    .map(|c| c.display_name.clone());
                let room = self
                    .create_room(CreateRoomRequest {
                        creator: notices_user.clone(),
                        room_version: None,
                        visibility: None,
                        preset: Some(
                            ruma::api::client::room::create_room::v3::RoomPreset::PrivateChat,
                        ),
                        name,
                        topic: None,
                        room_alias_name: None,
                        invite: vec![target.to_owned()],
                        is_direct: false,
                        creation_content: None,
                        // Only the server talks in this room.
                        power_level_content_override: Some(json!({ "users_default": -10 })),
                        initial_state: Vec::new(),
                        room_id: None,
                    })
                    .await?;
                self.tag_notice_room(target, &room).await?;
                room
            }
        };
        let event = if let Some(state_key) = state_key {
            self.send_state(
                &room_id,
                &notices_user,
                event_type,
                state_key,
                content,
                None,
            )
            .await?
        } else {
            self.send_message(
                &room_id,
                &notices_user,
                None,
                txn,
                event_type,
                content,
                None,
                None,
            )
            .await?
        };
        Ok(event)
    }
}
