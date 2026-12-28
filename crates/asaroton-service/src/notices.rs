//! Server notices: messages from the server to a user, delivered in a dedicated room the
//! user cannot decline (Synapse-compatible `send_server_notice`).

use std::collections::HashSet;

use asaroton_auth::Sender;
use asaroton_store::{MAX_DISPLAY_NAME_CHARS, Membership, NewUser};
use ruma::{
    OwnedRoomId, OwnedUserId, RoomId, UserId,
    api::error::ErrorKind,
    events::{StateEventType, room::member::MembershipState},
};
use serde_json::{Value, json};

use crate::{Error, Result, Services, rooms::create::CreateRoomRequest};

/// The room tag by which clients show a server notices room as one.
const TAG: &str = "m.server_notice";

/// The mark of the account that sends the notices, in its `appservice_id`.
const NOTICES_ACCOUNT: &str = "io.asaroton.internal.notices";

impl Services {
    /// The account that sends the server notices, if they are enabled and it is the server's.
    pub fn server_notices_user(&self) -> Option<&UserId> {
        self.notices_sender.get().map(AsRef::as_ref)
    }

    /// Makes the account for the server notices, before anybody can ask for its name. No notices
    /// are sent when the name is somebody's: the log says so, and all else goes on.
    pub async fn prepare_server_notices(&self) -> Result<()> {
        let Some(config) = &self.config.server_notices else {
            return Ok(());
        };
        let user = format!("@{}:{}", config.user_localpart, self.config.server_name);
        let wrong = match OwnedUserId::try_from(user.as_str()) {
            Err(_) => Some("this is no user ID"),
            Ok(id) => {
                let wrong = self
                    .claim_notices_account(&id, &config.display_name)
                    .await?;
                if wrong.is_none() {
                    let _ = self.notices_sender.set(id);
                }
                wrong
            }
        };
        if let Some(reason) = wrong {
            tracing::error!(%user, reason, "no server notices are sent: the server cannot use the account for them");
        }
        Ok(())
    }

    /// Makes `user` the account for the notices, with this name, or says why it cannot be that.
    async fn claim_notices_account(
        &self,
        user: &UserId,
        name: &str,
    ) -> Result<Option<&'static str>> {
        if self.appservices.all().iter().any(|a| a.sender == user) {
            return Ok(Some("an application service has it as its own user"));
        }
        // As much of it as a name can have.
        let name: String = name.chars().take(MAX_DISPLAY_NAME_CHARS).collect();
        let name = Some(name).filter(|name| !name.is_empty());
        let Some(account) = self.store.get_user(user).await? else {
            self.store
                .create_user(NewUser {
                    user_id: user.to_owned(),
                    password_hash: None,
                    display_name: name,
                    is_admin: false,
                    is_guest: false,
                    appservice_id: Some(NOTICES_ACCOUNT.to_owned()),
                })
                .await?;
            return Ok(None);
        };
        if account.is_deactivated {
            return Ok(Some("the account is deactivated"));
        }
        if account.appservice_id.as_deref() != Some(NOTICES_ACCOUNT) {
            if account.appservice_id.is_some()
                || !self.was_made_for_notices(user).await?
                || !self.store.mark_servers_own(user, NOTICES_ACCOUNT).await?
            {
                return Ok(Some(
                    "the account is not the server's own: set another `user_localpart` in [server_notices]",
                ));
            }
            tracing::info!(%user, "the account that sent the server notices so far is the server's own from now on");
        }
        if account.display_name != name {
            // Its rooms are as many as there are users with notices: the start does not wait for
            // them.
            self.write_name_and_picture(user, Some(name.as_deref()), None)
                .await?;
            self.profiles_wake.notify_one();
            tracing::info!(%user, ?name, "the account for the server notices has another name now");
        }
        Ok(None)
    }

    /// Whether an account without a mark is the one that an earlier version made for the notices.
    /// Nobody could sign in to that: next to having no password, which `mark_servers_own` looks
    /// at, it has no device, no linked identity, no address and no settings, and is in no room
    /// that somebody else made. All that is true too of an account that an administrator or an
    /// external authentication service made and nobody has used yet: so there has to be a room in
    /// which it sent notices as well.
    async fn was_made_for_notices(&self, user: &UserId) -> Result<bool> {
        let used = !self.store.list_devices(user).await?.is_empty()
            || !(self.store.linked_external_identities(user).await?).is_empty()
            || !self.store.user_threepids(user).await?.is_empty()
            || !self.store.account_data_since(user, 0).await?.is_empty();
        if used {
            return Ok(false);
        }
        let mut sent = false;
        for m in self.store.memberships_for_user(user).await? {
            if !matches!(m.membership, MembershipState::Join | MembershipState::Knock) {
                continue;
            }
            let made_by = (self.store.get_room(&m.room_id).await?).and_then(|r| r.creator);
            if made_by.as_deref() != Some(user) {
                return Ok(false);
            }
            sent = sent || self.only_its_maker_talks(&m.room_id).await?;
        }
        Ok(sent)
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
        Ok(!others && self.only_its_maker_talks(room_id).await?)
    }

    /// Whether who comes into the room is below the level for talking, as in a room for notices.
    async fn only_its_maker_talks(&self, room_id: &RoomId) -> Result<bool> {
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
        if invited && self.is_room_for_notices(sender, user, room_id).await? {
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

    /// A room for notices to `user`, who has never been invited to it. It is noted before that:
    /// when the invitation fails, the next notice does not make another one.
    async fn empty_notice_room(&self, sender: &UserId, user: &UserId) -> Result<OwnedRoomId> {
        let key = format!("io.asaroton.notices.{user}");
        let noted = self.store.get_account_data(sender, None, &key).await?;
        let noted = noted
            .and_then(|note| OwnedRoomId::try_from(note.content.get("room_id")?.as_str()?).ok());
        if let Some(room) = noted
            && self.is_room_for_notices(sender, user, &room).await?
        {
            return Ok(room);
        }
        let config = self.config.server_notices.as_ref();
        let room = self
            .create_room(CreateRoomRequest {
                creator: sender.to_owned(),
                room_version: None,
                visibility: None,
                preset: Some(ruma::api::client::room::create_room::v3::RoomPreset::PrivateChat),
                name: config.map(|c| c.display_name.clone()),
                topic: None,
                room_alias_name: None,
                invite: Vec::new(),
                is_direct: false,
                creation_content: None,
                // Only the server talks in this room.
                power_level_content_override: Some(json!({ "users_default": -10 })),
                initial_state: Vec::new(),
                room_id: None,
            })
            .await?;
        self.store
            .set_account_data(sender, None, &key, &json!({ "room_id": room }))
            .await?;
        Ok(room)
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
        let notices_user = self.server_notices_user().ok_or_else(|| {
            Error::unknown(
                "The account for server notices is not the server's own, so none can be sent. The log of the start says why.",
            )
        })?;
        self.active_account(target).await?;
        if notices_user == target {
            return Err(Error::invalid_param(
                "A server notice needs another recipient than the account that sends it.",
            ));
        }
        // One notice at a time for a user: two that find no room for notices would each
        // make one.
        let _turn = self.txn_turn(target, None, "notice").await;
        let (room_id, membership) = match self.server_notice_room_for(notices_user, target).await? {
            Some(there) => (there.room_id, Some(there.membership)),
            None => (self.empty_notice_room(notices_user, target).await?, None),
        };
        // A notice without its reader is none: it is not sent when they cannot be invited.
        if !matches!(
            membership,
            Some(MembershipState::Join | MembershipState::Invite)
        ) {
            self.invite_user(&room_id, notices_user, target, None, false)
                .await?;
        }
        // Until they join, the tag is the server's to set: it may have stopped before.
        if membership != Some(MembershipState::Join) {
            self.tag_notice_room(target, &room_id).await?;
        }
        let event = if let Some(state_key) = state_key {
            self.send_state(&room_id, notices_user, event_type, state_key, content, None)
                .await?
        } else {
            self.send_message(
                &room_id,
                notices_user,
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
