//! Membership changes initiated by local users: join, leave, invite, kick, ban, unban, forget.
//! Remote rooms and remote users are handled by the federation crate in a later phase.

use asaroton_core::canonical;
use asaroton_store::StoredEvent;
use ruma::{
    OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
};
use serde_json::{Value, json};

use crate::{
    Error, Result, Services,
    rooms::{
        guests::{guests_may_join, guests_not_allowed},
        pipeline::{LocalEvent, RoomContext},
        power,
    },
};

/// Join event fields a client cannot set: the server puts them in (or not) itself.
pub(super) const SERVER_SET_JOIN_FIELDS: &[&str] =
    &["join_authorised_via_users_server", "third_party_invite"];

/// How many servers are asked to take the withdrawal of a knock, each of which may be silent.
const MAX_SERVERS_TO_LEAVE_THROUGH: usize = 5;

impl Services {
    pub async fn check_room_admission(&self, room_id: &RoomId) -> Result<()> {
        if self.store.room_admission_closed(room_id).await? {
            // Deleting a room closes it too, and only until it is gone.
            if self.store.room_blocked_by(room_id).await?.is_none() {
                self.check_room_not_leaving(room_id).await?;
            }
            return Err(Error::forbidden(
                "This homeserver has closed admission to this room.",
            ));
        }
        self.check_room_not_leaving(room_id).await
    }

    /// A room that was deleted cannot come back before the last of it is gone.
    pub async fn check_room_not_leaving(&self, room_id: &RoomId) -> Result<()> {
        if self.store.room_is_leaving(room_id).await? {
            return Err(Error::room_is_leaving());
        }
        Ok(())
    }

    /// Also cover rooms already known here, e.g. after tightening the list on restart.
    pub async fn check_federation_members(&self, room_id: &RoomId) -> Result<()> {
        if self.config.allowed_servers.is_some()
            && !self.config.federation_disabled
            && self
                .store
                .servers_in_room(room_id)
                .await?
                .iter()
                .any(|server| !self.config.allows_federation_with(server))
        {
            return Err(Error::forbidden(
                "This room includes a server outside the private federation.",
            ));
        }
        Ok(())
    }

    pub async fn set_room_admission_block(
        &self,
        room_id: &RoomId,
        operator: Option<&UserId>,
    ) -> Result<()> {
        let _admission = self.lock_room_admission(room_id).await;
        let _writer = self.lock_room(room_id).await;
        Ok(self.store.set_room_block(room_id, operator).await?)
    }

    /// Join a room this server already participates in.
    pub async fn join_local_room(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
    ) -> Result<StoredEvent> {
        self.join_local_room_with(room_id, user, reason, None).await
    }

    /// Join a room this server is already in. `extra` holds additional client-supplied
    /// membership content (anything but the protected fields); it adds to the profile's
    /// name and picture, never replaces them. Joining again changes nothing.
    pub async fn join_local_room_with(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
    ) -> Result<StoredEvent> {
        self.join_local(room_id, user, reason, extra, false).await
    }

    /// A local user setting its own join event (`PUT /state/m.room.member/{own ID}`): what
    /// the client sends wins over the profile, so a name or picture for this room only
    /// stays, and a member already joined gets a new join event when the content differs
    /// from the current one (the same content returns the current event).
    pub async fn set_own_join(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
        content: &serde_json::Map<String, Value>,
    ) -> Result<StoredEvent> {
        self.join_local(room_id, user, reason, Some(content), true)
            .await
    }

    /// Before a join that an administrator of the server asks for: invites `user` in the name of
    /// `operator`, when the room asks for an invitation, and the operator is in the room and can
    /// invite. Otherwise nothing is done, and the join is answered as any other.
    pub async fn invite_for_join(
        &self,
        room_id: &RoomId,
        operator: &UserId,
        user: &UserId,
    ) -> Result<()> {
        if !self.store.room_exists(room_id).await? || !self.we_are_in(room_id).await? {
            return Ok(());
        }
        let guard = self.lock_room(room_id).await;
        let ctx = self.room_context(room_id, &[operator, user]).await?;
        let can_invite = ctx.membership(operator)? == Some(MembershipState::Join)
            && power::can(&ctx.state, operator, "invite", &ctx.rules);
        let asks_for_it = match ctx.membership(user)? {
            Some(MembershipState::Join | MembershipState::Invite | MembershipState::Ban) => false,
            _ => match join_rule(&ctx)?.as_str() {
                "invite" | "knock" => true,
                "restricted" | "knock_restricted" => {
                    self.satisfies_restricted_allow(&ctx, user).await? != Some(true)
                }
                _ => false,
            },
        };
        // An invitation does not let a guest in either.
        let no_guest = !guests_may_join(ctx.get(StateEventType::RoomGuestAccess, "")?)
            && self.is_guest(user).await?;
        if !can_invite || !asks_for_it || no_guest {
            return Ok(());
        }
        drop(guard);
        self.invite_user(room_id, operator, user, None, false)
            .await
            .map_err(|error| match error {
                Error::InviteIgnored => {
                    Error::forbidden("The account ignores your invitations to a room.")
                }
                other => other,
            })?;
        Ok(())
    }

    async fn join_local(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
        client_content_wins: bool,
    ) -> Result<StoredEvent> {
        let _guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[user]).await?;

        let current = ctx.membership(user)?;
        if current == Some(MembershipState::Ban) {
            return Err(Error::forbidden("You are banned from this room."));
        }
        if current == Some(MembershipState::Join) {
            let id = ctx.member(user)?.map(|p| p.event_id().to_owned());
            if let Some(id) = id
                && let Some(ev) = self.store.get_event(&id).await?
            {
                if !client_content_wins {
                    return Ok(ev);
                }
                // The same content again is the same event. The fields only the server sets
                // are left out on both sides: a client that copies the current event (to
                // change its name in this room, say) cannot set them.
                let wanted = self.join_content(user, reason, extra, true).await?;
                let mut have =
                    serde_json::from_str::<Value>(ev.pdu.content().get()).unwrap_or_default();
                if let Some(have) = have.as_object_mut() {
                    have.retain(|k, _| !SERVER_SET_JOIN_FIELDS.contains(&k.as_str()));
                }
                if have == wanted {
                    return Ok(ev);
                }
            }
        }

        self.check_room_admission(room_id).await?;
        self.check_federation_members(room_id).await?;
        if !guests_may_join(ctx.get(StateEventType::RoomGuestAccess, "")?)
            && self.is_guest(user).await?
        {
            return Err(guests_not_allowed());
        }
        let join_rule = join_rule(&ctx)?;
        let mut authorised_by = None;
        let already_allowed = matches!(
            current,
            Some(MembershipState::Invite | MembershipState::Join)
        );
        match join_rule.as_str() {
            "public" => {}
            "invite" | "knock" if already_allowed => {}
            "invite" | "knock" => {
                return Err(Error::forbidden("You are not invited to this room."));
            }
            "restricted" | "knock_restricted" if already_allowed => {}
            "restricted" | "knock_restricted" => {
                if self.satisfies_restricted_allow(&ctx, user).await? != Some(true) {
                    return Err(Error::forbidden("You are not allowed to join this room."));
                }
                // Resident server vouches for the join with a local user who can invite.
                let authoriser = self.find_join_authoriser(&mut ctx).await?.ok_or_else(|| {
                    Error::matrix(
                        ruma::api::error::ErrorKind::UnableToGrantJoin,
                        http::StatusCode::FORBIDDEN,
                        "No local user can authorise this join.",
                    )
                })?;
                authorised_by = Some(authoriser);
            }
            _ => return Err(Error::forbidden("Unknown join rule.")),
        }

        let turn = self.profile_turn(user).await;
        let mut content = self
            .join_content(user, reason, extra, client_content_wins)
            .await?;
        if let Some(authoriser) = authorised_by {
            content["join_authorised_via_users_server"] = json!(authoriser);
        }
        let ev = self
            .send_local_event_locked(
                &mut ctx,
                LocalEvent::new(
                    room_id.to_owned(),
                    user.to_owned(),
                    TimelineEventType::RoomMember,
                )
                .state_key(user.as_str())
                .content(&content)?,
            )
            .await?;
        drop(turn);
        // Another name or picture for who is in the room already brings nothing else with it.
        if current != Some(MembershipState::Join) {
            self.after_user_joined(user, room_id).await;
        }
        Ok(ev)
    }

    /// A join event's content: the profile's name and picture and the reason, with the
    /// client's own fields added (or, when `client_content_wins`, put in place of the
    /// profile's), but never the fields only the server sets.
    pub async fn join_content(
        &self,
        user: &UserId,
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
        client_content_wins: bool,
    ) -> Result<Value> {
        let mut content = self.member_content_for(user, "join", reason).await?;
        for (k, v) in extra.into_iter().flatten() {
            if k != "membership"
                && !SERVER_SET_JOIN_FIELDS.contains(&k.as_str())
                && (client_content_wins || content.get(k).is_none())
            {
                content[k] = v.clone();
            }
        }
        Ok(content)
    }

    /// Housekeeping once a local user has joined a room: push rules for an upgraded room's
    /// predecessor carry over, and the servers the user now shares a room with for the first
    /// time are told the user's devices and presence.
    pub async fn after_user_joined(&self, user: &UserId, room_id: &RoomId) {
        match self.servers_new_to(user, room_id).await {
            Ok(new) if !new.is_empty() => {
                self.send_presence_to_new_servers(user, &new);
                if let Err(e) = self.send_device_lists_to(user, new).await {
                    tracing::debug!(error = %e, %user, %room_id, "announcing devices to new servers failed");
                }
            }
            Ok(_) => {}
            Err(e) => {
                tracing::debug!(error = %e, %user, %room_id, "servers new to the user unknown");
            }
        }
        if let Ok(Some(create)) = self
            .state_content(room_id, &StateEventType::RoomCreate, "")
            .await
            && let Some(pred) = create
                .get("predecessor")
                .and_then(|p| p.get("room_id"))
                .and_then(Value::as_str)
            && let Ok(old) = ruma::OwnedRoomId::try_from(pred)
        {
            if let Err(e) = self.copy_room_push_rules(user, &old, room_id).await {
                tracing::debug!(error = %e, "copying push rules from predecessor failed");
            }
            if let Err(e) = self.copy_room_tags(user, &old, room_id).await {
                tracing::debug!(error = %e, "copying tags from predecessor failed");
            }
        }
    }

    /// The servers in `room_id` that share no other room with the local `user`, which a join
    /// tells the user's device list and presence. The specification asks for the device list:
    /// such a server was not sent the user's device changes so far, and a copy it kept from an
    /// earlier shared room may be out of date. It was not sent the user's presence either.
    ///
    /// Empty for a room that brings more than a handful of new servers. Telling them would be
    /// a burst of traffic to servers that mostly never look at this user, and those that do
    /// ask for the devices when they need them (which is all that Synapse and Dendrite rely
    /// on); the presence reaches them with the user's next change or repeat.
    async fn servers_new_to(
        &self,
        user: &UserId,
        room_id: &RoomId,
    ) -> Result<Vec<OwnedServerName>> {
        /// The most servers a join announces the user's devices and presence to.
        const MOST_NEW_SERVERS: usize = 20;
        /// A room with more servers than this is not looked at: working out which of them
        /// are new costs a query for every other room of the user.
        const MOST_SERVERS_LOOKED_AT: usize = 500;
        if !self.is_local(user) {
            return Ok(Vec::new());
        }
        let mut new = self.remote_servers_in_room(room_id).await?;
        if new.is_empty() || new.len() > MOST_SERVERS_LOOKED_AT {
            return Ok(Vec::new());
        }
        for other in self.store.rooms_for_user(user, "join").await? {
            if other == room_id {
                continue;
            }
            let known: std::collections::HashSet<_> = self
                .remote_servers_in_room(&other)
                .await?
                .into_iter()
                .collect();
            new.retain(|s| !known.contains(s));
            if new.is_empty() {
                return Ok(new);
            }
        }
        if new.len() > MOST_NEW_SERVERS {
            tracing::debug!(%user, %room_id, servers = new.len(), "too many new servers to announce devices to");
            return Ok(Vec::new());
        }
        Ok(new)
    }

    /// Knock on a room this server is in (join rule `knock` or `knock_restricted`).
    pub async fn knock_room(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
    ) -> Result<StoredEvent> {
        let _guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[user]).await?;
        if !ctx.rules.authorization.knocking {
            return Err(Error::forbidden(
                "This room version does not support knocking.",
            ));
        }
        match ctx.membership(user)? {
            Some(MembershipState::Join) => {
                return Err(Error::forbidden("You are already in this room."));
            }
            Some(MembershipState::Invite) => {
                return Err(Error::forbidden("You are already invited to this room."));
            }
            Some(MembershipState::Ban) => {
                return Err(Error::forbidden("You are banned from this room."));
            }
            _ => {}
        }
        if !matches!(join_rule(&ctx)?.as_str(), "knock" | "knock_restricted") {
            return Err(Error::forbidden("This room does not allow knocking."));
        }
        self.check_room_admission(room_id).await?;
        let content = self.member_content_for(user, "knock", reason).await?;
        self.send_local_event_locked(
            &mut ctx,
            LocalEvent::new(
                room_id.to_owned(),
                user.to_owned(),
                TimelineEventType::RoomMember,
            )
            .state_key(user.as_str())
            .content(&content)?,
        )
        .await
    }

    /// Whether `user` is joined to one of the rooms named by the restricted join rule. `None`
    /// when there is a room among them whose members this server does not know, and the user is
    /// in none of the others.
    pub async fn satisfies_restricted_allow(
        &self,
        ctx: &RoomContext,
        user: &UserId,
    ) -> Result<Option<bool>> {
        let Some(jr) = ctx.get(StateEventType::RoomJoinRules, "")? else {
            return Ok(Some(false));
        };
        let v: Value = serde_json::from_str(jr.content().get())?;
        let Some(allow) = v.get("allow").and_then(|a| a.as_array()) else {
            return Ok(Some(false));
        };
        let mut all_known = true;
        for rule in allow {
            if rule.get("type").and_then(|t| t.as_str()) != Some("m.room_membership") {
                continue;
            }
            let Some(other) = rule.get("room_id").and_then(|r| r.as_str()) else {
                continue;
            };
            let Ok(other) = OwnedRoomId::try_from(other) else {
                continue;
            };
            // Our view of a room we are no longer in may be stale: only rooms with a local
            // member still count.
            let we_are_in = self.we_are_in(&other).await?;
            all_known &= we_are_in;
            if we_are_in
                && let Some(m) = self.store.get_membership(&other, user).await?
                && m.membership == MembershipState::Join
            {
                return Ok(Some(true));
            }
        }
        Ok(all_known.then_some(false))
    }

    /// A joined local user with enough power to invite, to put in
    /// `join_authorised_via_users_server`.
    pub async fn find_join_authoriser(&self, ctx: &mut RoomContext) -> Result<Option<OwnedUserId>> {
        let ours = (self.store)
            .members_of_server(&ctx.room_id, &self.config.server_name, i64::MAX)
            .await?;
        for user in ours.into_iter().map(|m| m.user_id) {
            if self.can_authorise_joins(ctx, &user).await? {
                return Ok(Some(user));
            }
        }
        Ok(None)
    }

    /// Whether a local user can be named in `join_authorised_via_users_server`.
    pub async fn can_authorise_joins(&self, ctx: &mut RoomContext, user: &UserId) -> Result<bool> {
        if !self.is_local(user) || !power::can(&ctx.state, user, "invite", &ctx.rules) {
            return Ok(false);
        }
        self.look_up_members(ctx, &[user]).await?;
        Ok(ctx.membership(user)? == Some(MembershipState::Join))
    }

    /// Leave a room, reject an invite or withdraw a knock, here or through the servers that are
    /// in the room.
    pub async fn leave_room(
        &self,
        room_id: &RoomId,
        user: &UserId,
        reason: Option<&str>,
    ) -> Result<Option<StoredEvent>> {
        let via = self.servers_to_leave_through(room_id, user).await?;
        if !via.is_empty() {
            self.federation()
                .remote_leave(user, room_id, &via, reason)
                .await?;
            return match self.store.get_membership(room_id, user).await? {
                Some(member) => Ok(self.store.get_event(&member.event_id).await?),
                None => Ok(None),
            };
        }
        let _guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[user]).await?;
        self.leave_locked(&mut ctx, user, reason).await
    }

    /// The servers that can end the invitation or the knock of a user in a room that nobody of
    /// this server is in, the likeliest first. None when this server can do that itself.
    async fn servers_to_leave_through(
        &self,
        room_id: &RoomId,
        user: &UserId,
    ) -> Result<Vec<OwnedServerName>> {
        let Some(member) = self.store.get_membership(room_id, user).await? else {
            return Ok(vec![]);
        };
        let knocks = member.membership == MembershipState::Knock;
        if !knocks
            && (member.membership != MembershipState::Invite || self.is_local(&member.sender))
        {
            return Ok(vec![]);
        }
        if self.we_are_in(room_id).await? {
            return Ok(vec![]);
        }
        if !knocks {
            return Ok(vec![member.sender.server_name().to_owned()]);
        }
        let joined = self.store.members(room_id, Some("join")).await?;
        // The one that took the knock. It may be gone or have left the room: then whoever else
        // is known to have been in it.
        let mut via = Vec::from_iter(self.store.knocked_via(room_id, user).await?);
        let state = self.store.get_invite_state(room_id, user).await?;
        let senders = state.iter().flatten().filter_map(|event| {
            let sender = event.get("sender")?.as_str()?;
            <&UserId>::try_from(sender).ok()
        });
        let known = (joined.iter().map(|m| m.user_id.server_name()))
            .chain(senders.map(UserId::server_name))
            .chain(room_id.server_name());
        for server in known {
            if via.len() == MAX_SERVERS_TO_LEAVE_THROUGH {
                break;
            }
            if *server != self.config.server_name && !via.iter().any(|known| known == server) {
                via.push(server.to_owned());
            }
        }
        Ok(via)
    }

    pub(crate) async fn leave_locked(
        &self,
        ctx: &mut RoomContext,
        user: &UserId,
        reason: Option<&str>,
    ) -> Result<Option<StoredEvent>> {
        self.look_up_members(ctx, &[user]).await?;
        match ctx.membership(user)? {
            Some(MembershipState::Join | MembershipState::Invite | MembershipState::Knock) => {}
            Some(MembershipState::Leave) => return Ok(None),
            Some(MembershipState::Ban) => {
                return Err(Error::forbidden("You are banned from this room."));
            }
            _ => return Err(Error::forbidden("You are not in this room.")),
        }
        let content = self.member_content_for(user, "leave", reason).await?;
        let room_id = ctx.room_id.clone();
        let ev = self
            .send_local_event_locked(
                ctx,
                LocalEvent::new(room_id, user.to_owned(), TimelineEventType::RoomMember)
                    .state_key(user.as_str())
                    .content(&content)?,
            )
            .await?;
        Ok(Some(ev))
    }

    /// Invite a user.
    pub async fn invite_user(
        &self,
        room_id: &RoomId,
        inviter: &UserId,
        invitee: &UserId,
        reason: Option<&str>,
        is_direct: bool,
    ) -> Result<StoredEvent> {
        self.check_invitee(invitee).await?;
        let guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[inviter, invitee]).await?;
        if self.is_local(invitee) {
            return self
                .invite_locked(&mut ctx, inviter, invitee, reason, is_direct)
                .await;
        }
        // Remote invitee: build the event, have their server sign it, then persist that copy.
        // The room's policy server, if it has one, signs before the invitee's server sees it.
        let ev = self
            .invitation(&mut ctx, inviter, invitee, reason, is_direct)
            .await?;
        let built = self.build_local_event_locked(&mut ctx, ev).await?;
        let built = self.policy_sign_local(&ctx, built).await?;
        let stripped = Self::stripped_state_for_invite(&ctx);
        // Their server takes its time. The room does not wait for that.
        drop(guard);
        let signed = self
            .federation()
            .remote_invite(&built, &ctx.version, stripped)
            .await?;
        let _guard = self.lock_room(room_id).await;
        let mut now = self.room_context(room_id, &[inviter, invitee]).await?;
        Self::check_invitation(&now, inviter, invitee)?;
        if now.extremities == ctx.extremities {
            return self.persist_built_event_locked(&mut now, signed).await;
        }
        // The room went on in the meantime: the invitation branches off where it was made, and
        // has to be allowed by what the room is now as well.
        now.check_allowed(&signed)?;
        let fan_out = self.fan_outs.begin(room_id);
        self.federation()
            .take_in_own_event(&signed, &now.version)
            .await?;
        let stored = self.store.get_event(signed.event_id()).await;
        if let Ok(Some(stored)) = &stored {
            fan_out.stored(stored.stream_ordering);
        }
        self.tell_other_servers(&signed, fan_out);
        stored?.ok_or_else(|| Error::internal("an invitation that was taken in is not there"))
    }

    /// An invitation for a user of this server, whom [`Self::check_invitee`] has found to exist.
    pub(crate) async fn invite_locked(
        &self,
        ctx: &mut RoomContext,
        inviter: &UserId,
        invitee: &UserId,
        reason: Option<&str>,
        is_direct: bool,
    ) -> Result<StoredEvent> {
        let ev = self
            .invitation(ctx, inviter, invitee, reason, is_direct)
            .await?;
        self.send_local_event_locked(ctx, ev).await
    }

    /// The event of an invitation that the room and the invitee allow.
    async fn invitation(
        &self,
        ctx: &mut RoomContext,
        inviter: &UserId,
        invitee: &UserId,
        reason: Option<&str>,
        is_direct: bool,
    ) -> Result<LocalEvent> {
        self.look_up_members(ctx, &[inviter, invitee]).await?;
        Self::check_invitation(ctx, inviter, invitee)?;
        self.check_takes_invitations(invitee, inviter).await?;
        let mut content = self.member_content_for(invitee, "invite", reason).await?;
        if is_direct {
            content["is_direct"] = json!(true);
        }
        LocalEvent::new(
            ctx.room_id.clone(),
            inviter.to_owned(),
            TimelineEventType::RoomMember,
        )
        .state_key(invitee.as_str())
        .content(&content)
    }

    /// Whether the two are in the room, or not, as an invitation requires.
    fn check_invitation(ctx: &RoomContext, inviter: &UserId, invitee: &UserId) -> Result<()> {
        match ctx.membership(invitee)? {
            Some(MembershipState::Join) => {
                return Err(Error::forbidden("User is already in the room."));
            }
            Some(MembershipState::Ban) => {
                return Err(Error::forbidden("User is banned from the room."));
            }
            _ => {}
        }
        if ctx.membership(inviter)? != Some(MembershipState::Join) {
            return Err(Error::forbidden("You are not in the room."));
        }
        Ok(())
    }

    /// Whether `invitee` takes invitations from `inviter`, as far as this server knows.
    pub(crate) async fn check_takes_invitations(
        &self,
        invitee: &UserId,
        inviter: &UserId,
    ) -> Result<()> {
        if !self.is_local(invitee) {
            if self.config.allows_federation_with(invitee.server_name()) {
                return Ok(());
            }
            return Err(Error::forbidden(
                "Federation with the invitee's server is not permitted.",
            ));
        }
        let decision = self.invite_decision(invitee, inviter).await?;
        if let Some(errcode) = decision.errcode() {
            return Err(Error::custom(
                errcode,
                http::StatusCode::FORBIDDEN,
                "The invitee does not accept invites from you.",
            ));
        }
        if decision == crate::invite_filter::InviteDecision::Ignore {
            return Err(Error::InviteIgnored);
        }
        Ok(())
    }

    /// Change someone else's membership: kick, ban or unban them.
    pub async fn set_membership_of_other(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        target: &UserId,
        change: OtherMembership,
        reason: Option<&str>,
    ) -> Result<StoredEvent> {
        let _guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[sender, target]).await?;
        if ctx.membership(sender)? != Some(MembershipState::Join) {
            return Err(Error::forbidden("You are not in the room."));
        }
        let current = ctx.membership(target)?;
        change
            .applies_to(current.as_ref())
            .map_err(Error::forbidden)?;
        if change != OtherMembership::Ban
            && current == Some(MembershipState::Ban)
            && !power::can(&ctx.state, sender, "ban", &ctx.rules)
        {
            return Err(Error::forbidden(
                "You do not have permission to unban users.",
            ));
        }
        let membership = change.membership();
        let mut content = json!({ "membership": membership });
        if let Some(r) = reason {
            content["reason"] = json!(r);
        }
        self.send_local_event_locked(
            &mut ctx,
            LocalEvent::new(
                room_id.to_owned(),
                sender.to_owned(),
                TimelineEventType::RoomMember,
            )
            .state_key(target.as_str())
            .content(&content)?,
        )
        .await
        .map_err(|e| match e {
            Error::Matrix {
                kind: ruma::api::error::ErrorKind::Forbidden,
                message,
                ..
            } => {
                tracing::debug!(%sender, %target, membership, reason = %message, "membership change refused");
                Error::forbidden("You do not have permission to do that.")
            }
            other => other,
        })
    }

    /// Forget a room the user has left.
    pub async fn forget_room(&self, room_id: &RoomId, user: &UserId) -> Result<()> {
        match self.store.get_membership(room_id, user).await? {
            Some(m) if m.membership == MembershipState::Join => Err(Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::BAD_REQUEST,
                "You must leave the room before forgetting it.",
            )),
            // A pending invite or knock is not a room left (the spec's 400: "The user has not
            // left the room"); forgetting it would hide it from every client while it stays
            // open for the other side (tracker #116).
            Some(m) if m.membership == MembershipState::Invite => Err(Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::BAD_REQUEST,
                "Reject the invite before forgetting the room.",
            )),
            Some(m) if m.membership == MembershipState::Knock => Err(Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::BAD_REQUEST,
                "Withdraw the knock before forgetting the room.",
            )),
            Some(_) => {
                self.store.set_forgotten(room_id, user, true).await?;
                self.store.forget_gone_room(room_id, user).await?;
                Ok(())
            }
            // The room was deleted, or was never there.
            None if self.store.forget_gone_room(room_id, user).await? => Ok(()),
            None => Err(Error::not_found("You have never been in this room.")),
        }
    }

    /// Rooms the user is currently joined to.
    pub async fn joined_rooms(&self, user: &UserId) -> Result<Vec<OwnedRoomId>> {
        Ok(self.store.rooms_for_user(user, "join").await?)
    }

    /// Whether the user is currently joined.
    pub async fn is_joined(&self, room_id: &RoomId, user: &UserId) -> Result<bool> {
        Ok(self
            .store
            .get_membership(room_id, user)
            .await?
            .is_some_and(|m| m.membership == MembershipState::Join))
    }

    /// Whether one of our users is in the room, so that what is here of it is how it is. Of
    /// other rooms there can be something here as well: the member event of somebody who is
    /// invited or has knocked, or the state as it was when the last of our users left.
    pub async fn we_are_in(&self, room_id: &RoomId) -> Result<bool> {
        let us = &self.config.server_name;
        Ok(self.store.server_in_room(room_id, us).await?)
    }
}

/// A change to someone else's membership. Kicking and unbanning both send a `leave`, and are
/// told apart by the membership they start from: a kick must not lift a ban, and an unban must
/// not remove a member (tracker #451).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtherMembership {
    /// `POST /kick`: a member, or someone with an open invite or knock.
    Kick,
    /// `POST /ban`: anyone.
    Ban,
    /// `POST /unban`: someone who is banned.
    Unban,
    /// A `leave` written as a state event, which says neither: whoever has a membership to end.
    Leave,
}

impl OtherMembership {
    fn membership(self) -> &'static str {
        match self {
            Self::Ban => "ban",
            Self::Kick | Self::Unban | Self::Leave => "leave",
        }
    }

    /// Whether the change makes sense for someone whose membership is `current`; the message
    /// for the one who asked when it does not.
    fn applies_to(
        self,
        current: Option<&MembershipState>,
    ) -> std::result::Result<(), &'static str> {
        let banned = current == Some(&MembershipState::Ban);
        let present = matches!(
            current,
            Some(MembershipState::Join | MembershipState::Invite | MembershipState::Knock)
        );
        match self {
            Self::Kick if banned => Err("That user is banned. Unban them to lift the ban."),
            Self::Unban if !banned => Err("That user is not banned."),
            Self::Kick | Self::Leave if !present && !banned => {
                Err("The selected account has no membership in this room.")
            }
            _ => Ok(()),
        }
    }
}

pub(crate) fn join_rule(ctx: &RoomContext) -> Result<String> {
    Ok(ctx
        .get(StateEventType::RoomJoinRules, "")?
        .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
        .and_then(|v| {
            v.get("join_rule")
                .and_then(|j| j.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "invite".to_owned()))
}

impl Services {
    /// Stripped state for a remote invite, from the in-memory room context.
    fn stripped_state_for_invite(ctx: &RoomContext) -> Vec<Value> {
        let mut out = Vec::new();
        for pdu in ctx.state.values() {
            let keep = matches!(
                pdu.state_tuple(),
                Some((
                    StateEventType::RoomCreate
                        | StateEventType::RoomJoinRules
                        | StateEventType::RoomName
                        | StateEventType::RoomAvatar
                        | StateEventType::RoomCanonicalAlias
                        | StateEventType::RoomTopic
                        | StateEventType::RoomEncryption,
                    _
                ))
            );
            if keep {
                // As it was signed: the invitee's server can check it by its hash and signature.
                out.push(canonical::to_json_value(pdu.to_federation_json()));
            }
        }
        out
    }
}
