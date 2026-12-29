//! `POST /createRoom`.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use asaroton_core::{builder::random_room_id, room_version};
use asaroton_store::{RoomAlias, RoomInfo, now_ts};
use futures::StreamExt as _;
use ruma::{
    OwnedRoomAliasId, OwnedRoomId, OwnedUserId, RoomId, RoomVersionId, UserId,
    api::client::room::{Visibility, create_room::v3::RoomPreset},
    events::{StateEventType, TimelineEventType},
    room_version_rules::RoomIdFormatVersion,
    serde::Raw,
};
use serde_json::{Value, json};

use crate::{
    Error, Result, Services,
    rooms::{
        making::InTheMaking,
        pipeline::{LocalEvent, RoomContext},
        power::raise_tombstone,
        timeline::{bad_alias, named_aliases},
    },
};

/// Everything the client may ask for when creating a room.
#[derive(Debug)]
pub struct CreateRoomRequest {
    pub creator: OwnedUserId,
    pub room_version: Option<RoomVersionId>,
    pub visibility: Option<Visibility>,
    pub preset: Option<RoomPreset>,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub room_alias_name: Option<String>,
    pub invite: Vec<OwnedUserId>,
    pub is_direct: bool,
    pub creation_content: Option<Value>,
    pub power_level_content_override: Option<Value>,
    /// `(event_type, state_key, content)` triples in client order.
    pub initial_state: Vec<(String, String, Value)>,
    /// The room's ID, when something had to name the room before it is made (an upgrade's
    /// tombstone); `None` for a random one. Not used in the room versions that derive the ID
    /// from the create event.
    pub room_id: Option<OwnedRoomId>,
}

impl Services {
    /// Makes a room known to this server. Every way a room comes in goes through here: a
    /// room that is created, joined or knocked on, and one a user is invited to. Returns
    /// whether the room is new.
    ///
    /// A new room of version 1 is worth a warning: state resolution for that version is
    /// not implemented (see `Federation::resolve_states`), and whoever runs the server
    /// should know that it is in such a room before the approximation matters.
    pub async fn register_room(&self, room: RoomInfo) -> Result<bool> {
        let approximated = room_version::rules(&room.room_version)
            .is_ok_and(|rules| asaroton_core::state::needs_state_res_v1(&rules));
        let (room_id, version) = (room.room_id.clone(), room.room_version.clone());
        let is_new = match self.store.create_room(room).await {
            Err(asaroton_store::Error::RoomIsLeaving) => return Err(Error::room_is_leaving()),
            done => done?,
        };
        if is_new && approximated {
            tracing::warn!(
                %room_id,
                room_version = %version,
                "a room of version 1 has come to this server (created, joined, knocked on or invited to): state resolution for that version is approximated here (docs/spec-coverage.md), and the server can come to disagree with other servers about the room's state"
            );
        }
        Ok(is_new)
    }

    /// The version of a room, if this server is sure of it: it has the room's state, and the
    /// create event in that has the version. An invitation tells one too, but any server can
    /// send that, for any room and with any version.
    pub async fn certain_room_version(&self, room_id: &RoomId) -> Result<Option<RoomVersionId>> {
        let create = StateEventType::RoomCreate;
        if self
            .store
            .current_state_event(room_id, &create, "")
            .await?
            .is_none()
        {
            return Ok(None);
        }
        let room = self.store.get_room(room_id).await?;
        Ok(room.map(|room| room.room_version))
    }

    /// Registers a room by what is now known of its version, also when an earlier invitation
    /// told another one. The version that is certain (see
    /// [`certain_room_version`](Self::certain_room_version)) stays; the caller has compared.
    /// Caller holds the room lock: the version becomes certain only at the end of a join.
    pub async fn register_room_version(&self, room: RoomInfo) -> Result<()> {
        let (room_id, version) = (room.room_id.clone(), room.room_version.clone());
        if self.register_room(room).await? {
            return Ok(());
        }
        let known = self.store.get_room(&room_id).await?;
        let Some(known) = known.filter(|known| known.room_version != version) else {
            return Ok(());
        };
        if self.certain_room_version(&room_id).await?.is_some() {
            return Ok(());
        }
        tracing::info!(%room_id, was = %known.room_version, now = %version, "a room has another version than an earlier invitation said");
        self.store.set_room_version(&room_id, &version).await?;
        self.forget_room_context(&room_id);
        Ok(())
    }

    /// Create a room and send its invitations.
    pub async fn create_room(&self, req: CreateRoomRequest) -> Result<OwnedRoomId> {
        let room_id = self.write_new_room(&req).await?;
        self.invite_at_creation(&room_id, &req).await;
        Ok(room_id)
    }

    /// Like [`Self::create_room`], for a client that does not wait forever: it hears of the room
    /// when the invitations are settled, or else after ten seconds. Those that are left go on.
    pub async fn create_room_for_client(
        self: &Arc<Self>,
        req: CreateRoomRequest,
    ) -> Result<OwnedRoomId> {
        const PATIENCE: Duration = Duration::from_secs(10);
        let room_id = self.write_new_room(&req).await?;
        let (services, room) = (Arc::clone(self), room_id.clone());
        // A stop waits for them as it does for a request.
        let write = self.closing.write();
        let inviting = tokio::spawn(async move {
            services.invite_at_creation(&room, &req).await;
            drop(write);
        });
        if tokio::time::timeout(PATIENCE, inviting).await.is_err() {
            tracing::debug!(%room_id, "the invitations to a new room take long and go on by themselves");
        }
        Ok(room_id)
    }

    /// Sends the whole initial event sequence of a new room under the room lock.
    async fn write_new_room(&self, req: &CreateRoomRequest) -> Result<OwnedRoomId> {
        let version = req
            .room_version
            .clone()
            .unwrap_or_else(|| self.config.default_room_version.clone());
        let rules = room_version::rules(&version).map_err(|_| Error::unsupported_room_version())?;
        let creator = req.creator.clone();

        // --- alias is checked before anything is persisted ------------------------------
        let alias = match &req.room_alias_name {
            Some(local) => {
                let alias =
                    OwnedRoomAliasId::try_from(format!("#{local}:{}", self.config.server_name))
                        .map_err(|_| Error::invalid_param("Invalid room alias name."))?;
                if self.store.get_alias(&alias).await?.is_some() {
                    return Err(Error::matrix(
                        ruma::api::error::ErrorKind::RoomInUse,
                        http::StatusCode::BAD_REQUEST,
                        "Another room already uses that alias.",
                    ));
                }
                Some(alias)
            }
            None => None,
        };

        // A room has one create event, and it is written here. One among `initial_state`
        // would not be refused where state events are otherwise checked: in the room
        // versions whose room ID is the hash of the create event it has no room ID of its
        // own, and would be stored as the first event of yet another room.
        if req
            .initial_state
            .iter()
            .any(|(ty, _, _)| ty == "m.room.create")
        {
            return Err(Error::bad_json(
                "initial_state cannot contain m.room.create.",
            ));
        }

        // No address leads to the room yet but the one that it is made with.
        for (ty, _, content) in &req.initial_state {
            if ty == "m.room.canonical_alias" {
                let own = alias.as_ref().map(|alias| alias.as_str());
                let named = named_aliases(content)?;
                if let Some(other) = named.into_iter().find(|named| Some(*named) != own) {
                    return Err(bad_alias(other));
                }
            }
        }

        // No room is made for an invitation that is known to fail, nor kept waiting by an
        // appservice that is asked for one of its users.
        for invitee in &req.invite {
            self.check_invitee(invitee).await?;
            match self.check_takes_invitations(invitee, &creator).await {
                Ok(()) | Err(Error::InviteIgnored) => {}
                Err(e) => return Err(e),
            }
        }

        let preset = req.preset.clone().unwrap_or(match req.visibility {
            Some(Visibility::Public) => RoomPreset::PublicChat,
            _ => RoomPreset::PrivateChat,
        });

        // --- m.room.create --------------------------------------------------------------
        let mut create_content = match req.creation_content.clone() {
            Some(Value::Object(m)) => Value::Object(m),
            Some(_) => return Err(Error::bad_json("creation_content must be an object.")),
            None => json!({}),
        };
        create_content["room_version"] = json!(version.as_str());
        if !rules.authorization.use_room_create_sender {
            create_content["creator"] = json!(creator);
        }
        if rules.authorization.explicitly_privilege_room_creators {
            // Additional creators: whatever the client listed, plus everyone invited at
            // creation (they are trusted like the creator).
            let mut extra: Vec<OwnedUserId> = match create_content.get("additional_creators") {
                None => Vec::new(),
                Some(Value::Array(items)) => {
                    let mut out = Vec::new();
                    for i in items {
                        let id = i
                            .as_str()
                            .and_then(|s| OwnedUserId::try_from(s).ok())
                            .ok_or_else(|| {
                                Error::bad_json("additional_creators must be valid user IDs.")
                            })?;
                        out.push(id);
                    }
                    out
                }
                Some(_) => return Err(Error::bad_json("additional_creators must be an array.")),
            };
            // A trusted private chat treats the people invited at creation as peers of the
            // creator, which in these room versions means being creators themselves.
            if preset == RoomPreset::TrustedPrivateChat {
                for u in &req.invite {
                    if *u != creator && !extra.contains(u) {
                        extra.push(u.clone());
                    }
                }
            }
            if extra.is_empty() {
                create_content
                    .as_object_mut()
                    .map(|o| o.remove("additional_creators"));
            } else {
                create_content["additional_creators"] = json!(extra);
            }
        } else if create_content.get("additional_creators").is_some() {
            return Err(Error::bad_json(
                "additional_creators is only valid in room versions with privileged creators.",
            ));
        }
        if version != RoomVersionId::V1 && create_content.get("room_version").is_none() {
            create_content["room_version"] = json!(version.as_str());
        }

        let provisional_room_id = if rules.room_id_format == RoomIdFormatVersion::V1 {
            req.room_id
                .clone()
                .unwrap_or_else(|| random_room_id(&self.config.server_name))
        } else {
            // v12: the real ID comes from the create event; use a placeholder for the request.
            OwnedRoomId::try_from("!pending").map_err(|e| Error::internal(e.to_string()))?
        };

        let mut ctx = RoomContext::of_new_room(
            provisional_room_id.clone(),
            version.clone(),
            rules.clone(),
            self.room_contexts.times_forgotten(&provisional_room_id),
        );

        // The create event needs the room row to exist for the store's version lookup. For v12
        // we only know the ID after building, so build first (no persistence), then register.
        let create_ev = LocalEvent::new(
            provisional_room_id.clone(),
            creator.clone(),
            TimelineEventType::RoomCreate,
        )
        .state_key("")
        .content(&create_content)?;
        // From its first event until the last of its own, the room is kept out of the
        // creator's syncs (see `rooms::making`).
        let (room_id, making) = self
            .create_room_row(&mut ctx, create_ev, &version, &creator)
            .await?;
        let guard = self.lock_room(&room_id).await;

        // The room's own events. When one of them cannot be written (the creator gave away
        // the power to send the next one, an alias that somebody took in the meantime, the
        // database), what there is of the room is taken away again, unless somebody else is
        // in it by then: a room exists whole or not at all, and the creator's syncs have not
        // been shown any of it.
        let written: Result<()> = async {
            // --- creator join ---------------------------------------------------------------
            let turn = self.profile_turn(&creator).await;
            let member_content = self.member_content_for(&creator, "join", None).await?;
            self.send_local_event_locked(
                &mut ctx,
                LocalEvent::new(
                    room_id.clone(),
                    creator.clone(),
                    TimelineEventType::RoomMember,
                )
                .state_key(creator.as_str())
                .content(&member_content)?,
            )
            .await?;
            drop(turn);

            // --- power levels ---------------------------------------------------------------
            let mut pl = default_power_levels(&creator, &rules);
            // Like Synapse: private rooms let every member invite.
            if matches!(
                preset,
                RoomPreset::PrivateChat | RoomPreset::TrustedPrivateChat
            ) {
                pl["invite"] = json!(0);
            }
            if preset == RoomPreset::TrustedPrivateChat
                && !rules.authorization.explicitly_privilege_room_creators
            {
                // (With privileged creators the invitees are creators instead, see above.)
                for u in &req.invite {
                    pl["users"][u.as_str()] = json!(100);
                }
            }
            if let Some(Value::Object(over)) = &req.power_level_content_override {
                // Each key given replaces the default wholesale, maps included (as the reference
                // implementation does), so `"events": {}` really means no per-type levels.
                for (k, v) in over {
                    pl[k] = v.clone();
                }
            }
            // Levels for types of events that the client gives are its own choice, also when they
            // have none for the tombstone. One of ours goes along with a higher `state_default`.
            let own_events = (req.power_level_content_override.as_ref())
                .is_some_and(|over| over.get("events").is_some());
            if rules.authorization.explicitly_privilege_room_creators && !own_events {
                raise_tombstone(&mut pl);
            }
            self.send_local_event_locked(
                &mut ctx,
                LocalEvent::new(
                    room_id.clone(),
                    creator.clone(),
                    TimelineEventType::RoomPowerLevels,
                )
                .state_key("")
                .content(&pl)?,
            )
            .await
            .map_err(|e| match e {
                Error::Matrix {
                    kind: ruma::api::error::ErrorKind::Forbidden,
                    ..
                } => Error::invalid_param("Invalid power_level_content_override."),
                other => other,
            })?;

            // --- canonical alias ------------------------------------------------------------
            if let Some(alias) = &alias {
                self.store
                    .create_alias(RoomAlias {
                        alias: alias.clone(),
                        room_id: room_id.clone(),
                        creator: Some(creator.clone()),
                    })
                    .await
                    .map_err(|e| match e {
                        asaroton_store::Error::AlreadyExists(_) => Error::matrix(
                            ruma::api::error::ErrorKind::RoomInUse,
                            http::StatusCode::BAD_REQUEST,
                            "Another room already uses that alias.",
                        ),
                        other => other.into(),
                    })?;
            }

            // --- preset state ---------------------------------------------------------------
            let (join_rule, history, guest) = match preset {
                RoomPreset::PublicChat => ("public", "shared", "forbidden"),
                RoomPreset::PrivateChat | RoomPreset::TrustedPrivateChat => {
                    ("invite", "shared", "can_join")
                }
                _ => ("invite", "shared", "can_join"),
            };
            let initial_has = |ty: &str| {
                req.initial_state
                    .iter()
                    .any(|(t, k, _)| t == ty && k.is_empty())
            };
            if !initial_has("m.room.join_rules") {
                self.send_state_locked(
                    &mut ctx,
                    &room_id,
                    &creator,
                    "m.room.join_rules",
                    "",
                    json!({ "join_rule": join_rule }),
                )
                .await?;
            }
            if !initial_has("m.room.history_visibility") {
                self.send_state_locked(
                    &mut ctx,
                    &room_id,
                    &creator,
                    "m.room.history_visibility",
                    "",
                    json!({ "history_visibility": history }),
                )
                .await?;
            }
            if guest == "can_join" && !initial_has("m.room.guest_access") {
                self.send_state_locked(
                    &mut ctx,
                    &room_id,
                    &creator,
                    "m.room.guest_access",
                    "",
                    json!({ "guest_access": guest }),
                )
                .await?;
            }

            // --- initial_state, name, topic -------------------------------------------------
            for (ty, key, content) in &req.initial_state {
                self.send_state_locked(&mut ctx, &room_id, &creator, ty, key, content.clone())
                    .await?;
            }
            if let Some(name) = &req.name {
                self.send_state_locked(
                    &mut ctx,
                    &room_id,
                    &creator,
                    "m.room.name",
                    "",
                    json!({ "name": name }),
                )
                .await?;
            }
            if let Some(topic) = &req.topic {
                // Plain `topic` plus the extensible `m.topic` representation (spec v1.15+).
                let content = json!({
                    "topic": topic,
                    "m.topic": { "m.text": [{ "body": topic }] },
                });
                self.send_state_locked(&mut ctx, &room_id, &creator, "m.room.topic", "", content)
                    .await?;
            }
            if let Some(alias) = &alias {
                self.send_state_locked(
                    &mut ctx,
                    &room_id,
                    &creator,
                    "m.room.canonical_alias",
                    "",
                    json!({ "alias": alias }),
                )
                .await?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = written {
            self.discard_unfinished_room(&room_id, &creator).await;
            drop(making);
            return Err(e);
        }

        // The room is whole now, and other requests may use it.
        drop(making);
        drop(guard);
        if req.visibility == Some(Visibility::Public) {
            self.store.set_room_public(&room_id, true).await?;
        }
        // A manually upgraded room (predecessor in creation content) carries the creator's
        // room-specific push rules over, like /upgrade does.
        self.after_user_joined(&creator, &room_id).await;
        Ok(room_id)
    }

    /// The invitations that come with a new room. The room is there, whether or not they
    /// succeed: the creator sees in it who is invited, and can try again.
    async fn invite_at_creation(&self, room_id: &RoomId, req: &CreateRoomRequest) {
        /// How many other servers are asked at the same time.
        const AT_ONCE: usize = 8;
        // One after another for the users of one server, so that the room's history does not
        // branch for each of them. Ours are first.
        let creator = req.creator.as_ref();
        let mut by_server: BTreeMap<_, Vec<&UserId>> = BTreeMap::new();
        for invitee in req.invite.iter().map(AsRef::<UserId>::as_ref) {
            let elsewhere = (!self.is_local(invitee)).then(|| invitee.server_name());
            let users = by_server.entry(elsewhere).or_default();
            if invitee != creator && !users.contains(&invitee) {
                users.push(invitee);
            }
        }
        let invite = async |users: Vec<&UserId>| {
            for invitee in users {
                let invited = self.invite_user(room_id, creator, invitee, None, req.is_direct);
                match invited.await {
                    Ok(_) | Err(Error::InviteIgnored) => {}
                    Err(error) => {
                        tracing::warn!(%room_id, %invitee, %error, "an invitation to a new room failed");
                    }
                }
            }
        };
        if let Some(ours) = by_server.remove(&None) {
            invite(ours).await;
        }
        futures::stream::iter(by_server.into_values())
            .for_each_concurrent(AT_ONCE, invite)
            .await;
    }

    /// Build the create event, derive the room ID, create the room row, persist the event.
    /// Also returns the mark that keeps the room out of the creator's syncs while it is
    /// written.
    async fn create_room_row(
        &self,
        ctx: &mut RoomContext,
        create_ev: LocalEvent,
        version: &RoomVersionId,
        creator: &UserId,
    ) -> Result<(OwnedRoomId, InTheMaking<'_>)> {
        if ctx.rules.room_id_format == RoomIdFormatVersion::V1 {
            let room_id = ctx.room_id.clone();
            self.register_room(RoomInfo {
                room_id: room_id.clone(),
                room_version: version.clone(),
                creator: Some(creator.to_owned()),
                is_public: false,
                created_ts: now_ts(),
            })
            .await?;
            let making = self
                .rooms_in_the_making
                .begin(&self.notifier, creator, &room_id);
            let stored = match self.send_local_event_locked(ctx, create_ev).await {
                Ok(stored) => stored,
                Err(e) => {
                    self.discard_unfinished_room(&room_id, creator).await;
                    return Err(e);
                }
            };
            making.first_event_at(stored.stream_ordering);
            return Ok((room_id, making));
        }
        // v12: build without a room_id to learn the ID, register the room, then persist.
        //
        // The ID is the hash of the create event, and two create events of one user with the
        // same content and the same millisecond are one and the same event. The timestamp is
        // the one thing that may differ, so it moves on until the ID is one no room has yet.
        // Whoever registers the room first has it; the store says who that was.
        let mut ts = ruma::MilliSecondsSinceUnixEpoch::now();
        let mut tries = 0;
        let pdu = loop {
            let pdu = asaroton_core::builder::PduBuilder::new(
                creator.to_owned(),
                TimelineEventType::RoomCreate,
            )
            .state_key("")
            .content_object(create_ev.content.clone())
            .depth(ruma::UInt::from(1u32))
            .origin_server_ts(ts)
            .build(&ctx.rules, &self.signing_key, &self.config.server_name)?;
            let is_new = self
                .register_room(RoomInfo {
                    room_id: pdu.room_id().to_owned(),
                    room_version: version.clone(),
                    creator: Some(creator.to_owned()),
                    is_public: false,
                    created_ts: now_ts(),
                })
                .await?;
            if is_new {
                break pdu;
            }
            tries += 1;
            ts =
                ts.0.checked_add(ruma::UInt::from(1u32))
                    .map(ruma::MilliSecondsSinceUnixEpoch)
                    .filter(|_| tries < 1000)
                    .ok_or_else(|| Error::internal("no free room ID for a new room"))?;
        };
        let room_id = pdu.room_id().to_owned();
        ctx.room_id = room_id.clone();
        ctx.forgotten_before = self.room_contexts.times_forgotten(&room_id);
        let mut ev = create_ev;
        ev.room_id = room_id.clone();
        ev.origin_server_ts = Some(pdu.origin_server_ts());
        let making = self
            .rooms_in_the_making
            .begin(&self.notifier, creator, &room_id);
        let stored = match self.send_local_event_locked(ctx, ev).await {
            Ok(stored) => stored,
            Err(e) => {
                self.discard_unfinished_room(&room_id, creator).await;
                return Err(e);
            }
        };
        debug_assert_eq!(stored.pdu.event_id(), pdu.event_id());
        making.first_event_at(stored.stream_ordering);
        Ok((room_id, making))
    }

    /// Takes away what was written of a room that could not be created in full. Nobody has
    /// been shown any of it: it is kept out of the creator's syncs until it is whole, and
    /// invitations go out only then. (An application service that follows the creator may
    /// have been sent the room's first events.) Should somebody else be in it or invited all
    /// the same, the room stays, unfinished as it is: one that vanished from under an
    /// invitation could neither be joined nor turned down. A ban in `initial_state` is
    /// nobody's room.
    async fn discard_unfinished_room(&self, room_id: &ruma::RoomId, creator: &UserId) {
        use ruma::events::room::member::MembershipState::{Ban, Leave};
        let is_nothing_to = |m: &asaroton_store::Membership| {
            m.user_id == *creator || matches!(m.membership, Ban | Leave)
        };
        match self.store.members(room_id, None).await {
            Ok(members) if members.iter().all(is_nothing_to) => {}
            Ok(_) => {
                tracing::debug!(%room_id, "a room whose creation failed is kept: it has other members");
                return;
            }
            Err(e) => {
                tracing::warn!(%room_id, error = %e, "could not look at a room whose creation failed");
                return;
            }
        }
        if let Err(e) = self.store.purge_room(room_id).await {
            tracing::warn!(%room_id, error = %e, "could not remove a room whose creation failed");
        }
        self.forget_room_context(room_id);
        self.federation().forget_room(room_id);
        self.bumps.forget();
    }

    pub(crate) async fn send_state_locked(
        &self,
        ctx: &mut RoomContext,
        room_id: &ruma::RoomId,
        sender: &UserId,
        event_type: &str,
        state_key: &str,
        content: Value,
    ) -> Result<()> {
        self.send_local_event_locked(
            ctx,
            LocalEvent::new(room_id.to_owned(), sender.to_owned(), event_type.to_owned())
                .state_key(state_key)
                .content(&content)?,
        )
        .await?;
        Ok(())
    }

    /// Membership event content for a local user, with profile fields filled in.
    pub async fn member_content_for(
        &self,
        user: &UserId,
        membership: &str,
        reason: Option<&str>,
    ) -> Result<Value> {
        let mut c = json!({ "membership": membership });
        if (membership == "join" || membership == "invite")
            && let Some(u) = self.store.get_user(user).await?
        {
            if let Some(name) = u.display_name {
                c["displayname"] = json!(name);
            }
            if let Some(url) = u.avatar_url {
                c["avatar_url"] = json!(url);
            }
        }
        if let Some(r) = reason {
            c["reason"] = json!(r);
        }
        Ok(c)
    }
}

/// Default power levels for a new room (matches what Synapse and the spec examples use).
fn default_power_levels(
    creator: &UserId,
    rules: &ruma::room_version_rules::RoomVersionRules,
) -> Value {
    let mut pl = json!({
        "users_default": 0,
        "events": {
            "m.room.name": 50,
            "m.room.power_levels": 100,
            "m.room.history_visibility": 100,
            "m.room.canonical_alias": 50,
            "m.room.avatar": 50,
            "m.room.tombstone": 100,
            "m.room.server_acl": 100,
            "m.room.encryption": 100,
        },
        "events_default": 0,
        "state_default": 50,
        "ban": 50,
        "kick": 50,
        "redact": 50,
        "invite": 50,
        "historical": 100,
        "users": {},
    });
    if rules.authorization.explicitly_privilege_room_creators {
        // Creators are privileged by the room version; upgrades need more than an admin.
        pl["events"]["m.room.tombstone"] = json!(150);
    } else {
        pl["users"][creator.as_str()] = json!(100);
    }
    pl
}

/// Parse `initial_state` entries from the client API representation.
pub fn initial_state_from_raw(
    raw: &[Raw<ruma::events::AnyInitialStateEvent>],
) -> Result<Vec<(String, String, Value)>> {
    /// Each entry is an event that is written while the client waits.
    const MOST: usize = 500;
    if raw.len() > MOST {
        return Err(Error::invalid_param(format!(
            "initial_state can hold at most {MOST} events. Send the others when the room is there."
        )));
    }
    let mut out = Vec::with_capacity(raw.len());
    for r in raw {
        let v: Value = serde_json::from_str(r.json().get())?;
        let ty = v
            .get("type")
            .and_then(|t| t.as_str())
            .ok_or_else(|| Error::bad_json("initial_state entry missing type"))?;
        let key = v.get("state_key").and_then(|t| t.as_str()).unwrap_or("");
        let content = v.get("content").cloned().unwrap_or_else(|| json!({}));
        out.push((ty.to_owned(), key.to_owned(), content));
    }
    Ok(out)
}

/// Takes the invitations out of `initial_state`. Who is invited there is invited like those in
/// `invite`: by the same rules, and when the room is whole.
pub fn invitations_among(
    initial_state: &mut Vec<(String, String, Value)>,
) -> Result<Vec<OwnedUserId>> {
    initial_state
        .extract_if(.., |(ty, _, content)| {
            ty == "m.room.member" && content["membership"] == "invite"
        })
        .map(|(_, user, _)| {
            OwnedUserId::try_from(user).map_err(|e| Error::invalid_param(e.to_string()))
        })
        .collect()
}

/// `(type, state_key)` helper used by callers building state lookups.
pub fn state_key(ty: &str, key: &str) -> (StateEventType, String) {
    (StateEventType::from(ty), key.to_owned())
}
