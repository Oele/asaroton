//! The local event pipeline: turn a request from a local user into a signed, authorised,
//! persisted event.
//!
//! Federated events arrive through a different entry point (the federation crate) because
//! they need state resolution across forward extremities; local sends always build on the
//! room's current state, which keeps this path simple and fast.

use std::{collections::HashSet, sync::Arc};

use asaroton_core::{
    Pdu, auth,
    builder::{EventRef, PduBuilder},
    room_version,
};
use asaroton_store::{
    CurrentStateDelta, CurrentStateEntry, EventState, PersistEvent, PersistedEvent, RedactionReach,
    RedactionRule, StateDelta, StoredEvent,
};
use ruma::{
    CanonicalJsonObject, EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId,
    OwnedUserId, RoomId, UInt, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    room_version_rules::RoomVersionRules,
};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    Error, Notification, Result, Services, fan_out::FanOut, federation_hooks::FederationHooks,
    rooms::power::StatePdus,
};

/// A request to create an event on behalf of a local user.
#[derive(Clone, Debug)]
pub struct LocalEvent {
    pub room_id: OwnedRoomId,
    pub sender: OwnedUserId,
    pub event_type: TimelineEventType,
    pub state_key: Option<String>,
    pub content: CanonicalJsonObject,
    pub redacts: Option<OwnedEventId>,
    /// Appservices may set the timestamp (`ts` massaging).
    pub origin_server_ts: Option<MilliSecondsSinceUnixEpoch>,
    /// Sent as a sticky event (MSC4354).
    pub sticky: Option<asaroton_core::sticky::Sticky>,
    /// The request or the delayed event that it was sent for, settled when it is stored.
    pub sent_as: Option<asaroton_store::SentAs>,
}

impl LocalEvent {
    pub fn new(
        room_id: OwnedRoomId,
        sender: OwnedUserId,
        event_type: impl Into<TimelineEventType>,
    ) -> Self {
        Self {
            room_id,
            sender,
            event_type: event_type.into(),
            state_key: None,
            content: CanonicalJsonObject::new(),
            redacts: None,
            origin_server_ts: None,
            sticky: None,
            sent_as: None,
        }
    }

    #[must_use]
    pub fn state_key(mut self, key: impl Into<String>) -> Self {
        self.state_key = Some(key.into());
        self
    }

    pub fn content<T: serde::Serialize>(mut self, content: &T) -> Result<Self> {
        self.content = asaroton_core::canonical::from_serialize(content)?;
        Ok(self)
    }

    #[must_use]
    pub fn content_object(mut self, content: CanonicalJsonObject) -> Self {
        self.content = content;
        self
    }
}

/// The room's current state loaded as PDUs, plus the room version rules.
///
/// Of the member events only those that were looked up: a room can have a hundred thousand, and
/// an event is about one or two of them. See [`Services::look_up_members`].
#[derive(Clone, Debug)]
pub struct RoomContext {
    pub room_id: OwnedRoomId,
    pub version: ruma::RoomVersionId,
    pub rules: RoomVersionRules,
    pub state: StatePdus,
    looked_up: LookedUp,
    pub state_group: Option<i64>,
    pub extremities: Vec<OwnedEventId>,
    /// The extremities as `prev_events` references, and the depth the next event gets: kept
    /// with the context so a send does not reload them.
    pub prev_refs: Vec<EventRef>,
    pub next_depth: u64,
    /// Extremities that the next event does not name as prev events, because an event may
    /// name only so many. They stay extremities, and later events tie them up.
    pub unreferenced: Vec<OwnedEventId>,
    /// What `state` has that the room has not yet: it gets that with the next event (see
    /// `bring_in_state`).
    pub brought_in: StateDelta,
    /// What `RoomContexts::times_forgotten` gave before this one was read.
    pub(crate) forgotten_before: u64,
}

/// Whose member events the state of a [`RoomContext`] has.
#[derive(Clone, Debug)]
enum LookedUp {
    /// The room is being made, and all of its state is at hand.
    Everybody,
    /// These, also when there is none of them.
    Users(HashSet<OwnedUserId>),
}

/// The largest content of an event of ours.
pub const MAX_CONTENT_BYTES: usize = 60_000;

/// The most prev events a new event names. The specification allows twenty.
pub(super) const MAX_PREV_EVENTS: usize = 20;

/// Which of a room's extremities (deepest first) the next event names as prev events when
/// there are more than it may name: the deepest half, to build on what is newest, and the
/// shallowest, so that old loose ends get tied up too instead of waiting forever. Returns the
/// chosen and the rest.
fn choose_prev_events<T>(mut deepest_first: Vec<T>) -> (Vec<T>, Vec<T>) {
    if deepest_first.len() <= MAX_PREV_EVENTS {
        return (deepest_first, Vec::new());
    }
    let newest = MAX_PREV_EVENTS / 2;
    let oldest_from = deepest_first.len() - (MAX_PREV_EVENTS - newest);
    let rest: Vec<T> = deepest_first.drain(newest..oldest_from).collect();
    (deepest_first, rest)
}

impl RoomContext {
    /// The context for the first event of a new room. Of how often it was forgotten, see
    /// [`RoomContext::forgotten_before`].
    pub(super) fn of_new_room(
        room_id: OwnedRoomId,
        version: ruma::RoomVersionId,
        rules: RoomVersionRules,
        forgotten_before: u64,
    ) -> Self {
        Self {
            room_id,
            version,
            rules,
            state: StatePdus::new(),
            looked_up: LookedUp::Everybody,
            state_group: None,
            extremities: Vec::new(),
            unreferenced: Vec::new(),
            brought_in: StateDelta::new(),
            prev_refs: Vec::new(),
            next_depth: 1,
            forgotten_before,
        }
    }

    /// A state event. For somebody's membership it is an error to ask when that user was not looked
    /// up, as for [`Self::member`].
    pub fn get(&self, ty: StateEventType, key: &str) -> Result<Option<&Pdu>> {
        if ty == StateEventType::RoomMember {
            let user = UserId::parse(key).map_err(|_| {
                Error::internal(format!("the membership of {key}, which is no user ID"))
            })?;
            return self.member(&user);
        }
        Ok(self.state.get(&(ty, key.to_owned())))
    }

    /// Whether the member event of `user`, or that there is none, is known here.
    fn knows(&self, user: &UserId) -> bool {
        match &self.looked_up {
            LookedUp::Everybody => true,
            LookedUp::Users(users) => users.contains(user),
        }
    }

    /// The member event of a user who was looked up. It is an error to ask for another: they
    /// would seem to have no membership, and somebody who is banned not to be.
    pub fn member(&self, user: &UserId) -> Result<Option<&Pdu>> {
        if !self.knows(user) {
            return Err(Error::internal(format!(
                "the membership of {user} in {} was not looked up",
                self.room_id
            )));
        }
        let key = (StateEventType::RoomMember, user.to_string());
        Ok(self.state.get(&key))
    }

    /// The membership of a user who was looked up.
    pub fn membership(&self, user: &UserId) -> Result<Option<MembershipState>> {
        let Some(pdu) = self.member(user)? else {
            return Ok(None);
        };
        let content: Option<serde_json::Value> = serde_json::from_str(pdu.content().get()).ok();
        Ok(content
            .as_ref()
            .and_then(|content| content.get("membership")?.as_str())
            .map(|membership| membership.to_owned().into()))
    }

    /// Whether the room's state allows the event. Everybody whose membership counts for that has
    /// to have been looked up.
    pub fn check_allowed(&self, pdu: &Pdu) -> Result<()> {
        for user in members_among(&auth::auth_types(pdu, &self.rules)?) {
            self.member(&user)?;
        }
        auth::check_against_state(pdu, &self.rules, &self.state).map_err(|e| match e {
            asaroton_core::Error::Auth(msg) => Error::forbidden(msg),
            other => other.into(),
        })
    }
}

/// The users whose member events are among these state events.
fn members_among(keys: &[(StateEventType, String)]) -> Vec<OwnedUserId> {
    let members = keys
        .iter()
        .filter(|(ty, _)| *ty == StateEventType::RoomMember);
    members
        .filter_map(|(_, user)| UserId::parse(user).ok())
        .collect()
}

impl Services {
    /// Tells waiting syncs about a newly stored event. A membership event for one of our own
    /// users also wakes that user directly: a waiting sync watches the rooms its user was in
    /// when the wait began, and an invitation, or a room created or joined on another device,
    /// concerns a room that was not among them yet.
    pub fn notify_room_event(&self, pdu: &Pdu, stream_ordering: i64) {
        self.wake_for_room_event(pdu, stream_ordering, true);
    }

    /// Like [`Self::notify_room_event`], but devices are not notified: for all but the newest
    /// of the events that were missed for a while and come in together.
    pub fn notify_missed_room_event(&self, pdu: &Pdu, stream_ordering: i64) {
        self.wake_for_room_event(pdu, stream_ordering, false);
    }

    fn wake_for_room_event(&self, pdu: &Pdu, stream_ordering: i64, push: bool) {
        let mut wake = vec![Notification::RoomEvent {
            room_id: pdu.room_id().to_owned(),
            stream_ordering,
            push,
        }];
        if pdu.event_type() == &TimelineEventType::RoomMember
            && let Some(user) = pdu.state_key().and_then(|k| OwnedUserId::try_from(k).ok())
            && self.is_local(&user)
        {
            // An invitation ends here, and in a room that one left nothing is unread.
            self.unread_may_be_lower(&user);
            wake.push(Notification::User { user_id: user });
        }
        self.wake_when_reportable(asaroton_store::SyncStream::Events, stream_ordering, wake);
    }
}

impl Services {
    /// Per-room lock serialising local sends, so forward extremities and state groups advance
    /// linearly.
    pub async fn lock_room(&self, room_id: &RoomId) -> OwnedMutexGuard<()> {
        let lock = self
            .room_locks
            .entry(room_id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let start = tracing::enabled!(target: "asaroton::storage_timing", tracing::Level::TRACE)
            .then(std::time::Instant::now);
        let guard = lock.lock_owned().await;
        if let Some(start) = start {
            tracing::trace!(target: "asaroton::storage_timing", wait_us = start.elapsed().as_micros(), "room writer acquired");
        }
        guard
    }

    /// Load the room's version, rules and current state as PDUs, with the memberships of `users`.
    ///
    /// Hot rooms: the context left behind by the last local write is reused as long as the
    /// room's forward extremities have not moved since. Every event that is taken into the room
    /// moves them, local or over federation; what else changes the room calls
    /// [`forget_room_context`](Self::forget_room_context).
    pub async fn room_context(&self, room_id: &RoomId, users: &[&UserId]) -> Result<RoomContext> {
        let mut ctx = self.room_context_without_members(room_id).await?;
        self.look_up_members(&mut ctx, users).await?;
        Ok(ctx)
    }

    /// Adds the member events of `users` to the context. The caller holds the room lock, or
    /// does not mind that the room goes on.
    pub async fn look_up_members(&self, ctx: &mut RoomContext, users: &[&UserId]) -> Result<()> {
        let mut wanted: Vec<_> = (users.iter())
            .filter(|user| !ctx.knows(user))
            .map(|user| (StateEventType::RoomMember, user.to_string()))
            .collect();
        wanted.sort_unstable_by(|a, b| a.1.cmp(&b.1));
        wanted.dedup();
        if wanted.is_empty() {
            return Ok(());
        }
        let found = (self.store)
            .current_state_pdus_for(&ctx.room_id, &wanted)
            .await?;
        for member in found {
            if let Some((ty, key)) = member.pdu.state_tuple() {
                ctx.state.insert((ty, key.to_owned()), member.pdu.clone());
            }
        }
        if let LookedUp::Users(known) = &mut ctx.looked_up {
            known.extend(users.iter().map(|user| (*user).to_owned()));
        }
        Ok(())
    }

    async fn room_context_without_members(&self, room_id: &RoomId) -> Result<RoomContext> {
        let cached = self.room_contexts.get(room_id);
        // A context that left extremities unreferenced is not reused: the next event has to
        // pick up some of those, which takes loading them.
        if let Some(c) = cached
            && c.unreferenced.is_empty()
        {
            let ext = self.store.forward_extremities(room_id).await?;
            if ext.len() == c.extremities.len() && ext.iter().all(|e| c.extremities.contains(e)) {
                return Ok((*c).clone());
            }
        }
        let ctx = self.load_room_context(room_id).await?;
        self.room_contexts.keep(&ctx);
        Ok(ctx)
    }

    /// Has the next local event read the room anew. To be called once something is stored that
    /// changes the room's state, an event in it or its version, and may leave its forward
    /// extremities as they were.
    pub fn forget_room_context(&self, room_id: &RoomId) {
        self.room_contexts.forget(room_id);
    }

    /// The room may change while this reads it, for whoever does not hold its lock. So the
    /// extremities are read before the state: a context that has both from different moments
    /// has extremities that the room no longer has, and is not used again.
    async fn load_room_context(&self, room_id: &RoomId) -> Result<RoomContext> {
        let forgotten_before = self.room_contexts.times_forgotten(room_id);
        let info = self
            .store
            .get_room(room_id)
            .await?
            .ok_or_else(|| Error::not_found("This room is not known to this server."))?;
        let rules = room_version::rules(&info.room_version)?;
        let extremities = self.store.forward_extremities(room_id).await?;
        let pdus = self.store.current_state_pdus_but_members(room_id).await?;
        let mut state = StatePdus::new();
        for se in pdus {
            if let Some((ty, key)) = se.pdu.state_tuple() {
                state.insert((ty, key.to_owned()), se.pdu.clone());
            }
        }
        let mut prev_pdus = self.store.get_events(&extremities).await?;
        prev_pdus.sort_by_key(|e| std::cmp::Reverse(u64::from(e.pdu.depth())));
        let state_group = self.group_of_state(&prev_pdus, room_id).await?;
        let (prev_pdus, left) = choose_prev_events(prev_pdus);
        let unreferenced: Vec<OwnedEventId> =
            left.iter().map(|e| e.pdu.event_id().to_owned()).collect();
        // Capped at the largest integer canonical JSON holds (tracker #154).
        let next_depth = prev_pdus
            .iter()
            .map(|e| u64::from(e.pdu.depth()))
            .max()
            .unwrap_or(0)
            .saturating_add(1)
            .min(u64::from(ruma::UInt::MAX));
        let prev_refs = prev_pdus
            .iter()
            .map(|e| EventRef::to(&e.pdu, &rules))
            .collect();
        Ok(RoomContext {
            room_id: room_id.to_owned(),
            version: info.room_version,
            rules,
            state,
            looked_up: LookedUp::Users(HashSet::new()),
            state_group,
            extremities,
            prev_refs,
            next_depth,
            unreferenced,
            brought_in: StateDelta::new(),
            forgotten_before,
        })
    }

    /// The state group that holds the room's state, if one of its `tips` has it. Otherwise the
    /// next event gets a new one, with a copy of the whole state.
    async fn group_of_state(&self, tips: &[StoredEvent], room_id: &RoomId) -> Result<Option<i64>> {
        /// How many different states are looked at.
        const LOOKED_AT: usize = 4;
        let mut groups: Vec<i64> = Vec::new();
        for tip in tips {
            match tip.state_group {
                Some(group) if !groups.contains(&group) => groups.push(group),
                Some(_) => {}
                None => return Ok(None),
            }
        }
        // Tips that share a state leave it at that.
        if let [only] = groups[..] {
            return Ok(Some(only));
        }
        let state = event_ids(self.store.current_state(room_id).await?);
        for group in groups.into_iter().take(LOOKED_AT) {
            let entries = self.store.state_at_group(group).await?;
            let same = entries.len() == state.len()
                && entries.into_iter().all(|entry| {
                    let event = state.get(&(entry.event_type, entry.state_key));
                    event == Some(&entry.event_id)
                });
            if same {
                return Ok(Some(group));
            }
        }
        Ok(None)
    }

    /// All of the state that the next event comes after, for a group of its own.
    async fn whole_state(&self, ctx: &RoomContext) -> Result<StateDelta> {
        if matches!(ctx.looked_up, LookedUp::Everybody) {
            let state = asaroton_core::state::state_map_from_pdus(ctx.state.values());
            return Ok(state.into_iter().collect());
        }
        let mut state = event_ids(self.store.current_state(&ctx.room_id).await?);
        state.extend(ctx.brought_in.iter().cloned());
        Ok(state.into_iter().collect())
    }

    /// The events of the room's state that authorise an event that is still to be made.
    pub async fn select_auth_events(
        &self,
        ctx: &mut RoomContext,
        event_type: &TimelineEventType,
        sender: &UserId,
        state_key: Option<&str>,
        content: &CanonicalJsonObject,
    ) -> Result<Vec<EventRef>> {
        let content =
            serde_json::value::RawValue::from_string(asaroton_core::canonical::to_string(content))?;
        let keys = auth::auth_types_for_new(event_type, sender, state_key, &content, &ctx.rules)?;
        let members = members_among(&keys);
        self.look_up_members(ctx, &members.iter().map(|user| &**user).collect::<Vec<_>>())
            .await?;
        let events = keys.iter().filter_map(|key| ctx.state.get(key));
        Ok(events.map(|pdu| EventRef::to(pdu, &ctx.rules)).collect())
    }

    /// Build, authorise and persist a local event. Takes the room lock.
    pub async fn send_local_event(&self, ev: LocalEvent) -> Result<StoredEvent> {
        let _guard = self.lock_room(&ev.room_id).await;
        let mut ctx = self.room_context(&ev.room_id, &[&ev.sender]).await?;
        self.send_local_event_locked(&mut ctx, ev).await
    }

    /// Same as [`Services::send_local_event`], for callers that already hold the room lock
    /// and a context (room creation sends many events in a row). Updates `ctx` in place.
    pub async fn send_local_event_locked(
        &self,
        ctx: &mut RoomContext,
        mut ev: LocalEvent,
    ) -> Result<StoredEvent> {
        let sent = ev.sent_as.take();
        let pdu = self.build_local_event_locked(ctx, ev).await?;
        self.refuse_second_annotation(&pdu).await?;
        self.refuse_nested_thread(&pdu).await?;
        self.persist_own_event_locked(ctx, pdu, sent, false).await
    }

    /// Build and authorise an event against the context without persisting it.
    pub async fn build_local_event_locked(
        &self,
        ctx: &mut RoomContext,
        ev: LocalEvent,
    ) -> Result<Pdu> {
        let rules = ctx.rules.clone();
        // Spec: events are at most 65536 bytes; leave headroom for hashes, signatures, ids.
        let content = asaroton_core::canonical::to_string(&ev.content);
        if content.len() > MAX_CONTENT_BYTES {
            return Err(Error::event_too_large());
        }
        if asaroton_core::canonical::levels(content.as_bytes())
            > asaroton_core::canonical::MAX_LEVELS
        {
            return Err(Error::bad_json("The event is nested too deep."));
        }

        // prev events and depth, as kept with the context
        let depth = ctx.next_depth;
        let prev_refs = ctx.prev_refs.clone();

        let key = ev.state_key.as_deref();
        let auth_refs = self
            .select_auth_events(ctx, &ev.event_type, &ev.sender, key, &ev.content)
            .await?;

        let mut builder = PduBuilder::new(ev.sender.clone(), ev.event_type.clone())
            .content_object(ev.content)
            .depth(UInt::try_from(depth).unwrap_or(UInt::MAX))
            .prev_events(prev_refs)
            .auth_events(auth_refs);
        if let Some(key) = &ev.state_key {
            builder = builder.state_key(key.clone());
        }
        if let Some(r) = &ev.redacts {
            builder = builder.redacts(r.clone());
        }
        if let Some(ts) = ev.origin_server_ts {
            builder = builder.origin_server_ts(ts);
        }
        if let Some(sticky) = ev.sticky {
            builder = builder.sticky(sticky);
        }
        let is_create = ev.event_type == TimelineEventType::RoomCreate;
        if !(is_create && rules.room_id_format == ruma::room_version_rules::RoomIdFormatVersion::V2)
        {
            builder = builder.room_id(ev.room_id.clone());
        }
        let pdu = builder
            .build(&rules, &self.signing_key, &self.config.server_name)
            .map_err(|e| match e {
                asaroton_core::Error::Signing(ruma::signatures::JsonError::PduTooLarge) => {
                    Error::event_too_large()
                }
                other => other.into(),
            })?;

        // checks
        auth::check_storable(&pdu).map_err(|e| Error::invalid_param(e.to_string()))?;
        auth::check_format(&pdu, &rules)
            .and_then(|()| auth::check_size_limits(&pdu))
            .map_err(|e| {
                Error::matrix(
                    ruma::api::error::ErrorKind::TooLarge,
                    http::StatusCode::PAYLOAD_TOO_LARGE,
                    e.to_string(),
                )
            })?;
        ctx.check_allowed(&pdu)?;
        Ok(pdu)
    }

    /// Persist an already-built event (from [`Services::build_local_event_locked`] or signed
    /// by a remote server), update the context and fan out.
    ///
    /// In a room that uses a policy server (Matrix v1.18), the event first gets its
    /// signature; when the policy server does not give one, the event goes no further and
    /// the caller gets the policy server's error (see [`Services::policy_sign_local`]).
    pub async fn persist_built_event_locked(
        &self,
        ctx: &mut RoomContext,
        pdu: Pdu,
    ) -> Result<StoredEvent> {
        self.persist_own_event_locked(ctx, pdu, None, false).await
    }

    /// `hidden`: no client gets to see the event. Other servers do get it, and it counts as part
    /// of the room's history.
    pub(super) async fn persist_own_event_locked(
        &self,
        ctx: &mut RoomContext,
        pdu: Pdu,
        sent: Option<asaroton_store::SentAs>,
        hidden: bool,
    ) -> Result<StoredEvent> {
        let pdu = self.policy_sign_local(ctx, pdu).await?;
        // state bookkeeping
        let (state, mut delta) = match pdu.state_tuple() {
            Some((ty, key)) => {
                let d = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
                // The state after several events has no group yet: it gets one. What the event
                // replaces, and who may see it, is asked of the state before it.
                let prev = match ctx.state_group {
                    Some(group) => Some(group),
                    None => {
                        let before = self.whole_state(ctx).await?;
                        let room = pdu.room_id();
                        if before.is_empty() {
                            None
                        } else {
                            Some(self.store.create_state_group(room, None, &before).await?)
                        }
                    }
                };
                (
                    EventState::New {
                        prev,
                        delta: d.clone(),
                    },
                    Some(CurrentStateDelta {
                        upsert: d,
                        remove: vec![],
                        left: vec![],
                    }),
                )
            }
            None => match ctx.state_group {
                Some(g) => (EventState::Existing(g), None),
                None => (
                    EventState::New {
                        prev: None,
                        delta: self.whole_state(ctx).await?,
                    },
                    None,
                ),
            },
        };

        let brought_in = std::mem::take(&mut ctx.brought_in);
        let brings_state = !brought_in.is_empty();
        if brings_state {
            let delta = delta.get_or_insert_default();
            delta.upsert.extend(brought_in);
        }

        let event = PersistEvent {
            pdu: pdu.clone(),
            state,
            soft_failed: hidden,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: delta,
            forward_extremities: Some(
                std::iter::once(pdu.event_id().to_owned())
                    .chain(ctx.unreferenced.iter().cloned())
                    .collect(),
            ),
        };
        let fan_out = self.fan_outs.begin(pdu.room_id());
        let persisted = self
            .persist_checked(event, &ctx.rules, &ctx.state, sent)
            .await?;
        fan_out.stored(persisted.stream_ordering);
        if brings_state {
            self.late_state
                .insert(ctx.room_id.clone(), persisted.stream_ordering);
        }

        // update the in-memory context for the next event in this batch
        if let Some((ty, key)) = pdu.state_tuple() {
            if ty == StateEventType::RoomMember
                && let LookedUp::Users(known) = &mut ctx.looked_up
                && let Ok(user) = UserId::parse(key)
            {
                known.insert(user);
            }
            ctx.state.insert((ty, key.to_owned()), pdu.clone());
        }
        ctx.state_group = persisted.state_group;
        ctx.extremities = std::iter::once(pdu.event_id().to_owned())
            .chain(ctx.unreferenced.iter().cloned())
            .collect();
        ctx.prev_refs = vec![EventRef::to(&pdu, &ctx.rules)];
        ctx.next_depth = u64::from(pdu.depth()) + 1;

        // side effects
        if pdu.event_type() == &TimelineEventType::RoomRedaction || persisted.redacted.is_some() {
            // The state in the context may still have the event as it was before.
            self.forget_room_context(&ctx.room_id);
        } else {
            self.room_contexts.keep(ctx);
        }
        let unseen = hidden || persisted.held_back;
        if !unseen {
            self.notify_room_event(&pdu, persisted.stream_ordering);
            self.rtc_on_event(&pdu);
        } else if brings_state {
            self.notify_missed_room_event(&pdu, persisted.stream_ordering);
        }
        self.notify_released(&persisted);
        if super::guests::touches_guest_access(&pdu, &ctx.state, None) {
            self.recheck_guest_access(&ctx.room_id);
        }
        self.tell_other_servers(&pdu, fan_out);

        Ok(StoredEvent {
            pdu,
            stream_ordering: persisted.stream_ordering,
            state_group: persisted.state_group,
            soft_failed: unseen,
            outlier: false,
            redacted: false,
            redacted_thread: None,
            received_ts: asaroton_store::now_ts(),
        })
    }

    /// Fan out an event of ours, which is stored, to the other servers in the room: after those
    /// that were stored before it.
    pub(super) fn tell_other_servers(&self, pdu: &Pdu, fan_out: FanOut) {
        let hooks = self.federation();
        let event = pdu.clone();
        // The sender does not wait for this, but a stop does. What is not in the queues for
        // those servers when the process ends is for the next one (see `fan_out`).
        let write = self.closing.write();
        tokio::spawn(async move {
            fan_out.turn().await;
            hooks.on_new_event(&event).await;
            drop((fan_out, write));
        });
    }

    /// Persist an event that passed its checks. A redaction is applied in the same write, or
    /// waits there for the event it names; and an event that a redaction waits for is stored
    /// in its redacted form (tracker #461). `state` is what the sender's power is read from.
    /// What it was `sent` for is settled in that write as well (tracker #470, #471).
    pub async fn persist_checked(
        &self,
        event: PersistEvent,
        rules: &RoomVersionRules,
        state: &StatePdus,
        sent: Option<asaroton_store::SentAs>,
    ) -> Result<PersistedEvent> {
        let room_id = event.pdu.room_id().to_owned();
        let others = event
            .current_state_delta
            .as_ref()
            .and_then(|delta| others_changed(delta, event.pdu.event_id()));
        let rule = (event.pdu.event_type() == &TimelineEventType::RoomRedaction)
            .then(|| redaction_rule(&event.pdu, &self.config.server_name, rules, state));
        let written = [Some(event.pdu.event_id()), event.pdu.redacts()];
        let _written = Written {
            events: written
                .into_iter()
                .flatten()
                .map(ToOwned::to_owned)
                .collect(),
            federation: self.federation(),
        };
        let stored = match (rule, sent) {
            (rule, Some(sent)) => self.store.persist_sent_event(event, rule, sent).await?,
            (Some(rule), None) => self.store.persist_redaction(event, rule).await?,
            (None, None) => self.store.persist_event(event).await?,
        };
        if let Some(users) = others {
            self.people.look_again(&room_id, users);
        }
        if (rule.is_some() && !stored.held_back) || stored.redacted.is_some() {
            self.unread_cache.invalidate(&room_id);
            // It may have changed a state event's content behind the context.
            self.forget_room_context(&room_id);
        }
        Ok(stored)
    }

    /// Tell waiting syncs about the redactions that were held back until this event came.
    pub fn notify_released(&self, stored: &PersistedEvent) {
        for (redaction, position) in &stored.released {
            self.notify_room_event(redaction, *position);
        }
    }
}

/// The events that a write changes: the one that is stored, and the one that it redacts. Once the
/// write is over, federation reads them again. Also when it ended in an error or nobody waits for
/// it any more, as it may have been carried out all the same.
struct Written {
    events: Vec<OwnedEventId>,
    federation: Arc<dyn FederationHooks>,
}

impl Drop for Written {
    fn drop(&mut self) {
        self.federation.forget_events(&self.events);
    }
}

/// A state as the events that it has in each place.
fn event_ids(entries: Vec<CurrentStateEntry>) -> asaroton_core::state::StateMap {
    let entries = entries.into_iter();
    entries
        .map(|entry| ((entry.event_type, entry.state_key), entry.event_id))
        .collect()
}

/// Whether the state changes in more than the event itself, as where branches of the history come
/// together: then the users whose membership does.
fn others_changed(delta: &CurrentStateDelta, event: &EventId) -> Option<Vec<OwnedUserId>> {
    let replaced = delta.upsert.iter().filter(|(_, id)| id != event);
    let others: Vec<_> = replaced.map(|(key, _)| key).chain(&delta.remove).collect();
    (!others.is_empty()).then(|| {
        let members = others
            .into_iter()
            .filter(|(kind, _)| *kind == StateEventType::RoomMember);
        members
            .filter_map(|(_, user)| UserId::parse(user).ok())
            .collect()
    })
}

/// What a redaction that passed its checks may redact, and whether clients may see it before
/// it is applied.
pub fn redaction_rule(
    redaction: &Pdu,
    our_server: &ruma::ServerName,
    rules: &RoomVersionRules,
    state: &StatePdus,
) -> RedactionRule {
    // In room versions 1 and 2 authorization rule 11 compares the redaction with the event it
    // names: one that passed is valid. Later versions accept every redaction and leave it to
    // the servers when to apply it.
    let judged = rules.authorization.special_case_room_redaction;
    let sender = redaction.sender();
    let ours = sender.server_name() == our_server;
    let reach = if (judged && !ours) || super::power::can(state, sender, "redact", rules) {
        RedactionReach::Room
    } else if ours {
        // That a server may redact for all its users is for the others to go by. Here it is
        // known which of them asks.
        RedactionReach::Sender
    } else {
        RedactionReach::Server
    };
    RedactionRule {
        reach,
        hold_back: !judged,
    }
}

#[cfg(test)]
mod tests {
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use asaroton_store::RedactionReach::{self, Room, Sender, Server};
    use ruma::{
        RoomVersionId, event_id,
        events::{StateEventType, TimelineEventType},
        room_id, server_name, user_id,
    };
    use serde_json::json;

    use super::{
        CurrentStateDelta, LookedUp, MAX_PREV_EVENTS, RoomContext, choose_prev_events,
        others_changed, redaction_rule,
    };

    #[test]
    fn who_was_not_looked_up_is_not_said_to_be_absent() {
        let (known, other) = (user_id!("@known:x"), user_id!("@other:x"));
        let version = RoomVersionId::V11;
        let rules = room_version::rules(&version).unwrap();
        let mut ctx = RoomContext::of_new_room(room_id!("!r:x").to_owned(), version, rules, 0);
        ctx.looked_up = LookedUp::Users([known.to_owned()].into());
        assert!(ctx.member(known).unwrap().is_none());
        assert!(ctx.member(other).is_err() && ctx.membership(other).is_err());
        let get = |user: &str| ctx.get(StateEventType::RoomMember, user);
        assert!(get(known.as_str()).unwrap().is_none());
        assert!(get(other.as_str()).is_err() && get("nobody").is_err());
        assert!(ctx.get(StateEventType::RoomTopic, "").unwrap().is_none());
    }

    #[test]
    fn a_state_event_changes_only_itself_unless_branches_come_together() {
        let member = |user: &str| (StateEventType::RoomMember, user.to_owned());
        let rule = (StateEventType::RoomJoinRules, String::new());
        let new = event_id!("$new").to_owned();
        let mut delta = CurrentStateDelta {
            upsert: vec![(member("@ann:x"), new.clone())],
            ..CurrentStateDelta::default()
        };
        assert_eq!(others_changed(&delta, &new), None);
        // The room is to be looked at, and nobody in it.
        delta.upsert.push((rule, event_id!("$old").to_owned()));
        assert_eq!(others_changed(&delta, &new), Some(vec![]));
        delta
            .upsert
            .push((member("@ben:x"), event_id!("$older").to_owned()));
        delta.remove.push(member("@cas:y"));
        let users = others_changed(&delta, &new).unwrap();
        assert_eq!(users, ["@ben:x", "@cas:y"]);
    }

    #[test]
    fn what_a_redaction_reaches_depends_on_its_server_and_its_senders_power() {
        let key = SigningKey::from_seed(&[1; 32], "k1").unwrap();
        let rule = |version: &RoomVersionId, sender: &str| {
            let rules = room_version::rules(version).unwrap();
            let build = |event: PduBuilder| {
                (event.room_id(room_id!("!r:here.test").to_owned()))
                    .build(&rules, &key, server_name!("here.test"))
                    .unwrap()
            };
            let levels = build(
                PduBuilder::new(
                    "@mod:here.test".try_into().unwrap(),
                    TimelineEventType::RoomPowerLevels,
                )
                .state_key("")
                .content(&json!({ "users": { "@mod:here.test": 50, "@mod:far.test": 50 } }))
                .unwrap(),
            );
            let redaction = build(
                PduBuilder::new(sender.try_into().unwrap(), TimelineEventType::RoomRedaction)
                    .redacts(event_id!("$x:far.test").to_owned()),
            );
            let state = [((StateEventType::RoomPowerLevels, String::new()), levels)].into();
            redaction_rule(&redaction, server_name!("here.test"), &rules, &state)
        };
        let expected: [(&str, RedactionReach, RedactionReach); 4] = [
            // Sender, in versions 1 and 2, and since.
            ("@mod:here.test", Room, Room),
            ("@mod:far.test", Room, Room),
            // One of ours never gets at the events of another of our users this way.
            ("@user:here.test", Sender, Sender),
            // What the auth rules let through before version 3 is valid.
            ("@user:far.test", Room, Server),
        ];
        for (sender, before, since) in expected {
            for version in [RoomVersionId::V1, RoomVersionId::V2] {
                let rule = rule(&version, sender);
                assert_eq!(
                    (rule.reach, rule.hold_back),
                    (before, false),
                    "{sender} {version}"
                );
            }
            for version in [RoomVersionId::V3, RoomVersionId::V10, RoomVersionId::V11] {
                let rule = rule(&version, sender);
                assert_eq!(
                    (rule.reach, rule.hold_back),
                    (since, true),
                    "{sender} {version}"
                );
            }
        }
    }

    #[test]
    fn an_event_names_at_most_twenty_prev_events() {
        // Up to the limit, all of them.
        let (chosen, rest) = choose_prev_events((0..20).collect::<Vec<u32>>());
        assert_eq!(chosen.len(), 20);
        assert_eq!(rest, Vec::<u32>::new());

        // Beyond it: the ten deepest and the ten shallowest; the middle waits its turn.
        let (chosen, rest) = choose_prev_events((0..45).collect::<Vec<u32>>());
        assert_eq!(chosen.len(), MAX_PREV_EVENTS);
        assert_eq!(chosen[..10], (0..10).collect::<Vec<u32>>());
        assert_eq!(chosen[10..], (35..45).collect::<Vec<u32>>());
        assert_eq!(rest, (10..35).collect::<Vec<u32>>());

        // Each event leaves fewer behind, so a pile is worked off: the new event replaces the
        // twenty it named.
        let mut ends = 45usize;
        let mut events = 0;
        while ends > 1 {
            let (chosen, rest) = choose_prev_events((0..ends).collect::<Vec<usize>>());
            assert!(chosen.len() <= MAX_PREV_EVENTS);
            ends = rest.len() + 1;
            events += 1;
        }
        assert_eq!(events, 3);
    }
}
