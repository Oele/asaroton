//! The local event pipeline: turn a request from a local user into a signed, authorised,
//! persisted event.
//!
//! Federated events arrive through a different entry point (the federation crate) because
//! they need state resolution across forward extremities; local sends always build on the
//! room's current state, which keeps this path simple and fast.

use std::{collections::HashMap, sync::Arc};

use asaroton_core::{
    Pdu, auth,
    builder::{EventRef, PduBuilder},
    room_version,
};
use asaroton_store::{
    CurrentStateDelta, EventState, PersistEvent, PersistedEvent, RedactionReach, RedactionRule,
    StoredEvent,
};
use ruma::{
    CanonicalJsonObject, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedUserId,
    RoomId, UInt,
    events::{StateEventType, TimelineEventType},
    room_version_rules::{EventsReferenceFormatVersion, RoomVersionRules},
};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{Error, Notification, Result, Services, rooms::power::StatePdus};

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
    /// The sending device and the client's transaction ID, echoed in `unsigned` to that
    /// device from the moment the event can be seen (see `Services::sending_txns`).
    pub echo_txn: Option<(ruma::OwnedDeviceId, String)>,
}

/// An event being sent with a client transaction ID (see `Services::sending_txns`).
pub(crate) struct SendingTxn {
    user: ruma::OwnedUserId,
    device: ruma::OwnedDeviceId,
    txn: String,
    since: std::time::Instant,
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
            echo_txn: None,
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
#[derive(Clone, Debug)]
pub struct RoomContext {
    pub room_id: OwnedRoomId,
    pub version: ruma::RoomVersionId,
    pub rules: RoomVersionRules,
    pub state: StatePdus,
    pub state_group: Option<i64>,
    pub extremities: Vec<OwnedEventId>,
    /// The extremities as `prev_events` references, and the depth the next event gets: kept
    /// with the context so a send does not reload them.
    pub prev_refs: Vec<EventRef>,
    pub next_depth: u64,
    /// Extremities that the next event does not name as prev events, because an event may
    /// name only so many. They stay extremities, and later events tie them up.
    pub unreferenced: Vec<OwnedEventId>,
}

/// The most prev events a new event names. The specification allows twenty.
const MAX_PREV_EVENTS: usize = 20;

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
    pub fn state_map(&self) -> asaroton_core::state::StateMap {
        asaroton_core::state::state_map_from_pdus(self.state.values())
    }

    pub fn get(&self, ty: StateEventType, key: &str) -> Option<&Pdu> {
        self.state.get(&(ty, key.to_owned()))
    }

    /// Events of the current state as `auth_events` references.
    pub fn state_refs(&self, ids: &[OwnedEventId]) -> Vec<EventRef> {
        let hashed = self.rules.events_reference_format == EventsReferenceFormatVersion::V1;
        ids.iter()
            .map(|id| {
                hashed
                    .then(|| self.state.values().find(|p| p.event_id() == id))
                    .flatten()
                    .map_or_else(
                        || EventRef::from(id.clone()),
                        |p| EventRef::to(p, &self.rules),
                    )
            })
            .collect()
    }

    pub fn membership(
        &self,
        user: &ruma::UserId,
    ) -> Option<ruma::events::room::member::MembershipState> {
        let pdu = self.get(StateEventType::RoomMember, user.as_str())?;
        let v: serde_json::Value = serde_json::from_str(pdu.content().get()).ok()?;
        v.get("membership")
            .and_then(|m| m.as_str())
            .map(|m| m.to_owned().into())
    }
}

impl Services {
    /// Tells waiting syncs about a newly stored event. A membership event for one of our own
    /// users also wakes that user directly: a waiting sync watches the rooms its user was in
    /// when the wait began, and an invitation, or a room created or joined on another device,
    /// concerns a room that was not among them yet.
    pub fn notify_room_event(&self, pdu: &Pdu, stream_ordering: i64) {
        let mut wake = vec![Notification::RoomEvent {
            room_id: pdu.room_id().to_owned(),
            stream_ordering,
        }];
        if pdu.event_type() == &TimelineEventType::RoomMember
            && let Some(user) = pdu.state_key().and_then(|k| OwnedUserId::try_from(k).ok())
            && self.is_local(&user)
        {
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

    /// Load the room's version, rules and current state as PDUs.
    ///
    /// Hot rooms: the context left behind by the last local write is reused as long as the
    /// room's forward extremities have not moved since, which every write (local or over
    /// federation) does.
    pub async fn room_context(&self, room_id: &RoomId) -> Result<RoomContext> {
        let cached = self
            .room_ctx_cache
            .lock()
            .ok()
            .and_then(|mut c| c.get(room_id).cloned());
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
        self.cache_room_context(&ctx);
        Ok(ctx)
    }

    /// Keeps the context for later sends. The cache is bounded by the total number of state
    /// events held, so a few very large rooms cannot pin hundreds of megabytes.
    pub(crate) fn cache_room_context(&self, ctx: &RoomContext) {
        const MAX_STATE_ENTRIES: usize = 200_000;
        if ctx.state.len() > MAX_STATE_ENTRIES / 2 {
            return;
        }
        if let Ok(mut c) = self.room_ctx_cache.lock() {
            c.put(ctx.room_id.clone(), Arc::new(ctx.clone()));
            let mut total: usize = c.iter().map(|(_, v)| v.state.len()).sum();
            while total > MAX_STATE_ENTRIES {
                match c.pop_lru() {
                    Some((_, v)) => total = total.saturating_sub(v.state.len()),
                    None => break,
                }
            }
        }
    }

    pub(crate) fn forget_room_context(&self, room_id: &RoomId) {
        if let Ok(mut c) = self.room_ctx_cache.lock() {
            c.pop(room_id);
        }
    }

    async fn load_room_context(&self, room_id: &RoomId) -> Result<RoomContext> {
        let info = self
            .store
            .get_room(room_id)
            .await?
            .ok_or_else(|| Error::not_found("This room is not known to this server."))?;
        let rules = room_version::rules(&info.room_version)?;
        let pdus = self.store.current_state_pdus(room_id).await?;
        let mut state: StatePdus = HashMap::new();
        for se in pdus {
            if let Some((ty, key)) = se.pdu.state_tuple() {
                state.insert((ty, key.to_owned()), se.pdu.clone());
            }
        }
        let extremities = self.store.forward_extremities(room_id).await?;
        // State group of the single extremity, if there is exactly one; otherwise a fresh
        // full group gets created when the next event is persisted.
        let state_group = if extremities.len() == 1 {
            self.store
                .get_event(&extremities[0])
                .await?
                .and_then(|e| e.state_group)
        } else {
            None
        };
        let mut prev_pdus = self.store.get_events(&extremities).await?;
        prev_pdus.sort_by_key(|e| std::cmp::Reverse(u64::from(e.pdu.depth())));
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
            state_group,
            extremities,
            prev_refs,
            next_depth,
            unreferenced,
        })
    }

    /// Build, authorise and persist a local event. Takes the room lock.
    pub async fn send_local_event(&self, ev: LocalEvent) -> Result<StoredEvent> {
        let _guard = self.lock_room(&ev.room_id).await;
        let mut ctx = self.room_context(&ev.room_id).await?;
        self.send_local_event_locked(&mut ctx, ev).await
    }

    /// Same as [`Services::send_local_event`], for callers that already hold the room lock
    /// and a context (room creation sends many events in a row). Updates `ctx` in place.
    pub async fn send_local_event_locked(
        &self,
        ctx: &mut RoomContext,
        mut ev: LocalEvent,
    ) -> Result<StoredEvent> {
        let echo = ev.echo_txn.take();
        let sender = ev.sender.clone();
        let pdu = self.build_local_event_locked(ctx, ev)?;
        // Known before the event can be seen: a sync woken by it echoes the transaction ID
        // even before the sender's request has saved it. The sender's request removes the
        // entry once it has (`Services::sent_txn_saved`); a failed write removes it here.
        let echoed = echo.map(|(device, txn)| {
            // A request cancelled between storing the event and saving its transaction ID
            // leaves its entry: drop those once they are surely done.
            self.sending_txns
                .retain(|_, s| s.since.elapsed() < std::time::Duration::from_secs(60));
            let id = pdu.event_id().to_owned();
            self.sending_txns.insert(
                id.clone(),
                SendingTxn {
                    user: sender,
                    device,
                    txn,
                    since: std::time::Instant::now(),
                },
            );
            id
        });
        let persisted = self.persist_built_event_locked(ctx, pdu).await;
        if persisted.is_err()
            && let Some(id) = echoed
        {
            self.sending_txns.remove(&id);
        }
        persisted
    }

    /// The client transaction ID of an event sent with `LocalEvent::echo_txn` is saved (or
    /// could not be): from now on the store answers for it.
    pub fn sent_txn_saved(&self, event_id: &ruma::EventId) {
        self.sending_txns.remove(event_id);
    }

    /// The client transaction IDs to echo in `unsigned` for some of the user's own events, to
    /// the device that sent them: from an event being sent right now, or from the store. Only
    /// events with a transaction ID for this device are in the answer.
    pub async fn event_txn_ids(
        &self,
        event_ids: &[ruma::OwnedEventId],
        user: &ruma::UserId,
        device: &ruma::DeviceId,
    ) -> Result<HashMap<ruma::OwnedEventId, String>> {
        let mut out = HashMap::new();
        let mut stored = Vec::new();
        for event_id in event_ids {
            match self.sending_txns.get(event_id) {
                Some(s) => {
                    if s.user == user && s.device == device {
                        out.insert(event_id.clone(), s.txn.clone());
                    }
                }
                None => stored.push(event_id.clone()),
            }
        }
        out.extend(
            self.store
                .get_event_txn_ids(&stored, user, Some(device))
                .await?,
        );
        Ok(out)
    }

    /// Build and authorise an event against the context without persisting it.
    pub fn build_local_event_locked(&self, ctx: &RoomContext, ev: LocalEvent) -> Result<Pdu> {
        let rules = ctx.rules.clone();
        // Spec: events are at most 65536 bytes; leave headroom for hashes, signatures, ids.
        if asaroton_core::canonical::to_string(&ev.content).len() > 60_000 {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::TooLarge,
                http::StatusCode::PAYLOAD_TOO_LARGE,
                "Event too large.",
            ));
        }

        // prev events and depth, as kept with the context
        let depth = ctx.next_depth;
        let prev_refs = ctx.prev_refs.clone();

        // auth events from current state
        let content_raw = serde_json::value::RawValue::from_string(
            asaroton_core::canonical::to_string(&ev.content),
        )?;
        let auth_ids = auth::select_auth_events(
            &ev.event_type,
            &ev.sender,
            ev.state_key.as_deref(),
            &content_raw,
            &ctx.state_map(),
            &rules,
        )?;
        let auth_refs = ctx.state_refs(&auth_ids);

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
                    Error::matrix(
                        ruma::api::error::ErrorKind::TooLarge,
                        http::StatusCode::PAYLOAD_TOO_LARGE,
                        "Event too large.",
                    )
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
        auth::check_against_state(&pdu, &rules, &ctx.state).map_err(|e| match e {
            asaroton_core::Error::Auth(msg) => Error::forbidden(msg),
            other => other.into(),
        })?;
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
        let pdu = self.policy_sign_local(ctx, pdu).await?;
        // state bookkeeping
        let (state, delta) = match pdu.state_tuple() {
            Some((ty, key)) => {
                let d = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
                let prev = ctx.state_group;
                let base_delta = if prev.is_none() {
                    // No reusable group: new full group from the current state plus this event.
                    let mut full: std::collections::BTreeMap<_, _> =
                        ctx.state_map().into_iter().collect();
                    for (k, v) in d.clone() {
                        full.insert(k, v);
                    }
                    full.into_iter().collect()
                } else {
                    d.clone()
                };
                (
                    EventState::New {
                        prev,
                        delta: base_delta,
                    },
                    Some(CurrentStateDelta {
                        upsert: d,
                        remove: vec![],
                    }),
                )
            }
            None => match ctx.state_group {
                Some(g) => (EventState::Existing(g), None),
                None => (
                    EventState::New {
                        prev: None,
                        delta: ctx.state_map().into_iter().collect(),
                    },
                    None,
                ),
            },
        };

        let event = PersistEvent {
            pdu: pdu.clone(),
            state,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: delta,
            forward_extremities: Some(
                std::iter::once(pdu.event_id().to_owned())
                    .chain(ctx.unreferenced.iter().cloned())
                    .collect(),
            ),
        };
        let persisted = self.persist_checked(event, &ctx.rules, &ctx.state).await?;

        // update the in-memory context for the next event in this batch
        if let Some((ty, key)) = pdu.state_tuple() {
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
            self.cache_room_context(ctx);
        }
        if !persisted.held_back {
            self.notify_room_event(&pdu, persisted.stream_ordering);
            self.rtc_on_event(&pdu);
        }
        self.notify_released(&persisted);
        // Fan out to the other servers in the room.
        let hooks = self.federation();
        let fanout = pdu.clone();
        // The sender does not wait for this, but a stop does: until the event is in the queues
        // for those servers, nothing else would send it to them.
        let write = self.closing.write();
        tokio::spawn(async move {
            hooks.on_new_event(&fanout).await;
            drop(write);
        });

        Ok(StoredEvent {
            pdu,
            stream_ordering: persisted.stream_ordering,
            state_group: persisted.state_group,
            soft_failed: persisted.held_back,
            outlier: false,
            redacted: false,
            redacted_thread_root: None,
            received_ts: asaroton_store::now_ts(),
        })
    }

    /// Persist an event that passed its checks. A redaction is applied in the same write, or
    /// waits there for the event it names; and an event that a redaction waits for is stored
    /// in its redacted form (tracker #461). `state` is what the sender's power is read from.
    pub async fn persist_checked(
        &self,
        event: PersistEvent,
        rules: &RoomVersionRules,
        state: &StatePdus,
    ) -> Result<PersistedEvent> {
        let room_id = event.pdu.room_id().to_owned();
        let rule = (event.pdu.event_type() == &TimelineEventType::RoomRedaction)
            .then(|| redaction_rule(&event.pdu, &self.config.server_name, rules, state));
        let stored = match rule {
            Some(rule) => self.store.persist_redaction(event, rule).await?,
            None => self.store.persist_event(event).await?,
        };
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

/// What a redaction that passed its checks may redact, and whether clients may see it before
/// it is applied.
fn redaction_rule(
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
        room_id, server_name,
    };
    use serde_json::json;

    use super::{MAX_PREV_EVENTS, choose_prev_events, redaction_rule};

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
