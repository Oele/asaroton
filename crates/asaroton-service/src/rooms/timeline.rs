//! Sending and reading timeline/state events as a local user.

use asaroton_store::{Direction, StoredEvent};
use ruma::{
    DeviceId, EventId, OwnedEventId, RoomId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};

use crate::{
    Error, Result, Services,
    rooms::{membership::OtherMembership, pipeline::LocalEvent, power},
};

/// A pagination token: stream position, rendered as `s<N>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamToken(pub i64);

impl StreamToken {
    /// Accepts both bare `s<N>` tokens and full sync tokens (`s<N>_<...>`), since clients
    /// hand `prev_batch`/`next_batch` from `/sync` to `/messages`. Clients also keep tokens of
    /// Synapse, whose events have the same numbers after a migration: `t<depth>-<N>_<...>` from
    /// a page of a room, and `m<N>~<...>`, with all events up to `N` and some later ones, when
    /// several processes wrote.
    pub fn parse(s: &str) -> Option<Self> {
        let n = match s.split_at_checked(1)? {
            ("s" | "m", n) => n,
            ("t", n) => n.split_once('-')?.1,
            _ => return None,
        };
        n.split(['_', '~']).next()?.parse().ok().map(Self)
    }
}

#[cfg(test)]
mod token_tests {
    use super::StreamToken;

    #[test]
    fn positions_of_synapse_are_understood() {
        for (token, position) in [
            ("s26", Some(26)),
            ("s26_3_0_1_1_1_1_2_0_1_2_1_1_1", Some(26)),
            ("t23-24_3_0_1_1_1_1_2_0_1_2_1_1_1", Some(24)),
            ("t23--7_3_0_1_1_1_1_2_0_1_2_1_1_1", Some(-7)),
            ("m55~1.57_2_0_1_1_1_1_2_0_1_2_1_1_1", Some(55)),
            ("t23", None),
            ("x26", None),
            ("", None),
            ("é", None),
        ] {
            assert_eq!(StreamToken::parse(token).map(|t| t.0), position, "{token}");
        }
    }
}

impl std::fmt::Display for StreamToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "s{}", self.0)
    }
}

/// A page of timeline events.
#[derive(Debug)]
pub struct TimelinePage {
    pub events: Vec<StoredEvent>,
    pub start: StreamToken,
    /// `None` when the end of history (in that direction) was reached.
    pub end: Option<StreamToken>,
}

impl Services {
    pub(crate) fn unpublished_event_id() -> Result<OwnedEventId> {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
        let opaque = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
        OwnedEventId::try_from(format!("${opaque}"))
            .map_err(|e| Error::internal(format!("Generated an invalid event identifier: {e}")))
    }

    async fn acknowledge_without_delivery(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        txn: &str,
    ) -> Result<OwnedEventId> {
        let id = Self::unpublished_event_id()?;
        self.store
            .set_txn_event(user, device, txn, &id, None)
            .await?;
        Ok(id)
    }

    /// Send a message-like event, de-duplicated by transaction ID.
    #[allow(clippy::too_many_arguments)]
    pub async fn send_message(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
        event_type: &str,
        content: Value,
        origin_server_ts: Option<ruma::MilliSecondsSinceUnixEpoch>,
        sticky: Option<asaroton_core::sticky::Sticky>,
    ) -> Result<OwnedEventId> {
        // Transaction IDs are scoped to the device *and* the endpoint path (room + type).
        let txn_key = format!("send:{room_id}:{event_type}:{txn_id}");
        // Held to the end: a second attempt with this ID waits here until the first has noted
        // its answer, and then gets that.
        let _turn = self.txn_turn(sender, device_id, &txn_key).await;
        if let Some(existing) = self
            .store
            .get_txn_event(sender, device_id, &txn_key)
            .await?
        {
            return Ok(existing);
        }
        self.require_joined(room_id, sender).await?;
        if self.store.is_shadow_banned(sender).await? {
            return self
                .acknowledge_without_delivery(sender, device_id, &txn_key)
                .await;
        }
        let ev = self
            .message_event(
                room_id,
                sender,
                event_type,
                content,
                origin_server_ts,
                sticky,
            )
            .await?;
        self.send_with_txn(ev, device_id, txn_id, &txn_key).await
    }

    /// The message-like event that a client's `/send` stands for.
    async fn message_event(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        event_type: &str,
        content: Value,
        origin_server_ts: Option<ruma::MilliSecondsSinceUnixEpoch>,
        sticky: Option<asaroton_core::sticky::Sticky>,
    ) -> Result<LocalEvent> {
        // On /send the redaction target is part of the body. A retry must
        // use this path's transaction key even if the body has changed.
        if event_type == "m.room.redaction" {
            let target = content
                .get("redacts")
                .and_then(Value::as_str)
                .and_then(|t| ruma::OwnedEventId::try_from(t).ok())
                .ok_or_else(|| Error::bad_json("Missing `redacts` in redaction content."))?;
            self.redaction_event(room_id, sender, &target, content)
                .await
        } else {
            let mut ev =
                LocalEvent::new(room_id.to_owned(), sender.to_owned(), event_type.to_owned())
                    .content(&content)?;
            ev.origin_server_ts = origin_server_ts;
            ev.sticky = sticky;
            Ok(ev)
        }
    }

    /// Send a message-like event that was delayed until now.
    pub(crate) async fn send_delayed_message(
        &self,
        delayed: asaroton_store::DelayedEvent,
        sent: asaroton_store::SentAs,
    ) -> Result<OwnedEventId> {
        self.require_joined(&delayed.room_id, &delayed.user_id)
            .await?;
        let mut ev = self
            .message_event(
                &delayed.room_id,
                &delayed.user_id,
                &delayed.event_type,
                delayed.content,
                None,
                delayed.sticky,
            )
            .await?;
        ev.sent_as = Some(sent);
        let stored = self.send_local_event(ev).await?;
        Ok(stored.pdu.event_id().to_owned())
    }

    /// The caller holds the turn for this endpoint's transaction key.
    async fn send_with_txn(
        &self,
        mut ev: LocalEvent,
        device_id: Option<&DeviceId>,
        txn_id: &str,
        txn_key: &str,
    ) -> Result<OwnedEventId> {
        ev.sent_as = Some(asaroton_store::SentAs::Request {
            user_id: ev.sender.clone(),
            device_id: device_id.map(ToOwned::to_owned),
            txn_key: txn_key.to_owned(),
            client_txn_id: txn_id.to_owned(),
        });
        let stored = self.send_local_event(ev).await?;
        Ok(stored.pdu.event_id().to_owned())
    }

    /// Send a state event.
    pub async fn send_state(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        event_type: &str,
        state_key: &str,
        content: Value,
        origin_server_ts: Option<ruma::MilliSecondsSinceUnixEpoch>,
    ) -> Result<OwnedEventId> {
        self.send_state_as(
            room_id,
            sender,
            event_type,
            state_key,
            content,
            origin_server_ts,
            None,
        )
        .await
    }

    /// The same for what may be a delayed event. That is settled with the event, unless no new
    /// event of this server's is stored for it: the state is there already, or the membership
    /// changes over another server.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_state_as(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        event_type: &str,
        state_key: &str,
        content: Value,
        origin_server_ts: Option<ruma::MilliSecondsSinceUnixEpoch>,
        sent_as: Option<asaroton_store::SentAs>,
    ) -> Result<OwnedEventId> {
        self.require_joined(room_id, sender).await?;
        if event_type == "m.room.create" {
            return Err(Error::bad_json("The create event cannot be replaced."));
        }
        // Membership changes via /state go through the membership logic so profile fields
        // and invite handling stay consistent.
        if self.store.is_shadow_banned(sender).await? {
            return Self::unpublished_event_id();
        }
        if event_type == "m.room.member" {
            let target = ruma::OwnedUserId::try_from(state_key)
                .map_err(|e| Error::invalid_param(e.to_string()))?;
            let membership = content
                .get("membership")
                .and_then(|m| m.as_str())
                .unwrap_or("");
            let reason = content.get("reason").and_then(|r| r.as_str());
            let ev = match (membership, target == sender) {
                // The client's content counts: a name or picture for this room only.
                ("join", true) => {
                    let own = content.as_object().cloned().unwrap_or_default();
                    self.set_own_join(room_id, sender, reason, &own).await?
                }
                ("leave", true) => {
                    self.leave_room(room_id, sender, reason)
                        .await?
                        .ok_or_else(|| {
                            Error::forbidden("The requesting account has not joined this room.")
                        })?
                }
                ("invite", false) => {
                    self.invite_user(room_id, sender, &target, reason, false)
                        .await?
                }
                ("leave" | "ban", false) => {
                    let change = if membership == "ban" {
                        OtherMembership::Ban
                    } else {
                        OtherMembership::Leave
                    };
                    self.set_membership_of_other(room_id, sender, &target, change, reason)
                        .await?
                }
                _ => return Err(Error::forbidden("Unsupported membership change.")),
            };
            return Ok(ev.pdu.event_id().to_owned());
        }
        // Re-sending the exact current state is idempotent: return the existing event. A
        // second attempt that comes in while the first is still at work waits for it here,
        // and then finds the state it wanted to set.
        let _turn = self
            .txn_turn(
                sender,
                None,
                &format!("state:{room_id}:{event_type}:{state_key}"),
            )
            .await;
        if let Some(current_id) = self
            .store
            .current_state_event(room_id, &StateEventType::from(event_type), state_key)
            .await?
            && let Some(current) = self.store.get_event(&current_id).await?
            && serde_json::from_str::<Value>(current.pdu.content().get())
                .ok()
                .as_ref()
                == Some(&content)
            && current.pdu.sender() == sender
        {
            return Ok(current_id);
        }
        if event_type == "m.room.canonical_alias" {
            self.validate_canonical_alias(room_id, state_key, &content)
                .await?;
        }
        let mut ev = LocalEvent::new(room_id.to_owned(), sender.to_owned(), event_type.to_owned())
            .state_key(state_key)
            .content(&content)?;
        ev.origin_server_ts = origin_server_ts;
        ev.sent_as = sent_as;
        let sent = self.send_local_event(ev).await.map_err(|e| match e {
            // Malformed power-level content fails the auth rules; clients expect 400 for that.
            Error::Matrix {
                kind: ruma::api::error::ErrorKind::Forbidden,
                message,
                ..
            } if event_type == "m.room.power_levels" && is_content_error(&message) => {
                Error::matrix(
                    ruma::api::error::ErrorKind::BadJson,
                    http::StatusCode::BAD_REQUEST,
                    message,
                )
            }
            other => other,
        })?;
        Ok(sent.pdu.event_id().to_owned())
    }

    /// Redact an event. `content` is what the request says besides which event: a reason, and
    /// whatever else its app wants to say with it.
    pub async fn redact(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
        target: &EventId,
        content: Value,
    ) -> Result<OwnedEventId> {
        let txn_key = format!("redact:{room_id}:{target}:{txn_id}");
        let _turn = self.txn_turn(sender, device_id, &txn_key).await;
        if let Some(existing) = self
            .store
            .get_txn_event(sender, device_id, &txn_key)
            .await?
        {
            return Ok(existing);
        }
        self.require_joined(room_id, sender).await?;
        if self.store.is_shadow_banned(sender).await? {
            return self
                .acknowledge_without_delivery(sender, device_id, &txn_key)
                .await;
        }
        let ev = self
            .redaction_event(room_id, sender, target, content)
            .await?;
        self.send_with_txn(ev, device_id, txn_id, &txn_key).await
    }

    async fn redaction_event(
        &self,
        room_id: &RoomId,
        sender: &UserId,
        target: &EventId,
        content: Value,
    ) -> Result<LocalEvent> {
        let ctx = self.room_context(room_id, &[]).await?;
        let target_ev = self.store.get_event(target).await?;
        let own = target_ev.as_ref().is_some_and(|t| t.pdu.sender() == sender);
        if !own && !power::can(&ctx.state, sender, "redact", &ctx.rules) {
            return Err(Error::forbidden(
                "You don't have permission to redact events in this room.",
            ));
        }
        let mut content = match content {
            Value::Object(content) => content,
            _ => serde_json::Map::new(),
        };
        // The room version says where the target goes, and the builder puts it there.
        content.remove("redacts");
        if !content.get("reason").is_some_and(Value::is_string) {
            content.remove("reason");
        }
        let mut ev = LocalEvent::new(
            room_id.to_owned(),
            sender.to_owned(),
            TimelineEventType::RoomRedaction,
        )
        .content(&Value::Object(content))?;
        ev.redacts = Some(target.to_owned());
        Ok(ev)
    }

    /// Error unless the user is joined.
    pub async fn require_joined(&self, room_id: &RoomId, user: &UserId) -> Result<()> {
        if self.is_joined(room_id, user).await? {
            return Ok(());
        }
        if !self.store.room_exists(room_id).await? {
            return Err(Error::not_found("This room is unavailable."));
        }
        Err(Error::forbidden("You are not joined to this room."))
    }

    /// Whether the user may read the room's history right now: joined, or left/banned with
    /// history visibility permitting (simplified: members and former members may read).
    pub async fn can_read_room(&self, room_id: &RoomId, user: &UserId) -> Result<bool> {
        if !self.store.room_exists(room_id).await? {
            return Ok(false);
        }
        if let Some(m) = self.store.get_membership(room_id, user).await? {
            if m.forgotten {
                return Ok(false);
            }
            if matches!(
                m.membership,
                MembershipState::Join
                    | MembershipState::Leave
                    | MembershipState::Invite
                    | MembershipState::Ban
            ) {
                return Ok(true);
            }
        }
        // World-readable rooms: also for who knocks on one, as for who never did.
        Ok(self.history_visibility(room_id).await?.as_deref() == Some("world_readable"))
    }

    /// The room's current `history_visibility`, if it has one.
    async fn history_visibility(&self, room_id: &RoomId) -> Result<Option<String>> {
        let ctx = self.room_context(room_id, &[]).await?;
        Ok(ctx
            .get(StateEventType::RoomHistoryVisibility, "")?
            .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
            .and_then(|v| {
                v.get("history_visibility")
                    .and_then(|h| h.as_str())
                    .map(str::to_owned)
            }))
    }

    /// May `user` read the room's state (`/state`, `/members`)? As `can_read_room`, except that
    /// someone who is only invited reads it only where the room's history is visible to the
    /// invited: `invited` or `world_readable`, as for its events. Before, an invitation was
    /// enough to read the member list and every state event of any room (tracker #153).
    async fn require_state_readable(&self, room_id: &RoomId, user: &UserId) -> Result<()> {
        if !self.can_read_room(room_id, user).await? {
            return Err(Error::forbidden("You are not allowed to read this room."));
        }
        if self
            .store
            .get_membership(room_id, user)
            .await?
            .is_some_and(|m| m.membership == MembershipState::Invite)
            && !matches!(
                self.history_visibility(room_id).await?.as_deref(),
                Some("invited" | "world_readable")
            )
        {
            return Err(Error::forbidden(
                "You are invited to this room; its state is yours to read once you join.",
            ));
        }
        Ok(())
    }

    /// `/messages`: paginate the room timeline. `keep` is the client's event filter; history
    /// visibility is applied here too. Pages are filled up to `limit` matching events as long
    /// as more history exists (fetched over federation when we run out locally).
    #[allow(clippy::too_many_arguments)]
    pub async fn messages(
        &self,
        room_id: &RoomId,
        user: &UserId,
        from: Option<StreamToken>,
        to: Option<StreamToken>,
        direction: Direction,
        limit: usize,
        keep: &(dyn Fn(&StoredEvent) -> bool + Sync),
    ) -> Result<TimelinePage> {
        if !self.can_read_room(room_id, user).await? {
            return Err(Error::forbidden("You are not allowed to read this room."));
        }
        let limit = limit.clamp(1, 1000);
        // A token `s{N}` is the position just after event N: backwards pagination starts
        // with N itself, forwards with N + 1 (the store's ranges are exclusive of `from`).
        let from = match (from, direction) {
            (Some(t), _) => t,
            (None, Direction::Backwards) => StreamToken(self.store.max_stream_ordering().await?),
            (None, Direction::Forwards) => StreamToken(i64::MIN + 1),
        };
        let to = to.map(|t| match direction {
            Direction::Backwards => t.0 + 1,
            Direction::Forwards => t.0,
        });
        let mut events: Vec<StoredEvent> = Vec::new();
        let mut cursor = match direction {
            Direction::Backwards => StreamToken(from.0 + 1),
            Direction::Forwards => from,
        };
        let mut exhausted = false;
        let mut backfills = 0;
        for _ in 0..20 {
            let batch = self
                .page_without_holes(room_id, cursor.0, to, direction, limit)
                .await?;
            let batch_len = batch.len();
            if let Some(last) = batch.last() {
                cursor = StreamToken(last.stream_ordering);
            }
            let visible = self.filter_visible(user, batch).await?;
            events.extend(visible.into_iter().filter(|e| keep(e)));
            if events.len() >= limit {
                break;
            }
            if batch_len < limit {
                // Out of local history: paginating backwards may pull more over federation.
                if direction == Direction::Backwards && to.is_none() && backfills < 3 {
                    backfills += 1;
                    let got = (self.federation())
                        .backfill(user, room_id, limit.max(100), cursor.0)
                        .await
                        .unwrap_or_else(|e| {
                            tracing::debug!(%room_id, error = %e, "backfill failed");
                            0
                        });
                    if got > 0 {
                        continue;
                    }
                }
                exhausted = true;
                break;
            }
        }
        let truncated = events.len() > limit;
        events.truncate(limit);
        let last = if truncated {
            events.last().map_or(cursor.0, |e| e.stream_ordering)
        } else {
            cursor.0
        };
        // An empty page with nothing beyond it carries no `end`, as the spec says and as
        // Synapse does: backwards that is the start of the room's history (or the `to`
        // bound), forwards the newest event. A client that pages until `end` is missing
        // (the Rust SDK's timeline around one event does) would otherwise never stop. A page
        // with events always has one.
        let end = match direction {
            _ if exhausted && events.is_empty() => None,
            Direction::Backwards => Some(StreamToken(last - 1)),
            Direction::Forwards => Some(StreamToken(last)),
        };
        Ok(TimelinePage {
            events,
            start: from,
            end,
        })
    }

    /// `/context`: up to `limit` events around one event, half of them on each side.
    pub async fn context(
        &self,
        room_id: &RoomId,
        user: &UserId,
        event_id: &EventId,
        limit: usize,
    ) -> Result<(
        Vec<StoredEvent>,
        StoredEvent,
        Vec<StoredEvent>,
        StreamToken,
        StreamToken,
    )> {
        if !self.can_read_room(room_id, user).await? {
            return Err(Error::forbidden("You are not allowed to read this room."));
        }
        let ev = self
            .store
            .get_event(event_id)
            .await?
            // Of those that are kept, only what the timeline shows, as in `get_room_event`.
            .filter(|e| {
                e.pdu.room_id() == room_id && !e.outlier && !e.pdu.rejected() && !e.soft_failed
            })
            .ok_or_else(|| Error::not_found("This event is unavailable."))?;
        let limit = limit.min(1000);
        let half = limit / 2;
        let at = ev.stream_ordering;
        let before = self
            .page_without_holes(room_id, at, None, Direction::Backwards, half)
            .await?;
        let after = self
            .page_without_holes(room_id, at, None, Direction::Forwards, limit - half)
            .await?;
        let start = StreamToken(
            before
                .last()
                .map_or(ev.stream_ordering, |e| e.stream_ordering)
                - 1,
        );
        let end = StreamToken(
            after
                .last()
                .map_or(ev.stream_ordering, |e| e.stream_ordering),
        );
        Ok((before, ev, after, start, end))
    }

    /// A single event, with a visibility check.
    pub async fn get_room_event(
        &self,
        room_id: &RoomId,
        user: &UserId,
        event_id: &EventId,
    ) -> Result<StoredEvent> {
        if !self.can_read_room(room_id, user).await? {
            return Err(Error::forbidden("You are not allowed to read this room."));
        }
        self.store
            .get_event(event_id)
            .await?
            // A soft-failed event is not for clients (see `RoomStore::room_events_in_range`).
            .filter(|e| e.pdu.room_id() == room_id && !e.pdu.rejected() && !e.soft_failed)
            .ok_or_else(|| Error::not_found("This event is unavailable."))
    }

    /// Current state of a room as stored events (visibility checked).
    pub async fn room_state(&self, room_id: &RoomId, user: &UserId) -> Result<Vec<StoredEvent>> {
        self.require_state_readable(room_id, user).await?;
        // Users who left see the state as of their departure.
        match self.state_after_leaving(room_id, user).await? {
            StateAfterLeaving::Current => Ok(self.store.current_state_pdus(room_id).await?),
            StateAfterLeaving::AsOf { group, .. } => self.state_events_at(group).await,
            StateAfterLeaving::Never => Err(never_a_member()),
        }
    }

    /// What `room_state` gives for these keys, without reading the rest of the room's state.
    pub async fn room_state_for(
        &self,
        room_id: &RoomId,
        user: &UserId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<StoredEvent>> {
        self.require_state_readable(room_id, user).await?;
        match self.state_after_leaving(room_id, user).await? {
            StateAfterLeaving::Current => {
                Ok(self.store.current_state_pdus_for(room_id, keys).await?)
            }
            StateAfterLeaving::AsOf { group, .. } => {
                let state = self.store.state_at_group_filtered(group, keys).await?;
                let ids: Vec<OwnedEventId> = state.into_iter().map(|e| e.event_id).collect();
                Ok(self.store.get_events(&ids).await?)
            }
            StateAfterLeaving::Never => Err(never_a_member()),
        }
    }

    /// The memberships as `room_state` gives them of those who sent `events`, which `user` may
    /// see; nothing where the events are theirs to read and the state is not.
    pub async fn members_beside_events(
        &self,
        room_id: &RoomId,
        user: &UserId,
        events: &[StoredEvent],
    ) -> Result<Vec<StoredEvent>> {
        let senders: BTreeSet<&UserId> = events.iter().map(|e| e.pdu.sender()).collect();
        let keys: Vec<_> = (senders.into_iter())
            .map(|sender| (StateEventType::RoomMember, sender.to_string()))
            .collect();
        unless_forbidden(self.room_state_for(room_id, user, &keys).await)
    }

    /// What `wanted` picks by its type and state key from the room's state as of `at`, the
    /// position of the last of the events that it goes with (see `room_state_at`); nothing where
    /// the events are theirs to read and the state is not.
    pub async fn room_state_beside_events_at(
        &self,
        room_id: &RoomId,
        user: &UserId,
        at: StreamToken,
        wanted: &(dyn Fn(&StateEventType, &str) -> bool + Sync),
    ) -> Result<Vec<StoredEvent>> {
        let group = match self.readable_state_group(room_id, user, at).await {
            Err(Error::Matrix {
                status: http::StatusCode::FORBIDDEN,
                ..
            }) => return Ok(Vec::new()),
            group => group?,
        };
        let Some(group) = group else {
            let mut state = unless_forbidden(self.room_state(room_id, user).await)?;
            state.retain(|e| {
                let key = e.pdu.state_key().unwrap_or_default();
                wanted(&e.pdu.event_type().to_string().into(), key)
            });
            return Ok(state);
        };
        // By their IDs first: the members of a large room are not read to be left out.
        let ids: Vec<_> = (self.store.state_at_group(group).await?)
            .into_iter()
            .filter(|e| wanted(&e.event_type, &e.state_key))
            .map(|e| e.event_id)
            .collect();
        Ok(self.store.get_events(&ids).await?)
    }

    /// Which state of a room `user` may read, going by their membership in it.
    async fn state_after_leaving(
        &self,
        room_id: &RoomId,
        user: &UserId,
    ) -> Result<StateAfterLeaving> {
        let Some(member) = self.store.get_membership(room_id, user).await? else {
            return Ok(StateAfterLeaving::Current);
        };
        if !matches!(
            member.membership,
            MembershipState::Leave | MembershipState::Ban
        ) {
            return Ok(StateAfterLeaving::Current);
        }
        // Back to the end of the last time in which the state was theirs to read. A ban can
        // come long after that, and a leave can be that of an invitation.
        let mut next = self.store.get_event(&member.event_id).await?;
        for _ in 0..MOST_MEMBERSHIPS {
            let Some(end) = next else { break };
            let (before, last) = self.member_event_before(&end, user).await?;
            let Some(last) = last else { break };
            let readable = match membership_of(&last).as_str() {
                "join" => true,
                "invite" => match before.or(last.state_group) {
                    Some(group) => matches!(
                        self.visibility_context_at(group, user)
                            .await?
                            .history_visibility
                            .as_str(),
                        "invited" | "world_readable"
                    ),
                    None => false,
                },
                _ => false,
            };
            if readable && let Some(group) = end.state_group.or(last.state_group) {
                return Ok(StateAfterLeaving::AsOf {
                    group,
                    left_at: end.stream_ordering,
                });
            }
            next = Some(last);
        }
        // Never theirs to read, unless it is anyone's.
        Ok(
            if self.history_visibility(room_id).await?.as_deref() == Some("world_readable") {
                StateAfterLeaving::Current
            } else {
                StateAfterLeaving::Never
            },
        )
    }

    /// The state before `end`, a member event of `user`, and the member event of theirs that was
    /// in force until then.
    async fn member_event_before(
        &self,
        end: &StoredEvent,
        user: &UserId,
    ) -> Result<(Option<asaroton_store::StateGroupId>, Option<StoredEvent>)> {
        let before = self.store.state_group_before(end.event_id()).await?;
        if let Some(group) = before {
            let last = self.member_event_in(group, user.as_str()).await?;
            return Ok((before, last));
        }
        // A leave that this server noted itself, or that ended an invitation, is outside the
        // timeline, and so is one that came with the state after a gap. It names the membership
        // that it ended, as the event before it or as one that allows it.
        let named: Vec<_> = (end.pdu.prev_events().iter().take(1))
            .chain(end.pdu.auth_events())
            .cloned()
            .collect();
        let last = self.store.get_events(&named).await?.into_iter().find(|e| {
            e.pdu.room_id() == end.pdu.room_id()
                && e.pdu.event_type() == &TimelineEventType::RoomMember
                && e.pdu.state_key() == Some(user.as_str())
        });
        Ok((None, last))
    }

    /// The last join of somebody who is not in the room now, if they ever were.
    async fn last_join(&self, member: &asaroton_store::Membership) -> Result<Option<Place>> {
        let mut event = self.store.get_event(&member.event_id).await?;
        for _ in 0..MOST_MEMBERSHIPS {
            let Some(ev) = event else { break };
            if membership_of(&ev) == "join" {
                return Ok(Some(Place::of(&ev)));
            }
            (_, event) = self.member_event_before(&ev, &member.user_id).await?;
        }
        Ok(None)
    }
}

/// How many memberships of somebody in a room are looked back at.
const MOST_MEMBERSHIPS: usize = 50;

/// Which state of a room somebody may read, going by their membership in it.
enum StateAfterLeaving {
    /// The state as it is: they did not leave, or anyone may read it.
    Current,
    /// The state as it was when they left at `left_at`.
    AsOf {
        group: asaroton_store::StateGroupId,
        left_at: asaroton_store::StreamOrdering,
    },
    /// None: they left without having been in the room.
    Never,
}

/// Nothing where the state is not theirs to read.
fn unless_forbidden(state: Result<Vec<StoredEvent>>) -> Result<Vec<StoredEvent>> {
    match state {
        Err(Error::Matrix {
            status: http::StatusCode::FORBIDDEN,
            ..
        }) => Ok(Vec::new()),
        state => state,
    }
}

fn never_a_member() -> Error {
    Error::forbidden("You were never in this room.")
}

/// Whether an auth-rule failure message describes malformed content rather than missing power.
fn is_content_error(message: &str) -> bool {
    let m = message.to_lowercase();
    m.contains("creator user ids")
        || m.contains("integer")
        || m.contains("invalid")
        || m.contains("must be")
}

/// The aliases that the content of an `m.room.canonical_alias` event names.
pub(super) fn named_aliases(content: &Value) -> Result<Vec<&str>> {
    let mut aliases: Vec<&str> = Vec::new();
    if let Some(a) = content.get("alias") {
        match a {
            Value::Null => {}
            Value::String(s) if s.is_empty() => {}
            Value::String(s) => aliases.push(s),
            _ => return Err(Error::bad_json("`alias` must be a string.")),
        }
    }
    if let Some(alt) = content.get("alt_aliases") {
        let Some(list) = alt.as_array() else {
            return Err(Error::bad_json("`alt_aliases` must be an array."));
        };
        for a in list {
            match a.as_str() {
                Some(s) => aliases.push(s),
                None => return Err(Error::bad_json("`alt_aliases` entries must be strings.")),
            }
        }
    }
    Ok(aliases)
}

pub(super) fn bad_alias(alias: &str) -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::BadAlias,
        http::StatusCode::BAD_REQUEST,
        format!("Room alias {alias} does not point to this room."),
    )
}

impl Services {
    /// `m.room.canonical_alias`: every alias named must be well-formed and point at this room,
    /// except those that the event has now (the specification leaves these out): one on a server
    /// that is gone would keep the others from being changed.
    async fn validate_canonical_alias(
        &self,
        room_id: &RoomId,
        state_key: &str,
        content: &Value,
    ) -> Result<()> {
        let aliases = named_aliases(content)?;
        if aliases.is_empty() {
            return Ok(());
        }
        let current = self
            .state_content(room_id, &StateEventType::RoomCanonicalAlias, state_key)
            .await?
            .unwrap_or_default();
        let is_there = |alias: &str| {
            let alternatives = current["alt_aliases"].as_array().into_iter().flatten();
            alternatives.chain([&current["alias"]]).any(|a| a == alias)
        };
        for a in aliases.into_iter().filter(|a| !is_there(a)) {
            let alias = ruma::OwnedRoomAliasId::try_from(a)
                .map_err(|_| Error::invalid_param(format!("Invalid room alias: {a}")))?;
            let target = if alias.server_name() == self.config.server_name {
                self.store.get_alias(&alias).await?.map(|a| a.room_id)
            } else {
                self.federation()
                    .resolve_alias(&alias)
                    .await
                    .ok()
                    .map(|(r, _)| r)
            };
            if target.as_deref() != Some(room_id) {
                return Err(bad_alias(a));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- history visibility

/// What decides whether a user may see an event: the room's history visibility and the
/// user's membership as of that event.
#[derive(Debug, Clone)]
struct VisibilityContext {
    history_visibility: String,
    membership: Option<MembershipState>,
}

/// What one user may see by the history visibility of rooms, over one response: what was
/// looked up for one event serves the next.
#[derive(Debug, Default)]
pub(crate) struct Sight {
    rooms: HashMap<ruma::OwnedRoomId, RoomSight>,
    contexts: HashMap<asaroton_store::StateGroupId, VisibilityContext>,
}

impl Sight {
    /// Whether [`Services::state_in_sight`] needs no lookup for this state.
    pub(crate) fn knows(&self, group: asaroton_store::StateGroupId) -> bool {
        self.contexts.contains_key(&group)
    }
}

/// How many events [`Services::event_near`] looks at.
const MOST_LOOKED_AT: usize = 500;

/// The events of a room's timeline by the time that they say, from a moment on and page by page,
/// for who looks for the nearest one that somebody may see. It ends after a number of events:
/// whether each may be seen can take a look at the state of the room then.
#[derive(Debug)]
pub struct NearestFirst<'a> {
    room_id: &'a RoomId,
    from: (i64, asaroton_store::StreamOrdering),
    direction: Direction,
    left: usize,
}

impl<'a> NearestFirst<'a> {
    pub fn new(room_id: &'a RoomId, ts: i64, direction: Direction, most: usize) -> Self {
        Self {
            room_id,
            from: (ts, direction.first_position()),
            direction,
            left: most,
        }
    }

    /// The next page; empty at the end.
    pub async fn next(&mut self, services: &Services) -> Result<Vec<StoredEvent>> {
        let limit = self.left.min(20);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let page = (services.store)
            .events_by_time(self.room_id, self.from, self.direction, limit)
            .await?;
        self.left -= limit;
        if let Some(last) = page.last() {
            let next = match self.direction {
                Direction::Forwards => last.stream_ordering.saturating_add(1),
                Direction::Backwards => last.stream_ordering.saturating_sub(1),
            };
            self.from = (last.pdu.origin_server_ts().0.into(), next);
        }
        Ok(page)
    }
}

/// What one user may see of a room.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RoomSight {
    /// The position of the user's member event if they are joined.
    pub(crate) joined_at: Option<i64>,
    /// Whether they are joined and members see all of the room's history.
    pub(crate) sees_all: bool,
    /// The last join of who is not in the room now.
    last_join: Option<Place>,
}

impl RoomSight {
    /// Whether the user is in the room, or was at some time after this: then what was shared with
    /// the members is theirs to read, also after they left.
    pub(crate) fn joined_after(&self, place: Place) -> bool {
        self.joined_at.is_some() || self.last_join.is_some_and(|join| place.is_before(join))
    }
}

/// Where an event stands in its room.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Place {
    pub(crate) stream_ordering: asaroton_store::StreamOrdering,
    pub(crate) depth: i64,
}

impl Place {
    fn of(ev: &StoredEvent) -> Self {
        Self {
            stream_ordering: ev.stream_ordering,
            depth: ev.pdu.depth().into(),
        }
    }

    /// Whether this came before the other by both. What fills a gap later has a position before
    /// everything, and one that comes late from another server can have any depth.
    fn is_before(self, other: Self) -> bool {
        self.stream_ordering < other.stream_ordering && self.depth < other.depth
    }
}

impl Services {
    /// The state group holding the state *before* `ev` (for state events) or at it.
    async fn state_group_for_visibility(
        &self,
        ev: &StoredEvent,
    ) -> Result<Option<asaroton_store::StateGroupId>> {
        if ev.pdu.is_state() {
            // The create event has no state before it: judge it by its own state.
            Ok(self
                .store
                .state_group_before(ev.pdu.event_id())
                .await?
                .or(ev.state_group))
        } else {
            Ok(ev.state_group)
        }
    }

    async fn visibility_context_at(
        &self,
        group: asaroton_store::StateGroupId,
        user: &UserId,
    ) -> Result<VisibilityContext> {
        // Only two state events decide visibility. Sync asks this for every response with new
        // events, so the room's whole state (every member of a large room) is not loaded.
        let keys = [
            (StateEventType::RoomHistoryVisibility, String::new()),
            (StateEventType::RoomMember, user.to_string()),
        ];
        let entries = self.store.state_at_group_filtered(group, &keys).await?;
        let mut hv = "shared".to_owned();
        let mut membership = None;
        for e in entries {
            if e.event_type == StateEventType::RoomHistoryVisibility && e.state_key.is_empty() {
                if let Some(ev) = self.store.get_event(&e.event_id).await?
                    && let Ok(c) = serde_json::from_str::<Value>(ev.pdu.content().get())
                    && let Some(v) = c.get("history_visibility").and_then(Value::as_str)
                {
                    v.clone_into(&mut hv);
                }
            } else if e.event_type == StateEventType::RoomMember
                && e.state_key == user.as_str()
                && let Some(ev) = self.store.get_event(&e.event_id).await?
                && let Ok(c) = serde_json::from_str::<Value>(ev.pdu.content().get())
                && let Some(m) = c.get("membership").and_then(Value::as_str)
            {
                membership = Some(MembershipState::from(m.to_owned()));
            }
        }
        Ok(VisibilityContext {
            history_visibility: hv,
            membership,
        })
    }

    /// What `user` was in the room when `ev` was sent.
    pub(crate) async fn membership_at(
        &self,
        ev: &StoredEvent,
        user: &UserId,
    ) -> Result<Option<MembershipState>> {
        let Some(group) = self.state_group_for_visibility(ev).await? else {
            return Ok(None);
        };
        Ok(self.visibility_context_at(group, user).await?.membership)
    }

    /// Whether `user` may see `ev` under the room's history visibility rules, and does not
    /// ignore its sender (see `sent_by_ignored`).
    pub async fn event_visible_to(&self, ev: &StoredEvent, user: &UserId) -> Result<bool> {
        let ignored = self.ignored_users(user).await?;
        self.shown_to(ev, user, &ignored, &mut Sight::default())
            .await
    }

    /// What [`Self::event_visible_to`] says, for one of several events.
    async fn shown_to(
        &self,
        ev: &StoredEvent,
        user: &UserId,
        ignored: &std::collections::HashSet<ruma::OwnedUserId>,
        sight: &mut Sight,
    ) -> Result<bool> {
        Ok(!sent_by_ignored(ev, ignored) && self.in_sight(ev, user, sight).await?)
    }

    /// The event of the room's timeline nearest to `ts` in this direction, of those that `user`
    /// may see. Those that they may not see are passed over, but no more than a number of them:
    /// then there is no answer.
    pub async fn event_near(
        &self,
        room_id: &RoomId,
        user: &UserId,
        ts: i64,
        direction: Direction,
    ) -> Result<Option<StoredEvent>> {
        let ignored = self.ignored_users(user).await?;
        let mut sight = Sight::default();
        let mut nearest = NearestFirst::new(room_id, ts, direction, MOST_LOOKED_AT);
        loop {
            let page = nearest.next(self).await?;
            if page.is_empty() {
                return Ok(None);
            }
            for ev in page {
                if self.shown_to(&ev, user, &ignored, &mut sight).await? {
                    return Ok(Some(ev));
                }
            }
        }
    }

    /// What `user` may see of the room by being in it.
    pub(crate) async fn room_in_sight(
        &self,
        room_id: &RoomId,
        user: &UserId,
        sight: &mut Sight,
    ) -> Result<RoomSight> {
        if let Some(known) = sight.rooms.get(room_id) {
            return Ok(*known);
        }
        let member = self.store.get_membership(room_id, user).await?;
        let (joined_at, last_join) = match member {
            Some(m) if m.membership == MembershipState::Join => (Some(m.stream_ordering), None),
            Some(m) => (None, self.last_join(&m).await?),
            None => (None, None),
        };
        let room_id = [room_id.to_owned()];
        let sees_all =
            joined_at.is_some() && self.store.rooms_once_closed(&room_id).await?.is_empty();
        let room = RoomSight {
            joined_at,
            sees_all,
            last_join,
        };
        let [room_id] = room_id;
        sight.rooms.insert(room_id, room);
        Ok(room)
    }

    /// Whether the history visibility that held in this state of a room lets `user` see what
    /// was sent then. `joined_after`: whether they are in the room now or were after that
    /// ([`RoomSight::joined_after`]).
    pub(crate) async fn state_in_sight(
        &self,
        group: asaroton_store::StateGroupId,
        joined_after: bool,
        user: &UserId,
        sight: &mut Sight,
    ) -> Result<bool> {
        let ctx = match sight.contexts.get(&group) {
            Some(c) => c.clone(),
            None => {
                let c = self.visibility_context_at(group, user).await?;
                sight.contexts.insert(group, c.clone());
                c
            }
        };
        Ok(match ctx.history_visibility.as_str() {
            "world_readable" => true,
            "shared" => joined_after || ctx.membership == Some(MembershipState::Join),
            "invited" => matches!(
                ctx.membership,
                Some(MembershipState::Join | MembershipState::Invite)
            ),
            _ => ctx.membership == Some(MembershipState::Join),
        })
    }

    /// Whether the history visibility of its room lets `user` see `ev`.
    pub(crate) async fn in_sight(
        &self,
        ev: &StoredEvent,
        user: &UserId,
        sight: &mut Sight,
    ) -> Result<bool> {
        // A user always sees their own membership changes.
        if ev.pdu.event_type() == &TimelineEventType::RoomMember
            && ev.pdu.state_key() == Some(user.as_str())
        {
            return Ok(true);
        }
        // For most rooms and events this one question settles it. It is not put to the events at
        // hand: what lies between them, or was left out by the client's filter, can have changed
        // the visibility.
        let room = self.room_in_sight(ev.pdu.room_id(), user, sight).await?;
        if room.sees_all && !ev.outlier {
            return Ok(true);
        }
        // A member sees the room's sticky events (MSC4354) while they are sticky, whatever
        // the history visibility.
        if room.joined_at.is_some()
            && super::relations::sticky_left(ev, asaroton_store::now_ts()).is_some()
        {
            return Ok(true);
        }
        match self.state_group_for_visibility(ev).await? {
            Some(group) => {
                let joined_after = room.joined_after(Place::of(ev));
                self.state_in_sight(group, joined_after, user, sight).await
            }
            None => Ok(false),
        }
    }

    /// Keep only the events `user` may see: those the room's history visibility allows, and
    /// none sent by a user `user` ignores (state events aside, see `sent_by_ignored`).
    /// They can be of any room and in any order. The events of erased
    /// accounts are kept as they are: they become redacted copies where events are rendered
    /// for the client (`client_events`, see [`crate::erasure`]), which every path shares.
    pub async fn filter_visible(
        &self,
        user: &UserId,
        events: Vec<StoredEvent>,
    ) -> Result<Vec<StoredEvent>> {
        if events.is_empty() {
            return Ok(events);
        }
        let ignored = self.ignored_users(user).await?;
        let events = events
            .into_iter()
            .filter(|e| !sent_by_ignored(e, &ignored))
            .collect();
        self.filter_history_visible(user, events).await
    }

    /// Apply history visibility after the caller has filtered ignored senders.
    /// Both sync APIs do that before pagination with the list used for counts.
    pub(crate) async fn filter_history_visible(
        &self,
        user: &UserId,
        events: Vec<StoredEvent>,
    ) -> Result<Vec<StoredEvent>> {
        self.those_in_sight(user, events, &mut Sight::default())
            .await
    }

    /// Those of `events` that history visibility lets `user` see.
    pub(crate) async fn those_in_sight(
        &self,
        user: &UserId,
        events: Vec<StoredEvent>,
        sight: &mut Sight,
    ) -> Result<Vec<StoredEvent>> {
        let mut out = Vec::with_capacity(events.len());
        for ev in events {
            if self.in_sight(&ev, user, sight).await? {
                out.push(ev);
            }
        }
        Ok(out)
    }

    /// The user's membership as of each event, as the `unsigned.membership` field: the
    /// membership before the event, except for the user's own membership events where it is
    /// the new membership. Absent membership reads as `leave`.
    pub async fn membership_at_events(
        &self,
        user: &UserId,
        events: &[StoredEvent],
    ) -> Result<Vec<String>> {
        let mut cache: HashMap<asaroton_store::StateGroupId, String> = HashMap::new();
        // A slice of one room's live timeline, oldest first or newest first (a backward
        // `/messages` page): look the membership up once for the oldest event and carry it
        // forward, applying the user's own membership events in between (fetched in one
        // query). Anything else, or a range too long for that query, takes the per-event path.
        if let Some(out) = self
            .membership_along_timeline(user, events, &mut cache)
            .await?
        {
            return Ok(out);
        }
        let mut out = Vec::with_capacity(events.len());
        for ev in events {
            if ev.pdu.event_type() == &TimelineEventType::RoomMember
                && ev.pdu.state_key() == Some(user.as_str())
            {
                let m = serde_json::from_str::<Value>(ev.pdu.content().get())
                    .ok()
                    .and_then(|c| {
                        c.get("membership")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    })
                    .unwrap_or_else(|| "leave".to_owned());
                out.push(m);
                continue;
            }
            let Some(group) = self.state_group_for_visibility(ev).await? else {
                out.push("leave".to_owned());
                continue;
            };
            let m = match cache.get(&group) {
                Some(m) => m.clone(),
                None => {
                    let ctx = self.visibility_context_at(group, user).await?;
                    let m = ctx
                        .membership
                        .map_or_else(|| "leave".to_owned(), |m| m.to_string());
                    cache.insert(group, m.clone());
                    m
                }
            };
            out.push(m);
        }
        Ok(out)
    }

    /// `membership_at_events` for a slice of one room's live timeline in stream order, either
    /// way round; `None` when the slice is not one, or when the user's own membership events
    /// in its range cannot be read in one go.
    async fn membership_along_timeline(
        &self,
        user: &UserId,
        events: &[StoredEvent],
        cache: &mut HashMap<asaroton_store::StateGroupId, String>,
    ) -> Result<Option<Vec<String>>> {
        const RANGE_LIMIT: usize = 5000;
        if events.len() < 2
            || !events
                .windows(2)
                .all(|w| w[0].pdu.room_id() == w[1].pdu.room_id())
        {
            return Ok(None);
        }
        let rising = events
            .windows(2)
            .all(|w| w[0].stream_ordering >= 0 && w[0].stream_ordering < w[1].stream_ordering);
        let falling = events
            .windows(2)
            .all(|w| w[1].stream_ordering >= 0 && w[0].stream_ordering > w[1].stream_ordering);
        if !rising && !falling {
            return Ok(None);
        }
        let oldest_first: Vec<usize> = if rising {
            (0..events.len()).collect()
        } else {
            (0..events.len()).rev().collect()
        };
        let first = &events[oldest_first[0]];
        let last = &events[oldest_first[oldest_first.len() - 1]];
        let in_range = self
            .store
            .room_events_in_range(
                first.pdu.room_id(),
                first.stream_ordering - 1,
                Some(last.stream_ordering),
                asaroton_store::Direction::Forwards,
                RANGE_LIMIT,
            )
            .await?;
        if in_range.len() >= RANGE_LIMIT {
            return Ok(None);
        }
        let own: Vec<StoredEvent> = in_range
            .into_iter()
            .filter(|e| {
                e.pdu.event_type() == &TimelineEventType::RoomMember
                    && e.pdu.state_key() == Some(user.as_str())
            })
            .collect();
        let mut current = self.membership_before(user, first, cache).await?;
        let mut own_iter = own.iter().peekable();
        let mut out = vec![String::new(); events.len()];
        for i in oldest_first {
            let ev = &events[i];
            while let Some(o) = own_iter.peek() {
                if o.stream_ordering < ev.stream_ordering {
                    current = membership_of(o);
                    own_iter.next();
                } else {
                    break;
                }
            }
            if ev.pdu.event_type() == &TimelineEventType::RoomMember
                && ev.pdu.state_key() == Some(user.as_str())
            {
                current = membership_of(ev);
            }
            out[i].clone_from(&current);
        }
        Ok(Some(out))
    }

    /// The user's membership in the state before `ev` (`leave` when unknown).
    pub(crate) async fn membership_before(
        &self,
        user: &UserId,
        ev: &StoredEvent,
        cache: &mut HashMap<asaroton_store::StateGroupId, String>,
    ) -> Result<String> {
        let Some(group) = self.state_group_for_visibility(ev).await? else {
            return Ok("leave".to_owned());
        };
        if let Some(m) = cache.get(&group) {
            return Ok(m.clone());
        }
        let ctx = self.visibility_context_at(group, user).await?;
        let m = ctx
            .membership
            .map_or_else(|| "leave".to_owned(), |m| m.to_string());
        cache.insert(group, m.clone());
        Ok(m)
    }

    /// Whether `user` was joined to the room right before their current membership event:
    /// true for someone who left or was removed as a member, false after a declined invite or
    /// a withdrawn or refused knock. Decides whether the room's state at that point is theirs
    /// to see.
    pub(crate) async fn left_as_member(&self, room_id: &RoomId, user: &UserId) -> Result<bool> {
        let Some(m) = self.store.get_membership(room_id, user).await? else {
            return Ok(false);
        };
        let Some(ev) = self.store.get_event(&m.event_id).await? else {
            return Ok(false);
        };
        let before = self
            .membership_before(user, &ev, &mut HashMap::new())
            .await?;
        Ok(before == "join")
    }

    /// Room state as of a stream token (`/members?at=`), with the same visibility rules as
    /// `room_state`. For a moment that the room's history visibility keeps from the user it is
    /// the state as of their join, or as of when they left.
    pub async fn room_state_at(
        &self,
        room_id: &RoomId,
        user: &UserId,
        at: StreamToken,
    ) -> Result<Vec<StoredEvent>> {
        match self.readable_state_group(room_id, user, at).await? {
            Some(group) => self.state_events_at(group).await,
            None => self.room_state(room_id, user).await,
        }
    }

    /// The state of [`Self::room_state_at`]; `None` if it is that of `room_state`.
    async fn readable_state_group(
        &self,
        room_id: &RoomId,
        user: &UserId,
        at: StreamToken,
    ) -> Result<Option<asaroton_store::StateGroupId>> {
        self.require_state_readable(room_id, user).await?;
        let bound = match self.state_after_leaving(room_id, user).await? {
            StateAfterLeaving::Current => at.0,
            StateAfterLeaving::AsOf { left_at, .. } => at.0.min(left_at),
            StateAfterLeaving::Never => return Err(never_a_member()),
        };
        let latest = self
            .store
            .room_events_in_range(room_id, bound + 1, None, Direction::Backwards, 1)
            .await?
            .into_iter()
            .next();
        // Who was in the room at a moment that the user does not see is not for them either. It
        // is the state then that counts, not the event: they always see their own invitation.
        let place = latest.as_ref().map(Place::of);
        let mut group = latest.and_then(|ev| ev.state_group);
        let mut sight = Sight::default();
        let room = self.room_in_sight(room_id, user, &mut sight).await?;
        let shown = match group {
            Some(_) if room.sees_all => true,
            Some(group) => {
                let joined_after = place.is_some_and(|place| room.joined_after(place));
                self.state_in_sight(group, joined_after, user, &mut sight)
                    .await?
            }
            // Nothing from before is here, as after joining a room of another server.
            None => false,
        };
        if !shown {
            let joined = self.store.get_membership(room_id, user).await?;
            let joined = joined.filter(|m| m.membership == MembershipState::Join);
            let joined = match joined {
                Some(m) => self.store.get_event(&m.event_id).await?,
                None => None,
            };
            group = joined.and_then(|join| join.state_group);
        }
        Ok(group)
    }
}

/// The membership an `m.room.member` event sets (`leave` when malformed).
pub(crate) fn membership_of(ev: &StoredEvent) -> String {
    serde_json::from_str::<Value>(ev.pdu.content().get())
        .ok()
        .and_then(|c| {
            c.get("membership")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "leave".to_owned())
}

/// Whether `ev` is to be kept from a user who ignores its sender. The Client-Server API:
/// "Once ignored, the client will no longer receive events sent by that user, with the
/// exception of state events." That holds for every API that hands out events, not only
/// sync: matrix-rust-sdk refills its timelines from `/messages` after the list changes
/// (tracker issue 68).
pub(crate) fn sent_by_ignored(
    ev: &StoredEvent,
    ignored: &std::collections::HashSet<ruma::OwnedUserId>,
) -> bool {
    !ev.pdu.is_state() && ignored.contains(ev.pdu.sender())
}

#[cfg(test)]
mod tests {
    use super::Place;

    #[test]
    fn what_comes_in_late_was_not_before_a_join() {
        let place = |stream_ordering, depth| Place {
            stream_ordering,
            depth,
        };
        let join = place(10, 10);
        for (event, before, what) in [
            (place(9, 9), true, "sent before it"),
            (place(-4, 3), true, "read back from before it"),
            (place(-4, 101), false, "from a gap after it"),
            (place(13, 5), false, "late from another server"),
            (join, false, "itself"),
        ] {
            assert_eq!(event.is_before(join), before, "{what}");
        }
    }
}
