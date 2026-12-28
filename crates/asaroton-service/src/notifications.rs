//! Unread notification counts: push rules evaluated against the events a user has not read
//! yet, overall and per thread.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use asaroton_store::{Direction, MOST_HOPS, Membership, StoredEvent, StreamOrdering};
use dashmap::DashMap;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::room::member::MembershipState,
    events::{StateEventType, TimelineEventType, room::power_levels::RoomPowerLevelsEventContent},
    push::{Action, HighlightTweakValue, PushConditionPowerLevelsCtx, PushConditionRoomCtx, Tweak},
    room_version_rules::{RoomPowerLevelsRules, RoomVersionRules},
    serde::Raw,
};
use serde_json::{Value, json};

use crate::{
    Result, Services,
    config::Badge,
    invite_filter::InviteDecision,
    push::{UnreadRoomState, UnreadRules},
    rooms::power,
    sync::IgnoreList,
};

/// The actions of a user's push rules for an event. Where evaluating them panics (ruma's regex
/// builder gives up on a long keyword pattern: rules from before the limits of tracker #145),
/// the event does not notify: the panic costs neither the push worker, which serves every
/// user, nor the user's sync.
async fn actions_of<'a>(
    ruleset: &'a ruma::push::Ruleset,
    event: &Raw<Value>,
    ctx: &PushConditionRoomCtx,
) -> &'a [Action] {
    use futures::FutureExt;
    match std::panic::AssertUnwindSafe(ruleset.get_actions(event, ctx))
        .catch_unwind()
        .await
    {
        Ok(actions) => actions,
        Err(_) => {
            tracing::warn!(user = %ctx.user_id, room = %ctx.room_id, "evaluating the push rules panicked: the event does not notify");
            &[]
        }
    }
}

/// None when the rule does not notify. The last highlight tweak wins,
/// just as only the last value of each tweak reaches the push gateway.
fn notification_highlight(actions: &[Action]) -> Option<bool> {
    let mut notify = false;
    let mut highlight = false;
    for action in actions {
        match action {
            Action::Notify => notify = true,
            Action::SetTweak(Tweak::Highlight(value)) => {
                highlight = *value == HighlightTweakValue::Yes;
            }
            _ => {}
        }
    }
    notify.then_some(highlight)
}

/// What the user's push rules do for `ev`, and whether it is highlighted; `None` when it does not
/// notify.
pub(crate) async fn notifying_actions(
    ruleset: &ruma::push::Ruleset,
    ctx: &PushConditionRoomCtx,
    ev: &StoredEvent,
) -> Option<(Vec<Action>, bool)> {
    let raw = serde_json::value::to_raw_value(&ev.pdu.to_client_json()).ok()?;
    let actions = actions_of(ruleset, &Raw::from_json(raw), ctx).await;
    let highlight = notification_highlight(actions)?;
    Some((actions.to_vec(), highlight))
}

/// Whether the user's push rules notify of an invitation. The rules see what every invitation
/// has: neither its event nor the room is read for it.
async fn notifies_of_invitation(rules: &ruma::push::Ruleset, invitation: &Membership) -> bool {
    let user = &invitation.user_id;
    let event = Raw::new(&json!({
        "type": "m.room.member",
        "room_id": invitation.room_id,
        "event_id": invitation.event_id,
        "sender": invitation.sender,
        "state_key": user,
        "content": { "membership": "invite" },
    }));
    let Ok(event) = event else { return false };
    let ctx = PushConditionRoomCtx::new(
        invitation.room_id.clone(),
        ruma::UInt::MIN,
        user.clone(),
        user.localpart().to_owned(),
    );
    notification_highlight(actions_of(rules, &event, &ctx).await).is_some()
}

/// Notification and highlight counts.
#[derive(Debug, Clone, Default)]
pub struct Counts {
    pub notification_count: u64,
    pub highlight_count: u64,
}

/// Unread counts for a room: the main timeline, every thread with unread events, and the
/// total over both.
#[derive(Debug, Clone, Default)]
pub struct UnreadCounts {
    pub total: Counts,
    pub main: Counts,
    pub threads: BTreeMap<OwnedEventId, Counts>,
}

/// How many of the newest events after the user's read position are considered per scan.
const MAX_SCANNED: usize = 2000;

fn joins(ev: &StoredEvent, user: &UserId) -> bool {
    ev.pdu.event_type() == &TimelineEventType::RoomMember
        && ev.pdu.state_key() == Some(user.as_str())
        && asaroton_core::policy::is_join(ev.pdu.content())
}

fn is_call_membership(ev: &StoredEvent) -> bool {
    crate::rtc::CALL_MEMBER_TYPES.contains(&ev.pdu.event_type().to_string().as_str())
}

/// A deleted reaction no longer says what it was a reaction to. Of one from before the server kept
/// that, it is not known whether it was in a thread.
fn thread_forgotten(ev: &StoredEvent) -> bool {
    ev.redacted
        && ev.redacted_thread.is_none()
        && ev.pdu.event_type() == &TimelineEventType::Reaction
}

/// Process the newest window in chronological order so a user's own sends clear only
/// earlier notifications. A gap after a cached count could hide such a send.
fn unread_window<T>(mut newest_first: Vec<T>, counts: &mut UnreadCounts) -> Vec<T> {
    if newest_first.len() > MAX_SCANNED {
        *counts = UnreadCounts::default();
        newest_first.truncate(MAX_SCANNED);
    }
    newest_first.reverse();
    newest_first
}

const MAX_CACHE_ENTRIES: usize = 200_000;

#[derive(Debug, Default)]
pub(crate) struct UnreadCache {
    entries: DashMap<(OwnedRoomId, OwnedUserId), UnreadCacheEntry>,
    generations: DashMap<OwnedRoomId, Arc<()>>,
}

impl UnreadCache {
    // A redaction changes a previously counted event in place. Capture the room's
    // generation before reading events so even a scan that finishes after invalidation
    // cannot supply stale counts to a later request.
    fn generation(&self, room_id: &RoomId) -> Arc<()> {
        if let Some(current) = self.generations.get(room_id) {
            return Arc::clone(&current);
        }
        if self.generations.len() >= MAX_CACHE_ENTRIES {
            self.generations.clear();
        }
        self.generations
            .entry(room_id.to_owned())
            .or_default()
            .clone()
    }

    pub(crate) fn invalidate(&self, room_id: &RoomId) {
        self.generations.remove(room_id);
    }
}

/// Counts already computed for a (room, user), so a sync only evaluates the events that
/// arrived since the previous one.
#[derive(Clone, Debug)]
struct UnreadCacheEntry {
    generation: Arc<()>,
    floor: StreamOrdering,
    unthreaded: Option<StreamOrdering>,
    main: Option<StreamOrdering>,
    threads: BTreeMap<String, StreamOrdering>,
    rules: UnreadRules,
    room_state: Option<UnreadRoomState>,
    ignore_stream: i64,
    counted_upto: StreamOrdering,
    counts: UnreadCounts,
}

impl Services {
    /// Report that a room's unread counts could not be computed: loudly the first time,
    /// quietly after that, as every sync of every member runs into the same failure.
    pub(crate) fn unread_counts_failed(&self, room_id: &ruma::RoomId, error: &crate::Error) {
        if self.unread_failures.insert(room_id.to_owned()) {
            tracing::warn!(%room_id, %error, "unread counts failed (reported once per room)");
        } else {
            tracing::debug!(%room_id, %error, "unread counts failed");
        }
    }
}

/// A user's read positions in a room, from their read receipts: unthreaded receipts cover
/// everything, "main" the main timeline, and a thread receipt only that thread.
#[derive(Debug, Default)]
pub(crate) struct ReadMarks {
    unthreaded: Option<StreamOrdering>,
    main: Option<StreamOrdering>,
    threads: BTreeMap<String, StreamOrdering>,
}

impl ReadMarks {
    pub(crate) fn add(&mut self, thread: Option<&str>, pos: StreamOrdering) {
        let bump = |slot: &mut Option<StreamOrdering>| {
            if slot.is_none_or(|s| s < pos) {
                *slot = Some(pos);
            }
        };
        match thread {
            None => bump(&mut self.unthreaded),
            Some("main") => bump(&mut self.main),
            Some(t) => {
                let e = self.threads.entry(t.to_owned()).or_insert(pos);
                if *e < pos {
                    *e = pos;
                }
            }
        }
    }

    /// Whether a receipt covers `ev`, which one for another thread does not.
    pub(crate) fn covers(&self, ev: &StoredEvent) -> bool {
        let pos = ev.stream_ordering;
        let in_thread = match ev.read_thread_root() {
            None => self.main,
            Some(root) => self.threads.get(root.as_str()).copied(),
        };
        self.unthreaded
            .max(in_thread)
            .is_some_and(|mark| pos <= mark)
    }

    /// Only an unthreaded receipt covers the whole room. Even the earliest scoped
    /// receipt can be newer than unread events on another timeline.
    fn floor(&self, member_since: Option<StreamOrdering>) -> StreamOrdering {
        self.unthreaded
            .or_else(|| member_since.map(|s| s.saturating_sub(1)))
            .unwrap_or(0)
    }
}

impl Services {
    async fn read_marks(&self, room_id: &RoomId, user: &UserId) -> Result<ReadMarks> {
        let mut marks = ReadMarks::default();
        for r in self.store.user_receipts(room_id, user).await? {
            if !matches!(r.receipt_type.as_str(), "m.read" | "m.read.private") {
                continue;
            }
            let Some(ev) = self.store.get_event(&r.event_id).await? else {
                continue;
            };
            marks.add(r.thread_id.as_deref(), ev.stream_ordering);
        }
        Ok(marks)
    }

    /// Whether one of the user's receipts covers `ev`.
    pub async fn has_read(&self, user: &UserId, ev: &StoredEvent) -> Result<bool> {
        Ok(self.read_marks(ev.pdu.room_id(), user).await?.covers(ev))
    }

    /// Unread counts for `user` in `room_id`, considering events up to `upto` (inclusive).
    pub async fn unread_counts(
        &self,
        room_id: &RoomId,
        user: &UserId,
        upto: StreamOrdering,
    ) -> Result<UnreadCounts> {
        let ignored = self.ignore_list(user).await?;
        let positions = self.store.stream_positions().await?;
        let rules = self
            .unread_rules(user, positions.thread_subscriptions)
            .await?;
        self.unread_counts_for_sync(room_id, user, upto, &ignored, rules)
            .await
    }

    /// Use the same ignore list as the timeline, shared across every room in this sync.
    pub(crate) async fn unread_counts_for_sync(
        &self,
        room_id: &RoomId,
        user: &UserId,
        upto: StreamOrdering,
        ignored: &IgnoreList,
        rules: UnreadRules,
    ) -> Result<UnreadCounts> {
        let marks = self.read_marks(room_id, user).await?;
        let member_since = if marks.unthreaded.is_none() {
            self.store
                .get_membership(room_id, user)
                .await?
                .map(|m| m.stream_ordering)
        } else {
            None
        };
        self.unread_counts_from(
            room_id,
            user,
            upto,
            marks,
            member_since,
            None,
            ignored,
            rules,
        )
        .await
    }

    /// The number of a push for the app's icon: the rooms with unread notifications, or all of
    /// those notifications (`push.badge`), and the open invitations that the user is notified of.
    /// The one that the push is about, to the room `invited_to`, always counts: one from another
    /// server may not be the user's membership yet.
    /// The read positions, the memberships and each room's newest event are read once for
    /// all rooms, and a room whose counts were worked out before and that has had no event
    /// since costs no query (where each room on its own costs several: tracker #100).
    pub async fn badge_count(&self, user: &UserId, invited_to: Option<&RoomId>) -> Result<u64> {
        // Up to the position below which every event is written, as sync counts: the highest
        // visible one can lie above events still being written, and the counts cached up to it
        // never took those in, here or in sync (tracker #158).
        let positions = self.store.stream_positions().await?;
        let upto = positions.events;
        let rules = self
            .unread_rules(user, positions.thread_subscriptions)
            .await?;
        let ignored = self.ignore_list(user).await?;
        let mut joined: Vec<(OwnedRoomId, StreamOrdering)> = Vec::new();
        let mut invitations = Vec::new();
        for m in self.store.memberships_for_user(user).await? {
            match m.membership {
                MembershipState::Join => joined.push((m.room_id, m.stream_ordering)),
                MembershipState::Invite
                    if invited_to != Some(&*m.room_id) && !ignored.users.contains(&m.sender) =>
                {
                    invitations.push(m);
                }
                _ => {}
            }
        }
        let ids: Vec<OwnedRoomId> = joined.iter().map(|(r, _)| r.clone()).collect();
        let newest = self.store.latest_stream_orderings(&ids, None).await?;
        let mut marks: HashMap<OwnedRoomId, ReadMarks> = HashMap::new();
        for (room, thread, pos) in self.store.user_read_positions(user).await? {
            marks.entry(room).or_default().add(thread.as_deref(), pos);
        }
        let mut total = u64::from(invited_to.is_some());
        if !invitations.is_empty() {
            let filter = self.invite_filter(user).await?;
            let push_rules = self.push_rules(user).await?;
            for invitation in &invitations {
                let from = &invitation.sender;
                if (self.invites_for_the_server(from)
                    || filter.decide(from) == InviteDecision::Allow)
                    && notifies_of_invitation(&push_rules, invitation).await
                {
                    total += 1;
                }
            }
        }
        for (room_id, member_since) in joined {
            let marks = marks.remove(&room_id).unwrap_or_default();
            let newest = newest.get(&room_id).copied();
            match self
                .unread_counts_from(
                    &room_id,
                    user,
                    upto,
                    marks,
                    Some(member_since),
                    newest,
                    &ignored,
                    rules,
                )
                .await
            {
                Ok(c) => {
                    total += match self.config.badge {
                        Badge::Rooms => c.total.notification_count.min(1),
                        Badge::Messages => c.total.notification_count,
                    }
                }
                Err(e) => self.unread_counts_failed(&room_id, &e),
            }
        }
        Ok(total)
    }

    /// Which of these joins of the user's, their own, go on from a join: a new name or picture.
    /// Only one in the same live timeline counts: a missing or outlying join cannot stop the
    /// scan further back.
    async fn continued_memberships(
        &self,
        own: &[&StoredEvent],
        user: &UserId,
    ) -> Result<HashSet<OwnedEventId>> {
        if own.is_empty() {
            return Ok(HashSet::new());
        }
        let ids: Vec<OwnedEventId> = own.iter().map(|ev| ev.event_id().to_owned()).collect();
        let replaced = self.store.replaced_state(&ids).await?;
        let before: Vec<OwnedEventId> = replaced.values().cloned().collect();
        let before: HashMap<OwnedEventId, StoredEvent> = (self.store.get_events(&before).await?)
            .into_iter()
            .map(|ev| (ev.event_id().to_owned(), ev))
            .collect();
        Ok(own
            .iter()
            .filter(|ev| {
                let prev = replaced.get(ev.event_id()).and_then(|id| before.get(id));
                prev.is_some_and(|prev| {
                    !prev.outlier
                        && !prev.soft_failed
                        && prev.pdu.room_id() == ev.pdu.room_id()
                        && (1..ev.stream_ordering).contains(&prev.stream_ordering)
                        && joins(prev, user)
                })
            })
            .map(|ev| ev.event_id().to_owned())
            .collect())
    }

    /// Which of the user's own events in `window` mark something as read, and in which thread
    /// (`None`: the main timeline). What the server wrote in the user's name does not: a new
    /// name or picture, which is a join, and a delayed event. Nor does a call membership, which
    /// an app sends, renews and ends by itself.
    async fn read_by_sending(
        &self,
        user: &UserId,
        window: &[StoredEvent],
    ) -> Result<HashMap<OwnedEventId, Option<OwnedEventId>>> {
        let own: Vec<&StoredEvent> = window
            .iter()
            .filter(|ev| ev.pdu.sender() == user && !joins(ev, user) && !is_call_membership(ev))
            .collect();
        let ids: Vec<OwnedEventId> = own.iter().map(|ev| ev.event_id().to_owned()).collect();
        let delayed = self.store.delay_ids_for_events(user, &ids).await?;
        let mut reads = HashMap::new();
        // Events in the thread of another one, and that other one.
        let mut pending: Vec<(OwnedEventId, OwnedEventId)> = Vec::new();
        for (ev, id) in own.into_iter().zip(ids) {
            if delayed.contains_key(&id) || thread_forgotten(ev) {
                continue;
            }
            match (ev.read_thread_root(), ev.target()) {
                (None, Some(target)) => pending.push((id, target)),
                (root, _) => {
                    reads.insert(id, root);
                }
            }
        }
        // Most targets are near, and the others are read together.
        let near: HashMap<&EventId, &StoredEvent> =
            window.iter().map(|ev| (ev.event_id(), ev)).collect();
        for _ in 0..MOST_HOPS {
            let mut far: Vec<OwnedEventId> = (pending.iter())
                .map(|(_, target)| target.clone())
                .filter(|target| !near.contains_key(&**target))
                .collect();
            far.sort_unstable();
            far.dedup();
            let far: HashMap<OwnedEventId, StoredEvent> = if far.is_empty() {
                HashMap::new()
            } else {
                let found = self.store.get_events(&far).await?;
                let by_id = |ev: StoredEvent| (ev.event_id().to_owned(), ev);
                found.into_iter().map(by_id).collect()
            };
            for (id, target) in std::mem::take(&mut pending) {
                let found = near.get(&*target).copied().or_else(|| far.get(&target));
                if found.is_some_and(thread_forgotten) {
                    continue;
                }
                match found.map(|ev| (ev.read_thread_root(), ev.target())) {
                    Some((None, Some(next))) => pending.push((id, next)),
                    found => {
                        reads.insert(id, found.and_then(|(root, _)| root));
                    }
                }
            }
        }
        reads.extend(pending.into_iter().map(|(id, _)| (id, None)));
        Ok(reads)
    }

    /// [`Services::unread_counts`] from the user's read positions in the room, the position
    /// of their membership (when they have no room-wide receipt) and, when known, the
    /// room's newest event (no event after the cached counts means nothing to read).
    #[allow(clippy::too_many_arguments)]
    async fn unread_counts_from(
        &self,
        room_id: &RoomId,
        user: &UserId,
        upto: StreamOrdering,
        marks: ReadMarks,
        member_since: Option<StreamOrdering>,
        newest: Option<StreamOrdering>,
        ignored: &IgnoreList,
        rules: UnreadRules,
    ) -> Result<UnreadCounts> {
        let floor = marks.floor(member_since);
        let ReadMarks {
            unthreaded,
            main,
            threads,
        } = marks;
        if floor >= upto {
            return Ok(UnreadCounts::default());
        }
        // Resume from the cached counts when nothing they depend on has changed.
        let generation = self.unread_cache.generation(room_id);
        let key = (room_id.to_owned(), user.to_owned());
        let cached = self
            .unread_cache
            .entries
            .get(&key)
            .filter(|c| {
                Arc::ptr_eq(&c.generation, &generation)
                    && c.floor == floor
                    && c.unthreaded == unthreaded
                    && c.main == main
                    && c.threads == threads
                    && c.rules == rules
                    && c.ignore_stream == ignored.stream_id
                    && c.counted_upto <= upto
            })
            .map(|c| c.clone());
        let (start, mut out, previous_state) = match cached {
            Some(c) => (c.counted_upto, c.counts, c.room_state),
            None => (floor, UnreadCounts::default(), None),
        };
        let remember = |counts: &UnreadCounts, room_state| {
            if self.unread_cache.entries.len() >= MAX_CACHE_ENTRIES {
                self.unread_cache.entries.clear();
            }
            self.unread_cache.entries.insert(
                key.clone(),
                UnreadCacheEntry {
                    generation: generation.clone(),
                    floor,
                    unthreaded,
                    main,
                    threads: threads.clone(),
                    rules,
                    room_state,
                    ignore_stream: ignored.stream_id,
                    counted_upto: upto,
                    counts: counts.clone(),
                },
            );
        };
        let mut newest = if start >= upto || newest.is_some_and(|n| n <= start) {
            Vec::new()
        } else {
            // A scoped receipt can leave the floor far back in the room. Read
            // (start, upto] from the newest end before caching through upto.
            self.store
                .room_events_in_range(
                    room_id,
                    upto.saturating_add(1),
                    Some(start + 1),
                    Direction::Backwards,
                    MAX_SCANNED + 1,
                )
                .await?
        };
        if newest.is_empty() {
            remember(&out, previous_state);
            return Ok(out);
        }

        let (ruleset, push_ctx, power_levels) = self
            .push_rule_context_with_power_event(room_id, user)
            .await?;
        let room_state = UnreadRoomState::new(&ruleset, &push_ctx, power_levels);
        // A fresh scan uses the current room context even for earlier messages.
        // Complete the same bounded window behind the delta if a change can
        // affect an enabled rule.
        if let Some(previous) = previous_state
            && previous.requires_rescan(&room_state, &ruleset)
        {
            out = UnreadCounts::default();
            if newest.len() < MAX_SCANNED {
                let older = self
                    .store
                    .room_events_in_range(
                        room_id,
                        start + 1,
                        Some(floor + 1),
                        Direction::Backwards,
                        MAX_SCANNED - newest.len(),
                    )
                    .await?;
                newest.extend(older);
            }
        }

        // Without a room-wide receipt the first page starts at the
        // latest membership event. A profile edit moves that position,
        // but leaves the user's unread threads intact. Only fetch older
        // events when this page reached such an edit and still has room.
        let inspect_from = if unthreaded.is_some() {
            0
        } else {
            newest.len()
        };
        if unthreaded.is_none()
            && newest.len() < MAX_SCANNED
            && let Some(first) = newest.last()
            && Some(first.stream_ordering) == member_since
            && joins(first, user)
            && !(self.continued_memberships(&[first], user).await?).is_empty()
        {
            let older = self
                .store
                .room_events_in_range(
                    room_id,
                    first.stream_ordering,
                    Some(1),
                    Direction::Backwards,
                    MAX_SCANNED - inspect_from,
                )
                .await?;
            newest.extend(older);
        }
        // A room-wide receipt may predate a rejoin. The extra page
        // above may also span several profile edits and a real join.
        // Discard all earlier counts and never evaluate hidden replies.
        let own: Vec<&StoredEvent> = (newest.iter().take(MAX_SCANNED).skip(inspect_from))
            .filter(|ev| joins(ev, user))
            .collect();
        let continued = self.continued_memberships(&own, user).await?;
        let begins = |ev: &StoredEvent| joins(ev, user) && !continued.contains(ev.event_id());
        let hidden = (newest.iter().take(MAX_SCANNED).skip(inspect_from)).position(begins);
        if let Some(at) = hidden {
            out = UnreadCounts::default();
            newest.truncate(inspect_from + at);
        }
        let window = unread_window(newest, &mut out);
        let mut own_reads = None;
        for ev in &window {
            // A redacted message cannot notify. Its sender still read the
            // original timeline by replying, even if a moderator removed it.
            if ev.redacted && ev.pdu.sender() != user {
                continue;
            }
            if ev.pdu.sender() == user {
                if out.total.notification_count == 0 {
                    continue;
                }
                // Sending an event moves the user's read position to it ("Marking notifications
                // as read": "either by using the API or by sending an event"): what came before
                // it in its thread, or in the main timeline, no longer counts. Only the counts
                // change; no receipt is stored or sent, as clients send none for their own
                // events either.
                let reads = match &own_reads {
                    Some(reads) => reads,
                    None => own_reads.insert(self.read_by_sending(user, &window).await?),
                };
                let Some(thread_root) = reads.get(ev.event_id()) else {
                    continue;
                };
                let cleared = match thread_root {
                    None => std::mem::take(&mut out.main),
                    Some(root) => out.threads.remove(root).unwrap_or_default(),
                };
                out.total.notification_count = out
                    .total
                    .notification_count
                    .saturating_sub(cleared.notification_count);
                out.total.highlight_count = out
                    .total
                    .highlight_count
                    .saturating_sub(cleared.highlight_count);
                continue;
            }
            // Sync still shows state changes from ignored senders. Match the
            // push worker and suppress their notifications for all event types.
            if ignored.users.contains(ev.pdu.sender()) {
                continue;
            }
            let thread_root = ev.read_thread_root();
            let pos = ev.stream_ordering;
            let read = unthreaded.is_some_and(|u| pos <= u)
                || match &thread_root {
                    None => main.is_some_and(|m| pos <= m),
                    Some(root) => threads.get(root.as_str()).is_some_and(|t| pos <= *t),
                };
            if read {
                continue;
            }
            let Ok(raw) = serde_json::value::to_raw_value(&ev.pdu.to_client_json()) else {
                continue;
            };
            let raw: Raw<Value> = Raw::from_json(raw);
            let actions = actions_of(&ruleset, &raw, &push_ctx).await;
            let Some(highlight) = notification_highlight(actions) else {
                continue;
            };
            let add = |c: &mut Counts| {
                c.notification_count += 1;
                if highlight {
                    c.highlight_count += 1;
                }
            };
            add(&mut out.total);
            match thread_root {
                None => add(&mut out.main),
                Some(root) => add(out.threads.entry(root).or_default()),
            }
        }
        remember(&out, Some(room_state));
        Ok(out)
    }
}

/// Who may notify the whole room (`@room`). A room without power levels has the spec's: its
/// creator 100, everybody else 0, and 50 to notify the room.
fn push_power_levels(
    state: &power::StatePdus,
    rules: &RoomVersionRules,
) -> Option<PushConditionPowerLevelsCtx> {
    let creators = power::creators(state, rules);
    let content = match state.get(&(StateEventType::RoomPowerLevels, String::new())) {
        Some(pl) => serde_json::from_str(pl.content().get()).ok()?,
        None => {
            let mut content = RoomPowerLevelsEventContent::new(&rules.authorization);
            for creator in &creators {
                content.users.insert(creator.clone(), power::int(100));
            }
            content
        }
    };
    Some(PushConditionPowerLevelsCtx::new(
        content.users,
        content.users_default,
        content.notifications,
        RoomPowerLevelsRules::new(&rules.authorization, creators),
    ))
}

impl Services {
    /// The user's push ruleset and the room context push conditions are evaluated against.
    pub async fn push_rule_context(
        &self,
        room_id: &RoomId,
        user: &UserId,
    ) -> Result<(ruma::push::Ruleset, PushConditionRoomCtx)> {
        let (ruleset, ctx, _) = self
            .push_rule_context_with_power_event(room_id, user)
            .await?;
        Ok((ruleset, ctx))
    }

    async fn push_rule_context_with_power_event(
        &self,
        room_id: &RoomId,
        user: &UserId,
    ) -> Result<(
        ruma::push::Ruleset,
        PushConditionRoomCtx,
        Option<OwnedEventId>,
    )> {
        // Only the create event, the power levels and the user's own membership matter, so
        // the full room state is not loaded.
        let info = self
            .store
            .get_room(room_id)
            .await?
            .ok_or_else(|| crate::Error::not_found("This room is not known to this server."))?;
        let rules = asaroton_core::room_version::rules(&info.room_version)?;
        let keys = [
            (StateEventType::RoomCreate, String::new()),
            (StateEventType::RoomPowerLevels, String::new()),
            (StateEventType::RoomMember, user.to_string()),
        ];
        let mut state = power::StatePdus::new();
        for se in self.store.current_state_pdus_for(room_id, &keys).await? {
            if let Some((ty, key)) = se.pdu.state_tuple() {
                state.insert((ty, key.to_owned()), se.pdu.clone());
            }
        }
        let joined = self.store.joined_member_count(room_id).await?;
        let display_name = state
            .get(&(StateEventType::RoomMember, user.to_string()))
            .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
            .and_then(|c| {
                c.get("displayname")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| user.localpart().to_owned());
        let (store, subscriber, subscriber_room) =
            (self.store.clone(), user.to_owned(), room_id.to_owned());
        let mut push_ctx = PushConditionRoomCtx::new(
            room_id.to_owned(),
            ruma::UInt::try_from(joined.max(0)).unwrap_or(ruma::UInt::MAX),
            user.to_owned(),
            display_name,
        )
        .with_has_thread_subscription_fn(move |root: &ruma::EventId| {
            let (store, user, room, root) = (
                store.clone(),
                subscriber.clone(),
                subscriber_room.clone(),
                root.to_owned(),
            );
            Box::pin(async move {
                store
                    .get_thread_subscription(&user, &room, &root)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|s| s.subscribed)
            })
        });
        let power_levels = state.get(&(StateEventType::RoomPowerLevels, String::new()));
        push_ctx.power_levels = push_power_levels(&state, &rules);
        let ruleset = self.push_rules(user).await?;
        Ok((
            ruleset,
            push_ctx,
            power_levels.map(|pl| pl.event_id().to_owned()),
        ))
    }

    /// Evaluate the user's push rules for one event: `None` when it does not notify,
    /// otherwise the tweaks its actions set, for the push gateway (`devices[].tweaks`):
    /// `highlight` always, as a boolean, and `sound` and any other tweak as the rule set it
    /// (MSC4075's call invitations ring with `sound: ring`).
    pub async fn push_tweaks_for(
        &self,
        ruleset: &ruma::push::Ruleset,
        push_ctx: &PushConditionRoomCtx,
        ev: &asaroton_store::StoredEvent,
    ) -> Option<serde_json::Map<String, Value>> {
        let raw = serde_json::value::to_raw_value(&ev.pdu.to_client_json()).ok()?;
        let raw: Raw<Value> = Raw::from_json(raw);
        let actions = actions_of(ruleset, &raw, push_ctx).await;
        let highlight = notification_highlight(actions)?;
        let mut tweaks = serde_json::Map::new();
        tweaks.insert("highlight".to_owned(), Value::Bool(highlight));
        for action in actions {
            let Action::SetTweak(tweak) = action else {
                continue;
            };
            if matches!(tweak, Tweak::Highlight(_)) {
                continue;
            }
            // A tweak serialises as `{"set_tweak": NAME, "value": VALUE}`.
            let Ok(Value::Object(t)) = serde_json::to_value(tweak) else {
                continue;
            };
            let Some(name) = t.get("set_tweak").and_then(Value::as_str) else {
                continue;
            };
            let value = t.get("value").cloned().unwrap_or(Value::Bool(true));
            tweaks.insert(name.to_owned(), value);
        }
        Some(tweaks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_power_levels_the_creator_may_notify_the_room() {
        use asaroton_core::{SigningKey, builder::PduBuilder, room_version::rules};
        use ruma::{RoomVersionId, power_levels::NotificationPowerLevelsKey, server_name, user_id};

        let (kiln, ada) = (user_id!("@kiln:example.org"), user_id!("@ada:example.org"));
        for version in [RoomVersionId::V6, RoomVersionId::V11, RoomVersionId::V12] {
            let rules = rules(&version).unwrap();
            let mut create = PduBuilder::new(kiln.to_owned(), TimelineEventType::RoomCreate)
                .state_key("")
                .content(&serde_json::json!({"room_version": version, "creator": kiln}))
                .unwrap();
            if version != RoomVersionId::V12 {
                create = create.room_id(ruma::owned_room_id!("!room:example.org"));
            }
            let create = create
                .build(
                    &rules,
                    &SigningKey::generate("t").unwrap(),
                    server_name!("example.org"),
                )
                .unwrap();
            let state =
                power::StatePdus::from([((StateEventType::RoomCreate, String::new()), create)]);
            let levels = push_power_levels(&state, &rules).unwrap();
            let may = |user| {
                levels.has_sender_notification_permission(user, &NotificationPowerLevelsKey::Room)
            };
            assert!(may(kiln) && !may(ada), "{version}");
        }
    }

    #[test]
    fn only_notifications_use_the_last_highlight_tweak() {
        use ruma::push::SoundTweakValue;

        let on = Action::SetTweak(Tweak::Highlight(HighlightTweakValue::Yes));
        let off = Action::SetTweak(Tweak::Highlight(HighlightTweakValue::No));
        let sound = Action::SetTweak(Tweak::Sound(SoundTweakValue::Default));
        assert_eq!(notification_highlight(std::slice::from_ref(&on)), None);
        assert_eq!(notification_highlight(&[Action::Notify]), Some(false));
        assert_eq!(
            notification_highlight(&[Action::Notify, on.clone(), off.clone(), sound]),
            Some(false)
        );
        assert_eq!(
            notification_highlight(&[off, on, Action::Notify]),
            Some(true)
        );
    }

    #[tokio::test]
    async fn an_invitation_counts_as_the_push_rules_say() {
        let user = ruma::user_id!("@ada:example.org");
        let invitation = Membership {
            room_id: ruma::owned_room_id!("!room:example.org"),
            user_id: user.to_owned(),
            membership: MembershipState::Invite,
            event_id: ruma::owned_event_id!("$invite"),
            sender: ruma::owned_user_id!("@bob:example.org"),
            display_name: None,
            avatar_url: None,
            stream_ordering: 1,
            forgotten: false,
        };
        let rules = ruma::push::Ruleset::server_default(user);
        assert!(notifies_of_invitation(&rules, &invitation).await);
        for (rule, enabled) in [(".m.rule.invite_for_me", false), (".m.rule.master", true)] {
            let mut rules = rules.clone();
            rules
                .set_enabled(ruma::push::RuleKind::Override, rule, enabled)
                .unwrap();
            assert!(!notifies_of_invitation(&rules, &invitation).await, "{rule}");
        }
    }

    #[test]
    fn redaction_invalidates_only_one_room() {
        let cache = UnreadCache::default();
        let room = ruma::room_id!("!room:example.org");
        let other = ruma::room_id!("!other:example.org");
        let previous = cache.generation(room);
        let unaffected = cache.generation(other);
        cache.invalidate(room);
        let current = cache.generation(room);
        assert!(!Arc::ptr_eq(&previous, &current));
        assert!(Arc::ptr_eq(&current, &cache.generation(room)));
        assert!(Arc::ptr_eq(&unaffected, &cache.generation(other)));
    }

    #[test]
    fn scoped_receipts_never_move_the_room_floor() {
        let mut marks = ReadMarks::default();
        marks.add(Some("main"), 21);
        assert_eq!(marks.floor(Some(10)), 9);
        marks.add(Some("$thread"), 30);
        assert_eq!(marks.floor(Some(10)), 9);
        assert_eq!(marks.floor(None), 0);

        marks.add(None, 15);
        assert_eq!(marks.floor(Some(10)), 15);
        marks.add(None, 40);
        marks.add(None, 35);
        assert_eq!(marks.floor(None), 40);
    }

    #[test]
    fn newest_window_preserves_cached_counts_only_without_a_gap() {
        let mut counts = UnreadCounts::default();
        counts.total.notification_count = 1;
        let contiguous = (1..=MAX_SCANNED).rev().collect();
        let events = unread_window(contiguous, &mut counts);
        assert!(events.into_iter().eq(1..=MAX_SCANNED));
        assert_eq!(counts.total.notification_count, 1);

        let overflow = (1..=MAX_SCANNED + 1).rev().collect();
        let events = unread_window(overflow, &mut counts);
        assert!(events.into_iter().eq(2..=MAX_SCANNED + 1));
        assert_eq!(counts.total.notification_count, 0);
    }
}
