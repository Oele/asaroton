//! Classic `/sync` (v3).
//!
//! The sync token is a tuple of stream positions. An incremental sync reports everything that
//! moved past the token's positions; a long poll subscribes to the notifier *before* reading
//! so no change can slip between read and wait. The API layer renders the result as JSON.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use asaroton_core::canonical;
use asaroton_store::{CurrentStateEntry, Direction, Membership, StateGroupId, StoredEvent};
use ruma::{
    DeviceId, OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::{StateEventType, room::member::MembershipState},
    presence::PresenceState,
};
use serde_json::{Value, json};

use crate::{
    Error, Notification, Result, Services, glob_match,
    presence::presence_event,
    push::UnreadRules,
    rooms::timeline::{membership_of, sent_by_ignored},
};
use members_given::KnownMembers;
use newest_events::NewestEvents;

pub(crate) mod members_given;
mod newest_events;

/// The most to-device messages one classic sync answer carries.
const TO_DEVICE_PER_ANSWER: usize = 100;

/// How many changes of a user's own name or picture in one room a sync looks back through. A
/// room with more of them since the token is sent whole, like one just joined.
const MOST_JOINS_BACK: usize = 50;

/// Positions across all streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncToken {
    pub events: i64,
    pub account_data: i64,
    pub receipts: i64,
    pub typing: i64,
    pub to_device: i64,
    pub device_lists: i64,
    pub presence: i64,
    pub thread_subscriptions: i64,
    /// Profile updates (MSC4429).
    pub profile: i64,
}

impl SyncToken {
    pub fn parse(s: &str) -> Option<Self> {
        // A sliding sync `pos` starts with a sync token (`<token>~<nonce>~<n>`).
        let s = s.split('~').next()?;
        let rest = s.strip_prefix('s')?;
        // Tokens have at most nine parts (eight before profile updates were added); longer
        // ones come from another implementation (Synapse's have ten) and must not be read
        // positionally.
        if rest.split('_').count() > 9 {
            return None;
        }
        let mut it = rest.split('_').map(|p| p.parse::<i64>().ok());
        let events = it.next()??;
        let mut next = || it.next().flatten().unwrap_or(0);
        Some(Self {
            events,
            account_data: next(),
            receipts: next(),
            typing: next(),
            to_device: next(),
            device_lists: next(),
            presence: next(),
            thread_subscriptions: next(),
            profile: next(),
        })
    }
}

/// The position in the device lists of who has to look at those of everybody again.
const EVERY_DEVICE_LIST: i64 = -1;

impl SyncToken {
    /// A token issued by Synapse (`s<events>_<presence>_<typing>_<receipt>_<account_data>_...`,
    /// ten parts or more) mapped onto ours after a migration. One that begins with
    /// `m<events>~` is of several writers, who all were that far. The event position is shared
    /// because the stream orderings were imported unchanged; the other streams start over so
    /// pending to-device messages, account data and receipts are delivered, while typing
    /// continues from now. Whose devices changed on Synapse since then is not known here, so
    /// that everybody's lists count as changed, once.
    #[must_use]
    pub fn from_synapse(s: &str, now: &SyncToken) -> Option<Self> {
        let rest = s.strip_prefix(['s', 'm'])?;
        if rest.split('_').count() <= 9 {
            return None;
        }
        let events = rest.split(['_', '~']).next()?.parse::<i64>().ok()?;
        Some(Self {
            events: events.min(now.events),
            account_data: 0,
            receipts: 0,
            typing: now.typing,
            to_device: 0,
            device_lists: EVERY_DEVICE_LIST,
            presence: 0,
            thread_subscriptions: 0,
            profile: now.profile,
        })
    }
}

/// How far a device has the messages sent to it, going by the position it gives. One ahead of this
/// server is from before its database was put back or moved, and says nothing about the messages
/// that wait here.
pub(crate) fn delivered_up_to(since: i64, now: i64) -> i64 {
    if since <= now { since } else { 0 }
}

impl std::fmt::Display for SyncToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "s{}_{}_{}_{}_{}_{}_{}_{}_{}",
            self.events,
            self.account_data,
            self.receipts,
            self.typing,
            self.to_device,
            self.device_lists,
            self.presence,
            self.thread_subscriptions,
            self.profile
        )
    }
}

/// One of the event filters in a sync filter (the spec's `EventFilter` and `RoomEventFilter`).
/// The default lets everything through. Its `limit` counts for the timeline alone (see
/// [`SyncFilter::timeline_limit`]): what a limit kept out of the other parts would never come.
#[derive(Clone, Debug, Default, Hash)]
pub struct EventFilter {
    pub types: Option<Vec<String>>,
    pub not_types: Vec<String>,
    pub senders: Option<Vec<OwnedUserId>>,
    pub not_senders: Vec<OwnedUserId>,
    pub rooms: Option<Vec<OwnedRoomId>>,
    pub not_rooms: Vec<OwnedRoomId>,
    /// Only events that have (`true`) or do not have (`false`) a `url` in their content.
    pub contains_url: Option<bool>,
}

impl EventFilter {
    pub fn allows(&self, ev: &StoredEvent) -> bool {
        self.room_allowed(ev.pdu.room_id())
            && self.type_allowed(&ev.pdu.event_type().to_string())
            && self.sender_allowed(ev.pdu.sender())
            && self.contains_url.is_none_or(|wanted| {
                let content = serde_json::from_str::<Value>(ev.pdu.content().get());
                content.is_ok_and(|c| c.get("url").is_some()) == wanted
            })
    }

    /// Whether account data gets through, which has no sender.
    fn allows_data(&self, ty: &str, content: &Value) -> bool {
        self.type_allowed(ty)
            && self
                .contains_url
                .is_none_or(|wanted| content.get("url").is_some() == wanted)
    }

    pub fn type_allowed(&self, ty: &str) -> bool {
        self.types
            .as_ref()
            .is_none_or(|types| types.iter().any(|p| glob_match(p, ty)))
            && !self.not_types.iter().any(|p| glob_match(p, ty))
    }

    fn lets_all_through(&self) -> bool {
        self.types.is_none()
            && self.not_types.is_empty()
            && self.senders.is_none()
            && self.not_senders.is_empty()
            && self.rooms.is_none()
            && self.not_rooms.is_empty()
            && self.contains_url.is_none()
    }

    fn sender_allowed(&self, sender: &UserId) -> bool {
        self.senders
            .as_ref()
            .is_none_or(|senders| senders.iter().any(|s| s == sender))
            && !self.not_senders.iter().any(|s| s == sender)
    }

    fn room_allowed(&self, room_id: &RoomId) -> bool {
        self.rooms
            .as_ref()
            .is_none_or(|rooms| rooms.iter().any(|r| r == room_id))
            && !self.not_rooms.iter().any(|r| r == room_id)
    }
}

/// The subset of a sync filter the server applies.
#[derive(Clone, Debug, Hash)]
pub struct SyncFilter {
    pub timeline_limit: usize,
    pub timeline: EventFilter,
    pub state: EventFilter,
    /// Receipts and typing: `senders` are the users they are about.
    pub ephemeral: EventFilter,
    pub room_account_data: EventFilter,
    /// Account data that is not about a room.
    pub account_data: EventFilter,
    pub presence: EventFilter,
    pub lazy_load_members: bool,
    pub include_redundant_members: bool,
    pub include_leave: bool,
    pub unread_thread_notifications: bool,
    pub rooms: Option<Vec<OwnedRoomId>>,
    pub not_rooms: Vec<OwnedRoomId>,
    /// Profile fields whose updates the client wants (MSC4429); none by default.
    pub profile_fields: Vec<String>,
}

impl Default for SyncFilter {
    fn default() -> Self {
        Self {
            timeline_limit: 10,
            timeline: EventFilter::default(),
            state: EventFilter::default(),
            ephemeral: EventFilter::default(),
            room_account_data: EventFilter::default(),
            account_data: EventFilter::default(),
            presence: EventFilter::default(),
            lazy_load_members: false,
            include_redundant_members: false,
            include_leave: false,
            unread_thread_notifications: false,
            rooms: None,
            not_rooms: Vec::new(),
            profile_fields: Vec::new(),
        }
    }
}

impl SyncFilter {
    /// Whether the client asks for members, and only for those it needs.
    fn lazy_members(&self) -> bool {
        self.lazy_load_members && self.state.type_allowed("m.room.member")
    }

    /// Whether the client may be shown nothing of a new event.
    fn hides_events(&self) -> bool {
        self.timeline_limit == 0 || !self.timeline.lets_all_through()
    }

    fn room_allowed(&self, room_id: &RoomId) -> bool {
        if let Some(rooms) = &self.rooms
            && !rooms.iter().any(|r| r == room_id)
        {
            return false;
        }
        !self.not_rooms.iter().any(|r| r == room_id)
    }
}

/// What the caller asked for.
#[derive(Clone, Debug)]
pub struct SyncRequest {
    pub user_id: OwnedUserId,
    pub device_id: Option<OwnedDeviceId>,
    pub since: Option<SyncToken>,
    pub timeout: Duration,
    pub full_state: bool,
    pub filter: SyncFilter,
    pub set_presence: PresenceState,
    /// Request `state_after`, the room state following the last timeline event.
    pub use_state_after: bool,
}

/// At most this many sticky events per room in one sync. With at most 50 per sender a room
/// rarely comes near it; MSC4354 recommends 100 per response but allows spreading them over
/// several, which a stateless /sync could only do by holding back its token.
const STICKY_PER_SYNC: usize = 500;
/// Sticky events with less time left than this are not handed out.
const STICKY_MARGIN_MS: i64 = 1000;

/// A room timeline/state delta.
#[derive(Debug, Default)]
pub struct RoomSync {
    pub state: Vec<StoredEvent>,
    /// `state_after` (MSC4222 / v1.16) when requested: state changes up to the end of the
    /// timeline, including those the timeline carries.
    pub state_after: Option<Vec<StoredEvent>>,
    pub timeline: Vec<StoredEvent>,
    /// Unexpired sticky events (MSC4354) that the timeline does not carry, oldest first.
    pub sticky: Vec<StoredEvent>,
    pub limited: bool,
    pub prev_batch: Option<String>,
    pub account_data: Vec<Value>,
    pub ephemeral: Vec<Value>,
    pub joined_count: u64,
    pub invited_count: u64,
    pub heroes: Vec<OwnedUserId>,
    /// `event_id -> transaction_id` for events this device sent.
    pub txn_ids: HashMap<OwnedEventId, String>,
    /// `event_id -> delay_id` for the user's events that were sent from a delayed event.
    pub delay_ids: HashMap<OwnedEventId, String>,
    pub unread_notifications: u64,
    pub unread_highlights: u64,
    /// Per-thread counts, only when the filter asks for `unread_thread_notifications`.
    pub unread_threads: std::collections::BTreeMap<OwnedEventId, (u64, u64)>,
}

/// What decides which member events a client that loads members lazily is still to get.
struct LazyMembers<'a> {
    room_id: &'a RoomId,
    /// The members as of before this position count.
    start: i64,
    /// The position of the answer.
    upper: i64,
    /// The timeline, when the client takes state from it.
    shown: &'a [StoredEvent],
    /// What the client has.
    known: &'a KnownMembers,
}

/// Whose member event this is; `None` for any other event.
fn member_of(ev: &StoredEvent) -> Option<&str> {
    ev.pdu
        .state_key()
        .filter(|_| ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomMember)
}

/// The computed sync response, in domain terms; the API layer renders it.
#[derive(Debug, Default)]
pub struct SyncResult {
    pub next_batch: SyncToken,
    pub join: BTreeMap<OwnedRoomId, RoomSync>,
    pub leave: BTreeMap<OwnedRoomId, RoomSync>,
    /// Stripped state per invited room.
    pub invite: BTreeMap<OwnedRoomId, Vec<Value>>,
    /// Stripped state per room the user has knocked on.
    pub knock: BTreeMap<OwnedRoomId, Vec<Value>>,
    pub account_data: Vec<Value>,
    pub presence: Vec<Value>,
    pub to_device: Vec<Value>,
    pub device_lists_changed: Vec<OwnedUserId>,
    pub device_lists_left: Vec<OwnedUserId>,
    pub one_time_key_counts: BTreeMap<String, u64>,
    pub unused_fallback_key_types: Vec<String>,
    /// Profile updates per user (MSC4429): the fields that changed or that the client may not
    /// know yet, with `null` for one that is not set; `None` for a user whose profile the
    /// client can stop tracking.
    pub profile_updates: BTreeMap<OwnedUserId, Option<BTreeMap<String, Value>>>,
}

impl SyncResult {
    fn is_empty(&self) -> bool {
        self.join.is_empty()
            && self.leave.is_empty()
            && self.invite.is_empty()
            && self.knock.is_empty()
            && self.account_data.is_empty()
            && self.presence.is_empty()
            && self.to_device.is_empty()
            && self.device_lists_changed.is_empty()
            && self.profile_updates.is_empty()
    }
}

/// More local users than this are not given again to a session that goes on from a token: it
/// takes a query for each, for every session after a restart. Such a client asks for what it
/// misses, as before.
const MOST_PROFILES_AGAIN: usize = 500;

/// How many sessions are remembered as told.
const MOST_TOLD: std::num::NonZeroUsize = std::num::NonZeroUsize::new(20_000).unwrap();

/// The sessions that were given all profile fields they ask for since this process started. The
/// longest quiet ones are forgotten first, and are given them once more.
///
/// The fields themselves are not part of it: a client that widens its filter gets updates of
/// the new field from then on and not the old ones (Complement's MSC4429 tests).
#[derive(Debug)]
pub(crate) struct ProfilesTold(std::sync::Mutex<lru::LruCache<(OwnedUserId, OwnedDeviceId), ()>>);

impl ProfilesTold {
    /// Whether this session has yet to be told; from now on it has been.
    fn is_news(&self, user: &UserId, device: &DeviceId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .put((user.to_owned(), device.to_owned()), ())
            .is_none()
    }
}

impl Default for ProfilesTold {
    fn default() -> Self {
        Self(std::sync::Mutex::new(lru::LruCache::new(MOST_TOLD)))
    }
}

/// One field of a profile, the name and picture included.
fn profile_value(profile: &asaroton_store::User, field: &str) -> Option<Value> {
    match field {
        "displayname" => profile.display_name.clone().map(Value::String),
        "avatar_url" => profile.avatar_url.clone().map(Value::String),
        other => profile.profile_fields.get(other).cloned(),
    }
}

/// Each asked field with its value, `null` when it is not set.
fn asked_fields(profile: &asaroton_store::User, fields: &[String]) -> BTreeMap<String, Value> {
    fields
        .iter()
        .map(|f| (f.clone(), profile_value(profile, f).unwrap_or(Value::Null)))
        .collect()
}

impl Services {
    /// Run a sync, long-polling up to `timeout` for an incremental sync with nothing new.
    pub async fn sync(&self, req: SyncRequest) -> Result<SyncResult> {
        let began = std::time::Instant::now();
        let answer = self.answer_sync(&req).await;
        // What each classic sync came to, as for sliding sync: a client that asks again and
        // again (on errors, or on answers it finds wanting) shows up here (tracker #159).
        let device = req.device_id.as_ref().map_or("-", |d| d.as_str());
        let waited_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
        match &answer {
            Ok(result) => tracing::debug!(
                user = %req.user_id,
                device = %device,
                initial = req.since.is_none(),
                waited_ms,
                empty = result.is_empty(),
                "sync answered"
            ),
            Err(e) => tracing::debug!(
                user = %req.user_id,
                device = %device,
                initial = req.since.is_none(),
                waited_ms,
                errcode = %e.to_error_json()["errcode"].as_str().unwrap_or("M_UNKNOWN"),
                error = %e,
                "sync failed"
            ),
        }
        answer
    }

    async fn answer_sync(&self, req: &SyncRequest) -> Result<SyncResult> {
        // Syncing marks the user active with the requested presence.
        // `offline` on a sync means "do not affect my presence" (a background sync).
        if req.set_presence != PresenceState::Offline {
            self.set_presence(
                &req.user_id,
                req.device_id.as_deref(),
                req.set_presence.clone(),
                None,
            )
            .await;
            // Only a sync that affects presence counts as activity: a user who keeps their
            // presence to themselves (offline) must not show as "last active just now".
            self.presence.touch(&req.user_id);
        }

        if req.since.is_none() {
            let rooms = &self.rooms_in_the_making;
            rooms.written(&self.notifier, &req.user_id).await;
        }
        let mut rx = self.notifier.subscribe();
        let mut result = self.compute_sync(req).await?;
        if req.since.is_some() && result.is_empty() && !req.timeout.is_zero() {
            let user_id = req.user_id.clone();
            let rooms: Vec<OwnedRoomId> = self
                .memberships_for_sync(&user_id, req.since)
                .await?
                .into_iter()
                .map(|m| m.room_id)
                .collect();
            let deadline = tokio::time::Instant::now() + req.timeout;
            // A sync can still be woken by more than concerns it, such as the membership event
            // of a room that `createRoom` is still writing, which wakes the creator's sync
            // before there is anything to show. When there turns out to be nothing to tell, it
            // goes back to waiting; an empty answer long before the timeout only makes the
            // client ask again.
            for _ in 0..20 {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                // Presence and device lists are reported only of the user and of those
                // sharing a joined room; anybody else's woke every waiting sync on a busy
                // server, up to the 20 wake-ups and an early empty answer (tracker #133).
                let news = self.wait_for_news(&mut rx, remaining, &user_id, |n| match n {
                    Notification::RoomEvent { room_id, .. }
                    | Notification::RoomEphemeral { room_id } => rooms.contains(room_id),
                    Notification::User { user_id: u } => *u == user_id,
                    Notification::DeviceLists(_) | Notification::Presence(_) => true,
                    Notification::Profile { .. } => !req.filter.profile_fields.is_empty(),
                });
                // A server that stops answers with what it has: nothing.
                let woke = tokio::select! {
                    woke = news => woke,
                    () = self.closing.begun() => false,
                };
                if !woke {
                    break;
                }
                result = self.compute_sync(req).await?;
                if !result.is_empty() {
                    break;
                }
            }
        }
        self.tell_whole_profiles(req, &mut result).await?;
        self.members_given.answered(req, &result);
        Ok(result)
    }

    /// Gives a session that goes on from a token all asked profile fields once, with `null`
    /// for those that are not set. A token can come from before the client asked for the
    /// fields, or from an answer that left out the ones not set, and such a client keeps asking
    /// for them one by one (tracker #448). This goes with whatever answer is due and never
    /// makes one: a session that is forgotten here is told again, but its long polls stay long.
    async fn tell_whole_profiles(&self, req: &SyncRequest, out: &mut SyncResult) -> Result<()> {
        let fields = &req.filter.profile_fields;
        let Some(device) = &req.device_id else {
            return Ok(());
        };
        if fields.is_empty() || !self.profiles_told.is_news(&req.user_id, device) {
            return Ok(());
        }
        // A first sync has them already.
        if req.since.is_none() {
            return Ok(());
        }
        let sharing = self.local_users_sharing_with(&req.user_id).await?;
        if sharing.len() > MOST_PROFILES_AGAIN {
            return Ok(());
        }
        for who in sharing {
            if let Some(profile) = self.store.get_user(&who).await? {
                out.profile_updates
                    .insert(who, Some(asked_fields(&profile, fields)));
            }
        }
        Ok(())
    }

    /// The token a client should continue from: ours parsed, or Synapse's mapped (see
    /// [`SyncToken::from_synapse`]); `None` when it is neither.
    pub async fn resolve_since_token(&self, s: &str) -> Result<Option<SyncToken>> {
        if let Some(t) = SyncToken::parse(s) {
            return Ok(Some(t));
        }
        let now = self.current_token().await?;
        Ok(SyncToken::from_synapse(s, &now))
    }

    pub(crate) async fn current_token(&self) -> Result<SyncToken> {
        let p = self.store.stream_positions().await?;
        Ok(SyncToken {
            events: p.events,
            account_data: p.account_data,
            receipts: p.receipts,
            typing: self.typing.position(),
            to_device: p.to_device,
            device_lists: p.device_lists,
            presence: self.presence.position(),
            thread_subscriptions: p.thread_subscriptions,
            profile: p.profile_updates,
        })
    }

    async fn compute_sync(&self, req: &SyncRequest) -> Result<SyncResult> {
        let mut now = self.current_token().await?;
        let since = req.since;
        if let Some(s) = since
            && s.events > now.events
        {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::UnknownPos,
                http::StatusCode::BAD_REQUEST,
                "Unknown sync token.",
            ));
        }
        let user = &req.user_id;
        let filter = &req.filter;

        let mut all_memberships = self.store.memberships_for_user(user).await?;
        self.add_gone_rooms(user, since, &mut all_memberships)
            .await?;
        // A room that `createRoom` is still writing is not shown yet: asked after the
        // memberships were read, as `rooms::making` explains. This answer then also stops
        // short of the room's first event, so that the next one finds the room joined inside
        // its window and sends it in full. Until the room is done, which takes a moment, the
        // events of other rooms that came after wait with it.
        for unfinished in self.rooms_in_the_making.under_way(user) {
            let before = all_memberships.len();
            all_memberships.retain(|m| m.room_id != unfinished.room_id);
            if all_memberships.len() < before
                && let Some(first) = unfinished.first_event
            {
                now.events = now.events.min(first - 1).max(since.map_or(0, |s| s.events));
            }
        }
        let mut out = SyncResult {
            next_batch: now,
            ..Default::default()
        };
        // Every joined room and the membership changes in them since the token: device lists
        // and presence both need these, so they are read once.
        let all_my_rooms: Vec<OwnedRoomId> = all_memberships
            .iter()
            .filter(|m| m.membership == MembershipState::Join)
            .map(|m| m.room_id.clone())
            .collect();
        let changed_in_my_rooms: Vec<Membership> = match since {
            Some(s) => {
                self.store
                    .memberships_changed_in_rooms(&all_my_rooms, s.events)
                    .await?
            }
            None => Vec::new(),
        };
        // Virtual readers do not start sharing device lists or presence with channel speakers.
        self.add_announcement_memberships(user, &mut all_memberships)
            .await?;
        // Forgotten rooms are hidden, except that a leave inside the window is still reported.
        // Invites are hidden while the user refuses all invites, but for the server's own.
        let invites_blocked = self.invites_blocked(user).await?;
        let memberships: Vec<Membership> = all_memberships
            .into_iter()
            .filter(|m| !m.forgotten || since.is_some_and(|s| m.stream_ordering > s.events))
            .filter(|m| filter.room_allowed(&m.room_id))
            .filter(|m| {
                !(invites_blocked
                    && m.membership == MembershipState::Invite
                    && !self.speaks_for_the_server(&m.sender))
            })
            .collect();
        // A membership that changed after this answer's position belongs to the next answer,
        // whose window it lies in: someone invited or joined in the moment between the
        // position being read and the memberships, or, when the answer stops short of a room
        // that is still being created, after the point where it stops. Reported here as
        // well, it would come twice. So an invitation, a knock or a new join above the
        // position is left out of this answer altogether. A join that only replaces a join
        // (a changed name or picture) is another matter: the room was the user's before, and
        // what happened in it up to the position has to come now. That room stays, as it was
        // before the change. And so does a leave: the room's last events before it have to
        // come with it, now or never. The rooms left to the next answer are in `next_time`.
        let mut next_time: HashSet<OwnedRoomId> = HashSet::new();
        let mut kept = Vec::with_capacity(memberships.len());
        for m in memberships {
            if m.stream_ordering > now.events {
                match m.membership {
                    MembershipState::Invite | MembershipState::Knock => {
                        next_time.insert(m.room_id);
                        continue;
                    }
                    MembershipState::Join
                        if !self.joined_at(&m.room_id, user, now.events).await? =>
                    {
                        next_time.insert(m.room_id);
                        continue;
                    }
                    _ => {}
                }
            }
            kept.push(m);
        }
        let memberships = kept;

        // Group room account data before deciding which rooms have changed.
        // A settings-only delta still needs a real summary and unread counts.
        let ad_since = since.map_or(0, |s| s.account_data);
        let mut room_data: HashMap<OwnedRoomId, Vec<Value>> = HashMap::new();
        // Global account data, including push rules which live in their own table.
        let rules = self.unread_rules(user, now.thread_subscriptions).await?;
        let pr_stream = rules.stream_id;
        let rules_changed = pr_stream > ad_since && pr_stream <= now.account_data;
        if (since.is_none() || rules_changed)
            && req.filter.account_data.type_allowed("m.push_rules")
        {
            out.account_data
                .push(json!({ "type": "m.push_rules", "content": self.push_rules_account_data(user).await? }));
        }
        // Both push rules and the ignore list can change unread counts in idle rooms.
        let mut refresh_all_counts = since.is_some() && rules_changed;
        for ad in self.store.account_data_since(user, ad_since).await? {
            if ad.stream_id > now.account_data || (since.is_none() && ad.is_deleted()) {
                continue;
            }
            // Account data of a room that is left to the next answer waits with it: this
            // answer's position for account data stops short of it. What lies between is
            // sent again next time, which does no harm: account data replaces itself.
            if ad.room_id.as_ref().is_some_and(|r| next_time.contains(r)) {
                out.next_batch.account_data = out
                    .next_batch
                    .account_data
                    .min(ad.stream_id - 1)
                    .max(ad_since);
                continue;
            }
            if since.is_some() && ad.room_id.is_none() && ad.data_type == "m.ignored_user_list" {
                refresh_all_counts = true;
            }
            let part = match &ad.room_id {
                None => &filter.account_data,
                Some(_) => &filter.room_account_data,
            };
            if !part.allows_data(&ad.data_type, &ad.content)
                || ad.room_id.as_ref().is_some_and(|r| !part.room_allowed(r))
            {
                continue;
            }
            let ev = json!({ "type": ad.data_type, "content": ad.content });
            match ad.room_id {
                None => out.account_data.push(ev),
                Some(room_id) => room_data.entry(room_id).or_default().push(ev),
            }
        }

        // A subscription-dependent rule can change counts in an otherwise idle room.
        // Only look up affected rooms when this user's subscription version advanced.
        // If a single page cannot cover the delta, refresh all rather than losing rooms.
        let mut subscription_rooms = HashSet::new();
        if let Some(s) = since
            && !req.full_state
            && !refresh_all_counts
            && rules.subscriptions > s.thread_subscriptions
        {
            let changes = self
                .thread_subscription_changes(
                    user,
                    Some(s.thread_subscriptions),
                    now.thread_subscriptions.checked_add(1),
                    1000,
                    false,
                )
                .await?;
            refresh_all_counts = changes.prev_batch.is_some();
            subscription_rooms.extend(changes.subscribed.into_keys());
            subscription_rooms.extend(changes.unsubscribed.into_keys());
        }

        let ignored = self.ignore_list(user).await?;
        // Skip the activity queries when every joined room needs counts.
        let joined_ids: Vec<OwnedRoomId> = memberships
            .iter()
            .filter(|m| m.membership == MembershipState::Join)
            .map(|m| m.room_id.clone())
            .collect();
        let (active_events, active_receipts): (HashSet<OwnedRoomId>, HashSet<OwnedRoomId>) =
            match since {
                Some(s) if !req.full_state && !refresh_all_counts => (
                    self.store
                        .rooms_with_events_in_range(&joined_ids, s.events, now.events)
                        .await?
                        .into_iter()
                        .collect(),
                    self.store
                        .rooms_with_receipts_since(&joined_ids, s.receipts)
                        .await?
                        .into_iter()
                        .collect(),
                ),
                _ => (HashSet::new(), HashSet::new()),
            };
        let known = self.members_given.known(req);
        let mut newly_joined: Vec<OwnedRoomId> = Vec::new();
        let mut all_room_data = None;
        for m in &memberships {
            let changed_in_window = since.is_none_or(|s| m.stream_ordering > s.events);
            match m.membership {
                MembershipState::Join => {
                    // A changed name or picture is a new join too, in a room the client has.
                    let came_in = match since {
                        Some(s) => {
                            changed_in_window
                                && !self.joined_all_along(m, s.events, now.events).await?
                        }
                        None => false,
                    };
                    let full = req.full_state || since.is_none() || came_in;
                    let mut data = room_data.remove(&m.room_id).unwrap_or_default();
                    if came_in {
                        // With what was set before: while the user was not in the room, no
                        // answer had it.
                        let all = match &mut all_room_data {
                            Some(all) => all,
                            None => all_room_data.insert(
                                self.all_room_data(user, now, &filter.room_account_data)
                                    .await?,
                            ),
                        };
                        data = all.remove(&m.room_id).unwrap_or_default();
                    }
                    let refresh_counts = refresh_all_counts
                        || !data.is_empty()
                        || subscription_rooms.contains(&m.room_id);
                    if came_in {
                        newly_joined.push(m.room_id.clone());
                    }
                    if let Some(s) = since
                        && !full
                        && !refresh_counts
                        && !active_events.contains(&m.room_id)
                        && !active_receipts.contains(&m.room_id)
                        && !self.typing.changed_since(&m.room_id, s.typing)
                        && self
                            .state_came_late(&m.room_id, s.events, now.events)
                            .is_none()
                    {
                        continue;
                    }
                    if let Some(mut room) = self
                        .sync_room(
                            req,
                            &m.room_id,
                            since,
                            now,
                            full,
                            None,
                            came_in,
                            &known,
                            &ignored,
                            rules,
                            refresh_counts,
                        )
                        .await?
                    {
                        room.account_data = data;
                        out.join.insert(m.room_id.clone(), room);
                    }
                }
                MembershipState::Invite
                    if changed_in_window && !ignored.users.contains(&m.sender) =>
                {
                    out.invite.insert(
                        m.room_id.clone(),
                        self.stripped_state(&m.room_id, Some(user)).await?,
                    );
                }
                MembershipState::Knock if changed_in_window => {
                    out.knock.insert(
                        m.room_id.clone(),
                        self.stripped_state(&m.room_id, Some(user)).await?,
                    );
                }
                MembershipState::Leave | MembershipState::Ban
                    if (changed_in_window && since.is_some())
                        || (since.is_none() && filter.include_leave) =>
                {
                    // Joined and left since the token: the client has nothing of the room, so
                    // it is shown like one just joined, up to the leave.
                    let came_and_went = match since {
                        Some(s) => {
                            !self.joined_at(&m.room_id, user, s.events).await?
                                && self.left_as_member(&m.room_id, user).await?
                        }
                        None => false,
                    };
                    if let Some(room) = self
                        .sync_room(
                            req,
                            &m.room_id,
                            since,
                            now,
                            since.is_none() || came_and_went,
                            Some(m),
                            came_and_went,
                            &known,
                            &ignored,
                            rules,
                            false,
                        )
                        .await?
                    {
                        out.leave.insert(m.room_id.clone(), room);
                    }
                }
                _ => {}
            }
        }

        // Presence of users we share rooms with.
        if filter.presence.type_allowed("m.presence") {
            out.presence = self
                .sync_presence(
                    user,
                    since,
                    &all_my_rooms,
                    &newly_joined,
                    &changed_in_my_rooms,
                    filter,
                )
                .await?;
        }

        // To-device messages and device lists (per device).
        if let Some(device_id) = &req.device_id {
            let td_since = since.map_or(0, |s| delivered_up_to(s.to_device, now.to_device));
            if td_since > 0 {
                self.store
                    .delete_to_device_messages_up_to(user, device_id, td_since)
                    .await?;
            }
            let msgs = self
                .store
                .to_device_messages(
                    user,
                    device_id,
                    td_since,
                    now.to_device,
                    TO_DEVICE_PER_ANSWER,
                )
                .await?;
            // More are waiting than one answer carries: the position stops at the last one
            // that is sent. The next sync deletes what lies before its position, and the
            // messages that did not fit must not be among that.
            if msgs.len() >= TO_DEVICE_PER_ANSWER
                && let Some(last) = msgs.last()
            {
                out.next_batch.to_device = last.stream_id;
            }
            out.to_device = msgs
                .into_iter()
                .map(|m| json!({ "type": m.event_type, "sender": m.sender, "content": m.content }))
                .collect();
            out.one_time_key_counts = self.one_time_key_counts(user, device_id).await?;
            out.unused_fallback_key_types =
                self.unused_fallback_key_algorithms(user, device_id).await?;
        }
        if let Some(s) = since {
            let (changed, left) = self
                .device_list_updates(
                    user,
                    s,
                    now,
                    &memberships,
                    &newly_joined,
                    &all_my_rooms,
                    &changed_in_my_rooms,
                )
                .await?;
            out.device_lists_changed = changed;
            out.device_lists_left = left;
        }
        if !req.filter.profile_fields.is_empty() {
            let newcomers = match since {
                Some(s) => {
                    self.local_newcomers(user, s, now, &newly_joined, &changed_in_my_rooms)
                        .await?
                }
                None => HashSet::new(),
            };
            out.profile_updates = self
                .profile_updates(
                    user,
                    since,
                    now,
                    &req.filter.profile_fields,
                    &newcomers,
                    &out.device_lists_left,
                )
                .await?;
        }

        Ok(out)
    }

    /// The user's account data of every room that `wanted` lets through, deleted ones included:
    /// a client may still have those from when the user was in the room before.
    async fn all_room_data(
        &self,
        user: &UserId,
        now: SyncToken,
        wanted: &EventFilter,
    ) -> Result<HashMap<OwnedRoomId, Vec<Value>>> {
        let mut out: HashMap<OwnedRoomId, Vec<Value>> = HashMap::new();
        for ad in self.store.account_data_since(user, 0).await? {
            if let Some(room_id) = ad.room_id
                && ad.stream_id <= now.account_data
                && wanted.allows_data(&ad.data_type, &ad.content)
                && wanted.room_allowed(&room_id)
            {
                let ev = json!({ "type": ad.data_type, "content": ad.content });
                out.entry(room_id).or_default().push(ev);
            }
        }
        Ok(out)
    }

    /// Profile updates for a sync that asked for them (MSC4429): the requested fields of the
    /// local users who share a room with `user`, and of `user` (for their other devices).
    /// Without a token that is every such field, with one the fields that changed since: each
    /// with its current value, or `null` when it is not set. A client that is not told that a
    /// field is not set asks for it again and again (tracker #448). Every field is given of
    /// `newcomers` too, who came into a shared room in the window. A user who stopped sharing
    /// a room in the window is reported as `None`: nothing more will come.
    async fn profile_updates(
        &self,
        user: &UserId,
        since: Option<SyncToken>,
        now: SyncToken,
        fields: &[String],
        newcomers: &HashSet<OwnedUserId>,
        no_longer_shared: &[OwnedUserId],
    ) -> Result<BTreeMap<OwnedUserId, Option<BTreeMap<String, Value>>>> {
        let sharing = self.local_users_sharing_with(user).await?;
        let mut out: BTreeMap<OwnedUserId, Option<BTreeMap<String, Value>>> = BTreeMap::new();
        match since {
            None => {
                for who in sharing {
                    let Some(profile) = self.store.get_user(&who).await? else {
                        continue;
                    };
                    out.insert(who, Some(asked_fields(&profile, fields)));
                }
            }
            Some(s) => {
                for who in newcomers.intersection(&sharing) {
                    if let Some(profile) = self.store.get_user(who).await? {
                        out.insert(who.clone(), Some(asked_fields(&profile, fields)));
                    }
                }
                let changed = self
                    .store
                    .profile_updates_between(s.profile, now.profile, Some(fields))
                    .await?;
                let mut profiles: HashMap<OwnedUserId, Option<asaroton_store::User>> =
                    HashMap::new();
                for (who, field) in changed {
                    if !sharing.contains(&who) {
                        continue;
                    }
                    if !profiles.contains_key(&who) {
                        profiles.insert(who.clone(), self.store.get_user(&who).await?);
                    }
                    let value = profiles
                        .get(&who)
                        .and_then(Option::as_ref)
                        .and_then(|p| profile_value(p, &field))
                        .unwrap_or(Value::Null);
                    if let Some(entry) = out.entry(who).or_insert_with(|| Some(BTreeMap::new())) {
                        entry.insert(field, value);
                    }
                }
                for who in no_longer_shared {
                    if self.is_local(who) && who != user {
                        out.insert(who.clone(), None);
                    }
                }
            }
        }
        Ok(out)
    }

    /// The local users who came into a room of `user` between `s` and `now`, and those in the
    /// rooms `user` joined then. A changed name or picture is a join too, of someone who was
    /// there already: not a newcomer.
    async fn local_newcomers(
        &self,
        user: &UserId,
        s: SyncToken,
        now: SyncToken,
        newly_joined: &[OwnedRoomId],
        changed_in_my_rooms: &[Membership],
    ) -> Result<HashSet<OwnedUserId>> {
        let mut newcomers = HashSet::new();
        for m in changed_in_my_rooms {
            if m.membership == MembershipState::Join
                && m.stream_ordering <= now.events
                && m.user_id != *user
                && self.is_local(&m.user_id)
                && !self.joined_at(&m.room_id, &m.user_id, s.events).await?
            {
                newcomers.insert(m.user_id.clone());
            }
        }
        for room in newly_joined {
            let members = self.store.members(room, Some("join")).await?;
            newcomers.extend(
                members
                    .into_iter()
                    .map(|m| m.user_id)
                    .filter(|u| self.is_local(u)),
            );
        }
        Ok(newcomers)
    }

    /// The local users who share a joined room with `user`, and `user`.
    pub(crate) async fn local_users_sharing_with(
        &self,
        user: &UserId,
    ) -> Result<HashSet<OwnedUserId>> {
        let mut sharing: HashSet<OwnedUserId> = self
            .store
            .sharing_rooms_with_on(&[user.to_owned()], &self.config.server_name, i64::MAX)
            .await?
            .into_iter()
            .collect();
        sharing.insert(user.to_owned());
        Ok(sharing)
    }

    /// One room's delta. `left` is the membership that bounds the timeline of a room the user
    /// is no longer in.
    #[allow(clippy::too_many_arguments)]
    async fn sync_room(
        &self,
        req: &SyncRequest,
        room_id: &RoomId,
        since: Option<SyncToken>,
        now: SyncToken,
        full_state: bool,
        left: Option<&Membership>,
        newly_joined: bool,
        known: &KnownMembers,
        ignored: &IgnoreList,
        rules: UnreadRules,
        refresh_counts: bool,
    ) -> Result<Option<RoomSync>> {
        let user = &req.user_id;
        let filter = &req.filter;
        let limit = filter.timeline_limit.min(1000);
        let leave_at = left.map(|m| m.stream_ordering);
        let mut room = RoomSync::default();

        // Timeline: newest `limit` matching events in (since, upper], oldest first.
        let upper = leave_at.unwrap_or(now.events);
        // A room joined inside this window shows its recent history from the start, and is
        // always marked limited so clients paginate (as the reference implementation does).
        let lower = if newly_joined {
            None
        } else {
            since.map(|s| s.events)
        };
        let keep =
            |ev: &StoredEvent| filter.timeline.allows(ev) && !sent_by_ignored(ev, &ignored.users);
        let mut newest = if lower.is_some() {
            self.newest_events(room_id, lower, upper, limit, keep)
                .await?
        } else {
            let lazy = filter.lazy_members();
            let in_state = |ev: &StoredEvent| {
                leave_at.is_none() && filter.state.allows(ev) && !(lazy && member_of(ev).is_some())
            };
            self.first_events(room_id, upper, limit, keep, in_state)
                .await?
        };
        self.cut_at_gap(room_id, lower, upper, &mut newest).await?;
        let NewestEvents {
            mut events,
            more: limited,
            scanned,
        } = newest;
        events.reverse();
        // History visibility: under `invited` or `joined` a member does not see what was said
        // before they were invited or joined. Done before the timeline's start is taken, so
        // state carried by a hidden event still reaches the client through the state block.
        let mut events = self.filter_history_visible(user, events).await?;
        let timeline_start = events.iter().map(|e| e.stream_ordering).min();
        room.limited = limited || newly_joined;
        if let Some(oldest) = timeline_start {
            // A first view that holds the room's whole history gets the sync position as
            // `prev_batch`, as the reference implementation does: `/members?at=` with it then
            // reads as "the members at the time of this sync" rather than "before the room".
            let token = if lower.is_none() && !room.limited {
                upper
            } else {
                oldest - 1
            };
            room.prev_batch = Some(super::rooms::timeline::StreamToken(token).to_string());
        } else if room.limited {
            // Something is left out and nothing shown: the client pages back from the end.
            room.prev_batch = Some(super::rooms::timeline::StreamToken(upper).to_string());
        }
        // The user's own events: `unsigned.delay_id` for those sent from a delayed event (to
        // every device), otherwise `unsigned.transaction_id` for the device that sent them.
        let own: Vec<OwnedEventId> = events
            .iter()
            .filter(|ev| ev.pdu.sender() == user)
            .map(|ev| ev.pdu.event_id().to_owned())
            .collect();
        room.delay_ids = self.store.delay_ids_for_events(user, &own).await?;
        if let Some(device_id) = &req.device_id {
            let without_delay: Vec<OwnedEventId> = own
                .iter()
                .filter(|id| !room.delay_ids.contains_key(*id))
                .cloned()
                .collect();
            room.txn_ids.extend(
                self.store
                    .get_event_txn_ids(&without_delay, user, Some(device_id))
                    .await?,
            );
        }
        // Our own leave (or a kick/rejection) of a room we never had state for is an outlier,
        // which the timeline query skips; the client still needs to see it. So is that of a room
        // that is gone.
        if let Some(m) = left
            && !events.iter().any(|e| {
                e.pdu.event_type() == &ruma::events::TimelineEventType::RoomMember
                    && e.pdu.state_key() == Some(user.as_str())
            })
            && let Some(ev) = self.membership_event(m).await?
            && ev.outlier
        {
            events.push(ev);
        }
        room.timeline = events;

        // Sticky events (MSC4354), for rooms the user is in: a first view of the room (initial
        // sync, just joined, full state) gets all that are still sticky, an incremental one
        // those that came in its window; minus what the timeline shows. History visibility and
        // the room filter do not apply to them, only the de-duplication with the timeline.
        if leave_at.is_none() {
            let after = match since {
                Some(s) if !full_state => s.events,
                _ => i64::MIN,
            };
            room.sticky = self
                .sticky_for_sync(room_id, user, after, upper, &room.timeline, &ignored.users)
                .await?;
        }

        // State. A room the user is no longer in is frozen at the event that took them out,
        // and only someone who left as a member gets its state at all: after a declined
        // invite or a withdrawn knock the user was never in the room, and `leave_group` stays
        // empty.
        let leave_group = match leave_at {
            Some(leave_stream) if self.left_as_member(room_id, user).await? => self
                .store
                .room_events_in_range(room_id, leave_stream + 1, None, Direction::Backwards, 1)
                .await?
                .first()
                .and_then(|e| e.state_group),
            _ => None,
        };
        // `state` leads up to the timeline: an empty one starts after the window. Without
        // events in the window that the timeline does not show there is nothing to report.
        let start = timeline_start.unwrap_or(upper + 1);
        let left_out = limited || scanned > room.timeline.len();
        // For all others the members are read with the rest of the state.
        let few_members = filter.lazy_members() && leave_group.is_none();
        let mut state: Vec<StoredEvent> = if leave_at.is_some() && leave_group.is_none() {
            let own = room.timeline.iter().filter(|e| e.pdu.is_state());
            if req.use_state_after {
                own.cloned().collect()
            } else {
                Vec::new()
            }
        } else if full_state {
            let mut s = match leave_group {
                // The state as of the leave event (which it includes).
                Some(g) => {
                    let ids: Vec<OwnedEventId> = self
                        .store
                        .state_at_group(g)
                        .await?
                        .into_iter()
                        .map(|e| e.event_id)
                        .collect();
                    self.store.get_events(&ids).await?
                }
                // Who loads members lazily gets a few of them, which are read below.
                None if few_members => self.store.current_state_pdus_but_members(room_id).await?,
                None => self.store.current_state_pdus(room_id).await?,
            };
            if !req.use_state_after {
                // Everything the timeline already carries is left out of the state block; the
                // rest is current state as of the timeline's end (state events may arrive with
                // a later stream position than events they precede topologically).
                let in_timeline: HashSet<&ruma::EventId> =
                    room.timeline.iter().map(StoredEvent::event_id).collect();
                s.retain(|e| !in_timeline.contains(e.event_id()));
            }
            s
        } else if req.use_state_after {
            // What changed since the token, timeline events included, as the spec requires.
            match (since, leave_at, leave_group) {
                // What changed up to the leave, never what the room did afterwards.
                (Some(s), Some(_), Some(g)) => {
                    self.state_changes_until(room_id, s.events, g).await?
                }
                // Also where the window shows no event: one that it does not show may have
                // changed the state, and the next answer goes on from after it.
                (Some(s), None, _) => self.state_changes_since(room_id, s.events).await?,
                _ => Vec::new(),
            }
        } else if left_out && let Some(s) = since {
            self.state_delta(room_id, s.events, start, leave_group)
                .await?
        } else {
            Vec::new()
        };
        state.retain(|e| filter.state.allows(e));
        let lazy = LazyMembers {
            room_id,
            start: if req.use_state_after {
                upper + 1
            } else {
                start
            },
            upper,
            shown: if req.use_state_after {
                &[]
            } else {
                &room.timeline
            },
            known: if full_state {
                &KnownMembers::default()
            } else {
                known
            },
        };
        // Someone who was no member gets no state, so no members either.
        if filter.lazy_members() && (leave_at.is_none() || leave_group.is_some()) {
            // Senders of sticky events count as timeline senders (MSC4354).
            let senders: HashSet<&UserId> = room
                .timeline
                .iter()
                .chain(&room.sticky)
                .map(|e| e.pdu.sender())
                .collect();
            if full_state {
                // A client that was in the room at the token has members from then, so it also
                // has to hear who came, left or changed before the timeline.
                let gap = match since {
                    Some(s)
                        if start > s.events
                            && (!newly_joined
                                || self.joined_at(room_id, user, s.events).await?) =>
                    {
                        self.state_delta(room_id, s.events, start, leave_group)
                            .await?
                    }
                    _ => Vec::new(),
                };
                let wanted: HashSet<&str> = gap
                    .iter()
                    .filter_map(member_of)
                    .chain(senders.iter().map(|s| s.as_str()))
                    .chain([user.as_str()])
                    .collect();
                let in_timeline: HashSet<&ruma::EventId> =
                    room.timeline.iter().map(StoredEvent::event_id).collect();
                if few_members {
                    // An event of the timeline is in the state only where it goes up to its end.
                    let shown = room.timeline.iter().filter_map(member_of);
                    let keys: HashSet<&str> = (wanted.iter().copied())
                        .chain(shown.filter(|_| req.use_state_after))
                        .collect();
                    let keys: Vec<_> = (keys.into_iter())
                        .map(|user| (StateEventType::RoomMember, user.to_owned()))
                        .collect();
                    let mut members = self.store.current_state_pdus_for(room_id, &keys).await?;
                    members.retain(|e| {
                        filter.state.allows(e)
                            && (req.use_state_after || !in_timeline.contains(e.event_id()))
                    });
                    state.append(&mut members);
                }
                state.retain(|e| {
                    member_of(e)
                        .is_none_or(|k| wanted.contains(k) || in_timeline.contains(e.event_id()))
                });
            } else {
                self.add_members(&mut state, senders, &lazy).await?;
                state.retain(|e| filter.state.allows(e));
            }
        }
        if req.use_state_after {
            room.state_after = Some(state);
        } else {
            room.state = state;
        }

        // Worth an answer by itself, except for a client that asked for no timeline at all.
        let cut_short = room.limited && limit > 0;
        // Ephemeral: receipts and typing (joined rooms only).
        if leave_at.is_none() {
            // A room that the client had not (the user has just joined) comes with all that is
            // there now, as in a first sync.
            let had = since.filter(|_| !newly_joined);
            let rc_since = had.map_or(0, |s| s.receipts);
            // Up to this answer's position and no further: what lies above it comes with
            // the next answer, and would come twice otherwise.
            let mut receipts = self.store.receipts_for_room(room_id, rc_since).await?;
            let wanted = &filter.ephemeral;
            let here = wanted.room_allowed(room_id) && wanted.contains_url != Some(true);
            receipts.retain(|r| {
                // Another member's private receipt is no news for this user.
                r.stream_id <= now.receipts
                    && (r.receipt_type != "m.read.private" || r.user_id == *user)
            });
            // The user read something, on this device or another: the unread counts are new, also
            // for a client that wants no receipts.
            let read = receipts.iter().any(|r| r.user_id == *user);
            receipts.retain(|r| {
                here && wanted.type_allowed("m.receipt") && wanted.sender_allowed(&r.user_id)
            });
            if !receipts.is_empty() {
                let content = receipts_content(receipts, user);
                room.ephemeral
                    .push(json!({ "type": "m.receipt", "content": content }));
            }
            if here
                && wanted.type_allowed("m.typing")
                && had.is_none_or(|s| self.typing.changed_since(room_id, s.typing))
            {
                let mut users = self.typing.typing_users(room_id);
                users.retain(|u| wanted.sender_allowed(u));
                if had.is_some() || !users.is_empty() {
                    room.ephemeral
                        .push(json!({ "type": "m.typing", "content": { "user_ids": users } }));
                }
            }

            // An idle room in an incremental sync: nothing to report, so skip the counting and
            // summary queries (most rooms are idle most of the time).
            let quiet = since.is_some()
                && !full_state
                && !refresh_counts
                && !read
                && !cut_short
                && room.timeline.is_empty()
                && room.sticky.is_empty()
                && room.state.is_empty()
                && room.state_after.as_ref().is_none_or(Vec::is_empty)
                && room.ephemeral.is_empty();
            // What the filter keeps from the client may still count as unread, or as read.
            let hidden = scanned > 0 && filter.hides_events();
            if quiet && !hidden {
                return Ok(None);
            }
            // Unread notification counts.
            match self
                .unread_counts_for_sync(room_id, user, upper, ignored, rules)
                .await
            {
                Ok(counts) => {
                    if filter.unread_thread_notifications {
                        room.unread_notifications = counts.main.notification_count;
                        room.unread_highlights = counts.main.highlight_count;
                        room.unread_threads = counts
                            .threads
                            .into_iter()
                            .map(|(k, c)| (k, (c.notification_count, c.highlight_count)))
                            .collect();
                    } else {
                        room.unread_notifications = counts.total.notification_count;
                        room.unread_highlights = counts.total.highlight_count;
                    }
                }
                Err(e) => self.unread_counts_failed(room_id, &e),
            }
            // Only new counts are worth an answer: such a client is not told of every event.
            if quiet && known.has_counts(room_id, &room) {
                return Ok(None);
            }
            // Summary.
            (room.joined_count, room.invited_count) = self.member_counts(room_id).await?;
            let has_name = self
                .store
                .current_state_event(room_id, &StateEventType::RoomName, "")
                .await?
                .is_some()
                || self
                    .store
                    .current_state_event(room_id, &StateEventType::RoomCanonicalAlias, "")
                    .await?
                    .is_some();
            if !has_name {
                let first = self
                    .store
                    .first_members(room_id, &["join", "invite"], user, 5)
                    .await?;
                room.heroes = first.into_iter().map(|m| m.user_id).collect();
            }
            // The client names the room after them.
            if filter.lazy_members() && !room.heroes.is_empty() {
                let lazy = LazyMembers {
                    start: upper + 1,
                    ..lazy
                };
                let heroes = room.heroes.iter().map(|h| &**h).collect();
                let block = room.state_after.as_mut().unwrap_or(&mut room.state);
                self.add_members(block, heroes, &lazy).await?;
                block.retain(|e| filter.state.allows(e));
            }
        }

        Ok(Some(room))
    }

    /// The room's sticky events in `(after, upto]` for a sync, minus the ones `timeline` shows,
    /// those of ignored users and those of erased accounts that `user` would get redacted. One
    /// that runs out within a second is left out, so every event handed out still has time
    /// left when the client reads it.
    async fn sticky_for_sync(
        &self,
        room_id: &RoomId,
        user: &UserId,
        after: i64,
        upto: i64,
        timeline: &[StoredEvent],
        ignored: &HashSet<OwnedUserId>,
    ) -> Result<Vec<StoredEvent>> {
        let mut events = self
            .store
            .sticky_events(
                room_id,
                asaroton_store::now_ts() + STICKY_MARGIN_MS,
                after,
                upto,
                STICKY_PER_SYNC,
            )
            .await?;
        let shown: HashSet<&ruma::EventId> = timeline.iter().map(StoredEvent::event_id).collect();
        events.retain(|e| !shown.contains(e.event_id()) && !ignored.contains(e.pdu.sender()));
        self.without_erased_for(user, events).await
    }

    /// Presence events for the sync: everyone sharing a room (initial / newly joined rooms),
    /// otherwise those whose presence changed since the token.
    async fn sync_presence(
        &self,
        user: &UserId,
        since: Option<SyncToken>,
        all_my_rooms: &[OwnedRoomId],
        newly_joined: &[OwnedRoomId],
        changed_in_my_rooms: &[Membership],
        filter: &SyncFilter,
    ) -> Result<Vec<Value>> {
        let wanted = |u: &UserId| filter.presence.sender_allowed(u);
        let mut interesting: HashSet<OwnedUserId> = HashSet::new();
        for room in newly_joined {
            for m in self.store.members(room, Some("join")).await? {
                interesting.insert(m.user_id);
            }
        }
        let mut events = Vec::new();
        let mut emitted: HashSet<OwnedUserId> = HashSet::new();
        for u in &interesting {
            if wanted(u)
                && let Some(e) = self.presence.get(u)
            {
                events.push(presence_event(u, &e));
                emitted.insert(u.clone());
            }
        }
        if since.is_some() {
            // Members who joined our rooms in the window.
            for m in changed_in_my_rooms {
                if m.membership == MembershipState::Join
                    && m.user_id != *user
                    && wanted(&m.user_id)
                    && !emitted.contains(&m.user_id)
                    && let Some(e) = self.presence.get(&m.user_id)
                {
                    events.push(presence_event(&m.user_id, &e));
                    emitted.insert(m.user_id.clone());
                }
            }
        }
        // Changed presence of anyone we share a room with, or all there is. The rooms can have far
        // more members than there are users with news.
        let mut news = self.presence.changed_since(since.map_or(0, |s| s.presence));
        news.retain(|(u, _)| wanted(u) && !emitted.contains(u));
        let users: Vec<OwnedUserId> = news.iter().map(|(u, _)| u.clone()).collect();
        let sharing = self.sharing_a_room_with(user, all_my_rooms, &users).await?;
        news.retain(|(u, _)| sharing.contains(u));
        events.extend(news.iter().map(|(u, e)| presence_event(u, e)));
        Ok(events)
    }

    /// Adds the member events of `users` to the state of a room for a client that loads members
    /// lazily, except those it has and those already there.
    async fn add_members(
        &self,
        state: &mut Vec<StoredEvent>,
        users: HashSet<&UserId>,
        lazy: &LazyMembers<'_>,
    ) -> Result<()> {
        let there: HashSet<&str> = state.iter().filter_map(member_of).collect();
        let mut keys: Vec<(StateEventType, String)> = users
            .into_iter()
            .filter(|u| !there.contains(u.as_str()))
            .map(|u| (StateEventType::RoomMember, u.to_string()))
            .collect();
        if keys.is_empty() {
            return Ok(());
        }
        // The current event of a member is nearly always also the one from before the timeline.
        let (mut found, later): (Vec<StoredEvent>, Vec<StoredEvent>) = self
            .store
            .current_state_pdus_for(lazy.room_id, &keys)
            .await?
            .into_iter()
            .partition(|e| e.stream_ordering < lazy.start);
        keys.retain(|(_, user)| !found.iter().any(|e| member_of(e) == Some(user)));
        if !keys.is_empty() {
            let earlier: Vec<OwnedEventId> =
                match self.state_group_at(lazy.room_id, lazy.start - 1).await? {
                    Some(group) => self.store.state_at_group_filtered(group, &keys).await?,
                    None => Vec::new(),
                }
                .into_iter()
                .map(|e| {
                    keys.retain(|(_, user)| *user != e.state_key);
                    e.event_id
                })
                .collect();
            found.extend(self.store.get_events(&earlier).await?);
            // Who is left came in after the timeline began: by an event in it, or by one that
            // the filter keeps out of it.
            found.extend(later.into_iter().filter(|e| {
                e.stream_ordering <= lazy.upper
                    && keys.iter().any(|(_, user)| member_of(e) == Some(user))
                    && !lazy.shown.iter().any(|t| t.event_id() == e.event_id())
            }));
        }
        found.retain(|e| {
            !lazy.known.has(e) && !lazy.shown.iter().any(|t| t.event_id() == e.event_id())
        });
        state.extend(found);
        Ok(())
    }

    /// The state events that changed after `since` and before the timeline that starts at
    /// `start`. `end` is the state the room stopped at for someone who left it, otherwise that
    /// is its current state.
    ///
    /// It is the room's state that is compared and not only that of the event just before the
    /// timeline: where servers did not know of each other's events, that event can sit on
    /// another branch than a change that came in before it.
    async fn state_delta(
        &self,
        room_id: &RoomId,
        since: i64,
        start: i64,
        end: Option<StateGroupId>,
    ) -> Result<Vec<StoredEvent>> {
        let (Some(from), Some(to)) = (
            self.state_group_at(room_id, since).await?,
            self.state_group_at(room_id, start - 1).await?,
        ) else {
            return Ok(Vec::new());
        };
        // Mostly there were only messages, and the state has not moved.
        if from == to {
            let ends = match end {
                Some(end) => vec![Some(end)],
                None => {
                    let newest = self.store.forward_extremities(room_id).await?;
                    let newest = self.store.get_events(&newest).await?;
                    newest.iter().map(|e| e.state_group).collect()
                }
            };
            if ends.iter().all(|group| *group == Some(from)) {
                return Ok(Vec::new());
            }
        }
        let before: BTreeMap<(StateEventType, String), OwnedEventId> = self
            .store
            .state_at_group(from)
            .await?
            .into_iter()
            .map(|e| ((e.event_type, e.state_key), e.event_id))
            .collect();
        let changed = |entries: Vec<CurrentStateEntry>| -> Vec<OwnedEventId> {
            entries
                .into_iter()
                .filter_map(|e| {
                    let id = e.event_id;
                    (before.get(&(e.event_type, e.state_key)) != Some(&id)).then_some(id)
                })
                .collect()
        };
        let now = match end {
            Some(end) => self.store.state_at_group(end).await?,
            None => self.store.current_state(room_id).await?,
        };
        let (mut delta, later): (Vec<StoredEvent>, Vec<StoredEvent>) = self
            .store
            .get_events(&changed(now))
            .await?
            .into_iter()
            .partition(|e| e.stream_ordering < start);
        // What changed in the timeline may have changed before it as well.
        let again: Vec<(StateEventType, String)> = later
            .iter()
            .filter_map(|e| e.pdu.state_tuple().map(|(t, k)| (t, k.to_owned())))
            .collect();
        if !again.is_empty() {
            let as_of_start = self.store.state_at_group_filtered(to, &again).await?;
            delta.extend(self.store.get_events(&changed(as_of_start)).await?);
        }
        Ok(delta)
    }

    /// The events of a room's current state whose types stripped state has, for the server of who
    /// knocks: as they were signed, so that it can check each by its hash and signature.
    pub async fn stripped_state_full(&self, room_id: &RoomId) -> Result<Vec<Value>> {
        let state = self.store.current_state_pdus(room_id).await?;
        Ok(state
            .iter()
            .filter(|se| is_stripped_state_type(se.pdu.state_tuple().map(|(t, _)| t).as_ref()))
            .map(|se| canonical::to_json_value(se.pdu.to_federation_json()))
            .collect())
    }

    /// Stripped state for invites/knocks: a fixed subset of state in client format without
    /// event IDs, plus the inviter's membership.
    pub async fn stripped_state(
        &self,
        room_id: &RoomId,
        invitee: Option<&UserId>,
    ) -> Result<Vec<Value>> {
        // For an invite or knock received over federation the remote server sent us the
        // stripped state; our own copy of the room state is incomplete.
        let own_event = match invitee {
            Some(u) => match self.store.get_membership(room_id, u).await? {
                Some(m) => self.store.get_event(&m.event_id).await?,
                None => None,
            },
            None => None,
        };
        if let Some(u) = invitee
            && own_event.as_ref().is_some_and(|e| e.outlier)
            && let Some(mut stored) = self.store.get_invite_state(room_id, u).await?
        {
            let has_own_membership = stored.iter().any(|e| {
                e.get("type").and_then(Value::as_str) == Some("m.room.member")
                    && e.get("state_key").and_then(Value::as_str) == Some(u.as_str())
            });
            if !has_own_membership && let Some(ev) = own_event {
                stored.push(ev.pdu.to_client_json());
            }
            // Servers may send full events; clients get the stripped form.
            for v in &mut stored {
                if let Value::Object(o) = v {
                    o.retain(|k, _| {
                        matches!(k.as_str(), "type" | "state_key" | "content" | "sender")
                    });
                }
            }
            return Ok(stored);
        }
        let state = self.store.current_state_pdus(room_id).await?;
        let inviter = match invitee {
            Some(u) => self
                .store
                .get_membership(room_id, u)
                .await?
                .map(|m| m.sender),
            None => None,
        };
        let mut out = Vec::new();
        for se in state {
            let keep = match se.pdu.state_tuple() {
                Some((
                    StateEventType::RoomCreate
                    | StateEventType::RoomJoinRules
                    | StateEventType::RoomName
                    | StateEventType::RoomAvatar
                    | StateEventType::RoomCanonicalAlias
                    | StateEventType::RoomTopic
                    | StateEventType::RoomEncryption,
                    _,
                )) => true,
                Some((StateEventType::RoomMember, key)) => {
                    invitee.is_some_and(|u| u.as_str() == key)
                        || inviter.as_ref().is_some_and(|i| i.as_str() == key)
                }
                _ => false,
            };
            if keep {
                let mut v = se.pdu.to_client_json();
                if let Value::Object(o) = &mut v {
                    o.retain(|k, _| {
                        matches!(k.as_str(), "type" | "state_key" | "content" | "sender")
                    });
                }
                out.push(v);
            }
        }
        Ok(out)
    }
}

/// The ignore list and its version from a single account data read.
#[derive(Default)]
pub(crate) struct IgnoreList {
    pub users: HashSet<OwnedUserId>,
    pub stream_id: i64,
}

impl Services {
    /// The users listed in the user's `m.ignored_user_list` account data, but for the accounts with
    /// which the server itself speaks: what it has to say reaches everybody.
    pub async fn ignored_users(&self, user: &UserId) -> Result<HashSet<OwnedUserId>> {
        Ok(self.ignore_list(user).await?.users)
    }

    pub(crate) async fn ignore_list(&self, user: &UserId) -> Result<IgnoreList> {
        let Some(data) = self
            .store
            .get_account_data(user, None, "m.ignored_user_list")
            .await?
        else {
            return Ok(IgnoreList::default());
        };
        let users = data
            .content
            .get("ignored_users")
            .and_then(Value::as_object)
            .map(|m| {
                m.keys()
                    .filter_map(|k| OwnedUserId::try_from(k.as_str()).ok())
                    .filter(|ignored| !self.speaks_for_the_server(ignored))
                    .collect()
            })
            .unwrap_or_default();
        Ok(IgnoreList {
            users,
            stream_id: data.stream_id,
        })
    }
}

/// Event types that belong in stripped state.
/// The most entries of stripped state kept from another server's invite or knock answer.
pub const MAX_RECEIVED_STRIPPED_STATE: usize = 50;
/// The most bytes one entry of it may have.
pub const MAX_STRIPPED_STATE_ENTRY_BYTES: usize = 16 * 1024;

/// What is kept of the stripped state another server sends with an invite, or answers a
/// knock with: it reaches the invitee's sync as it is, so only entries of the form the spec
/// gives (a string `type`, `state_key` and `sender`, an object `content`) of a sensible size,
/// one per type and state key, at most [`MAX_RECEIVED_STRIPPED_STATE`] (tracker #153, after
/// Synapse's GHSA-f3r3).
pub fn received_stripped_state(entries: Vec<Value>) -> Vec<Value> {
    let mut seen = std::collections::HashSet::new();
    entries
        .into_iter()
        .filter(|e| {
            let text = |k: &str| e.get(k).and_then(Value::as_str);
            let (Some(ty), Some(key), Some(_)) = (text("type"), text("state_key"), text("sender"))
            else {
                return false;
            };
            e.get("content").is_some_and(Value::is_object)
                && serde_json::to_vec(e).map_or(0, |b| b.len()) <= MAX_STRIPPED_STATE_ENTRY_BYTES
                && seen.insert((ty.to_owned(), key.to_owned()))
        })
        .take(MAX_RECEIVED_STRIPPED_STATE)
        .collect()
}

pub fn is_stripped_state_type(ty: Option<&StateEventType>) -> bool {
    matches!(
        ty,
        Some(
            StateEventType::RoomCreate
                | StateEventType::RoomJoinRules
                | StateEventType::RoomName
                | StateEventType::RoomAvatar
                | StateEventType::RoomCanonicalAlias
                | StateEventType::RoomTopic
                | StateEventType::RoomEncryption
        )
    )
}

/// The content of an `m.receipt` ephemeral event for a room's receipts, as seen by `user`
/// (other users' private receipts are left out).
pub fn receipts_content(
    receipts: Vec<asaroton_store::Receipt>,
    user: &UserId,
) -> serde_json::Map<String, Value> {
    receipts_content_for(receipts, |reader| reader == user)
}

/// [`receipts_content`] for who may see the private receipts of the users that `own` says.
pub fn receipts_content_for(
    receipts: Vec<asaroton_store::Receipt>,
    own: impl Fn(&UserId) -> bool,
) -> serde_json::Map<String, Value> {
    let mut content: serde_json::Map<String, Value> = serde_json::Map::new();
    for r in receipts {
        if r.receipt_type == "m.read.private" && !own(&r.user_id) {
            continue;
        }
        let by_type = content
            .entry(r.event_id.to_string())
            .or_insert_with(|| json!({}));
        let users = by_type.as_object_mut().and_then(|o| {
            o.entry(r.receipt_type.clone())
                .or_insert_with(|| json!({}))
                .as_object_mut()
        });
        if let Some(users) = users {
            let mut data = r.data.clone();
            if let Some(t) = &r.thread_id {
                data["thread_id"] = json!(t);
            }
            // MSC4102: an unthreaded receipt takes precedence over a threaded one.
            let existing_unthreaded = users
                .get(r.user_id.as_str())
                .is_some_and(|d| d.get("thread_id").is_none());
            if !(existing_unthreaded && r.thread_id.is_some()) {
                users.insert(r.user_id.to_string(), data);
            }
        }
    }
    content
}

/// Users in the order in which they were added, each once.
#[derive(Default)]
struct OnceEach {
    users: Vec<OwnedUserId>,
    known: HashSet<OwnedUserId>,
}

impl OnceEach {
    fn add(&mut self, user: &UserId) {
        if !self.known.contains(user) {
            self.known.insert(user.to_owned());
            self.users.push(user.to_owned());
        }
    }
}

impl From<Vec<OwnedUserId>> for OnceEach {
    fn from(users: Vec<OwnedUserId>) -> Self {
        let known = users.iter().cloned().collect();
        Self { users, known }
    }
}

impl Services {
    /// Device-list `changed`/`left` for an incremental sync between `s` and `now`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn device_list_updates(
        &self,
        user: &UserId,
        s: SyncToken,
        now: SyncToken,
        memberships: &[Membership],
        newly_joined: &[OwnedRoomId],
        all_my_rooms: &[OwnedRoomId],
        changed_in_my_rooms: &[Membership],
    ) -> Result<(Vec<OwnedUserId>, Vec<OwnedUserId>)> {
        let mut changed = if s.device_lists == EVERY_DEVICE_LIST {
            let mut everybody = OnceEach::from(self.store.users_sharing_rooms_with(user).await?);
            everybody.add(user);
            everybody
        } else {
            let (listed, _) = self
                .device_list_changes_for(user, s.device_lists, now.device_lists)
                .await?;
            OnceEach::from(listed)
        };
        // Who may share no room with us any more: they left a room we are in, or we left theirs.
        let mut parted = OnceEach::default();
        // Users who joined or left rooms we are in during the window.
        for m in changed_in_my_rooms {
            if m.user_id == *user || m.stream_ordering > now.events {
                continue;
            }
            match m.membership {
                MembershipState::Join => changed.add(&m.user_id),
                MembershipState::Leave | MembershipState::Ban => parted.add(&m.user_id),
                _ => {}
            }
        }
        // Rooms we left in the window: their members, unless still shared elsewhere.
        for m in memberships {
            if !matches!(m.membership, MembershipState::Leave | MembershipState::Ban)
                || m.stream_ordering <= s.events
                || m.stream_ordering > now.events
            {
                continue;
            }
            for other in self.store.members(&m.room_id, Some("join")).await? {
                if other.user_id != *user {
                    parted.add(&other.user_id);
                }
            }
        }
        let mut left = parted.users;
        let sharing = self.sharing_a_room_with(user, all_my_rooms, &left).await?;
        left.retain(|u| !sharing.contains(u));
        // Members of newly joined rooms need their device lists fetched.
        for room in newly_joined {
            for m in self.store.members(room, Some("join")).await? {
                changed.add(&m.user_id);
            }
        }
        Ok((changed.users, left))
    }

    /// Whether `user` was joined to the room as of stream position `position`: the membership
    /// in the state of the room's newest event at or below it.
    async fn joined_at(&self, room_id: &RoomId, user: &UserId, position: i64) -> Result<bool> {
        Ok(self
            .member_event_at(room_id, user.as_str(), position)
            .await?
            .is_some_and(|ev| membership_of(&ev) == "join"))
    }

    /// Whether the user of `m` was in the room at `since` and has not been out of it up to
    /// `until`: their membership events in between are joins on top of a join, which only
    /// change the name or the picture. Someone who left and came back, or who accepted an
    /// invitation, came in.
    pub(crate) async fn joined_all_along(
        &self,
        m: &Membership,
        since: i64,
        until: i64,
    ) -> Result<bool> {
        let mut member = if m.stream_ordering > until {
            self.member_event_at(&m.room_id, m.user_id.as_str(), until)
                .await?
        } else {
            self.store.get_event(&m.event_id).await?
        };
        // A membership from the state at a gap counts from the event after the gap, not from
        // where its own event came in.
        let mut counts_from = (m.stream_ordering <= until).then_some(m.stream_ordering);
        // From the last one back, each with the membership in the state before it.
        for _ in 0..MOST_JOINS_BACK {
            let Some(ev) = member.filter(|ev| membership_of(ev) == "join") else {
                return Ok(false);
            };
            let at = counts_from.take().unwrap_or(ev.stream_ordering);
            if at <= since {
                return Ok(true);
            }
            let user = ev.pdu.state_key().unwrap_or_default();
            // A join through another server is built on what that server knew. When it had not
            // heard of a leave yet, only our own timeline tells that the user was out.
            let last = self.member_event_at(&m.room_id, user, at - 1).await?;
            if last.is_some_and(|l| membership_of(&l) != "join") {
                return Ok(false);
            }
            member = match self.store.state_group_before(ev.pdu.event_id()).await? {
                Some(group) => self.member_event_in(group, user).await?,
                None => None,
            };
        }
        Ok(false)
    }

    /// The membership event of `user` as of stream position `position`.
    async fn member_event_at(
        &self,
        room_id: &RoomId,
        user: &str,
        position: i64,
    ) -> Result<Option<StoredEvent>> {
        match self.state_group_at(room_id, position).await? {
            Some(group) => self.member_event_in(group, user).await,
            None => Ok(None),
        }
    }

    /// The membership event of `user` in a state group.
    pub(crate) async fn member_event_in(
        &self,
        group: StateGroupId,
        user: &str,
    ) -> Result<Option<StoredEvent>> {
        let key = [(StateEventType::RoomMember, user.to_owned())];
        match self
            .store
            .state_at_group_filtered(group, &key)
            .await?
            .first()
        {
            Some(entry) => Ok(self.store.get_event(&entry.event_id).await?),
            None => Ok(None),
        }
    }

    /// The state after the room's newest event at or below stream position `position`.
    async fn state_group_at(
        &self,
        room_id: &RoomId,
        position: i64,
    ) -> Result<Option<StateGroupId>> {
        Ok(self
            .store
            .room_events_in_range(room_id, position + 1, None, Direction::Backwards, 1)
            .await?
            .first()
            .and_then(|e| e.state_group))
    }

    /// `GET /keys/changes`: whose device lists `user` has to fetch again, and whose they can
    /// forget, for the time between two sync tokens. The same answer as a sync over that
    /// time gives in `device_lists`: besides the users whose devices changed, whoever came
    /// to share a room with `user` (their list was not followed until then, so it may be out
    /// of date) and whoever stopped sharing one.
    pub async fn key_changes(
        &self,
        user: &UserId,
        from: SyncToken,
        to: SyncToken,
    ) -> Result<(Vec<OwnedUserId>, Vec<OwnedUserId>)> {
        let memberships = self.store.memberships_for_user(user).await?;
        let all_my_rooms: Vec<OwnedRoomId> = memberships
            .iter()
            .filter(|m| m.membership == MembershipState::Join)
            .map(|m| m.room_id.clone())
            .collect();
        let mut newly_joined: Vec<OwnedRoomId> = Vec::new();
        for m in &memberships {
            if m.membership == MembershipState::Join
                && m.stream_ordering > from.events
                && m.stream_ordering <= to.events
                && !self.joined_all_along(m, from.events, to.events).await?
            {
                newly_joined.push(m.room_id.clone());
            }
        }
        let changed_in_my_rooms = self
            .store
            .memberships_changed_in_rooms(&all_my_rooms, from.events)
            .await?;
        self.device_list_updates(
            user,
            from,
            to,
            &memberships,
            &newly_joined,
            &all_my_rooms,
            &changed_in_my_rooms,
        )
        .await
    }
}

#[cfg(test)]
mod token_tests {
    use super::SyncToken;

    #[test]
    fn tokens_from_before_profile_updates_still_parse() {
        let old = SyncToken::parse("s10_2_3_4_5_6_7_8").unwrap_or_else(|| panic!("old token"));
        assert_eq!(
            (old.events, old.thread_subscriptions, old.profile),
            (10, 8, 0)
        );
        let now = SyncToken::parse("s10_2_3_4_5_6_7_8_9").unwrap_or_else(|| panic!("new token"));
        assert_eq!(now.profile, 9);
        assert_eq!(now.to_string(), "s10_2_3_4_5_6_7_8_9");
        // Synapse's tokens have ten parts or more and are not ours to read position by position.
        assert!(SyncToken::parse("s10_2_3_4_5_6_7_8_9_10").is_none());
        let mapped = SyncToken::from_synapse("s10_2_3_4_5_6_7_8_9_10", &now)
            .unwrap_or_else(|| panic!("synapse token"));
        assert_eq!((mapped.events, mapped.profile), (10, 9));
        assert_eq!(mapped.device_lists, super::EVERY_DEVICE_LIST);
        assert!(SyncToken::from_synapse("s10_2_3_4_5_6_7_8_9", &now).is_none());
        let of_several = SyncToken::from_synapse("m8~1.10~2.9_2_3_4_5_6_7_8_9_10", &now)
            .unwrap_or_else(|| panic!("a token of several writers"));
        assert_eq!(of_several.events, 8);
    }
}
