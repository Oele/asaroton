//! Simplified Sliding Sync (MSC4186).
//!
//! The client describes lists of rooms (sorted by recency, filtered, windowed by ranges) and
//! explicit room subscriptions. The server remembers, per connection, what it has sent, so
//! every response after the first carries only what changed since the last position.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use asaroton_store::{
    CurrentStateEntry, Direction, Membership, RoomKind, StateGroupId, StoredEvent,
};
use dashmap::DashMap;
use ruma::{
    OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    presence::PresenceState,
};
use serde_json::{Value, json};

use crate::{
    Error, Result, Services,
    notifier::Notification,
    push::UnreadRules,
    rooms::timeline::{StreamToken, sent_by_ignored},
    sync::{IgnoreList, SyncToken, delivered_up_to, receipts_content},
};

const MAX_TIMELINE_LIMIT: usize = 1000;
const DEFAULT_TO_DEVICE_LIMIT: usize = 100;
/// How many state events of one room a connection is remembered to have been given (see
/// [`StateGiven`]). Past this the memberships are forgotten, except those of the people the
/// newest timeline is about; the others are sent again when a timeline is about them.
const MAX_STATE_REMEMBERED: usize = 1000;
/// When there is too much to remember: how many state keys of one type other than memberships
/// are still worth remembering.
const MAX_STATE_PER_TYPE: usize = 100;
/// How much different `required_state` the lists and room subscriptions of one request may ask for,
/// and how much a connection keeps of what its rooms were asked with, by
/// [`RequiredStateSpec::weight`]. matrix-rust-sdk asks for some twenty patterns, which weigh under
/// 4 KiB, in its list and again for each room that is open. The hundred lists and hundred
/// subscriptions that `/v4/sync` allows fit in here with as many patterns each, also when no two of
/// them are the same.
const MAX_STATE_ASKED: usize = 1024 * 1024;

pub(crate) mod bumps;
mod required_state;
mod saved_rooms;
pub use required_state::{KeyMatch, RequiredState, RequiredStateSpec, StateMatcher};

// ------------------------------------------------------------------ requests

#[derive(Clone, Debug, Default)]
pub struct ListRequest {
    pub ranges: Vec<(u64, u64)>,
    pub required_state: Arc<RequiredStateSpec>,
    pub timeline_limit: usize,
    pub filters: Option<ListFilters>,
}

#[derive(Clone, Debug, Default)]
pub struct ListFilters {
    pub is_dm: Option<bool>,
    pub is_encrypted: Option<bool>,
    pub is_invite: Option<bool>,
    /// `None` entries stand for rooms without a type.
    pub room_types: Option<Vec<Option<String>>>,
    pub not_room_types: Vec<Option<String>>,
    /// Only the rooms that these spaces name as children (`m.space.child` with a `via`), of
    /// the spaces the user has joined; empty for no such filter. Only `/v4/sync` sends it.
    pub spaces: Vec<OwnedRoomId>,
    /// Only rooms with one of these tags (`m.tag` room account data); empty for no filter.
    pub tags: Vec<String>,
    /// No rooms with any of these tags; wins over `tags`.
    pub not_tags: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RoomSubscriptionRequest {
    pub required_state: Arc<RequiredStateSpec>,
    pub timeline_limit: usize,
}

/// Which rooms an extension applies to.
#[derive(Clone, Debug)]
pub enum ScopeRoom {
    AllSubscribed,
    /// This room, whether or not it is among the subscriptions (the unstable endpoint).
    Room(OwnedRoomId),
    /// This room when it is among the request's subscriptions: `/v4/sync`'s `rooms` names
    /// subscriptions only (MSC4508).
    Subscribed(OwnedRoomId),
}

#[derive(Clone, Debug, Default)]
pub struct ExtensionScope {
    pub lists: Option<Vec<String>>,
    pub rooms: Option<Vec<ScopeRoom>>,
}

#[derive(Clone, Debug, Default)]
pub struct ToDeviceRequest {
    pub since: Option<String>,
    pub limit: usize,
}

#[derive(Clone, Debug, Default)]
pub struct ExtensionsRequest {
    pub to_device: Option<ToDeviceRequest>,
    pub e2ee: bool,
    pub account_data: Option<ExtensionScope>,
    pub receipts: Option<ExtensionScope>,
    pub typing: Option<ExtensionScope>,
    /// Thread subscriptions (MSC4308), with the page limit.
    pub thread_subscriptions: Option<usize>,
    /// Profile field updates of the people one shares a room with (MSC4262).
    pub profiles: Option<ProfilesRequest>,
    /// Sticky events (MSC4480, for MSC4354).
    pub sticky: Option<StickyRequest>,
}

/// The sticky events picked for one response (see `Services::sticky_pick`).
#[derive(Default)]
struct StickyPick {
    events: BTreeMap<OwnedRoomId, Vec<StoredEvent>>,
    /// The senders of `events`, per room.
    senders: HashMap<OwnedRoomId, HashSet<OwnedUserId>>,
    /// Per room, the position up to which its sticky events are handed out.
    upto: HashMap<OwnedRoomId, i64>,
    /// Some room had more than its limit.
    pending: bool,
}

/// The most sticky events per room that one response of the extension carries.
const STICKY_LIMIT_MAX: usize = 100;

/// The sticky events extension (MSC4480): which rooms, and at most how many events per room
/// in one response.
#[derive(Clone, Debug, Default)]
pub struct StickyRequest {
    pub scope: ExtensionScope,
    pub limit: usize,
}

/// The profiles extension (MSC4262): the members of which rooms, and which profile fields
/// (`None`: all of them).
#[derive(Clone, Debug, Default)]
pub struct ProfilesRequest {
    pub scope: ExtensionScope,
    pub fields: Option<Vec<String>>,
}

/// What changed in one user's profile: fields with their new values, and fields cleared.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProfileDelta {
    pub updated: BTreeMap<String, Value>,
    pub removed: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct SlidingSyncRequest {
    /// Which endpoint the request came to.
    pub dialect: Dialect,
    pub user_id: OwnedUserId,
    pub device_id: Option<OwnedDeviceId>,
    pub conn_id: Option<String>,
    pub pos: Option<String>,
    pub timeout: Duration,
    pub set_presence: PresenceState,
    pub lists: BTreeMap<String, ListRequest>,
    pub room_subscriptions: BTreeMap<OwnedRoomId, RoomSubscriptionRequest>,
    pub extensions: ExtensionsRequest,
}

/// Different specs, each once.
#[derive(Default)]
struct Specs(BTreeSet<Arc<RequiredStateSpec>>);

impl Specs {
    /// Those that the rooms of a connection were asked with.
    fn of_rooms<'a>(rooms: impl IntoIterator<Item = &'a RoomTrack>) -> Self {
        let mut seen = HashSet::new();
        Self(
            (rooms.into_iter().flat_map(|t| &t.required_state.0))
                .filter(|spec| seen.insert(Arc::as_ptr(spec)))
                .cloned()
                .collect(),
        )
    }

    fn weight(&self) -> usize {
        self.0.iter().map(|spec| spec.weight()).sum()
    }
}

impl SlidingSyncRequest {
    /// Lets lists and subscriptions that ask for the same state share it, also with the `known`
    /// specs. Returns those and the ones of the request.
    fn share_specs(&mut self, mut known: Specs) -> Specs {
        let of_lists = self.lists.values_mut().map(|l| &mut l.required_state);
        let of_rooms = (self.room_subscriptions.values_mut()).map(|s| &mut s.required_state);
        for spec in of_lists.chain(of_rooms) {
            if let Some(same) = known.0.get(spec) {
                *spec = Arc::clone(same);
            } else {
                known.0.insert(Arc::clone(spec));
            }
        }
        known
    }
}

// ------------------------------------------------------------------ results

#[derive(Clone, Debug)]
pub struct Hero {
    pub user_id: OwnedUserId,
    pub name: Option<String>,
    pub avatar: Option<String>,
}

#[derive(Clone, Debug)]
pub struct RoomResult {
    pub membership: MembershipState,
    /// The keys of the lists the room is in (not the subscriptions), each once.
    pub lists: Vec<String>,
    pub initial: bool,
    pub name: Option<String>,
    pub avatar: Option<String>,
    /// The connection was given a name, and the room has none any more (`/v4/sync` says so
    /// with `name: null`; an omitted name means "unchanged").
    pub name_cleared: bool,
    /// The same for the avatar.
    pub avatar_cleared: bool,
    pub is_dm: bool,
    /// `is_dm` differs from what the connection was given (`/v4/sync` then sends it, also
    /// when it is false).
    pub is_dm_changed: bool,
    /// State the connection has that is gone from the room (a state reset): `(type,
    /// state_key)`, sent by `/v4/sync` as a `StateStub` in `required_state`.
    pub stubs: Vec<(String, String)>,
    pub invite_state: Option<Vec<Value>>,
    /// The invite or knock this answer began with is no longer the user's membership: they
    /// declined (or withdrew) while the answer was being made. The room is left out of this
    /// answer and the connection keeps what it had (tracker #125).
    pub stale: bool,
    pub required_state: Vec<StoredEvent>,
    pub timeline: Vec<StoredEvent>,
    pub prev_batch: Option<String>,
    pub limited: bool,
    /// The timeline holds older events again because the client raised its `timeline_limit`.
    pub expanded_timeline: bool,
    pub joined_count: u64,
    pub invited_count: u64,
    pub num_live: u64,
    pub bump_stamp: u64,
    pub heroes: Vec<Hero>,
    pub notification_count: u64,
    pub highlight_count: u64,
    pub txn_ids: HashMap<OwnedEventId, String>,
    /// `event_id -> delay_id` for the user's events that were sent from a delayed event.
    pub delay_ids: HashMap<OwnedEventId, String>,
    /// The state the connection has of the room once this answer arrives. Kept with the
    /// connection, not sent.
    pub(crate) state_given: Arc<StateGiven>,
    /// The stream position up to which the room was read: where the next answer goes on
    /// from. Kept with the connection, not sent.
    pub(crate) read_upto: i64,
}

impl RoomResult {
    /// An entry that says nothing yet, for a room where the user's membership is `membership`.
    #[must_use]
    pub fn new(membership: MembershipState) -> Self {
        Self {
            membership,
            lists: Vec::new(),
            initial: false,
            name: None,
            avatar: None,
            name_cleared: false,
            avatar_cleared: false,
            is_dm: false,
            is_dm_changed: false,
            stubs: Vec::new(),
            invite_state: None,
            stale: false,
            required_state: Vec::new(),
            timeline: Vec::new(),
            prev_batch: None,
            limited: false,
            expanded_timeline: false,
            joined_count: 0,
            invited_count: 0,
            num_live: 0,
            bump_stamp: 0,
            heroes: Vec::new(),
            notification_count: 0,
            highlight_count: 0,
            txn_ids: HashMap::new(),
            delay_ids: HashMap::new(),
            state_given: Arc::default(),
            read_upto: 0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct E2eeResult {
    pub changed: Vec<OwnedUserId>,
    pub left: Vec<OwnedUserId>,
    pub one_time_key_counts: BTreeMap<String, u64>,
    pub unused_fallback_key_types: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AccountDataResult {
    pub global: Vec<Value>,
    pub rooms: BTreeMap<OwnedRoomId, Vec<Value>>,
}

#[derive(Clone, Debug, Default)]
pub struct ExtensionsResult {
    /// `(next_batch, events)`.
    pub to_device: Option<(String, Vec<Value>)>,
    pub e2ee: Option<E2eeResult>,
    pub account_data: Option<AccountDataResult>,
    /// Per room, the content of an `m.receipt` event (the unstable endpoint wraps it in one).
    pub receipts: BTreeMap<OwnedRoomId, Value>,
    pub typing: BTreeMap<OwnedRoomId, Vec<OwnedUserId>>,
    pub thread_subscriptions: Option<crate::thread_subscriptions::ThreadSubscriptionChanges>,
    /// Per user: what changed, or `None` when they no longer share a room in scope (MSC4262).
    pub profiles: BTreeMap<OwnedUserId, Option<ProfileDelta>>,
    /// Per room, the sticky events to deliver, oldest first (MSC4480).
    pub sticky: BTreeMap<OwnedRoomId, Vec<StoredEvent>>,
    /// Some room had more sticky events than its limit: the rest follows in the next
    /// responses, which therefore do not wait.
    pub sticky_pending: bool,
}

impl ExtensionsResult {
    fn is_quiet(&self) -> bool {
        self.to_device.as_ref().is_none_or(|(_, e)| e.is_empty())
            && self
                .e2ee
                .as_ref()
                .is_none_or(|e| e.changed.is_empty() && e.left.is_empty())
            && self
                .account_data
                .as_ref()
                .is_none_or(|a| a.global.is_empty() && a.rooms.is_empty())
            && self.receipts.is_empty()
            && self.typing.is_empty()
            && self
                .thread_subscriptions
                .as_ref()
                .is_none_or(crate::thread_subscriptions::ThreadSubscriptionChanges::is_empty)
            && self.profiles.is_empty()
            && self.sticky.is_empty()
            && !self.sticky_pending
    }
}

#[derive(Clone, Debug, Default)]
pub struct SlidingSyncResult {
    pub pos: String,
    pub lists: BTreeMap<String, u64>,
    pub rooms: BTreeMap<OwnedRoomId, RoomResult>,
    pub extensions: ExtensionsResult,
    /// Nothing changed since the previous position.
    pub quiet: bool,
}

// ------------------------------------------------------------------ connections

/// The two sliding sync endpoints: the unstable one (MSC4186 as first implemented,
/// `org.matrix.simplified_msc3575`) and `/v4/sync` (MSC4186 accepted, with its extension
/// MSCs). One engine serves both; the dialect decides the few places where they differ, and
/// connections of one are never taken up by the other.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum Dialect {
    #[default]
    Unstable,
    V4,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
struct ConnKey {
    dialect: Dialect,
    user: OwnedUserId,
    device: Option<OwnedDeviceId>,
    conn_id: String,
}

/// What a connection has been told about one room.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct RoomTrack {
    timeline_upto: i64,
    /// The position of the user's membership event that the connection was told about.
    membership_at: i64,
    /// In a snapshot it stands apart (see [`saved_rooms`]).
    #[serde(default, skip_serializing)]
    required_state: RequiredState,
    timeline_limit: usize,
    membership: MembershipState,
    notification_count: u64,
    highlight_count: u64,
    /// What `/v4/sync` showed of the room besides its timeline and state; `None` on the
    /// unstable endpoint, which does not compare these.
    shown: Option<Shown>,
    /// Fingerprint of the stripped state last sent for an invite, so the invite is sent again
    /// only when it changes. Without this an invited room was part of every response and the
    /// request never long-polled.
    invite: Option<u64>,
    /// The state this connection has of the room.
    state_given: Arc<StateGiven>,
}

/// What a `/v4/sync` connection was shown of a room besides its timeline and state: its name,
/// avatar and DM flag (so that it can be told when they change or go, see
/// `RoomResult::name_cleared`), and the lists it is in (so that it is told when the room moves
/// between them).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Shown {
    name: Option<String>,
    /// An avatar with an empty URL is none.
    avatar: Option<String>,
    is_dm: bool,
    /// A fingerprint of their names, which are as long as the client likes. A snapshot of format 1
    /// has none, so its rooms are sent once more with their lists.
    #[serde(default)]
    in_lists: u64,
}

impl Shown {
    fn of(r: &RoomResult) -> Self {
        let mut names = DefaultHasher::new();
        r.lists.hash(&mut names);
        Self {
            name: r.name.clone(),
            avatar: r.avatar.clone().filter(|a| !a.is_empty()),
            is_dm: r.is_dm,
            in_lists: names.finish(),
        }
    }
}

/// The state a connection has of one room: for each state key, the event it was sent as
/// required state.
///
/// Two things rest on it. State the connection has is not sent again, however often the
/// comparison of the room's state then and now comes up with it: in a room with two loose
/// ends (events of two servers that did not know of each other) that comparison keeps finding
/// the same change until the ends are tied, and an answer that repeated it each time would
/// never wait. And with lazily loaded members (`$LAZY`) it says whose membership the
/// connection has: someone it lacks gets theirs sent along when a timeline is about them, and
/// a change to someone it has is sent whether the timeline shows it or not.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct StateGiven(BTreeMap<String, BTreeMap<String, OwnedEventId>>);

/// Stands in [`StateGiven`] for the event of a key that the connection was told is gone.
fn no_event() -> &'static ruma::EventId {
    ruma::event_id!("$gone")
}

impl StateGiven {
    fn has_member(&self, user: &UserId) -> bool {
        self.0
            .get("m.room.member")
            .is_some_and(|members| members.contains_key(user.as_str()))
    }

    /// The state keys that the connection was given, with their types.
    fn keys(&self) -> impl Iterator<Item = (&str, &str)> {
        (self.0.iter()).flat_map(|(ty, keys)| keys.keys().map(|key| (ty.as_str(), key.as_str())))
    }

    /// The members whose membership the connection was given.
    fn members(&self) -> impl Iterator<Item = &str> {
        (self.0.get("m.room.member").into_iter()).flat_map(|m| m.keys().map(String::as_str))
    }

    /// Whether the connection has an event for `(ty, key)`.
    fn has_key(&self, ty: &str, key: &str) -> bool {
        self.0
            .get(ty)
            .and_then(|keys| keys.get(key))
            .is_some_and(|id| id != no_event())
    }

    /// What the connection has once it was told that these keys are gone. That is remembered:
    /// when the room has one of them again, the connection has another one, also where it is the
    /// event from before.
    fn without(given: &Arc<Self>, gone: &[(String, String)]) -> Arc<Self> {
        if gone.is_empty() {
            return Arc::clone(given);
        }
        let mut next = (**given).clone();
        for (ty, key) in gone {
            if let Some(had) = next.0.get_mut(ty).and_then(|keys| keys.get_mut(key)) {
                no_event().clone_into(had);
            }
        }
        Arc::new(next)
    }

    /// Whether the connection has exactly this event for its state key.
    fn has(&self, ev: &StoredEvent) -> bool {
        ev.pdu.state_tuple().is_some_and(|(ty, key)| {
            self.0
                .get(ty.to_string().as_str())
                .and_then(|keys| keys.get(key))
                .is_some_and(|id| id == ev.pdu.event_id())
        })
    }

    /// Whether the connection has an event for this state key, and it is another one.
    fn has_another(&self, entry: &CurrentStateEntry) -> bool {
        self.0
            .get(entry.event_type.to_string().as_str())
            .and_then(|keys| keys.get(&entry.state_key))
            .is_some_and(|id| *id != entry.event_id)
    }

    fn len(&self) -> usize {
        self.0.values().map(BTreeMap::len).sum()
    }

    /// What the connection has after it was sent `sent` on top of `given`. `about` and `user`
    /// are whose memberships are kept when there is too much to remember.
    fn with(
        given: Option<&Arc<Self>>,
        sent: &[StoredEvent],
        about: &HashSet<OwnedUserId>,
        user: &UserId,
    ) -> Arc<Self> {
        if sent.is_empty() {
            return given.cloned().unwrap_or_default();
        }
        let mut next = given.map_or_else(Self::default, |g| (**g).clone());
        for ev in sent {
            if let Some((ty, key)) = ev.pdu.state_tuple() {
                next.0
                    .entry(ty.to_string())
                    .or_default()
                    .insert(key.to_owned(), ev.pdu.event_id().to_owned());
            }
        }
        if next.len() > MAX_STATE_REMEMBERED {
            // Too much to remember. First the kinds of state that a client asked for with a
            // wildcard and that a room has no end of (the children of a space, the members
            // of a call): they are not remembered at all, and are sent again whenever the
            // comparison comes up with them, as everything was before this existed.
            next.0
                .retain(|ty, keys| ty == "m.room.member" || keys.len() <= MAX_STATE_PER_TYPE);
        }
        if next.len() > MAX_STATE_REMEMBERED
            && let Some(members) = next.0.get_mut("m.room.member")
        {
            // Then the memberships, except those of the people the newest timeline is about.
            let keep: HashSet<&str> = about.iter().map(|u| u.as_str()).collect();
            members.retain(|k, _| k == user.as_str() || keep.contains(k.as_str()));
        }
        Arc::new(next)
    }
}

/// An order-independent fingerprint of an invite's stripped state, and of the membership event
/// that is the invite (or knock): a new invite to the same room has the same stripped state
/// but is a new event, and must be sent again even when the connection never heard of the
/// leave in between (declined and forgotten at once, as matrix-sdk does: tracker #124).
fn invite_fingerprint(stripped: &[Value], membership_event: &ruma::EventId) -> u64 {
    let mut events: Vec<String> = stripped.iter().map(Value::to_string).collect();
    events.sort_unstable();
    let mut hasher = DefaultHasher::new();
    events.hash(&mut hasher);
    membership_event.as_str().hash(&mut hasher);
    hasher.finish()
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ConnState {
    seq: u64,
    token: SyncToken,
    #[serde(with = "saved_rooms")]
    rooms: HashMap<OwnedRoomId, RoomTrack>,
    list_counts: BTreeMap<String, u64>,
    /// The users whose profiles the profiles extension has handed out (MSC4262); `None` while
    /// the extension is off on this connection.
    profile_users: Option<BTreeSet<OwnedUserId>>,
    /// For each kick or ban of the user: whether it put them out as a member. Such rooms stay
    /// in the lists (MSC4186); what an event did never changes, so it is worked out once.
    put_out: HashMap<OwnedEventId, bool>,
    /// For each room in scope of the sticky events extension, the stream position up to which
    /// its sticky events were handed out (MSC4480); `None` while the extension is off.
    sticky_upto: Option<HashMap<OwnedRoomId, i64>>,
    /// What the account data, receipts and typing extensions have handed out, so that a room
    /// entering their scope, for the first time or again, gets what MSC4548, MSC4551 and
    /// MSC4508 say (see [`ScopeTrack`]). `None` while the extension is off.
    ///
    /// The unstable endpoint keeps less, as most of its rooms are where the connection is:
    /// only the rooms it has that this answer did not cover, with the position they were left
    /// at ([`NEVER`] for none; see [`ConnState::handed_out`]). `None` there also stands for a
    /// connection saved before this was kept: its rooms go on from the connection's position.
    account_data_upto: Option<ScopeTrack>,
    receipts_upto: Option<ScopeTrack>,
    /// The rooms in scope of the typing extension at this answer; on the unstable endpoint the
    /// rooms out of scope that have to be told who types when they come back, because that
    /// changed while they were out.
    typing_scope: Option<HashSet<OwnedRoomId>>,
    /// Taken back after a restart (see `SlidingSyncConnections::restore`): who was typing went
    /// with the old process, so the next answer tells every room in scope who types now, even
    /// nobody, instead of only what changed.
    #[serde(skip)]
    typing_reset: bool,
}

/// For each room that has been in scope of an extension on a connection: the stream position up
/// to which the room's data was handed out. A room in scope gets what changed after its
/// position; a room without an entry is entering scope for the first time and gets its initial
/// data; a room that drops out of scope keeps its entry as it was, so that when it comes back it
/// gets exactly what changed while it was out. The map grows at most to the user's rooms.
type ScopeTrack = HashMap<OwnedRoomId, i64>;

/// In a [`ScopeTrack`] of the unstable endpoint: the connection has the room, but was never given
/// the extension's data of it.
const NEVER: i64 = -1;

impl ConnState {
    /// On the unstable endpoint: the stream position up to which the connection was given a
    /// room's data by an extension, `None` for not at all. `left_at` holds the rooms the last
    /// answer did not cover; every other room the connection has is at that answer's position,
    /// `latest`.
    fn handed_out(
        &self,
        left_at: Option<&ScopeTrack>,
        latest: i64,
        room_id: &RoomId,
    ) -> Option<i64> {
        self.rooms.get(room_id)?;
        let at = left_at.and_then(|t| t.get(room_id)).copied();
        Some(at.unwrap_or(latest)).filter(|at| *at != NEVER)
    }
}

/// The last state the client acknowledged, and the one produced by the latest response (which
/// the client may still fail to receive, in which case it retries with the older position).
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct Connection {
    confirmed: Option<ConnState>,
    pending: Option<ConnState>,
    /// Chosen afresh whenever the connection starts over; every `pos` carries it, so that a
    /// position from before (or from another device's connection) is not taken for one of
    /// this connection's.
    nonce: String,
    /// How many requests were made on this connection. Only the newest may leave its state
    /// behind as `pending` (see `SlidingSyncConnections::store_pending`).
    requests: u64,
    /// When a request last came on this connection, on `SlidingSyncConnections::clock`: the
    /// one used longest ago goes first when there are too many.
    last_used: u64,
}

/// A connection's position as clients see it: `<sync token>~<nonce>~<number>`. The sync token
/// is the stream positions the answer covered, so the `pos` also serves where a `/sync` token
/// does (`/messages`, `/keys/changes`: their parsers stop at the `~`); the nonce ties it to the
/// connection as it was started; the number is the answer's on the connection.
fn format_pos(token: &SyncToken, nonce: &str, seq: u64) -> String {
    format!("{token}~{nonce}~{seq}")
}

/// The nonce and the number of a `pos` (see [`format_pos`]).
fn parse_pos(pos: &str) -> Option<(&str, u64)> {
    let mut parts = pos.rsplitn(3, '~');
    let seq = parts.next()?.parse().ok()?;
    let nonce = parts.next()?;
    parts.next()?;
    Some((nonce, seq))
}

/// At most this many connections per user and device, on both endpoints together (MSC4186:
/// servers SHOULD limit the connections per device). A client keeps one or two (the Rust SDK:
/// one for the room list, one for encryption); fifty leaves room for a client that starts new
/// ones without ending old ones, and keeps one device from filling the server.
const MAX_CONNECTIONS_PER_DEVICE: usize = 50;
/// At most this many connections in all. Past it, those used longest ago are dropped down to
/// [`CONNECTIONS_KEPT`]: the sort that finds them then runs once per thousand new connections.
const MAX_CONNECTIONS: usize = 10_000;
const CONNECTIONS_KEPT: usize = 9_000;

/// Per-connection state of every sliding sync client. A connection that is dropped to keep
/// within the limits is expired: a request with one of its positions gets `M_UNKNOWN_POS`.
#[derive(Debug)]
pub struct SlidingSyncConnections {
    conns: DashMap<ConnKey, Connection>,
    /// Ticks with every request, to tell which connection was used longest ago.
    clock: AtomicU64,
    per_device: usize,
    max_total: usize,
    kept: usize,
}

impl Default for SlidingSyncConnections {
    fn default() -> Self {
        Self::with_limits(
            MAX_CONNECTIONS_PER_DEVICE,
            MAX_CONNECTIONS,
            CONNECTIONS_KEPT,
        )
    }
}

/// The version of the format [`SlidingSyncConnections::snapshot`] writes. Bump it whenever what
/// a connection remembers changes shape or meaning (`ConnState` and everything in it): a file
/// of a later version is not taken back, nor one of before [`OLDEST_FORMAT`], and its clients start
/// over as after any restart. The test `snapshot_format_is_current` fails until this and its
/// fingerprint change together.
pub const SNAPSHOT_FORMAT: u32 = 2;
/// The oldest version that this build can still read: the first one, for which see [`saved_rooms`]
/// and [`Shown`].
const OLDEST_FORMAT: u32 = 1;

#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    format: u32,
    clock: u64,
    conns: Vec<(ConnKey, Connection)>,
}

#[derive(serde::Deserialize)]
struct SnapshotHead {
    format: u32,
}

impl SlidingSyncConnections {
    /// Every connection as it stands, for [`Self::restore`] in the next process. Taken when
    /// the server stops, after the last answers went out, so that a restart (a deploy) does
    /// not send every client back to the start with `M_UNKNOWN_POS`.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        let conns = self
            .conns
            .iter()
            .map(|c| (c.key().clone(), c.value().clone()))
            .collect();
        let snapshot = Snapshot {
            format: SNAPSHOT_FORMAT,
            clock: self.clock.load(Ordering::Relaxed),
            conns,
        };
        serde_json::to_vec(&snapshot).unwrap_or_default()
    }

    /// Takes back the connections a previous process saved with [`Self::snapshot`], so that
    /// their clients carry on from their positions. `now` is the current position of every
    /// stream. Returns how many were taken back, or why none were: a file of another format,
    /// or one with a position past `now` in a stream the database keeps (the database is older
    /// than the file, so what the connections were told is not in it). Typing state went with
    /// the old process: each connection's next answer tells its rooms who types now.
    ///
    /// # Errors
    ///
    /// When the file is unreadable, of another format, or ahead of the database; nothing is
    /// taken back then.
    pub fn restore(&self, bytes: &[u8], now: &SyncToken) -> std::result::Result<usize, String> {
        let head: SnapshotHead =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        if !(OLDEST_FORMAT..=SNAPSHOT_FORMAT).contains(&head.format) {
            return Err(format!(
                "format {} where this build reads {OLDEST_FORMAT} to {SNAPSHOT_FORMAT}",
                head.format
            ));
        }
        let snapshot: Snapshot =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        let ahead = |t: &SyncToken| {
            t.events > now.events
                || t.account_data > now.account_data
                || t.receipts > now.receipts
                || t.to_device > now.to_device
                || t.device_lists > now.device_lists
                || t.thread_subscriptions > now.thread_subscriptions
                || t.profile > now.profile
        };
        let states = |c: &Connection| {
            c.confirmed
                .iter()
                .chain(c.pending.iter())
                .map(|s| s.token)
                .collect::<Vec<_>>()
        };
        if snapshot
            .conns
            .iter()
            .any(|(_, c)| states(c).iter().any(ahead))
        {
            return Err("a saved position is ahead of the database".into());
        }
        self.clock.fetch_max(snapshot.clock, Ordering::Relaxed);
        let taken = snapshot.conns.len();
        for (key, mut conn) in snapshot.conns {
            for state in conn.confirmed.iter_mut().chain(conn.pending.iter_mut()) {
                state.typing_reset = true;
            }
            self.conns.insert(key, conn);
        }
        Ok(taken)
    }

    fn with_limits(per_device: usize, max_total: usize, kept: usize) -> Self {
        Self {
            conns: DashMap::new(),
            clock: AtomicU64::new(0),
            per_device,
            max_total,
            kept,
        }
    }

    /// Makes room for a new connection `key`: drops the device's connections used longest ago
    /// while it has its fill, and when there are too many connections in all, those used
    /// longest ago of all of them.
    fn make_room_for(&self, key: &ConnKey) {
        let oldest_first = |mut found: Vec<(u64, ConnKey)>| {
            found.sort_unstable_by_key(|(used, _)| *used);
            found
        };
        let mine = oldest_first(
            self.conns
                .iter()
                .filter(|c| c.key().user == key.user && c.key().device == key.device)
                .map(|c| (c.last_used, c.key().clone()))
                .collect(),
        );
        let excess = (mine.len() + 1).saturating_sub(self.per_device);
        for (_, old) in mine.iter().take(excess) {
            self.conns.remove(old);
        }
        if self.conns.len() >= self.max_total {
            let all = oldest_first(
                self.conns
                    .iter()
                    .map(|c| (c.last_used, c.key().clone()))
                    .collect(),
            );
            let excess = all.len().saturating_sub(self.kept);
            for (_, old) in all.iter().take(excess) {
                self.conns.remove(old);
            }
        }
    }

    /// The state a request with position `pos` starts from, the request's number on its
    /// connection (to be handed back to `store_pending`) and the connection's nonce (for the
    /// answer's `pos`, see [`format_pos`]).
    fn resolve(
        &self,
        key: &ConnKey,
        pos: Option<&str>,
    ) -> Result<(Option<ConnState>, u64, String)> {
        let now = self.clock.fetch_add(1, Ordering::Relaxed) + 1;
        if pos.is_none() && !self.conns.contains_key(key) {
            self.make_room_for(key);
        }
        let mut entry = match pos {
            None => self.conns.entry(key.clone()).or_default(),
            // A position of a connection that is not there (expired, dropped, never made)
            // makes none.
            Some(_) => self
                .conns
                .get_mut(key)
                .ok_or_else(|| unknown_pos("no such connection"))?,
        };
        let conn = &mut *entry;
        conn.requests += 1;
        conn.last_used = now;
        let request = conn.requests;
        match pos {
            None => {
                conn.confirmed = None;
                conn.pending = None;
                conn.nonce = asaroton_auth::generate_session_id()
                    .chars()
                    .take(8)
                    .collect();
                Ok((None, request, conn.nonce.clone()))
            }
            Some(p) => {
                let (nonce, seq) = parse_pos(p).ok_or_else(|| unknown_pos("not a position"))?;
                if conn.nonce.is_empty() || nonce != conn.nonce {
                    // A request without a position on this connection started it over.
                    return Err(unknown_pos("the connection was started over"));
                }
                if conn.pending.as_ref().is_some_and(|s| s.seq == seq) {
                    conn.confirmed = conn.pending.take();
                } else if conn.confirmed.as_ref().is_some_and(|s| s.seq == seq) {
                    conn.pending = None;
                } else {
                    return Err(unknown_pos("older than the last two answers"));
                }
                Ok((conn.confirmed.clone(), request, conn.nonce.clone()))
            }
        }
    }

    /// Drops connection `key` when working out an answer ended in `M_UNKNOWN_POS` (the
    /// connection expires, see `MAX_RECEIPTS_BACKLOG`), so that none of its positions works
    /// any more.
    fn expire_on(&self, key: &ConnKey, error: &Error) {
        if matches!(
            error,
            Error::Matrix {
                kind: ruma::api::error::ErrorKind::UnknownPos,
                ..
            }
        ) {
            self.conns.remove(key);
        }
    }

    /// Remembers what the answer to request number `request` tells the client, unless a
    /// newer request has been made on the connection in the meantime. A client that gives up
    /// on a waiting request and asks again is answered by the new one; the old one may still
    /// be running here (behind a reverse proxy it is not dropped), and when it finishes its
    /// answer goes nowhere. Were its state kept, the client's next position would confirm
    /// events and state that it was never sent.
    ///
    /// A connection that was dropped meanwhile (see [`Self::make_room_for`]) stays dropped, and
    /// one started anew under the same key (another `nonce`) is not given the old one's state.
    fn store_pending(&self, key: &ConnKey, state: ConnState, request: u64, nonce: &str) {
        if let Some(mut conn) = self.conns.get_mut(key)
            && conn.requests == request
            && conn.nonce == nonce
        {
            conn.pending = Some(state);
        }
    }
}

/// A to-device `since` on `/v4/sync` (MSC4538): what looks like a `next_batch` of a server, else
/// `M_INVALID_PARAM`. None given: nothing delivered yet. One that is ahead of this server is no
/// error: the client would send it again and again (see [`delivered_up_to`]).
fn to_device_since(since: Option<&str>) -> Result<i64> {
    let Some(s) = since else {
        return Ok(0);
    };
    s.parse::<i64>().ok().filter(|n| *n >= 0).ok_or_else(|| {
        Error::invalid_param("The to-device since is not a position this server gave out.")
    })
}

/// `M_UNKNOWN_POS`, saying `why` the position is not taken. The request log keeps this text
/// for `M_UNKNOWN_POS` (and only for it), so that a run of them can be traced to its cause: a
/// connection that is gone (expired, dropped to keep within the limits, or never made), one that
/// a request without a position started over (two processes of one client on one connection),
/// or a position older than the last two answers.
fn unknown_pos(why: &str) -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::UnknownPos,
        http::StatusCode::BAD_REQUEST,
        format!("Unknown or expired sliding sync position: {why}."),
    )
}

// ------------------------------------------------------------------ selection

/// What the `spaces`, `tags` and `not_tags` filters look at, read once per request and only
/// when some list asks for them.
#[derive(Default)]
struct UserFacts {
    /// The tags of each room the user has tagged.
    tags: HashMap<OwnedRoomId, HashSet<String>>,
    /// For each space a list names and the user has joined: the rooms it names as children.
    space_children: HashMap<OwnedRoomId, HashSet<OwnedRoomId>>,
}

impl ListFilters {
    /// Whether these go by the encryption or the type of a room.
    fn by_kind(&self) -> bool {
        self.is_encrypted.is_some() || self.room_types.is_some() || !self.not_room_types.is_empty()
    }

    fn matches(&self, m: &Membership, kind: &RoomKind, is_dm: bool, user: &UserFacts) -> bool {
        if self.is_dm.is_some_and(|v| v != is_dm) {
            return false;
        }
        // A space the user has not joined, or does not know, names no rooms here: a filter
        // whose spaces are all like that leaves the list empty (open question 7 of the v4
        // plan: the filter is not dropped).
        if !self.spaces.is_empty()
            && !self.spaces.iter().any(|space| {
                user.space_children
                    .get(space)
                    .is_some_and(|children| children.contains(&m.room_id))
            })
        {
            return false;
        }
        let tags = user.tags.get(&m.room_id);
        let tagged = |t: &String| tags.is_some_and(|have| have.contains(t));
        if self.not_tags.iter().any(tagged) {
            return false;
        }
        if !self.tags.is_empty() && !self.tags.iter().any(tagged) {
            return false;
        }
        if self.is_encrypted.is_some_and(|v| v != kind.encrypted) {
            return false;
        }
        if self
            .is_invite
            .is_some_and(|v| v != (m.membership == MembershipState::Invite))
        {
            return false;
        }
        if let Some(types) = &self.room_types
            && !types.contains(&kind.room_type)
        {
            return false;
        }
        !self.not_room_types.contains(&kind.room_type)
    }
}

/// A room to report, with the union of every list's and subscription's demands on it.
struct RoomSelection {
    room_id: OwnedRoomId,
    membership: Membership,
    required_state: RequiredState,
    timeline_limit: usize,
    lists: Vec<String>,
    subscribed: bool,
}

impl ExtensionScope {
    fn applies(&self, room: &RoomSelection) -> bool {
        self.applies_to(&room.room_id, &room.lists, room.subscribed)
    }

    /// Whether the extension covers a room that is in `lists` and, when `subscribed`, among
    /// the request's room subscriptions.
    fn applies_to(&self, room_id: &RoomId, lists: &[String], subscribed: bool) -> bool {
        // Each of the two is "all of them" when it is left out (MSC4186): a request that names
        // only `rooms` still means the rooms of every list, and the other way round. `*` in
        // `lists` says the same in so many words.
        let in_a_wanted_list = match &self.lists {
            None => !lists.is_empty(),
            Some(wanted) => lists
                .iter()
                .any(|n| wanted.contains(n) || wanted.iter().any(|w| w == "*")),
        };
        if in_a_wanted_list || (self.rooms.is_none() && subscribed) {
            return true;
        }
        if let Some(r) = &self.rooms {
            for e in r {
                match e {
                    ScopeRoom::AllSubscribed if subscribed => return true,
                    ScopeRoom::Room(id) if id == room_id => return true,
                    ScopeRoom::Subscribed(id) if subscribed && id == room_id => return true,
                    _ => {}
                }
            }
        }
        false
    }
}

/// The positions of a list that `ranges` cover, as ranges that do not touch each other: a room is
/// taken once for a list, however many of its ranges it is in. A range that ends before it starts
/// covers none.
fn merged(ranges: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut sorted: Vec<(u64, u64)> = (ranges.iter().copied())
        .filter(|(start, end)| start <= end)
        .collect();
    sorted.sort_unstable();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (start, end) in sorted {
        match out.last_mut() {
            Some(last) if start <= last.1.saturating_add(1) => last.1 = last.1.max(end),
            _ => out.push((start, end)),
        }
    }
    out
}

/// Adds a list's or a subscription's demand on a room. Called at most once for each list and room.
fn select(
    selections: &mut BTreeMap<OwnedRoomId, RoomSelection>,
    m: &Membership,
    required_state: &RequiredState,
    timeline_limit: usize,
    list: Option<&str>,
    subscribed: bool,
) {
    let e = selections
        .entry(m.room_id.clone())
        .or_insert_with(|| RoomSelection {
            room_id: m.room_id.clone(),
            membership: m.clone(),
            required_state: RequiredState::default(),
            timeline_limit: 0,
            lists: Vec::new(),
            subscribed: false,
        });
    e.required_state.extend(required_state);
    e.timeline_limit = e.timeline_limit.max(timeline_limit);
    if let Some(l) = list {
        e.lists.push(l.to_owned());
    }
    e.subscribed |= subscribed;
}

/// Whether a state event is wanted by a room's `required_state`. `lazy_member` says whose
/// membership lazy loading wants, beside the user's own.
fn required_state_matches(
    wanted: &RequiredState,
    ev: &StoredEvent,
    user: &UserId,
    lazy_member: impl Fn(&UserId) -> bool,
) -> bool {
    let Some((ty, key)) = ev.pdu.state_tuple() else {
        return false;
    };
    wanted.matches(&ty.to_string(), key, user, lazy_member)
}

/// Whether the room's name and its avatar went since the connection was shown the room
/// (`shown_before`): it had one, and `out` has none. An avatar with an empty URL is none.
fn cleared(shown_before: Option<&Shown>, out: &RoomResult) -> (bool, bool) {
    let set = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.is_empty());
    shown_before.map_or((false, false), |t| {
        (
            set(&t.name) && !set(&out.name),
            set(&t.avatar) && !set(&out.avatar),
        )
    })
}

/// The most receipts a room is sent as what changed since its position in the receipts
/// extension on `/v4/sync`. A room that was out of scope for long, or a client that was away for
/// long, can have a backlog as large as the room's full receipts (one per member, receipt type
/// and thread), which is what MSC4551 keeps out of a room's first entry. A hundred covers a room
/// with a few dozen active readers coming back after a while.
///
/// Past it the connection expires (`M_UNKNOWN_POS`), as MSC4551 has it: a server that does not
/// send every receipt that changed while a room was out MUST NOT send only some of them, and
/// expires the connection instead. The cost is the client's: it starts the connection over, and
/// every room in scope gets its initial receipts again.
const MAX_RECEIPTS_BACKLOG: usize = 100;

/// The joined rooms among those a connection has. A room it knows as not joined needs no position
/// for receipts and typing: it starts over when the user joins.
fn joined(tracks: &HashMap<OwnedRoomId, RoomTrack>) -> impl Iterator<Item = &OwnedRoomId> {
    tracks
        .iter()
        .filter(|(_, t)| t.membership == MembershipState::Join)
        .map(|(room_id, _)| room_id)
}

/// When the rooms of a connection were asked with more different `required_state` than `most`
/// weighs, those that the answer did not cover are forgotten: such a room is new to the connection
/// when it comes back. What is left was asked in this request, which has the same bound.
fn keep_within(
    most: usize,
    tracks: &mut HashMap<OwnedRoomId, RoomTrack>,
    covered: impl Fn(&RoomId) -> bool,
) {
    if Specs::of_rooms(tracks.values()).weight() > most {
        tracks.retain(|room_id, _| covered(room_id));
    }
}

/// On the unstable endpoint: where the rooms that an answer did not cover (`covered`) stay
/// behind, so that a room that comes back gets what changed since (see [`ConnState::handed_out`],
/// which `at` is).
fn left_behind<'a>(
    rooms: impl Iterator<Item = &'a OwnedRoomId>,
    covered: impl Fn(&RoomId) -> bool,
    at: impl Fn(&RoomId) -> Option<i64>,
) -> ScopeTrack {
    rooms
        .filter(|r| !covered(r))
        .map(|r| (r.clone(), at(r).unwrap_or(NEVER)))
        .collect()
}

/// How many heroes a room without a name gets.
const MAX_HEROES: usize = 5;

/// Which memberships make a hero, those that go first before the others. On `/v4/sync`
/// (MSC4186): the joined members first, then the invited, then those who left or were banned, as
/// for `m.heroes` in `/v3/sync`. The unstable endpoint takes joined and invited members alike,
/// in the order they came, and nobody who left.
fn hero_tiers(dialect: Dialect) -> &'static [&'static [&'static str]] {
    match dialect {
        Dialect::Unstable => &[&["join", "invite"]],
        Dialect::V4 => &[&["join"], &["invite"], &["leave", "ban"]],
    }
}

/// A state event as an entry of the state.
fn state_entry(ev: &StoredEvent) -> Option<CurrentStateEntry> {
    let (event_type, state_key) = ev.pdu.state_tuple()?;
    Some(CurrentStateEntry {
        event_type,
        state_key: state_key.to_owned(),
        event_id: ev.pdu.event_id().to_owned(),
    })
}

/// Whether lazy loading sends every membership that changed since the last answer, beside
/// those of the people the timeline is about (MSC4186, rule 3): only on `/v4/sync`, and only
/// for an answer that goes on from the last one (not `full`: a room sent anew or with more
/// state) with no gap in its timeline. A timeline limit of 0 never shows whether there was a
/// gap, so it does not count as without one: a room that sat in such a list for days would
/// get every membership change of those days.
fn sends_every_membership_change(
    dialect: Dialect,
    full: bool,
    timeline_limit: usize,
    limited: bool,
) -> bool {
    dialect == Dialect::V4 && !full && timeline_limit > 0 && !limited
}

/// Whom a timeline is about: whoever sent one of its events, and whoever one of its
/// membership events is about (the person invited, removed or banned).
fn timeline_members(events: &[StoredEvent]) -> HashSet<OwnedUserId> {
    let mut members: HashSet<OwnedUserId> =
        events.iter().map(|e| e.pdu.sender().to_owned()).collect();
    members.extend(
        events
            .iter()
            .filter(|e| e.pdu.event_type() == &TimelineEventType::RoomMember)
            .filter_map(|e| e.pdu.state_key())
            .filter_map(|key| OwnedUserId::try_from(key).ok()),
    );
    members
}

// ------------------------------------------------------------------ the sync

impl Services {
    /// Takes back the sliding sync connections the previous process saved when it stopped
    /// (see [`SlidingSyncConnections::restore`]).
    ///
    /// # Errors
    ///
    /// When the stream positions cannot be read, or the saved connections are not taken back.
    pub async fn restore_sliding_sync(&self, bytes: &[u8]) -> std::result::Result<usize, String> {
        let now = self.current_token().await.map_err(|e| e.to_string())?;
        self.sliding_sync.restore(bytes, &now)
    }

    /// One sliding sync request: resolve the connection position, compute the response, long
    /// poll when nothing changed, and remember what was sent.
    pub async fn sliding_sync(&self, req: SlidingSyncRequest) -> Result<SlidingSyncResult> {
        let began = std::time::Instant::now();
        let who = (
            req.user_id.clone(),
            req.device_id.clone(),
            req.conn_id.clone(),
            req.pos.clone(),
        );
        let answer = self.answer_sliding_sync(req).await;
        if let Err(e) = &answer {
            // A client that gets an error tends to ask again at once: a loop of failing syncs
            // (some client asked about 180 times a minute for three hours, tracker #159) is
            // seen only here, as an answered sync is logged where it is worked out.
            let (user, device, conn, from) = who;
            tracing::debug!(
                %user,
                device = %device.as_ref().map_or("-", |d| d.as_str()),
                conn = %conn.as_deref().unwrap_or(""),
                from = %from.as_deref().unwrap_or("-"),
                waited_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
                errcode = %e.to_error_json()["errcode"].as_str().unwrap_or("M_UNKNOWN"),
                error = %e,
                "sliding sync failed"
            );
        }
        answer
    }

    async fn answer_sliding_sync(&self, mut req: SlidingSyncRequest) -> Result<SlidingSyncResult> {
        if req.share_specs(Specs::default()).weight() > MAX_STATE_ASKED {
            return Err(Error::invalid_param(
                "The lists and room subscriptions ask for too much different state.",
            ));
        }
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

        let key = ConnKey {
            dialect: req.dialect,
            user: req.user_id.clone(),
            device: req.device_id.clone(),
            conn_id: req.conn_id.clone().unwrap_or_default(),
        };
        let began = std::time::Instant::now();
        let (base, request, nonce) = self.sliding_sync.resolve(&key, req.pos.as_deref())?;
        if let Some(b) = &base {
            req.share_specs(Specs::of_rooms(b.rooms.values()));
        }
        let mut rx = self.notifier.subscribe();
        let (mut result, mut state) = self
            .compute_sliding_sync(&req, base.as_ref())
            .await
            .inspect_err(|e| self.sliding_sync.expire_on(&key, e))?;
        if base.is_some() && result.quiet && !req.timeout.is_zero() {
            let user_id = req.user_id.clone();
            // Without lists and subscriptions a connection hears of a room only that the user is out
            // of it, which is news of the user, and who came or went: their devices, or profiles.
            let for_rooms = !req.lists.is_empty() || !req.room_subscriptions.is_empty();
            let for_members = req.extensions.e2ee || req.extensions.profiles.is_some();
            let deadline = tokio::time::Instant::now() + req.timeout;
            // Wake on anything that might matter; unrelated wake-ups just loop until the
            // deadline.
            for _ in 0..20 {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                // Device-list changes show only through the e2ee extension, and only those of
                // the user and of people sharing a joined room; presence is never part of a
                // sliding sync answer. Anybody's woke every waiting connection on a busy server,
                // up to the 20 wake-ups and an early empty answer (tracker #133).
                // Nor is a room that the user is out of: it stays as it was when they went. Which
                // those are is asked anew each time, as they can come back while this waits.
                let rooms: HashSet<OwnedRoomId> = self
                    .memberships_for_sync(&user_id, base.as_ref().map(|b| b.token))
                    .await?
                    .into_iter()
                    .filter(|m| {
                        !matches!(m.membership, MembershipState::Leave | MembershipState::Ban)
                    })
                    .map(|m| m.room_id)
                    .collect();
                let read_at = state.token.events;
                let news = self.wait_for_news(&mut rx, remaining, &user_id, |n| match n {
                    Notification::RoomEvent { room_id, .. } => {
                        rooms.contains(room_id)
                            && (for_rooms || (for_members && self.members_moved(room_id, read_at)))
                    }
                    Notification::RoomEphemeral { room_id } => for_rooms && rooms.contains(room_id),
                    Notification::User { user_id: u } => *u == user_id,
                    Notification::DeviceLists(_) => req.extensions.e2ee,
                    Notification::Presence(_) => false,
                    // A profile change matters to a connection that hands out that user's
                    // profile (MSC4262).
                    Notification::Profile { user_id: u } => base
                        .as_ref()
                        .and_then(|b| b.profile_users.as_ref())
                        .is_some_and(|users| users.contains(u)),
                });
                // A server that stops answers with what it has: nothing.
                let woke = tokio::select! {
                    woke = news => woke,
                    () = self.closing.begun() => false,
                };
                if !woke {
                    break;
                }
                (result, state) = self
                    .compute_sliding_sync(&req, base.as_ref())
                    .await
                    .inspect_err(|e| self.sliding_sync.expire_on(&key, e))?;
                if !result.quiet {
                    break;
                }
            }
        }
        result.pos = format_pos(&state.token, &nonce, state.seq);
        // What each answer carried, by count: when a client reports that something did not
        // reach it, this says whether the server sent it (the bodies are logged nowhere).
        tracing::debug!(
            user = %req.user_id,
            device = %req.device_id.as_ref().map_or("-", |d| d.as_str()),
            dialect = ?req.dialect,
            conn = %key.conn_id,
            from = req.pos.as_deref().unwrap_or("-"),
            pos = %result.pos,
            waited_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
            quiet = result.quiet,
            rooms = result.rooms.len(),
            account_data = result
                .extensions
                .account_data
                .as_ref()
                .map_or(0, |a| a.global.len() + a.rooms.values().map(Vec::len).sum::<usize>()),
            // The account-data stream positions the answer covered, after `from` up to `upto`:
            // compared with the stream of a write ("global account data set"), they say
            // whether an answer should have carried it (tracker issue 56).
            ad_from = base.as_ref().map_or(0, |b| b.token.account_data),
            ad_upto = state.token.account_data,
            receipts = result.extensions.receipts.len(),
            typing = result.extensions.typing.len(),
            to_device = result
                .extensions
                .to_device
                .as_ref()
                .map_or(0, |(_, events)| events.len()),
            "sliding sync answered"
        );
        self.sliding_sync
            .store_pending(&key, state, request, &nonce);
        Ok(result)
    }

    /// Whether memberships of the room may have changed after stream position `since`, by whatever
    /// event: any event can bring the room's state together anew.
    fn members_moved(&self, room_id: &RoomId, since: i64) -> bool {
        (self.store.state_changed_since(room_id, since))
            .is_none_or(|changed| (changed.iter()).any(|(ty, _)| *ty == StateEventType::RoomMember))
    }

    async fn compute_sliding_sync(
        &self,
        req: &SlidingSyncRequest,
        base: Option<&ConnState>,
    ) -> Result<(SlidingSyncResult, ConnState)> {
        let now = self.current_token().await?;
        let since = base.map(|b| b.token);
        let user = &req.user_id;
        // Invites are hidden while the user refuses all invites, but for the server's own.
        let invites_blocked = self.invites_blocked(user).await?;
        let mut memberships: Vec<Membership> = self
            .memberships_for_sync(user, since)
            .await?
            .into_iter()
            // A forgotten room is not shown, except once to a connection that showed it before
            // the membership that ended it: that connection is told of the leave, or a room
            // declined or left and forgotten on another device (or while an answer was being
            // made) stays on it for good (tracker #125). The next answer leaves it out.
            .filter(|m| {
                !m.forgotten
                    || base
                        .and_then(|b| b.rooms.get(&m.room_id))
                        .is_some_and(|t| t.membership_at < m.stream_ordering)
            })
            .filter(|m| {
                !(invites_blocked
                    && m.membership == MembershipState::Invite
                    && !self.speaks_for_the_server(&m.sender))
            })
            .collect();
        // A room that `createRoom` is still writing is not shown yet: asked after the
        // memberships were read, as `rooms::making` explains. The room is new to the
        // connection when it does come, and is then sent in full.
        let unfinished = self.rooms_in_the_making.under_way(user);
        memberships.retain(|m| !unfinished.iter().any(|u| u.room_id == m.room_id));
        let ignored = self.ignore_list(user).await?;
        let direct = self.direct_rooms(user).await?;

        // Kicks and bans: whether each put the user out as a member (not a ban of someone who
        // was never in, nor a withdrawn invite or a refused knock).
        let mut put_out: HashMap<OwnedEventId, bool> = HashMap::new();
        let mut before_cache = HashMap::new();
        for m in &memberships {
            let by_other = match m.membership {
                MembershipState::Ban => true,
                MembershipState::Leave => m.sender != *user,
                _ => false,
            };
            if !by_other {
                continue;
            }
            let was_member = match base.and_then(|b| b.put_out.get(&m.event_id)) {
                Some(known) => *known,
                None => match self.store.get_event(&m.event_id).await? {
                    Some(ev) => {
                        self.membership_before(user, &ev, &mut before_cache).await? == "join"
                    }
                    None => false,
                },
            };
            put_out.insert(m.event_id.clone(), was_member);
        }

        // Recency: the newest event in each joined room.
        let joined_ids: Vec<OwnedRoomId> = memberships
            .iter()
            .filter(|m| m.membership == MembershipState::Join)
            .map(|m| m.room_id.clone())
            .collect();
        let latest = self.store.latest_stream_orderings(&joined_ids).await?;
        let recency = |m: &Membership| -> i64 {
            if m.membership == MembershipState::Join {
                latest.get(&m.room_id).copied().unwrap_or(m.stream_ordering)
            } else {
                m.stream_ordering
            }
        };
        let mut candidates: Vec<&Membership> = memberships
            .iter()
            .filter(|m| match m.membership {
                // A pending knock is in the lists too (as Synapse has it), as stripped state:
                // the knocker sees the room they asked to join, and later its answer.
                MembershipState::Join | MembershipState::Knock => true,
                MembershipState::Invite => !ignored.users.contains(&m.sender),
                // "Rooms the user has been kicked or banned from will always be included"
                // (MSC4186, Lists), when they were in it: otherwise a user who joins and is
                // put out before an answer sent the room as joined is never told. A room the
                // user left themselves is reported once, below, and then drops out.
                MembershipState::Leave | MembershipState::Ban => {
                    put_out.get(&m.event_id).copied().unwrap_or(false)
                }
                _ => false,
            })
            .collect();
        candidates.sort_by(|a, b| {
            recency(b)
                .cmp(&recency(a))
                .then_with(|| a.room_id.cmp(&b.room_id))
        });
        let mut filters = req.lists.values().filter_map(|l| l.filters.as_ref());
        let kinds = if filters.any(ListFilters::by_kind) {
            let ids: Vec<OwnedRoomId> = candidates.iter().map(|m| m.room_id.clone()).collect();
            self.store.room_kinds(&ids).await?
        } else {
            HashMap::new()
        };
        let plain = RoomKind::default();
        let user_facts = self.user_facts(user, req, &memberships).await?;

        // Lists, subscriptions, and rooms left since the last position (reported once more so
        // the client can drop them).
        let mut selections: BTreeMap<OwnedRoomId, RoomSelection> = BTreeMap::new();
        let mut list_counts: BTreeMap<String, u64> = BTreeMap::new();
        for (name, list) in &req.lists {
            let filtered: Vec<&Membership> = candidates
                .iter()
                .copied()
                .filter(|m| {
                    list.filters.as_ref().is_none_or(|f| {
                        f.matches(
                            m,
                            kinds.get(&m.room_id).unwrap_or(&plain),
                            direct.contains(&m.room_id),
                            &user_facts,
                        )
                    })
                })
                .collect();
            list_counts.insert(name.clone(), filtered.len() as u64);
            let required_state = RequiredState::of(&list.required_state);
            for (start, end) in merged(&list.ranges) {
                let start = usize::try_from(start).unwrap_or(usize::MAX);
                let end = usize::try_from(end).unwrap_or(usize::MAX);
                let take = end.saturating_sub(start).saturating_add(1);
                for m in filtered.iter().skip(start).take(take) {
                    select(
                        &mut selections,
                        m,
                        &required_state,
                        list.timeline_limit,
                        Some(name),
                        false,
                    );
                }
            }
        }
        for m in &memberships {
            if let Some(sub) = req.room_subscriptions.get(&m.room_id) {
                select(
                    &mut selections,
                    m,
                    &RequiredState::of(&sub.required_state),
                    sub.timeline_limit,
                    None,
                    true,
                );
            }
        }
        // A room the user left themselves is reported once more, outside the lists, and is
        // then dropped. MSC4186 keeps such a room in the server's list for the rest of the
        // connection once it was sent; Asaroton keeps its own treatment on both endpoints
        // (open question 2 of the v4 plan), so on `/v4/sync` it comes without `lists`.
        if let (Some(s), Some(b)) = (since, base) {
            for m in &memberships {
                if matches!(m.membership, MembershipState::Leave | MembershipState::Ban)
                    && m.stream_ordering > s.events
                    && !selections.contains_key(&m.room_id)
                    && let Some(t) = b.rooms.get(&m.room_id)
                {
                    select(
                        &mut selections,
                        m,
                        &t.required_state,
                        t.timeline_limit.max(1),
                        None,
                        false,
                    );
                }
            }
        }

        // Sticky events first: their senders count for the rooms' lazily loaded members.
        let sticky = match &req.extensions.sticky {
            Some(s) => Some(
                self.sticky_pick(user, s, &selections, base, now, &ignored.users)
                    .await?,
            ),
            None => None,
        };
        let no_one = HashSet::new();

        // Rooms.
        let rules = match req.dialect {
            Dialect::Unstable => self.unread_rules(user, now.thread_subscriptions).await?,
            Dialect::V4 => UnreadRules::default(),
        };
        let mut rooms: BTreeMap<OwnedRoomId, RoomResult> = BTreeMap::new();
        let mut tracks: HashMap<OwnedRoomId, RoomTrack> =
            base.map(|b| b.rooms.clone()).unwrap_or_default();
        for (room_id, sel) in &selections {
            let track = base.and_then(|b| b.rooms.get(room_id));
            let r = self
                .sliding_room(
                    req,
                    sel,
                    track,
                    now,
                    since,
                    &ignored,
                    rules,
                    direct.contains(room_id),
                    latest.get(room_id).copied(),
                    sticky
                        .as_ref()
                        .and_then(|p| p.senders.get(room_id))
                        .unwrap_or(&no_one),
                )
                .await?;
            if r.stale {
                continue;
            }
            let invite = r
                .invite_state
                .as_deref()
                .map(|stripped| invite_fingerprint(stripped, &sel.membership.event_id));
            let unchanged = track.is_some_and(|t| {
                !r.initial
                    && r.timeline.is_empty()
                    && !r.limited
                    && r.required_state.is_empty()
                    && t.invite == invite
                    && t.membership == sel.membership.membership
                    && match req.dialect {
                        Dialect::Unstable => {
                            t.notification_count == r.notification_count
                                && t.highlight_count == r.highlight_count
                        }
                        // `/v4/sync` has no notification counts (MSC4186; open question 9),
                        // and says when the name, the avatar or the DM flag change and when
                        // state is gone. An invite or a knock shows only its stripped state.
                        // A room that moved into another list, or out of one, is sent with
                        // its new `lists`, also when nothing else changed (open question 3 of
                        // the v4 plan): with the order kept on the server, the counts alone
                        // do not tell the client which room moved.
                        Dialect::V4 => {
                            let now = Shown::of(&r);
                            r.stubs.is_empty()
                                && t.shown.as_ref().is_some_and(|was| {
                                    was.in_lists == now.in_lists
                                        && (r.invite_state.is_some() || *was == now)
                                })
                        }
                    }
            });
            // With a `timeline_limit` of 0 the connection moves on past events that it is
            // neither sent nor told of with `limited`.
            let passed_over = sel.timeline_limit == 0
                && track
                    .zip(latest.get(room_id))
                    .is_some_and(|(t, newest)| *newest > t.timeline_upto);
            tracks.insert(
                room_id.clone(),
                RoomTrack {
                    // Not always this answer's position: a room the user is out of was read
                    // up to their leave, and a joined room may have been read further (see
                    // `sliding_room`). Reading on from the position would send those events
                    // a second time.
                    timeline_upto: r.read_upto,
                    membership_at: sel.membership.stream_ordering,
                    required_state: sel.required_state.clone(),
                    // The longest timeline the connection was given, so that dropping a
                    // subscription and taking it again does not send the same events twice.
                    // A room that starts over has been given what it is sent now, and so has
                    // a room sent with a gap (`limited`): the client holds the latest events
                    // from here on, not the older ones from before the gap (matrix-rust-sdk
                    // drops them), so a longer limit later has to send them again (MSC4186,
                    // "Changes to timeline_limit"; tracker #103). So has any limit after
                    // events were passed over: the client holds nothing up to here.
                    timeline_limit: if r.initial || r.limited || passed_over {
                        sel.timeline_limit
                    } else {
                        sel.timeline_limit
                            .max(track.map_or(0, |t| t.timeline_limit))
                    },
                    membership: sel.membership.membership.clone(),
                    notification_count: r.notification_count,
                    highlight_count: r.highlight_count,
                    shown: (req.dialect == Dialect::V4).then(|| Shown::of(&r)),
                    invite,
                    state_given: Arc::clone(&r.state_given),
                },
            );
            if !unchanged {
                rooms.insert(room_id.clone(), r);
            }
        }
        keep_within(MAX_STATE_ASKED, &mut tracks, |r| selections.contains_key(r));
        // Only asked for the rooms that are sent.
        let sent: Vec<OwnedRoomId> = (rooms.iter())
            .filter(|(_, r)| r.membership == MembershipState::Join)
            .map(|(room_id, _)| room_id.clone())
            .collect();
        let bumps = self.newest_bumps(&sent, now.events).await?;
        for (room_id, r) in &mut rooms {
            let at = (bumps.get(room_id).or_else(|| latest.get(room_id)).copied())
                .unwrap_or(selections[room_id].membership.stream_ordering);
            r.bump_stamp = u64::try_from(at).unwrap_or(0);
        }

        // Extensions.
        let mut ext = ExtensionsResult::default();
        // Whether a room is new to the connection, or starts over on it.
        let initial = |r: &RoomId| {
            base.is_none_or(|b| !b.rooms.contains_key(r)) || rooms.get(r).is_some_and(|r| r.initial)
        };
        let covered_when_joined = |scope: &ExtensionScope, r: &RoomId| {
            selections.get(r).is_some_and(|sel| {
                sel.membership.membership == MembershipState::Join && scope.applies(sel)
            })
        };
        let newly_joined: Vec<OwnedRoomId> = since
            .map(|s| {
                memberships
                    .iter()
                    .filter(|m| {
                        m.membership == MembershipState::Join && m.stream_ordering > s.events
                    })
                    .map(|m| m.room_id.clone())
                    .collect()
            })
            .unwrap_or_default();
        if let (Some(td), Some(device_id)) = (&req.extensions.to_device, &req.device_id) {
            let since_td: i64 = match req.dialect {
                // The unstable endpoint reads a `since` it cannot use as nothing delivered.
                Dialect::Unstable => (td.since.as_deref())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0),
                Dialect::V4 => to_device_since(td.since.as_deref())?,
            };
            let since_td = delivered_up_to(since_td, now.to_device);
            if since_td > 0 {
                self.store
                    .delete_to_device_messages_up_to(user, device_id, since_td)
                    .await?;
            }
            let limit = if td.limit == 0 {
                DEFAULT_TO_DEVICE_LIMIT
            } else {
                td.limit.min(MAX_TIMELINE_LIMIT)
            };
            let msgs = self
                .store
                .to_device_messages(user, device_id, since_td, now.to_device, limit)
                .await?;
            let next = if msgs.len() >= limit {
                msgs.last().map_or(now.to_device, |m| m.stream_id)
            } else {
                now.to_device
            };
            let events = msgs
                .into_iter()
                .map(|m| json!({ "type": m.event_type, "sender": m.sender, "content": m.content }))
                .collect();
            ext.to_device = Some((next.to_string(), events));
        }
        if req.extensions.e2ee
            && let Some(device_id) = &req.device_id
        {
            let (changed, left) = match since {
                Some(s) => {
                    let all_my_rooms = self.store.rooms_for_user(user, "join").await?;
                    let changed_in_my_rooms = self
                        .store
                        .memberships_changed_in_rooms(&all_my_rooms, s.events)
                        .await?;
                    self.device_list_updates(
                        user,
                        s,
                        now,
                        &memberships,
                        &newly_joined,
                        &all_my_rooms,
                        &changed_in_my_rooms,
                    )
                    .await?
                }
                None => (Vec::new(), Vec::new()),
            };
            ext.e2ee = Some(E2eeResult {
                changed,
                left,
                one_time_key_counts: self.one_time_key_counts(user, device_id).await?,
                unused_fallback_key_types: self
                    .unused_fallback_key_algorithms(user, device_id)
                    .await?,
            });
        }
        let mut account_data_upto = None;
        if let Some(scope) = &req.extensions.account_data
            && req.dialect == Dialect::V4
        {
            let (result, upto) = self
                .account_data_v4(
                    user,
                    scope,
                    &selections,
                    base.and_then(|b| b.account_data_upto.as_ref()),
                    since,
                    now,
                )
                .await?;
            ext.account_data = Some(result);
            account_data_upto = Some(upto);
        } else if let Some(scope) = &req.extensions.account_data {
            let ad_since = since.map_or(0, |s| s.account_data);
            let mut global = Vec::new();
            let mut per_room: BTreeMap<OwnedRoomId, Vec<Value>> = BTreeMap::new();
            let pr_stream = self.push_rules_stream_id(user).await?;
            if since.is_none() || (pr_stream > ad_since && pr_stream <= now.account_data) {
                global.push(
                    json!({ "type": "m.push_rules", "content": self.push_rules_account_data(user).await? }),
                );
            }
            // Rooms sent for the first time get all their account data, others what changed
            // since they last had it: a room that was out of scope is behind the connection.
            let left_at = base.and_then(|b| b.account_data_upto.as_ref());
            let handed_out = |r: &RoomId| base?.handed_out(left_at, ad_since, r);
            let covered = |r: &RoomId| selections.get(r).is_some_and(|sel| scope.applies(sel));
            let from = selections
                .keys()
                .filter(|r| covered(r))
                .map(|r| handed_out(r).filter(|_| !initial(r)).unwrap_or(0))
                .fold(ad_since, i64::min);
            for ad in self.store.account_data_since(user, from).await? {
                if ad.stream_id > now.account_data {
                    continue;
                }
                let after = match &ad.room_id {
                    None => ad_since,
                    Some(r) if covered(r) => handed_out(r).unwrap_or(0),
                    Some(_) => continue,
                };
                // A deletion (MSC3391) is only news to a connection that saw the data.
                let fresh = ad.stream_id > after && !(after == 0 && ad.is_deleted());
                let ev = json!({ "type": ad.data_type, "content": ad.content });
                match ad.room_id {
                    None if fresh => global.push(ev),
                    Some(r) if fresh || (initial(&r) && !ad.is_deleted()) => {
                        per_room.entry(r).or_default().push(ev);
                    }
                    _ => {}
                }
            }
            account_data_upto = Some(left_behind(tracks.keys(), covered, |r| {
                handed_out(r).filter(|_| !initial(r))
            }));
            ext.account_data = Some(AccountDataResult {
                global,
                rooms: per_room,
            });
        }
        if let Some(limit) = req.extensions.thread_subscriptions {
            let changes = self
                .thread_subscription_changes(
                    user,
                    since.map(|s| s.thread_subscriptions),
                    Some(now.thread_subscriptions + 1),
                    limit,
                    since.is_none(),
                )
                .await?;
            ext.thread_subscriptions = Some(changes);
        }
        let mut receipts_upto = None;
        if let Some(scope) = &req.extensions.receipts
            && req.dialect == Dialect::V4
        {
            let (receipts, upto) = self
                .receipts_v4(
                    user,
                    scope,
                    &selections,
                    &rooms,
                    base.and_then(|b| b.receipts_upto.as_ref()),
                    now,
                )
                .await?;
            ext.receipts = receipts;
            receipts_upto = Some(upto);
        } else if let Some(scope) = &req.extensions.receipts {
            let left_at = base.and_then(|b| b.receipts_upto.as_ref());
            // Up to where a room's receipts were handed out: a room that was out of scope is
            // behind the connection. `None` for a room that gets its first receipts.
            let handed_out = |r: &RoomId| {
                base?
                    .handed_out(left_at, since.map_or(0, |s| s.receipts), r)
                    .filter(|_| !initial(r))
            };
            let covered = |r: &RoomId| covered_when_joined(scope, r);
            for room_id in selections.keys().filter(|r| covered(r)) {
                let receipts: Vec<asaroton_store::Receipt> = if let Some(at) = handed_out(room_id) {
                    let mut changed = self.store.receipts_for_room(room_id, at).await?;
                    changed.extend(
                        self.receipts_on_expanded(room_id, rooms.get(room_id), at)
                            .await?,
                    );
                    changed
                } else {
                    // Receipts for the events the client is being shown. A room it already
                    // had, now covered for the first time, may show none: the user's own then
                    // say how far they read.
                    let had = !initial(room_id);
                    let ids: HashSet<OwnedEventId> = rooms
                        .get(room_id)
                        .map(|r| {
                            r.timeline
                                .iter()
                                .map(|e| e.pdu.event_id().to_owned())
                                .collect()
                        })
                        .unwrap_or_default();
                    self.store
                        .receipts_for_room(room_id, 0)
                        .await?
                        .into_iter()
                        .filter(|r| ids.contains(&r.event_id) || (had && r.user_id == *user))
                        .collect()
                };
                let content = receipts_content(receipts, user);
                if !content.is_empty() {
                    ext.receipts.insert(room_id.clone(), Value::Object(content));
                }
            }
            receipts_upto = Some(left_behind(joined(&tracks), covered, handed_out));
        }
        let mut typing_scope = None;
        let typing_reset = base.is_some_and(|b| b.typing_reset);
        if let Some(scope) = &req.extensions.typing
            && req.dialect == Dialect::V4
        {
            let (typing, in_scope) = self.typing_v4(
                scope,
                &selections,
                &rooms,
                base.and_then(|b| b.typing_scope.as_ref()),
                since,
                typing_reset,
            );
            ext.typing = typing;
            typing_scope = Some(in_scope);
        } else if let Some(scope) = &req.extensions.typing {
            let due = base.and_then(|b| b.typing_scope.as_ref());
            // Who types changed since the connection was last told.
            let changed = |r: &RoomId| {
                let told = since.filter(|_| !initial(r)).map_or(0, |s| s.typing);
                typing_reset
                    || due.is_some_and(|d| d.contains(r))
                    || self.typing.changed_since(r, told)
            };
            let covered = |r: &RoomId| covered_when_joined(scope, r);
            for room_id in selections.keys().filter(|r| covered(r) && changed(r)) {
                let users = self.typing.typing_users(room_id);
                if initial(room_id) && users.is_empty() {
                    continue;
                }
                ext.typing.insert(room_id.clone(), users);
            }
            typing_scope = Some(
                joined(&tracks)
                    .filter(|r| !covered(r) && changed(r))
                    .cloned()
                    .collect(),
            );
        }

        // The sticky events picked before the rooms, minus those the room's timeline carries.
        let sticky_upto = sticky.map(|pick| {
            for (room_id, events) in pick.events {
                let shown: HashSet<&ruma::EventId> = rooms
                    .get(&room_id)
                    .map(|r| r.timeline.iter().map(StoredEvent::event_id).collect())
                    .unwrap_or_default();
                let events: Vec<StoredEvent> = events
                    .into_iter()
                    .filter(|e| !shown.contains(e.event_id()))
                    .collect();
                if !events.is_empty() {
                    ext.sticky.insert(room_id, events);
                }
            }
            ext.sticky_pending = pick.pending;
            pick.upto
        });

        let mut profile_users = None;
        if let Some(p) = &req.extensions.profiles {
            let (delta, users) = self
                .profile_extension(user, p, &selections, base, now)
                .await?;
            ext.profiles = delta;
            profile_users = Some(users);
        }

        let quiet = base.is_some_and(|b| b.list_counts == list_counts)
            && rooms.is_empty()
            && ext.is_quiet();
        let seq = base.map_or(1, |b| b.seq + 1);
        let result = SlidingSyncResult {
            pos: seq.to_string(),
            lists: list_counts.clone(),
            rooms,
            extensions: ext,
            quiet,
        };
        let state = ConnState {
            seq,
            token: now,
            rooms: tracks,
            list_counts,
            profile_users,
            put_out,
            sticky_upto,
            account_data_upto,
            receipts_upto,
            typing_scope,
            typing_reset: false,
        };
        Ok((result, state))
    }

    /// The account data extension on `/v4/sync` (MSC4548). `previous` is what the connection
    /// was given (`None`: the extension is enabled for the first time, or again, or the request
    /// has no `pos`). Global account data: all of it the first time, afterwards what changed
    /// after `pos`. A room in scope: all its account data when it enters scope for the first
    /// time, afterwards what changed after its position (for a room coming back into scope,
    /// what changed while it was out); any membership counts. One entry per type.
    async fn account_data_v4(
        &self,
        user: &UserId,
        scope: &ExtensionScope,
        selections: &BTreeMap<OwnedRoomId, RoomSelection>,
        previous: Option<&ScopeTrack>,
        since: Option<SyncToken>,
        now: SyncToken,
    ) -> Result<(AccountDataResult, ScopeTrack)> {
        let global_from = match previous {
            Some(_) => since.map_or(0, |s| s.account_data),
            None => 0,
        };
        let from: HashMap<&OwnedRoomId, i64> = selections
            .iter()
            .filter(|(_, sel)| scope.applies(sel))
            .map(|(room_id, _)| {
                let at = previous.and_then(|p| p.get(room_id)).copied().unwrap_or(0);
                (room_id, at)
            })
            .collect();
        let lowest = from.values().copied().fold(global_from, i64::min);
        let mut global: Vec<Value> = Vec::new();
        let mut rooms: BTreeMap<OwnedRoomId, Vec<Value>> = BTreeMap::new();
        let pr_stream = self.push_rules_stream_id(user).await?;
        if previous.is_none() || (pr_stream > global_from && pr_stream <= now.account_data) {
            global.push(
                json!({ "type": "m.push_rules", "content": self.push_rules_account_data(user).await? }),
            );
        }
        for ad in self.store.account_data_since(user, lowest).await? {
            if ad.stream_id > now.account_data {
                continue;
            }
            let after = match &ad.room_id {
                None => global_from,
                Some(r) => match from.get(r) {
                    Some(at) => *at,
                    None => continue,
                },
            };
            // A deletion (MSC3391) is only news to a connection that saw the data. The push
            // rules come from their own table, above.
            if ad.stream_id <= after
                || (after == 0 && ad.is_deleted())
                || (ad.room_id.is_none() && ad.data_type == "m.push_rules")
            {
                continue;
            }
            let list = match ad.room_id {
                None => &mut global,
                Some(r) => rooms.entry(r).or_default(),
            };
            // One entry per type (MSC4548); the rows come oldest first.
            list.retain(|e| e.get("type").and_then(Value::as_str) != Some(ad.data_type.as_str()));
            list.push(json!({ "type": ad.data_type, "content": ad.content }));
        }
        let mut upto = previous.cloned().unwrap_or_default();
        for room_id in from.keys() {
            upto.insert((*room_id).clone(), now.account_data);
        }
        Ok((AccountDataResult { global, rooms }, upto))
    }

    /// The receipts extension on `/v4/sync` (MSC4551). Only joined rooms are in scope. A room
    /// entering scope for the first time (also when the extension is first enabled, and when
    /// the user rejoins: the room is `initial`) gets its initial receipts: everyone's on the
    /// events of this answer's timeline, and all the user's own. A room that was in scope gets
    /// what changed after its position, which for a room coming back into scope is what changed
    /// while it was out; when that is more than `MAX_RECEIPTS_BACKLOG`, the connection expires
    /// (an `M_UNKNOWN_POS` error). A room sent with an expanded timeline also gets the receipts
    /// on its timeline.
    /// Other users' private receipts are never sent. Returns bare `m.receipt` contents.
    async fn receipts_v4(
        &self,
        user: &UserId,
        scope: &ExtensionScope,
        selections: &BTreeMap<OwnedRoomId, RoomSelection>,
        rooms: &BTreeMap<OwnedRoomId, RoomResult>,
        previous: Option<&ScopeTrack>,
        now: SyncToken,
    ) -> Result<(BTreeMap<OwnedRoomId, Value>, ScopeTrack)> {
        let mut upto = previous.cloned().unwrap_or_default();
        let mut out = BTreeMap::new();
        for (room_id, sel) in selections {
            if sel.membership.membership != MembershipState::Join {
                // Out of scope; forgotten, so that a return to the room counts as a first
                // entry.
                upto.remove(room_id);
                continue;
            }
            if !scope.applies(sel) {
                continue;
            }
            let shown = rooms.get(room_id);
            let on_timeline: HashSet<&ruma::EventId> = shown
                .map(|r| r.timeline.iter().map(StoredEvent::event_id).collect())
                .unwrap_or_default();
            let at = previous
                .and_then(|p| p.get(room_id))
                .copied()
                .filter(|_| shown.is_none_or(|r| !r.initial));
            // What changed after the room's position, all of it or none: too much of it (see
            // `MAX_RECEIPTS_BACKLOG`) expires the connection.
            let backlog = match at {
                Some(at) => {
                    let changed: Vec<asaroton_store::Receipt> = self
                        .store
                        .receipts_for_room(room_id, at)
                        .await?
                        .into_iter()
                        .filter(|r| r.receipt_type != "m.read.private" || r.user_id == *user)
                        .collect();
                    if changed.len() > MAX_RECEIPTS_BACKLOG {
                        return Err(Error::matrix(
                            ruma::api::error::ErrorKind::UnknownPos,
                            http::StatusCode::BAD_REQUEST,
                            "Too many receipts changed since this position; start the \
                             connection over.",
                        ));
                    }
                    Some((at, changed))
                }
                None => None,
            };
            let receipts: Vec<asaroton_store::Receipt> = match backlog {
                None => self
                    .store
                    .receipts_for_room(room_id, 0)
                    .await?
                    .into_iter()
                    .filter(|r| r.user_id == *user || on_timeline.contains(&*r.event_id))
                    .collect(),
                Some((at, mut changed)) => {
                    changed.extend(self.receipts_on_expanded(room_id, shown, at).await?);
                    changed
                }
            };
            let content = receipts_content(receipts, user);
            if !content.is_empty() {
                out.insert(room_id.clone(), Value::Object(content));
            }
            upto.insert(room_id.clone(), now.receipts);
        }
        Ok((out, upto))
    }

    /// For a room sent with a longer timeline than before (`shown`): the receipts up to `at`
    /// that are on it. The connection has them as handed out, but the client got them without
    /// their events, or not at all.
    async fn receipts_on_expanded(
        &self,
        room_id: &RoomId,
        shown: Option<&RoomResult>,
        at: i64,
    ) -> Result<Vec<asaroton_store::Receipt>> {
        let Some(shown) = shown.filter(|r| r.expanded_timeline) else {
            return Ok(Vec::new());
        };
        let on_timeline: HashSet<&ruma::EventId> =
            shown.timeline.iter().map(StoredEvent::event_id).collect();
        let mut receipts = self.store.receipts_for_room(room_id, 0).await?;
        receipts.retain(|r| r.stream_id <= at && on_timeline.contains(&*r.event_id));
        Ok(receipts)
    }

    /// The typing extension on `/v4/sync` (MSC4508). Only joined rooms are in scope. A room
    /// entering scope (for the first time or again) gets its current typing state, left out
    /// when nobody types; a room that stays gets it when it changed after `pos`. Returns the
    /// rooms in scope as well.
    fn typing_v4(
        &self,
        scope: &ExtensionScope,
        selections: &BTreeMap<OwnedRoomId, RoomSelection>,
        rooms: &BTreeMap<OwnedRoomId, RoomResult>,
        previous: Option<&HashSet<OwnedRoomId>>,
        since: Option<SyncToken>,
        reset: bool,
    ) -> (
        BTreeMap<OwnedRoomId, Vec<OwnedUserId>>,
        HashSet<OwnedRoomId>,
    ) {
        let mut out = BTreeMap::new();
        let mut in_scope = HashSet::new();
        for (room_id, sel) in selections {
            if sel.membership.membership != MembershipState::Join || !scope.applies(sel) {
                continue;
            }
            in_scope.insert(room_id.clone());
            let entering = previous.is_none_or(|p| !p.contains(room_id))
                || rooms.get(room_id).is_some_and(|r| r.initial);
            if entering {
                let users = self.typing.typing_users(room_id);
                if !users.is_empty() {
                    out.insert(room_id.clone(), users);
                }
            } else if reset || since.is_some_and(|s| self.typing.changed_since(room_id, s.typing)) {
                out.insert(room_id.clone(), self.typing.typing_users(room_id));
            }
        }
        (out, in_scope)
    }

    /// The sticky events extension (MSC4480), picked before the rooms are worked out, so that
    /// their senders count as people the room's answer is about (lazily loaded members). For
    /// each joined room in scope: a room that enters scope (new on the connection or to the
    /// extension, the extension just enabled, the user newly joined) gets all its unexpired
    /// sticky events, any other the ones since its last position; the oldest `limit` of them,
    /// the rest in later responses. Those of ignored users are left out, and those of erased
    /// accounts that `user` would get redacted. Rooms that left scope are forgotten, so they
    /// get everything when they return.
    async fn sticky_pick(
        &self,
        user: &UserId,
        req: &StickyRequest,
        selections: &BTreeMap<OwnedRoomId, RoomSelection>,
        base: Option<&ConnState>,
        now: SyncToken,
        ignored: &HashSet<OwnedUserId>,
    ) -> Result<StickyPick> {
        let previous = base.and_then(|b| b.sticky_upto.as_ref());
        let limit = req.limit.clamp(1, STICKY_LIMIT_MAX);
        // Events that run out within a second are not handed out (they must have time left).
        let alive_at = asaroton_store::now_ts() + 1000;
        let mut pick = StickyPick::default();
        for (room_id, sel) in selections {
            if sel.membership.membership != MembershipState::Join || !req.scope.applies(sel) {
                continue;
            }
            // For a joined room this is `sliding_room`'s `initial`: the connection did not
            // have the room, or not as joined.
            let entering = base
                .and_then(|b| b.rooms.get(room_id))
                .is_none_or(|t| t.membership != MembershipState::Join);
            let after = match previous.and_then(|p| p.get(room_id)) {
                Some(&at) if !entering => at,
                _ => i64::MIN,
            };
            let fetched = self
                .store
                .sticky_events(room_id, alive_at, after, now.events, limit)
                .await?;
            let reached = fetched.len() >= limit;
            let delivered = match fetched.last() {
                Some(last) if reached => {
                    pick.pending = true;
                    last.stream_ordering
                }
                _ => now.events,
            };
            pick.upto.insert(room_id.clone(), delivered);
            let events: Vec<StoredEvent> = fetched
                .into_iter()
                .filter(|e| !ignored.contains(e.pdu.sender()))
                .collect();
            let events = self.without_erased_for(user, events).await?;
            if !events.is_empty() {
                pick.senders.insert(
                    room_id.clone(),
                    events.iter().map(|e| e.pdu.sender().to_owned()).collect(),
                );
                pick.events.insert(room_id.clone(), events);
            }
        }
        Ok(pick)
    }

    /// The profiles extension (MSC4262). Who: the local members of the joined rooms in scope
    /// (with no scope, everyone who shares a room with `user`, and `user`). A user the
    /// connection has not had yet gets every requested field that is set; one it has gets the
    /// fields that changed since its last position, with the new value or as removed; one that
    /// left the scope gets `None`. Returns the answer and the users the connection now has.
    /// Profiles of users on other servers are not known here, as in classic sync (MSC4429).
    async fn profile_extension(
        &self,
        user: &UserId,
        p: &ProfilesRequest,
        selections: &BTreeMap<OwnedRoomId, RoomSelection>,
        base: Option<&ConnState>,
        now: SyncToken,
    ) -> Result<(
        BTreeMap<OwnedUserId, Option<ProfileDelta>>,
        BTreeSet<OwnedUserId>,
    )> {
        let mut users: BTreeSet<OwnedUserId> = BTreeSet::new();
        let here = &self.config.server_name;
        if p.scope.lists.is_none() && p.scope.rooms.is_none() {
            users.extend(self.local_users_sharing_with(user).await?);
        } else {
            for (room_id, sel) in selections {
                if sel.membership.membership != MembershipState::Join || !p.scope.applies(sel) {
                    continue;
                }
                users.extend(
                    self.store
                        .members_of_server(room_id, here, i64::MAX)
                        .await?
                        .into_iter()
                        .map(|m| m.user_id),
                );
            }
        }

        let wanted = |field: &str| {
            p.fields
                .as_ref()
                .is_none_or(|f| f.iter().any(|x| x == field))
        };
        let value_of = |profile: &asaroton_store::User, field: &str| -> Option<Value> {
            match field {
                "displayname" => profile.display_name.clone().map(Value::String),
                "avatar_url" => profile.avatar_url.clone().map(Value::String),
                other => profile.profile_fields.get(other).cloned(),
            }
        };
        let previous = base.and_then(|b| b.profile_users.as_ref());
        let mut out: BTreeMap<OwnedUserId, Option<ProfileDelta>> = BTreeMap::new();

        for who in &users {
            if previous.is_some_and(|prev| prev.contains(who)) {
                continue;
            }
            let Some(profile) = self.store.get_user(who).await? else {
                continue;
            };
            let mut updated = BTreeMap::new();
            for field in ["displayname", "avatar_url"]
                .into_iter()
                .chain(profile.profile_fields.keys().map(String::as_str))
            {
                if wanted(field)
                    && let Some(v) = value_of(&profile, field)
                {
                    updated.insert(field.to_owned(), v);
                }
            }
            if !updated.is_empty() {
                out.insert(
                    who.clone(),
                    Some(ProfileDelta {
                        updated,
                        removed: Vec::new(),
                    }),
                );
            }
        }

        if let (Some(prev), Some(b)) = (previous, base) {
            let changed = self
                .store
                .profile_updates_between(b.token.profile, now.profile, p.fields.as_deref())
                .await?;
            let mut profiles: HashMap<OwnedUserId, Option<asaroton_store::User>> = HashMap::new();
            for (who, field) in changed {
                if !users.contains(&who) || !prev.contains(&who) {
                    continue;
                }
                if !profiles.contains_key(&who) {
                    profiles.insert(who.clone(), self.store.get_user(&who).await?);
                }
                let value = profiles
                    .get(&who)
                    .and_then(Option::as_ref)
                    .and_then(|profile| value_of(profile, &field));
                if let Some(delta) = out
                    .entry(who)
                    .or_insert_with(|| Some(ProfileDelta::default()))
                {
                    delta.removed.retain(|f| *f != field);
                    delta.updated.remove(&field);
                    match value {
                        Some(v) => {
                            delta.updated.insert(field, v);
                        }
                        None => delta.removed.push(field),
                    }
                }
            }
            for gone in prev.difference(&users) {
                out.insert(gone.clone(), None);
            }
        }
        Ok((out, users))
    }

    /// One room's entry: timeline and state since what the connection already has (or the
    /// most recent slice, for a room sent for the first time).
    #[allow(clippy::too_many_arguments)]
    async fn sliding_room(
        &self,
        req: &SlidingSyncRequest,
        sel: &RoomSelection,
        track: Option<&RoomTrack>,
        now: SyncToken,
        since: Option<SyncToken>,
        ignored: &IgnoreList,
        rules: UnreadRules,
        is_dm: bool,
        newest: Option<i64>,
        sticky_senders: &HashSet<OwnedUserId>,
    ) -> Result<RoomResult> {
        let user = &req.user_id;
        let room_id = &sel.room_id;
        let m = &sel.membership;
        // A room this connection has only been sent as an invitation or a knock starts over
        // when the user joins: all it got was stripped state, and now there is history to
        // read. Sent as an ordinary update, the join would look like the start of the room
        // and the client would have no token to page back with. Someone who comes back to a
        // room they had left starts over as well: what the connection has of the room is the
        // room as it was when they went, and what happened since is not all theirs to read.
        let initial = track.is_none_or(|t| {
            t.membership != MembershipState::Join && m.membership == MembershipState::Join
        });
        // The same for someone who came back and went again between two answers: the
        // connection knows them as gone, and they are gone, but by a later event than the
        // one it was told about, and in between they were a member. The room is theirs as it
        // was at this later leave.
        let back_and_gone = !initial
            && track.is_some_and(|t| {
                t.membership != MembershipState::Join
                    && matches!(m.membership, MembershipState::Leave | MembershipState::Ban)
                    && m.stream_ordering > t.membership_at
            })
            && self.left_as_member(room_id, user).await?;
        let initial = initial || back_and_gone;
        let mut out = RoomResult {
            lists: sel.lists.clone(),
            initial,
            is_dm,
            is_dm_changed: !initial
                && track
                    .and_then(|t| t.shown.as_ref())
                    .is_some_and(|s| s.is_dm != is_dm),
            read_upto: now.events,
            ..RoomResult::new(m.membership.clone())
        };
        // What the connection was given of the room as a room (not an invite's or a knock's
        // stripped state), for telling it that the name or the avatar went.
        let shown_before = track
            .filter(|t| {
                !initial
                    && !matches!(
                        t.membership,
                        MembershipState::Invite | MembershipState::Knock
                    )
            })
            .and_then(|t| t.shown.as_ref());
        // An invite or a pending knock shows the room's stripped state and nothing else: the
        // user is not in the room, so its timeline and state are not theirs to read. (A knock
        // used to fall through to the joined path below, which let anyone who could knock on
        // a room read it through a room subscription.)
        if matches!(
            m.membership,
            MembershipState::Invite | MembershipState::Knock
        ) {
            // `m` was read when this answer began; the user may have declined since (leave,
            // then forget, as matrix-sdk does) while it was being made. The stripped state below
            // is read now and would then hold that leave, served as an invite, which nothing
            // corrects once the room is forgotten (tracker #125). Only an invite or a knock that
            // still is the user's membership is served.
            let still = self.store.get_membership(room_id, user).await?;
            if still.as_ref().map(|now| &now.event_id) != Some(&m.event_id) {
                out.stale = true;
                return Ok(out);
            }
            let stripped = self.stripped_state(room_id, Some(user)).await?;
            // The room's name and avatar from what the user may see of it (clients name an
            // invited or knocked room from these, as from a joined room's).
            let content_of = |ty: &str, field: &str| {
                stripped
                    .iter()
                    .find(|e| e.get("type").and_then(Value::as_str) == Some(ty))
                    .and_then(|e| e.get("content")?.get(field)?.as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            };
            out.name = content_of("m.room.name", "name");
            out.avatar = content_of("m.room.avatar", "url");
            out.invite_state = Some(stripped);
            return Ok(out);
        }
        // Anything but `join` from here on is a room the user is no longer in (left, kicked or
        // banned). Such a room is frozen at the membership event that took them out: the
        // timeline ends there, and so do its state, name and avatar.
        let left = m.membership != MembershipState::Join;
        // The room is shown as of one point, the same for its timeline and its state, at
        // which the user is in it as the answer says: the answer's position, or the user's
        // membership if that came later (the memberships are read after the position). A
        // room sent for the first time goes on to its newest event as read with the
        // memberships, so that a room `createRoom` just finished comes whole. A change that
        // commits while the answer is built comes in the next one, timeline and state
        // together; were the state read as it is by then, a leave could reach
        // `required_state` in this answer and be held back from the next, which reports the
        // room as left (tracker #104).
        let upper = if left {
            m.stream_ordering
        } else if initial {
            now.events.max(m.stream_ordering).max(newest.unwrap_or(0))
        } else {
            now.events.max(m.stream_ordering)
        };
        out.read_upto = now.events.max(upper);
        let lower = if initial {
            None
        } else {
            track.map(|t| t.timeline_upto)
        };
        // The client now asks for a longer timeline than this connection was given for the
        // room (typically a subscription to a room it knows from a list): send the newest
        // events again, up to the new limit, instead of only what is new.
        let limit = sel.timeline_limit.min(MAX_TIMELINE_LIMIT);
        let widened = !initial
            && !left
            && track.is_some_and(|t| limit > t.timeline_limit.min(MAX_TIMELINE_LIMIT));
        let timeline_lower = if widened { None } else { lower };

        // Timeline: the newest `limit` events in (timeline_lower, upper], oldest first.
        let mut events: Vec<StoredEvent> = Vec::new();
        let mut more = false;
        if limit > 0 {
            let mut newest = self
                .newest_events(room_id, timeline_lower, upper, limit, |ev| {
                    !sent_by_ignored(ev, &ignored.users)
                })
                .await?;
            self.cut_at_gap(room_id, timeline_lower, upper, &mut newest)
                .await?;
            events = newest.events;
            more = newest.more;
            events.reverse();
            // History visibility: under `invited` or `joined` a member does not see what was
            // said before they were invited or joined.
            events = self.filter_history_visible(user, events).await?;
            // A leave stored as an outlier is not in the timeline query's result.
            if left
                && !events.iter().any(|e| {
                    e.pdu.event_type() == &TimelineEventType::RoomMember
                        && e.pdu.state_key() == Some(user.as_str())
                })
                && let Some(ev) = self.membership_event(m).await?
                && ev.outlier
            {
                events.push(ev);
            }
        }
        out.limited = more;
        out.expanded_timeline = widened && !events.is_empty();
        // Every timeline with events carries the token to page back from, as Synapse and the
        // classic sync give it: a client that emptied its cache of the room (the Rust SDK does
        // so for every room when the ignore list changes) otherwise takes the next message for
        // the start of the room and never loads what came before (tracker #131).
        if let Some(first) = events.first() {
            out.prev_batch = Some(StreamToken(first.stream_ordering - 1).to_string());
        } else if more {
            // Something is left out and nothing shown: the client pages back from the end.
            out.prev_batch = Some(StreamToken(upper).to_string());
        }
        // Events newer than the client's position are live, also in a room that is sent in
        // full: a room that enters a list because of a new message carries that message next
        // to older ones.
        if let Some(s) = since {
            out.num_live = events
                .iter()
                .filter(|e| e.stream_ordering > s.events)
                .count() as u64;
        }
        // The user's own events: `unsigned.delay_id` for those sent from a delayed event (to
        // every device), otherwise `unsigned.transaction_id` for the device that sent them.
        let own: Vec<OwnedEventId> = events
            .iter()
            .filter(|ev| ev.pdu.sender() == user)
            .map(|ev| ev.pdu.event_id().to_owned())
            .collect();
        out.delay_ids = self.store.delay_ids_for_events(user, &own).await?;
        if let Some(device_id) = &req.device_id {
            let without_delay: Vec<OwnedEventId> = own
                .iter()
                .filter(|id| !out.delay_ids.contains_key(*id))
                .cloned()
                .collect();
            out.txn_ids.extend(
                self.store
                    .get_event_txn_ids(&without_delay, user, Some(device_id))
                    .await?,
            );
        }

        // Required state: from the whole current state for a first request; afterwards the
        // changes since the last position, and for a request that asks for more state than
        // before the state that is newly asked for. Events the timeline also carries are
        // included either way, as Synapse does: the Rust SDK reads room state from
        // `required_state` only and ignores state events in the timeline.
        let newly_asked = track
            .filter(|_| !initial)
            .map(|t| sel.required_state.beyond(&t.required_state))
            .filter(|asked| !asked.is_empty());
        let noted = lower
            .filter(|_| !left)
            .and_then(|l| self.store.state_changed_since(room_id, l));
        // Where it is not known what changed, reading all that is asked for costs less than
        // comparing the state with that of the last position.
        let full = initial || (newly_asked.is_some() && noted.is_none());
        // What the connection has of the room's state. A room that starts over starts with
        // nothing.
        let given = track.filter(|_| !initial).map(|t| &t.state_given);
        // Lazily loaded members: the people this timeline is about, and the people the
        // connection was given before, whose changes it gets from then on.
        // Senders of sticky events count as timeline senders (MSC4480).
        let mut about = timeline_members(&events);
        about.extend(sticky_senders.iter().cloned());
        let lazy = sel.required_state.loads_members_lazily();
        // `/v4/sync` adds a third kind (see `sends_every_membership_change`). The pool of an
        // answer that is not full holds only what changed.
        let goes_on = !initial && newly_asked.is_none();
        let every_change = sends_every_membership_change(req.dialect, !goes_on, limit, more);
        let lazy_member = |u: &UserId| {
            every_change || about.contains(u) || given.is_some_and(|g| g.has_member(u))
        };
        // The state group right after the leave, for someone who left as a member. After a
        // declined invite or a withdrawn knock the user was never in the room and there is no
        // state to show.
        let leave_state = if left && self.left_as_member(room_id, user).await? {
            self.store
                .room_events_in_range(room_id, upper + 1, None, Direction::Backwards, 1)
                .await?
                .first()
                .and_then(|e| e.state_group)
        } else {
            None
        };
        // State the connection has that the room no longer has, for `/v4/sync`'s stubs. A
        // room the user is out of is shown as it was at their leave, and gets none.
        let stub_given = given.filter(|_| req.dialect == Dialect::V4 && !left);
        let mut gone: Vec<(String, String)> = Vec::new();
        let pool: Vec<StoredEvent> = if sel.required_state.is_empty() {
            Vec::new()
        } else if left {
            match (leave_state, lower) {
                (Some(group), _) if full => {
                    let state = self.store.state_at_group(group).await?;
                    let asked: Vec<OwnedEventId> = (state.into_iter())
                        .filter(|e| {
                            let ty = e.event_type.to_string();
                            (sel.required_state).matches(&ty, &e.state_key, user, lazy_member)
                        })
                        .map(|e| e.event_id)
                        .collect();
                    self.store.get_events(&asked).await?
                }
                (Some(group), Some(l)) if l < upper => {
                    self.state_changes_until(room_id, l, group).await?
                }
                // Never a member: no room state, but the user's own membership event is
                // always theirs. Clients built on the Rust SDK learn that an invite was
                // declined from this event in `required_state`, not from the timeline.
                (None, _) if full || lower.is_some_and(|l| l < upper) => {
                    self.membership_event(m).await?.into_iter().collect()
                }
                _ => Vec::new(),
            }
        } else if full {
            let given_members = given.into_iter().flat_map(|g| g.members());
            let people = about.iter().map(|u| u.as_str()).chain(given_members);
            let current = self
                .state_asked(room_id, &sel.required_state, user, people)
                .await?;
            // Sent in full again (more state asked for): what the connection has and the
            // room lost goes as stubs here too, or it would stay with the client for good.
            if let Some(g) = stub_given {
                let asked =
                    |ty: &str, key: &str| (sel.required_state).matches(ty, key, user, lazy_member);
                gone = self.asked_and_gone(room_id, g, asked, &current).await?;
            }
            self.state_as_of(room_id, upper, current).await?
        } else if let Some(l) = lower {
            // What changed since the last position, and what differs from what the
            // connection holds. The second covers state that fell back to an earlier event:
            // in a room with two loose ends the connection may have been given the outcome
            // of one resolution, and a later event tips it back to what the room's newest
            // event already had, so that "then" and "now" look the same.
            // Each answer reads every room it has up to `read_upto`, so only what was written
            // to the state after that can differ (`noted`), whatever the state groups say.
            let (mut changed, removed) = self
                .state_changes_and_removed(
                    room_id,
                    l,
                    noted.as_deref(),
                    given.map(|g| &**g),
                    stub_given.is_some(),
                )
                .await?;
            gone = removed;
            if let Some(asked) = &newly_asked {
                // It may have been given some of this earlier, and not be told what became of it
                // while it did not ask.
                let given_members = given.into_iter().flat_map(|g| g.members());
                let people = about.iter().map(|u| u.as_str()).chain(given_members);
                let found = self.state_asked(room_id, asked, user, people).await?;
                if let Some(g) = stub_given {
                    let asked = |ty: &str, key: &str| asked.matches(ty, key, user, lazy_member);
                    gone.extend(self.asked_and_gone(room_id, g, asked, &found).await?);
                    gone.sort_unstable();
                    gone.dedup();
                }
                let known: HashSet<OwnedEventId> =
                    changed.iter().map(|e| e.event_id().to_owned()).collect();
                changed.extend(found.into_iter().filter(|e| !known.contains(e.event_id())));
            }
            self.state_as_of(room_id, upper, changed).await?
        } else {
            Vec::new()
        };
        let mut state: Vec<StoredEvent> = pool
            .into_iter()
            .filter(|e| required_state_matches(&sel.required_state, e, user, lazy_member))
            .collect();
        if lazy && !full {
            // Someone the timeline is about whose membership the connection does not have
            // gets it sent along, also when it did not change: a person who speaks for the
            // first time, whoever removed the user, or the people of older events when the
            // timeline got longer. (In a full answer the filter above has seen to that.)
            let have: HashSet<&str> = state
                .iter()
                .filter(|e| e.pdu.event_type() == &TimelineEventType::RoomMember)
                .filter_map(|e| e.pdu.state_key())
                .collect();
            let wanted: Vec<(StateEventType, String)> = about
                .iter()
                .filter(|u| !given.is_some_and(|g| g.has_member(u)) && !have.contains(u.as_str()))
                .map(|u| (StateEventType::RoomMember, u.to_string()))
                .collect();
            if wanted.is_empty() {
            } else if !left {
                let found = self.store.current_state_pdus_for(room_id, &wanted).await?;
                state.extend(self.state_as_of(room_id, upper, found).await?);
            } else if let Some(group) = leave_state {
                // A room the user is out of is not read past their leave.
                let ids: Vec<OwnedEventId> = self
                    .store
                    .state_at_group_filtered(group, &wanted)
                    .await?
                    .into_iter()
                    .map(|e| e.event_id)
                    .collect();
                state.extend(self.store.get_events(&ids).await?);
            }
        }
        // The answer that reports the room as left, or as left again, carries the user's own
        // membership event when the client asks for it, whatever the connection was given
        // before: clients built on the Rust SDK read their membership from `required_state`
        // only, and take a room without it as joined.
        let own = |e: &StoredEvent| {
            e.pdu.event_type() == &TimelineEventType::RoomMember
                && e.pdu.state_key() == Some(user.as_str())
        };
        let reported_gone = left && (initial || track.is_none_or(|t| t.membership != m.membership));
        if reported_gone
            && !state.iter().any(&own)
            && let Some(ev) = self.membership_event(m).await?
            && required_state_matches(&sel.required_state, &ev, user, |_| false)
        {
            state.push(ev);
        }
        // State the connection has is not sent again (see `StateGiven`).
        if let Some(g) = given {
            state.retain(|e| !g.has(e) || (reported_gone && own(e)));
        }
        // State that is gone, that the connection has and that the client asks for: a stub
        // tells the client to drop it (`/v4/sync` only; `gone` is empty otherwise).
        if let Some(g) = given {
            out.stubs = gone
                .into_iter()
                .filter(|(ty, key)| {
                    g.has_key(ty, key)
                        && sel.required_state.matches(ty, key, user, lazy_member)
                        && !state.iter().any(|e| {
                            e.pdu
                                .state_tuple()
                                .is_some_and(|(t, k)| t.to_string() == *ty && k == key)
                        })
                })
                .collect();
        }
        out.state_given = StateGiven::with(given, &state, &about, user);
        out.state_given = StateGiven::without(&out.state_given, &out.stubs);
        out.required_state = state;

        // Name, avatar, counts and heroes. A former member gets the name and avatar as they
        // were when they left; who is in the room now is none of their business.
        if left {
            if let Some(group) = leave_state {
                out.name = self
                    .state_content_at(group, StateEventType::RoomName)
                    .await?
                    .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_owned))
                    .filter(|n| !n.is_empty());
                out.avatar = self
                    .state_content_at(group, StateEventType::RoomAvatar)
                    .await?
                    .and_then(|c| c.get("url").and_then(Value::as_str).map(str::to_owned));
                (out.name_cleared, out.avatar_cleared) = cleared(shown_before, &out);
            }
            out.timeline = events;
            return Ok(out);
        }
        out.name = self
            .state_content(room_id, &StateEventType::RoomName, "")
            .await?
            .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_owned))
            .filter(|n| !n.is_empty());
        out.avatar = self
            .state_content(room_id, &StateEventType::RoomAvatar, "")
            .await?
            .and_then(|c| c.get("url").and_then(Value::as_str).map(str::to_owned));
        (out.name_cleared, out.avatar_cleared) = cleared(shown_before, &out);
        (out.joined_count, out.invited_count) = self.member_counts(room_id).await?;
        // Heroes for a room without a name. The unstable endpoint leaves them out for a room
        // with an alias too; MSC4186 only asks whether there is a name.
        let wants_heroes = out.name.is_none()
            && match req.dialect {
                Dialect::V4 => true,
                Dialect::Unstable => self
                    .store
                    .current_state_event(room_id, &StateEventType::RoomCanonicalAlias, "")
                    .await?
                    .is_none(),
            };
        if wants_heroes {
            out.heroes = self.heroes(room_id, user, req.dialect).await?;
        }
        // `/v4/sync` sends no notification counts (open question 9 of the v4 plan).
        if req.dialect == Dialect::Unstable {
            match self
                .unread_counts_for_sync(room_id, user, upper, ignored, rules)
                .await
            {
                Ok(c) => {
                    out.notification_count = c.total.notification_count;
                    out.highlight_count = c.total.highlight_count;
                }
                Err(e) => self.unread_counts_failed(room_id, &e),
            }
        }
        out.timeline = events;
        Ok(out)
    }

    /// How many are joined to the room, and how many are invited.
    pub(crate) async fn member_counts(&self, room_id: &RoomId) -> Result<(u64, u64)> {
        let (joined, invited) = self.store.member_counts(room_id).await?;
        let count = |n: i64| u64::try_from(n).unwrap_or(0);
        Ok((count(joined), count(invited)))
    }

    /// A room's heroes (see [`hero_tiers`]), each tier in the order of the memberships, the user
    /// left out.
    async fn heroes(&self, room_id: &RoomId, user: &UserId, dialect: Dialect) -> Result<Vec<Hero>> {
        let mut heroes = Vec::new();
        for tier in hero_tiers(dialect) {
            let left = MAX_HEROES - heroes.len();
            if left == 0 {
                break;
            }
            let members = self
                .store
                .first_members(room_id, tier, user, i64::try_from(left).unwrap_or(i64::MAX))
                .await?;
            heroes.extend(members.into_iter().map(|m| Hero {
                user_id: m.user_id,
                name: m.display_name,
                avatar: m.avatar_url,
            }));
        }
        heroes.truncate(MAX_HEROES);
        Ok(heroes)
    }

    /// State events read from the current state, as they were at stream position `upper`: an
    /// entry written after it (a change that committed while the answer was being built) is
    /// replaced by the room's entry at `upper`, or left out when it had none then. The entry
    /// at `upper` is the state after the room's newest event up to there.
    async fn state_as_of(
        &self,
        room_id: &RoomId,
        upper: i64,
        events: Vec<StoredEvent>,
    ) -> Result<Vec<StoredEvent>> {
        if events.iter().all(|e| e.stream_ordering <= upper) {
            return Ok(events);
        }
        let (mut kept, late): (Vec<StoredEvent>, Vec<StoredEvent>) =
            events.into_iter().partition(|e| e.stream_ordering <= upper);
        let keys: Vec<(StateEventType, String)> = late
            .iter()
            .filter_map(|e| e.pdu.state_tuple().map(|(t, k)| (t, k.to_owned())))
            .collect();
        let group = self
            .store
            .room_events_in_range(room_id, upper + 1, None, Direction::Backwards, 1)
            .await?
            .first()
            .and_then(|e| e.state_group);
        if let Some(group) = group {
            let ids: Vec<OwnedEventId> = self
                .store
                .state_at_group_filtered(group, &keys)
                .await?
                .into_iter()
                .map(|e| e.event_id)
                .filter(|id| !kept.iter().any(|e| e.pdu.event_id() == id))
                .collect();
            kept.extend(self.store.get_events(&ids).await?);
        }
        Ok(kept)
    }

    /// The current state that is `asked` for, and more: what is not asked for has yet to be left
    /// out. A room can have any number of members, so of those only the ones who are asked for are
    /// read. `people` are those that lazy loading wants, beside `user`.
    async fn state_asked(
        &self,
        room_id: &RoomId,
        asked: &RequiredState,
        user: &UserId,
        people: impl Iterator<Item = &str>,
    ) -> Result<Vec<StoredEvent>> {
        if asked.asks_for_any_member() {
            return Ok(self.store.current_state_pdus(room_id).await?);
        }
        let (mut keys, other) = asked.by_key(user);
        if asked.loads_members_lazily() {
            keys.extend(people.map(|u| (StateEventType::RoomMember, u.to_owned())));
        }
        let mut state = Vec::new();
        if other {
            state = self.store.current_state_pdus_but_members(room_id).await?;
            keys.retain(|(ty, _)| *ty == StateEventType::RoomMember);
        }
        if !keys.is_empty() {
            let keys: Vec<_> = keys.into_iter().collect();
            state.append(&mut self.store.current_state_pdus_for(room_id, &keys).await?);
        }
        Ok(state)
    }

    /// The full state at a state group, as events.
    pub(crate) async fn state_events_at(&self, group: StateGroupId) -> Result<Vec<StoredEvent>> {
        let ids: Vec<OwnedEventId> = self
            .store
            .state_at_group(group)
            .await?
            .into_iter()
            .map(|e| e.event_id)
            .collect();
        Ok(self.store.get_events(&ids).await?)
    }

    /// The content of the state event `(ty, "")` at a state group.
    async fn state_content_at(
        &self,
        group: StateGroupId,
        ty: StateEventType,
    ) -> Result<Option<Value>> {
        let key = [(ty, String::new())];
        let Some(entry) = self
            .store
            .state_at_group_filtered(group, &key)
            .await?
            .into_iter()
            .next()
        else {
            return Ok(None);
        };
        Ok(self
            .store
            .get_event(&entry.event_id)
            .await?
            .and_then(|ev| serde_json::from_str(ev.pdu.content().get()).ok()))
    }

    /// State events that differ between the state at stream position `since` and the state
    /// group `until`: the changes a room saw up to a fixed point, where
    /// [`Services::state_changes_since`] compares with the current state.
    pub(crate) async fn state_changes_until(
        &self,
        room_id: &RoomId,
        since: i64,
        until: StateGroupId,
    ) -> Result<Vec<StoredEvent>> {
        let at = self
            .store
            .room_events_in_range(room_id, since + 1, None, Direction::Backwards, 1)
            .await?;
        let before: HashMap<(StateEventType, String), OwnedEventId> =
            match at.first().and_then(|e| e.state_group) {
                Some(group) if group == until => return Ok(Vec::new()),
                Some(group) => self
                    .store
                    .state_at_group(group)
                    .await?
                    .into_iter()
                    .map(|e| ((e.event_type, e.state_key), e.event_id))
                    .collect(),
                None => HashMap::new(),
            };
        let changed: Vec<OwnedEventId> = self
            .store
            .state_at_group(until)
            .await?
            .into_iter()
            .filter(|e| {
                before.get(&(e.event_type.clone(), e.state_key.clone())) != Some(&e.event_id)
            })
            .map(|e| e.event_id)
            .collect();
        Ok(self.store.get_events(&changed).await?)
    }

    /// Current state events that were written after stream position `since`, for who was given
    /// the state as of there. What is written comes with an event of the room, so nobody passes
    /// it by who asks for each room that got events. Where it is not known what was written,
    /// those that differ from the state as of `since`.
    pub(crate) async fn state_changes_since(
        &self,
        room_id: &RoomId,
        since: i64,
    ) -> Result<Vec<StoredEvent>> {
        match self.store.state_changed_since(room_id, since) {
            Some(keys) if keys.is_empty() => Ok(Vec::new()),
            // Not compared: state resolution can go back to what the newest event had all along,
            // after a client was given something else.
            Some(keys) => Ok(self.store.current_state_pdus_for(room_id, &keys).await?),
            None => Ok(self
                .state_changes_and_removed(room_id, since, None, None, false)
                .await?
                .0),
        }
    }

    /// Current state events that differ from the state as of stream position `since`, and those
    /// that differ from what a connection has (`given`). With `stubs`, also the state keys that
    /// the connection has and the current state no longer has. `noted` is what may have changed
    /// (`state_changed_since`): only that is read then, and not the whole state.
    async fn state_changes_and_removed(
        &self,
        room_id: &RoomId,
        since: i64,
        noted: Option<&[(StateEventType, String)]>,
        given: Option<&StateGiven>,
        stubs: bool,
    ) -> Result<(Vec<StoredEvent>, Vec<(String, String)>)> {
        if noted.is_some_and(<[_]>::is_empty) {
            return Ok((Vec::new(), Vec::new()));
        }
        let group = self
            .store
            .room_events_in_range(room_id, since + 1, None, Direction::Backwards, 1)
            .await?
            .first()
            .and_then(|e| e.state_group);
        let read = match noted {
            Some(keys) => Some(self.store.current_state_pdus_for(room_id, keys).await?),
            None => None,
        };
        let current: Vec<CurrentStateEntry> = match &read {
            Some(events) => events.iter().filter_map(state_entry).collect(),
            None => self.store.current_state(room_id).await?,
        };
        let gone = match given.filter(|_| stubs) {
            Some(given) => self.gone_keys(room_id, given, noted, &current).await?,
            None => Vec::new(),
        };
        let before = match (group, noted) {
            (Some(group), Some(keys)) => self.store.state_at_group_filtered(group, keys).await?,
            (Some(group), None) => self.store.state_at_group(group).await?,
            (None, _) => Vec::new(),
        };
        let before: HashMap<(StateEventType, String), OwnedEventId> = before
            .into_iter()
            .map(|e| ((e.event_type, e.state_key), e.event_id))
            .collect();
        let changed: Vec<OwnedEventId> = current
            .into_iter()
            .filter(|e| {
                given.is_some_and(|g| g.has_another(e))
                    || before.get(&(e.event_type.clone(), e.state_key.clone())) != Some(&e.event_id)
            })
            .map(|e| e.event_id)
            .collect();
        let events = match read {
            Some(mut events) => {
                events.retain(|e| changed.iter().any(|id| id == e.pdu.event_id()));
                events
            }
            None => self.store.get_events(&changed).await?,
        };
        Ok((events, gone))
    }

    /// `gone_keys` among what is `asked` for. `current` has all of that which the room has.
    async fn asked_and_gone(
        &self,
        room_id: &RoomId,
        given: &StateGiven,
        asked: impl Fn(&str, &str) -> bool,
        current: &[StoredEvent],
    ) -> Result<Vec<(String, String)>> {
        let current: Vec<CurrentStateEntry> = current.iter().filter_map(state_entry).collect();
        let asked: Vec<(StateEventType, String)> = (given.keys())
            .filter(|(ty, key)| asked(ty, key))
            .map(|(ty, key)| (StateEventType::from(ty), key.to_owned()))
            .collect();
        self.gone_keys(room_id, given, Some(&asked), &current).await
    }

    /// The state keys a connection has (`given`) that the room's current state (`current`, as
    /// read) no longer has: state a state reset took away. Only `among` is looked at, if that is
    /// given. Each is read once more by itself: `current` can be joined with the events table,
    /// and an entry missing there is no reason to tell a client that the state is gone.
    async fn gone_keys(
        &self,
        room_id: &RoomId,
        given: &StateGiven,
        among: Option<&[(StateEventType, String)]>,
        current: &[CurrentStateEntry],
    ) -> Result<Vec<(String, String)>> {
        let mut now: HashMap<String, HashSet<&str>> = HashMap::new();
        for e in current {
            now.entry(e.event_type.to_string())
                .or_default()
                .insert(&e.state_key);
        }
        let had: Vec<(String, String)> = match among {
            Some(keys) => keys
                .iter()
                .map(|(ty, key)| (ty.to_string(), key.clone()))
                .filter(|(ty, key)| given.has_key(ty, key))
                .collect(),
            None => given
                .0
                .iter()
                .flat_map(|(ty, keys)| keys.keys().map(|key| (ty.clone(), key.clone())))
                .filter(|(ty, key)| given.has_key(ty, key))
                .collect(),
        };
        let mut gone = Vec::new();
        for (ty, key) in had {
            if now.get(&ty).is_some_and(|k| k.contains(key.as_str())) {
                continue;
            }
            if self
                .store
                .current_state_event(room_id, &StateEventType::from(ty.as_str()), &key)
                .await?
                .is_none()
            {
                gone.push((ty, key));
            }
        }
        Ok(gone)
    }

    /// Rooms marked as direct chats in the user's `m.direct` account data.
    async fn direct_rooms(&self, user: &UserId) -> Result<HashSet<OwnedRoomId>> {
        let mut out = HashSet::new();
        if let Some(ad) = self.store.get_account_data(user, None, "m.direct").await?
            && let Some(map) = ad.content.as_object()
        {
            for rooms in map.values() {
                for r in rooms.as_array().into_iter().flatten() {
                    if let Some(id) = r.as_str().and_then(|s| OwnedRoomId::try_from(s).ok()) {
                        out.insert(id);
                    }
                }
            }
        }
        Ok(out)
    }

    /// The tags and the space children that the request's list filters look at (see
    /// [`UserFacts`]); nothing is read for a request whose lists do not filter by them.
    async fn user_facts(
        &self,
        user: &UserId,
        req: &SlidingSyncRequest,
        memberships: &[Membership],
    ) -> Result<UserFacts> {
        let filters = || req.lists.values().filter_map(|l| l.filters.as_ref());
        let mut out = UserFacts::default();
        if filters().any(|f| !f.tags.is_empty() || !f.not_tags.is_empty()) {
            for ad in self.store.account_data_of_type(user, "m.tag").await? {
                let Some(room_id) = ad.room_id else {
                    continue;
                };
                let tags: HashSet<String> = ad
                    .content
                    .get("tags")
                    .and_then(Value::as_object)
                    .map(|t| t.keys().cloned().collect())
                    .unwrap_or_default();
                if !tags.is_empty() {
                    out.tags.insert(room_id, tags);
                }
            }
        }
        let spaces: BTreeSet<&OwnedRoomId> = filters().flat_map(|f| &f.spaces).collect();
        for space in spaces {
            // Only spaces the user has joined count (MSC4186); their children are the rooms
            // named by `m.space.child` with a `via`, and not the children of subspaces.
            if !memberships
                .iter()
                .any(|m| m.room_id == *space && m.membership == MembershipState::Join)
            {
                continue;
            }
            let children: HashSet<OwnedRoomId> = self
                .store
                .current_state_pdus_of_type(space, &StateEventType::SpaceChild)
                .await?
                .into_iter()
                .filter(|e| {
                    serde_json::from_str::<Value>(e.pdu.content().get())
                        .ok()
                        .and_then(|c| c.get("via")?.as_array().map(|v| !v.is_empty()))
                        .unwrap_or(false)
                })
                .filter_map(|e| OwnedRoomId::try_from(e.pdu.state_key()?).ok())
                .collect();
            out.space_children.insert(space.clone(), children);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_extension_covers_all_lists_and_all_subscriptions_unless_it_says_otherwise() {
        let room = OwnedRoomId::try_from("!r:x.test").unwrap();
        let other = OwnedRoomId::try_from("!o:x.test").unwrap();
        let in_list = ["all_rooms".to_owned()];
        let scope = |lists: Option<&[&str]>, rooms: Option<Vec<ScopeRoom>>| ExtensionScope {
            lists: lists.map(|l| l.iter().map(|s| (*s).to_owned()).collect()),
            rooms,
        };
        // Nothing said: every room of the request.
        assert!(scope(None, None).applies_to(&room, &in_list, false));
        assert!(scope(None, None).applies_to(&room, &[], true));
        // Only `rooms` said (what the Rust SDK and the report's client send): the lists are
        // still all of them. This is the case that left a list's rooms without receipts.
        let all_subscribed = || Some(vec![ScopeRoom::AllSubscribed]);
        assert!(scope(None, all_subscribed()).applies_to(&room, &in_list, false));
        assert!(scope(None, all_subscribed()).applies_to(&room, &[], true));
        // Only `lists` said: the subscriptions are still all of them.
        assert!(scope(Some(&["all_rooms"]), None).applies_to(&room, &[], true));
        assert!(scope(Some(&["*"]), None).applies_to(&room, &in_list, false));
        // Said and not matching.
        assert!(!scope(Some(&["favourites"]), None).applies_to(&room, &in_list, false));
        assert!(!scope(Some(&[]), Some(vec![])).applies_to(&room, &in_list, true));
        let only_other = Some(vec![ScopeRoom::Room(other.clone())]);
        assert!(!scope(Some(&[]), only_other).applies_to(&room, &in_list, true));
        assert!(
            scope(Some(&[]), Some(vec![ScopeRoom::Room(room.clone())])).applies_to(
                &room,
                &[],
                false
            )
        );
    }

    #[test]
    fn v4_rooms_name_subscriptions_only() {
        let room = OwnedRoomId::try_from("!r:x.test").unwrap();
        let in_list = ["all_rooms".to_owned()];
        let scope = ExtensionScope {
            lists: Some(Vec::new()),
            rooms: Some(vec![ScopeRoom::Subscribed(room.clone())]),
        };
        assert!(scope.applies_to(&room, &[], true), "subscribed");
        assert!(
            !scope.applies_to(&room, &in_list, false),
            "in a list but not subscribed: no (MSC4508)"
        );
        // The unstable endpoint's `Room` counts either way.
        let unstable = ExtensionScope {
            lists: Some(Vec::new()),
            rooms: Some(vec![ScopeRoom::Room(room.clone())]),
        };
        assert!(unstable.applies_to(&room, &in_list, false));
    }

    #[test]
    fn a_v4_to_device_since_is_a_position() {
        assert_eq!(to_device_since(None).ok(), Some(0));
        assert_eq!(to_device_since(Some("0")).ok(), Some(0));
        assert_eq!(to_device_since(Some("5")).ok(), Some(5));
        for bad in ["-1", "abc", "", "1.5"] {
            assert!(to_device_since(Some(bad)).is_err(), "{bad:?}");
        }
    }

    /// A state event for these tests: only its type, state key and ID matter.
    fn state_event(ty: &str, key: &str, n: u32) -> StoredEvent {
        let rules = asaroton_core::room_version::rules(&ruma::RoomVersionId::V11).unwrap();
        let key_pair = asaroton_core::SigningKey::generate("t").unwrap();
        let pdu = asaroton_core::builder::PduBuilder::new(
            OwnedUserId::try_from("@a:x.test").unwrap(),
            TimelineEventType::from(ty),
        )
        .room_id(OwnedRoomId::try_from("!r:x.test").unwrap())
        .state_key(key)
        .content(&json!({ "n": n }))
        .unwrap()
        .depth(ruma::UInt::from(n))
        .build(&rules, &key_pair, ruma::server_name!("x.test"))
        .unwrap();
        StoredEvent {
            pdu,
            stream_ordering: i64::from(n),
            state_group: None,
            soft_failed: false,
            outlier: false,
            redacted: false,
            redacted_thread: None,
            received_ts: 0,
        }
    }

    #[test]
    fn a_position_is_in_one_range_of_a_list() {
        const LAST: u64 = u64::MAX;
        for (asked, covered) in [
            (vec![], vec![]),
            (vec![(0, 19)], vec![(0, 19)]),
            (vec![(0, 0); 100], vec![(0, 0)]),
            (vec![(30, 39), (0, 19), (10, 25)], vec![(0, 25), (30, 39)]),
            (vec![(0, 9), (10, 19)], vec![(0, 19)]),
            (vec![(0, 99), (5, 7), (100, 100)], vec![(0, 100)]),
            (vec![(5, 2), (8, 9)], vec![(8, 9)]),
            (
                vec![(3, LAST), (LAST, LAST), (0, 1)],
                vec![(0, 1), (3, LAST)],
            ),
        ] {
            assert_eq!(merged(&asked), covered, "{asked:?}");
        }
    }

    #[test]
    fn a_connection_knows_which_event_it_holds_for_a_state_key() {
        let user = OwnedUserId::try_from("@a:x.test").unwrap();
        let (name, renamed) = (
            state_event("m.room.name", "", 1),
            state_event("m.room.name", "", 2),
        );
        let topic = state_event("m.room.topic", "", 3);
        let given = StateGiven::with(None, std::slice::from_ref(&name), &HashSet::new(), &user);
        let another = |given: &StateGiven, ev| given.has_another(&state_entry(ev).unwrap());
        assert!(given.has(&name) && !given.has(&renamed) && !given.has(&topic));
        // Another event for a key it holds, as against a key it holds nothing for.
        assert!(another(&given, &renamed) && !another(&given, &name));
        assert!(!another(&given, &topic));
        let given = StateGiven::with(
            Some(&given),
            std::slice::from_ref(&renamed),
            &HashSet::new(),
            &user,
        );
        assert!(given.has(&renamed) && another(&given, &name));
    }

    #[test]
    fn what_a_connection_remembers_is_bounded() {
        let user = OwnedUserId::try_from("@a:x.test").unwrap();
        let speaker = OwnedUserId::try_from("@speaker:x.test").unwrap();
        let about: HashSet<OwnedUserId> = [speaker.clone()].into();
        let name = state_event("m.room.name", "", 1);
        // A space with more children than there is room for, asked for with a wildcard.
        let more_than_fits = u32::try_from(MAX_STATE_REMEMBERED).unwrap() + 10;
        let children: Vec<StoredEvent> = (0..more_than_fits)
            .map(|n| state_event("m.space.child", &format!("!child{n}:x.test"), n + 10))
            .collect();
        let members = [
            state_event("m.room.member", user.as_str(), 2),
            state_event("m.room.member", speaker.as_str(), 3),
            state_event("m.room.member", "@quiet:x.test", 4),
        ];
        let mut sent = vec![name.clone()];
        sent.extend(members.iter().cloned());
        sent.extend(children.iter().cloned());
        let given = StateGiven::with(None, &sent, &about, &user);
        assert!(!given.has(&children[0]), "the children are not remembered");
        assert!(given.has(&name), "the name is");
        assert!(
            members.iter().all(|m| given.has(m)),
            "and so are the members: forgetting the children made room"
        );

        // More members than there is room for: those of the newest timeline stay.
        let crowd: Vec<StoredEvent> = (0..more_than_fits)
            .map(|n| state_event("m.room.member", &format!("@u{n}:x.test"), n + 10))
            .collect();
        let given = StateGiven::with(Some(&given), &crowd, &about, &user);
        assert!(given.has(&members[0]) && given.has(&members[1]) && given.has(&name));
        assert!(!given.has(&members[2]) && !given.has(&crowd[0]));
    }

    #[test]
    fn a_name_or_avatar_that_went_is_cleared() {
        let now = |name: Option<&str>, avatar: Option<&str>| {
            let mut r = RoomResult::new(MembershipState::Join);
            r.name = name.map(str::to_owned);
            r.avatar = avatar.map(str::to_owned);
            r
        };
        let shown = |name, avatar| Shown::of(&now(name, avatar));
        let had = shown(Some("Room"), Some("mxc://x.test/a"));
        assert_eq!(cleared(Some(&had), &now(None, None)), (true, true));
        assert_eq!(cleared(Some(&had), &now(None, Some(""))), (true, true));
        assert_eq!(
            cleared(Some(&had), &now(Some("Other"), Some("mxc://x.test/b"))),
            (false, false)
        );
        assert_eq!(
            cleared(Some(&shown(None, None)), &now(None, None)),
            (false, false)
        );
        assert_eq!(cleared(None, &now(None, None)), (false, false));
        // An avatar with an empty URL is shown as none, so it compares equal to none.
        assert_eq!(shown(None, Some("")), shown(None, None));
        assert_ne!(shown(None, Some("mxc://x.test/a")), shown(None, None));
        let mut in_lists = now(None, None);
        in_lists.lists = vec!["fav".to_owned()];
        assert_ne!(Shown::of(&in_lists), shown(None, None), "lists count");
    }

    #[test]
    fn every_membership_change_only_on_v4_answers_without_a_gap() {
        // dialect, full, timeline limit, limited
        let rule = sends_every_membership_change;
        assert!(
            rule(Dialect::V4, false, 5, false),
            "an incremental answer, no gap"
        );
        assert!(!rule(Dialect::V4, false, 5, true), "limited");
        assert!(
            !rule(Dialect::V4, true, 5, false),
            "full: initial or expanded"
        );
        assert!(!rule(Dialect::V4, false, 0, false), "a timeline limit of 0");
        for (full, limit, limited) in [(false, 5, false), (false, 0, false), (true, 1, true)] {
            assert!(
                !rule(Dialect::Unstable, full, limit, limited),
                "the unstable endpoint keeps its rule"
            );
        }
    }

    fn empty_state(seq: u64) -> ConnState {
        ConnState {
            seq,
            token: SyncToken::default(),
            rooms: HashMap::new(),
            list_counts: BTreeMap::new(),
            profile_users: None,
            put_out: HashMap::new(),
            sticky_upto: None,
            account_data_upto: None,
            receipts_upto: None,
            typing_scope: None,
            typing_reset: false,
        }
    }

    /// Starts connection `conn_id` of `user`'s `device` and returns the `pos` of its first
    /// answer.
    fn start(conns: &SlidingSyncConnections, user: &str, device: &str, conn_id: &str) -> String {
        let key = conn_key(user, device, conn_id);
        let (_, request, nonce) = conns.resolve(&key, None).unwrap();
        conns.store_pending(&key, empty_state(1), request, &nonce);
        format_pos(&SyncToken::default(), &nonce, 1)
    }

    #[test]
    fn connections_survive_a_restart_through_the_snapshot() {
        let old = SlidingSyncConnections::default();
        let pos = start(&old, "@a:x.test", "D", "main");
        let key = conn_key("@a:x.test", "D", "main");
        // The client confirms its first answer; the second is still pending.
        let (_, request, nonce) = old.resolve(&key, Some(&pos)).unwrap();
        let mut second = empty_state(2);
        second.token.events = 7;
        old.store_pending(&key, second, request, &nonce);
        let bytes = old.snapshot();

        let new = SlidingSyncConnections::default();
        let now = SyncToken {
            events: 7,
            ..SyncToken::default()
        };
        assert_eq!(new.restore(&bytes, &now), Ok(1));
        // Both the confirmed position and the pending one work, and they know what they held.
        // The pending position works and knows what it held...
        let pending = format_pos(&now, &nonce, 2);
        let (state, _, again) = new.resolve(&key, Some(&pending)).unwrap();
        assert_eq!(again, nonce);
        assert!(state.is_some_and(|s| s.seq == 2 && s.token.events == 7 && s.typing_reset));
        // ...and so does the confirmed one, for a client that missed the last answer (on a
        // copy: going back to it drops the pending one, as without a restart).
        let copy = SlidingSyncConnections::default();
        assert_eq!(copy.restore(&bytes, &now), Ok(1));
        let (state, _, _) = copy.resolve(&key, Some(&pos)).unwrap();
        assert!(state.is_some_and(|s| s.seq == 1 && s.typing_reset));
        // A connection that was not saved is unknown, as before.
        assert!(
            new.resolve(&conn_key("@a:x.test", "D", "other"), Some(&pos))
                .is_err()
        );
    }

    /// A room on a connection that was asked with this.
    fn asked_with(required_state: &RequiredState) -> RoomTrack {
        RoomTrack {
            timeline_upto: 0,
            membership_at: 0,
            required_state: required_state.clone(),
            timeline_limit: 1,
            membership: MembershipState::Join,
            notification_count: 0,
            highlight_count: 0,
            shown: None,
            invite: None,
            state_given: Arc::default(),
        }
    }

    /// A few more patterns than matrix-rust-sdk asks for, with a type that says `whose` they are.
    fn a_spec(whose: &str) -> Arc<RequiredStateSpec> {
        let types: Vec<String> = (0..24).map(|n| format!("org.x.{whose}.{n:02}")).collect();
        let pairs = types.iter().map(|ty| (ty.as_str(), ""));
        Arc::new(RequiredStateSpec::from_unstable(pairs))
    }

    /// The spec of a room that was asked with one.
    fn spec_of(track: &RoomTrack) -> &Arc<RequiredStateSpec> {
        track.required_state.0.first().unwrap()
    }

    #[test]
    fn what_is_asked_twice_is_kept_once() {
        let request = |lists: &[&str], rooms: &[&str]| SlidingSyncRequest {
            dialect: Dialect::V4,
            user_id: OwnedUserId::try_from("@a:x.test").unwrap(),
            device_id: None,
            conn_id: None,
            pos: None,
            timeout: Duration::ZERO,
            set_presence: PresenceState::Offline,
            lists: (lists.iter().enumerate())
                .map(|(n, whose)| {
                    let list = ListRequest {
                        ranges: Vec::new(),
                        required_state: a_spec(whose),
                        timeline_limit: 1,
                        filters: None,
                    };
                    (n.to_string(), list)
                })
                .collect(),
            room_subscriptions: (rooms.iter().enumerate())
                .map(|(n, whose)| {
                    let room = OwnedRoomId::try_from(format!("!{n}:x.test")).unwrap();
                    let subscription = RoomSubscriptionRequest {
                        required_state: a_spec(whose),
                        timeline_limit: 20,
                    };
                    (room, subscription)
                })
                .collect(),
            extensions: ExtensionsRequest::default(),
        };
        let mut one = request(&["a", "a", "b"], &["a"]);
        let specs = one.share_specs(Specs::default());
        assert_eq!(specs.0.len(), 2);
        assert_eq!(specs.weight(), a_spec("a").weight() * 2);
        let a = Arc::clone(&one.lists["0"].required_state);
        assert!(Arc::ptr_eq(&a, &one.lists["1"].required_state));
        assert!((one.room_subscriptions.values()).all(|s| Arc::ptr_eq(&a, &s.required_state)));
        // The next request on the connection asks for the same.
        let rooms = [
            asked_with(&RequiredState::of(&a)),
            asked_with(&RequiredState::of(&a)),
        ];
        let mut next = request(&["a"], &["c"]);
        next.share_specs(Specs::of_rooms(&rooms));
        assert!(Arc::ptr_eq(&a, &next.lists["0"].required_state));

        // A hundred lists and a hundred subscriptions, no two of them the same, are fine.
        let whose: Vec<String> = (0..200).map(|n| format!("client-{n:03}")).collect();
        let whose: Vec<&str> = whose.iter().map(String::as_str).collect();
        let mut most = request(&whose[..100], &whose[100..]);
        let specs = most.share_specs(Specs::default());
        assert_eq!(specs.0.len(), 200);
        assert!(specs.weight() <= MAX_STATE_ASKED, "{}", specs.weight());
    }

    #[test]
    fn a_connection_keeps_a_bounded_amount_of_what_was_asked() {
        let room = |n: usize| OwnedRoomId::try_from(format!("!{n}:x.test")).unwrap();
        let of = |whose: &str| asked_with(&RequiredState::of(&a_spec(whose)));
        let mut tracks: HashMap<_, _> = (0..4).map(|n| (room(n), of(&n.to_string()))).collect();
        let most = 4 * a_spec("0").weight();
        keep_within(most, &mut tracks, |_| false);
        assert_eq!(tracks.len(), 4);
        // Rooms with the same take no more; one with something else does.
        let same = tracks[&room(0)].clone();
        tracks.extend((4..100).map(|n| (room(n), same.clone())));
        keep_within(most, &mut tracks, |_| false);
        assert_eq!(tracks.len(), 100);
        tracks.insert(room(100), of("new"));
        keep_within(most, &mut tracks, |r| *r == *room(100) || *r == *room(1));
        assert_eq!(tracks.len(), 2);
    }

    #[test]
    fn a_snapshot_has_what_was_asked_once_and_an_older_one_is_read() {
        let old = SlidingSyncConnections::default();
        let key = conn_key("@a:x.test", "D", "main");
        let (_, request, nonce) = old.resolve(&key, None).unwrap();
        let mut state = empty_state(1);
        let mut asked = RequiredState::of(&a_spec("list"));
        for n in 0..10 {
            if n == 5 {
                asked.add(&a_spec("subscription"));
            }
            let room = OwnedRoomId::try_from(format!("!{n}:x.test")).unwrap();
            state.rooms.insert(room, asked_with(&asked));
        }
        old.store_pending(&key, state.clone(), request, &nonce);
        let bytes = old.snapshot();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(text.matches("org.x.list.00").count(), 1);
        assert_eq!(text.matches("org.x.subscription.00").count(), 1);

        // Format 1 had them in each room.
        let mut format_1: Value = serde_json::from_slice(&bytes).unwrap();
        format_1["format"] = json!(1);
        let rooms = &mut format_1["conns"][0][1]["pending"]["rooms"];
        let saved = std::mem::take(rooms);
        for room in saved["rooms"].as_array().unwrap() {
            let mut track = room[2].clone();
            let places = room[1].as_array().unwrap().iter();
            track["required_state"] = places
                .map(|place| {
                    let place = usize::try_from(place.as_u64().unwrap()).unwrap();
                    saved["specs"][place].clone()
                })
                .collect();
            rooms[room[0].as_str().unwrap()] = track;
        }
        let format_1 = serde_json::to_vec(&format_1).unwrap();
        assert!(format_1.len() > 2 * bytes.len());

        let pos = format_pos(&SyncToken::default(), &nonce, 1);
        for (file, shared) in [(bytes, true), (format_1, false)] {
            let new = SlidingSyncConnections::default();
            assert_eq!(new.restore(&file, &SyncToken::default()), Ok(1));
            let back = new.resolve(&key, Some(&pos)).unwrap().0.unwrap();
            assert_eq!(back.rooms.len(), 10);
            for (room, track) in &state.rooms {
                assert_eq!(back.rooms[room].required_state, track.required_state);
            }
            let specs = Specs::of_rooms(back.rooms.values());
            assert_eq!(specs.0.len(), 2);
            let first = back.rooms.values().next().unwrap();
            let same = |t: &RoomTrack| Arc::ptr_eq(spec_of(t), spec_of(first));
            assert_eq!(back.rooms.values().all(same), shared);
        }
    }

    #[test]
    fn the_unstable_endpoint_keeps_where_rooms_out_of_scope_were_left() {
        let room = |n: &str| OwnedRoomId::try_from(format!("!{n}:x.test")).unwrap();
        let track = || asked_with(&RequiredState::default());
        let (seen, out) = (room("seen"), room("out"));
        let mut state = empty_state(1);
        for r in [&seen, &out] {
            state.rooms.insert(r.clone(), track());
        }
        // One answer after the other, at the positions given, `out` covered or not.
        let next = |left: Option<&ScopeTrack>, latest: i64, covers_out: bool| {
            left_behind(
                state.rooms.keys(),
                |r| *r != *out || covers_out,
                |r| state.handed_out(left, latest, r),
            )
        };
        // A connection saved before this was kept has no positions: its rooms go on from its
        // own, and nothing older is sent again.
        assert_eq!(state.handed_out(None, 5, &out), Some(5));
        let left = next(None, 5, false);
        assert_eq!(left, ScopeTrack::from([(out.clone(), 5)]));
        // The position stays while the connection moves on; a room in scope needs none.
        let left = next(Some(&left), 6, false);
        assert_eq!(left, ScopeTrack::from([(out.clone(), 5)]));
        assert_eq!(state.handed_out(Some(&left), 7, &out), Some(5));
        assert_eq!(state.handed_out(Some(&left), 7, &seen), Some(7));
        // Back in scope: it is where the connection is, and goes on from there.
        let left = next(Some(&left), 7, true);
        assert!(left.is_empty());
        assert_eq!(state.handed_out(Some(&left), 8, &out), Some(8));
        // A position of zero (nothing was ever written) is one; NEVER, and a room the
        // connection does not have, are none.
        assert_eq!(state.handed_out(None, 0, &out), Some(0));
        let never = left_behind(state.rooms.keys(), |r| *r != *out, |_| None);
        assert_eq!(never, ScopeTrack::from([(out.clone(), NEVER)]));
        assert_eq!(state.handed_out(Some(&never), 8, &out), None);
        assert_eq!(state.handed_out(None, 8, &room("other")), None);
    }

    #[test]
    fn a_snapshot_ahead_of_the_database_or_of_another_format_is_not_taken_back() {
        let old = SlidingSyncConnections::default();
        start(&old, "@a:x.test", "D", "main");
        let key = conn_key("@a:x.test", "D", "main");
        let (_, request, nonce) = old.resolve(&key, None).unwrap();
        let mut state = empty_state(1);
        state.token.events = 50;
        old.store_pending(&key, state, request, &nonce);
        let bytes = old.snapshot();

        let new = SlidingSyncConnections::default();
        let behind = SyncToken {
            events: 49,
            ..SyncToken::default()
        };
        assert!(new.restore(&bytes, &behind).is_err());
        assert!(new.conns.is_empty());

        let mut other: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        other["format"] = serde_json::json!(SNAPSHOT_FORMAT + 1);
        let other = serde_json::to_vec(&other).unwrap();
        let level = SyncToken {
            events: 50,
            ..SyncToken::default()
        };
        assert!(new.restore(&other, &level).is_err());
        assert!(new.restore(b"not json", &level).is_err());
        assert!(new.conns.is_empty());
        assert_eq!(new.restore(&bytes, &level), Ok(1));
    }

    /// The definitions of everything a snapshot holds: when one changes, a snapshot of the
    /// previous build may no longer mean what this build would read into it, so
    /// `SNAPSHOT_FORMAT` has to change with it.
    #[test]
    fn snapshot_format_is_current() {
        crate::snapshot_fingerprint::assert_current(
            &[
                include_str!("sliding_sync.rs"),
                include_str!("sliding_sync/required_state.rs"),
                include_str!("sliding_sync/saved_rooms.rs"),
                include_str!("sync.rs"),
            ],
            &[
                "Snapshot",
                "Connection",
                "ConnKey",
                "Dialect",
                "ConnState",
                "SavedRooms",
                "RoomTrack",
                "Shown",
                "StateGiven",
                "ScopeTrack",
                "RequiredState",
                "RequiredStateSpec",
                "StateMatcher",
                "KeyMatch",
                "SyncToken",
            ],
            SNAPSHOT_FORMAT,
            &[(1, "71e39e5696cc1a1b"), (2, "446fef1b9758eb3b")],
            "SNAPSHOT_FORMAT in sliding_sync.rs",
        );
    }

    fn conn_key(user: &str, device: &str, conn_id: &str) -> ConnKey {
        ConnKey {
            dialect: Dialect::V4,
            user: OwnedUserId::try_from(user).unwrap(),
            device: Some(device.into()),
            conn_id: conn_id.to_owned(),
        }
    }

    #[test]
    fn a_device_has_at_most_fifty_connections_the_oldest_goes() {
        let conns = SlidingSyncConnections::default();
        let me = "@a:x.test";
        let pos: Vec<String> = (0..MAX_CONNECTIONS_PER_DEVICE)
            .map(|n| start(&conns, me, "D", &format!("c{n}")))
            .collect();
        let elsewhere = start(&conns, me, "E", "c0");
        let someone_else = start(&conns, "@b:x.test", "D", "c0");
        // The first connection is used again, so the second is now the one used longest ago.
        assert!(
            conns
                .resolve(&conn_key(me, "D", "c0"), Some(&pos[0]))
                .is_ok()
        );
        let newest = start(&conns, me, "D", "new");
        let mine = conns
            .conns
            .iter()
            .filter(|c| {
                c.key().user == me && c.key().device.as_ref().is_some_and(|d| d.as_str() == "D")
            })
            .count();
        assert_eq!(mine, MAX_CONNECTIONS_PER_DEVICE);
        assert!(
            conns
                .resolve(&conn_key(me, "D", "c1"), Some(&pos[1]))
                .is_err(),
            "the connection used longest ago is expired"
        );
        assert!(
            conns
                .resolve(&conn_key(me, "D", "c0"), Some(&pos[0]))
                .is_ok()
        );
        assert!(
            conns
                .resolve(&conn_key(me, "D", "c2"), Some(&pos[2]))
                .is_ok()
        );
        assert!(
            conns
                .resolve(&conn_key(me, "D", "new"), Some(&newest))
                .is_ok()
        );
        assert!(
            conns
                .resolve(&conn_key(me, "E", "c0"), Some(&elsewhere))
                .is_ok(),
            "another device's connections are not touched"
        );
        assert!(
            conns
                .resolve(&conn_key("@b:x.test", "D", "c0"), Some(&someone_else))
                .is_ok()
        );
        // A position of a connection that is not there makes none.
        let before = conns.conns.len();
        assert!(
            conns
                .resolve(&conn_key(me, "D", "c1"), Some(&pos[1]))
                .is_err()
        );
        assert_eq!(conns.conns.len(), before);
        // A request that was still running on the dropped connection does not bring it back.
        let key = conn_key(me, "D", "c1");
        conns.store_pending(&key, empty_state(2), 1, "");
        assert!(!conns.conns.contains_key(&key));
    }

    #[test]
    fn an_unknown_pos_while_answering_expires_the_connection() {
        let conns = SlidingSyncConnections::default();
        let pos = start(&conns, "@a:x.test", "D", "c");
        let key = conn_key("@a:x.test", "D", "c");
        conns.expire_on(&key, &Error::invalid_param("not this one"));
        assert!(conns.resolve(&key, Some(&pos)).is_ok());
        conns.expire_on(&key, &unknown_pos("test"));
        assert!(conns.resolve(&key, Some(&pos)).is_err());
    }

    #[test]
    fn too_many_connections_in_all_drop_the_ones_used_longest_ago() {
        let conns = SlidingSyncConnections::with_limits(MAX_CONNECTIONS_PER_DEVICE, 10, 8);
        let pos: Vec<String> = (0..10)
            .map(|n| start(&conns, &format!("@u{n}:x.test"), "D", "c"))
            .collect();
        assert_eq!(conns.conns.len(), 10);
        // The first is used again; the next two are now the oldest.
        assert!(
            conns
                .resolve(&conn_key("@u0:x.test", "D", "c"), Some(&pos[0]))
                .is_ok()
        );
        start(&conns, "@new:x.test", "D", "c");
        assert_eq!(conns.conns.len(), 9, "dropped down to 8, then the new one");
        for (n, p) in pos.iter().enumerate() {
            let alive = conns
                .resolve(&conn_key(&format!("@u{n}:x.test"), "D", "c"), Some(p))
                .is_ok();
            assert_eq!(alive, !matches!(n, 1 | 2), "connection {n}");
        }
    }

    #[test]
    fn only_the_newest_request_leaves_its_state_behind() {
        let state = |seq| ConnState {
            seq,
            token: SyncToken::default(),
            rooms: HashMap::new(),
            list_counts: BTreeMap::new(),
            profile_users: None,
            put_out: HashMap::new(),
            sticky_upto: None,
            account_data_upto: None,
            receipts_upto: None,
            typing_scope: None,
            typing_reset: false,
        };
        let conns = SlidingSyncConnections::default();
        let key = ConnKey {
            dialect: Dialect::Unstable,
            user: OwnedUserId::try_from("@a:x.test").unwrap(),
            device: None,
            conn_id: "c".to_owned(),
        };
        let (base, first, nonce) = conns.resolve(&key, None).unwrap();
        assert!(base.is_none());
        conns.store_pending(&key, state(1), first, &nonce);
        let pos = |seq| format_pos(&SyncToken::default(), &nonce, seq);

        // A request that waits, and one that the client makes after giving up on it.
        let (_, waiting, _) = conns.resolve(&key, Some(&pos(1))).unwrap();
        let (_, newer, _) = conns.resolve(&key, Some(&pos(1))).unwrap();
        conns.store_pending(&key, state(2), newer, &nonce);
        // The first one finishes late, with other content under the same number.
        let mut late = state(2);
        late.list_counts.insert("late".to_owned(), 1);
        conns.store_pending(&key, late, waiting, &nonce);
        let (confirmed, _, _) = conns.resolve(&key, Some(&pos(2))).unwrap();
        assert!(
            confirmed.is_some_and(|s| s.list_counts.is_empty()),
            "the client confirms what the newer request told it"
        );
    }

    #[test]
    fn a_pos_is_tied_to_its_connection_and_reads_as_a_sync_token() {
        let conns = SlidingSyncConnections::default();
        let key = ConnKey {
            dialect: Dialect::Unstable,
            user: OwnedUserId::try_from("@a:x.test").unwrap(),
            device: None,
            conn_id: "c".to_owned(),
        };
        let token = SyncToken {
            events: 42,
            ..SyncToken::default()
        };
        let (_, first, nonce) = conns.resolve(&key, None).unwrap();
        let mut state = ConnState {
            seq: 1,
            token,
            rooms: HashMap::new(),
            list_counts: BTreeMap::new(),
            profile_users: None,
            put_out: HashMap::new(),
            sticky_upto: None,
            account_data_upto: None,
            receipts_upto: None,
            typing_scope: None,
            typing_reset: false,
        };
        conns.store_pending(&key, state.clone(), first, &nonce);
        let pos = format_pos(&token, &nonce, 1);
        assert_eq!(SyncToken::parse(&pos).map(|t| t.events), Some(42));
        assert_eq!(
            crate::rooms::timeline::StreamToken::parse(&pos).map(|t| t.0),
            Some(42)
        );
        assert!(conns.resolve(&key, Some(&pos)).is_ok());
        // A bare number, another nonce, or the position of a connection since started over.
        assert!(conns.resolve(&key, Some("1")).is_err());
        assert!(
            conns
                .resolve(&key, Some(&format_pos(&token, "other", 1)))
                .is_err()
        );
        let (_, again, _) = conns.resolve(&key, None).unwrap();
        state.seq = 1;
        conns.store_pending(&key, state, again, &nonce);
        assert!(conns.resolve(&key, Some(&pos)).is_err());
    }

    #[test]
    fn list_filters_by_space_and_by_tag() {
        let room = |id: &str| OwnedRoomId::try_from(id).unwrap();
        let member = |id: &str| Membership {
            room_id: room(id),
            user_id: OwnedUserId::try_from("@a:x.test").unwrap(),
            membership: MembershipState::Join,
            event_id: OwnedEventId::try_from("$e").unwrap(),
            sender: OwnedUserId::try_from("@a:x.test").unwrap(),
            display_name: None,
            avatar_url: None,
            stream_ordering: 1,
            forgotten: false,
        };
        let kind = RoomKind {
            encrypted: false,
            room_type: None,
        };
        let (child, other) = (member("!child:x.test"), member("!other:x.test"));
        let mut user = UserFacts::default();
        user.space_children
            .insert(room("!space:x.test"), [room("!child:x.test")].into());
        user.tags.insert(
            room("!child:x.test"),
            ["m.favourite".to_owned(), "u.work".to_owned()].into(),
        );
        user.tags
            .insert(room("!other:x.test"), ["m.favourite".to_owned()].into());

        let spaces = |s: &[&str]| ListFilters {
            spaces: s.iter().map(|id| room(id)).collect(),
            ..ListFilters::default()
        };
        assert!(spaces(&["!space:x.test"]).matches(&child, &kind, false, &user));
        assert!(!spaces(&["!space:x.test"]).matches(&other, &kind, false, &user));
        // A space the user has not joined (it has no entry) names no rooms: the list is
        // empty rather than unfiltered.
        assert!(!spaces(&["!unjoined:x.test"]).matches(&child, &kind, false, &user));

        let tags = |t: &[&str], not: &[&str]| ListFilters {
            tags: t.iter().map(|s| (*s).to_owned()).collect(),
            not_tags: not.iter().map(|s| (*s).to_owned()).collect(),
            ..ListFilters::default()
        };
        assert!(tags(&["m.favourite"], &[]).matches(&other, &kind, false, &user));
        assert!(tags(&["m.lowpriority", "u.work"], &[]).matches(&child, &kind, false, &user));
        assert!(!tags(&["u.work"], &[]).matches(&other, &kind, false, &user));
        // `not_tags` wins over `tags`.
        assert!(!tags(&["m.favourite"], &["u.work"]).matches(&child, &kind, false, &user));
        assert!(tags(&[], &["u.work"]).matches(&other, &kind, false, &user));
        let untagged = member("!plain:x.test");
        assert!(tags(&[], &["m.favourite"]).matches(&untagged, &kind, false, &user));
        assert!(!tags(&["m.favourite"], &[]).matches(&untagged, &kind, false, &user));
    }

    #[test]
    fn a_connection_remembers_state_it_was_told_is_gone() {
        let user = OwnedUserId::try_from("@a:x.test").unwrap();
        let topic = state_event("m.room.topic", "", 1);
        let name = state_event("m.room.name", "", 2);
        let given = StateGiven::with(None, &[topic.clone(), name.clone()], &HashSet::new(), &user);
        assert!(given.has_key("m.room.topic", "") && given.has_key("m.room.name", ""));
        let after = StateGiven::without(&given, &[("m.room.topic".to_owned(), String::new())]);
        assert!(!after.has_key("m.room.topic", "") && !after.has(&topic));
        // It is sent when it is back, and not told to be gone a second time.
        assert!(after.has_another(&state_entry(&topic).unwrap()));
        assert!(after.has(&name));
    }

    #[test]
    fn invite_fingerprint_ignores_order_and_sees_changes() {
        let name = json!({ "type": "m.room.name", "state_key": "", "content": { "name": "a" } });
        let create = json!({ "type": "m.room.create", "state_key": "", "content": {} });
        let renamed = json!({ "type": "m.room.name", "state_key": "", "content": { "name": "b" } });
        let first = ruma::event_id!("$first-invite");
        let second = ruma::event_id!("$second-invite");
        assert_eq!(
            invite_fingerprint(&[name.clone(), create.clone()], first),
            invite_fingerprint(&[create.clone(), name.clone()], first)
        );
        assert_ne!(
            invite_fingerprint(&[create.clone(), renamed], first),
            invite_fingerprint(std::slice::from_ref(&create), first)
        );
        // The same stripped state of a new invite event is a new invite (#124).
        assert_ne!(
            invite_fingerprint(&[create.clone(), name.clone()], first),
            invite_fingerprint(&[create, name], second)
        );
    }
}
