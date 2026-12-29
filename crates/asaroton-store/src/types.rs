//! Domain types exchanged with the store. No SQL leaks past this module.

use asaroton_core::Pdu;
use ruma::{
    DeviceId, MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedEventId, OwnedRoomAliasId,
    OwnedRoomId, OwnedServerName, OwnedServerSigningKeyId, OwnedUserId, RoomId, RoomVersionId,
    UInt, UserId, events::StateEventType,
};

use crate::{Error, KeyNews, Result};

/// Position in the event stream. Positive for live events, negative for backfilled ones.
pub type StreamOrdering = i64;

/// Identifier of a state group.
pub type StateGroupId = i64;

/// Milliseconds since the epoch, as stored.
pub type Ts = i64;

/// Current wall-clock time in Matrix milliseconds.
pub fn now_ts() -> Ts {
    i64::try_from(u64::from(MilliSecondsSinceUnixEpoch::now().0)).unwrap_or(i64::MAX)
}

// ------------------------------------------------------------------ users

/// The longest display name of a profile, in characters, and the longest name of a device. The user
/// directory searches as many.
pub const MAX_DISPLAY_NAME_CHARS: usize = 512;
/// The longest address of a profile's picture. Together they take at most some 4 KiB of each
/// member event, which has 64 KiB for everything.
pub const MAX_AVATAR_URL_BYTES: usize = 1024;

/// A local user account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    pub user_id: OwnedUserId,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
    pub is_admin: bool,
    pub is_guest: bool,
    pub is_deactivated: bool,
    /// Locked by a server admin (Matrix v1.12): every client request but a logout is refused
    /// with `M_USER_LOCKED`, and the sessions stay.
    pub is_locked: bool,
    /// Suspended by a server admin (Matrix v1.13): the account can read but not act towards
    /// others (`M_USER_SUSPENDED`).
    pub is_suspended: bool,
    pub appservice_id: Option<String>,
    pub created_ts: Ts,
    /// Goes up with every new password, with a deactivation and with a sign-out of every device.
    /// What was approved with an earlier one holds no longer.
    pub credential_version: i64,
    /// Custom profile fields (anything besides `displayname` and `avatar_url`).
    pub profile_fields: serde_json::Map<String, serde_json::Value>,
}

/// What stands before the purpose in the `appservice_id` of an account that the server uses itself.
/// The queries of `push_is_current` have it too.
pub const SERVERS_OWN: &str = "io.asaroton.internal.";

impl User {
    /// Whether the server uses this account itself. Nobody can sign in to such an account, nor
    /// act as it.
    pub fn is_servers_own(&self) -> bool {
        (self.appservice_id.as_deref()).is_some_and(|id| id.starts_with(SERVERS_OWN))
    }
}

/// Parameters for creating a user.
#[derive(Clone, Debug)]
pub struct NewUser {
    pub user_id: OwnedUserId,
    pub password_hash: Option<String>,
    pub display_name: Option<String>,
    pub is_admin: bool,
    pub is_guest: bool,
    pub appservice_id: Option<String>,
}

/// The account that a registration is for.
#[derive(Clone, Debug)]
pub(crate) enum RegisteredAccount<'a> {
    New(NewUser),
    /// A guest's, which becomes an ordinary one that signs in with this password.
    Guest {
        user_id: &'a UserId,
        password_hash: &'a str,
    },
}

/// A device belonging to a user.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub display_name: Option<String>,
    pub created_ts: Ts,
    pub last_seen_ts: Option<Ts>,
    pub last_seen_ip: Option<String>,
    pub last_seen_user_agent: Option<String>,
}

/// A device with what the sign-in through OAuth 2.0 asks of it besides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OauthDevice {
    pub device: Device,
    /// The OAuth client that it was let in for.
    pub client_id: Option<String>,
    /// It is the user's dehydrated device (MSC3814), which a client left here, and nobody signed in
    /// with its ID.
    pub dehydrated: bool,
}

/// A new Matrix device session. Its device and both credentials are issued together.
#[derive(Clone, Debug)]
pub struct NewDeviceSession<'a> {
    pub user_id: &'a UserId,
    pub device_id: &'a DeviceId,
    pub display_name: Option<&'a str>,
    pub access_token: &'a str,
    pub access_expires_ts: Option<Ts>,
    pub refresh_token: Option<&'a str>,
}

/// Devices that were deleted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeletedDevices {
    pub devices: Vec<OwnedDeviceId>,
    /// The place of the news of them in the stream of device list changes.
    pub at: Option<i64>,
}

/// How a user is signed out of every device, or of every other one. The credential version goes
/// up with it, so that it ends the browser sessions of the sign-in pages too.
#[derive(Clone, Debug, Default)]
pub struct SignOut {
    /// It stays, with its sessions.
    pub keep_device: Option<OwnedDeviceId>,
    pub new_password: Option<NewPassword>,
}

/// With a new password the pushers go that are not of `SignOut::keep_device`. Of one from before
/// the device was noted with it, the access token it was made with has to be `keep_token`.
#[derive(Clone, Debug)]
pub struct NewPassword {
    pub hash: String,
    pub keep_token: Option<String>,
}

/// Committed revocations from a password reset for cache eviction.
#[derive(Debug, PartialEq, Eq)]
pub struct EmailResetResult {
    pub revoked_access_tokens: Vec<String>,
    pub deleted_devices: Vec<OwnedDeviceId>,
    /// The place of the news of them in the stream of device list changes.
    pub at: Option<i64>,
}

/// Result of presenting a refresh credential.
#[derive(Debug, PartialEq, Eq)]
pub enum RefreshRotation {
    Unknown,
    Expired,
    Rotated(RotatedTokens),
}

/// Credentials committed for a rotation, including the pair reused by a retry.
#[derive(Debug, PartialEq, Eq)]
pub struct RotatedTokens {
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub access_token: String,
    pub refresh_token: String,
    pub access_expires_ts: Option<Ts>,
    /// Access tokens belonging to the source's predecessor, to evict after commit.
    pub revoked_access_tokens: Vec<String>,
}

/// Additional OAuth scope for the Synapse-compatible Matrix admin API.
pub const OAUTH_ADMIN_SCOPE: &str = "urn:synapse:admin:*";

/// OAuth scope tokens are separated by ASCII spaces and compared case-sensitively.
pub fn has_oauth_admin_scope(scope: &str) -> bool {
    scope.split(' ').any(|word| word == OAUTH_ADMIN_SCOPE)
}

/// Current local bearer and account state for authentication of an admin-scope OAuth token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct OauthAdminAccessState {
    pub expired: bool,
    pub refreshable: bool,
    pub is_guest: bool,
    pub is_deactivated: bool,
    pub is_locked: bool,
    pub is_suspended: bool,
    pub admin_eligible: bool,
}

/// The authority recorded when an access or refresh token was issued.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenGrant {
    Classic,
    /// An older token on an OAuth device whose client and scope could not be established.
    LegacyOauth,
    Oauth {
        client_id: String,
        scope: String,
    },
}

/// An access token and what it grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessToken {
    pub grant: TokenGrant,
    pub token: String,
    pub user_id: OwnedUserId,
    pub device_id: Option<OwnedDeviceId>,
    pub created_ts: Ts,
    pub expires_ts: Option<Ts>,
    pub refresh_token: Option<String>,
    pub puppets_user_id: Option<OwnedUserId>,
}

/// A refresh token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefreshToken {
    pub grant: TokenGrant,
    pub token: String,
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub created_ts: Ts,
    pub expires_ts: Option<Ts>,
    pub next_token: Option<String>,
}

// ------------------------------------------------------------------ rooms

/// Room metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomInfo {
    pub room_id: OwnedRoomId,
    pub room_version: RoomVersionId,
    pub creator: Option<OwnedUserId>,
    pub is_public: bool,
    pub created_ts: Ts,
}

/// What a room directory search looks at in one public room: the `name`, `topic` and
/// canonical `alias` from its current state and the type that it was created with (each `None`
/// when the room has none).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicRoomText {
    pub room_id: OwnedRoomId,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub alias: Option<String>,
    pub room_type: Option<String>,
}

/// What the lists of a sliding sync are filtered by, from a room's current state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoomKind {
    pub encrypted: bool,
    /// The type that it was created with.
    pub room_type: Option<String>,
}

/// One erasure of an account (`erase: true` on `/account/deactivate`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Erasure {
    pub user_id: OwnedUserId,
    /// The end of the events stream at that moment.
    pub at: StreamOrdering,
    pub ts: Ts,
}

/// What an account sent before it was erased, which a search does not find.
#[derive(Clone, Debug, serde::Serialize)]
pub struct ErasedSender {
    pub room: String,
    pub sender: String,
    pub at: StreamOrdering,
    pub ts: Ts,
}

/// Which events of a room are old enough for a purge.
#[derive(Clone, Copy, Debug)]
pub struct OldHistory<'a> {
    /// Those that lie after this stream position,
    pub after: StreamOrdering,
    /// and before this one,
    pub before: StreamOrdering,
    /// and are older than this: the time in the event and the moment it came here both lie before
    /// it. The server that sends an event chooses the first.
    pub older_than: Ts,
    /// Without those that users of this server sent.
    pub preserve_server: Option<&'a str>,
}

impl OldHistory<'_> {
    /// Everything before a stream position.
    pub fn before(position: StreamOrdering) -> Self {
        Self {
            after: StreamOrdering::MIN,
            before: position,
            older_than: Ts::MAX,
            preserve_server: None,
        }
    }

    /// Everything older than this.
    pub fn older_than(ts: Ts) -> Self {
        Self {
            older_than: ts,
            ..Self::before(StreamOrdering::MAX)
        }
    }
}

/// How far the removal of what is left of a deleted room is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RoomRemains {
    /// The members of other servers, and then the current state.
    #[default]
    Members,
    /// The state in the room's state groups. MySQL goes on after this group; the others start with
    /// what is left and remove the groups along with it.
    State(StateGroupId),
    /// The events after this position, with what belongs to them.
    Events(StreamOrdering),
    /// The state groups themselves, on MySQL, where the events refer to them.
    Groups,
}

/// A room as the public room directory shows it, from its current state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryRoom {
    pub room_id: OwnedRoomId,
    pub joined_members: i64,
    pub room_type: Option<String>,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub alias: Option<String>,
    pub avatar_url: Option<String>,
    pub join_rule: Option<String>,
    pub history_visibility: Option<String>,
    pub guest_access: Option<String>,
}

/// A member of a room as the user directory shows them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryUser {
    pub room_id: OwnedRoomId,
    pub user_id: OwnedUserId,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
}

/// A third-party identifier (an email address) on an account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserThreepid {
    pub user_id: OwnedUserId,
    pub medium: String,
    pub address: String,
    pub validated_at: Ts,
    pub added_at: Ts,
}

/// Outcome of binding a verification session's address to an account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreepidBinding {
    Bound,
    UnknownOrExpired,
    Unconfirmed,
    InUse,
}

/// Verified mailbox evidence for public registration.
#[derive(Clone, Copy)]
pub enum RegistrationEmail<'a> {
    /// The OAuth registration host has already checked control of this exact mailbox.
    VerifiedAddress(&'a str),
    /// A locally validated registration proof that must be consumed with account creation.
    ClassicSession {
        sid: &'a str,
        client_secret: &'a str,
    },
}

impl std::fmt::Debug for RegistrationEmail<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::VerifiedAddress(_) => "VerifiedAddress(..)",
            Self::ClassicSession { .. } => "ClassicSession { .. }",
        })
    }
}

/// Which account operation a verification authorizes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreepidPurpose {
    Add,
    Registration,
}

impl ThreepidPurpose {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Registration => "registration",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ThreepidConfirmation {
    Confirmed(Option<String>),
    WrongCode,
    UnknownOrExpired,
    TooManyFailures,
}

/// A verification of a third-party identifier in progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreepidSession {
    pub purpose: ThreepidPurpose,
    pub sid: String,
    pub client_secret: String,
    pub medium: String,
    pub address: String,
    /// SHA-256 of the code that was sent, hex.
    pub token_hash: String,
    pub send_attempt: i64,
    pub next_link: Option<String>,
    pub created_ts: Ts,
    pub last_sent_ts: Ts,
    pub expires_ts: Ts,
    pub validated_at: Option<Ts>,
    pub failures: i32,
}

/// Result of reserving a verification code for mail delivery.
#[derive(Debug)]
pub enum ThreepidIssue {
    Reuse(String),
    InFlight,
    RetryAfter(std::time::Duration),
    Send(ThreepidDelivery),
}

/// The code becomes visible when delivery succeeds and this is committed. Dropping it leaves
/// the session as it was and releases its lock.
#[derive(Debug)]
pub struct ThreepidDelivery {
    pub sid: String,
    pub(crate) transaction: ThreepidTransaction,
}

#[derive(Debug)]
pub(crate) enum ThreepidTransaction {
    Postgres(sqlx::Transaction<'static, sqlx::Postgres>),
    #[cfg(feature = "mysql")]
    MySql(crate::mysql::threepids::Delivery),
    #[cfg(feature = "sqlite")]
    Sqlite(Box<crate::sqlite::threepids::Delivery>),
}

impl ThreepidDelivery {
    pub async fn commit(self) -> crate::Result<()> {
        match self.transaction {
            ThreepidTransaction::Postgres(tx) => tx.commit().await?,
            #[cfg(feature = "mysql")]
            ThreepidTransaction::MySql(tx) => tx.commit().await?,
            #[cfg(feature = "sqlite")]
            ThreepidTransaction::Sqlite(delivery) => delivery.commit().await?,
        }
        Ok(())
    }

    pub async fn rollback(self) -> crate::Result<()> {
        match self.transaction {
            ThreepidTransaction::Postgres(tx) => tx.rollback().await?,
            #[cfg(feature = "mysql")]
            ThreepidTransaction::MySql(tx) => tx.rollback().await?,
            #[cfg(feature = "sqlite")]
            // Nothing is written yet.
            ThreepidTransaction::Sqlite(_) => {}
        }
        Ok(())
    }
}

/// A room alias mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomAlias {
    pub alias: OwnedRoomAliasId,
    pub room_id: OwnedRoomId,
    pub creator: Option<OwnedUserId>,
}

// ------------------------------------------------------------------ events

/// An auth link into an event, as [`crate::EventStore::auth_citers`] finds it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AuthCiter {
    /// The event citing.
    pub citer: OwnedEventId,
    /// The event it cites as an auth event.
    pub cited: OwnedEventId,
    /// Whether a stored event cites `citer` as an auth event in turn.
    pub citer_is_cited: bool,
}

/// An event as stored, with its position and persistence flags.
#[derive(Clone, Debug)]
pub struct StoredEvent {
    pub pdu: Pdu,
    pub stream_ordering: StreamOrdering,
    /// The state group *after* this event; `None` for outliers.
    pub state_group: Option<StateGroupId>,
    pub soft_failed: bool,
    pub outlier: bool,
    /// Once the event has been redacted, `pdu` holds the redacted copy.
    pub redacted: bool,
    /// The original thread of a redacted send, for read positions alone: its sender's own, and
    /// whether a receipt in a thread names an event of it. Never include it in the event or in
    /// relation summaries. `None`: the main timeline, but for a reaction, of which it is not known
    /// then.
    pub redacted_thread: Option<RedactedThread>,
    /// When this server received the event (ms; for its own, when it made it).
    pub received_ts: Ts,
}

/// The timeline that a redacted event was in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RedactedThread {
    /// The main timeline.
    Main,
    /// The thread with this root.
    Of(OwnedEventId),
}

impl RedactedThread {
    const IN_MAIN: &str = r#"{"thread":"main"}"#;

    /// As `original_json` has it.
    pub(crate) fn kept(&self) -> String {
        match self {
            Self::Main => Self::IN_MAIN.to_owned(),
            Self::Of(root) => serde_json::json!({
                "content": { "m.relates_to": { "event_id": root, "rel_type": "m.thread" } }
            })
            .to_string(),
        }
    }
}

/// How far an event's relations are followed to find its thread, as the specification
/// recommends.
pub const MOST_HOPS: usize = 3;

/// An event waiting for auth events, or for what it builds on, that could not be obtained when it
/// arrived. In the latter case it is not stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwaitingAuth {
    pub event_id: OwnedEventId,
    pub room_id: OwnedRoomId,
    /// The server that delivered the event.
    pub origin: OwnedServerName,
    pub first_ts: Ts,
    pub tries: i32,
}

/// A ban or a kick that is not in the state of its room, as it cites a member event of its user
/// that cannot be checked here. It counts for what that user sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldBan {
    pub room_id: OwnedRoomId,
    pub user_id: OwnedUserId,
    pub event_id: OwnedEventId,
    /// Not a kick.
    pub is_ban: bool,
    pub depth: i64,
    /// The member event of the user in the state of the room by then.
    pub member_event: Option<OwnedEventId>,
}

/// The columns `event_id, is_ban, depth, member_event` of [`HeldBan`].
pub(crate) type HeldBanRow = (String, bool, i64, Option<String>);

impl HeldBan {
    pub(crate) fn from_row(room_id: &RoomId, user_id: &UserId, row: HeldBanRow) -> Result<Self> {
        let id = |id: String| {
            OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(format!("held_bans: {e}")))
        };
        let (event_id, is_ban, depth, member_event) = row;
        Ok(Self {
            room_id: room_id.to_owned(),
            user_id: user_id.to_owned(),
            event_id: id(event_id)?,
            is_ban,
            depth,
            member_event: member_event.map(id).transpose()?,
        })
    }

    /// Who has one, and in which room.
    pub(crate) fn users(rows: Vec<(String, String)>) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        let corrupt = |e: ruma::IdParseError| Error::Corrupt(format!("held_bans: {e}"));
        let rows = rows.into_iter().map(|(room, user)| {
            let room = OwnedRoomId::try_from(room).map_err(corrupt)?;
            Ok((room, OwnedUserId::try_from(user).map_err(corrupt)?))
        });
        rows.collect()
    }
}

impl StoredEvent {
    /// The event ID.
    pub fn event_id(&self) -> &ruma::EventId {
        self.pdu.event_id()
    }

    /// Which timeline the sender read by sending this event.
    pub fn read_thread_root(&self) -> Option<OwnedEventId> {
        if self.redacted {
            return match &self.redacted_thread {
                Some(RedactedThread::Of(root)) => Some(root.clone()),
                Some(RedactedThread::Main) | None => None,
            };
        }
        serde_json::from_str::<ReadContent>(self.pdu.content().get())
            .ok()?
            .thread_root()
    }

    /// The event that this one relates to or redacts. When it names no thread itself, it is in
    /// the thread of that one.
    pub fn target(&self) -> Option<OwnedEventId> {
        if let Some(redacted) = self.pdu.redacts() {
            return Some(redacted.to_owned());
        }
        let content = serde_json::from_str::<ReadContent>(self.pdu.content().get()).ok()?;
        content.relation.map(|relation| relation.event_id)
    }
}

#[derive(serde::Deserialize)]
struct ReadContent {
    #[serde(rename = "m.relates_to")]
    relation: Option<ReadRelation>,
}

#[derive(serde::Deserialize)]
struct ReadRelation {
    rel_type: String,
    event_id: OwnedEventId,
}

impl ReadContent {
    fn thread_root(self) -> Option<OwnedEventId> {
        let relation = self.relation?;
        (relation.rel_type == "m.thread").then_some(relation.event_id)
    }
}

/// What a redaction leaves of the event from before it, for `original_json`: the thread it was in,
/// which unread counts need, and nothing else. That there is something says it is redacted.
pub fn kept_of_redacted(original: &str) -> String {
    redacted_thread(original).map_or_else(|| "{}".to_owned(), |thread| thread.kept())
}

/// The thread a redacted event was in, from its `original_json`.
pub(crate) fn redacted_thread(original: &str) -> Option<RedactedThread> {
    if original == RedactedThread::IN_MAIN {
        return Some(RedactedThread::Main);
    }
    let root = related(original)?.thread_root()?;
    Some(RedactedThread::Of(root))
}

fn related(json: &str) -> Option<ReadContent> {
    #[derive(serde::Deserialize)]
    struct Event {
        content: ReadContent,
    }
    Some(serde_json::from_str::<Event>(json).ok()?.content)
}

/// The event that the one with this JSON relates to, as [`StoredEvent::target`] has it.
pub(crate) fn related_event(json: &str) -> Option<OwnedEventId> {
    Some(related(json)?.relation?.event_id)
}

/// Canonical stored JSON after adding a signature, if it was changed. A malformed
/// signature container is left alone so other servers' data is preserved.
pub(crate) fn with_event_signature(
    json: &str,
    event_id: &ruma::EventId,
    server: &str,
    key_id: &str,
    signature: &str,
) -> crate::Result<Option<String>> {
    use asaroton_core::canonical;
    use ruma::{CanonicalJsonObject, CanonicalJsonValue};

    let mut object = canonical::from_stored(json)
        .map_err(|e| crate::Error::Corrupt(format!("event {event_id}: {e}")))?;
    let CanonicalJsonValue::Object(servers) = object
        .entry("signatures".to_owned())
        .or_insert_with(|| CanonicalJsonValue::Object(CanonicalJsonObject::new()))
    else {
        return Ok(None);
    };
    let CanonicalJsonValue::Object(keys) = servers
        .entry(server.to_owned())
        .or_insert_with(|| CanonicalJsonValue::Object(CanonicalJsonObject::new()))
    else {
        return Ok(None);
    };
    if matches!(keys.get(key_id), Some(CanonicalJsonValue::String(value)) if value == signature) {
        return Ok(None);
    }
    keys.insert(
        key_id.to_owned(),
        CanonicalJsonValue::String(signature.to_owned()),
    );
    Ok(Some(canonical::to_string(&object)))
}

/// A `(type, state_key)` to event ID mapping.
pub type StateDelta = Vec<((StateEventType, String), OwnedEventId)>;

/// How to assign a state group to an event being persisted.
#[derive(Clone, Debug)]
pub enum EventState {
    /// Outlier: we know nothing about the state around this event.
    Outlier,
    /// Reuse an existing state group (non-state events share their prev event's group).
    Existing(StateGroupId),
    /// Create a new group as a delta on top of `prev` (or a full state if `prev` is `None`).
    New {
        prev: Option<StateGroupId>,
        delta: StateDelta,
    },
}

/// A change to the room's current state resulting from persisting an event.
#[derive(Clone, Debug, Default)]
pub struct CurrentStateDelta {
    /// Entries to insert or replace.
    pub upsert: StateDelta,
    /// Entries to remove (only happens after state resolution reverts something).
    pub remove: Vec<(StateEventType, String)>,
    /// Leaves for users of this server whose membership is among `remove`: that they are out
    /// of the room is told by these. They are stored as outliers before the event itself and
    /// make up the user's membership from then on. They are no part of the room's state:
    /// only this server has them, so no event may name them as an auth event.
    pub left: Vec<Pdu>,
}

/// Everything the store needs to persist one event atomically. The service layer computes all
/// of it (auth, state, extremities); the store only writes.
#[derive(Clone, Debug)]
pub struct PersistEvent {
    pub pdu: Pdu,
    pub state: EventState,
    pub soft_failed: bool,
    /// Backfilled events get a negative stream ordering so they never show up as "new".
    pub backfilled: bool,
    /// A pre-reserved stream ordering (see `reserve_backfill_orderings`); otherwise the next
    /// value of the live or backfill sequence is used.
    pub stream_ordering: Option<StreamOrdering>,
    /// Changes to current state; `None` if the event does not affect it (rejected, soft-failed,
    /// outlier, or a non-state event).
    pub current_state_delta: Option<CurrentStateDelta>,
    /// New set of forward extremities for the room, if changed.
    pub forward_extremities: Option<Vec<OwnedEventId>>,
}

impl CurrentStateDelta {
    /// The leaves of [`Self::left`], as event ID and user.
    pub(crate) fn departed(&self) -> impl Iterator<Item = (&str, &str)> {
        self.left
            .iter()
            .filter_map(|leave| Some((leave.event_id().as_str(), leave.state_key()?)))
    }
}

impl PersistEvent {
    /// The leaves that the event's change of the room's state comes with, to be stored
    /// before it.
    pub(crate) fn departures(&self) -> Vec<Self> {
        self.current_state_delta
            .iter()
            .flat_map(|delta| &delta.left)
            .map(|leave| Self {
                pdu: leave.clone(),
                state: EventState::Outlier,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .collect()
    }
}

/// What an event was sent for. It is settled in the transaction that stores the event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SentAs {
    /// A request with a transaction ID: when the client asks again, it gets this event.
    Request {
        user_id: OwnedUserId,
        device_id: Option<OwnedDeviceId>,
        /// The transaction ID with the endpoint it was used on.
        txn_key: String,
        /// The transaction ID as the client gave it, echoed in `unsigned`.
        client_txn_id: String,
    },
    /// A delayed event (MSC4140), which has to be pending still, or nothing is stored
    /// ([`Error::NotPending`](crate::Error::NotPending)).
    Delayed {
        delay_id: String,
        now: Ts,
        /// Whether its timeout must have passed: a restart that was written first wins.
        due: bool,
    },
}

/// What the store reports after persisting an event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedEvent {
    pub event_id: OwnedEventId,
    pub stream_ordering: StreamOrdering,
    pub state_group: Option<StateGroupId>,
    /// It was written with this call: stored, or given its place in the timeline. Otherwise it was
    /// here before, and keeps the position and the state group that it had. Nothing else that came
    /// with it was written then either.
    ///
    /// So it is true as well for an outlier that gets its place, and for an event that was stored as
    /// rejected and is accepted after all: both get the position and the state group given here, and
    /// the changes of the room's state that came with them are made. It is false for an accepted
    /// outlier that fails its checks when it is to get a place, as that stays what it was.
    pub written: bool,
    /// The event is a redaction that could not be applied yet: clients do not see it.
    pub held_back: bool,
    /// The event as it was stored, if a redaction was already waiting for it.
    pub redacted: Option<Pdu>,
    /// The redactions that were held back until this event came, with the live position each
    /// got after it: clients are to hear of them now.
    pub released: Vec<(Pdu, StreamOrdering)>,
}

impl PersistedEvent {
    pub(crate) fn new(
        event_id: OwnedEventId,
        stream_ordering: StreamOrdering,
        state_group: Option<StateGroupId>,
    ) -> Self {
        Self {
            event_id,
            stream_ordering,
            state_group,
            written: true,
            held_back: false,
            redacted: None,
            released: Vec::new(),
        }
    }

    /// Of an event that is left as it was.
    pub(crate) fn as_it_was(
        event_id: OwnedEventId,
        stream_ordering: StreamOrdering,
        state_group: Option<StateGroupId>,
    ) -> Self {
        Self {
            written: false,
            ..Self::new(event_id, stream_ordering, state_group)
        }
    }
}

/// A row of current state, including the denormalised membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrentStateEntry {
    pub event_type: StateEventType,
    pub state_key: String,
    pub event_id: OwnedEventId,
}

/// A user's membership in a room.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Membership {
    pub room_id: OwnedRoomId,
    pub user_id: OwnedUserId,
    pub membership: ruma::events::room::member::MembershipState,
    pub event_id: OwnedEventId,
    pub sender: OwnedUserId,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
    pub stream_ordering: StreamOrdering,
    /// The user asked to forget this room (hidden from sync until they rejoin).
    pub forgotten: bool,
}

/// A read receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub room_id: OwnedRoomId,
    pub user_id: OwnedUserId,
    pub receipt_type: String,
    /// `None` = unthreaded.
    pub thread_id: Option<String>,
    pub event_id: OwnedEventId,
    pub data: serde_json::Value,
    pub stream_id: i64,
}

/// Direction for paginating a timeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forwards,
    Backwards,
}

impl Direction {
    /// The stream position that comes before all others in this direction.
    pub fn first_position(self) -> StreamOrdering {
        match self {
            Self::Forwards => StreamOrdering::MIN,
            Self::Backwards => StreamOrdering::MAX,
        }
    }
}

// ------------------------------------------------------------------ account data

/// One account data entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountData {
    pub room_id: Option<OwnedRoomId>,
    pub data_type: String,
    pub content: serde_json::Value,
    pub stream_id: i64,
}

impl AccountData {
    /// Deleted account data (MSC3391) is kept as an empty object so that incremental syncs can
    /// report the deletion.
    #[must_use]
    pub fn is_deleted(&self) -> bool {
        self.content
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
    }
}

// ------------------------------------------------------------------ stream positions

/// The streams whose positions go into sync tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStream {
    Events,
    /// Account data and push rules, which share a sequence.
    AccountData,
    Receipts,
    ToDevice,
    DeviceLists,
    ThreadSubscriptions,
    ProfileUpdates,
}

/// The newest position of every stream a sync token tracks, read in one query.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamPositions {
    pub events: i64,
    pub account_data: i64,
    pub receipts: i64,
    pub to_device: i64,
    pub device_lists: i64,
    pub thread_subscriptions: i64,
    pub profile_updates: i64,
}

// ------------------------------------------------------------------ thread subscriptions

/// A user's subscription state for one thread (MSC4306).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThreadSubscription {
    pub room_id: OwnedRoomId,
    pub thread_root: OwnedEventId,
    pub subscribed: bool,
    pub automatic: bool,
    /// Bump stamp: when this state was last changed.
    pub stream_id: i64,
    /// The newest event position at the time of the last unsubscription.
    pub unsubscribed_at: Option<i64>,
}

// ------------------------------------------------------------------ delayed events

/// An event scheduled to be sent later (MSC4140).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelayedEvent {
    pub delay_id: String,
    pub user_id: OwnedUserId,
    pub device_id: Option<OwnedDeviceId>,
    pub room_id: OwnedRoomId,
    pub event_type: String,
    pub state_key: Option<String>,
    pub content: serde_json::Value,
    pub delay_ms: i64,
    /// When the current timeout started (ms); the event is due at `running_since + delay_ms`.
    pub running_since: i64,
    pub txn_id: Option<String>,
    /// How it ended, once it was sent or cancelled; `None` while it is pending.
    pub finalised: Option<DelayedEventFinalised>,
    /// Sent as a sticky event (MSC4354) when it fires.
    pub sticky: Option<asaroton_core::sticky::Sticky>,
}

/// A pending delayed event whose timeout has passed: which it is, and whose turn it is in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DueDelayedEvent {
    pub delay_id: String,
    pub room_id: OwnedRoomId,
    pub user_id: OwnedUserId,
}

impl DueDelayedEvent {
    pub(crate) fn read(delay_id: String, room_id: String, user_id: String) -> crate::Result<Self> {
        let corrupt = |e: ruma::IdParseError| crate::Error::Corrupt(e.to_string());
        Ok(Self {
            delay_id,
            room_id: OwnedRoomId::try_from(room_id).map_err(corrupt)?,
            user_id: OwnedUserId::try_from(user_id).map_err(corrupt)?,
        })
    }
}

/// How a delayed event ended (kept for a while after it was sent or cancelled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelayedEventFinalised {
    /// When it was sent or cancelled (ms).
    pub ts: i64,
    /// The event it became, if it was sent.
    pub event_id: Option<String>,
    /// The standard error response, if sending it failed and it was cancelled for that.
    pub error: Option<serde_json::Value>,
}

// ------------------------------------------------------------------ rtc (MSC4195)

/// Who an `OpenID` token belongs to, as `GET /_matrix/federation/v1/openid/userinfo` says it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OpenIdOwner {
    #[serde(rename = "sub")]
    pub user_id: OwnedUserId,
    /// The device that asked for the token, for this server alone. Not known of another server's
    /// token.
    #[serde(skip)]
    pub device_id: Option<OwnedDeviceId>,
    /// The address of the service the token is for, when the client that asked for it said so.
    /// Not in the specification.
    #[serde(
        rename = "net.oele.openid_audience",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub audience: Option<String>,
}

/// A participant this server issued a `LiveKit` token to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RtcParticipant {
    pub lk_room: String,
    pub lk_identity: String,
    pub user_id: OwnedUserId,
    /// The device that asked for the token. Not known of another server's user, of an application
    /// service that acts without one, and of what was stored until 29 December 2026.
    pub device_id: Option<OwnedDeviceId>,
    pub room_id: OwnedRoomId,
    pub issued_ts: i64,
}

/// What a participant's record says, with what the database has of its user now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RtcStanding {
    pub participant: RtcParticipant,
    /// Whether the device that asked for the token is not there any more.
    pub is_device_gone: bool,
    pub is_joined: bool,
    pub is_deactivated: bool,
    pub is_locked: bool,
    pub is_suspended: bool,
    pub is_shadow_banned: bool,
}

/// A delayed leave event whose restarting the server took over from the client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelegatedLeave {
    pub delay_id: String,
    pub user_id: OwnedUserId,
    pub room_id: OwnedRoomId,
    pub lk_room: String,
    pub lk_identity: String,
    pub created_ts: i64,
    /// When the participant was last seen connected to the SFU; `None` until first seen.
    pub connected_ts: Option<i64>,
}

// ------------------------------------------------------------------ keys

/// One of this server's own signing keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSigningKey {
    pub key_id: OwnedServerSigningKeyId,
    pub seed_b64: String,
    pub created_ts: Ts,
    pub expired_ts: Option<Ts>,
}

/// A cached verify key of a remote server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteVerifyKey {
    pub server_name: OwnedServerName,
    pub key_id: OwnedServerSigningKeyId,
    pub verify_key_b64: String,
    pub valid_until_ts: Ts,
    pub expired_ts: Option<Ts>,
    pub fetched_ts: Ts,
    pub fetched_from: OwnedServerName,
    pub key_json: String,
}

// ------------------------------------------------------------------ e2ee & to-device

/// How long a one-time key that was given out stays known, so that a client that repeats an upload
/// does not bring it back.
pub(crate) const CLAIMED_KEYS_KNOWN_MS: Ts = 24 * 60 * 60 * 1000;

/// A one-time or fallback key as uploaded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OneTimeKeyRow {
    pub algorithm: String,
    pub key_id: String,
    pub key: serde_json::Value,
}

/// A validated device and its keys, ready to publish together (MSC3814).
#[derive(Clone)]
pub struct DehydratedDeviceUpload {
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub display_name: Option<String>,
    pub device_data: serde_json::Value,
    pub device_keys: serde_json::Value,
    pub one_time_keys: Vec<OneTimeKeyRow>,
    pub fallback_keys: Vec<OneTimeKeyRow>,
    /// Told if the keys changed. Its servers hear of a device that is replaced as well.
    pub news: KeyNews,
}

impl std::fmt::Debug for DehydratedDeviceUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DehydratedDeviceUpload")
            .field("device_id", &self.device_id)
            .finish_non_exhaustive()
    }
}

/// What became of a user's dehydrated device.
#[derive(Debug, PartialEq, Eq)]
pub struct DehydratedDeviceChange {
    pub removed: Option<OwnedDeviceId>,
    /// The place of the news in the stream of device list changes. None: no key changed.
    pub at: Option<i64>,
}

/// A to-device message waiting for a device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToDeviceMessage {
    pub stream_id: i64,
    pub sender: OwnedUserId,
    pub event_type: String,
    pub content: serde_json::Value,
}

/// An account that was deactivated and for which something is still to be done.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnfinishedDeparture {
    pub user_id: OwnedUserId,
    /// Its data is to be deleted as well.
    pub erase: bool,
    /// When it was last deactivated.
    pub since_ts: Ts,
}

/// A user whose new name or picture is not in all their rooms yet.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnfinishedProfile {
    pub user_id: OwnedUserId,
    /// Where the events were at the change. A member event of the user up to here is from before.
    pub events_at: StreamOrdering,
    /// Goes up with each change, until all is done.
    pub change_no: i64,
    /// When the last change was.
    pub since_ts: Ts,
}

/// Membership requirement at push delivery time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PushRecipient {
    /// The recipient must still be joined to the event's room.
    Joined,
    /// The invitation must still be pending. Use its position and outlier
    /// status at selection time, since promotion can change both.
    Invitee {
        stream_ordering: StreamOrdering,
        outlier: bool,
    },
}

impl PushRecipient {
    /// Only a queued outlier can precede its projection into room membership.
    pub(crate) fn outlier_position(self) -> Option<StreamOrdering> {
        match self {
            Self::Invitee {
                stream_ordering,
                outlier: true,
            } => Some(stream_ordering),
            _ => None,
        }
    }
}

/// A pusher.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pusher {
    pub enabled: bool,
    pub device_id: Option<String>,
    pub user_id: OwnedUserId,
    pub app_id: String,
    pub pushkey: String,
    pub kind: String,
    pub app_display_name: String,
    pub device_display_name: String,
    pub profile_tag: Option<String>,
    pub lang: String,
    pub data: serde_json::Value,
    /// Access token that created the pusher (if known).
    pub access_token: Option<String>,
}

// ------------------------------------------------------------------ federation

/// A queued outbound federation item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxItem {
    pub id: i64,
    pub destination: OwnedServerName,
    pub kind: OutboxKind,
    /// The event of a [`OutboxKind::Pdu`], read together with the row: the room can be deleted
    /// before the event is sent. `None` when it is not here.
    pub event: Option<QueuedEvent>,
    /// When the item was queued.
    pub created_ts: Ts,
}

/// An event as it goes to another server, with its place here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedEvent {
    /// The text of its federation JSON.
    pub json: String,
    pub room_id: OwnedRoomId,
    pub stream_ordering: StreamOrdering,
}

impl QueuedEvent {
    /// From the columns of a row that has an event or not.
    pub(crate) fn read(
        json: Option<String>,
        room_id: Option<String>,
        stream_ordering: Option<StreamOrdering>,
    ) -> Option<Self> {
        Some(Self {
            json: json?,
            room_id: room_id?.try_into().ok()?,
            stream_ordering: stream_ordering?,
        })
    }
}

/// What an outbox row carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxKind {
    Pdu(OwnedEventId),
    Edu(serde_json::Value),
}

/// The `edu_type` of a queued event whose room was deleted here. The event is gone from the
/// database, so the row carries it: `content.pdu` is the text of its federation JSON,
/// `content.room_id` its room and, for a membership, `content.user_id` whose it is. (Rows from
/// before 30 December 2026 have the text only.) Such a row is an EDU because only those carry
/// anything. It goes out as the event that it is.
pub const KEPT_PDU: &str = "org.asaroton.kept_pdu";

/// Retry state for a remote server.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DestinationState {
    pub failure_ts: Option<Ts>,
    pub retry_last_ts: Option<Ts>,
    pub retry_interval_ms: i64,
    pub last_successful_ts: Option<Ts>,
    /// What the last failed transaction failed with, as the sender compares it (the error
    /// without the transaction ID); `None` once one goes through.
    pub last_failure: Option<String>,
}

/// Cached server discovery result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveryEntry {
    pub server_name: OwnedServerName,
    pub host: String,
    pub port: u16,
    pub host_header: String,
    pub tls_name: String,
    pub expires_ts: Ts,
}

// ------------------------------------------------------------------ media

/// Files kept here that others published: they are fetched again when asked for, so each kind
/// can be held to a size on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaCopies {
    /// The copies of other servers' media.
    OtherServers,
    /// The pictures of link previews. They are this server's media, and the only media of it
    /// that nobody uploaded.
    Previews,
}

impl MediaCopies {
    /// What a file of `size` counts for: at least a block of the disk, so that a great many tiny
    /// files have a limit as well.
    #[must_use]
    pub const fn on_disk(size: i64) -> i64 {
        if size < 4096 { 4096 } else { size }
    }
}

/// Stored media metadata. A file that is not here can have a record without a size: one of another
/// server that nobody asked for yet, and one that was deleted while it was in quarantine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaInfo {
    pub server_name: OwnedServerName,
    pub media_id: String,
    pub user_id: Option<OwnedUserId>,
    pub content_type: Option<String>,
    pub size: Option<i64>,
    pub upload_name: Option<String>,
    pub sha256: Option<String>,
    pub created_ts: Ts,
    /// `None` while an async upload is still pending.
    pub uploaded_ts: Option<Ts>,
    pub quarantined: bool,
}

/// A generated thumbnail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThumbnailInfo {
    pub width: u32,
    pub height: u32,
    pub method: String,
    pub content_type: String,
    pub size: i64,
}

/// Convert a `UInt` depth/timestamp into the `i64` the database wants.
pub fn uint_to_i64(v: UInt) -> i64 {
    i64::try_from(u64::from(v)).unwrap_or(i64::MAX)
}

/// One relation (`m.relates_to`) pointing at an event.
#[derive(Debug, Clone)]
pub struct RelationRow {
    pub event_id: OwnedEventId,
    pub rel_type: String,
    pub event_type: String,
    pub sender: OwnedUserId,
    pub origin_server_ts: i64,
    pub stream_ordering: StreamOrdering,
    pub depth: i64,
    /// The state at the event.
    pub state_group: Option<StateGroupId>,
}

/// A thread root with the position of its latest reply.
#[derive(Debug, Clone)]
pub struct ThreadSummary {
    pub root: StoredEvent,
    pub latest_stream_ordering: StreamOrdering,
}

/// How `/search` matches text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchMode {
    /// Whole words via the lexeme vector (stemmed, stop words dropped).
    #[default]
    Word,
    /// Case-insensitive substrings of the plain text.
    Substring,
    /// The union of both.
    Both,
}

/// A `/search` request as the store sees it.
#[derive(Clone, Debug)]
pub struct SearchQuery<'a> {
    pub term: &'a str,
    pub mode: SearchMode,
    /// Substring terms shorter than this are ignored.
    pub min_length: usize,
    pub order_recent: bool,
    pub offset: usize,
    pub limit: usize,
    /// Whether the number of all matches is asked for; it can take as long as the page.
    pub counted: bool,
    /// Conditions of the query itself, so the count and the pages describe the filtered set.
    pub filter: &'a SearchFilter,
}

// Rust's regex syntax does not use a lookbehind; consume the www boundary instead.
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) const SEARCH_LINK_PATTERN: &str = concat!(
    r#"https?://[^\s/?#.,;:!"'()<>\[\]]"#,
    r#"|(?:^|[^A-Za-z0-9_.@/:-])www\.[^\s<>"'.]+\.[^\s<>"']+"#,
);

// Unquoted Matrix full-text queries ignore common English words.
pub(crate) const SEARCH_STOP_WORDS: &str = concat!(
    "a about above after again against all am an and any are as at be because been before being below ",
    "between both but by can did do does doing don down during each few for from further had has have ",
    "having he her here hers herself him himself his how i if in into is it its itself just me more ",
    "most my myself no nor not now of off on once only or other our ours ourselves out over own s same ",
    "she should so some such t than that the their theirs them themselves then there these they this ",
    "those through to too under until up very was we were what when where which while who whom why ",
    "will with you your yours yourself yourselves"
);

/// Whether words written with this character are often no longer than one or two: Han characters,
/// kana, Hangul, and the scripts of South-East Asia that put no spaces between words.
fn writes_short_words(c: char) -> bool {
    matches!(c,
        '\u{e00}'..='\u{eff}'       // Thai, Lao
        | '\u{1000}'..='\u{109f}'   // Myanmar
        | '\u{1100}'..='\u{11ff}'   // Hangul
        | '\u{1780}'..='\u{17ff}'   // Khmer
        | '\u{3005}'..='\u{3007}'
        | '\u{3040}'..='\u{31ff}'   // kana, Bopomofo, Hangul
        | '\u{3400}'..='\u{4dbf}'
        | '\u{4e00}'..='\u{9fff}'
        | '\u{ac00}'..='\u{d7ff}'   // Hangul
        | '\u{f900}'..='\u{faff}'
        | '\u{ff66}'..='\u{ffdc}'   // halfwidth kana and Hangul
        | '\u{20000}'..='\u{323af}')
}

/// Whitespace-separated terms, with double-quoted phrases kept whole and terms shorter than
/// `min_length` characters dropped (a trigram index needs three characters to be useful). In a
/// script that has words of one or two characters, those stay.
pub(crate) fn substring_terms(query: &str, min_length: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for c in query.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                if !quoted && !current.is_empty() {
                    out.push(std::mem::take(&mut current));
                }
            }
            c if c.is_whitespace() && !quoted => {
                if !current.is_empty() {
                    out.push(std::mem::take(&mut current));
                }
            }
            c => current.push(c),
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out.into_iter()
        .filter(|t| t.chars().count() >= min_length.max(1) || t.chars().any(writes_short_words))
        .collect()
}

/// The types of the events that have a text to search.
pub const SEARCHED_TYPES: [&str; 3] = ["m.room.message", "m.room.name", "m.room.topic"];

/// Of these rooms the events at these stream positions, and no others.
#[derive(Clone, Debug)]
pub struct SeenEvents {
    pub rooms: Vec<OwnedRoomId>,
    pub at: Vec<StreamOrdering>,
}

/// A room that is searched from one stream position up to another, both included.
#[derive(Clone, Debug, serde::Serialize)]
pub struct RoomPart {
    pub room: String,
    pub first: StreamOrdering,
    pub last: StreamOrdering,
}

/// What `/search` results must also satisfy: the spec's `RoomEventFilter` fields and the
/// `net.oele.search_filters` extension. `None` and empty `not_` lists leave a field out.
#[derive(Clone, Debug, Default)]
pub struct SearchFilter {
    pub senders: Option<Vec<String>>,
    pub not_senders: Vec<String>,
    pub types: Option<Vec<String>>,
    pub not_types: Vec<String>,
    /// Non-state events from these senders are left out (the searcher's ignored users).
    pub ignored: Vec<String>,
    /// What these senders sent in these rooms before they were erased is left out: the searcher
    /// joined the room later.
    pub erased: Vec<ErasedSender>,
    /// The rooms of which only a part is searched: those that the searcher left.
    pub parts: Vec<RoomPart>,
    /// The rooms of which only some events are searched: those that the searcher was found to see.
    pub seen: Option<SeenEvents>,
    /// `contains_url`: `true` only events whose content has a `url`, `false` only those without.
    pub contains_url: Option<bool>,
    /// Only events with `origin_server_ts >= after` (milliseconds).
    pub after: Option<i64>,
    /// Only events with `origin_server_ts < before` (milliseconds).
    pub before: Option<i64>,
    /// Only `m.room.message` events with one of these msgtypes (an edit's `m.new_content`
    /// msgtype counts for the edit).
    pub msgtypes: Option<Vec<String>>,
    /// `true` only events whose body has an http(s) link, `false` only those without.
    pub contains_link: Option<bool>,
    /// The event types the request's `keys` cover (`content.body` → `m.room.message`,
    /// `content.name` → `m.room.name`, `content.topic` → `m.room.topic`); `None` for all.
    pub key_types: Option<Vec<String>>,
}

impl SearchFilter {
    /// Whether the filter narrows the results beyond rooms and keys: a search without words
    /// (`net.oele.search_without_words`) needs one, or it would be `/messages` by another name.
    pub fn narrows(&self) -> bool {
        self.senders.is_some()
            || !self.not_senders.is_empty()
            || self.types.is_some()
            || !self.not_types.is_empty()
            || self.contains_url.is_some()
            || self.after.is_some()
            || self.before.is_some()
            || self.msgtypes.is_some()
            || self.contains_link.is_some()
    }
}

/// A full-text search hit.
#[derive(Debug, Clone)]
pub struct SearchHit {
    pub event: StoredEvent,
    pub rank: f64,
}

/// A key backup version.
#[derive(Debug, Clone)]
pub struct BackupVersion {
    pub version: String,
    /// `{"algorithm": ..., "auth_data": ...}` exactly as the client sent it.
    pub algorithm: serde_json::Value,
    pub etag: i64,
    pub count: i64,
}

/// One backed-up session key.
#[derive(Debug, Clone)]
pub struct BackupKey {
    pub room_id: OwnedRoomId,
    pub session_id: String,
    pub first_message_index: i64,
    pub forwarded_count: i64,
    pub is_verified: bool,
    /// The full `KeyBackupData` JSON.
    pub data: serde_json::Value,
}

impl BackupKey {
    /// Whether `new` should replace `self` (spec: verified beats unverified, then lower
    /// `first_message_index`, then lower `forwarded_count`).
    pub fn should_be_replaced_by(&self, new: &BackupKey) -> bool {
        if new.is_verified != self.is_verified {
            return new.is_verified;
        }
        if new.first_message_index != self.first_message_index {
            return new.first_message_index < self.first_message_index;
        }
        new.forwarded_count < self.forwarded_count
    }
}

/// Filters for the admin user listing.
#[derive(Clone, Debug, Default)]
pub struct UserListQuery {
    /// Substring of the user ID or display name.
    pub name: Option<String>,
    pub include_guests: bool,
    pub include_deactivated: bool,
    pub admins_only: bool,
    pub limit: i64,
    pub offset: i64,
}

/// Which part of the account summary determines the order of an administrative listing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AdminUserOrder {
    #[default]
    Name,
    DisplayName,
    Guest,
    Admin,
    Disabled,
    Locked,
    Creation,
    LastSeen,
    Avatar,
    UserType,
    ShadowBanned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccountKind {
    Support,
    Bot,
}
impl AccountKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Support => "support",
            Self::Bot => "bot",
        }
    }
}

/// Criteria for account browsing. An absent status filter includes either value.
#[derive(Debug, Default)]
pub struct AdminUserQuery {
    pub name: Option<String>,
    pub user_id: Option<String>,
    pub exact_id: Option<OwnedUserId>,
    pub guests: bool,
    pub locked: bool,
    pub deactivated: Option<bool>,
    pub admins: Option<bool>,
    pub exclude_untyped: bool,
    pub exclude_support: bool,
    pub exclude_bot: bool,
    pub order: AdminUserOrder,
    pub reverse: bool,
    pub offset: i64,
    pub limit: i64,
}

#[derive(Debug)]
pub struct AdminUser {
    pub user_type: Option<String>,
    pub shadow_banned: bool,
    pub user: User,
    pub last_seen_ts: Option<Ts>,
    pub erased: bool,
}

/// Durable outcome of an operator request. Completed records survive a restart and a room purge.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct AdminRoomTask {
    pub task_id: String,
    pub room_id: String,
    pub action: String,
    pub status: String,
    pub updated_ms: i64,
    pub outcome: Option<String>,
    pub failure: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::{RedactedThread, kept_of_redacted, redacted_thread};

    #[test]
    fn only_a_thread_reply_preserves_a_thread_read_position() {
        let reply = r#"{"content":{"m.relates_to":{"rel_type":"m.thread","event_id":"$root"}}}"#;
        let root = RedactedThread::Of(ruma::event_id!("$root").to_owned());
        assert_eq!(redacted_thread(reply), Some(root));
        assert!(redacted_thread(&reply.replace("m.thread", "m.replace")).is_none());
        assert!(redacted_thread(&reply.replace("$root", "invalid")).is_none());
        assert!(redacted_thread(r#"{"content":{}}"#).is_none());
    }

    #[test]
    fn what_is_kept_of_a_redacted_event_stays_as_it_is() {
        let root = RedactedThread::Of(ruma::event_id!("$root").to_owned());
        for thread in [root, RedactedThread::Main] {
            let kept = thread.kept();
            assert_eq!(redacted_thread(&kept), Some(thread));
            assert_eq!(kept_of_redacted(&kept), kept);
        }
        assert_eq!(kept_of_redacted("{}"), "{}");
    }
}
