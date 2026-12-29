//! Business logic for the Asaroton homeserver.
//!
//! [`Services`] is the single shared handle API handlers receive: configuration, the store,
//! the signing key, the authenticator and the notifier, plus the per-area services built on
//! top of them.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod account;
pub mod admin;
pub mod admin_tasks;
pub mod allowances;
pub mod announcements;
pub mod appservice;
pub mod background;
pub mod badges;
pub mod closing;
pub mod config;
pub mod cross_signing_reset;
mod daily_uploads;
pub mod dehydrated;
pub mod delayed_events;
pub mod departures;
pub mod directory;
pub mod e2ee;
pub mod email;
pub mod erasure;
mod error;
pub mod fan_out;
pub mod federation_hooks;
pub mod invite_filter;
pub mod keep_going;
mod known_clients;
pub mod lanes;
pub mod media;
mod nonces;
pub mod notices;
pub mod notifications;
mod notified;
pub mod notifier;
pub mod openid;
mod pending_uploads;
pub mod people;
pub mod places;
pub mod presence;
pub mod profile;
pub mod push;
pub mod push_progress;
mod remote_devices;
pub mod remote_profiles;
pub mod renewal;
mod replaced_tokens;
pub mod report_alerts;
pub mod rooms;
pub mod rtc;
pub mod signing;
pub mod sliding_sync;
#[cfg(test)]
mod snapshot_fingerprint;
mod space_walks;
pub mod spaces;
pub mod sync;
pub mod thirdparty;
pub mod thread_subscriptions;
pub mod threepid;
pub mod txn;
pub mod typing;
mod unfinished;
pub mod whole_states;

use std::sync::Arc;

use asaroton_auth::{Authenticator, UiaSessions};
use asaroton_core::SigningKey;
use asaroton_store::DynStore;

pub use config::Config;
pub use error::{Error, Result};
pub use notifier::{Notification, Notifier};

/// Shell-style glob matching (`*` any run, `?` one character), as used by filters and MSC4155.
#[must_use]
pub fn glob_match(pattern: &str, value: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let v: Vec<char> = value.chars().collect();
    let (mut at, mut seen) = (0, 0);
    // The last `*`, and how far into the value it reaches so far. Only that one ever has to
    // take more: what comes before it matched as early as it could.
    let mut star: Option<(usize, usize)> = None;
    while seen < v.len() {
        match p.get(at) {
            Some('*') => {
                star = Some((at, seen));
                at += 1;
            }
            Some(c) if *c == '?' || *c == v[seen] => {
                at += 1;
                seen += 1;
            }
            _ => {
                let Some((from, reach)) = star else {
                    return false;
                };
                star = Some((from, reach + 1));
                at = from + 1;
                seen = reach + 1;
            }
        }
    }
    p[at..].iter().all(|c| *c == '*')
}

/// Everything the server's handlers need, behind one `Arc`.
pub struct Services {
    account_rates: tokio::sync::RwLock<std::collections::BTreeMap<String, (u32, u32)>>,
    pub config: Arc<Config>,
    pub store: DynStore,
    pub signing_key: Arc<SigningKey>,
    pub auth: Authenticator,
    pub uia: UiaSessions,
    pub notifier: Notifier,
    pub background_wake: tokio::sync::Notify,
    pub renewal_wake: tokio::sync::Notify,
    pub(crate) departures_wake: tokio::sync::Notify,
    pub(crate) profiles_wake: tokio::sync::Notify,
    /// What a stop of the server asks of the requests under way.
    pub closing: closing::Closing,
    pub typing: typing::TypingState,
    pub presence: presence::PresenceMap,
    /// Whose number on the app's icon may have gone down.
    pub badges: badges::Badges,
    /// How far the push worker is.
    pub push_progress: push_progress::PushProgress,
    /// This server's events on their way into the queues for the other servers.
    pub fan_outs: fan_out::FanOuts,
    /// The refresh tokens that were exchanged last.
    exchanged: replaced_tokens::Exchanged,
    pub appservices: appservice::AppserviceRegistry,
    /// Who they have in the rooms.
    pub(crate) appservices_in_rooms: appservice::in_rooms::InRooms,
    /// The authentication service, when authentication is delegated to it.
    pub mas: Option<Arc<asaroton_auth::mas::MasClient>>,
    /// The OAuth 2.0 server metadata of the embedded authorization server (`[oauth]`), served
    /// at `/_matrix/client/v1/auth_metadata`; set once at startup when it runs.
    pub oauth_metadata: std::sync::OnceLock<serde_json::Value>,
    /// Users the authentication service allowed to replace their cross-signing keys without
    /// further interactive auth, and when.
    pub(crate) cross_signing_reset_allowed: cross_signing_reset::ResetApprovals,
    /// Wrong passwords, per account and how it is tried ([`account::PasswordTries`]).
    password_failures: allowances::Allowances<account::PasswordTries>,
    /// Where the accounts signed in from.
    known_clients: known_clients::KnownClients,
    /// Verification mails and wrong codes, by mailbox.
    mail_counts: threepid::MailCounts,
    /// How many report alerts each reporter has had this hour ([`report_alerts`]).
    pub report_alerts: report_alerts::AlertLimiter,
    /// The fetches of other servers' small files that run, by server.
    pub(crate) remote_media: places::Places<ruma::OwnedServerName>,
    /// ... and of their large ones.
    pub(crate) large_remote_media: places::Places<ruma::OwnedServerName>,
    /// The media IDs that wait for their file.
    pub(crate) pending_uploads: pending_uploads::PendingUploads,
    pub(crate) daily_uploads: daily_uploads::DailyUploads,
    /// What the copies of media may take on disk.
    copies_limits: Arc<media::CopiesLimits>,
    /// Rooms whose older history is being stored.
    pub arriving_history: rooms::arriving_history::ArrivingHistory,
    /// The searches of messages that run.
    pub(crate) searches: places::Places,
    /// The whole states of rooms that are read.
    pub whole_states: whole_states::WholeStates,
    /// Unread counts computed so far per (room, user).
    unread_cache: notifications::UnreadCache,
    /// Sliding sync connections and what each has been sent.
    pub sliding_sync: sliding_sync::SlidingSyncConnections,
    /// Delayed event scheduling state (MSC4140).
    pub delayed: delayed_events::DelayedEvents,
    /// `MatrixRTC` over `LiveKit` (MSC4195).
    pub rtc: rtc::RtcState,
    /// Room contexts left behind by the last local write per room (see `room_context`).
    pub(crate) room_contexts: rooms::contexts::RoomContexts,
    /// Where in the stream a room got state that it should have had from the start (see
    /// `bring_in_state`). No event that clients get to see says so.
    pub(crate) late_state: dashmap::DashMap<ruma::OwnedRoomId, i64>,
    /// Parsed push rulesets with their stream id, dropped when the user changes them.
    pub push_rules_cache: dashmap::DashMap<ruma::OwnedUserId, Arc<(ruma::push::Ruleset, i64)>>,
    /// Rooms whose unread counts could not be computed, so that each is reported once and
    /// not on every sync.
    pub(crate) unread_failures: dashmap::DashSet<ruma::OwnedRoomId>,
    /// Counts changes to the set of pushers, so the push worker knows when its picture of
    /// who has one is out of date.
    pub pushers_generation: std::sync::atomic::AtomicU64,
    /// Nonces for the shared-secret registration endpoint.
    admin_nonces: nonces::Nonces,
    /// Where clients are in the spaces that they page through.
    space_walks: space_walks::Walks,
    /// What moved rooms up in the lists of clients.
    pub(crate) bumps: sliding_sync::bumps::Bumps,
    federation_hooks: federation_hooks::HooksSlot,
    /// Process start, for uptime and `age` calculations.
    pub started_at: std::time::Instant,
    /// Per-room locks for local sends (see `rooms::pipeline`).
    pub(crate) room_locks: dashmap::DashMap<ruma::OwnedRoomId, Arc<tokio::sync::Mutex<()>>>,
    /// Rooms that `createRoom` is still writing, which sync does not show yet.
    pub(crate) rooms_in_the_making: rooms::making::RoomsInTheMaking,
    /// Deleted rooms that are being cleaned up (see [`Services::remove_room_remains`]).
    pub(crate) removals: admin::Removals,
    /// Rooms whose guests may have to leave (see [`rooms::guests`]).
    pub(crate) guest_access: rooms::guests::GuestAccessChanges,
    /// Transaction IDs that requests are answering right now (see [`txn`]).
    pub(crate) txn_turns: txn::Turns,
    /// The account that sends the server notices, once it is known to be the server's.
    pub(crate) notices_sender: std::sync::OnceLock<ruma::OwnedUserId>,
    /// The account that manages the announcement rooms, once it is known to be the server's.
    pub(crate) announcer: std::sync::OnceLock<ruma::OwnedUserId>,
    pub(crate) announcements:
        std::sync::OnceLock<std::collections::BTreeMap<String, ruma::OwnedRoomId>>,
    /// What a room directory search matches on, kept up to date (see [`directory`]).
    pub(crate) directory_text: directory::DirectoryText,
    /// The members of the open rooms, for the user directory (see [`people`]).
    pub(crate) people: people::People,
    /// The erased accounts (see [`erasure`]).
    pub(crate) erased: erasure::ErasedCache,
    /// Profiles of other servers' users, for a few minutes (see [`remote_profiles`]).
    pub(crate) remote_profiles: remote_profiles::RemoteProfiles,
    /// The sessions that know which profile fields are not set (see [`sync`]).
    pub(crate) profiles_told: sync::ProfilesTold,
    /// The members that lazily loading classic syncs were given.
    pub(crate) members_given: sync::members_given::MembersGiven,
}

impl std::fmt::Debug for Services {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Services")
            .field("server_name", &self.config.server_name)
            .finish_non_exhaustive()
    }
}

impl Services {
    /// Wire up the services. The store must already be migrated.
    pub async fn new(config: Config, store: DynStore) -> Result<Arc<Self>> {
        asaroton_store::claim_database(&*store, &config.server_name).await?;
        let signing_key = signing::load_or_create_signing_key(&*store).await?;
        let config = Arc::new(config);
        store.set_server_name(&config.server_name);
        let appservices =
            appservice::AppserviceRegistry::new(&config.appservices, &config.server_name)?;
        let mas = config.mas.as_ref().map(|m| {
            Arc::new(asaroton_auth::mas::MasClient::new(
                &m.endpoint,
                m.secret.clone(),
                config.server_name.clone(),
            ))
        });
        let auth = Authenticator::new(Arc::clone(&store))
            .with_oauth_admin_clients(config.oauth_admin_clients.clone())
            .with_appservices(
                appservices
                    .all()
                    .iter()
                    .map(|a| asaroton_auth::AppserviceToken {
                        token: a.as_token.clone(),
                        id: a.id.clone(),
                        user_id: a.sender.clone(),
                    })
                    .collect(),
            )
            .with_mas(mas.clone());
        let mut account_rates = std::collections::BTreeMap::new();
        for (user, rate, burst) in store.account_rates().await? {
            let rate = u32::try_from(rate)
                .map_err(|_| Error::internal("Stored message rate is out of range."))?;
            let burst = u32::try_from(burst)
                .map_err(|_| Error::internal("Stored message burst is out of range."))?;
            account_rates.insert(user, (rate, burst));
        }
        Ok(Arc::new(Self {
            account_rates: tokio::sync::RwLock::new(account_rates),
            auth,
            mas,
            oauth_metadata: std::sync::OnceLock::new(),
            cross_signing_reset_allowed: cross_signing_reset::ResetApprovals::default(),
            password_failures: allowances::Allowances::default(),
            known_clients: known_clients::KnownClients::default(),
            mail_counts: threepid::MailCounts::default(),
            report_alerts: report_alerts::AlertLimiter::default(),
            remote_media: places::Places::new(
                media::REMOTE_FETCHES_AT_ONCE,
                media::REMOTE_FETCHES_AT_ONCE_PER_SERVER,
            ),
            large_remote_media: places::Places::new(
                media::LARGE_REMOTE_FETCHES_AT_ONCE,
                media::LARGE_REMOTE_FETCHES_AT_ONCE_PER_SERVER,
            ),
            pending_uploads: pending_uploads::PendingUploads::default(),
            daily_uploads: daily_uploads::DailyUploads::default(),
            copies_limits: Arc::new(media::CopiesLimits::new(&config)),
            arriving_history: rooms::arriving_history::ArrivingHistory::default(),
            searches: places::Places::new(
                rooms::search::SEARCHES_AT_ONCE,
                rooms::search::SEARCHES_AT_ONCE_PER_USER,
            ),
            whole_states: whole_states::WholeStates::default(),
            unread_cache: notifications::UnreadCache::default(),
            appservices,
            appservices_in_rooms: appservice::in_rooms::InRooms::default(),
            uia: UiaSessions::default(),
            notifier: Notifier::new(),
            background_wake: tokio::sync::Notify::new(),
            renewal_wake: tokio::sync::Notify::new(),
            departures_wake: tokio::sync::Notify::new(),
            profiles_wake: tokio::sync::Notify::new(),
            closing: closing::Closing::new(),
            typing: typing::TypingState::default(),
            presence: presence::PresenceMap::default(),
            badges: badges::Badges::default(),
            push_progress: push_progress::PushProgress::default(),
            fan_outs: fan_out::FanOuts::default(),
            exchanged: replaced_tokens::Exchanged::default(),
            sliding_sync: sliding_sync::SlidingSyncConnections::default(),
            delayed: delayed_events::DelayedEvents::default(),
            rtc: rtc::RtcState::new(config.rtc.as_ref()),
            push_rules_cache: dashmap::DashMap::new(),
            unread_failures: dashmap::DashSet::new(),
            pushers_generation: std::sync::atomic::AtomicU64::new(0),
            room_contexts: rooms::contexts::RoomContexts::default(),
            admin_nonces: nonces::Nonces::default(),
            space_walks: space_walks::Walks::default(),
            bumps: sliding_sync::bumps::Bumps::default(),
            federation_hooks: federation_hooks::HooksSlot::default(),
            signing_key: Arc::new(signing_key),
            config,
            store,
            started_at: std::time::Instant::now(),
            room_locks: dashmap::DashMap::new(),
            late_state: dashmap::DashMap::new(),
            rooms_in_the_making: rooms::making::RoomsInTheMaking::default(),
            removals: admin::Removals::default(),
            guest_access: rooms::guests::GuestAccessChanges::default(),
            txn_turns: txn::Turns::default(),
            notices_sender: std::sync::OnceLock::new(),
            announcer: std::sync::OnceLock::new(),
            announcements: std::sync::OnceLock::new(),
            directory_text: directory::DirectoryText::default(),
            people: people::People::default(),
            erased: erasure::ErasedCache::default(),
            remote_profiles: remote_profiles::RemoteProfiles::default(),
            profiles_told: sync::ProfilesTold::default(),
            members_given: sync::members_given::MembersGiven::default(),
        }))
    }

    /// This server's name.
    pub fn server_name(&self) -> &ruma::ServerName {
        &self.config.server_name
    }

    /// Issue a nonce for shared-secret registration (valid for one minute).
    pub fn new_admin_nonce(&self) -> String {
        self.admin_nonces.make()
    }

    /// Whether a nonce was issued here in the last minute and has not been used.
    pub fn admin_nonce_is_good(&self, nonce: &str) -> bool {
        self.admin_nonces.is_good(nonce)
    }

    /// Consume a nonce; false if it is not good any more. Only for a request that has shown to
    /// know the shared secret: what is used is remembered.
    pub fn take_admin_nonce(&self, nonce: &str) -> bool {
        self.admin_nonces.take(nonce)
    }

    /// Whether a user ID belongs to this server.
    pub fn is_local(&self, user_id: &ruma::UserId) -> bool {
        user_id.server_name() == self.config.server_name
    }

    /// Wakes syncs for a row that was just written at `position` of `stream`, once a sync
    /// can be told about that position. It cannot while an earlier write to the stream is
    /// still under way (see `stream_positions` in the store): a sync woken then would find
    /// nothing, go back to waiting, and nobody would wake it when the row does show. Most of
    /// the time nothing is under way and the wake-up goes out at once.
    pub fn wake_when_reportable(
        &self,
        stream: asaroton_store::SyncStream,
        position: i64,
        wake: Vec<Notification>,
    ) {
        if self.store.stream_position_reportable(stream, position) {
            for n in wake {
                self.notifier.notify(n);
            }
            return;
        }
        let (store, notifier) = (Arc::clone(&self.store), self.notifier.clone());
        tokio::spawn(async move {
            let held = std::time::Instant::now();
            store.stream_position_settles(stream, position).await;
            // Normally a matter of milliseconds. A wake-up that was held for long is worth
            // knowing about: its sync sat waiting all that time (issue #53).
            if held.elapsed() >= std::time::Duration::from_secs(1) {
                tracing::warn!(
                    ?stream,
                    position,
                    millis = u64::try_from(held.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "a wake-up waited for an earlier write to the stream to end"
                );
            }
            for n in wake {
                notifier.notify(n);
            }
        });
    }
}

#[cfg(test)]
mod glob_tests {
    use super::glob_match;

    #[test]
    fn globs_match_anywhere_and_in_no_time() {
        for (pattern, value, matches) in [
            ("m.room.*", "m.room.message", true),
            ("m.room.*", "m.room.", true),
            ("m.room.*", "m.roomy", false),
            ("*.message", "m.room.message", true),
            ("m.*.member", "m.room.member", true),
            ("m.*.member", "m.room.members", false),
            ("*room*e*", "m.room.message", true),
            ("*ab", "aab", true),
            ("*", "", true),
            ("", "", true),
            ("", "x", false),
            ("m.t?g", "m.tag", true),
            ("m.t?g", "m.tg", false),
        ] {
            assert_eq!(glob_match(pattern, value), matches, "{pattern} {value}");
        }
        let started = std::time::Instant::now();
        assert!(!glob_match(&("*a".repeat(40) + "*b"), &"a".repeat(255)));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }
}
