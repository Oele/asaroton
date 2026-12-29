//! Federation for the Asaroton homeserver.
//!
//! * [`discovery`]: resolving server names to hosts (well-known, SRV).
//! * [`client`]: signed outbound requests.
//! * [`keys`]: server signing keys, ours and cached remote ones.
//! * [`inbound`]: verifying `X-Matrix` authentication on incoming requests.
//! * [`receive`]: the incoming PDU/EDU pipeline (transactions, joins, invites).
//! * [`join`]: joining and leaving remote rooms.
//! * [`sender`]: the per-destination outbound queue.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod answers;
pub mod appservice;
mod around;
mod ask;
pub mod backfill;
pub mod client;
mod clients;
mod departures;
mod device_lists;
pub mod discovery;
mod error;
mod event_cache;
mod failed_txns;
mod fan_out;
mod faults;
mod for_servers;
pub mod hooks;
mod housekeeping;
pub mod inbound;
pub mod join;
pub mod keys;
mod left_out;
mod meetings;
mod missing;
pub mod notary;
mod once_more;
pub mod outbound;
mod parted;
mod parts;
mod pending;
mod policy;
pub mod push;
pub mod receive;
mod recheck;
mod remote_joins;
pub mod sender;
mod state_look;
mod state_res;
mod tips;
pub mod url_preview;
mod visitors;

use std::sync::Arc;

use asaroton_service::{Services, keep_going::keep_going};

pub use error::{Error, Result};
pub use for_servers::event_for_servers;

/// Apply the same name policy to direct requests, key lookups and cached identities.
fn check_server(services: &Services, name: &ruma::ServerName) -> Result<()> {
    if !services.config.allows_federation_with(name) {
        return Err(Error::FederationDenied(name.to_owned()));
    }
    Ok(())
}

/// Federation configuration beyond what the services already know.
#[derive(Clone, Debug, Default)]
pub struct FederationConfig {
    /// Extra CA certificates (PEM) to trust for outbound TLS, e.g. a test CA.
    pub extra_ca_certs_pem: Vec<Vec<u8>>,
    /// Servers reached over plain HTTP (tests only).
    pub insecure_http_servers: Vec<ruma::OwnedServerName>,
    /// Skip TLS verification entirely (tests only).
    pub danger_accept_invalid_certs: bool,
    /// Ceiling on transactions per minute that carry only EDUs, over all destinations. Zero
    /// selects the default.
    pub max_edu_transactions_per_minute: u32,
    /// Address ranges (CIDR) that URL previews, push gateways, media redirects and other
    /// homeservers may be reached at although they are not on the public internet.
    pub allowed_internal_ranges: Vec<String>,
    /// Seconds before an event that could not be checked for want of its auth events is tried
    /// again for the first time (the waits double from there). Five times as long a part of a state
    /// that cannot be fetched holds up its room. Zero selects the default.
    pub unchecked_event_retry_secs: u32,
    /// Seconds for which the incoming transactions of a server that fail on a local error are
    /// answered with an error at least, so that it sends them again; after that an event or EDU
    /// that has failed three times is left out. Zero selects the default.
    pub local_failure_retry_secs: u32,
}

/// The federation subsystem handle.
pub struct Federation {
    pub services: Arc<Services>,
    pub client: client::FederationClient,
    pub discovery: discovery::Discovery,
    /// The client for URLs that somebody else chose (previews, push gateways, media redirects).
    pub outbound: outbound::Outbound,
    pub config: FederationConfig,
    joins_in_progress: remote_joins::RemoteJoins,
    /// For the states and auth chains that are fetched for received events.
    fetched: answers::AnswerMemory,
    sender: sender::SenderHandle,
    /// Events that were read from the store, so that auth checks and state resolution can look
    /// events up synchronously.
    event_cache: event_cache::EventCache,
    /// URL previews made in the last hour, and those being made.
    pub(crate) previews: url_preview::Previews,
    /// History that is asked of other servers.
    pub(crate) history: backfill::History,
    /// What the events before say of the states of their rooms.
    known_states: around::Known,
    /// The state after events that are missing, as other servers told it, keyed by room and event:
    /// the state at a gap is needed more than once while the events around it are processed. An
    /// answer is about the room that was asked for, whatever room the event is in.
    /// And whether it is whole, or lacks an event whose signature could not be checked.
    state_after_cache: dashmap::DashMap<
        (ruma::OwnedRoomId, ruma::OwnedEventId),
        (asaroton_core::state::StateMap, bool),
    >,
    /// Events of a state after a gap that could not be had, and since when.
    state_lacks: dashmap::DashMap<ruma::OwnedEventId, std::time::Instant>,
    /// Rooms that waited for such events, and since when.
    state_waits: dashmap::DashMap<ruma::OwnedRoomId, std::time::Instant>,
    /// Auth events a server could not give us, and when that was last tried.
    auth_misses: dashmap::DashMap<(ruma::OwnedServerName, ruma::OwnedEventId), std::time::Instant>,
    /// Events refused since the last hourly report because they were for a room this server
    /// is not in: how many per room, and a server that sent them.
    foreign_room_events: dashmap::DashMap<ruma::OwnedRoomId, (u64, ruma::OwnedServerName)>,
    /// Signing keys that could not be obtained, and when that was last tried.
    key_misses: dashmap::DashMap<(ruma::OwnedServerName, String), std::time::Instant>,
    /// Servers of which no keys are looked for now, after a search that did not find them all.
    search_pauses: dashmap::DashMap<ruma::OwnedServerName, keys::SearchPause>,
    /// Servers that did not answer when they were last asked for their keys, and when that was.
    silent_servers: dashmap::DashMap<ruma::OwnedServerName, std::time::Instant>,
    /// Servers that did not answer when they were last asked for a file, and when that was.
    media_failures: dashmap::DashMap<ruma::OwnedServerName, std::time::Instant>,
    /// What was left out of the state of rooms that this server joined, and of others after a gap,
    /// as it could not be checked then, whose turn it is to be looked at again, and what came of it
    /// (see `left_out`).
    left_out: dashmap::DashMap<ruma::OwnedRoomId, Vec<left_out::LeftOut>>,
    left_out_turn: tokio::sync::Semaphore,
    gap_turns: tokio::sync::Semaphore,
    late_state: dashmap::DashMap<ruma::OwnedRoomId, left_out::LateStates>,
    /// The keys of servers that sent a request and are not known otherwise.
    visitors: visitors::Visitors,
    /// Servers that were asked for their keys on behalf of others.
    notary: notary::Notary,
    /// Invitations and knocks of our users that another server is asked about (see `pending`).
    asked_about: pending::AskedAbout,
    /// Policy servers that could not be reached, and when (see `policy`).
    policy_down: dashmap::DashMap<ruma::OwnedServerName, std::time::Instant>,
    /// What goes on around the device lists of users on other servers.
    device_lists: device_lists::DeviceLists,
    /// Events and EDUs whose transaction was answered with an error because of a local error (see
    /// `failed_txns`).
    failed_parts: failed_txns::FailedParts,
    test_write: failed_txns::TestWrite,
    /// Rooms of version 1 whose state was resolved by approximation since the start: each
    /// is reported once (see `resolve_states`).
    approximated_rooms: dashmap::DashSet<ruma::OwnedRoomId>,
    /// Weak handle to ourselves, for code paths that need an `Arc<Federation>`.
    weak_self: std::sync::OnceLock<std::sync::Weak<Federation>>,
}

impl std::fmt::Debug for Federation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Federation")
    }
}

/// Starts the workers that carry what happens here to those who asked to be told: push
/// gateways for the users with a pusher, and application services. They live in this crate
/// for the HTTP client they share with federation, and are no part of it: a server with
/// federation disabled starts them by themselves ([`start_without_federation`]).
fn start_local_workers(services: &Arc<Services>, outbound: outbound::Outbound) {
    appservice::start(services);
    push::start(Arc::clone(services), outbound);
}

/// What a server with federation disabled still does for its own users: see
/// [`start_local_workers`]. `allowed_internal_ranges` is the federation setting of that
/// name, which also says which internal addresses a pusher may name.
pub fn start_without_federation(
    services: &Arc<Services>,
    allowed_internal_ranges: &[String],
) -> Result<()> {
    start_local_workers(services, outbound::Outbound::new(allowed_internal_ranges)?);
    Ok(())
}

impl Federation {
    /// Build the federation subsystem and start the outbound sender.
    pub fn new(services: Arc<Services>, config: FederationConfig) -> Result<Arc<Self>> {
        let discovery = discovery::Discovery::new(Arc::clone(&services), &config)?;
        let client = client::FederationClient::new(Arc::clone(&services), discovery.clone());
        let sender = sender::SenderHandle::new(config.max_edu_transactions_per_minute);
        let outbound = outbound::Outbound::new(&config.allowed_internal_ranges)?;
        let fed = Arc::new(Self {
            services,
            client,
            discovery,
            outbound,
            config,
            joins_in_progress: remote_joins::RemoteJoins::default(),
            fetched: answers::AnswerMemory::default(),
            sender,
            event_cache: event_cache::EventCache::default(),
            known_states: around::Known::default(),
            previews: url_preview::Previews::default(),
            history: backfill::History::default(),
            state_after_cache: dashmap::DashMap::new(),
            state_lacks: dashmap::DashMap::new(),
            state_waits: dashmap::DashMap::new(),
            auth_misses: dashmap::DashMap::new(),
            foreign_room_events: dashmap::DashMap::new(),
            key_misses: dashmap::DashMap::new(),
            search_pauses: dashmap::DashMap::new(),
            silent_servers: dashmap::DashMap::new(),
            media_failures: dashmap::DashMap::new(),
            left_out: dashmap::DashMap::new(),
            left_out_turn: tokio::sync::Semaphore::new(1),
            gap_turns: tokio::sync::Semaphore::new(left_out::LOOKS_AT_GAPS),
            late_state: dashmap::DashMap::new(),
            visitors: visitors::Visitors::default(),
            notary: notary::Notary::default(),
            asked_about: pending::AskedAbout::default(),
            policy_down: dashmap::DashMap::new(),
            device_lists: device_lists::DeviceLists::default(),
            approximated_rooms: dashmap::DashSet::new(),
            failed_parts: failed_txns::FailedParts::default(),
            test_write: failed_txns::TestWrite::default(),
            weak_self: std::sync::OnceLock::new(),
        });
        let _ = fed.weak_self.set(Arc::downgrade(&fed));
        faults::announce();
        sender::start(Arc::clone(&fed));
        fan_out::start(&fed);
        housekeeping::start(Arc::clone(&fed.services));
        recheck::start(&fed);
        fed.report_foreign_state();
        state_look::start(&fed);
        start_local_workers(&fed.services, fed.outbound.clone());
        // Keep the event cache bounded.
        let cache_owner = Arc::clone(&fed);
        keep_going(
            "bounds of the caches",
            cache_owner,
            |cache_owner| async move {
                let mut rounds = 0u32;
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                    rounds += 1;
                    if rounds.is_multiple_of(12) {
                        cache_owner.report_events_for_foreign_rooms();
                    }
                    cache_owner.event_cache.look_after();
                    cache_owner.state_after_cache.clear();
                    cache_owner
                        .state_lacks
                        .retain(|_, at| at.elapsed() < std::time::Duration::from_hours(24));
                    cache_owner
                        .state_waits
                        .retain(|_, at| at.elapsed() < std::time::Duration::from_hours(24));
                    cache_owner
                        .auth_misses
                        .retain(|_, at| at.elapsed() < receive::AUTH_MISS_TTL);
                    cache_owner
                        .key_misses
                        .retain(|_, at| at.elapsed() < keys::KEY_MISS_TTL);
                    cache_owner
                        .search_pauses
                        .retain(|_, pause| pause.until > std::time::Instant::now());
                    cache_owner
                        .silent_servers
                        .retain(|_, at| at.elapsed() < keys::SILENT_TTL);
                    cache_owner
                        .media_failures
                        .retain(|_, at| at.elapsed() < hooks::MEDIA_FAILURE_TTL);
                    cache_owner.late_state.retain(|_, late| {
                        let day = std::time::Duration::from_hours(24);
                        late.since.is_some_and(|since| since.elapsed() < day)
                    });
                    cache_owner.visitors.prune();
                    cache_owner.discovery.prune();
                    cache_owner.notary.prune();
                    cache_owner
                        .policy_down
                        .retain(|_, at| at.elapsed() < std::time::Duration::from_mins(5));
                    cache_owner.device_lists.prune();
                    cache_owner.failed_parts.prune(std::time::Instant::now());
                }
            },
        );
        Ok(fed)
    }

    /// A strong handle to this federation instance.
    pub fn self_arc(&self) -> Arc<Self> {
        self.weak_self
            .get()
            .and_then(std::sync::Weak::upgrade)
            .unwrap_or_else(|| unreachable!("federation dropped while in use"))
    }

    /// Our own server name.
    pub fn server_name(&self) -> &ruma::ServerName {
        &self.services.config.server_name
    }
}
