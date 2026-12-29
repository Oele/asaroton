//! Server configuration (TOML file plus environment overrides).

use std::{net::SocketAddr, path::PathBuf};

use ruma::{OwnedServerName, RoomVersionId};
use serde::Deserialize;

/// Top-level configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The server name, e.g. `example.org`. Appears in all user, room and event IDs.
    pub server_name: OwnedServerName,
    /// PostgreSQL connection URL.
    pub database_url: String,
    /// Maximum database connections.
    #[serde(default = "default_db_connections")]
    pub database_max_connections: u32,
    /// Where to store server signing keys and media. Created if missing.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// The URL clients reach the server at (`https://matrix.example.org`), announced in
    /// `.well-known/matrix/client` and login responses. Needed behind a reverse proxy; defaults
    /// to the client listener's own address.
    #[serde(default)]
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub listeners: Listeners,
    #[serde(default)]
    pub federation: FederationConfig,
    #[serde(default)]
    pub registration: RegistrationConfig,
    /// Optional period and reminder window for administrator-enrolled accounts.
    pub account_validity: Option<asaroton_service::renewal::RenewalPolicy>,
    #[serde(default)]
    pub rate_limiting: RateLimitingConfig,
    /// Server notices (admin messages delivered in a dedicated room).
    #[serde(default)]
    pub server_notices: ServerNoticesConfig,
    #[serde(default)]
    pub server_announcements: asaroton_service::announcements::AnnouncementConfig,
    /// Application services.
    #[serde(default)]
    pub appservices: AppservicesConfig,
    #[serde(default)]
    pub rooms: RoomsConfig,
    /// Delegate authentication to Matrix Authentication Service (MSC3861).
    #[serde(default)]
    pub mas: MasConfig,
    /// Sign-in through OAuth 2.0 (the spec's OAuth 2.0 API), served from this process by the
    /// embedded authorization server Lithostroton. Password login keeps working beside it.
    /// Not together with `[mas]`.
    #[serde(default)]
    pub oauth: OauthConfig,
    /// Mail, for email addresses on accounts (verification codes). Off unless set up.
    #[serde(default)]
    pub email: EmailConfig,
    /// Message retention (purging old history).
    #[serde(default)]
    pub retention: RetentionConfig,
    /// Message search.
    #[serde(default)]
    pub search: SearchConfig,
    /// Media: whether link previews are offered.
    #[serde(default)]
    pub media: MediaConfig,
    /// Push notifications: what the number on the app's icon counts.
    #[serde(default)]
    pub push: PushConfig,
    /// Voice and video calls (`MatrixRTC` over `LiveKit`).
    #[serde(default)]
    pub rtc: RtcConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    /// Certificates from Let's Encrypt (or another ACME certificate authority) for the
    /// listeners with `acme = true`. Without such a listener this section is not used.
    #[serde(default)]
    pub acme: Option<AcmeConfig>,
    /// User IDs made server admins at startup (they must exist).
    #[serde(default)]
    pub admins: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listeners {
    #[serde(default = "default_client_listener")]
    pub client: Listener,
    #[serde(default = "default_federation_listener")]
    pub federation: Listener,
    /// Optional plain HTTP listener that redirects browser requests to the public HTTPS URL.
    pub http_redirect: Option<Listener>,
    /// Earlier versions took this and did nothing with it. A start gives a warning.
    pub metrics: Option<serde::de::IgnoredAny>,
}

impl Default for Listeners {
    fn default() -> Self {
        Self {
            client: default_client_listener(),
            federation: default_federation_listener(),
            http_redirect: None,
            metrics: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listener {
    pub bind: SocketAddr,
    /// PEM certificate chain; enables TLS when set together with `tls_key`. Both files are read
    /// again when they change on disk (see `tls_check_secs`), so that a renewed certificate is
    /// served without a restart.
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    /// PEM private key of `tls_cert`.
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    /// How often, in seconds, to look whether `tls_cert` or `tls_key` changed (modification
    /// time, size or inode). A change is loaded once the files have stood still for one such
    /// interval, so that a certificate and key written one after the other are not read
    /// halfway. The default is 60; 0 never looks.
    #[serde(default = "default_tls_check_secs")]
    pub tls_check_secs: u64,
    /// TLS with a certificate that Asaroton obtains and renews itself, from Let's Encrypt or
    /// another ACME certificate authority (see `[acme]`). The authority's check is answered on
    /// this listener (TLS-ALPN-01), so it must be reachable on port 443. Not together with
    /// `tls_cert` and `tls_key`.
    #[serde(default)]
    pub acme: bool,
    /// Set to false to disable this listener entirely.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// How a listener speaks TLS.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerTls<'a> {
    /// Plain HTTP.
    None,
    /// A certificate and key from files (`tls_cert`, `tls_key`).
    Files {
        cert: &'a std::path::Path,
        key: &'a std::path::Path,
    },
    /// A certificate from an ACME certificate authority (`acme = true`).
    Acme,
}

impl Listener {
    /// How this listener speaks TLS, or why its settings contradict each other.
    pub fn tls(&self) -> anyhow::Result<ListenerTls<'_>> {
        match (&self.tls_cert, &self.tls_key, self.acme) {
            (None, None, false) => Ok(ListenerTls::None),
            (None, None, true) => Ok(ListenerTls::Acme),
            (Some(cert), Some(key), false) => Ok(ListenerTls::Files { cert, key }),
            (_, _, true) => anyhow::bail!(
                "`acme = true` and `tls_cert`/`tls_key` exclude each other: either asaroton \
                 obtains the certificate itself, or it reads it from files"
            ),
            (Some(_), None, false) => anyhow::bail!("`tls_cert` is set without `tls_key`"),
            (None, Some(_), false) => anyhow::bail!("`tls_key` is set without `tls_cert`"),
        }
    }

    /// Whether this listener speaks TLS. Settings that contradict each other count as plain
    /// HTTP here; [`Config::load`] has refused them already.
    pub fn is_tls(&self) -> bool {
        self.tls().is_ok_and(|tls| tls != ListenerTls::None)
    }
}

/// `[acme]`: one certificate for every listener with `acme = true`, obtained from the
/// authority's ACME directory and renewed by Asaroton, a third of its lifetime before it
/// ends (for Let's Encrypt's 90 days: after 60).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AcmeConfig {
    /// The host names the certificate is for. Default: the server name (without a port). When
    /// clients and other servers reach this server under another name (delegation through
    /// `.well-known`), that name, such as `matrix.example.org`.
    pub domains: Vec<String>,
    /// Email addresses the authority may write to about the account. Optional.
    pub contact: Vec<String>,
    /// Let's Encrypt's staging directory instead of its real one: certificates that no client
    /// trusts, under far higher rate limits, for trying out a setup.
    pub staging: bool,
    /// The ACME directory of another certificate authority (or of a test one); overrides
    /// `staging`.
    pub directory_url: Option<String>,
    /// CA certificates (PEM files) to trust for the connection to `directory_url`, besides
    /// the usual ones: for an authority with a root of its own, such as a private CA or the
    /// test CA Pebble.
    pub extra_ca_certs: Vec<PathBuf>,
    /// Where the account key and the certificate with its private key are kept, so that a
    /// restart serves the same certificate instead of asking for a new one (the authority
    /// limits how often it hands out one for the same names). Readable by the server's user
    /// only. Default: `acme` in `data_dir`.
    pub cache_dir: Option<PathBuf>,
}

/// Let's Encrypt's ACME directories.
pub const LETS_ENCRYPT_DIRECTORY: &str = "https://acme-v02.api.letsencrypt.org/directory";
pub const LETS_ENCRYPT_STAGING_DIRECTORY: &str =
    "https://acme-staging-v02.api.letsencrypt.org/directory";

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct FederationConfig {
    /// Disable all federation (the server becomes an island).
    #[serde(default)]
    pub disabled: bool,
    /// Exact Matrix server names, including any port. Omitted means open, empty means off.
    pub allowed_servers: Option<std::collections::BTreeSet<OwnedServerName>>,
    /// Let authenticated local users read the Synapse-compatible server list.
    #[serde(default)]
    pub whitelist_endpoint_enabled: bool,
    /// Give the names of local users' devices to other servers. They tell what somebody uses.
    #[serde(default)]
    pub share_device_names: bool,
    /// Additional CA certificates to trust for outbound federation (PEM files).
    #[serde(default)]
    pub extra_ca_certs: Vec<PathBuf>,
    /// Servers to use as key notaries (defaults to matrix.org).
    #[serde(default)]
    pub trusted_key_servers: Vec<OwnedServerName>,
    /// Serve `.well-known/matrix/server` pointing other servers at this host and port
    /// (`matrix.example.org:443`), so federation can run through a reverse proxy on 443.
    #[serde(default)]
    pub well_known_server: Option<String>,
    /// Allow federation over plain HTTP to these servers (testing only).
    #[serde(default)]
    pub insecure_http_servers: Vec<OwnedServerName>,
    /// Skip TLS certificate verification for federation (testing only).
    #[serde(default)]
    pub danger_accept_invalid_certs: bool,
    /// Ceiling on outbound transactions per minute that carry only EDUs (presence, typing,
    /// receipts, device lists), over all destinations. Events and to-device messages are
    /// never held back. The default of 600 suits a server with a handful of active users;
    /// passing it logs an error, so raise it when that turns out to be ordinary traffic.
    #[serde(default)]
    pub max_edu_transactions_per_minute: Option<u32>,
    /// URL previews, push gateways, media that another server redirects to and other
    /// homeservers may only lead to public internet addresses, so that nobody can make this
    /// server talk to services on its own host or network. List the address ranges (CIDR) to
    /// exempt, for example a push gateway on the local network: `["192.168.2.0/24"]`. The
    /// servers in `insecure_http_servers` are exempt as well.
    ///
    /// This host and others on the networks of its interfaces, as their addresses and the routes
    /// have them, can have public addresses. Previews, push gateways and media redirects reach
    /// ports 80 and 443 alone there, and nothing at the IPv6 addresses of the others. A range here
    /// exempts from that too.
    #[serde(default)]
    pub allowed_internal_ranges: Vec<String>,
    /// Address ranges (CIDR) that none of these may lead to, other homeservers included: public
    /// addresses that are for this server not to reach, or a part of what
    /// `allowed_internal_ranges` exempts, which this wins from.
    #[serde(default)]
    pub denied_ranges: Vec<String>,
    /// An event from another server that cannot be checked, because an event it depends on
    /// cannot be obtained, is set aside and tried again: first after this many seconds, then
    /// after ever longer waits, for a week. The default is 120. A part of a room's state that
    /// cannot be fetched after an outage holds up the room for five times as long at most.
    #[serde(default)]
    pub unchecked_event_retry_secs: Option<u32>,
    /// An incoming transaction that fails on a fault of this server (the database did not
    /// answer in time) is answered with an error, so that the sending server sends it again.
    /// An event or EDU that fails again after three failures is left out, once that server's
    /// first failure is at least this many seconds ago: so that an error that does not go away
    /// does not hold up that server for good. Failures count only while the database takes other
    /// writes. The default is 300.
    #[serde(default)]
    pub local_failure_retry_secs: Option<u32>,
}

impl FederationConfig {
    pub fn is_disabled(&self) -> bool {
        self.disabled
            || self
                .allowed_servers
                .as_ref()
                .is_some_and(std::collections::BTreeSet::is_empty)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationConfig {
    /// Allow open registration.
    #[serde(default)]
    pub enabled: bool,
    /// Shared secret for the Synapse-compatible admin registration endpoint.
    #[serde(default)]
    pub shared_secret: Option<String>,
    /// Require a registration token (MSC3231) when `enabled`.
    #[serde(default)]
    pub require_token: bool,
    /// Require ordinary public signups to verify a mailbox.
    #[serde(default)]
    pub require_email: bool,
    /// Published terms ordinary users must accept when creating an account.
    pub terms: Option<asaroton_service::config::RegistrationTerms>,
    /// Minimum length of a newly chosen password, in Unicode scalar values.
    #[serde(default)]
    pub minimum_password_length: usize,
    /// Allow guest accounts.
    #[serde(default)]
    pub allow_guests: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimitingConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Take the client address from `X-Forwarded-For` (only behind a trusted reverse proxy):
    /// its last entry, the one that proxy added.
    #[serde(default)]
    pub trust_x_forwarded_for: bool,
    /// Per client address.
    #[serde(default = "default_rate_logins")]
    pub logins: RateConfig,
    /// Per client address.
    #[serde(default = "default_rate_registrations")]
    pub registrations: RateConfig,
    /// Per user: sending events.
    #[serde(default = "default_rate_messages")]
    pub messages: RateConfig,
    /// Per user: joining rooms.
    #[serde(default = "default_rate_joins")]
    pub joins: RateConfig,
    /// Per user: inviting.
    #[serde(default = "default_rate_invites")]
    pub invites: RateConfig,
    /// Per user: previews of links that this server has to fetch.
    #[serde(default = "default_rate_previews")]
    pub previews: RateConfig,
    /// Per user: tokens for calls, and delayed leaves handed to this server.
    #[serde(default = "default_rate_calls")]
    pub calls: RateConfig,
    /// The same per other homeserver, for its users in calls on this server; and per client
    /// address for the older clients that show an `OpenID` token.
    #[serde(default = "default_rate_calls_per_origin")]
    pub calls_per_origin: RateConfig,
    /// Per client address: the public room list and room summaries, for who is not signed in.
    #[serde(default = "default_rate_directory")]
    pub directory: RateConfig,
}

/// A token bucket: `burst` requests at once, then `per_second`.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateConfig {
    pub per_second: f64,
    pub burst: u32,
}

fn default_rate_logins() -> RateConfig {
    RateConfig {
        per_second: 0.17,
        burst: 5,
    }
}
fn default_rate_registrations() -> RateConfig {
    RateConfig {
        per_second: 0.17,
        burst: 3,
    }
}
fn default_rate_messages() -> RateConfig {
    RateConfig {
        per_second: 0.2,
        burst: 10,
    }
}
fn default_rate_joins() -> RateConfig {
    RateConfig {
        per_second: 0.1,
        burst: 10,
    }
}
/// A room full of links may be opened at once; past that, one every two seconds.
fn default_rate_previews() -> RateConfig {
    RateConfig {
        per_second: 0.5,
        burst: 100,
    }
}
/// A client may ask every server with somebody in the call for a token when it joins.
fn default_rate_calls() -> RateConfig {
    RateConfig {
        per_second: 0.5,
        burst: 200,
    }
}
/// All of a call's participants may be of one server, or at one address.
fn default_rate_calls_per_origin() -> RateConfig {
    RateConfig {
        per_second: 2.0,
        burst: 300,
    }
}
/// Enough to page through a large directory at once.
fn default_rate_directory() -> RateConfig {
    RateConfig {
        per_second: 1.0,
        burst: 30,
    }
}
fn default_rate_invites() -> RateConfig {
    RateConfig {
        per_second: 0.3,
        burst: 10,
    }
}

impl Default for RateLimitingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            trust_x_forwarded_for: false,
            logins: default_rate_logins(),
            registrations: default_rate_registrations(),
            messages: default_rate_messages(),
            joins: default_rate_joins(),
            invites: default_rate_invites(),
            previews: default_rate_previews(),
            calls: default_rate_calls(),
            calls_per_origin: default_rate_calls_per_origin(),
            directory: default_rate_directory(),
        }
    }
}

/// `[push]`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushConfig {
    /// `rooms`, the default: the rooms with something unread, which is what most clients show on
    /// their icon. `messages`: all unread messages, as the specification describes the number.
    #[serde(default)]
    pub badge: asaroton_service::config::Badge,
}

/// `[media]`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaConfig {
    /// Whether users may ask for link previews (`/media/preview_url`). Off, the endpoint
    /// answers 403 and the `m.preview_url` capability says so (Matrix v1.20, MSC4452).
    #[serde(default = "yes")]
    pub url_previews: bool,
    /// What the deprecated unauthenticated download and thumbnail endpoints
    /// (`/_matrix/media/{r0,v3}/download` and `/thumbnail`) serve.
    #[serde(default)]
    pub legacy_unauthenticated: LegacyUnauthenticated,
    /// When they were frozen: media stored before it is still served there. Unset, the first
    /// start that does not leave them `open` records its own time in the database, and later
    /// starts keep that. A TOML date-time with an offset (`2026-12-01T00:00:00Z`).
    #[serde(default)]
    pub legacy_frozen_since: Option<toml::value::Datetime>,
    /// The largest file that a user may upload, in MiB (100 by default). Clients are told.
    #[serde(default = "default_max_upload_mib")]
    pub max_upload_mib: u64,
    /// How much a user may upload in a day, from midnight to midnight UTC, in MiB. 0, the default:
    /// no limit. It does not hold for users whose requests are not limited either: those of an
    /// application service with `rate_limited: false`, and accounts that an administrator freed.
    #[serde(default)]
    pub max_upload_per_day_mib: u64,
    /// The most the copies of other servers' media may take on disk, thumbnails included, in
    /// MiB; beyond it the copies fetched longest ago are removed, hourly, and fetched again
    /// when asked for. 0, the default: no limit. Without one, anyone on the server can fill the
    /// disk by asking for other servers' large files (tracker #152); a limit is the operator's
    /// choice, since removing copies loses the files of servers that are gone.
    #[serde(default = "default_remote_cache_max_mib")]
    pub remote_cache_max_mib: u64,
    /// The most the pictures of link previews may take on disk, thumbnails included, in MiB
    /// (1024 by default; 0: no limit). Beyond it those fetched longest ago are removed; a
    /// preview that is asked for again fetches its picture again.
    #[serde(default = "default_preview_pictures_max_mib")]
    pub preview_pictures_max_mib: u64,
}

fn default_max_upload_mib() -> u64 {
    100
}

fn default_remote_cache_max_mib() -> u64 {
    0
}

fn default_preview_pictures_max_mib() -> u64 {
    1024
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            url_previews: true,
            legacy_unauthenticated: LegacyUnauthenticated::default(),
            legacy_frozen_since: None,
            max_upload_mib: default_max_upload_mib(),
            max_upload_per_day_mib: 0,
            remote_cache_max_mib: default_remote_cache_max_mib(),
            preview_pictures_max_mib: default_preview_pictures_max_mib(),
        }
    }
}

impl MediaConfig {
    /// `legacy_frozen_since` in milliseconds since the epoch, when it is set.
    pub fn legacy_frozen_since_ms(&self) -> anyhow::Result<Option<i64>> {
        self.legacy_frozen_since
            .as_ref()
            .map(|dt| {
                datetime_ms(dt).ok_or_else(|| {
                    anyhow::anyhow!(
                        "media.legacy_frozen_since must be a date and time with an offset, such as 2026-12-01T00:00:00Z, not {dt}"
                    )
                })
            })
            .transpose()
    }
}

/// `[media] legacy_unauthenticated`: see `asaroton_service::config::LegacyMedia`.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LegacyUnauthenticated {
    /// Only media stored before the freeze; nothing is fetched from other servers.
    #[default]
    Frozen,
    /// Everything, fetched from other servers as needed, for anyone (as before Matrix v1.11).
    Open,
    /// Nothing: 404 `M_NOT_FOUND`.
    Off,
}

/// A TOML offset date-time in milliseconds since the epoch; `None` for a local date, time or
/// date-time, which says no moment.
fn datetime_ms(dt: &toml::value::Datetime) -> Option<i64> {
    let (Some(date), Some(time), Some(offset)) = (dt.date, dt.time, dt.offset) else {
        return None;
    };
    let (h, m, sec) = (
        i64::from(time.hour),
        i64::from(time.minute),
        i64::from(time.second.unwrap_or(0)),
    );
    if date.month == 0
        || date.month > 12
        || date.day == 0
        || date.day > 31
        || h > 23
        || m > 59
        || sec > 60
    {
        return None;
    }
    let days = days_from_civil(
        i64::from(date.year),
        i64::from(date.month),
        i64::from(date.day),
    );
    let utc = (days * 86_400 + h * 3_600 + m * 60 + sec) * 1_000
        + i64::from(time.nanosecond.unwrap_or(0) / 1_000_000);
    let offset_minutes = match offset {
        toml::value::Offset::Z => 0,
        toml::value::Offset::Custom { minutes } => i64::from(minutes),
    };
    Some(utc - offset_minutes * 60_000)
}

/// Days since 1970-01-01 of a proleptic Gregorian date (the well-known civil-calendar
/// arithmetic; Asaroton needs no date library for this, see tracker #122).
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Milliseconds since the epoch as `YYYY-MM-DDTHH:MM:SSZ`, for log lines.
pub fn utc_text(ms: i64) -> String {
    let secs = ms.div_euclid(1_000);
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    )
}

fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomsConfig {
    /// Room version for new rooms when the client does not choose.
    #[serde(default = "default_room_version")]
    pub default_version: RoomVersionId,
}

impl Default for RoomsConfig {
    fn default() -> Self {
        Self {
            default_version: default_room_version(),
        }
    }
}

/// Voice and video calls: the `LiveKit` SFU this server offers (MSC4195). With a `[rtc.livekit]`
/// section the server issues the SFU tokens itself; no separate JWT service is needed.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RtcConfig {
    #[serde(default)]
    pub livekit: Option<LivekitConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivekitConfig {
    /// The WebSocket URL clients connect to. Leave it out and clients connect to Asaroton, which
    /// forwards the signalling to the SFU on `sfu.bind:sfu.port`; set it when the SFU's
    /// WebSocket is exposed some other way (`wss://livekit.example.org`).
    #[serde(default)]
    pub url: Option<String>,
    /// The HTTP URL of the SFU's API, for creating rooms and removing participants. Defaults
    /// to `url` with the scheme changed to http(s), or to `sfu.bind:sfu.port`.
    #[serde(default)]
    pub api_url: Option<String>,
    /// An API key and secret from `LiveKit`'s `keys` configuration.
    pub api_key: String,
    pub api_secret: String,
    /// Remote room members can subscribe even when their server may not publish.
    #[serde(default)]
    pub remote_can_publish: asaroton_service::config::RemotePublishers,
    /// How `livekit-server` itself should listen; only used by `asaroton livekit-config`.
    #[serde(default)]
    pub sfu: SfuConfig,
    /// TURN over TLS for clients on networks that block UDP; only used by
    /// `asaroton livekit-config`.
    #[serde(default)]
    pub turn: Option<TurnConfig>,
    /// Run the SFU in Asaroton's own process (Musivum, which speaks `LiveKit`'s protocol)
    /// instead of reaching a separate `livekit-server`. It takes its listeners from `sfu` and
    /// `turn` as `livekit-config` writes them for `livekit-server`; `url` and `api_url` are
    /// then not used, and the signalling is served under Asaroton's own address.
    #[serde(default)]
    pub in_process: bool,
}

impl std::fmt::Debug for LivekitConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LivekitConfig")
            .field("url", &self.url)
            .field("api_url", &self.api_url)
            .field("api_key", &self.api_key)
            .field("remote_can_publish", &self.remote_can_publish)
            .field("sfu", &self.sfu)
            .field("turn", &self.turn)
            .field("in_process", &self.in_process)
            .finish_non_exhaustive()
    }
}

/// The SFU's own listeners, as written into the generated `livekit.yaml`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SfuConfig {
    /// Address of `livekit-server`'s signalling (WebSocket and API) listener; the reverse
    /// proxy forwards `url` to it. `0.0.0.0` to listen on every interface. Only this listener:
    /// the media ports below listen on every address unless `ips` limits them. Not used with
    /// `in_process`, where Asaroton serves the signalling itself.
    #[serde(default = "default_sfu_bind")]
    pub bind: String,
    /// Port of that listener; not used with `in_process` either.
    #[serde(default = "default_sfu_port")]
    pub port: u16,
    /// Media over TCP, for clients whose UDP is blocked (open it in the firewall).
    #[serde(default = "default_sfu_tcp_port")]
    pub tcp_port: u16,
    /// Media over UDP, `[first, last]` (open the range in the firewall).
    #[serde(default = "default_udp_ports")]
    pub udp_ports: (u16, u16),
    /// Let the SFU discover its public address (needed behind NAT / cloud 1:1 NAT).
    #[serde(default = "default_true")]
    pub external_ip: bool,
    /// The SFU's public IPv4 address, when it is fixed. The SFU then advertises this address
    /// next to its own ones instead of discovering it at every start, and `external_ip` is
    /// ignored. Discovery includes a check that the address leads back to the SFU through
    /// the router; when that check fails the SFU may advertise only local addresses, and
    /// calls from outside the network get no media.
    #[serde(default)]
    pub public_ip: Option<std::net::Ipv4Addr>,
    /// With `public_ip`: also tell clients the machine's own addresses (the default), so that
    /// clients on the same network connect to them directly, or only the public address
    /// (`false`), which clients on the same network then reach through the router.
    #[serde(default = "default_true")]
    pub advertise_local_ips: bool,
    /// The addresses (CIDRs) the SFU uses for media, e.g. `["192.168.2.4/32"]`; empty for all
    /// of the machine's addresses. Leaves out docker bridges, VPN interfaces and the like, which
    /// clients cannot reach and only make them try in vain before they connect.
    #[serde(default)]
    pub ips: Vec<String>,
    /// Let `livekit-server` refuse the tokens that somebody had before being taken out of a call
    /// (`token_revocation`). It matters where clients reach it at a `url` of its own: otherwise
    /// Asaroton refuses them. `livekit-server` knows this since 1.14; an older one does not
    /// start with it.
    #[serde(default)]
    pub token_revocation: bool,
}

impl Default for SfuConfig {
    fn default() -> Self {
        Self {
            bind: default_sfu_bind(),
            port: default_sfu_port(),
            tcp_port: default_sfu_tcp_port(),
            udp_ports: default_udp_ports(),
            external_ip: true,
            public_ip: None,
            advertise_local_ips: true,
            ips: Vec::new(),
            token_revocation: false,
        }
    }
}

/// TURN over TLS served by `livekit-server` itself. Clients that cannot use UDP (VPNs, strict
/// firewalls) relay their media through it, over a TLS connection to `domain:tls_port`, and
/// connect right away instead of waiting for the UDP attempts to time out.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Host name clients connect to; the certificate must be valid for it. Defaults to the host
    /// of `url`.
    #[serde(default)]
    pub domain: Option<String>,
    /// Where `livekit-server` listens for TURN over TLS. `LiveKit` tells clients to use port 443
    /// whatever this says; Asaroton's signalling proxy corrects that, so any free port works
    /// (443 itself still reaches the most restrictive networks). With an explicit `url` the
    /// correction cannot happen and this must be 443.
    #[serde(default = "default_turn_tls_port")]
    pub tls_port: u16,
    /// Certificate chain and key, readable by the user `livekit-server` runs as.
    #[serde(default = "default_turn_cert")]
    pub cert_file: PathBuf,
    #[serde(default = "default_turn_key")]
    pub key_file: PathBuf,
    /// Private addresses the relay may forward to. The relay only ever needs to reach the SFU
    /// itself, and `LiveKit` refuses private, loopback and link-local peers unless listed here;
    /// so on a host behind NAT (where the SFU's own address is private) put that address here,
    /// as `10.0.0.5/32`. A host with its public address on an interface needs nothing.
    #[serde(default)]
    pub allow_peer_cidrs: Vec<String>,
}

impl LivekitConfig {
    /// The host name of a URL, without scheme, port or path.
    pub fn host_of(url: &str) -> &str {
        let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
        let host = rest.split('/').next().unwrap_or(rest);
        host.rsplit_once(':')
            .filter(|(_, port)| port.chars().all(|c| c.is_ascii_digit()))
            .map_or(host, |(h, _)| h)
    }

    /// The API URL: explicit, the WebSocket URL over HTTP, or the SFU's own listener.
    pub fn api_url(&self) -> String {
        match (&self.api_url, &self.url) {
            (Some(u), _) => u.trim_end_matches('/').to_owned(),
            (None, Some(url)) => {
                let url = url.trim_end_matches('/');
                url.strip_prefix("wss://")
                    .map(|rest| format!("https://{rest}"))
                    .or_else(|| {
                        url.strip_prefix("ws://")
                            .map(|rest| format!("http://{rest}"))
                    })
                    .unwrap_or_else(|| url.to_owned())
            }
            (None, None) => {
                let host = match self.sfu.bind.as_str() {
                    "0.0.0.0" | "::" => "127.0.0.1",
                    other => other,
                };
                format!("http://{host}:{}", self.sfu.port)
            }
        }
    }

    /// The port Asaroton's signalling proxy writes into the SFU's `turns:` URLs: the TURN port
    /// when it is not the 443 `LiveKit` claims, and only when clients go through the proxy.
    pub fn advertised_turn_port(&self) -> Option<u16> {
        self.url.is_none().then_some(()).and(
            self.turn
                .as_ref()
                .filter(|t| t.enabled && t.tls_port != 443)
                .map(|t| t.tls_port),
        )
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    /// `tracing` filter directive, e.g. `info,asaroton=debug`. `RUST_LOG` overrides.
    #[serde(default = "default_log_filter")]
    pub filter: String,
    #[serde(default)]
    pub json: bool,
    /// Components of the SFU in the process (Musivum) whose DEBUG lines are logged, for
    /// looking into calls: `["pion.turn", "transport"]` shows its TURN server and the
    /// connections' ICE. A component includes its sub-components (`transport` covers
    /// `transport.pion`). Musivum's other DEBUG lines stay out. Ignored when `RUST_LOG` is set.
    #[serde(default)]
    pub sfu_debug_components: Vec<String>,
    /// Whether the request log (target `asaroton::request`, one line per request) names each
    /// client's address. Off: the log says who asked by account or server, not from where.
    /// Behind a reverse proxy the address is the proxy's unless
    /// `rate_limiting.trust_x_forwarded_for` is on.
    #[serde(default)]
    pub request_client_address: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            filter: default_log_filter(),
            json: false,
            sfu_debug_components: Vec::new(),
            request_client_address: false,
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_sfu_bind() -> String {
    "127.0.0.1".to_owned()
}
fn default_sfu_port() -> u16 {
    7880
}
fn default_sfu_tcp_port() -> u16 {
    7881
}
fn default_udp_ports() -> (u16, u16) {
    (50000, 60000)
}
fn default_turn_tls_port() -> u16 {
    5349
}
fn default_turn_cert() -> PathBuf {
    PathBuf::from("/etc/livekit/tls/fullchain.pem")
}
fn default_turn_key() -> PathBuf {
    PathBuf::from("/etc/livekit/tls/privkey.pem")
}
fn default_db_connections() -> u32 {
    32
}
fn default_data_dir() -> PathBuf {
    PathBuf::from("./data")
}
fn default_client_listener() -> Listener {
    Listener {
        bind: "127.0.0.1:8008".parse().unwrap_or_else(|_| unreachable!()),
        tls_cert: None,
        tls_key: None,
        tls_check_secs: default_tls_check_secs(),
        acme: false,
        enabled: true,
    }
}
fn default_federation_listener() -> Listener {
    Listener {
        bind: "127.0.0.1:8448".parse().unwrap_or_else(|_| unreachable!()),
        tls_cert: None,
        tls_key: None,
        tls_check_secs: default_tls_check_secs(),
        acme: false,
        enabled: true,
    }
}
fn default_tls_check_secs() -> u64 {
    60
}
fn default_room_version() -> RoomVersionId {
    asaroton_core::DEFAULT_ROOM_VERSION
}
fn default_log_filter() -> String {
    // ruma's state resolution logs every auth check at info level. The certificate verifier
    // reports every other server's expired or broken certificate as an error of ours, without
    // saying whose it is; the sender logs the same failure as a warning that names the server.
    "info,asaroton=debug,ruma_state_res=warn,rustls_platform_verifier=off".to_owned()
}

impl Config {
    /// Load from a TOML file.
    /// The URL clients reach this server at: `public_base_url`, or derived from the client
    /// listener.
    pub fn public_base_url(&self) -> String {
        match &self.public_base_url {
            Some(url) => url.trim_end_matches('/').to_owned(),
            None if self.listeners.client.is_tls() => {
                format!("https://{}", self.server_name)
            }
            None => format!("http://{}", self.listeners.client.bind),
        }
    }

    /// The enabled redirect listener and its fixed HTTPS destination.
    pub fn http_redirect(&self) -> anyhow::Result<Option<(&Listener, String)>> {
        let Some(listener) = self.listeners.http_redirect.as_ref().filter(|l| l.enabled) else {
            return Ok(None);
        };
        anyhow::ensure!(
            matches!(listener.tls()?, ListenerTls::None),
            "listeners.http_redirect serves plain HTTP"
        );
        let base = self.public_base_url();
        let target = url::Url::parse(&base).map_err(|_| {
            anyhow::anyhow!("listeners.http_redirect needs a valid public_base_url")
        })?;
        anyhow::ensure!(
            target.scheme() == "https"
                && target.has_host()
                && target.username().is_empty()
                && target.password().is_none()
                && target.query().is_none()
                && target.fragment().is_none(),
            "listeners.http_redirect needs an HTTPS public_base_url without credentials, query or fragment"
        );
        Ok(Some((
            listener,
            target.as_str().trim_end_matches('/').to_owned(),
        )))
    }

    pub fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("reading config {}: {e}", path.display()))?;
        let cfg: Self = toml::from_str(&text).map_err(|mut e| {
            // A TOML source excerpt can contain a provider client secret on the same line.
            let line = e.span().map(|span| {
                text.bytes()
                    .take(span.start)
                    .filter(|&b| b == b'\n')
                    .count()
                    + 1
            });
            e.set_input(None);
            match line {
                Some(n) => anyhow::anyhow!("parsing config {} at line {n}: {e}", path.display()),
                None => anyhow::anyhow!("parsing config {}: {e}", path.display()),
            }
        })?;
        cfg.check()
            .map_err(|e| anyhow::anyhow!("config {}: {e}", path.display()))?;
        Ok(cfg)
    }

    /// Refuses settings that contradict each other, before anything starts.
    pub fn check(&self) -> anyhow::Result<()> {
        self.http_redirect()?;
        let version = &self.rooms.default_version;
        anyhow::ensure!(
            asaroton_core::room_version::is_supported(version),
            "rooms.default_version is \"{version}\", which is no room version that this server knows"
        );
        anyhow::ensure!(
            !self.registration.require_email || self.email.enabled,
            "registration.require_email requires email.enabled"
        );
        let media = &self.media;
        anyhow::ensure!(
            media.max_upload_mib > 0,
            "media.max_upload_mib must be at least 1"
        );
        anyhow::ensure!(
            media.max_upload_per_day_mib == 0
                || media.max_upload_per_day_mib >= media.max_upload_mib,
            "media.max_upload_per_day_mib must be at least media.max_upload_mib, or 0 for no limit"
        );
        if let Some(terms) = &self.registration.terms {
            anyhow::ensure!(
                !terms.version.trim().is_empty()
                    && terms.version.len() <= 255
                    && !terms.version.chars().any(char::is_control),
                "registration.terms.version must be nonempty and at most 255 bytes without control characters"
            );
            let url = url::Url::parse(&terms.url)
                .map_err(|e| anyhow::anyhow!("registration.terms.url: {e}"))?;
            let loopback = match url.host() {
                Some(url::Host::Domain(host)) => host == "localhost",
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                None => false,
            };
            anyhow::ensure!(
                url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && (url.scheme() == "https" || url.scheme() == "http" && loopback)
                    && terms.url.trim() == terms.url
                    && !terms.url.chars().any(char::is_control),
                "registration.terms.url must be an HTTPS URL without credentials (HTTP is allowed on loopback)"
            );
        }
        let maximum = asaroton_service::account::MAX_REGISTRATION_PASSWORD_BYTES;
        anyhow::ensure!(
            !self.registration.enabled || self.registration.minimum_password_length <= maximum,
            "registration.minimum_password_length exceeds the {maximum}-byte limit for public signup"
        );
        let listeners = [
            ("client", &self.listeners.client),
            ("federation", &self.listeners.federation),
        ];
        for (name, listener) in listeners {
            listener
                .tls()
                .map_err(|e| anyhow::anyhow!("listeners.{name}: {e}"))?;
        }
        if self.acme_listeners() > 0 {
            anyhow::ensure!(
                !self.acme_domains().is_empty(),
                "acme.domains is empty: name the host names the certificate is for"
            );
            if let Some(url) = self.acme.as_ref().and_then(|a| a.directory_url.as_ref()) {
                anyhow::ensure!(
                    url.starts_with("https://"),
                    "acme.directory_url must be an https:// URL, not {url:?}"
                );
            }
        }
        Ok(())
    }

    /// What is set and does nothing beside the other settings, as lines for the log.
    pub fn without_effect(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(allowed) = &self.federation.allowed_servers
            && !self.federation.is_disabled()
        {
            let unused = self.federation.trusted_key_servers.iter();
            lines.extend(unused.filter(|name| !allowed.contains(*name)).map(|name| {
                format!(
                    "federation.trusted_key_servers names {name}, which is not asked for keys, as \
                     it is not in federation.allowed_servers"
                )
            }));
        }
        let renewal = self.account_validity.as_ref();
        if self.mas.enabled && renewal.is_some_and(|policy| policy.renew_before_ms.is_some()) {
            lines.push(
                "account_validity.renew_before_ms sends no mail with [mas], which keeps the email \
                 addresses: accounts expire without a reminder"
                    .into(),
            );
        }
        lines
    }

    /// Whether all clients count as one address in the limits: only a proxy on this host reaches
    /// the client listener, and the address that it passes on is not used.
    pub fn counts_all_as_one(&self) -> bool {
        let (client, limits) = (&self.listeners.client, &self.rate_limiting);
        client.enabled
            && client.bind.ip().is_loopback()
            && limits.enabled
            && !limits.trust_x_forwarded_for
    }

    /// How many of the listeners that run ask for a certificate from the ACME CA.
    pub fn acme_listeners(&self) -> usize {
        let client = &self.listeners.client;
        let federation = &self.listeners.federation;
        usize::from(client.enabled && client.acme)
            + usize::from(federation.enabled && federation.acme && !self.federation.is_disabled())
    }

    /// The host names the ACME certificate is for: `acme.domains`, or the server name without
    /// a port.
    pub fn acme_domains(&self) -> Vec<String> {
        match self.acme.as_ref().map(|a| &a.domains) {
            Some(domains) if !domains.is_empty() => domains.clone(),
            _ => vec![self.server_name.host().to_owned()],
        }
    }

    /// The ACME directory: `acme.directory_url`, or Let's Encrypt's (staging with
    /// `acme.staging`).
    pub fn acme_directory(&self) -> String {
        let acme = self.acme.clone().unwrap_or_default();
        match acme.directory_url {
            Some(url) => url,
            None if acme.staging => LETS_ENCRYPT_STAGING_DIRECTORY.to_owned(),
            None => LETS_ENCRYPT_DIRECTORY.to_owned(),
        }
    }

    /// Where the ACME account and certificate are kept: `acme.cache_dir`, or `acme` in the
    /// data directory.
    pub fn acme_cache_dir(&self) -> PathBuf {
        self.acme
            .as_ref()
            .and_then(|a| a.cache_dir.clone())
            .unwrap_or_else(|| self.data_dir.join("acme"))
    }

    /// The account's contacts as ACME wants them: `mailto:` URLs.
    pub fn acme_contact(&self) -> Vec<String> {
        self.acme
            .as_ref()
            .map(|a| {
                a.contact
                    .iter()
                    .map(|c| {
                        if c.starts_with("mailto:") {
                            c.clone()
                        } else {
                            format!("mailto:{c}")
                        }
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Server notices settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerNoticesConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Localpart of the user that sends notices.
    #[serde(default = "default_notices_localpart")]
    pub user_localpart: String,
    /// Display name of that user and of the notices rooms.
    #[serde(default = "default_notices_name")]
    pub display_name: String,
}

impl Default for ServerNoticesConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            user_localpart: default_notices_localpart(),
            display_name: default_notices_name(),
        }
    }
}

fn default_notices_localpart() -> String {
    "server".to_owned()
}

fn default_notices_name() -> String {
    "Server Notices".to_owned()
}

/// Sign-in through OAuth 2.0, served by the embedded authorization server (Lithostroton) on the
/// client listener under `path`. The issuer clients see is `public_base_url` + `path`; behind a
/// reverse proxy, that path has to reach this server.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct OauthConfig {
    pub enabled: bool,
    /// Allow browser signup under the configured public registration policy.
    pub registration: bool,
    /// Where the authorization server's pages and endpoints live, below the public URL.
    pub path: String,
    /// The device authorization grant (RFC 8628), which signing in with a QR code uses.
    pub device_authorization: bool,
    /// Registered OAuth clients that may ask an administrator for administrative access.
    pub admin_clients: Vec<String>,
    /// External sign-in providers. The issuer string includes any significant trailing slash.
    #[serde(default, deserialize_with = "deserialize_oidc_providers")]
    pub oidc_providers: Vec<lithostroton::OidcProvider>,
}

impl Default for OauthConfig {
    fn default() -> Self {
        OauthConfig {
            enabled: false,
            registration: false,
            path: "/_lithostroton".into(),
            device_authorization: true,
            oidc_providers: Vec::new(),
            admin_clients: Vec::new(),
        }
    }
}

fn deserialize_oidc_providers<'de, D>(
    deserializer: D,
) -> Result<Vec<lithostroton::OidcProvider>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Provider {
        id: String,
        label: String,
        issuer: String,
        client_id: String,
        client_secret: Option<String>,
    }

    let providers = Vec::<Provider>::deserialize(deserializer).map_err(|_| {
        <D::Error as serde::de::Error>::custom(
            "expected OIDC providers with string id, label, issuer, client_id and optional client_secret",
        )
    })?;
    Ok(providers
        .into_iter()
        .map(|p| {
            lithostroton::OidcProvider::new(p.id, p.label, p.issuer, p.client_id, p.client_secret)
        })
        .collect())
}

/// How this server sends mail. With `enabled`, users can add email addresses to their
/// accounts: a code goes to the address, and the address is added once the code comes back.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct EmailConfig {
    pub enabled: bool,
    /// The sender: `"Name <address>"` or a bare address. Required when enabled.
    pub from: String,
    /// `smtp`, or `directory` (each mail as an `.eml` file in `directory`, for labs).
    pub transport: String,
    pub smtp_host: String,
    pub smtp_port: u16,
    /// `none` (a mail server on this machine), `starttls` or `tls`.
    pub smtp_tls: String,
    pub smtp_username: Option<String>,
    /// File holding the SMTP password.
    pub smtp_password_file: Option<PathBuf>,
    pub directory: Option<PathBuf>,
}

impl Default for EmailConfig {
    fn default() -> Self {
        EmailConfig {
            enabled: false,
            from: String::new(),
            transport: "smtp".into(),
            smtp_host: "localhost".into(),
            smtp_port: 25,
            smtp_tls: "none".into(),
            smtp_username: None,
            smtp_password_file: None,
            directory: None,
        }
    }
}

/// Matrix Authentication Service integration. When enabled, logins, registration and
/// password changes are handled by the service; this server validates its tokens.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MasConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Base URL of the service, as reachable from this server.
    #[serde(default = "default_mas_endpoint")]
    pub endpoint: String,
    /// Shared secret (`matrix.secret` in the service's configuration).
    pub secret: Option<String>,
    /// File holding the shared secret, as an alternative to `secret`.
    pub secret_file: Option<PathBuf>,
}

/// Message retention: rooms with an `m.room.retention` policy (and, with
/// `default_max_lifetime`, every room) lose old non-state events.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionConfig {
    #[serde(default)]
    pub enabled: bool,
    /// How often to look for events to purge, in seconds (default one hour).
    #[serde(default = "default_retention_interval_secs")]
    pub interval_secs: u64,
    /// Lifetime applied to rooms without a policy, in milliseconds.
    pub default_max_lifetime_ms: Option<i64>,
    /// The shortest `max_lifetime` a room's own `m.room.retention` may set, in milliseconds
    /// (MSC1763 `allowed_lifetime_min`). Default one day: a room setting 1 ms would otherwise
    /// purge our copy of its history on the next pass. `0` turns the bound off.
    #[serde(default = "default_allowed_lifetime_min_ms")]
    pub allowed_lifetime_min_ms: i64,
    /// The longest `max_lifetime` a room may set (MSC1763 `allowed_lifetime_max`); none by
    /// default.
    pub allowed_lifetime_max_ms: Option<i64>,
}

fn default_retention_interval_secs() -> u64 {
    3600
}

fn default_allowed_lifetime_min_ms() -> i64 {
    86_400_000
}

/// How `/search` matches text. `word` is PostgreSQL full-text search on English lexemes;
/// `substring` matches case-insensitive substrings of the plain text (stored from then on;
/// `asaroton search-backfill` fills in older messages); `both` is their union.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchConfig {
    #[serde(default)]
    pub mode: SearchMode,
    /// Substring terms shorter than this many characters are ignored (default 3, the
    /// trigram index's grain), but for those in a script with words of one or two characters
    /// (Chinese, Japanese, Korean, Thai and the like).
    #[serde(default = "default_search_min_length")]
    pub substring_min_length: usize,
}

impl Default for SearchConfig {
    fn default() -> Self {
        Self {
            mode: SearchMode::Word,
            substring_min_length: default_search_min_length(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    #[default]
    Word,
    Substring,
    Both,
}

fn default_search_min_length() -> usize {
    3
}

fn default_mas_endpoint() -> String {
    "http://localhost:8080".to_owned()
}

/// Where application service registration files live.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppservicesConfig {
    /// Individual registration files (YAML).
    #[serde(default)]
    pub registration_files: Vec<PathBuf>,
    /// A directory whose `*.yaml`/`*.yml` files are registrations. When it is not there the log
    /// has a warning; when it cannot be read the server does not start.
    #[serde(default)]
    pub registration_dir: Option<PathBuf>,
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_listener_that_does_not_exist_is_refused_by_name() {
        let parse = |name: &str| {
            toml::from_str::<super::Config>(&format!(
                "server_name = \"example.org\"\ndatabase_url = \"postgres://x/y\"\n\
                 [listeners.{name}]\nbind = \"127.0.0.1:9000\"\n",
            ))
        };
        let error = parse("statistics").unwrap_err().to_string();
        assert!(error.contains("unknown field `statistics`"), "{error}");
        // A server that has this one from before still starts.
        assert!(parse("metrics").unwrap().listeners.metrics.is_some());
    }

    #[test]
    fn a_proxy_on_this_host_needs_its_header() {
        let counts_all_as_one = |settings: &str| {
            toml::from_str::<super::Config>(&format!(
                "server_name = \"example.org\"\ndatabase_url = \"postgres://x/y\"\n{settings}",
            ))
            .unwrap()
            .counts_all_as_one()
        };
        assert!(counts_all_as_one(""));
        for settings in [
            "[rate_limiting]\ntrust_x_forwarded_for = true\n",
            "[rate_limiting]\nenabled = false\n",
            "[listeners.client]\nbind = \"0.0.0.0:8008\"\n",
            "[listeners.client]\nbind = \"127.0.0.1:8008\"\nenabled = false\n",
        ] {
            assert!(!counts_all_as_one(settings), "{settings}");
        }
    }

    #[test]
    fn remote_publishers_accept_booleans_or_exact_matrix_server_names() {
        let parse = |option: &str| {
            toml::from_str::<super::LivekitConfig>(&format!(
                "api_key = 'key'\napi_secret = 'secret'\n{option}"
            ))
        };
        let server = ruma::server_name!("calls.example.org:8448");
        for option in ["", "remote_can_publish = true"] {
            assert!(parse(option).unwrap().remote_can_publish.allows(server));
        }
        for option in ["remote_can_publish = false", "remote_can_publish = []"] {
            assert!(!parse(option).unwrap().remote_can_publish.allows(server));
        }
        let policy = parse("remote_can_publish = ['example.org', 'calls.example.org:8448']")
            .unwrap()
            .remote_can_publish;
        assert!(policy.allows(server));
        assert!(policy.allows(ruma::server_name!("example.org")));
        assert!(!policy.allows(ruma::server_name!("calls.example.org")));
        assert!(!policy.allows(ruma::server_name!("calls.example.org:443")));
        for invalid in [
            "'true'",
            "['https://example.org']",
            "['example.org', false]",
            "['*']",
        ] {
            assert!(parse(&format!("remote_can_publish = {invalid}")).is_err());
        }
    }

    #[test]
    fn oidc_provider_issuers_are_exact_and_client_secrets_stay_out_of_diagnostics() {
        let provider = r#"id = "upstream", label = "Example login", issuer = "https://id.example.org/Realm/", client_id = "homeserver", client_secret = "test-only-private-value""#;
        let text = format!("oidc_providers = [{{ {provider} }}]");
        let config: super::OauthConfig = toml::from_str(&text).unwrap();
        assert_eq!(
            config.oidc_providers[0].issuer,
            "https://id.example.org/Realm/"
        );
        assert!(!format!("{config:?}").contains("test-only-private-value"));
        let public: super::OauthConfig = toml::from_str(
            "[[oidc_providers]]\nid = 'public'\nlabel = 'Public'\nissuer = 'https://id.example.org'\nclient_id = 'public-client'"
        ).unwrap();
        assert_eq!(public.oidc_providers.len(), 1);
        assert!(super::OauthConfig::default().oidc_providers.is_empty());

        let path =
            std::env::temp_dir().join(format!("asaroton-oidc-{}.toml", rand::random::<u128>()));
        std::fs::write(&path, format!(
            "server_name = 'example.org'\ndatabase_url = 'postgres://localhost/example'\n[oauth]\noidc_providers = [{{ {provider}, unknown = true }}]"
        )).unwrap();
        let error = super::Config::load(&path).unwrap_err().to_string();
        std::fs::remove_file(path).unwrap();
        assert!(error.contains("parsing config") && !error.contains("test-only-private-value"));
    }

    #[test]
    fn civil_dates_without_a_date_library() {
        use super::{days_from_civil, utc_text};
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        assert_eq!(days_from_civil(2024, 2, 29), 19_782);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(utc_text(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc_text(1_709_164_800_000), "2024-02-29T00:00:00Z");
        assert_eq!(utc_text(1_796_083_552_123), "2026-12-01T00:05:52Z");
        let ms = (days_from_civil(2026, 12, 1) * 86_400 + 3 * 3_600 + 4 * 60 + 5) * 1_000;
        assert_eq!(utc_text(ms), "2026-12-01T03:04:05Z");
    }

    use super::{LegacyUnauthenticated, MediaConfig};

    #[test]
    fn redirect_uses_a_public_https_base() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        assert!(cfg.http_redirect().unwrap().is_none());
        cfg.listeners.http_redirect = Some(super::default_client_listener());
        for invalid in [
            "http://matrix.example.org",
            "https://matrix.example.org/?name=value",
        ] {
            cfg.public_base_url = Some(invalid.to_owned());
            assert!(cfg.check().is_err());
        }
        cfg.public_base_url = Some("https://matrix.example.org:8443/homeserver/".to_owned());
        assert_eq!(
            cfg.http_redirect().unwrap().unwrap().1,
            "https://matrix.example.org:8443/homeserver"
        );
    }

    #[test]
    fn public_signup_must_allow_a_password_that_fits() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        assert!(!cfg.oauth.registration);
        assert_eq!(cfg.registration.minimum_password_length, 0);
        cfg.registration.enabled = true;
        cfg.registration.minimum_password_length = 512;
        assert!(cfg.check().is_ok());
        cfg.registration.minimum_password_length = 513;
        assert!(cfg.check().is_err());
    }

    #[test]
    fn registration_terms_require_a_version_and_a_published_url() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        assert!(cfg.registration.terms.is_none());
        for (version, url, valid) in [
            ("2026-12", "https://example.org/terms", true),
            ("draft", "http://127.0.0.1/terms", true),
            ("  ", "https://example.org/terms", false),
            ("v1", "http://example.org/terms", false),
            ("v1", "https://user:pass@example.org/terms", false),
        ] {
            cfg.registration.terms = Some(asaroton_service::config::RegistrationTerms {
                version: version.into(),
                url: url.into(),
            });
            assert_eq!(cfg.check().is_ok(), valid);
        }
    }

    #[test]
    fn the_default_room_version_is_one_that_rooms_can_have() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        for (version, valid) in [("11", true), ("99", false), ("org.example.new", false)] {
            cfg.rooms.default_version = version.try_into().unwrap();
            assert_eq!(cfg.check().is_ok(), valid, "{version}");
        }
    }

    #[test]
    fn settings_that_do_nothing_are_named() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        cfg.federation.trusted_key_servers = ["a.test", "b.test"]
            .map(|name| name.try_into().unwrap())
            .into();
        cfg.account_validity = Some(toml::from_str("period_ms = 2\nrenew_before_ms = 1").unwrap());
        assert_eq!(cfg.without_effect(), Vec::<String>::new());
        cfg.federation.allowed_servers = Some(["a.test".try_into().unwrap()].into());
        cfg.mas.enabled = true;
        let lines = cfg.without_effect();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].contains("b.test") && !lines[0].contains("a.test"));
        assert!(lines[1].contains("renew_before_ms"));
    }

    #[test]
    fn signup_email_requires_mail_delivery() {
        let mut cfg: super::Config =
            toml::from_str(include_str!("../../../deploy/asaroton.example.toml")).unwrap();
        assert!(!cfg.registration.require_email);
        cfg.registration.require_email = true;
        assert!(cfg.check().is_err());
        cfg.email.enabled = true;
        assert!(cfg.check().is_ok());
    }

    #[test]
    fn example_config_loads() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../deploy/asaroton.example.toml");
        let cfg = super::Config::load(&path).expect("deploy/asaroton.example.toml loads");
        assert!(!cfg.email.enabled);
        assert_eq!(
            cfg.media.legacy_unauthenticated,
            LegacyUnauthenticated::Frozen
        );
    }

    fn media(toml: &str) -> MediaConfig {
        toml::from_str(toml).expect("a [media] section")
    }

    #[test]
    fn the_legacy_media_endpoints_are_frozen_unless_configured() {
        let default = media("");
        assert_eq!(
            default.legacy_unauthenticated,
            LegacyUnauthenticated::Frozen
        );
        assert_eq!(default.legacy_frozen_since_ms().unwrap(), None);
        for (text, mode) in [
            ("frozen", LegacyUnauthenticated::Frozen),
            ("open", LegacyUnauthenticated::Open),
            ("off", LegacyUnauthenticated::Off),
        ] {
            let cfg = media(&format!("legacy_unauthenticated = \"{text}\""));
            assert_eq!(cfg.legacy_unauthenticated, mode);
        }
        assert!(toml::from_str::<MediaConfig>("legacy_unauthenticated = \"closed\"").is_err());
    }

    #[test]
    fn the_freeze_time_is_a_moment() {
        let ms =
            |text: &str| media(&format!("legacy_frozen_since = {text}")).legacy_frozen_since_ms();
        assert_eq!(ms("1970-01-01T00:00:00Z").unwrap(), Some(0));
        assert_eq!(ms("2024-09-01T00:00:00Z").unwrap(), Some(1_725_148_800_000));
        assert_eq!(
            ms("2024-09-01T02:00:00.250+02:00").unwrap(),
            Some(1_725_148_800_250)
        );
        assert_eq!(
            ms("2024-08-31T19:30:00-04:30").unwrap(),
            Some(1_725_148_800_000)
        );
        // A local date or date-time names no moment.
        assert!(ms("2024-09-01").is_err());
        assert!(ms("2024-09-01T00:00:00").is_err());
    }
}
