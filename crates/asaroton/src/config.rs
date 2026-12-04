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
    #[serde(default)]
    pub rate_limiting: RateLimitingConfig,
    /// Server notices (admin messages delivered in a dedicated room).
    #[serde(default)]
    pub server_notices: ServerNoticesConfig,
    /// Application services.
    #[serde(default)]
    pub appservices: AppservicesConfig,
    #[serde(default)]
    pub rooms: RoomsConfig,
    /// Delegate authentication to Matrix Authentication Service (MSC3861).
    #[serde(default)]
    pub mas: MasConfig,
    /// Sign-in through OAuth 2.0 (the spec's OAuth 2.0 API), served from this process by the
    /// embedded authorization server lithostroton. Password login keeps working beside it.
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
    /// Voice and video calls (`MatrixRTC` over `LiveKit`).
    #[serde(default)]
    pub rtc: RtcConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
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
    /// Prometheus metrics listener; disabled when absent.
    #[serde(default)]
    #[allow(dead_code)]
    pub metrics: Option<Listener>,
}

impl Default for Listeners {
    fn default() -> Self {
        Self {
            client: default_client_listener(),
            federation: default_federation_listener(),
            metrics: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listener {
    pub bind: SocketAddr,
    /// PEM certificate chain; enables TLS when set together with `tls_key`.
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    /// Set to false to disable this listener entirely.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Listener {
    pub fn tls(&self) -> Option<(&PathBuf, &PathBuf)> {
        self.tls_cert.as_ref().zip(self.tls_key.as_ref())
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub struct FederationConfig {
    /// Disable all federation (the server becomes an island).
    #[serde(default)]
    pub disabled: bool,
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
    #[serde(default)]
    pub allowed_internal_ranges: Vec<String>,
    /// An event from another server that cannot be checked, because an event it depends on
    /// cannot be obtained, is set aside and tried again: first after this many seconds, then
    /// after ever longer waits, for a week. The default is 120.
    #[serde(default)]
    pub unchecked_event_retry_secs: Option<u32>,
    /// An incoming transaction that fails on a fault of this server (the database did not
    /// answer in time) is answered with an error, so that the sending server sends it again.
    /// Once it has failed three times, the first time at least this many seconds ago, it is
    /// taken in without what fails: so that an error that does not go away does not hold up
    /// that server for good. The default is 600.
    #[serde(default)]
    pub local_failure_retry_secs: Option<u32>,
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
        }
    }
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
    /// The most the copies of other servers' media may take on disk, thumbnails included, in
    /// MiB; beyond it the copies fetched longest ago are removed, hourly, and fetched again
    /// when asked for. 0, the default: no limit. Without one, anyone on the server can fill the
    /// disk by asking for other servers' large files (tracker #152); a limit is the operator's
    /// choice, since removing copies loses the files of servers that are gone.
    #[serde(default = "default_remote_cache_max_mib")]
    pub remote_cache_max_mib: u64,
}

fn default_remote_cache_max_mib() -> u64 {
    0
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            url_previews: true,
            legacy_unauthenticated: LegacyUnauthenticated::default(),
            legacy_frozen_since: None,
            remote_cache_max_mib: default_remote_cache_max_mib(),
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
/// arithmetic; asaroton needs no date library for this, see tracker #122).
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
    /// The WebSocket URL clients connect to. Leave it out and clients connect to asaroton, which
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
    /// Let users of other homeservers publish media on this SFU (they can always subscribe).
    #[serde(default = "default_true")]
    pub remote_can_publish: bool,
    /// How `livekit-server` itself should listen; only used by `asaroton livekit-config`.
    #[serde(default)]
    pub sfu: SfuConfig,
    /// TURN over TLS for clients on networks that block UDP; only used by
    /// `asaroton livekit-config`.
    #[serde(default)]
    pub turn: Option<TurnConfig>,
    /// Run the SFU in asaroton's own process (musivum, which speaks `LiveKit`'s protocol)
    /// instead of reaching a separate `livekit-server`. It takes its listeners from `sfu` and
    /// `turn` as `livekit-config` writes them for `livekit-server`; `url` and `api_url` are
    /// then not used, and the signalling is served under asaroton's own address.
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
    /// `in_process`, where asaroton serves the signalling itself.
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
    /// whatever this says; asaroton's signalling proxy corrects that, so any free port works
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

    /// The port asaroton's signalling proxy writes into the SFU's `turns:` URLs: the TURN port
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
    /// Components of the SFU in the process (musivum) whose DEBUG lines are logged, for
    /// looking into calls: `["pion.turn", "transport"]` shows its TURN server and the
    /// connections' ICE. A component includes its sub-components (`transport` covers
    /// `transport.pion`). musivum's other DEBUG lines stay out. Ignored when `RUST_LOG` is set.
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
        enabled: true,
    }
}
fn default_federation_listener() -> Listener {
    Listener {
        bind: "127.0.0.1:8448".parse().unwrap_or_else(|_| unreachable!()),
        tls_cert: None,
        tls_key: None,
        enabled: true,
    }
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
            None if self.listeners.client.tls().is_some() => {
                format!("https://{}", self.server_name)
            }
            None => format!("http://{}", self.listeners.client.bind),
        }
    }

    pub fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("reading config {}: {e}", path.display()))?;
        let cfg: Self = toml::from_str(&text)
            .map_err(|e| anyhow::anyhow!("parsing config {}: {e}", path.display()))?;
        Ok(cfg)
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

/// Sign-in through OAuth 2.0, served by the embedded authorization server (lithostroton) on the
/// client listener under `path`. The issuer clients see is `public_base_url` + `path`; behind a
/// reverse proxy, that path has to reach this server.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct OauthConfig {
    pub enabled: bool,
    /// Where the authorization server's pages and endpoints live, below the public URL.
    pub path: String,
    /// The device authorization grant (RFC 8628), which signing in with a QR code uses.
    pub device_authorization: bool,
}

impl Default for OauthConfig {
    fn default() -> Self {
        OauthConfig {
            enabled: false,
            path: "/_lithostroton".into(),
            device_authorization: true,
        }
    }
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
    /// trigram index's grain).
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
    /// A directory whose `*.yaml`/`*.yml` files are registrations; missing is fine.
    #[serde(default)]
    pub registration_dir: Option<PathBuf>,
}

#[cfg(test)]
mod tests {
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
