//! Service-level configuration, decoupled from the on-disk format.

use ruma::{OwnedServerName, RoomVersionId};

/// The version and location of the operator's published registration terms.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationTerms {
    pub version: String,
    pub url: String,
}

/// What the services need to know. The binary builds this from its TOML config.
#[derive(Clone, Debug)]
pub struct Config {
    pub server_name: OwnedServerName,
    pub default_room_version: RoomVersionId,
    pub registration_enabled: bool,
    /// Effective trusted client IDs for the embedded OAuth server.
    pub oauth_admin_clients: Vec<String>,
    pub registration_shared_secret: Option<String>,
    pub registration_requires_token: bool,
    pub registration_requires_email: bool,
    pub registration_terms: Option<RegistrationTerms>,
    pub account_validity: Option<crate::renewal::RenewalPolicy>,
    pub minimum_password_length: usize,
    pub allow_guests: bool,
    pub federation_disabled: bool,
    /// Remote Matrix identities this server may federate with. None means unrestricted.
    pub allowed_servers: Option<std::collections::BTreeSet<OwnedServerName>>,
    pub federation_whitelist_endpoint_enabled: bool,
    /// Whether other servers are told the names of local users' devices.
    pub share_device_names: bool,
    pub trusted_key_servers: Vec<OwnedServerName>,
    pub rate_limits: RateLimits,
    /// Users made server admins at startup.
    pub admins: Vec<ruma::OwnedUserId>,
    /// Public base URL for the client API, used in well-known and login responses.
    pub public_base_url: String,
    /// `m.server` value for `.well-known/matrix/server`, when federation is delegated.
    pub well_known_server: Option<String>,
    /// Software version string reported in `/versions`.
    pub software_version: String,
    /// Directory for media files.
    pub media_dir: std::path::PathBuf,
    /// What the number that a push brings for the app's icon counts.
    pub badge: Badge,
    /// Whether link previews are offered (MSC4452).
    pub url_previews: bool,
    /// Whether the request log names each client's address (`logging.request_client_address`).
    pub request_log_client_address: bool,
    /// The largest file that a user may upload, in bytes.
    pub max_upload: u64,
    /// How many bytes a user may upload in a day. `None`: no limit.
    pub max_upload_per_day: Option<u64>,
    /// The most bytes the copies of other servers' media may take on disk, thumbnails
    /// included; beyond it the copies fetched longest ago are removed. `None`: no limit.
    pub remote_media_cache_max_bytes: Option<u64>,
    /// The same for the pictures of link previews.
    pub preview_pictures_max_bytes: Option<u64>,
    /// What the deprecated unauthenticated download and thumbnail endpoints serve.
    pub legacy_media: LegacyMedia,
    /// Server notices, when enabled.
    pub server_notices: Option<ServerNotices>,
    pub server_announcements: crate::announcements::AnnouncementConfig,
    /// Application service registrations.
    pub appservices: Vec<crate::appservice::Registration>,
    /// Delegated authentication (Matrix Authentication Service), when enabled.
    pub mas: Option<MasSettings>,
    /// How `/search` matches text.
    pub search: SearchSettings,
    /// The `LiveKit` SFU this server offers for `MatrixRTC` calls (MSC4195), when configured.
    pub rtc: Option<LivekitSettings>,
    /// Mail for email addresses on accounts, when configured.
    pub email: Option<EmailSettings>,
}

impl Config {
    /// Compare Matrix identities, before DNS or delegation. The local name is implicit
    /// for checking event signatures and room membership in a private federation.
    pub fn allows_federation_with(&self, server: &ruma::ServerName) -> bool {
        !self.federation_disabled
            && (server == self.server_name
                || self
                    .allowed_servers
                    .as_ref()
                    .is_none_or(|names| names.contains(server)))
    }
}

/// What the number that a push brings for the app's icon (`counts.unread`) counts, besides the
/// open invitations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Badge {
    /// The rooms with something unread that notifies.
    #[default]
    Rooms,
    /// All unread messages that notify.
    Messages,
}

/// What the deprecated unauthenticated media endpoints serve: `/_matrix/media/{r0,v3}/download`
/// (with and without a file name) and `/thumbnail`. Matrix v1.11 replaced them with
/// authenticated ones (MSC3916) and asks servers to "freeze" them: whatever was stored before
/// the freeze stays reachable there, nothing newer is, so that nobody without an account can
/// have the server fetch and serve other servers' media.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegacyMedia {
    /// Everything, other servers' media fetched when it is not here yet: as before v1.11.
    Open,
    /// Only media stored here before this time (ms since the epoch): local uploads completed
    /// before it, and other servers' media cached before it. Nothing is fetched.
    FrozenSince(i64),
    /// Nothing.
    Off,
}

/// How this server sends mail (the verification of email addresses on accounts).
#[derive(Clone, Debug)]
pub struct EmailSettings {
    /// The sender: `Name <address>` or a bare address.
    pub from: String,
    pub transport: EmailTransport,
}

/// Where mail goes.
#[derive(Clone)]
pub enum EmailTransport {
    /// An SMTP server (the host's own mail server on localhost, usually).
    Smtp {
        host: String,
        port: u16,
        tls: SmtpTls,
        username: Option<String>,
        password: Option<String>,
    },
    /// Each message as an `.eml` file in this directory, for labs and tests.
    Directory(std::path::PathBuf),
}

impl std::fmt::Debug for EmailTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EmailTransport::Smtp {
                host,
                port,
                tls,
                username,
                ..
            } => f
                .debug_struct("Smtp")
                .field("host", host)
                .field("port", port)
                .field("tls", tls)
                .field("username", username)
                .finish_non_exhaustive(),
            EmailTransport::Directory(d) => f.debug_tuple("Directory").field(d).finish(),
        }
    }
}

/// Encryption of the SMTP connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmtpTls {
    /// None: for a mail server on the same machine.
    None,
    /// STARTTLS, required.
    StartTls,
    /// TLS from the start (port 465).
    Tls,
}

/// Which other homeservers' room members may publish media and data on this SFU.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(untagged, expecting = "a boolean or an array of Matrix server names")]
pub enum RemotePublishers {
    Enabled(bool),
    Servers(std::collections::BTreeSet<OwnedServerName>),
}

impl Default for RemotePublishers {
    fn default() -> Self {
        // Existing calls can rely on a single SFU shared by all participants.
        Self::Enabled(true)
    }
}

impl RemotePublishers {
    pub fn allows(&self, server: &ruma::ServerName) -> bool {
        match self {
            Self::Enabled(enabled) => *enabled,
            Self::Servers(servers) => servers.contains(server),
        }
    }
}

/// A `LiveKit` SFU operated for this server.
#[derive(Clone)]
pub struct LivekitSettings {
    /// The WebSocket URL clients connect to (`wss://livekit.example.org`).
    pub url: String,
    /// The HTTP URL of the SFU's management API.
    pub api_url: String,
    pub api_key: String,
    pub api_secret: String,
    pub remote_can_publish: RemotePublishers,
    /// The port to put into the SFU's `turns:` URLs in place of the 443 it always advertises;
    /// `None` leaves them alone. Applied by the signalling proxy (`rtc::signal`).
    pub advertised_turn_port: Option<u16>,
}

impl std::fmt::Debug for LivekitSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LivekitSettings")
            .field("url", &self.url)
            .field("api_url", &self.api_url)
            .field("api_key", &self.api_key)
            .field("remote_can_publish", &self.remote_can_publish)
            .finish_non_exhaustive()
    }
}

/// Message search settings.
#[derive(Clone, Debug, Default)]
pub struct SearchSettings {
    pub mode: asaroton_store::SearchMode,
    /// Substring terms shorter than this are ignored.
    pub min_length: usize,
}

/// Matrix Authentication Service connection.
#[derive(Clone, Debug)]
pub struct MasSettings {
    /// Base URL where the service can be reached.
    pub endpoint: String,
    /// Shared secret: we present it for introspection, the service presents it to us.
    pub secret: String,
}

/// Server notices settings.
#[derive(Clone, Debug)]
pub struct ServerNotices {
    pub user_localpart: String,
    pub display_name: String,
}

/// A token bucket: `burst` requests at once, refilled at `per_second`.
#[derive(Clone, Copy, Debug)]
pub struct Rate {
    pub per_second: f64,
    pub burst: u32,
}

/// Request rate limits by class of request.
#[derive(Clone, Debug)]
pub struct RateLimits {
    pub enabled: bool,
    /// Take the client address from `X-Forwarded-For` (behind a trusted reverse proxy).
    pub trust_x_forwarded_for: bool,
    pub logins: Rate,
    pub registrations: Rate,
    pub messages: Rate,
    pub joins: Rate,
    pub invites: Rate,
    pub previews: Rate,
    pub calls: Rate,
    pub calls_per_origin: Rate,
    pub directory: Rate,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self {
            enabled: true,
            trust_x_forwarded_for: false,
            logins: Rate {
                per_second: 0.17,
                burst: 5,
            },
            registrations: Rate {
                per_second: 0.17,
                burst: 3,
            },
            messages: Rate {
                per_second: 0.2,
                burst: 10,
            },
            joins: Rate {
                per_second: 0.1,
                burst: 10,
            },
            invites: Rate {
                per_second: 0.3,
                burst: 10,
            },
            previews: Rate {
                per_second: 0.5,
                burst: 100,
            },
            calls: Rate {
                per_second: 0.5,
                burst: 200,
            },
            calls_per_origin: Rate {
                per_second: 2.0,
                burst: 300,
            },
            directory: Rate {
                per_second: 1.0,
                burst: 30,
            },
        }
    }
}
