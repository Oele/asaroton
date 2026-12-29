//! Startup wiring: logging, database, services, federation, listeners.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use asaroton_api::App;
use asaroton_federation::{Federation, FederationConfig, hooks::Hooks};
use asaroton_service::{Services, config::LegacyMedia, keep_going::keep_going};
use asaroton_store::{DynStore, EventStore, MediaStore, PostgresStore, Store, UserStore};
use tracing_subscriber::{EnvFilter, Layer as _, layer::SubscriberExt, util::SubscriberInitExt};

use crate::{config::Config, log_queue::LOG};

/// Initialise `tracing`. `RUST_LOG` overrides the configured filter.
/// The WebRTC library under the SFU in the process (webrtc-rs) logs what goes wrong on single
/// connections at WARN, which is what `LiveKit` keeps at its `pion_level` of `error`: a client
/// that goes away in the middle of setting up a connection is not something to warn about. The
/// configured filter comes after these and can set them otherwise.
const WEBRTC_LOG_DEFAULTS: &str = "rtc=error,rtc_crypto=error,rtc_datachannel=error,rtc_dtls=error,\
    rtc_ice=error,rtc_interceptor=error,rtc_mdns=error,rtc_media=error,rtc_rtcp=error,\
    rtc_rtp=error,rtc_sctp=error,rtc_sdp=error,rtc_shared=error,rtc_srtp=error,rtc_stun=error,\
    rtc_turn=error";

/// rustls warns about malformed messages from the other side in its handshake parsing: an IP
/// address or an invalid name as SNI, a duplicate SNI name, a `CertificateRequest` without
/// signature schemes. Scanners send the first one to every TLS port (the TURN-over-TLS port
/// most of all), and none of them is something to act on; the handshake errors themselves
/// still show where they matter. The configured filter comes after this and can set it otherwise.
const TLS_PEER_LOG_DEFAULTS: &str = "rustls::msgs::handshake=error";

pub fn init_tracing(config: &Config) {
    let sfu_debug = &config.logging.sfu_debug_components;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        // Musivum's DEBUG lines are let through here, and all but the listed components'
        // are taken out again by `SfuDebugComponents`.
        let musivum = if sfu_debug.is_empty() {
            ""
        } else {
            ",musivum=debug"
        };
        EnvFilter::new(format!(
            "{WEBRTC_LOG_DEFAULTS},{TLS_PEER_LOG_DEFAULTS},{}{musivum}",
            config.logging.filter
        ))
    });
    let components = SfuDebugComponents(sfu_debug.clone());
    let registry = tracing_subscriber::registry().with(filter);
    if config.logging.json {
        registry
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(|| &LOG)
                    .with_filter(components),
            )
            .init();
    } else {
        registry
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(|| &LOG)
                    .with_filter(components),
            )
            .init();
    }
}

/// Lets the DEBUG and TRACE events of the SFU in the process (target `musivum`) through only
/// for the components in `logging.sfu_debug_components`; Musivum names the component in each
/// event's `component` field, as `LiveKit`'s logger does. Everything else passes as the
/// filter before it decided.
struct SfuDebugComponents(Vec<String>);

impl<S> tracing_subscriber::layer::Filter<S> for SfuDebugComponents {
    fn enabled(
        &self,
        _: &tracing::Metadata<'_>,
        _: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        true
    }

    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _: &tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        let meta = event.metadata();
        // More verbose levels compare greater.
        if *meta.level() <= tracing::Level::INFO || !meta.target().starts_with("musivum") {
            return true;
        }
        let mut field = ComponentField(None);
        event.record(&mut field);
        field
            .0
            .is_some_and(|component| sfu_component_listed(&self.0, &component))
    }
}

/// The `component` field of an event.
struct ComponentField(Option<String>);

impl tracing::field::Visit for ComponentField {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "component" {
            self.0 = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "component" {
            self.0 = Some(format!("{value:?}").trim_matches('"').to_owned());
        }
    }
}

/// Whether `component` is one of `listed` or under one of them (`transport.pion` under
/// `transport`).
fn sfu_component_listed(listed: &[String], component: &str) -> bool {
    listed.iter().any(|l| {
        component == l
            || component
                .strip_prefix(l.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
    })
}

/// How long a start waits for a database that cannot be reached, such as one that starts later.
const DATABASE_WAIT: Duration = Duration::from_secs(30);

/// Connects to a database, when it can be reached. sqlx waits only for one that refuses the
/// connection, and not for one whose socket is not there yet or whose name does not resolve.
async fn when_there<T>(
    connect: impl AsyncFn() -> asaroton_store::Result<T>,
) -> asaroton_store::Result<T> {
    let until = tokio::time::Instant::now() + DATABASE_WAIT;
    loop {
        match connect().await {
            Err(asaroton_store::Error::Database(sqlx::Error::Io(e)))
                if tokio::time::Instant::now() < until =>
            {
                tracing::warn!(error = %e, "the database cannot be reached; trying again");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            done => return done,
        }
    }
}

async fn connect_postgres(config: &Config, max_connections: u32) -> anyhow::Result<PostgresStore> {
    let scheme = config
        .database_url
        .split_once(':')
        .map(|(scheme, _)| scheme);
    anyhow::ensure!(
        scheme.is_some_and(
            |s| s.eq_ignore_ascii_case("postgres") || s.eq_ignore_ascii_case("postgresql")
        ),
        "this operation requires a PostgreSQL database URL"
    );
    when_there(|| PostgresStore::connect(&config.database_url, max_connections))
        .await
        .context("connecting to PostgreSQL")
}

pub async fn connect_postgres_store(config: &Config) -> anyhow::Result<Arc<PostgresStore>> {
    let store = connect_postgres(config, config.database_max_connections).await?;
    store.migrate().await.context("running migrations")?;
    store.set_search_plaintext(config.search.mode != crate::config::SearchMode::Word);
    Ok(Arc::new(store))
}

#[cfg(feature = "mysql")]
async fn connect_mysql(
    config: &Config,
    max_connections: u32,
) -> anyhow::Result<asaroton_store::mysql::MySqlStore> {
    use asaroton_store::mysql::MySqlStore;
    let store = when_there(|| MySqlStore::connect(&config.database_url, max_connections))
        .await
        .context("opening MySQL and applying migrations")?;
    store.set_search_plaintext(config.search.mode != crate::config::SearchMode::Word);
    Ok(store)
}

async fn connect_store(config: &Config) -> anyhow::Result<DynStore> {
    #[cfg(feature = "mysql")]
    if config.database_url.starts_with("mysql:") {
        return Ok(Arc::new(
            connect_mysql(config, config.database_max_connections).await?,
        ));
    }
    #[cfg(feature = "sqlite")]
    if config.database_url.starts_with("sqlite:") {
        let store = asaroton_store::sqlite::SqliteStore::connect(&config.database_url)
            .await
            .context("opening SQLite and applying migrations")?;
        store.set_search_plaintext(config.search.mode != crate::config::SearchMode::Word);
        return Ok(Arc::new(store));
    }
    Ok(connect_postgres_store(config).await?)
}

/// `asaroton search-backfill`: store the plain text of every searchable event that lacks it, in
/// batches, so substring search covers history from before it was enabled.
pub async fn search_backfill(config: Config) -> anyhow::Result<()> {
    if config.search.mode == crate::config::SearchMode::Word {
        anyhow::bail!("search.mode is \"word\"; set it to \"substring\" or \"both\" first");
    }
    let store = connect_store(&config).await?;
    let (mut after, mut total, mut batches) = (i64::MIN, 0usize, 0u64);
    loop {
        let (written, last) = store.search_backfill_batch(after, 2000).await?;
        total += written;
        batches += 1;
        match last {
            Some(so) => after = so,
            None => break,
        }
        if batches % 25 == 0 {
            println!("{total} rows written, at stream position {after}");
        }
    }
    println!("done: {total} rows written");
    Ok(())
}

/// What the deprecated unauthenticated media endpoints serve (`[media]
/// legacy_unauthenticated`). Frozen or off without `legacy_frozen_since`, the freeze time is
/// the one recorded in the database, or else now, which is recorded and kept: the freeze
/// begins at the first start that does not leave the endpoints open, and every link to media
/// stored before it keeps working. Says once, at the start, what the endpoints serve.
async fn legacy_media(config: &Config, store: &dyn MediaStore) -> anyhow::Result<LegacyMedia> {
    use crate::config::LegacyUnauthenticated as Mode;
    let configured = config.media.legacy_frozen_since_ms()?;
    let mode = config.media.legacy_unauthenticated;
    if mode == Mode::Open {
        tracing::info!(
            "unauthenticated media endpoints open: they fetch and serve any media, for anyone"
        );
        return Ok(LegacyMedia::Open);
    }
    let since = match configured {
        Some(ms) => ms,
        None => store
            .legacy_media_frozen_since(asaroton_store::now_ts())
            .await
            .context("recording when unauthenticated media was frozen")?,
    };
    if mode == Mode::Off {
        tracing::info!("unauthenticated media endpoints off");
        return Ok(LegacyMedia::Off);
    }
    let since_text = crate::config::utc_text(since);
    tracing::info!(
        since = %since_text,
        "unauthenticated media endpoints frozen: they serve only media stored here before this"
    );
    Ok(LegacyMedia::FrozenSince(since))
}

pub(super) fn service_config(
    config: &Config,
    legacy_media: LegacyMedia,
) -> anyhow::Result<asaroton_service::Config> {
    let public_base_url = config.public_base_url();
    if let Some(policy) = &config.account_validity {
        anyhow::ensure!(
            policy.valid(),
            "account_validity requires positive durations and a renewal window shorter than the period"
        );
        anyhow::ensure!(
            policy.renew_before_ms.is_none() || config.email.enabled,
            "account_validity.renew_before_ms requires configured email delivery"
        );
    }
    let mut trusted = config.federation.trusted_key_servers.clone();
    // Never implicitly ask a public notary about a private federation.
    if let Some(allowed) = &config.federation.allowed_servers {
        trusted.retain(|name| allowed.contains(name));
    } else if trusted.is_empty()
        && let Ok(m) = ruma::OwnedServerName::try_from("matrix.org")
    {
        trusted.push(m);
    }
    Ok(asaroton_service::Config {
        server_name: config.server_name.clone(),
        default_room_version: config.rooms.default_version.clone(),
        registration_enabled: config.registration.enabled,
        oauth_admin_clients: if config.oauth.enabled {
            config.oauth.admin_clients.clone()
        } else {
            Vec::new()
        },
        // An empty key would make every HMAC something anyone can compute: anyone could
        // register admins (tracker #153). It switches the shared-secret registration off.
        registration_shared_secret: config
            .registration
            .shared_secret
            .clone()
            .filter(|secret| {
                let usable = !secret.trim().is_empty();
                if !usable {
                    tracing::error!(
                        "registration.shared_secret is empty: registration with the shared secret is off"
                    );
                }
                usable
            }),
        registration_requires_token: config.registration.require_token,
        registration_requires_email: config.registration.require_email,
        registration_terms: config.registration.terms.clone(),
        account_validity: config.account_validity.clone(),
        minimum_password_length: config.registration.minimum_password_length,
        allow_guests: config.registration.allow_guests,
        federation_disabled: config.federation.is_disabled(),
        allowed_servers: config.federation.allowed_servers.clone(),
        federation_whitelist_endpoint_enabled: config.federation.whitelist_endpoint_enabled,
        share_device_names: config.federation.share_device_names,
        trusted_key_servers: trusted,
        rate_limits: {
            let rl = &config.rate_limiting;
            let rate = |r: &crate::config::RateConfig| asaroton_service::config::Rate {
                per_second: r.per_second,
                burst: r.burst,
            };
            asaroton_service::config::RateLimits {
                enabled: rl.enabled,
                trust_x_forwarded_for: rl.trust_x_forwarded_for,
                logins: rate(&rl.logins),
                registrations: rate(&rl.registrations),
                messages: rate(&rl.messages),
                joins: rate(&rl.joins),
                invites: rate(&rl.invites),
                previews: rate(&rl.previews),
                calls: rate(&rl.calls),
                calls_per_origin: rate(&rl.calls_per_origin),
                directory: rate(&rl.directory),
            }
        },
        admins: config
            .admins
            .iter()
            .map(|a| {
                ruma::OwnedUserId::try_from(a.as_str())
                    .map_err(|e| anyhow::anyhow!("invalid admin user ID {a}: {e}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?,
        public_base_url: public_base_url.clone(),
        well_known_server: config.federation.well_known_server.clone(),
        search: asaroton_service::config::SearchSettings {
            mode: match config.search.mode {
                crate::config::SearchMode::Word => asaroton_store::SearchMode::Word,
                crate::config::SearchMode::Substring => asaroton_store::SearchMode::Substring,
                crate::config::SearchMode::Both => asaroton_store::SearchMode::Both,
            },
            min_length: config.search.substring_min_length,
        },
        rtc: config
            .rtc
            .livekit
            .as_ref()
            .map(|lk| asaroton_service::config::LivekitSettings {
                url: lk.url.as_ref().map_or_else(
                    || asaroton_service::rtc::signal::signal_url(&public_base_url),
                    |u| u.trim_end_matches('/').to_owned(),
                ),
                api_url: lk.api_url(),
                api_key: lk.api_key.clone(),
                // An empty secret would let anyone make tokens for the SFU (tracker #153). A
                // random one for this run keeps the embedded SFU working; an SFU of its own
                // needs the real one.
                api_secret: if lk.api_secret.trim().is_empty() {
                    tracing::error!(
                        "rtc.livekit.api_secret is empty: using a random secret for this run"
                    );
                    random_secret()
                } else {
                    lk.api_secret.clone()
                },
                remote_can_publish: lk.remote_can_publish.clone(),
                advertised_turn_port: lk.advertised_turn_port(),
            }),
        software_version: env!("CARGO_PKG_VERSION").to_owned(),
        media_dir: config.data_dir.join("media"),
        badge: config.push.badge,
        url_previews: config.media.url_previews,
        request_log_client_address: config.logging.request_client_address,
        max_upload: config.media.max_upload_mib.saturating_mul(1024 * 1024),
        max_upload_per_day: (config.media.max_upload_per_day_mib > 0)
            .then(|| config.media.max_upload_per_day_mib.saturating_mul(1024 * 1024)),
        remote_media_cache_max_bytes: (config.media.remote_cache_max_mib > 0)
            .then(|| config.media.remote_cache_max_mib.saturating_mul(1024 * 1024)),
        preview_pictures_max_bytes: (config.media.preview_pictures_max_mib > 0)
            .then(|| config.media.preview_pictures_max_mib.saturating_mul(1024 * 1024)),
        legacy_media,
        appservices: load_appservices(config)?,
        server_announcements: config.server_announcements.clone(),
        server_notices: config.server_notices.enabled.then(|| {
            asaroton_service::config::ServerNotices {
                user_localpart: config.server_notices.user_localpart.clone(),
                display_name: config.server_notices.display_name.clone(),
            }
        }),
        mas: mas_settings(config)?,
        email: email_settings(config)?,
    })
}

fn email_settings(
    config: &Config,
) -> anyhow::Result<Option<asaroton_service::config::EmailSettings>> {
    use asaroton_service::config::{EmailSettings, EmailTransport, SmtpTls};
    let e = &config.email;
    if !e.enabled {
        return Ok(None);
    }
    anyhow::ensure!(
        !e.from.trim().is_empty(),
        "email.enabled requires email.from"
    );
    let transport = match e.transport.as_str() {
        "smtp" => {
            let tls = match e.smtp_tls.as_str() {
                "none" => SmtpTls::None,
                "starttls" => SmtpTls::StartTls,
                "tls" => SmtpTls::Tls,
                other => {
                    anyhow::bail!("email.smtp_tls must be none, starttls or tls, not {other:?}")
                }
            };
            let password = e
                .smtp_password_file
                .as_ref()
                .map(|path| {
                    std::fs::read_to_string(path)
                        .map(|s| s.trim().to_owned())
                        .map_err(|err| {
                            anyhow::anyhow!(
                                "reading email.smtp_password_file {}: {err}",
                                path.display()
                            )
                        })
                })
                .transpose()?;
            EmailTransport::Smtp {
                host: e.smtp_host.clone(),
                port: e.smtp_port,
                tls,
                username: e.smtp_username.clone(),
                password,
            }
        }
        "directory" => EmailTransport::Directory(e.directory.clone().ok_or_else(|| {
            anyhow::anyhow!("email.transport = \"directory\" requires email.directory")
        })?),
        other => anyhow::bail!("email.transport must be smtp or directory, not {other:?}"),
    };
    Ok(Some(EmailSettings {
        from: e.from.clone(),
        transport,
    }))
}

fn mas_settings(config: &Config) -> anyhow::Result<Option<asaroton_service::config::MasSettings>> {
    if !config.mas.enabled {
        return Ok(None);
    }
    let secret = match (&config.mas.secret, &config.mas.secret_file) {
        (Some(s), None) => s.clone(),
        (None, Some(path)) => std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("reading mas.secret_file {}: {e}", path.display()))?
            .trim()
            .to_owned(),
        (Some(_), Some(_)) => anyhow::bail!("set either mas.secret or mas.secret_file, not both"),
        (None, None) => anyhow::bail!("mas.enabled requires mas.secret or mas.secret_file"),
    };
    if secret.is_empty() {
        anyhow::bail!("the MAS shared secret is empty");
    }
    Ok(Some(asaroton_service::config::MasSettings {
        endpoint: config.mas.endpoint.clone(),
        secret,
    }))
}

fn federation_config(config: &Config) -> FederationConfig {
    let mut extra = Vec::new();
    for path in &config.federation.extra_ca_certs {
        match std::fs::read(path) {
            Ok(pem) => extra.push(pem),
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "could not read extra CA certificate");
            }
        }
    }
    FederationConfig {
        extra_ca_certs_pem: extra,
        insecure_http_servers: config.federation.insecure_http_servers.clone(),
        danger_accept_invalid_certs: config.federation.danger_accept_invalid_certs,
        max_edu_transactions_per_minute: config
            .federation
            .max_edu_transactions_per_minute
            .unwrap_or_default(),
        allowed_internal_ranges: config.federation.allowed_internal_ranges.clone(),
        denied_ranges: config.federation.denied_ranges.clone(),
        unchecked_event_retry_secs: config
            .federation
            .unchecked_event_retry_secs
            .unwrap_or_default(),
        local_failure_retry_secs: config
            .federation
            .local_failure_retry_secs
            .unwrap_or_default(),
    }
}

pub async fn migrate_only(config: Config) -> anyhow::Result<()> {
    #[cfg(feature = "mysql")]
    if config.database_url.starts_with("mysql:") {
        let store = connect_mysql(&config, 1).await?;
        store.close().await;
        tracing::info!("MySQL migrations applied");
        return Ok(());
    }
    #[cfg(feature = "sqlite")]
    if config.database_url.starts_with("sqlite:") {
        let store = asaroton_store::sqlite::SqliteStore::connect(&config.database_url)
            .await
            .context("opening SQLite and applying migrations")?;
        store.close().await;
        tracing::info!("SQLite migrations applied");
        return Ok(());
    }
    connect_store(&config).await?;
    tracing::info!("migrations applied");
    Ok(())
}

pub async fn registration_token(config: Config, valid_for_seconds: i64) -> anyhow::Result<()> {
    let lifetime_ms = valid_for_seconds
        .checked_mul(1000)
        .context("--valid-for-seconds is too large to express in milliseconds")?;
    #[cfg(feature = "mysql")]
    if config.database_url.starts_with("mysql:") {
        let store = connect_mysql(&config, 1).await?;
        let result = issue_registration_token(&store, lifetime_ms).await;
        store.close().await;
        return result;
    }
    #[cfg(feature = "sqlite")]
    if config.database_url.starts_with("sqlite:") {
        let store = asaroton_store::sqlite::SqliteStore::connect(&config.database_url)
            .await
            .context("opening SQLite and applying migrations")?;
        return issue_registration_token(&store, lifetime_ms).await;
    }
    let store = connect_postgres(&config, 1).await?;
    issue_registration_token(&store, lifetime_ms).await
}

async fn issue_registration_token(store: &dyn UserStore, lifetime_ms: i64) -> anyhow::Result<()> {
    use std::io::Write as _;

    let token = asaroton_auth::generate_token("reg");
    let digest = asaroton_service::account::registration_invitation_digest(&token);
    store
        .issue_registration_invitation(&digest, lifetime_ms)
        .await
        .context("storing registration invitation")?;
    writeln!(std::io::stdout().lock(), "{token}").context("writing registration token to stdout")
}

pub async fn show_key(config: Config) -> anyhow::Result<()> {
    #[cfg(feature = "mysql")]
    if config.database_url.starts_with("mysql:") {
        let store = connect_mysql(&config, 1).await?;
        let key = asaroton_service::signing::load_or_create_signing_key(&store).await?;
        store.close().await;
        print_signing_key(&key);
        return Ok(());
    }
    #[cfg(feature = "sqlite")]
    if config.database_url.starts_with("sqlite:") {
        let store = asaroton_store::sqlite::SqliteStore::connect(&config.database_url)
            .await
            .context("opening SQLite and applying migrations")?;
        let key = asaroton_service::signing::load_or_create_signing_key(&store).await?;
        store.close().await;
        print_signing_key(&key);
        return Ok(());
    }

    let store = connect_store(&config).await?;
    // Serves nothing, so the media endpoints' freeze is not recorded here.
    let services = Services::new(service_config(&config, LegacyMedia::Off)?, store).await?;
    print_signing_key(&services.signing_key);
    Ok(())
}

fn print_signing_key(key: &asaroton_core::SigningKey) {
    println!("{} {}", key.key_id(), key.public_key_base64());
}

pub async fn serve(
    config: Config,
    mut from_systemd: Vec<std::net::TcpListener>,
) -> anyhow::Result<()> {
    // Several dependencies enable both rustls backends; pick one explicitly or TLS panics.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    std::fs::create_dir_all(&config.data_dir)
        .with_context(|| format!("creating data dir {}", config.data_dir.display()))?;
    let store = connect_store(&config).await?;
    let legacy_media = legacy_media(&config, store.as_ref()).await?;
    // A database that was put back from a copy would give out numbers again that devices have had
    // for other messages, and what waits for a device up to the number it gives counts as
    // delivered. By the clock every start goes on after all that any earlier run gave out: there
    // is no server with more than one of these messages in each millisecond.
    (store.go_on_to_device_after(asaroton_store::now_ts()).await)
        .context("numbering the messages between devices")?;
    (store.put_to_use().await).context("noting that a server uses the database")?;
    let services = Services::new(service_config(&config, legacy_media)?, store).await?;
    let fan_out_saver = keep_fan_outs(&services, &config.data_dir).await?;
    services.recover_admin_tasks().await?;
    services.prepare_announcements().await?;
    services.prepare_server_notices().await?;
    tracing::info!(server_name = %config.server_name, key = %services.signing_key.key_id(), "asaroton starting");

    // The SFU in the process, when `[rtc.livekit] in_process` asks for it: it takes the room
    // calls, its events come to the homeserver directly, and its routes are served below. It
    // starts before the workers, so that the delegated-leave worker asks it and not an SFU
    // over HTTP. It stops with the server, sending its participants to the next one.
    let (sfu, sfu_router) = match config.rtc.livekit.as_ref().filter(|lk| lk.in_process) {
        Some(_) => {
            let started = crate::sfu::InProcessSfu::start(&config).await?;
            services.rtc.use_in_process(Arc::clone(&started.sfu) as _);
            crate::sfu::forward_events(started.events, Arc::clone(&services));
            (Some(started.sfu), Some(started.router))
        }
        None => (None, None),
    };

    let push_progress_saver = keep_push_progress(&services, &config.data_dir).await;
    let federation = if services.config.federation_disabled {
        // A closed server still wakes its own users and feeds its application services.
        asaroton_federation::start_without_federation(&services, &federation_config(&config))
            .context("starting the push and application service workers")?;
        drop(services.fan_outs.left_behind());
        None
    } else {
        let fed = Federation::new(Arc::clone(&services), federation_config(&config))
            .context("starting federation")?;
        services.set_federation(Arc::new(Hooks(Arc::clone(&fed))));
        Some(fed)
    };
    asaroton_service::renewal::start_worker(Arc::clone(&services));
    asaroton_service::background::start_worker(Arc::clone(&services));
    asaroton_service::delayed_events::start_worker(Arc::clone(&services));
    asaroton_service::departures::start_worker(Arc::clone(&services));
    asaroton_service::profile::start_worker(Arc::clone(&services));
    asaroton_service::media::start_worker(Arc::clone(&services));
    asaroton_service::presence::start_worker(Arc::clone(&services));
    asaroton_service::typing::start_worker(Arc::clone(&services));
    asaroton_service::rtc::delegation::start_worker(Arc::clone(&services));
    asaroton_service::directory::start_warmup(Arc::clone(&services));
    asaroton_service::people::start_worker(Arc::clone(&services));
    asaroton_service::rooms::guests::start_worker(Arc::clone(&services));
    asaroton_service::rooms::gone::start_worker(Arc::clone(&services));
    if federation.is_some() {
        reannounce_signed_devices_once(Arc::clone(&services), &config.data_dir);
    }
    remove_keys_without_device(Arc::clone(&services));
    if services.config.email.is_some() {
        count_shared_addresses(Arc::clone(&services));
    }
    restore_snapshots(&services, &config.data_dir).await;
    if config.retention.enabled {
        asaroton_service::admin::start_retention(
            Arc::clone(&services),
            std::time::Duration::from_secs(config.retention.interval_secs.max(60)),
            asaroton_service::admin::RetentionPolicy {
                default_max_lifetime_ms: config.retention.default_max_lifetime_ms,
                allowed_lifetime_min_ms: Some(config.retention.allowed_lifetime_min_ms)
                    .filter(|m| *m > 0),
                allowed_lifetime_max_ms: config.retention.allowed_lifetime_max_ms,
            },
        );
    }
    // Configured admins get the flag (they must have registered already).
    for admin in &services.config.admins {
        match services.store.get_user(admin).await? {
            Some(u) if !u.is_admin => match services.set_admin(admin, true).await {
                Err(error) if error.is_refusal() => {
                    tracing::warn!(user = %admin, %error, "this account cannot be a configured admin");
                }
                done => done?,
            },
            Some(_) => {}
            None => tracing::warn!(user = %admin, "configured admin does not exist yet"),
        }
    }
    // Sign-in through OAuth 2.0 (`[oauth]`): the authorization server in this process, on the
    // client listener under `oauth.path`. Its pages are nested after the API's layers, so that
    // they keep their own CORS headers and rate limits (the pages get no CORS at all); its QR
    // rendezvous sits among the client API's routes, under their layers.
    let oauth = crate::oauth::start(&services, &config).await?;
    let app = Arc::new(App {
        limiter: asaroton_api::ratelimit::Limiter::default(),
        services: Arc::clone(&services),
        federation,
        sfu_router,
        oauth_client_router: oauth.as_ref().map(lithostroton::Embedded::client_router),
    });
    let app = match &oauth {
        Some(embedded) => {
            let path = crate::oauth::oauth_path(&config)?;
            tracing::info!(path, "OAuth 2.0 sign-in served here");
            asaroton_api::build_router_with_oauth(app, path, embedded.router())
        }
        None => asaroton_api::build_router(app),
    };

    // One certificate from the ACME certificate authority for every listener with
    // `acme = true`.
    let acme = if config.acme_listeners() > 0 {
        Some(crate::tls::start_acme(&config).context("starting ACME")?)
    } else {
        if config.acme.is_some() {
            tracing::warn!(
                "an [acme] section, but no listener that runs has acme = true; not used"
            );
        }
        None
    };
    if config.listeners.metrics.is_some() {
        tracing::warn!("[listeners.metrics] does nothing: there is no such listener");
    }
    if config.counts_all_as_one() {
        tracing::warn!(
            "listeners.client is for this host only, as behind a proxy, and \
             rate_limiting.trust_x_forwarded_for is off: all clients count as one address; see \
             \"Behind a reverse proxy\" in docs/deployment.md"
        );
    }
    let mut tasks = tokio::task::JoinSet::new();
    let handle = axum_server::Handle::new();
    if config.listeners.client.enabled {
        let socket = take_socket(&mut from_systemd, config.listeners.client.bind);
        tasks.spawn(listen(
            config.listeners.client.clone(),
            socket,
            app.clone(),
            "client",
            handle.clone(),
            acme.clone(),
        ));
    }
    if config.listeners.federation.enabled && !config.federation.is_disabled() {
        let socket = take_socket(&mut from_systemd, config.listeners.federation.bind);
        tasks.spawn(listen(
            config.listeners.federation.clone(),
            socket,
            app,
            "federation",
            handle.clone(),
            acme,
        ));
    }
    if let Some((redirect, base)) = config.http_redirect()? {
        let socket = take_socket(&mut from_systemd, redirect.bind);
        let app =
            axum::Router::new().fallback_service(axum::routing::get(move |uri: http::Uri| {
                let path = uri
                    .path_and_query()
                    .filter(|p| p.path().starts_with('/'))
                    .map_or("/", |p| p.as_str());
                let response = axum::response::Redirect::permanent(&format!("{base}{path}"));
                async move { response }
            }));
        tasks.spawn(listen(
            redirect.clone(),
            socket,
            app,
            "http_redirect",
            handle.clone(),
            None,
        ));
    }
    for socket in &from_systemd {
        tracing::warn!(address = ?socket.local_addr().ok(), "a socket from systemd matches no listener's `bind` in the config; not used");
    }

    tokio::select! {
        signal = told_to_stop() => tracing::info!(signal, "told to stop"),
        res = tasks.join_next() => {
            if let Some(res) = res {
                res.context("listener task panicked")??;
            }
            return Ok(());
        }
    }
    stop(&services, &handle, tasks, STOP_WITHIN, sfu.as_deref()).await;
    let _ = tokio::join!(push_progress_saver, fan_out_saver);
    save_snapshots(&services, &config.data_dir);
    if let Some(embedded) = oauth {
        embedded.shutdown().await;
    }
    Ok(())
}

/// How long a stopping server gives the requests it is working on. A write takes
/// milliseconds, so this is ample for what it is there for. What takes longer is waiting for
/// another server (a key query, a join), and such a request, or a download, would otherwise
/// keep every restart waiting: for as long as this lasts the server answers nobody. systemd
/// kills a unit that has not ended after `TimeoutStopSec` (a minute and a half by default);
/// this has to stay below that.
const STOP_WITHIN: std::time::Duration = std::time::Duration::from_secs(5);

/// How long of that the pushes get that are still to be made when the requests are done. A
/// gateway answers in well under a second; what is left goes to the next process, so it is not
/// worth keeping the server away for longer.
const PUSHES_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

/// Returns when the process is asked to end: SIGTERM, which is what `systemctl stop` sends,
/// or SIGINT (Ctrl-C).
async fn told_to_stop() -> &'static str {
    let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(term) => term,
        Err(e) => {
            tracing::warn!(error = %e, "cannot listen for SIGTERM; only Ctrl-C stops the server in an orderly way");
            let _ = tokio::signal::ctrl_c().await;
            return "SIGINT";
        }
    };
    tokio::select! {
        _ = term.recv() => "SIGTERM",
        _ = tokio::signal::ctrl_c() => "SIGINT",
    }
}

/// The orderly way out (see `asaroton_service::closing`): no new connections, the requests
/// that wait for news are answered at once, and those that are being worked on get `within`
/// to finish. A request that writes is waited for even when its client is gone. An SFU in the
/// process sends its participants to reconnect at the same time; they come back to the next
/// server. Then the pushes that are still to be made get what is left of the time.
async fn stop(
    services: &Services,
    handle: &axum_server::Handle<std::net::SocketAddr>,
    mut listeners: tokio::task::JoinSet<anyhow::Result<()>>,
    within: std::time::Duration,
    sfu: Option<&crate::sfu::InProcessSfu>,
) {
    let started = std::time::Instant::now();
    services.closing.begin();
    let sfu_stopped = async {
        if let Some(sfu) = sfu {
            sfu.shutdown_for_restart(within).await;
        }
    };
    // The listeners close what is idle, let each connection finish the request it is in, and
    // cut off what is left when the time is up.
    handle.graceful_shutdown(Some(within));
    let finished = async {
        while listeners.join_next().await.is_some() {}
        services.closing.writes_done().await;
    };
    // A little longer than the listeners get, so that a write whose connection was cut off
    // at the limit is not reported while it is still counted.
    let limit = within + std::time::Duration::from_secs(1);
    let (finished, ()) = tokio::join!(tokio::time::timeout(limit, finished), sfu_stopped);
    if finished.is_ok() {
        tracing::info!(
            millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "stopped: every request was finished"
        );
    } else {
        tracing::warn!(
            writes = services.closing.writes(),
            connections = handle.connection_count(),
            "stopping with requests unfinished: they did not end within the time limit"
        );
    }
    let pushes = &services.push_progress;
    let left = limit.saturating_sub(started.elapsed()).min(PUSHES_WITHIN);
    let _ = tokio::time::timeout(left, pushes.run_dry()).await;
    if pushes.waiting() > 0 {
        tracing::info!(
            waiting = pushes.waiting(),
            "pushes are left for the next start: their gateways did not take them in time"
        );
    }
}

/// Where a stopping server leaves its sliding sync connections for the next one.
const SLIDING_SYNC_FILE: &str = "sliding-sync-connections.json";
/// Where a stopping server leaves its presence for the next one.
const PRESENCE_FILE: &str = "presence.json";
/// Where the server keeps how far the push worker is, also while it runs.
const PUSH_FILE: &str = "push-progress.json";
/// Where the server keeps up to where its events are queued for the other servers, also while it
/// runs.
const FAN_OUT_FILE: &str = "fan-out-progress.json";
/// How long a change of those two is not on disk at most. The pushes made in the last second
/// before a crash are made again, and the events of that second go out again.
const SAVED_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// Saves what lives only in memory but should outlast a restart, when the server stops and
/// after the last answers went out: the sliding sync connections (their clients carry on
/// instead of starting over with `M_UNKNOWN_POS` after every deploy), presence (status
/// messages, other servers' presence, held-back pushes), the notifications that push gateways
/// did not take yet, and the events that are not queued for the other servers. The next process
/// takes them back.
fn save_snapshots(services: &Services, data_dir: &std::path::Path) {
    save_snapshot(
        data_dir,
        SLIDING_SYNC_FILE,
        &services.sliding_sync.snapshot(),
        "the sliding sync connections",
    );
    save_snapshot(
        data_dir,
        PRESENCE_FILE,
        &services.presence.snapshot(),
        "presence",
    );
    save_snapshot(
        data_dir,
        PUSH_FILE,
        &services.push_progress.snapshot(),
        "how far the pushes are",
    );
    save_snapshot(
        data_dir,
        FAN_OUT_FILE,
        &services.fan_outs.snapshot(),
        "up to where events are queued for other servers",
    );
}

/// Takes back how far the push worker of the previous process was, before the worker of this one
/// starts, and from then on keeps the file up to date: a server that ends without a stop leaves
/// it as well. The task ends when the server is told to stop, for the last word is then
/// [`save_snapshots`]'s. The file stays where it is: what it says is only overtaken by more.
async fn keep_push_progress(
    services: &Arc<Services>,
    data_dir: &std::path::Path,
) -> tokio::task::JoinHandle<()> {
    let path = data_dir.join(PUSH_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => {
            let taken = match services.store.stream_positions().await {
                Ok(now) => services.push_progress.restore(&bytes, now.events),
                Err(e) => Err(e.to_string()),
            };
            if let Err(e) = taken {
                tracing::warn!(error = %e, "not going on with the pushes of the previous process");
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(error = %e, "could not read how far the pushes were"),
    }
    let changes = services.push_progress.changes();
    keep_saving(services, data_dir, PUSH_FILE, changes, |services| {
        services.push_progress.snapshot()
    })
}

/// The same for up to where this server's events are queued for the other servers. It is written
/// once before anything is stored: without the file the next process would owe nothing.
async fn keep_fan_outs(
    services: &Arc<Services>,
    data_dir: &std::path::Path,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let saved = match std::fs::read(data_dir.join(FAN_OUT_FILE)) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            tracing::warn!(error = %e, "could not read which events were queued for other servers");
            None
        }
    };
    let now = services.store.stream_positions().await?.events;
    if let Err(e) = services.fan_outs.start(saved.as_deref(), now) {
        tracing::warn!(error = %e, "not looking for events that the previous process did not queue for other servers");
    }
    let changes = services.fan_outs.changes();
    if let Err(e) = write_whole(data_dir, FAN_OUT_FILE, &services.fan_outs.snapshot(), true) {
        tracing::warn!(error = %e, "could not save up to where events are queued for other servers");
    }
    Ok(keep_saving(
        services,
        data_dir,
        FAN_OUT_FILE,
        changes,
        |services| services.fan_outs.snapshot(),
    ))
}

/// Writes the snapshot to the file, once a second at most, every time it has changed.
fn keep_saving(
    services: &Arc<Services>,
    data_dir: &std::path::Path,
    name: &'static str,
    changes: tokio::sync::watch::Receiver<()>,
    snapshot: fn(&Services) -> Vec<u8>,
) -> tokio::task::JoinHandle<()> {
    let with = (Arc::clone(services), data_dir.to_owned(), changes);
    keep_going(
        name,
        with,
        move |(services, data_dir, mut changes)| async move {
            let mut failing = false;
            loop {
                tokio::select! {
                    changed = changes.changed() => if changed.is_err() { return },
                    () = services.closing.begun() => return,
                }
                let (bytes, dir) = (snapshot(&services), data_dir.clone());
                // Not forced to the disk: a crash of the server leaves the file as it is.
                let written =
                    tokio::task::spawn_blocking(move || write_whole(&dir, name, &bytes, false));
                let error = match written.await {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e.to_string()),
                    Err(e) => Some(e.to_string()),
                };
                if let Some(error) = &error
                    && !failing
                {
                    tracing::warn!(%error, file = name, "could not save how far the work is; a crash would leave some of it undone");
                }
                failing = error.is_some();
                tokio::select! {
                    () = tokio::time::sleep(SAVED_EVERY) => {}
                    () = services.closing.begun() => return,
                }
            }
        },
    )
}

/// Writes `bytes` to `data_dir/name`: to a temporary file first, renamed once it is written (and
/// with `sync` on disk), and readable by the server's user only (it names users, rooms and
/// events).
fn write_whole(
    data_dir: &std::path::Path,
    name: &str,
    bytes: &[u8],
    sync: bool,
) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let tmp = data_dir.join(format!("{name}.tmp"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(bytes)?;
    if sync {
        file.sync_all()?;
    }
    std::fs::rename(&tmp, data_dir.join(name))
}

/// Writes a snapshot for the next process (see [`write_whole`]).
fn save_snapshot(data_dir: &std::path::Path, name: &str, bytes: &[u8], what: &str) {
    match write_whole(data_dir, name, bytes, true) {
        Ok(()) => tracing::info!(bytes = bytes.len(), "saved {what} for the next start"),
        Err(e) => tracing::warn!(error = %e, "could not save {what}; the next start goes without"),
    }
}

/// Takes back what the previous process saved when it stopped (see [`save_snapshots`]).
/// Without the files (a first start, a crash) the server starts without, as before.
async fn restore_snapshots(services: &Services, data_dir: &std::path::Path) {
    if let Some(bytes) = take_snapshot(data_dir, SLIDING_SYNC_FILE, "the sliding sync connections")
    {
        match services.restore_sliding_sync(&bytes).await {
            Ok(taken) => tracing::info!(
                connections = taken,
                "took back the sliding sync connections of the previous process"
            ),
            Err(e) => {
                tracing::warn!(error = %e, "not taking back the saved sliding sync connections; their clients start over");
            }
        }
    }
    if let Some(bytes) = take_snapshot(data_dir, PRESENCE_FILE, "presence") {
        match services.presence.restore(&bytes) {
            Ok(taken) => tracing::info!(
                users = taken,
                "took back the presence of the previous process"
            ),
            Err(e) => tracing::warn!(error = %e, "not taking back the saved presence"),
        }
    }
}

/// Reads `data_dir/name` and removes it at once, so that a server that later crashes does
/// not take back what was overtaken in the meantime. `None` when there is none, or it cannot
/// be removed.
fn take_snapshot(data_dir: &std::path::Path, name: &str, what: &str) -> Option<Vec<u8>> {
    let path = data_dir.join(name);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            tracing::warn!(error = %e, "could not read the saved {what}");
            return None;
        }
    };
    if let Err(e) = std::fs::remove_file(&path) {
        tracing::warn!(error = %e, "could not remove the saved {what}; not taking it back");
        return None;
    }
    Some(bytes)
}

/// Says how many email addresses are on more than one account, for the administrator to settle.
fn count_shared_addresses(services: Arc<Services>) {
    tokio::spawn(async move {
        match services.store.emails_on_several_accounts().await {
            Ok(0) => {}
            Ok(addresses) => tracing::info!(
                addresses,
                "email addresses are on more than one account, on each in another case; \"Email \
                 addresses on accounts\" in docs/deployment.md says how to see them"
            ),
            Err(e) => tracing::warn!(error = %e, "could not count the email addresses"),
        }
    });
}

/// Removes the keys of devices that are not there any more, in the background.
fn remove_keys_without_device(services: Arc<Services>) {
    tokio::spawn(async move {
        match services.remove_keys_without_device().await {
            Ok(0) => {}
            Ok(devices) => {
                tracing::info!(devices, "removed the keys of devices that had been deleted");
            }
            Err(e) => {
                tracing::warn!(error = %e, "removing the keys of deleted devices failed; it is tried again at the next start");
            }
        }
    });
}

/// Until build 8a6d4c34632d, device keys went to other servers without the signatures their
/// owners made on them (cross-signing), and servers that cache device lists, Synapse among
/// them, kept them so: to their users a verified device looked unverified (issue #43). This
/// sends those devices once more. A file in the data directory notes that it was done.
fn reannounce_signed_devices_once(services: Arc<Services>, data_dir: &std::path::Path) {
    let marker = data_dir.join("done-reannounce-signed-devices");
    if marker.exists() {
        return;
    }
    tokio::spawn(async move {
        match services.reannounce_owner_signed_devices().await {
            Ok(devices) => {
                tracing::info!(
                    devices,
                    "sent the devices that carry their owner's signature to other servers again (once)"
                );
                if let Err(e) = std::fs::write(&marker, format!("{devices}\n")) {
                    tracing::warn!(error = %e, file = %marker.display(), "could not note that the devices were sent; they go again at the next start");
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "sending signed devices again failed; it is tried again at the next start");
            }
        }
    });
}

/// The listening sockets systemd handed over: those the previous process of the service left
/// in systemd's file descriptor store (see [`keep_in_systemd`]), or those of a socket unit.
/// systemd keeps them open while the service restarts, so a request made in between waits a
/// few seconds in the queue instead of being refused (a 502 from the proxy in front). None
/// without either. Call before any other thread runs: it removes `LISTEN_FDS` and
/// `LISTEN_PID` from the environment.
pub fn sockets_from_systemd() -> Vec<std::net::TcpListener> {
    let mut fds = listenfd::ListenFd::from_env();
    (0..fds.len())
        .filter_map(|i| match fds.take_tcp_listener(i) {
            Ok(socket) => socket,
            Err(e) => {
                tracing::warn!(error = %e, index = i, "a socket from systemd is not a TCP listener; not used");
                None
            }
        })
        .collect()
}

/// The socket from systemd listening at `bind`, if there is one. A listener without one binds
/// its address itself, as without socket activation (and fails, loudly, if systemd holds that
/// address on a socket that does not match, such as `[::]` for `0.0.0.0`).
fn take_socket(
    sockets: &mut Vec<std::net::TcpListener>,
    bind: std::net::SocketAddr,
) -> Option<std::net::TcpListener> {
    let i = sockets
        .iter()
        .position(|s| s.local_addr().is_ok_and(|a| a == bind))?;
    Some(sockets.swap_remove(i))
}

/// Binds `addr` as axum-server would (address reuse, a queue of 1024), but as a socket of
/// our own, so that systemd can be given a copy.
fn bind(addr: std::net::SocketAddr) -> std::io::Result<std::net::TcpListener> {
    let socket = if addr.is_ipv4() {
        tokio::net::TcpSocket::new_v4()?
    } else {
        tokio::net::TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(addr)?;
    socket.listen(1024)?.into_std()
}

/// Hands a copy of a listening socket to systemd to keep while the service restarts, when the
/// unit allows it (`NotifyAccess=main`, `FileDescriptorStoreMax=`, and
/// `FileDescriptorStorePreserve=restart` so that a restart keeps it while a stop lets it go).
/// The next process gets it back through [`sockets_from_systemd`]. Without a notify socket
/// (not under systemd, or a unit without these) this does nothing.
fn keep_in_systemd(socket: &std::net::TcpListener, name: &str) {
    use std::os::fd::AsFd as _;
    if std::env::var_os("NOTIFY_SOCKET").is_none() {
        return;
    }
    let state = [
        sd_notify::NotifyState::FdStore,
        sd_notify::NotifyState::FdName(name),
    ];
    match sd_notify::notify_with_fds(&state, &[socket.as_fd()]) {
        Ok(()) => {
            tracing::info!(%name, "gave systemd the listening socket to keep across restarts");
        }
        Err(e) => {
            tracing::warn!(%name, error = %e, "could not give systemd the listening socket; a restart refuses requests for a few seconds");
        }
    }
}

/// Serves `app` on one listener until `handle` stops it: on the socket systemd handed over, or
/// on one bound here; over plain HTTP, or TLS with certificate files (loaded again when they
/// change) or with the certificate from the ACME certificate authority (`acme`).
async fn listen(
    listener: crate::config::Listener,
    socket: Option<std::net::TcpListener>,
    app: axum::Router,
    name: &'static str,
    handle: axum_server::Handle<std::net::SocketAddr>,
    acme: Option<crate::tls::AcmeAcceptor>,
) -> anyhow::Result<()> {
    let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    let how = if socket.is_some() {
        "socket from systemd"
    } else {
        "bound here"
    };
    let socket = match socket {
        Some(socket) => socket,
        None => {
            let socket = bind(listener.bind)
                .with_context(|| format!("listening at {} ({name})", listener.bind))?;
            keep_in_systemd(&socket, name);
            socket
        }
    };
    // Cover protocol detection on a new connection and HTTP/1 headers on reused connections.
    // Once headers arrive, uploads, long polls and upgraded connections can take their time.
    let header_timeout = std::time::Duration::from_secs(30);
    let mut server = axum_server::from_tcp(socket)?
        .handle(handle)
        .first_request_timeout(header_timeout);
    server
        .http_builder()
        .http1()
        .header_read_timeout(header_timeout);
    match listener
        .tls()
        .with_context(|| format!("listeners.{name}"))?
    {
        crate::config::ListenerTls::Files { cert, key } => {
            // Taken before the files are read: a change in between is loaded at the next look.
            let stamps = crate::tls::FileStamps::of(cert, key);
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
                .await
                .with_context(|| {
                    format!(
                        "loading TLS cert {} / key {}",
                        cert.display(),
                        key.display()
                    )
                })?;
            let _watch = (listener.tls_check_secs > 0).then(|| {
                crate::tls::reload_when_changed(
                    tls.clone(),
                    cert.to_owned(),
                    key.to_owned(),
                    stamps,
                    std::time::Duration::from_secs(listener.tls_check_secs),
                    name,
                )
            });
            tracing::info!(%name, bind = %listener.bind, how, "listening (https)");
            server
                .acceptor(axum_server::tls_rustls::RustlsAcceptor::new(tls))
                .serve(app)
                .await?;
        }
        crate::config::ListenerTls::Acme => {
            let acme = acme.context("ACME was not started for a listener with acme = true")?;
            tracing::info!(%name, bind = %listener.bind, how, "listening (https, certificate from ACME)");
            server.acceptor(acme).serve(app).await?;
        }
        crate::config::ListenerTls::None => {
            tracing::info!(%name, bind = %listener.bind, how, "listening (http)");
            server.serve(app).await?;
        }
    }
    Ok(())
}

/// Read every appservice registration named in the config. An appservice that is left out is not
/// noticed until its bridge stops working, so what cannot be read stops the start; only a
/// directory that is not there (yet) counts as empty, with a warning.
pub(crate) fn load_appservices(
    config: &Config,
) -> anyhow::Result<Vec<asaroton_service::appservice::Registration>> {
    let mut files: Vec<std::path::PathBuf> = config.appservices.registration_files.clone();
    if let Some(dir) = &config.appservices.registration_dir {
        let found = std::fs::read_dir(dir).and_then(|entries| {
            entries
                .map(|e| e.map(|e| e.path()))
                .collect::<std::io::Result<Vec<_>>>()
        });
        match found {
            Ok(mut found) => {
                found.retain(|p| {
                    p.extension()
                        .and_then(|e| e.to_str())
                        .is_some_and(|e| e == "yaml" || e == "yml")
                });
                found.sort();
                files.extend(found);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::warn!(dir = %dir.display(), "appservices.registration_dir is not there: no registrations are read from it");
            }
            Err(e) => {
                anyhow::bail!(
                    "reading appservices.registration_dir {}: {e}",
                    dir.display()
                )
            }
        }
    }
    let mut out = Vec::new();
    let mut texts = std::collections::HashSet::new();
    for f in files {
        let text = std::fs::read_to_string(&f)
            .map_err(|e| anyhow::anyhow!("reading appservice registration {}: {e}", f.display()))?;
        // Named in the list and also in the directory, or a copy next to it.
        if !texts.insert(text.clone()) {
            tracing::info!(file = %f.display(), "this appservice registration was read already");
            continue;
        }
        let reg = parse_registration(&text)
            .map_err(|e| anyhow::anyhow!("parsing appservice registration {}: {e}", f.display()))?;
        tracing::info!(id = %reg.id, file = %f.display(), "loaded appservice registration");
        out.push(reg);
    }
    Ok(out)
}

/// Reads a registration file as bridges write them.
fn parse_registration(text: &str) -> anyhow::Result<asaroton_service::appservice::Registration> {
    Ok(serde_saphyr::from_str(text)?)
}

/// 32 random alphanumeric characters, from the thread's cryptographic generator.
fn random_secret() -> String {
    use rand::{Rng, distr::Alphanumeric};
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(32)
        .map(char::from)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_start_waits_half_a_minute_for_the_database() {
        let away = |kind| asaroton_store::Error::from(sqlx::Error::Io(kind));
        let no_socket = || away(std::io::ErrorKind::NotFound.into());
        let begun = tokio::time::Instant::now();
        let there_after = async |seconds| {
            when_there(async || match begun.elapsed().as_secs() {
                now if now < seconds => Err(no_socket()),
                now => Ok(now),
            })
            .await
        };
        assert_eq!(there_after(20).await.unwrap(), 20);
        assert!(there_after(20 + 31).await.is_err());
        assert!((50..52).contains(&begun.elapsed().as_secs()));

        // What the database answers does not change by asking again.
        let begun = tokio::time::Instant::now();
        let wrong = when_there(async || {
            Err::<(), _>(asaroton_store::Error::Refused("a wrong setting".into()))
        });
        assert!(wrong.await.is_err() && begun.elapsed().is_zero());
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn media_startup_reuses_the_stored_sqlite_cutoff() -> anyhow::Result<()> {
        use asaroton_store::sqlite::SqliteStore;

        let dir = tempfile::tempdir()?;
        let url = format!("sqlite://{}", dir.path().join("media.db").display());
        let mut config: Config = toml::from_str(&format!(
            "server_name = \"example.test\"\ndatabase_url = \"{url}\""
        ))?;
        let db = SqliteStore::connect(&url).await?;
        config.media.legacy_unauthenticated = crate::config::LegacyUnauthenticated::Open;
        assert_eq!(legacy_media(&config, &db).await?, LegacyMedia::Open);
        assert_eq!(db.legacy_media_frozen_since(1234).await?, 1234);
        db.close().await;

        let db = SqliteStore::connect(&url).await?;
        config.media.legacy_unauthenticated = crate::config::LegacyUnauthenticated::Frozen;
        assert_eq!(
            legacy_media(&config, &db).await?,
            LegacyMedia::FrozenSince(1234)
        );
        Ok(())
    }

    #[test]
    fn sfu_debug_components_cover_their_sub_components() {
        let listed = vec!["pion.turn".to_owned(), "transport".to_owned()];
        assert!(sfu_component_listed(&listed, "transport"));
        assert!(sfu_component_listed(&listed, "transport.pion"));
        assert!(sfu_component_listed(&listed, "pion.turn"));
        assert!(!sfu_component_listed(&listed, "pion"));
        assert!(!sfu_component_listed(&listed, "transporter"));
        assert!(!sfu_component_listed(&listed, "sfu.downtrack"));
        assert!(!sfu_component_listed(&[], "transport"));
    }

    #[test]
    fn a_registration_file_as_a_bridge_writes_it_is_read() {
        // The shape mautrix bridges generate: comments, quoted regexes, booleans, a key the
        // server does not know (the unstable name of `receive_ephemeral`).
        let text = r#"# Generated by mautrix-telegram
id: telegram
url: http://localhost:29317
as_token: 'a1b2c3d4e5f6'
hs_token: "f6e5d4c3b2a1"
sender_localpart: telegrambot
rate_limited: false
namespaces:
    users:
    - exclusive: true
      regex: '^@telegram_.*:example\.org$'
    - exclusive: true
      regex: '^@telegrambot:example\.org$'
    aliases:
    - exclusive: true
      regex: '^#telegram_.*:example\.org$'
    rooms: []
de.sorunome.msc2409.push_ephemeral: true
receive_ephemeral: true
protocols:
- telegram
"#;
        let reg = parse_registration(text).expect("the file is read");
        assert_eq!(reg.id, "telegram");
        assert_eq!(reg.url.as_deref(), Some("http://localhost:29317"));
        assert_eq!(
            (reg.as_token.as_str(), reg.hs_token.as_str()),
            ("a1b2c3d4e5f6", "f6e5d4c3b2a1")
        );
        assert_eq!(reg.sender_localpart, "telegrambot");
        assert_eq!(reg.rate_limited, Some(false));
        assert_eq!(reg.receive_ephemeral, Some(true));
        assert_eq!(reg.protocols.as_deref(), Some(&["telegram".to_owned()][..]));
        let users: Vec<(bool, &str)> = reg
            .namespaces
            .users
            .iter()
            .map(|n| (n.exclusive, n.regex.as_str()))
            .collect();
        assert_eq!(
            users,
            [
                (true, r"^@telegram_.*:example\.org$"),
                (true, r"^@telegrambot:example\.org$")
            ]
        );
        assert_eq!(reg.namespaces.aliases.len(), 1);
        assert!(reg.namespaces.rooms.is_empty());
    }

    #[test]
    fn federation_policy_is_opt_in_and_matches_exact_identities() {
        let config = |options: &str| {
            let config: Config = toml::from_str(&format!(
                "server_name = 'home.test'\ndatabase_url = 'postgres://x/y'\n[federation]\n{options}"
            )).unwrap();
            service_config(&config, LegacyMedia::Off).unwrap()
        };
        let open = config("");
        assert!(open.allows_federation_with(ruma::server_name!("any.test")));
        assert_eq!(open.trusted_key_servers, [ruma::server_name!("matrix.org")]);
        assert!(!open.federation_whitelist_endpoint_enabled);

        let private = config("allowed_servers = ['a.test:8448', 'b.test', 'a.test:8448']");
        assert!(private.allows_federation_with(ruma::server_name!("home.test")));
        assert!(private.allows_federation_with(ruma::server_name!("a.test:8448")));
        assert!(private.allows_federation_with(ruma::server_name!("b.test")));
        assert!(!private.allows_federation_with(ruma::server_name!("a.test")));
        assert!(!private.allows_federation_with(ruma::server_name!("a.test:443")));
        assert!(!private.allows_federation_with(ruma::server_name!("sub.b.test")));
        assert_eq!(
            private.trusted_key_servers,
            Vec::<ruma::OwnedServerName>::new()
        );
        let keys =
            config("allowed_servers = ['b.test']\ntrusted_key_servers = ['other.test', 'b.test']");
        assert_eq!(keys.trusted_key_servers, [ruma::server_name!("b.test")]);

        for options in [
            "allowed_servers = []",
            "disabled = true",
            "disabled = true\nallowed_servers = ['b.test']",
        ] {
            let closed = config(options);
            assert!(closed.federation_disabled);
            assert!(!closed.allows_federation_with(ruma::server_name!("b.test")));
        }
        assert!(
            toml::from_str::<crate::config::FederationConfig>(
                "allowed_servers = ['https://a.test']"
            )
            .is_err()
        );
    }

    #[test]
    fn empty_secrets_are_not_used() {
        // Tracker #153: an empty HMAC key would let anyone register admins, an empty SFU
        // secret anyone make tokens.
        let config: Config = toml::from_str(
            "server_name = \"example.org\"\ndatabase_url = \"postgres://x/y\"\n\
             [registration]\nshared_secret = \" \"\n\
             [rtc.livekit]\nin_process = true\napi_key = \"key\"\napi_secret = \"\"\n",
        )
        .unwrap();
        let built = service_config(&config, LegacyMedia::Off).unwrap();
        assert!(built.registration_shared_secret.is_none());
        let secret = &built.rtc.as_ref().unwrap().api_secret;
        assert_eq!(secret.len(), 32);
        let other = service_config(&config, LegacyMedia::Off).unwrap();
        assert_ne!(secret, &other.rtc.unwrap().api_secret);
    }

    #[test]
    fn the_least_a_registration_needs() {
        let reg =
            parse_registration("id: x\nas_token: a\nhs_token: b\nsender_localpart: bot\n").unwrap();
        assert!(reg.url.is_none() && reg.namespaces.users.is_empty() && reg.rate_limited.is_none());
    }

    #[test]
    fn a_registration_that_is_named_twice_is_read_once() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, id: &str| {
            let text = format!("id: {id}\nas_token: {id}\nhs_token: b\nsender_localpart: bot\n");
            std::fs::write(dir.path().join(name), text).unwrap();
        };
        file("one.yaml", "one");
        file("one.yml", "one");
        file("two.yaml", "two");
        let at = dir.path().display();
        let config: Config = toml::from_str(&format!(
            "server_name = \"example.org\"\ndatabase_url = \"postgres://x/y\"\n\
             [appservices]\nregistration_dir = \"{at}\"\nregistration_files = [\"{at}/two.yaml\"]\n"
        ))
        .unwrap();
        let read = load_appservices(&config).unwrap();
        let ids: Vec<_> = read.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, ["two", "one"]);
    }

    #[test]
    fn a_registration_directory_that_cannot_be_read_stops_the_start() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a-file"), "").unwrap();
        let read = |name: &str| {
            let config: Config = toml::from_str(&format!(
                "server_name = \"example.org\"\ndatabase_url = \"postgres://x/y\"\n\
                 [appservices]\nregistration_dir = \"{}\"\n",
                dir.path().join(name).display()
            ))
            .unwrap();
            load_appservices(&config)
        };
        assert!(read("not-there").unwrap().is_empty());
        let err = read("a-file").unwrap_err().to_string();
        assert!(
            err.contains("registration_dir") && err.contains("a-file"),
            "{err}"
        );
    }

    #[test]
    fn a_broken_file_is_refused_with_a_reason() {
        let err = parse_registration("id: [\nas_token: a\n")
            .unwrap_err()
            .to_string();
        assert!(!err.is_empty(), "{err}");
        let err = parse_registration("id: x\nas_token: a\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("hs_token"), "{err}");
    }
}
