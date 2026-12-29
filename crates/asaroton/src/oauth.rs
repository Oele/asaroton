//! Sign-in through OAuth 2.0 (`[oauth]`): Lithostroton, the authorization server that runs in
//! this process on the client listener, and what it asks of Asaroton.
//!
//! Asaroton stays the owner of users, devices and tokens: Lithostroton checks passwords,
//! creates sessions, refreshes and ends them through [`AsarotonHost`], and the tokens it hands
//! out are Asaroton's own, so the usual token check accepts them. Password login keeps working
//! beside it. Lithostroton's own state (registered clients, sign-ins in progress, codes,
//! browser sessions) lives in the `lithostroton_store` table through [`KvStore`].

mod account_email;
mod language;
mod mail;

use std::{
    net::IpAddr,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use asaroton_service::{
    Services,
    account::{
        INVALID_REGISTRATION_INVITATION, INVALID_REGISTRATION_TERMS, Registration,
        registration_invitation_digest,
    },
};
use asaroton_store::{DynStore, RegistrationEmail, TokenGrant, now_ts};
use async_trait::async_trait;
use lithostroton::{
    AccountDeactivation, AccountEmail, AdminAuthorization, Availability, Device, Embedded,
    ExternalIdentities, Host, HostError, NewSession, NewUser, RegistrationEvidence, Session, Store,
    StoreError, TokenKind, TokenStatus, Tokens, User, VerifiedIdentity,
};
use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};

use crate::config::Config;
use language::refused;

/// Starts Lithostroton when `[oauth]` is enabled, and publishes its metadata for
/// `/_matrix/client/v1/auth_metadata`. The router goes on the client listener under
/// `oauth.path`.
pub async fn start(services: &Arc<Services>, config: &Config) -> anyhow::Result<Option<Embedded>> {
    if !config.oauth.enabled {
        return Ok(None);
    }
    anyhow::ensure!(
        !config.mas.enabled,
        "[oauth] and [mas] cannot both be enabled: sign-in is either served here or by the service"
    );
    let path = oauth_path(config)?;
    let issuer = url::Url::parse(&format!("{}{path}/", config.public_base_url()))?;
    let mut oauth = lithostroton::Config::new(issuer, config.server_name.clone());
    oauth.secret_key = Some(secret_key(&services.store).await?);
    oauth.device_authorization = config.oauth.device_authorization;
    oauth
        .oidc_providers
        .clone_from(&config.oauth.oidc_providers);
    let registration = config.oauth.registration && config.registration.enabled;
    oauth.registration = registration;
    oauth.registration_policy.require_token = registration && config.registration.require_token;
    oauth.registration_policy.require_email = registration && config.registration.require_email;
    if registration && let Some(terms) = &config.registration.terms {
        oauth.registration_policy.terms = Some(lithostroton::RegistrationTerms {
            version: terms.version.clone(),
            url: url::Url::parse(&terms.url)?,
        });
    }
    oauth.registration_policy.minimum_password_length = config.registration.minimum_password_length;
    // A lab without Asaroton's rate limits goes without Lithostroton's as well (its password
    // limits included): never in production.
    if !config.rate_limiting.enabled {
        oauth.rate_limits = lithostroton::RateLimits::unlimited();
        tracing::warn!("rate limiting is off: the OAuth 2.0 sign-in has no rate limits either");
    }
    // The wrong passwords for an account are counted here (`account::PasswordTries`), apart for the
    // addresses that it signed in from before. The limits per address stay Lithostroton's.
    oauth.rate_limits.password_per_user = lithostroton::RateLimit::unlimited();
    let embedded = Embedded::start(
        oauth,
        Arc::new(AsarotonHost {
            services: services.clone(),
            registration,
            mail: services.config.email.as_ref().map(|settings| {
                mail::MailQueue::new(settings.clone(), config.server_name.to_string())
            }),
        }),
        Arc::new(KvStore {
            store: services.store.clone(),
        }),
    )
    .await?;
    let _ = services.oauth_metadata.set(embedded.metadata());
    Ok(Some(embedded))
}

/// `oauth.path` without a trailing slash, checked.
pub fn oauth_path(config: &Config) -> anyhow::Result<&str> {
    let path = config.oauth.path.trim_end_matches('/');
    anyhow::ensure!(
        path.starts_with('/') && path.len() > 1 && !path.starts_with("/_matrix"),
        "oauth.path must be an absolute path outside /_matrix, like /_lithostroton"
    );
    Ok(path)
}

/// The key Lithostroton signs its form tokens with, kept in its own table so that forms open
/// across a restart keep working.
async fn secret_key(store: &DynStore) -> anyhow::Result<[u8; 32]> {
    let fresh: [u8; 32] = rand::random();
    store
        .oauth_kv_insert("asaroton", "form-key", &fresh, None)
        .await?;
    let stored = store
        .oauth_kv_get("asaroton", "form-key")
        .await?
        .ok_or_else(|| anyhow::anyhow!("the form key went missing"))?;
    stored
        .try_into()
        .map_err(|_| anyhow::anyhow!("the stored form key is not 32 bytes"))
}

/// What Lithostroton asks of Asaroton.
pub struct AsarotonHost {
    services: Arc<Services>,
    registration: bool,
    mail: Option<mail::MailQueue>,
}

/// For what goes wrong here and is not the visitor's doing. Lithostroton answers that it cannot be
/// done now and may leave it at that, so the log is told of it here.
fn failed<E: std::error::Error + 'static>(doing: &'static str) -> impl FnOnce(E) -> HostError {
    move |e| fault(doing, with_sources(&e))
}

fn fault(doing: &'static str, error: String) -> HostError {
    HostError::Failed(logged(doing, error))
}

fn logged(doing: &'static str, error: String) -> String {
    tracing::error!(doing, error, "a request to the OAuth server failed");
    error
}

/// The error and what is behind it. When a database does not take a value it can name it, and it
/// may be what the visitor typed: of such an error there is only the code.
fn with_sources(e: &(dyn std::error::Error + 'static)) -> String {
    let mut text = e.to_string();
    let mut next = Some(e);
    while let Some(e) = next {
        if let Some(sqlx::Error::Database(db)) = e.downcast_ref::<sqlx::Error>()
            && let Some(code) = db.code()
            && code.len() == 5
            && (code.starts_with("22") || code.starts_with("23"))
        {
            return text.replace(db.message(), &format!("a value was not taken ({code})"));
        }
        // Most errors have the text of their source in their own.
        let this = e.to_string();
        if !text.contains(&this) {
            text = format!("{text}: {this}");
        }
        next = e.source();
    }
    text
}

/// `failed`, but for what the visitor can do something about.
fn host_error(doing: &'static str) -> impl FnOnce(asaroton_service::Error) -> HostError {
    move |e| match e {
        asaroton_service::Error::Matrix {
            kind: ruma::api::error::ErrorKind::UserInUse,
            ..
        } => HostError::Taken,
        asaroton_service::Error::Matrix {
            status, message, ..
        } if status.is_client_error() => refused(&message),
        asaroton_service::Error::Auth(asaroton_auth::AuthError::AccountExpired) => {
            refused("The account validity period has ended.")
        }
        asaroton_service::Error::Auth(asaroton_auth::AuthError::Locked) => {
            refused("This account has been locked.")
        }
        e => failed(doing)(e),
    }
}

fn parse_user(user_id: &str) -> Option<OwnedUserId> {
    OwnedUserId::try_from(user_id).ok()
}

/// A user that Lithostroton has from here.
fn known_user(user_id: &str) -> Result<OwnedUserId, HostError> {
    parse_user(user_id).ok_or_else(|| fault("reading a user ID", "not a user ID".to_owned()))
}

/// A hash to check a password against when the user does not exist, so that a refusal takes
/// as long either way.
static DUMMY_HASH: OnceLock<String> = OnceLock::new();

async fn verify_against_dummy(password: &str) {
    let password = password.to_owned();
    let Ok(place) = asaroton_service::account::password_place().await else {
        return;
    };
    let _ = tokio::task::spawn_blocking(move || {
        let _place = place;
        let hash = DUMMY_HASH.get_or_init(|| {
            asaroton_auth::hash_password("lithostroton: no such user").unwrap_or_default()
        });
        asaroton_auth::verify_password(hash, &password)
    })
    .await;
}

impl AsarotonHost {
    fn local_account(&self, user_id: &str) -> Option<OwnedUserId> {
        parse_user(user_id).filter(|user| self.services.is_local(user))
    }

    fn identity_update_account(&self, user_id: &str, revision: &str) -> Option<(OwnedUserId, i64)> {
        Some((self.local_account(user_id)?, credential_version(revision)?))
    }

    fn registration_user_id(&self, localpart: &str) -> Result<OwnedUserId, HostError> {
        if !self.registration {
            return Err(HostError::Unsupported);
        }
        self.services
            .validate_public_localpart(localpart)
            .map_err(host_error("checking a username"))
    }

    async fn password_user(
        &self,
        username: &str,
        password: &str,
    ) -> Result<Option<(User, i64)>, HostError> {
        let begun = tokio::time::Instant::now();
        let found = self.owner_of_password(username, password).await?;
        if found.is_none() {
            asaroton_service::account::refuse_sign_in(begun).await;
        }
        Ok(found)
    }

    async fn owner_of_password(
        &self,
        username: &str,
        password: &str,
    ) -> Result<Option<(User, i64)>, HostError> {
        let user_id = match self.services.resolve_user_identifier(username.trim()).await {
            Ok(user_id) => user_id,
            Err(error @ asaroton_service::Error::Store(_)) => {
                return Err(host_error("looking up an account")(error));
            }
            Err(_) => {
                verify_against_dummy(password).await;
                return Ok(None);
            }
        };
        if !self.has_password(&user_id).await? {
            verify_against_dummy(password).await;
            return Ok(None);
        }
        let client = asaroton_api::ratelimit::page_client();
        let checked = self
            .services
            .check_sign_in(client.as_deref(), &user_id, password)
            .await
            .map_err(host_error("checking a password"))?
            .filter(|(u, _)| !u.is_deactivated && !u.is_locked);
        if let (Some((user, _)), Some(client)) = (&checked, &client) {
            self.services.signed_in_from(&user.user_id, client);
        }
        Ok(checked.map(|(u, version)| {
            (
                User {
                    user_id: u.user_id.to_string(),
                    display_name: u.display_name,
                },
                version,
            )
        }))
    }

    async fn issue_session(
        &self,
        new: NewSession,
        version: Option<i64>,
    ) -> Result<Tokens, HostError> {
        let user_id = known_user(&new.user_id)?;
        let session = self
            .services
            .create_oauth_session(
                &user_id,
                new.device_id.into(),
                new.client_name.as_deref(),
                &new.client_id,
                &new.scope,
                version,
            )
            .await
            .map_err(host_error("starting a session"))?;
        tokens(session)
    }

    async fn has_password(&self, user_id: &UserId) -> Result<bool, HostError> {
        let hash = self.services.store.get_password_hash(user_id).await;
        Ok(hash.map_err(failed("looking up a password"))?.is_some())
    }

    /// Describe the presented token's grant while its device still exists.
    async fn account_active(&self, user_id: &UserId) -> Result<bool, HostError> {
        match self.services.auth.remaining_account_validity(user_id).await {
            Ok(_) => Ok(true),
            Err(asaroton_auth::AuthError::AccountExpired) => Ok(false),
            Err(e) => Err(failed("checking the validity of an account")(e)),
        }
    }

    async fn session(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        grant: TokenGrant,
    ) -> Result<Option<Session>, HostError> {
        if !self.account_active(user_id).await? {
            return Ok(None);
        }
        if self
            .services
            .store
            .get_device(user_id, device_id)
            .await
            .map_err(failed("looking up a device"))?
            .is_none()
        {
            return Ok(None);
        }
        let (client_id, scope) = match grant {
            TokenGrant::Oauth { client_id, scope } => (Some(client_id), Some(scope)),
            TokenGrant::Classic | TokenGrant::LegacyOauth => (None, None),
        };
        Ok(Some(Session {
            user_id: user_id.to_string(),
            device_id: device_id.to_string(),
            client_id,
            scope,
        }))
    }
}

fn tokens(session: asaroton_service::account::Session) -> Result<Tokens, HostError> {
    let refresh_token = session
        .refresh_token
        .ok_or_else(|| fault("starting a session", "no refresh token".to_owned()))?;
    Ok(Tokens {
        access_token: session.access_token,
        refresh_token,
        expires_in: Duration::from_millis(session.expires_in_ms.unwrap_or(0).unsigned_abs()),
    })
}

fn credential_version(revision: &str) -> Option<i64> {
    let version = revision.parse::<i64>().ok()?;
    (version.to_string() == revision).then_some(version)
}

fn refreshed_tokens(
    session: asaroton_service::Result<asaroton_service::account::Session>,
) -> Result<Option<Tokens>, HostError> {
    match session {
        Ok(session) => tokens(session).map(Some),
        // Unknown, expired, or no longer permitted: the client has to sign in again.
        Err(asaroton_service::Error::Matrix { status, .. }) if status.is_client_error() => Ok(None),
        Err(e) => Err(failed("refreshing a session")(e)),
    }
}

fn expired(expires_ts: Option<i64>) -> bool {
    expires_ts.is_some_and(|e| e <= now_ts())
}

#[async_trait]
impl AccountDeactivation for AsarotonHost {
    async fn deactivate_account(&self, user_id: &str, erase: bool) -> Result<(), HostError> {
        let user_id = known_user(user_id)?;
        self.services
            .deactivate(&user_id, erase)
            .await
            .map_err(failed("deactivating an account"))
    }
}

#[async_trait]
impl ExternalIdentities for AsarotonHost {
    async fn lookup(&self, issuer: &str, subject: &str) -> Result<Option<User>, HostError> {
        let account = self
            .services
            .store
            .lookup_external_identity(issuer, subject)
            .await
            .map_err(failed("looking up an external identity"))?;
        Ok(account
            .filter(|(user, _)| self.services.is_local(user))
            .map(|(user, display_name)| User {
                user_id: user.to_string(),
                display_name,
            }))
    }

    async fn linked(&self, user_id: &str) -> Result<Vec<(String, String)>, HostError> {
        let Some(user) = self.local_account(user_id) else {
            return Ok(Vec::new());
        };
        self.services
            .store
            .linked_external_identities(&user)
            .await
            .map_err(failed("listing the external identities of a user"))
    }

    async fn account_revision(&self, user_id: &str) -> Result<Option<String>, HostError> {
        let Some(user) = self.local_account(user_id) else {
            return Ok(None);
        };
        Ok(self
            .services
            .store
            .active_credential_version(&user)
            .await
            .map_err(failed("reading the version of the credentials"))?
            .map(|v| v.to_string()))
    }

    async fn link(
        &self,
        user_id: &str,
        identity: &VerifiedIdentity,
        expected_revision: &str,
    ) -> Result<bool, HostError> {
        let Some((user, revision)) = self.identity_update_account(user_id, expected_revision)
        else {
            return Ok(false);
        };
        self.services
            .store
            .link_external_identity(&user, &identity.issuer, &identity.subject, revision)
            .await
            .map_err(failed("linking an external identity"))
    }

    async fn unlink(
        &self,
        user_id: &str,
        issuer: &str,
        subject: &str,
        expected_revision: &str,
    ) -> Result<bool, HostError> {
        let Some((user, revision)) = self.identity_update_account(user_id, expected_revision)
        else {
            return Ok(false);
        };
        self.services
            .store
            .unlink_external_identity(&user, issuer, subject, revision)
            .await
            .map_err(failed("unlinking an external identity"))
    }
}

#[async_trait]
impl AdminAuthorization for AsarotonHost {
    async fn allows(&self, user_id: &str, client_id: &str) -> Result<bool, HostError> {
        let Some(user) = self.local_account(user_id) else {
            return Ok(false);
        };
        self.services
            .store
            .oauth_admin_client_allowed(&user, client_id, &self.services.config.oauth_admin_clients)
            .await
            .map_err(failed("checking administrator access"))
    }

    async fn create_admin_session(
        &self,
        new: NewSession,
        revision: Option<&str>,
    ) -> Result<Tokens, HostError> {
        let user = self
            .local_account(&new.user_id)
            .ok_or_else(|| refused("Administrator access requires a local account."))?;
        let version = revision
            .map(|value| credential_version(value).ok_or_else(|| refused("Sign in again.")))
            .transpose()?;
        let session = self
            .services
            .create_admin_oauth_session(
                &user,
                new.device_id.into(),
                new.client_name.as_deref(),
                &new.client_id,
                &new.scope,
                version,
            )
            .await
            .map_err(host_error("starting an administrator session"))?;
        tokens(session)
    }

    async fn refresh_admin_session(
        &self,
        refresh_token: &str,
        client_id: &str,
    ) -> Result<Option<Tokens>, HostError> {
        refreshed_tokens(
            self.services
                .refresh_admin_oauth_session(refresh_token, client_id)
                .await,
        )
    }
}

#[async_trait]
impl Host for AsarotonHost {
    fn admin_authorization(&self) -> Option<&dyn AdminAuthorization> {
        (!self.services.config.oauth_admin_clients.is_empty()).then_some(self)
    }

    fn external_identities(&self) -> Option<&dyn ExternalIdentities> {
        // Account holders can disconnect stored identities after a provider is removed.
        Some(self)
    }

    fn account_email(&self) -> Option<&dyn AccountEmail> {
        self.mail.is_some().then_some(self)
    }

    fn account_deactivation(&self) -> Option<&dyn AccountDeactivation> {
        Some(self)
    }

    async fn localpart_available(&self, localpart: &str) -> Result<Availability, HostError> {
        let id = match self.registration_user_id(localpart) {
            Ok(id) => id,
            Err(HostError::Refused(reason)) => return Ok(Availability::Invalid(reason)),
            Err(e) => return Err(e),
        };
        Ok(
            if self
                .services
                .name_in_use(&id)
                .await
                .map_err(host_error("checking a username"))?
            {
                Availability::Taken
            } else {
                Availability::Available
            },
        )
    }

    async fn create_user(&self, new: NewUser) -> Result<User, HostError> {
        self.register_user(new, RegistrationEvidence::default())
            .await
    }

    fn supports_registration_evidence(&self) -> bool {
        let config = &self.services.config;
        self.registration
            && (!config.registration_requires_email || self.mail.is_some())
            && (config.registration_requires_token
                || config.registration_terms.is_some()
                || config.registration_requires_email)
    }

    async fn register_user(
        &self,
        new: NewUser,
        evidence: RegistrationEvidence<'_>,
    ) -> Result<User, HostError> {
        if !self.registration || (evidence.verified_email.is_some() && self.mail.is_none()) {
            return Err(HostError::Unsupported);
        }
        if let Some(presented) = evidence.terms
            && !self
                .services
                .config
                .registration_terms
                .as_ref()
                .is_some_and(|expected| {
                    presented.version == expected.version
                        && url::Url::parse(&expected.url).is_ok_and(|url| url == presented.url)
                })
        {
            return Err(refused(INVALID_REGISTRATION_TERMS));
        }
        if evidence
            .token
            .is_some_and(|token| token.is_empty() || token.len() > 1024)
        {
            return Err(refused(INVALID_REGISTRATION_INVITATION));
        }
        let invitation_digest = evidence.token.map(registration_invitation_digest);
        let reg = Registration {
            localpart: Some(new.localpart),
            password: Some(new.password),
            ..Registration::default()
        };
        let user = self
            .services
            .register_public(
                reg,
                invitation_digest.as_deref(),
                evidence.terms.map(|terms| terms.version.as_str()),
                evidence
                    .verified_email
                    .map(RegistrationEmail::VerifiedAddress),
            )
            .await
            .map_err(host_error("registering an account"))?;
        if let Some(client) = asaroton_api::ratelimit::page_client() {
            self.services.signed_in_from(&user.user_id, &client);
        }
        Ok(User {
            user_id: user.user_id.to_string(),
            display_name: user.display_name,
        })
    }

    async fn check_password(
        &self,
        username: &str,
        password: &str,
    ) -> Result<Option<User>, HostError> {
        Ok(self
            .password_user(username, password)
            .await?
            .map(|(user, _)| user))
    }

    async fn user(&self, user_id: &str) -> Result<Option<User>, HostError> {
        let Some(user_id) = parse_user(user_id) else {
            return Ok(None);
        };
        if !self.account_active(&user_id).await? {
            return Ok(None);
        }
        let user = self
            .services
            .store
            .get_user(&user_id)
            .await
            .map_err(failed("looking up a user"))?;
        Ok(user
            .filter(|u| !u.is_deactivated && !u.is_locked)
            .map(|u| User {
                user_id: u.user_id.to_string(),
                display_name: u.display_name,
            }))
    }

    async fn create_session(&self, new: NewSession) -> Result<Tokens, HostError> {
        self.issue_session(new, None).await
    }

    async fn token_status(&self, token: &str) -> Result<TokenStatus, HostError> {
        let store = &self.services.store;
        if let Some(at) = store
            .get_access_token(token)
            .await
            .map_err(failed("looking up an access token"))?
        {
            let (Some(device_id), None) = (&at.device_id, &at.puppets_user_id) else {
                return Ok(TokenStatus::Unknown);
            };
            if expired(at.expires_ts) {
                return Ok(TokenStatus::Unknown);
            }
            return Ok(
                match self.session(&at.user_id, device_id, at.grant).await? {
                    Some(session) => TokenStatus::Active {
                        kind: TokenKind::Access,
                        session,
                    },
                    None => TokenStatus::Unknown,
                },
            );
        }
        if let Some(rt) = store
            .get_refresh_token(token)
            .await
            .map_err(failed("looking up a refresh token"))?
        {
            if expired(rt.expires_ts) {
                return Ok(TokenStatus::Unknown);
            }
            return Ok(
                match self.session(&rt.user_id, &rt.device_id, rt.grant).await? {
                    Some(session) => TokenStatus::Active {
                        kind: TokenKind::Refresh,
                        session,
                    },
                    None => TokenStatus::Unknown,
                },
            );
        }
        // A replaced refresh token is deleted once its successor is used. A session of an
        // ordinary login does not come here.
        if let Some(rt) = self
            .services
            .replaced_by(token)
            .await
            .map_err(failed("looking up a replaced refresh token"))?
            && matches!(rt.grant, TokenGrant::Oauth { .. })
            && let Some(session) = self.session(&rt.user_id, &rt.device_id, rt.grant).await?
        {
            return Ok(TokenStatus::Replaced { session });
        }
        Ok(TokenStatus::Unknown)
    }

    async fn refresh_session(&self, refresh_token: &str) -> Result<Option<Tokens>, HostError> {
        refreshed_tokens(self.services.refresh_session(refresh_token).await)
    }

    async fn end_session(&self, user_id: &str, device_id: &str) -> Result<(), HostError> {
        let Some(user_id) = parse_user(user_id) else {
            return Ok(());
        };
        let device_id: OwnedDeviceId = device_id.into();
        if self
            .services
            .store
            .device_oauth(&user_id, &device_id)
            .await
            .map_err(failed("looking up a device"))?
            .is_none()
        {
            return Ok(());
        }
        self.services
            .delete_devices(&user_id, &[device_id])
            .await
            .map_err(failed("deleting a device"))
    }

    async fn devices(&self, user_id: &str) -> Result<Vec<Device>, HostError> {
        let Some(user_id) = parse_user(user_id) else {
            return Ok(Vec::new());
        };
        let store = &self.services.store;
        let mut out = Vec::new();
        for d in store
            .list_devices(&user_id)
            .await
            .map_err(failed("listing the devices of a user"))?
        {
            let client_id = store
                .device_oauth(&user_id, &d.device_id)
                .await
                .map_err(failed("looking up a device"))?
                .and_then(|(client, _)| client);
            out.push(Device {
                device_id: d.device_id.to_string(),
                display_name: d.display_name,
                last_seen: d
                    .last_seen_ts
                    .and_then(|ms| u64::try_from(ms).ok())
                    .map(|ms| UNIX_EPOCH + Duration::from_millis(ms)),
                last_seen_ip: d.last_seen_ip,
                client_id,
            });
        }
        Ok(out)
    }

    async fn set_display_name(
        &self,
        user_id: &str,
        display_name: Option<&str>,
    ) -> Result<(), HostError> {
        let user_id = known_user(user_id)?;
        // From the account pages as from the API: a suspended account keeps its name (v1.13).
        if self
            .services
            .store
            .get_user(&user_id)
            .await
            .map_err(failed("looking up a user"))?
            .is_some_and(|u| u.is_suspended)
        {
            return Err(refused(
                "You cannot change your display name while your account is suspended.",
            ));
        }
        self.services
            .set_display_name(&user_id, display_name)
            .await
            .map_err(host_error("changing a display name"))
    }

    async fn allow_cross_signing_reset(&self, user_id: &str) -> Result<(), HostError> {
        let user_id = known_user(user_id)?;
        self.services
            .approve_cross_signing_reset(
                &user_id,
                asaroton_service::cross_signing_reset::ResetAuthority::EmbeddedOauth,
            )
            .await
            .map_err(failed("allowing a cross-signing reset"))?;
        Ok(())
    }

    /// A password change from the account pages (the current password was checked). The
    /// user's other sessions stay signed in, as a change through the API without
    /// `logout_devices` does; a password the server refuses comes back with the reason.
    async fn set_password(&self, user_id: &str, new_password: &str) -> Result<(), HostError> {
        let user_id = known_user(user_id)?;
        self.services
            .change_password(&user_id, new_password, false, None, None)
            .await
            .map_err(host_error("changing a password"))
    }

    async fn authenticate(&self, access_token: &str) -> Result<Option<String>, HostError> {
        match self.services.auth.authenticate(access_token).await {
            Ok(sender) => Ok(Some(sender.user_id.to_string())),
            Err(
                asaroton_auth::AuthError::UnknownToken { .. }
                | asaroton_auth::AuthError::Expired
                | asaroton_auth::AuthError::Deactivated,
            ) => Err(refused("The access token is unknown or has expired.")),
            Err(asaroton_auth::AuthError::AccountExpired) => {
                Err(refused("The account validity period has ended."))
            }
            Err(asaroton_auth::AuthError::Locked) => Err(refused("This account has been locked.")),
            Err(e) => Err(failed("checking an access token")(e)),
        }
    }

    /// The last `X-Forwarded-For` entry when Asaroton trusts its reverse proxy (as its own
    /// rate limits do), otherwise the connection's peer.
    fn client_ip(&self, request: &http::request::Parts) -> Option<IpAddr> {
        if self.services.config.rate_limits.trust_x_forwarded_for
            && let Some(ip) = asaroton_api::ratelimit::last_forwarded(&request.headers)
                .and_then(|last| last.parse().ok())
        {
            return Some(ip);
        }
        request
            .extensions
            .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
            .map(|c| c.0.ip())
    }
}

/// Lithostroton's key-value state in Asaroton's database (`lithostroton_store`).
pub struct KvStore {
    store: DynStore,
}

fn secs(t: Option<SystemTime>) -> Option<f64> {
    t.map(|t| {
        t.duration_since(UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64())
    })
}

fn store_failed(doing: &'static str) -> impl FnOnce(asaroton_store::Error) -> StoreError {
    move |e| StoreError(logged(doing, with_sources(&e)))
}

#[async_trait]
impl Store for KvStore {
    async fn insert(
        &self,
        kind: &str,
        key: &str,
        value: &[u8],
        expires_at: Option<SystemTime>,
    ) -> Result<bool, StoreError> {
        self.store
            .oauth_kv_insert(kind, key, value, secs(expires_at))
            .await
            .map_err(store_failed("adding to the OAuth state"))
    }

    async fn get(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.store
            .oauth_kv_get(kind, key)
            .await
            .map_err(store_failed("reading the OAuth state"))
    }

    async fn replace(
        &self,
        kind: &str,
        key: &str,
        expected: &[u8],
        value: &[u8],
        expires_at: Option<SystemTime>,
    ) -> Result<bool, StoreError> {
        self.store
            .oauth_kv_replace(kind, key, expected, value, secs(expires_at))
            .await
            .map_err(store_failed("changing the OAuth state"))
    }

    async fn take(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.store
            .oauth_kv_take(kind, key)
            .await
            .map_err(store_failed("taking from the OAuth state"))
    }

    async fn delete(&self, kind: &str, key: &str) -> Result<(), StoreError> {
        self.store
            .oauth_kv_delete(kind, key)
            .await
            .map_err(store_failed("deleting from the OAuth state"))
    }

    async fn purge_expired(&self) -> Result<(), StoreError> {
        self.store
            .oauth_kv_purge_expired()
            .await
            .map_err(store_failed("cleaning up the OAuth state"))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use asaroton_service::{Services, account::Registration, config::LegacyMedia};
    use asaroton_store::PostgresStore;

    use super::{AsarotonHost, Availability, Host as _, HostError, failed, host_error};

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn ordinary_account_satisfies_lithostroton_host_contract(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        let config = toml::from_str(
            "server_name = 'example.org'\ndatabase_url = 'postgres:///unused'\n[oauth]\nenabled = true",
        )?;
        let services = Services::new(
            crate::server::service_config(&config, LegacyMedia::Off)?,
            Arc::new(PostgresStore::from_pool(pool)),
        )
        .await?;
        let (username, password) = ("alice", "ordinary contract test password");
        let (other_username, other_password) = ("bob", "another contract test password");
        for (localpart, pw) in [(username, password), (other_username, other_password)] {
            services
                .register(Registration {
                    localpart: Some(localpart.to_owned()),
                    password: Some(pw.to_owned()),
                    ..Registration::default()
                })
                .await?;
        }
        let host = AsarotonHost {
            services,
            registration: false,
            mail: None,
        };
        lithostroton::testing::check_host(&host, username, password).await?;
        // One identity belongs to one user at a time, only its owner unlinks it, and a password
        // change invalidates a link confirmed with the old password.
        lithostroton::testing::check_external_identities(
            &host,
            username,
            password,
            other_username,
            other_password,
        )
        .await?;
        Ok(())
    }

    /// What the database says when an address is there twice, on MySQL with the address.
    #[derive(Debug)]
    struct Twice;

    impl std::fmt::Display for Twice {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "1062 (23000): {}",
                sqlx::error::DatabaseError::message(self)
            )
        }
    }

    impl std::error::Error for Twice {}

    impl sqlx::error::DatabaseError for Twice {
        fn message(&self) -> &'static str {
            "Duplicate entry 'typed@example.org' for key 'address'"
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some("23000".into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::UniqueViolation
        }
    }

    /// Accounts from before names were in lower case.
    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_name_signs_in_in_another_case_when_only_one_account_has_it(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        let config = toml::from_str(
            "server_name = 'example.org'\ndatabase_url = 'postgres:///unused'\n[oauth]\nenabled = true",
        )?;
        let services = Services::new(
            crate::server::service_config(&config, LegacyMedia::Off)?,
            Arc::new(PostgresStore::from_pool(pool)),
        )
        .await?;
        for (name, password) in [
            ("Carla", "hers"),
            ("Twin", "one"),
            ("tWin", "two"),
            ("BOB", "old"),
            ("bob", "new"),
        ] {
            let user = asaroton_store::NewUser {
                user_id: ruma::OwnedUserId::try_from(format!("@{name}:example.org"))?,
                password_hash: Some(asaroton_auth::hash_password(password).unwrap()),
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None,
            };
            services.store.create_user(user).await?;
        }
        let host = AsarotonHost {
            services,
            registration: true,
            mail: None,
        };
        for (typed, password, who) in [
            ("carla", "hers", Some("@Carla:example.org")),
            ("CARLA", "hers", Some("@Carla:example.org")),
            ("@carla:example.org", "hers", Some("@Carla:example.org")),
            ("Carla", "his", None),
            ("Twin", "one", Some("@Twin:example.org")),
            ("tWin", "two", Some("@tWin:example.org")),
            ("tWin", "one", None),
            ("twin", "one", None),
            ("TWIN", "two", None),
            // Of several the one in lower case, unless the name is typed as that of another.
            ("Bob", "new", Some("@bob:example.org")),
            ("@boB:example.org", "new", Some("@bob:example.org")),
            ("bob", "new", Some("@bob:example.org")),
            ("BOB", "old", Some("@BOB:example.org")),
            ("BOB", "new", None),
        ] {
            let found = host.check_password(typed, password).await?;
            assert_eq!(found.map(|user| user.user_id).as_deref(), who, "{typed}");
        }
        for (name, expected) in [
            ("carla", Availability::Taken),
            ("twin", Availability::Taken),
            ("carl", Availability::Available),
        ] {
            assert_eq!(host.localpart_available(name).await?, expected, "{name}");
        }
        let new = Registration {
            localpart: Some("carla".into()),
            password: Some("a password of somebody else".into()),
            ..Registration::default()
        };
        let refused = host.services.register(new).await;
        assert!(
            matches!(
                &refused,
                Err(asaroton_service::Error::Matrix {
                    kind: ruma::api::error::ErrorKind::UserInUse,
                    ..
                })
            ),
            "{refused:?}"
        );
        Ok(())
    }

    #[test]
    fn a_failure_is_in_the_log_and_what_the_visitor_typed_is_not() {
        let (reader, writer) = std::io::pipe().unwrap();
        let log = tracing_subscriber::fmt()
            .json()
            .with_writer(std::sync::Mutex::new(writer))
            .finish();
        let database =
            |e: sqlx::Error| asaroton_service::Error::from(asaroton_store::Error::from(e));
        tracing::subscriber::with_default(log, || {
            let broken = std::io::Error::other("the disk is full");
            let answer = host_error("changing a password")(database(sqlx::Error::Io(broken)));
            assert!(matches!(answer, HostError::Failed(_)));
            let twice = asaroton_store::Error::from(sqlx::Error::Database(Box::new(Twice)));
            let answer = failed("confirming an email address")(twice);
            assert!(!answer.to_string().contains("typed"));
            // The visitor's own doing.
            let taken = asaroton_service::Error::matrix(
                ruma::api::error::ErrorKind::UserInUse,
                http::StatusCode::BAD_REQUEST,
                "typed",
            );
            assert!(matches!(
                host_error("registering an account")(taken),
                HostError::Taken
            ));
            let weak = asaroton_service::Error::forbidden("typed");
            assert!(matches!(
                host_error("changing a password")(weak),
                HostError::Refused(_)
            ));
        });
        let text = std::io::read_to_string(reader).unwrap();
        assert!(!text.contains("typed"), "{text}");
        let lines: Vec<serde_json::Value> = (text.lines())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let told: Vec<[&str; 3]> = (lines.iter())
            .map(|line| {
                let field = |name| line["fields"][name].as_str().unwrap();
                [
                    line["level"].as_str().unwrap(),
                    field("doing"),
                    field("error"),
                ]
            })
            .collect();
        assert_eq!(
            told,
            [
                [
                    "ERROR",
                    "changing a password",
                    "database error: error communicating with database: the disk is full"
                ],
                [
                    "ERROR",
                    "confirming an email address",
                    "database error: error returned from database: 1062 (23000): \
                     a value was not taken (23000)"
                ],
            ]
        );
    }

    #[test]
    fn stored_administrative_scope_matches_the_authorization_server() {
        assert_eq!(asaroton_store::OAUTH_ADMIN_SCOPE, lithostroton::ADMIN_SCOPE);
    }
}
