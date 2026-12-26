//! Accounts and sessions: registration, password login, devices and tokens.

use asaroton_auth::{
    Sender, generate_device_id, generate_refresh_token, generate_token, hash_password,
    verify_password,
};
use asaroton_store::{
    Device, NewDeviceSession, NewUser, RefreshRotation, RegistrationEmail, User, now_ts,
};
use ruma::{DeviceId, OwnedDeviceId, OwnedUserId, UserId};
use sha2::{Digest, Sha256};

use crate::{Error, Result, Services};

/// Access tokens from refreshable sessions live this long before a refresh is needed.
/// Wrong passwords an account takes before it must wait: then one more each
/// [`PASSWORD_FAILURE_EVERY`], until a right one clears the count. Per account, whatever the
/// address or the API (login, OAuth sign-in, interactive auth): each check is an argon2
/// verification, and nothing else stopped guessing, nor the work it costs (tracker #153).
pub const PASSWORD_FAILURES_ALLOWED: f64 = 10.0;
pub const PASSWORD_FAILURE_EVERY: std::time::Duration = std::time::Duration::from_secs(6);
/// Passwords hashed or checked at the same time: each keeps a processor core busy and takes
/// 19 MiB.
const PASSWORDS_AT_ONCE: usize = 8;
/// A refused sign-in is answered this long after it was asked for, or a whole number of times
/// this, where the one who asks is not to learn whether there is such an account (see
/// [`refuse_sign_in`]).
const REFUSED_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// Maximum size of a password submitted through interactive signup.
pub const MAX_REGISTRATION_PASSWORD_BYTES: usize = 512;

/// The same response for a missing, unknown, expired or spent invitation.
pub const INVALID_REGISTRATION_INVITATION: &str = "Enter a valid invitation code.";
/// The same response for missing or stale terms acceptance on public signup.
pub const INVALID_REGISTRATION_TERMS: &str = "Read and accept the current server terms of service.";

/// Digest of the exact invitation code issued to or presented by the user.
pub fn registration_invitation_digest(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// Digest of what a request asks, to know the same one again: see
/// [`asaroton_auth::UiaSessions::finished`]. The session makes it of no use anywhere else.
pub fn uia_request_digest(session: &str, parts: &[Option<&str>]) -> asaroton_auth::RequestDigest {
    let mut digest = Sha256::new();
    for part in std::iter::once(&Some(session)).chain(parts) {
        // With its length: "ab", "c" is not "a", "bc", and an absent part is not an empty one.
        let length = part.map_or(u64::MAX, |p| p.len() as u64);
        digest.update(length.to_be_bytes());
        digest.update(part.unwrap_or_default().as_bytes());
    }
    digest.finalize().into()
}

fn invalid_registration_email_proof() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::ThreepidAuthFailed,
        http::StatusCode::BAD_REQUEST,
        "Verify your email address to register.",
    )
}

const MAX_NUMERIC_USER_ID_ATTEMPTS: usize = 100;
const REFRESHABLE_TOKEN_LIFETIME_MS: i64 = 60 * 60 * 1000;

/// A freshly minted session.
#[derive(Clone, Debug)]
pub struct Session {
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub access_token: String,
    pub refresh_token: Option<String>,
    /// Milliseconds until the access token expires, when refreshable.
    pub expires_in_ms: Option<i64>,
}

impl Session {
    fn mint(user_id: &UserId, device_id: OwnedDeviceId, refreshable: bool) -> Self {
        Self {
            user_id: user_id.to_owned(),
            device_id,
            access_token: generate_token("tsa"),
            refresh_token: refreshable.then(|| generate_refresh_token(None)),
            expires_in_ms: refreshable.then_some(REFRESHABLE_TOKEN_LIFETIME_MS),
        }
    }

    fn device_session<'a>(&'a self, display_name: Option<&'a str>) -> NewDeviceSession<'a> {
        NewDeviceSession {
            user_id: &self.user_id,
            device_id: &self.device_id,
            display_name,
            access_token: &self.access_token,
            access_expires_ts: self.expires_in_ms.map(|lifetime| now_ts() + lifetime),
            refresh_token: self.refresh_token.as_deref(),
        }
    }
}

/// Parameters for creating an account.
#[derive(Clone, Debug, Default)]
pub struct Registration {
    pub localpart: Option<String>,
    pub password: Option<String>,
    pub display_name: Option<String>,
    pub is_guest: bool,
    /// The named account is there, as a guest's, and becomes an ordinary one. Whoever asks for
    /// it has shown to be that guest.
    pub upgrades_guest: bool,
    pub is_admin: bool,
    pub appservice_id: Option<String>,
}

impl Services {
    /// Validate a localpart per the spec's user ID grammar (historical IDs accepted on login
    /// only, not on registration).
    pub fn validate_localpart(&self, localpart: &str) -> Result<OwnedUserId> {
        // Like Synapse, capitals are folded rather than rejected.
        let lowered = localpart.to_lowercase();
        let localpart = lowered.as_str();
        if localpart.is_empty()
            || localpart.len() > 255 - self.config.server_name.as_str().len() - 2
        {
            return Err(Error::invalid_username("User ID has an invalid length."));
        }
        if !localpart.bytes().all(|b| {
            b.is_ascii_lowercase()
                || b.is_ascii_digit()
                || matches!(b, b'.' | b'_' | b'=' | b'-' | b'/' | b'+')
        }) {
            return Err(Error::invalid_username(
                "A user name is made of lowercase letters, digits and the characters . _ = - / + only.",
            ));
        }
        let id = format!("@{localpart}:{}", self.config.server_name);
        OwnedUserId::try_from(id).map_err(|e| Error::invalid_username(e.to_string()))
    }

    /// Validate a localpart requested through public signup.
    pub fn validate_public_localpart(&self, localpart: &str) -> Result<OwnedUserId> {
        let id = self.validate_localpart(localpart)?;
        if self.appservices.exclusive_owner_of_user(&id).is_some() {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Exclusive,
                http::StatusCode::BAD_REQUEST,
                "An application service controls this Matrix user ID.",
            ));
        }
        Ok(id)
    }

    /// Whether a localpart is available for public signup.
    pub async fn is_username_available(&self, localpart: &str) -> Result<bool> {
        let user_id = self.validate_public_localpart(localpart)?;
        Ok(!self.store.user_exists(&user_id).await?)
    }

    /// Check a password being set on an account, counting Unicode scalar values.
    pub fn validate_new_password(&self, password: &str) -> Result<()> {
        let minimum = self.config.minimum_password_length;
        if password.chars().take(minimum).count() < minimum {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::WeakPassword,
                http::StatusCode::BAD_REQUEST,
                format!("Choose a password with at least {minimum} characters."),
            ));
        }
        Ok(())
    }

    /// Interactive signup also limits the size of the password in bytes.
    pub fn validate_registration_password(&self, password: &str) -> Result<()> {
        if password.len() > MAX_REGISTRATION_PASSWORD_BYTES {
            return Err(Error::invalid_param("Password too long."));
        }
        self.validate_new_password(password)
    }

    async fn hash_new_password(&self, password: &str) -> Result<String> {
        self.validate_new_password(password)?;
        hash_password_async(password).await
    }

    /// Create an account. Does not create a device or token; see [`Services::create_session`].
    pub async fn register(&self, reg: Registration) -> Result<User> {
        self.register_typed(reg, None).await
    }

    pub async fn register_typed(
        &self,
        reg: Registration,
        kind: Option<asaroton_store::AccountKind>,
    ) -> Result<User> {
        let requested_id = reg
            .localpart
            .as_deref()
            .map(|localpart| self.validate_localpart(localpart))
            .transpose()?;
        self.register_account(reg, requested_id, None, None, None, kind)
            .await
    }

    /// Create an ordinary member and redeem one invitation in the same transaction.
    pub async fn register_with_invitation(&self, reg: Registration, digest: &str) -> Result<User> {
        self.register_public(reg, Some(digest), None, None).await
    }

    /// Create an ordinary member under the current public registration policy. An
    /// invitation, terms acceptance and verified email are committed with the account.
    pub async fn register_public(
        &self,
        reg: Registration,
        invitation_digest: Option<&str>,
        accepted_terms: Option<&str>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<User> {
        if !self.config.registration_enabled {
            return Err(Error::forbidden("Registration has been disabled."));
        }
        if reg.is_admin || reg.is_guest || reg.appservice_id.is_some() {
            return Err(Error::forbidden(
                "This type of account cannot be registered here.",
            ));
        }
        if self.config.registration_requires_token != invitation_digest.is_some() {
            return Err(Error::forbidden(INVALID_REGISTRATION_INVITATION));
        }
        let terms = self.config.registration_terms.as_ref();
        if accepted_terms != terms.map(|terms| terms.version.as_str()) {
            return Err(Error::forbidden(INVALID_REGISTRATION_TERMS));
        }
        if self.config.registration_requires_email != email.is_some() {
            return Err(invalid_registration_email_proof());
        }
        if let Some(password) = &reg.password {
            self.validate_registration_password(password)?;
        }
        let requested_id = reg
            .localpart
            .as_deref()
            .map(|localpart| self.validate_public_localpart(localpart))
            .transpose()?;
        self.register_account(
            reg,
            requested_id,
            invitation_digest,
            terms.map(|terms| (terms.version.as_str(), terms.url.as_str())),
            email,
            None,
        )
        .await
    }

    async fn register_account(
        &self,
        reg: Registration,
        requested_id: Option<OwnedUserId>,
        invitation_digest: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
        kind: Option<asaroton_store::AccountKind>,
    ) -> Result<User> {
        let password_hash = match &reg.password {
            Some(pw) => Some(self.hash_new_password(pw).await?),
            None => None,
        };
        for _ in 0..MAX_NUMERIC_USER_ID_ATTEMPTS {
            let user_id = if let Some(id) = &requested_id {
                id.clone()
            } else {
                // Guests and accounts without a requested name receive numeric localparts.
                let localpart = (rand::random::<u32>() % 1_000_000_000).to_string();
                let id = self.validate_localpart(&localpart)?;
                if reg.appservice_id.is_none()
                    && !reg.is_admin
                    && self.appservices.exclusive_owner_of_user(&id).is_some()
                {
                    continue;
                }
                id
            };
            let display_name = reg
                .display_name
                .clone()
                .unwrap_or_else(|| user_id.localpart().to_owned());
            let new_user = NewUser {
                user_id,
                password_hash: password_hash.clone(),
                display_name: Some(display_name),
                is_admin: reg.is_admin,
                is_guest: reg.is_guest,
                appservice_id: reg.appservice_id.clone(),
            };
            let created = if reg.upgrades_guest {
                let hash = (new_user.password_hash.as_deref())
                    .ok_or_else(|| Error::invalid_param("A registration needs a password."))?;
                let upgraded = self
                    .store
                    .upgrade_guest(&new_user.user_id, hash, invitation_digest, terms, email)
                    .await;
                // Its tokens are known as a guest's.
                self.auth.forget_user(&new_user.user_id);
                upgraded
            } else if invitation_digest.is_some() || terms.is_some() || email.is_some() {
                self.store
                    .create_user_with_registration_evidence(
                        new_user,
                        invitation_digest,
                        terms,
                        email,
                    )
                    .await
            } else if let Some(kind) = kind {
                self.store.create_typed_user(new_user, kind).await.map(Some)
            } else {
                self.store.create_user(new_user).await.map(Some)
            };
            match created {
                Ok(Some(user)) => return Ok(user),
                Ok(None) => return Err(Error::forbidden(INVALID_REGISTRATION_INVITATION)),
                Err(asaroton_store::Error::RegistrationEmailInUse) => {
                    return Err(Error::matrix(
                        ruma::api::error::ErrorKind::ThreepidInUse,
                        http::StatusCode::BAD_REQUEST,
                        "That email address is already on an account.",
                    ));
                }
                Err(asaroton_store::Error::InvalidRegistrationEmailProof) => {
                    return Err(invalid_registration_email_proof());
                }
                Err(asaroton_store::Error::AlreadyExists(_)) if requested_id.is_none() => {}
                Err(asaroton_store::Error::AlreadyExists(_)) => return Err(Error::user_in_use()),
                Err(e) => return Err(e.into()),
            }
        }
        Err(Error::internal(
            "Could not allocate a free numeric user ID.",
        ))
    }

    /// Check a password for a user. Returns the user if it matches. A user ID whose localpart
    /// contains upper-case letters falls back to the lower-cased form, like Synapse.
    pub async fn check_password(&self, user_id: &UserId, password: &str) -> Result<Option<User>> {
        let asked = Asked::ByName;
        let checked = self
            .verify_password_credential(user_id, password, asked)
            .await?;
        let owner = self.owner_of_password(checked).await?;
        Ok(owner.map(|(user, _)| user))
    }

    /// As [`Self::check_password`], with the version of the password, for a sign-in with a name
    /// that may be an email address. Whoever tries may not learn from it whose address it is, or
    /// if it is anybody's: see [`Asked::ByAddress`]. `None` also when too many wrong passwords were
    /// tried. The caller says no with [`refuse_sign_in`].
    pub async fn check_sign_in(
        &self,
        user_id: &UserId,
        password: &str,
    ) -> Result<Option<(User, i64)>> {
        let asked = Asked::ByAddress;
        let checked = self
            .verify_password_credential(user_id, password, asked)
            .await;
        self.owner_of_password(limited_as_wrong(user_id, checked)?)
            .await
    }

    async fn owner_of_password(
        &self,
        checked: Option<(OwnedUserId, i64)>,
    ) -> Result<Option<(User, i64)>> {
        let Some((user_id, version)) = checked else {
            return Ok(None);
        };
        self.auth.remaining_account_validity(&user_id).await?;
        Ok(self
            .store
            .get_user(&user_id)
            .await?
            .map(|user| (user, version)))
    }

    /// Return the resolved account and the version read alongside the verified hash.
    async fn verify_password_credential(
        &self,
        user_id: &UserId,
        password: &str,
        asked: Asked,
    ) -> Result<Option<(OwnedUserId, i64)>> {
        let mut candidate = user_id.to_owned();
        let mut credential = self.store.get_password_credential(&candidate).await?;
        if credential.is_none()
            && user_id.localpart().chars().any(char::is_uppercase)
            && let Ok(folded) = OwnedUserId::try_from(format!(
                "@{}:{}",
                user_id.localpart().to_lowercase(),
                user_id.server_name()
            ))
        {
            candidate = folded;
            credential = self.store.get_password_credential(&candidate).await?;
        }
        let Some((hash, version)) = credential else {
            return Ok(None);
        };
        let valid = self
            .check_stored_password(&candidate, password, hash, version, asked)
            .await?;
        Ok(valid.then_some((candidate, version)))
    }

    async fn check_stored_password(
        &self,
        user_id: &UserId,
        password: &str,
        hash: String,
        version: i64,
        asked: Asked,
    ) -> Result<bool> {
        // Counted only after the wait: of the requests that wait together, those that may no
        // longer try are told so.
        let _turn = match asked {
            Asked::ByName => Some(self.password_turn(user_id).await),
            Asked::ByAddress => None,
        };
        if let Err(wait) = self.take_password_try(user_id, asked) {
            if matches!(asked, Asked::ByAddress) {
                // The same work as for every other try.
                drop(hash_password_async(password).await?);
            }
            let mut limit = ruma::api::error::LimitExceededErrorData::new();
            limit.retry_after = Some(ruma::api::error::RetryAfter::Delay(wait));
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::LimitExceeded(limit),
                http::StatusCode::TOO_MANY_REQUESTS,
                "Too many wrong passwords for this account: try again later.",
            ));
        }
        let place = password_place().await?;
        let password = password.to_owned();
        let legacy = asaroton_auth::is_bcrypt(&hash);
        let (ok, rehashed) = tokio::task::spawn_blocking(move || {
            let _place = place;
            let ok = verify_password(&hash, &password);
            // A bcrypt hash from an imported Synapse account becomes argon2 once it is known
            // to match.
            let rehashed = (ok && legacy)
                .then(|| hash_password(&password).ok())
                .flatten();
            (ok, rehashed.map(|new| (hash, new)))
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
        if !ok {
            return Ok(false);
        }
        self.password_failures.remove(&(user_id.to_owned(), asked));
        if let Some((old_hash, new_hash)) = rehashed {
            self.store
                .upgrade_password_hash(user_id, &old_hash, &new_hash, version)
                .await?;
        }
        Ok(true)
    }

    /// Counts a check of the account's password as a wrong one, until it turns out right. If it
    /// may not be checked now: how long until it may.
    ///
    /// Counted beforehand, since requests that come together would otherwise all be let through
    /// before the first of them is found wrong.
    fn take_password_try(
        &self,
        user_id: &UserId,
        asked: Asked,
    ) -> std::result::Result<(), std::time::Duration> {
        let now = std::time::Instant::now();
        if self.password_sweep.is_due() {
            self.password_failures.retain(|_, (_, at)| {
                now.duration_since(*at) < PASSWORD_FAILURE_EVERY.mul_f64(PASSWORD_FAILURES_ALLOWED)
            });
        }
        let mut tries = self
            .password_failures
            .entry((user_id.to_owned(), asked))
            .or_insert((PASSWORD_FAILURES_ALLOWED, now));
        let left = password_tries_left(*tries, now);
        if left < 1.0 {
            return Err(PASSWORD_FAILURE_EVERY.mul_f64(1.0 - left));
        }
        *tries = (left - 1.0, now);
        Ok(())
    }

    /// Resolve a login identifier (`@user:server` or bare localpart) to a local user ID.
    pub fn resolve_user_identifier(&self, ident: &str) -> Result<OwnedUserId> {
        if ident.starts_with('@') {
            let uid =
                OwnedUserId::try_from(ident).map_err(|e| Error::invalid_param(e.to_string()))?;
            if uid.server_name() != self.config.server_name {
                return Err(Error::forbidden(
                    "Sign-in failed. Check the account name and password.",
                ));
            }
            Ok(uid)
        } else {
            let lp = ident.to_lowercase();
            OwnedUserId::try_from(format!("@{lp}:{}", self.config.server_name))
                .map_err(|e| Error::invalid_param(e.to_string()))
        }
    }

    /// Create (or reuse) a device and mint tokens for it.
    pub async fn create_session(
        &self,
        user_id: &UserId,
        device_id: Option<OwnedDeviceId>,
        initial_display_name: Option<&str>,
        refreshable: bool,
    ) -> Result<Session> {
        self.issue_session(user_id, None, device_id, initial_display_name, refreshable)
            .await
    }

    /// Sign in with a password that is still current when the session is issued.
    pub async fn login_with_password(
        &self,
        user_id: &UserId,
        password: &str,
        device_id: Option<OwnedDeviceId>,
        initial_display_name: Option<&str>,
        refreshable: bool,
    ) -> Result<Session> {
        let asked = Asked::ByName;
        let checked = self.verify_password_credential(user_id, password, asked);
        let Some((user_id, version)) = checked.await? else {
            return Err(Error::forbidden(
                "Sign-in failed. Check the account name and password.",
            ));
        };
        self.issue_session(
            &user_id,
            Some(version),
            device_id,
            initial_display_name,
            refreshable,
        )
        .await
    }

    /// Sign in as the active owner of an exact verified mailbox. Ownership and the
    /// checked credential version must both still match when the session is written.
    pub async fn login_with_email(
        &self,
        address: &str,
        password: &str,
        device_id: Option<OwnedDeviceId>,
        initial_display_name: Option<&str>,
        refreshable: bool,
    ) -> Result<Session> {
        if self.config.email.is_none() {
            return Err(Error::unknown("Unsupported identifier type."));
        }
        let address = crate::threepid::email_lookup_address(address);
        let begun = tokio::time::Instant::now();
        let Some((user, version)) = self.owner_of_address(&address, password).await? else {
            refuse_sign_in(begun).await;
            return Err(Error::forbidden(
                "Sign-in failed. Check the account name and password.",
            ));
        };
        self.auth.remaining_account_validity(&user).await?;
        let session = Session::mint(
            &user,
            device_id.unwrap_or_else(generate_device_id),
            refreshable,
        );
        self.store
            .create_device_session_for_email(
                session.device_session(initial_display_name),
                &address,
                version,
            )
            .await
            .map_err(session_write_error)?;
        Ok(session)
    }

    /// Whose verified address it is, if the password is theirs.
    async fn owner_of_address(
        &self,
        address: &str,
        password: &str,
    ) -> Result<Option<(OwnedUserId, i64)>> {
        let credential = self.store.get_email_password_credential(address).await?;
        let Some((user, hash, version)) = credential else {
            // The same work as for an address that is somebody's.
            drop(hash_password_async(password).await?);
            return Ok(None);
        };
        let checked = self
            .check_stored_password(&user, password, hash, version, Asked::ByAddress)
            .await
            .map(|valid| valid.then(|| (user.clone(), version)));
        limited_as_wrong(&user, checked)
    }

    async fn issue_session(
        &self,
        user_id: &UserId,
        password_version: Option<i64>,
        device_id: Option<OwnedDeviceId>,
        initial_display_name: Option<&str>,
        refreshable: bool,
    ) -> Result<Session> {
        self.auth.remaining_account_validity(user_id).await?;
        let session = Session::mint(
            user_id,
            device_id.unwrap_or_else(generate_device_id),
            refreshable,
        );
        let device = session.device_session(initial_display_name);
        match password_version {
            Some(version) => {
                self.store
                    .create_device_session_for_password(device, version)
                    .await
            }
            None => self.store.create_device_session(device).await,
        }
        .map_err(session_write_error)?;
        Ok(session)
    }

    /// Issue the OAuth grant for a device and retire its previous tokens together.
    /// A versioned grant carries the credential version recorded at sign-in.
    pub async fn create_oauth_session(
        &self,
        user_id: &UserId,
        device_id: OwnedDeviceId,
        display_name: Option<&str>,
        client_id: &str,
        scope: &str,
        credential_version: Option<i64>,
    ) -> Result<Session> {
        self.auth.remaining_account_validity(user_id).await?;
        let session = Session::mint(user_id, device_id, true);
        let revoked = self
            .store
            .create_oauth_device_session(
                session.device_session(display_name),
                client_id,
                scope,
                credential_version,
            )
            .await;
        self.finish_oauth_session(session, revoked)
    }

    /// Issue the requested administrative grant after rechecking the role, trusted client and
    /// credential version under the account lock.
    pub async fn create_admin_oauth_session(
        &self,
        user_id: &UserId,
        device_id: OwnedDeviceId,
        display_name: Option<&str>,
        client_id: &str,
        scope: &str,
        credential_version: Option<i64>,
    ) -> Result<Session> {
        self.auth.remaining_account_validity(user_id).await?;
        let session = Session::mint(user_id, device_id, true);
        let revoked = self
            .store
            .create_admin_oauth_device_session(
                session.device_session(display_name),
                client_id,
                scope,
                credential_version,
                &self.config.oauth_admin_clients,
            )
            .await;
        self.finish_oauth_session(session, revoked)
    }

    fn finish_oauth_session(
        &self,
        session: Session,
        revoked: asaroton_store::Result<Vec<String>>,
    ) -> Result<Session> {
        for token in revoked.map_err(session_write_error)? {
            self.auth.forget_token(&token);
        }
        Ok(session)
    }

    /// Exchange a refresh token for a new access + refresh token pair.
    ///
    /// If a client retries a refresh after losing the response, return the previously
    /// issued pair. Using either credential from that pair retires the previous one.
    /// The original access token retains its usual expiry until then.
    pub async fn refresh_session(&self, refresh_token: &str) -> Result<Session> {
        if let Some(record) = self.store.get_refresh_token(refresh_token).await? {
            self.auth
                .remaining_account_validity(&record.user_id)
                .await?;
        }
        let rotation = self
            .store
            .rotate_refresh_token(
                refresh_token,
                &generate_token("tsa"),
                &generate_refresh_token(Some(refresh_token)),
                REFRESHABLE_TOKEN_LIFETIME_MS,
            )
            .await
            .map_err(session_write_error)?;
        self.finish_refresh(refresh_token, rotation)
    }

    /// Rotate an administrative client's refresh token. A retry of a lost response must
    /// meet the same current policy as a fresh rotation.
    pub async fn refresh_admin_oauth_session(
        &self,
        refresh_token: &str,
        client_id: &str,
    ) -> Result<Session> {
        if let Some(record) = self.store.get_refresh_token(refresh_token).await? {
            self.auth
                .remaining_account_validity(&record.user_id)
                .await?;
        }
        let rotation = self
            .store
            .rotate_admin_refresh_token(
                refresh_token,
                client_id,
                &generate_token("tsa"),
                &generate_refresh_token(Some(refresh_token)),
                REFRESHABLE_TOKEN_LIFETIME_MS,
                &self.config.oauth_admin_clients,
            )
            .await
            .map_err(session_write_error)?;
        self.finish_refresh(refresh_token, rotation)
    }

    fn finish_refresh(&self, exchanged: &str, rotation: RefreshRotation) -> Result<Session> {
        let tokens = match rotation {
            RefreshRotation::Rotated(tokens) => tokens,
            RefreshRotation::Unknown => {
                return Err(Error::matrix(
                    ruma::api::error::ErrorKind::UnknownToken(unknown_token_data(false)),
                    http::StatusCode::UNAUTHORIZED,
                    "Unknown refresh token.",
                ));
            }
            RefreshRotation::Expired => return Err(Error::forbidden("Refresh token expired.")),
        };
        self.exchanged.add(exchanged);
        for replaced in &tokens.revoked_access_tokens {
            self.auth.forget_token(replaced);
        }
        Ok(Session {
            user_id: tokens.user_id,
            device_id: tokens.device_id,
            access_token: tokens.access_token,
            refresh_token: Some(tokens.refresh_token),
            expires_in_ms: tokens.access_expires_ts.map(|ts| (ts - now_ts()).max(0)),
        })
    }

    /// Invalidate one session (the token's device is deleted too, per spec).
    pub async fn logout(&self, sender: &Sender) -> Result<()> {
        self.store.delete_access_token(&sender.token).await?;
        self.auth.forget_token(&sender.token);
        if let Some(device_id) = &sender.device_id {
            self.delete_device_fully(&sender.user_id, device_id).await?;
        }
        Ok(())
    }

    /// Invalidate every session of the user.
    pub async fn logout_all(&self, user_id: &UserId) -> Result<()> {
        self.delete_all_devices(user_id, None).await
    }

    /// Change a password, optionally logging out every other device.
    pub async fn change_password(
        &self,
        user_id: &UserId,
        new_password: &str,
        logout_others: bool,
        keep_device: Option<&DeviceId>,
        keep_token: Option<&str>,
    ) -> Result<()> {
        let hash = self.hash_new_password(new_password).await?;
        self.store.set_password_hash(user_id, Some(&hash)).await?;
        if logout_others {
            self.store
                .delete_pushers_except_token(user_id, keep_token)
                .await?;
            self.delete_all_devices(user_id, keep_device).await?;
        }
        Ok(())
    }

    /// Ends every session of the user but that of `keep`, and removes the devices with their keys.
    async fn delete_all_devices(&self, user_id: &UserId, keep: Option<&DeviceId>) -> Result<()> {
        let mut gone = Vec::new();
        for d in self.store.list_devices(user_id).await? {
            if Some(d.device_id.as_ref()) != keep {
                self.store.delete_device(user_id, &d.device_id).await?;
                gone.push(d.device_id);
            }
        }
        self.store
            .delete_access_tokens_for_user(user_id, keep)
            .await?;
        self.auth.forget_user(user_id);
        // The sessions have ended: what goes wrong from here on is no reason to say otherwise.
        if let Err(e) = self.remove_keys_of_deleted(user_id, &gone).await {
            tracing::warn!(%user_id, error = %e, "the keys of deleted devices are still there; they are removed at the next start");
        }
        Ok(())
    }

    /// The second half of deleting devices: their keys go, and who has them in a list hears of it.
    async fn remove_keys_of_deleted(
        &self,
        user_id: &UserId,
        devices: &[OwnedDeviceId],
    ) -> Result<()> {
        for device_id in devices {
            self.store.delete_device_keys(user_id, device_id).await?;
        }
        self.devices_were_deleted(user_id, devices).await;
        Ok(())
    }

    /// Announces devices that are gone. What goes wrong here is logged: whatever deleted them has
    /// been done by then.
    async fn devices_were_deleted(&self, user_id: &UserId, devices: &[OwnedDeviceId]) {
        let Some((last, others)) = devices.split_last() else {
            return;
        };
        let announced = async {
            // One message to every other server, whatever the number of devices: they see that
            // they missed the changes before the last one, and fetch the list.
            for device_id in others {
                self.delete_device_notification_settings(user_id, device_id)
                    .await?;
                self.store
                    .add_device_list_change(user_id, Some(device_id))
                    .await?;
            }
            self.device_was_deleted(user_id, last).await
        };
        if let Err(e) = announced.await {
            tracing::warn!(%user_id, devices = devices.len(), error = %e, "could not announce that devices were deleted");
        }
    }

    /// Until 27 December 2026, signing out everywhere and changing the password left the keys of
    /// the devices behind, and nobody was told. Runs at every start: it also finds what a request
    /// left that was going on while its device was deleted.
    pub async fn remove_keys_without_device(&self) -> Result<usize> {
        let mut found: std::collections::BTreeMap<OwnedUserId, Vec<OwnedDeviceId>> =
            std::collections::BTreeMap::new();
        for (user, device) in self.store.keys_without_device().await? {
            if self.is_local(&user) {
                found.entry(user).or_default().push(device);
            }
        }
        let count = found.values().map(Vec::len).sum();
        for (user, devices) in found {
            self.remove_keys_of_deleted(&user, &devices).await?;
            // Every user's change goes to all servers in their rooms.
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        Ok(count)
    }

    /// Finish an email recovery after the browser has claimed its single-use proof.
    pub async fn reset_password_from_email(
        &self,
        user_id: &UserId,
        digest: &str,
        new_password: &str,
        now: i64,
    ) -> Result<bool> {
        let hash = self.hash_new_password(new_password).await?;
        let Some(reset) = self
            .store
            .finish_email_reset(user_id, digest, &hash, now)
            .await?
        else {
            return Ok(false);
        };
        self.pushers_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.cross_signing_reset_allowed.revoke(user_id);
        for token in reset.revoked_access_tokens {
            self.auth.forget_token(&token);
        }
        // The password and device revocations have already committed. A failed
        // notification must not invite the user to retry with their spent code.
        self.devices_were_deleted(user_id, &reset.deleted_devices)
            .await;
        Ok(true)
    }

    /// Deactivate an account: no more logins, all sessions gone, its delayed events cancelled,
    /// its rooms left, its invites rejected and its knocks withdrawn. Every way of deactivating comes here (the
    /// client API, the admin API, MAS).
    pub async fn deactivate(&self, user_id: &UserId) -> Result<()> {
        self.store.deactivate_account(user_id).await?;
        self.auth.forget_user(user_id);
        self.pushers_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // An account that can no longer log in sends nothing more: not a delayed event it
        // scheduled before (tracker #107). A call's delayed leave is not needed either: the
        // leave from the room below ends the call membership as well. Finalising is the same
        // step a cancel takes, so a delayed event the worker is sending right now is not
        // cancelled under it.
        for ev in self.store.delayed_events_for_user(user_id).await? {
            self.store
                .finalise_delayed_event(&ev.delay_id, now_ts())
                .await?;
        }
        // It leaves its rooms, rejects its invites and withdraws its knocks (#108): the spec only asks that it can
        // no longer log in, but a member that will never come back would stay in every member
        // list, and its server among the room's destinations, for good.
        for m in self.store.memberships_for_user(user_id).await? {
            if matches!(
                m.membership,
                ruma::events::room::member::MembershipState::Join
                    | ruma::events::room::member::MembershipState::Invite
                    | ruma::events::room::member::MembershipState::Knock
            ) && let Err(e) = self.leave_room(&m.room_id, user_id, None).await
            {
                tracing::warn!(room_id = %m.room_id, error = %e, "deactivation: could not leave the room");
            }
        }
        Ok(())
    }

    /// Locks or unlocks a local account (Matrix v1.12). Its sessions stay: while it is
    /// locked, every request with them but a logout is refused with `M_USER_LOCKED`, at once,
    /// and they work again when the lock is lifted.
    pub async fn set_locked(&self, user_id: &UserId, locked: bool) -> Result<()> {
        self.store.set_locked(user_id, locked).await?;
        self.auth.forget_user(user_id);
        tracing::info!(%user_id, locked, "account lock changed");
        if locked {
            self.rtc_remove_account(user_id, "account locked").await;
        }
        Ok(())
    }

    /// Suspends a local account or lifts its suspension (Matrix v1.13), at once for its
    /// sessions. What a suspended account may do is decided per request (asaroton-api).
    pub async fn set_suspended(&self, user_id: &UserId, suspended: bool) -> Result<()> {
        self.store.set_suspended(user_id, suspended).await?;
        self.auth.forget_user(user_id);
        tracing::info!(%user_id, suspended, "account suspension changed");
        if suspended {
            self.rtc_remove_account(user_id, "account suspended").await;
        }
        Ok(())
    }

    /// Devices of a user, newest last.
    pub async fn devices(&self, user_id: &UserId) -> Result<Vec<Device>> {
        Ok(self.store.list_devices(user_id).await?)
    }
}

fn session_write_error(error: asaroton_store::Error) -> Error {
    match error {
        asaroton_store::Error::AdminGrantDenied => {
            Error::forbidden("Administrator access is not available for this grant.")
        }
        asaroton_store::Error::StalePasswordCredential => {
            Error::forbidden("Sign-in failed. Check the account name and password.")
        }
        asaroton_store::Error::AccountLocked => asaroton_auth::AuthError::Locked.into(),
        asaroton_store::Error::AccountDeactivated => Error::matrix(
            ruma::api::error::ErrorKind::UserDeactivated,
            http::StatusCode::FORBIDDEN,
            "This account has been deactivated.",
        ),
        error => error.into(),
    }
}

/// What is left at `now` of the wrong passwords that an account may take, given what was left at
/// an earlier moment.
fn password_tries_left((left, at): (f64, std::time::Instant), now: std::time::Instant) -> f64 {
    (left + now.duration_since(at).as_secs_f64() / PASSWORD_FAILURE_EVERY.as_secs_f64())
        .min(PASSWORD_FAILURES_ALLOWED)
}

/// How whoever tries a password names the account. Wrong ones are counted apart: if one way showed
/// what was tried the other way, it would tell whose address it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Asked {
    /// With its name, which is no secret. The checks for an account wait for each other, and too
    /// many wrong ones are told of.
    ByName,
    /// With something that may be an email address. Neither the answer nor its time tells if
    /// there is such an account.
    ByAddress,
}

/// Too many wrong passwords, as one more wrong one: that there is a limit tells that there is an
/// account.
fn limited_as_wrong<T>(user_id: &UserId, checked: Result<Option<T>>) -> Result<Option<T>> {
    match checked {
        Err(Error::Matrix {
            kind: ruma::api::error::ErrorKind::LimitExceeded(_),
            ..
        }) => {
            // The owner of the account is told that the password is wrong too.
            tracing::info!(%user_id, "a sign-in was refused: too many wrong passwords were tried for this account");
            Ok(None)
        }
        checked => checked,
    }
}

/// Waits with the answer to a sign-in that is refused, so that the time it took does not tell
/// whether there is such an account: a hash that came with an import takes longer to check than
/// one of ours, and no check at all no time.
pub async fn refuse_sign_in(begun: tokio::time::Instant) {
    let steps = begun.elapsed().as_secs_f64() / REFUSED_AFTER.as_secs_f64();
    tokio::time::sleep_until(begun + REFUSED_AFTER.mul_f64(steps.floor() + 1.0)).await;
}

/// A place to hash or check a password. The work keeps it until it is done, also when nobody
/// waits for the outcome any more.
pub async fn password_place() -> Result<tokio::sync::SemaphorePermit<'static>> {
    static PLACES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(PASSWORDS_AT_ONCE);
    (PLACES.acquire().await).map_err(|e| Error::internal(e.to_string()))
}

async fn hash_password_async(password: &str) -> Result<String> {
    let password = password.to_owned();
    let place = password_place().await?;
    tokio::task::spawn_blocking(move || {
        let _place = place;
        hash_password(&password)
    })
    .await
    .map_err(|e| Error::internal(e.to_string()))?
    .map_err(|e| Error::internal(e.to_string()))
}

fn unknown_token_data(soft_logout: bool) -> ruma::api::error::UnknownTokenErrorData {
    let mut data = ruma::api::error::UnknownTokenErrorData::new();
    data.soft_logout = soft_logout;
    data
}

impl Services {
    /// Delete a device, its tokens and keys, and announce the device-list change.
    pub async fn delete_device_fully(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        self.store.delete_device(user_id, device_id).await?;
        self.auth.forget_user(user_id);
        self.store.delete_device_keys(user_id, device_id).await?;
        self.device_was_deleted(user_id, device_id).await
    }

    pub(crate) async fn device_was_deleted(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<()> {
        // A failure removing local settings must not suppress the device-list change.
        let settings = self
            .delete_device_notification_settings(user_id, device_id)
            .await;
        self.notify_device_list_change(user_id, Some(device_id))
            .await?;
        settings
    }

    async fn delete_device_notification_settings(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<()> {
        // The device's local notification settings go with it (MSC3890).
        for ty in [
            format!("m.local_notification_settings.{device_id}"),
            format!("org.matrix.msc3890.local_notification_settings.{device_id}"),
        ] {
            if let Some(at) = self.store.delete_account_data(user_id, None, &ty).await? {
                self.wake_when_reportable(
                    asaroton_store::SyncStream::AccountData,
                    at,
                    vec![crate::Notification::User {
                        user_id: user_id.to_owned(),
                    }],
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::uia_request_digest as digest;

    #[test]
    fn a_request_digest_tells_requests_apart() {
        let one = digest("s", &[Some("ab"), Some("c"), None]);
        assert_eq!(one, digest("s", &[Some("ab"), Some("c"), None]));
        for (session, parts) in [
            ("t", [Some("ab"), Some("c"), None]),
            ("s", [Some("a"), Some("bc"), None]),
            ("s", [Some("ab"), Some("c"), Some("")]),
            ("s", [Some("ab"), None, Some("c")]),
        ] {
            assert_ne!(one, digest(session, &parts), "{session} {parts:?}");
        }
    }
}
