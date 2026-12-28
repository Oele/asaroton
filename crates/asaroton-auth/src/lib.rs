//! Authentication for the Asaroton homeserver: password hashing, access and refresh tokens,
//! resolving tokens to a [`Sender`], and User-Interactive Authentication sessions.
//!
//! MSC3861 (delegating auth to Matrix Authentication Service) plugs in behind the same
//! [`Authenticator`] in a later phase.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod mas;
pub mod password;
mod sweep;
pub mod token;
pub mod uia;

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use asaroton_store::{
    AccessToken, DynStore, OauthAdminAccessState, TokenGrant, has_oauth_admin_scope, now_ts,
};
use ruma::{OwnedDeviceId, OwnedUserId};

pub use password::{hash_password, is_bcrypt, verify_password};
pub use sweep::Sweep;
pub use token::{
    generate_device_id, generate_refresh_token, generate_session_id, generate_token, refresh_line,
};
pub use uia::{FinishedAnswer, RequestDigest, StageResult, UiaOutcome, UiaSessions};

/// Administrative permissions of the credential used for this request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminAccess {
    /// This credential carries no administrative authority, even for an administrative account.
    None,
    /// Only endpoints that historically consult the acting account's current role.
    AccountRoleOnly,
    /// The general server administration API. Role-only endpoints still require the account role.
    ServerAdmin,
}

impl AdminAccess {
    fn from_admin_flag(is_admin: bool) -> Self {
        if is_admin {
            Self::ServerAdmin
        } else {
            Self::AccountRoleOnly
        }
    }

    fn for_ordinary_local_token(grant: &TokenGrant, account_is_admin: bool) -> Self {
        match grant {
            TokenGrant::Classic => Self::from_admin_flag(account_is_admin),
            TokenGrant::LegacyOauth | TokenGrant::Oauth { .. } => Self::None,
        }
    }
}

/// Who is making an authenticated request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sender {
    pub user_id: OwnedUserId,
    /// `None` for appservice senders (and MAS tokens without a device).
    pub device_id: Option<OwnedDeviceId>,
    pub is_guest: bool,
    /// The appservice whose `as_token` this is, if any. Only an `as_token` sets it: the token
    /// of a user an appservice registered is that user's own and gives no appservice powers
    /// (acting as other users with `?user_id=`, UIA-free device deletion, appservice-only
    /// endpoints). Before 2026-11-28 it was copied from the user's record, which let anyone
    /// with such a user's token act as any user in the namespace.
    pub appservice_id: Option<String>,
    /// The access token used (kept for logout).
    pub token: String,
    pub admin_access: AdminAccess,
    /// The account is locked (Matrix v1.12). [`Authenticator::authenticate`] refuses such a
    /// sender; only [`Authenticator::authenticate_allowing_locked`] hands it out, for a logout.
    pub locked: bool,
    /// The account is suspended (Matrix v1.13): what it may still do is decided per request
    /// (asaroton-api's `suspension` module).
    pub suspended: bool,
    pub shadow_banned: bool,
}

impl Sender {
    /// General administrative APIs and their discovery capability.
    pub fn can_administer_server(&self) -> bool {
        !self.shadow_banned && self.admin_access == AdminAccess::ServerAdmin
    }

    /// Server notices and the alias override historically require the current acting user's
    /// local role. An appservice can have selected its namespace user after authentication.
    pub async fn can_use_account_admin_role(
        &self,
        store: &DynStore,
    ) -> asaroton_store::Result<bool> {
        if self.shadow_banned || self.admin_access == AdminAccess::None {
            return Ok(false);
        }
        Ok(store
            .get_user(&self.user_id)
            .await?
            .is_some_and(|u| u.is_admin))
    }
}

/// Why a token was rejected.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("unknown access token")]
    UnknownToken { soft_logout: bool },
    #[error("access token expired")]
    Expired,
    #[error("account validity period ended")]
    AccountExpired,
    #[error("user is deactivated")]
    Deactivated,
    /// The account is locked by a server admin (`M_USER_LOCKED`, a soft logout: the token
    /// stays good for when the lock is lifted).
    #[error("account is locked")]
    Locked,
    #[error("storage error: {0}")]
    Store(#[from] asaroton_store::Error),
    /// The authentication service could not be reached.
    #[error("authentication service unavailable: {0}")]
    Unavailable(String),
}

fn require_personal_session(record: &AccessToken) -> Result<(), AuthError> {
    if record.puppets_user_id.is_some() {
        return Err(AuthError::UnknownToken { soft_logout: false });
    }
    Ok(())
}

/// Nobody is an account that the server uses itself, whatever token there is for it.
fn refuse_servers_own(user: &asaroton_store::User) -> Result<(), AuthError> {
    if user.is_servers_own() {
        return Err(AuthError::UnknownToken { soft_logout: false });
    }
    Ok(())
}

fn live_oauth_admin_session(
    state: Option<OauthAdminAccessState>,
) -> Result<OauthAdminAccessState, AuthError> {
    let state = state.ok_or(AuthError::UnknownToken { soft_logout: false })?;
    if state.expired {
        return Err(AuthError::UnknownToken {
            soft_logout: state.refreshable,
        });
    }
    if state.is_deactivated {
        return Err(AuthError::Deactivated);
    }
    Ok(state)
}

/// How long a validated token is trusted without going back to the store.
const CACHE_TTL: Duration = Duration::from_secs(30);
/// How often a device's last-seen timestamp is written.
const TOUCH_INTERVAL: Duration = Duration::from_secs(60);

type DeviceKey = (OwnedUserId, OwnedDeviceId);
type DeviceTouches = dashmap::DashMap<DeviceKey, Instant>;

/// Reserve one background write per device per interval. Most requests only need a read lock.
fn reserve_touch(touched: &DeviceTouches, key: DeviceKey, now: Instant) -> bool {
    let recent = |last: Instant| now.duration_since(last) < TOUCH_INTERVAL;
    if touched.get(&key).is_some_and(|last| recent(*last)) {
        return false;
    }
    // Another request may have reserved this device since our lookup. Recheck under
    // the entry lock and release it before the caller can scan the map for old keys.
    let entry = touched.entry(key);
    if let dashmap::mapref::entry::Entry::Occupied(last) = &entry
        && recent(*last.get())
    {
        return false;
    }
    entry.insert(now);
    true
}

/// Resolves access tokens to senders.
#[derive(Clone)]
pub struct Authenticator {
    store: DynStore,
    appservices: Vec<AppserviceToken>,
    oauth_admin_clients: Vec<String>,
    /// Delegated authentication: when set, every non-appservice token is introspected.
    mas: Option<Arc<mas::MasClient>>,
    /// Recently validated tokens and until when each is trusted. Logout, device deletion and
    /// account changes drop the affected entries.
    cache: Arc<dashmap::DashMap<String, (Sender, Instant)>>,
    /// Counts the `forget_*` calls. A lookup that a forget overtook may have read the account
    /// as it was before the change (a lock, say): it answers its request but is not cached.
    generation: Arc<AtomicU64>,
    /// When each device's last-seen write was last scheduled.
    touched: Arc<DeviceTouches>,
    cache_sweep: Arc<Sweep>,
    touched_sweep: Arc<Sweep>,
}

impl std::fmt::Debug for Authenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Authenticator")
    }
}

impl Authenticator {
    pub fn new(store: DynStore) -> Self {
        Self {
            store,
            appservices: Vec::new(),
            oauth_admin_clients: Vec::new(),
            mas: None,
            cache: Arc::new(dashmap::DashMap::new()),
            generation: Arc::new(AtomicU64::new(0)),
            touched: Arc::new(dashmap::DashMap::new()),
            cache_sweep: Arc::default(),
            touched_sweep: Arc::default(),
        }
    }

    /// Drops one token from the cache (logout).
    pub fn forget_token(&self, token: &str) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.cache.remove(token);
    }

    /// Drops every cached token of a user (device deletion, deactivation, flag changes).
    pub fn forget_user(&self, user_id: &ruma::UserId) {
        // Counted before the entries go: a lookup that inserts after this sees the new count
        // and takes its entry out again; one that inserted before is removed here.
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.cache.retain(|_, (s, _)| s.user_id != user_id);
    }

    /// Records that a device was seen, writing it to the store at most once a minute.
    fn touch(&self, user_id: &OwnedUserId, device_id: &OwnedDeviceId) {
        let now = Instant::now();
        let key = (user_id.clone(), device_id.clone());
        if !reserve_touch(&self.touched, key, now) {
            return;
        }
        if self.touched_sweep.is_due() {
            self.touched
                .retain(|_, t| now.duration_since(*t) < TOUCH_INTERVAL);
        }
        let store = Arc::clone(&self.store);
        let (u, d) = (user_id.clone(), device_id.clone());
        tokio::spawn(async move {
            let _ = store.touch_device(&u, &d, None, None).await;
        });
    }

    /// Delegate token validation to Matrix Authentication Service.
    #[must_use]
    pub fn with_mas(mut self, mas: Option<Arc<mas::MasClient>>) -> Self {
        self.mas = mas;
        self
    }

    /// Register appservice tokens: a bearer token equal to an `as_token` authenticates as
    /// that appservice's sender user.
    #[must_use]
    pub fn with_appservices(mut self, tokens: Vec<AppserviceToken>) -> Self {
        self.appservices = tokens;
        self
    }

    /// Embedded OAuth clients whose explicitly consented admin scope may authorize a request.
    #[must_use]
    pub fn with_oauth_admin_clients(mut self, clients: Vec<String>) -> Self {
        self.oauth_admin_clients = clients;
        self
    }

    /// The external authentication authority owns its account lifetimes.
    pub async fn remaining_account_validity(
        &self,
        user: &ruma::UserId,
    ) -> Result<Option<Duration>, AuthError> {
        if self.mas.is_some() {
            return Ok(None);
        }
        let Some(deadline) = self.store.account_deadline(user).await? else {
            return Ok(None);
        };
        let left = deadline.saturating_sub(asaroton_store::now_ts());
        if left <= 0 {
            return Err(AuthError::AccountExpired);
        }
        Ok(Some(Duration::from_millis(left.unsigned_abs())))
    }
    /// Look up a bearer token. A locked account's token is refused with
    /// [`AuthError::Locked`] (Matrix v1.12: every request but a logout).
    pub async fn authenticate(&self, token: &str) -> Result<Sender, AuthError> {
        let sender = self.authenticate_allowing_locked(token).await?;
        if sender.locked {
            return Err(AuthError::Locked);
        }
        Ok(sender)
    }

    /// Look up a bearer token, also when its account is locked: for `POST /logout` and
    /// `POST /logout/all`, the requests a locked account may still make. Everything else goes
    /// through [`Self::authenticate`].
    pub async fn authenticate_allowing_locked(&self, token: &str) -> Result<Sender, AuthError> {
        if let Some(a) = (self.appservices.iter()).find(|a| token::same_secret(&a.token, token)) {
            return Ok(Sender {
                user_id: a.user_id.clone(),
                device_id: None,
                is_guest: false,
                appservice_id: Some(a.id.clone()),
                token: token.to_owned(),
                admin_access: AdminAccess::AccountRoleOnly,
                locked: false,
                suspended: false,
                shadow_banned: self.store.is_shadow_banned(&a.user_id).await?,
            });
        }
        let now = Instant::now();
        if let Some(entry) = self.cache.get(token)
            && entry.1 > now
        {
            let sender = entry.0.clone();
            drop(entry);
            if let Some(d) = &sender.device_id {
                self.touch(&sender.user_id, d);
            }
            return Ok(sender);
        }
        let generation = self.generation.load(Ordering::SeqCst);
        let (mut sender, cache_until) = self.authenticate_uncached(token).await?;
        sender.shadow_banned = self.store.is_shadow_banned(&sender.user_id).await?;
        let remaining = self.remaining_account_validity(&sender.user_id).await?;
        let Some(mut valid_until) = cache_until else {
            return Ok(sender);
        };
        if let Some(left) = remaining {
            valid_until = valid_until.min(now + left.min(CACHE_TTL));
        }
        if self.cache_sweep.is_due() {
            self.cache.retain(|_, (_, until)| *until > now);
        }
        self.cache.insert(
            token.to_owned(),
            (sender.clone(), valid_until.min(now + CACHE_TTL)),
        );
        if self.generation.load(Ordering::SeqCst) != generation {
            // Something was forgotten while this was read, perhaps this very account.
            self.cache.remove(token);
        }
        Ok(sender)
    }

    /// Identify the owner of a still-valid local token when requesting their own renewal mail.
    /// The account deadline may have passed. Account locks and token expiry still apply.
    pub async fn renewal_account(&self, token: &str) -> Result<ruma::OwnedUserId, AuthError> {
        if self.mas.is_some() {
            return Err(AuthError::UnknownToken { soft_logout: false });
        }
        let record = self
            .store
            .get_access_token(token)
            .await?
            .ok_or(AuthError::UnknownToken { soft_logout: false })?;
        require_personal_session(&record)?;
        let (sender, _) = self.authenticate_local_token(record).await?;
        if sender.locked {
            return Err(AuthError::Locked);
        }
        Ok(sender.user_id)
    }

    /// Validates a token against the store (or the authentication service); returns the sender
    /// and the latest time it may be cached, or `None` if each request needs a new check.
    async fn authenticate_uncached(
        &self,
        token: &str,
    ) -> Result<(Sender, Option<Instant>), AuthError> {
        let far = Instant::now() + Duration::from_hours(24);
        if let Some(mas) = &self.mas {
            let id = mas.introspect(token).await?;
            let Some(user) = self.store.get_user(&id.user_id).await? else {
                return Err(AuthError::UnknownToken { soft_logout: false });
            };
            refuse_servers_own(&user)?;
            if user.is_deactivated {
                return Err(AuthError::Deactivated);
            }
            if let Some(device_id) = &id.device_id {
                if self
                    .store
                    .get_device(&id.user_id, device_id)
                    .await?
                    .is_none()
                {
                    // The device was removed on the service side: the token is dead.
                    mas.forget(token);
                    return Err(AuthError::UnknownToken { soft_logout: false });
                }
                self.touch(&id.user_id, device_id);
            }
            return Ok((
                Sender {
                    user_id: id.user_id,
                    device_id: id.device_id,
                    is_guest: false,
                    appservice_id: None,
                    token: token.to_owned(),
                    admin_access: AdminAccess::from_admin_flag(id.admin || user.is_admin),
                    locked: user.is_locked,
                    suspended: user.is_suspended,
                    shadow_banned: false,
                },
                Some(far),
            ));
        }
        let Some(t) = self.store.get_access_token(token).await? else {
            return Err(AuthError::UnknownToken { soft_logout: false });
        };
        self.authenticate_local_token(t).await
    }

    async fn authenticate_local_token(
        &self,
        t: AccessToken,
    ) -> Result<(Sender, Option<Instant>), AuthError> {
        let far = Instant::now() + Duration::from_hours(24);
        if let TokenGrant::Oauth { client_id, scope } = &t.grant
            && has_oauth_admin_scope(scope)
        {
            return Ok((
                self.authenticate_oauth_admin_token(&t, client_id).await?,
                None,
            ));
        }
        if let Some(exp) = t.expires_ts
            && exp <= now_ts()
        {
            // Expired tokens from a refreshable session are a soft logout: the client keeps
            // its device and E2EE keys and refreshes.
            return Err(AuthError::UnknownToken {
                soft_logout: t.refresh_token.is_some(),
            });
        }
        let user_id = t
            .puppets_user_id
            .clone()
            .unwrap_or_else(|| t.user_id.clone());
        let user = self.store.get_user(&user_id).await?;
        if let Some(user) = &user {
            refuse_servers_own(user)?;
        }
        let (is_guest, deactivated, is_admin, locked, suspended) = match &user {
            Some(u) => (
                u.is_guest,
                u.is_deactivated,
                u.is_admin,
                u.is_locked,
                u.is_suspended,
            ),
            None => (false, false, false, false, false),
        };
        if deactivated {
            return Err(AuthError::Deactivated);
        }
        if let Some(refresh_token) = &t.refresh_token {
            self.acknowledge_refresh(refresh_token).await?;
        }
        if let Some(device_id) = &t.device_id {
            self.touch(&t.user_id, device_id);
        }
        let valid_until = t.expires_ts.map_or(far, |exp| {
            let left = u64::try_from(exp.saturating_sub(now_ts())).unwrap_or(0);
            Instant::now() + Duration::from_millis(left)
        });
        Ok((
            Sender {
                user_id,
                device_id: t.device_id,
                is_guest,
                appservice_id: None,
                token: t.token,
                admin_access: AdminAccess::for_ordinary_local_token(&t.grant, is_admin),
                locked,
                suspended,

                shadow_banned: false,
            },
            Some(valid_until),
        ))
    }

    async fn authenticate_oauth_admin_token(
        &self,
        token: &AccessToken,
        client_id: &str,
    ) -> Result<Sender, AuthError> {
        let Some(device) = token
            .device_id
            .as_ref()
            .filter(|_| token.puppets_user_id.is_none())
        else {
            return Err(AuthError::UnknownToken { soft_logout: false });
        };
        let read_session = || async {
            live_oauth_admin_session(
                self.store
                    .oauth_admin_access_token_state(
                        &token.token,
                        &token.user_id,
                        device,
                        client_id,
                        &self.oauth_admin_clients,
                    )
                    .await?,
            )
        };
        let mut state = read_session().await?;
        if let Some(refresh_token) = &token.refresh_token {
            self.acknowledge_refresh(refresh_token).await?;
            // A revocation or account change may have completed while acknowledging the refresh.
            state = read_session().await?;
        }
        self.touch(&token.user_id, device);
        Ok(Sender {
            user_id: token.user_id.clone(),
            device_id: Some(device.clone()),
            is_guest: state.is_guest,
            appservice_id: None,
            token: token.token.clone(),
            admin_access: if state.admin_eligible {
                AdminAccess::ServerAdmin
            } else {
                AdminAccess::None
            },
            locked: state.is_locked,
            suspended: state.is_suspended,
            shadow_banned: false,
        })
    }

    // Using the access token acknowledges delivery of the refresh response. Its predecessor
    // and that predecessor's access tokens are no longer needed for a retry.
    async fn acknowledge_refresh(&self, refresh_token: &str) -> Result<(), AuthError> {
        for replaced in self
            .store
            .revoke_refresh_token_predecessor(refresh_token)
            .await?
        {
            self.forget_token(&replaced);
        }
        Ok(())
    }
}

/// An appservice's `as_token`, the appservice it belongs to, and its sender user.
#[derive(Clone, Debug)]
pub struct AppserviceToken {
    pub token: String,
    pub id: String,
    pub user_id: OwnedUserId,
}

#[cfg(test)]
mod touch_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use asaroton_store::{
        AccessToken, DynStore, NewUser, PostgresStore, TokenGrant, UserStore, now_ts,
    };
    use ruma::{device_id, user_id};

    use super::{
        AdminAccess, AuthError, Authenticator, OauthAdminAccessState, live_oauth_admin_session,
    };

    #[test]
    fn renewal_requires_a_personal_session() {
        let mut record = AccessToken {
            grant: TokenGrant::Classic,
            token: String::new(),
            user_id: user_id!("@owner:test").to_owned(),
            device_id: None,
            created_ts: 0,
            expires_ts: None,
            refresh_token: None,
            puppets_user_id: None,
        };
        assert!(super::require_personal_session(&record).is_ok());
        record.puppets_user_id = Some(user_id!("@other:test").to_owned());
        assert!(matches!(
            super::require_personal_session(&record),
            Err(AuthError::UnknownToken { soft_logout: false })
        ));
    }

    #[test]
    fn scoped_session_rejection_uses_the_current_store_state() {
        assert!(matches!(
            live_oauth_admin_session(None),
            Err(AuthError::UnknownToken { soft_logout: false })
        ));
        let mut state = OauthAdminAccessState {
            expired: true,
            refreshable: true,
            is_guest: false,
            is_deactivated: false,
            is_locked: false,
            is_suspended: false,
            admin_eligible: false,
        };
        assert!(matches!(
            live_oauth_admin_session(Some(state)),
            Err(AuthError::UnknownToken { soft_logout: true })
        ));
        state.expired = false;
        state.is_deactivated = true;
        assert!(matches!(
            live_oauth_admin_session(Some(state)),
            Err(AuthError::Deactivated)
        ));
    }

    #[test]
    fn administrative_permissions_follow_the_local_token_grant() {
        assert_eq!(
            AdminAccess::for_ordinary_local_token(&TokenGrant::Classic, true),
            AdminAccess::ServerAdmin
        );
        assert_eq!(
            AdminAccess::for_ordinary_local_token(&TokenGrant::Classic, false),
            AdminAccess::AccountRoleOnly
        );
        let oauth = TokenGrant::Oauth {
            client_id: "native-client".into(),
            scope: "urn:matrix:client:api:* urn:matrix:client:device:MOBILE".into(),
        };
        for grant in [&oauth, &TokenGrant::LegacyOauth] {
            for account_is_admin in [true, false] {
                assert_eq!(
                    AdminAccess::for_ordinary_local_token(grant, account_is_admin),
                    AdminAccess::None
                );
            }
        }
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn oauth_admin_access_follows_current_client_and_account_on_each_request(
        pool: sqlx::PgPool,
    ) {
        use asaroton_store::{NewDeviceSession, OAUTH_ADMIN_SCOPE};

        let store = Arc::new(PostgresStore::from_pool(pool));
        let user = user_id!("@alice:example.org");
        store
            .create_user(NewUser {
                user_id: user.to_owned(),
                password_hash: None,
                display_name: None,
                is_admin: true,
                is_guest: false,
                appservice_id: None,
            })
            .await
            .unwrap();
        let clients = vec!["admin-console".to_owned()];
        let scope =
            format!("urn:matrix:client:api:* urn:matrix:client:device:CONSOLE {OAUTH_ADMIN_SCOPE}");
        store
            .create_admin_oauth_device_session(
                NewDeviceSession {
                    user_id: user,
                    device_id: device_id!("CONSOLE"),
                    display_name: None,
                    access_token: "console-access",
                    access_expires_ts: Some(now_ts() + 60_000),
                    refresh_token: Some("console-refresh"),
                },
                &clients[0],
                &scope,
                None,
                &clients,
            )
            .await
            .unwrap();
        let dyn_store: DynStore = store.clone();
        let auth = Authenticator::new(dyn_store).with_oauth_admin_clients(clients);
        assert!(
            auth.authenticate("console-access")
                .await
                .unwrap()
                .can_administer_server()
        );
        let other_client = auth
            .clone()
            .with_oauth_admin_clients(vec!["other-console".into()]);
        assert!(
            !other_client
                .authenticate("console-access")
                .await
                .unwrap()
                .can_administer_server()
        );

        store.set_admin(user, false).await.unwrap();
        assert_eq!(
            auth.authenticate("console-access")
                .await
                .unwrap()
                .admin_access,
            AdminAccess::None
        );
        store.set_admin(user, true).await.unwrap();
        assert!(
            auth.authenticate("console-access")
                .await
                .unwrap()
                .can_administer_server()
        );
        store.set_suspended(user, true).await.unwrap();
        let suspended = auth.authenticate("console-access").await.unwrap();
        assert!(suspended.suspended && !suspended.can_administer_server());
        store.set_locked(user, true).await.unwrap();
        for authenticator in [&auth, &other_client] {
            assert!(matches!(
                authenticator.authenticate("console-access").await,
                Err(AuthError::Locked)
            ));
            let logout = authenticator
                .authenticate_allowing_locked("console-access")
                .await
                .unwrap();
            assert!(logout.locked && logout.suspended);
            assert_eq!(logout.admin_access, AdminAccess::None);
        }
        store.set_locked(user, false).await.unwrap();
        store
            .delete_devices(user, &[device_id!("CONSOLE").to_owned()], &[])
            .await
            .unwrap();
        for authenticator in [&auth, &other_client] {
            assert!(matches!(
                authenticator
                    .authenticate_allowing_locked("console-access")
                    .await,
                Err(AuthError::UnknownToken { soft_logout: false })
            ));
        }
        assert!(!auth.cache.contains_key("console-access"));
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_lock_or_suspension_shows_once_the_user_is_forgotten(pool: sqlx::PgPool) {
        let store = Arc::new(PostgresStore::from_pool(pool));
        let alice = user_id!("@alice:example.org");
        store
            .create_user(NewUser {
                user_id: alice.to_owned(),
                password_hash: None,
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None,
            })
            .await
            .unwrap();
        store
            .create_device(alice, device_id!("DEV"), None)
            .await
            .unwrap();
        store
            .create_access_token(AccessToken {
                token: "tok".into(),
                user_id: alice.to_owned(),
                device_id: Some(device_id!("DEV").to_owned()),
                created_ts: now_ts(),
                expires_ts: None,
                refresh_token: None,
                puppets_user_id: None,
                grant: TokenGrant::Classic,
            })
            .await
            .unwrap();
        let dyn_store: DynStore = store.clone();
        let auth = Authenticator::new(dyn_store);
        let sender = auth.authenticate("tok").await.unwrap();
        assert!(!sender.locked && !sender.suspended);

        // The sender is cached: a flag changed in the store shows once the user's entries are
        // dropped, which is what the service does with every change.
        store.set_locked(alice, true).await.unwrap();
        assert!(auth.authenticate("tok").await.is_ok(), "the cached sender");
        auth.forget_user(alice);
        assert!(matches!(
            auth.authenticate("tok").await,
            Err(AuthError::Locked)
        ));
        let sender = auth.authenticate_allowing_locked("tok").await.unwrap();
        assert!(sender.locked, "a logout still gets the sender");
        assert!(
            store.get_access_token("tok").await.unwrap().is_some(),
            "a lock leaves the token in place"
        );

        store.set_locked(alice, false).await.unwrap();
        store.set_suspended(alice, true).await.unwrap();
        auth.forget_user(alice);
        let sender = auth.authenticate("tok").await.unwrap();
        assert!(!sender.locked && sender.suspended);
    }
}
