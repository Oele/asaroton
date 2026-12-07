//! Short-lived, account-scoped cross-signing approvals from reauthentication providers.
use std::time::{Duration, Instant};

use dashmap::DashMap;
use ruma::{OwnedUserId, UserId};

use crate::{Error, Result, Services};

const LIFETIME: Duration = Duration::from_secs(600);

#[derive(Clone, Copy, Debug)]
pub enum ResetAuthority {
    ExternalMas,
    EmbeddedOauth,
}

#[derive(Default)]
pub(crate) struct ResetApprovals(DashMap<OwnedUserId, Instant>);

impl ResetApprovals {
    fn issue(&self, user: &UserId, now: Instant) {
        self.0.insert(user.to_owned(), now + LIFETIME);
    }

    fn take(&self, user: &UserId, now: Instant) -> bool {
        self.0.remove(user).is_some_and(|(_, until)| now < until)
    }

    pub(crate) fn revoke(&self, user: &UserId) {
        self.0.remove(user);
    }
}

impl Services {
    /// An authenticated account-management provider calls this after reauthenticating the
    /// named account. The grant disappears at consumption, expiry, or server restart.
    pub async fn approve_cross_signing_reset(
        &self,
        user: &UserId,
        source: ResetAuthority,
    ) -> Result<i64> {
        if user.server_name() != self.server_name() {
            return Err(Error::invalid_param("The account must be local."));
        }
        let _turn = self.txn_turn(user, None, "cross-signing-write").await;
        let account = self
            .store
            .get_user(user)
            .await?
            .ok_or_else(|| Error::not_found("Unknown local account."))?;
        if account.is_deactivated || account.is_locked {
            return Err(Error::forbidden(
                "This account cannot replace cross-signing keys.",
            ));
        }
        if self
            .store
            .get_cross_signing_key(user, "master")
            .await?
            .is_none()
        {
            return Err(Error::not_found("The account has no existing master key."));
        }
        self.cross_signing_reset_allowed.issue(user, Instant::now());
        let expiry = asaroton_store::now_ts()
            .saturating_add(i64::try_from(LIFETIME.as_millis()).unwrap_or(i64::MAX));
        tracing::info!(target:"asaroton::admin_audit", actor=?source, target_user=%user, expires_ms=expiry, "cross-signing reset approved");
        Ok(expiry)
    }

    pub fn consume_cross_signing_reset(&self, user: &UserId) -> bool {
        self.cross_signing_reset_allowed.take(user, Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ruma::user_id;
    #[test]
    fn approvals_are_account_bound_single_use_and_expire_at_deadline() {
        let grants = ResetApprovals::default();
        let now = Instant::now();
        let first = user_id!("@alice:local.test");
        let second = user_id!("@bob:local.test");
        grants.issue(first, now);
        assert!(!grants.take(second, now));
        assert!(grants.take(first, now));
        assert!(!grants.take(first, now));
        grants.issue(first, now);
        assert!(!grants.take(first, now + LIFETIME));
        grants.issue(second, now);
        grants.revoke(second);
        assert!(!grants.take(second, now));
    }
}
