//! Optional account renewal through a verified mailbox on this server.
use std::{sync::Arc, time::Duration};

use asaroton_auth::generate_token;
use asaroton_store::{RenewalMail, RenewalRequest, now_ts};
use ruma::{OwnedUserId, UserId};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::{Error, Result, Services, keep_going::keep_going};

/// The administrator explicitly enrolls individual accounts. Existing accounts keep their lifetime.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenewalPolicy {
    pub period_ms: i64,
    pub renew_before_ms: Option<i64>,
    #[serde(default = "default_link_lifetime")]
    pub link_lifetime_ms: i64,
}

fn default_link_lifetime() -> i64 {
    7 * 24 * 60 * 60 * 1000
}

impl RenewalPolicy {
    pub fn valid(&self) -> bool {
        self.period_ms > 0
            && self.link_lifetime_ms > 0
            && self
                .renew_before_ms
                .is_none_or(|n| n > 0 && n < self.period_ms)
    }
}

fn digest(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

impl Services {
    pub fn renewal_mail_enabled(&self) -> bool {
        self.mas.is_none()
            && self.config.email.is_some()
            && self
                .config
                .account_validity
                .as_ref()
                .and_then(|p| p.renew_before_ms)
                .is_some()
    }

    /// Sends the mail that the user asks for, or says why they get none. It is their own account.
    pub async fn request_renewal(&self, user: &UserId) -> Result<()> {
        let why = match self.send_renewal(user, true).await? {
            RenewalRequest::SendTo(_) => return Ok(()),
            RenewalRequest::NoDeadline => "This account does not expire.",
            RenewalRequest::TooEarly => "This account cannot be renewed yet: it is too early.",
            RenewalRequest::NoAddress => "This account has no email address to send the mail to.",
            RenewalRequest::MailsAreOff => {
                "This account is not renewed by mail: ask the administrator of this server."
            }
            RenewalRequest::AskedBefore(again) => {
                let wait = u64::try_from(again.saturating_sub(now_ts())).unwrap_or(0);
                return Err(Error::limit_exceeded(
                    Duration::from_millis(wait),
                    "The mail was asked for a moment ago. Try again later if it does not come.",
                ));
            }
        };
        Err(Error::invalid_param(why))
    }

    async fn send_renewal(&self, user: &UserId, requested: bool) -> Result<RenewalRequest> {
        let policy = self.renewal_policy()?;
        let before = policy.renew_before_ms.unwrap_or_default();
        let now = now_ts();
        let token = generate_token("renew");
        let hash = digest(&token);
        let claim = RenewalMail {
            digest: &hash,
            now,
            retry_after: now.saturating_add(5 * 60 * 1000),
            expires: now.saturating_add(policy.link_lifetime_ms),
            through: now.saturating_add(before),
            user_requested: requested,
        };
        let request = self.store.reserve_renewal_mail(user, &claim).await?;
        let RenewalRequest::SendTo(recipient) = &request else {
            return Ok(request);
        };
        let base = self.config.public_base_url.trim_end_matches('/');
        let link = format!("{base}/_matrix/client/v3/account_validity/renew?token={token}");
        self.send_mail(
            recipient,
            "Confirm your homeserver account renewal",
            &format!(
                "To extend {user}, open the following link and confirm the renewal.\n\n{link}\n"
            ),
        )
        .await?;
        self.store.renewal_mail_sent(&hash).await?;
        Ok(request)
    }

    fn renewal_policy(&self) -> Result<&RenewalPolicy> {
        (self.config.account_validity.as_ref())
            .filter(|_| self.renewal_mail_enabled())
            .ok_or_else(|| Error::not_found("Account renewal by email is unavailable."))
    }

    pub async fn confirm_renewal(&self, token: &str) -> Result<i64> {
        let policy = self.renewal_policy()?;
        let now = now_ts();
        let next = now.checked_add(policy.period_ms).ok_or_else(|| {
            Error::invalid_param("The configured period exceeds the supported date range.")
        })?;
        let account = if token.is_empty() || token.len() > 256 {
            None
        } else {
            self.store
                .confirm_renewal(&digest(token), now, next)
                .await?
        }
        .ok_or_else(|| {
            Error::invalid_param("This renewal link is invalid, expired or already used.")
        })?;
        let user = OwnedUserId::try_from(account).map_err(|e| Error::internal(e.to_string()))?;
        self.auth.forget_user(&user);
        Ok(next)
    }
}

pub fn start_worker(s: Arc<Services>) {
    if !s.renewal_mail_enabled() {
        return;
    }
    keep_going("reminders to renew accounts", s, |s| async move {
        loop {
            let now = now_ts();
            let before = s
                .config
                .account_validity
                .as_ref()
                .and_then(|p| p.renew_before_ms)
                .unwrap_or_default();
            let mut more = false;
            match s.store.due_renewals(now, now.saturating_add(before)).await {
                Ok(users) => {
                    more = users.len() == 32;
                    for name in users {
                        if let Ok(id) = OwnedUserId::try_from(name)
                            && let Err(error) = s.send_renewal(&id, false).await
                        {
                            tracing::warn!(%error, "account renewal reminder will retry");
                        }
                    }
                }
                Err(error) => tracing::warn!(%error,"reading due account renewals failed"),
            }
            tokio::select! {
                () = s.renewal_wake.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(if more { 1 } else { 60 })) => {}
            }
        }
    });
}
