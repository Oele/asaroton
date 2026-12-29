//! Verified email and recovery for the embedded OAuth server.

use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use lithostroton::{
    AccountEmail, EmailCode, EmailVerification, HostError, NewSession, Tokens, User,
};

use super::{AsarotonHost, failed, host_error, known_user, language::refused, mail, parse_user};

fn millis(time: SystemTime) -> i64 {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    i64::try_from(since_epoch.as_millis()).unwrap_or(i64::MAX)
}

#[async_trait]
impl AccountEmail for AsarotonHost {
    async fn check_password_versioned(
        &self,
        username: &str,
        password: &str,
    ) -> Result<Option<(User, String)>, HostError> {
        Ok(self
            .password_user(username, password)
            .await?
            .map(|(user, version)| (user, version.to_string())))
    }

    async fn credential_version(&self, user_id: &str) -> Result<Option<String>, HostError> {
        let Some(user) = parse_user(user_id) else {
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

    async fn create_session_versioned(
        &self,
        new: NewSession,
        version: &str,
    ) -> Result<Tokens, HostError> {
        let version = version
            .parse::<i64>()
            .ok()
            .filter(|v| v.to_string() == version)
            .ok_or_else(|| refused("Sign in again."))?;
        self.issue_session(new, Some(version)).await
    }

    async fn addresses(&self, user_id: &str) -> Result<Vec<String>, HostError> {
        let user = known_user(user_id)?;
        self.services
            .store
            .verified_email_addresses(&user)
            .await
            .map_err(failed("listing the email addresses of a user"))
    }

    async fn verified_user(&self, address: &str) -> Result<Option<String>, HostError> {
        let stored = (self.services.email_on_account(address).await)
            .map_err(host_error("looking up an email address"))?;
        let Some(address) = stored else {
            return Ok(None);
        };
        Ok(self
            .services
            .store
            .verified_email_owner(&address)
            .await
            .map_err(failed("looking up an email address"))?
            .map(|user| user.to_string()))
    }

    async fn enqueue_verification(
        &self,
        address: &str,
        purpose: EmailVerification<'_>,
        code: &EmailCode,
    ) -> Result<(), HostError> {
        let permit = self
            .mail
            .as_ref()
            .ok_or(HostError::Unsupported)?
            .reserve()?;
        match purpose {
            EmailVerification::Account(user_id) => {
                let user = known_user(user_id)?;
                if self
                    .services
                    .store
                    .put_email_verification(&user, address, &code.digest(), millis(code.expires_at))
                    .await
                    .map_err(failed("storing the check of an email address"))?
                {
                    permit.send(address, mail::Purpose::Account(user_id), code);
                }
            }
            EmailVerification::Registration => {
                // The registration flow persists its own proof.
                permit.send(address, mail::Purpose::Registration, code);
            }
        }
        Ok(())
    }

    async fn confirm_address(
        &self,
        user_id: &str,
        address: &str,
        digest: &str,
        now: SystemTime,
    ) -> Result<bool, HostError> {
        let Some(user) = parse_user(user_id) else {
            return Ok(false);
        };
        self.services
            .store
            .confirm_email_address(&user, address, digest, millis(now))
            .await
            .map_err(failed("confirming an email address"))
    }

    async fn remove_address(&self, user_id: &str, address: &str) -> Result<(), HostError> {
        let user = known_user(user_id)?;
        self.services
            .store
            .remove_email_address(&user, address)
            .await
            .map_err(|error| match error {
                asaroton_store::Error::Refused(reason) => HostError::Refused(reason),
                error => failed("removing an email address")(error),
            })
    }

    async fn enqueue_reset(&self, address: &str, code: &EmailCode) -> Result<(), HostError> {
        let permit = self
            .mail
            .as_ref()
            .ok_or(HostError::Unsupported)?
            .reserve()?;
        // Not waited for: how long this takes would tell whether the address is on an account.
        let (services, typed, code) = (self.services.clone(), address.to_owned(), code.clone());
        tokio::spawn(async move {
            let until = millis(code.expires_at);
            let address = match services.email_on_account(&typed).await {
                Ok(Some(address)) => address,
                Ok(None) => return,
                Err(e) => {
                    tracing::warn!(error = %e, "could not look up an address for account recovery");
                    return;
                }
            };
            match (services.store)
                .put_email_reset(&address, &code.digest(), until)
                .await
            {
                Ok(true) => permit.send(&address, mail::Purpose::Recovery, &code),
                Ok(false) => {}
                Err(e) => tracing::warn!(error = %e, "could not store a code for account recovery"),
            }
        });
        Ok(())
    }

    async fn claim_reset(
        &self,
        digest: &str,
        now: SystemTime,
    ) -> Result<Option<String>, HostError> {
        Ok(self
            .services
            .store
            .claim_email_reset(digest, millis(now))
            .await
            .map_err(failed("claiming a password reset"))?
            .map(|user| user.to_string()))
    }

    async fn reset_password(
        &self,
        user_id: &str,
        digest: &str,
        new_password: &str,
        now: SystemTime,
    ) -> Result<bool, HostError> {
        let Some(user) = parse_user(user_id) else {
            return Ok(false);
        };
        self.services
            .reset_password_from_email(&user, digest, new_password, millis(now))
            .await
            .map_err(host_error("resetting a password"))
    }
}
