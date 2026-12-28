//! `OpenID` tokens: a client asks for one and hands it to a third party, which asks this
//! server over federation who the token belongs to.

use std::time::Duration;

use asaroton_store::{OpenIdOwner, now_ts};
use ruma::{DeviceId, UserId};

use crate::{Error, Result, Services};

/// How long an `OpenID` token stays valid.
pub const OPENID_TOKEN_LIFETIME: Duration = Duration::from_hours(1);

impl Services {
    /// Issues an `OpenID` token for the user, for as long as the device that asked for it is there.
    /// `audience` is the address of the service the token is for, if the client said so; the
    /// services it is shown at can look at it.
    pub async fn create_openid_token(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        audience: Option<&str>,
    ) -> Result<String> {
        let token = asaroton_auth::generate_token("tso");
        let lifetime = i64::try_from(OPENID_TOKEN_LIFETIME.as_millis()).unwrap_or(i64::MAX);
        self.store
            .add_openid_token(&token, user_id, device_id, audience, now_ts() + lifetime)
            .await?;
        Ok(token)
    }

    /// The owner of one of this server's `OpenID` tokens, if it is valid: not expired, its device
    /// not signed out, and its account not deactivated, and neither locked (v1.12) nor suspended
    /// (v1.13), whose tokens prove nothing to widgets, integration managers or calls' SFUs while
    /// it lasts.
    pub async fn openid_token_owner(&self, token: &str) -> Result<Option<OpenIdOwner>> {
        let Some(owner) = self.store.openid_token_owner(token, now_ts()).await? else {
            return Ok(None);
        };
        let usable = self
            .store
            .get_user(&owner.user_id)
            .await?
            .is_none_or(|u| !u.is_deactivated && !u.is_locked && !u.is_suspended);
        Ok(usable.then_some(owner))
    }

    /// The owner of an `OpenID` token, for the federation `openid/userinfo` endpoint.
    pub async fn openid_userinfo(&self, token: &str) -> Result<OpenIdOwner> {
        self.openid_token_owner(token).await?.ok_or_else(|| {
            Error::custom(
                "M_UNKNOWN_TOKEN",
                http::StatusCode::UNAUTHORIZED,
                "Access token unknown or expired.",
            )
        })
    }
}
