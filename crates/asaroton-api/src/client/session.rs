//! Login, logout and token refresh.

use std::time::Duration;

use ruma::api::client::{
    session::{
        get_login_types::{self, v3::LoginType},
        login::{self, v3::LoginInfo},
        logout, logout_all, refresh_token,
    },
    uiaa::UserIdentifier,
};

use asaroton_auth::AuthError;
use asaroton_service::account::{check_device_id, check_device_name};

use crate::{AppState, Error, Result, Ruma};

/// With delegated authentication the service handles these endpoints itself (the reverse
/// proxy routes them there); reaching us means they are misrouted.
fn reject_if_delegated(services: &AppState) -> Result<()> {
    if services.mas.is_some() {
        return Err(Error::unrecognized(
            "Logins are handled by the authentication service.",
        ));
    }
    Ok(())
}

pub async fn login_types(
    services: AppState,
    _req: Ruma<get_login_types::v3::Request>,
) -> Result<get_login_types::v3::Response> {
    reject_if_delegated(&services)?;
    Ok(get_login_types::v3::Response::new(vec![
        LoginType::Password(get_login_types::v3::PasswordLoginType::new()),
        LoginType::ApplicationService(get_login_types::v3::ApplicationServiceLoginType::new()),
    ]))
}

pub async fn login(
    services: AppState,
    req: Ruma<login::v3::Request>,
) -> Result<login::v3::Response> {
    reject_if_delegated(&services)?;
    let body = req.body;
    check_device_id(body.device_id.as_deref())?;
    check_device_name(body.initial_device_display_name.as_deref())?;
    let session = match &body.login_info {
        LoginInfo::Password(p) => match &p.identifier {
            Some(UserIdentifier::Matrix(m)) => {
                let user_id = services.resolve_user_identifier(&m.user).await?;
                services
                    .login_with_password(
                        &req.client,
                        &user_id,
                        &p.password,
                        body.device_id,
                        body.initial_device_display_name.as_deref(),
                        body.refresh_token,
                    )
                    .await?
            }
            Some(UserIdentifier::Email(email)) => {
                services
                    .login_with_email(
                        &req.client,
                        &email.address,
                        &p.password,
                        body.device_id,
                        body.initial_device_display_name.as_deref(),
                        body.refresh_token,
                    )
                    .await?
            }
            Some(_) => return Err(Error::unknown("Unsupported identifier type.")),
            None => return Err(Error::bad_json("Missing user identifier.")),
        },
        LoginInfo::ApplicationService(a) => {
            let Some(sender) = req.sender.as_ref().filter(|s| s.appservice_id.is_some()) else {
                return Err(Error::forbidden(
                    "Application service login requires an appservice token.",
                ));
            };
            let appservice = sender
                .appservice_id
                .as_deref()
                .and_then(|id| services.appservices.by_id(id))
                .ok_or_else(|| Error::forbidden("Unknown appservice."))?;
            let ident = match &a.identifier {
                Some(UserIdentifier::Matrix(m)) => m.user.clone(),
                _ => return Err(Error::bad_json("Missing user identifier.")),
            };
            let user_id = services.appservice_user_identifier(&ident).await?;
            let account = services
                .ensure_appservice_user(&appservice, &user_id)
                .await?;
            if account.is_locked {
                return Err(AuthError::Locked.into());
            }
            services
                .create_session(
                    &user_id,
                    body.device_id,
                    body.initial_device_display_name.as_deref(),
                    body.refresh_token,
                )
                .await?
        }
        _ => return Err(Error::unknown("Unsupported login type.")),
    };

    let mut resp =
        login::v3::Response::new(session.user_id, session.access_token, session.device_id);
    resp.refresh_token = session.refresh_token;
    resp.expires_in = session
        .expires_in_ms
        .map(|ms| Duration::from_millis(ms.unsigned_abs()));
    Ok(resp)
}

pub async fn logout(
    services: AppState,
    req: Ruma<logout::v3::Request>,
) -> Result<logout::v3::Response> {
    services.logout(req.sender()?).await?;
    Ok(logout::v3::Response::new())
}

pub async fn logout_all(
    services: AppState,
    req: Ruma<logout_all::v3::Request>,
) -> Result<logout_all::v3::Response> {
    services.logout_all(&req.sender()?.user_id).await?;
    Ok(logout_all::v3::Response::new())
}

pub async fn refresh(
    services: AppState,
    req: Ruma<refresh_token::v3::Request>,
) -> Result<refresh_token::v3::Response> {
    // A locked account's refresh is refused too (v1.12: every request but a logout), before
    // the refresh token is used, so that it still works once the lock is lifted.
    if let Some(rt) = services
        .store
        .get_refresh_token(&req.body.refresh_token)
        .await?
        && services
            .store
            .get_user(&rt.user_id)
            .await?
            .is_some_and(|u| u.is_locked)
    {
        return Err(AuthError::Locked.into());
    }
    let session = services.refresh_session(&req.body.refresh_token).await?;
    let mut resp = refresh_token::v3::Response::new(session.access_token);
    resp.refresh_token = session.refresh_token;
    resp.expires_in_ms = session
        .expires_in_ms
        .map(|ms| Duration::from_millis(ms.unsigned_abs()));
    Ok(resp)
}
