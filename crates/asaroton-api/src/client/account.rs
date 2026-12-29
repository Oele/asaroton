//! Registration, account management, devices and profiles.

use std::time::Duration;

use asaroton_auth::{
    AuthError, FinishedAnswer, Sender, StageResult, UiaOutcome, uia::VerifiedEmailSession,
};
use asaroton_service::{
    Services,
    account::{
        Registration, check_device_id, check_device_name, registration_invitation_digest,
        uia_request_digest,
    },
    profile::{MAX_PROFILE_BYTES, profile_too_large},
    remote_profiles::Freshness,
};
use asaroton_store::{RegistrationEmail, ThreepidPurpose};
use ruma::api::error::ErrorKind;
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedUserId, UInt,
    api::client::{
        account::{
            add_3pid, change_password, check_registration_token_validity, deactivate, delete_3pid,
            get_3pids, get_username_availability,
            register::{self, RegistrationKind},
            request_3pid_management_token_via_email, request_registration_token_via_email,
            unbind_3pid, whoami,
        },
        device::{
            self, Device, delete_device, delete_devices, get_device, get_devices, update_device,
        },
        profile::{
            get_avatar_url, get_display_name, get_profile, set_avatar_url, set_display_name,
        },
        uiaa::{AuthData, AuthFlow, AuthType, UserIdentifier},
    },
};

use super::admin_support::PAGE_STYLE;
use crate::{AppState, Error, Result, Ruma, RumaResponse};

/// Run UIA for an endpoint that authenticates the *current* user (password change, device
/// deletion, deactivation): the password stage must match the sender. `operation` is the call:
/// the endpoint, with what its path names. Returns the session that is complete.
async fn uia_for_sender(
    services: &Services,
    sender: &Sender,
    operation: &str,
    auth: Option<&AuthData>,
) -> Result<String> {
    let flows = vec![AuthFlow::new(vec![AuthType::Password])];
    let outcome = services
        .uia
        .step(
            operation,
            flows,
            auth,
            Some(sender.user_id.clone()),
            None,
            async |stage, data, user, _| check_stage(services, stage, data, user).await,
        )
        .await;
    match outcome {
        UiaOutcome::Complete { session, .. } => Ok(session),
        UiaOutcome::Incomplete(info) => Err(Error::Uiaa(info)),
        UiaOutcome::Rejected { kind, message } => {
            Err(Error::matrix(kind, http::StatusCode::FORBIDDEN, message))
        }
    }
}

/// UIA for deleting devices, which an application service acting for a user in its namespace
/// skips (v1.17, MSC4190): it has no password to give, and manages its users' devices itself.
async fn uia_unless_appservice(
    services: &Services,
    sender: &Sender,
    operation: &str,
    auth: Option<&AuthData>,
) -> Result<()> {
    if sender.appservice_id.is_some() {
        return Ok(());
    }
    uia_for_sender(services, sender, operation, auth).await?;
    Ok(())
}

/// Validate one UIA stage.
pub(super) async fn check_stage(
    services: &Services,
    stage: AuthType,
    data: &AuthData,
    expected_user: Option<&OwnedUserId>,
) -> StageResult {
    match (stage, data) {
        (AuthType::Dummy, _) => StageResult::Passed { user_id: None },
        (AuthType::Password, AuthData::Password(p)) => {
            let UserIdentifier::Matrix(ident) = &p.identifier else {
                return StageResult::Failed {
                    kind: ErrorKind::Forbidden,
                    message: "Unsupported identifier.".into(),
                };
            };
            let Ok(user_id) = services.resolve_user_identifier(&ident.user).await else {
                return StageResult::Failed {
                    kind: ErrorKind::Forbidden,
                    message: "Sign-in failed. Check the account name and password.".into(),
                };
            };
            if let Some(expected) = expected_user
                && *expected != user_id
            {
                return StageResult::Rejected {
                    kind: ErrorKind::Forbidden,
                    message: "Password does not match the current user.".into(),
                };
            }
            match services.check_password(&user_id, &p.password).await {
                Ok(Some(_)) => StageResult::Passed {
                    user_id: Some(user_id),
                },
                Err(asaroton_service::Error::Matrix {
                    kind: kind @ ErrorKind::LimitExceeded(_),
                    message,
                    ..
                }) => StageResult::Failed { kind, message },
                _ => StageResult::Failed {
                    kind: ErrorKind::Forbidden,
                    message: "Sign-in failed. Check the account name and password.".into(),
                },
            }
        }
        _ => StageResult::Failed {
            kind: ErrorKind::Unrecognized,
            message: "Unsupported authentication stage.".into(),
        },
    }
}

/// `POST /register`. With `inhibit_login` there is no device, and the answer does not mention
/// one: ruma's response always has the key, as `null`.
pub async fn register(
    services: AppState,
    req: Ruma<register::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse as _;
    let answer = register_account(services, req).await?;
    Ok(if answer.device_id.is_some() {
        RumaResponse(answer).into_response()
    } else {
        axum::Json(serde_json::json!({ "user_id": answer.user_id })).into_response()
    })
}

async fn register_account(
    services: AppState,
    req: Ruma<register::v3::Request>,
) -> Result<register::v3::Response> {
    let body = req.body;
    check_device_id(body.device_id.as_deref())?;
    check_device_name(body.initial_device_display_name.as_deref())?;

    // With delegated authentication only appservices register users here.
    if services.mas.is_some() && body.login_type != Some(register::LoginType::ApplicationService) {
        return Err(Error::forbidden(
            "Registration is handled by the authentication service.",
        ));
    }
    // Appservice registration: no UIA, any localpart in the namespace (namespaces come with
    // appservice support in a later phase).
    if body.login_type == Some(register::LoginType::ApplicationService) {
        let Some(sender) = req.sender.as_ref().filter(|s| s.appservice_id.is_some()) else {
            return Err(Error::missing_token());
        };
        let appservice = sender
            .appservice_id
            .as_deref()
            .and_then(|id| services.appservices.by_id(id))
            .ok_or_else(|| Error::forbidden("Unknown appservice."))?;
        // A name of the server's choice would be outside its namespaces.
        let Some(username) = &body.username else {
            return Err(Error::missing_param(
                "An application service has to name the user that it registers.",
            ));
        };
        let candidate = services.validate_localpart(username)?;
        if !services.appservices.may_make_user(&candidate, &appservice) {
            return Err(Error::matrix(
                ErrorKind::Exclusive,
                http::StatusCode::BAD_REQUEST,
                "User ID is not in the appservice's namespace, or another one has it to itself.",
            ));
        }
        let user = services
            .register(Registration {
                localpart: body.username.clone(),
                password: None,
                display_name: body.initial_device_display_name.clone(),
                is_guest: false,
                upgrades_guest: false,
                is_admin: false,
                appservice_id: sender.appservice_id.clone(),
            })
            .await?;
        return finish_registration(&services, user.user_id, &body).await;
    }

    if body.kind == RegistrationKind::Guest {
        if !services.config.allow_guests {
            return Err(Error::forbidden("Guest access is disabled."));
        }
        let user = services
            .register(Registration {
                is_guest: true,
                ..Default::default()
            })
            .await?;
        // Whatever else a guest asks for is ignored, as the specification says.
        let mut request = register::v3::Request::new();
        request
            .initial_device_display_name
            .clone_from(&body.initial_device_display_name);
        return finish_registration(&services, user.user_id, &request).await;
    }

    if !services.config.registration_enabled {
        return Err(Error::forbidden("Registration has been disabled."));
    }

    // A client that did not get the answer repeats the last stage. The account is there by then:
    // it gets the same answer, not a second account or a name that is taken.
    let session = body.auth.as_ref().and_then(AuthData::session);
    let _turn = match session {
        Some(session) => Some(services.uia_turn(session).await),
        None => None,
    };
    let request = session.map(|session| registration_digest(session, &body));
    if let (Some(session), Some(request)) = (session, &request)
        && let Some(FinishedAnswer::Registered(answer)) = services.uia.finished(session, request)
    {
        return Ok(*answer);
    }

    let upgrades_guest = match &body.guest_access_token {
        Some(token) => {
            check_upgrading_guest(&services, token, body.username.as_deref()).await?;
            true
        }
        None => false,
    };

    // Validate the username up front so clients get M_INVALID_USERNAME before UIA.
    if let Some(username) = &body.username
        && !upgrades_guest
        && !services.is_username_available(username).await?
    {
        return Err(Error::matrix(
            ErrorKind::UserInUse,
            http::StatusCode::BAD_REQUEST,
            "That Matrix account name is already in use.",
        ));
    }

    // And that the password will not do, before the stages: they are gone through once.
    if let Some(password) = &body.password {
        services.validate_registration_password(password)?;
    }

    let terms = services.config.registration_terms.as_ref();
    let mut stages = Vec::new();
    if terms.is_some() {
        stages.push(AuthType::Terms);
    }
    if services.config.registration_requires_email {
        stages.push(AuthType::EmailIdentity);
    }
    if services.config.registration_requires_token {
        stages.push(AuthType::RegistrationToken);
    }
    if stages.is_empty() {
        stages.push(AuthType::Dummy);
    }
    let params = terms.map(|terms| {
        serde_json::json!({
            "m.login.terms": {"policies": {"terms": {
                "version": terms.version,
                "en": {"name": "Terms of service", "url": terms.url}
            }}}
        })
    });
    let email_evidence = match &body.auth {
        Some(AuthData::EmailIdentity(data)) if services.config.registration_requires_email => {
            let creds = &data.thirdparty_id_creds;
            let sid = creds.sid.as_str();
            let client_secret = creds.client_secret.as_str();
            services
                .registration_email_validated(sid, client_secret)
                .await?
                .then(|| VerifiedEmailSession {
                    sid: sid.to_owned(),
                    client_secret: client_secret.to_owned(),
                })
        }
        _ => None,
    };
    let mut storage_error = None;
    let outcome = services
        .uia
        .step(
            "register",
            vec![AuthFlow::new(stages)],
            body.auth.as_ref(),
            None,
            params,
            async |stage, auth, _, (session, remaining)| {
                match stage {
                    AuthType::Dummy => Some(StageResult::Passed { user_id: None }),
                    AuthType::Terms => {
                        terms.map(|policy| StageResult::PassedWithEvidence(policy.version.clone()))
                    }
                    AuthType::RegistrationToken => {
                        let AuthData::RegistrationToken(data) = auth else {
                            return StageResult::Failed {
                                kind: ErrorKind::Forbidden,
                                message: "An invitation is required.".into(),
                            };
                        };
                        match registration_claim(&services, &data.token, session, remaining).await {
                            Ok(evidence) => evidence.map(StageResult::PassedWithEvidence),
                            Err(err) => {
                                storage_error = Some(err);
                                None
                            }
                        }
                    }
                    AuthType::EmailIdentity => email_evidence.map(StageResult::PassedWithEmail),
                    _ => None,
                }
                .unwrap_or_else(|| StageResult::Failed {
                    kind: ErrorKind::Forbidden,
                    message: "Registration authentication failed.".into(),
                })
            },
        )
        .await;
    if let Some(err) = storage_error {
        return Err(err);
    }
    let (completed, evidence, email) = match outcome {
        UiaOutcome::Complete {
            session,
            stage_evidence,
            email_session,
            ..
        } => (session, stage_evidence, email_session),
        UiaOutcome::Incomplete(info) => return Err(Error::Uiaa(info)),
        UiaOutcome::Rejected { kind, message } => {
            return Err(Error::matrix(kind, http::StatusCode::FORBIDDEN, message));
        }
    };

    let invitation = evidence
        .get(&AuthType::RegistrationToken)
        .map(String::as_str);
    let registered = match body.password.clone() {
        Some(password) => {
            let registration = Registration {
                localpart: body.username.clone(),
                password: Some(password),
                upgrades_guest,
                ..Registration::default()
            };
            services
                .register_public(
                    registration,
                    invitation,
                    evidence.get(&AuthType::Terms).map(String::as_str),
                    email
                        .as_ref()
                        .map(|proof| RegistrationEmail::ClassicSession {
                            sid: &proof.sid,
                            client_secret: &proof.client_secret,
                        }),
                )
                .await
                .map_err(Error::from)
        }
        None => Err(Error::missing_param("Missing password.")),
    };
    let user = match registered {
        Ok(user) => user,
        Err(e) => {
            release_claim(&services, invitation).await;
            return Err(e);
        }
    };
    let answer = finish_registration(&services, user.user_id, &body).await?;
    if answer.access_token.is_some() {
        services.signed_in_from(&answer.user_id, &req.client);
    }
    // Kept under the ID this server gave out, so not found under one that a client made up:
    // two clients may make up the same.
    if let Some(request) = request {
        services.uia.finish(
            completed,
            request,
            FinishedAnswer::Registered(Box::new(answer.clone())),
        );
    }
    Ok(answer)
}

/// A guest who registers keeps their account, as an ordinary one: they name it, and show with an
/// access token that it is theirs.
async fn check_upgrading_guest(
    services: &Services,
    token: &str,
    username: Option<&str>,
) -> Result<()> {
    let Some(username) = username else {
        return Err(Error::missing_param(
            "A guest who registers has to give the name of the guest account.",
        ));
    };
    let user_id = services.validate_public_localpart(username)?;
    match services.auth.authenticate(token).await {
        Ok(guest) if guest.is_guest && guest.user_id == user_id => Ok(()),
        Err(error @ (AuthError::Store(_) | AuthError::Unavailable(_))) => Err(error.into()),
        // Not the error of the token itself, on which a client would log out.
        Ok(_) | Err(_) => Err(Error::forbidden(
            "That is not an access token of a guest account with this name.",
        )),
    }
}

/// Everything a registration asks for, apart from the authentication itself.
fn registration_digest(session: &str, body: &register::v3::Request) -> [u8; 32] {
    let flag = |on: bool| Some(if on { "1" } else { "0" });
    uia_request_digest(
        session,
        &[
            Some("register"),
            body.username.as_deref(),
            body.password.as_deref(),
            body.device_id.as_ref().map(|d| d.as_str()),
            body.initial_device_display_name.as_deref(),
            flag(body.inhibit_login),
            flag(body.refresh_token),
            body.guest_access_token.as_deref(),
        ],
    )
}

async fn finish_registration(
    services: &Services,
    user_id: OwnedUserId,
    body: &register::v3::Request,
) -> Result<register::v3::Response> {
    let mut resp = register::v3::Response::new(user_id.clone());
    if body.inhibit_login {
        return Ok(resp);
    }
    let session = services
        .create_session(
            &user_id,
            body.device_id.clone(),
            body.initial_device_display_name.as_deref(),
            body.refresh_token,
        )
        .await?;
    resp.access_token = Some(session.access_token);
    resp.device_id = Some(session.device_id);
    resp.refresh_token = session.refresh_token;
    resp.expires_in = session
        .expires_in_ms
        .map(|ms| Duration::from_millis(ms.unsigned_abs()));
    Ok(resp)
}

async fn registration_claim(
    services: &Services,
    token: &str,
    session: &str,
    remaining: std::time::Duration,
) -> Result<Option<String>> {
    if token.is_empty() || token.len() > 64 {
        return Ok(None);
    }
    let digest = registration_invitation_digest(token);
    let session = registration_invitation_digest(session);
    let deadline = asaroton_store::now_ts()
        .saturating_add(i64::try_from(remaining.as_millis()).unwrap_or(i64::MAX));
    match services
        .store
        .reserve_registration_token(&digest, &session, deadline)
        .await?
    {
        Some(accepted) => Ok(accepted.then(|| format!("{digest}:{session}"))),
        None => Ok(services
            .store
            .registration_invitation_valid(&digest)
            .await?
            .then_some(digest)),
    }
}

/// The place that [`registration_claim`] reserved is free again when no account came of it: the
/// next attempt is another session.
async fn release_claim(services: &Services, invitation: Option<&str>) {
    if let Some((digest, session)) = invitation.and_then(|claim| claim.split_once(':'))
        && let Err(error) = (services.store)
            .release_registration_token(digest, session)
            .await
    {
        tracing::warn!(%error, "a place of a registration token stays reserved until its time is up");
    }
}

/// A point-in-time check. Account creation rechecks and consumes the invitation in one transaction.
async fn valid_invitation_digest(services: &Services, token: &str) -> Result<Option<String>> {
    if token.is_empty() || token.len() > 64 {
        return Ok(None);
    }
    let digest = registration_invitation_digest(token);
    let valid = services
        .store
        .registration_invitation_valid(&digest)
        .await?
        || !services
            .store
            .admin_registration_tokens(Some(&digest), Some(true))
            .await?
            .is_empty();
    Ok(valid.then_some(digest))
}

pub async fn registration_token_validity(
    services: AppState,
    req: Ruma<check_registration_token_validity::v1::Request>,
) -> Result<check_registration_token_validity::v1::Response> {
    if !services.config.registration_enabled || services.mas.is_some() {
        return Err(Error::forbidden(
            "Registration is not enabled on this homeserver.",
        ));
    }
    let valid = services.config.registration_requires_token
        && valid_invitation_digest(&services, &req.body.token)
            .await?
            .is_some();
    Ok(check_registration_token_validity::v1::Response::new(valid))
}

pub async fn available(
    services: AppState,
    req: Ruma<get_username_availability::v3::Request>,
) -> Result<get_username_availability::v3::Response> {
    if !services.is_username_available(&req.body.username).await? {
        return Err(Error::matrix(
            ErrorKind::UserInUse,
            http::StatusCode::BAD_REQUEST,
            "Desired user ID is already taken.",
        ));
    }
    Ok(get_username_availability::v3::Response::new(true))
}

pub async fn whoami(
    _services: AppState,
    req: Ruma<whoami::v3::Request>,
) -> Result<whoami::v3::Response> {
    let s = req.sender()?;
    let mut resp = whoami::v3::Response::new(s.user_id.clone(), s.is_guest);
    resp.device_id.clone_from(&s.device_id);
    Ok(resp)
}

/// The email addresses of the account (no phone numbers: this server sends no SMS).
pub async fn get_3pids(
    services: AppState,
    req: Ruma<get_3pids::v3::Request>,
) -> Result<get_3pids::v3::Response> {
    let sender = req.sender()?;
    let threepids = services
        .threepids(&sender.user_id)
        .await?
        .into_iter()
        .map(|t| {
            let ts = |ms: i64| {
                MilliSecondsSinceUnixEpoch(
                    UInt::try_from(u64::try_from(ms).unwrap_or(0)).unwrap_or_default(),
                )
            };
            ruma::thirdparty::ThirdPartyIdentifierInit {
                address: t.address,
                medium: t.medium.as_str().into(),
                validated_at: ts(t.validated_at),
                added_at: ts(t.added_at),
            }
            .into()
        })
        .collect();
    Ok(get_3pids::v3::Response::new(threepids))
}

/// `POST /register/email/requestToken`: mail a local account-registration code.
pub async fn request_registration_email_token(
    services: AppState,
    req: Ruma<request_registration_token_via_email::v3::Request>,
) -> Result<request_registration_token_via_email::v3::Response> {
    let b = &req.body;
    let done = services
        .request_email_token(
            &req.client,
            ThreepidPurpose::Registration,
            b.client_secret.as_str(),
            &b.email,
            u64::from(b.send_attempt),
            b.next_link.as_deref(),
        )
        .await?;
    let sid =
        ruma::OwnedSessionId::try_from(done.sid).map_err(|e| Error::internal(e.to_string()))?;
    let mut resp = request_registration_token_via_email::v3::Response::new(sid);
    resp.submit_url = Some(done.submit_url);
    Ok(resp)
}

/// `POST /account/3pid/email/requestToken`: mail a code for adding an address. This server
/// verifies addresses itself; `id_server` and `id_access_token` are ignored.
pub async fn request_3pid_email_token(
    services: AppState,
    req: Ruma<request_3pid_management_token_via_email::v3::Request>,
) -> Result<request_3pid_management_token_via_email::v3::Response> {
    let b = &req.body;
    let done = services
        .request_email_token(
            &req.client,
            ThreepidPurpose::Add,
            b.client_secret.as_str(),
            &b.email,
            u64::from(b.send_attempt),
            b.next_link.as_deref(),
        )
        .await?;
    let sid =
        ruma::OwnedSessionId::try_from(done.sid).map_err(|e| Error::internal(e.to_string()))?;
    let mut resp = request_3pid_management_token_via_email::v3::Response::new(sid);
    resp.submit_url = Some(done.submit_url);
    Ok(resp)
}

/// `POST /account/3pid/add`: put a confirmed address on the account (the user's password).
pub async fn add_3pid(
    services: AppState,
    req: Ruma<add_3pid::v3::Request>,
) -> Result<add_3pid::v3::Response> {
    let sender = req.sender()?;
    uia_for_sender(
        &services,
        sender,
        "account/3pid/add",
        req.body.auth.as_ref(),
    )
    .await?;
    services
        .add_threepid(
            &sender.user_id,
            req.body.sid.as_str(),
            req.body.client_secret.as_str(),
        )
        .await?;
    Ok(add_3pid::v3::Response::new())
}

/// `POST /account/3pid/delete`: take an address off the account. There is no identity server
/// to unbind it from.
pub async fn delete_3pid(
    services: AppState,
    req: Ruma<delete_3pid::v3::Request>,
) -> Result<delete_3pid::v3::Response> {
    let sender = req.sender()?;
    services
        .delete_threepid(&sender.user_id, req.body.medium.as_str(), &req.body.address)
        .await?;
    Ok(delete_3pid::v3::Response::new(
        ruma::api::client::account::ThirdPartyIdRemovalStatus::NoSupport,
    ))
}

/// `POST /account/3pid/unbind`: there is no identity server, so nothing to unbind.
pub async fn unbind_3pid(
    _services: AppState,
    req: Ruma<unbind_3pid::v3::Request>,
) -> Result<unbind_3pid::v3::Response> {
    req.sender()?;
    Ok(unbind_3pid::v3::Response::new(
        ruma::api::client::account::ThirdPartyIdRemovalStatus::NoSupport,
    ))
}

/// What the button on the page of [`email_token_page`] sends.
const CONFIRMED_ON_PAGE: &[u8] = b"confirm=yes";

/// The link in the mail, with `sid`, `client_secret` and `token` in the query. Mail programs and
/// link previews fetch it too, so it only shows a page: the button on it gives the code back.
pub async fn email_token_page(
    axum::extract::State(services): axum::extract::State<AppState>,
) -> axum::response::Response {
    let server = html_escape::encode_text(services.server_name().as_str());
    email_page(
        http::StatusCode::OK,
        "Confirm your email address",
        &format!(
            "<p>Press the button to confirm that this email address is yours, for an account on \
             {server}.</p>\
             <form method=\"post\"><button name=\"confirm\" value=\"yes\">Confirm</button></form>\
             <p>If you did not ask for this, close this page. Nothing changes then.</p>"
        ),
    )
}

/// The code from the mail, given back by the client (`submit_url`, with `sid`, `client_secret` and
/// `token` as JSON) or by the page of the link (the same in the query), which is answered with a
/// page, or a redirect to the client's `next_link`.
pub async fn submit_3pid_email_token(
    axum::extract::State(services): axum::extract::State<AppState>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let on_page = body == CONFIRMED_ON_PAGE;
    let params: std::collections::HashMap<String, String> = if on_page {
        query
    } else {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(v) => ["sid", "client_secret", "token"]
                .iter()
                .filter_map(|k| {
                    v.get(*k)
                        .and_then(|x| {
                            x.as_str()
                                .map(str::to_owned)
                                .or_else(|| x.as_u64().map(|n| n.to_string()))
                        })
                        .map(|s| ((*k).to_owned(), s))
                })
                .collect(),
            Err(e) => return Error::bad_json(e.to_string()).into_response(),
        }
    };
    let get = |k: &str| params.get(k).map(String::as_str).unwrap_or_default();
    let outcome = services
        .submit_email_token(get("sid"), get("client_secret"), get("token"))
        .await;
    if !on_page {
        return match outcome {
            Ok(_) => axum::Json(serde_json::json!({ "success": true })).into_response(),
            Err(e) => Error::from(e).into_response(),
        };
    }
    match outcome {
        Ok(Some(next)) if next.starts_with("https://") => {
            axum::response::Redirect::to(&next).into_response()
        }
        Ok(_) => email_page(
            http::StatusCode::OK,
            "Your email address is confirmed",
            "<p>You can go back to the app.</p>",
        ),
        Err(e) => email_page(
            http::StatusCode::BAD_REQUEST,
            "Your email address is not confirmed",
            &format!("<p>{}</p>", html_escape::encode_text(&e.to_string())),
        ),
    }
}

fn email_page(status: http::StatusCode, title: &str, content: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    let page = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>{title}</title><style>{PAGE_STYLE}button{{font:inherit;padding:.5rem 1.25rem}}</style>\
         </head><body><main><h1>{title}</h1>{content}</main></body></html>"
    );
    // The button can lead on to the `next_link` of a client, which is elsewhere.
    let policy = "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https:; \
                  frame-ancestors 'none'; base-uri 'none'";
    let headers = [
        (http::header::CACHE_CONTROL, "no-store"),
        (http::header::REFERRER_POLICY, "no-referrer"),
        (http::header::CONTENT_SECURITY_POLICY, policy),
    ];
    (status, headers, axum::response::Html(page)).into_response()
}

pub async fn change_password(
    services: AppState,
    req: Ruma<change_password::v3::Request>,
) -> Result<change_password::v3::Response> {
    let sender = req.sender()?;
    if services.mas.is_some() {
        return Err(Error::forbidden(
            "Passwords are managed by the authentication service.",
        ));
    }
    // Once the password is changed the old one, which a repeated request has in it, is wrong.
    let auth = req.body.auth.as_ref();
    let session = auth.and_then(AuthData::session);
    let _turn = match session {
        Some(session) => Some(services.uia_turn(session).await),
        None => None,
    };
    let request = session.map(|session| {
        let old = match auth {
            Some(AuthData::Password(p)) => Some(p.password.as_str()),
            _ => None,
        };
        uia_request_digest(
            session,
            &[
                Some("account/password"),
                Some(sender.user_id.as_str()),
                old,
                Some(&req.body.new_password),
                Some(if req.body.logout_devices { "1" } else { "0" }),
            ],
        )
    });
    if let (Some(session), Some(request)) = (session, &request)
        && services.uia.finished(session, request).is_some()
    {
        return Ok(change_password::v3::Response::new());
    }
    let completed = uia_for_sender(&services, sender, "account/password", auth).await?;
    services
        .change_password(
            &sender.user_id,
            &req.body.new_password,
            req.body.logout_devices,
            sender.device_id.as_deref(),
            Some(&sender.token),
        )
        .await?;
    if let Some(request) = request {
        services
            .uia
            .finish(completed, request, FinishedAnswer::Done);
    }
    Ok(change_password::v3::Response::new())
}

/// `POST /account/deactivate`. Asaroton binds no address to an identity server, so there is
/// nothing to unbind, and the spec says the answer must then be `success` (tracker #102).
/// (`/account/3pid/delete` and `/account/3pid/unbind` keep `no-support`: their spec has no
/// such rule, and "not able to determine an identity server to unbind from" is the case.)
/// With `erase`, the account is erased too (Matrix v1.10, see `asaroton_service::erasure`).
pub async fn deactivate(
    services: AppState,
    req: Ruma<deactivate::v3::Request>,
) -> Result<deactivate::v3::Response> {
    let sender = req.sender()?;
    // The users that an application service made have no password to confirm it with, and are
    // the service's to manage. Its own user stays for as long as the registration does.
    let is_the_services = match super::rooms::acting_appservice(&services, sender) {
        Some(service) if service.sender != sender.user_id => services
            .store
            .get_user(&sender.user_id)
            .await?
            .is_some_and(|user| user.appservice_id.as_deref() == Some(service.id.as_str())),
        _ => false,
    };
    if !is_the_services {
        uia_for_sender(
            &services,
            sender,
            "account/deactivate",
            req.body.auth.as_ref(),
        )
        .await?;
    }
    services
        .services
        .deactivate(&sender.user_id, req.body.erase)
        .await?;
    Ok(deactivate::v3::Response::new(
        ruma::api::client::account::ThirdPartyIdRemovalStatus::Success,
    ))
}

fn to_api_device(d: asaroton_store::Device) -> Device {
    let mut out = Device::new(d.device_id);
    out.display_name = d.display_name;
    out.last_seen_ip = d.last_seen_ip;
    out.last_seen_ts = d
        .last_seen_ts
        .and_then(|ts| UInt::try_from(ts).ok())
        .map(MilliSecondsSinceUnixEpoch);
    out
}

pub async fn get_devices(
    services: AppState,
    req: Ruma<get_devices::v3::Request>,
) -> Result<get_devices::v3::Response> {
    let devices = services.devices(&req.sender()?.user_id).await?;
    Ok(get_devices::v3::Response::new(
        devices.into_iter().map(to_api_device).collect(),
    ))
}

pub async fn get_device(
    services: AppState,
    req: Ruma<get_device::v3::Request>,
) -> Result<get_device::v3::Response> {
    let d = services
        .store
        .get_device(&req.sender()?.user_id, &req.body.device_id)
        .await?
        .ok_or_else(|| Error::not_found("Device not found."))?;
    Ok(get_device::v3::Response::new(to_api_device(d)))
}

/// `PUT /devices/{deviceId}`: renames a device, or, for an application service, creates it
/// (v1.17, MSC4190), answered with 201.
pub async fn update_device(
    services: AppState,
    req: Ruma<update_device::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse as _;
    let user_id = &req.sender()?.user_id;
    let (device_id, name) = (&req.body.device_id, req.body.display_name.as_deref());
    match services.name_device(user_id, device_id, name).await {
        Ok(()) => Ok(axum::Json(serde_json::json!({})).into_response()),
        Err(asaroton_service::Error::Store(asaroton_store::Error::NotFound(_))) => {
            // Application services create devices for their users this way (v1.17).
            let Some(service) = super::rooms::acting_appservice(&services, req.sender()?) else {
                return Err(Error::not_found("Device not found."));
            };
            check_device_id(Some(device_id))?;
            // The service's own user has no account before its first use.
            services.ensure_appservice_user(&service, user_id).await?;
            services.make_device(user_id, device_id, name).await?;
            Ok((http::StatusCode::CREATED, axum::Json(serde_json::json!({}))).into_response())
        }
        Err(e) => Err(e.into()),
    }
}

pub async fn delete_device(
    services: AppState,
    req: Ruma<delete_device::v3::Request>,
) -> Result<delete_device::v3::Response> {
    let sender = req.sender()?;
    let operation = format!("devices/{}", req.body.device_id);
    uia_unless_appservice(&services, sender, &operation, req.body.auth.as_ref()).await?;
    services
        .delete_devices(&sender.user_id, std::slice::from_ref(&req.body.device_id))
        .await?;
    Ok(delete_device::v3::Response::new())
}

pub async fn delete_devices(
    services: AppState,
    req: Ruma<delete_devices::v3::Request>,
) -> Result<delete_devices::v3::Response> {
    let sender = req.sender()?;
    uia_unless_appservice(&services, sender, "delete_devices", req.body.auth.as_ref()).await?;
    services
        .delete_devices(&sender.user_id, &req.body.devices)
        .await?;
    Ok(delete_devices::v3::Response::new())
}

/// A user as profiles show them. `freshness` is about a user of another server only.
async fn profile_of(
    services: &Services,
    user_id: &OwnedUserId,
    freshness: Freshness,
) -> Result<asaroton_store::User> {
    if !services.is_local(user_id) {
        // Remote profile over federation, mapped into our user shape.
        let v = services.remote_profile(user_id, freshness).await?;
        return Ok(asaroton_store::User {
            user_id: user_id.clone(),
            display_name: v
                .get("displayname")
                .and_then(|d| d.as_str())
                .map(str::to_owned),
            avatar_url: v
                .get("avatar_url")
                .and_then(|d| d.as_str())
                .map(str::to_owned),
            is_admin: false,
            is_guest: false,
            is_deactivated: false,
            is_locked: false,
            is_suspended: false,
            appservice_id: None,
            created_ts: 0,
            credential_version: 0,
            profile_fields: v
                .as_object()
                .map(|o| {
                    o.iter()
                        .filter(|(k, _)| k.as_str() != "displayname" && k.as_str() != "avatar_url")
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                })
                .unwrap_or_default(),
        });
    }
    services
        .local_account(user_id)
        .await?
        .ok_or_else(|| Error::not_found("Profile not found."))
}

pub async fn get_profile(
    services: AppState,
    req: Ruma<get_profile::v3::Request>,
) -> Result<get_profile::v3::Response> {
    let user = profile_of(&services, &req.body.user_id, Freshness::Now).await?;
    let mut resp = get_profile::v3::Response::new();
    if let Some(name) = user.display_name {
        resp.set("displayname".to_owned(), serde_json::Value::String(name));
    }
    if let Some(url) = user.avatar_url {
        resp.set("avatar_url".to_owned(), serde_json::Value::String(url));
    }
    for (k, v) in user.profile_fields {
        resp.set(k, v);
    }
    Ok(resp)
}

/// Custom profile fields (spec v1.16): keys other than `displayname` and `avatar_url`.
const MAX_PROFILE_KEY_LEN: usize = 255;

fn check_profile_key(key: &str) -> Result<()> {
    if key.len() > MAX_PROFILE_KEY_LEN {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::KeyTooLarge,
            http::StatusCode::BAD_REQUEST,
            format!("The name of a profile field can have at most {MAX_PROFILE_KEY_LEN} bytes."),
        ));
    }
    if key.is_empty() || key.contains('\0') {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::BadJson,
            http::StatusCode::BAD_REQUEST,
            "Invalid profile field name.",
        ));
    }
    Ok(())
}

/// `GET /_matrix/client/v3/profile/{userId}/{key}`
pub async fn get_profile_field(
    services: AppState,
    req: Ruma<ruma::api::client::profile::get_profile_field::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let key = req.body.field.to_string();
    // Clients ask for the custom fields of everyone they show, each on its own and again and
    // again. Names and pictures are what a client asks for to show the profile as it is now.
    let freshness = match key.as_str() {
        "displayname" | "avatar_url" => Freshness::Now,
        _ => Freshness::Recent,
    };
    let user = profile_of(&services, &req.body.user_id, freshness).await?;
    let value = match key.as_str() {
        "displayname" => user.display_name.map(serde_json::Value::String),
        "avatar_url" => user.avatar_url.map(serde_json::Value::String),
        k => user.profile_fields.get(k).cloned(),
    };
    let Some(value) = value else {
        return Err(Error::not_found("Profile field not set."));
    };
    let mut resp = axum::Json(serde_json::json!({ key: value })).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

/// `PUT /_matrix/client/v3/profile/{userId}/{key}` (raw: the body is `{key: value}`).
pub async fn set_profile_field(
    axum::extract::State(services): axum::extract::State<AppState>,
    headers: axum::http::HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    axum::extract::Path((user_id, key)): axum::extract::Path<(String, String)>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match set_profile_field_inner(
        &services,
        (&headers, query.as_deref()),
        &user_id,
        &key,
        &body,
    )
    .await
    {
        Ok(()) => {
            let mut resp = axum::Json(serde_json::json!({})).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        Err(e) => e.into_response(),
    }
}

async fn set_profile_field_inner(
    services: &AppState,
    (headers, query): (&axum::http::HeaderMap, Option<&str>),
    user_id: &str,
    key: &str,
    body: &[u8],
) -> Result<()> {
    let sender = crate::extract::authenticate_headers(services, headers, query).await?;
    if sender.shadow_banned {
        return Ok(());
    }
    // Not through the extractor, so not through its suspension check: a suspended account
    // changes no profile field (v1.13).
    if sender.suspended {
        return Err(Error::suspended());
    }
    let user = ruma::OwnedUserId::try_from(user_id)
        .map_err(|_| Error::invalid_param("Invalid user ID."))?;
    if sender.user_id != user {
        return Err(Error::forbidden("Cannot change another user's profile."));
    }
    check_profile_key(key)?;
    if body.len() > MAX_PROFILE_BYTES {
        return Err(profile_too_large("The profile field is larger than 64 KiB.").into());
    }
    crate::extract::check_client_json(body)?;
    let parsed: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| Error::bad_json(e.to_string()))?;
    let Some(value) = parsed.get(key).cloned() else {
        return Err(Error::missing_param(format!("Body must contain `{key}`.")));
    };
    // Setting a field to null clears it, like DELETE does. Stored as a literal null it would
    // read back as a field that exists.
    if value.is_null() {
        return match key {
            "displayname" => Ok(services.set_display_name(&user, None).await?),
            "avatar_url" => Ok(services.set_avatar_url(&user, None).await?),
            _ => Ok(services.set_profile_field(&user, key, None).await?),
        };
    }
    match key {
        "displayname" => {
            let name = value
                .as_str()
                .ok_or_else(|| Error::bad_json("Provide the display name as text."))?;
            services.set_display_name(&user, Some(name)).await?;
        }
        "avatar_url" => {
            let url = value
                .as_str()
                .ok_or_else(|| Error::bad_json("Provide the avatar address as text."))?;
            services.set_avatar_url(&user, Some(url)).await?;
        }
        _ => {
            check_status_field(key, &value)?;
            services.set_profile_field(&user, key, Some(&value)).await?;
        }
    }
    Ok(())
}

/// The status of one's own (MSC4426): `text` of at most 256 bytes and an `emoji` of at most 32,
/// both strings. An emoji of several graphemes (a flag, a family) is fine as long as it fits.
/// Only under the unstable name while the MSC is open: `m.status` is still an ordinary field,
/// which other proposals and tests (Complement's MSC4429 tests) fill with other shapes.
fn check_status_field(key: &str, value: &serde_json::Value) -> Result<()> {
    const MAX_TEXT_BYTES: usize = 256;
    const MAX_EMOJI_BYTES: usize = 32;
    if key != "org.matrix.msc4426.status" {
        return Ok(());
    }
    let field = |name: &str| {
        value
            .get(name)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::bad_json(format!("{key} needs a string `{name}`.")))
    };
    let (text, emoji) = (field("text")?, field("emoji")?);
    for (name, s, max) in [
        ("text", text, MAX_TEXT_BYTES),
        ("emoji", emoji, MAX_EMOJI_BYTES),
    ] {
        if s.len() > max {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::TooLarge,
                http::StatusCode::BAD_REQUEST,
                format!("The status {name} may be at most {max} bytes."),
            ));
        }
    }
    Ok(())
}

/// `DELETE /_matrix/client/v3/profile/{userId}/{key}`
pub async fn delete_profile_field(
    services: AppState,
    req: Ruma<ruma::api::client::profile::delete_profile_field::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot change another user's profile."));
    }
    let key = req.body.field.to_string();
    match key.as_str() {
        "displayname" => services.set_display_name(&sender.user_id, None).await?,
        "avatar_url" => services.set_avatar_url(&sender.user_id, None).await?,
        k => {
            check_profile_key(k)?;
            services.set_profile_field(&sender.user_id, k, None).await?;
        }
    }
    let mut resp = axum::Json(serde_json::json!({})).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

pub async fn get_display_name(
    services: AppState,
    req: Ruma<get_display_name::v3::Request>,
) -> Result<get_display_name::v3::Response> {
    let user = profile_of(&services, &req.body.user_id, Freshness::Now).await?;
    Ok(get_display_name::v3::Response::new(user.display_name))
}

pub async fn set_display_name(
    services: AppState,
    req: Ruma<set_display_name::v3::Request>,
) -> Result<set_display_name::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot change another user's profile."));
    }
    services
        .set_display_name(&sender.user_id, req.body.displayname.as_deref())
        .await?;
    Ok(set_display_name::v3::Response::new())
}

pub async fn get_avatar_url(
    services: AppState,
    req: Ruma<get_avatar_url::v3::Request>,
) -> Result<get_avatar_url::v3::Response> {
    let user = profile_of(&services, &req.body.user_id, Freshness::Now).await?;
    Ok(get_avatar_url::v3::Response::new(
        user.avatar_url.map(ruma::OwnedMxcUri::from),
    ))
}

pub async fn set_avatar_url(
    services: AppState,
    req: Ruma<set_avatar_url::v3::Request>,
) -> Result<set_avatar_url::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot change another user's profile."));
    }
    services
        .set_avatar_url(
            &sender.user_id,
            req.body.avatar_url.as_ref().map(|u| u.as_str()),
        )
        .await?;
    Ok(set_avatar_url::v3::Response::new())
}

/// Unused-import guard for the `device` module alias.
#[allow(dead_code)]
fn _unused(_: Option<device::Device>, _: Option<OwnedDeviceId>) {}
