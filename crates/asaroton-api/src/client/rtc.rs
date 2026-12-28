//! `MatrixRTC` transports (MSC4143) and the `LiveKit` transport (MSC4195), plus `OpenID` tokens.
//!
//! The `/rtc/livekit/*` prefix doubles as the `livekit_service_url` for clients that still
//! use the standalone-service flow: `get_token` and `delegate_delayed_leave` accept either
//! the homeserver-authenticated body or the legacy one carrying an `OpenID` token, and
//! `sfu/get` is the oldest form.

use std::net::SocketAddr;

use asaroton_service::{
    openid::OPENID_TOKEN_LIFETIME,
    rtc::{
        DelegateRequest, FederationGetTokenRequest, GetTokenRequest, LegacyDelegateRequest,
        LegacyGetTokenRequest, LegacySfuRequest, OpenIdToken,
    },
};
use asaroton_store::OpenIdOwner;
use axum::{
    body::Bytes,
    extract::{ConnectInfo, RawQuery, Request, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use ruma::api::client::account::request_openid_token;
use serde_json::{Value, json};

use crate::{
    AppState, Error, Result, Ruma,
    extract::{add_cors, authenticate_headers},
    ratelimit::{count_call, count_call_from, count_call_of},
};

/// The client-side prefix the `LiveKit` endpoints live under.
pub const PREFIX: &str = "/_matrix/client/unstable/io.element.msc4195/rtc/livekit";

fn json_response(v: Value) -> Response {
    let mut resp = axum::Json(v).into_response();
    add_cors(resp.headers_mut());
    resp
}

fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T> {
    let value: Value =
        serde_json::from_slice(body).map_err(|e| Error::not_json(format!("Invalid JSON: {e}")))?;
    serde_json::from_value(value).map_err(|e| Error::bad_json(e.to_string()))
}

fn is_legacy(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body).is_ok_and(|v| v.get("openid_token").is_some())
}

/// Whose request it is that shows an `OpenID` token, counted before and after that is known.
async fn openid_user(
    app: &AppState,
    headers: &HeaderMap,
    addr: SocketAddr,
    token: &OpenIdToken,
) -> Result<OpenIdOwner> {
    count_call_from(app, headers, addr)?;
    let owner = app.rtc_openid_user(token).await?;
    count_call_of(app, &owner.user_id).await?;
    Ok(owner)
}

/// `GET /_matrix/client/{v1,unstable/org.matrix.msc4143}/rtc/transports`
pub async fn transports(
    State(services): State<AppState>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Response {
    let result = async {
        authenticate_headers(&services, &headers, query.as_deref()).await?;
        if !services.has_rtc() {
            return Err(Error::unrecognized("This server offers no RTC transports."));
        }
        let transports = services.rtc_transports();
        Ok::<_, Error>(json!({ "rtc_transports": transports, "transports": transports }))
    }
    .await;
    match result {
        Ok(v) => json_response(v),
        Err(e) => e.into_response(),
    }
}

/// `POST {PREFIX}/get_token`, homeserver-authenticated or legacy.
pub async fn get_token(
    State(services): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let result = async {
        if is_legacy(&body) {
            let req: LegacyGetTokenRequest = parse(&body)?;
            let user = openid_user(&services, &headers, addr, &req.openid_token).await?;
            let token = services.rtc_legacy_get_token(&user, req).await?;
            return Ok(json!({ "url": token.url, "jwt": token.jwt }));
        }
        let sender = authenticate_headers(&services, &headers, query.as_deref()).await?;
        // A suspended account (v1.13) does not join calls: no SFU token.
        if sender.suspended {
            return Err(Error::suspended());
        }
        count_call(&services, &sender).await?;
        let req: GetTokenRequest = parse(&body)?;
        let jwt = services
            .rtc_get_token(&sender.user_id, sender.device_id.as_deref(), req)
            .await?;
        Ok::<_, Error>(json!({ "jwt": jwt }))
    }
    .await;
    match result {
        Ok(v) => json_response(v),
        Err(e) => e.into_response(),
    }
}

/// `POST {PREFIX}/sfu/get`, the oldest legacy form.
pub async fn sfu_get(
    State(services): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        let req: LegacySfuRequest = parse(&body)?;
        let user = openid_user(&services, &headers, addr, &req.openid_token).await?;
        let token = services.rtc_legacy_sfu_get(&user, req).await?;
        Ok::<_, Error>(json!({ "url": token.url, "jwt": token.jwt }))
    }
    .await;
    match result {
        Ok(v) => json_response(v),
        Err(e) => e.into_response(),
    }
}

/// `POST {PREFIX}/delegate_delayed_leave`, homeserver-authenticated or legacy.
pub async fn delegate_delayed_leave(
    State(services): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Response {
    let result = async {
        if is_legacy(&body) {
            let req: LegacyDelegateRequest = parse(&body)?;
            let user = openid_user(&services, &headers, addr, &req.openid_token).await?;
            services.rtc_legacy_delegate(&user.user_id, req).await?;
            return Ok(json!({}));
        }
        let sender = authenticate_headers(&services, &headers, query.as_deref()).await?;
        count_call(&services, &sender).await?;
        let req: DelegateRequest = parse(&body)?;
        services
            .rtc_delegate_delayed_leave(&sender.user_id, req)
            .await?;
        Ok::<_, Error>(json!({}))
    }
    .await;
    match result {
        Ok(v) => json_response(v),
        Err(e) => e.into_response(),
    }
}

/// `POST {PREFIX}/sfu_webhook`: `LiveKit`'s webhook receiver.
pub async fn sfu_webhook(
    State(services): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let auth = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    match services.rtc_webhook(auth, &body).await {
        Ok(()) => json_response(json!({})),
        Err(e) => Error::from(e).into_response(),
    }
}

/// The longest `net.oele.openid_audience`, in bytes: the length of a URL that works everywhere.
const MAX_OPENID_AUDIENCE: usize = 2048;

/// The service a new `OpenID` token is for: `net.oele.openid_audience` in the request's body, which
/// is not in the specification. An error rather than a token for any service when it makes no
/// sense.
fn openid_audience(body: Option<&Value>) -> Result<Option<&str>> {
    match body.and_then(|b| b.get("net.oele.openid_audience")) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if (1..=MAX_OPENID_AUDIENCE).contains(&s.len()) => Ok(Some(s)),
        Some(Value::String(_)) => Err(Error::invalid_param(format!(
            "net.oele.openid_audience must have 1 to {MAX_OPENID_AUDIENCE} bytes."
        ))),
        Some(_) => Err(Error::bad_json(
            "net.oele.openid_audience must be a string.",
        )),
    }
}

/// `POST /_matrix/client/v3/user/{userId}/openid/request_token`
pub async fn request_openid_token(
    services: AppState,
    req: Ruma<request_openid_token::v3::Request>,
) -> Result<request_openid_token::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot request a token for another user."));
    }
    let body = req.json()?;
    let token = services
        .create_openid_token(
            &sender.user_id,
            sender.device_id.as_deref(),
            openid_audience(body.as_ref())?,
        )
        .await?;
    Ok(request_openid_token::v3::Response::new(
        token,
        ruma::authentication::TokenType::Bearer,
        services.config.server_name.clone(),
        OPENID_TOKEN_LIFETIME,
    ))
}

/// The largest request for a call token: it names a room, a member and a proof of who asks.
const MAX_TOKEN_REQUEST: usize = 64 * 1024;

/// `POST /_matrix/federation/{v1,unstable/io.element.msc4195}/rtc/livekit/get_token`
pub async fn federation_get_token(State(app): State<AppState>, request: Request) -> Response {
    let result = async {
        let (parts, body) = request.into_parts();
        let fed = app.fed()?;
        // As for the other requests of servers: who asks comes before what they ask.
        let keys = (fed.origin_keys(&parts.headers).await).map_err(Error::federation_auth)?;
        let (body, _) = crate::extract::federation_body(body, MAX_TOKEN_REQUEST).await?;
        let http_req = http::Request::from_parts(parts, body.as_ref());
        let origin = crate::extract::authenticate_server(fed, keys, &http_req).await?;
        let req: FederationGetTokenRequest = parse(&body)?;
        app.rtc_check_origin(&origin, &req)?;
        count_call_of(&app, &req.user_id).await?;
        let jwt = app.rtc_federation_get_token(&origin, req).await?;
        Ok::<_, Error>(json!({ "jwt": jwt }))
    }
    .await;
    match result {
        Ok(v) => json_response(v),
        Err(e) => e.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_an_openid_token_is_for_is_text_of_a_sensible_length() {
        let read = |v: Value| {
            let body = json!({ "net.oele.openid_audience": v });
            openid_audience(Some(&body))
                .map(|a| a.map(str::to_owned))
                .map_err(|e| e.into_response().status())
        };
        assert!(matches!(openid_audience(None), Ok(None)));
        assert!(matches!(openid_audience(Some(&json!({}))), Ok(None)));
        assert!(matches!(openid_audience(Some(&json!([]))), Ok(None)));
        assert_eq!(read(Value::Null), Ok(None));
        for good in ["https://example.org/livekit/jwt/", &"x".repeat(2048)] {
            assert_eq!(read(good.into()), Ok(Some(good.to_owned())));
        }
        for bad in [
            json!(""),
            json!("x".repeat(2049)),
            json!(1),
            json!(["https://example.org"]),
            json!({}),
        ] {
            assert_eq!(read(bad), Err(http::StatusCode::BAD_REQUEST));
        }
    }
}
