//! The request log: one line for each request, at INFO under the target `asaroton::request`,
//! so that the server's own log says what was asked, by whom, and how it went, whatever runs in
//! front of it (nginx, another proxy, or nothing). A reverse proxy's access log cannot say who
//! asked (the access token is in a header it does not log) nor which Matrix error came back;
//! this one can, and it is there without a proxy too (tracker #159).
//!
//! A line has, when known: `method`, `route` (the endpoint's path with its parameters left as
//! names, such as `/_matrix/client/v3/rooms/{room_id}/messages`: no room or user IDs, and never
//! the query string, which can carry an access token), `status`, `ms` (until the answer's head
//! was sent: a sync that waits for news counts its wait), `bytes` (the body's announced
//! length), `user` and `device` of a signed-in client or `server` of a signed federation
//! request, `errcode` of an error answer, `detail` (the error text, for `M_UNKNOWN_POS` only:
//! it says why a sync position was not taken), `agent` (the client's user agent, shortened), and
//! `client` (its address) only when `logging.request_client_address` is on. For browser
//! requests, `origin` identifies the web app by scheme, host and port. The format is
//! documented in docs/deployment.md, "The request log"; the watch job reads it.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::{
    body::{Body, HttpBody},
    extract::{ConnectInfo, MatchedPath, Request, State},
    middleware::Next,
    response::Response,
};
use http::{HeaderMap, header};
use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, ServerName, UserId};

use crate::AppState;

/// The `tracing` target of the request log: `asaroton::request=off` in `logging.filter`
/// switches it off.
pub(crate) const TARGET: &str = "asaroton::request";

/// The most characters of a user agent or an unmatched path that a line keeps.
const MAX_TEXT: usize = 120;

/// Who a request came from, as its authentication found: put into the request's extensions
/// by [`middleware`] and filled in where the request is authenticated.
#[derive(Clone, Default)]
pub(crate) struct RequestWho(Arc<Mutex<Who>>);

#[derive(Default)]
enum Who {
    #[default]
    Unknown,
    User {
        user: OwnedUserId,
        device: Option<OwnedDeviceId>,
    },
    Server(OwnedServerName),
}

impl RequestWho {
    /// The request came from this signed-in user, on this device.
    pub(crate) fn user(&self, user: &UserId, device: Option<&DeviceId>) {
        if let Ok(mut who) = self.0.lock() {
            *who = Who::User {
                user: user.to_owned(),
                device: device.map(ToOwned::to_owned),
            };
        }
    }

    /// The request came from this server, by its signature.
    pub(crate) fn server(&self, server: &ServerName) {
        if let Ok(mut who) = self.0.lock() {
            *who = Who::Server(server.to_owned());
        }
    }

    fn take(&self) -> Who {
        self.0
            .lock()
            .map(|mut who| std::mem::take(&mut *who))
            .unwrap_or_default()
    }
}

/// Logs each request when its answer is ready; see the module's documentation.
pub(crate) async fn middleware(State(app): State<AppState>, req: Request, next: Next) -> Response {
    let route = match req.extensions().get::<MatchedPath>() {
        Some(matched) => matched.as_str().to_owned(),
        // Not an endpoint of this server: its path as asked (without the query), shortened.
        None => shortened(req.uri().path()),
    };
    log_request(&app, req, next, route).await
}

/// The embedded authorization server dispatches through an opaque service, so Axum
/// cannot supply its inner `MatchedPath` here. Only public route templates enter the log.
pub(crate) async fn oauth_middleware(
    State((app, prefix)): State<(AppState, Arc<str>)>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    let suffix = match path {
        "/"
        | "/.well-known/oauth-authorization-server"
        | "/.well-known/openid-configuration"
        | "/oauth2/registration"
        | "/oauth2/token"
        | "/oauth2/revoke"
        | "/oauth2/device"
        | "/oauth2/authorize"
        | "/login"
        | "/logout"
        | "/register/captcha"
        | "/recover"
        | "/account/email"
        | "/register"
        | "/register/email"
        | "/consent"
        | "/link"
        | "/assets/style.css"
        | "/account"
        | "/account/"
        | "/account/profile"
        | "/account/identities"
        | "/account/sessions"
        | "/account/session"
        | "/account/sign-out"
        | "/account/password"
        | "/account/deactivate"
        | "/account/cross-signing" => path,
        _ => {
            let mut segments = path.split('/').skip(1);
            match (
                segments.next(),
                segments.next(),
                segments.next(),
                segments.next(),
            ) {
                (Some("rendezvous"), Some(id), None, None) if !id.is_empty() => "/rendezvous/{id}",
                (Some("oidc"), Some(provider), Some("start"), None) if !provider.is_empty() => {
                    "/oidc/{provider}/start"
                }
                (Some("oidc"), Some(provider), Some("callback"), None) if !provider.is_empty() => {
                    "/oidc/{provider}/callback"
                }
                _ => "/{*rest}",
            }
        }
    };
    let route = format!("{prefix}{suffix}");
    log_request(&app, req, next, route).await
}

async fn log_request(app: &AppState, mut req: Request, next: Next, route: String) -> Response {
    let began = Instant::now();
    let who = RequestWho::default();
    req.extensions_mut().insert(who.clone());
    let method = req.method().clone();
    let agent = req
        .headers()
        .get(http::header::USER_AGENT)
        .map(|v| shortened(&String::from_utf8_lossy(v.as_bytes())));
    let origin = web_origin(req.headers());
    let client = app.config.request_log_client_address.then(|| {
        let peer = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(addr)| *addr);
        crate::ratelimit::client_address(
            req.headers(),
            peer,
            app.config.rate_limits.trust_x_forwarded_for,
        )
    });

    let response = next.run(req).await;
    let status = response.status();
    let (response, errcode, detail) = if status.is_client_error() || status.is_server_error() {
        with_errcode(response).await
    } else {
        (response, None, None)
    };
    let bytes = body_length(&response);
    let ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
    let (user, device, server) = match who.take() {
        Who::Unknown => (None, None, None),
        Who::User { user, device } => (Some(user), device, None),
        Who::Server(server) => (None, None, Some(server)),
    };
    tracing::info!(
        target: TARGET,
        %method,
        %route,
        status = status.as_u16(),
        ms,
        bytes,
        user = user.as_ref().map(tracing::field::display),
        device = device.as_ref().map(tracing::field::display),
        server = server.as_ref().map(tracing::field::display),
        errcode = errcode.as_deref().map(tracing::field::display),
        detail = detail.as_deref(),
        agent = agent.as_deref(),
        client = client.as_deref().map(tracing::field::display),
        origin = origin.as_deref(),
        "request"
    );
    response
}

/// Keep only a web origin. A Referer can include room names, query tokens or fragments.
/// An explicit opaque or malformed Origin must not be attributed using another header.
fn web_origin(headers: &HeaderMap) -> Option<String> {
    let is_origin = headers.contains_key(header::ORIGIN);
    let name = if is_origin {
        header::ORIGIN
    } else {
        header::REFERER
    };
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }

    let (scheme, rest) = value.split_once("://")?;
    if !(scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http")) {
        return None;
    }
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty()
        || (is_origin && authority != rest)
        || authority.contains(['@', '\\'])
        || authority.bytes().any(|b| b.is_ascii_whitespace())
    {
        return None;
    }

    let url = reqwest::Url::parse(&format!("{scheme}://{authority}")).ok()?;
    let origin = url.origin().ascii_serialization();
    // A DNS name can occupy 254 bytes, plus the scheme and an optional port.
    (origin.len() <= 268).then_some(origin)
}

/// The Matrix error code of an error answer, read from its JSON body; the answer itself goes
/// on unchanged. Bodies that are not JSON (or not small) are left alone.
async fn with_errcode(response: Response) -> (Response, Option<String>, Option<String>) {
    let is_json = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    let small = body_length(&response).is_some_and(|len| len <= 64 * 1024);
    if !(is_json && small) {
        return (response, None, None);
    }
    let (parts, body) = response.into_parts();
    match axum::body::to_bytes(body, 64 * 1024).await {
        Ok(bytes) => {
            let error = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
            let (errcode, detail) = error.as_ref().map_or((None, None), error_fields);
            (
                Response::from_parts(parts, Body::from(bytes)),
                errcode,
                detail,
            )
        }
        // The body broke off while it was read: the client gets the same.
        Err(_) => (Response::from_parts(parts, Body::empty()), None, None),
    }
}

/// The `errcode` of an error answer, and its text when the code is one whose text this server
/// writes itself and that says nothing of the request's content: `M_UNKNOWN_POS`, whose text
/// tells which of several causes refused a sync position (see the sliding sync connections).
/// Other texts can quote what was asked (an alias, a user ID) and stay out of the log.
fn error_fields(error: &serde_json::Value) -> (Option<String>, Option<String>) {
    let errcode = error.get("errcode").and_then(|c| c.as_str());
    let detail = errcode
        .filter(|c| *c == "M_UNKNOWN_POS")
        .and_then(|_| error.get("error")?.as_str().map(shortened));
    (errcode.map(shortened), detail)
}

/// The length of an answer's body, when it is known before it is sent: from `Content-Length`,
/// or from a body that is all there (most JSON answers, which get their `Content-Length` only
/// when they are sent).
fn body_length(response: &Response) -> Option<u64> {
    response
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| response.body().size_hint().exact())
}

/// At most [`MAX_TEXT`] characters of `text`.
pub(crate) fn shortened(text: &str) -> String {
    text.chars().take(MAX_TEXT).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn who_is_taken_once() {
        let who = RequestWho::default();
        let user = UserId::parse("@alice:example.org").unwrap();
        who.user(&user, Some("PHONE".into()));
        let seen = who.clone();
        assert!(
            matches!(seen.take(), Who::User { user: u, device: Some(d) } if u == user && d == "PHONE")
        );
        assert!(matches!(who.take(), Who::Unknown));
        let server = ServerName::parse("other.example").unwrap();
        who.server(&server);
        assert!(matches!(who.take(), Who::Server(s) if s == server));
    }

    #[test]
    fn only_an_unknown_position_keeps_its_text() {
        let unknown = serde_json::json!({
            "errcode": "M_UNKNOWN_POS",
            "error": "Unknown or expired sliding sync position: no such connection."
        });
        assert_eq!(
            error_fields(&unknown),
            (
                Some("M_UNKNOWN_POS".to_owned()),
                Some("Unknown or expired sliding sync position: no such connection.".to_owned())
            )
        );
        let other = serde_json::json!({"errcode": "M_NOT_FOUND", "error": "#secret:example.org"});
        assert_eq!(error_fields(&other), (Some("M_NOT_FOUND".to_owned()), None));
        assert_eq!(error_fields(&serde_json::json!({})), (None, None));
    }

    #[test]
    fn long_text_is_shortened() {
        assert_eq!(shortened("short"), "short");
        assert_eq!(shortened(&"é".repeat(500)).chars().count(), MAX_TEXT);
    }

    #[test]
    fn browser_origin_is_canonical_and_takes_precedence() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::REFERER,
            "https://CHAT.example:443/rooms/private?token=secret#reply"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            web_origin(&headers).as_deref(),
            Some("https://chat.example")
        );
        headers.insert(header::ORIGIN, "http://[::1]:8080".parse().unwrap());
        assert_eq!(web_origin(&headers).as_deref(), Some("http://[::1]:8080"));
        for invalid in [
            "null",
            "/relative",
            "https:///secret",
            "file://chat.example",
            "https://chat.example/path",
            "https://chat.example?token=secret",
            "https://name:password@chat.example",
            "https://a.example https://b.example",
        ] {
            headers.insert(header::ORIGIN, invalid.parse().unwrap());
            assert_eq!(web_origin(&headers), None, "{invalid}");
        }
        headers.insert(header::ORIGIN, "https://one.example".parse().unwrap());
        headers.append(header::ORIGIN, "https://two.example".parse().unwrap());
        assert_eq!(web_origin(&headers), None);
    }
}
