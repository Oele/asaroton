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
//! request, `errcode` of an error answer, `agent` (the client's user agent, shortened), and
//! `client` (its address) only when `logging.request_client_address` is on. The format is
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
pub(crate) async fn middleware(
    State(app): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let began = Instant::now();
    let who = RequestWho::default();
    req.extensions_mut().insert(who.clone());
    let method = req.method().clone();
    let route = match req.extensions().get::<MatchedPath>() {
        Some(matched) => matched.as_str().to_owned(),
        // Not an endpoint of this server: its path as asked (without the query), shortened.
        None => shortened(req.uri().path()),
    };
    let agent = req
        .headers()
        .get(http::header::USER_AGENT)
        .map(|v| shortened(&String::from_utf8_lossy(v.as_bytes())));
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
    let (response, errcode) = if status.is_client_error() || status.is_server_error() {
        with_errcode(response).await
    } else {
        (response, None)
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
        agent = agent.as_deref(),
        client = client.as_deref().map(tracing::field::display),
        "request"
    );
    response
}

/// The Matrix error code of an error answer, read from its JSON body; the answer itself goes
/// on unchanged. Bodies that are not JSON (or not small) are left alone.
async fn with_errcode(response: Response) -> (Response, Option<String>) {
    let is_json = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    let small = body_length(&response).is_some_and(|len| len <= 64 * 1024);
    if !(is_json && small) {
        return (response, None);
    }
    let (parts, body) = response.into_parts();
    match axum::body::to_bytes(body, 64 * 1024).await {
        Ok(bytes) => {
            let errcode = serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|v| v.get("errcode")?.as_str().map(shortened));
            (Response::from_parts(parts, Body::from(bytes)), errcode)
        }
        // The body broke off while it was read: the client gets the same.
        Err(_) => (Response::from_parts(parts, Body::empty()), None),
    }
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
fn shortened(text: &str) -> String {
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
    fn long_text_is_shortened() {
        assert_eq!(shortened("short"), "short");
        assert_eq!(shortened(&"é".repeat(500)).chars().count(), MAX_TEXT);
    }
}
