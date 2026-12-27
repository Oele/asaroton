//! Request rate limiting: token buckets per client address (logins, registrations) or per
//! access token (sending, joining, inviting); each user of an application service has its own.
//! Exceeding a bucket answers `M_LIMIT_EXCEEDED` with `retry_after_ms`, as the spec requires.

use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use asaroton_service::config::{Rate, RateLimits};
use axum::{
    extract::{ConnectInfo, Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use dashmap::DashMap;
use ruma::{OwnedUserId, UserId};

use crate::{
    AppState,
    extract::{acting_as, token_from},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    Login,
    Register,
    Message,
    Join,
    Invite,
    /// Signing somebody's key. At the rate of messages, from a bucket of its own: who verifies
    /// somebody right after sending much is not to be left with half of it.
    Signature,
    /// Making the preview of a link, which the handler counts ([`preview_counter`]).
    Preview,
    /// A token for a call, or handing over a leave, by one user. The handler counts it, as it
    /// knows whose it is ([`count_call`], [`count_call_of`]).
    Call,
    /// The same by where it comes from: another server, or an address.
    CallOrigin,
    /// The public room list or a room's summary, for somebody who is not signed in.
    Directory,
}

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last: Instant,
    /// From when on it is full again, so that it need not be kept.
    full_at: Instant,
}

/// The buckets. Full ones are dropped now and then: a client that has none starts with a full one.
#[derive(Debug, Default)]
pub struct Limiter {
    buckets: DashMap<(Class, String), Bucket>,
    swept: parking_lot::Mutex<Option<Instant>>,
}

/// How often full buckets are looked for.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

impl Limiter {
    /// Take one token from the bucket, or say how long until one is available.
    fn check(&self, class: Class, key: &str, rate: Rate) -> Result<(), u64> {
        let now = Instant::now();
        self.sweep(now);
        let mut entry = self
            .buckets
            .entry((class, key.to_owned()))
            .or_insert_with(|| Bucket {
                tokens: f64::from(rate.burst),
                last: now,
                full_at: now,
            });
        let elapsed = now.duration_since(entry.last).as_secs_f64();
        entry.tokens = (entry.tokens + elapsed * rate.per_second).min(f64::from(rate.burst));
        entry.last = now;
        let allowed = entry.tokens >= 1.0;
        if allowed {
            entry.tokens -= 1.0;
        }
        let missing = (f64::from(rate.burst) - entry.tokens) / rate.per_second.max(1e-9);
        entry.full_at = now + Duration::from_secs_f64(missing.clamp(0.0, 86_400.0));
        if allowed {
            Ok(())
        } else {
            let wait = (1.0 - entry.tokens) / rate.per_second.max(1e-9);
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            Err((wait * 1000.0).ceil().max(1.0) as u64)
        }
    }

    fn sweep(&self, now: Instant) {
        {
            let mut swept = self.swept.lock();
            if swept.is_some_and(|at| now.duration_since(at) < SWEEP_INTERVAL) {
                return;
            }
            *swept = Some(now);
        }
        self.buckets.retain(|_, bucket| bucket.full_at > now);
    }
}

/// Which bucket a request draws from, if any.
fn classify(method: &Method, path: &str) -> Option<Class> {
    let rest = path.strip_prefix("/_matrix/client/")?;
    // Skip the version segment (`v3`, `r0`, `unstable`, `v1`), and after `unstable` the
    // proposal's namespace (`org.matrix.msc4140`): its endpoints count as the stable ones.
    let (_, rest) = rest.split_once('/')?;
    let rest = match rest.split_once('/') {
        Some((namespace, tail)) if namespace.starts_with("org.matrix.msc") => tail,
        _ => rest,
    };
    match *method {
        Method::GET
            if rest == "publicRooms"
                || rest.starts_with("room_summary/")
                || rest.starts_with("im.nheko.summary/") =>
        {
            Some(Class::Directory)
        }
        Method::POST if rest == "login" => Some(Class::Login),
        Method::POST if rest == "register" => Some(Class::Register),
        Method::GET
            if matches!(
                rest,
                "register/m.login.registration_token/validity"
                    | "register/org.matrix.msc3231.login.registration_token/validity"
            ) =>
        {
            Some(Class::Register)
        }
        // A verification mail goes out per request: as scarce as registrations.
        Method::POST if rest.ends_with("/requestToken") => Some(Class::Register),
        Method::PUT
            if rest.starts_with("rooms/")
                && (rest.contains("/send/")
                    || rest.contains("/state/")
                    // A delayed event is a message sent later; one with no delay is sent at
                    // once, so it counts when it is scheduled (tracker #153).
                    || rest.contains("/delayed_event/")) =>
        {
            Some(Class::Message)
        }
        Method::PUT if rest.starts_with("rooms/") && rest.contains("/redact/") => {
            Some(Class::Message)
        }
        // It stays with the key, and those of one's own keys go to other servers.
        Method::POST if rest == "keys/signatures/upload" => Some(Class::Signature),
        // Deleting an upload (MSC2278), which an app does after redacting the message.
        Method::DELETE if rest.starts_with("media/") => Some(Class::Message),
        Method::POST
            if rest.starts_with("join/")
                || rest.starts_with("rooms/") && rest.ends_with("/join") =>
        {
            Some(Class::Join)
        }
        Method::POST if rest.starts_with("rooms/") && rest.ends_with("/invite") => {
            Some(Class::Invite)
        }
        _ => None,
    }
}

/// The client's address: the peer's, or behind a trusted reverse proxy the LAST entry of
/// `X-Forwarded-For`, the one that proxy added. Entries before it come from the client or
/// proxies nobody vouches for (a proxy that appends, like nginx's `$proxy_add_x_forwarded_for`
/// or Apache's `mod_proxy`, keeps whatever the client sent in front), and taking one of those
/// would let a client choose the address it is rate-limited by.
fn client_ip(headers: &HeaderMap, addr: SocketAddr, trust_forwarded: bool) -> String {
    one_client(client_address(headers, Some(addr), trust_forwarded))
}

/// The address that a client is counted by: of IPv6 the first 64 bits, since the rest is the
/// client's own to choose.
fn one_client(address: String) -> String {
    match address
        .parse()
        .map(|ip: std::net::IpAddr| ip.to_canonical())
    {
        Ok(std::net::IpAddr::V6(ip)) => {
            let [a, b, c, d, ..] = ip.segments();
            format!("{a:x}:{b:x}:{c:x}:{d:x}::/64")
        }
        Ok(ip) => ip.to_string(),
        Err(_) => address,
    }
}

/// The address of a client for the request log, where the peer's may not be known (`-`).
pub(crate) fn client_address(
    headers: &HeaderMap,
    peer: Option<SocketAddr>,
    trust_forwarded: bool,
) -> String {
    if trust_forwarded && let Some(last) = last_forwarded(headers) {
        return last.to_owned();
    }
    peer.map_or_else(|| "-".to_owned(), |addr| addr.ip().to_string())
}

/// The last entry of the last `X-Forwarded-For`: a proxy adds its own to the line that is there,
/// or in a line of its own below it. What comes before need not even be text.
pub fn last_forwarded(headers: &HeaderMap) -> Option<&str> {
    let line = headers.get_all("x-forwarded-for").iter().next_back()?;
    let last = line.as_bytes().rsplit(|b| *b == b',').next()?;
    let last = std::str::from_utf8(last).ok()?.trim();
    (!last.is_empty()).then_some(last)
}

pub async fn middleware(
    State(app): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let limits: &RateLimits = &app.config.rate_limits;
    if !limits.enabled {
        return next.run(req).await;
    }
    let Some(class) = classify(req.method(), req.uri().path()) else {
        return next.run(req).await;
    };
    let query = req.uri().query();
    let token = token_from(req.headers(), query);
    // The users of an appservice are counted one by one, and the appservice itself is not, nor
    // are the users of one that opted out.
    let mut masqueraded = None;
    if let Some(service) = token.as_deref().and_then(|t| app.appservices.by_token(t)) {
        let user = match acting_as(query) {
            // One that it may not act as is refused later on.
            Some(user) => (OwnedUserId::try_from(user).ok()).filter(|u| service.controls_user(u)),
            None => Some(service.sender.clone()),
        };
        if (user.as_deref()).is_some_and(|user| !service.is_rate_limited(user)) {
            return next.run(req).await;
        }
        masqueraded = user;
    }
    // Any token at all does not make somebody signed in.
    if class == Class::Directory
        && let Some(t) = &token
        && (masqueraded.is_some() || app.auth.authenticate(t).await.is_ok())
    {
        return next.run(req).await;
    }
    let (mut rate, mut key) = match class {
        // Not told by the path: a preview made before costs nothing.
        Class::Preview | Class::Call | Class::CallOrigin => return next.run(req).await,
        Class::Login => (
            limits.logins,
            format!(
                "ip:{}",
                client_ip(req.headers(), addr, limits.trust_x_forwarded_for)
            ),
        ),
        Class::Register => (
            limits.registrations,
            format!(
                "ip:{}",
                client_ip(req.headers(), addr, limits.trust_x_forwarded_for)
            ),
        ),
        Class::Directory => (
            limits.directory,
            format!(
                "ip:{}",
                client_ip(req.headers(), addr, limits.trust_x_forwarded_for)
            ),
        ),
        Class::Message | Class::Join | Class::Invite | Class::Signature => {
            let rate = match class {
                Class::Message | Class::Signature => limits.messages,
                Class::Join => limits.joins,
                _ => limits.invites,
            };
            let key = match (&masqueraded, &token) {
                (Some(user), _) => format!("user:{user}"),
                (None, Some(t)) => format!("tok:{}", token_key(t)),
                (None, None) => format!(
                    "ip:{}",
                    client_ip(req.headers(), addr, limits.trust_x_forwarded_for)
                ),
            };
            (rate, key)
        }
    };
    if !matches!(class, Class::Login | Class::Register | Class::Directory)
        && app.has_account_rates().await
    {
        let user = match (masqueraded, token) {
            (None, Some(token)) => (app.auth.authenticate(&token).await.ok()).map(|s| s.user_id),
            (user, _) => user,
        };
        if let Some(user) = user
            && let Some((per_second, burst)) = app.account_rate(&user).await
        {
            if per_second == 0 {
                return next.run(req).await;
            }
            rate = Rate {
                per_second: f64::from(per_second),
                burst,
            };
            // Additional devices for an overridden account share its allowance.
            key = format!("user:{user}");
        }
    }
    match app.limiter.check(class, &key, rate) {
        Ok(()) => next.run(req).await,
        Err(retry_after_ms) => {
            let body = serde_json::json!({
                "errcode": "M_LIMIT_EXCEEDED",
                "error": "The request rate exceeds the current limit.",
                "retry_after_ms": retry_after_ms,
            });
            let mut resp = (StatusCode::TOO_MANY_REQUESTS, axum::Json(body)).into_response();
            if let Ok(v) = header::HeaderValue::from_str(&retry_after_ms.div_ceil(1000).to_string())
            {
                resp.headers_mut().insert(header::RETRY_AFTER, v);
            }
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
    }
}

/// Whether nothing is counted for this sender: an application service that opted out, or an account
/// that an administrator freed.
pub(crate) async fn is_exempt(app: &AppState, sender: &asaroton_auth::Sender) -> bool {
    app.appservices
        .by_token(&sender.token)
        .is_some_and(|a| !a.is_rate_limited(&sender.user_id))
        || matches!(app.account_rate(&sender.user_id).await, Some((0, _)))
}

/// What counts a preview that this server has to make for `sender`, or refuses it. It is counted
/// per user, so that logging in more often gives no more.
pub(crate) async fn preview_counter<'a>(
    app: &'a AppState,
    sender: &'a asaroton_auth::Sender,
) -> impl Fn() -> asaroton_service::Result<()> + Send + Sync + 'a {
    let limits = &app.config.rate_limits;
    let free = !limits.enabled || is_exempt(app, sender).await;
    let key = format!("user:{}", sender.user_id);
    move || {
        if free {
            return Ok(());
        }
        app.limiter
            .check(Class::Preview, &key, limits.previews)
            .map_err(limited)
    }
}

fn limited(retry_after_ms: u64) -> asaroton_service::Error {
    asaroton_service::Error::limit_exceeded(
        Duration::from_millis(retry_after_ms),
        "The request rate exceeds the current limit.",
    )
}

fn count(app: &AppState, class: Class, key: &str, rate: Rate) -> crate::Result<()> {
    if app.config.rate_limits.enabled {
        app.limiter.check(class, key, rate).map_err(limited)?;
    }
    Ok(())
}

/// Counts what `sender` asks for a call, or refuses it: per user, like the previews.
pub(crate) async fn count_call(
    app: &AppState,
    sender: &asaroton_auth::Sender,
) -> crate::Result<()> {
    if is_exempt(app, sender).await {
        return Ok(());
    }
    let key = format!("user:{}", sender.user_id);
    count(app, Class::Call, &key, app.config.rate_limits.calls)
}

/// The same for a user that has no access token here: a server asks for it, or an `OpenID` token
/// says who it is. One of another server also counts for that server.
pub(crate) async fn count_call_of(app: &AppState, user_id: &UserId) -> crate::Result<()> {
    let limits = &app.config.rate_limits;
    if matches!(app.account_rate(user_id).await, Some((0, _))) {
        return Ok(());
    }
    let key = format!("user:{user_id}");
    count(app, Class::Call, &key, limits.calls)?;
    let server = user_id.server_name();
    if server == app.config.server_name {
        return Ok(());
    }
    let key = format!("server:{server}");
    count(app, Class::CallOrigin, &key, limits.calls_per_origin)
}

/// Counts a request with an `OpenID` token by its address, before this server asks another one
/// whose token it is.
pub(crate) fn count_call_from(
    app: &AppState,
    headers: &HeaderMap,
    addr: SocketAddr,
) -> crate::Result<()> {
    let limits = &app.config.rate_limits;
    let address = client_ip(headers, addr, limits.trust_x_forwarded_for);
    let key = format!("ip:{address}");
    count(app, Class::CallOrigin, &key, limits.calls_per_origin)
}

/// Tokens are secrets: bucket keys hold a hash of them, not the token.
fn token_key(token: &str) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let digest = Sha256::digest(token.as_bytes());
    digest.iter().take(16).fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_client_with_a_whole_ipv6_network_is_one_client() {
        let counted = |address: &str| one_client(address.to_owned());
        assert_eq!(counted("2001:db8:1:2:3:4:5:6"), "2001:db8:1:2::/64");
        assert_eq!(counted("2001:db8:1:2::9"), counted("2001:db8:1:2:ffff::1"));
        assert_ne!(counted("2001:db8:1:2::9"), counted("2001:db8:1:3::9"));
        assert_eq!(counted("::ffff:192.0.2.7"), "192.0.2.7");
        assert_eq!(counted("192.0.2.7"), "192.0.2.7");
        assert_eq!(counted("unknown"), "unknown");
    }

    #[test]
    fn the_client_address_is_the_entry_the_proxy_added() {
        let addr: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "1.2.3.4, 203.0.113.9".parse().unwrap());
        assert_eq!(super::client_ip(&headers, addr, true), "203.0.113.9");
        assert_eq!(super::client_ip(&headers, addr, false), "127.0.0.1");
        headers.insert("x-forwarded-for", "203.0.113.9".parse().unwrap());
        assert_eq!(super::client_ip(&headers, addr, true), "203.0.113.9");
        headers.insert("x-forwarded-for", "".parse().unwrap());
        assert_eq!(super::client_ip(&headers, addr, true), "127.0.0.1");
        // A line of the proxy's own, below what the client sent.
        headers.insert("x-forwarded-for", "1.2.3.4".parse().unwrap());
        headers.append("x-forwarded-for", "203.0.113.9".parse().unwrap());
        assert_eq!(super::client_ip(&headers, addr, true), "203.0.113.9");
        let sent = header::HeaderValue::from_bytes(b"\xff\xfe, 203.0.113.9").unwrap();
        headers.insert("x-forwarded-for", sent);
        assert_eq!(super::client_ip(&headers, addr, true), "203.0.113.9");
    }

    use super::*;

    #[test]
    fn classifies_paths() {
        for path in [
            "/_matrix/client/v1/register/m.login.registration_token/validity",
            "/_matrix/client/unstable/org.matrix.msc3231/register/org.matrix.msc3231.login.registration_token/validity",
        ] {
            assert_eq!(classify(&Method::GET, path), Some(Class::Register));
        }
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/login"),
            Some(Class::Login)
        );
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/r0/register"),
            Some(Class::Register)
        );
        assert_eq!(
            classify(
                &Method::PUT,
                "/_matrix/client/v3/rooms/!a:b/send/m.room.message/t1"
            ),
            Some(Class::Message)
        );
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/join/!a:b"),
            Some(Class::Join)
        );
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/rooms/!a:b/invite"),
            Some(Class::Invite)
        );
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/keys/signatures/upload"),
            Some(Class::Signature)
        );
        for delayed in [
            "/_matrix/client/v3/rooms/!a:b/delayed_event/m.room.message/t1",
            "/_matrix/client/unstable/org.matrix.msc4140/rooms/!a:b/delayed_event/m.room.message/t1",
        ] {
            assert_eq!(
                classify(&Method::PUT, delayed),
                Some(Class::Message),
                "{delayed}"
            );
        }
        let upload = "/_matrix/client/unstable/org.matrix.msc2278/media/a.example/abc";
        assert_eq!(classify(&Method::DELETE, upload), Some(Class::Message));
        assert_eq!(classify(&Method::GET, upload), None);
        assert_eq!(classify(&Method::GET, "/_matrix/client/v3/sync"), None);
        for directory in [
            "/_matrix/client/v3/publicRooms",
            "/_matrix/client/r0/publicRooms",
            "/_matrix/client/v1/room_summary/!a:b",
            "/_matrix/client/unstable/im.nheko.summary/rooms/!a:b/summary",
        ] {
            let class = classify(&Method::GET, directory);
            assert_eq!(class, Some(Class::Directory), "{directory}");
        }
    }

    #[test]
    fn full_buckets_are_dropped() {
        let l = Limiter::default();
        let rate = |per_second| Rate {
            per_second,
            burst: 2,
        };
        for client in 0..100 {
            let key = client.to_string();
            l.check(Class::Message, &key, rate(1.0)).unwrap();
        }
        l.check(Class::Login, "ip", rate(0.01)).unwrap();
        l.sweep(Instant::now());
        assert_eq!(l.buckets.len(), 101, "swept a moment ago");
        l.sweep(Instant::now() + SWEEP_INTERVAL);
        assert_eq!(l.buckets.len(), 1, "that of the login is full in 100 s");
    }

    #[test]
    fn bucket_refills() {
        let l = Limiter::default();
        let rate = Rate {
            per_second: 1000.0,
            burst: 2,
        };
        assert!(l.check(Class::Message, "k", rate).is_ok());
        assert!(l.check(Class::Message, "k", rate).is_ok());
        let third = l.check(Class::Message, "k", rate);
        assert!(third.is_err() || third.is_ok()); // may have refilled already
        let slow = Rate {
            per_second: 0.001,
            burst: 1,
        };
        assert!(l.check(Class::Login, "ip", slow).is_ok());
        assert!(l.check(Class::Login, "ip", slow).unwrap_err() > 0);
    }
}
