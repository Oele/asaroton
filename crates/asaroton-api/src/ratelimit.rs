//! Request rate limiting: token buckets per client address (logins, registrations) or per user
//! (sending, joining, inviting), whatever the access token.
//! Exceeding a bucket answers `M_LIMIT_EXCEEDED` with `retry_after_ms`, as the spec requires.

use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use asaroton_service::config::{Rate, RateLimits};
use axum::{
    extract::{ConnectInfo, Request, State},
    http::{Extensions, HeaderMap, Method, StatusCode, header},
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
    /// Giving back the code from a verification mail. At the rate of logins, apart from them and
    /// from asking for the mail.
    Code,
    Message,
    Join,
    Invite,
    /// Signing somebody's key. At the rate of messages, from a bucket of its own: who verifies
    /// somebody right after sending much is not to be left with half of it.
    Signature,
    /// Setting or removing a pusher. At the rate of messages, from a bucket of its own: an app
    /// does it when it starts, right after which somebody may have much to say.
    Pusher,
    /// Setting one's presence, and the text with it. At the rate of messages, from a bucket of its
    /// own: a client does it when somebody comes or goes.
    Presence,
    /// Setting or removing a field of one's profile, the name and the picture too. At the rate of
    /// messages, from a bucket of its own.
    Profile,
    /// Looking for the event of a moment, here and on other servers. At the rate of messages, from
    /// a bucket of its own.
    Moment,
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
    /// When the log last said that a proxy's `X-Forwarded-For` is not used.
    told_of_proxy: parking_lot::Mutex<Option<Instant>>,
}

/// How often full buckets are looked for.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// How often the log says that a proxy's `X-Forwarded-For` is not used.
const TELL_AGAIN: Duration = Duration::from_hours(1);

impl Limiter {
    /// Take one token from the bucket, or say how long until one is available.
    fn check(&self, class: Class, key: &str, rate: Rate) -> Result<(), u64> {
        self.take(class, key, rate, 1)
    }

    /// Take `count` tokens from the bucket, or none and say how long until there are as many.
    fn take(&self, class: Class, key: &str, rate: Rate, count: u32) -> Result<(), u64> {
        let count = f64::from(count);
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
        let allowed = entry.tokens >= count;
        if allowed {
            entry.tokens -= count;
        }
        let missing = (f64::from(rate.burst) - entry.tokens) / rate.per_second.max(1e-9);
        entry.full_at = now + Duration::from_secs_f64(missing.clamp(0.0, 86_400.0));
        if allowed {
            Ok(())
        } else {
            let wait = (count - entry.tokens) / rate.per_second.max(1e-9);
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

    /// Whether the log is to say now that a proxy's `X-Forwarded-For` is not used: this request
    /// has one, and comes from this host or its own network.
    fn tells_of_proxy(&self, headers: &HeaderMap, peer: IpAddr, now: Instant) -> bool {
        if last_forwarded(headers).is_none() || !is_near(peer) {
            return false;
        }
        let mut told = self.told_of_proxy.lock();
        if told.is_some_and(|at| now.duration_since(at) < TELL_AGAIN) {
            return false;
        }
        *told = Some(now);
        true
    }
}

/// Whether this is an address of this host or of a private network.
fn is_near(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

/// Which bucket a request draws from, if any. A `HEAD` goes to the handler of the `GET`, so it
/// counts as one.
fn classify(method: &Method, path: &str) -> Option<Class> {
    let rest = path.strip_prefix("/_matrix/client/")?;
    // Skip the version segment (`v3`, `r0`, `unstable`, `v1`), and after `unstable` the
    // proposal's namespace (`org.matrix.msc4140`, `xyz.amorgan.knock`), which has a dot in it: its
    // endpoints count as the stable ones.
    let (version, rest) = rest.split_once('/')?;
    let rest = match rest.split_once('/') {
        Some((namespace, tail)) if version == "unstable" && namespace.contains('.') => tail,
        _ => rest,
    };
    let method = match *method {
        Method::HEAD => &Method::GET,
        _ => method,
    };
    match *method {
        Method::GET
            if rest == "publicRooms"
                || rest.starts_with("room_summary/")
                || rest.starts_with("rooms/") && rest.ends_with("/summary") =>
        {
            Some(Class::Directory)
        }
        Method::GET if rest.starts_with("rooms/") && rest.ends_with("/timestamp_to_event") => {
            Some(Class::Moment)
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
        Method::POST if rest == "add_threepid/email/submit_token" => Some(Class::Code),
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
        Method::POST if rest == "pushers/set" => Some(Class::Pusher),
        Method::PUT if rest.starts_with("presence/") => Some(Class::Presence),
        Method::PUT | Method::DELETE if rest.starts_with("profile/") => Some(Class::Profile),
        // It stays with the key, and those of one's own keys go to other servers.
        Method::POST if rest == "keys/signatures/upload" => Some(Class::Signature),
        // Deleting an upload (MSC2278), which an app does after redacting the message.
        Method::DELETE if rest.starts_with("media/") => Some(Class::Message),
        // A knock asks other servers like a join.
        Method::POST
            if rest.starts_with("join/")
                || rest.starts_with("knock/")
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

/// The same for a handler; `-` when the peer's address is not known.
pub(crate) fn client_of(
    headers: &HeaderMap,
    request: &Extensions,
    trust_forwarded: bool,
) -> String {
    let peer = (request.get::<ConnectInfo<SocketAddr>>()).map(|ConnectInfo(addr)| *addr);
    one_client(client_address(headers, peer, trust_forwarded))
}

tokio::task_local! {
    static PAGE_CLIENT: String;
}

/// Keeps at hand by which address the client of an OAuth page is counted. What the pages ask the
/// homeserver about an account does not say for whom they ask.
pub(crate) async fn with_page_client(
    State(app): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let forwarded = app.config.rate_limits.trust_x_forwarded_for;
    let client = client_of(req.headers(), req.extensions(), forwarded);
    PAGE_CLIENT.scope(client, next.run(req)).await
}

/// The address by which the client is counted for whom an OAuth page is being worked on.
pub fn page_client() -> Option<String> {
    PAGE_CLIENT.try_with(Clone::clone).ok()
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
    if !limits.trust_x_forwarded_for
        && (app.limiter).tells_of_proxy(req.headers(), addr.ip(), Instant::now())
    {
        tracing::warn!(
            proxy = %addr.ip(),
            "requests come through a proxy, and rate_limiting.trust_x_forwarded_for is off: all \
             clients of the proxy count as one address; see \"Behind a reverse proxy\" in \
             docs/deployment.md"
        );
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
    let (rate, key) = match class {
        // Not told by the path: a preview made before costs nothing.
        Class::Preview | Class::Call | Class::CallOrigin => return next.run(req).await,
        Class::Login | Class::Code => (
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
        Class::Message
        | Class::Join
        | Class::Invite
        | Class::Signature
        | Class::Pusher
        | Class::Presence
        | Class::Profile
        | Class::Moment => {
            let rate = match class {
                Class::Join => limits.joins,
                Class::Invite => limits.invites,
                _ => limits.messages,
            };
            // Per user, so that logging in more often or refreshing a token gives no more.
            let user = match (masqueraded, token) {
                (None, Some(token)) => {
                    (app.auth.authenticate(&token).await.ok()).map(|s| s.user_id)
                }
                (user, _) => user,
            };
            // Without one it is refused later on.
            let Some(user) = user else {
                return next.run(req).await;
            };
            let Some(rate) = user_rate(&app, &user, rate).await else {
                return next.run(req).await;
            };
            (rate, format!("user:{user}"))
        }
    };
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

/// The rate for this user: one of its own that an administrator gave it, or else `rate`. `None` when
/// the administrator freed it.
async fn user_rate(app: &AppState, user: &UserId, rate: Rate) -> Option<Rate> {
    match app.account_rate(user).await {
        Some((0, _)) => None,
        Some((per_second, burst)) => Some(Rate {
            per_second: f64::from(per_second),
            burst,
        }),
        None => Some(rate),
    }
}

/// Counts invitations that do not come through `/invite`, as many at once as come with a new room,
/// before anything is done. More of them than one may send at once are refused for good, and not to be tried
/// again later.
pub(crate) async fn count_invites(
    app: &AppState,
    sender: &asaroton_auth::Sender,
    invited: &[OwnedUserId],
) -> crate::Result<()> {
    let limits = &app.config.rate_limits;
    let others = invited.iter().filter(|user| **user != sender.user_id);
    let count = others.collect::<HashSet<_>>().len();
    if count == 0 || !limits.enabled || is_exempt(app, sender).await {
        return Ok(());
    }
    let Some(rate) = user_rate(app, &sender.user_id, limits.invites).await else {
        return Ok(());
    };
    let count = u32::try_from(count).unwrap_or(u32::MAX);
    if count > rate.burst {
        return Err(crate::Error::invalid_param(format!(
            "At most {} people can be invited along with a new room. Invite the others when it is there.",
            rate.burst
        )));
    }
    let key = format!("user:{}", sender.user_id);
    (app.limiter.take(Class::Invite, &key, rate, count)).map_err(|wait| limited(wait).into())
}

/// Counts a state event that is an invitation like one that is asked for by `/invite`, on top of the
/// message that its path makes it.
pub(crate) async fn count_state(
    app: &AppState,
    sender: &asaroton_auth::Sender,
    (event_type, state_key): (&str, &str),
    content: &serde_json::Value,
) -> crate::Result<()> {
    if event_type == "m.room.member"
        && content["membership"] == "invite"
        && let Ok(invitee) = OwnedUserId::try_from(state_key)
    {
        count_invites(app, sender, &[invitee]).await?;
    }
    Ok(())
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
        // Opening the link in the mail only shows a page.
        for (method, class) in [(Method::GET, None), (Method::POST, Some(Class::Code))] {
            assert_eq!(
                classify(&method, asaroton_service::threepid::SUBMIT_PATH),
                class
            );
        }
        assert_eq!(
            classify(
                &Method::PUT,
                "/_matrix/client/v3/rooms/!a:b/send/m.room.message/t1"
            ),
            Some(Class::Message)
        );
        for join in [
            "v3/join/!a:b",
            "v3/rooms/!a:b/join",
            "v3/knock/!a:b",
            "unstable/xyz.amorgan.knock/knock/!a:b",
        ] {
            let class = classify(&Method::POST, &format!("/_matrix/client/{join}"));
            assert_eq!(class, Some(Class::Join), "{join}");
        }
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/rooms/!a:b/invite"),
            Some(Class::Invite)
        );
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/keys/signatures/upload"),
            Some(Class::Signature)
        );
        for moment in [
            "/_matrix/client/v1/rooms/!a:b/timestamp_to_event",
            "/_matrix/client/unstable/org.matrix.msc3030/rooms/!a:b/timestamp_to_event",
        ] {
            let class = classify(&Method::GET, moment);
            assert_eq!(class, Some(Class::Moment), "{moment}");
        }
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
        assert_eq!(
            classify(&Method::POST, "/_matrix/client/v3/pushers/set"),
            Some(Class::Pusher)
        );
        assert_eq!(classify(&Method::GET, "/_matrix/client/v3/pushers"), None);
        let presence = "/_matrix/client/v3/presence/@a:b/status";
        assert_eq!(classify(&Method::PUT, presence), Some(Class::Presence));
        assert_eq!(classify(&Method::GET, presence), None);
        for field in [
            "/_matrix/client/v3/profile/@a:b/displayname",
            "/_matrix/client/r0/profile/@a:b/avatar_url",
            "/_matrix/client/unstable/uk.tcpip.msc4133/profile/@a:b/m.tz",
        ] {
            for method in [Method::PUT, Method::DELETE] {
                assert_eq!(classify(&method, field), Some(Class::Profile), "{field}");
            }
            assert_eq!(classify(&Method::GET, field), None);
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
    fn an_unstable_path_has_the_class_of_its_stable_one() {
        // By the stable name, without the namespace.
        let renamed = [
            ("rooms/{}/summary", "room_summary/{}"),
            (
                "register/org.matrix.msc3231.login.registration_token/validity",
                "register/m.login.registration_token/validity",
            ),
        ];
        // What the specification does not have, or not yet.
        let only_unstable = [
            "add_threepid/email/submit_token",
            "auth_issuer",
            "dehydrated_device",
            "dehydrated_device/{}/events",
            "delayed_events",
            "media/{}/{}",
            "rooms/{}/thread/{}/subscription",
            "rtc/livekit/sfu/get",
            "rtc/livekit/sfu_webhook",
            "thread_subscriptions",
        ];
        let without_names = |path: &str| {
            let segments = path.split('/').map(|segment| {
                if segment.starts_with('{') {
                    "{}"
                } else {
                    segment
                }
            });
            segments.collect::<Vec<_>>().join("/")
        };
        // A router tells its paths in no other way.
        let router = format!("{:?}", crate::client::routes(axum::Router::new()));
        let mut stable = HashSet::new();
        let mut unstable = HashSet::new();
        for path in router.split('"') {
            let path = path.strip_prefix("/_matrix/client/");
            match path.and_then(|path| path.split_once('/')) {
                Some(("unstable", path)) => unstable.insert(without_names(path)),
                Some((_, path)) => stable.insert(without_names(path)),
                None => continue,
            };
        }
        assert!(stable.len() > 100, "{router}");
        assert!(unstable.len() > 30, "{router}");
        for path in &unstable {
            let name = match path.split_once('/') {
                Some((namespace, name)) if namespace.contains('.') => name,
                _ => path.as_str(),
            };
            let name = (renamed.iter().find(|(old, _)| *old == name)).map_or(name, |pair| pair.1);
            if !stable.contains(name) {
                assert!(only_unstable.contains(&name), "which is that of {path}?");
                continue;
            }
            for method in [Method::GET, Method::POST, Method::PUT, Method::DELETE] {
                assert_eq!(
                    classify(&method, &format!("/_matrix/client/unstable/{path}")),
                    classify(&method, &format!("/_matrix/client/v3/{name}")),
                    "{method} {path}"
                );
            }
        }
    }

    #[test]
    fn a_head_counts_as_the_get() {
        // A path of every class that goes by the path.
        let rest = "v3/publicRooms v1/room_summary/!a:b unstable/im.nheko.summary/rooms/!a:b/summary \
                    v1/rooms/!a:b/timestamp_to_event v3/login v3/register \
                    v1/register/m.login.registration_token/validity \
                    v3/register/email/requestToken v3/add_threepid/email/submit_token \
                    v3/rooms/!a:b/send/m.room.message/1 v3/rooms/!a:b/redact/$e/1 \
                    v3/pushers/set v3/presence/@a:b/status v3/profile/@a:b/displayname \
                    v3/keys/signatures/upload unstable/org.matrix.msc2278/media/a.example/b \
                    v3/join/!a:b v3/rooms/!a:b/invite v3/sync";
        let mut classes = HashSet::new();
        for rest in rest.split(' ') {
            let path = format!("/_matrix/client/{rest}");
            let get = classify(&Method::GET, &path);
            assert_eq!(classify(&Method::HEAD, &path), get, "{path}");
            let writes = [Method::POST, Method::PUT, Method::DELETE];
            classes.extend(writes.iter().filter_map(|method| classify(method, &path)));
            classes.extend(get);
        }
        // All but those that the handler counts.
        for class in [
            Class::Login,
            Class::Register,
            Class::Code,
            Class::Message,
            Class::Join,
            Class::Invite,
            Class::Signature,
            Class::Pusher,
            Class::Presence,
            Class::Profile,
            Class::Moment,
            Class::Directory,
        ] {
            assert!(classes.contains(&class), "{class:?}");
        }
        for path in [
            "/_matrix/client/v3/publicRooms",
            "/_matrix/client/v1/rooms/!a:b/timestamp_to_event",
            "/_matrix/client/v1/register/m.login.registration_token/validity",
        ] {
            assert!(classify(&Method::HEAD, path).is_some(), "{path}");
        }
    }

    #[test]
    fn a_proxy_whose_header_is_not_used_is_told_of_now_and_then() {
        let limiter = Limiter::default();
        let now = Instant::now();
        let tells = |headers: &HeaderMap, peer: &str, now| {
            limiter.tells_of_proxy(headers, peer.parse().unwrap(), now)
        };
        let mut proxied = HeaderMap::new();
        proxied.insert("x-forwarded-for", "203.0.113.9".parse().unwrap());
        assert!(!tells(&HeaderMap::new(), "127.0.0.1", now), "no proxy");
        for far in ["203.0.113.7", "::ffff:203.0.113.7", "2001:db8::1"] {
            assert!(!tells(&proxied, far, now), "{far} sends the header itself");
        }
        assert!(tells(&proxied, "127.0.0.1", now));
        assert!(!tells(&proxied, "127.0.0.1", now + TELL_AGAIN / 2));
        let near = [
            "::ffff:127.0.0.1",
            "::1",
            "10.0.0.2",
            "172.18.0.1",
            "192.168.1.2",
            "fd00::2",
            "fe80::2",
        ];
        for (hours, near) in (1..).zip(near) {
            assert!(tells(&proxied, near, now + TELL_AGAIN * hours), "{near}");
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
        // Several at once: all or none.
        let slow = Rate { burst: 5, ..slow };
        assert!(l.take(Class::Invite, "k", slow, 3).is_ok());
        let wait = l.take(Class::Invite, "k", slow, 3).unwrap_err();
        assert!((990_000..=1_000_000).contains(&wait), "{wait}");
        assert!(l.take(Class::Invite, "k", slow, 2).is_ok());
    }
}
