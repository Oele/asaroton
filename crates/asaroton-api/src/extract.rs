//! Bridging axum and ruma: the [`Ruma<T>`] extractor and the [`RumaResponse<T>`] responder.

use std::{
    any::TypeId,
    fmt,
    pin::Pin,
    sync::{LazyLock, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use asaroton_auth::{AuthError, Sender};
use axum::{
    body::{Body, Bytes, HttpBody as _},
    extract::{FromRequest, FromRequestParts, RawPathParams, Request},
    response::{IntoResponse, Response},
};
use bytes::BytesMut;
use dashmap::{DashMap, Entry};
use futures::StreamExt as _;
use http::{StatusCode, header};
use ruma::{
    OwnedRoomId, OwnedServerName, RoomId, ServerName,
    api::client::typing::create_typing_event,
    api::{
        IncomingRequest, IncomingRequestExt, OutgoingResponse, OutgoingResponseExt,
        auth_scheme::{AccessToken, AccessTokenOptional, AppserviceToken, AppserviceTokenOptional},
        error::{
            DeserializationError, ErrorKind, FromHttpRequestError, LimitExceededErrorData,
            RetryAfter,
        },
        federation::{authentication::ServerSignatures, transactions::send_transaction_message},
    },
};

use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{AppState, Error};

/// Maximum request body we accept on the client and media APIs from an authenticated user, but
/// for the file of an upload ([`is_upload`]).
pub(crate) const MAX_BODY_BYTES: usize = 20 * 1024 * 1024;

/// Whether the body of the request is the file of an upload. That is not JSON, whatever its
/// type says, and is not read here: it goes to disk as it arrives ([`Ruma::take_upload`]).
fn is_upload<T: 'static>() -> bool {
    use ruma::api::client::media::{create_content, create_content_async};
    let id = TypeId::of::<T>();
    id == TypeId::of::<create_content::v3::Request>()
        || id == TypeId::of::<create_content_async::v3::Request>()
}
/// ... from someone not authenticated (login, registration and the like): such bodies are
/// small, and a large one costs the server before it knows who sent it (tracker #141).
const MAX_UNAUTHENTICATED_BODY_BYTES: usize = 1024 * 1024;
/// ... on the federation API.
const MAX_FEDERATION_BODY_BYTES: usize = 20 * 1024 * 1024;
/// ... for a transaction: 50 events of 64 KiB and 100 EDUs, for which there is no limit. The other
/// server sends it again and again if it is refused, and nothing else until then. Synapse takes as
/// much.
const MAX_TRANSACTION_BYTES: usize = 50 * 1024 * 1024;
/// The largest body an endpoint may ask for as a JSON value ([`Ruma::json`]). A JSON value
/// takes up to ~40 times the size of its text (a 64 MiB array of zeros took 2.4 GB).
const MAX_JSON_VALUE_BYTES: usize = 1024 * 1024;

/// What the JSON of the federation requests that are checked at the same time may take in memory
/// together, in units of [`MEMORY_UNIT`]. One request may take all of it.
const MEMORY_SLOTS: usize = 512;
const MEMORY_UNIT: usize = 1024 * 1024;
static MEMORY: Semaphore = Semaphore::const_new(MEMORY_SLOTS);

/// A body of a request up to this size passes at once. A larger one, which is rare, takes its
/// place among the [`LargeBodies`], from before it is read until the request is done.
const SMALL_BODY: usize = 1024 * 1024;
/// How long a larger body waits for its place.
const LARGE_BODY_WAIT: Duration = Duration::from_secs(10);

/// What the larger bodies that servers send, or that users send, may take together.
struct LargeBodies {
    /// As text, in units of [`MEMORY_UNIT`].
    slots: Semaphore,
    /// How long all of one may take to arrive.
    time: Duration,
}

/// When all of it is taken, other large ones have to come again later, which servers do by
/// themselves. Small ones never wait.
static OF_SERVERS: LargeBodies = LargeBodies {
    slots: Semaphore::const_new(512),
    time: Duration::from_mins(1),
};
/// A phone may be slow.
static OF_USERS: LargeBodies = LargeBodies {
    slots: Semaphore::const_new(256),
    time: Duration::from_mins(5),
};

/// How many of the larger requests one server, or one user, may have here at the same time. A
/// server sends its transactions one after another, but may send one again before it has the
/// answer.
const LARGE_PER_SENDER: usize = 3;
static LARGE_OF_SENDERS: LazyLock<DashMap<String, usize>> = LazyLock::new(DashMap::new);

/// The place of a larger body among the [`LargeBodies`], given back when this is dropped.
#[derive(Debug)]
pub(crate) struct Place {
    slots: SemaphorePermit<'static>,
    /// Whose request it is, once that is known: a server's name or a user's ID.
    sender: Option<String>,
}

impl Place {
    /// More slots for a body that has grown to `length`.
    async fn take(
        place: Option<Self>,
        among: &'static LargeBodies,
        length: usize,
    ) -> Result<Option<Self>, Error> {
        let held = place.as_ref().map_or(0, |place| place.slots.num_permits());
        let more = length.div_ceil(MEMORY_UNIT).saturating_sub(held);
        if more == 0 {
            return Ok(place);
        }
        let more = u32::try_from(more).unwrap_or(u32::MAX);
        let more = tokio::time::timeout(LARGE_BODY_WAIT, among.slots.acquire_many(more));
        let more = (more.await)
            .map_err(|_| not_now("Too many large requests at the same time."))?
            .map_err(|e| Error::internal(e.to_string()))?;
        Ok(Some(match place {
            Some(mut place) => {
                place.slots.merge(more);
                place
            }
            None => Self {
                slots: more,
                sender: None,
            },
        }))
    }

    /// The place of a request of which only `length` bytes are still held.
    fn shrink(mut self, length: usize) -> Option<Self> {
        if length <= SMALL_BODY {
            return None;
        }
        let spare = (self.slots.num_permits()).saturating_sub(length.div_ceil(MEMORY_UNIT));
        drop(self.slots.split(spare));
        Some(self)
    }

    /// Counts the request as one of `sender`, once it is known who sent it.
    fn is_of(&mut self, sender: &str) -> Result<(), Error> {
        let mut held = LARGE_OF_SENDERS.entry(sender.to_owned()).or_insert(0);
        if *held >= LARGE_PER_SENDER {
            return Err(not_now("Other large requests of yours are not done."));
        }
        *held += 1;
        self.sender = Some(sender.to_owned());
        Ok(())
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take()
            && let Entry::Occupied(mut held) = LARGE_OF_SENDERS.entry(sender)
        {
            if *held.get() > 1 {
                *held.get_mut() -= 1;
            } else {
                held.remove();
            }
        }
    }
}

/// The body of a request that another server says it sent. Hold on to the place for as long as the
/// request is worked on.
pub(crate) async fn federation_body(
    body: Body,
    limit: usize,
) -> Result<(Bytes, Option<Place>), Error> {
    body_text(body, limit, &OF_SERVERS, None).await
}

/// Who sent the request. To check its signature the body has to be read as values, before it is
/// known who sent it. The body of a transaction seldom has to be read for this, only copied.
pub(crate) async fn authenticate_server(
    fed: &asaroton_federation::Federation,
    keys: asaroton_federation::client::InboundKeys,
    request: &http::Request<&[u8]>,
) -> Result<OwnedServerName, Error> {
    let text = request.body().len();
    let copied = memory_for_check(text).await?;
    if let Some(origin) = fed.authenticate_as_sent(&keys, request) {
        return Ok(origin);
    }
    drop(copied);
    // Its texts are there four times: twice as values, and in what was signed, which grows.
    let values = asaroton_core::canonical::memory_as_values(request.body()) + 3 * text;
    let _values = memory_for_check(values).await?;
    fed.authenticate_request(keys, request)
        .map_err(Error::federation_auth)
}

/// Room for what checking the signature of a request takes, which is limited for all together: a
/// small body passes at once, a large one may wait.
async fn memory_for_check(bytes: usize) -> Result<Option<SemaphorePermit<'static>>, Error> {
    match bytes / MEMORY_UNIT {
        0 => Ok(None),
        slots if slots <= MEMORY_SLOTS => {
            let slots = u32::try_from(slots).unwrap_or(u32::MAX);
            Ok(MEMORY.acquire_many(slots).await.ok())
        }
        _ => Err(too_large("The request body holds too many values.")),
    }
}

fn too_large(message: &str) -> Error {
    Error::matrix(ErrorKind::TooLarge, StatusCode::PAYLOAD_TOO_LARGE, message)
}

/// Reads a body of at most `limit`. A larger one takes its place `among` the others, as one of
/// `sender` when it is known who that is.
async fn body_text(
    body: Body,
    limit: usize,
    among: &'static LargeBodies,
    sender: Option<&str>,
) -> Result<(Bytes, Option<Place>), Error> {
    let over = || too_large("The request body is too large.");
    if body.size_hint().lower() > limit as u64 {
        return Err(over());
    }
    let mut chunks = body.into_data_stream();
    let mut bytes = BytesMut::new();
    let mut place = None;
    let mut until = tokio::time::Instant::now() + among.time;
    loop {
        let chunk = (tokio::time::timeout_at(until, chunks.next()).await)
            .map_err(|_| not_now("The request body took too long to arrive."))?;
        let Some(chunk) = chunk else { break };
        let chunk = chunk.map_err(|e| Error::unknown(e.to_string()))?;
        let length = bytes.len() + chunk.len();
        if length > limit {
            return Err(over());
        }
        // For what has arrived, not for what the request says will: to say so costs nothing.
        if length > SMALL_BODY {
            let first = place.is_none();
            place = Place::take(place, among, length).await?;
            if first {
                if let Some(place) = &mut place
                    && let Some(sender) = sender
                {
                    place.is_of(sender)?;
                }
                // The wait for its place does not count.
                until = tokio::time::Instant::now() + among.time;
            }
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((bytes.freeze(), place))
}

/// The other server is to try again later, which it does by itself; so do most clients.
fn not_now(message: &str) -> Error {
    let mut limit = LimitExceededErrorData::new();
    limit.retry_after = Some(RetryAfter::Delay(Duration::from_secs(30)));
    Error::matrix(
        ErrorKind::LimitExceeded(limit),
        StatusCode::TOO_MANY_REQUESTS,
        message,
    )
}

/// A literal final path segment used as a parameter by the Ruma endpoint.
#[derive(Clone, Copy)]
pub(crate) struct StaticPathArg(pub &'static str);

/// A parsed, authenticated request.
#[derive(Debug)]
pub struct Ruma<T> {
    /// The ruma request.
    pub body: T,
    /// The authenticated local user, when the endpoint requires or accepts an access token.
    pub sender: Option<Sender>,
    /// The authenticated remote server, for federation endpoints (filled in by the federation
    /// layer in a later phase).
    pub origin: Option<OwnedServerName>,
    /// The address that the client is counted by.
    pub client: String,
    /// The body, when it is small enough to be had as a JSON value ([`Ruma::json`]).
    raw: Option<Bytes>,
    /// The body's length.
    raw_len: usize,
    /// The raw query string, for parameters ruma's request type does not model.
    pub query: Option<String>,
    /// The place of a large request, for as long as it is worked on.
    place: Option<Place>,
    /// The file of an upload, not read yet.
    upload: Option<Upload>,
}

/// For how long at most what a client still sends of a request that was refused is read.
const READ_AWAY_TIME: Duration = Duration::from_mins(2);

/// The body of a client's request. When it is dropped before its end, because the request was
/// refused, the rest is read and thrown away while the answer goes out: a connection that is
/// closed on a client that is still sending often costs it the answer, and it would report a
/// network error instead of the reason, or not log in again when its token has expired.
struct ReadAway(Option<Body>);

impl ReadAway {
    fn unless_empty(body: Body) -> Body {
        if body.is_end_stream() {
            body
        } else {
            Body::new(Self(Some(body)))
        }
    }
}

impl axum::body::HttpBody for ReadAway {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, axum::Error>>> {
        let Some(body) = &mut self.0 else {
            return Poll::Ready(None);
        };
        let frame = std::task::ready!(Pin::new(body).poll_frame(cx));
        if !matches!(frame, Some(Ok(_))) {
            self.0 = None;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.0.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.as_ref().map(Body::size_hint).unwrap_or_default()
    }
}

impl Drop for ReadAway {
    fn drop(&mut self) {
        if let Some(body) = self.0.take()
            && !body.is_end_stream()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(tokio::time::timeout(READ_AWAY_TIME, async move {
                let mut rest = body.into_data_stream();
                while let Some(Ok(_)) = rest.next().await {}
            }));
        }
    }
}

/// The file of an upload, still to be read. Not looked into for debug output. The mutex only
/// makes a request with it shareable between threads, which a body by itself is not.
struct Upload(Mutex<Body>);

impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Upload")
    }
}

impl<T> Ruma<T> {
    /// The file of an upload, to be read as it arrives. Ruma's request has an empty one.
    pub(crate) fn take_upload(&mut self) -> Body {
        (self.upload.take())
            .and_then(|file| file.0.into_inner().ok())
            .unwrap_or_default()
    }

    /// Gives back what a large request of a server takes beyond `length`: the fields that nobody
    /// reads are gone once it is parsed.
    pub(crate) fn holds(&mut self, length: usize) {
        self.place = self.place.take().and_then(|place| place.shrink(length));
    }

    /// The sender, or a `M_MISSING_TOKEN` error for endpoints where it is optional but the
    /// handler needs it after all.
    pub fn sender(&self) -> Result<&Sender, Error> {
        self.sender.as_ref().ok_or_else(Error::missing_token)
    }

    /// The authenticated remote server (federation endpoints).
    pub fn origin(&self) -> Result<&OwnedServerName, Error> {
        self.origin
            .as_ref()
            .ok_or_else(|| Error::unauthorized("Missing server signature."))
    }

    /// The body as a JSON value, for endpoints that need what ruma's request type does not
    /// model, or that re-serialise it. `None` for an empty body or one that is not JSON.
    /// Parsed here, on demand, not for every request: a JSON value takes many times the size
    /// of its text, and parsing every body up front let one unauthenticated request take
    /// gigabytes (tracker #141). A body over 1 MiB is refused.
    pub fn json(&self) -> Result<Option<serde_json::Value>, Error> {
        match &self.raw {
            _ if self.raw_len == 0 => Ok(None),
            Some(bytes) => Ok(serde_json::from_slice(bytes).ok()),
            None => Err(Error::matrix(
                ErrorKind::TooLarge,
                StatusCode::PAYLOAD_TOO_LARGE,
                "The request body is too large for this endpoint.",
            )),
        }
    }
}

/// `PUT /typing` needs only `typing` (ruma wants a `timeout` with it): without one, the user is
/// typing for as long as clients usually say.
fn with_typing_timeout(body: Bytes) -> Bytes {
    const TIMEOUT_MS: u32 = 30_000;
    let Ok(serde_json::Value::Object(mut fields)) = serde_json::from_slice(&body) else {
        return body;
    };
    if fields.get("timeout").is_some_and(|t| !t.is_null()) {
        return body;
    }
    fields.insert("timeout".to_owned(), TIMEOUT_MS.into());
    serde_json::to_vec(&fields).map_or(body, Bytes::from)
}

/// What kind of authentication an endpoint declared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Auth {
    None,
    Required,
    Optional,
    Appservice,
    AppserviceOptional,
    Server,
}

/// Whether a locked account may make this request: only `POST /logout` and
/// `POST /logout/all` (Matrix v1.12, "Account locking").
fn allowed_when_locked<T: 'static>() -> bool {
    use ruma::api::client::session::{logout, logout_all};
    let id = TypeId::of::<T>();
    id == TypeId::of::<logout::v3::Request>() || id == TypeId::of::<logout_all::v3::Request>()
}

/// Whether this is `GET /openid/userinfo`, whose access token is a query parameter to ruma.
/// Without one it is refused as any other request that lacks its token: with a 401, which
/// sytest expects as well (tracker #446).
fn takes_openid_token<T: 'static>() -> bool {
    use ruma::api::federation::openid::get_openid_userinfo;
    TypeId::of::<T>() == TypeId::of::<get_openid_userinfo::v1::Request>()
}

/// Whether a query string has this parameter, whatever its value.
fn has_param(query: Option<&str>, name: &str) -> bool {
    query.is_some_and(|q| {
        q.split('&')
            .any(|pair| pair.split('=').next() == Some(name))
    })
}

/// Whether a path belongs to the client-server API (media included).
fn is_client_path(path: &str) -> bool {
    path.starts_with("/_matrix/client/") || path.starts_with("/_matrix/media/")
}

fn auth_kind<T: IncomingRequest>() -> Auth
where
    T::Authentication: 'static,
{
    let id = TypeId::of::<T::Authentication>();
    if id == TypeId::of::<AccessToken>() {
        Auth::Required
    } else if id == TypeId::of::<AccessTokenOptional>() {
        Auth::Optional
    } else if id == TypeId::of::<AppserviceToken>() {
        Auth::Appservice
    } else if id == TypeId::of::<AppserviceTokenOptional>() {
        Auth::AppserviceOptional
    } else if id == TypeId::of::<ServerSignatures>() {
        Auth::Server
    } else {
        Auth::None
    }
}

/// Pull the access token out of `Authorization: Bearer` or the legacy `access_token` query
/// parameter.
fn extract_token(req: &Request) -> Option<String> {
    token_from(req.headers(), req.uri().query())
}

pub(crate) fn token_from(headers: &http::HeaderMap, query: Option<&str>) -> Option<String> {
    if let Some(v) = headers.get(header::AUTHORIZATION)
        && let Ok(s) = v.to_str()
        && let Some(tok) = s.strip_prefix("Bearer ")
    {
        return Some(tok.trim().to_owned());
    }
    let query = query?;
    for pair in query.split('&') {
        if let Some(v) = pair.strip_prefix("access_token=") {
            return percent_decode(v);
        }
    }
    None
}

/// Whom an application service acts as (`?user_id=`), when it says so.
pub(crate) fn acting_as(query: Option<&str>) -> Option<String> {
    let user = |pair: &str| pair.strip_prefix("user_id=").and_then(percent_decode);
    query?.split('&').find_map(user)
}

/// The sender of a request that shows this session's token: an application service may act as any
/// user in its namespaces (`?user_id=`), and as one of that user's devices (`?device_id=`, v1.17).
/// Refused for an account that is locked, unless `even_locked`.
async fn acting_sender(
    services: &AppState,
    mut sender: Sender,
    query: Option<&str>,
    even_locked: bool,
) -> Result<Sender, Error> {
    if let Some(as_id) = sender.appservice_id.clone()
        && let Some(raw_user) = acting_as(query)
    {
        let user = ruma::OwnedUserId::try_from(raw_user.as_str())
            .map_err(|_| Error::invalid_param("Invalid user_id."))?;
        let Some(appservice) = services.appservices.by_id(&as_id) else {
            return Err(Error::forbidden("Unknown appservice."));
        };
        let account = services.ensure_appservice_user(&appservice, &user).await?;
        // A deactivated account acts no more, through an appservice neither (tracker #153).
        if account.is_deactivated {
            return Err(AuthError::Deactivated.into());
        }
        // The account acted as may be locked or suspended itself.
        sender.locked = account.is_locked;
        sender.suspended = account.is_suspended;
        sender.shadow_banned |= services.store.is_shadow_banned(&user).await?;
        sender.user_id = user;
    }
    if sender.locked && !even_locked {
        return Err(AuthError::Locked.into());
    }
    // It makes the devices itself, with `PUT /devices/{deviceId}` or by logging in.
    if sender.appservice_id.is_some()
        && let Some(raw_device) = query
            .into_iter()
            .flat_map(|query| query.split('&'))
            .find_map(|kv| {
                kv.strip_prefix("device_id=")
                    .or_else(|| kv.strip_prefix("org.matrix.msc3202.device_id="))
            })
            .and_then(percent_decode)
        && !raw_device.is_empty()
    {
        let device_id = ruma::OwnedDeviceId::from(raw_device);
        let known = services
            .store
            .get_device(&sender.user_id, &device_id)
            .await?;
        if known.is_none() {
            return Err(Error::matrix(
                ErrorKind::UnknownDevice,
                StatusCode::BAD_REQUEST,
                "The user has no such device.",
            ));
        }
        sender.device_id = Some(device_id);
    }
    Ok(sender)
}

/// The sender of a request to a handler that does not use [`Ruma`], as that finds it.
pub(crate) async fn authenticate_headers(
    services: &AppState,
    headers: &http::HeaderMap,
    query: Option<&str>,
) -> Result<Sender, Error> {
    let token = token_from(headers, query).ok_or_else(Error::missing_token)?;
    let sender = match services.auth.authenticate_allowing_locked(&token).await {
        Ok(sender) => sender,
        Err(AuthError::UnknownToken { soft_logout }) => {
            return Err(Error::unknown_token(soft_logout));
        }
        Err(e) => return Err(e.into()),
    };
    acting_sender(services, sender, query, false).await
}

/// The signed-in user of a request to an endpoint that ruma declares without authentication,
/// for the few where a token still matters when there is one (client `GET /publicRooms` that
/// names another server). `None` without a token; an unknown token is an error, as elsewhere.
pub(crate) async fn optional_sender(
    services: &AppState,
    headers: &http::HeaderMap,
    query: Option<&str>,
) -> Result<Option<Sender>, Error> {
    let Some(token) = token_from(headers, query) else {
        return Ok(None);
    };
    match services.auth.authenticate(&token).await {
        Ok(sender) => Ok(Some(sender)),
        Err(AuthError::UnknownToken { soft_logout }) => Err(Error::unknown_token(soft_logout)),
        Err(e) => Err(e.into()),
    }
}

fn percent_decode(s: &str) -> Option<String> {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

impl<T> FromRequest<AppState> for Ruma<T>
where
    T: IncomingRequest + Send + 'static,
    T::Authentication: 'static,
{
    type Rejection = Response;

    async fn from_request(req: Request, services: &AppState) -> Result<Self, Self::Rejection> {
        let mut r = Self::parse_request(req, services)
            .await
            .map_err(IntoResponse::into_response)?;
        if let Some(s) = &r.sender
            && s.shadow_banned
            && let Some(reply) = crate::suspension::shadow_request(&mut r.body)
                .map_err(IntoResponse::into_response)?
        {
            return Err(axum::Json(reply).into_response());
        }
        Ok(r)
    }
}

impl<T> Ruma<T>
where
    T: IncomingRequest + Send + 'static,
    T::Authentication: 'static,
{
    async fn parse_request(req: Request, services: &AppState) -> Result<Self, Error> {
        // --- authentication -------------------------------------------------------------
        let auth = auth_kind::<T>();
        let token = extract_token(&req);
        let forwarded = services.config.rate_limits.trust_x_forwarded_for;
        let client = crate::ratelimit::client_of(req.headers(), req.extensions(), forwarded);
        let req = if auth != Auth::Server && token.is_some() {
            req.map(ReadAway::unless_empty)
        } else {
            req
        };
        // Who asked, for the request log: noted as soon as it is known, so that a request
        // refused further on is still logged with its account.
        let who = req
            .extensions()
            .get::<crate::request_log::RequestWho>()
            .cloned();
        let note = |sender: Option<&Sender>| {
            if let (Some(who), Some(s)) = (&who, sender) {
                who.user(&s.user_id, s.device_id.as_deref());
            }
        };
        let sender = match (auth, token) {
            // A client endpoint without authentication ignores a token, even one it does not
            // know, but not a locked account's (v1.12: "all but" the logouts). Only on the
            // client and media APIs: elsewhere (federation `openid/userinfo`) the token is no
            // access token at all.
            (Auth::None, Some(token)) if is_client_path(req.uri().path()) => {
                let authenticated = services
                    .auth
                    .authenticate_allowing_locked(&token)
                    .await
                    .ok();
                if authenticated.as_ref().is_some_and(|s| s.locked) {
                    return Err(AuthError::Locked.into());
                }
                // /versions can negotiate features enabled for this particular account.
                if req.uri().path() == "/_matrix/client/versions" {
                    authenticated
                } else {
                    None
                }
            }
            (Auth::None | Auth::Server, _) => None,
            (Auth::Required | Auth::Appservice, None) => return Err(Error::missing_token()),
            (Auth::Optional | Auth::AppserviceOptional, None) => None,
            // A locked account's sender too, refused below unless this is a logout.
            (_, Some(token)) => match services.auth.authenticate_allowing_locked(&token).await {
                Ok(sender) => Some(sender),
                Err(AuthError::UnknownToken { soft_logout }) => {
                    return Err(Error::unknown_token(soft_logout));
                }
                Err(e) => return Err(e.into()),
            },
        };
        if auth == Auth::Appservice && sender.as_ref().is_none_or(|s| s.appservice_id.is_none()) {
            return Err(Error::forbidden(
                "This endpoint is for application services only.",
            ));
        }
        note(sender.as_ref());
        // A locked account may only log out; everything else is a soft logout with
        // `M_USER_LOCKED` (Matrix v1.12). Checked here, for every endpoint at once.
        let sender = match sender {
            Some(s) => {
                let query = req.uri().query();
                Some(acting_sender(services, s, query, allowed_when_locked::<T>()).await?)
            }
            None => None,
        };

        // --- path args ------------------------------------------------------------------
        let (mut parts, body) = req.into_parts();
        let mut federated_room: Option<OwnedRoomId> = None;
        let path_args: Vec<String> =
            match RawPathParams::from_request_parts(&mut parts, services).await {
                Ok(params) => {
                    if auth == Auth::Server {
                        federated_room = room_param(params.iter());
                    }
                    params.iter().map(|(_, v)| v.to_owned()).collect()
                }
                Err(_) => Vec::new(),
            };
        let mut path_args: Vec<&str> = path_args.iter().map(String::as_str).collect();
        if let Some(arg) = parts.extensions.get::<StaticPathArg>() {
            path_args.push(arg.0);
        }
        // No Matrix identifier, type or key holds a NUL character, and the database cannot
        // store one (tracker issue 67): refused here, before it fails deeper down.
        if path_args
            .iter()
            .any(|a| a.contains('\0') || a.to_ascii_lowercase().contains("%00"))
        {
            return Err(Error::invalid_param(
                "NUL characters are not allowed in the request path.",
            ));
        }

        // --- body -----------------------------------------------------------------------
        // A server is asked for its key before its body is read: a made-up origin then costs
        // no more than a cached key miss (tracker #141).
        let mut origin_keys = None;
        if auth == Auth::Server {
            let keys = services.fed()?.origin_keys(&parts.headers).await;
            origin_keys = Some(keys.map_err(Error::federation_auth)?);
        }
        let (mut place, mut upload) = (None, None);
        let bytes = if auth == Auth::Server {
            let bytes;
            let limit =
                if TypeId::of::<T>() == TypeId::of::<send_transaction_message::v1::Request>() {
                    MAX_TRANSACTION_BYTES
                } else {
                    MAX_FEDERATION_BODY_BYTES
                };
            (bytes, place) = federation_body(body, limit).await?;
            bytes
        } else if is_upload::<T>() {
            upload = Some(Upload(Mutex::new(body)));
            Bytes::new()
        } else {
            let limit = if sender.is_some() {
                MAX_BODY_BYTES
            } else {
                MAX_UNAUTHENTICATED_BODY_BYTES
            };
            let user = sender.as_ref().map(|s| s.user_id.as_str());
            let bytes;
            (bytes, place) = body_text(body, limit, &OF_USERS, user).await?;
            bytes
        };
        // Clients routinely send POST/PUT with no body where the spec body is all-optional.
        let bytes = if bytes.is_empty()
            && upload.is_none()
            && matches!(parts.method, http::Method::POST | http::Method::PUT)
        {
            Bytes::from_static(b"{}")
        } else {
            bytes
        };
        let json_body = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_none_or(|ct| ct.contains("json") || ct.starts_with("text/"));
        if json_body && !bytes.is_empty() && std::str::from_utf8(&bytes).is_err() {
            return Err(Error::not_json("Request body is not valid UTF-8."));
        }
        // Federation requests are left alone here; their events and EDUs are dealt with one by
        // one.
        if auth != Auth::Server {
            check_client_json(&bytes)?;
        }

        let query = parts.uri.query().map(str::to_owned);
        if takes_openid_token::<T>() && !has_param(query.as_deref(), "access_token") {
            return Err(Error::missing_token());
        }
        let bytes = if TypeId::of::<T>() == TypeId::of::<create_typing_event::v3::Request>() {
            with_typing_timeout(bytes)
        } else {
            bytes
        };
        let http_req = http::Request::from_parts(parts, bytes.as_ref());
        let origin = if let Some(keys) = origin_keys {
            let origin = authenticate_server(services.fed()?, keys, &http_req).await?;
            if let Some(place) = &mut place {
                place.is_of(origin.as_str())?;
            }
            if let Some(who) = &who {
                who.server(&origin);
            }
            // The room's server ACL, for every federation endpoint with a room in its path at
            // once: the spec lists all of these as ones that MUST be protected (tracker #450).
            // The rest check it where they learn the room: /send per PDU and EDU, /event by
            // the event's room.
            if let Some(room_id) = &federated_room {
                require_server_allowed(services, room_id, &origin).await?;
            }
            Some(origin)
        } else {
            None
        };
        let mut body = T::try_from_http_request(http_req, &path_args).map_err(map_request_error)?;
        // The account and device acted as, after `?user_id=` and `?device_id=`.
        note(sender.as_ref());
        // A suspended account (Matrix v1.13) keeps reading but does not act towards others.
        if let Some(s) = &sender {
            crate::suspension::check(services, s, &mut body).await?;
        }

        let raw_len = bytes.len();
        let raw = (raw_len <= MAX_JSON_VALUE_BYTES).then_some(bytes);
        Ok(Self {
            body,
            sender,
            origin,
            client,
            raw,
            raw_len,
            query,
            place,
            upload,
        })
    }
}

/// The path parameter that names the room.
const ROOM_PARAM: &str = "room_id";

/// The room a request's path names, if it is a valid room ID (one that is not is refused with
/// the rest of the request).
fn room_param<'a>(mut params: impl Iterator<Item = (&'a str, &'a str)>) -> Option<OwnedRoomId> {
    params
        .find(|(name, _)| *name == ROOM_PARAM)
        .and_then(|(_, value)| OwnedRoomId::try_from(value).ok())
}

/// Refuse a server that the room's `m.room.server_acl` denies: 403 `M_FORBIDDEN`. A room this
/// server does not know has no ACL here.
pub(crate) async fn require_server_allowed(
    services: &AppState,
    room_id: &RoomId,
    server: &ServerName,
) -> Result<(), Error> {
    if services.server_acl_allows(room_id, server).await? {
        Ok(())
    } else {
        tracing::debug!(%room_id, %server, "refused by the room's server ACL");
        Err(Error::forbidden(
            "The room's access control list does not allow your server.",
        ))
    }
}

/// Refuses JSON of a client that could not be kept or passed on. It may carry no NUL character:
/// account data, filters, keys and the rest are stored as jsonb, which cannot hold one. And what
/// is nested too deep cannot be read back, or not by the server it is sent to.
pub(crate) fn check_client_json(bytes: &[u8]) -> Result<(), Error> {
    use asaroton_core::canonical::{MAX_LEVELS, levels};
    if levels(bytes) > MAX_LEVELS {
        return Err(Error::bad_json(format!(
            "The JSON is nested too deep: at most {MAX_LEVELS} levels are allowed."
        )));
    }
    if holds_nul(bytes) {
        return Err(Error::bad_json(
            "NUL characters are not allowed in request bodies.",
        ));
    }
    Ok(())
}

/// Whether the body is JSON in which a string or an object key holds a NUL character. Read
/// in one pass without building the value (tracker #141); `false` for a body that is not
/// JSON, which the request type then refuses.
fn holds_nul(bytes: &[u8]) -> bool {
    use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

    struct Nul(bool);
    impl<'de> Deserialize<'de> for Nul {
        fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
            d.deserialize_any(NulVisitor)
        }
    }
    struct NulVisitor;
    impl<'de> Visitor<'de> for NulVisitor {
        type Value = Nul;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("JSON")
        }
        fn visit_str<E>(self, s: &str) -> std::result::Result<Nul, E> {
            Ok(Nul(s.contains('\0')))
        }
        fn visit_bool<E>(self, _: bool) -> std::result::Result<Nul, E> {
            Ok(Nul(false))
        }
        fn visit_i64<E>(self, _: i64) -> std::result::Result<Nul, E> {
            Ok(Nul(false))
        }
        fn visit_u64<E>(self, _: u64) -> std::result::Result<Nul, E> {
            Ok(Nul(false))
        }
        fn visit_f64<E>(self, _: f64) -> std::result::Result<Nul, E> {
            Ok(Nul(false))
        }
        fn visit_unit<E>(self) -> std::result::Result<Nul, E> {
            Ok(Nul(false))
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Nul, A::Error> {
            let mut found = false;
            while let Some(Nul(f)) = seq.next_element()? {
                found |= f;
            }
            Ok(Nul(found))
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Nul, A::Error> {
            let mut found = false;
            while let Some(Nul(k)) = map.next_key()? {
                let Nul(v) = map.next_value()?;
                found |= k || v;
            }
            Ok(Nul(found))
        }
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    match Nul::deserialize(&mut de) {
        Ok(Nul(found)) => de.end().is_ok() && found,
        Err(_) => false,
    }
}

fn map_request_error(e: FromHttpRequestError) -> Error {
    match e {
        FromHttpRequestError::Deserialization(DeserializationError::Json(err)) => {
            if err.is_syntax() || err.is_eof() {
                Error::not_json(format!("Invalid JSON: {err}"))
            } else {
                Error::bad_json(format!("{err}"))
            }
        }
        FromHttpRequestError::Deserialization(DeserializationError::Ident(err)) => {
            Error::invalid_param(format!("Invalid identifier: {err}"))
        }
        FromHttpRequestError::Deserialization(DeserializationError::Query(err)) => {
            query_error(&err.to_string())
        }
        FromHttpRequestError::Deserialization(err) => Error::bad_json(err.to_string()),
        FromHttpRequestError::MethodMismatch { .. } => Error::matrix(
            ErrorKind::Unrecognized,
            StatusCode::METHOD_NOT_ALLOWED,
            "No Matrix operation matches this request.",
        ),
        other => Error::bad_json(other.to_string()),
    }
}

/// The error for a query string that does not fit the request. The parser tells a parameter
/// that is not there from one with a wrong value only in its message, serde's own wording.
fn query_error(message: &str) -> Error {
    match message.strip_prefix("missing field ") {
        Some(name) => Error::missing_param(format!("Missing query parameter: {name}")),
        None => Error::invalid_param(format!("Invalid query: {message}")),
    }
}

/// Wraps a ruma response so it can be returned from an axum handler.
#[derive(Debug)]
pub struct RumaResponse<T>(pub T);

impl<T: OutgoingResponse> IntoResponse for RumaResponse<T> {
    fn into_response(self) -> Response {
        match self.0.try_into_http_response::<Vec<u8>>() {
            Ok(resp) => {
                let (parts, body) = resp.into_parts();
                let mut response =
                    http::Response::from_parts(parts, axum::body::Body::from(Bytes::from(body)));
                add_cors(response.headers_mut());
                response
            }
            Err(e) => Error::internal(format!("failed to serialise response: {e}")).into_response(),
        }
    }
}

/// CORS headers the spec requires on every client API response.
pub(crate) fn add_cors(headers: &mut http::HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        http::HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        http::HeaderValue::from_static("GET, POST, PUT, DELETE, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        http::HeaderValue::from_static("X-Requested-With, Content-Type, Authorization"),
    );
    // A browser client on another origin may read only the headers listed here; 429 answers
    // carry `Retry-After`, which the spec prefers to `retry_after_ms` (tracker #95). Added to
    // what a handler listed itself, not in its place: the sign-in rendezvous (MSC4108)
    // exposes its `ETag`.
    let exposed = match headers.get(header::ACCESS_CONTROL_EXPOSE_HEADERS) {
        Some(own) => {
            let own = own.to_str().unwrap_or_default();
            if own
                .split(',')
                .any(|h| h.trim().eq_ignore_ascii_case("retry-after"))
            {
                return;
            }
            http::HeaderValue::from_str(&format!("{own}, Retry-After"))
                .unwrap_or_else(|_| http::HeaderValue::from_static("Retry-After"))
        }
        None => http::HeaderValue::from_static("Retry-After"),
    };
    headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, exposed);
}

#[cfg(test)]
mod tests {
    /// A large request keeps room for what it still holds, and none once that is little.
    #[tokio::test]
    #[allow(clippy::unwrap_used)]
    async fn a_large_request_gives_back_what_it_no_longer_holds() {
        use super::{MEMORY_UNIT, OF_SERVERS, Place};
        let place = Place::take(None, &OF_SERVERS, 7 * MEMORY_UNIT + 1)
            .await
            .unwrap();
        assert_eq!(place.as_ref().unwrap().slots.num_permits(), 8);
        let place = Place::take(place, &OF_SERVERS, 9 * MEMORY_UNIT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(place.slots.num_permits(), 9);
        let place = place.shrink(20 * MEMORY_UNIT).unwrap();
        assert_eq!(place.slots.num_permits(), 9);
        let place = place.shrink(2 * MEMORY_UNIT + 1).unwrap();
        assert_eq!(place.slots.num_permits(), 3);
        assert!(place.shrink(1000).is_none());
    }

    /// Also of a body that stays small.
    #[tokio::test(start_paused = true)]
    async fn a_body_has_to_arrive_in_time() {
        use super::{Body, Bytes, OF_USERS, body_text};
        use futures::{StreamExt as _, stream};
        let begun = tokio::time::Instant::now();
        let start = stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"{"))]);
        let body = Body::from_stream(start.chain(stream::pending()));
        assert!(body_text(body, 1000, &OF_USERS, None).await.is_err());
        assert!(begun.elapsed() >= OF_USERS.time);
    }

    /// The endpoints the spec lists as ones the server ACL MUST protect are protected by the
    /// room in their path, so each path has to name it as `room_id`.
    #[test]
    fn the_server_acl_sees_the_room_of_every_protected_endpoint() {
        use ruma::api::{Metadata, federation as f, path_builder::PathBuilder};
        fn paths<T: Metadata>() -> Vec<&'static str>
        where
            T::PathBuilder: PathBuilder,
        {
            T::PATH_BUILDER.all_paths().collect()
        }
        let protected = [
            paths::<f::membership::prepare_join_event::v1::Request>(),
            paths::<f::membership::create_join_event::v2::Request>(),
            paths::<f::membership::prepare_leave_event::v1::Request>(),
            paths::<f::membership::create_leave_event::v2::Request>(),
            paths::<f::membership::prepare_knock_event::v1::Request>(),
            paths::<f::membership::create_knock_event::v1::Request>(),
            paths::<f::membership::create_invite::v2::Request>(),
            paths::<f::event::get_room_state::v1::Request>(),
            paths::<f::event::get_room_state_ids::v1::Request>(),
            paths::<f::backfill::get_backfill::v1::Request>(),
            paths::<f::authorization::get_event_authorization::v1::Request>(),
            paths::<f::event::get_missing_events::v1::Request>(),
            paths::<f::event::get_event_by_timestamp::v1::Request>(),
        ];
        for path in protected.iter().flatten() {
            assert!(
                path.contains(&format!("{{{}}}", super::ROOM_PARAM)),
                "{path}"
            );
        }
    }

    #[test]
    fn the_room_is_read_from_the_path() {
        let room = |params: &[(&'static str, &'static str)]| {
            super::room_param(params.iter().copied()).map(|r| r.to_string())
        };
        assert_eq!(
            room(&[("room_id", "!a:example.org"), ("event_id", "$b")]).as_deref(),
            Some("!a:example.org")
        );
        assert_eq!(room(&[("room_id", "a")]), None);
        assert_eq!(room(&[("event_id", "$b")]), None);
    }

    #[test]
    fn only_the_file_of_an_upload_is_left_unread() {
        use ruma::api::client::media::{create_content, create_content_async, create_mxc_uri};
        assert!(super::is_upload::<create_content::v3::Request>());
        assert!(super::is_upload::<create_content_async::v3::Request>());
        assert!(!super::is_upload::<create_mxc_uri::v1::Request>());
    }

    #[test]
    fn cors_keeps_the_headers_a_handler_exposes() {
        let exposed = |own: Option<&'static str>| {
            let mut h = http::HeaderMap::new();
            if let Some(own) = own {
                h.insert(
                    http::header::ACCESS_CONTROL_EXPOSE_HEADERS,
                    http::HeaderValue::from_static(own),
                );
            }
            super::add_cors(&mut h);
            h[http::header::ACCESS_CONTROL_EXPOSE_HEADERS]
                .to_str()
                .unwrap()
                .to_owned()
        };
        assert_eq!(exposed(None), "Retry-After");
        assert_eq!(exposed(Some("ETag")), "ETag, Retry-After");
        assert_eq!(exposed(Some("ETag, retry-after")), "ETag, retry-after");
    }

    #[test]
    fn a_locked_account_may_only_log_out() {
        use ruma::api::client::{account, device, session, sync};
        assert!(super::allowed_when_locked::<session::logout::v3::Request>());
        assert!(super::allowed_when_locked::<session::logout_all::v3::Request>());
        assert!(!super::allowed_when_locked::<sync::sync_events::v3::Request>());
        assert!(!super::allowed_when_locked::<account::whoami::v3::Request>());
        assert!(!super::allowed_when_locked::<
            device::delete_device::v3::Request,
        >());
        assert!(!super::allowed_when_locked::<
            account::deactivate::v3::Request,
        >());
    }

    #[test]
    fn only_client_paths_look_at_a_token_they_do_not_need() {
        assert!(super::is_client_path("/_matrix/client/v3/profile/@a:b"));
        assert!(super::is_client_path("/_matrix/media/v3/download/b/x"));
        assert!(!super::is_client_path(
            "/_matrix/federation/v1/openid/userinfo"
        ));
        assert!(!super::is_client_path("/_matrix/key/v2/server"));
    }

    #[test]
    fn lock_and_suspension_errors_are_the_specs() {
        use axum::response::IntoResponse;
        let body = |e: crate::Error| {
            let resp = e.into_response();
            let status = resp.status();
            let bytes =
                futures::executor::block_on(axum::body::to_bytes(resp.into_body(), 4096)).unwrap();
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            )
        };
        let (status, locked) = body(asaroton_auth::AuthError::Locked.into());
        assert_eq!(status, http::StatusCode::UNAUTHORIZED);
        assert_eq!(locked["errcode"], "M_USER_LOCKED");
        assert_eq!(locked["soft_logout"], true);
        let (status, suspended) = body(crate::Error::suspended());
        assert_eq!(status, http::StatusCode::FORBIDDEN);
        assert_eq!(suspended["errcode"], "M_USER_SUSPENDED");
    }

    /// The status and error code for a request to `/messages` with this query.
    fn messages_error(query: &str) -> Option<(http::StatusCode, String)> {
        use axum::response::IntoResponse;
        use ruma::api::{IncomingRequestExt, client::message::get_message_events::v3::Request};
        let request = http::Request::get(format!(
            "https://a.test/_matrix/client/v3/rooms/!a:a.test/messages?{query}"
        ))
        .body(&[] as &[u8])
        .unwrap();
        let error = Request::try_from_http_request(request, &["!a:a.test"]).err()?;
        let response = super::map_request_error(error).into_response();
        let status = response.status();
        let body = futures::executor::block_on(axum::body::to_bytes(response.into_body(), 4096));
        let body: serde_json::Value = serde_json::from_slice(&body.unwrap()).unwrap();
        Some((status, body["errcode"].as_str().unwrap().to_owned()))
    }

    #[test]
    fn a_missing_parameter_is_told_from_a_wrong_one() {
        let refused = |code: &str| Some((http::StatusCode::BAD_REQUEST, code.to_owned()));
        assert_eq!(messages_error("dir=b"), None);
        assert_eq!(messages_error("limit=5"), refused("M_MISSING_PARAM"));
        assert_eq!(messages_error(""), refused("M_MISSING_PARAM"));
        assert_eq!(messages_error("dir=x"), refused("M_INVALID_PARAM"));
        assert_eq!(
            messages_error("dir=b&limit=many"),
            refused("M_INVALID_PARAM")
        );
    }

    #[test]
    fn a_parameter_is_there_with_any_value() {
        let has = |query| super::has_param(query, "access_token");
        assert!(has(Some("access_token=a")) && has(Some("x=1&access_token=")));
        assert!(!has(None) && !has(Some("")) && !has(Some("my_access_token=a&x=access_token")));
    }

    #[test]
    fn nul_anywhere_in_a_body_is_found() {
        let found = |s: &str| super::holds_nul(s.as_bytes());
        assert!(found(r#"{"displayname": "a\u0000b"}"#));
        assert!(found(r#"{"a": [1, {"b": "\u0000"}]}"#));
        assert!(found(r#"{"a\u0000": 1}"#));
        assert!(
            !found(r#"{"body": "a\\u0000b", "n": 0}"#),
            "an escaped backslash is no NUL"
        );
        assert!(!found(r#"["plain", 1, null, true]"#));
    }
}
