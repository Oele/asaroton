//! Signed outbound federation requests.

use std::{borrow::Cow, net::SocketAddr, sync::Arc, time::Duration};

use asaroton_service::Services;
use ruma::{
    OwnedServerName, ServerName,
    api::{
        IncomingResponseExt, MatrixVersion, OutgoingRequest, OutgoingRequestExt, SupportedVersions,
        auth_scheme::NoAuthentication,
        error::FromHttpResponseError,
        federation::{
            authentication::{
                ServerSignatures, XMatrix, XMatrixSigningInput, XMatrixVerificationError,
            },
            transactions::send_transaction_message,
        },
        path_builder::{PathBuilder, SinglePath, VersionHistory},
    },
};

use tokio::time::Instant;

use crate::{
    Error, FederationConfig, Result,
    answers::{AnswerMemory, AnswerShare},
    discovery::Discovery,
};

/// Timeout for ordinary federation requests. Joins and state fetches use a longer one.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const LONG_TIMEOUT: Duration = Duration::from_secs(180);
/// How long a request may take in all, and how long it may go on without bringing anything.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Patience {
    pub(crate) whole: Duration,
    pub(crate) quiet: Option<Duration>,
}

impl From<Duration> for Patience {
    fn from(whole: Duration) -> Self {
        Self { whole, quiet: None }
    }
}

/// For the files of other servers. Another server may wait 20 s for a file that is still being
/// uploaded there (the specification's `timeout_ms`), so it is given somewhat longer.
pub(crate) const FOR_MEDIA: Patience = Patience {
    whole: LONG_TIMEOUT,
    quiet: Some(Duration::from_secs(30)),
};
/// ... from the endpoint without authentication, which is asked second.
const FOR_LEGACY_MEDIA: Patience = Patience {
    whole: Duration::from_secs(120),
    ..FOR_MEDIA
};

/// Fewer bytes than this count as nothing, where [`Patience::quiet`] is looked at.
const LEAST_BROUGHT: usize = 64 * 1024;

/// Timeout for `/send`. A busy server can take minutes over one transaction, and giving up
/// early only means it sees the retry while it is still working on the first attempt.
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(120);

/// The most of an answer that is read, by kind of request. Without a limit, a server could
/// stream for as long as the timeout allows and fill memory (tracker #139). Ordinary queries
/// (profiles, keys, single events, directory, `/state_ids`) are small; a transaction's answer
/// says what became of at most 50 PDUs; backfill and missing events carry at most a hundred
/// PDUs; only a join of a large room (its state and auth chain) runs to hundreds of megabytes.
pub(crate) const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const MAX_TRANSACTION_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_LONG_RESPONSE_BYTES: usize = 512 * 1024 * 1024;
/// Backfill and missing events: a hundred PDUs of at most 64 KiB, with room to spare.
pub(crate) const MAX_SMALL_LONG_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// Answers parsed into a JSON value (an invite over version 1, a token for calls): small by
/// nature, while a JSON value takes many times its text (tracker #156).
const MAX_JSON_VALUE_RESPONSE_BYTES: usize = 1024 * 1024;
/// A server's own keys: a few KB.
const MAX_KEY_RESPONSE_BYTES: usize = 128 * 1024;
/// The most of an error answer that is read and kept: a Matrix error is a short JSON object.
/// The whole of it was read up to the endpoint's limit (512 MiB for joins), kept in the error
/// and written into every log line about it (tracker #156).
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// What a destination answered to a transaction, whatever the status.
#[derive(Debug)]
pub struct TransactionReply {
    pub status: http::StatusCode,
    /// The `Retry-After` header, when it gives a number of seconds.
    pub retry_after: Option<Duration>,
    pub body: bytes::Bytes,
}

/// What a request brings, unless it brings nothing until `quiet`.
pub(crate) async fn unless_quiet<T>(
    destination: &ServerName,
    quiet: Option<Instant>,
    coming: impl Future<Output = reqwest::Result<T>>,
) -> Result<T> {
    let came = match quiet {
        None => coming.await,
        Some(at) => (tokio::time::timeout_at(at, coming).await).map_err(|_| {
            let why = "it brings nothing, or hardly anything".to_owned();
            Error::Transport(destination.to_owned(), why)
        })?,
    };
    came.map_err(|e| Error::Transport(destination.to_owned(), error_chain(&e)))
}

/// The `Retry-After` header, when it gives a number of seconds.
pub(crate) fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let seconds = headers.get(http::header::RETRY_AFTER)?.to_str().ok()?;
    seconds.trim().parse().ok().map(Duration::from_secs)
}

/// Read a response body, giving up as soon as it is known to be larger than `max`: first by
/// what the sender announces, then by what actually arrives. Nothing beyond the limit is
/// kept in memory. With `quiet`, giving up as well when that long hardly anything comes.
pub(crate) async fn read_body(
    destination: &ServerName,
    resp: reqwest::Response,
    max: Option<usize>,
    quiet: Option<Duration>,
) -> Result<bytes::Bytes> {
    read_shared_body(destination, resp, max, quiet, None).await
}

/// [`read_body`] of an answer that shares its memory with others.
async fn read_shared_body(
    destination: &ServerName,
    mut resp: reqwest::Response,
    max: Option<usize>,
    quiet: Option<Duration>,
    mut share: Option<&mut AnswerShare>,
) -> Result<bytes::Bytes> {
    let Some(max) = max else {
        return unless_quiet(destination, None, resp.bytes()).await;
    };
    let size = resp.content_length();
    let too_large = || Error::TooLarge(destination.to_owned(), max, size);
    if size.is_some_and(|len| usize::try_from(len).map_or(true, |len| len > max)) {
        return Err(too_large());
    }
    let mut body = bytes::BytesMut::new();
    let end = || quiet.map(|quiet| Instant::now() + quiet);
    let (mut until, mut brought) = (end(), 0);
    while let Some(chunk) = unless_quiet(destination, until, resp.chunk()).await? {
        if body.len() + chunk.len() > max {
            return Err(too_large());
        }
        if let Some(share) = share.as_deref_mut()
            && !share.grow_to(body.len() + chunk.len())
        {
            return Err(crate::join::too_busy());
        }
        body.extend_from_slice(&chunk);
        brought += chunk.len();
        if brought >= LEAST_BROUGHT {
            (until, brought) = (end(), 0);
        }
    }
    Ok(body.freeze())
}

/// The beginning of an error answer, at most [`MAX_ERROR_BODY_BYTES`] of it; the rest is not
/// read. A transport error while reading ends it early, and so does `quiet`.
pub(crate) async fn read_error_body(
    destination: &ServerName,
    mut resp: reqwest::Response,
    quiet: Option<Duration>,
) -> String {
    let until = quiet.map(|quiet| Instant::now() + quiet);
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY_BYTES {
        let Ok(Some(chunk)) = unless_quiet(destination, until, resp.chunk()).await else {
            break;
        };
        let room = MAX_ERROR_BODY_BYTES - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(room)]);
    }
    String::from_utf8_lossy(&body).into_owned()
}

/// An error with its sources, as reqwest's top-level message hides the actual cause. The address
/// it names goes without its query, which may hold a token.
pub(crate) fn error_chain(e: &reqwest::Error) -> String {
    let mut message = e.to_string();
    if let Some(query) = e.url().and_then(reqwest::Url::query) {
        message = message.replace(&format!("?{query}"), "");
    }
    let mut parts = vec![message];
    let mut source = std::error::Error::source(e);
    while let Some(s) = source {
        parts.push(s.to_string());
        source = s.source();
    }
    parts.join(": ")
}

/// DNS hook: honour discovery overrides, otherwise system DNS.
struct OverrideResolver {
    overrides: Arc<dashmap::DashMap<String, Vec<SocketAddr>>>,
    fallback: Arc<hickory_resolver::TokioResolver>,
    /// The ranges that may be reached although they are not public (tracker #144).
    allowed: Arc<[crate::outbound::IpRange]>,
    /// Hosts of `insecure_http_servers` (lower case), which may be anywhere.
    exempt: Arc<std::collections::HashSet<String>>,
}

impl reqwest::dns::Resolve for OverrideResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let overrides = Arc::clone(&self.overrides);
        let fallback = Arc::clone(&self.fallback);
        let allowed = Arc::clone(&self.allowed);
        let exempt = Arc::clone(&self.exempt);
        Box::pin(async move {
            let host = name.as_str().to_ascii_lowercase();
            // Checked when discovery put them there.
            if let Some(addrs) = overrides.get(&host) {
                let v = addrs.clone();
                return Ok(Box::new(v.into_iter()) as reqwest::dns::Addrs);
            }
            let ips = fallback
                .lookup_ip(host.as_str())
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            let anywhere = exempt.contains(&host);
            let addrs: Vec<SocketAddr> = ips
                .iter()
                .filter(|ip| anywhere || crate::outbound::permitted(&allowed, *ip))
                .map(|ip| SocketAddr::new(ip, 0))
                .collect();
            if addrs.is_empty() {
                tracing::info!(%host, "not contacting a server at an internal address");
                return Err(format!("{host} does not resolve to a public address").into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// HTTP client that signs requests as this server.
#[derive(Clone)]
pub struct FederationClient {
    services: Arc<Services>,
    discovery: Discovery,
    http: reqwest::Client,
    /// For the answers to joins.
    pub(crate) join_answers: AnswerMemory,
}

impl std::fmt::Debug for FederationClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FederationClient")
    }
}

/// Path builders used by federation endpoints, and how to feed them.
pub trait FedPath: PathBuilder {
    fn input(versions: &SupportedVersions) -> Self::Input<'_>;
}

impl FedPath for SinglePath {
    fn input(_versions: &SupportedVersions) -> Self::Input<'_> {}
}

impl FedPath for VersionHistory {
    fn input(versions: &SupportedVersions) -> Self::Input<'_> {
        Cow::Borrowed(versions)
    }
}

/// Versions we assume peers speak (all paths are stable `v1`/`v2` federation paths anyway).
fn supported_versions() -> SupportedVersions {
    SupportedVersions {
        versions: [MatrixVersion::V1_1, MatrixVersion::V1_11]
            .into_iter()
            .collect(),
        features: std::collections::BTreeSet::default(),
    }
}

/// The HTTP client for requests to other servers. It finds a host through `overrides` first
/// (see [`Discovery`]): the name in a request's URL is the one the certificate must be valid
/// for, which for a server behind an SRV record is not the host to connect to.
fn http_client(
    overrides: Arc<dashmap::DashMap<String, Vec<SocketAddr>>>,
    config: &FederationConfig,
) -> Result<reqwest::Client> {
    let resolver = hickory_resolver::TokioResolver::builder_tokio()
        .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?
        .build()
        .map_err(|e| Error::Protocol(format!("dns resolver: {e}")))?;
    // HTTP/1.1 only: with HTTP/2 the explicit `Host` header (the delegated name, possibly
    // with a port) next to `:authority` makes some servers (Synapse's own HTTP/2 stack)
    // reset the stream with a protocol error.
    let mut builder = reqwest::Client::builder()
        .user_agent(concat!("asaroton/", env!("CARGO_PKG_VERSION")))
        .http1_only()
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(90))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(OverrideResolver {
            overrides,
            fallback: Arc::new(resolver),
            allowed: crate::outbound::parse_ranges(&config.allowed_internal_ranges)?,
            exempt: Arc::new(
                config
                    .insecure_http_servers
                    .iter()
                    .map(|s| s.host().to_ascii_lowercase())
                    .collect(),
            ),
        }));
    for pem in &config.extra_ca_certs_pem {
        for cert in reqwest::Certificate::from_pem_bundle(pem)
            .map_err(|e| Error::Protocol(format!("ca cert: {e}")))?
        {
            builder = builder.add_root_certificate(cert);
        }
    }
    if config.danger_accept_invalid_certs {
        builder = builder.danger_accept_invalid_certs(true);
    }
    builder
        .build()
        .map_err(|e| Error::Protocol(format!("http client: {e}")))
}

impl FederationClient {
    pub fn new(
        services: Arc<Services>,
        discovery: Discovery,
        config: &FederationConfig,
    ) -> Result<Self> {
        let http = http_client(Arc::clone(&discovery.overrides), config)?;
        Ok(Self {
            services,
            discovery,
            http,
            join_answers: AnswerMemory::default(),
        })
    }

    /// Send a ruma federation request to `destination` and parse the response.
    pub async fn send<R>(&self, destination: &ServerName, request: R) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        self.send_with_timeout(
            destination,
            request,
            REQUEST_TIMEOUT,
            Some(MAX_RESPONSE_BYTES),
        )
        .await
    }

    /// Like [`Self::send`] for a question with a small answer: an event, a profile, an alias.
    pub async fn send_small<R>(
        &self,
        destination: &ServerName,
        request: R,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        self.send_with_timeout(
            destination,
            request,
            REQUEST_TIMEOUT,
            Some(MAX_JSON_VALUE_RESPONSE_BYTES),
        )
        .await
    }

    /// Send an unauthenticated federation request (server key discovery).
    pub async fn send_unauthenticated<R>(
        &self,
        destination: &ServerName,
        request: R,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = NoAuthentication> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        let resolved = self.discovery.resolve(destination).await?;
        let base = resolved.base_url();
        let versions = supported_versions();
        let http_req: http::Request<Vec<u8>> = request
            .try_into_http_request(&base, (), <R::PathBuilder as FedPath>::input(&versions))
            .map_err(|e| Error::Protocol(format!("building request: {e}")))?;
        self.dispatch::<R>(
            destination,
            &resolved,
            http_req,
            REQUEST_TIMEOUT.into(),
            Some(MAX_RESPONSE_BYTES),
            None,
        )
        .await
    }

    /// Like [`Self::send`] with a longer timeout (joins, state fetches, backfill).
    pub async fn send_long<R>(
        &self,
        destination: &ServerName,
        request: R,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        self.send_with_timeout(
            destination,
            request,
            LONG_TIMEOUT,
            Some(MAX_LONG_RESPONSE_BYTES),
        )
        .await
    }

    /// Like [`Self::send_long`] for an answer that takes its memory from `share`.
    pub(crate) async fn send_shared<R>(
        &self,
        destination: &ServerName,
        request: R,
        share: &mut AnswerShare,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        let resolved = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &resolved, request)?;
        self.dispatch::<R>(
            destination,
            &resolved,
            http_req,
            LONG_TIMEOUT.into(),
            Some(MAX_LONG_RESPONSE_BYTES),
            Some(share),
        )
        .await
    }

    /// Like [`Self::send`] for a file, refusing a response body of more than `max_body` bytes:
    /// the size of what comes back is the remote server's choice.
    pub(crate) async fn send_for_media<R>(
        &self,
        destination: &ServerName,
        request: R,
        max_body: usize,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        self.send_with_timeout(destination, request, FOR_MEDIA, Some(max_body))
            .await
    }

    /// Send a transaction and hand back the answer as it came, so the sender can tell a
    /// refusal that will pass from one that will not. Only failing to get an answer at all is
    /// an error here.
    pub async fn send_transaction(
        &self,
        destination: &ServerName,
        request: send_transaction_message::v1::Request,
    ) -> Result<TransactionReply> {
        let resolved = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &resolved, request)?;
        let (status, headers, body) = self
            .exchange(
                destination,
                &resolved,
                http_req,
                TRANSACTION_TIMEOUT.into(),
                Some(MAX_TRANSACTION_RESPONSE_BYTES),
                None,
            )
            .await?;
        Ok(TransactionReply {
            status,
            retry_after: retry_after(&headers),
            body,
        })
    }

    pub(crate) async fn send_with_timeout<R>(
        &self,
        destination: &ServerName,
        request: R,
        patience: impl Into<Patience>,
        max_body: Option<usize>,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest<Authentication = ServerSignatures> + std::fmt::Debug,
        R::PathBuilder: FedPath,
        R::EndpointError: std::fmt::Debug,
    {
        let resolved = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &resolved, request)?;
        self.dispatch::<R>(
            destination,
            &resolved,
            http_req,
            patience.into(),
            max_body,
            None,
        )
        .await
    }

    /// The body of the answer as it came, for an answer whose ruma type does not say all of it.
    pub(crate) async fn send_for_body<R>(
        &self,
        destination: &ServerName,
        request: R,
        timeout: Duration,
        max_body: usize,
    ) -> Result<bytes::Bytes>
    where
        R: OutgoingRequest<Authentication = ServerSignatures>,
        R::PathBuilder: FedPath,
    {
        let resolved = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &resolved, request)?;
        let (status, _, body) = self
            .exchange(
                destination,
                &resolved,
                http_req,
                timeout.into(),
                Some(max_body),
                None,
            )
            .await?;
        if !status.is_success() {
            return Err(Error::RemoteError {
                server: destination.to_owned(),
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(body)
    }

    /// Turn a ruma request into an HTTP request signed as this server.
    fn signed<R>(
        &self,
        destination: &ServerName,
        resolved: &crate::discovery::Resolved,
        request: R,
    ) -> Result<http::Request<Vec<u8>>>
    where
        R: OutgoingRequest<Authentication = ServerSignatures>,
        R::PathBuilder: FedPath,
    {
        let signing = XMatrixSigningInput::new(
            self.services.config.server_name.clone(),
            destination.to_owned(),
            self.services.signing_key.key_pair(),
        );
        let versions = supported_versions();
        request
            .try_into_http_request(
                &resolved.base_url(),
                signing,
                <R::PathBuilder as FedPath>::input(&versions),
            )
            .map_err(|e| Error::Protocol(format!("building request: {e}")))
    }

    async fn dispatch<R>(
        &self,
        destination: &ServerName,
        resolved: &crate::discovery::Resolved,
        http_req: http::Request<Vec<u8>>,
        patience: Patience,
        max_body: Option<usize>,
        share: Option<&mut AnswerShare>,
    ) -> Result<R::IncomingResponse>
    where
        R: OutgoingRequest,
        R::EndpointError: std::fmt::Debug,
    {
        let (status, headers, bytes) = self
            .exchange(destination, resolved, http_req, patience, max_body, share)
            .await?;
        if !status.is_success() {
            return Err(Error::RemoteError {
                server: destination.to_owned(),
                status,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
        let mut builder = http::Response::builder().status(status);
        for (k, v) in &headers {
            builder = builder.header(k, v);
        }
        let http_resp = builder
            .body(bytes.as_ref())
            .map_err(|e| Error::Protocol(e.to_string()))?;
        R::IncomingResponse::try_from_http_response(http_resp).map_err(|e| match e {
            FromHttpResponseError::Deserialization(d) => {
                Error::Protocol(format!("{destination}: bad response: {d}"))
            }
            FromHttpResponseError::Server(s) => Error::Protocol(format!("{destination}: {s:?}")),
            other => Error::Protocol(format!("{destination}: {other}")),
        })
    }

    /// Perform the HTTP exchange for a prepared request; any status is an answer.
    async fn exchange(
        &self,
        destination: &ServerName,
        resolved: &crate::discovery::Resolved,
        http_req: http::Request<Vec<u8>>,
        patience: Patience,
        max_body: Option<usize>,
        share: Option<&mut AnswerShare>,
    ) -> Result<(http::StatusCode, http::HeaderMap, bytes::Bytes)> {
        let (parts, body) = http_req.into_parts();

        let mut req = self
            .http
            .request(parts.method.clone(), parts.uri.to_string())
            .timeout(patience.whole)
            .body(body);
        for (k, v) in &parts.headers {
            req = req.header(k, v);
        }
        req = req.header(http::header::HOST, &resolved.host_header);
        let resp = self.answer(destination, req, patience.quiet).await?;
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = if status.is_success() {
            read_shared_body(destination, resp, max_body, patience.quiet, share).await?
        } else {
            bytes::Bytes::from(read_error_body(destination, resp, patience.quiet).await)
        };
        Ok((status, headers, bytes))
    }

    /// Sends a request and gives the beginning of the answer. A server that does not answer may
    /// have moved.
    async fn answer(
        &self,
        destination: &ServerName,
        request: reqwest::RequestBuilder,
        quiet: Option<Duration>,
    ) -> Result<reqwest::Response> {
        let until = quiet.map(|quiet| Instant::now() + quiet);
        let answer = unless_quiet(destination, until, request.send()).await;
        if answer.is_err() {
            self.discovery.invalidate(destination).await;
        }
        answer
    }

    /// A signed request with a JSON body to an endpoint ruma does not model, returning the
    /// JSON response. Matrix errors from the remote come back as [`Error::RemoteError`].
    pub async fn send_signed_json(
        &self,
        destination: &ServerName,
        method: http::Method,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let resolved = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", resolved.base_url());
        let bytes = body
            .map(serde_json::to_vec)
            .transpose()?
            .unwrap_or_default();
        let mut builder = http::Request::builder().method(method).uri(&url);
        if body.is_some() {
            builder = builder.header(http::header::CONTENT_TYPE, "application/json");
        }
        let request = builder
            .body(bytes)
            .map_err(|e| Error::Protocol(format!("building request: {e}")))?;
        let signing = XMatrixSigningInput::new(
            self.services.config.server_name.clone(),
            destination.to_owned(),
            self.services.signing_key.key_pair(),
        );
        let auth = XMatrix::sign_http_request(&request, signing)
            .map_err(|e| Error::Protocol(format!("signing request: {e}")))?;
        let (parts, body) = request.into_parts();
        let mut req = self
            .http
            .request(parts.method, url)
            .timeout(REQUEST_TIMEOUT)
            .header(http::header::AUTHORIZATION, http::HeaderValue::from(&auth))
            .header(http::header::HOST, &resolved.host_header)
            .body(body);
        for (k, v) in &parts.headers {
            req = req.header(k, v);
        }
        let resp = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                self.discovery.invalidate(destination).await;
                return Err(Error::Transport(destination.to_owned(), error_chain(&e)));
            }
        };
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::RemoteError {
                server: destination.to_owned(),
                status,
                body: read_error_body(destination, resp, None).await,
            });
        }
        let bytes = read_body(destination, resp, Some(MAX_JSON_VALUE_RESPONSE_BYTES), None).await?;
        serde_json::from_slice(&bytes)
            .map_err(|e| Error::Protocol(format!("{destination}: bad JSON: {e}")))
    }

    /// Unsigned `GET` returning JSON (server keys, `openid/userinfo`).
    pub async fn get_json(
        &self,
        destination: &ServerName,
        path: &str,
    ) -> Result<serde_json::Value> {
        let resolved = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", resolved.base_url());
        let req = self
            .http
            .get(&url)
            .header(http::header::HOST, &resolved.host_header)
            .timeout(REQUEST_TIMEOUT);
        let resp = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                self.discovery.invalidate(destination).await;
                return Err(Error::Transport(destination.to_owned(), error_chain(&e)));
            }
        };
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::RemoteError {
                server: destination.to_owned(),
                status,
                body: read_error_body(destination, resp, None).await,
            });
        }
        let bytes = read_body(destination, resp, Some(MAX_KEY_RESPONSE_BYTES), None).await?;
        serde_json::from_slice(&bytes)
            .map_err(|e| Error::Protocol(format!("{destination}: bad JSON: {e}")))
    }

    /// Unauthenticated GET of a binary resource: bytes, content type and disposition.
    pub(crate) async fn get_bytes(
        &self,
        destination: &ServerName,
        path: &str,
        max_body: usize,
    ) -> Result<(Vec<u8>, String, Option<String>)> {
        let resolved = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", resolved.base_url());
        let req = self
            .http
            .get(&url)
            .header(http::header::HOST, &resolved.host_header)
            .timeout(FOR_LEGACY_MEDIA.whole);
        let quiet = FOR_LEGACY_MEDIA.quiet;
        let resp = self.answer(destination, req, quiet).await?;
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let disposition = resp
            .headers()
            .get(http::header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if !status.is_success() {
            return Err(Error::RemoteError {
                server: destination.to_owned(),
                status,
                body: read_error_body(destination, resp, quiet).await,
            });
        }
        let bytes = read_body(destination, resp, Some(max_body), quiet).await?;
        Ok((bytes.to_vec(), content_type, disposition))
    }

    /// Verify the `X-Matrix` signature of an incoming request, with the keys that
    /// [`Self::inbound_keys`] found for its headers. Returns the origin server.
    pub fn verify_inbound(
        &self,
        InboundKeys(xm, keys): InboundKeys,
        request: &http::Request<&[u8]>,
    ) -> Result<OwnedServerName> {
        use ruma::signatures::VerificationError;

        let us = &self.services.config.server_name;
        let bad = |e: String| Error::Unauthorized(format!("bad request signature: {e}"));
        match xm.verify_http_request(request, us, &keys) {
            Ok(()) => {}
            // The body is no canonical JSON.
            Err(XMatrixVerificationError::Signature(VerificationError::Json(e))) => {
                // The parts of a transaction are looked at one by one, and one that is not to be
                // had holds up none of the others.
                let written = is_transaction(request)
                    .then(|| std::str::from_utf8(request.body()).ok())
                    .flatten()
                    .and_then(|body| asaroton_core::as_written::canonical(body).ok());
                let Some(written) = written else {
                    return Err(asaroton_service::Error::bad_json(format!(
                        "The request body is not canonical JSON: {e}"
                    ))
                    .into());
                };
                verify_text(&xm, &keys, &written, request, us).map_err(|e| bad(e.to_string()))?;
            }
            Err(e) => return Err(bad(e.to_string())),
        }
        Ok(xm.origin)
    }

    /// Whether the request brings a transaction with a signature over its body as it is, which
    /// is so when the body was sent as canonical JSON has it. Nothing of it is read as values.
    pub fn is_signed_as_sent(
        &self,
        InboundKeys(xm, keys): &InboundKeys,
        request: &http::Request<&[u8]>,
    ) -> bool {
        let us = &self.services.config.server_name;
        is_transaction(request)
            && std::str::from_utf8(request.body())
                .is_ok_and(|body| verify_text(xm, keys, body, request, us).is_ok())
    }

    /// The keys to verify an incoming request with.
    pub async fn inbound_keys(
        &self,
        fed: &crate::Federation,
        headers: &http::HeaderMap,
    ) -> Result<InboundKeys> {
        let xm = XMatrix::extract_from_http_headers(headers)
            .map_err(|e| Error::Unauthorized(format!("invalid X-Matrix header: {e}")))?;
        if let Some(dest) = &xm.destination
            && *dest != self.services.config.server_name
        {
            return Err(Error::Unauthorized(
                "X-Matrix destination is not this server".into(),
            ));
        }
        let keys = fed.request_key(&xm.origin, &xm.key).await?;
        Ok(InboundKeys(xm, keys))
    }
}

/// Whether the request brings a transaction.
fn is_transaction(request: &http::Request<&[u8]>) -> bool {
    request
        .uri()
        .path()
        .starts_with("/_matrix/federation/v1/send/")
}

/// Verifies the signature of a request over `content`, its body as canonical JSON has it.
fn verify_text(
    xm: &XMatrix,
    keys: &ruma::signatures::PublicKeyMap,
    content: &str,
    request: &http::Request<&[u8]>,
    destination: &ServerName,
) -> std::result::Result<(), ruma::signatures::VerificationError> {
    use ruma::signatures::{VerificationError, verify_canonical_json_bytes};

    let key = (keys.get(xm.origin.as_str()))
        .and_then(|keys| keys.get(xm.key.as_str()))
        .ok_or_else(|| VerificationError::NoPublicKeysForEntity(xm.origin.to_string()))?;
    let uri = request
        .uri()
        .path_and_query()
        .map_or("", |uri| uri.as_str());
    let method = request.method().as_str();
    let [destination, method, origin, uri] =
        [destination.as_str(), method, xm.origin.as_str(), uri].map(serde_json::Value::from);
    let signed = format!(
        r#"{{"content":{content},"destination":{destination},"method":{method},"origin":{origin},"uri":{uri}}}"#
    );
    verify_canonical_json_bytes(
        &xm.key.algorithm(),
        key.as_bytes(),
        xm.sig.as_bytes(),
        signed.as_bytes(),
    )
}

/// Who an incoming request says it is from, and the keys of that server.
#[derive(Debug)]
pub struct InboundKeys(XMatrix, ruma::signatures::PublicKeyMap);

impl InboundKeys {
    pub(crate) fn origin(&self) -> &ServerName {
        &self.0.origin
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::discovery::Resolved;

    #[tokio::test]
    async fn an_error_does_not_tell_the_query() {
        // Nothing listens on a port that was free a moment ago.
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap();
        drop(free);
        let url = format!("http://{address}/openid/userinfo?access_token=secret%2Ftoken");
        let refused = reqwest::Client::new().get(url).send().await.unwrap_err();
        let told = error_chain(&refused);
        assert!(told.contains("/openid/userinfo"), "{told}");
        assert!(!told.contains("secret") && !told.contains('?'), "{told}");
    }

    /// A self-signed certificate for the made-up name `delegated.test` and its key, generated
    /// for this test. Nothing trusts it except the client this test builds.
    const CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBpTCCAUugAwIBAgIUDCSRrxrAYv6ZLX3K8gcWNAlBML4wCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOZGVsZWdhdGVkLnRlc3QwIBcNMjYxMTA2MTQzODU3WhgPMjEy
NjEwMTMxNDM4NTdaMBkxFzAVBgNVBAMMDmRlbGVnYXRlZC50ZXN0MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEVwDPssK5aOXnNxHOlkl+PazgEWXIJUY/yQxqRrOp
viMKtOY+BUS6wXu+yzOIYPFbc5PVVj/Tye8XGSoZ123nxqNvMG0wDAYDVR0TAQH/
BAIwADAZBgNVHREEEjAQgg5kZWxlZ2F0ZWQudGVzdDAOBgNVHQ8BAf8EBAMCB4Aw
EwYDVR0lBAwwCgYIKwYBBQUHAwEwHQYDVR0OBBYEFCJZoOZIEf0zlTEICdzNWWgi
FcR7MAoGCCqGSM49BAMCA0gAMEUCIQCSvau+oNqaisG8TPBLFOvl6Sq7+Lgs+JpO
VaQE6p2jjwIgDOMR+3YgMIXs++5B7mcm8VLqX2ak78imznn8fByzmVg=
-----END CERTIFICATE-----
";
    const KEY: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgjQtZJo7fmXku0kpt
//hCOsgVNou59FK5Itqlb6jjuXShRANCAARXAM+ywrlo5ec3Ec6WSX49rOARZcgl
Rj/JDGpGs6m+Iwq05j4FRLrBe77LM4hg8Vtzk9VWP9PJ7xcZKhnXbefG
-----END PRIVATE KEY-----
";

    /// A TLS server on a local port that answers every request with 200 and notes the server
    /// name each client asked for in the handshake.
    async fn tls_listener() -> (u16, Arc<Mutex<Vec<Option<String>>>>) {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let certs = vec![CertificateDer::from_pem_slice(CERT).unwrap()];
        let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let asked: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let seen = Arc::clone(&asked);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (acceptor, seen) = (acceptor.clone(), Arc::clone(&seen));
                tokio::spawn(async move {
                    // A client that does not like the certificate ends the handshake.
                    let Ok(mut tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    let name = tls.get_ref().1.server_name().map(str::to_owned);
                    seen.lock().unwrap().push(name);
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match tls.read(&mut buf).await {
                            Ok(n) if n > 0 => request.extend_from_slice(&buf[..n]),
                            _ => return,
                        }
                    }
                    let _ = tls
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                        )
                        .await;
                    let _ = tls.shutdown().await;
                });
            }
        });
        (port, asked)
    }

    fn behind_srv(name: &str, port: u16) -> Resolved {
        Resolved {
            // The target of the SRV record. It has no address of its own here: the test
            // passes only if nobody looks it up.
            host: "target.invalid".to_owned(),
            port,
            host_header: name.to_owned(),
            tls_name: name.to_owned(),
            insecure: false,
        }
    }

    #[tokio::test]
    async fn a_server_behind_an_srv_record_is_asked_for_by_its_own_name() {
        let (port, asked) = tls_listener().await;
        // What discovery leaves for the DNS hook: the names, at the address of the target.
        // The port in the URL is the one that counts.
        let overrides: Arc<dashmap::DashMap<String, Vec<SocketAddr>>> = Arc::default();
        let target = SocketAddr::from(([127, 0, 0, 1], port));
        overrides.insert("delegated.test".to_owned(), vec![target]);
        overrides.insert("other.test".to_owned(), vec![target]);
        let config = FederationConfig {
            extra_ca_certs_pem: vec![CERT.to_vec()],
            ..Default::default()
        };
        let http = http_client(overrides, &config).unwrap();

        let server = behind_srv("delegated.test", port);
        let answer = http
            .get(format!(
                "{}/_matrix/federation/v1/version",
                server.base_url()
            ))
            .header(http::header::HOST, &server.host_header)
            .send()
            .await
            .expect("the request reaches the target");
        assert_eq!(answer.status(), 200);
        assert_eq!(
            *asked.lock().unwrap(),
            vec![Some("delegated.test".to_owned())],
            "the handshake asks for the delegated name, not for the SRV target"
        );

        // Whoever answers at the target has to hold a certificate for the name that was
        // asked for. The listener's is for `delegated.test` only.
        let other = behind_srv("other.test", port);
        let refused = http
            .get(format!(
                "{}/_matrix/federation/v1/version",
                other.base_url()
            ))
            .header(http::header::HOST, &other.host_header)
            .send()
            .await
            .expect_err("a certificate for another name is not accepted");
        let why = error_chain(&refused);
        assert!(
            why.contains("certificate") && !why.contains("dns"),
            "refused for the certificate: {why}"
        );
    }
}
