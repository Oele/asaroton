//! Signed outbound federation requests.

use std::{borrow::Cow, sync::Arc, time::Duration};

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
    Error, Result,
    answers::{AnswerMemory, AnswerShare},
    discovery::{Discovery, Found, Resolved},
    once_more,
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

/// HTTP client that signs requests as this server.
#[derive(Clone)]
pub struct FederationClient {
    services: Arc<Services>,
    discovery: Discovery,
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

impl FederationClient {
    pub fn new(services: Arc<Services>, discovery: Discovery) -> Self {
        Self {
            services,
            discovery,
            join_answers: AnswerMemory::default(),
        }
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
        let found = self.discovery.resolve(destination).await?;
        let base = found.at.base_url();
        let versions = supported_versions();
        let http_req: http::Request<Vec<u8>> = request
            .try_into_http_request(&base, (), <R::PathBuilder as FedPath>::input(&versions))
            .map_err(|e| Error::Protocol(format!("building request: {e}")))?;
        self.dispatch::<R>(
            destination,
            &found,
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
        let found = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &found.at, request)?;
        self.dispatch::<R>(
            destination,
            &found,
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
        let found = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &found.at, request)?;
        let (status, headers, body) = self
            .exchange(
                destination,
                &found,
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
        let found = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &found.at, request)?;
        self.dispatch::<R>(
            destination,
            &found,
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
        let found = self.discovery.resolve(destination).await?;
        let http_req = self.signed(destination, &found.at, request)?;
        let (status, _, body) = self
            .exchange(
                destination,
                &found,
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
        at: &Resolved,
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
                &at.base_url(),
                signing,
                <R::PathBuilder as FedPath>::input(&versions),
            )
            .map_err(|e| Error::Protocol(format!("building request: {e}")))
    }

    async fn dispatch<R>(
        &self,
        destination: &ServerName,
        found: &Found,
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
            .exchange(destination, found, http_req, patience, max_body, share)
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
        found: &Found,
        http_req: http::Request<Vec<u8>>,
        patience: Patience,
        max_body: Option<usize>,
        share: Option<&mut AnswerShare>,
    ) -> Result<(http::StatusCode, http::HeaderMap, bytes::Bytes)> {
        let (parts, body) = http_req.into_parts();

        let mut req = found
            .http
            .request(parts.method.clone(), parts.uri.to_string())
            .timeout(patience.whole)
            .body(body);
        for (k, v) in &parts.headers {
            req = req.header(k, v);
        }
        req = req.header(http::header::HOST, &found.at.host_header);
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
        let answer = unless_quiet(destination, until, once_more::send(request)).await;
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
        let found = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", found.at.base_url());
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
        let mut req = found
            .http
            .request(parts.method, url)
            .timeout(REQUEST_TIMEOUT)
            .header(http::header::AUTHORIZATION, http::HeaderValue::from(&auth))
            .header(http::header::HOST, &found.at.host_header)
            .body(body);
        for (k, v) in &parts.headers {
            req = req.header(k, v);
        }
        let resp = match once_more::send(req).await {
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
        let found = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", found.at.base_url());
        let req = found
            .http
            .get(&url)
            .header(http::header::HOST, &found.at.host_header)
            .timeout(REQUEST_TIMEOUT);
        let resp = match once_more::send(req).await {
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
        let found = self.discovery.resolve(destination).await?;
        let url = format!("{}{path}", found.at.base_url());
        let req = found
            .http
            .get(&url)
            .header(http::header::HOST, &found.at.host_header)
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
    use super::*;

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
}
