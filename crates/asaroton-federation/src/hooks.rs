//! Implementation of the service layer's [`FederationHooks`].

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::Pdu;
use asaroton_service::{
    federation_hooks::{FederationHooks, RemoteJoin, RemotePublicRooms},
    media::MAX_REMOTE_BYTES,
    spaces::{RemoteAnswer, RemoteHierarchy},
};
use asaroton_store::OpenIdOwner;
use async_trait::async_trait;
use futures::StreamExt;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use ruma::{
    OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomAliasId, RoomId, UserId,
    api::federation::query::{get_profile_information, get_room_information},
};
use serde_json::Value;

use crate::{
    Error, Federation,
    ask::{NEXT_SERVER_AFTER, first_answer},
    client::{MAX_SMALL_LONG_RESPONSE_BYTES as MAX_LISTING_BYTES, REQUEST_TIMEOUT},
};

/// How many servers are asked for one-time keys at the same time.
const CLAIMS_AT_ONCE: usize = 256;

/// Wraps the federation handle for installation into the services.
#[derive(Debug)]
pub struct Hooks(pub Arc<Federation>);

#[async_trait]
impl FederationHooks for Hooks {
    async fn on_new_event(&self, pdu: &Pdu) {
        let fed = &self.0;
        // A local state change may let soft-failed sticky events in (MSC4354).
        if pdu.is_state() {
            fed.recheck_soft_failed_sticky(pdu.room_id()).await;
        }
        fed.fan_out(pdu).await;
    }

    fn forget_events(&self, events: &[OwnedEventId]) {
        for event in events {
            self.0.event_cache.forget(event);
        }
    }

    fn forget_room(&self, room_id: &RoomId) {
        self.0.event_cache.forget_room(room_id);
        (self.0.state_after_cache).retain(|(room, _), _| room != room_id);
    }

    async fn send_edu(&self, destinations: Vec<OwnedServerName>, edu: Value) {
        self.0.queue_edu(destinations, edu).await;
    }

    fn wake_sender(&self, destination: &ruma::ServerName, urgent: bool) {
        self.0.sender.notify(&self.0, destination, urgent);
    }

    async fn remote_join(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
    ) -> asaroton_service::Result<RemoteJoin> {
        self.0
            .join_remote_room(user_id, room_id, via, reason, extra)
            .await
            .map_err(Into::into)
    }

    async fn remote_invite(
        &self,
        pdu: &Pdu,
        room_version: &ruma::RoomVersionId,
        stripped_state: Vec<Value>,
    ) -> asaroton_service::Result<Pdu> {
        self.0
            .send_invite(pdu, room_version, stripped_state)
            .await
            .map_err(Into::into)
    }

    async fn take_in_own_event(
        &self,
        pdu: &Pdu,
        room_version: &ruma::RoomVersionId,
    ) -> asaroton_service::Result<()> {
        (self.0.take_in_own_event(pdu, room_version).await).map_err(Into::into)
    }

    async fn remote_leave(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> asaroton_service::Result<()> {
        self.0
            .leave_remote_room(user_id, room_id, via, reason)
            .await
            .map_err(Into::into)
    }

    async fn remote_knock(
        &self,
        user_id: &UserId,
        room_id: &ruma::RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> asaroton_service::Result<()> {
        self.0
            .knock_remote_room(user_id, room_id, via, reason)
            .await
            .map_err(asaroton_service::Error::from)
    }

    async fn resolve_alias(
        &self,
        alias: &RoomAliasId,
    ) -> asaroton_service::Result<(OwnedRoomId, Vec<OwnedServerName>)> {
        let req = get_room_information::v1::Request::new(alias.to_owned());
        let resp = self
            .0
            .client
            .send_small(alias.server_name(), req)
            .await
            .map_err(asaroton_service::Error::from)?;
        Ok((resp.room_id, resp.servers))
    }

    async fn remote_hierarchy(
        &self,
        servers: &[OwnedServerName],
        room_id: &ruma::RoomId,
        suggested_only: bool,
        within: Duration,
    ) -> RemoteAnswer {
        use ruma::api::federation::space::get_hierarchy;
        /// Who has not failed after this long is taken for silent when there is no answer.
        const SILENT_AFTER: Duration = Duration::from_secs(3);
        // Since when the servers have been asked that have not said anything.
        let waiting = parking_lot::Mutex::new(HashMap::new());
        let ask = async |server: &ruma::ServerName| {
            waiting.lock().insert(server.to_owned(), Instant::now());
            let mut req = get_hierarchy::v1::Request::new(room_id.to_owned());
            req.suggested_only = suggested_only;
            let answer = (self.0.client)
                .send_for_body(server, req, within, MAX_LISTING_BYTES)
                .await;
            // A server that cannot be reached can take long to turn out to be so.
            if !matches!(answer, Err(Error::Transport(..) | Error::Discovery(..))) {
                waiting.lock().remove(server);
            }
            RemoteHierarchy::read(&answer?, room_id)
                .map_err(|e| Error::Protocol(format!("{server}: bad response: {e}")))
        };
        let mut servers: Vec<_> = servers.iter().map(AsRef::as_ref).collect();
        let answer = first_answer(&mut servers, NEXT_SERVER_AFTER, ask);
        let told = match tokio::time::timeout(within, answer).await {
            Ok(Ok((_, told))) => Some(told),
            Ok(Err(error)) => {
                let error = error.map(tracing::field::display);
                tracing::debug!(%room_id, error, "nobody tells about a room");
                None
            }
            Err(_) => {
                tracing::debug!(%room_id, "nobody tells about a room in time");
                None
            }
        };
        let mut waiting = waiting.into_inner();
        waiting.retain(|_, since| since.elapsed() >= SILENT_AFTER);
        RemoteAnswer {
            told,
            silent: waiting.into_keys().collect(),
        }
    }

    async fn remote_public_rooms(
        &self,
        server: &ruma::ServerName,
        limit: Option<ruma::UInt>,
        since: Option<String>,
        filter: ruma::directory::Filter,
        network: ruma::directory::RoomNetwork,
    ) -> asaroton_service::Result<RemotePublicRooms> {
        use ruma::api::federation::directory::{get_public_rooms, get_public_rooms_filtered};
        // A plain listing goes as a GET, which every server answers; a search needs the POST.
        if filter.is_empty() {
            let mut req = get_public_rooms::v1::Request::new();
            req.limit = limit;
            req.since = since;
            req.room_network = network;
            let resp = (self.0.client)
                .send_with_timeout(server, req, REQUEST_TIMEOUT, Some(MAX_LISTING_BYTES))
                .await?;
            Ok(RemotePublicRooms {
                chunk: resp.chunk,
                next_batch: resp.next_batch,
                prev_batch: resp.prev_batch,
                total_room_count_estimate: resp.total_room_count_estimate,
            })
        } else {
            let mut req = get_public_rooms_filtered::v1::Request::new();
            req.limit = limit;
            req.since = since;
            req.filter = filter;
            req.room_network = network;
            let resp = (self.0.client)
                .send_with_timeout(server, req, REQUEST_TIMEOUT, Some(MAX_LISTING_BYTES))
                .await?;
            Ok(RemotePublicRooms {
                chunk: resp.chunk,
                next_batch: resp.next_batch,
                prev_batch: resp.prev_batch,
                total_room_count_estimate: resp.total_room_count_estimate,
            })
        }
    }

    async fn remote_timestamp_to_event(
        &self,
        user: &UserId,
        room_id: &ruma::RoomId,
        ts: u64,
        dir: asaroton_store::Direction,
    ) -> asaroton_service::Result<Option<(ruma::OwnedEventId, u64)>> {
        (self.0.event_near(user, room_id, ts, dir).await).map_err(Into::into)
    }

    async fn remote_profile(&self, user_id: &UserId) -> asaroton_service::Result<Value> {
        let req = get_profile_information::v1::Request::new(user_id.to_owned());
        let resp = self
            .0
            .client
            .send_small(user_id.server_name(), req)
            .await
            .map_err(asaroton_service::Error::from)?;
        serde_json::to_value(resp.data).map_err(Into::into)
    }

    async fn policy_sign(
        &self,
        via: &ruma::ServerName,
        pdu: &Pdu,
    ) -> std::result::Result<String, asaroton_service::rooms::policy::PolicyRefusal> {
        self.0.ask_policy_server(via, pdu).await
    }

    async fn remote_livekit_token(
        &self,
        server: &ruma::ServerName,
        body: Value,
    ) -> asaroton_service::Result<Value> {
        self.0
            .client
            .send_signed_json(
                server,
                http::Method::POST,
                asaroton_service::rtc::FEDERATION_GET_TOKEN_PATH,
                Some(&body),
            )
            .await
            .map_err(|e| match e {
                // The client is told how long to wait.
                Error::RemoteError {
                    status: http::StatusCode::TOO_MANY_REQUESTS,
                    body,
                    ..
                } => {
                    let ms = serde_json::from_str::<Value>(&body)
                        .ok()
                        .and_then(|body| body.get("retry_after_ms")?.as_u64())
                        .unwrap_or(1000);
                    asaroton_service::Error::limit_exceeded(
                        Duration::from_millis(ms.min(3_600_000)),
                        "The other server gives no more tokens now.",
                    )
                }
                e => e.into(),
            })
    }

    async fn remote_openid_userinfo(
        &self,
        server: &ruma::ServerName,
        access_token: &str,
    ) -> asaroton_service::Result<OpenIdOwner> {
        // Ruma's response type leaves out what the token is for.
        let token = utf8_percent_encode(access_token, NON_ALPHANUMERIC);
        let path = format!("/_matrix/federation/v1/openid/userinfo?access_token={token}");
        let answer = self
            .0
            .client
            .get_json(server, &path)
            .await
            .map_err(asaroton_service::Error::from)?;
        Ok(serde_json::from_value(answer)?)
    }

    async fn backfill(
        &self,
        user: &UserId,
        room_id: &ruma::RoomId,
        limit: usize,
        below: i64,
    ) -> asaroton_service::Result<usize> {
        (self.0.backfill_room(user, room_id, limit, below).await).map_err(Into::into)
    }

    async fn appservice_query_user(
        &self,
        appservice_id: &str,
        user: &UserId,
    ) -> asaroton_service::Result<bool> {
        self.0.appservice_query_user(appservice_id, user).await
    }

    async fn appservice_query_alias(
        &self,
        appservice_id: &str,
        alias: &ruma::RoomAliasId,
    ) -> asaroton_service::Result<bool> {
        self.0.appservice_query_alias(appservice_id, alias).await
    }

    async fn appservice_ping(
        &self,
        appservice_id: &str,
        txn_id: &str,
    ) -> asaroton_service::Result<u64> {
        self.0.appservice_ping(appservice_id, txn_id).await
    }

    async fn appservice_thirdparty(
        &self,
        appservice_id: &str,
        path: &str,
        query: &[(String, String)],
    ) -> asaroton_service::Result<Option<Value>> {
        self.0
            .appservice_thirdparty(appservice_id, path, query)
            .await
    }

    async fn preview_url(
        &self,
        user: &UserId,
        url: &str,
        count: &(dyn Fn() -> asaroton_service::Result<()> + Send + Sync),
    ) -> asaroton_service::Result<Box<serde_json::value::RawValue>> {
        self.0
            .preview_url(user, url, count)
            .await
            .map_err(asaroton_service::Error::from)
    }

    async fn remote_query_keys(
        &self,
        viewer: &UserId,
        by_server: Vec<(OwnedServerName, Vec<OwnedUserId>)>,
    ) -> asaroton_service::Result<Value> {
        self.0
            .query_keys(viewer, by_server)
            .await
            .map_err(asaroton_service::Error::from)
    }

    async fn remote_claim_keys(
        &self,
        by_server: Vec<(OwnedServerName, Value)>,
        timeout: Duration,
    ) -> asaroton_service::Result<Value> {
        use ruma::api::federation::keys::claim_keys;
        let deadline = tokio::time::Instant::now() + timeout;
        let claim = async |server: &ruma::ServerName, claims| {
            let request = claim_keys::v1::Request::new(serde_json::from_value(claims)?);
            tokio::time::timeout_at(deadline, self.0.client.send(server, request))
                .await
                .unwrap_or_else(|_| {
                    let late = "no answer within the time that the client gives".to_owned();
                    Err(Error::Transport(server.to_owned(), late))
                })
        };
        let mut answers = futures::stream::iter(by_server)
            .map(async |(server, claims)| {
                let answer = claim(&server, claims).await;
                (server, answer)
            })
            .buffer_unordered(CLAIMS_AT_ONCE);
        let mut one_time_keys = serde_json::Map::new();
        let mut failures = serde_json::Map::new();
        while let Some((server, answer)) = answers.next().await {
            match answer {
                Ok(resp) => {
                    // A server speaks for its own users only.
                    for (user, keys) in resp.one_time_keys {
                        if user.server_name() == server {
                            one_time_keys.insert(user.to_string(), serde_json::to_value(keys)?);
                        }
                    }
                }
                Err(e) => {
                    note_key_request_failure(&server, "claim", &e);
                    failures.insert(
                        server.to_string(),
                        serde_json::json!({ "error": e.to_string() }),
                    );
                }
            }
        }
        Ok(serde_json::json!({ "one_time_keys": one_time_keys, "failures": failures }))
    }

    async fn remote_media(
        &self,
        server_name: &ruma::ServerName,
        media_id: &str,
        most: usize,
    ) -> asaroton_service::Result<Option<(Vec<u8>, String, Option<String>)>> {
        let failed = &self.0.media_failures;
        if (failed.get(server_name)).is_some_and(|at| at.elapsed() < MEDIA_FAILURE_TTL) {
            let why = "it did not give another file a moment ago".to_owned();
            return Err(crate::Error::Transport(server_name.to_owned(), why).into());
        }
        let file = self.fetch_media(server_name, media_id, most).await;
        if (file.as_ref()).is_err_and(crate::Error::is_no_answer) {
            failed.insert(server_name.to_owned(), std::time::Instant::now());
        } else {
            failed.remove(server_name);
        }
        match file {
            // It may be asked for again, with more room.
            Err(crate::Error::TooLarge(_, _, size))
                if most < MAX_REMOTE_BYTES
                    && size.is_none_or(|size| size <= (MAX_REMOTE_BYTES + WRAPPING) as u64) =>
            {
                Ok(None)
            }
            file => Ok(Some(file?)),
        }
    }
}

/// How long no files are asked of a server that could not be reached or stopped answering.
pub(crate) const MEDIA_FAILURE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// What the authenticated endpoint may add to a file: it wraps it in a multipart body.
const WRAPPING: usize = 64 * 1024;

impl Hooks {
    /// A file of another server, of about `max` bytes at most: its bytes, type and name.
    async fn fetch_media(
        &self,
        server_name: &ruma::ServerName,
        media_id: &str,
        max: usize,
    ) -> crate::Result<(Vec<u8>, String, Option<String>)> {
        use ruma::api::federation::authenticated_media::{FileOrLocation, get_content};
        // How much a remote server sends is its own choice: stop reading at some point.
        let req = get_content::v1::Request::new(media_id.to_owned());
        let resp = match self
            .0
            .client
            .send_for_media(server_name, req, max.saturating_add(WRAPPING))
            .await
        {
            Ok(r) => r,
            // Asked for it in another way, it would do no better.
            Err(e) if e.may_pass() || matches!(e, crate::Error::TooLarge(..)) => return Err(e),
            Err(e) => {
                // Servers without authenticated media (and some test servers) still serve the
                // legacy unauthenticated endpoint.
                tracing::debug!(%server_name, error = %e, "authenticated media fetch failed; trying legacy endpoint");
                let path = format!(
                    "/_matrix/media/v3/download/{}/{}",
                    server_name,
                    urlencoding_media(media_id)
                );
                let (bytes, content_type, disposition) =
                    self.0.client.get_bytes(server_name, &path, max).await?;
                let filename = disposition.and_then(|d| {
                    d.parse::<ruma::http_headers::ContentDisposition>()
                        .ok()
                        .and_then(|cd| cd.filename)
                });
                return Ok((bytes, content_type, filename));
            }
        };
        match resp.content {
            // One that is a little over a smaller `max` is here now, and is taken.
            FileOrLocation::File(c) if c.file.len() > MAX_REMOTE_BYTES => {
                let size = c.file.len() as u64;
                Err(crate::Error::TooLarge(
                    server_name.to_owned(),
                    max,
                    Some(size),
                ))
            }
            FileOrLocation::File(c) => {
                let filename = c
                    .content_disposition
                    .as_ref()
                    .and_then(|d| d.filename.clone());
                Ok((
                    c.file,
                    c.content_type
                        .unwrap_or_else(|| "application/octet-stream".into()),
                    filename,
                ))
            }
            FileOrLocation::Location(url) => {
                let (bytes, content_type) = self
                    .0
                    .outbound
                    .media_location(server_name, &url, max, crate::client::FOR_MEDIA)
                    .await?;
                Ok((bytes, content_type, None))
            }
            _ => Err(crate::Error::Protocol("unknown media response".into())),
        }
    }
}

/// Whether a failed key request (`/user/keys/query` or `/user/keys/claim`) deserves a
/// warning. The client sees only a failure for that server and sends it no room keys, so its
/// users cannot read what is written (cybertim, 2026-12-12: Lattice answered claims with key
/// IDs that were not `algorithm:id`). An answer that could not be read, or a refusal, points at
/// a fault on one side; a server that cannot be reached or fails on its own is common, and is
/// already in the `failures` the client gets.
fn key_failure_is_warning(e: &crate::Error) -> bool {
    match e {
        crate::Error::Protocol(_) | crate::Error::Json(_) => true,
        crate::Error::RemoteError { status, .. } => status.is_client_error(),
        _ => false,
    }
}

pub(crate) fn note_key_request_failure(server: &ruma::ServerName, request: &str, e: &crate::Error) {
    if key_failure_is_warning(e) {
        tracing::warn!(%server, request, error = %e, "a key request to another server failed: its users get no room keys from this server's clients");
    } else {
        tracing::debug!(%server, request, error = %e, "a key request to another server failed");
    }
}

fn urlencoding_media(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::key_failure_is_warning;
    use crate::Error;
    use ruma::server_name;

    #[test]
    fn unreadable_or_refused_key_answers_are_warnings_unreachable_servers_are_not() {
        let server = server_name!("example.org").to_owned();
        assert!(key_failure_is_warning(&Error::Protocol(
            "example.org: bad response: invalid one-time key id".into()
        )));
        assert!(key_failure_is_warning(&Error::RemoteError {
            server: server.clone(),
            status: http::StatusCode::BAD_REQUEST,
            body: String::new(),
        }));
        assert!(!key_failure_is_warning(&Error::RemoteError {
            server: server.clone(),
            status: http::StatusCode::BAD_GATEWAY,
            body: String::new(),
        }));
        assert!(!key_failure_is_warning(&Error::Transport(
            server,
            "connection refused".into()
        )));
    }
}
