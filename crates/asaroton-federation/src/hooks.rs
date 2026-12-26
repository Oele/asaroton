//! Implementation of the service layer's [`FederationHooks`].

use std::{sync::Arc, time::Duration};

use asaroton_core::Pdu;
use asaroton_service::federation_hooks::{FederationHooks, RemoteJoin, RemotePublicRooms};
use asaroton_store::OpenIdOwner;
use async_trait::async_trait;
use futures::StreamExt;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use ruma::{
    OwnedRoomId, OwnedServerName, OwnedUserId, RoomAliasId, RoomId, UserId,
    api::federation::query::{get_profile_information, get_room_information},
};
use serde_json::Value;

use crate::{
    Error, Federation,
    ask::{NEXT_SERVER_AFTER, first_answer},
    sender::servers_except_self,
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
        let servers = match fed.services.store.servers_in_room(pdu.room_id()).await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "servers_in_room failed");
                return;
            }
        };
        let servers = servers_except_self(servers, fed.server_name());
        // Servers denied by the room's ACL get nothing, except the ACL change itself.
        let is_acl_event = pdu.event_type() == &ruma::events::TimelineEventType::RoomServerAcl;
        let mut allowed = Vec::with_capacity(servers.len());
        for s in servers {
            if is_acl_event
                || fed
                    .services
                    .server_acl_allows(pdu.room_id(), &s)
                    .await
                    .unwrap_or(true)
            {
                allowed.push(s);
            }
        }
        let mut servers = allowed;
        // A leave, a kick or a ban must still reach the server of the user it is about, also
        // when that server is not in the room: someone who was only invited, or the last
        // member of their server who goes. An invitation is not sent this way. It has reached
        // the invited user's server over `/invite`, and that server, not being in the room,
        // has to refuse a copy that comes as an ordinary event.
        if pdu.event_type() == &ruma::events::TimelineEventType::RoomMember
            && let Some(target) = pdu.state_key().and_then(|k| OwnedUserId::try_from(k).ok())
            && target.server_name() != fed.server_name()
            && !servers.iter().any(|s| *s == target.server_name())
            && serde_json::from_str::<Value>(pdu.content().get())
                .ok()
                .and_then(|c| c.get("membership")?.as_str().map(str::to_owned))
                .is_some_and(|m| m == "leave" || m == "ban")
        {
            servers.push(target.server_name().to_owned());
        }
        if !servers.is_empty() {
            fed.queue_pdu(servers.clone(), pdu.event_id()).await;
        }
    }

    async fn send_edu(&self, destinations: Vec<OwnedServerName>, edu: Value) {
        self.0.queue_edu(destinations, edu).await;
    }

    fn wake_to_device(&self, destination: &ruma::ServerName) {
        self.0.sender.notify(&self.0, destination, true);
    }

    async fn remote_join(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> asaroton_service::Result<RemoteJoin> {
        self.0
            .join_remote_room(user_id, room_id, via, reason)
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

    async fn remote_leave(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
    ) -> asaroton_service::Result<()> {
        self.0
            .leave_remote_room(user_id, room_id, via)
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
            .send(alias.server_name(), req)
            .await
            .map_err(asaroton_service::Error::from)?;
        Ok((resp.room_id, resp.servers))
    }

    async fn remote_hierarchy(
        &self,
        servers: &[OwnedServerName],
        room_id: &ruma::RoomId,
        suggested_only: bool,
    ) -> asaroton_service::Result<Value> {
        use ruma::api::federation::space::get_hierarchy;
        let mut servers: Vec<_> = servers.iter().map(AsRef::as_ref).collect();
        let answer = first_answer(&mut servers, NEXT_SERVER_AFTER, |server| {
            let mut req = get_hierarchy::v1::Request::new(room_id.to_owned());
            req.suggested_only = suggested_only;
            self.0.client.send(server, req)
        })
        .await;
        match answer {
            Ok((_, resp)) => serde_json::to_value(serde_json::json!({
                "room": resp.room,
                "children": resp.children,
                "inaccessible_children": resp.inaccessible_children,
            }))
            .map_err(Into::into),
            Err(Some(e)) => Err(e.into()),
            Err(None) => Err(asaroton_service::Error::not_found(
                "No server could provide the room.",
            )),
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
            let resp = self.0.client.send(server, req).await?;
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
            let resp = self.0.client.send(server, req).await?;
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
        room_id: &ruma::RoomId,
        ts: u64,
        dir: asaroton_store::Direction,
    ) -> asaroton_service::Result<Option<(ruma::OwnedEventId, u64)>> {
        use ruma::api::federation::event::get_event_by_timestamp;
        let services = &self.0.services;
        let servers = servers_except_self(
            services.store.servers_in_room(room_id).await?,
            &services.config.server_name,
        );
        let Some(room) = services.store.get_room(room_id).await? else {
            return Ok(None);
        };
        let rules = asaroton_core::room_version::rules(&room.room_version)?;
        let ts_ms =
            ruma::MilliSecondsSinceUnixEpoch(ruma::UInt::try_from(ts).unwrap_or(ruma::UInt::MAX));
        let rdir = match dir {
            asaroton_store::Direction::Forwards => ruma::api::Direction::Forward,
            asaroton_store::Direction::Backwards => ruma::api::Direction::Backward,
        };
        let mut best: Option<(OwnedServerName, ruma::OwnedEventId, u64)> = None;
        for server in servers.iter().take(5) {
            let req = get_event_by_timestamp::v1::Request::new(room_id.to_owned(), ts_ms, rdir);
            match self.0.client.send(server, req).await {
                Ok(resp) => {
                    let t = u64::from(resp.origin_server_ts.0);
                    let better = match &best {
                        None => true,
                        Some((_, _, bt)) => match dir {
                            asaroton_store::Direction::Forwards => t < *bt,
                            asaroton_store::Direction::Backwards => t > *bt,
                        },
                    };
                    if better {
                        best = Some((server.clone(), resp.event_id, t));
                    }
                }
                Err(e) => tracing::debug!(%server, error = %e, "remote timestamp lookup failed"),
            }
        }
        let Some((server, event_id, t)) = best else {
            return Ok(None);
        };
        if services
            .store
            .get_event(&event_id)
            .await?
            .is_some_and(|e| !e.outlier)
        {
            return Ok(Some((event_id, t)));
        }
        // Store the event as history so the client can fetch it afterwards.
        let pdu = self
            .0
            .fetch_event(&server, &event_id, &rules)
            .await
            .map_err(asaroton_service::Error::from)?;
        let ordering = services.store.reserve_backfill_orderings(1).await?.pop();
        match self
            .0
            .process_pdu_inner(
                &server,
                pdu,
                &rules,
                true,
                crate::receive::Arrival::Alone,
                ordering,
            )
            .await
        {
            Ok(_) => Ok(Some((event_id, t))),
            Err(e) => {
                tracing::warn!(%event_id, error = %e, "could not store remotely found event");
                Ok(None)
            }
        }
    }

    async fn remote_profile(&self, user_id: &UserId) -> asaroton_service::Result<Value> {
        let req = get_profile_information::v1::Request::new(user_id.to_owned());
        let resp = self
            .0
            .client
            .send(user_id.server_name(), req)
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
            .map_err(asaroton_service::Error::from)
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
        room_id: &ruma::RoomId,
        limit: usize,
    ) -> asaroton_service::Result<usize> {
        self.0
            .backfill_room(room_id, limit)
            .await
            .map_err(asaroton_service::Error::from)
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
    ) -> asaroton_service::Result<(Vec<u8>, String, Option<String>)> {
        use ruma::api::federation::authenticated_media::{FileOrLocation, get_content};
        // How much a remote server sends is its own choice: stop reading at what a local
        // upload may be. The authenticated endpoint wraps the file in a multipart body.
        let max = usize::try_from(asaroton_service::media::MAX_UPLOAD_BYTES).unwrap_or(usize::MAX);
        let req = get_content::v1::Request::new(media_id.to_owned());
        let resp = match self
            .0
            .client
            .send_bounded(server_name, req, max.saturating_add(64 * 1024))
            .await
        {
            Ok(r) => r,
            Err(e @ crate::Error::TooLarge(..)) => return Err(e.into()),
            Err(e) => {
                // Servers without authenticated media (and some test servers) still serve the
                // legacy unauthenticated endpoint.
                tracing::debug!(%server_name, error = %e, "authenticated media fetch failed; trying legacy endpoint");
                let path = format!(
                    "/_matrix/media/v3/download/{}/{}",
                    server_name,
                    urlencoding_media(media_id)
                );
                let (bytes, content_type, disposition) = self
                    .0
                    .client
                    .get_bytes(server_name, &path, max)
                    .await
                    .map_err(asaroton_service::Error::from)?;
                let filename = disposition.and_then(|d| {
                    d.parse::<ruma::http_headers::ContentDisposition>()
                        .ok()
                        .and_then(|cd| cd.filename)
                });
                return Ok((bytes, content_type, filename));
            }
        };
        match resp.content {
            FileOrLocation::File(c) if c.file.len() > max => {
                Err(crate::Error::TooLarge(server_name.to_owned(), max).into())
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
                    .media_location(server_name, &url, max, crate::client::LONG_REQUEST_TIMEOUT)
                    .await
                    .map_err(asaroton_service::Error::from)?;
                Ok((bytes, content_type, None))
            }
            _ => Err(asaroton_service::Error::internal("unknown media response")),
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
