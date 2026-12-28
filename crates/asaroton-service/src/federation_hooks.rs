//! The seam between the service layer and the federation crate.
//!
//! `asaroton-federation` depends on this crate, so the service layer cannot call it directly.
//! Instead the binary installs an implementation of [`FederationHooks`] at startup; with
//! federation disabled the [`NoFederation`] stand-in is used.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use asaroton_core::Pdu;
use asaroton_store::OpenIdOwner;
use async_trait::async_trait;
use ruma::{
    OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomAliasId, RoomId, ServerName,
    UserId,
};
use serde_json::Value;

use crate::{Error, Result, Services, rooms::policy::PolicyRefusal, spaces::RemoteAnswer};

/// One page of another server's public room directory (federation `/publicRooms`).
#[derive(Debug, Default)]
pub struct RemotePublicRooms {
    /// The rooms on this page.
    pub chunk: Vec<ruma::directory::PublicRoomsChunk>,
    /// Token for the next page.
    pub next_batch: Option<String>,
    /// Token for the previous page.
    pub prev_batch: Option<String>,
    /// The server's estimate of how many public rooms it has.
    pub total_room_count_estimate: Option<ruma::UInt>,
}

/// How a request to join a room through other servers ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum RemoteJoin {
    /// The user has joined.
    Joined,
    /// Another join of the same room was going on, and has ended, well or badly. Nothing was
    /// done for this user: look again whether this server is in the room now.
    AnotherEnded,
}

/// Outbound federation operations the service layer needs.
#[async_trait]
pub trait FederationHooks: Send + Sync {
    /// A local event was persisted; send it to the other servers in the room.
    async fn on_new_event(&self, pdu: &Pdu);
    /// These events were written, or may have been: they are to be read from the store again.
    fn forget_events(&self, events: &[OwnedEventId]);
    /// The room was deleted, or some of its events were.
    fn forget_room(&self, room_id: &RoomId);
    /// Send an EDU to the given servers (typing, receipts, presence, device lists).
    async fn send_edu(&self, destinations: Vec<OwnedServerName>, edu: Value);
    /// Wake the sender for an EDU that is in the queue already; `urgent` for a to-device EDU.
    fn wake_sender(&self, destination: &ServerName, urgent: bool);
    /// Join a room we are not in yet, via the given candidate servers.
    async fn remote_join(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
    ) -> Result<RemoteJoin>;
    /// Deliver an invite event to the invitee's server; returns the event as signed by them.
    async fn remote_invite(
        &self,
        pdu: &Pdu,
        room_version: &ruma::RoomVersionId,
        stripped_state: Vec<Value>,
    ) -> Result<Pdu>;
    /// Take in an event of one of our users that was made when the room was not as far as it is
    /// now. It is not passed on to other servers. The caller holds the room's lock.
    async fn take_in_own_event(&self, pdu: &Pdu, room_version: &ruma::RoomVersionId) -> Result<()>;
    /// Leave a room we no longer have other members in (reject an invite or withdraw a knock
    /// remotely).
    async fn remote_leave(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> Result<()>;
    /// Knock on a remote room through one of `via`.
    async fn remote_knock(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> Result<()>;
    /// Ask a room's policy server to sign an event (`POST /_matrix/policy/v1/sign`, Matrix
    /// v1.18). Returns the `ed25519:policy_server` signature it gives, not checked yet.
    async fn policy_sign(
        &self,
        via: &ServerName,
        pdu: &Pdu,
    ) -> std::result::Result<String, PolicyRefusal>;
    /// Resolve an alias on its server.
    async fn resolve_alias(
        &self,
        alias: &RoomAliasId,
    ) -> Result<(OwnedRoomId, Vec<OwnedServerName>)>;
    /// Fetch a remote user's profile from their server ([`crate::Services::remote_profile`] shares
    /// and remembers the answers).
    async fn remote_profile(&self, user_id: &UserId) -> Result<Value>;
    /// Asks a remote homeserver for a `LiveKit` token for one of our users (MSC4195).
    async fn remote_livekit_token(&self, server: &ServerName, body: Value) -> Result<Value>;
    /// Asks the issuing server who an `OpenID` token belongs to.
    async fn remote_openid_userinfo(
        &self,
        server: &ServerName,
        access_token: &str,
    ) -> Result<OpenIdOwner>;
    /// What one of `servers` says of a room and the rooms in it (federation `/hierarchy`), if
    /// they do so `within` this time.
    async fn remote_hierarchy(
        &self,
        servers: &[OwnedServerName],
        room_id: &RoomId,
        suggested_only: bool,
        within: Duration,
    ) -> RemoteAnswer;
    /// Another server's public room directory (federation `/publicRooms`): a GET, or a POST
    /// when `filter` is not empty.
    async fn remote_public_rooms(
        &self,
        server: &ServerName,
        limit: Option<ruma::UInt>,
        since: Option<String>,
        filter: ruma::directory::Filter,
        network: ruma::directory::RoomNetwork,
    ) -> Result<RemotePublicRooms>;
    /// Fetch older history for a room from other servers, for a user who found nothing here from
    /// before the stream position `below`; returns how many events were stored. Seen through
    /// when the caller stops waiting, and so is the next.
    async fn backfill(
        &self,
        user: &UserId,
        room_id: &RoomId,
        limit: usize,
        below: i64,
    ) -> Result<usize>;
    /// Ask the other servers in a room for the event closest to `ts` in `dir`
    /// (federation `/timestamp_to_event`), store it, and return its ID and timestamp.
    async fn remote_timestamp_to_event(
        &self,
        user: &UserId,
        room_id: &RoomId,
        ts: u64,
        dir: asaroton_store::Direction,
    ) -> Result<Option<(ruma::OwnedEventId, u64)>>;
    /// Open Graph preview data for a URL, for this user. `count` is asked before a preview is
    /// made, not for one that was made lately, and may refuse it.
    async fn preview_url(
        &self,
        user: &UserId,
        url: &str,
        count: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<Box<serde_json::value::RawValue>>;
    /// Ask an appservice whether it knows a user (`GET /users/{userId}`).
    async fn appservice_query_user(&self, appservice_id: &str, user: &UserId) -> Result<bool>;
    /// Ask an appservice whether it knows an alias (`GET /rooms/{alias}`).
    async fn appservice_query_alias(
        &self,
        appservice_id: &str,
        alias: &RoomAliasId,
    ) -> Result<bool>;
    /// Ping an appservice; returns the round trip in milliseconds.
    async fn appservice_ping(&self, appservice_id: &str, txn_id: &str) -> Result<u64>;
    /// Third-party network lookup (`GET /thirdparty/{path}?query`); `None` when the appservice
    /// has nothing for it or cannot be reached.
    async fn appservice_thirdparty(
        &self,
        appservice_id: &str,
        path: &str,
        query: &[(String, String)],
    ) -> Result<Option<Value>>;
    /// The keys of users on other servers for `viewer`, who is of this server: user -> device ->
    /// keys, plus cross-signing keys, and the servers that did not give them.
    async fn remote_query_keys(
        &self,
        viewer: &UserId,
        by_server: Vec<(OwnedServerName, Vec<OwnedUserId>)>,
    ) -> Result<Value>;
    /// Claim remote one-time keys, from all these servers at once. Those that have not answered
    /// after `timeout` are among the failures.
    async fn remote_claim_keys(
        &self,
        by_server: Vec<(OwnedServerName, Value)>,
        timeout: Duration,
    ) -> Result<Value>;
    /// Download remote media: `(bytes, content_type, filename)`. `None` when it is larger than
    /// `most`, and perhaps not too large for [`MAX_REMOTE_BYTES`](crate::media::MAX_REMOTE_BYTES).
    async fn remote_media(
        &self,
        server_name: &ruma::ServerName,
        media_id: &str,
        most: usize,
    ) -> Result<Option<(Vec<u8>, String, Option<String>)>>;
}

/// Used when federation is disabled: every remote operation fails cleanly.
#[derive(Debug)]
pub struct NoFederation;

fn disabled() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::Forbidden,
        http::StatusCode::FORBIDDEN,
        "Federation is disabled on this server.",
    )
}

#[async_trait]
impl FederationHooks for NoFederation {
    async fn on_new_event(&self, _pdu: &Pdu) {}
    fn forget_events(&self, _events: &[OwnedEventId]) {}
    fn forget_room(&self, _room_id: &RoomId) {}
    async fn send_edu(&self, _destinations: Vec<OwnedServerName>, _edu: Value) {}
    fn wake_sender(&self, _destination: &ServerName, _urgent: bool) {}
    async fn remote_join(
        &self,
        _: &UserId,
        _: &RoomId,
        _: &[OwnedServerName],
        _: Option<&str>,
        _: Option<&serde_json::Map<String, Value>>,
    ) -> Result<RemoteJoin> {
        Err(disabled())
    }
    async fn remote_invite(&self, _: &Pdu, _: &ruma::RoomVersionId, _: Vec<Value>) -> Result<Pdu> {
        Err(disabled())
    }
    async fn take_in_own_event(&self, _: &Pdu, _: &ruma::RoomVersionId) -> Result<()> {
        Err(disabled())
    }
    async fn remote_leave(
        &self,
        _: &UserId,
        _: &RoomId,
        _: &[OwnedServerName],
        _: Option<&str>,
    ) -> Result<()> {
        Err(disabled())
    }
    async fn remote_knock(
        &self,
        _: &UserId,
        _: &RoomId,
        _: &[OwnedServerName],
        _: Option<&str>,
    ) -> Result<()> {
        Err(disabled())
    }
    async fn policy_sign(
        &self,
        _: &ServerName,
        _: &Pdu,
    ) -> std::result::Result<String, PolicyRefusal> {
        Err(PolicyRefusal::Unavailable(
            "federation is disabled on this server".into(),
        ))
    }
    async fn resolve_alias(&self, _: &RoomAliasId) -> Result<(OwnedRoomId, Vec<OwnedServerName>)> {
        Err(disabled())
    }
    async fn remote_profile(&self, _: &UserId) -> Result<Value> {
        Err(disabled())
    }
    async fn remote_livekit_token(&self, _: &ServerName, _: Value) -> Result<Value> {
        Err(disabled())
    }
    async fn remote_openid_userinfo(&self, _: &ServerName, _: &str) -> Result<OpenIdOwner> {
        Err(disabled())
    }
    async fn remote_hierarchy(
        &self,
        _: &[OwnedServerName],
        _: &RoomId,
        _: bool,
        _: Duration,
    ) -> RemoteAnswer {
        RemoteAnswer::default()
    }
    async fn remote_public_rooms(
        &self,
        _: &ServerName,
        _: Option<ruma::UInt>,
        _: Option<String>,
        _: ruma::directory::Filter,
        _: ruma::directory::RoomNetwork,
    ) -> Result<RemotePublicRooms> {
        Err(disabled())
    }
    async fn backfill(&self, _: &UserId, _: &RoomId, _: usize, _: i64) -> Result<usize> {
        Ok(0)
    }
    async fn remote_timestamp_to_event(
        &self,
        _: &UserId,
        _: &RoomId,
        _: u64,
        _: asaroton_store::Direction,
    ) -> Result<Option<(ruma::OwnedEventId, u64)>> {
        Ok(None)
    }
    async fn preview_url(
        &self,
        _: &UserId,
        _: &str,
        _: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<Box<serde_json::value::RawValue>> {
        Err(disabled())
    }
    async fn appservice_query_user(&self, _: &str, _: &UserId) -> Result<bool> {
        Ok(false)
    }
    async fn appservice_query_alias(&self, _: &str, _: &RoomAliasId) -> Result<bool> {
        Ok(false)
    }
    async fn appservice_ping(&self, _: &str, _: &str) -> Result<u64> {
        Err(disabled())
    }
    async fn appservice_thirdparty(
        &self,
        _: &str,
        _: &str,
        _: &[(String, String)],
    ) -> Result<Option<Value>> {
        Ok(None)
    }
    async fn remote_query_keys(
        &self,
        _: &UserId,
        _: Vec<(OwnedServerName, Vec<OwnedUserId>)>,
    ) -> Result<Value> {
        Ok(Value::Object(serde_json::Map::new()))
    }
    async fn remote_claim_keys(
        &self,
        _: Vec<(OwnedServerName, Value)>,
        _: Duration,
    ) -> Result<Value> {
        Ok(Value::Object(serde_json::Map::new()))
    }
    async fn remote_media(
        &self,
        _: &ruma::ServerName,
        _: &str,
        _: usize,
    ) -> Result<Option<(Vec<u8>, String, Option<String>)>> {
        Err(disabled())
    }
}

/// Holder for the installed hooks.
#[derive(Default)]
pub struct HooksSlot(OnceLock<Arc<dyn FederationHooks>>);

impl std::fmt::Debug for HooksSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HooksSlot")
    }
}

impl Services {
    /// Install the federation implementation. Called once at startup.
    pub fn set_federation(&self, hooks: Arc<dyn FederationHooks>) {
        let _ = self.federation_hooks.0.set(hooks);
    }

    /// The installed hooks (or the disabled stand-in).
    pub fn federation(&self) -> Arc<dyn FederationHooks> {
        self.federation_hooks
            .0
            .get()
            .cloned()
            .unwrap_or_else(|| Arc::new(NoFederation))
    }
}

impl Services {
    /// Remote servers with a joined member in the room.
    pub async fn remote_servers_in_room(&self, room_id: &RoomId) -> Result<Vec<OwnedServerName>> {
        Ok(self
            .store
            .servers_in_room(room_id)
            .await?
            .into_iter()
            .filter(|s| *s != self.config.server_name)
            .collect())
    }

    /// The other servers in the room with the most users in it. When nobody here is in it any
    /// more, that is as it was when the last of our users left.
    pub async fn largest_servers_in_room(
        &self,
        room_id: &RoomId,
        most: usize,
    ) -> Result<Vec<OwnedServerName>> {
        let most = i64::try_from(most).unwrap_or(i64::MAX);
        Ok(self
            .store
            .largest_servers_in_room(room_id, &self.config.server_name, most)
            .await?)
    }

    /// Remote servers that share at least one room with the user.
    pub async fn remote_servers_sharing_rooms_with(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<OwnedServerName>> {
        let mut out: Vec<OwnedServerName> = Vec::new();
        for room in self.store.rooms_for_user(user_id, "join").await? {
            for s in self.remote_servers_in_room(&room).await? {
                if !out.contains(&s) {
                    out.push(s);
                }
            }
        }
        Ok(out)
    }

    /// Queue an EDU to the given servers (no-op when there are none).
    pub fn send_edu_to(&self, destinations: Vec<OwnedServerName>, edu: Value) {
        if destinations.is_empty() {
            return;
        }
        let hooks = self.federation();
        let write = self.closing.write();
        tokio::spawn(async move {
            hooks.send_edu(destinations, edu).await;
            drop(write);
        });
    }
}
