//! `MatrixRTC` over `LiveKit` (MSC4195): the homeserver hands out the SFU access tokens, checks
//! room membership for them, creates the `LiveKit` rooms, exchanges tokens over federation for
//! remote SFUs, removes participants that leave the Matrix room, and keeps a delegated
//! delayed leave event alive while the participant stays connected.
//!
//! Two generations of clients are served. Current ones discover the SFU through
//! `/rtc/transports` and call the `get_token` endpoints with their access token. Older ones
//! find a `livekit_service_url` in `.well-known/matrix/client` and talk to the legacy
//! `/sfu/get`, `/get_token` and `/delegate_delayed_leave` endpoints with an `OpenID` token; this
//! server serves those too, at the same URL prefix as the new endpoints.

pub mod admission;
pub mod delegation;
pub mod jwt;
pub mod livekit;
pub mod signal;

use std::{collections::HashMap, sync::Arc, time::Duration};

use asaroton_core::Pdu;
use asaroton_store::{DelegatedLeave, OpenIdOwner, RtcParticipant, now_ts};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use reqwest::Url;
use ruma::{
    DeviceId, OwnedDeviceId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
    events::room::member::MembershipState,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{Error, Result, Services, config::LivekitSettings, delayed_events::UpdateAction};

/// The event types of a call membership: MSC3401's state event as Element Call sends it, and
/// the names `MatrixRTC` (MSC4143) gives it.
pub const CALL_MEMBER_TYPES: &[&str] = &[
    "org.matrix.msc3401.call.member",
    "m.call.member",
    "org.matrix.msc4143.rtc.member",
    "m.rtc.member",
];

/// Whether an event only ends its sender's own call membership: a call member event with empty
/// content, under a state key that is the sender's (`@user`, `@user_DEVICE`, `_@user_DEVICE`)
/// or none (the sticky message form). What a locked or suspended account may still send, so
/// that a call it was in when the lock or suspension came does not linger.
pub fn ends_own_call_membership(
    sender: &UserId,
    event_type: &str,
    state_key: Option<&str>,
    content: &Value,
) -> bool {
    let own_key = state_key.is_none_or(|k| {
        let user = sender.as_str();
        k == user || k.starts_with(&format!("{user}_")) || k.starts_with(&format!("_{user}_"))
    });
    CALL_MEMBER_TYPES.contains(&event_type)
        && own_key
        && content.as_object().is_some_and(serde_json::Map::is_empty)
}

/// The legacy transport type, from the drafts of MSC4195: an entry with a
/// `livekit_service_url`, which Element Call builds before 0.29 look for.
pub const TRANSPORT_TYPE: &str = "livekit";
/// The transport type of the merged MSC4195: an entry with the SFU's WebSocket `url`, tokens
/// from this server's `/_matrix/client/v1/rtc/livekit/get_token` (Element Call 0.29,
/// matrix-js-sdk 45.2, ruma 0.18's `Focus::Livekit`).
pub const STABLE_TRANSPORT_TYPE: &str = "m.livekit";

/// The slot the legacy `/sfu/get` endpoint predates: Element Call's single per-room call.
const LEGACY_SLOT_ID: &str = "m.call#ROOM";
/// That slot under MSC4196's stable identifiers.
const STABLE_CALL_SLOT_ID: &str = "m.call#room";

/// The federation token endpoint, at the unstable path every current implementation serves.
pub const FEDERATION_GET_TOKEN_PATH: &str =
    "/_matrix/federation/unstable/io.element.msc4195/rtc/livekit/get_token";
/// The stable path of the federation token endpoint.
pub const FEDERATION_GET_TOKEN_STABLE_PATH: &str = "/_matrix/federation/v1/rtc/livekit/get_token";

/// How long an SFU access token stays valid for joining.
pub const TOKEN_TTL_SECS: i64 = 60 * 60;

/// The longest slot ID, in bytes (MSC4143: that of a state key).
const MAX_SLOT_ID: usize = 255;

/// The longest member ID or device ID. MSC4143 sets no limit; clients make them of random text, or
/// of a user ID (at most 255 bytes) and a device ID.
const MAX_MEMBER_ID: usize = 512;

/// How many slots of a room may be open besides its call: have had a token within the time that
/// one is valid. A room has one call, or a few.
const MAX_OPEN_SLOTS: usize = 100;

/// How long a participant is waited for that got a token, or that the SFU told to join again,
/// before the end of its previous session counts as leaving. Clients do that within seconds.
const EXPECTED_FOR_MS: i64 = 30 * 1000;

/// How long a request that takes somebody out of their calls waits for the SFU.
const REMOVED_WITHIN: Duration = Duration::from_secs(5);

/// Runtime state for the `LiveKit` integration.
#[derive(Debug, Default)]
pub struct RtcState {
    /// The keys tokens are signed with, when a `LiveKit` transport is configured.
    pub keys: Option<livekit::SfuKeys>,
    /// The SFU's management API over HTTP, when a `LiveKit` transport is configured.
    http: Option<Arc<dyn livekit::SfuRooms>>,
    /// An SFU that runs in this process, set at start-up; it takes the place of `http`.
    in_process: std::sync::OnceLock<Arc<dyn livekit::SfuRooms>>,
    /// Wakes the delegation worker after a delegation is added.
    pub wake: tokio::sync::Notify,
    /// The participants (`LiveKit` room and identity) that are to connect in a moment, and until
    /// when they are waited for (ms since the epoch).
    expected: parking_lot::Mutex<HashMap<(String, String), i64>>,
}

impl RtcState {
    pub fn new(settings: Option<&LivekitSettings>) -> Self {
        Self {
            keys: settings.map(|s| livekit::SfuKeys::new(&s.api_key, &s.api_secret)),
            http: settings.map(|s| {
                Arc::new(livekit::LivekitApi::new(
                    &s.api_url,
                    &s.api_key,
                    &s.api_secret,
                )) as Arc<dyn livekit::SfuRooms>
            }),
            in_process: std::sync::OnceLock::new(),
            wake: tokio::sync::Notify::new(),
            expected: parking_lot::Mutex::default(),
        }
    }

    /// A new session of this participant is on its way.
    fn expect(&self, lk_room: &str, identity: &str) {
        let now = now_ts();
        let mut expected = self.expected.lock();
        expected.retain(|_, until| *until > now);
        expected.insert(
            (lk_room.to_owned(), identity.to_owned()),
            now + EXPECTED_FOR_MS,
        );
    }

    /// It is there, or it did not come about.
    fn expect_no_more(&self, lk_room: &str, identity: &str) {
        let key = (lk_room.to_owned(), identity.to_owned());
        self.expected.lock().remove(&key);
    }

    fn is_expected(&self, lk_room: &str, identity: &str, now: i64) -> bool {
        let key = (lk_room.to_owned(), identity.to_owned());
        self.expected
            .lock()
            .get(&key)
            .is_some_and(|until| *until > now)
    }

    /// The SFU's rooms: the one in this process when there is one, else the HTTP API.
    pub fn rooms(&self) -> Option<&Arc<dyn livekit::SfuRooms>> {
        self.in_process.get().or(self.http.as_ref())
    }

    /// Whether the SFU is this server's alone: everybody in it had the token from here.
    fn is_own_sfu(&self) -> bool {
        self.in_process.get().is_some()
    }

    /// Hands the room calls to an SFU that runs in this process. To be called at start-up,
    /// once; returns false when one was set already.
    pub fn use_in_process(&self, rooms: Arc<dyn livekit::SfuRooms>) -> bool {
        self.in_process.set(rooms).is_ok()
    }
}

/// Unpadded base64 of the SHA-256 of the JSON array of `parts`.
fn hash_of(parts: &[&str]) -> String {
    let json = serde_json::to_vec(parts).unwrap_or_default();
    STANDARD_NO_PAD.encode(Sha256::digest(json))
}

/// The `LiveKit` room name for a slot of a Matrix room. The old spelling of the call slot,
/// `m.call#ROOM`, counts as MSC4196's stable `m.call#room`, as lk-jwt-service 0.10 maps it, so
/// clients on either side of the rename meet in one `LiveKit` room (tracker #91).
pub fn livekit_room_name(room_id: &RoomId, slot_id: &str) -> String {
    let slot_id = if slot_id == LEGACY_SLOT_ID {
        STABLE_CALL_SLOT_ID
    } else {
        slot_id
    };
    hash_of(&[room_id.as_str(), slot_id])
}

/// The `LiveKit` participant identity of a member of a slot.
pub fn livekit_identity(user_id: &UserId, member_id: &str) -> String {
    hash_of(&[user_id.as_str(), member_id])
}

/// The identity an earlier draft of the proposal assigned, still used by the legacy
/// `/get_token` endpoint.
pub fn legacy_hashed_identity(user_id: &UserId, device_id: &str, member_id: &str) -> String {
    hash_of(&[user_id.as_str(), device_id, member_id])
}

/// The identity the legacy `/sfu/get` endpoint assigns.
pub fn legacy_identity(user_id: &UserId, device_id: &str) -> String {
    format!("{user_id}:{device_id}")
}

/// `POST /rtc/livekit/get_token`.
#[derive(Clone, Debug, Deserialize)]
pub struct GetTokenRequest {
    /// The homeserver that operates the SFU; this server when omitted.
    #[serde(default)]
    pub server_name: Option<OwnedServerName>,
    pub url: String,
    pub room_id: OwnedRoomId,
    pub slot_id: String,
    pub member_id: String,
}

/// `POST /_matrix/federation/v1/rtc/livekit/get_token`.
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub struct FederationGetTokenRequest {
    pub url: String,
    pub user_id: OwnedUserId,
    pub room_id: OwnedRoomId,
    pub slot_id: String,
    pub member_id: String,
}

/// `POST /rtc/livekit/delegate_delayed_leave`.
#[derive(Clone, Debug, Deserialize)]
pub struct DelegateRequest {
    pub url: String,
    pub room_id: OwnedRoomId,
    pub slot_id: String,
    pub member_id: String,
    pub delay_id: String,
}

/// An `OpenID` token as the client-server API hands it out.
#[derive(Clone, Debug, Deserialize)]
pub struct OpenIdToken {
    pub access_token: String,
    pub matrix_server_name: OwnedServerName,
}

/// `member` of the legacy `/get_token` and `/delegate_delayed_leave` bodies.
#[derive(Clone, Debug, Deserialize)]
pub struct LegacyMember {
    pub id: String,
    pub claimed_user_id: OwnedUserId,
    pub claimed_device_id: String,
}

/// The legacy `/sfu/get` body.
#[derive(Clone, Debug, Deserialize)]
pub struct LegacySfuRequest {
    pub room: OwnedRoomId,
    pub openid_token: OpenIdToken,
    pub device_id: String,
    #[serde(default)]
    pub delay_id: Option<String>,
}

/// The legacy `/get_token` body.
#[derive(Clone, Debug, Deserialize)]
pub struct LegacyGetTokenRequest {
    pub room_id: OwnedRoomId,
    pub slot_id: String,
    pub openid_token: OpenIdToken,
    pub member: LegacyMember,
    #[serde(default)]
    pub delay_id: Option<String>,
}

/// The legacy `/delegate_delayed_leave` body.
#[derive(Clone, Debug, Deserialize)]
pub struct LegacyDelegateRequest {
    pub room_id: OwnedRoomId,
    pub slot_id: String,
    pub openid_token: OpenIdToken,
    pub member: LegacyMember,
    pub delay_id: String,
}

/// Refuses an ID that is longer than any that a client makes. What is in it is not looked at.
fn check_ids(slot_id: &str, member_ids: &[&str]) -> Result<()> {
    if slot_id.len() > MAX_SLOT_ID {
        return Err(Error::invalid_param(format!(
            "The slot ID exceeds {MAX_SLOT_ID} bytes."
        )));
    }
    if member_ids.iter().any(|id| id.len() > MAX_MEMBER_ID) {
        return Err(Error::invalid_param(format!(
            "The member ID or device ID exceeds {MAX_MEMBER_ID} bytes."
        )));
    }
    Ok(())
}

/// Whether two addresses are the same, a slash at the end aside.
fn same_address(a: &str, b: &str) -> bool {
    let (a, b) = (a.trim_end_matches('/'), b.trim_end_matches('/'));
    // Parsing takes care of the case of the scheme and the host, and of a default port.
    a == b || matches!((Url::parse(a), Url::parse(b)), (Ok(a), Ok(b)) if a == b)
}

/// An event of the SFU, as its webhooks have it: the parts that are used here. What an event does
/// not have is empty.
#[derive(Clone, Copy, Debug, Default)]
pub struct SfuEvent<'a> {
    /// `participant_joined`, `participant_left`, `participant_connection_aborted` (it left without
    /// having connected), `room_finished`, ...
    pub kind: &'a str,
    pub lk_room: &'a str,
    pub identity: &'a str,
    /// Why the participant left: the name of a `DisconnectReason` of `LiveKit`'s protocol.
    pub disconnect_reason: &'a str,
    /// Why the room ended: the name of a `RoomEndReason`.
    pub room_end_reason: &'a str,
}

/// The part of a member event's content the SFU integration looks at.
#[derive(Deserialize)]
struct MemberContent {
    membership: String,
}

/// A token plus the SFU it is for.
#[derive(Clone, Debug)]
pub struct SfuToken {
    pub url: String,
    pub jwt: String,
}

/// Where the participant is that a delegated leave is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In the SFU's room; `active` once it is connected, and not only on its way in.
    There {
        active: bool,
    },
    /// Not there, but it is to come (back) in a moment.
    Expected,
    Gone,
}

fn not_configured() -> Error {
    Error::not_found("This server has no LiveKit transport.")
}

fn api_error(e: &livekit::ApiError) -> Error {
    tracing::warn!(error = %e, "LiveKit API call failed");
    Error::custom(
        "M_UNKNOWN",
        http::StatusCode::BAD_GATEWAY,
        "The SFU could not be reached.",
    )
}

impl Services {
    fn livekit_settings(&self) -> Result<&LivekitSettings> {
        self.config.rtc.as_ref().ok_or_else(not_configured)
    }

    fn sfu_keys(&self) -> Result<&livekit::SfuKeys> {
        self.rtc.keys.as_ref().ok_or_else(not_configured)
    }

    fn sfu_rooms(&self) -> Result<&Arc<dyn livekit::SfuRooms>> {
        self.rtc.rooms().ok_or_else(not_configured)
    }

    /// Whether a `LiveKit` transport is configured.
    pub fn has_rtc(&self) -> bool {
        self.config.rtc.is_some()
    }

    /// The transports this server offers, for `/rtc/transports`: the merged proposal's
    /// `m.livekit` entry first, then the legacy `livekit` entry with the `livekit_service_url`
    /// of the earlier drafts, which the Element Call builds in the field before 0.29 (Element
    /// Web 1.12.33's component, for one) only accept. A client takes the first type it knows.
    pub fn rtc_transports(&self) -> Vec<Value> {
        let Some(s) = self.config.rtc.as_ref() else {
            return Vec::new();
        };
        let mut out = vec![json!({ "type": STABLE_TRANSPORT_TYPE, "url": s.url })];
        out.extend(self.rtc_foci());
        out
    }

    /// The `org.matrix.msc4143.rtc_foci` entry for `.well-known/matrix/client`, for clients
    /// that predate `/rtc/transports`.
    pub fn rtc_foci(&self) -> Vec<Value> {
        self.config
            .rtc
            .as_ref()
            .map(|s| {
                json!({
                    "type": TRANSPORT_TYPE,
                    "livekit_service_url": self.legacy_service_url(),
                    "url": s.url,
                })
            })
            .into_iter()
            .collect()
    }

    /// Where the legacy service endpoints live.
    pub fn legacy_service_url(&self) -> String {
        format!(
            "{}/_matrix/client/unstable/io.element.msc4195/rtc/livekit",
            self.config.public_base_url
        )
    }

    fn require_local_sfu(&self, url: &str) -> Result<&LivekitSettings> {
        let settings = self.livekit_settings()?;
        if url.trim_end_matches('/') != settings.url.trim_end_matches('/') {
            return Err(Error::invalid_param("Not one of this server's SFUs."));
        }
        Ok(settings)
    }

    async fn require_user_joined(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        if self.is_local(user_id) && self.store.is_shadow_banned(user_id).await? {
            return Err(Error::forbidden("Calling is unavailable."));
        }
        if self.is_joined(room_id, user_id).await? {
            Ok(())
        } else {
            Err(Error::forbidden(
                "The requesting user is not a member of the room.",
            ))
        }
    }

    async fn require_server_in_room(&self, room_id: &RoomId, server: &ServerName) -> Result<()> {
        if self.store.server_in_room(room_id, server).await? {
            Ok(())
        } else if server == self.config.server_name {
            Err(Error::forbidden("This server is not joined to the room."))
        } else {
            Err(Error::forbidden(
                "The SFU's server is not joined to the room.",
            ))
        }
    }

    /// Refuses a token for one more slot of a room that has very many of them open. The room's call
    /// and the slots that are open are not refused.
    async fn check_open_slots(&self, room_id: &RoomId, lk_room: &str) -> Result<()> {
        let call = livekit_room_name(room_id, STABLE_CALL_SLOT_ID);
        if lk_room == call {
            return Ok(());
        }
        let valid_since = now_ts() - TOKEN_TTL_SECS * 1000;
        let mut open = self.store.rtc_slots_since(room_id, valid_since).await?;
        open.retain(|(slot, _)| *slot != call);
        if open.len() < MAX_OPEN_SLOTS || open.iter().any(|(slot, _)| slot == lk_room) {
            return Ok(());
        }
        let first = open.iter().map(|(_, issued)| *issued).min();
        let wait = first.map_or(0, |issued| (issued - valid_since).max(0)) + 1;
        Err(Error::limit_exceeded(
            Duration::from_millis(wait.unsigned_abs()),
            "Too many calls in this room.",
        ))
    }

    /// Signs a token for `identity` to join `lk_room`, creates the room and remembers the
    /// participant, with the device that asked for it: it is to be out of the call when that is
    /// signed out. Of another server's user the device is not known.
    async fn issue_token(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        room_id: &RoomId,
        lk_room: &str,
        identity: &str,
        can_publish: bool,
    ) -> Result<String> {
        let keys = self.sfu_keys()?;
        self.check_open_slots(room_id, lk_room).await?;
        let now = livekit::now_secs();
        let video = json!({
            "room": lk_room,
            "roomJoin": true,
            "roomCreate": false,
            "canPublish": can_publish,
            // Data channels only with audio and video (MSC4576); otherwise LiveKit's default
            // would let a participant who may not publish send data.
            "canPublishData": can_publish,
            "canSubscribe": true,
            // The merged MSC4195: SHOULD be false; no MatrixRTC client uses its own metadata.
            "canUpdateOwnMetadata": false,
            "hidden": false,
        });
        let jwt = jwt::sign(
            keys.api_secret(),
            &jwt::livekit_claims(keys.api_key(), Some(identity), &video, now, TOKEN_TTL_SECS),
        );
        self.sfu_rooms()?
            .create_room(lk_room)
            .await
            .map_err(|e| api_error(&e))?;
        self.store
            .add_rtc_participant(&RtcParticipant {
                lk_room: lk_room.to_owned(),
                lk_identity: identity.to_owned(),
                user_id: user_id.to_owned(),
                device_id: device_id.map(ToOwned::to_owned),
                room_id: room_id.to_owned(),
                issued_ts: now_ts(),
            })
            .await?;
        self.rtc.expect(lk_room, identity);
        tracing::info!(%user_id, %room_id, lk_room, identity, can_publish, "issued SFU token");
        Ok(jwt)
    }

    /// A local user asks for a token, for this server's SFU or a remote one. A server without
    /// an SFU of its own still forwards requests for remote ones.
    pub async fn rtc_get_token(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        req: GetTokenRequest,
    ) -> Result<String> {
        check_ids(&req.slot_id, &[&req.member_id])?;
        self.require_user_joined(&req.room_id, user_id).await?;
        let server = req
            .server_name
            .clone()
            .unwrap_or_else(|| self.config.server_name.clone());
        if server == self.config.server_name {
            self.require_local_sfu(&req.url)?;
            let lk_room = livekit_room_name(&req.room_id, &req.slot_id);
            let identity = livekit_identity(user_id, &req.member_id);
            return self
                .issue_token(user_id, device_id, &req.room_id, &lk_room, &identity, true)
                .await;
        }
        self.require_server_in_room(&req.room_id, &server).await?;
        let body = FederationGetTokenRequest {
            url: req.url,
            user_id: user_id.to_owned(),
            room_id: req.room_id,
            slot_id: req.slot_id,
            member_id: req.member_id,
        };
        let resp = self
            .federation()
            .remote_livekit_token(&server, serde_json::to_value(&body)?)
            .await
            .map_err(|e| match e {
                Error::Matrix { status, .. } | Error::Custom { status, .. }
                    if status == http::StatusCode::FORBIDDEN
                        || status == http::StatusCode::BAD_REQUEST
                        || status == http::StatusCode::TOO_MANY_REQUESTS =>
                {
                    e
                }
                other => {
                    tracing::warn!(%server, error = %other, "remote SFU token request failed");
                    Error::custom(
                        "M_UNKNOWN",
                        http::StatusCode::BAD_GATEWAY,
                        "The remote server could not issue a token.",
                    )
                }
            })?;
        resp.get("jwt")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                Error::custom(
                    "M_UNKNOWN",
                    http::StatusCode::BAD_GATEWAY,
                    "The remote server sent no token.",
                )
            })
    }

    /// Whether a remote server asks for a token for one of its own users.
    pub fn rtc_check_origin(
        &self,
        origin: &ServerName,
        req: &FederationGetTokenRequest,
    ) -> Result<()> {
        self.livekit_settings()?;
        if req.user_id.server_name() != origin {
            return Err(Error::forbidden(
                "The user_id does not belong to the origin server.",
            ));
        }
        Ok(())
    }

    /// A remote server asks for a token for one of its users, for this server's SFU.
    pub async fn rtc_federation_get_token(
        &self,
        origin: &ServerName,
        req: FederationGetTokenRequest,
    ) -> Result<String> {
        self.rtc_check_origin(origin, &req)?;
        check_ids(&req.slot_id, &[&req.member_id])?;
        let settings = self.livekit_settings()?;
        self.require_server_in_room(&req.room_id, &self.config.server_name)
            .await?;
        self.require_user_joined(&req.room_id, &req.user_id).await?;
        self.require_local_sfu(&req.url)?;
        let lk_room = livekit_room_name(&req.room_id, &req.slot_id);
        let identity = livekit_identity(&req.user_id, &req.member_id);
        self.issue_token(
            &req.user_id,
            None,
            &req.room_id,
            &lk_room,
            &identity,
            settings.remote_can_publish.allows(origin),
        )
        .await
    }

    /// Registers a delayed leave event for the server to keep alive and send.
    async fn delegate(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        delay_id: &str,
        lk_room: &str,
        identity: &str,
    ) -> Result<()> {
        let Some(ev) = self.store.get_delayed_event(delay_id).await? else {
            return Err(Error::invalid_param("No such delayed event."));
        };
        if ev.user_id != user_id || ev.room_id != room_id {
            return Err(Error::invalid_param("No such delayed event."));
        }
        let earlier = self.store.delegated_leave_for(lk_room, identity).await?;
        let added = self
            .store
            .add_delegated_leave(&DelegatedLeave {
                delay_id: delay_id.to_owned(),
                user_id: user_id.to_owned(),
                room_id: room_id.to_owned(),
                lk_room: lk_room.to_owned(),
                lk_identity: identity.to_owned(),
                created_ts: now_ts(),
                connected_ts: None,
            })
            .await?;
        if !added {
            return Err(Error::invalid_param("No such delayed event."));
        }
        // The leave of the participant's previous session, which nobody restarts any more, would
        // go out at its own time and end this one. The new leave does its work.
        if let Some(earlier) = earlier.filter(|earlier| earlier.delay_id != delay_id)
            && let Some(old) = self.store.get_delayed_event(&earlier.delay_id).await?
            && (&old.event_type, &old.state_key) == (&ev.event_type, &ev.state_key)
        {
            self.store
                .finalise_delayed_event(&old.delay_id, now_ts())
                .await?;
        }
        self.rtc.wake.notify_one();
        tracing::info!(%user_id, %room_id, delay_id, lk_room, identity, "delayed leave delegated");
        Ok(())
    }

    /// `POST /rtc/livekit/delegate_delayed_leave`.
    pub async fn rtc_delegate_delayed_leave(
        &self,
        user_id: &UserId,
        req: DelegateRequest,
    ) -> Result<()> {
        check_ids(&req.slot_id, &[&req.member_id])?;
        self.require_local_sfu(&req.url)?;
        self.require_user_joined(&req.room_id, user_id).await?;
        let lk_room = livekit_room_name(&req.room_id, &req.slot_id);
        let identity = livekit_identity(user_id, &req.member_id);
        self.delegate(user_id, &req.room_id, &req.delay_id, &lk_room, &identity)
            .await
    }

    // ------------------------------------------------------------ legacy (OpenID) endpoints

    /// Who an `OpenID` token belongs to, asking the issuing server when it is not us. A token
    /// that says which service it is for has to be for this one, by the address that clients
    /// get from us. The request's own `Host` proves nothing: whoever shows the token chooses it.
    pub async fn rtc_openid_user(&self, token: &OpenIdToken) -> Result<OpenIdOwner> {
        self.livekit_settings()?;
        let owner = if token.matrix_server_name == self.config.server_name {
            self.openid_token_owner(&token.access_token).await?
        } else {
            self.federation()
                .remote_openid_userinfo(&token.matrix_server_name, &token.access_token)
                .await
                .map_err(|e| {
                    tracing::debug!(server = %token.matrix_server_name, error = %e, "OpenID userinfo lookup failed");
                    e
                })
                .ok()
        };
        let owner = owner.ok_or_else(|| Error::forbidden("Invalid OpenID token."))?;
        if owner.user_id.server_name() != token.matrix_server_name {
            return Err(Error::forbidden("Invalid OpenID token."));
        }
        if let Some(audience) = &owner.audience {
            let ours = self.legacy_service_url();
            if !same_address(audience, &ours) {
                // Another server's answer can be long.
                let audience: String = audience.chars().take(200).collect();
                tracing::debug!(user_id = %owner.user_id, audience, ours, "OpenID token is for another service");
                return Err(Error::forbidden("Invalid OpenID token."));
            }
        }
        Ok(owner)
    }

    fn sfu_token(&self, jwt: String) -> Result<SfuToken> {
        Ok(SfuToken {
            url: self.livekit_settings()?.url.clone(),
            jwt,
        })
    }

    /// The legacy `/sfu/get` endpoint: a token for the room's single call, with the
    /// `user:device` identity; a `delay_id` also delegates the delayed leave. The device that the
    /// request names is only a name: the one that counts is that of the `OpenID` token.
    pub async fn rtc_legacy_sfu_get(
        &self,
        owner: &OpenIdOwner,
        req: LegacySfuRequest,
    ) -> Result<SfuToken> {
        let user = &*owner.user_id;
        let settings = self.livekit_settings()?;
        check_ids(LEGACY_SLOT_ID, &[&req.device_id])?;
        let local = self.is_local(user);
        if req.delay_id.is_some() && !local {
            return Err(Error::bad_json(
                "Delegation of delayed events is only supported for local users.",
            ));
        }
        self.require_user_joined(&req.room, user).await?;
        let lk_room = livekit_room_name(&req.room, LEGACY_SLOT_ID);
        let identity = legacy_identity(user, &req.device_id);
        let jwt = self
            .issue_token(
                user,
                owner.device_id.as_deref(),
                &req.room,
                &lk_room,
                &identity,
                local || settings.remote_can_publish.allows(user.server_name()),
            )
            .await?;
        if let Some(delay_id) = &req.delay_id {
            self.delegate(user, &req.room, delay_id, &lk_room, &identity)
                .await?;
        }
        self.sfu_token(jwt)
    }

    /// The legacy `/get_token` endpoint, with the hashed `(user, device, member)` identity.
    pub async fn rtc_legacy_get_token(
        &self,
        owner: &OpenIdOwner,
        req: LegacyGetTokenRequest,
    ) -> Result<SfuToken> {
        let user = &*owner.user_id;
        let settings = self.livekit_settings()?;
        check_ids(
            &req.slot_id,
            &[&req.member.id, &req.member.claimed_device_id],
        )?;
        if req.member.claimed_user_id != user {
            return Err(Error::invalid_param(
                "The claimed user does not match the OpenID token.",
            ));
        }
        let local = self.is_local(user);
        if req.delay_id.is_some() && !local {
            return Err(Error::bad_json(
                "Delegation of delayed events is only supported for local users.",
            ));
        }
        self.require_user_joined(&req.room_id, user).await?;
        let lk_room = livekit_room_name(&req.room_id, &req.slot_id);
        let identity = legacy_hashed_identity(user, &req.member.claimed_device_id, &req.member.id);
        let jwt = self
            .issue_token(
                user,
                owner.device_id.as_deref(),
                &req.room_id,
                &lk_room,
                &identity,
                local || settings.remote_can_publish.allows(user.server_name()),
            )
            .await?;
        if let Some(delay_id) = &req.delay_id {
            self.delegate(user, &req.room_id, delay_id, &lk_room, &identity)
                .await?;
        }
        self.sfu_token(jwt)
    }

    /// The legacy `/delegate_delayed_leave` endpoint.
    pub async fn rtc_legacy_delegate(
        &self,
        user: &UserId,
        req: LegacyDelegateRequest,
    ) -> Result<()> {
        check_ids(
            &req.slot_id,
            &[&req.member.id, &req.member.claimed_device_id],
        )?;
        if req.member.claimed_user_id != user {
            return Err(Error::invalid_param(
                "The claimed user does not match the OpenID token.",
            ));
        }
        if !self.is_local(user) {
            return Err(Error::forbidden(
                "Delegation of delayed events is only supported for local users.",
            ));
        }
        self.require_user_joined(&req.room_id, user).await?;
        let lk_room = livekit_room_name(&req.room_id, &req.slot_id);
        let identity = legacy_hashed_identity(user, &req.member.claimed_device_id, &req.member.id);
        self.delegate(user, &req.room_id, &req.delay_id, &lk_room, &identity)
            .await
    }

    // ------------------------------------------------------------------------ SFU webhooks

    /// A webhook from the SFU: verifies the signature over the body, then handles the event
    /// ([`Services::rtc_sfu_event`]).
    pub async fn rtc_webhook(&self, authorization: Option<&str>, body: &[u8]) -> Result<()> {
        let keys = self.sfu_keys()?;
        let token = authorization
            .ok_or_else(|| Error::forbidden("Missing webhook signature."))?
            .trim();
        let token = token.strip_prefix("Bearer ").unwrap_or(token);
        let claims = jwt::verify(keys.api_secret(), token, livekit::now_secs())
            .map_err(|e| Error::forbidden(format!("Bad webhook signature: {e}")))?;
        if claims.get("iss").and_then(Value::as_str) != Some(keys.api_key()) {
            return Err(Error::forbidden("Webhook signed with an unknown key."));
        }
        let expected = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(body));
        if claims.get("sha256").and_then(Value::as_str) != Some(expected.as_str()) {
            return Err(Error::forbidden("Webhook body hash mismatch."));
        }
        let event: Value =
            serde_json::from_slice(body).map_err(|e| Error::bad_json(e.to_string()))?;
        let text = |pointer| event.pointer(pointer).and_then(Value::as_str).unwrap_or("");
        let event = SfuEvent {
            kind: text("/event"),
            lk_room: text("/room/name"),
            identity: text("/participant/identity"),
            disconnect_reason: text("/participant/disconnectReason"),
            room_end_reason: text("/roomEndReason"),
        };
        tracing::debug!(?event, "SFU webhook");
        self.rtc_sfu_event(event).await
    }

    /// An event of the SFU, whichever way it came (a webhook, or an SFU in this process):
    /// reacts to participants connecting and disconnecting and to rooms that close.
    pub async fn rtc_sfu_event(&self, event: SfuEvent<'_>) -> Result<()> {
        let (lk_room, identity) = (event.lk_room, event.identity);
        match event.kind {
            "participant_joined" => {
                self.rtc.expect_no_more(lk_room, identity);
                if let Some(leave) = self.store.delegated_leave_for(lk_room, identity).await? {
                    self.store
                        .mark_delegated_leave_connected(&leave.delay_id, now_ts())
                        .await?;
                }
                // Most are refused before they connect (`rtc_admit`). Not who was barred just
                // then, and not who reaches an SFU without this server in between.
                let known = self.rtc_known(lk_room, identity).await?;
                let why = match &known {
                    Some(known) => {
                        self.keep_rtc_record(&known.participant).await;
                        known.barred
                    }
                    None => self.rtc.is_own_sfu().then_some("no token was issued"),
                };
                if let Some(why) = why {
                    let p = known.as_ref().map(|known| &known.participant);
                    tracing::info!(
                        user_id = p.map(|p| tracing::field::display(&p.user_id)),
                        room_id = p.map(|p| tracing::field::display(&p.room_id)),
                        lk_room,
                        identity,
                        why,
                        "removing SFU participant that connected"
                    );
                    if let Err(e) = self
                        .sfu_rooms()?
                        .remove_participant(lk_room, identity)
                        .await
                    {
                        tracing::warn!(error = %e, "removing SFU participant failed");
                    }
                }
            }
            "participant_left" | "participant_connection_aborted" => {
                // Not the end of the call for the participant: another session of it took the
                // place of this one, or the SFU sent it to join again (at another node, after a
                // restart, or because this session no longer worked).
                if matches!(
                    event.disconnect_reason,
                    "DUPLICATE_IDENTITY" | "MIGRATION" | "STATE_MISMATCH"
                ) {
                    self.rtc.expect(lk_room, identity);
                    return Ok(());
                }
                let was_connected = event.kind == "participant_left";
                if !was_connected {
                    self.rtc.expect_no_more(lk_room, identity);
                    if let Some(known) = self.rtc_known(lk_room, identity).await? {
                        self.keep_rtc_record(&known.participant).await;
                    }
                }
                let Some(leave) = self.store.delegated_leave_for(lk_room, identity).await? else {
                    return Ok(());
                };
                if leave.connected_ts.is_none() {
                    if !was_connected {
                        // Its client may be trying again: the worker waits for it.
                        return Ok(());
                    }
                    self.store
                        .mark_delegated_leave_connected(&leave.delay_id, now_ts())
                        .await?;
                }
                self.send_leaves_of_gone(lk_room, vec![leave]).await;
            }
            // Superseded: the participants go to the room that takes its place.
            "room_finished" if event.room_end_reason != "ROOM_END_SUPERSEDED" => {
                let mut leaves = self.store.delegated_leaves().await?;
                leaves.retain(|leave| leave.lk_room == lk_room && leave.connected_ts.is_some());
                self.send_leaves_of_gone(lk_room, leaves).await;
            }
            _ => {}
        }
        Ok(())
    }

    /// Sends those of `leaves`, of participants that were in this room of the SFU, whose
    /// participant is there no more. The room may have another session of it by now.
    async fn send_leaves_of_gone(&self, lk_room: &str, leaves: Vec<DelegatedLeave>) {
        let (Some(rooms), false) = (self.rtc.rooms(), leaves.is_empty()) else {
            return;
        };
        match rooms.list_participants(lk_room).await {
            Ok(participants) => {
                for leave in leaves {
                    if self.place_in_call(&leave, &participants) == Place::Gone {
                        self.send_delegated_leave(&leave).await;
                    }
                }
            }
            // The worker asks again.
            Err(e) => tracing::warn!(lk_room, error = %e, "listing SFU participants failed"),
        }
    }

    /// Whether a delayed event that is due is a leave that was delegated to this server, of a
    /// participant that is in its call or is expected there. Nobody's is held who may not be there.
    pub(crate) async fn rtc_holds_leave(&self, delay_id: &str) -> Result<bool> {
        let leaves = self.store.delegated_leaves().await?;
        let (Some(leave), Some(rooms)) = (
            leaves.iter().find(|leave| leave.delay_id == delay_id),
            self.rtc.rooms(),
        ) else {
            return Ok(false);
        };
        let known = self.rtc_known(&leave.lk_room, &leave.lk_identity).await?;
        if known.is_some_and(|known| known.barred.is_some()) {
            return Ok(false);
        }
        let participants = rooms
            .list_participants(&leave.lk_room)
            .await
            .map_err(|e| api_error(&e))?;
        Ok(self.place_in_call(leave, &participants) != Place::Gone)
    }

    /// Where the participant of a delegated leave is, given who is in its room of the SFU.
    fn place_in_call(
        &self,
        leave: &DelegatedLeave,
        participants: &[livekit::Participant],
    ) -> Place {
        let now = now_ts();
        let is_in = |p: &&livekit::Participant| p.identity == leave.lk_identity && p.is_connected();
        if let Some(p) = participants.iter().find(is_in) {
            return Place::There {
                active: p.is_active(),
            };
        }
        let sfu_started = self.rtc.rooms().and_then(|rooms| rooms.started_at());
        let reconnecting =
            |connected_ts| delegation::may_be_reconnecting(connected_ts, sfu_started, now);
        if self
            .rtc
            .is_expected(&leave.lk_room, &leave.lk_identity, now)
            || leave.connected_ts.is_some_and(reconnecting)
        {
            Place::Expected
        } else {
            Place::Gone
        }
    }

    /// Sends a delegated leave now. The delegation is forgotten when that is done, or when it
    /// cannot be; otherwise the worker tries again, that of the next process if need be.
    pub(crate) async fn send_delegated_leave(&self, leave: &DelegatedLeave) {
        let Some(_write) = self.closing.own_write() else {
            // The next process finds the delegation and that the participant is gone.
            return;
        };
        tracing::info!(user_id = %leave.user_id, room_id = %leave.room_id, delay_id = %leave.delay_id, "participant disconnected: sending delegated leave");
        let sent = self
            .update_delayed_event(
                &leave.user_id,
                &leave.delay_id,
                UpdateAction::Send,
                crate::delayed_events::DelayedApi::Unstable,
            )
            .await;
        if let Err(e) = sent {
            // Not found: already sent or cancelled by the client.
            if !matches!(&e, Error::Matrix { status, .. } if *status == http::StatusCode::NOT_FOUND)
            {
                tracing::warn!(delay_id = %leave.delay_id, error = %e, "sending delegated leave failed");
            }
            if !e.is_refusal() {
                return;
            }
        }
        if let Err(e) = self.store.remove_delegated_leave(&leave.delay_id).await {
            // The worker finds that the event is not scheduled any more.
            tracing::warn!(delay_id = %leave.delay_id, error = %e, "forgetting a delegated leave failed");
        }
    }

    /// Ends the call connections of a local account that was locked, suspended (Matrix v1.12,
    /// v1.13), restricted or deactivated: every participant identity issued to it is removed from
    /// the SFU. With its tokens it gets no further than `rtc_admit`, and in an SFU that clients
    /// reach otherwise no further than `rtc_sfu_event`.
    pub async fn rtc_remove_account(&self, user_id: &UserId, why: &'static str) {
        if self.rtc.rooms().is_none() {
            return;
        }
        match self.store.rtc_participants_of(user_id).await {
            Ok(theirs) => self.remove_from_calls(&theirs, why).await,
            Err(e) => {
                tracing::warn!(%user_id, error = %e, "could not look up which calls to end");
            }
        }
    }

    /// Ends the call connections of devices of a local user that are gone.
    ///
    /// Until 29 December 2026 the device was not stored. A participant from before that could be
    /// any of the user's, and so counts as the first that goes: better one device too many that
    /// has to join its call again than one that is signed out and stays.
    pub(crate) async fn rtc_remove_devices(&self, user_id: &UserId, gone: &[OwnedDeviceId]) {
        let (true, Some(first)) = (self.rtc.rooms().is_some(), gone.first()) else {
            return;
        };
        let theirs = async {
            let store = &self.store;
            store.attribute_rtc_participants(user_id, first).await?;
            store.rtc_participants_of(user_id).await
        };
        match theirs.await {
            Ok(mut theirs) => {
                theirs.retain(|p| p.device_id.as_ref().is_some_and(|d| gone.contains(d)));
                self.remove_from_calls(&theirs, "device signed out").await;
            }
            Err(e) => {
                tracing::warn!(%user_id, error = %e, "could not look up the calls of a device that is gone");
            }
        }
    }

    /// Takes these participants out of the SFU, and has their leaves sent. Whoever asks for this
    /// does not wait long for the SFU: the worker and the clean-up find who is left there.
    pub(crate) async fn remove_from_calls(&self, participants: &[RtcParticipant], why: &str) {
        let (Some(rooms), false) = (self.rtc.rooms(), participants.is_empty()) else {
            return;
        };
        let removing = remove_participants(&**rooms, participants, why);
        if tokio::time::timeout(REMOVED_WITHIN, removing)
            .await
            .is_err()
        {
            tracing::warn!(why, "removing SFU participants takes long");
        }
        self.rtc.wake.notify_one();
    }

    // --------------------------------------------------------------------- membership changes

    /// A membership event was persisted: a user who is no longer in the room by it is also
    /// removed from the SFU rooms this server issued tokens for. The event alone does not tell:
    /// they may have joined again since, or the state of the room may have another in its place.
    pub fn rtc_on_event(&self, pdu: &Pdu) {
        let Some(rooms) = self.rtc.rooms() else {
            return;
        };
        if pdu.event_type() != &ruma::events::TimelineEventType::RoomMember {
            return;
        }
        let Some(user_id) = pdu.state_key().and_then(|k| OwnedUserId::try_from(k).ok()) else {
            return;
        };
        let membership = pdu
            .content_as::<MemberContent>()
            .map(|c| c.membership)
            .unwrap_or_default();
        if membership == "join" {
            return;
        }
        let store = Arc::clone(&self.store);
        let rooms = Arc::clone(rooms);
        let room_id = pdu.room_id().to_owned();
        tokio::spawn(async move {
            let removed = async {
                let now = store.get_membership(&room_id, &user_id).await?;
                if now.is_some_and(|m| m.membership == MembershipState::Join) {
                    return Ok(());
                }
                remove_user(
                    &*store,
                    &*rooms,
                    &room_id,
                    &user_id,
                    "no longer in the room",
                )
                .await
            };
            if let Err(e) = removed.await {
                tracing::warn!(error = %e, "removing SFU participants after membership change failed");
            }
        });
    }
}

/// Removes from the SFU every participant identity issued to the user for the room. The records
/// stay (until they are purged, long after the last of their tokens ran out): they say who it is
/// that connects.
async fn remove_user(
    store: &dyn asaroton_store::Store,
    rooms: &dyn livekit::SfuRooms,
    room_id: &RoomId,
    user_id: &UserId,
    why: &str,
) -> Result<()> {
    let theirs = store.rtc_participants_for(room_id, user_id).await?;
    remove_participants(rooms, &theirs, why).await;
    Ok(())
}

async fn remove_participants(
    rooms: &dyn livekit::SfuRooms,
    participants: &[RtcParticipant],
    why: &str,
) {
    for p in participants {
        take_out(rooms, p, why).await;
    }
}

/// Takes a participant out of the SFU. False when that failed: the clean-up finds them there.
async fn take_out(rooms: &dyn livekit::SfuRooms, p: &RtcParticipant, why: &str) -> bool {
    tracing::info!(user_id = %p.user_id, room_id = %p.room_id, lk_room = %p.lk_room, why, "removing SFU participant");
    let removed = rooms.remove_participant(&p.lk_room, &p.lk_identity).await;
    if let Err(e) = &removed {
        tracing::warn!(error = %e, "removing SFU participant failed");
    }
    removed.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_test_vectors() {
        // From the MSC4195 appendix.
        let room = ruma::room_id!("!roomid:example.com");
        assert_eq!(
            livekit_room_name(room, "slot1234"),
            "O8437W3+jmzMVjoIP3tNwbm+XxHQk2iKpOA7aqw3qSc"
        );
        let alice = ruma::user_id!("@alice:example.com");
        assert_eq!(
            livekit_identity(alice, "memberABC"),
            "M3VnsLXrkbxIDINXO64u8PZzFyD9ZYFiQULR2dshWYs"
        );
        // From the reference implementation's tests.
        assert_eq!(
            legacy_hashed_identity(alice, "DEVICE123", "memberABC"),
            "J+T45tGruxc+HrUOqJJlyQSV33m728Cme4+vt8/SWrU"
        );
        assert_eq!(legacy_identity(alice, "DEV"), "@alice:example.com:DEV");
    }

    #[test]
    fn addresses_are_compared_as_addresses() {
        let ours = "https://matrix.example.org/_matrix/rtc/livekit";
        for same in [
            ours,
            "https://matrix.example.org/_matrix/rtc/livekit/",
            "https://matrix.example.org/_matrix/rtc/livekit//",
            "HTTPS://Matrix.Example.ORG/_matrix/rtc/livekit",
            "https://matrix.example.org:443/_matrix/rtc/livekit",
        ] {
            assert!(same_address(same, ours), "{same}");
            assert!(same_address(ours, same), "{same}");
        }
        for other in [
            "",
            "/",
            "https://matrix.example.org",
            "https://matrix.example.org/_matrix/RTC/livekit",
            "https://matrix.example.org/_matrix/rtc/livekit/get_token",
            "https://matrix.example.org/_matrix/rtc/livekit?x=/",
            "https://matrix.example.org:8448/_matrix/rtc/livekit",
            "http://matrix.example.org/_matrix/rtc/livekit",
            "https://matrix.example.org.example.com/_matrix/rtc/livekit",
            "https://matrix.example.org@example.com/_matrix/rtc/livekit",
            "https://example.com/_matrix/rtc/livekit",
            "matrix.example.org/_matrix/rtc/livekit",
        ] {
            assert!(!same_address(other, ours), "{other}");
        }
        // Whatever we give out as our address is ours.
        assert!(same_address("not a url/", "not a url"));
    }

    #[test]
    fn both_spellings_of_the_call_slot_meet_in_one_livekit_room() {
        let room = ruma::room_id!("!roomid:example.com");
        assert_eq!(
            livekit_room_name(room, "m.call#ROOM"),
            livekit_room_name(room, "m.call#room")
        );
        assert_eq!(
            livekit_room_name(room, "m.call#room"),
            hash_of(&[room.as_str(), "m.call#room"])
        );
        // Other slots are taken as they are.
        assert_ne!(
            livekit_room_name(room, "m.call#Other"),
            livekit_room_name(room, "m.call#other")
        );
    }
}
