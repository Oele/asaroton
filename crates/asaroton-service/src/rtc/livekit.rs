//! The `LiveKit` server API (Twirp over HTTP with JSON bodies), for the few calls a
//! homeserver makes: creating rooms, listing participants and removing them.
//!
//! The calls are a trait, [`SfuRooms`], so that an SFU that runs in this process can answer
//! them directly instead of over HTTP. The keys tokens are signed with are not part of it:
//! they come from the configuration either way ([`SfuKeys`]).

use std::time::Duration;

use serde_json::{Value, json};

use super::jwt;

/// The `LiveKit` API key and secret: access tokens and the management API's own tokens are
/// signed with them, and the SFU's webhooks are checked against them.
#[derive(Clone)]
pub struct SfuKeys {
    api_key: String,
    api_secret: String,
}

impl std::fmt::Debug for SfuKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SfuKeys")
            .field("api_key", &self.api_key)
            .finish_non_exhaustive()
    }
}

impl SfuKeys {
    pub fn new(api_key: &str, api_secret: &str) -> Self {
        Self {
            api_key: api_key.to_owned(),
            api_secret: api_secret.to_owned(),
        }
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    pub fn api_secret(&self) -> &[u8] {
        self.api_secret.as_bytes()
    }
}

/// What the homeserver asks of the SFU's rooms.
#[async_trait::async_trait]
pub trait SfuRooms: Send + Sync + std::fmt::Debug {
    /// Creates the room, or leaves the existing one as it is. The room stays open five
    /// minutes while empty and twenty seconds after the last participant leaves, as the
    /// reference service does.
    async fn create_room(&self, name: &str) -> Result<(), ApiError>;
    /// The names of the rooms that are open, also of those that others made in this SFU.
    async fn list_rooms(&self) -> Result<Vec<String>, ApiError>;
    /// The participants of a room. An unknown room is reported as empty.
    async fn list_participants(&self, room: &str) -> Result<Vec<Participant>, ApiError>;
    /// Removes a participant that may not be there any more; an absent participant is not an
    /// error. An SFU that can refuses the tokens it had until now.
    async fn remove_participant(&self, room: &str, identity: &str) -> Result<(), ApiError>;
    /// When this SFU started (ms since the epoch), if it started with this server: an SFU in
    /// the process knows nobody who was connected before, and those clients get time to come
    /// back before they count as gone. `None` for an SFU that runs on its own.
    fn started_at(&self) -> Option<i64> {
        None
    }
}

/// Access to one `LiveKit` SFU's management API.
pub struct LivekitApi {
    http: reqwest::Client,
    api_url: String,
    api_key: String,
    api_secret: String,
}

impl std::fmt::Debug for LivekitApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LivekitApi")
            .field("api_url", &self.api_url)
            .field("api_key", &self.api_key)
            .finish_non_exhaustive()
    }
}

/// A participant as the SFU reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Participant {
    pub identity: String,
    /// `JOINING`, `JOINED`, `ACTIVE` or `DISCONNECTED`.
    pub state: String,
}

impl Participant {
    /// Whether the participant counts as connected.
    pub fn is_connected(&self) -> bool {
        self.state != "DISCONNECTED"
    }

    /// Whether its connection to the SFU came about: `participant_joined` is about that.
    pub fn is_active(&self) -> bool {
        self.state == "ACTIVE"
    }
}

/// What went wrong talking to the SFU.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("LiveKit API unreachable: {0}")]
    Transport(String),
    #[error("LiveKit API error {status}: {code}: {message}")]
    Remote {
        status: u16,
        code: String,
        message: String,
    },
}

impl ApiError {
    /// The SFU does not know the room or participant.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Remote { code, .. } if code == "not_found")
    }

    fn is_invalid_argument(&self) -> bool {
        matches!(self, Self::Remote { code, .. } if code == "invalid_argument")
    }
}

impl LivekitApi {
    pub fn new(api_url: &str, api_key: &str, api_secret: &str) -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
            api_url: api_url.trim_end_matches('/').to_owned(),
            api_key: api_key.to_owned(),
            api_secret: api_secret.to_owned(),
        }
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    pub fn api_secret(&self) -> &[u8] {
        self.api_secret.as_bytes()
    }

    /// A short-lived token for the management API with the given video grants.
    fn admin_token(&self, video: &Value) -> String {
        let now = now_secs();
        jwt::sign(
            self.api_secret(),
            &jwt::livekit_claims(&self.api_key, None, video, now, 60),
        )
    }

    async fn call(&self, method: &str, video: Value, body: Value) -> Result<Value, ApiError> {
        let url = format!("{}/twirp/livekit.RoomService/{method}", self.api_url);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(self.admin_token(&video))
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| ApiError::Transport(e.to_string()))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| ApiError::Transport(e.to_string()))?;
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(ApiError::Remote {
                status: status.as_u16(),
                code: value
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
                message: value
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or_else(|| std::str::from_utf8(&bytes).unwrap_or(""))
                    .to_owned(),
            });
        }
        Ok(value)
    }

    /// Creates the room, or returns the existing one. The room stays open five minutes while
    /// empty and twenty seconds after the last participant leaves, as the reference service
    /// does.
    async fn http_create_room(&self, name: &str) -> Result<(), ApiError> {
        self.call(
            "CreateRoom",
            json!({ "roomCreate": true }),
            json!({
                "name": name,
                "empty_timeout": 300,
                "departure_timeout": 20,
                "max_participants": 0,
            }),
        )
        .await
        .map(|_| ())
    }

    /// The names of the rooms that are open.
    async fn http_list_rooms(&self) -> Result<Vec<String>, ApiError> {
        let value = self
            .call("ListRooms", json!({ "roomList": true }), json!({}))
            .await?;
        let rooms = value.get("rooms").and_then(Value::as_array);
        let name = |room: &Value| Some(room.get("name")?.as_str()?.to_owned());
        Ok(rooms.into_iter().flatten().filter_map(name).collect())
    }

    /// The participants of a room. An unknown room is reported as empty.
    async fn http_list_participants(&self, room: &str) -> Result<Vec<Participant>, ApiError> {
        let value = match self
            .call(
                "ListParticipants",
                json!({ "roomAdmin": true, "room": room }),
                json!({ "room": room }),
            )
            .await
        {
            Ok(v) => v,
            Err(e) if e.is_not_found() => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        Ok(value
            .get("participants")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(|p| {
                        Some(Participant {
                            identity: p.get("identity")?.as_str()?.to_owned(),
                            state: p
                                .get("state")
                                .and_then(Value::as_str)
                                .unwrap_or("ACTIVE")
                                .to_owned(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Removes a participant; an absent participant is not an error. Tokens from before this
    /// moment are refused from now on by a `LiveKit` that keeps account of that
    /// (`token_revocation`, since 1.14); others do not look at the time.
    async fn http_remove_participant(&self, room: &str, identity: &str) -> Result<(), ApiError> {
        let remove = |body| {
            let grant = json!({ "roomAdmin": true, "room": room });
            self.call("RemoveParticipant", grant, body)
        };
        let mut removed = remove(json!({
            "room": room, "identity": identity, "revoke_token_ts": now_secs(),
        }))
        .await;
        if removed.as_ref().is_err_and(ApiError::is_invalid_argument) {
            // Its clock differs too much from ours to revoke anything.
            tracing::warn!("the SFU does not take the time from which tokens are revoked");
            removed = remove(json!({ "room": room, "identity": identity })).await;
        }
        match removed {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[async_trait::async_trait]
impl SfuRooms for LivekitApi {
    async fn create_room(&self, name: &str) -> Result<(), ApiError> {
        self.http_create_room(name).await
    }

    async fn list_rooms(&self) -> Result<Vec<String>, ApiError> {
        self.http_list_rooms().await
    }

    async fn list_participants(&self, room: &str) -> Result<Vec<Participant>, ApiError> {
        self.http_list_participants(room).await
    }

    async fn remove_participant(&self, room: &str, identity: &str) -> Result<(), ApiError> {
        self.http_remove_participant(room, identity).await
    }
}

/// Seconds since the epoch.
pub fn now_secs() -> i64 {
    asaroton_store::now_ts() / 1000
}
