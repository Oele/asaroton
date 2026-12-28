//! Synapse-compatible administration API (`/_synapse/admin/*`), the subset that the common
//! admin tools use for managing users and rooms, deletion and history purging. Bearer
//! tokens must carry the sender's effective permission to administer the server.

use std::collections::BTreeMap;

use asaroton_auth::Sender;
use asaroton_service::account::Registration;
use asaroton_store::RoomOrder;
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
};
use ruma::{OwnedRoomId, OwnedUserId, RoomId, events::StateEventType};
use serde_json::{Value, json};

use crate::{AppState, Error, Result};

/// A JSON body regardless of `Content-Type` (admin tooling and curl often omit it); an empty
/// body is an empty object.
pub struct JsonBody(pub Value);

impl std::fmt::Debug for JsonBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JsonBody")
    }
}

impl axum::extract::FromRequest<AppState> for JsonBody {
    type Rejection = axum::response::Response;

    async fn from_request(
        req: axum::extract::Request,
        _state: &AppState,
    ) -> std::result::Result<Self, Self::Rejection> {
        let bytes = axum::body::to_bytes(req.into_body(), 1024 * 1024)
            .await
            .map_err(|e| Error::bad_json(e.to_string()).into_response())?;
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(Self(json!({})));
        }
        serde_json::from_slice(&bytes)
            .map(Self)
            .map_err(|e| Error::bad_json(e.to_string()).into_response())
    }
}

pub(super) type Reply = Result<(StatusCode, Value)>;

pub(super) fn respond(r: Reply) -> axum::response::Response {
    match r {
        Ok((status, v)) => {
            let mut resp = (status, Json(v)).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        Err(e) => e.into_response(),
    }
}

pub(super) async fn require_admin(services: &AppState, headers: &HeaderMap) -> Result<Sender> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim)
        .ok_or_else(Error::missing_token)?;
    let sender = services.auth.authenticate(token).await?;
    if !sender.can_administer_server() {
        return Err(Error::forbidden(
            "This operation requires a homeserver administration session.",
        ));
    }
    Ok(sender)
}

pub(super) fn parse_user(services: &AppState, id: &str) -> Result<OwnedUserId> {
    let user = OwnedUserId::try_from(id).map_err(|_| Error::invalid_param("Invalid user ID."))?;
    if user.server_name() != services.config.server_name {
        return Err(Error::invalid_param(
            "The account must belong to this homeserver.",
        ));
    }
    Ok(user)
}

pub(super) fn parse_room(id: &str) -> Result<OwnedRoomId> {
    OwnedRoomId::try_from(id).map_err(|_| Error::invalid_param("Invalid room ID."))
}

pub(super) fn user_json(
    u: &asaroton_store::User,
    shadow_banned: bool,
    kind: Option<&str>,
) -> Value {
    json!({
        "name": u.user_id,
        "displayname": u.display_name,
        "avatar_url": u.avatar_url,
        "admin": u.is_admin,
        "deactivated": u.is_deactivated,
        "is_guest": u.is_guest,
        "user_type": kind,
        "creation_ts": u.created_ts,
        "locked": u.is_locked,
        "suspended": u.is_suspended,
        "shadow_banned": shadow_banned,
        "erased": false,
    })
}

/// `GET /_synapse/admin/v1/server_version`
pub async fn server_version(State(services): State<AppState>) -> axum::response::Response {
    respond(Ok((
        StatusCode::OK,
        json!({ "server_version": services.config.software_version, "server": "asaroton" }),
    )))
}

/// `GET /_synapse/admin/v2/users/{user_id}`
pub async fn get_user(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            let v = super::admin_accounts::detail(&services, id).await?;
            Ok((StatusCode::OK, v))
        }
        .await,
    )
}

/// What a request sets a name or an address to: `Some(None)` takes it away, which an empty text
/// does as well, and `None` leaves it as it is.
#[expect(clippy::option_option)]
fn text_or_none<'a>(
    fields: &'a serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<Option<&'a str>>> {
    match fields.get(key) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::String(text)) => Ok(Some(Some(text.as_str()).filter(|text| !text.is_empty()))),
        Some(_) => Err(Error::invalid_param(format!(
            "Supply {key} as text or null."
        ))),
    }
}

/// `PUT /_synapse/admin/v2/users/{user_id}`: create or update.
pub async fn put_user(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            let admin = require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            let fields = body
                .as_object()
                .ok_or_else(|| Error::bad_json("Expected account settings."))?;
            for key in [
                "admin",
                "locked",
                "suspended",
                "deactivated",
                "logout_devices",
            ] {
                if fields.get(key).is_some_and(|v| !v.is_boolean()) {
                    return Err(Error::invalid_param(format!("Supply {key} as a boolean.")));
                }
            }
            if id == admin.user_id && body.get("admin").and_then(Value::as_bool) == Some(false) {
                return Err(Error::forbidden(
                    "Ask another administrator to revoke your server role.",
                ));
            }
            // Not on one's own account, either way (as the spec's endpoints).
            for key in ["locked", "suspended"] {
                if id == admin.user_id && body.get(key).is_some_and(Value::is_boolean) {
                    return Err(Error::forbidden(format!(
                        "You may not change `{key}` on your own account."
                    )));
                }
            }
            let kind = match fields.get("user_type") {
                None | Some(Value::Null) => None,
                Some(Value::String(value)) => Some(super::admin_accounts::parse_kind(value)?),
                _ => {
                    return Err(Error::invalid_param(
                        "Account type must be bot, support or null.",
                    ));
                }
            };
            let flag = |key: &str| fields.get(key).and_then(Value::as_bool);
            let name = text_or_none(fields, "displayname")?;
            let picture = text_or_none(fields, "avatar_url")?;
            // All that can be refused is, before anything is made or changed.
            let _guard = services.txn_turn(&id, None, "admin-account-settings").await;
            let existing = services.store.get_user(&id).await?;
            let created = existing.is_none();
            if services.mas.is_some() && (created || fields.contains_key("password")) {
                return Err(Error::forbidden(
                    "Manage these account credentials in the delegated authentication service.",
                ));
            }
            if fields.contains_key("password")
                && existing.as_ref().is_some_and(|account| account.is_deactivated)
                && body.get("deactivated").and_then(Value::as_bool) != Some(false)
            {
                return Err(Error::invalid_param(
                    "This account is deactivated. Set `deactivated` to false to give it a password.",
                ));
            }
            let is_admin = existing.as_ref().is_some_and(|account| account.is_admin);
            let gets_admin = flag("admin") == Some(true) && !is_admin;
            let deactivated = flag("deactivated")
                .unwrap_or_else(|| existing.as_ref().is_some_and(|account| account.is_deactivated));
            if gets_admin && deactivated {
                return Err(Error::invalid_param(
                    "A deactivated account cannot become an administrator. Set `deactivated` to false to give it back.",
                ));
            }
            if let Some(value) = fields.get("password") {
                let password = value
                    .as_str()
                    .ok_or_else(|| Error::invalid_param("Supply password as text."))?;
                services.validate_new_password(password)?;
                services.refuse_servers_own(&id).await?;
            }
            if ["admin", "locked", "suspended", "deactivated"]
                .iter()
                .any(|key| flag(key) == Some(true))
            {
                services.keep_servers_own(&id).await?;
            }
            services.check_new_profile(&id, name, picture).await?;
            let removals =
                super::admin_accounts::IdentityRemovals::check(&services, &id, &body).await?;
            removals.apply(&services, &id).await?;
            let user_id = match existing {
                Some(u) => u.user_id,
                None => {
                    let password = body.get("password").and_then(Value::as_str);
                    services
                        .register_typed(
                            Registration {
                                localpart: Some(id.localpart().to_owned()),
                                password: password.map(str::to_owned),
                                display_name: name.flatten().map(str::to_owned),
                                is_guest: false,
                                upgrades_guest: false,
                                is_admin: gets_admin,
                                appservice_id: None,
                            },
                            kind,
                        )
                        .await?
                        .user_id
                }
            };
            if !created {
                if fields.contains_key("user_type") {
                    services.store.set_user_type(&user_id, kind).await?;
                }
                if let Some(pw) = body.get("password").and_then(Value::as_str) {
                    let logout = body
                        .get("logout_devices")
                        .and_then(Value::as_bool)
                        .unwrap_or(true);
                    services
                        .change_password(&user_id, pw, logout, None, None)
                        .await?;
                }
            }
            match flag("deactivated") {
                Some(true) => services.services.deactivate(&user_id, false).await?,
                Some(false) if !created => {
                    services.reactivate(&user_id).await?;
                }
                _ => {}
            }
            // After it was given back: a deactivated account does not get the role.
            if let Some(admin) = flag("admin")
                && !created
                && admin != is_admin
            {
                services.set_admin(&user_id, admin).await?;
            }
            // Locking (v1.12) and suspension (v1.13), as the spec's admin endpoints set them;
            // here another admin can be reached too.
            if let Some(locked) = flag("locked") {
                services.set_locked(&user_id, locked).await?;
            }
            if let Some(suspended) = flag("suspended") {
                services.set_suspended(&user_id, suspended).await?;
            }
            // A new account was made with its name.
            let name = name.filter(|name| !created || name.is_none());
            if name.is_some() || picture.is_some() {
                services
                    .set_name_and_picture(&user_id, name, picture)
                    .await?;
            }
            let account = super::admin_accounts::detail(&services, user_id).await?;
            Ok((
                if created {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                },
                account,
            ))
        }
        .await,
    )
}

/// `POST /_synapse/admin/v1/deactivate/{user_id}`
pub async fn deactivate(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            if services.store.get_user(&id).await?.is_none() {
                return Err(Error::not_found(
                    "This homeserver has no record of that account.",
                ));
            }
            let erase = body.get("erase").and_then(Value::as_bool).unwrap_or(false);
            services.services.deactivate(&id, erase).await?;
            Ok((
                StatusCode::OK,
                json!({ "id_server_unbind_result": "success" }),
            ))
        }
        .await,
    )
}

/// `POST /_synapse/admin/v1/reset_password/{user_id}`
pub async fn reset_password(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            if services.mas.is_some() {
                return Err(Error::forbidden(
                    "Change this password in the delegated authentication service.",
                ));
            }
            let id = parse_user(&services, &user_id)?;
            let pw = body
                .get("new_password")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad_json("Missing `new_password`."))?;
            let logout = body
                .get("logout_devices")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            services.active_account(&id).await?;
            services
                .change_password(&id, pw, logout, None, None)
                .await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

/// `GET /_synapse/admin/v1/users/{user_id}/admin`
pub async fn get_admin(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            let u = services.store.get_user(&id).await?.ok_or_else(|| {
                Error::not_found("This homeserver has no record of that account.")
            })?;
            Ok((StatusCode::OK, json!({ "admin": u.is_admin })))
        }
        .await,
    )
}

/// `PUT /_synapse/admin/v1/users/{user_id}/admin`
pub async fn set_admin(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            let admin = require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            let flag = body
                .get("admin")
                .and_then(Value::as_bool)
                .ok_or_else(|| Error::bad_json("Missing `admin`."))?;
            if id == admin.user_id && !flag {
                return Err(Error::forbidden(
                    "Ask another administrator to revoke your server role.",
                ));
            }
            if !flag && services.store.get_user(&id).await?.is_none() {
                return Err(Error::not_found(
                    "This homeserver has no record of that account.",
                ));
            }
            services.set_admin(&id, flag).await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

/// `GET /_synapse/admin/v1/users/{user_id}/joined_rooms`
pub async fn joined_rooms(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_user(&services, &user_id)?;
            let rooms = services.store.rooms_for_user(&id, "join").await?;
            Ok((
                StatusCode::OK,
                json!({ "joined_rooms": rooms, "total": rooms.len() }),
            ))
        }
        .await,
    )
}

async fn room_json(services: &AppState, room: &asaroton_store::RoomInfo) -> Result<Value> {
    let room_id = &room.room_id;
    let keys = [
        "m.room.name",
        "m.room.topic",
        "m.room.avatar",
        "m.room.canonical_alias",
        "m.room.encryption",
        "m.room.create",
        "m.room.join_rules",
        "m.room.guest_access",
        "m.room.history_visibility",
        "m.room.tombstone",
    ]
    .map(|ty| (StateEventType::from(ty), String::new()));
    let (pdus, counts, aliases) = tokio::try_join!(
        services.store.current_state_pdus_for(room_id, &keys),
        services
            .store
            .admin_room_counts(room_id, services.server_name().as_str()),
        services.store.aliases_for_room(room_id),
    )?;
    let mut state = BTreeMap::new();
    for row in pdus {
        let data: Value = serde_json::from_str(row.pdu.content().get())
            .map_err(|_| Error::internal("Room metadata contains unreadable state."))?;
        state.insert(row.pdu.event_type().to_string(), data);
    }
    let content = |ty: &str, key: &str| {
        state
            .get(ty)
            .and_then(|v| v.get(key))
            .cloned()
            .unwrap_or(Value::Null)
    };
    Ok(json!({
        "room_id": room_id,
        "name": content("m.room.name", "name"),
        "topic": content("m.room.topic", "topic"),
        "avatar": content("m.room.avatar", "url"),
        "canonical_alias": content("m.room.canonical_alias", "alias"),
        "joined_members": counts.joined,
        "joined_local_members": counts.local,
        "joined_local_devices": counts.devices,
        "forgotten": counts.forgotten,
        "tombstoned": state.contains_key("m.room.tombstone"),
        "replacement_room": content("m.room.tombstone", "replacement_room"),
        "version": room.room_version,
        "creator": room.creator,
        "encryption": content("m.room.encryption", "algorithm"),
        "federatable": content("m.room.create", "m.federate").as_bool().unwrap_or(true),
        "public": room.is_public,
        "join_rules": content("m.room.join_rules", "join_rule"),
        "guest_access": content("m.room.guest_access", "guest_access"),
        "history_visibility": content("m.room.history_visibility", "history_visibility"),
        "state_events": counts.state_events,
        "room_type": content("m.room.create", "type"),
        "aliases": aliases.iter().map(|a| a.alias.to_string()).collect::<Vec<_>>(),
    }))
}

/// `GET /_synapse/admin/v1/rooms`
pub async fn list_rooms(
    State(services): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<BTreeMap<String, String>>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let number = |key: &str, fallback: i64| -> Result<i64> {
                q.get(key)
                    .map(|v| {
                        v.parse::<i64>().ok().filter(|n| *n >= 0).ok_or_else(|| {
                            Error::invalid_param(format!("Supply a nonnegative integer for {key}."))
                        })
                    })
                    .transpose()
                    .map(|n| n.unwrap_or(fallback))
            };
            let flag = |key: &str| -> Result<Option<bool>> {
                q.get(key)
                    .map(|v| {
                        v.parse::<bool>().map_err(|_| {
                            Error::invalid_param(format!("Supply true or false for {key}."))
                        })
                    })
                    .transpose()
            };
            let limit = number("limit", 100)?.clamp(1, 1000);
            let from = number("from", 0)?;
            let order = match q.get("order_by").map_or("name", String::as_str) {
                "alphabetical" | "name" => RoomOrder::Name,
                "canonical_alias" => RoomOrder::Alias,
                "size" | "joined_members" => RoomOrder::Members,
                "joined_local_members" => RoomOrder::LocalMembers,
                "version" => RoomOrder::Version,
                "creator" => RoomOrder::Creator,
                "encryption" => RoomOrder::Encryption,
                "federatable" => RoomOrder::Federatable,
                "public" => RoomOrder::Public,
                "join_rules" => RoomOrder::Join,
                "guest_access" => RoomOrder::Guest,
                "history_visibility" => RoomOrder::History,
                "state_events" => RoomOrder::State,
                _ => return Err(Error::invalid_param("Select a supported room sort column.")),
            };
            let reverse = match q.get("dir").map_or("f", String::as_str) {
                "f" => false,
                "b" => true,
                _ => return Err(Error::invalid_param("Choose f or b for room ordering.")),
            };
            let (rooms, total) = services
                .store
                .admin_rooms(
                    services.server_name().as_str(),
                    &asaroton_store::AdminRoomQuery {
                        term: q.get("search_term").cloned(),
                        public: flag("public_rooms")?,
                        empty: flag("empty_rooms")?,
                        order,
                        reverse,
                        limit,
                        offset: from,
                    },
                )
                .await?;
            let mut out = Vec::with_capacity(rooms.len());
            for r in &rooms {
                out.push(room_json(&services, r).await?);
            }
            let mut body = json!({ "rooms": out, "offset": from, "total_rooms": total });
            let next = from.saturating_add(i64::try_from(rooms.len()).unwrap_or(0));
            if next < total {
                body["next_batch"] = json!(next);
            }
            if from > 0 {
                body["prev_batch"] = json!((from - limit).max(0));
            }
            Ok((StatusCode::OK, body))
        }
        .await,
    )
}

pub(super) async fn room_info(
    services: &AppState,
    room_id: &RoomId,
) -> Result<asaroton_store::RoomInfo> {
    services
        .store
        .get_room(room_id)
        .await?
        .ok_or_else(|| Error::not_found("This homeserver has no record of that room."))
}

/// `GET /_synapse/admin/v1/rooms/{room_id}`
pub async fn get_room(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(room_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_room(&room_id)?;
            let room = room_info(&services, &id).await?;
            Ok((StatusCode::OK, room_json(&services, &room).await?))
        }
        .await,
    )
}

/// `GET /_synapse/admin/v1/rooms/{room_id}/members`
pub async fn room_members(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(room_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_room(&room_id)?;
            room_info(&services, &id).await?;
            let members: Vec<OwnedUserId> = services
                .store
                .members(&id, Some("join"))
                .await?
                .into_iter()
                .map(|m| m.user_id)
                .collect();
            Ok((
                StatusCode::OK,
                json!({ "members": members, "total": members.len() }),
            ))
        }
        .await,
    )
}

/// `GET /_synapse/admin/v1/rooms/{room_id}/state`
pub async fn room_state(
    State(services): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<BTreeMap<String, String>>,
    Path(room_id): Path<String>,
) -> axum::response::Response {
    respond(
        async {
            require_admin(&services, &headers).await?;
            let id = parse_room(&room_id)?;
            room_info(&services, &id).await?;
            let state: Vec<Value> = services
                .store
                .current_state_pdus(&id)
                .await?
                .iter()
                .filter(|ev| {
                    query
                        .get("type")
                        .is_none_or(|ty| ev.pdu.event_type().to_string() == *ty)
                })
                .map(super::rooms::client_event)
                .collect();
            Ok((StatusCode::OK, json!({ "state": state })))
        }
        .await,
    )
}

/// Grant room power on behalf of a joined local member allowed to grant it.
pub async fn make_room_admin(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(room): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            let admin = require_admin(&services, &headers).await?;
            let options = body
                .as_object()
                .ok_or_else(|| Error::bad_json("Expected a JSON object."))?;
            let target: &ruma::UserId = match options.get("user_id") {
                None => &admin.user_id,
                Some(value) => value
                    .as_str()
                    .and_then(|id| <&ruma::UserId>::try_from(id).ok())
                    .ok_or_else(|| Error::invalid_param("Invalid user ID."))?,
            };
            let room_id = match OwnedRoomId::try_from(room.as_str()) {
                Ok(id) => id,
                Err(_) => {
                    let alias = <&ruma::RoomAliasId>::try_from(room.as_str())
                        .map_err(|_| Error::invalid_param("Invalid room ID or alias."))?;
                    super::rooms::lookup_alias(&services, alias).await?.room_id
                }
            };
            services
                .make_room_admin(&admin.user_id, &room_id, target)
                .await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

/// `POST /_synapse/admin/v1/join/{room_id_or_alias}`: make a local user join a room.
pub async fn force_join(
    State(services): State<AppState>,
    headers: HeaderMap,
    Path(room): Path<String>,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            let admin = require_admin(&services, &headers).await?;
            let user = body
                .get("user_id")
                .and_then(Value::as_str)
                .map(|u| parse_user(&services, u))
                .transpose()?
                .ok_or_else(|| Error::bad_json("Missing `user_id`."))?;
            services.active_account(&user).await?;
            let room_id = match OwnedRoomId::try_from(room.as_str()) {
                Ok(id) => id,
                Err(_) => {
                    let alias = ruma::OwnedRoomAliasId::try_from(room.as_str())
                        .map_err(|_| Error::invalid_param("Invalid room ID or alias."))?;
                    services
                        .local_alias(&alias)
                        .await?
                        .map(|a| a.room_id)
                        .ok_or_else(|| Error::not_found("Alias not found"))?
                }
            };
            services
                .invite_for_join(&room_id, &admin.user_id, &user)
                .await?;
            let sender = Sender {
                user_id: user,
                device_id: None,
                is_guest: false,
                appservice_id: None,
                token: String::new(),
                admin_access: asaroton_auth::AdminAccess::None,
                locked: false,
                suspended: false,
                shadow_banned: false,
            };
            super::rooms::join_room(&services, &sender, &room_id, &[], None, None).await?;
            Ok((StatusCode::OK, json!({ "room_id": room_id })))
        }
        .await,
    )
}

/// `POST /_asaroton/admin/v1/remote_leave`: make a local account leave a room in which other
/// servers still list it as a member (or as invited) while this server has no record of
/// that membership. That is the state rooms are in that were left out when the server's data
/// was migrated: their events keep arriving and the accounts stay visible as members. The
/// leave is made through a server that is in the room (`make_leave`, `send_leave`).
///
/// Body: `{"room_id": ..., "user_id": ..., "via": [server, ...]}`. The caller is a server
/// admin (access token), or a tool on the server's host that proves it holds the registration
/// shared secret: `nonce` from `GET /_synapse/admin/v1/register` and `mac`, the HMAC-SHA1 over
/// nonce, `remote_leave`, room ID and user ID, joined by NUL bytes.
pub async fn remote_leave(
    State(services): State<AppState>,
    headers: HeaderMap,
    JsonBody(body): JsonBody,
) -> axum::response::Response {
    respond(
        async {
            let text = |key: &str| body.get(key).and_then(Value::as_str);
            let (Some(room), Some(user)) = (text("room_id"), text("user_id")) else {
                return Err(Error::bad_json("`room_id` and `user_id` are required."));
            };
            match (text("nonce"), text("mac")) {
                (Some(nonce), Some(mac)) => {
                    if !super::synapse_admin::operator_mac_is_valid(
                        &services,
                        nonce,
                        &["remote_leave", room, user],
                        mac,
                    ) {
                        return Err(Error::forbidden("The request signature could not be verified."));
                    }
                }
                _ => {
                    require_admin(&services, &headers).await?;
                }
            }
            let room_id = parse_room(room)?;
            let user_id = parse_user(&services, user)?;
            let via: Vec<ruma::OwnedServerName> = body
                .get("via")
                .and_then(Value::as_array)
                .map(|servers| {
                    servers
                        .iter()
                        .filter_map(Value::as_str)
                        .filter_map(|s| ruma::OwnedServerName::try_from(s).ok())
                        .collect()
                })
                .unwrap_or_default();
            if via.is_empty() {
                return Err(Error::bad_json(
                    "`via` must name at least one server that is in the room.",
                ));
            }
            // A membership this server knows about is ended the ordinary way, which also
            // updates what the account's clients see.
            let known = services.store.get_membership(&room_id, &user_id).await?;
            if known.is_some_and(|m| {
                use ruma::events::room::member::MembershipState as M;
                matches!(m.membership, M::Join | M::Invite | M::Knock)
            }) {
                return Err(Error::invalid_param(
                    "This server has a record of that membership; use the ordinary leave.",
                ));
            }
            services
                .federation()
                .remote_leave(&user_id, &room_id, &via, None)
                .await
                .map_err(|e| {
                    Error::matrix(
                        ruma::api::error::ErrorKind::Unknown,
                        StatusCode::BAD_GATEWAY,
                        format!("No server completed the leave: {e}"),
                    )
                })?;
            tracing::info!(%room_id, %user_id, "an account left a room this server had no record of, at the operator's request");
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}
