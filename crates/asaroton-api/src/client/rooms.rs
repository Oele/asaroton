//! Room creation, membership, state and timeline endpoints.

use std::sync::Arc;

use asaroton_service::appservice::Appservice;
use asaroton_service::directory::Wanted;
use asaroton_service::report_alerts::Reported;
use asaroton_service::{
    federation_hooks::{RemoteJoin, RemotePublicRooms},
    rooms::{create::CreateRoomRequest, membership::OtherMembership, timeline::StreamToken},
};
use asaroton_store::{Direction, StoredEvent};
use ruma::{
    OwnedRoomId, UInt,
    api::client::{
        alias,
        membership::{
            self, ban_user, forget_room, get_member_events, invite_user, join_room_by_id,
            join_room_by_id_or_alias, joined_members, joined_rooms, kick_user, leave_room,
            unban_user,
        },
        message::{get_message_events, send_message_event},
        redact::redact_event,
        room::{self, create_room, get_room_event},
        state::{get_state_event_for_key, get_state_events, send_state_event},
    },
    api::client::{relations, search, threads},
    directory::RoomNetwork,
    events::room::member::MembershipState,
    room::RoomType,
    serde::Raw,
};
use serde_json::{Value, json};

use crate::{AppState, Error, Result, Ruma};

/// Render a stored event in client format with `unsigned.age` (and, for an unexpired sticky
/// event, the time it stays sticky).
pub fn client_event(ev: &StoredEvent) -> Value {
    asaroton_service::rooms::relations::client_json(ev, asaroton_store::now_ts())
}

pub fn raw<T>(v: &Value) -> Result<Raw<T>> {
    Ok(Raw::from_json(
        serde_json::value::to_raw_value(v).map_err(|e| Error::internal(e.to_string()))?,
    ))
}

fn json_from_raw<T>(r: &Raw<T>) -> Result<Value> {
    serde_json::from_str(r.json().get()).map_err(|e| Error::bad_json(e.to_string()))
}

fn parse_room_version(v: Option<&ruma::RoomVersionId>) -> Result<Option<ruma::RoomVersionId>> {
    match v {
        None => Ok(None),
        Some(v) if asaroton_core::room_version::is_supported(v) => Ok(Some(v.clone())),
        Some(_) => Err(Error::matrix(
            ruma::api::error::ErrorKind::UnsupportedRoomVersion,
            http::StatusCode::BAD_REQUEST,
            "Unsupported room version.",
        )),
    }
}

/// The application service that makes a request, for itself or for one of its users.
pub(super) fn acting_appservice(
    services: &AppState,
    sender: &asaroton_auth::Sender,
) -> Option<Arc<Appservice>> {
    services.appservices.by_id(sender.appservice_id.as_deref()?)
}

pub async fn create(
    services: AppState,
    req: Ruma<create_room::v3::Request>,
) -> Result<create_room::v3::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    // Not among the endpoints that the specification gives to guests. In most new rooms they
    // could not stay either, as those do not let guests in.
    if sender.is_guest {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::GuestAccessForbidden,
            http::StatusCode::FORBIDDEN,
            "Guests cannot make rooms.",
        ));
    }
    // No room at all, rather than one in which somebody is missing without a word.
    if !b.invite_3pid.is_empty() {
        return Err(third_party_invite_refused());
    }
    let creation_content = b.creation_content.as_ref().map(json_from_raw).transpose()?;
    let pl_override = b
        .power_level_content_override
        .as_ref()
        .map(json_from_raw)
        .transpose()?;
    let initial_state = asaroton_service::rooms::create::initial_state_from_raw(&b.initial_state)?;
    if let Some(name) = &b.room_alias_name {
        services.appservices.check_new_alias(
            &format!("#{name}:{}", services.server_name()),
            acting_appservice(&services, sender).as_deref(),
        )?;
    }
    let request = CreateRoomRequest {
        creator: sender.user_id.clone(),
        room_version: parse_room_version(b.room_version.as_ref())?,
        visibility: Some(b.visibility.clone()),
        preset: b.preset.clone(),
        name: b.name.clone(),
        topic: b.topic.clone(),
        room_alias_name: b.room_alias_name.clone(),
        invite: b.invite.clone(),
        is_direct: b.is_direct,
        creation_content,
        power_level_content_override: pl_override,
        initial_state,
        room_id: None,
    };
    // A room is written as a row of events, and one without, say, its encryption event must
    // not be left behind. Like every request that writes, this one goes on to the end when
    // the client hangs up halfway (`router::see_writes_through`).
    let room_id = services.create_room(request).await?;
    Ok(create_room::v3::Response::new(room_id))
}

pub async fn join_by_id(
    services: AppState,
    req: Ruma<join_room_by_id::v3::Request>,
) -> Result<join_room_by_id::v3::Response> {
    let sender = req.sender()?;
    join_room(
        &services,
        sender,
        &req.body.room_id,
        &[],
        req.body.reason.as_deref(),
        extra_join_content(req.json()?.as_ref()),
    )
    .await?;
    Ok(join_room_by_id::v3::Response::new(req.body.room_id.clone()))
}

/// Join locally when we are already in the room, otherwise through federation.
/// Client-supplied extra membership content on `/join` (everything but the known fields).
fn extra_join_content(json: Option<&Value>) -> Option<serde_json::Map<String, Value>> {
    let obj = json?.as_object()?;
    let extra: serde_json::Map<String, Value> = obj
        .iter()
        .filter(|(k, _)| !matches!(k.as_str(), "reason" | "third_party_signed"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    (!extra.is_empty()).then_some(extra)
}

/// Join `sender` to a room, here or through one of the servers in `via`.
///
/// While another join of the same room through other servers is going on (which can take
/// minutes for a large room, and goes on when its client reloads the page), this waits for it
/// and then looks again: the user may be in the room by then, or can join it here.
pub(crate) async fn join_room(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    room_id: &ruma::RoomId,
    via: &[ruma::OwnedServerName],
    reason: Option<&str>,
    extra: Option<serde_json::Map<String, Value>>,
) -> Result<()> {
    while try_to_join(services, sender, room_id, via, reason, extra.as_ref()).await?
        == RemoteJoin::AnotherEnded
    {}
    Ok(())
}

async fn try_to_join(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    room_id: &ruma::RoomId,
    via: &[ruma::OwnedServerName],
    reason: Option<&str>,
    extra: Option<&serde_json::Map<String, Value>>,
) -> Result<RemoteJoin> {
    let local = services.store.room_exists(room_id).await?
        && services
            .store
            .members(room_id, Some("join"))
            .await?
            .iter()
            .any(|m| services.is_local(&m.user_id));
    let mut via: Vec<ruma::OwnedServerName> = via.to_vec();
    if local {
        match services
            .join_local_room_with(room_id, &sender.user_id, reason, extra)
            .await
        {
            Ok(_) => return Ok(RemoteJoin::Joined),
            // A restricted room no local member can vouch for: another server in the room
            // may be able to.
            Err(asaroton_service::Error::Matrix {
                kind: ruma::api::error::ErrorKind::UnableToGrantJoin,
                ..
            }) => {
                for s in services.remote_servers_in_room(room_id).await? {
                    if !via.contains(&s) {
                        via.push(s);
                    }
                }
                if via.is_empty() {
                    return Err(Error::Service(asaroton_service::Error::matrix(
                        ruma::api::error::ErrorKind::UnableToGrantJoin,
                        http::StatusCode::FORBIDDEN,
                        "No server can authorise this join.",
                    )));
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    // An invited user can join through the inviter's server even without `via`.
    if let Some(m) = services
        .store
        .get_membership(room_id, &sender.user_id)
        .await?
        && m.membership == ruma::events::room::member::MembershipState::Invite
        && !via.iter().any(|s| *s == m.sender.server_name())
    {
        via.push(m.sender.server_name().to_owned());
    }
    // Room IDs of older versions name a server to try when no `via` was given.
    if via.is_empty()
        && let Some(server) = room_id.server_name()
    {
        via.push(server.to_owned());
    }
    Ok(services
        .federation()
        .remote_join(&sender.user_id, room_id, &via, reason)
        .await?)
}

/// The room that a request names by its ID or an alias. The servers that an alias of another
/// server comes with are added to `via`.
async fn named_room(
    services: &AppState,
    room: &ruma::RoomOrAliasId,
    via: &mut Vec<ruma::OwnedServerName>,
) -> Result<OwnedRoomId> {
    if let Ok(id) = <&ruma::RoomId>::try_from(room.as_str()) {
        return Ok(id.to_owned());
    }
    let alias = <&ruma::RoomAliasId>::try_from(room.as_str())
        .map_err(|_| Error::invalid_param("Invalid room ID or alias."))?;
    if alias.server_name() == services.server_name() {
        return Ok(services
            .local_alias(alias)
            .await?
            .ok_or_else(|| Error::not_found("Room alias not found."))?
            .room_id);
    }
    let (room_id, servers) = services.federation().resolve_alias(alias).await?;
    for s in servers {
        if !via.contains(&s) {
            via.push(s);
        }
    }
    Ok(room_id)
}

pub async fn join_by_id_or_alias(
    services: AppState,
    req: Ruma<join_room_by_id_or_alias::v3::Request>,
) -> Result<join_room_by_id_or_alias::v3::Response> {
    let sender = req.sender()?;
    let mut via = req.body.via.clone();
    let room_id = named_room(&services, &req.body.room_id_or_alias, &mut via).await?;
    join_room(
        &services,
        sender,
        &room_id,
        &via,
        req.body.reason.as_deref(),
        extra_join_content(req.json()?.as_ref()),
    )
    .await?;
    Ok(join_room_by_id_or_alias::v3::Response::new(room_id))
}

pub async fn knock(
    services: AppState,
    req: Ruma<ruma::api::client::knock::knock_room::v3::Request>,
) -> Result<ruma::api::client::knock::knock_room::v3::Response> {
    let sender = req.sender()?;
    let mut via = req.body.via.clone();
    let room_id = named_room(&services, &req.body.room_id_or_alias, &mut via).await?;
    let local = services.store.room_exists(&room_id).await?
        && services
            .store
            .members(&room_id, Some("join"))
            .await?
            .iter()
            .any(|m| services.is_local(&m.user_id));
    if local {
        services
            .knock_room(&room_id, &sender.user_id, req.body.reason.as_deref())
            .await?;
    } else {
        if via.is_empty()
            && let Some(server) = room_id.server_name()
        {
            via.push(server.to_owned());
        }
        services
            .federation()
            .remote_knock(&sender.user_id, &room_id, &via, req.body.reason.as_deref())
            .await?;
    }
    Ok(ruma::api::client::knock::knock_room::v3::Response::new(
        room_id,
    ))
}

pub async fn leave(
    services: AppState,
    req: Ruma<leave_room::v3::Request>,
) -> Result<leave_room::v3::Response> {
    let sender = req.sender()?;
    if services
        .store
        .get_membership(&req.body.room_id, &sender.user_id)
        .await?
        .is_some_and(|m| m.membership == ruma::events::room::member::MembershipState::Invite)
        && services
            .is_server_notice_room(&sender.user_id, &req.body.room_id)
            .await?
    {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::CannotLeaveServerNoticeRoom,
            http::StatusCode::FORBIDDEN,
            "Your account cannot decline this invitation.",
        ));
    }
    let in_room = services
        .store
        .members(&req.body.room_id, Some("join"))
        .await?
        .iter()
        .any(|m| services.is_local(&m.user_id));
    if !in_room
        && let Some(m) = services
            .store
            .get_membership(&req.body.room_id, &sender.user_id)
            .await?
        && m.membership == ruma::events::room::member::MembershipState::Invite
        && !services.is_local(&m.sender)
    {
        // Rejecting a remote invite: no local members to build on, go through the inviter.
        services
            .federation()
            .remote_leave(
                &sender.user_id,
                &req.body.room_id,
                &[m.sender.server_name().to_owned()],
            )
            .await?;
        return Ok(leave_room::v3::Response::new());
    }
    services
        .leave_room(
            &req.body.room_id,
            &sender.user_id,
            req.body.reason.as_deref(),
        )
        .await?;
    Ok(leave_room::v3::Response::new())
}

pub async fn forget(
    services: AppState,
    req: Ruma<forget_room::v3::Request>,
) -> Result<forget_room::v3::Response> {
    services
        .forget_room(&req.body.room_id, &req.sender()?.user_id)
        .await?;
    Ok(forget_room::v3::Response::new())
}

pub async fn invite(
    services: AppState,
    req: Ruma<invite_user::v3::Request>,
) -> Result<invite_user::v3::Response> {
    let sender = req.sender()?;
    match &req.body.recipient {
        invite_user::v3::InvitationRecipient::UserId(r) => {
            match services
                .invite_user(
                    &req.body.room_id,
                    &sender.user_id,
                    &r.user_id,
                    r.reason.as_deref(),
                    false,
                )
                .await
            {
                // The invitee's filter drops the invite silently (MSC4155).
                Ok(_) | Err(asaroton_service::Error::InviteIgnored) => {}
                Err(e) => return Err(e.into()),
            }
        }
        _ => return Err(third_party_invite_refused()),
    }
    Ok(invite_user::v3::Response::new())
}

/// Inviting by e-mail address or phone number takes an identity server, which Asaroton does
/// not talk to.
fn third_party_invite_refused() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::ThreepidDenied,
        http::StatusCode::FORBIDDEN,
        "Third-party invites are not supported.",
    )
}

pub async fn kick(
    services: AppState,
    req: Ruma<kick_user::v3::Request>,
) -> Result<kick_user::v3::Response> {
    let sender = req.sender()?;
    services
        .set_membership_of_other(
            &req.body.room_id,
            &sender.user_id,
            &req.body.user_id,
            OtherMembership::Kick,
            req.body.reason.as_deref(),
        )
        .await?;
    Ok(kick_user::v3::Response::new())
}

pub async fn ban(
    services: AppState,
    req: Ruma<ban_user::v3::Request>,
) -> Result<ban_user::v3::Response> {
    let sender = req.sender()?;
    services
        .set_membership_of_other(
            &req.body.room_id,
            &sender.user_id,
            &req.body.user_id,
            OtherMembership::Ban,
            req.body.reason.as_deref(),
        )
        .await?;
    Ok(ban_user::v3::Response::new())
}

pub async fn unban(
    services: AppState,
    req: Ruma<unban_user::v3::Request>,
) -> Result<unban_user::v3::Response> {
    let sender = req.sender()?;
    services
        .set_membership_of_other(
            &req.body.room_id,
            &sender.user_id,
            &req.body.user_id,
            OtherMembership::Unban,
            req.body.reason.as_deref(),
        )
        .await?;
    Ok(unban_user::v3::Response::new())
}

pub async fn joined(
    services: AppState,
    req: Ruma<joined_rooms::v3::Request>,
) -> Result<joined_rooms::v3::Response> {
    Ok(joined_rooms::v3::Response::new(
        services.joined_rooms(&req.sender()?.user_id).await?,
    ))
}

pub async fn members(
    services: AppState,
    req: Ruma<get_member_events::v3::Request>,
) -> Result<get_member_events::v3::Response> {
    let sender = req.sender()?;
    let state = match req.body.at.as_deref() {
        Some(at) => {
            let token =
                StreamToken::parse(at).ok_or_else(|| Error::invalid_param("Invalid at token."))?;
            services
                .room_state_at(&req.body.room_id, &sender.user_id, token)
                .await?
        }
        None => {
            services
                .room_state(&req.body.room_id, &sender.user_id)
                .await?
        }
    };
    // With `at`, or for a member who left, these can be superseded member events: an erased
    // account's go out as their redacted copies (no display name, no avatar).
    let state = match services.state_copies_for(&sender.user_id, &state).await? {
        Some(copies) => copies,
        None => state,
    };
    let want = req.body.membership.clone();
    let not = req.body.not_membership.clone();
    let mut chunk = Vec::new();
    for ev in state
        .iter()
        .filter(|e| e.pdu.event_type() == &ruma::events::TimelineEventType::RoomMember)
    {
        let m: Option<MembershipState> = serde_json::from_str::<Value>(ev.pdu.content().get())
            .ok()
            .and_then(|v| {
                v.get("membership")
                    .and_then(|m| m.as_str())
                    .map(|m| m.to_owned().into())
            });
        if let Some(w) = &want
            && m.as_ref() != Some(w)
        {
            continue;
        }
        if let Some(n) = &not
            && m.as_ref() == Some(n)
        {
            continue;
        }
        chunk.push(raw(&client_event(ev))?);
    }
    Ok(get_member_events::v3::Response::new(chunk))
}

pub async fn joined_members(
    services: AppState,
    req: Ruma<joined_members::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let sender = req.sender()?;
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await?;
    // Hand-built so `display_name` and `avatar_url` are always present (null when unset),
    // which is what clients and the conformance tests expect.
    let mut joined = serde_json::Map::new();
    for m in services
        .store
        .members(&req.body.room_id, Some("join"))
        .await?
    {
        joined.insert(
            m.user_id.to_string(),
            serde_json::json!({ "display_name": m.display_name, "avatar_url": m.avatar_url }),
        );
    }
    let mut resp = axum::Json(serde_json::json!({ "joined": joined })).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

pub async fn send_message(
    services: AppState,
    req: Ruma<send_message_event::v3::Request>,
    sticky: Option<asaroton_core::sticky::Sticky>,
) -> Result<send_message_event::v3::Response> {
    let sender = req.sender()?;
    let content = json_from_raw(&req.body.body)?;
    if !content.is_object() {
        return Err(Error::bad_json("Event content must be an object."));
    }
    // Timestamp massaging is for appservices only; others' `ts` is ignored.
    let ts = req
        .body
        .timestamp
        .filter(|_| sender.appservice_id.is_some());
    let event_id = services
        .send_message(
            &req.body.room_id,
            &sender.user_id,
            sender.device_id.as_deref(),
            req.body.txn_id.as_str(),
            &req.body.event_type.to_string(),
            content,
            ts,
            sticky,
        )
        .await?;
    Ok(send_message_event::v3::Response::new(event_id))
}

pub async fn send_state(
    services: AppState,
    req: Ruma<send_state_event::v3::Request>,
) -> Result<send_state_event::v3::Response> {
    let sender = req.sender()?;
    let content = json_from_raw(&req.body.body)?;
    if !content.is_object() {
        return Err(Error::bad_json("Event content must be an object."));
    }
    // Setting one's own membership in a room this server is not in is a join (or leave)
    // over federation, like /join would do.
    if req.body.event_type == ruma::events::StateEventType::RoomMember
        && req.body.state_key == sender.user_id.as_str()
    {
        let membership = content
            .get("membership")
            .and_then(Value::as_str)
            .unwrap_or("");
        let local = services.store.room_exists(&req.body.room_id).await?
            && services
                .store
                .members(&req.body.room_id, Some("join"))
                .await?
                .iter()
                .any(|m| services.is_local(&m.user_id));
        if !local && membership == "join" {
            let extra: serde_json::Map<String, Value> = content
                .as_object()
                .map(|o| {
                    o.iter()
                        .filter(|(k, _)| k.as_str() != "membership")
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                })
                .unwrap_or_default();
            let reason = content
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned);
            join_room(
                &services,
                sender,
                &req.body.room_id,
                &[],
                reason.as_deref(),
                (!extra.is_empty()).then_some(extra),
            )
            .await?;
            let event_id = services
                .store
                .get_membership(&req.body.room_id, &sender.user_id)
                .await?
                .map(|m| m.event_id)
                .ok_or_else(|| Error::internal("join did not record a membership"))?;
            return Ok(send_state_event::v3::Response::new(event_id));
        }
    }
    let ts = req
        .body
        .timestamp
        .filter(|_| sender.appservice_id.is_some());
    let event_id = services
        .send_state(
            &req.body.room_id,
            &sender.user_id,
            &req.body.event_type.to_string(),
            &req.body.state_key,
            content,
            ts,
        )
        .await?;
    Ok(send_state_event::v3::Response::new(event_id))
}

pub async fn redact(
    services: AppState,
    req: Ruma<redact_event::v3::Request>,
) -> Result<redact_event::v3::Response> {
    let sender = req.sender()?;
    let event_id = services
        .redact(
            &req.body.room_id,
            &sender.user_id,
            sender.device_id.as_deref(),
            req.body.txn_id.as_str(),
            &req.body.event_id,
            req.body.reason.as_deref(),
        )
        .await?;
    Ok(redact_event::v3::Response::new(event_id))
}

pub async fn state(
    services: AppState,
    req: Ruma<get_state_events::v3::Request>,
) -> Result<get_state_events::v3::Response> {
    let sender = req.sender()?;
    let state = services
        .room_state(&req.body.room_id, &sender.user_id)
        .await?;
    let events = state
        .iter()
        .map(|e| raw(&client_event(e)))
        .collect::<Result<Vec<_>>>()?;
    Ok(get_state_events::v3::Response::new(events))
}

pub async fn state_key(
    services: AppState,
    req: Ruma<get_state_event_for_key::v3::Request>,
) -> Result<get_state_event_for_key::v3::Response> {
    let sender = req.sender()?;
    let state = services
        .room_state(&req.body.room_id, &sender.user_id)
        .await?;
    let ev = state
        .iter()
        .find(|e| {
            e.pdu.event_type().to_string() == req.body.event_type.to_string()
                && e.pdu.state_key() == Some(req.body.state_key.as_str())
        })
        .ok_or_else(|| Error::not_found("State event not found."))?;
    let value = if req.body.format == get_state_event_for_key::v3::StateEventFormat::Event {
        client_event(ev)
    } else {
        serde_json::from_str(ev.pdu.content().get()).map_err(|e| Error::internal(e.to_string()))?
    };
    Ok(get_state_event_for_key::v3::Response::new(
        serde_json::value::to_raw_value(&value).map_err(|e| Error::internal(e.to_string()))?,
    ))
}

/// Relation-type filtering of `/messages` (MSC3874), read from the raw filter JSON.
#[derive(Debug, Default)]
pub struct RelTypeFilter {
    pub rel_types: Option<Vec<String>>,
    pub not_rel_types: Vec<String>,
}

impl RelTypeFilter {
    pub(crate) fn from_filter_json(filter: &Value) -> Self {
        let list = |key: &str| -> Option<Vec<String>> {
            filter.get(key)?.as_array().map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
        };
        Self {
            rel_types: list("org.matrix.msc3874.rel_types"),
            not_rel_types: list("org.matrix.msc3874.not_rel_types").unwrap_or_default(),
        }
    }

    fn is_empty(&self) -> bool {
        self.rel_types.is_none() && self.not_rel_types.is_empty()
    }
}

pub(super) fn matches_message_filter(
    e: &StoredEvent,
    f: &ruma::api::client::filter::RoomEventFilter,
    rel_filter: &RelTypeFilter,
) -> bool {
    if !super::sync::room_event_filter(f).allows(e) {
        return false;
    }
    if !rel_filter.is_empty() {
        let rel_type = serde_json::from_str::<Value>(e.pdu.content().get())
            .ok()
            .and_then(|c| {
                c.get("m.relates_to")?
                    .get("rel_type")?
                    .as_str()
                    .map(str::to_owned)
            });
        if let Some(want) = &rel_filter.rel_types
            && !rel_type.as_ref().is_some_and(|r| want.contains(r))
        {
            return false;
        }
        if rel_type.is_some_and(|r| rel_filter.not_rel_types.contains(&r)) {
            return false;
        }
    }
    true
}

pub async fn messages(
    services: AppState,
    req: Ruma<get_message_events::v3::Request>,
    rel_filter: RelTypeFilter,
) -> Result<get_message_events::v3::Response> {
    let sender = req.sender()?;
    let dir = match req.body.dir {
        ruma::api::Direction::Forward => Direction::Forwards,
        ruma::api::Direction::Backward => Direction::Backwards,
    };
    let from = req
        .body
        .from
        .as_deref()
        .map(|f| StreamToken::parse(f).ok_or_else(|| Error::invalid_param("Invalid from token.")))
        .transpose()?;
    let to = req
        .body
        .to
        .as_deref()
        .map(|f| StreamToken::parse(f).ok_or_else(|| Error::invalid_param("Invalid to token.")))
        .transpose()?;
    let limit = usize::try_from(u64::from(req.body.limit)).unwrap_or(10);
    let f = &req.body.filter;
    let keep = |e: &StoredEvent| matches_message_filter(e, f, &rel_filter);
    let page = services
        .messages(
            &req.body.room_id,
            &sender.user_id,
            from,
            to,
            dir,
            limit,
            &keep,
        )
        .await?;
    let mut resp = get_message_events::v3::Response::new();
    resp.start = page.start.to_string();
    resp.end = page.end.map(|t| t.to_string());
    let mut chunk = services
        .client_events(&page.events, Some(&sender.user_id))
        .await?;
    add_txn_ids(&services, sender, &page.events, &mut chunk).await?;
    resp.chunk = chunk.iter().map(raw).collect::<Result<Vec<_>>>()?;
    // Lazy-loaded membership: the member events of everyone who sent something in the chunk.
    if loads_members_lazily(&req.body.filter) {
        let state = services
            .room_state_beside_events(&req.body.room_id, &sender.user_id)
            .await?;
        resp.state = state
            .iter()
            .filter(|e| is_member(e) && is_member_of_senders(e, &page.events))
            .map(|e| raw(&client_event(e)))
            .collect::<Result<Vec<_>>>()?;
    }
    Ok(resp)
}

pub async fn context(
    services: AppState,
    req: Ruma<room::get_room_event::v3::Request>,
) -> Result<get_room_event::v3::Response> {
    let sender = req.sender()?;
    // Whether the room is unreadable or the event invisible, the answer is the same 404, so
    // the endpoint cannot be used to probe for rooms or events.
    let ev = services
        .get_room_event(&req.body.room_id, &sender.user_id, &req.body.event_id)
        .await
        .map_err(|_| Error::not_found("This event is unavailable."))?;
    if !services.event_visible_to(&ev, &sender.user_id).await? {
        return Err(Error::not_found("This event is unavailable."));
    }
    let mut v = services.client_event(&ev, Some(&sender.user_id)).await?;
    add_txn_ids(
        &services,
        sender,
        std::slice::from_ref(&ev),
        std::slice::from_mut(&mut v),
    )
    .await?;
    Ok(get_room_event::v3::Response::new(raw(&v)?))
}

fn loads_members_lazily(filter: &ruma::api::client::filter::RoomEventFilter) -> bool {
    matches!(
        filter.lazy_load_options,
        ruma::api::client::filter::LazyLoadOptions::Enabled { .. }
    )
}

fn is_member(state: &StoredEvent) -> bool {
    state.pdu.event_type() == &ruma::events::TimelineEventType::RoomMember
}

/// Whether the state event `member` is about someone who sent one of `events`.
fn is_member_of_senders<'a>(
    member: &StoredEvent,
    events: impl IntoIterator<Item = &'a StoredEvent>,
) -> bool {
    let user = member.pdu.state_key();
    events
        .into_iter()
        .any(|e| Some(e.pdu.sender().as_str()) == user)
}

pub async fn event_context(
    services: AppState,
    req: Ruma<ruma::api::client::context::get_context::v3::Request>,
) -> Result<ruma::api::client::context::get_context::v3::Response> {
    use ruma::api::client::context::get_context;
    let sender = req.sender()?;
    let limit = usize::try_from(u64::from(req.body.limit)).unwrap_or(10);
    let (before, ev, after, start, end) = services
        .context(
            &req.body.room_id,
            &sender.user_id,
            &req.body.event_id,
            limit,
        )
        .await?;
    if !services.event_visible_to(&ev, &sender.user_id).await? {
        return Err(Error::not_found("This event is unavailable."));
    }
    let before = services.filter_visible(&sender.user_id, before).await?;
    let after = services.filter_visible(&sender.user_id, after).await?;
    let mut resp = get_context::v3::Response::new();
    resp.start = Some(start.to_string());
    resp.end = Some(end.to_string());
    let user = Some(&*sender.user_id);
    resp.events_before = services
        .client_events(&before, user)
        .await?
        .iter()
        .map(raw)
        .collect::<Result<Vec<_>>>()?;
    let mut anchor = services.client_event(&ev, user).await?;
    add_txn_ids(
        &services,
        sender,
        std::slice::from_ref(&ev),
        std::slice::from_mut(&mut anchor),
    )
    .await?;
    resp.event = Some(raw(&anchor)?);
    resp.events_after = services
        .client_events(&after, user)
        .await?
        .iter()
        .map(raw)
        .collect::<Result<Vec<_>>>()?;
    let state = services
        .room_state_beside_events(&req.body.room_id, &sender.user_id)
        .await?;
    let lazily = loads_members_lazily(&req.body.filter);
    let shown = || before.iter().chain(std::iter::once(&ev)).chain(&after);
    resp.state = state
        .iter()
        .filter(|e| !lazily || !is_member(e) || is_member_of_senders(e, shown()))
        .map(|e| raw(&client_event(e)))
        .collect::<Result<Vec<_>>>()?;
    Ok(resp)
}

// ---------------------------------------------------------------- aliases & directory

pub async fn create_alias(
    services: AppState,
    req: Ruma<alias::create_alias::v3::Request>,
) -> Result<alias::create_alias::v3::Response> {
    let sender = req.sender()?;
    if req.body.room_alias.server_name() != services.server_name() {
        return Err(Error::forbidden("Cannot create aliases on other servers."));
    }
    let appservice = acting_appservice(&services, sender);
    services
        .appservices
        .check_new_alias(req.body.room_alias.as_str(), appservice.as_deref())?;
    if appservice.is_none() {
        services
            .require_joined(&req.body.room_id, &sender.user_id)
            .await?;
    } else if !services.store.room_exists(&req.body.room_id).await? {
        // The aliases of its namespaces are an application service's own: it need not be in
        // the room.
        return Err(Error::not_found("This room is unavailable."));
    }
    services
        .store
        .create_alias(asaroton_store::RoomAlias {
            alias: req.body.room_alias.clone(),
            room_id: req.body.room_id.clone(),
            creator: Some(sender.user_id.clone()),
        })
        .await
        .map_err(|e| match e {
            asaroton_store::Error::AlreadyExists(_) => Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::CONFLICT,
                "Alias already exists.",
            ),
            other => other.into(),
        })?;
    Ok(alias::create_alias::v3::Response::new())
}

pub async fn get_alias(
    services: AppState,
    req: Ruma<alias::get_alias::v3::Request>,
) -> Result<alias::get_alias::v3::Response> {
    lookup_alias(&services, &req.body.room_alias).await
}

pub(super) async fn lookup_alias(
    services: &AppState,
    alias: &ruma::RoomAliasId,
) -> Result<alias::get_alias::v3::Response> {
    if alias.server_name() != services.server_name() {
        let (room_id, servers) = services.federation().resolve_alias(alias).await?;
        return Ok(alias::get_alias::v3::Response::new(room_id, servers));
    }
    let a = services
        .local_alias(alias)
        .await?
        .ok_or_else(|| Error::not_found("Room alias not found."))?;
    let mut servers = services.store.servers_in_room(&a.room_id).await?;
    if servers.is_empty() {
        servers.push(services.config.server_name.clone());
    }
    Ok(alias::get_alias::v3::Response::new(a.room_id, servers))
}

pub async fn delete_alias(
    services: AppState,
    req: Ruma<alias::delete_alias::v3::Request>,
) -> Result<alias::delete_alias::v3::Response> {
    let sender = req.sender()?;
    let a = services
        .store
        .get_alias(&req.body.room_alias)
        .await?
        .ok_or_else(|| Error::not_found("Room alias not found."))?;
    let appservice = acting_appservice(&services, sender);
    let alias = req.body.room_alias.as_str();
    // A server administrator can still take a reserved alias away.
    if services
        .appservices
        .alias_is_reserved(alias, appservice.as_deref())
        && !sender.can_use_account_admin_role(&services.store).await?
    {
        return Err(asaroton_service::appservice::reserved_alias().into());
    }
    let is_its_own = a.creator.as_ref() == Some(&sender.user_id)
        || appservice.is_some_and(|a| a.matches_alias(alias));
    if !is_its_own {
        let ctx = services.room_context(&a.room_id).await?;
        let can = asaroton_service::rooms::power::user_power_level(
            &ctx.state,
            &sender.user_id,
            &ctx.rules,
        ) >= asaroton_service::rooms::power::event_level(
            &ctx.state,
            &ruma::events::TimelineEventType::RoomCanonicalAlias,
            true,
        );
        if !can && !sender.can_use_account_admin_role(&services.store).await? {
            return Err(Error::forbidden(
                "You are not allowed to delete this alias.",
            ));
        }
    }
    services.store.delete_alias(&req.body.room_alias).await?;
    // Drop it from m.room.canonical_alias too, when the deleter may do so.
    if let Ok(Some(mut content)) = services
        .state_content(
            &a.room_id,
            &ruma::events::StateEventType::RoomCanonicalAlias,
            "",
        )
        .await
    {
        let alias_str = req.body.room_alias.as_str();
        let mut changed = false;
        if content.get("alias").and_then(Value::as_str) == Some(alias_str) {
            content.as_object_mut().map(|o| o.remove("alias"));
            changed = true;
        }
        if let Some(Value::Array(alts)) = content.get_mut("alt_aliases") {
            let before = alts.len();
            alts.retain(|v| v.as_str() != Some(alias_str));
            changed |= alts.len() != before;
        }
        if changed {
            let _ = services
                .send_state(
                    &a.room_id,
                    &sender.user_id,
                    "m.room.canonical_alias",
                    "",
                    content,
                    None,
                )
                .await;
        }
    }
    Ok(alias::delete_alias::v3::Response::new())
}

pub async fn room_aliases(
    services: AppState,
    req: Ruma<room::aliases::v3::Request>,
) -> Result<room::aliases::v3::Response> {
    let sender = req.sender()?;
    if !services
        .can_read_room(&req.body.room_id, &sender.user_id)
        .await?
    {
        return Err(Error::forbidden("You are not allowed to read this room."));
    }
    let aliases = services
        .store
        .aliases_for_room(&req.body.room_id)
        .await?
        .into_iter()
        .map(|a| a.alias)
        .collect();
    Ok(room::aliases::v3::Response::new(aliases))
}

pub async fn get_visibility(
    services: AppState,
    req: Ruma<ruma::api::client::directory::get_room_visibility::v3::Request>,
) -> Result<ruma::api::client::directory::get_room_visibility::v3::Response> {
    use ruma::api::client::{directory::get_room_visibility, room::Visibility};
    let room = services
        .store
        .get_room(&req.body.room_id)
        .await?
        .ok_or_else(|| Error::not_found("This room is unavailable."))?;
    Ok(get_room_visibility::v3::Response::new(if room.is_public {
        Visibility::Public
    } else {
        Visibility::Private
    }))
}

pub async fn set_visibility(
    services: AppState,
    req: Ruma<ruma::api::client::directory::set_room_visibility::v3::Request>,
) -> Result<ruma::api::client::directory::set_room_visibility::v3::Response> {
    use ruma::api::client::{directory::set_room_visibility, room::Visibility};
    let sender = req.sender()?;
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await?;
    services
        .store
        .set_room_public(&req.body.room_id, req.body.visibility == Visibility::Public)
        .await?;
    Ok(set_room_visibility::v3::Response::new())
}

/// `PUT /directory/list/appservice/{networkId}/{roomId}`: the directory that an application
/// service keeps for a network. The service need not be in the room.
pub async fn set_appservice_visibility(
    services: AppState,
    req: Ruma<ruma::api::client::appservice::set_room_visibility::v3::Request>,
) -> Result<ruma::api::client::appservice::set_room_visibility::v3::Response> {
    use ruma::api::client::{appservice::set_room_visibility, room::Visibility};
    let listed = req.body.visibility == Visibility::Public;
    let (network, room_id) = (&req.body.network_id, &req.body.room_id);
    list_for_appservice(&services, req.sender()?, network, room_id, listed).await?;
    Ok(set_room_visibility::v3::Response::new())
}

/// `DELETE` on the same address: the older way to say `private`, not in the specification.
pub async fn delete_appservice_visibility(
    services: &AppState,
    headers: &http::HeaderMap,
    query: Option<&str>,
    network: &str,
    room_id: &str,
) -> Result<()> {
    let sender = crate::extract::optional_sender(services, headers, query)
        .await?
        .ok_or_else(Error::missing_token)?;
    let room_id =
        OwnedRoomId::try_from(room_id).map_err(|_| Error::invalid_param("Invalid room ID."))?;
    list_for_appservice(services, &sender, network, &room_id, false).await
}

async fn list_for_appservice(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    network: &str,
    room_id: &ruma::RoomId,
    listed: bool,
) -> Result<()> {
    let appservice = acting_appservice(services, sender)
        .ok_or_else(|| Error::forbidden("This endpoint is for application services only."))?;
    Ok(services
        .set_appservice_directory(&appservice, network, room_id, listed)
        .await?)
}

pub async fn public_rooms(
    services: AppState,
    req: Ruma<ruma::api::client::directory::get_public_rooms::v3::Request>,
) -> Result<RemotePublicRooms> {
    let Ruma { body, sender, .. } = req;
    directory_page(
        &services,
        sender.is_some(),
        body.server.as_deref(),
        body.limit,
        body.since,
        ruma::directory::Filter::new(),
        RoomNetwork::Matrix,
    )
    .await
}

pub async fn public_rooms_filtered(
    services: AppState,
    req: Ruma<ruma::api::client::directory::get_public_rooms_filtered::v3::Request>,
) -> Result<RemotePublicRooms> {
    let Ruma { body, sender, .. } = req;
    directory_page(
        &services,
        sender.is_some(),
        body.server.as_deref(),
        body.limit,
        body.since,
        body.filter,
        body.room_network,
    )
    .await
}

/// A page of the public room directory: ours, or that of the server a client named in
/// `server` (asked over federation).
async fn directory_page(
    services: &AppState,
    signed_in: bool,
    server: Option<&ruma::ServerName>,
    limit: Option<UInt>,
    since: Option<String>,
    filter: ruma::directory::Filter,
    network: RoomNetwork,
) -> Result<RemotePublicRooms> {
    if let Some(server) = server.filter(|s| *s != services.server_name()) {
        // Our own directory is open to anyone; asking another server on somebody's behalf
        // takes a signed-in user, as in Synapse, so that we are no open relay.
        if !signed_in {
            return Err(Error::missing_token());
        }
        let wanted = Wanted::from_filter(&filter);
        let mut page = services
            .federation()
            .remote_public_rooms(server, limit, since, filter, network)
            .await?;
        // That server may be too old to know room types (before v1.4).
        if let Some(wanted) = wanted {
            page.chunk
                .retain(|room| wanted.has_type(room.room_type.as_ref().map(RoomType::as_str)));
        }
        return Ok(page);
    }
    local_directory_page(services, limit, since.as_deref(), &filter, &network).await
}

/// A page of this server's public room directory, for clients and for other servers.
/// `filter` has a term to find in name, topic or canonical alias, whatever the case, and types of
/// rooms; both count before the page is cut. `network` can ask for the directories of
/// application services, too or instead.
pub async fn local_directory_page(
    services: &AppState,
    limit: Option<UInt>,
    since: Option<&str>,
    filter: &ruma::directory::Filter,
    network: &RoomNetwork,
) -> Result<RemotePublicRooms> {
    let limit = limit
        .map_or(100, |l| i64::try_from(u64::from(l)).unwrap_or(100))
        .clamp(1, 500);
    let offset = since
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
        .max(0);
    let wanted = Wanted::from_filter(filter);
    let (chunk, total) = if let Some(rooms) = chosen_rooms(services, wanted, network).await? {
        let total = i64::try_from(rooms.len()).unwrap_or(i64::MAX);
        let mut page = Vec::new();
        for room_id in rooms
            .into_iter()
            .skip(usize::try_from(offset).unwrap_or(usize::MAX))
            .take(usize::try_from(limit).unwrap_or(0))
        {
            page.push(directory_entry(services, &room_id).await?);
        }
        (page, total)
    } else {
        let total = services.store.public_room_count().await?;
        (public_rooms_chunk(services, limit, offset).await?, total)
    };
    let next = offset.saturating_add(limit);
    Ok(RemotePublicRooms {
        chunk,
        next_batch: (next < total).then(|| next.to_string()),
        prev_batch: (offset > 0).then(|| (offset - limit).max(0).to_string()),
        total_room_count_estimate: Some(UInt::try_from(total).unwrap_or(UInt::MAX)),
    })
}

/// The rooms to cut a directory page from, or `None` for all of this server's own directory.
/// A search, or a listing of some types, has to look at every room before the page is cut; it
/// looks only at what it matches on, and full entries are built for the rooms on the page.
async fn chosen_rooms(
    services: &AppState,
    wanted: Option<Wanted>,
    network: &RoomNetwork,
) -> Result<Option<Vec<OwnedRoomId>>> {
    let listed = services
        .appservice_directory(network, wanted.as_ref())
        .await?;
    if matches!(network, RoomNetwork::ThirdParty(_)) {
        return Ok(Some(listed));
    }
    let mut rooms = match wanted {
        Some(wanted) => services.public_rooms_matching(&wanted).await?,
        None if listed.is_empty() => return Ok(None),
        None => {
            let public = services.store.list_public_rooms(i64::MAX, 0).await?;
            public.into_iter().map(|room| room.room_id).collect()
        }
    };
    let own: std::collections::HashSet<OwnedRoomId> = rooms.iter().cloned().collect();
    rooms.extend(listed.into_iter().filter(|room| !own.contains(room)));
    Ok(Some(rooms))
}

pub async fn public_rooms_chunk(
    services: &AppState,
    limit: i64,
    offset: i64,
) -> Result<Vec<ruma::directory::PublicRoomsChunk>> {
    let mut out = Vec::new();
    for room in services.store.list_public_rooms(limit, offset).await? {
        out.push(directory_entry(services, &room.room_id).await?);
    }
    Ok(out)
}

/// One room's entry in the public room directory, from its current state.
async fn directory_entry(
    services: &AppState,
    room_id: &ruma::RoomId,
) -> Result<ruma::directory::PublicRoomsChunk> {
    let ctx = services.room_context(room_id).await?;
    let get = |ty: ruma::events::StateEventType, field: &str| -> Option<String> {
        ctx.get(ty, "")
            .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
            .and_then(|v| v.get(field).and_then(|f| f.as_str()).map(str::to_owned))
    };
    let joined = services.store.joined_member_count(room_id).await?;
    let join_rule = get(ruma::events::StateEventType::RoomJoinRules, "join_rule")
        .unwrap_or_else(|| "invite".into());
    let init = ruma::directory::PublicRoomsChunkInit {
        num_joined_members: UInt::try_from(u64::try_from(joined).unwrap_or(0)).unwrap_or(UInt::MAX),
        room_id: room_id.to_owned(),
        world_readable: get(
            ruma::events::StateEventType::RoomHistoryVisibility,
            "history_visibility",
        )
        .as_deref()
            == Some("world_readable"),
        guest_can_join: get(
            ruma::events::StateEventType::RoomGuestAccess,
            "guest_access",
        )
        .as_deref()
            == Some("can_join"),
    };
    let mut chunk = ruma::directory::PublicRoomsChunk::from(init);
    chunk.name = get(ruma::events::StateEventType::RoomName, "name");
    chunk.topic = get(ruma::events::StateEventType::RoomTopic, "topic");
    chunk.canonical_alias = get(ruma::events::StateEventType::RoomCanonicalAlias, "alias")
        .and_then(|a| a.try_into().ok());
    chunk.avatar_url =
        get(ruma::events::StateEventType::RoomAvatar, "url").map(ruma::OwnedMxcUri::from);
    chunk.join_rule = join_rule.into();
    Ok(chunk)
}

/// Silence unused-import lints for module aliases used only in paths.
#[allow(dead_code)]
fn _unused(_: Option<membership::joined_rooms::v3::Request>) {}

// ---------------------------------------------------------------- relations & threads

fn relation_dir(d: ruma::api::Direction) -> Direction {
    match d {
        ruma::api::Direction::Forward => Direction::Forwards,
        ruma::api::Direction::Backward => Direction::Backwards,
    }
}

fn parse_token(s: Option<&str>, what: &str) -> Result<Option<StreamToken>> {
    s.map(|t| {
        StreamToken::parse(t).ok_or_else(|| Error::invalid_param(format!("Invalid {what} token.")))
    })
    .transpose()
}

#[allow(clippy::too_many_arguments)]
async fn relations_common(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    room_id: &ruma::RoomId,
    event_id: &ruma::EventId,
    rel_type: Option<&str>,
    event_type: Option<&str>,
    recurse: bool,
    from: Option<&str>,
    to: Option<&str>,
    dir: ruma::api::Direction,
    limit: Option<ruma::UInt>,
) -> Result<(
    Vec<Raw<ruma::events::AnyMessageLikeEvent>>,
    Option<String>,
    Option<String>,
)> {
    let limit = limit.map_or(5, |l| usize::try_from(u64::from(l)).unwrap_or(5));
    let page = services
        .relations(
            room_id,
            &sender.user_id,
            event_id,
            rel_type,
            event_type,
            recurse,
            parse_token(from, "from")?,
            parse_token(to, "to")?,
            relation_dir(dir),
            limit,
        )
        .await?;
    let chunk = services
        .client_events(&page.events, Some(&sender.user_id))
        .await?
        .iter()
        .map(raw)
        .collect::<Result<Vec<_>>>()?;
    Ok((
        chunk,
        page.next_batch.map(|t| t.to_string()),
        page.prev_batch.map(|t| t.to_string()),
    ))
}

pub async fn relations(
    services: AppState,
    req: Ruma<relations::get_relating_events::v1::Request>,
) -> Result<relations::get_relating_events::v1::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    let (chunk, next, prev) = relations_common(
        &services,
        sender,
        &b.room_id,
        &b.event_id,
        None,
        None,
        b.recurse,
        b.from.as_deref(),
        b.to.as_deref(),
        b.dir,
        b.limit,
    )
    .await?;
    let mut resp = relations::get_relating_events::v1::Response::new(chunk);
    resp.next_batch = next;
    resp.prev_batch = prev;
    resp.recursion_depth = b.recurse.then_some(ruma::UInt::from(3u32));
    Ok(resp)
}

pub async fn relations_with_rel_type(
    services: AppState,
    req: Ruma<relations::get_relating_events_with_rel_type::v1::Request>,
) -> Result<relations::get_relating_events_with_rel_type::v1::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    let rel = b.rel_type.to_string();
    let (chunk, next, prev) = relations_common(
        &services,
        sender,
        &b.room_id,
        &b.event_id,
        Some(&rel),
        None,
        b.recurse,
        b.from.as_deref(),
        b.to.as_deref(),
        b.dir,
        b.limit,
    )
    .await?;
    let mut resp = relations::get_relating_events_with_rel_type::v1::Response::new(chunk);
    resp.next_batch = next;
    resp.prev_batch = prev;
    resp.recursion_depth = b.recurse.then_some(ruma::UInt::from(3u32));
    Ok(resp)
}

pub async fn relations_with_rel_and_event_type(
    services: AppState,
    req: Ruma<relations::get_relating_events_with_rel_type_and_event_type::v1::Request>,
) -> Result<relations::get_relating_events_with_rel_type_and_event_type::v1::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    let rel = b.rel_type.to_string();
    let ty = b.event_type.to_string();
    let (chunk, next, prev) = relations_common(
        &services,
        sender,
        &b.room_id,
        &b.event_id,
        Some(&rel),
        Some(&ty),
        b.recurse,
        b.from.as_deref(),
        b.to.as_deref(),
        b.dir,
        b.limit,
    )
    .await?;
    let mut resp =
        relations::get_relating_events_with_rel_type_and_event_type::v1::Response::new(chunk);
    resp.next_batch = next;
    resp.prev_batch = prev;
    resp.recursion_depth = b.recurse.then_some(ruma::UInt::from(3u32));
    Ok(resp)
}

pub async fn threads(
    services: AppState,
    req: Ruma<threads::get_threads::v1::Request>,
) -> Result<threads::get_threads::v1::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    let limit = b
        .limit
        .map_or(10, |l| usize::try_from(u64::from(l)).unwrap_or(10));
    let participated = matches!(
        b.include,
        threads::get_threads::v1::IncludeThreads::Participated
    );
    let (summaries, next) = services
        .threads(
            &b.room_id,
            &sender.user_id,
            participated,
            parse_token(b.from.as_deref(), "from")?,
            limit,
        )
        .await?;
    let roots: Vec<StoredEvent> = summaries.into_iter().map(|t| t.root).collect();
    let chunk = services
        .client_events(&roots, Some(&sender.user_id))
        .await?
        .iter()
        .map(raw)
        .collect::<Result<Vec<_>>>()?;
    let mut resp = threads::get_threads::v1::Response::new(chunk);
    resp.next_batch = next.map(|t| t.to_string());
    Ok(resp)
}

// ---------------------------------------------------------------- upgrade, reports, search

pub async fn upgrade(
    services: AppState,
    req: Ruma<room::upgrade_room::v3::Request>,
) -> Result<room::upgrade_room::v3::Response> {
    let sender = req.sender()?;
    if !asaroton_core::room_version::is_supported(&req.body.new_version) {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::UnsupportedRoomVersion,
            http::StatusCode::BAD_REQUEST,
            "Unsupported room version.",
        ));
    }
    // Like createRoom, this goes on to the end when the client hangs up halfway: a successor
    // room without its state, or an old room that was never closed, must not be left behind.
    let new_room = services
        .upgrade_room(
            &sender.user_id,
            &req.body.room_id,
            req.body.new_version.clone(),
            req.body.additional_creators.clone(),
        )
        .await?;
    Ok(room::upgrade_room::v3::Response::new(new_room))
}

pub async fn report_event(
    services: AppState,
    req: Ruma<room::report_content::v3::Request>,
) -> Result<room::report_content::v3::Response> {
    let sender = req.sender()?;
    // The event must be visible to the reporter; otherwise 404 (after a short delay, so the
    // endpoint cannot be used to probe for events).
    let Ok(event) = services
        .get_room_event(&req.body.room_id, &sender.user_id, &req.body.event_id)
        .await
    else {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        return Err(Error::not_found("This event is unavailable."));
    };
    let score = req.json()?.and_then(|v| v.get("score").cloned());
    if let Some(value) = score.as_ref()
        && !value.is_null()
        && !value.as_i64().is_some_and(|s| (-100..=0).contains(&s))
    {
        return Err(Error::invalid_param(
            "Report score must be an integer from -100 through 0.",
        ));
    }
    let report = serde_json::json!({"event_id":req.body.event_id, "sender":event.pdu.sender(), "reason":req.body.reason, "score":score});
    persist_report(
        &services,
        "event",
        &sender.user_id,
        Some(&req.body.room_id),
        None,
        report,
    )
    .await?;
    alert_admins(
        &services,
        &sender.user_id,
        Reported::Event {
            room_id: req.body.room_id.clone(),
            event_id: req.body.event_id.clone(),
            sender: event.pdu.sender().to_owned(),
        },
        req.body.reason.clone(),
    );
    Ok(room::report_content::v3::Response::new())
}

pub async fn report_room(
    services: AppState,
    req: Ruma<room::report_room::v3::Request>,
) -> Result<room::report_room::v3::Response> {
    let sender = req.sender()?;
    if services.store.get_room(&req.body.room_id).await?.is_none()
        || !services
            .can_read_room(&req.body.room_id, &sender.user_id)
            .await?
    {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        return Err(Error::not_found("This room is unavailable."));
    }
    persist_report(
        &services,
        "room",
        &sender.user_id,
        Some(&req.body.room_id),
        None,
        serde_json::json!({"reason":req.body.reason}),
    )
    .await?;
    alert_admins(
        &services,
        &sender.user_id,
        Reported::Room {
            room_id: req.body.room_id.clone(),
        },
        Some(req.body.reason.clone()),
    );
    Ok(room::report_room::v3::Response::new())
}

pub async fn report_user(
    services: AppState,
    req: Ruma<ruma::api::client::reporting::report_user::v3::Request>,
) -> Result<ruma::api::client::reporting::report_user::v3::Response> {
    let sender = req.sender()?;
    persist_report(
        &services,
        "user",
        &sender.user_id,
        None,
        Some(&req.body.user_id),
        serde_json::json!({"reason":req.body.reason}),
    )
    .await?;
    alert_admins(
        &services,
        &sender.user_id,
        Reported::User {
            user_id: req.body.user_id.clone(),
        },
        Some(req.body.reason.clone()),
    );
    Ok(ruma::api::client::reporting::report_user::v3::Response::new())
}

/// Tell the administrators about a stored report, without holding up the reporter's request.
fn alert_admins(
    services: &AppState,
    reporter: &ruma::UserId,
    reported: Reported,
    reason: Option<String>,
) {
    let services = services.services.clone();
    let alert = asaroton_service::report_alerts::ReportAlert {
        reporter: reporter.to_owned(),
        reported,
        reason,
    };
    tokio::spawn(async move { services.alert_admins_of_report(alert).await });
}

async fn persist_report(
    services: &AppState,
    kind: &'static str,
    reporter: &ruma::UserId,
    room: Option<&ruma::RoomId>,
    target: Option<&ruma::UserId>,
    mut payload: serde_json::Value,
) -> Result<()> {
    let received_ts = asaroton_store::now_ts();
    payload["received_ts"] = received_ts.into();
    payload["user_id"] = reporter.as_str().into();
    if let Some(id) = room {
        payload["room_id"] = id.as_str().into();
    }
    if let Some(id) = target {
        payload["target_user_id"] = id.as_str().into();
    }
    services
        .store
        .save_report(&asaroton_store::ModerationReport {
            kind,
            received_ts,
            reporter: reporter.to_string(),
            room_id: room.map(ToString::to_string),
            target_user_id: target.map(ToString::to_string),
            payload,
        })
        .await?;
    Ok(())
}

pub fn search_request(
    req: &Ruma<search::search_events::v3::Request>,
) -> Result<Option<(asaroton_service::rooms::search::SearchRequest, bool)>> {
    use asaroton_service::rooms::search::{SearchContext, SearchRequest};
    use search::search_events::v3::OrderBy;
    let Some(c) = &req.body.search_categories.room_events else {
        return Ok(None);
    };
    let offset = match req.body.next_batch.as_deref() {
        Some(t) => t
            .parse::<usize>()
            .map_err(|_| Error::invalid_param("Invalid next_batch token."))?,
        None => 0,
    };
    let json = req.json()?;
    let raw = json
        .as_ref()
        .and_then(|j| j.pointer("/search_categories/room_events"));
    let mut filter = search_extension_filter(raw.and_then(|r| r.get("filter")))?;
    filter.senders = c.filter.senders.as_ref().map(|v| strings_of(v));
    filter.not_senders = strings_of(&c.filter.not_senders);
    filter.types.clone_from(&c.filter.types);
    filter.not_types.clone_from(&c.filter.not_types);
    filter.contains_url = c
        .filter
        .url_filter
        .map(|u| matches!(u, ruma::api::client::filter::UrlFilter::EventsWithUrl));
    filter.key_types = c.keys.as_ref().map(|keys| {
        use search::search_events::v3::SearchKeys;
        keys.iter()
            .filter_map(|k| match k {
                SearchKeys::ContentBody => Some("m.room.message".to_owned()),
                SearchKeys::ContentName => Some("m.room.name".to_owned()),
                SearchKeys::ContentTopic => Some("m.room.topic".to_owned()),
                _ => None,
            })
            .collect()
    });
    // `net.oele.search_without_words`: an empty search term puts no condition on the words,
    // but only together with a filter; otherwise it would page through whole rooms.
    if c.search_term.trim().is_empty() && !filter.narrows() {
        return Err(Error::invalid_param(
            "A search without words needs a filter (senders, types, contains_url or net.oele.*).",
        ));
    }
    // ruma fills in its default (five before, five after) when `event_context` is missing;
    // the spec makes context something the client asks for, so look at the raw body.
    let context = raw
        .is_some_and(|r| r.get("event_context").is_some())
        .then(|| SearchContext {
            before_limit: usize::try_from(u64::from(c.event_context.before_limit)).unwrap_or(5),
            after_limit: usize::try_from(u64::from(c.event_context.after_limit)).unwrap_or(5),
            include_profile: c.event_context.include_profile,
        });
    Ok(Some((
        SearchRequest {
            term: c.search_term.clone(),
            rooms: c.filter.rooms.clone(),
            not_rooms: c.filter.not_rooms.clone(),
            filter,
            order_recent: matches!(c.order_by, Some(OrderBy::Recent)),
            context,
            offset,
            limit: c
                .filter
                .limit
                .map_or(10, |l| usize::try_from(u64::from(l)).unwrap_or(10)),
        },
        c.include_state.unwrap_or(false),
    )))
}

fn strings_of<T: std::fmt::Display>(v: &[T]) -> Vec<String> {
    v.iter().map(ToString::to_string).collect()
}

/// The `net.oele.search_filters` fields of a `/search` filter (advertised in `/versions`):
/// `net.oele.after` / `net.oele.before` (ms since the epoch), `net.oele.msgtypes` (strings) and
/// `net.oele.contains_link` (boolean). A client sends them only to a server that advertises
/// them, so an ill-typed value or an unknown `net.oele.` field is an error rather than
/// ignored: ignoring it would bring back exactly what the user filtered out.
fn search_extension_filter(raw: Option<&Value>) -> Result<asaroton_store::SearchFilter> {
    let mut f = asaroton_store::SearchFilter::default();
    let Some(obj) = raw.and_then(Value::as_object) else {
        return Ok(f);
    };
    for (key, value) in obj {
        let Some(name) = key.strip_prefix("net.oele.") else {
            continue;
        };
        let bad = |what: &str| Error::bad_json(format!("filter.{key} must be {what}."));
        match name {
            "after" => f.after = Some(value.as_i64().ok_or_else(|| bad("an integer"))?),
            "before" => f.before = Some(value.as_i64().ok_or_else(|| bad("an integer"))?),
            "msgtypes" => {
                let list = value
                    .as_array()
                    .and_then(|a| {
                        a.iter()
                            .map(|v| v.as_str().map(str::to_owned))
                            .collect::<Option<Vec<_>>>()
                    })
                    .ok_or_else(|| bad("an array of strings"))?;
                f.msgtypes = Some(list);
            }
            "contains_link" => {
                f.contains_link = Some(value.as_bool().ok_or_else(|| bad("a boolean"))?);
            }
            _ => {
                return Err(Error::bad_json(format!(
                    "Unknown search filter field {key}."
                )));
            }
        }
    }
    Ok(f)
}

/// `/search`, rendered as explicit JSON so `results` and `count` are always present.
pub async fn search(
    services: AppState,
    req: Ruma<search::search_events::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let sender = req.sender()?;
    let Some((request, _include_state)) = search_request(&req)? else {
        return Ok(axum::Json(json!({ "search_categories": {} })).into_response());
    };
    let has_context = request.context.is_some();
    let page = services.search(&sender.user_id, request).await?;
    let user = Some(&*sender.user_id);
    let mut results = Vec::with_capacity(page.results.len());
    for r in &page.results {
        let mut profile_info = serde_json::Map::new();
        for (u, name, avatar) in &r.profiles {
            let mut p = serde_json::Map::new();
            if let Some(n) = name {
                p.insert("displayname".into(), json!(n));
            }
            if let Some(a) = avatar {
                p.insert("avatar_url".into(), json!(a));
            }
            profile_info.insert(u.to_string(), Value::Object(p));
        }
        // Without `event_context` in the request there is no context, only an empty object.
        let context = if has_context {
            json!({
                "events_before": services.client_events(&r.before, user).await?,
                "events_after": services.client_events(&r.after, user).await?,
                "start": r.start.to_string(),
                "end": r.end.to_string(),
                "profile_info": profile_info,
            })
        } else {
            json!({})
        };
        results.push(json!({
            "rank": r.rank,
            "result": services.client_event(&r.event, user).await?,
            "context": context,
        }));
    }
    let mut room_events = json!({
        "count": page.count,
        "results": results,
        "highlights": [],
    });
    if let Some(o) = page.next_offset {
        room_events["next_batch"] = json!(o.to_string());
    }
    let mut resp =
        axum::Json(json!({ "search_categories": { "room_events": room_events } })).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

/// `unsigned.delay_id` for the user's events that were sent from a delayed event (on every
/// device), otherwise `unsigned.transaction_id` for events the requesting device sent itself.
async fn add_txn_ids(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    events: &[StoredEvent],
    values: &mut [Value],
) -> Result<()> {
    let own: Vec<ruma::OwnedEventId> = events
        .iter()
        .filter(|ev| ev.pdu.sender() == sender.user_id)
        .map(|ev| ev.pdu.event_id().to_owned())
        .collect();
    if own.is_empty() {
        return Ok(());
    }
    let delay_ids = services
        .store
        .delay_ids_for_events(&sender.user_id, &own)
        .await?;
    let txn_ids = match &sender.device_id {
        Some(device_id) => {
            let without_delay: Vec<ruma::OwnedEventId> = own
                .iter()
                .filter(|id| !delay_ids.contains_key(*id))
                .cloned()
                .collect();
            services
                .store
                .get_event_txn_ids(&without_delay, &sender.user_id, Some(device_id))
                .await?
        }
        None => std::collections::HashMap::new(),
    };
    for (ev, v) in events.iter().zip(values.iter_mut()) {
        if ev.pdu.sender() != sender.user_id {
            continue;
        }
        if let Some(delay_id) = delay_ids.get(ev.pdu.event_id()) {
            if let Some(u) = v.get_mut("unsigned").and_then(Value::as_object_mut) {
                u.insert("delay_id".into(), serde_json::json!(delay_id));
            }
            continue;
        }
        if let Some(txn) = txn_ids.get(ev.pdu.event_id())
            && let Some(u) = v.get_mut("unsigned").and_then(Value::as_object_mut)
        {
            u.insert("transaction_id".into(), serde_json::json!(txn));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- URL previews

/// Link previews switched off (`[media] url_previews = false`): 403 `M_FORBIDDEN`, as the
/// `m.preview_url` capability announces (v1.20, MSC4452).
fn previews_allowed(services: &AppState) -> Result<()> {
    if services.config.url_previews {
        Ok(())
    } else {
        Err(Error::matrix(
            ruma::api::error::ErrorKind::Forbidden,
            http::StatusCode::FORBIDDEN,
            "URL previews are disabled on this server.",
        ))
    }
}

/// The preview of a link: the one made in the last hour, or one that is made now, which counts
/// towards the user's rate.
async fn preview_of(
    services: &AppState,
    sender: &asaroton_auth::Sender,
    url: &str,
) -> Result<Box<serde_json::value::RawValue>> {
    let federation = services.federation();
    let preview = if let Some(kept) = federation.kept_preview(url) {
        kept?
    } else {
        crate::ratelimit::take_preview(services, sender).await?;
        federation.preview_url(&sender.user_id, url).await?
    };
    serde_json::value::to_raw_value(&preview).map_err(|e| Error::internal(e.to_string()))
}

pub async fn preview_url(
    services: AppState,
    req: Ruma<ruma::api::client::authenticated_media::get_media_preview::v1::Request>,
) -> Result<ruma::api::client::authenticated_media::get_media_preview::v1::Response> {
    let sender = req.sender()?;
    previews_allowed(&services)?;
    let data = preview_of(&services, sender, &req.body.url).await?;
    let mut resp = ruma::api::client::authenticated_media::get_media_preview::v1::Response::new();
    resp.data = Some(data);
    Ok(resp)
}

#[allow(deprecated)]
pub async fn preview_url_legacy(
    services: AppState,
    req: Ruma<ruma::api::client::media::get_media_preview::v3::Request>,
) -> Result<ruma::api::client::media::get_media_preview::v3::Response> {
    let sender = req.sender()?;
    previews_allowed(&services)?;
    let data = preview_of(&services, sender, &req.body.url).await?;
    let mut resp = ruma::api::client::media::get_media_preview::v3::Response::new();
    resp.data = Some(data);
    Ok(resp)
}

// ---------------------------------------------------------------- spaces

pub async fn hierarchy(
    services: AppState,
    req: Ruma<ruma::api::client::space::get_hierarchy::v1::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let sender = req.sender()?;
    let b = &req.body;
    let (rooms, next_batch) = services
        .hierarchy(
            &sender.user_id,
            &b.room_id,
            b.suggested_only,
            b.max_depth
                .map(|d| usize::try_from(u64::from(d)).unwrap_or(usize::MAX)),
            b.limit
                .map(|l| usize::try_from(u64::from(l)).unwrap_or(usize::MAX)),
            b.from.as_deref(),
        )
        .await?;
    let mut body = json!({ "rooms": rooms });
    if let Some(n) = next_batch {
        body["next_batch"] = json!(n);
    }
    let mut resp = axum::Json(body).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

// ---------------------------------------------------------------- timestamp lookup, summary

pub async fn timestamp_to_event(
    services: AppState,
    req: Ruma<ruma::api::client::room::get_event_by_timestamp::v1::Request>,
) -> Result<ruma::api::client::room::get_event_by_timestamp::v1::Response> {
    let sender = req.sender()?;
    // Members only, whatever the room's visibility: this endpoint must not leak history.
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await
        .map_err(|_| Error::forbidden("You are not in this room."))?;
    let dir = match req.body.dir {
        ruma::api::Direction::Forward => Direction::Forwards,
        ruma::api::Direction::Backward => Direction::Backwards,
    };
    let ts = i64::try_from(u64::from(req.body.ts.0)).unwrap_or(i64::MAX);
    let local = services
        .store
        .event_at_timestamp(&req.body.room_id, ts, dir)
        .await?
        .map(|ev| {
            (
                ev.pdu.event_id().to_owned(),
                u64::from(ev.pdu.origin_server_ts().0),
            )
        });
    // Other servers may know history we never fetched; take their answer when it is
    // closer to the requested time than ours.
    let wanted = u64::from(req.body.ts.0);
    let exact = local.as_ref().is_some_and(|(_, t)| *t == wanted);
    let best = if exact {
        local
    } else {
        // The answer of another server is stored as history, with the steps that follow an
        // event. In a task of its own, which is seen through when the client of this
        // reading request hangs up.
        let (federation, room) = (services.federation(), req.body.room_id.clone());
        // Counted as a write: a server that stops waits for it.
        let write = services.closing.write();
        let remote = tokio::spawn(async move {
            let _write = write;
            federation
                .remote_timestamp_to_event(&room, wanted, dir)
                .await
        })
        .await
        .ok()
        .and_then(std::result::Result::ok)
        .flatten();
        match (local, remote) {
            (Some(l), Some(r)) => {
                let closer = match dir {
                    Direction::Forwards => r.1 < l.1,
                    Direction::Backwards => r.1 > l.1,
                };
                Some(if closer { r } else { l })
            }
            (l, r) => l.or(r),
        }
    };
    let (event_id, origin_server_ts) =
        best.ok_or_else(|| Error::not_found("No event found in that direction."))?;
    Ok(
        ruma::api::client::room::get_event_by_timestamp::v1::Response::new(
            event_id,
            ruma::MilliSecondsSinceUnixEpoch(
                ruma::UInt::try_from(origin_server_ts).unwrap_or(ruma::UInt::MAX),
            ),
        ),
    )
}

/// `/room_summary/{roomIdOrAlias}`, rendered as explicit JSON so every summary field is
/// present (the typed response drops default values such as a public join rule).
pub async fn room_summary(
    services: AppState,
    req: Ruma<ruma::api::client::room::get_summary::v1::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let mut via = req.body.via.clone();
    let room_id = named_room(&services, &req.body.room_id_or_alias, &mut via).await?;
    let user = req.sender.as_ref().map(|s| s.user_id.clone());
    let local = services.store.room_exists(&room_id).await?
        && !services.store.current_state(&room_id).await?.is_empty();
    let summary_json = if local {
        let accessible = match &user {
            Some(u) => services.room_accessible_to_user(&room_id, u).await?,
            None => {
                let c = services.room_summary_json(&room_id).await?;
                c.get("join_rule").and_then(Value::as_str) == Some("public")
                    || c.get("world_readable").and_then(Value::as_bool) == Some(true)
            }
        };
        if !accessible {
            return Err(Error::not_found("Room is not accessible."));
        }
        services.room_summary_json(&room_id).await?
    } else {
        if let Some(server) = room_id.server_name()
            && !via.iter().any(|s| *s == server)
        {
            via.push(server.to_owned());
        }
        let resp = services
            .federation()
            .remote_hierarchy(&via, &room_id, false)
            .await
            .map_err(|_| Error::not_found("Room is not accessible."))?;
        let mut room = resp
            .get("room")
            .cloned()
            .ok_or_else(|| Error::not_found("Room is not accessible."))?;
        if let Some(o) = room.as_object_mut() {
            o.remove("children_state");
        }
        room
    };
    let mut body = summary_json;
    if let Some(u) = &user
        && let Some(m) = services.store.get_membership(&room_id, u).await?
    {
        body["membership"] = json!(m.membership);
    }
    let mut resp = axum::Json(body).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

/// The public rooms response as explicit JSON: the typed response drops a `public` join rule
/// as a default, but clients expect it.
pub fn public_rooms_json(
    chunk: &[ruma::directory::PublicRoomsChunk],
    total: Option<UInt>,
    next_batch: Option<&str>,
    prev_batch: Option<&str>,
) -> Value {
    let rooms: Vec<Value> = chunk
        .iter()
        .map(|c| {
            let mut v = serde_json::to_value(c).unwrap_or_default();
            if v.get("join_rule").is_none() {
                v["join_rule"] = json!("public");
            }
            v
        })
        .collect();
    let mut body = json!({ "chunk": rooms });
    if let Some(t) = total {
        body["total_room_count_estimate"] = json!(t);
    }
    if let Some(n) = next_batch {
        body["next_batch"] = json!(n);
    }
    if let Some(p) = prev_batch {
        body["prev_batch"] = json!(p);
    }
    body
}
