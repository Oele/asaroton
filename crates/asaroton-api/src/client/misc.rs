//! Account data, filters, typing, receipts, read markers, presence.

use std::time::Duration;

use asaroton_service::Notification;
use asaroton_store::{Receipt, SyncStream};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomId, UInt, UserId,
    api::client as c,
    api::client::{
        config::{
            get_global_account_data, get_room_account_data, set_global_account_data,
            set_room_account_data,
        },
        filter::{create_filter, get_filter},
        presence::{get_presence, set_presence},
        read_marker::set_read_marker,
        receipt::create_receipt,
        tag::{create_tag, delete_tag, get_tags},
        typing::create_typing_event,
        user_directory::search_users,
        voip::get_turn_server_info,
    },
    events::{receipt::ReceiptThread, tag::TagName},
};
use serde_json::{Value, json};

use crate::{AppState, Error, Result, Ruma, client::rooms::raw};

pub async fn set_global_account_data(
    services: AppState,
    req: Ruma<set_global_account_data::v3::Request>,
) -> Result<set_global_account_data::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot set another user's account data."));
    }
    let ty = req.body.event_type.to_string();
    if ty == "m.fully_read" || ty == "m.push_rules" {
        return Err(Error::bad_json(format!(
            "Cannot set {ty} through this API."
        )));
    }
    let content: Value = serde_json::from_str(req.body.data.json().get())
        .map_err(|e| Error::bad_json(e.to_string()))?;
    let at = services
        .store
        .set_account_data(&sender.user_id, None, &ty, &content)
        .await?;
    // Settles whether a sync that should carry it was too early (tracker issue 56).
    tracing::debug!(user = %sender.user_id, %ty, stream = at, "global account data set");
    services.wake_when_reportable(
        SyncStream::AccountData,
        at,
        vec![Notification::User {
            user_id: sender.user_id.clone(),
        }],
    );
    Ok(set_global_account_data::v3::Response::new())
}

pub async fn set_room_account_data(
    services: AppState,
    req: Ruma<set_room_account_data::v3::Request>,
) -> Result<set_room_account_data::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot set another user's account data."));
    }
    let ty = req.body.event_type.to_string();
    if ty == "m.fully_read" {
        return Err(Error::bad_json("Cannot set m.fully_read through this API."));
    }
    let content: Value = serde_json::from_str(req.body.data.json().get())
        .map_err(|e| Error::bad_json(e.to_string()))?;
    let at = services
        .store
        .set_account_data(&sender.user_id, Some(&req.body.room_id), &ty, &content)
        .await?;
    tracing::debug!(user = %sender.user_id, room = %req.body.room_id, %ty, stream = at, "room account data set");
    services.wake_when_reportable(
        SyncStream::AccountData,
        at,
        vec![Notification::User {
            user_id: sender.user_id.clone(),
        }],
    );
    Ok(set_room_account_data::v3::Response::new())
}

pub async fn get_global_account_data(
    services: AppState,
    req: Ruma<get_global_account_data::v3::Request>,
) -> Result<get_global_account_data::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot read another user's account data."));
    }
    let ad = services
        .store
        .get_account_data(&sender.user_id, None, &req.body.event_type.to_string())
        .await?
        .ok_or_else(|| Error::not_found("Account data not found."))?;
    Ok(get_global_account_data::v3::Response::new(
        raw(&ad.content)?,
    ))
}

pub async fn get_room_account_data(
    services: AppState,
    req: Ruma<get_room_account_data::v3::Request>,
) -> Result<get_room_account_data::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot read another user's account data."));
    }
    let ad = services
        .store
        .get_account_data(
            &sender.user_id,
            Some(&req.body.room_id),
            &req.body.event_type.to_string(),
        )
        .await?
        .ok_or_else(|| Error::not_found("Account data not found."))?;
    Ok(get_room_account_data::v3::Response::new(raw(&ad.content)?))
}

/// The `tags` object of the room's `m.tag` account data; empty when the room has no tags.
async fn room_tags(
    services: &AppState,
    user_id: &UserId,
    room_id: &RoomId,
) -> Result<serde_json::Map<String, Value>> {
    let stored = services
        .store
        .get_account_data(user_id, Some(room_id), "m.tag")
        .await?;
    Ok(stored
        .and_then(|a| a.content.get("tags").and_then(Value::as_object).cloned())
        .unwrap_or_default())
}

async fn store_room_tags(
    services: &AppState,
    user_id: &UserId,
    room_id: &RoomId,
    tags: serde_json::Map<String, Value>,
) -> Result<()> {
    let at = services
        .store
        .set_account_data(user_id, Some(room_id), "m.tag", &json!({ "tags": tags }))
        .await?;
    services.wake_when_reportable(
        SyncStream::AccountData,
        at,
        vec![Notification::User {
            user_id: user_id.to_owned(),
        }],
    );
    Ok(())
}

/// `GET /_matrix/client/v3/user/{userId}/rooms/{roomId}/tags`
pub async fn get_tags(
    services: AppState,
    req: Ruma<get_tags::v3::Request>,
) -> Result<get_tags::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot read another user's tags."));
    }
    let tags = room_tags(&services, &sender.user_id, &req.body.room_id)
        .await?
        .into_iter()
        .filter_map(|(name, info)| Some((TagName::from(name), serde_json::from_value(info).ok()?)))
        .collect();
    Ok(get_tags::v3::Response::new(tags))
}

/// `PUT /_matrix/client/v3/user/{userId}/rooms/{roomId}/tags/{tag}`: the tags live in the
/// room's `m.tag` account data, which is how they reach the client's other devices over sync.
pub async fn create_tag(
    services: AppState,
    req: Ruma<create_tag::v3::Request>,
) -> Result<create_tag::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot set another user's tags."));
    }
    if req.body.tag.len() > 255 {
        return Err(Error::bad_json("Tag names are at most 255 bytes."));
    }
    let info =
        serde_json::to_value(&req.body.tag_info).map_err(|e| Error::bad_json(e.to_string()))?;
    let mut tags = room_tags(&services, &sender.user_id, &req.body.room_id).await?;
    tags.insert(req.body.tag.clone(), info);
    store_room_tags(&services, &sender.user_id, &req.body.room_id, tags).await?;
    Ok(create_tag::v3::Response::new())
}

/// `DELETE /_matrix/client/v3/user/{userId}/rooms/{roomId}/tags/{tag}`
pub async fn delete_tag(
    services: AppState,
    req: Ruma<delete_tag::v3::Request>,
) -> Result<delete_tag::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot remove another user's tags."));
    }
    let mut tags = room_tags(&services, &sender.user_id, &req.body.room_id).await?;
    if tags.remove(&req.body.tag).is_some() {
        store_room_tags(&services, &sender.user_id, &req.body.room_id, tags).await?;
    }
    Ok(delete_tag::v3::Response::new())
}

/// `DELETE /_matrix/client/unstable/org.matrix.msc3391/user/{userId}/account_data/{type}`
pub async fn delete_global_account_data(
    axum::extract::State(services): axum::extract::State<AppState>,
    headers: axum::http::HeaderMap,
    axum::extract::Path((user_id, data_type)): axum::extract::Path<(String, String)>,
) -> axum::response::Response {
    delete_account_data(&services, &headers, &user_id, None, &data_type).await
}

/// `DELETE /_matrix/client/unstable/org.matrix.msc3391/user/{userId}/rooms/{roomId}/account_data/{type}`
pub async fn delete_room_account_data(
    axum::extract::State(services): axum::extract::State<AppState>,
    headers: axum::http::HeaderMap,
    axum::extract::Path((user_id, room_id, data_type)): axum::extract::Path<(
        String,
        String,
        String,
    )>,
) -> axum::response::Response {
    delete_account_data(&services, &headers, &user_id, Some(&room_id), &data_type).await
}

async fn delete_account_data(
    services: &AppState,
    headers: &axum::http::HeaderMap,
    user_id: &str,
    room_id: Option<&str>,
    data_type: &str,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match delete_account_data_inner(services, headers, user_id, room_id, data_type).await {
        Ok(()) => {
            let mut resp = axum::Json(json!({})).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        Err(e) => e.into_response(),
    }
}

async fn delete_account_data_inner(
    services: &AppState,
    headers: &axum::http::HeaderMap,
    user_id: &str,
    room_id: Option<&str>,
    data_type: &str,
) -> Result<()> {
    let sender = crate::client::account::authenticate_headers(services, headers).await?;
    if sender.user_id != user_id {
        return Err(Error::forbidden(
            "Cannot delete another user's account data.",
        ));
    }
    if data_type == "m.fully_read" || data_type == "m.push_rules" {
        return Err(Error::bad_json(format!(
            "Cannot delete {data_type} through this API."
        )));
    }
    let room_id = room_id
        .map(ruma::OwnedRoomId::try_from)
        .transpose()
        .map_err(|_| Error::invalid_param("Invalid room ID."))?;
    if let Some(at) = services
        .store
        .delete_account_data(&sender.user_id, room_id.as_deref(), data_type)
        .await?
    {
        services.wake_when_reportable(
            SyncStream::AccountData,
            at,
            vec![Notification::User {
                user_id: sender.user_id.clone(),
            }],
        );
    }
    Ok(())
}

pub async fn create_filter(
    services: AppState,
    req: Ruma<create_filter::v3::Request>,
) -> Result<create_filter::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot create filters for another user."));
    }
    // Stored as the client sent it: the typed form drops fields it does not know, such as
    // the profile fields a sync should report (MSC4429).
    let json = match req.json()? {
        Some(raw) if raw.is_object() => raw,
        _ => serde_json::to_value(&req.body.filter).map_err(|e| Error::bad_json(e.to_string()))?,
    };
    let id = services.store.create_filter(&sender.user_id, &json).await?;
    Ok(create_filter::v3::Response::new(id.to_string()))
}

pub async fn get_filter(
    services: AppState,
    req: Ruma<get_filter::v3::Request>,
) -> Result<get_filter::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot read another user's filters."));
    }
    let id: i64 = req
        .body
        .filter_id
        .parse()
        .map_err(|_| Error::not_found("Filter not found."))?;
    let json = services
        .store
        .get_filter(&sender.user_id, id)
        .await?
        .ok_or_else(|| Error::not_found("Filter not found."))?;
    let filter = serde_json::from_value(json).map_err(|e| Error::internal(e.to_string()))?;
    Ok(get_filter::v3::Response::new(filter))
}

pub async fn typing(
    services: AppState,
    req: Ruma<create_typing_event::v3::Request>,
) -> Result<create_typing_event::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot set typing for another user."));
    }
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await?;
    match &req.body.state {
        create_typing_event::v3::Typing::Yes(info) => {
            services
                .set_typing(&req.body.room_id, &sender.user_id, true, info.timeout)
                .await;
        }
        create_typing_event::v3::Typing::No => {
            services
                .set_typing(&req.body.room_id, &sender.user_id, false, Duration::ZERO)
                .await;
        }
    }
    Ok(create_typing_event::v3::Response::new())
}

async fn store_receipt(
    services: &AppState,
    user_id: &ruma::UserId,
    room_id: &ruma::RoomId,
    receipt_type: &str,
    thread: Option<String>,
    event_id: &ruma::EventId,
) -> Result<()> {
    let at = services
        .store
        .set_receipt(Receipt {
            room_id: room_id.to_owned(),
            user_id: user_id.to_owned(),
            receipt_type: receipt_type.to_owned(),
            thread_id: thread.clone(),
            event_id: event_id.to_owned(),
            data: json!({ "ts": asaroton_store::now_ts() }),
            stream_id: 0,
        })
        .await?;
    services.wake_when_reportable(
        SyncStream::Receipts,
        at,
        vec![Notification::RoomEphemeral {
            room_id: room_id.to_owned(),
        }],
    );
    // Public receipts go to the other servers in the room.
    if receipt_type != "m.read.private"
        && let Ok(servers) = services.remote_servers_in_room(room_id).await
        && !servers.is_empty()
    {
        let mut data = json!({ "ts": asaroton_store::now_ts() });
        if let Some(t) = &thread {
            data["thread_id"] = json!(t);
        }
        services.send_edu_to(
            servers,
            json!({
                "edu_type": "m.receipt",
                "content": {
                    room_id.as_str(): {
                        receipt_type: {
                            user_id.as_str(): { "data": data, "event_ids": [event_id] }
                        }
                    }
                },
            }),
        );
    }
    Ok(())
}

pub async fn receipt(
    services: AppState,
    req: Ruma<create_receipt::v3::Request>,
) -> Result<create_receipt::v3::Response> {
    let sender = req.sender()?;
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await?;
    if !matches!(
        req.body.receipt_type,
        create_receipt::v3::ReceiptType::Read
            | create_receipt::v3::ReceiptType::ReadPrivate
            | create_receipt::v3::ReceiptType::FullyRead
    ) {
        return Err(Error::invalid_param("Unknown receipt type."));
    }
    let ty = req.body.receipt_type.to_string();
    let thread = match &req.body.thread {
        ReceiptThread::Unthreaded => None,
        ReceiptThread::Main => Some("main".to_owned()),
        ReceiptThread::Thread(id) => Some(id.to_string()),
        _ => None,
    };
    if ty == "m.fully_read" {
        let at = services
            .store
            .set_account_data(
                &sender.user_id,
                Some(&req.body.room_id),
                "m.fully_read",
                &json!({ "event_id": req.body.event_id }),
            )
            .await?;
        services.wake_when_reportable(
            SyncStream::AccountData,
            at,
            vec![Notification::User {
                user_id: sender.user_id.clone(),
            }],
        );
    } else {
        store_receipt(
            &services,
            &sender.user_id,
            &req.body.room_id,
            &ty,
            thread,
            &req.body.event_id,
        )
        .await?;
    }
    Ok(create_receipt::v3::Response::new())
}

pub async fn read_markers(
    services: AppState,
    req: Ruma<set_read_marker::v3::Request>,
) -> Result<set_read_marker::v3::Response> {
    let sender = req.sender()?;
    services
        .require_joined(&req.body.room_id, &sender.user_id)
        .await?;
    if let Some(ev) = &req.body.fully_read {
        let at = services
            .store
            .set_account_data(
                &sender.user_id,
                Some(&req.body.room_id),
                "m.fully_read",
                &json!({ "event_id": ev }),
            )
            .await?;
        services.wake_when_reportable(
            SyncStream::AccountData,
            at,
            vec![Notification::User {
                user_id: sender.user_id.clone(),
            }],
        );
    }
    if let Some(ev) = &req.body.read_receipt {
        store_receipt(
            &services,
            &sender.user_id,
            &req.body.room_id,
            "m.read",
            None,
            ev,
        )
        .await?;
    }
    if let Some(ev) = &req.body.private_read_receipt {
        store_receipt(
            &services,
            &sender.user_id,
            &req.body.room_id,
            "m.read.private",
            None,
            ev,
        )
        .await?;
    }
    Ok(set_read_marker::v3::Response::new())
}

pub async fn set_presence(
    services: AppState,
    req: Ruma<set_presence::v3::Request>,
) -> Result<set_presence::v3::Response> {
    let sender = req.sender()?;
    if sender.user_id != req.body.user_id {
        return Err(Error::forbidden("Cannot set presence for another user."));
    }
    services
        .set_presence(
            &sender.user_id,
            sender.device_id.as_deref(),
            req.body.presence.clone(),
            Some(req.body.status_msg.clone()),
        )
        .await;
    Ok(set_presence::v3::Response::new())
}

pub async fn get_presence(
    services: AppState,
    req: Ruma<get_presence::v3::Request>,
) -> Result<get_presence::v3::Response> {
    let sender = req.sender()?;
    let target = &req.body.user_id;
    if *target != sender.user_id {
        // Only users sharing a room may see each other's presence.
        let mine = services
            .store
            .rooms_for_user(&sender.user_id, "join")
            .await?;
        let theirs = services.store.rooms_for_user(target, "join").await?;
        if !mine.iter().any(|r| theirs.contains(r)) {
            return Err(Error::forbidden(
                "You are not allowed to see their presence.",
            ));
        }
    }
    let Some(entry) = services.presence.get(target) else {
        let mut resp = get_presence::v3::Response::new(ruma::presence::PresenceState::Offline);
        resp.currently_active = Some(false);
        return Ok(resp);
    };
    let mut resp = get_presence::v3::Response::new(entry.state.clone());
    resp.status_msg = entry.status_msg;
    resp.currently_active = Some(entry.state == ruma::presence::PresenceState::Online);
    let ago = (asaroton_store::now_ts() - entry.last_active_ts).max(0);
    resp.last_active_ago = Some(Duration::from_millis(ago.unsigned_abs()));
    let _ = (MilliSecondsSinceUnixEpoch::now(), UInt::from(0u32));
    Ok(resp)
}

pub async fn search_users(
    services: AppState,
    req: Ruma<search_users::v3::Request>,
) -> Result<search_users::v3::Response> {
    let sender = req.sender()?;
    let term = req.body.search_term.to_lowercase();
    let limit = usize::try_from(u64::from(req.body.limit))
        .unwrap_or(10)
        .clamp(1, 100);
    // Users who share a room with the searcher, plus everyone in public rooms.
    let mut seen = std::collections::BTreeSet::new();
    let mut results = Vec::new();
    let mut rooms = services
        .store
        .rooms_for_user(&sender.user_id, "join")
        .await?;
    for r in services.store.list_public_rooms(200, 0).await? {
        if !rooms.contains(&r.room_id) {
            rooms.push(r.room_id);
        }
    }
    'outer: for room in rooms {
        for m in services.store.members(&room, Some("join")).await? {
            if m.user_id == sender.user_id || !seen.insert(m.user_id.clone()) {
                continue;
            }
            // A local user is listed (and found) under the profile's name and picture, the
            // ones meant for everyone: a member event can carry a name for one room only,
            // which the directory must not show to the others in that room or anywhere else
            // (Complement's TestRoomSpecificUsername*). Of a remote user only the member
            // events are known.
            let profile = if services.is_local(&m.user_id) {
                services.store.get_user(&m.user_id).await?
            } else {
                None
            };
            let (display_name, avatar_url) = match profile {
                Some(user) => (user.display_name, user.avatar_url),
                None => (m.display_name, m.avatar_url),
            };
            let name = display_name.clone().unwrap_or_default().to_lowercase();
            if m.user_id.as_str().to_lowercase().contains(&term) || name.contains(&term) {
                let mut u = search_users::v3::User::new(m.user_id.clone());
                u.display_name = display_name;
                u.avatar_url = avatar_url.map(ruma::OwnedMxcUri::from);
                results.push(u);
                if results.len() > limit {
                    break 'outer;
                }
            }
        }
    }
    let limited = results.len() > limit;
    results.truncate(limit);
    Ok(search_users::v3::Response::new(results, limited))
}

pub async fn turn_server(
    _services: AppState,
    req: Ruma<get_turn_server_info::v3::Request>,
) -> Result<get_turn_server_info::v3::Response> {
    let _ = req.sender()?;
    // No TURN server configured: the spec says to return an empty uris list.
    Ok(get_turn_server_info::v3::Response::new(
        String::new(),
        String::new(),
        Vec::new(),
        Duration::from_hours(24),
    ))
}

/// `POST /_matrix/client/v1/appservice/{appserviceId}/ping`.
pub async fn appservice_ping(
    services: AppState,
    req: Ruma<ruma::api::client::appservice::request_ping::v1::Request>,
) -> Result<ruma::api::client::appservice::request_ping::v1::Response> {
    let sender = req.sender()?;
    if sender.appservice_id.as_deref() != Some(req.body.appservice_id.as_str()) {
        return Err(Error::forbidden(
            "Only the appservice itself may ping its URL.",
        ));
    }
    let txn = req
        .body
        .transaction_id
        .as_ref()
        .map_or_else(String::new, ToString::to_string);
    let ms = services
        .federation()
        .appservice_ping(&req.body.appservice_id, &txn)
        .await?;
    Ok(
        ruma::api::client::appservice::request_ping::v1::Response::new(
            std::time::Duration::from_millis(ms),
        ),
    )
}

/// `GET /_matrix/client/v3/thirdparty/protocols`.
pub async fn thirdparty_protocols(
    services: AppState,
    req: Ruma<c::thirdparty::get_protocols::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    Ok(axum::Json(services.thirdparty_protocols().await?).into_response())
}

/// `GET /_matrix/client/v3/thirdparty/protocol/{protocol}`.
pub async fn thirdparty_protocol(
    services: AppState,
    req: Ruma<c::thirdparty::get_protocol::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    Ok(axum::Json(services.thirdparty_protocol(&req.body.protocol).await?).into_response())
}

fn fields_query(fields: &std::collections::BTreeMap<String, String>) -> Vec<(String, String)> {
    fields.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// `GET /_matrix/client/v3/thirdparty/location/{protocol}`.
pub async fn thirdparty_location(
    services: AppState,
    req: Ruma<c::thirdparty::get_location_for_protocol::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    let items = services
        .thirdparty_lookup(
            "location",
            Some(&req.body.protocol),
            &fields_query(&req.body.fields),
        )
        .await?;
    Ok(axum::Json(Value::Array(items)).into_response())
}

/// `GET /_matrix/client/v3/thirdparty/user/{protocol}`.
pub async fn thirdparty_user(
    services: AppState,
    req: Ruma<c::thirdparty::get_user_for_protocol::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    let items = services
        .thirdparty_lookup(
            "user",
            Some(&req.body.protocol),
            &fields_query(&req.body.fields),
        )
        .await?;
    Ok(axum::Json(Value::Array(items)).into_response())
}

/// `GET /_matrix/client/v3/thirdparty/location?alias=`.
pub async fn thirdparty_location_by_alias(
    services: AppState,
    req: Ruma<c::thirdparty::get_location_for_room_alias::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    let q = vec![("alias".to_owned(), req.body.alias.to_string())];
    let items = services.thirdparty_lookup("location", None, &q).await?;
    Ok(axum::Json(Value::Array(items)).into_response())
}

/// `GET /_matrix/client/v3/thirdparty/user?userid=`.
pub async fn thirdparty_user_by_id(
    services: AppState,
    req: Ruma<c::thirdparty::get_user_for_user_id::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    req.sender()?;
    let q = vec![("userid".to_owned(), req.body.userid.to_string())];
    let items = services.thirdparty_lookup("user", None, &q).await?;
    Ok(axum::Json(Value::Array(items)).into_response())
}

/// `GET /_matrix/client/v1/mutual_rooms?user_id=` (spec v1.19): rooms both users are joined to.
pub async fn mutual_rooms(
    axum::extract::State(services): axum::extract::State<AppState>,
    headers: axum::http::HeaderMap,
    axum::extract::Query(q): axum::extract::Query<std::collections::BTreeMap<String, String>>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result: Result<Value> = async {
        let token = headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(str::trim)
            .ok_or_else(Error::missing_token)?;
        let sender = services.auth.authenticate(token).await?;
        let other = q
            .get("user_id")
            .ok_or_else(|| Error::missing_param("Missing query parameter: `user_id`"))?;
        let other = ruma::OwnedUserId::try_from(other.as_str())
            .map_err(|_| Error::invalid_param("Invalid user_id."))?;
        if other == sender.user_id {
            return Err(Error::invalid_param(
                "Cannot look up mutual rooms with yourself.",
            ));
        }
        let mine: std::collections::HashSet<ruma::OwnedRoomId> = services
            .store
            .rooms_for_user(&sender.user_id, "join")
            .await?
            .into_iter()
            .collect();
        let shared: Vec<ruma::OwnedRoomId> = services
            .store
            .rooms_for_user(&other, "join")
            .await?
            .into_iter()
            .filter(|r| mine.contains(r))
            .collect();
        Ok(json!({ "joined": shared }))
    }
    .await;
    match result {
        Ok(v) => {
            let mut resp = axum::Json(v).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        Err(e) => e.into_response(),
    }
}
