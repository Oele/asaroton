//! Server-Server API handlers.

use std::collections::HashMap;

use asaroton_federation::{event_for_servers, notary::NotaryQuery};
use asaroton_service::whole_states::StatePlace;
use axum::{
    Json, Router,
    extract::State,
    response::{IntoResponse, Response},
};
use ruma::{
    CanonicalJsonObject, MilliSecondsSinceUnixEpoch, OwnedEventId, RoomVersionId, UInt,
    api::federation::{
        authenticated_media as fed_media,
        authorization::get_event_authorization,
        backfill::get_backfill,
        device::get_devices,
        directory::{get_public_rooms, get_public_rooms_filtered},
        discovery::{get_remote_server_keys, get_remote_server_keys_batch, get_server_version},
        event::{get_event, get_missing_events, get_room_state, get_room_state_ids},
        keys::{claim_keys, get_keys},
        membership::{
            create_invite, create_join_event, create_knock_event, create_leave_event,
            prepare_join_event, prepare_knock_event, prepare_leave_event,
        },
        query::{get_profile_information, get_room_information},
        transactions::send_transaction_message,
    },
    room_version_rules::RoomVersionRules,
};
use serde_json::{Value, json};

use crate::{AppState, Error, Result, Ruma, extract::RumaResponse, route, router::route_raw};

/// Register every server-server endpoint.
pub fn routes(router: Router<AppState>) -> Router<AppState> {
    let r = router;
    let r = r
        .route("/_matrix/key/v2/server", axum::routing::get(server_keys))
        .route("/_matrix/key/v2/server/", axum::routing::get(server_keys))
        .route(
            "/_matrix/key/v2/server/{key_id}",
            axum::routing::get(server_keys),
        );
    let r = route::<get_server_version::v1::Request, _, _>(r, version);
    let r = route::<get_remote_server_keys::v2::Request, _, _>(r, notary_query_single);
    let r = route::<get_remote_server_keys_batch::v2::Request, _, _>(r, notary_query_batch);
    let r = route::<send_transaction_message::v1::Request, _, _>(r, send_transaction);
    let r = route::<prepare_join_event::v1::Request, _, _>(r, make_join);
    let r = route_raw::<create_join_event::v2::Request, _, _>(r, &[], send_join_v2);
    // v1 send_join/send_leave: same request shape, response wrapped in `[200, body]`.
    let r = r
        .route(
            "/_matrix/federation/v1/send_join/{room_id}/{event_id}",
            axum::routing::put(send_join_v1_handler),
        )
        .route(
            "/_matrix/federation/v1/send_leave/{room_id}/{event_id}",
            axum::routing::put(send_leave_v1_handler),
        );
    let r = route::<prepare_leave_event::v1::Request, _, _>(r, make_leave);
    let r = route::<create_leave_event::v2::Request, _, _>(r, send_leave_v2);
    let r = route::<prepare_knock_event::v1::Request, _, _>(r, make_knock);
    let r = route::<create_knock_event::v1::Request, _, _>(r, send_knock);
    let r = route::<create_invite::v2::Request, _, _>(r, invite_v2);
    let r = r.route(
        "/_matrix/federation/v1/invite/{room_id}/{event_id}",
        axum::routing::put(invite_v1_handler),
    );
    let r = route::<get_event::v1::Request, _, _>(r, event);
    let r = route_raw::<get_room_state::v1::Request, _, _>(r, &[], state);
    let r = route_raw::<get_room_state_ids::v1::Request, _, _>(r, &[], state_ids);
    let r = route::<get_backfill::v1::Request, _, _>(r, backfill);
    let r = route::<get_missing_events::v1::Request, _, _>(r, missing_events);
    let r = route::<get_event_authorization::v1::Request, _, _>(r, event_auth);
    let r = route::<get_profile_information::v1::Request, _, _>(r, query_profile);
    let r = route::<get_room_information::v1::Request, _, _>(r, query_directory);
    let r = route::<get_devices::v1::Request, _, _>(r, user_devices);
    let r = route::<get_keys::v1::Request, _, _>(r, user_keys_query);
    let r = route::<claim_keys::v1::Request, _, _>(r, user_keys_claim);
    let r = r.route(
        "/_matrix/federation/v1/publicRooms",
        axum::routing::get(public_rooms_handler).post(public_rooms_filtered_handler),
    );
    let r = route::<ruma::api::federation::event::get_event_by_timestamp::v1::Request, _, _>(
        r,
        timestamp_to_event,
    );
    let r = r.route(
        "/_matrix/federation/v1/hierarchy/{room_id}",
        axum::routing::get(hierarchy_handler),
    );
    // MatrixRTC over LiveKit (MSC4195) and the OpenID userinfo exchange behind its legacy flow.
    let r = r
        .route(
            asaroton_service::rtc::FEDERATION_GET_TOKEN_PATH,
            axum::routing::post(crate::client::rtc::federation_get_token),
        )
        .route(
            asaroton_service::rtc::FEDERATION_GET_TOKEN_STABLE_PATH,
            axum::routing::post(crate::client::rtc::federation_get_token),
        );
    let r = route_raw::<ruma::api::federation::openid::get_openid_userinfo::v1::Request, _, _>(
        r,
        &[],
        openid_userinfo,
    );
    // Media responses are hand-built multipart bodies, so these bypass the typed route helper.
    r.route(
        "/_matrix/federation/v1/media/download/{media_id}",
        axum::routing::get(media_download_handler),
    )
    .route(
        "/_matrix/federation/v1/media/thumbnail/{media_id}",
        axum::routing::get(media_thumbnail_handler),
    )
}

async fn media_download_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<fed_media::get_content::v1::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match media_download(state, req).await {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

async fn media_thumbnail_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<fed_media::get_content_thumbnail::v1::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match media_thumbnail(state, req).await {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

// ---------------------------------------------------------------- media

/// The `multipart/mixed` body of an authenticated-media response: an empty JSON metadata part
/// followed by the file, terminated with a closing boundary. A stored file is streamed from
/// disk (tracker #156).
fn multipart_media_response(
    media: asaroton_service::media::ServedMedia,
) -> axum::response::Response {
    use futures::StreamExt;
    use rand::{Rng, distr::Alphanumeric};
    let asaroton_service::media::ServedMedia {
        body,
        content_type,
        filename,
    } = media;
    let boundary: String = rand::rng()
        .sample_iter(&Alphanumeric)
        .take(30)
        .map(char::from)
        .collect();
    let disposition = ruma::http_headers::ContentDisposition::new(
        ruma::http_headers::ContentDispositionType::Attachment,
    )
    .with_filename(filename);
    let head = format!(
        "--{boundary}\r\nContent-Type: application/json\r\n\r\n{{}}\r\n\
         --{boundary}\r\nContent-Type: {content_type}\r\nContent-Disposition: {disposition}\r\n\r\n"
    );
    let tail = format!("\r\n--{boundary}--\r\n");
    let (file, len) = crate::client::media::media_body(body);
    let total = len
        .saturating_add(head.len() as u64)
        .saturating_add(tail.len() as u64);
    let stream = futures::stream::once(async move { Ok(bytes::Bytes::from(head)) })
        .chain(file.into_data_stream())
        .chain(futures::stream::once(async move {
            Ok(bytes::Bytes::from(tail))
        }));
    let mut resp = axum::response::Response::new(axum::body::Body::from_stream(stream));
    let headers = resp.headers_mut();
    if let Ok(value) = http::HeaderValue::from_str(&format!("multipart/mixed; boundary={boundary}"))
    {
        headers.insert(http::header::CONTENT_TYPE, value);
    }
    headers.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(total));
    crate::extract::add_cors(headers);
    resp
}

pub async fn media_download(
    app: AppState,
    req: Ruma<fed_media::get_content::v1::Request>,
) -> Result<axum::response::Response> {
    let _ = req.origin()?;
    let media = app
        .serve_media(app.server_name(), &req.body.media_id, req.body.timeout_ms)
        .await?;
    Ok(multipart_media_response(media))
}

pub async fn media_thumbnail(
    app: AppState,
    req: Ruma<fed_media::get_content_thumbnail::v1::Request>,
) -> Result<axum::response::Response> {
    let _ = req.origin()?;
    let method = req
        .body
        .method
        .as_ref()
        .map_or("scale", |m| m.as_str())
        .to_owned();
    let width = u32::try_from(u64::from(req.body.width)).unwrap_or(u32::MAX);
    let height = u32::try_from(u64::from(req.body.height)).unwrap_or(u32::MAX);
    let file = app
        .get_thumbnail(
            app.server_name(),
            &req.body.media_id,
            width,
            height,
            &method,
            req.body.timeout_ms,
        )
        .await?;
    Ok(multipart_media_response(file.into()))
}

fn fed_err(e: asaroton_federation::Error) -> Error {
    Error::Service(e.into())
}

async fn rules_for(app: &AppState, room_id: &ruma::RoomId) -> Result<RoomVersionRules> {
    let room = app
        .store
        .get_room(room_id)
        .await?
        .ok_or_else(|| Error::not_found("This room is not known to this server."))?;
    Ok(asaroton_core::room_version::rules(&room.room_version)?)
}

/// Deny unless `origin` currently has a member in the room. The room's server ACL has been
/// applied by then ([`Ruma`], for every request with a room in its path).
async fn require_in_room(
    app: &AppState,
    origin: &ruma::ServerName,
    room_id: &ruma::RoomId,
) -> Result<()> {
    if app.store.server_in_room(room_id, origin).await? {
        Ok(())
    } else {
        Err(Error::forbidden("Your server is not in this room."))
    }
}

/// `GET /_matrix/federation/v1/openid/userinfo`. Not ruma's response type, which leaves out what
/// the token is for.
pub async fn openid_userinfo(
    app: AppState,
    req: Ruma<ruma::api::federation::openid::get_openid_userinfo::v1::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let owner = app.openid_userinfo(&req.body.access_token).await?;
    let mut resp = axum::Json(owner).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

// ---------------------------------------------------------------- discovery

pub async fn server_keys(State(app): State<AppState>) -> axum::response::Response {
    let Ok(fed) = app.fed() else {
        return Error::not_found("Federation is disabled.").into_response();
    };
    match fed.our_server_keys().await {
        Ok(keys) => Json(asaroton_core::canonical::to_json_value(keys)).into_response(),
        Err(e) => fed_err(e).into_response(),
    }
}

pub async fn version(
    _app: AppState,
    _req: Ruma<get_server_version::v1::Request>,
) -> Result<get_server_version::v1::Response> {
    let mut resp = get_server_version::v1::Response::new();
    let mut server = get_server_version::v1::Server::new();
    server.name = Some("asaroton".to_owned());
    server.version = Some(env!("CARGO_PKG_VERSION").to_owned());
    resp.server = Some(server);
    Ok(resp)
}

pub async fn notary_query_single(
    app: AppState,
    req: Ruma<get_remote_server_keys::v2::Request>,
) -> Result<get_remote_server_keys::v2::Response> {
    let fed = app.fed()?;
    let query = NotaryQuery {
        server: req.body.server_name,
        key_ids: Vec::new(),
        valid_until: millis(req.body.minimum_valid_until_ts),
    };
    let keys = fed.notary_answer_for(query).await.map_err(fed_err)?;
    Ok(get_remote_server_keys::v2::Response::new(keys))
}

pub async fn notary_query_batch(
    app: AppState,
    req: Ruma<get_remote_server_keys_batch::v2::Request>,
) -> Result<get_remote_server_keys_batch::v2::Response> {
    let fed = app.fed()?;
    let queries = req.body.server_keys.into_iter().map(|(server, criteria)| {
        let valid_until = criteria
            .values()
            .filter_map(|c| c.minimum_valid_until_ts)
            .map(millis)
            .max()
            // The field is optional; without it the notary's current time counts, so that
            // a cached document that has run out is refreshed before it is handed out.
            .unwrap_or_else(asaroton_store::now_ts);
        NotaryQuery {
            server,
            key_ids: criteria.keys().map(ToString::to_string).collect(),
            valid_until,
        }
    });
    let keys = fed
        .notary_answer(queries.collect())
        .await
        .map_err(fed_err)?;
    Ok(get_remote_server_keys_batch::v2::Response::new(keys))
}

fn millis(ts: MilliSecondsSinceUnixEpoch) -> i64 {
    i64::try_from(u64::from(ts.0)).unwrap_or(0)
}

// ---------------------------------------------------------------- transactions

pub async fn send_transaction(
    app: AppState,
    mut req: Ruma<send_transaction_message::v1::Request>,
) -> Result<send_transaction_message::v1::Response> {
    let origin = req.origin()?.clone();
    let pdus = req.body.pdus.iter().map(|pdu| pdu.get().len());
    let edus = req.body.edus.iter().map(|edu| edu.json().get().len());
    let held = pdus.chain(edus).sum();
    req.holds(held);
    let fed = app.fed()?;
    fed.handle_transaction(&origin, req.body)
        .await
        .map_err(fed_err)
}

// ---------------------------------------------------------------- membership

pub async fn make_join(
    app: AppState,
    req: Ruma<prepare_join_event::v1::Request>,
) -> Result<prepare_join_event::v1::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let (version, template) = fed
        .make_join(&origin, &req.body.room_id, &req.body.user_id, &req.body.ver)
        .await
        .map_err(fed_err)?;
    let mut resp = prepare_join_event::v1::Response::new(
        serde_json::value::to_raw_value(&template).map_err(|e| Error::internal(e.to_string()))?,
    );
    resp.room_version = Some(version);
    Ok(resp)
}

/// The membership event in a request's body. What is no JSON object, or has a number that an event
/// may not have, is the other server's mistake. The event is in no room yet and this server passes
/// it on: one that is nested deeper than those of our own users is not taken.
fn event_in(raw: &serde_json::value::RawValue) -> Result<CanonicalJsonObject> {
    use asaroton_core::canonical::{MAX_LEVELS, levels};
    if levels(raw.get().as_bytes()) > MAX_LEVELS + 1 {
        return Err(Error::bad_json("The event is nested too deep."));
    }
    asaroton_federation::receive::event_object(raw.get()).map_err(|e| match e {
        asaroton_federation::Error::Rejected(why) => Error::matrix(
            ruma::api::error::ErrorKind::TooLarge,
            http::StatusCode::PAYLOAD_TOO_LARGE,
            why,
        ),
        e => Error::bad_json(e.to_string()),
    })
}

/// The event sent to `send_join`/`send_leave`/`send_knock` must be a membership event of the
/// given kind for its own sender; anything else is a client error.
fn check_membership_shape(raw: &CanonicalJsonObject, membership: &str) -> Result<()> {
    let get = |k: &str| raw.get(k).and_then(|v| v.as_str()).map(str::to_owned);
    let actual = raw
        .get("content")
        .and_then(|c| c.as_object())
        .and_then(|c| c.get("membership"))
        .and_then(|m| m.as_str())
        .map(str::to_owned);
    if get("type").as_deref() != Some("m.room.member")
        || actual.as_deref() != Some(membership)
        || get("state_key").is_none()
        || get("state_key") != get("sender")
    {
        return Err(Error::bad_json(format!(
            "Not a {membership} membership event."
        )));
    }
    Ok(())
}

pub async fn send_join_v2(
    app: AppState,
    req: Ruma<create_join_event::v2::Request>,
) -> Result<Response> {
    let (room_state, _place) = send_join(app, req).await?;
    Ok(RumaResponse(create_join_event::v2::Response::new(room_state)).into_response())
}

/// The state of the room for who joins, with its place: until the answer is written.
async fn send_join(
    app: AppState,
    req: Ruma<create_join_event::v2::Request>,
) -> Result<(create_join_event::v2::RoomState, StatePlace)> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let raw = event_in(&req.body.pdu)?;
    check_membership_shape(&raw, "join")?;
    fed.send_join(&origin, &req.body.room_id, raw, req.body.omit_members)
        .await
        .map_err(fed_err)
}

async fn send_join_v1_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    mut req: Ruma<create_join_event::v2::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    // v1 has no partial state: its answer has nowhere to say that members were left out.
    req.body.omit_members = false;
    match send_join(state, req).await {
        Ok((room_state, _place)) => {
            let mut r = axum::Json((200, room_state)).into_response();
            crate::extract::add_cors(r.headers_mut());
            r
        }
        Err(e) => e.into_response(),
    }
}

async fn send_leave_v1_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<create_leave_event::v2::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match send_leave_v2(state, req).await {
        Ok(_) => {
            let mut r = axum::Json(serde_json::json!([200, {}])).into_response();
            crate::extract::add_cors(r.headers_mut());
            r
        }
        Err(e) => e.into_response(),
    }
}

pub async fn make_leave(
    app: AppState,
    req: Ruma<prepare_leave_event::v1::Request>,
) -> Result<prepare_leave_event::v1::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let (version, template) = fed
        .make_leave(&origin, &req.body.room_id, &req.body.user_id)
        .await
        .map_err(fed_err)?;
    Ok(prepare_leave_event::v1::Response::new(
        Some(version),
        serde_json::value::to_raw_value(&template).map_err(|e| Error::internal(e.to_string()))?,
    ))
}

pub async fn send_leave_v2(
    app: AppState,
    req: Ruma<create_leave_event::v2::Request>,
) -> Result<create_leave_event::v2::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let raw = event_in(&req.body.pdu)?;
    check_membership_shape(&raw, "leave")?;
    fed.send_leave(&origin, &req.body.room_id, raw)
        .await
        .map_err(fed_err)?;
    Ok(create_leave_event::v2::Response::new())
}

pub async fn make_knock(
    app: AppState,
    req: Ruma<prepare_knock_event::v1::Request>,
) -> Result<prepare_knock_event::v1::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let (version, template) = fed
        .make_knock(&origin, &req.body.room_id, &req.body.user_id, &req.body.ver)
        .await
        .map_err(fed_err)?;
    Ok(prepare_knock_event::v1::Response::new(
        version,
        serde_json::value::to_raw_value(&template).map_err(|e| Error::internal(e.to_string()))?,
    ))
}

pub async fn send_knock(
    app: AppState,
    req: Ruma<create_knock_event::v1::Request>,
) -> Result<create_knock_event::v1::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let raw = event_in(&req.body.pdu)?;
    check_membership_shape(&raw, "knock")?;
    let stripped = fed
        .send_knock(&origin, &req.body.room_id, raw)
        .await
        .map_err(fed_err)?;
    let state = stripped
        .iter()
        .filter_map(|v| serde_json::from_value(v.clone()).ok())
        .collect();
    Ok(create_knock_event::v1::Response::new(state))
}

pub async fn invite_v2(
    app: AppState,
    req: Ruma<create_invite::v2::Request>,
) -> Result<create_invite::v2::Response> {
    let origin = req.origin()?.clone();
    let fed = app.fed()?;
    let raw = event_in(&req.body.event)?;
    // Absent and empty stripped state differ: only a present list is validated.
    let json = req.json()?;
    let stripped: Option<Vec<Value>> =
        json.as_ref()
            .and_then(|j| j.get("invite_room_state"))
            .map(|_| {
                req.body
                    .invite_room_state
                    .iter()
                    .filter_map(|s| serde_json::to_value(s).ok())
                    .collect()
            });
    let signed = fed
        .receive_invite(
            &origin,
            &req.body.room_id,
            &req.body.room_version,
            raw,
            stripped,
        )
        .await
        .map_err(fed_err)?;
    Ok(create_invite::v2::Response::new(
        serde_json::value::to_raw_value(&asaroton_core::canonical::to_json_value(signed))
            .map_err(|e| Error::internal(e.to_string()))?,
    ))
}

/// v1, for rooms of version 1 and 2: the body is the event, and the answer is wrapped in
/// `[200, body]`. Ruma's request type for it wants an `origin`, which not every event has, and
/// leaves out the hashes and signatures; that of `send_leave` is the one with an event as body.
async fn invite_v1_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<create_leave_event::v2::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result = async {
        let origin = req.origin()?.clone();
        let raw = event_in(&req.body.pdu)?;
        let signed = state
            .fed()?
            .receive_invite_v1(&origin, &req.body.room_id, raw)
            .await
            .map_err(fed_err)?;
        let event = asaroton_core::canonical::to_json_value(signed);
        let mut resp = axum::Json(json!([200, { "event": event }])).into_response();
        crate::extract::add_cors(resp.headers_mut());
        Ok::<_, Error>(resp)
    }
    .await;
    match result {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

// ---------------------------------------------------------------- events & state

pub async fn event(
    app: AppState,
    req: Ruma<get_event::v1::Request>,
) -> Result<get_event::v1::Response> {
    let origin = req.origin()?.clone();
    let ev = app
        .store
        .get_event(&req.body.event_id)
        .await?
        .ok_or_else(|| Error::not_found("This server has no record of that event."))?;
    let room_id = ev.pdu.room_id().to_owned();
    // The path names no room, so the request itself was not checked against the server ACL.
    crate::extract::require_server_allowed(&app, &room_id, &origin).await?;
    require_in_room(&app, &origin, &room_id).await?;
    let rules = rules_for(&app, &room_id).await?;
    // The same history-visibility rule as backfill and get_missing_events: an event the
    // origin's users may not see goes out redacted (tracker #98).
    let pdu = filter_visible_to_server(&app, &origin, vec![ev], &rules)
        .await?
        .pop()
        .ok_or_else(|| Error::not_found("This server has no record of that event."))?;
    Ok(get_event::v1::Response::new(
        app.config.server_name.clone(),
        ruma::MilliSecondsSinceUnixEpoch::now(),
        event_for_servers(&pdu, &rules).ok_or_else(|| Error::internal("serialising event"))?,
    ))
}

async fn state_and_auth_at(
    app: &AppState,
    room_id: &ruma::RoomId,
    event_id: &ruma::EventId,
) -> Result<(Vec<OwnedEventId>, Vec<OwnedEventId>)> {
    let ev = app
        .store
        .get_event(event_id)
        .await?
        .ok_or_else(|| Error::not_found("This server has no record of that event."))?;
    if ev.pdu.room_id() != room_id {
        return Err(Error::not_found("Event not in room."));
    }
    let Some(group) = ev.state_group else {
        return Err(Error::not_found("State at this event is not known."));
    };
    // State *before* the event: for state events, their group includes themselves.
    let before = if ev.pdu.is_state() {
        app.store.state_group_before(event_id).await?
    } else {
        Some(group)
    };
    let entries = match before {
        Some(g) => app.store.state_at_group(g).await?,
        None if ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomCreate => Vec::new(),
        // An earlier version did not keep the state before an event with several prev events.
        None => return Err(Error::not_found("State at this event is not known.")),
    };
    let state_ids: Vec<OwnedEventId> = entries.into_iter().map(|e| e.event_id).collect();
    let state_ids = only_in_room(app, room_id, state_ids).await?;
    // Also what is in the state itself, when another event cites it: the specification has the
    // whole chain in the answer.
    let chain = app.store.auth_chain(&state_ids).await?;
    let chain = only_in_room(app, room_id, chain).await?;
    Ok((state_ids, chain))
}

/// The given events that are events of the room. What is served for a room never holds
/// another room's events, whatever links the store holds (tracker #142: events linked into
/// other rooms carried their state, history and auth chains out).
async fn only_in_room(
    app: &AppState,
    room_id: &ruma::RoomId,
    ids: Vec<OwnedEventId>,
) -> Result<Vec<OwnedEventId>> {
    let in_room: std::collections::HashSet<OwnedEventId> = app
        .store
        .rooms_of_events(&ids)
        .await?
        .into_iter()
        .filter(|(_, room)| room == room_id)
        .map(|(id, _)| id)
        .collect();
    Ok(ids.into_iter().filter(|id| in_room.contains(id)).collect())
}

pub async fn state(app: AppState, req: Ruma<get_room_state::v1::Request>) -> Result<Response> {
    let origin = req.origin()?.clone();
    let room_id = &req.body.room_id;
    require_in_room(&app, &origin, room_id).await?;
    let rules = rules_for(&app, room_id).await?;
    // Until the answer is written.
    let _place = app
        .services
        .state_place_for_answer(room_id, &origin)
        .await?;
    let (state_ids, chain_ids) = state_and_auth_at(&app, room_id, &req.body.event_id).await?;
    let fed = app.fed()?;
    let chain = fed
        .chain_for_servers(room_id, "state", &chain_ids, &rules)
        .await
        .map_err(fed_err)?;
    let state = fed
        .events_for_servers(&state_ids, &rules)
        .await
        .map_err(fed_err)?;
    Ok(RumaResponse(get_room_state::v1::Response::new(chain, state)).into_response())
}

pub async fn state_ids(
    app: AppState,
    req: Ruma<get_room_state_ids::v1::Request>,
) -> Result<Response> {
    let origin = req.origin()?.clone();
    let room_id = &req.body.room_id;
    require_in_room(&app, &origin, room_id).await?;
    let _place = app
        .services
        .state_place_for_answer(room_id, &origin)
        .await?;
    let (state_ids, chain_ids) = state_and_auth_at(&app, room_id, &req.body.event_id).await?;
    let answer = get_room_state_ids::v1::Response::new(chain_ids, state_ids);
    Ok(RumaResponse(answer).into_response())
}

pub async fn backfill(
    app: AppState,
    req: Ruma<get_backfill::v1::Request>,
) -> Result<get_backfill::v1::Response> {
    let origin = req.origin()?.clone();
    require_in_room(&app, &origin, &req.body.room_id).await?;
    let rules = rules_for(&app, &req.body.room_id).await?;
    let limit = usize::try_from(u64::from(req.body.limit))
        .unwrap_or(100)
        .clamp(1, 100);
    let events = app
        .store
        .backfill_from(&req.body.room_id, &req.body.v, limit)
        .await?;
    let events = filter_visible_to_server(&app, &origin, events, &rules).await?;
    Ok(get_backfill::v1::Response::new(
        app.config.server_name.clone(),
        ruma::MilliSecondsSinceUnixEpoch::now(),
        events
            .iter()
            .filter_map(|e| event_for_servers(e, &rules))
            .collect(),
    ))
}

pub async fn missing_events(
    app: AppState,
    req: Ruma<get_missing_events::v1::Request>,
) -> Result<get_missing_events::v1::Response> {
    let origin = req.origin()?.clone();
    require_in_room(&app, &origin, &req.body.room_id).await?;
    let rules = rules_for(&app, &req.body.room_id).await?;
    let limit = usize::try_from(u64::from(req.body.limit))
        .unwrap_or(10)
        .clamp(1, 20);
    let min_depth = i64::try_from(u64::from(req.body.min_depth)).unwrap_or(0);
    let mut events = app
        .store
        .missing_events_between(
            &req.body.room_id,
            &req.body.earliest_events,
            &req.body.latest_events,
            limit,
            min_depth,
        )
        .await?;
    // Oldest first, so the receiver can process each event after its prev events.
    events.sort_by(|a, b| {
        a.pdu
            .depth()
            .cmp(&b.pdu.depth())
            .then(a.stream_ordering.cmp(&b.stream_ordering))
    });
    let events = filter_visible_to_server(&app, &origin, events, &rules).await?;
    Ok(get_missing_events::v1::Response::new(
        events
            .iter()
            .filter_map(|e| event_for_servers(e, &rules))
            .collect(),
    ))
}

pub async fn event_auth(
    app: AppState,
    req: Ruma<get_event_authorization::v1::Request>,
) -> Result<get_event_authorization::v1::Response> {
    let origin = req.origin()?.clone();
    require_in_room(&app, &origin, &req.body.room_id).await?;
    // The event must be in the room the origin was checked for, or a server in any room could
    // read the auth chain of an event in another (tracker #98).
    let ev = app
        .store
        .get_event(&req.body.event_id)
        .await?
        .ok_or_else(|| Error::not_found("This server has no record of that event."))?;
    if ev.pdu.room_id() != req.body.room_id {
        return Err(Error::not_found("Event not in room."));
    }
    let rules = rules_for(&app, &req.body.room_id).await?;
    let mut chain_ids = app
        .store
        .auth_chain(std::slice::from_ref(&req.body.event_id))
        .await?;
    // Room v12: the create event is implied by the room ID rather than listed in auth_events.
    if !rules.event_format.allow_room_create_in_auth_events
        && let Ok(create_id) = asaroton_core::pdu::create_event_id_for_room(&req.body.room_id)
        && !chain_ids.contains(&create_id)
    {
        chain_ids.push(create_id);
    }
    let chain_ids = only_in_room(&app, &req.body.room_id, chain_ids).await?;
    let chain = app
        .fed()?
        .chain_for_servers(&req.body.room_id, "event_auth", &chain_ids, &rules)
        .await
        .map_err(fed_err)?;
    Ok(get_event_authorization::v1::Response::new(chain))
}

// ---------------------------------------------------------------- queries

pub async fn query_profile(
    app: AppState,
    req: Ruma<get_profile_information::v1::Request>,
) -> Result<get_profile_information::v1::Response> {
    let _ = req.origin()?;
    if !app.is_local(&req.body.user_id) {
        return Err(Error::not_found("User is not on this server."));
    }
    let user = app
        .local_account(&req.body.user_id)
        .await?
        .ok_or_else(|| Error::not_found("This server has no profile for that account."))?;
    let wanted = req.body.field.as_ref().map(ToString::to_string);
    let include = |f: &str| wanted.as_deref().is_none_or(|w| w == f);
    let mut data = ruma::profile::UserProfile::new();
    if include("displayname")
        && let Some(name) = user.display_name
    {
        data.set("displayname".to_owned(), json!(name));
    }
    if include("avatar_url")
        && let Some(url) = user.avatar_url
    {
        data.set("avatar_url".to_owned(), json!(url));
    }
    for (k, v) in user.profile_fields {
        if include(&k) {
            data.set(k, v);
        }
    }
    let mut resp = get_profile_information::v1::Response::new();
    resp.data = data;
    Ok(resp)
}

pub async fn query_directory(
    app: AppState,
    req: Ruma<get_room_information::v1::Request>,
) -> Result<get_room_information::v1::Response> {
    let _ = req.origin()?;
    if req.body.room_alias.server_name() != app.server_name() {
        return Err(Error::not_found("Alias is not on this server."));
    }
    let alias = app
        .local_alias(&req.body.room_alias)
        .await?
        .ok_or_else(|| Error::not_found("Room alias not found."))?;
    let servers = app.store.servers_in_room(&alias.room_id).await?;
    Ok(get_room_information::v1::Response::new(
        alias.room_id,
        servers,
    ))
}

pub async fn user_devices(
    app: AppState,
    req: Ruma<get_devices::v1::Request>,
) -> Result<get_devices::v1::Response> {
    let _ = req.origin()?;
    if !app.is_local(&req.body.user_id) {
        return Err(Error::not_found("User is not on this server."));
    }
    // The position is read before the devices: a server that takes this answer as its
    // starting point then holds every change up to it.
    let stream = app.store.stream_positions().await?.device_lists;
    let mut resp = get_devices::v1::Response::new(
        req.body.user_id.clone(),
        UInt::try_from(stream.max(0)).unwrap_or(UInt::MAX),
    );
    for (device_id, keys) in app.store.all_device_keys(&req.body.user_id).await? {
        // With the owner's cross-signing signatures: the caller caches what it gets here.
        let keys = app
            .device_keys_with_signatures(&req.body.user_id, &device_id, keys)
            .await?;
        let raw: ruma::serde::Raw<ruma::encryption::DeviceKeys> = crate::client::rooms::raw(&keys)?;
        let mut d = get_devices::v1::UserDevice::new(device_id.clone(), raw);
        d.device_display_name = app
            .store
            .get_device(&req.body.user_id, &device_id)
            .await?
            .and_then(|d| app.device_name_for_servers(d));
        resp.devices.push(d);
    }
    if let Some(k) = app
        .master_key_with_signatures(&req.body.user_id, None)
        .await?
    {
        resp.master_key = Some(crate::client::rooms::raw(&k)?);
    }
    if let Some(k) = app
        .store
        .get_cross_signing_key(&req.body.user_id, "self_signing")
        .await?
    {
        resp.self_signing_key = Some(crate::client::rooms::raw(&k)?);
    }
    Ok(resp)
}

pub async fn user_keys_query(
    app: AppState,
    req: Ruma<get_keys::v1::Request>,
) -> Result<get_keys::v1::Response> {
    let origin = req.origin()?.clone();
    let result = app
        .query_keys(
            &ruma::UserId::parse(format!("@_:{origin}"))
                .map_err(|e| Error::internal(e.to_string()))?,
            &req.body.device_keys,
        )
        .await?;
    let mut device_keys = std::collections::BTreeMap::new();
    for (user, devices) in result.device_keys {
        let mut per = std::collections::BTreeMap::new();
        for (d, v) in devices {
            per.insert(d, crate::client::rooms::raw(&v)?);
        }
        device_keys.insert(user, per);
    }
    let mut resp = get_keys::v1::Response::new(device_keys);
    for (user, k) in result.master_keys {
        resp.master_keys
            .insert(user, crate::client::rooms::raw(&k)?);
    }
    for (user, k) in result.self_signing_keys {
        resp.self_signing_keys
            .insert(user, crate::client::rooms::raw(&k)?);
    }
    Ok(resp)
}

pub async fn user_keys_claim(
    app: AppState,
    req: Ruma<claim_keys::v1::Request>,
) -> Result<claim_keys::v1::Response> {
    let _ = req.origin()?;
    let wanted: std::collections::BTreeMap<
        ruma::OwnedUserId,
        std::collections::BTreeMap<ruma::OwnedDeviceId, String>,
    > = req
        .body
        .one_time_keys
        .iter()
        .map(|(u, devs)| {
            (
                u.clone(),
                devs.iter()
                    .map(|(d, alg)| (d.clone(), alg.to_string()))
                    .collect(),
            )
        })
        .collect();
    let claimed = app.claim_keys(&wanted).await?;
    let mut out = std::collections::BTreeMap::new();
    for (user, devices) in claimed {
        let mut per_user = std::collections::BTreeMap::new();
        for (device, keys) in devices {
            let mut per_device = std::collections::BTreeMap::new();
            for (id, key) in keys {
                let id: ruma::OwnedOneTimeKeyId = id
                    .parse()
                    .map_err(|_| Error::internal("bad stored key id"))?;
                per_device.insert(id, crate::client::rooms::raw(&key)?);
            }
            per_user.insert(device, per_device);
        }
        out.insert(user, per_user);
    }
    Ok(claim_keys::v1::Response::new(out))
}

pub async fn public_rooms(
    app: AppState,
    req: Ruma<get_public_rooms::v1::Request>,
) -> Result<asaroton_service::federation_hooks::RemotePublicRooms> {
    let _ = req.origin()?;
    crate::client::rooms::local_directory_page(
        &app,
        req.body.limit,
        req.body.since.as_deref(),
        &ruma::directory::Filter::new(),
        &req.body.room_network,
    )
    .await
}

/// `POST /publicRooms`: the same directory, searched with the filter in the body.
pub async fn public_rooms_filtered(
    app: AppState,
    req: Ruma<get_public_rooms_filtered::v1::Request>,
) -> Result<asaroton_service::federation_hooks::RemotePublicRooms> {
    let _ = req.origin()?;
    crate::client::rooms::local_directory_page(
        &app,
        req.body.limit,
        req.body.since.as_deref(),
        &req.body.filter,
        &req.body.room_network,
    )
    .await
}

/// A directory page as explicit JSON (join rules included even when public).
fn public_rooms_response(
    page: Result<asaroton_service::federation_hooks::RemotePublicRooms>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match page {
        Ok(page) => {
            let body = crate::client::rooms::public_rooms_json(
                &page.chunk,
                page.total_room_count_estimate,
                page.next_batch.as_deref(),
                page.prev_batch.as_deref(),
            );
            let mut r = axum::Json(body).into_response();
            crate::extract::add_cors(r.headers_mut());
            r
        }
        Err(e) => e.into_response(),
    }
}

/// Federation `GET /publicRooms`.
async fn public_rooms_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<get_public_rooms::v1::Request>,
) -> axum::response::Response {
    public_rooms_response(public_rooms(state, req).await)
}

/// Federation `POST /publicRooms`.
async fn public_rooms_filtered_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<get_public_rooms_filtered::v1::Request>,
) -> axum::response::Response {
    public_rooms_response(public_rooms_filtered(state, req).await)
}

/// Keep `RoomVersionId` referenced for readers of this module.
#[allow(dead_code)]
fn _versions(_: RoomVersionId) {}

/// History-visibility filtering for events served to another server: an event the origin's
/// members could not see at that point is served in redacted form (as Synapse does), so the
/// receiver still gets a complete DAG. So is an event of an erased account when no user of the
/// origin had joined or been invited before the erasure (Matrix v1.10, see
/// `asaroton_service::erasure`).
async fn filter_visible_to_server(
    app: &AppState,
    origin: &ruma::ServerName,
    events: Vec<asaroton_store::StoredEvent>,
    rules: &RoomVersionRules,
) -> Result<Vec<asaroton_core::Pdu>> {
    let events = app
        .erasure_copies(asaroton_service::erasure::Viewer::Server(origin), events)
        .await?;
    let mut sight = ServerSight::new(app, origin);
    let mut out = Vec::with_capacity(events.len());
    for ev in events {
        if sight.sees(&ev).await? {
            out.push(ev.pdu);
        } else if let Ok(redacted) = asaroton_core::redaction::redact_pdu(&ev.pdu, rules, None) {
            out.push(redacted);
        }
    }
    Ok(out)
}

/// What another server may see of the events of rooms by their history visibility. What was
/// looked up for one event serves the next.
struct ServerSight<'a> {
    app: &'a AppState,
    origin: &'a ruma::ServerName,
    /// Whether the origin has a member in each room now.
    joined: HashMap<ruma::OwnedRoomId, bool>,
    /// Whether it sees what was sent in each state of a room.
    states: HashMap<asaroton_store::StateGroupId, bool>,
}

impl<'a> ServerSight<'a> {
    fn new(app: &'a AppState, origin: &'a ruma::ServerName) -> Self {
        Self {
            app,
            origin,
            joined: HashMap::new(),
            states: HashMap::new(),
        }
    }

    /// Whether the origin's members could see `ev` when it was sent. A sticky event (MSC4354)
    /// that is still sticky is seen by a server with a member in the room now, whatever the
    /// history visibility, as it is by a joined user in sync: a server that joined after it was
    /// sent and fetches it (it is named in `prev_events`, or backfilled) needs its content as
    /// much as one that had it pushed (tracker #216). Once it has expired the ordinary rules
    /// apply again.
    async fn sees(&mut self, ev: &asaroton_store::StoredEvent) -> Result<bool> {
        let now = asaroton_store::now_ts();
        if asaroton_service::rooms::relations::sticky_left(ev, now).is_some()
            && self.is_joined(ev.pdu.room_id()).await?
        {
            return Ok(true);
        }
        // A membership change is visible to the server of its subject.
        if ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomMember
            && (ev.pdu.state_key()).is_some_and(|user| self.is_of_origin(user))
        {
            return Ok(true);
        }
        let group = if ev.pdu.is_state() {
            (self.app.store.state_group_before(ev.pdu.event_id())).await?
        } else {
            ev.state_group
        };
        // The state at the event is not known: the create event, which has nothing before it,
        // or an outlier (fetched on its own, or as an auth event). Whether the origin may see an
        // outlier cannot be told, so it goes out redacted, which keeps what auth checks need; it
        // went out whole (tracker #137).
        let Some(group) = group else {
            return Ok(ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomCreate);
        };
        if let Some(seen) = self.states.get(&group) {
            return Ok(*seen);
        }
        let seen = self.sees_state(group).await?;
        self.states.insert(group, seen);
        Ok(seen)
    }

    async fn is_joined(&mut self, room_id: &ruma::RoomId) -> Result<bool> {
        if let Some(joined) = self.joined.get(room_id) {
            return Ok(*joined);
        }
        let joined = (self.app.store.server_in_room(room_id, self.origin)).await?;
        self.joined.insert(room_id.to_owned(), joined);
        Ok(joined)
    }

    fn is_of_origin(&self, user: &str) -> bool {
        (user.split_once(':')).is_some_and(|(_, server)| server == self.origin.as_str())
    }

    async fn sees_state(&self, group: asaroton_store::StateGroupId) -> Result<bool> {
        use ruma::events::StateEventType;
        let store = &self.app.store;
        // Most rooms are open to who joins later: their members are not read.
        let setting = [(StateEventType::RoomHistoryVisibility, String::new())];
        let mut visibility = "shared".to_owned();
        if let Some(entry) = (store.state_at_group_filtered(group, &setting).await?).first()
            && let Some(ev) = store.get_event(&entry.event_id).await?
            && let Ok(content) = serde_json::from_str::<Value>(ev.pdu.content().get())
            && let Some(set) = content.get("history_visibility").and_then(Value::as_str)
        {
            set.clone_into(&mut visibility);
        }
        if matches!(visibility.as_str(), "world_readable" | "shared") {
            return Ok(true);
        }
        let members: Vec<OwnedEventId> = (store.state_at_group(group).await?)
            .into_iter()
            .filter(|e| {
                e.event_type == StateEventType::RoomMember && self.is_of_origin(&e.state_key)
            })
            .map(|e| e.event_id)
            .collect();
        Ok(store.get_events(&members).await?.iter().any(|m| {
            let content = serde_json::from_str::<Value>(m.pdu.content().get()).ok();
            match content.as_ref().and_then(|c| c.get("membership")?.as_str()) {
                Some("join") => true,
                Some("invite") => visibility == "invited",
                _ => false,
            }
        }))
    }
}

async fn hierarchy_handler(
    axum::extract::State(state): axum::extract::State<AppState>,
    req: Ruma<ruma::api::federation::space::get_hierarchy::v1::Request>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let result = async {
        let origin = req.origin()?.clone();
        let body = state
            .federation_hierarchy(&origin, &req.body.room_id, req.body.suggested_only)
            .await?;
        let mut resp = axum::Json(body).into_response();
        crate::extract::add_cors(resp.headers_mut());
        Ok::<_, Error>(resp)
    }
    .await;
    match result {
        Ok(resp) => resp,
        Err(e) => e.into_response(),
    }
}

pub async fn timestamp_to_event(
    app: AppState,
    req: Ruma<ruma::api::federation::event::get_event_by_timestamp::v1::Request>,
) -> Result<ruma::api::federation::event::get_event_by_timestamp::v1::Response> {
    let origin = req.origin()?.clone();
    require_in_room(&app, &origin, &req.body.room_id).await?;
    let dir = match req.body.dir {
        ruma::api::Direction::Forward => asaroton_store::Direction::Forwards,
        ruma::api::Direction::Backward => asaroton_store::Direction::Backwards,
    };
    let ts = i64::try_from(u64::from(req.body.ts.0)).unwrap_or(i64::MAX);
    // What the server may not see is passed over, up to a number of events.
    let mut sight = ServerSight::new(&app, &origin);
    let mut nearest =
        asaroton_service::rooms::timeline::NearestFirst::new(&req.body.room_id, ts, dir, 100);
    loop {
        let page = nearest.next(&app).await?;
        if page.is_empty() {
            return Err(Error::not_found("No event found in that direction."));
        }
        for ev in page {
            if sight.sees(&ev).await? {
                return Ok(
                    ruma::api::federation::event::get_event_by_timestamp::v1::Response::new(
                        ev.pdu.event_id().to_owned(),
                        ev.pdu.origin_server_ts(),
                    ),
                );
            }
        }
    }
}
