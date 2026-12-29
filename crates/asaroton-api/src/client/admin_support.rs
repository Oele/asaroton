//! User-approved support sessions. A ticket is valid only on the small diagnostic surface
//! below, together with the same operator's live administrative credential.
use super::admin::{JsonBody, parse_room, parse_user, require_admin};
use crate::{AppState, Error, Result};
use asaroton_auth::{Sender, generate_session_id, generate_token};
use asaroton_store::{SupportRead, SupportRequest, SupportUpdate, now_ts};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// How the pages of the server look.
pub(super) const PAGE_STYLE: &str = "body{margin:3rem auto;padding:0 1.25rem;max-width:38rem;\
    font:1rem/1.6 system-ui,sans-serif;color:CanvasText;background:Canvas}\
    h1{font-size:1.75rem;line-height:1.25}\
    @media(prefers-color-scheme:dark){:root{color-scheme:dark}}";

const MAX_LIFETIME_MS: i64 = 300_000;
const SCOPE: [&str; 3] = [
    "account_id_and_display_name",
    "joined_room_ids",
    "joined_room_summary",
];

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    let operator = Router::new()
        .route(
            "/requests/{id}",
            get(operator_status).delete(operator_revoke),
        )
        .route("/requests/{id}/ticket", post(issue))
        .route("/requests/{id}/account", get(account))
        .route("/requests/{id}/rooms", get(rooms))
        .route("/requests/{id}/rooms/{room}", get(summary));
    let user = Router::new()
        .route("/review/{id}", get(review_page))
        .route("/requests", get(list))
        .route("/requests/{id}", get(user_status).delete(user_revoke))
        .route("/requests/{id}/decision", post(decide));
    r.route("/_synapse/admin/v1/users/{user_id}/login", post(begin))
        .route("/_asaroton/admin/v1/users/{user_id}/support", post(begin))
        .nest("/_asaroton/admin/v1/support", operator)
        .nest("/_asaroton/client/v1/support", user)
}

/// A link may be opened by anyone. This page never looks up an account, creates a
/// session, or changes the request. The signed-in Matrix client owns those operations.
async fn review_page(h: HeaderMap) -> Response {
    let dutch = h
        .get(header::ACCEPT_LANGUAGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split([',', ';']).next())
        .is_some_and(|tag| {
            tag.trim()
                .split('-')
                .next()
                .is_some_and(|lang| lang.eq_ignore_ascii_case("nl"))
        });
    let (lang, title, lead, action, access) = if dutch {
        (
            "nl",
            "Hulpverzoek voor je Matrix-account",
            "Beoordeel dit verzoek in je Matrix-app op een apparaat waarop je al was ingelogd toen het verzoek werd gedaan.",
            "Toont je app hulpverzoeken? Open het verzoek en controleer wie om toegang vraagt, waarom en tot wanneer. Je kunt goedkeuren, weigeren of eerder gegeven toestemming intrekken. Heeft je app deze functie nog niet, dan verloopt het verzoek vanzelf.",
            "Met je toestemming kan de beheerder je accountnaam, de ID’s van je kamers en hun basisgegevens bekijken. Je berichten vallen daarbuiten. Deze link openen geeft geen toestemming.",
        )
    } else {
        (
            "en",
            "Matrix account support request",
            "Review this request in your Matrix app on a device you were already signed in to when it was made.",
            "If your app shows support requests, open the request and check who is asking, their reason and the expiry time. You can approve, decline or revoke access. If your app does not offer support requests, the request will expire on its own.",
            "Approval lets the operator read your account name, the IDs of your joined rooms and basic room details. Your messages stay private. Opening this link does not grant access.",
        )
    };
    let page = format!(
        r#"<!doctype html><html lang="{lang}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{title}</title>
<style>{PAGE_STYLE}</style>
</head><body><main><h1>{title}</h1><p>{lead}</p><p>{action}</p><p>{access}</p></main></body></html>"#
    );
    ([
        (header::CACHE_CONTROL, "no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CONTENT_SECURITY_POLICY, "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'"),
        (header::VARY, "Accept-Language"),
    ], Html(page)).into_response()
}

fn digest(secret: &str) -> String {
    hex::encode(Sha256::digest(secret.as_bytes()))
}

fn scope(s: &AppState, request: &SupportRequest) -> Value {
    let review_url = format!(
        "{}/_asaroton/client/v1/support/review/{}",
        s.config.public_base_url.trim_end_matches('/'),
        request.request_id
    );
    let status = if request.expires_ts <= now_ts()
        && matches!(request.phase.as_str(), "pending" | "approved" | "issued")
    {
        "expired"
    } else {
        &request.phase
    };
    json!({"request_id":request.request_id,"review_url":review_url,"user_id":request.account_id,"operator":request.operator_id,
        "reason":request.reason,"scope":SCOPE,"status":status,"requested_ts":request.requested_ts,
        "expires_ts":request.expires_ts,"decided_ts":request.decided_ts,"issued_ts":request.issued_ts,
        "closed_ts":request.closed_ts,"closed_by":request.closed_by})
}

async fn require_personal(s: &AppState, actor: &Sender) -> Result<()> {
    if actor.device_id.is_none()
        || actor.appservice_id.is_some()
        || actor.is_guest
        || actor.user_id.server_name() != s.config.server_name
        || s.store
            .get_access_token(&actor.token)
            .await?
            .is_some_and(|token| token.puppets_user_id.is_some())
    {
        return Err(Error::forbidden(
            "Use a personal device session to manage support access.",
        ));
    }
    Ok(())
}

async fn operator(s: &AppState, h: &HeaderMap) -> Result<Sender> {
    let actor = require_admin(s, h).await?;
    require_personal(s, &actor).await?;
    if actor.suspended {
        return Err(Error::forbidden("The operator account is suspended."));
    }
    Ok(actor)
}

async fn user(s: &AppState, h: &HeaderMap) -> Result<Sender> {
    let token = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(Error::missing_token)?;
    let actor = s.auth.authenticate(token).await?;
    require_personal(s, &actor).await?;
    Ok(actor)
}

async fn begin(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Result<(StatusCode, Json<Value>)> {
    let actor = operator(&s, &h).await?;
    let account = parse_user(&s, &id)?;
    let target = s
        .store
        .get_user(&account)
        .await?
        .filter(|u| !u.is_guest && !u.is_locked && !u.is_deactivated && u.appservice_id.is_none())
        .ok_or_else(|| Error::not_found("No eligible local account."))?;
    if actor.user_id == target.user_id {
        return Err(Error::invalid_param(
            "Use your own session to inspect your account.",
        ));
    }
    let input = body
        .as_object()
        .ok_or_else(|| Error::bad_json("Supply a support request object."))?;
    if input
        .keys()
        .any(|k| !matches!(k.as_str(), "reason" | "valid_until_ms"))
    {
        return Err(Error::invalid_param(
            "Supported options are reason and valid_until_ms.",
        ));
    }
    let reason = match input.get("reason") {
        None => "Account support",
        Some(v) => v
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 500 && !s.chars().any(char::is_control))
            .ok_or_else(|| Error::invalid_param("Provide a short single-line support reason."))?,
    };
    let now = now_ts();
    let deadline = match input.get("valid_until_ms") {
        None => now + MAX_LIFETIME_MS,
        Some(v) => v
            .as_i64()
            .filter(|t| *t > now)
            .ok_or_else(|| {
                Error::invalid_param("The deadline must be a future timestamp in milliseconds.")
            })?
            .min(now + MAX_LIFETIME_MS),
    };
    let request = SupportRequest {
        request_id: generate_session_id(),
        account_id: account.into(),
        operator_id: actor.user_id.into(),
        operator_session: digest(&actor.token),
        reason: reason.into(),
        phase: "pending".into(),
        requested_ts: now,
        expires_ts: deadline,
        decided_ts: None,
        issued_ts: None,
        closed_ts: None,
        closed_by: None,
    };
    s.store.create_support_request(&request).await?;
    Ok((StatusCode::ACCEPTED, Json(scope(&s, &request))))
}

fn hidden() -> Error {
    Error::not_found("No matching support request for this session.")
}
async fn operator_request(
    s: &AppState,
    h: &HeaderMap,
    id: &str,
) -> Result<(Sender, SupportRequest)> {
    let actor = operator(s, h).await?;
    let r = s
        .store
        .support_request(id)
        .await?
        .filter(|r| {
            r.operator_id == actor.user_id.as_str() && r.operator_session == digest(&actor.token)
        })
        .ok_or_else(hidden)?;
    Ok((actor, r))
}
async fn user_request(s: &AppState, h: &HeaderMap, id: &str) -> Result<(Sender, SupportRequest)> {
    let actor = user(s, h).await?;
    let r = s
        .store
        .support_request(id)
        .await?
        .filter(|r| r.account_id == actor.user_id.as_str())
        .ok_or_else(hidden)?;
    Ok((actor, r))
}
async fn detail(s: &AppState, r: &SupportRequest) -> Result<Json<Value>> {
    let mut value = scope(s, r);
    value["reads"] = json!(s.store.support_reads(&r.request_id).await?);
    Ok(Json(value))
}
async fn operator_status(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    let (_, r) = operator_request(&s, &h, &id).await?;
    detail(&s, &r).await
}
async fn user_status(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    let (_, r) = user_request(&s, &h, &id).await?;
    detail(&s, &r).await
}
async fn list(State(s): State<AppState>, h: HeaderMap) -> Result<Json<Value>> {
    let actor = user(&s, &h).await?;
    let requests = s
        .store
        .account_support_requests(actor.user_id.as_str())
        .await?;
    Ok(Json(
        json!({"requests":requests.iter().map(|r| scope(&s, r)).collect::<Vec<_>>()}),
    ))
}
async fn transition(s: &AppState, id: &str, change: SupportUpdate<'_>) -> Result<()> {
    if !s.store.update_support_request(id, change, now_ts()).await? {
        return Err(Error::custom(
            "M_BAD_STATE",
            StatusCode::CONFLICT,
            "The request changed or expired.",
        ));
    }
    Ok(())
}

async fn decide(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Result<Json<Value>> {
    let (actor, r) = user_request(&s, &h, &id).await?;
    let change = match body.get("approve").and_then(Value::as_bool) {
        Some(true) => {
            let device = actor.device_id.as_deref().ok_or_else(hidden)?;
            if s.store
                .get_device(&actor.user_id, device)
                .await?
                .is_none_or(|d| d.created_ts > r.requested_ts)
                || actor.suspended
            {
                return Err(Error::forbidden(
                    "Approve from an active device that predates this support request.",
                ));
            }
            SupportUpdate::Approve
        }
        Some(false) => SupportUpdate::Decline(actor.user_id.as_str()),
        None => {
            return Err(Error::invalid_param(
                "An explicit approve boolean is required.",
            ));
        }
    };
    transition(&s, &id, change).await?;
    Ok(Json(json!({})))
}
async fn user_revoke(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    let (actor, _) = user_request(&s, &h, &id).await?;
    transition(&s, &id, SupportUpdate::Revoke(actor.user_id.as_str())).await?;
    Ok(Json(json!({})))
}
async fn operator_revoke(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    let (actor, _) = operator_request(&s, &h, &id).await?;
    transition(&s, &id, SupportUpdate::Revoke(actor.user_id.as_str())).await?;
    Ok(Json(json!({})))
}
async fn issue(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<(HeaderMap, Json<Value>)> {
    let (_, r) = operator_request(&s, &h, &id).await?;
    let token = generate_token("asd");
    transition(&s, &id, SupportUpdate::Issue(&digest(&token))).await?;
    let mut headers = HeaderMap::new();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok((
        headers,
        Json(json!({"support_ticket":token,"expires_ts":r.expires_ts,"scope":SCOPE})),
    ))
}

async fn diagnosis(
    s: &AppState,
    h: &HeaderMap,
    id: &str,
    room: Option<&str>,
    operation: &'static str,
) -> Result<Json<Value>> {
    let (_, r) = operator_request(s, h, id).await?;
    let ticket = h
        .get("x-asaroton-support-ticket")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| Error::forbidden("A user-approved support ticket is required."))?;
    if !ticket.starts_with("asd_")
        || ticket.len() != 44
        || r.phase != "issued"
        || r.expires_ts <= now_ts()
    {
        return Err(Error::forbidden("No active support grant."));
    }
    let uid = parse_user(s, &r.account_id)?;
    let target = s
        .store
        .get_user(&uid)
        .await?
        .filter(|u| !u.is_locked && !u.is_suspended && !u.is_deactivated)
        .ok_or_else(|| Error::forbidden("The account is unavailable for support."))?;
    // Check and audit the credential before querying diagnostic information.
    let entry = SupportRead {
        read_ts: now_ts(),
        operation: operation.into(),
        room_id: room.map(str::to_owned),
    };
    if !s
        .store
        .record_support_read(id, &digest(ticket), &entry)
        .await?
    {
        return Err(Error::forbidden("No active support grant."));
    }
    let result = match operation {
        "account" => json!({"user_id":uid,"displayname":target.display_name}),
        "rooms" => json!({"joined_rooms":s.store.rooms_for_user(&uid,"join").await?}),
        _ => {
            let rid = parse_room(room.ok_or_else(hidden)?)?;
            let membership = s.store.get_membership(&rid, &uid).await?;
            if membership
                .is_none_or(|m| m.membership != ruma::events::room::member::MembershipState::Join)
            {
                return Err(Error::not_found("The account is not joined to this room."));
            }
            let summary = s.room_summary_json(&rid).await?;
            json!({"room_id":rid,"name":summary.get("name"),"room_version":summary.get("room_version"),
                "num_joined_members":summary.get("num_joined_members")})
        }
    };
    Ok(Json(result))
}
async fn account(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    diagnosis(&s, &h, &id, None, "account").await
}
async fn rooms(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    diagnosis(&s, &h, &id, None, "rooms").await
}
async fn summary(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((id, room)): Path<(String, String)>,
) -> Result<Json<Value>> {
    parse_room(&room)?;
    diagnosis(&s, &h, &id, Some(&room), "room_summary").await
}
