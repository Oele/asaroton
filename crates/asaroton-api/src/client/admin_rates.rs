//! Per-account request limits managed by a homeserver operator.
use super::admin::{JsonBody, parse_user, require_admin, respond};
use crate::{AppState, Error, Result};
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use ruma::OwnedUserId;
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route(
        "/_synapse/admin/v1/users/{user_id}/override_ratelimit",
        get(read).post(update).delete(remove),
    )
}

async fn account(s: &AppState, headers: &HeaderMap, id: &str) -> Result<OwnedUserId> {
    require_admin(s, headers).await?;
    let user = parse_user(s, id)?;
    s.store
        .get_user(&user)
        .await?
        .ok_or_else(|| Error::not_found("The rate limit needs an existing local account."))?;
    Ok(user)
}

fn response(rate: Option<(u32, u32)>) -> Value {
    rate.map_or_else(
        || json!({}),
        |(r, b)| json!({"messages_per_second":r,"burst_count":b}),
    )
}

async fn read(State(s): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            let user = account(&s, &headers, &id).await?;
            Ok((StatusCode::OK, response(s.account_rate(&user).await)))
        }
        .await,
    )
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Override {
    messages_per_second: u32,
    burst_count: u32,
}

async fn update(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            let user = account(&s, &headers, &id).await?;
            let value: Override = serde_json::from_value(body).map_err(|_| {
                Error::invalid_param("Supply nonnegative whole numbers for the rate and burst.")
            })?;
            let rate = Some((value.messages_per_second, value.burst_count));
            s.set_account_rate(&user, rate).await?;
            Ok((StatusCode::OK, response(rate)))
        }
        .await,
    )
}

async fn remove(State(s): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    respond(
        async {
            let user = account(&s, &headers, &id).await?;
            s.set_account_rate(&user, None).await?;
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}
