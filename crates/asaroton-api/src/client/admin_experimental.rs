//! Effective experimental features of a local account.
use super::admin::{JsonBody, parse_user, require_admin};
use crate::{AppState, Error, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::HeaderMap,
    routing::get,
};
use serde_json::{Value, json};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route(
        "/_synapse/admin/v1/experimental_features/{user_id}",
        get(read).put(write),
    )
}
async fn account(s: &AppState, h: &HeaderMap, id: &str) -> Result<ruma::OwnedUserId> {
    require_admin(s, h).await?;
    let user = parse_user(s, id)?;
    if !s.store.user_exists(&user).await? {
        return Err(Error::not_found(
            "No local account for these feature settings.",
        ));
    }
    Ok(user)
}
async fn read(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    let user = account(&s, &h, &id).await?;
    Ok(Json(
        json!({"features":{"msc3881":s.store.push_feature_enabled(&user).await?,"msc3575":false}}),
    ))
}
async fn write(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Result<Json<Value>> {
    let user = account(&s, &h, &id).await?;
    let changes = body
        .get("features")
        .and_then(Value::as_object)
        .ok_or_else(|| Error::bad_json("Supply a features object."))?;
    let mut push = None;
    for (name, value) in changes {
        let enabled = value
            .as_bool()
            .ok_or_else(|| Error::invalid_param("Feature settings must be boolean."))?;
        match name.as_str() {
            "msc3881" => push = Some(enabled),
            "msc3575" if !enabled => (),
            "msc3575" => {
                return Err(Error::invalid_param(
                    "The original MSC3575 protocol is unavailable. Use simplified sliding sync (MSC4186) or Matrix sliding sync v4.",
                ));
            }
            _ => return Err(Error::invalid_param("Unrecognized experimental feature.")),
        }
    }
    if let Some(value) = push {
        s.store.set_push_feature(&user, value).await?;
    }
    Ok(Json(json!({})))
}
