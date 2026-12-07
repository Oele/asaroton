//! Administrative endpoints for configured, local announcement channels.
use super::admin::{JsonBody, require_admin};
use crate::{AppState, Error, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::HeaderMap,
    routing::{get, post, put},
};
use serde_json::{Value, json};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route("/_synapse/admin/v1/server_announcements", get(list))
        .route("/_synapse/admin/v1/server_announcements/{id}", get(details))
        .route(
            "/_synapse/admin/v1/server_announcements/{id}/send",
            post(send),
        )
        .route(
            "/_synapse/admin/v1/server_announcements/{id}/send/{txn_id}",
            put(send_once),
        )
}
async fn list(State(s): State<AppState>, h: HeaderMap) -> Result<Json<Value>> {
    require_admin(&s, &h).await?;
    let mut rooms = Vec::new();
    for r in &s.config.server_announcements.rooms {
        rooms.push(s.announcement_info(r).await?);
    }
    Ok(Json(
        json!({"management_user_id":s.announcement_manager()?,"rooms":rooms}),
    ))
}
async fn details(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>> {
    require_admin(&s, &h).await?;
    Ok(Json(s.announcement_info(s.announcement_room(&id)?).await?))
}
async fn handle(
    s: &AppState,
    h: &HeaderMap,
    id: &str,
    txn: Option<&str>,
    body: Value,
) -> Result<Json<Value>> {
    let admin = require_admin(s, h).await?;
    if body.get("state_key").is_some() {
        return Err(Error::invalid_param(
            "Announcement room state is configured on the server.",
        ));
    }
    let typ = match body.get("type") {
        None => "m.room.message",
        Some(v) => v
            .as_str()
            .ok_or_else(|| Error::bad_json("Announcement type must be a string."))?,
    };
    let content = body
        .get("content")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| Error::bad_json("A JSON content object is required."))?;
    Ok(Json(
        s.send_announcement(&admin, id, typ, content, txn).await?,
    ))
}
async fn send(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Result<Json<Value>> {
    handle(&s, &h, &id, None, body).await
}
async fn send_once(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((id, txn)): Path<(String, String)>,
    JsonBody(body): JsonBody,
) -> Result<Json<Value>> {
    handle(&s, &h, &id, Some(&txn), body).await
}
