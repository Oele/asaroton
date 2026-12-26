//! Operator views of room records and local room admission.
use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::admin::{JsonBody, parse_room, require_admin, respond, room_info};
use crate::{AppState, Error};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route(
        "/_synapse/admin/v1/rooms/{room_id}/block",
        get(block_state).put(set_block),
    )
    .route(
        "/_synapse/admin/v2/rooms/{room_id}",
        axum::routing::delete(delete_room_v2),
    )
    .route(
        "/_synapse/admin/v2/rooms/{room_id}/delete_status",
        get(shutdown_by_room),
    )
    .route(
        "/_synapse/admin/v2/rooms/delete_status/{delete_id}",
        get(shutdown_by_id),
    )
    .route(
        "/_synapse/admin/v1/rooms/{room_id}/timestamp_to_event",
        get(event_at_timestamp),
    )
}

async fn block_state(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let room = parse_room(&id)?;
            let result = match s.store.room_blocked_by(&room).await? {
                Some(operator) => json!({"block": true, "user_id": operator}),
                None => json!({"block": false}),
            };
            Ok((StatusCode::OK, result))
        }
        .await,
    )
}

async fn set_block(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            let sender = require_admin(&s, &headers).await?;
            let room = parse_room(&id)?;
            let block = body.get("block").and_then(Value::as_bool).ok_or_else(|| {
                Error::invalid_param("Supply the room's block setting as true or false.")
            })?;
            s.set_room_admission_block(&room, block.then_some(&sender.user_id))
                .await?;
            Ok((StatusCode::OK, json!({"block": block})))
        }
        .await,
    )
}

#[derive(Deserialize)]
struct Timestamp {
    ts: i64,
    dir: Option<String>,
}

async fn event_at_timestamp(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<Timestamp>,
) -> Response {
    respond(async {
        require_admin(&s, &headers).await?;
        let room = parse_room(&id)?;
        room_info(&s, &room).await?;
        let direction = match q.dir.as_deref().unwrap_or("f") {
            "f" => asaroton_store::Direction::Forwards,
            "b" => asaroton_store::Direction::Backwards,
            _ => return Err(Error::invalid_param("Choose f or b for the time lookup direction.")),
        };
        let event = s.store.event_at_timestamp(&room, q.ts, direction).await?
            .ok_or_else(|| Error::not_found("There is no stored event on that side of the timestamp."))?;
        Ok((StatusCode::OK, json!({"event_id": event.pdu.event_id(), "origin_server_ts": event.pdu.origin_server_ts()})))
    }.await)
}

async fn start_task(
    s: &AppState,
    room: &ruma::RoomId,
    action: &str,
) -> crate::Result<asaroton_service::admin_tasks::AdminTask> {
    s.claim_admin_task(room.as_str(), action)
        .await?
        .ok_or_else(|| {
            Error::invalid_param("A maintenance request is already running for this room.")
        })
}

async fn finish_task(
    s: &AppState,
    task: &asaroton_service::admin_tasks::AdminTask,
    result: crate::Result<Value>,
) -> crate::Result<Value> {
    let (status, outcome, error) = match &result {
        Ok(v) => ("complete", Some(v.to_string()), None),
        Err(e) => {
            tracing::warn!(task_id=%task.id, error=%e, "operator room task failed");
            (
                "failed",
                None,
                Some("The operation stopped before completion."),
            )
        }
    };
    task.finish(s.store.as_ref(), status, outcome.as_deref(), error)
        .await?;
    result
}

async fn shutdown(
    s: &AppState,
    id: String,
    body: Value,
    operator: ruma::OwnedUserId,
    background: bool,
) -> super::admin::Reply {
    let room = parse_room(&id)?;
    let req: asaroton_service::admin::ShutdownRoom =
        serde_json::from_value(body).map_err(|_| {
            Error::invalid_param(
                "Check the shutdown options and the replacement room owner's Matrix ID.",
            )
        })?;
    if let Some(owner) = &req.new_room_user_id {
        if !s.is_local(owner) {
            return Err(Error::invalid_param(
                "The replacement room owner must be local.",
            ));
        }
        let eligible = s.store.get_user(owner).await?.is_some_and(|user| {
            !user.is_deactivated && !user.is_guest && !user.is_suspended && !user.is_locked
        });
        if !eligible {
            return Err(Error::invalid_param(
                "Select an active local account to own the replacement room.",
            ));
        }
    }
    if background || !req.block {
        room_info(s, &room).await?;
    }
    let task = start_task(s, &room, "shutdown").await?;
    let id = task.id.clone();
    let services = s.clone();
    let work = tokio::spawn(async move {
        let result = services
            .shutdown_room(&room, &req, &operator)
            .await
            .map_err(Error::from);
        let result = match result {
            Ok(out) if req.purge && !req.force_purge && !out.failed_to_kick_users.is_empty() => {
                let outcome = json!(out).to_string();
                let message =
                    "Some local members could not leave. Their room history was retained.";
                task.finish(
                    services.store.as_ref(),
                    "failed",
                    Some(&outcome),
                    Some(message),
                )
                .await?;
                return Err(Error::unknown(message));
            }
            other => other.map(|out| json!(out)),
        };
        finish_task(&services, &task, result).await
    });
    if background {
        Ok((StatusCode::OK, json!({"delete_id":id})))
    } else {
        Ok((
            StatusCode::OK,
            work.await
                .map_err(|_| Error::internal("The room task stopped unexpectedly."))??,
        ))
    }
}

pub(super) async fn delete_room(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(room): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            let operator = require_admin(&s, &headers).await?.user_id;
            shutdown(&s, room, body, operator, false).await
        }
        .await,
    )
}

async fn delete_room_v2(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(room): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            let operator = require_admin(&s, &headers).await?.user_id;
            shutdown(&s, room, body, operator, true).await
        }
        .await,
    )
}

fn shutdown_result(t: &asaroton_store::AdminRoomTask) -> crate::Result<Value> {
    let mut result = json!({"delete_id":t.task_id,"room_id":t.room_id,"status":t.status});
    if let Some(data) = &t.outcome {
        result["shutdown_room"] = serde_json::from_str(data)
            .map_err(|_| Error::internal("The saved shutdown outcome is unreadable."))?;
    }
    if let Some(error) = &t.failure {
        result["error"] = json!(error);
    }
    Ok(result)
}

async fn shutdown_by_id(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let t = s
                .store
                .room_task(&id)
                .await?
                .filter(|t| t.action == "shutdown")
                .ok_or_else(|| Error::not_found("No shutdown has that identifier."))?;
            Ok((StatusCode::OK, shutdown_result(&t)?))
        }
        .await,
    )
}

async fn shutdown_by_room(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let r = parse_room(&id)?;
            let tasks = s
                .store
                .room_tasks_since(&r, "shutdown", asaroton_store::now_ts() - 86_400_000)
                .await?;
            let values = tasks
                .iter()
                .map(shutdown_result)
                .collect::<crate::Result<Vec<_>>>()?;
            Ok((StatusCode::OK, json!({"results":values})))
        }
        .await,
    )
}

pub(super) async fn purge_history_at(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((room, event)): Path<(String, String)>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(purge(&s, &headers, &room, Some(event), &body).await)
}

pub(super) async fn purge_history(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(room): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(purge(&s, &headers, &room, None, &body).await)
}

/// What a purge goes by: the order of the room, or the time.
enum Cutoff {
    Position(asaroton_store::StreamOrdering),
    Time(i64),
}

async fn purge(
    s: &AppState,
    headers: &HeaderMap,
    room: &str,
    event: Option<String>,
    body: &Value,
) -> super::admin::Reply {
    require_admin(s, headers).await?;
    let room = parse_room(room)?;
    room_info(s, &room).await?;
    let local = body
        .get("delete_local_events")
        .map(|v| {
            v.as_bool()
                .ok_or_else(|| Error::invalid_param("Use a boolean for delete_local_events."))
        })
        .transpose()?
        .unwrap_or(false);
    let cutoff = if let Some(event) = event {
        let id = ruma::OwnedEventId::try_from(event)
            .map_err(|_| Error::invalid_param("The cutoff must be a Matrix event ID."))?;
        Cutoff::Position(
            s.store
                .get_event(&id)
                .await?
                .filter(|e| e.pdu.room_id() == room)
                .ok_or_else(|| Error::not_found("The cutoff event is unavailable in this room."))?
                .stream_ordering,
        )
    } else {
        let ts = body
            .get("purge_up_to_ts")
            .and_then(Value::as_i64)
            .filter(|t| *t >= 0)
            .ok_or_else(|| {
                Error::invalid_param("Specify the cutoff as milliseconds since the Unix epoch.")
            })?;
        Cutoff::Time(ts)
    };
    let task = start_task(s, &room, "purge").await?;
    let id = task.id.clone();
    let services = s.clone();
    // Complete a submitted purge even if the caller disconnects during the request.
    let outcome = tokio::spawn(async move {
        let result: crate::Result<Value> = async {
            let _guard = services.lock_room(&room).await;
            let preserve = (!local).then_some(services.config.server_name.as_str());
            let deleted = match cutoff {
                Cutoff::Position(before) => {
                    services
                        .store
                        .purge_history_filtered(&room, before, preserve)
                        .await?
                }
                Cutoff::Time(ts) => {
                    services
                        .store
                        .purge_history_older_than(&room, ts, preserve)
                        .await?
                }
            };
            Ok(json!({"deleted_events":deleted}))
        }
        .await;
        finish_task(&services, &task, result).await
    })
    .await
    .map_err(|_| Error::internal("The history task stopped unexpectedly."))??;
    Ok((
        StatusCode::OK,
        json!({"purge_id":id, "status":"complete", "deleted_events":outcome["deleted_events"]}),
    ))
}

pub(super) async fn purge_status(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&s, &headers).await?;
            let t = s
                .store
                .room_task(&id)
                .await?
                .filter(|t| t.action == "purge")
                .ok_or_else(|| Error::not_found("No history operation has that identifier."))?;
            let mut result = json!({"status":t.status});
            if let Some(error) = t.failure {
                result["error"] = json!(error);
            }
            Ok((StatusCode::OK, result))
        }
        .await,
    )
}
