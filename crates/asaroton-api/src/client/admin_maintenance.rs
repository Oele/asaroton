//! Inspect local maintenance jobs, queue work and pause or resume the worker.
use asaroton_store::{AdminRoomTask, TaskSelection};
use axum::{
    Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
};
use serde_json::{Value, json};

use super::admin::{JsonBody, require_admin, respond};
use crate::{AppState, Error, Result};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route("/_synapse/admin/v1/scheduled_tasks", get(tasks))
        .route(
            "/_synapse/admin/v1/background_updates/enabled",
            get(enabled).post(set_enabled),
        )
        .route(
            "/_synapse/admin/v1/background_updates/status",
            get(background_status),
        )
        .route(
            "/_synapse/admin/v1/background_updates/start_job",
            post(start_job),
        )
}

fn filters(params: Vec<(String, String)>) -> Result<TaskSelection> {
    let mut selection = TaskSelection::default();
    for (key, value) in params {
        match key.as_str() {
            "action_name" => selection.actions.push(match value.as_str() {
                "purge_history" => "purge".to_owned(),
                "shutdown_room" => "shutdown".to_owned(),
                "redact_user" => "redact_user".to_owned(),
                // Unknown action filters select no existing work. Internal aliases should
                // also never acquire their own unadvertised API meaning.
                _ => String::new(),
            }),
            "status" => {
                if !matches!(
                    value.as_str(),
                    "active" | "scheduled" | "cancelled" | "complete" | "failed"
                ) {
                    return Err(Error::invalid_param("Unknown scheduled task status."));
                }
                selection.statuses.push(value);
            }
            "resource_id" => selection.resource = Some(value),
            "max_timestamp" => {
                selection.before = Some(value.parse::<i64>().ok().filter(|n| *n >= 0).ok_or_else(
                    || {
                        Error::invalid_param(
                            "max_timestamp must be a nonnegative millisecond timestamp.",
                        )
                    },
                )?);
            }
            _ => (),
        }
    }
    Ok(selection)
}

fn task_json(t: &AdminRoomTask) -> Result<Value> {
    let action = match t.action.as_str() {
        "shutdown" => "shutdown_room",
        "redact_user" => "redact_user",
        "purge" => "purge_history",
        _ => {
            return Err(Error::internal(
                "The task journal contains an unrecognized action.",
            ));
        }
    };
    let result: Option<Value> = t
        .outcome
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| Error::internal("The recorded task outcome is unreadable."))?;
    Ok(
        json!({"id":t.task_id,"resource_id":t.room_id,"action":action,"status":t.status,
              "timestamp_ms":t.updated_ms,"result":result,"error":t.failure}),
    )
}

async fn tasks(
    State(app): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let selection = filters(params)?;
            let rows = app.store.maintenance_tasks(&selection).await?;
            let tasks: Vec<_> = rows.iter().map(task_json).collect::<Result<_>>()?;
            Ok((StatusCode::OK, json!({"scheduled_tasks":tasks})))
        }
        .await,
    )
}

async fn enabled(State(s): State<AppState>, h: HeaderMap) -> Result<axum::Json<Value>> {
    require_admin(&s, &h).await?;
    Ok(axum::Json(
        json!({"enabled":s.store.background_enabled().await?}),
    ))
}

async fn set_enabled(
    State(s): State<AppState>,
    h: HeaderMap,
    JsonBody(body): JsonBody,
) -> Result<axum::Json<Value>> {
    require_admin(&s, &h).await?;
    let obj = body
        .as_object()
        .ok_or_else(|| Error::bad_json("Supply an object containing the enabled flag."))?;
    let value = match obj.get("enabled") {
        None => true,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| Error::invalid_param("enabled must be a boolean."))?,
    };
    s.store.set_background_enabled(value).await?;
    s.background_wake.notify_one();
    Ok(axum::Json(json!({"enabled":value})))
}

async fn background_status(State(s): State<AppState>, h: HeaderMap) -> Result<axum::Json<Value>> {
    require_admin(&s, &h).await?;
    let enabled = s.store.background_enabled().await?;
    let jobs = s.store.background_jobs().await?;
    let mut current = json!({});
    if enabled && let Some(j) = jobs.iter().find(|j| j.phase == "active") {
        #[allow(clippy::cast_precision_loss)]
        // A throughput estimate, expressed in items per millisecond.
        let rate = j.item_count as f64 / j.elapsed_ms.max(1) as f64;
        current["master"] = json!({"name":j.job_name,"total_item_count":j.item_count,
            "total_duration_ms":j.elapsed_ms,"average_items_per_ms":rate});
    }
    Ok(axum::Json(
        json!({"enabled":enabled,"current_updates":current,"jobs":jobs,
                "event_resign_selection":s.store.resign_selection().await?}),
    ))
}

async fn start_job(
    State(s): State<AppState>,
    h: HeaderMap,
    JsonBody(body): JsonBody,
) -> Result<axum::Json<Value>> {
    require_admin(&s, &h).await?;
    let name = body
        .get("job_name")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::invalid_param("Supply a maintenance job name."))?;
    let queued = match name {
        "populate_stats_process_rooms" | "regenerate_directory" => {
            s.store.enqueue_background_job(name).await?
        }
        "event_resign" => {
            let selection = resign_selection(&s, &body).await?;
            s.store.enqueue_event_resign(&selection).await?
        }
        _ => return Err(Error::invalid_param("Unknown maintenance job.")),
    };
    if !queued {
        return Err(Error::invalid_param(
            "This maintenance job is already outstanding.",
        ));
    }
    s.background_wake.notify_one();
    Ok(axum::Json(json!({})))
}

async fn resign_selection(s: &AppState, body: &Value) -> Result<asaroton_store::ResignSelection> {
    let object = body
        .as_object()
        .ok_or_else(|| Error::bad_json("Supply a maintenance job object."))?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "job_name" | "old_key" | "before_ts"))
    {
        return Err(Error::invalid_param("Unknown signing job option."));
    }
    let before_ts = object
        .get("before_ts")
        .filter(|v| !v.is_null())
        .map(|value| {
            value.as_i64().filter(|n| *n >= 0).ok_or_else(|| {
                Error::invalid_param("before_ts must be a nonnegative millisecond timestamp.")
            })
        })
        .transpose()?;
    let requested = object
        .get("old_key")
        .filter(|v| !v.is_null())
        .map(|v| {
            let mut words = v.as_str().unwrap_or_default().split_whitespace();
            match (words.next(), words.next(), words.next()) {
                (Some(id), Some(public), None) => {
                    ruma::serde::Base64::<ruma::serde::base64::Standard>::parse(public)
                        .ok()
                        .map(|key| (id, key))
                }
                _ => None,
            }
            .ok_or_else(|| {
                Error::invalid_param(
                    "old_key must contain the retired local key ID and its base64 public key.",
                )
            })
        })
        .transpose()?;
    let mut ids = Vec::new();
    for stored in s.store.local_signing_keys().await? {
        if stored.expired_ts.is_none() || stored.key_id == *s.signing_key.key_id() {
            continue;
        }
        if let Some((id, supplied)) = &requested {
            if stored.key_id.as_str() != *id {
                continue;
            }
            let key = asaroton_core::SigningKey::from_base64_seed(
                &stored.seed_b64,
                stored.key_id.key_name().as_str(),
            )?;
            if key.public_key().as_bytes() != supplied.as_bytes() {
                continue;
            }
        }
        ids.push(stored.key_id.to_string());
    }
    if ids.is_empty() {
        return Err(Error::invalid_param(
            "No matching retired local signing key is available.",
        ));
    }
    ids.sort_unstable();
    Ok(asaroton_store::ResignSelection {
        old_key_ids: ids,
        new_key_id: s.signing_key.key_id().to_string(),
        before_ts,
    })
}
