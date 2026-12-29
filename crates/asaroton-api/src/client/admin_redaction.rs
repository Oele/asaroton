//! Bulk redaction sends ordinary room events with the requesting operator's own identity.
use std::collections::{BTreeMap, BTreeSet};

use asaroton_auth::Sender;
use asaroton_store::RedactionWindow;
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
};
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use serde::Deserialize;
use serde_json::{Value, json};

use super::admin::{JsonBody, require_admin, respond};
use crate::{AppState, Error, Result};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route("/_synapse/admin/v1/user/{user}/redact", post(start))
        .route("/_synapse/admin/v1/user/redact_status/{id}", get(status))
}

#[derive(Deserialize)]
struct Request {
    rooms: BTreeSet<OwnedRoomId>,
    reason: Option<String>,
    after_ts: Option<i64>,
    before_ts: Option<i64>,
    limit: Option<i64>,
    #[serde(default)]
    use_admin: bool,
}

impl Request {
    fn validate(&self) -> Result<()> {
        if self.limit.is_some_and(|n| n <= 0) {
            return Err(Error::invalid_param("The per-room limit must be positive."));
        }
        if self.after_ts.is_some_and(|n| n < 0)
            || self.before_ts.is_some_and(|n| n < 0)
            || self
                .after_ts
                .zip(self.before_ts)
                .is_some_and(|(a, b)| a > b)
        {
            return Err(Error::invalid_param(
                "Supply an ordered, nonnegative time window.",
            ));
        }
        Ok(())
    }
}

/// Who started a job. The job goes by their account and not by the session that they started it
/// from: its token is often good for shorter than the work takes, and it is no matter if they
/// refresh it or log out.
struct Operator {
    sender: Sender,
    /// They are an administrator by their account (and not by what their session was granted).
    by_role: bool,
}

impl Operator {
    async fn new(app: &AppState, sender: Sender) -> Result<Self> {
        let user = app.store.get_user(&sender.user_id).await?;
        Ok(Self {
            by_role: user.is_some_and(|u| u.is_admin),
            sender,
        })
    }

    async fn may_go_on(&self, app: &AppState) -> Result<bool> {
        let id = &self.sender.user_id;
        let Some(user) = app.store.get_user(id).await? else {
            return Ok(false);
        };
        Ok((user.is_admin || !self.by_role)
            && !user.is_deactivated
            && !user.is_locked
            && !user.is_suspended
            && !app.store.is_shadow_banned(id).await?)
    }
}

async fn start(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(raw): Path<String>,
    JsonBody(json): JsonBody,
) -> Response {
    respond(start_job(app, &headers, raw, json).await)
}

async fn start_job(
    app: AppState,
    headers: &HeaderMap,
    raw: String,
    body: Value,
) -> super::admin::Reply {
    let operator = require_admin(&app, headers).await?;
    if operator.suspended {
        return Err(Error::forbidden(
            "A suspended account cannot start a bulk moderation job.",
        ));
    }
    let target = OwnedUserId::try_from(raw)
        .map_err(|_| Error::invalid_param("Malformed Matrix user ID."))?;
    let req: Request = serde_json::from_value(body)
        .map_err(|_| Error::invalid_param("Specify rooms and valid redaction filters."))?;
    req.validate()?;
    if target.server_name() == app.server_name() && target != operator.user_id && !req.use_admin {
        return Err(Error::forbidden(
            "Set use_admin to true to redact as the signed-in room moderator.",
        ));
    }
    let rooms = if req.rooms.is_empty() {
        // Also those that they left or were removed from: mostly somebody is banned first.
        let ever = app.store.memberships_for_user(&target).await?;
        ever.into_iter().map(|m| m.room_id).collect()
    } else {
        for room in &req.rooms {
            if !app.store.room_exists(room).await? {
                return Err(Error::not_found(
                    "An explicitly requested room is unknown here.",
                ));
            }
        }
        req.rooms.iter().cloned().collect()
    };
    let operator = Operator::new(&app, operator).await?;
    let task = app
        .claim_admin_task(target.as_str(), "redact_user")
        .await?
        .ok_or_else(|| {
            Error::invalid_param("A redaction job for this account is already active.")
        })?;
    let id = task.id.clone();
    tokio::spawn(run_job(app, operator, target, task, req, rooms));
    Ok((StatusCode::OK, json!({"redact_id": id})))
}

async fn run_job(
    app: AppState,
    operator: Operator,
    target: OwnedUserId,
    task: asaroton_service::admin_tasks::AdminTask,
    req: Request,
    rooms: Vec<OwnedRoomId>,
) {
    let job = task.id.clone();
    let mut failed = BTreeMap::new();
    let mut failure = None;
    for room in &rooms {
        if let Err(error) =
            redact_room(&app, &operator, &target, &job, &req, room, &mut failed).await
        {
            tracing::warn!(%job, %error, "bulk redaction stopped");
            failure = Some("The job stopped before all rooms were processed.");
            break;
        }
    }
    let state = if failure.is_some() {
        "failed"
    } else {
        "complete"
    };
    let outcome = json!({"failed_redactions": failed}).to_string();
    if let Err(error) = task.finish(&app.store, state, Some(outcome), failure).await {
        tracing::error!(%job, %error, "saving bulk redaction outcome");
    }
}

async fn redact_room(
    app: &AppState,
    operator: &Operator,
    target: &UserId,
    job: &str,
    req: &Request,
    room: &RoomId,
    failed: &mut BTreeMap<String, Value>,
) -> Result<()> {
    let mut remaining = req.limit.unwrap_or(1000);
    let mut cursor = None;
    while remaining > 0 {
        let candidates = app
            .store
            .redaction_candidates(
                room,
                target,
                RedactionWindow {
                    after_ts: req.after_ts,
                    before_ts: req.before_ts,
                    cursor,
                    limit: remaining.min(100),
                },
            )
            .await?;
        if candidates.is_empty() {
            break;
        }
        for item in candidates {
            if !operator.may_go_on(app).await? {
                return Err(Error::forbidden(
                    "The operator can no longer continue the job.",
                ));
            }
            cursor = Some((item.sent_ms, item.stream));
            remaining -= 1;
            let event = OwnedEventId::try_from(item.event_id.as_str())
                .map_err(|_| Error::internal("The candidate event ID is unreadable."))?;
            if let Err(e) = app
                .redact(
                    room,
                    &operator.sender.user_id,
                    operator.sender.device_id.as_deref(),
                    job,
                    &event,
                    json!({ "reason": req.reason }),
                )
                .await
            {
                let details = e.to_error_json();
                failed.insert(item.event_id, details["error"].clone());
            }
        }
    }
    Ok(())
}

async fn status(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let job = app
                .store
                .room_task(&id)
                .await?
                .filter(|t| t.action == "redact_user")
                .ok_or_else(|| Error::not_found("Unknown bulk redaction job."))?;
            let mut result = json!({"status":job.status});
            if let Some(outcome) = job.outcome {
                let payload: Value = serde_json::from_str(&outcome)
                    .map_err(|_| Error::internal("Unreadable redaction outcome."))?;
                result["failed_redactions"] = payload["failed_redactions"].clone();
            }
            if let Some(message) = job.failure {
                result["error"] = json!(message);
            }
            Ok((StatusCode::OK, result))
        }
        .await,
    )
}
