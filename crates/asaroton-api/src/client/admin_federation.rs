//! Remote delivery progress and retry controls for homeserver administrators.
use std::collections::BTreeMap;

use asaroton_store::{DestinationOrder, DestinationPage, FederationDestination};
use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
};
use ruma::OwnedServerName;
use serde::Serialize;
use serde_json::{Value, json};

use super::admin::{require_admin, respond};
use crate::{AppState, Error, Result};

type Params = BTreeMap<String, String>;

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route(
        "/_synapse/admin/v1/statistics/database/rooms",
        get(room_sizes),
    )
    .route(
        "/_synapse/admin/v1/federation/destinations",
        get(destinations),
    )
    .route(
        "/_synapse/admin/v1/federation/destinations/{destination}",
        get(destination),
    )
    .route(
        "/_synapse/admin/v1/federation/destinations/{destination}/rooms",
        get(rooms),
    )
    .route(
        "/_synapse/admin/v1/federation/destinations/{destination}/reset_connection",
        post(reset),
    )
}

fn page(q: &Params) -> Result<DestinationPage> {
    fn number(q: &Params, key: &str, default: i64) -> Result<i64> {
        q.get(key).map_or(Ok(default), |s| {
            s.parse::<i64>().ok().filter(|n| *n >= 0).ok_or_else(|| {
                Error::invalid_param(format!("{key} must be a nonnegative integer."))
            })
        })
    }
    let descending = match q.get("dir").map_or("f", String::as_str) {
        "f" => false,
        "b" => true,
        _ => return Err(Error::invalid_param("Choose f or b for the direction.")),
    };
    Ok(DestinationPage {
        limit: number(q, "limit", 100)?,
        offset: number(q, "from", 0)?,
        descending,
    })
}

fn result_page<T: Serialize>(key: &str, entries: &[T], total: i64, page: DestinationPage) -> Value {
    let mut result = json!({key:entries, "total":total});
    let next = page
        .offset
        .saturating_add(i64::try_from(entries.len()).unwrap_or(i64::MAX));
    if next < total && !entries.is_empty() {
        result["next_token"] = json!(next.to_string());
    }
    result
}

fn server_name(raw: String) -> Result<OwnedServerName> {
    raw.try_into()
        .map_err(|_| Error::invalid_param("Malformed destination server name."))
}

async fn known(app: &AppState, name: &OwnedServerName) -> Result<FederationDestination> {
    app.store
        .federation_destination(name)
        .await?
        .ok_or_else(|| Error::not_found("No outbound federation history for this server."))
}

async fn destinations(
    State(app): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<Params>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let page = page(&q)?;
            let order = match q.get("order_by").map_or("destination", String::as_str) {
                "destination" => DestinationOrder::Name,
                "retry_last_ts" => DestinationOrder::LastRetry,
                "retry_interval" => DestinationOrder::RetryInterval,
                "failure_ts" => DestinationOrder::FirstFailure,
                "last_successful_stream_ordering" => DestinationOrder::LastSuccessfulEvent,
                _ => return Err(Error::invalid_param("Unknown destination ordering.")),
            };
            let search = q.get("destination").map_or("", String::as_str);
            let (entries, total) = app
                .store
                .federation_destinations(search, order, page)
                .await?;
            Ok((
                StatusCode::OK,
                result_page("destinations", &entries, total, page),
            ))
        }
        .await,
    )
}

async fn destination(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            Ok((
                StatusCode::OK,
                json!(known(&app, &server_name(raw)?).await?),
            ))
        }
        .await,
    )
}

async fn rooms(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(raw): Path<String>,
    Query(q): Query<Params>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let name = server_name(raw)?;
            known(&app, &name).await?;
            let page = page(&q)?;
            let (entries, total) = app.store.delivered_rooms(&name, page).await?;
            Ok((StatusCode::OK, result_page("rooms", &entries, total, page)))
        }
        .await,
    )
}

async fn reset(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let name = server_name(raw)?;
            known(&app, &name).await?;
            let federation = app.fed()?;
            if !app.config.allows_federation_with(&name) {
                return Err(Error::forbidden(
                    "Federation with this server is not permitted.",
                ));
            }
            if !app.store.reset_destination_retry(&name).await? {
                return Err(Error::invalid_param(
                    "This destination has no pending retry timer.",
                ));
            }
            federation.resume_destination(&name);
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}

async fn room_sizes(State(app): State<AppState>, headers: HeaderMap) -> Response {
    respond(
        async {
            require_admin(&app, &headers).await?;
            let rooms = app.store.largest_room_footprints().await?;
            Ok((StatusCode::OK, json!({"rooms":rooms})))
        }
        .await,
    )
}
