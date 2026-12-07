//! Registration invitations issued through an administrator session.
use super::admin::{JsonBody, require_admin, respond};
use crate::{AppState, Error, Result};
use asaroton_service::account::registration_invitation_digest;
use asaroton_store::RegistrationToken;
use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    r.route("/_synapse/admin/v1/registration_tokens", get(list))
        .route(
            "/_synapse/admin/v1/registration_tokens/{token}",
            get(one).post(create).put(update).delete(remove),
        )
}

async fn operator(s: &AppState, h: &HeaderMap) -> Result<()> {
    require_admin(s, h).await?;
    if s.mas.is_some() {
        return Err(Error::forbidden(
            "Manage registration in the delegated authentication service.",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct Filter {
    valid: Option<bool>,
}

async fn list(State(s): State<AppState>, h: HeaderMap, Query(f): Query<Filter>) -> Response {
    respond(async {
        operator(&s,&h).await?;
        Ok((StatusCode::OK,json!({"registration_tokens":s.store.admin_registration_tokens(None,f.valid).await?})))
    }.await)
}

fn absent() -> Error {
    Error::not_found("This invitation does not exist.")
}

async fn record(s: &AppState, digest: &str) -> Result<RegistrationToken> {
    s.store
        .admin_registration_tokens(Some(digest), None)
        .await?
        .into_iter()
        .next()
        .ok_or_else(absent)
}

async fn one(State(s): State<AppState>, h: HeaderMap, Path(token): Path<String>) -> Response {
    respond(
        async {
            operator(&s, &h).await?;
            Ok((
                StatusCode::OK,
                json!(record(&s, &registration_invitation_digest(&token)).await?),
            ))
        }
        .await,
    )
}

fn parameter(body: &Value, name: &str) -> Result<Option<i64>> {
    match body.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_i64().filter(|x| *x >= 0).map(Some).ok_or_else(|| {
            Error::invalid_param(format!("Use a nonnegative integer or null for {name}."))
        }),
    }
}

fn expiry(body: &Value) -> Result<Option<i64>> {
    let v = parameter(body, "expiry_time")?;
    if v.is_some_and(|ts| ts < asaroton_store::now_ts()) {
        return Err(Error::invalid_param("Choose an expiry time in the future."));
    }
    Ok(v)
}

const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._~-";

async fn create(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(action): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            operator(&s, &h).await?;
            if action != "new" {
                return Err(Error::not_found("Unknown invitation operation."));
            }
            if !body.is_object() {
                return Err(Error::bad_json("Expected an invitation object."));
            }
            let uses = parameter(&body, "uses_allowed")?;
            let expiry = expiry(&body)?;
            let candidate = match body.get("token") {
                None => None,
                Some(v) => Some(
                    v.as_str()
                        .filter(|s| {
                            !s.is_empty()
                                && s.len() <= 64
                                && s.bytes().all(|b| ALPHABET.contains(&b))
                        })
                        .ok_or_else(|| {
                            Error::invalid_param(
                                "The token must consist of 1–64 URL-safe characters.",
                            )
                        })?,
                ),
            };
            let length = if candidate.is_some() {
                16
            } else {
                match body.get("length") {
                    None => 16,
                    Some(v) => v.as_u64().filter(|n| (1..=64).contains(n)).ok_or_else(|| {
                        Error::invalid_param("Choose a length from 1 through 64.")
                    })?,
                }
            };
            for _ in 0..32 {
                let code = candidate.map_or_else(
                    || {
                        (0..length)
                            .map(|_| char::from(ALPHABET[rand::random_range(0..ALPHABET.len())]))
                            .collect::<String>()
                    },
                    str::to_owned,
                );
                let digest = registration_invitation_digest(&code);
                if s.store
                    .create_admin_registration_token(&digest, &code, uses, expiry)
                    .await?
                {
                    return Ok((StatusCode::OK, json!(record(&s, &digest).await?)));
                }
                if candidate.is_some() {
                    return Err(Error::invalid_param(
                        "An invitation with this code already exists.",
                    ));
                }
            }
            Err(Error::invalid_param(
                "No unused code was found. Choose a longer length.",
            ))
        }
        .await,
    )
}

async fn update(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(token): Path<String>,
    JsonBody(body): JsonBody,
) -> Response {
    respond(
        async {
            operator(&s, &h).await?;
            if !body.is_object() {
                return Err(Error::bad_json("Expected invitation settings."));
            }
            let digest = registration_invitation_digest(&token);
            let uses = parameter(&body, "uses_allowed")?;
            let deadline = expiry(&body)?;
            s.store
                .update_admin_registration_token(
                    &digest,
                    body.get("uses_allowed").map(|_| uses),
                    body.get("expiry_time").map(|_| deadline),
                )
                .await?;
            Ok((StatusCode::OK, json!(record(&s, &digest).await?)))
        }
        .await,
    )
}

async fn remove(State(s): State<AppState>, h: HeaderMap, Path(token): Path<String>) -> Response {
    respond(
        async {
            operator(&s, &h).await?;
            if !s
                .store
                .delete_admin_registration_token(&registration_invitation_digest(&token))
                .await?
            {
                return Err(absent());
            }
            Ok((StatusCode::OK, json!({})))
        }
        .await,
    )
}
