//! API error type: everything a handler can fail with, rendered as a Matrix error response.

use axum::response::{IntoResponse, Response};
use http::StatusCode;
use ruma::api::{
    OutgoingResponseExt,
    client::uiaa::{UiaaInfo, UiaaResponse},
    error::{Error as MatrixError, ErrorBody, ErrorKind, StandardErrorBody},
};

/// A request failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A Matrix error with a code and status.
    #[error("{1}")]
    Matrix(ErrorKind, String, StatusCode),
    /// User-Interactive Authentication is required (401 with flows).
    #[error("user-interactive authentication required")]
    Uiaa(Box<UiaaInfo>),
    #[error(transparent)]
    Service(#[from] asaroton_service::Error),
    #[error("internal error: {0}")]
    Internal(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn matrix(kind: ErrorKind, status: StatusCode, message: impl Into<String>) -> Self {
        Self::Matrix(kind, message.into(), status)
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Forbidden, StatusCode::FORBIDDEN, message)
    }
    /// An error with an errcode outside ruma's set (unstable MSCs).
    pub fn custom(
        errcode: impl Into<String>,
        status: StatusCode,
        message: impl Into<String>,
    ) -> Self {
        Self::Service(asaroton_service::Error::custom(errcode, status, message))
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::NotFound, StatusCode::NOT_FOUND, message)
    }
    pub fn unrecognized(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Unrecognized, StatusCode::NOT_FOUND, message)
    }
    pub fn bad_json(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::BadJson, StatusCode::BAD_REQUEST, message)
    }
    pub fn not_json(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::NotJson, StatusCode::BAD_REQUEST, message)
    }
    pub fn invalid_param(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::InvalidParam, StatusCode::BAD_REQUEST, message)
    }
    pub fn missing_param(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::MissingParam, StatusCode::BAD_REQUEST, message)
    }
    pub fn missing_token() -> Self {
        Self::matrix(
            ErrorKind::MissingToken,
            StatusCode::UNAUTHORIZED,
            "An access token is required for this request.",
        )
    }
    pub fn unknown_token(soft_logout: bool) -> Self {
        Self::matrix(
            ErrorKind::UnknownToken(unknown_token_data(soft_logout)),
            StatusCode::UNAUTHORIZED,
            "This session token is no longer valid.",
        )
    }
    /// 403 `M_USER_SUSPENDED`: the account is suspended (Matrix v1.13) and this request is
    /// one it may not make (see `crate::suspension`).
    pub fn suspended() -> Self {
        Self::matrix(
            ErrorKind::UserSuspended,
            StatusCode::FORBIDDEN,
            "You cannot perform this action while suspended.",
        )
    }
    /// Why another server's request is refused before it is looked at. That the database failed,
    /// for now or for good, says nothing about who asks: that is an error of this server.
    pub(crate) fn federation_auth(e: asaroton_federation::Error) -> Self {
        match e {
            asaroton_federation::Error::Store(e)
            | asaroton_federation::Error::Service(asaroton_service::Error::Store(e)) => {
                Self::internal(e.to_string())
            }
            asaroton_federation::Error::FederationDenied(_) => Self::Service(e.into()),
            // A body that cannot be signed: there is no signature to say anything about.
            asaroton_federation::Error::Service(
                e @ asaroton_service::Error::Matrix {
                    status: StatusCode::BAD_REQUEST,
                    ..
                },
            ) => Self::Service(e),
            _ => Self::unauthorized(e.to_string()),
        }
    }
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Unauthorized, StatusCode::UNAUTHORIZED, message)
    }
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Unknown, StatusCode::BAD_REQUEST, message)
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }

    /// The HTTP status this error renders with.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::Matrix(_, _, s) => *s,
            Self::Uiaa(_) => StatusCode::UNAUTHORIZED,
            Self::Service(e) => service_status(e),
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

fn service_status(e: &asaroton_service::Error) -> StatusCode {
    use asaroton_service::Error as S;
    match e {
        S::Matrix { status, .. } | S::Custom { status, .. } | S::Relayed { status, .. } => *status,
        S::InviteIgnored => StatusCode::FORBIDDEN,
        S::Auth(
            asaroton_auth::AuthError::UnknownToken { .. }
            | asaroton_auth::AuthError::Expired
            | asaroton_auth::AuthError::Locked,
        ) => StatusCode::UNAUTHORIZED,
        S::Auth(
            asaroton_auth::AuthError::AccountExpired | asaroton_auth::AuthError::Deactivated,
        ) => StatusCode::FORBIDDEN,
        S::Auth(asaroton_auth::AuthError::Unavailable(_)) => StatusCode::SERVICE_UNAVAILABLE,
        S::Store(asaroton_store::Error::NotFound(_)) => StatusCode::NOT_FOUND,
        S::Core(
            asaroton_core::Error::UnsupportedRoomVersion(_)
            | asaroton_core::Error::CanonicalJson(_)
            | asaroton_core::Error::CanonicalJsonField(_)
            | asaroton_core::Error::NoCanonicalForm(_),
        ) => StatusCode::BAD_REQUEST,
        S::Json(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl From<asaroton_store::Error> for Error {
    fn from(e: asaroton_store::Error) -> Self {
        Self::Service(e.into())
    }
}

impl From<asaroton_core::Error> for Error {
    fn from(e: asaroton_core::Error) -> Self {
        Self::Service(e.into())
    }
}

impl From<asaroton_auth::AuthError> for Error {
    fn from(e: asaroton_auth::AuthError) -> Self {
        Self::Service(e.into())
    }
}

impl From<UiaaInfo> for Error {
    fn from(info: UiaaInfo) -> Self {
        Self::Uiaa(Box::new(info))
    }
}

impl Error {
    fn into_matrix(self) -> std::result::Result<MatrixError, UiaaInfo> {
        use asaroton_service::Error as S;
        let (kind, message, status) = match self {
            Self::Uiaa(info) => return Err(*info),
            Self::Matrix(kind, message, status) => (kind, message, status),
            Self::Service(S::Matrix {
                kind,
                status,
                message,
            }) => (kind, message, status),
            Self::Service(S::Custom {
                errcode,
                status,
                message,
            }) => {
                return Ok(MatrixError::new(
                    status,
                    ErrorBody::Json(serde_json::json!({ "errcode": errcode, "error": message })),
                ));
            }
            Self::Service(S::Relayed { status, body }) => {
                return Ok(MatrixError::new(status, ErrorBody::Json(body)));
            }
            Self::Service(S::InviteIgnored) => (
                ErrorKind::Forbidden,
                "The invitee does not accept invites from you.".to_owned(),
                StatusCode::FORBIDDEN,
            ),
            Self::Service(S::Auth(asaroton_auth::AuthError::UnknownToken { soft_logout })) => (
                ErrorKind::UnknownToken(unknown_token_data(soft_logout)),
                "This session token is no longer valid.".to_owned(),
                StatusCode::UNAUTHORIZED,
            ),
            Self::Service(S::Auth(asaroton_auth::AuthError::Expired)) => (
                ErrorKind::UnknownToken(unknown_token_data(true)),
                "Access token expired.".to_owned(),
                StatusCode::UNAUTHORIZED,
            ),
            Self::Service(S::Auth(asaroton_auth::AuthError::AccountExpired)) => {
                return Ok(MatrixError::new(
                    StatusCode::FORBIDDEN,
                    ErrorBody::Json(
                        serde_json::json!({"errcode":"ORG_MATRIX_EXPIRED_ACCOUNT","error":"The account validity period has ended."}),
                    ),
                ));
            }
            Self::Service(S::Auth(asaroton_auth::AuthError::Deactivated)) => (
                ErrorKind::UserDeactivated,
                "This account has been deactivated.".to_owned(),
                StatusCode::FORBIDDEN,
            ),
            // ruma adds `soft_logout: true`, as the spec has it for `M_USER_LOCKED`.
            Self::Service(S::Auth(asaroton_auth::AuthError::Locked)) => (
                ErrorKind::UserLocked,
                "This account has been locked.".to_owned(),
                StatusCode::UNAUTHORIZED,
            ),
            Self::Service(S::Auth(asaroton_auth::AuthError::Unavailable(m))) => (
                ErrorKind::Unknown,
                format!("Unable to validate the access token: {m}"),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            Self::Service(S::Store(asaroton_store::Error::NotFound(what))) => (
                ErrorKind::NotFound,
                format!("{what} not found"),
                StatusCode::NOT_FOUND,
            ),
            Self::Service(S::Core(asaroton_core::Error::UnsupportedRoomVersion(_))) => (
                ErrorKind::UnsupportedRoomVersion,
                "Unsupported room version.".to_owned(),
                StatusCode::BAD_REQUEST,
            ),
            Self::Service(S::Json(e)) => {
                (ErrorKind::BadJson, e.to_string(), StatusCode::BAD_REQUEST)
            }
            Self::Service(S::Core(
                e @ (asaroton_core::Error::CanonicalJson(_)
                | asaroton_core::Error::CanonicalJsonField(_)
                | asaroton_core::Error::NoCanonicalForm(_)),
            )) => (ErrorKind::BadJson, e.to_string(), StatusCode::BAD_REQUEST),
            Self::Service(e) => {
                tracing::error!(error = %e, "internal error");
                (
                    ErrorKind::Unknown,
                    "The homeserver could not complete this request.".to_owned(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                )
            }
            Self::Internal(msg) => {
                tracing::error!(error = %msg, "internal error");
                (
                    ErrorKind::Unknown,
                    "The homeserver could not complete this request.".to_owned(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                )
            }
        };
        Ok(MatrixError::new(
            status,
            ErrorBody::Standard(StandardErrorBody::new(kind, message)),
        ))
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let response = match self.into_matrix() {
            Ok(err) => UiaaResponse::MatrixError(err),
            Err(info) => UiaaResponse::AuthResponse(info),
        };
        match response.try_into_http_response::<Vec<u8>>() {
            Ok(resp) => resp.map(axum::body::Body::from).into_response(),
            Err(e) => {
                tracing::error!(error = %e, "failed to serialise error response");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"errcode":"M_UNKNOWN","error":"The homeserver could not complete this request."}"#,
                )
                    .into_response()
            }
        }
    }
}

fn unknown_token_data(soft_logout: bool) -> ruma::api::error::UnknownTokenErrorData {
    let mut data = ruma::api::error::UnknownTokenErrorData::new();
    data.soft_logout = soft_logout;
    data
}

#[cfg(test)]
mod tests {
    use ruma::server_name;

    use super::*;

    #[test]
    fn a_failure_of_the_database_is_no_answer_to_who_asks() {
        use asaroton_federation::Error as F;
        use asaroton_store::Error as S;

        let answer = |e: F| {
            let error = Error::federation_auth(e).into_matrix().unwrap();
            let body = match error.body {
                ErrorBody::Standard(body) => (body.kind.errcode().to_string(), body.message),
                other => panic!("{other:?}"),
            };
            (error.status_code, body.0, body.1)
        };
        let ours = (
            StatusCode::INTERNAL_SERVER_ERROR,
            "M_UNKNOWN".to_owned(),
            "The homeserver could not complete this request.".to_owned(),
        );
        let cut_off = || S::Interrupted("connection closed".into());
        assert_eq!(answer(cut_off().into()), ours);
        assert_eq!(
            answer(asaroton_service::Error::from(cut_off()).into()),
            ours
        );
        assert_eq!(answer(S::Corrupt("a key".into()).into()), ours);
        assert_eq!(answer(S::NotFound("table").into()), ours);

        let server = server_name!("remote.example").to_owned();
        for theirs in [F::NoKeys(server), F::Unauthorized("bad signature".into())] {
            let (status, errcode, _) = answer(theirs);
            assert_eq!(status, StatusCode::UNAUTHORIZED);
            assert_eq!(errcode, "M_UNAUTHORIZED");
        }
    }
}
