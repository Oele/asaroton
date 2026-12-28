//! Service errors, mapped to Matrix error codes by the API layer.

use ruma::api::error::ErrorKind;

/// A failure while handling a request.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A Matrix-level error the client should see: kind, HTTP status and message.
    #[error("{message}")]
    Matrix {
        kind: ErrorKind,
        status: http::StatusCode,
        message: String,
    },
    #[error(transparent)]
    Store(#[from] asaroton_store::Error),
    #[error(transparent)]
    Core(#[from] asaroton_core::Error),
    #[error(transparent)]
    Auth(#[from] asaroton_auth::AuthError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("accessing an operator task lock: {0}")]
    AdminTaskLock(#[source] std::io::Error),
    #[error("internal error: {0}")]
    Internal(String),
    /// A Matrix error whose errcode is outside ruma's set (unstable MSCs).
    #[error("{message}")]
    Custom {
        errcode: String,
        status: http::StatusCode,
        message: String,
    },
    /// An invite the invitee's filter drops silently (MSC4155); callers report success.
    #[error("invite ignored by the invitee")]
    InviteIgnored,
    /// A Matrix error another server gave, passed on to the client as it came: status and
    /// the whole body (a room's policy server refusing an event, Matrix v1.18).
    #[error("{status}: {body}")]
    Relayed {
        status: http::StatusCode,
        body: serde_json::Value,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The standard error response body (`errcode` and `error`) a client would get for this
    /// error; internal failures become `M_UNKNOWN` without their details.
    pub fn to_error_json(&self) -> serde_json::Value {
        match self {
            Error::Matrix { kind, message, .. } => {
                serde_json::json!({ "errcode": kind.errcode().to_string(), "error": message })
            }
            Error::Custom {
                errcode, message, ..
            } => {
                serde_json::json!({ "errcode": errcode, "error": message })
            }
            Error::Relayed { body, .. } => body.clone(),
            _ => serde_json::json!({ "errcode": "M_UNKNOWN", "error": "Internal server error" }),
        }
    }
    /// Whether this is an answer to what was asked, that asking again does not change: not a
    /// failure of this server or of another one that it needed, nor a limit that passes.
    pub fn is_refusal(&self) -> bool {
        match self {
            Error::Matrix { status, .. }
            | Error::Custom { status, .. }
            | Error::Relayed { status, .. } => {
                status.is_client_error() && *status != http::StatusCode::TOO_MANY_REQUESTS
            }
            _ => false,
        }
    }
    pub fn matrix(kind: ErrorKind, status: http::StatusCode, message: impl Into<String>) -> Self {
        Self::Matrix {
            kind,
            status,
            message: message.into(),
        }
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Forbidden, http::StatusCode::FORBIDDEN, message)
    }
    /// 429, with how long to wait.
    pub fn limit_exceeded(retry_after: std::time::Duration, message: impl Into<String>) -> Self {
        let mut limit = ruma::api::error::LimitExceededErrorData::new();
        limit.retry_after = Some(ruma::api::error::RetryAfter::Delay(retry_after));
        Self::matrix(
            ErrorKind::LimitExceeded(limit),
            http::StatusCode::TOO_MANY_REQUESTS,
            message,
        )
    }
    /// A room with this ID was deleted here, and not all of it is gone.
    pub fn room_is_leaving() -> Self {
        Self::limit_exceeded(
            std::time::Duration::from_secs(30),
            "This homeserver is still removing this room. Try again later.",
        )
    }
    pub fn event_too_large() -> Self {
        Self::matrix(
            ErrorKind::TooLarge,
            http::StatusCode::PAYLOAD_TOO_LARGE,
            "Event too large.",
        )
    }
    pub fn custom(
        errcode: impl Into<String>,
        status: http::StatusCode,
        message: impl Into<String>,
    ) -> Self {
        Self::Custom {
            errcode: errcode.into(),
            status,
            message: message.into(),
        }
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::NotFound, http::StatusCode::NOT_FOUND, message)
    }
    pub fn bad_json(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::BadJson, http::StatusCode::BAD_REQUEST, message)
    }
    pub fn invalid_param(message: impl Into<String>) -> Self {
        Self::matrix(
            ErrorKind::InvalidParam,
            http::StatusCode::BAD_REQUEST,
            message,
        )
    }
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::matrix(ErrorKind::Unknown, http::StatusCode::BAD_REQUEST, message)
    }
    pub fn unrecognized(message: impl Into<String>) -> Self {
        Self::matrix(
            ErrorKind::Unrecognized,
            http::StatusCode::NOT_FOUND,
            message,
        )
    }
    pub fn user_in_use() -> Self {
        Self::matrix(
            ErrorKind::UserInUse,
            http::StatusCode::BAD_REQUEST,
            "That Matrix user ID is already registered.",
        )
    }
    pub fn invalid_username(message: impl Into<String>) -> Self {
        Self::matrix(
            ErrorKind::InvalidUsername,
            http::StatusCode::BAD_REQUEST,
            message,
        )
    }
    pub fn unsupported_room_version() -> Self {
        Self::matrix(
            ErrorKind::UnsupportedRoomVersion,
            http::StatusCode::BAD_REQUEST,
            "Unsupported room version.",
        )
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}
