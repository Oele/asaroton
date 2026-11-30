//! Federation errors.

use ruma::OwnedServerName;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("could not resolve server {0}: {1}")]
    Discovery(OwnedServerName, String),
    #[error("request to {0} failed: {1}")]
    Transport(OwnedServerName, String),
    #[error("{server} answered {status}: {body}")]
    RemoteError {
        server: OwnedServerName,
        status: http::StatusCode,
        body: String,
    },
    #[error("the response from {0} is larger than the {1} bytes allowed")]
    TooLarge(OwnedServerName, usize),
    #[error("no signing keys available for {0}")]
    NoKeys(OwnedServerName),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("authentication failed: {0}")]
    Unauthorized(String),
    #[error("event rejected: {0}")]
    Rejected(String),
    #[error(transparent)]
    Service(#[from] asaroton_service::Error),
    #[error(transparent)]
    Core(#[from] asaroton_core::Error),
    #[error(transparent)]
    Store(#[from] asaroton_store::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Whether this is a failure of this server rather than anything about what another
    /// server sent or did: the database (a pool that timed out, a write that did not finish,
    /// data it could not read back) or an internal error. Trying again later may well
    /// succeed, so an incoming transaction that meets one is answered with an error and sent
    /// again (tracker issue 114).
    ///
    /// Not local: an event that is refused (`Rejected`, failed signatures, a malformed
    /// event), a request that is not allowed, and whatever another server answered or failed
    /// to answer. Nor the store's two definite answers, "not found" and "already exists".
    pub fn is_local(&self) -> bool {
        fn store(e: &asaroton_store::Error) -> bool {
            !matches!(
                e,
                asaroton_store::Error::NotFound(_) | asaroton_store::Error::AlreadyExists(_)
            )
        }
        match self {
            Error::Store(e) | Error::Service(asaroton_service::Error::Store(e)) => store(e),
            Error::Service(asaroton_service::Error::Internal(_)) => true,
            _ => false,
        }
    }
}

/// An errcode outside the `M_` namespace in a remote error body, kept verbatim for the client.
fn custom_errcode(body: &str) -> Option<String> {
    let code = serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("errcode")?
        .as_str()?
        .to_owned();
    (!code.starts_with("M_")).then_some(code)
}

impl From<Error> for asaroton_service::Error {
    fn from(e: Error) -> Self {
        use ruma::api::error::ErrorKind;
        match e {
            Error::Service(s) => s,
            Error::Core(c) => c.into(),
            Error::Store(s) => s.into(),
            Error::Json(j) => j.into(),
            Error::RemoteError {
                server,
                status,
                body,
            } => {
                // Pass through Matrix errors from the remote where sensible.
                let (kind, message) = serde_json::from_str::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| {
                        let code = v.get("errcode")?.as_str()?.to_owned();
                        let msg = v
                            .get("error")
                            .and_then(|m| m.as_str())
                            .unwrap_or("")
                            .to_owned();
                        Some((code, msg))
                    })
                    .map_or(
                        (ErrorKind::Unknown, format!("{server} answered {status}")),
                        |(code, msg)| {
                            let kind = match code.as_str() {
                                "M_FORBIDDEN" => ErrorKind::Forbidden,
                                "M_NOT_FOUND" => ErrorKind::NotFound,
                                "M_UNSUPPORTED_ROOM_VERSION" | "M_INCOMPATIBLE_ROOM_VERSION" => {
                                    ErrorKind::UnsupportedRoomVersion
                                }
                                "M_MISSING_PARAM" => ErrorKind::MissingParam,
                                "M_INVALID_PARAM" => ErrorKind::InvalidParam,
                                "M_BAD_JSON" => ErrorKind::BadJson,
                                "M_UNABLE_TO_GRANT_JOIN" => ErrorKind::UnableToGrantJoin,
                                "M_UNABLE_TO_AUTHORISE_JOIN" => ErrorKind::UnableToAuthorizeJoin,
                                _ => ErrorKind::Unknown,
                            };
                            (kind, format!("{server}: {msg}"))
                        },
                    );
                let status = if status.is_client_error() {
                    status
                } else {
                    http::StatusCode::BAD_GATEWAY
                };
                if kind == ErrorKind::Unknown
                    && let Some(code) = custom_errcode(&body)
                {
                    return asaroton_service::Error::custom(code, status, message);
                }
                asaroton_service::Error::matrix(kind, status, message)
            }
            Error::Discovery(s, m) | Error::Transport(s, m) => asaroton_service::Error::matrix(
                ErrorKind::Unknown,
                http::StatusCode::BAD_GATEWAY,
                format!("{s}: {m}"),
            ),
            Error::TooLarge(..) => asaroton_service::Error::matrix(
                ErrorKind::TooLarge,
                http::StatusCode::BAD_GATEWAY,
                "The remote content is too large.",
            ),
            Error::NoKeys(s) => asaroton_service::Error::matrix(
                ErrorKind::Unknown,
                http::StatusCode::BAD_GATEWAY,
                format!("no keys for {s}"),
            ),
            Error::Unauthorized(m) => asaroton_service::Error::matrix(
                ErrorKind::Unauthorized,
                http::StatusCode::UNAUTHORIZED,
                m,
            ),
            Error::Rejected(m) => asaroton_service::Error::matrix(
                ErrorKind::Forbidden,
                http::StatusCode::FORBIDDEN,
                m,
            ),
            Error::Protocol(m) => asaroton_service::Error::matrix(
                ErrorKind::Unknown,
                http::StatusCode::BAD_GATEWAY,
                m,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use ruma::server_name;

    use super::Error;

    #[test]
    fn local_errors_are_this_servers_failures() {
        use asaroton_store::Error as Store;
        // What the pool says when no connection became free in time.
        let pool_timeout = || Store::Database(sqlx::Error::PoolTimedOut);
        let local = [
            Error::Store(pool_timeout()),
            Error::Store(Store::Interrupted("cancelled".into())),
            Error::Store(Store::Corrupt("bad row".into())),
            Error::Service(asaroton_service::Error::Store(pool_timeout())),
            Error::Service(asaroton_service::Error::internal("oops")),
        ];
        for e in &local {
            assert!(e.is_local(), "{e}");
        }
        let refused = [
            Error::Rejected("event failed authorization: no".into()),
            Error::Rejected("Your server isn't divulging details about prev_events".into()),
            Error::Unauthorized("bad signature".into()),
            Error::Protocol("wrong event".into()),
            Error::NoKeys(server_name!("remote.example").to_owned()),
            Error::Transport(server_name!("remote.example").to_owned(), "down".into()),
            Error::RemoteError {
                server: server_name!("remote.example").to_owned(),
                status: http::StatusCode::INTERNAL_SERVER_ERROR,
                body: String::new(),
            },
            Error::Store(Store::NotFound("device")),
            Error::Store(Store::AlreadyExists("alias")),
            Error::Service(asaroton_service::Error::forbidden("no")),
            Error::Json(serde_json::from_str::<u8>("x").unwrap_err()),
        ];
        for e in &refused {
            assert!(!e.is_local(), "{e}");
        }
    }
}
