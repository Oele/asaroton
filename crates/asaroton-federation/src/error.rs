//! Federation errors.

use ruma::OwnedServerName;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Federation with {0} is not permitted on this server.")]
    FederationDenied(OwnedServerName),
    #[error("could not resolve server {0}: {1}")]
    Discovery(OwnedServerName, String),
    #[error("request to {0} failed: {1}")]
    Transport(OwnedServerName, String),
    #[error("{server} answered {status}: {}", shortened(body))]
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
    /// Whether this is a passing failure of this server, which trying again later may well
    /// get past: the database pool timed out or closed, the connection or the disk failed, a
    /// write did not finish, or Postgres answered with a transient condition (connection
    /// lost, serialization failure or deadlock, out of resources, shutting down, a lock not
    /// available, a system error). An incoming transaction that meets one is answered with an
    /// error and sent again (tracker issue 114).
    ///
    /// Not local: an event that is refused (`Rejected`, failed signatures, a malformed
    /// event), a request that is not allowed, whatever another server answered or failed to
    /// answer, and this server's *permanent* faults (a data or constraint error, a corrupt
    /// row, an internal error): those would fail again on every retry and hold up the sender
    /// for nothing, so the event fails as before.
    pub fn is_local(&self) -> bool {
        match self {
            Error::Store(e) | Error::Service(asaroton_service::Error::Store(e)) => e.is_transient(),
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

/// The beginning of a remote error answer, for messages and logs: a Matrix error is a short
/// JSON object, and anything else is not worth a long log line (tracker #156).
fn shortened(body: &str) -> std::borrow::Cow<'_, str> {
    const SHOWN: usize = 512;
    if body.len() <= SHOWN {
        return body.into();
    }
    let mut end = SHOWN;
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… ({} bytes)", &body[..end], body.len()).into()
}

impl From<Error> for asaroton_service::Error {
    fn from(e: Error) -> Self {
        use ruma::api::error::ErrorKind;
        match e {
            Error::FederationDenied(_) => asaroton_service::Error::forbidden(e.to_string()),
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
                // A 401 here would tell the client that its own access token is no good, and
                // clients log out on it (tracker #153, after Synapse's GHSA-95fh): what another
                // server thinks of this server's request is a gateway failure.
                let status = if status.is_client_error() && status != http::StatusCode::UNAUTHORIZED
                {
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
    fn long_remote_errors_are_shortened() {
        let server = ruma::OwnedServerName::try_from("example.org").unwrap();
        let short = Error::RemoteError {
            server: server.clone(),
            status: http::StatusCode::NOT_FOUND,
            body: r#"{"errcode":"M_NOT_FOUND"}"#.to_owned(),
        };
        assert_eq!(
            short.to_string(),
            r#"example.org answered 404 Not Found: {"errcode":"M_NOT_FOUND"}"#
        );
        let long = Error::RemoteError {
            server,
            status: http::StatusCode::INTERNAL_SERVER_ERROR,
            body: "é".repeat(40_000),
        };
        let text = long.to_string();
        assert!(text.len() < 700, "{}", text.len());
        assert!(text.ends_with("… (80000 bytes)"), "{text}");
    }

    #[test]
    fn a_remote_401_is_no_logout() {
        let remote = |status: http::StatusCode, errcode: &str| -> asaroton_service::Error {
            Error::RemoteError {
                server: server_name!("remote.example").to_owned(),
                status,
                body: format!(r#"{{"errcode":"{errcode}","error":"no"}}"#),
            }
            .into()
        };
        for errcode in [
            "M_UNKNOWN_TOKEN",
            "M_MISSING_TOKEN",
            "M_FORBIDDEN",
            "ORG_EXAMPLE",
        ] {
            let e = remote(http::StatusCode::UNAUTHORIZED, errcode);
            assert!(
                matches!(
                    e,
                    asaroton_service::Error::Matrix { status, .. }
                        | asaroton_service::Error::Custom { status, .. }
                        if status == http::StatusCode::BAD_GATEWAY
                ),
                "{errcode}: {e:?}"
            );
        }
        let e = remote(http::StatusCode::FORBIDDEN, "M_FORBIDDEN");
        assert!(
            matches!(e, asaroton_service::Error::Matrix { status, .. } if status == http::StatusCode::FORBIDDEN),
            "{e:?}"
        );
    }

    #[test]
    fn local_errors_are_this_servers_failures() {
        use asaroton_store::Error as Store;
        // What the pool says when no connection became free in time.
        let pool_timeout = || Store::Database(sqlx::Error::PoolTimedOut);
        let local = [
            Error::Store(pool_timeout()),
            Error::Store(Store::Database(sqlx::Error::PoolClosed)),
            Error::Store(Store::Interrupted("cancelled".into())),
            Error::Service(asaroton_service::Error::Store(pool_timeout())),
        ];
        for e in &local {
            assert!(e.is_local(), "{e}");
        }
        let refused = [
            Error::Rejected("event failed authorization: no".into()),
            Error::Rejected(
                "The received event still has missing predecessors after backfill.".into(),
            ),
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
            // Permanent faults of this server: they would fail on every retry.
            Error::Store(Store::Corrupt("bad row".into())),
            Error::Store(Store::Database(sqlx::Error::RowNotFound)),
            Error::Service(asaroton_service::Error::internal("oops")),
        ];
        for e in &refused {
            assert!(!e.is_local(), "{e}");
        }
    }
}
