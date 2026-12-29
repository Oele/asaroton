//! Federation errors.

use ruma::{OwnedServerName, RoomVersionId, ServerName};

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
    /// With what was allowed, and the size that the server gave if it did.
    #[error("the response from {0} is larger than the {1} bytes allowed")]
    TooLarge(OwnedServerName, usize, Option<u64>),
    #[error("no signing keys available for {0}")]
    NoKeys(OwnedServerName),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("authentication failed: {0}")]
    Unauthorized(String),
    #[error("event rejected: {0}")]
    Rejected(String),
    /// An event whose signature could not be checked now, as nobody could be asked for the key of
    /// its server. That says nothing about the event. With the server, if that is known.
    #[error("event rejected: {0}")]
    Unverified(String, Option<OwnedServerName>),
    /// What a pushed event builds on cannot be had now, so that the event cannot be judged yet.
    #[error("what the event builds on cannot be had now: {0}")]
    Waits(String),
    /// A room version that one of the two servers cannot use, as this server tells the other.
    #[error("{message} ({room_version})")]
    IncompatibleRoomVersion {
        room_version: RoomVersionId,
        message: &'static str,
    },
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
    /// write did not finish, or the database answered with a transient condition (connection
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

    /// Whether the database had no room left.
    pub(crate) fn is_full(&self) -> bool {
        match self {
            Error::Store(e) | Error::Service(asaroton_service::Error::Store(e)) => e.is_full(),
            _ => false,
        }
    }

    /// Whether another server could not be reached, or stopped answering.
    pub(crate) fn is_no_answer(&self) -> bool {
        matches!(self, Error::Transport(..) | Error::Discovery(..))
    }

    /// Whether another server failed to give something in a way that may be over later: it could
    /// not be reached, was too busy or had a failure of its own. Not when it said no.
    pub(crate) fn may_pass(&self) -> bool {
        match self {
            Error::Transport(..)
            | Error::Discovery(..)
            | Error::Unverified(..)
            | Error::Waits(_) => true,
            Error::RemoteError { status, .. } => {
                status.is_server_error() || *status == http::StatusCode::TOO_MANY_REQUESTS
            }
            _ => false,
        }
    }
}

/// An errcode of a remote error body that has no kind of its own here, kept verbatim for the
/// client. Not one that a client takes to be about its own session or this server: it would
/// log out, or no longer use an endpoint, because of what another server thinks of ours.
fn relayed_errcode(body: &str) -> Option<String> {
    const ABOUT_THE_CLIENT: [&str; 9] = [
        "M_UNKNOWN_TOKEN",
        "M_MISSING_TOKEN",
        "M_UNAUTHORIZED",
        "M_USER_LOCKED",
        "M_USER_SUSPENDED",
        "M_USER_DEACTIVATED",
        "M_CONSENT_NOT_GIVEN",
        "M_RESOURCE_LIMIT_EXCEEDED",
        "M_UNRECOGNIZED",
    ];
    let code = serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("errcode")?
        .as_str()?
        .to_owned();
    let is_code = (1..=255).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
    (is_code && !ABOUT_THE_CLIENT.contains(&code.as_str())).then_some(code)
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

/// The body of an `M_INCOMPATIBLE_ROOM_VERSION` error.
fn incompatible_room_version(room_version: Option<&str>, message: &str) -> serde_json::Value {
    let mut body =
        serde_json::json!({ "errcode": "M_INCOMPATIBLE_ROOM_VERSION", "error": message });
    if let Some(version) = room_version {
        body["room_version"] = version.into();
    }
    body
}

/// What a client is told when `server` answered `M_INCOMPATIBLE_ROOM_VERSION`: the same, with
/// the version it gave. `None` for any other answer.
fn relayed_room_version_error(server: &ServerName, body: &str) -> Option<serde_json::Value> {
    let answer: serde_json::Value = serde_json::from_str(body).ok()?;
    if answer.get("errcode")?.as_str()? != "M_INCOMPATIBLE_ROOM_VERSION" {
        return None;
    }
    let text = |key: &str| answer.get(key).and_then(serde_json::Value::as_str);
    let message = format!("{server}: {}", text("error").unwrap_or_default());
    Some(incompatible_room_version(text("room_version"), &message))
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
            Error::IncompatibleRoomVersion {
                room_version,
                message,
            } => asaroton_service::Error::Relayed {
                status: http::StatusCode::BAD_REQUEST,
                body: incompatible_room_version(Some(room_version.as_str()), message),
            },
            Error::RemoteError {
                server,
                status,
                body,
            } => {
                // This one says which version the room has, which a client needs to tell its
                // user: `room_version` is required with it (tracker #452).
                if status.is_client_error()
                    && status != http::StatusCode::UNAUTHORIZED
                    && let Some(body) = relayed_room_version_error(&server, &body)
                {
                    return asaroton_service::Error::Relayed { status, body };
                }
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
                                "M_UNSUPPORTED_ROOM_VERSION" => ErrorKind::UnsupportedRoomVersion,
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
                    && let Some(code) = relayed_errcode(&body)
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
            Error::Rejected(m) | Error::Unverified(m, _) | Error::Waits(m) => {
                asaroton_service::Error::matrix(
                    ErrorKind::Forbidden,
                    http::StatusCode::FORBIDDEN,
                    m,
                )
            }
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
    fn an_incompatible_room_version_keeps_its_code_and_version() {
        use asaroton_service::Error as Service;
        let own: Service = Error::IncompatibleRoomVersion {
            room_version: ruma::RoomVersionId::V1,
            message: "no",
        }
        .into();
        let remote = |status, body: &str| -> Service {
            Error::RemoteError {
                server: server_name!("remote.example").to_owned(),
                status,
                body: body.to_owned(),
            }
            .into()
        };
        let refused = r#"{"errcode":"M_INCOMPATIBLE_ROOM_VERSION","error":"upgrade","room_version":"org.example.x"}"#;
        for (e, version, message) in [
            (own, "1", "no"),
            (
                remote(http::StatusCode::BAD_REQUEST, refused),
                "org.example.x",
                "remote.example: upgrade",
            ),
        ] {
            let Service::Relayed { status, body } = e else {
                panic!("{e:?}");
            };
            assert_eq!(status, http::StatusCode::BAD_REQUEST);
            assert_eq!(
                body,
                serde_json::json!({
                    "errcode": "M_INCOMPATIBLE_ROOM_VERSION", "error": message, "room_version": version,
                })
            );
        }
        // Never a 401 or a server's failure passed off as the client's.
        for status in [
            http::StatusCode::UNAUTHORIZED,
            http::StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert_eq!(
                status_of(&remote(status, refused)),
                http::StatusCode::BAD_GATEWAY
            );
        }
        let other = remote(
            http::StatusCode::BAD_REQUEST,
            r#"{"errcode":"M_UNSUPPORTED_ROOM_VERSION","error":"no"}"#,
        );
        assert_eq!(
            other.to_error_json()["errcode"],
            "M_UNSUPPORTED_ROOM_VERSION"
        );
    }

    fn status_of(e: &asaroton_service::Error) -> http::StatusCode {
        match e {
            asaroton_service::Error::Matrix { status, .. }
            | asaroton_service::Error::Custom { status, .. }
            | asaroton_service::Error::Relayed { status, .. } => *status,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_remote_code_reaches_the_client_unless_it_is_about_the_client() {
        let code = |code: &str| {
            super::relayed_errcode(&serde_json::json!({ "errcode": code }).to_string())
        };
        for passed in ["M_EXAMPLE_REASON", "ORG.EXAMPLE.REASON", "M_LIMIT_EXCEEDED"] {
            assert_eq!(code(passed).as_deref(), Some(passed));
        }
        for kept_back in [
            "M_UNKNOWN_TOKEN",
            "M_USER_LOCKED",
            "M_UNRECOGNIZED",
            "",
            "no code",
        ] {
            assert_eq!(code(kept_back), None, "{kept_back:?}");
        }
        assert_eq!(super::relayed_errcode("[]"), None);
        assert_eq!(super::relayed_errcode(r#"{"errcode":5}"#), None);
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
