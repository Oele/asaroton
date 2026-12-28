//! `LiveKit` signalling through Asaroton: `GET {SIGNAL_PATH}/rtc` (WebSocket) and
//! `GET {SIGNAL_PATH}/rtc/validate` are forwarded to the SFU's own listener, so the SFU can
//! stay on the loopback interface and Asaroton can correct the TURN port in its answers
//! (see `asaroton_service::rtc::signal`).
//!
//! The same goes for `{SIGNAL_PATH}/rtc/v1` and `{SIGNAL_PATH}/rtc/v1/validate`, which
//! clients try first since the SFU got a second way to open the connection (the join request
//! travels in one parameter). The SFU answers both with the same messages, so the correction
//! of the TURN port applies to both. An SFU from before `/rtc/v1` answers 404 itself, and the
//! client falls back to `/rtc`.
//!
//! Before any of these, and before an SFU in this process, [`admit`] looks whether the holder of
//! the token may be in the call.

use asaroton_service::rtc::{
    admission::Refusal,
    signal::{SIGNAL_PATH, rewrite_turn_port},
};
use axum::{
    extract::{
        RawQuery, Request, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, HeaderValue, StatusCode, Uri, header::AUTHORIZATION},
    middleware::Next,
    response::{IntoResponse, Response},
};
use futures::{SinkExt, StreamExt};
use percent_encoding::percent_decode_str;
use tokio_tungstenite::tungstenite::{self, client::IntoClientRequest};

use crate::AppState;

fn upstream(app: &AppState) -> Option<(String, Option<u16>)> {
    let settings = app.services.config.rtc.as_ref()?;
    Some((settings.api_url.clone(), settings.advertised_turn_port))
}

/// The SFU's path for a request to the proxy: what follows the proxy's own prefix. Only the
/// paths registered for these handlers get here.
fn sfu_path(uri: &Uri) -> &str {
    uri.path().strip_prefix(SIGNAL_PATH).unwrap_or("/rtc")
}

/// The parameter that has the token when the `Authorization` header does not. Browsers cannot set
/// a header on a WebSocket; `LiveKit`'s native SDKs (Rust, and Android and iOS on top of it) do.
const TOKEN_PARAMETER: &str = "access_token";

fn is_token(pair: &&str) -> bool {
    let name = pair.split_once('=').map_or(*pair, |(name, _)| name);
    percent_decode_str(name).eq(TOKEN_PARAMETER.bytes())
}

/// The token of a request, from where the SFU would take it: the header counts first.
fn token_of(headers: &HeaderMap, uri: &Uri) -> Option<String> {
    if let Some(header) = headers.get(AUTHORIZATION).filter(|h| !h.is_empty()) {
        return Some(header.to_str().ok()?.strip_prefix("Bearer ")?.to_owned());
    }
    let pair = uri.query()?.split('&').find(is_token)?;
    let (_, token) = pair.split_once('=')?;
    Some(percent_decode_str(token).decode_utf8().ok()?.into_owned())
}

/// The address without the token.
fn without_token(uri: &Uri) -> Option<Uri> {
    let rest: Vec<&str> = uri.query()?.split('&').filter(|p| !is_token(p)).collect();
    let mut parts = uri.clone().into_parts();
    let path = uri.path();
    let whole = if rest.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{}", rest.join("&"))
    };
    parts.path_and_query = Some(whole.parse().ok()?);
    Uri::from_parts(parts).ok()
}

/// Lets a request go on to the SFU if the holder of its token may be in the call now. The token
/// then goes on in the header alone: so the SFU takes the one that was looked at, and it is in no
/// address, which could end up in a log.
///
/// `LiveKit`'s clients give up on a 401 or 403, also when they are connecting again. On a 503 they
/// go on trying for a while, with growing pauses.
pub async fn admit(State(app): State<AppState>, mut request: Request, next: Next) -> Response {
    let admitted = match token_of(request.headers(), request.uri()) {
        Some(token) => app.services.rtc_admit(&token).await.map(|()| token),
        None => Err(Refusal::InvalidToken),
    };
    let header = admitted.and_then(|token| {
        HeaderValue::try_from(format!("Bearer {token}")).map_err(|_| Refusal::InvalidToken)
    });
    match header {
        Ok(mut header) => {
            header.set_sensitive(true);
            request.headers_mut().insert(AUTHORIZATION, header);
            if let Some(uri) = without_token(request.uri()) {
                *request.uri_mut() = uri;
            }
            next.run(request).await
        }
        Err(Refusal::InvalidToken) => (StatusCode::UNAUTHORIZED, "invalid token").into_response(),
        Err(Refusal::Barred) => {
            (StatusCode::FORBIDDEN, "you may not be in this call").into_response()
        }
        Err(Refusal::Unknown) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "whether you may be in this call cannot be looked up now",
        )
            .into_response(),
    }
}

/// The header with the token, for the SFU.
fn token_header(headers: &HeaderMap) -> Option<HeaderValue> {
    headers.get(AUTHORIZATION).cloned()
}

/// The request that opens the signalling connection to the SFU.
fn sfu_request(
    url: &str,
    authorization: Option<HeaderValue>,
) -> tungstenite::Result<tungstenite::handshake::client::Request> {
    let mut request = url.into_client_request()?;
    if let Some(authorization) = authorization {
        request.headers_mut().insert(AUTHORIZATION, authorization);
    }
    Ok(request)
}

/// `GET .../signal/rtc/validate` and `.../signal/rtc/v1/validate`: the SFU's token check,
/// which `LiveKit` clients call to get a readable error when the WebSocket connection is
/// refused.
pub async fn validate(
    State(app): State<AppState>,
    uri: Uri,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Some((api_url, _)) = upstream(&app) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let url = format!(
        "{api_url}{}{}",
        sfu_path(&uri),
        query.map_or(String::new(), |q| format!("?{q}"))
    );
    let mut request = reqwest::Client::new().get(&url);
    if let Some(authorization) = token_header(&headers) {
        request = request.header(AUTHORIZATION, authorization);
    }
    match request.send().await {
        Ok(resp) => {
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let body = resp.text().await.unwrap_or_default();
            (status, body).into_response()
        }
        Err(e) => {
            tracing::warn!(error = %e.without_url(), "SFU validate request failed");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}

/// `GET .../signal/rtc` and `.../signal/rtc/v1`: the signalling WebSocket, relayed to the SFU.
pub async fn websocket(
    State(app): State<AppState>,
    uri: Uri,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let Some((api_url, turn_port)) = upstream(&app) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let ws_base = api_url
        .strip_prefix("https://")
        .map(|rest| format!("wss://{rest}"))
        .or_else(|| {
            api_url
                .strip_prefix("http://")
                .map(|rest| format!("ws://{rest}"))
        })
        .unwrap_or(api_url);
    let url = format!(
        "{ws_base}{}{}",
        sfu_path(&uri),
        query.map_or(String::new(), |q| format!("?{q}"))
    );
    let closing = app.closing.clone();
    let authorization = token_header(&headers);
    ws.on_upgrade(move |socket| relay(socket, url, authorization, turn_port, closing))
}

async fn relay(
    client: WebSocket,
    upstream_url: String,
    authorization: Option<HeaderValue>,
    turn_port: Option<u16>,
    closing: asaroton_service::closing::Closing,
) {
    let connecting = async {
        tokio_tungstenite::connect_async(sfu_request(&upstream_url, authorization)?).await
    };
    let (sfu, _) = match connecting.await {
        Ok(conn) => conn,
        Err(e) => {
            tracing::warn!(error = %e, "could not open the SFU signalling connection");
            let mut client = client;
            let _ = client.close().await;
            return;
        }
    };
    let (mut to_client, mut from_client) = client.split();
    let (mut to_sfu, mut from_sfu) = sfu.split();

    let client_to_sfu = async {
        while let Some(Ok(msg)) = from_client.next().await {
            let out = match msg {
                Message::Binary(b) => tungstenite::Message::Binary(b),
                Message::Text(t) => tungstenite::Message::Text(t.as_str().into()),
                Message::Ping(p) => tungstenite::Message::Ping(p),
                Message::Pong(p) => tungstenite::Message::Pong(p),
                Message::Close(_) => break,
            };
            if to_sfu.send(out).await.is_err() {
                break;
            }
        }
        let _ = to_sfu.close().await;
    };
    let sfu_to_client = async {
        while let Some(Ok(msg)) = from_sfu.next().await {
            let out = match msg {
                tungstenite::Message::Binary(b) => Message::Binary(match turn_port {
                    Some(port) => rewrite_turn_port(&b, port).map_or(b, Into::into),
                    None => b,
                }),
                tungstenite::Message::Text(t) => Message::Text(t.as_str().into()),
                tungstenite::Message::Ping(p) => Message::Ping(p),
                tungstenite::Message::Pong(p) => Message::Pong(p),
                tungstenite::Message::Close(_) => break,
                tungstenite::Message::Frame(_) => continue,
            };
            if to_client.send(out).await.is_err() {
                break;
            }
        }
        let _ = to_client.close().await;
    };
    tokio::select! {
        () = client_to_sfu => {}
        () = sfu_to_client => {}
        // A server that stops lets go of the connection, so that the client opens its next
        // one to the server that follows; the call itself runs between client and SFU.
        () = closing.begun() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_token_is_read_where_the_sfu_would_read_it() {
        let token = |header: Option<&str>, query: &str| {
            let mut headers = HeaderMap::new();
            if let Some(header) = header {
                headers.insert(AUTHORIZATION, header.parse().unwrap());
            }
            token_of(&headers, &format!("/rtc{query}").parse().unwrap())
        };
        assert_eq!(token(None, ""), None);
        assert_eq!(token(None, "?sdk=js&access_token"), None);
        assert_eq!(
            token(None, "?access_token=a.b.c&sdk=js").as_deref(),
            Some("a.b.c")
        );
        assert_eq!(
            token(None, "?sdk=js&access%5Ftoken=a%2Eb.c").as_deref(),
            Some("a.b.c")
        );
        assert_eq!(
            token(None, "?access_token=one&access_token=two").as_deref(),
            Some("one")
        );
        assert_eq!(
            token(Some("Bearer a.b.c"), "?access_token=x").as_deref(),
            Some("a.b.c")
        );
        assert_eq!(token(Some(""), "?access_token=x").as_deref(), Some("x"));
        // As the SFU: a header of another kind is not passed over.
        assert_eq!(token(Some("Basic abc"), "?access_token=x"), None);
    }

    #[test]
    fn the_address_that_goes_on_has_no_token() {
        let rest = |query: &str| {
            let uri: Uri = format!("{SIGNAL_PATH}/rtc/v1{query}").parse().unwrap();
            without_token(&uri).map(|uri| uri.to_string())
        };
        let with = |query: &str| Some(format!("{SIGNAL_PATH}/rtc/v1{query}"));
        assert_eq!(rest(""), None);
        assert_eq!(rest("?access_token=a.b.c"), with(""));
        assert_eq!(
            rest("?join_request=CgA%3D&access_token=a&x&access%5ftoken=b&protocol=16"),
            with("?join_request=CgA%3D&x&protocol=16")
        );
    }

    #[test]
    fn a_token_in_the_authorization_header_goes_on_to_the_sfu() {
        let mut headers = HeaderMap::new();
        assert!(token_header(&headers).is_none());
        let none = sfu_request("ws://127.0.0.1:7880/rtc?access_token=x", None).unwrap();
        assert!(none.headers().get(AUTHORIZATION).is_none());
        assert_eq!(none.uri().query(), Some("access_token=x"));

        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer a.b.c"));
        headers.insert("cookie", HeaderValue::from_static("not for the SFU"));
        let with = sfu_request("ws://127.0.0.1:7880/rtc/v1", token_header(&headers)).unwrap();
        assert_eq!(with.headers().get(AUTHORIZATION).unwrap(), "Bearer a.b.c");
        assert!(with.headers().get("cookie").is_none());
    }

    /// The relay, with a WebSocket server in the SFU's place that says what it was sent.
    #[tokio::test]
    #[allow(clippy::result_large_err)] // the shape of the callback is the library's
    async fn the_sfu_sees_the_header_on_the_signalling_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let sfu = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut seen = None;
            let callback =
                |request: &tungstenite::handshake::server::Request,
                 response: tungstenite::handshake::server::Response| {
                    seen = request.headers().get(AUTHORIZATION).cloned();
                    Ok(response)
                };
            let _socket = tokio_tungstenite::accept_hdr_async(stream, callback)
                .await
                .unwrap();
            seen
        });
        let request = sfu_request(
            &format!("ws://{address}/rtc"),
            Some(HeaderValue::from_static("Bearer a.b.c")),
        )
        .unwrap();
        let _connection = tokio_tungstenite::connect_async(request).await.unwrap();
        assert_eq!(sfu.await.unwrap().unwrap(), "Bearer a.b.c");
    }

    #[test]
    fn the_path_for_the_sfu_is_what_follows_the_prefix() {
        for path in ["/rtc", "/rtc/validate", "/rtc/v1", "/rtc/v1/validate"] {
            let uri: Uri = format!("{SIGNAL_PATH}{path}?access_token=x")
                .parse()
                .unwrap();
            assert_eq!(sfu_path(&uri), path);
        }
    }
}
