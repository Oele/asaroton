//! Media endpoints: legacy `/_matrix/media/*` and authenticated `/_matrix/client/v1/media/*`.

use asaroton_service::media::{Announced, MediaBody, MediaFile, ServedMedia};
use axum::body::HttpBody as _;
use ruma::{
    OwnedServerName, UInt,
    api::client::{
        authenticated_media as am,
        media::{self, create_content, create_content_async, create_mxc_uri, get_media_config},
    },
    http_headers::{ContentDisposition, ContentDispositionType},
};

use crate::{AppState, Error, Result, Ruma};

fn disposition_of(content_type: &str, filename: Option<String>) -> ContentDisposition {
    // Only a safe allow-list of types is rendered inline; everything else downloads.
    let inline = matches!(
        content_type,
        "text/css"
            | "text/plain"
            | "text/csv"
            | "application/json"
            | "application/ld+json"
            | "image/jpeg"
            | "image/gif"
            | "image/png"
            | "image/apng"
            | "image/webp"
            | "image/avif"
            | "video/mp4"
            | "video/webm"
            | "video/ogg"
            | "video/quicktime"
            | "audio/mp4"
            | "audio/webm"
            | "audio/aac"
            | "audio/mpeg"
            | "audio/ogg"
            | "audio/wave"
            | "audio/wav"
            | "audio/x-wav"
            | "audio/x-pn-wav"
            | "audio/flac"
            | "audio/x-flac"
    );
    let ty = if inline {
        ContentDispositionType::Inline
    } else {
        ContentDispositionType::Attachment
    };
    ContentDisposition::new(ty).with_filename(filename)
}

/// The body of media to send, and its length: a stored file is streamed from disk (tracker
/// #156: each download held the whole file in memory about three times over).
pub(crate) fn media_body(body: MediaBody) -> (axum::body::Body, u64) {
    match body {
        MediaBody::File { file, len } => (
            axum::body::Body::from_stream(tokio_util::io::ReaderStream::with_capacity(
                file,
                64 * 1024,
            )),
            len,
        ),
        MediaBody::Bytes(bytes) => {
            let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            (axum::body::Body::from(bytes), len)
        }
    }
}

/// What a browser may do with a file that it shows as a page: the policy that the specification
/// recommends.
const SECURITY_POLICY: &str = "sandbox; default-src 'none'; script-src 'none'; \
    plugin-types application/pdf; style-src 'unsafe-inline'; object-src 'self';";

/// A download's response. `filename` instead of the uploaded name when the request names one.
fn download_response(media: ServedMedia, filename: Option<String>) -> axum::response::Response {
    let disposition = disposition_of(&media.content_type, filename.or(media.filename));
    let (body, len) = media_body(media.body);
    media_response(body, len, &media.content_type, &disposition)
}

fn thumbnail_response(file: MediaFile) -> axum::response::Response {
    let disposition = disposition_of(&file.content_type, file.filename);
    let (body, len) = media_body(MediaBody::Bytes(file.bytes));
    media_response(body, len, &file.content_type, &disposition)
}

fn media_response(
    body: axum::body::Body,
    len: u64,
    content_type: &str,
    disposition: &ContentDisposition,
) -> axum::response::Response {
    use http::{HeaderValue, header};
    let content_type = HeaderValue::from_str(content_type)
        .unwrap_or(HeaderValue::from_static("application/octet-stream"));
    let mut resp = axum::response::Response::new(body);
    let headers = resp.headers_mut();
    headers.insert(header::CONTENT_TYPE, content_type);
    if let Ok(value) = HeaderValue::from_str(&disposition.to_string()) {
        headers.insert(header::CONTENT_DISPOSITION, value);
    }
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(SECURITY_POLICY),
    );
    headers.insert(
        header::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static("cross-origin"),
    );
    crate::extract::add_cors(headers);
    resp
}

/// `DELETE /_matrix/client/unstable/org.matrix.msc2278/media/{serverName}/{mediaId}`: whoever
/// uploaded a file has it deleted.
pub async fn delete(
    axum::extract::State(services): axum::extract::State<AppState>,
    headers: http::HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    axum::extract::Path((server, media_id)): axum::extract::Path<(String, String)>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let deleted = async {
        // Also a suspended account may: like redacting its own messages, it takes something back.
        let sender =
            crate::extract::authenticate_headers(&services, &headers, query.as_deref()).await?;
        let server = OwnedServerName::try_from(server)
            .map_err(|_| Error::invalid_param("Invalid server name."))?;
        services
            .delete_own_media(&sender.user_id, &server, &media_id)
            .await?;
        Ok::<_, Error>(())
    };
    match deleted.await {
        Ok(()) => {
            let mut resp = axum::Json(serde_json::json!({})).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        Err(e) => e.into_response(),
    }
}

#[allow(deprecated)]
pub async fn config(
    app: AppState,
    _req: Ruma<get_media_config::v3::Request>,
) -> Result<get_media_config::v3::Response> {
    Ok(get_media_config::v3::Response::new(Some(
        UInt::try_from(app.config.max_upload).unwrap_or(UInt::MAX),
    )))
}

pub async fn config_v1(
    app: AppState,
    req: Ruma<am::get_media_config::v1::Request>,
) -> Result<am::get_media_config::v1::Response> {
    let _ = req.sender()?;
    Ok(am::get_media_config::v1::Response::new(Some(
        UInt::try_from(app.config.max_upload).unwrap_or(UInt::MAX),
    )))
}

pub async fn upload(
    app: AppState,
    mut req: Ruma<create_content::v3::Request>,
) -> Result<create_content::v3::Response> {
    let file = req.take_upload();
    let sender = req.sender()?;
    let limited = !crate::ratelimit::is_exempt(&app, sender).await;
    let uri = app
        .upload_media(
            &sender.user_id,
            None,
            Announced {
                content_type: req.body.content_type.as_deref(),
                filename: req.body.filename.as_deref(),
                at_least: file.size_hint().lower(),
            },
            limited,
            file.into_data_stream(),
        )
        .await?;
    Ok(create_content::v3::Response::new(uri))
}

pub async fn create(
    app: AppState,
    req: Ruma<create_mxc_uri::v1::Request>,
) -> Result<create_mxc_uri::v1::Response> {
    let sender = req.sender()?;
    let limited = !crate::ratelimit::is_exempt(&app, sender).await;
    let (uri, expires) = app.create_media_id(&sender.user_id, limited).await?;
    let mut resp = create_mxc_uri::v1::Response::new(uri);
    resp.unused_expires_at = Some(ruma::MilliSecondsSinceUnixEpoch(
        UInt::try_from(expires.max(0)).unwrap_or(UInt::MAX),
    ));
    Ok(resp)
}

pub async fn upload_async(
    app: AppState,
    mut req: Ruma<create_content_async::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let file = req.take_upload();
    let sender = req.sender()?;
    if req.body.server_name != app.server_name() {
        return Err(Error::forbidden(
            "Cannot upload to another server's media ID.",
        ));
    }
    let limited = !crate::ratelimit::is_exempt(&app, sender).await;
    app.upload_media(
        &sender.user_id,
        Some(req.body.media_id.clone()),
        Announced {
            content_type: req.body.content_type.as_deref(),
            filename: req.body.filename.as_deref(),
            at_least: file.size_hint().lower(),
        },
        limited,
        file.into_data_stream(),
    )
    .await?;
    let mut resp = axum::Json(serde_json::json!({})).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

// --- authenticated (v1.11+) ---------------------------------------------------------------

pub async fn download_v1(
    app: AppState,
    req: Ruma<am::get_content::v1::Request>,
) -> Result<axum::response::Response> {
    let _ = req.sender()?;
    let media = app
        .serve_media(
            &req.body.server_name,
            &req.body.media_id,
            req.body.timeout_ms,
        )
        .await?;
    Ok(download_response(media, None))
}

pub async fn download_v1_named(
    app: AppState,
    req: Ruma<am::get_content_as_filename::v1::Request>,
) -> Result<axum::response::Response> {
    let _ = req.sender()?;
    let media = app
        .serve_media(
            &req.body.server_name,
            &req.body.media_id,
            req.body.timeout_ms,
        )
        .await?;
    Ok(download_response(media, Some(req.body.filename.clone())))
}

pub async fn thumbnail_v1(
    app: AppState,
    req: Ruma<am::get_content_thumbnail::v1::Request>,
) -> Result<axum::response::Response> {
    let _ = req.sender()?;
    let method = req
        .body
        .method
        .as_ref()
        .map_or("scale", |m| m.as_str())
        .to_owned();
    let width = u32::try_from(u64::from(req.body.width)).unwrap_or(u32::MAX);
    let height = u32::try_from(u64::from(req.body.height)).unwrap_or(u32::MAX);
    if width == 0 || height == 0 {
        return Err(Error::invalid_param("Width and height must be positive."));
    }
    let file = app
        .get_thumbnail(
            &req.body.server_name,
            &req.body.media_id,
            width,
            height,
            &method,
            req.body.timeout_ms,
        )
        .await?;
    Ok(thumbnail_response(file))
}

// --- legacy unauthenticated ---------------------------------------------------------------
//
// Deprecated in Matrix v1.11 and frozen by default (`[media] legacy_unauthenticated`): they
// serve what the service's `*_unauthenticated` methods allow, which never fetches media from
// other servers unless the operator opened them. A token, when sent, changes nothing.

#[allow(deprecated)]
pub async fn download_legacy(
    app: AppState,
    req: Ruma<media::get_content::v3::Request>,
) -> Result<axum::response::Response> {
    let media = app
        .serve_media_unauthenticated(
            &req.body.server_name,
            &req.body.media_id,
            req.body.timeout_ms,
        )
        .await?;
    Ok(download_response(media, None))
}

#[allow(deprecated)]
pub async fn download_legacy_named(
    app: AppState,
    req: Ruma<media::get_content_as_filename::v3::Request>,
) -> Result<axum::response::Response> {
    let media = app
        .serve_media_unauthenticated(
            &req.body.server_name,
            &req.body.media_id,
            req.body.timeout_ms,
        )
        .await?;
    Ok(download_response(media, Some(req.body.filename.clone())))
}

#[allow(deprecated)]
pub async fn thumbnail_legacy(
    app: AppState,
    req: Ruma<media::get_content_thumbnail::v3::Request>,
) -> Result<axum::response::Response> {
    let method = req
        .body
        .method
        .as_ref()
        .map_or("scale", |m| m.as_str())
        .to_owned();
    let width = u32::try_from(u64::from(req.body.width)).unwrap_or(u32::MAX);
    let height = u32::try_from(u64::from(req.body.height)).unwrap_or(u32::MAX);
    if width == 0 || height == 0 {
        return Err(Error::invalid_param("Width and height must be positive."));
    }
    let file = app
        .get_thumbnail_unauthenticated(
            &req.body.server_name,
            &req.body.media_id,
            width,
            height,
            &method,
            req.body.timeout_ms,
        )
        .await?;
    Ok(thumbnail_response(file))
}
