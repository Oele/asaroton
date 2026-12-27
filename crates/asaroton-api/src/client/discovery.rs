//! `/versions`, `/capabilities`, `/.well-known/matrix/client`.

use std::collections::BTreeMap;

use axum::{Json, extract::State};
use ruma::api::client::discovery::{get_capabilities, get_supported_versions};

use crate::{AppState, Result, Ruma};

/// Spec versions this server implements. Kept in sync with `docs/spec-coverage.md`.
pub const SUPPORTED_VERSIONS: &[&str] = &[
    "v1.1", "v1.2", "v1.3", "v1.4", "v1.5", "v1.6", "v1.7", "v1.8", "v1.9", "v1.10", "v1.11",
    "v1.12", "v1.13", "v1.14", "v1.15", "v1.16", "v1.17", "v1.18", "v1.19", "v1.20",
];

pub async fn versions(
    services: AppState,
    req: Ruma<get_supported_versions::Request>,
) -> Result<get_supported_versions::Response> {
    let mut resp = get_supported_versions::Response::new(
        SUPPORTED_VERSIONS.iter().map(|v| (*v).to_owned()).collect(),
    );
    resp.unstable_features = BTreeMap::from([
        // Simplified Sliding Sync (MSC4186): the unstable endpoint, and `/v4/sync` as the
        // accepted MSC has it, with its extensions served as their accepted MSCs say (typing
        // and the common extension rules MSC4508, to-device MSC4538, e2ee MSC4543, account
        // data MSC4548, receipts MSC4551).
        ("org.matrix.simplified_msc3575".to_owned(), true),
        ("org.matrix.simplified_msc3575.stable".to_owned(), true),
        ("org.matrix.msc4508.stable".to_owned(), true),
        ("org.matrix.msc4538.stable".to_owned(), true),
        ("org.matrix.msc4543.stable".to_owned(), true),
        ("org.matrix.msc4548.stable".to_owned(), true),
        ("org.matrix.msc4551.stable".to_owned(), true),
        // Account data deletion.
        ("org.matrix.msc3391".to_owned(), true),
        // Deletion of an upload by who uploaded it. Not the other half of the MSC: the server does
        // not delete by itself what nothing shows any more.
        ("org.matrix.msc2278".to_owned(), true),
        // Relation-type filtering of /messages.
        ("org.matrix.msc3874".to_owned(), true),
        // Room types in the filter of /publicRooms. In the specification since v1.4, but the MSC
        // has clients look for this.
        ("org.matrix.msc3827.stable".to_owned(), true),
        // Push rules for polls.
        ("org.matrix.msc3930".to_owned(), true),
        // Invite filtering.
        ("org.matrix.msc4155".to_owned(), true),
        // Delayed events.
        ("org.matrix.msc4140".to_owned(), true),
        ("org.matrix.msc3814".to_owned(), true),
        // Profile updates in /sync.
        ("org.matrix.msc4429".to_owned(), true),
        // Sticky events (MSC4354, v1.20), in both dialects, with the sliding sync extension of
        // MSC4480. matrix-js-sdk sends them (MatrixRTC call membership) only when this is set.
        ("org.matrix.msc4354".to_owned(), true),
        // /search filters by period, message kind and link (Asaroton's own extension).
        ("net.oele.search_filters".to_owned(), true),
        // /search with an empty term and a filter: everything the filter lets through.
        ("net.oele.search_without_words".to_owned(), true),
        // MatrixRTC transports, when a LiveKit SFU is configured.
        ("org.matrix.msc4143".to_owned(), services.has_rtc()),
        // MSC4143 was accepted (2026-10-21; spec PR in review): clients that see this use the
        // stable `GET /_matrix/client/v1/rtc/transports` (matrix-js-sdk's getRTCTransports),
        // which answers with `transports` (and `rtc_transports`, as on the unstable path).
        ("org.matrix.msc4143.stable".to_owned(), services.has_rtc()),
        // The stable MSC4195 endpoints (`/v1/rtc/livekit/get_token` and
        // `delegate_delayed_leave`) and the `m.livekit` transport are served.
        ("org.matrix.msc4195.stable".to_owned(), services.has_rtc()),
        // Thread subscriptions and their sliding sync extension.
        ("io.element.msc4306".to_owned(), true),
        ("io.element.msc4308".to_owned(), true),
        // OAuth 2.0 API (MSC2965 discovery), when authentication is delegated or served here.
        (
            "org.matrix.msc2965".to_owned(),
            services.mas.is_some() || services.oauth_metadata.get().is_some(),
        ),
        // Sign-in with a QR code: the 2024 MSC4108 rendezvous, served with `[oauth]`.
        (
            "org.matrix.msc4108".to_owned(),
            services.oauth_metadata.get().is_some(),
        ),
    ]);
    if let Some(sender) = &req.sender {
        resp.unstable_features.insert(
            "org.matrix.msc3881".to_owned(),
            services.store.push_feature_enabled(&sender.user_id).await?,
        );
    }
    Ok(resp)
}

pub fn capabilities(
    services: &AppState,
    req: &Ruma<get_capabilities::v3::Request>,
) -> Result<axum::response::Response> {
    use axum::response::IntoResponse;
    let sender = req.sender()?;
    let mut available = serde_json::Map::new();
    for v in &asaroton_core::SUPPORTED_ROOM_VERSIONS {
        available.insert(v.to_string(), serde_json::json!("stable"));
    }
    // Delayed events (MSC4140): clients read the limits here, and take the absence of the
    // capability to mean that the server has no delayed events at all. Element Call then
    // sends its call membership without the delayed leave that removes it when the client
    // drops off. Advertised under the stable name and the proposal's unstable one.
    let delayed_events = serde_json::json!({
        "max_delay_ms": asaroton_service::delayed_events::MAX_DELAY_MS,
        "max_scheduled": asaroton_service::delayed_events::MAX_SCHEDULED,
    });
    let mut body = serde_json::json!({
        "capabilities": {
            "m.delayed_events": delayed_events,
            "org.matrix.msc4140.delayed_events": delayed_events,
            "m.room_versions": {
                "default": services.config.default_room_version,
                "available": available,
            },
            "m.change_password": { "enabled": services.mas.is_none() },
            // A suspended account changes no profile (v1.13).
            "m.set_displayname": { "enabled": !sender.suspended },
            "m.set_avatar_url": { "enabled": !sender.suspended },
            "m.3pid_changes": { "enabled": services.config.email.is_some() && services.mas.is_none() },
            "m.get_login_token": { "enabled": false },
            "m.forget_forced_upon_leave": { "enabled": false },
            "m.profile_fields": { "enabled": !sender.suspended },
            // Whether link previews are offered (v1.20, MSC4452).
            "m.preview_url": { "enabled": services.config.url_previews },
        }
    });
    // Account moderation (v1.18): a server admin may lock and suspend accounts. Left out for
    // everyone else, as the spec asks when both would be false.
    if sender.can_administer_server() {
        body["capabilities"]["m.account_moderation"] =
            serde_json::json!({ "suspend": true, "lock": true });
    }
    let mut resp = axum::Json(body).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

/// Synapse-compatible discovery for local clients. Disabled by default since the list
/// can identify private partners. An explicit shutdown takes precedence over a list.
pub async fn federation_whitelist(
    State(app): State<AppState>,
    headers: axum::http::HeaderMap,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Result<Json<serde_json::Value>> {
    let config = &app.config;
    if !config.federation_whitelist_endpoint_enabled {
        return Err(crate::Error::unrecognized("Unknown endpoint."));
    }
    let sender = crate::extract::authenticate_headers(&app, &headers, query.as_deref()).await?;
    if sender.is_guest {
        return Err(crate::Error::forbidden(
            "Guests cannot read the federation list.",
        ));
    }
    let allowed = config
        .allowed_servers
        .as_ref()
        .filter(|_| !config.federation_disabled);
    Ok(Json(serde_json::json!({
        "whitelist_enabled": config.federation_disabled || allowed.is_some(),
        "whitelist": allowed.into_iter().flatten().collect::<Vec<_>>(),
    })))
}

/// `.well-known/matrix/server`: where other servers find this one, when configured.
pub async fn well_known_server(State(services): State<AppState>) -> axum::response::Response {
    use axum::response::IntoResponse;
    match &services.config.well_known_server {
        Some(target) => {
            let mut resp = Json(serde_json::json!({ "m.server": target })).into_response();
            crate::extract::add_cors(resp.headers_mut());
            resp
        }
        None => crate::Error::not_found("No server delegation configured.").into_response(),
    }
}

pub async fn well_known_client(State(services): State<AppState>) -> Json<serde_json::Value> {
    let mut body = serde_json::json!({
        "m.homeserver": { "base_url": services.config.public_base_url }
    });
    // Delegated authentication: point clients at the issuer (MSC2965).
    if let Some(mas) = &services.mas
        && let Ok(meta) = mas.metadata().await
        && let Some(issuer) = meta.get("issuer")
    {
        let mut auth = serde_json::json!({ "issuer": issuer });
        if let Some(account) = meta.get("account_management_uri") {
            auth["account"] = account.clone();
        }
        body["org.matrix.msc2965.authentication"] = auth;
    }
    // Where calls find the SFU, for clients that predate `/rtc/transports`.
    if services.has_rtc() {
        body["org.matrix.msc4143.rtc_foci"] = serde_json::Value::Array(services.rtc_foci());
    }
    Json(body)
}
