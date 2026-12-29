//! Administrative media lifecycle and moderation reports.
use std::collections::{BTreeMap, BTreeSet};

use asaroton_service::config::LegacyMedia;
use asaroton_store::{AdminMediaItem, Direction, MediaOrder, MediaSelection, ReportSelection};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, Method},
    routing::{get, post},
};
use ruma::{
    OwnedRoomId, OwnedServerName, RoomId,
    events::{StateEventType, TimelineEventType},
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::admin::{parse_room, parse_user, require_admin};
use crate::{AppState, Error, Result};

type JsonResult = Result<Json<Value>>;

pub(super) fn routes(r: Router<AppState>) -> Router<AppState> {
    let v = "/_synapse/admin/v1";
    r.route(
        &format!("{v}/media/{{server_name}}/{{media_id}}"),
        get(item).delete(item),
    )
    .route(
        &format!("{v}/media/quarantine/{{server_name}}/{{media_id}}"),
        post(quarantine),
    )
    .route(
        &format!("{v}/media/unquarantine/{{server_name}}/{{media_id}}"),
        post(unquarantine),
    )
    .route(&format!("{v}/media/protect/{{media_id}}"), post(protect))
    .route(
        &format!("{v}/media/unprotect/{{media_id}}"),
        post(unprotect),
    )
    .route(&format!("{v}/media/quarantine_changes"), get(changes))
    .route(&format!("{v}/room/{{room_id}}/media"), get(room_media))
    .route(
        &format!("{v}/room/{{room_id}}/media/quarantine"),
        post(quarantine_room),
    )
    .route(
        &format!("{v}/quarantine_media/{{room_id}}"),
        post(quarantine_room),
    )
    .route(
        &format!("{v}/user/{{user_id}}/media/quarantine"),
        post(quarantine_user),
    )
    .route(
        &format!("{v}/users/{{user_id}}/media"),
        get(user_media).delete(user_media),
    )
    .route(&format!("{v}/media/delete"), post(delete_old))
    .route(
        &format!("{v}/media/{{server_name}}/delete"),
        post(delete_old_server),
    )
    .route(&format!("{v}/purge_media_cache"), post(purge_cache))
    .route(&format!("{v}/statistics/users/media"), get(media_stats))
    .route(&format!("{v}/event_reports"), get(event_reports))
    .route(
        &format!("{v}/event_reports/{{report_id}}"),
        get(event_report).delete(event_report),
    )
    .route(&format!("{v}/user_reports"), get(user_reports))
    .route(
        &format!("{v}/user_reports/{{report_id}}"),
        get(user_report).delete(user_report),
    )
    .route(
        "/_asaroton/admin/v1/room/{room_id}/media/unquarantine",
        post(unquarantine_room),
    )
    .route("/_asaroton/admin/v1/room_reports", get(room_reports))
    .route(
        "/_asaroton/admin/v1/room_reports/{report_id}",
        get(room_report).delete(room_report),
    )
}

#[derive(Default, Deserialize)]
struct Page {
    from_ts: Option<i64>,
    until_ts: Option<i64>,
    search_term: Option<String>,
    from: Option<i64>,
    limit: Option<i64>,
    dir: Option<String>,
    order_by: Option<String>,
    user_id: Option<String>,
    room_id: Option<String>,
    target_user_id: Option<String>,
}

impl Page {
    fn bounds(&self, default_forward: bool) -> Result<(i64, i64, bool)> {
        let start = self.from.unwrap_or(0);
        let limit = self.limit.unwrap_or(100);
        if start < 0 || !(1..=1000).contains(&limit) {
            return Err(Error::invalid_param(
                "Choose a nonnegative start and a page size between 1 and 1000.",
            ));
        }
        let asc = match self.dir.as_deref() {
            None => default_forward,
            Some("f") => true,
            Some("b") => false,
            _ => return Err(Error::invalid_param("Pagination direction must be f or b.")),
        };
        Ok((start, limit, asc))
    }
    fn media_order(&self) -> Result<MediaOrder> {
        Ok(match self.order_by.as_deref().unwrap_or("created_ts") {
            "media_id" => MediaOrder::Id,
            "created_ts" => MediaOrder::Created,
            "media_length" => MediaOrder::Size,
            "upload_name" => MediaOrder::Name,
            "media_type" => MediaOrder::Type,
            "last_access_ts" => MediaOrder::Accessed,
            "quarantined_by" => MediaOrder::Actor,
            "safe_from_quarantine" => MediaOrder::Protected,
            _ => return Err(Error::invalid_param("Unknown media ordering.")),
        })
    }
}

fn paginated(key: &str, values: Vec<Value>, total: i64, start: i64) -> Value {
    let next = start.saturating_add(i64::try_from(values.len()).unwrap_or(i64::MAX));
    let mut result = json!({"total":total});
    result[key] = Value::Array(values);
    if next < total {
        result["next_token"] = next.into();
    }
    result
}

async fn report_state(s: &AppState, r: &mut Value, full: bool) -> Result<()> {
    if let Some(id) = r
        .get("room_id")
        .and_then(Value::as_str)
        .and_then(|id| RoomId::parse(id).ok())
    {
        for (field, ty, key) in [
            ("name", StateEventType::RoomName, "name"),
            (
                "canonical_alias",
                StateEventType::RoomCanonicalAlias,
                "alias",
            ),
        ] {
            let value = if let Some(e) = s.store.current_state_event(&id, &ty, "").await?
                && let Some(e) = s.store.get_event(&e).await?
            {
                e.pdu
                    .content_as::<Value>()
                    .ok()
                    .and_then(|v| v.get(key).cloned())
                    .unwrap_or_default()
            } else {
                Value::Null
            };
            r[field] = value;
        }
    }
    if full
        && let Some(e) = r
            .get("event_id")
            .and_then(Value::as_str)
            .and_then(|v| ruma::EventId::parse(v).ok())
    {
        r["event_json"] = s
            .store
            .get_event(&e)
            .await?
            .map(|e| e.pdu.to_client_json())
            .unwrap_or_default();
    }
    Ok(())
}

async fn report_page(s: &AppState, h: &HeaderMap, q: Page, kind: &'static str) -> JsonResult {
    require_admin(s, h).await?;
    let (from, limit, asc) = q.bounds(false)?;
    let selection = ReportSelection {
        kind,
        reporter: q.user_id.as_deref(),
        room: q.room_id.as_deref(),
        target: q.target_user_id.as_deref(),
    };
    let (mut rows, total) = s.store.reports(selection, from, limit, asc).await?;
    for row in &mut rows {
        report_state(s, row, false).await?;
    }
    Ok(Json(paginated(
        &format!("{kind}_reports"),
        rows,
        total,
        from,
    )))
}

async fn single_report(
    s: &AppState,
    h: &HeaderMap,
    kind: &str,
    id: &str,
    method: Method,
) -> JsonResult {
    require_admin(s, h).await?;
    let id = id
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
        .ok_or_else(|| Error::invalid_param("Report ID must be a nonnegative integer."))?;
    let missing = || Error::not_found("No matching moderation report.");
    if method == Method::DELETE {
        if !s.store.delete_report(kind, id).await? {
            return Err(missing());
        }
        return Ok(Json(json!({})));
    }
    let mut report = s.store.report(kind, id).await?.ok_or_else(missing)?;
    report_state(s, &mut report, true).await?;
    Ok(Json(report))
}

macro_rules! report_routes {
    ($list:ident,$item:ident,$kind:literal) => {
        async fn $list(
            State(s): State<AppState>,
            h: HeaderMap,
            Query(p): Query<Page>,
        ) -> JsonResult {
            report_page(&s, &h, p, $kind).await
        }
        async fn $item(
            State(s): State<AppState>,
            h: HeaderMap,
            Path(id): Path<String>,
            method: Method,
        ) -> JsonResult {
            single_report(&s, &h, $kind, &id, method).await
        }
    };
}
report_routes!(event_reports, event_report, "event");
report_routes!(room_reports, room_report, "room");
report_routes!(user_reports, user_report, "user");

fn origin(value: &str) -> Result<OwnedServerName> {
    OwnedServerName::try_from(value).map_err(|_| Error::invalid_param("Invalid media server name."))
}
fn local(s: &AppState, server: &str) -> Result<()> {
    if origin(server)? != s.config.server_name {
        return Err(Error::invalid_param(
            "This operation requires a local media origin.",
        ));
    }
    Ok(())
}

async fn media_info(s: &AppState, server: &str, id: &str) -> Result<AdminMediaItem> {
    origin(server)?;
    s.store
        .admin_media(
            MediaSelection {
                origin: Some(server),
                id: Some(id),
                ..Default::default()
            },
            MediaOrder::Id,
            true,
            0,
            1,
        )
        .await?
        .0
        .into_iter()
        .next()
        .ok_or_else(|| Error::not_found("Media is absent from this repository."))
}

fn info_json(s: &AppState, m: AdminMediaItem) -> Value {
    let remote = m.origin != s.config.server_name.as_str();
    let authenticated = match s.config.legacy_media {
        LegacyMedia::Open => false,
        LegacyMedia::Off => true,
        LegacyMedia::FrozenSince(ts) => m.uploaded >= ts,
    };
    json!({"media_origin":remote.then_some(m.origin),"media_id":m.id,"user_id":m.user,"media_type":m.media_type,
    "media_length":m.size,"upload_name":m.name,"sha256":m.sha256,"created_ts":m.created,"last_access_ts":m.accessed,
    "quarantined_by":m.actor,"quarantined":m.quarantined,"safe_from_quarantine":(!remote).then_some(m.protected),
    "filesystem_id":remote.then_some(&m.id),"url_cache":null,"authenticated":authenticated})
}

async fn item(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((server, id)): Path<(String, String)>,
    method: Method,
) -> JsonResult {
    require_admin(&s, &h).await?;
    if method == Method::DELETE {
        local(&s, &server)?;
    }
    let media = media_info(&s, &server, &id).await?;
    if method == Method::DELETE {
        // Of one that is deleted already the quarantine can still be seen and lifted.
        if media.quarantined && media.size.is_none() {
            return Err(Error::not_found("Media is absent from this repository."));
        }
        return delete_selection(&s, vec![media]).await;
    }
    Ok(Json(json!({"media_info":info_json(&s,media)})))
}
async fn change_quarantine(
    s: &AppState,
    h: &HeaderMap,
    server: &str,
    id: &str,
    quarantine: bool,
) -> JsonResult {
    let sender = require_admin(s, h).await?;
    if quarantine {
        s.note_remote_media(&origin(server)?, id).await?;
    }
    let info = media_info(s, server, id).await?;
    if quarantine && info.protected {
        return Err(Error::invalid_param(
            "Remove the media's protection before quarantining it.",
        ));
    }
    let changed = s
        .store
        .quarantine_media(server, id, quarantine.then(|| sender.user_id.as_str()))
        .await?;
    if changed == 0 && media_info(s, server, id).await?.quarantined != quarantine {
        return Err(Error::invalid_param(
            "The requested quarantine state is blocked by media protection.",
        ));
    }
    Ok(Json(json!({})))
}
async fn quarantine(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((o, id)): Path<(String, String)>,
) -> JsonResult {
    change_quarantine(&s, &h, &o, &id, true).await
}
async fn unquarantine(
    State(s): State<AppState>,
    h: HeaderMap,
    Path((o, id)): Path<(String, String)>,
) -> JsonResult {
    change_quarantine(&s, &h, &o, &id, false).await
}

async fn change_protection(s: &AppState, h: &HeaderMap, id: &str, on: bool) -> JsonResult {
    require_admin(s, h).await?;
    media_info(s, s.config.server_name.as_str(), id).await?;
    s.store
        .protect_media(s.config.server_name.as_str(), id, on)
        .await?;
    Ok(Json(json!({})))
}
async fn protect(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> JsonResult {
    change_protection(&s, &h, &id, true).await
}
async fn unprotect(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> JsonResult {
    change_protection(&s, &h, &id, false).await
}

async fn changes(State(s): State<AppState>, h: HeaderMap, Query(p): Query<Page>) -> JsonResult {
    require_admin(&s, &h).await?;
    let from = p.from.unwrap_or(0);
    if from < 0 || from > s.store.media_cursor().await? {
        return Err(Error::invalid_param("Unknown quarantine cursor."));
    }
    let rows = s.store.media_changes(from, 100).await?;
    let next = rows.last().map_or(from, |r| r.position);
    let list: Vec<_> = rows
        .into_iter()
        .map(|r| json!({"origin":r.origin,"media_id":r.id,"quarantined":r.quarantined}))
        .collect();
    Ok(Json(json!({"changes":list,"next_batch":next})))
}

async fn checked_user(s: &AppState, id: &str) -> Result<()> {
    let u = parse_user(s, id)?;
    if !s.store.user_exists(&u).await? {
        return Err(Error::not_found("No such local media owner."));
    }
    Ok(())
}

async fn user_media(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<Page>,
    method: Method,
) -> JsonResult {
    require_admin(&s, &h).await?;
    checked_user(&s, &id).await?;
    let (from, limit, asc) = q.bounds(q.order_by.is_some())?;
    let (rows, total) = s
        .store
        .admin_media(
            MediaSelection {
                origin: Some(s.config.server_name.as_str()),
                owner: Some(&id),
                ..Default::default()
            },
            q.media_order()?,
            asc,
            from,
            limit,
        )
        .await?;
    if method == Method::DELETE {
        return delete_selection(&s, rows).await;
    }
    Ok(Json(paginated(
        "media",
        rows.into_iter().map(|m| info_json(&s, m)).collect(),
        total,
        from,
    )))
}

/// Snapshot the candidates before acting so changes cannot shift the next page being deleted.
async fn all_selected(s: &AppState, f: MediaSelection<'_>) -> Result<Vec<AdminMediaItem>> {
    let mut items = Vec::new();
    loop {
        let pos = i64::try_from(items.len())
            .map_err(|_| Error::internal("Media selection exceeded index range."))?;
        let (page, total) = s
            .store
            .admin_media(f, MediaOrder::Id, true, pos, 512)
            .await?;
        if page.is_empty() {
            break;
        }
        items.extend(page);
        if i64::try_from(items.len()).unwrap_or(i64::MAX) >= total {
            break;
        }
    }
    Ok(items)
}
async fn quarantine_user(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
) -> JsonResult {
    let a = require_admin(&s, &h).await?;
    checked_user(&s, &id).await?;
    let mut n = 0;
    for m in all_selected(
        &s,
        MediaSelection {
            origin: Some(s.config.server_name.as_str()),
            owner: Some(&id),
            ..Default::default()
        },
    )
    .await?
    {
        n += s
            .store
            .quarantine_media(&m.origin, &m.id, Some(a.user_id.as_str()))
            .await?;
    }
    Ok(Json(json!({"num_quarantined":n})))
}

/// The files that the content of an event names: wherever the URI is, also in the middle of a text,
/// as that of a picture in a formatted message. The JSON is canonical, in which a slash is not
/// escaped.
fn collect_mxc(content: &str, out: &mut BTreeSet<String>) {
    let in_server = |c: char| c.is_ascii_alphanumeric() || ".-:[]".contains(c);
    let in_id = |c: char| c.is_ascii_alphanumeric() || "-_".contains(c);
    for rest in content.split("mxc://").skip(1) {
        let Some((server, rest)) = rest.split_once('/') else {
            continue;
        };
        let id = rest.split(|c| !in_id(c)).next().unwrap_or_default();
        if !id.is_empty() && server.chars().all(in_server) {
            let uri = format!("mxc://{server}/{id}");
            if <&ruma::MxcUri>::from(uri.as_str()).is_valid() {
                out.insert(uri);
            }
        }
    }
}

#[derive(Deserialize)]
struct RoomFiles {
    /// Also the profile pictures that the membership events name. Those show everywhere.
    #[serde(default)]
    member_avatars: bool,
    /// Lifts the quarantine of a file of the room whatever it is there for.
    #[serde(default)]
    all: bool,
}

async fn room_files(
    s: &AppState,
    room: &OwnedRoomId,
    member_avatars: bool,
) -> Result<BTreeSet<String>> {
    if s.store.get_room(room).await?.is_none() {
        return Err(Error::not_found("Room does not exist on this server."));
    }
    let end = s.store.max_stream_ordering().await?;
    let mut pos = i64::MIN;
    let mut items = BTreeSet::new();
    loop {
        let page = s
            .store
            .room_events_in_range(room, pos, Some(end), Direction::Forwards, 256)
            .await?;
        let Some(last) = page.last() else {
            break;
        };
        pos = last.stream_ordering;
        for e in &page {
            let content = e.pdu.content().get();
            if e.pdu.event_type() == &TimelineEventType::RoomMember
                && !member_avatars
                && let Ok(mut content) = serde_json::from_str::<Value>(content)
            {
                if let Some(content) = content.as_object_mut() {
                    content.remove("avatar_url");
                }
                collect_mxc(&content.to_string(), &mut items);
            } else {
                collect_mxc(content, &mut items);
            }
        }
        if page.len() < 256 {
            break;
        }
    }
    Ok(items)
}
async fn room_media(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>) -> JsonResult {
    require_admin(&s, &h).await?;
    let links = room_files(&s, &parse_room(&id)?, true).await?;
    let (local, remote): (Vec<_>, Vec<_>) = links.into_iter().partition(|sref| {
        <&ruma::MxcUri>::from(sref.as_str())
            .server_name()
            .is_ok_and(|o| o == s.server_name())
    });
    Ok(Json(json!({"local":local,"remote":remote})))
}
async fn quarantine_room(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(which): Query<RoomFiles>,
) -> JsonResult {
    let a = require_admin(&s, &h).await?;
    let room = parse_room(&id)?;
    let links = room_files(&s, &room, which.member_avatars).await?;
    let mut n = 0;
    for mxc in links {
        if let Ok((o, m)) = <&ruma::MxcUri>::from(mxc.as_str()).parts() {
            s.note_remote_media(o, m).await?;
            n += s
                .store
                .quarantine_media_for_room(o.as_str(), m, a.user_id.as_str(), room.as_str())
                .await?;
        }
    }
    Ok(Json(json!({"num_quarantined":n})))
}
async fn unquarantine_room(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(which): Query<RoomFiles>,
) -> JsonResult {
    require_admin(&s, &h).await?;
    let room = parse_room(&id)?;
    let (mut lifted, mut kept) = (0, 0);
    for mxc in room_files(&s, &room, which.member_avatars).await? {
        let Ok((server, media)) = <&ruma::MxcUri>::from(mxc.as_str()).parts() else {
            continue;
        };
        if which.all {
            lifted += s
                .store
                .quarantine_media(server.as_str(), media, None)
                .await?;
        } else {
            let one = s
                .store
                .lift_quarantine_for_room(server.as_str(), media, room.as_str());
            let (changed, stays) = one.await?;
            lifted += changed;
            kept += u64::from(stays);
        }
    }
    Ok(Json(json!({"num_unquarantined":lifted,"num_kept":kept})))
}

#[derive(Deserialize)]
struct Retention {
    before_ts: Option<i64>,
    size_gt: Option<i64>,
    keep_profiles: Option<bool>,
}
impl Retention {
    fn before(&self) -> Result<i64> {
        self.before_ts
            .filter(|n| *n > 0)
            .ok_or_else(|| Error::invalid_param("Supply before_ts in milliseconds."))
    }
    fn size(&self) -> Result<i64> {
        let size = self.size_gt.unwrap_or(0);
        if size < 0 {
            Err(Error::invalid_param("size_gt cannot be negative."))
        } else {
            Ok(size)
        }
    }
}

async fn delete_selection(s: &AppState, rows: Vec<AdminMediaItem>) -> JsonResult {
    let mut ids = Vec::new();
    for row in rows {
        if s.delete_managed_media(&origin(&row.origin)?, &row.id)
            .await?
        {
            ids.push(row.id);
        }
    }
    Ok(Json(json!({"total":ids.len(),"deleted_media":ids})))
}

async fn room_avatars(s: &AppState) -> Result<BTreeSet<String>> {
    let mut avatars = BTreeSet::new();
    for room in s.store.rooms_with_state_type("m.room.avatar").await? {
        if let Some(event) = s
            .store
            .current_state_event(&room, &StateEventType::RoomAvatar, "")
            .await?
            && let Some(e) = s.store.get_event(&event).await?
            && let Some(url) = e
                .pdu
                .content_as::<BTreeMap<String, Value>>()
                .ok()
                .and_then(|mut v| v.remove("url"))
                .and_then(|v| v.as_str().map(str::to_owned))
        {
            avatars.insert(url);
        }
    }
    Ok(avatars)
}
async fn local_retention(s: &AppState, h: &HeaderMap, server: &str, q: Retention) -> JsonResult {
    require_admin(s, h).await?;
    local(s, server)?;
    let mut rows = all_selected(
        s,
        MediaSelection {
            origin: Some(server),
            before: Some(q.before()?),
            larger_than: Some(q.size()?),
            ..Default::default()
        },
    )
    .await?;
    if q.keep_profiles.unwrap_or(true) {
        let avatars = room_avatars(s).await?;
        let mut to_delete = Vec::new();
        for r in rows {
            let mxc = format!("mxc://{server}/{}", r.id);
            if !avatars.contains(&mxc) && !s.store.media_is_user_avatar(&mxc).await? {
                to_delete.push(r);
            }
        }
        rows = to_delete;
    }
    delete_selection(s, rows).await
}
async fn delete_old(
    State(s): State<AppState>,
    h: HeaderMap,
    Query(q): Query<Retention>,
) -> JsonResult {
    local_retention(&s, &h, s.server_name().as_str(), q).await
}
async fn delete_old_server(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(server): Path<String>,
    Query(q): Query<Retention>,
) -> JsonResult {
    local_retention(&s, &h, &server, q).await
}
async fn purge_cache(
    State(s): State<AppState>,
    h: HeaderMap,
    Query(q): Query<Retention>,
) -> JsonResult {
    require_admin(&s, &h).await?;
    let rows = all_selected(
        &s,
        MediaSelection {
            remote_to: Some(s.server_name().as_str()),
            before: Some(q.before()?),
            ..Default::default()
        },
    )
    .await?;
    let mut n = 0;
    for r in rows {
        if (s.delete_unless_quarantined(&origin(&r.origin)?, &r.id)).await? {
            n += 1;
        }
    }
    Ok(Json(json!({"deleted":n})))
}

async fn media_stats(State(s): State<AppState>, h: HeaderMap, Query(q): Query<Page>) -> JsonResult {
    use asaroton_store::{UsageOrder, UsageQuery};
    require_admin(&s, &h).await?;
    let (from, limit, asc) = q.bounds(true)?;
    let start = q.from_ts.unwrap_or(0);
    if start < 0 || q.until_ts.is_some_and(|t| t <= start) || q.search_term.as_deref() == Some("") {
        return Err(Error::invalid_param(
            "Supply a valid time window and a nonempty search term.",
        ));
    }
    let order = match q.order_by.as_deref().unwrap_or("user_id") {
        "user_id" => UsageOrder::User,
        "displayname" => UsageOrder::DisplayName,
        "media_count" => UsageOrder::Count,
        "media_length" => UsageOrder::Bytes,
        _ => return Err(Error::invalid_param("Unknown usage ordering.")),
    };
    let (rows, total) = s
        .store
        .media_usage(UsageQuery {
            local: s.server_name().as_str(),
            start,
            end: q.until_ts,
            term: q.search_term.as_deref(),
            order,
            asc,
            offset: from,
            limit,
        })
        .await?;
    Ok(Json(paginated("users", rows, total, from)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_files_of_an_event_are_found_wherever_they_are_named() {
        let found = |content: &Value| {
            let mut out = BTreeSet::new();
            collect_mxc(&content.to_string(), &mut out);
            out.into_iter().collect::<Vec<_>>()
        };
        let edit = json!({
            "body": "* picture", "msgtype": "m.text",
            "format": "org.matrix.custom.html",
            "formatted_body": "<img src=\"mxc://a.test/smile\"> and mxc://a.test:8448/other.",
            "m.new_content": {
                "msgtype": "m.image", "url": "mxc://b.test/new",
                "info": { "thumbnail_file": { "url": "mxc://[2001:db8::1]:80/small_1-2" } },
            },
        });
        assert_eq!(
            found(&edit),
            [
                "mxc://[2001:db8::1]:80/small_1-2",
                "mxc://a.test/smile",
                "mxc://a.test:8448/other",
                "mxc://b.test/new",
            ]
        );
        let none =
            json!({ "a": "mxc://", "b": "mxc://a.test", "c": "mxc://a.test/", "d": "mxc:///id" });
        assert_eq!(found(&none), [""; 0]);
    }
}
