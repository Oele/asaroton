//! `POST /_matrix/client/unstable/org.matrix.simplified_msc3575/sync` (Simplified Sliding
//! Sync, MSC4186). The response is built by hand so every field is present.

use std::time::Duration;

use asaroton_service::sliding_sync::{
    Dialect, ExtensionScope, ExtensionsRequest, ExtensionsResult, ListFilters, ListRequest,
    ProfilesRequest, RequiredStateSpec, RoomResult, RoomSubscriptionRequest, ScopeRoom,
    SlidingSyncRequest, SlidingSyncResult, StickyRequest, ToDeviceRequest,
};
use axum::{Json, response::IntoResponse};
use ruma::api::client::sync::sync_events::msc4186;
use serde_json::{Map, Value, json};

use crate::{AppState, Error, Result, Ruma, client::rooms::client_event};

/// Where sliding sync is served. The router needs to know it apart from the other requests
/// that are not a GET: this one waits for news and ends when its client hangs up.
pub(crate) const PATH: &str = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync";

pub(crate) fn room_type_filter(f: &ruma::directory::RoomTypeFilter) -> Option<String> {
    match serde_json::to_value(f) {
        Ok(Value::String(s)) => Some(s),
        _ => None,
    }
}

/// At most this many lists (MSC4186 has the number for `/v4/sync`), and as many ranges in one of
/// them. A client asks for a few of each: matrix-rust-sdk for one list with one range.
pub(crate) const MAX_LISTS: usize = 100;
const MAX_RANGES: usize = 100;
/// The longest name of a list or a connection, in bytes: that of an opaque identifier.
/// matrix-rust-sdk takes no `conn_id` over 16.
const MAX_NAME_BYTES: usize = 255;

/// Refuses more lists than a client can need, on both endpoints.
pub(crate) fn check_lists(number: usize) -> Result<()> {
    if number > MAX_LISTS {
        return Err(Error::invalid_param(format!(
            "At most {MAX_LISTS} lists are allowed."
        )));
    }
    Ok(())
}

/// Refuses a `conn_id` that is too long to keep, on both endpoints.
pub(crate) fn check_conn_id(conn_id: Option<&str>) -> Result<()> {
    if conn_id.is_some_and(|id| id.len() > MAX_NAME_BYTES) {
        return Err(Error::invalid_param(format!(
            "A conn_id has at most {MAX_NAME_BYTES} bytes."
        )));
    }
    Ok(())
}

/// The bounds of a request. Room subscriptions have none of their own, as a client may subscribe
/// to every room it has shown: only those to rooms of the user count for anything.
fn validate(b: &msc4186::Request) -> Result<()> {
    check_lists(b.lists.len())?;
    check_conn_id(b.conn_id.as_deref())?;
    for (name, list) in &b.lists {
        if name.len() > MAX_NAME_BYTES {
            return Err(Error::invalid_param(format!(
                "The name of a list has at most {MAX_NAME_BYTES} bytes."
            )));
        }
        if list.ranges.len() > MAX_RANGES {
            return Err(Error::invalid_param(format!(
                "At most {MAX_RANGES} ranges are allowed in a list."
            )));
        }
    }
    Ok(())
}

/// The unstable endpoint's `[type, state_key]` pairs as the service's spec.
fn required_state(v: &[(ruma::events::StateEventType, String)]) -> RequiredStateSpec {
    let pairs: Vec<(String, &str)> = v.iter().map(|(t, k)| (t.to_string(), k.as_str())).collect();
    RequiredStateSpec::from_unstable(pairs.iter().map(|(t, k)| (t.as_str(), *k)))
}

pub(crate) fn limit(v: ruma::UInt) -> usize {
    usize::try_from(u64::from(v)).unwrap_or(usize::MAX)
}

/// The names the sticky events extension (MSC4480) goes by: the unstable one matrix-js-sdk
/// uses, and the one the proposal will have once stable. The answer uses the name asked by.
const STICKY_EXTENSIONS: [&str; 2] = ["org.matrix.msc4354.sticky_events", "sticky_events"];

/// The sticky events extension from the raw body, and the name it was asked by. Both shapes
/// are read: MSC4480's (`enabled`, `limit`, `lists`, `rooms`) and the older one matrix-js-sdk
/// still sends, whose `since` is ignored (the connection's `pos` says what was delivered).
pub(crate) fn sticky_request(raw: Option<&Value>) -> Option<(StickyRequest, &'static str)> {
    let extensions = raw?.get("extensions")?;
    let (name, x) = STICKY_EXTENSIONS
        .iter()
        .find_map(|n| extensions.get(*n).map(|x| (*n, x)))?;
    if x.get("enabled").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let limit = x
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|l| usize::try_from(l).ok())
        .unwrap_or(100);
    Some((
        StickyRequest {
            scope: scope_from_raw(x),
            limit,
        },
        name,
    ))
}

/// An extension's `lists` and `rooms` from its raw JSON (`*` among `rooms` stands for the
/// subscribed rooms).
fn scope_from_raw(x: &Value) -> ExtensionScope {
    let strings = |key: &str| {
        x.get(key).and_then(Value::as_array).map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
    };
    let rooms = strings("rooms").map(|rooms| {
        rooms
            .into_iter()
            .filter_map(|r| {
                if r == "*" {
                    Some(ScopeRoom::AllSubscribed)
                } else {
                    ruma::OwnedRoomId::try_from(r).ok().map(ScopeRoom::Room)
                }
            })
            .collect()
    });
    ExtensionScope {
        lists: strings("lists"),
        rooms,
    }
}

/// The profiles extension (MSC4262) under its unstable name, read from the raw body: the ruma
/// request type predates it. `lists` and `rooms` scope it like the other extensions (`*` for
/// the subscribed rooms); `fields` names the profile fields, all of them when absent.
pub(crate) fn profiles_request(raw: Option<&Value>) -> Option<ProfilesRequest> {
    let p = raw?.get("extensions")?.get("org.matrix.msc4262.profiles")?;
    if p.get("enabled").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    let fields = p.get("fields").and_then(Value::as_array).map(|a| {
        a.iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    });
    Some(ProfilesRequest {
        scope: scope_from_raw(p),
        fields,
    })
}

fn scope(
    lists: Option<&Vec<String>>,
    rooms: Option<&Vec<msc4186::request::ExtensionRoomConfig>>,
) -> ExtensionScope {
    ExtensionScope {
        lists: lists.cloned(),
        rooms: rooms.map(|r| {
            r.iter()
                .map(|e| match e {
                    msc4186::request::ExtensionRoomConfig::Room(id) => ScopeRoom::Room(id.clone()),
                    _ => ScopeRoom::AllSubscribed,
                })
                .collect()
        }),
    }
}

/// A room's timeline in client format, with `unsigned.transaction_id` for the events this
/// device sent and `unsigned.delay_id` for those sent from a delayed event.
pub(crate) async fn timeline_json(
    services: &AppState,
    user: &ruma::UserId,
    r: &RoomResult,
) -> Result<Vec<Value>> {
    let mut timeline = services.client_events(&r.timeline, Some(user)).await?;
    for (ev, e) in timeline.iter_mut().zip(&r.timeline) {
        if let Some(txn) = r.txn_ids.get(e.pdu.event_id())
            && let Some(u) = ev.get_mut("unsigned").and_then(Value::as_object_mut)
        {
            u.insert("transaction_id".into(), json!(txn));
        }
        if let Some(delay_id) = r.delay_ids.get(e.pdu.event_id())
            && let Some(u) = ev.get_mut("unsigned").and_then(Value::as_object_mut)
        {
            u.insert("delay_id".into(), json!(delay_id));
        }
    }
    Ok(timeline)
}

/// A room's heroes, when it has any.
pub(crate) fn heroes_json(r: &RoomResult) -> Option<Value> {
    if r.heroes.is_empty() {
        return None;
    }
    let heroes: Vec<Value> = r
        .heroes
        .iter()
        .map(|h| {
            // MSC4186 names these as profiles do. (`name` and `avatar` were the old sliding
            // sync proxy's names; clients built on the Rust SDK do not read them and then
            // call a direct chat "2 people".)
            let mut o = json!({ "user_id": h.user_id });
            if let Some(n) = &h.name {
                o["displayname"] = json!(n);
            }
            if let Some(a) = &h.avatar {
                o["avatar_url"] = json!(a);
            }
            o
        })
        .collect();
    Some(Value::Array(heroes))
}

async fn room_json(services: &AppState, user: &ruma::UserId, r: &RoomResult) -> Result<Value> {
    let mut v = Map::new();
    if r.initial {
        v.insert("initial".into(), json!(true));
    }
    if let Some(n) = &r.name {
        v.insert("name".into(), json!(n));
    }
    if let Some(a) = &r.avatar {
        v.insert("avatar".into(), json!(a));
    }
    if r.is_dm {
        v.insert("is_dm".into(), json!(true));
    }
    v.insert("bump_stamp".into(), json!(r.bump_stamp));
    if let Some(inv) = &r.invite_state {
        v.insert("invite_state".into(), json!(inv));
        return Ok(Value::Object(v));
    }
    let timeline = timeline_json(services, user, r).await?;
    let required_state: Vec<Value> = r.required_state.iter().map(client_event).collect();
    v.insert("required_state".into(), Value::Array(required_state));
    v.insert("timeline".into(), Value::Array(timeline));
    if let Some(pb) = &r.prev_batch {
        v.insert("prev_batch".into(), json!(pb));
    }
    v.insert("limited".into(), json!(r.limited));
    if r.expanded_timeline {
        v.insert("expanded_timeline".into(), json!(true));
    }
    v.insert("num_live".into(), json!(r.num_live));
    v.insert("joined_count".into(), json!(r.joined_count));
    v.insert("invited_count".into(), json!(r.invited_count));
    v.insert("notification_count".into(), json!(r.notification_count));
    v.insert("highlight_count".into(), json!(r.highlight_count));
    v.insert(
        "unread_notifications".into(),
        json!({ "notification_count": r.notification_count, "highlight_count": r.highlight_count }),
    );
    if let Some(heroes) = heroes_json(r) {
        v.insert("heroes".into(), heroes);
    }
    Ok(Value::Object(v))
}

pub async fn sliding_sync(
    services: AppState,
    req: Ruma<msc4186::Request>,
) -> Result<axum::response::Response> {
    let sender = req.sender()?;
    let b = &req.body;
    validate(b)?;
    let lists = b
        .lists
        .iter()
        .map(|(name, l)| {
            (
                name.clone(),
                ListRequest {
                    ranges: l
                        .ranges
                        .iter()
                        .map(|(a, z)| (u64::from(*a), u64::from(*z)))
                        .collect(),
                    required_state: required_state(&l.room_details.required_state).into(),
                    timeline_limit: limit(l.room_details.timeline_limit),
                    filters: l.filters.as_ref().map(|f| ListFilters {
                        is_dm: f.is_dm,
                        is_encrypted: f.is_encrypted,
                        is_invite: f.is_invite,
                        room_types: if f.room_types.is_empty() {
                            None
                        } else {
                            Some(f.room_types.iter().map(room_type_filter).collect())
                        },
                        not_room_types: f.not_room_types.iter().map(room_type_filter).collect(),
                        ..ListFilters::default()
                    }),
                },
            )
        })
        .collect();
    let room_subscriptions = b
        .room_subscriptions
        .iter()
        .map(|(id, s)| {
            (
                id.clone(),
                RoomSubscriptionRequest {
                    required_state: required_state(&s.required_state).into(),
                    timeline_limit: limit(s.timeline_limit),
                },
            )
        })
        .collect();
    let x = &b.extensions;
    let json = req.json()?;
    let sticky = sticky_request(json.as_ref());
    let extensions = ExtensionsRequest {
        to_device: x.to_device.enabled.then(|| ToDeviceRequest {
            since: x.to_device.since.clone(),
            limit: x.to_device.limit.map_or(0, limit),
        }),
        e2ee: x.e2ee.enabled,
        account_data: (x.account_data.enabled == Some(true))
            .then(|| scope(x.account_data.lists.as_ref(), x.account_data.rooms.as_ref())),
        receipts: (x.receipts.enabled == Some(true))
            .then(|| scope(x.receipts.lists.as_ref(), x.receipts.rooms.as_ref())),
        typing: (x.typing.enabled == Some(true))
            .then(|| scope(x.typing.lists.as_ref(), x.typing.rooms.as_ref())),
        thread_subscriptions: x
            .thread_subscriptions
            .enabled
            .then(|| x.thread_subscriptions.limit.map_or(100, limit)),
        profiles: profiles_request(json.as_ref()),
        sticky: sticky.as_ref().map(|(s, _)| s.clone()),
    };
    let result = services
        .sliding_sync(SlidingSyncRequest {
            dialect: Dialect::Unstable,
            user_id: sender.user_id.clone(),
            device_id: sender.device_id.clone(),
            conn_id: b.conn_id.clone(),
            pos: b.pos.clone(),
            timeout: b
                .timeout
                .unwrap_or(Duration::ZERO)
                .min(Duration::from_secs(300)),
            set_presence: b.set_presence.clone(),
            lists,
            room_subscriptions,
            extensions,
        })
        .await?;

    let mut rooms = Map::new();
    for (room_id, r) in &result.rooms {
        rooms.insert(
            room_id.to_string(),
            room_json(&services, &sender.user_id, r).await?,
        );
    }
    let mut body = json!({
        "pos": result.pos,
        "lists": lists_json(&result),
        "rooms": rooms,
        "extensions": extensions_json(
            &result.extensions,
            sticky.as_ref().map(|(_, name)| *name),
            Dialect::Unstable,
        ),
    });
    if let Some(txn) = &b.txn_id {
        body["txn_id"] = json!(txn);
    }
    let mut resp = Json(body).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

/// The answer's `lists`: each list's `count`.
pub(crate) fn lists_json(result: &SlidingSyncResult) -> Map<String, Value> {
    result
        .lists
        .iter()
        .map(|(name, count)| (name.clone(), json!({ "count": count })))
        .collect()
}

/// The answer's `extensions`. `sticky` is the name the sticky events extension was asked by.
///
/// `/v4/sync` has the shapes of the extension MSCs: to-device `messages` (MSC4538, not
/// `events`), no `device_lists` when nothing changed (MSC4543), receipts as the bare content of
/// an `m.receipt` event (MSC4551) and typing as bare `user_ids` (MSC4508). The unstable
/// endpoint keeps the shapes its clients read: the wrapped events.
pub(crate) fn extensions_json(
    ext: &ExtensionsResult,
    sticky: Option<&str>,
    dialect: Dialect,
) -> Map<String, Value> {
    let v4 = dialect == Dialect::V4;
    let mut extensions = Map::new();
    if let Some((next_batch, events)) = &ext.to_device {
        let key = if v4 { "messages" } else { "events" };
        extensions.insert(
            "to_device".into(),
            json!({ "next_batch": next_batch, key: events }),
        );
    }
    if let Some(e) = &ext.e2ee {
        let mut section = json!({
            "device_lists": { "changed": e.changed, "left": e.left },
            "device_one_time_keys_count": e.one_time_key_counts,
            "device_unused_fallback_key_types": e.unused_fallback_key_types,
        });
        if v4
            && e.changed.is_empty()
            && e.left.is_empty()
            && let Some(o) = section.as_object_mut()
        {
            o.remove("device_lists");
        }
        extensions.insert("e2ee".into(), section);
    }
    if let Some(a) = &ext.account_data {
        extensions.insert(
            "account_data".into(),
            json!({ "global": a.global, "rooms": a.rooms }),
        );
    }
    if !ext.receipts.is_empty() {
        let receipts: Map<String, Value> = ext
            .receipts
            .iter()
            .map(|(room, content)| {
                let entry = if v4 {
                    content.clone()
                } else {
                    json!({ "type": "m.receipt", "room_id": room, "content": content })
                };
                (room.to_string(), entry)
            })
            .collect();
        extensions.insert("receipts".into(), json!({ "rooms": receipts }));
    }
    if !ext.typing.is_empty() {
        let typing: Map<String, Value> = ext
            .typing
            .iter()
            .map(|(room, users)| {
                let entry = if v4 {
                    json!({ "user_ids": users })
                } else {
                    json!({ "type": "m.typing", "content": { "user_ids": users } })
                };
                (room.to_string(), entry)
            })
            .collect();
        extensions.insert("typing".into(), json!({ "rooms": typing }));
    }
    if let Some(t) = &ext.thread_subscriptions {
        extensions.insert(
            "io.element.msc4308.thread_subscriptions".into(),
            super::thread_subscriptions::changes_json(t),
        );
    }
    if let Some(name) = sticky
        && !ext.sticky.is_empty()
    {
        let rooms: Map<String, Value> = ext
            .sticky
            .iter()
            .map(|(room, events)| {
                (
                    room.to_string(),
                    json!({ "events": events.iter().map(client_event).collect::<Vec<_>>() }),
                )
            })
            .collect();
        extensions.insert(name.into(), json!({ "rooms": rooms }));
    }
    if !ext.profiles.is_empty() {
        let users: Map<String, Value> = ext
            .profiles
            .iter()
            .map(|(who, delta)| {
                let entry = delta.as_ref().map_or(
                    Value::Null,
                    |d| json!({ "updated": d.updated, "removed": d.removed }),
                );
                (who.to_string(), entry)
            })
            .collect();
        extensions.insert(
            "org.matrix.msc4262.profiles".into(),
            json!({ "users": users }),
        );
    }
    extensions
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether a request with this body is taken; if not, it has to be for `M_INVALID_PARAM`.
    fn taken(body: &Value) -> bool {
        let bytes = serde_json::to_vec(body).unwrap();
        let http = http::Request::builder()
            .method(http::Method::POST)
            .uri(PATH)
            .body(bytes.as_slice())
            .unwrap();
        let request =
            <msc4186::Request as ruma::api::IncomingRequestExt>::try_from_http_request(http, &[])
                .unwrap();
        match validate(&request) {
            Ok(()) => true,
            Err(Error::Matrix(ruma::api::error::ErrorKind::InvalidParam, _, status)) => {
                assert_eq!(status, http::StatusCode::BAD_REQUEST);
                false
            }
            Err(e) => panic!("{e}"),
        }
    }

    fn list(ranges: &[(u64, u64)]) -> Value {
        json!({ "ranges": ranges, "timeline_limit": 1, "required_state": [["m.room.name", ""]] })
    }

    #[test]
    fn a_request_has_bounds() {
        let lists = |n: usize| {
            let lists: Map<String, Value> = (0..n)
                .map(|i| (format!("l{i}"), list(&[(0, 19)])))
                .collect();
            json!({ "lists": lists })
        };
        assert!(taken(&lists(100)));
        assert!(!taken(&lists(101)), "101 lists");
        assert!(taken(&json!({ "lists": { "a": list(&[(0, 19); 100]) } })));
        assert!(
            !taken(&json!({ "lists": { "a": list(&[(0, 19); 101]) } })),
            "101 ranges"
        );
        assert!(taken(
            &json!({ "lists": { "x".repeat(255): list(&[]) }, "conn_id": "x".repeat(255) })
        ));
        assert!(
            !taken(&json!({ "lists": { "x".repeat(256): list(&[]) } })),
            "the name of a list"
        );
        assert!(!taken(&json!({ "conn_id": "x".repeat(256) })), "conn_id");
        // This endpoint never had a grammar for names, nor a bound on subscriptions.
        assert!(taken(&json!({ "lists": { "all rooms / ü": list(&[]) } })));
        let subscriptions: Map<String, Value> = (0..500)
            .map(|i| (format!("!r{i}:x.test"), list(&[])))
            .collect();
        assert!(taken(&json!({ "room_subscriptions": subscriptions })));
    }
}
