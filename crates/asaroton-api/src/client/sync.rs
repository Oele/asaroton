//! `GET /sync` (classic). The response is assembled by hand so every field the spec
//! requires is present (ruma's types omit several when empty or false).

use std::time::Duration;

use asaroton_service::sync::{EventFilter, RoomSync, SyncFilter, SyncRequest};
use asaroton_store::StoredEvent;
use axum::{Json, response::IntoResponse};
use ruma::api::client::{
    filter::{EventFormat, FilterDefinition, LazyLoadOptions, RoomEventFilter, UrlFilter},
    sync::sync_events::v3::{self as sync_v3, Filter},
};
use serde_json::{Map, Value, json};

use crate::{AppState, Error, Result, Ruma, client::rooms::client_event};

/// The `filter` query parameter when it is a filter definition written out as JSON.
fn inline_filter(query: &str) -> Option<Value> {
    let raw = query.split('&').find_map(|kv| kv.strip_prefix("filter="))?;
    // Form encoding: `+` is a space.
    let decoded = percent_encoding::percent_decode_str(&raw.replace('+', " "))
        .decode_utf8_lossy()
        .into_owned();
    serde_json::from_str::<Value>(&decoded)
        .ok()
        .filter(Value::is_object)
}

/// The profile fields a filter asks updates for (MSC4429): `profile_fields.ids`, under its
/// stable name or the proposal's unstable one. Nothing is the default: a client has to ask.
pub fn profile_field_ids(filter: &Value) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for key in ["profile_fields", "org.matrix.msc4429.profile_fields"] {
        let listed = filter
            .get(key)
            .and_then(|f| f.get("ids"))
            .and_then(Value::as_array);
        for id in listed.into_iter().flatten().filter_map(Value::as_str) {
            if !ids.iter().any(|known| known == id) {
                ids.push(id.to_owned());
            }
        }
    }
    ids
}

/// A room event filter as the server applies it.
pub fn room_event_filter(f: &RoomEventFilter) -> EventFilter {
    EventFilter {
        types: f.types.clone(),
        not_types: f.not_types.clone(),
        senders: f.senders.clone(),
        not_senders: f.not_senders.clone(),
        rooms: f.rooms.clone(),
        not_rooms: f.not_rooms.clone(),
        contains_url: f.url_filter.map(|u| matches!(u, UrlFilter::EventsWithUrl)),
    }
}

fn event_filter(f: &ruma::api::client::filter::Filter) -> EventFilter {
    EventFilter {
        types: f.types.clone(),
        not_types: f.not_types.clone(),
        senders: f.senders.clone(),
        not_senders: f.not_senders.clone(),
        ..EventFilter::default()
    }
}

/// Turn a ruma filter into the subset we apply. `event_fields` is not in it: the spec lets a
/// server send more fields than a client asks for.
pub fn sync_filter(f: &FilterDefinition) -> SyncFilter {
    let room = &f.room;
    let default = SyncFilter::default();
    let lazy = [&room.state, &room.timeline].map(|part| &part.lazy_load_options);
    SyncFilter {
        timeline_limit: room.timeline.limit.map_or(default.timeline_limit, |l| {
            usize::try_from(u64::from(l)).unwrap_or(default.timeline_limit)
        }),
        timeline: room_event_filter(&room.timeline),
        state: room_event_filter(&room.state),
        ephemeral: room_event_filter(&room.ephemeral),
        room_account_data: room_event_filter(&room.account_data),
        account_data: event_filter(&f.account_data),
        presence: event_filter(&f.presence),
        lazy_load_members: lazy
            .iter()
            .any(|lazy| matches!(lazy, LazyLoadOptions::Enabled { .. })),
        include_redundant_members: matches!(
            room.state.lazy_load_options,
            LazyLoadOptions::Enabled {
                include_redundant_members: true
            }
        ),
        include_leave: room.include_leave,
        unread_thread_notifications: room.timeline.unread_thread_notifications,
        rooms: room.rooms.clone(),
        not_rooms: room.not_rooms.clone(),
        profile_fields: Vec::new(),
    }
}

/// An event in the format of the federation API (`event_format` in a filter): as it is signed,
/// so with its hashes and signatures, and with the event ID and `unsigned` of the client's
/// format, neither of which is signed.
fn federation_format(ev: &StoredEvent, client: &mut Value) {
    let mut event = asaroton_core::canonical::to_json_value(ev.pdu.to_federation_json());
    event["event_id"] = json!(ev.event_id());
    event["unsigned"] = client["unsigned"].take();
    *client = event;
}

async fn events_json(
    services: &AppState,
    user: &ruma::UserId,
    events: &[StoredEvent],
    room: &RoomSync,
    aggregations: bool,
    format: &EventFormat,
) -> Result<Vec<Value>> {
    let mut out = if aggregations {
        services.client_events(events, Some(user)).await?
    } else {
        // State sections: an erased account's superseded state as its redacted copy (a
        // limited timeline's `state` can hold an old member event with the display name).
        match services.state_copies_for(user, events).await? {
            Some(copies) => copies.iter().map(client_event).collect(),
            None => events.iter().map(client_event).collect(),
        }
    };
    for (v, e) in out.iter_mut().zip(events) {
        if let Some(txn) = room.txn_ids.get(e.pdu.event_id())
            && let Some(u) = v.get_mut("unsigned").and_then(|u| u.as_object_mut())
        {
            u.insert("transaction_id".into(), json!(txn));
        }
        if let Some(delay_id) = room.delay_ids.get(e.pdu.event_id())
            && let Some(u) = v.get_mut("unsigned").and_then(|u| u.as_object_mut())
        {
            u.insert("delay_id".into(), json!(delay_id));
        }
    }
    if *format == EventFormat::Federation {
        let copies = services.state_copies_for(user, events).await?;
        let events = copies.as_deref().unwrap_or(events);
        for (v, e) in out.iter_mut().zip(events) {
            federation_format(e, v);
        }
    }
    Ok(out)
}

async fn room_json(
    services: &AppState,
    user: &ruma::UserId,
    room: &RoomSync,
    joined: bool,
    format: &EventFormat,
) -> Result<Value> {
    let mut v = Map::new();
    let mut timeline = json!({
        "events": events_json(services, user, &room.timeline, room, true, format).await?,
        "limited": room.limited,
    });
    if let Some(pb) = &room.prev_batch {
        timeline["prev_batch"] = json!(pb);
    }
    v.insert("timeline".into(), timeline);
    if !room.sticky.is_empty() {
        // Under the spec's name (v1.20) and, the same events, under MSC4354's unstable name,
        // the only one matrix-js-sdk (Element Call) reads.
        let sticky = json!({ "events": events_json(services, user, &room.sticky, room, true, format).await? });
        v.insert("msc4354_sticky".into(), sticky.clone());
        v.insert("sticky".into(), sticky);
    }
    match &room.state_after {
        Some(after) => {
            v.insert(
                "state_after".into(),
                json!({ "events": events_json(services, user, after, room, false, format).await? }),
            );
        }
        None => {
            v.insert(
                "state".into(),
                json!({ "events": events_json(services, user, &room.state, room, false, format).await? }),
            );
        }
    }
    v.insert(
        "account_data".into(),
        json!({ "events": room.account_data }),
    );
    if joined {
        v.insert("ephemeral".into(), json!({ "events": room.ephemeral }));
        let mut summary = json!({
            "m.joined_member_count": room.joined_count,
            "m.invited_member_count": room.invited_count,
        });
        if !room.heroes.is_empty() {
            summary["m.heroes"] = json!(room.heroes);
        }
        v.insert("summary".into(), summary);
        v.insert(
            "unread_notifications".into(),
            json!({ "notification_count": room.unread_notifications, "highlight_count": room.unread_highlights }),
        );
        if !room.unread_threads.is_empty() {
            let threads: Map<String, Value> = room
                .unread_threads
                .iter()
                .map(|(k, (n, h))| {
                    (
                        k.to_string(),
                        json!({ "notification_count": n, "highlight_count": h }),
                    )
                })
                .collect();
            v.insert("unread_thread_notifications".into(), Value::Object(threads));
        }
    }
    Ok(Value::Object(v))
}

pub async fn sync(
    services: AppState,
    req: Ruma<sync_v3::Request>,
) -> Result<axum::response::Response> {
    let sender = req.sender()?;
    let since = match req.body.since.as_deref() {
        None | Some("") => None,
        Some(s) => Some(
            services
                .resolve_since_token(s)
                .await?
                .ok_or_else(|| Error::invalid_param("Invalid since token."))?,
        ),
    };

    // The filter as JSON as well as typed: the typed form drops what it does not know, and
    // the profile fields a client wants updates for (MSC4429) are not in it.
    let mut filter_json: Option<Value> = None;
    let filter: Option<FilterDefinition> = match &req.body.filter {
        Some(Filter::FilterDefinition(f)) => {
            filter_json = req.query.as_deref().and_then(inline_filter);
            Some(f.clone())
        }
        Some(Filter::FilterId(id)) => {
            let id: i64 = id
                .parse()
                .map_err(|_| Error::invalid_param("Invalid filter ID."))?;
            filter_json = services.store.get_filter(&sender.user_id, id).await?;
            filter_json
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| Error::internal(e.to_string()))?
        }
        _ => None,
    };
    let format = filter
        .as_ref()
        .map(|f| f.event_format.clone())
        .unwrap_or_default();
    let mut filter = filter.as_ref().map(sync_filter).unwrap_or_default();
    filter.profile_fields = filter_json
        .as_ref()
        .map(profile_field_ids)
        .unwrap_or_default();

    let result = services
        .sync(SyncRequest {
            user_id: sender.user_id.clone(),
            device_id: sender.device_id.clone(),
            since,
            timeout: req
                .body
                .timeout
                .unwrap_or(Duration::ZERO)
                .min(Duration::from_secs(300)),
            full_state: req.body.full_state,
            filter,
            set_presence: req.body.set_presence.clone(),
            use_state_after: req.body.use_state_after,
        })
        .await?;

    let mut join = Map::new();
    for (room_id, r) in &result.join {
        join.insert(
            room_id.to_string(),
            room_json(&services, &sender.user_id, r, true, &format).await?,
        );
    }
    let mut leave = Map::new();
    for (room_id, r) in &result.leave {
        leave.insert(
            room_id.to_string(),
            room_json(&services, &sender.user_id, r, false, &format).await?,
        );
    }
    let mut invite = Map::new();
    for (room_id, state) in &result.invite {
        invite.insert(
            room_id.to_string(),
            json!({ "invite_state": { "events": state } }),
        );
    }
    let mut knock = Map::new();
    for (room_id, state) in &result.knock {
        knock.insert(
            room_id.to_string(),
            json!({ "knock_state": { "events": state } }),
        );
    }
    let otk: Map<String, Value> = result
        .one_time_key_counts
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
    // Empty membership sections are left out, as clients (and Complement) treat a present
    // `invite` as "there are invites".
    let mut rooms = Map::new();
    for (key, map) in [
        ("join", join),
        ("leave", leave),
        ("invite", invite),
        ("knock", knock),
    ] {
        if !map.is_empty() {
            rooms.insert(key.to_owned(), Value::Object(map));
        }
    }
    let mut body = json!({
        "next_batch": result.next_batch.to_string(),
        "rooms": rooms,
        "presence": { "events": result.presence },
        "account_data": { "events": result.account_data },
        "to_device": { "events": result.to_device },
        "device_lists": { "changed": result.device_lists_changed, "left": result.device_lists_left },
        "device_one_time_keys_count": otk,
        "device_unused_fallback_key_types": result.unused_fallback_key_types,
        "org.matrix.msc2732.device_unused_fallback_key_types": result.unused_fallback_key_types,
    });
    // Profile updates (MSC4429), under the proposal's unstable name while it is unstable.
    if !result.profile_updates.is_empty() {
        let users: Map<String, Value> = result
            .profile_updates
            .iter()
            .map(|(user, fields)| (user.to_string(), json!({ "profile_updates": fields })))
            .collect();
        body["org.matrix.msc4429.users"] = Value::Object(users);
    }
    let mut resp = Json(body).into_response();
    crate::extract::add_cors(resp.headers_mut());
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_fields_have_to_be_asked_for() {
        let none: Vec<String> = Vec::new();
        assert_eq!(profile_field_ids(&json!({})), none);
        assert_eq!(
            profile_field_ids(&json!({ "room": { "timeline": { "limit": 5 } } })),
            none
        );
        assert_eq!(profile_field_ids(&json!({ "profile_fields": {} })), none);
        assert_eq!(
            profile_field_ids(&json!({ "profile_fields": { "ids": ["m.status", "displayname"] } })),
            ["m.status", "displayname"]
        );
        // The proposal's unstable name counts too; a client may send both.
        assert_eq!(
            profile_field_ids(&json!({
                "profile_fields": { "ids": ["m.status"] },
                "org.matrix.msc4429.profile_fields": { "ids": ["m.status", "m.tz", 7] },
            })),
            ["m.status", "m.tz"]
        );
    }

    #[test]
    fn each_part_of_a_filter_is_taken_over() {
        let filter = |part: Value| sync_filter(&serde_json::from_value(part).unwrap());
        let one = json!({
            "types": ["m.a"], "not_types": ["m.b"],
            "senders": ["@a:x.test"], "not_senders": ["@b:x.test"],
        });
        let of_room = json!({
            "types": ["m.a"], "not_types": ["m.b"],
            "senders": ["@a:x.test"], "not_senders": ["@b:x.test"],
            "rooms": ["!a:x.test"], "not_rooms": ["!b:x.test"], "contains_url": true,
        });
        let taken = filter(json!({
            "account_data": one, "presence": one,
            "room": { "account_data": of_room, "ephemeral": of_room, "state": of_room, "timeline": of_room },
        }));
        for (part, of_a_room) in [
            (&taken.account_data, false),
            (&taken.presence, false),
            (&taken.room_account_data, true),
            (&taken.ephemeral, true),
            (&taken.state, true),
            (&taken.timeline, true),
        ] {
            assert_eq!(part.types.as_deref(), Some(&["m.a".to_owned()][..]));
            assert_eq!(part.not_types, ["m.b"]);
            assert_eq!(part.senders.as_ref().unwrap(), &["@a:x.test"]);
            assert_eq!(part.not_senders, ["@b:x.test"]);
            assert_eq!(part.contains_url, of_a_room.then_some(true));
            assert_eq!(part.rooms.is_some(), of_a_room);
            assert_eq!(part.not_rooms.len(), usize::from(of_a_room));
        }
        assert_eq!((taken.timeline_limit, taken.lazy_load_members), (10, false));

        // Lazy loading may be asked for in either of the two parts, redundant members in one.
        for part in ["state", "timeline"] {
            let lazy = filter(json!({
                "room": { part: { "lazy_load_members": true, "include_redundant_members": true } },
            }));
            assert!(lazy.lazy_load_members);
            assert_eq!(lazy.include_redundant_members, part == "state");
        }
        let limit = filter(json!({ "room": { "timeline": { "limit": 3 } } }));
        assert_eq!(limit.timeline_limit, 3);
    }

    #[test]
    fn a_filter_written_out_in_the_query_is_read_as_json() {
        let query = "timeout=0&filter=%7B%22profile_fields%22%3A%7B%22ids%22%3A%5B%22m.status%22%5D%7D%7D&since=s1";
        let filter = inline_filter(query).unwrap_or_default();
        assert_eq!(profile_field_ids(&filter), ["m.status"]);
        // A filter ID is not JSON.
        assert_eq!(inline_filter("filter=12&timeout=0"), None);
        assert_eq!(inline_filter("timeout=0"), None);
    }
}
