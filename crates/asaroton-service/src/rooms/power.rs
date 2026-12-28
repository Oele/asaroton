//! Power-level helpers over a room's current state.

use std::collections::HashMap;

use asaroton_core::Pdu;
use ruma::{
    Int, UserId,
    events::{StateEventType, TimelineEventType},
};

/// A snapshot of the room state needed for permission decisions.
pub type StatePdus = HashMap<(StateEventType, String), Pdu>;

fn pl_content(state: &StatePdus) -> Option<serde_json::Value> {
    let pdu = state.get(&(StateEventType::RoomPowerLevels, String::new()))?;
    serde_json::from_str(pdu.content().get()).ok()
}

/// A level as an integer. Room versions 1 to 9 allow it as a string too.
pub(super) fn as_i64(v: Option<&serde_json::Value>, default: i64) -> i64 {
    match v {
        Some(serde_json::Value::Number(n)) => n.as_i64().unwrap_or(default),
        Some(serde_json::Value::String(s)) => s.trim().parse().unwrap_or(default),
        _ => default,
    }
}

/// The content of an `m.room.power_levels` event with every level as an integer, the only form
/// that room versions 10 and up allow.
pub(super) fn integer_levels(mut content: serde_json::Value) -> serde_json::Value {
    fn convert(level: &mut serde_json::Value) {
        if let Some(number) = level.as_str().and_then(|s| s.trim().parse::<i64>().ok()) {
            *level = number.into();
        }
    }
    for value in content
        .as_object_mut()
        .into_iter()
        .flat_map(|c| c.values_mut())
    {
        match value {
            // Levels by user, by event type and for notifications.
            serde_json::Value::Object(levels) => levels.values_mut().for_each(convert),
            level => convert(level),
        }
    }
    content
}

/// Gives `m.room.tombstone` a level above that of other state events, as room versions 12 and up
/// ask for, where it has none or a lower one. What is no level is left for the room's rules to
/// refuse.
pub(super) fn raise_tombstone(content: &mut serde_json::Value) {
    let state_default = as_i64(content.get("state_default"), 50);
    let Some(serde_json::Value::Object(events)) = content.get_mut("events") else {
        return;
    };
    let level = events
        .get("m.room.tombstone")
        .map_or(Some(state_default), serde_json::Value::as_i64);
    if level.is_some_and(|level| level <= state_default) {
        // An event cannot have a higher integer than this.
        let above = state_default.saturating_add(1).clamp(150, Int::MAX.into());
        events.insert("m.room.tombstone".to_owned(), above.into());
    }
}

/// The highest level in the content of an `m.room.power_levels` event, whatever it is for.
pub(super) fn highest_level(content: &serde_json::Map<String, serde_json::Value>) -> i64 {
    const NAMED: [&str; 7] = [
        "ban",
        "events_default",
        "invite",
        "kick",
        "redact",
        "state_default",
        "users_default",
    ];
    let named = NAMED.iter().filter_map(|key| content.get(*key));
    let listed = ["events", "notifications", "users"]
        .iter()
        .filter_map(|key| content.get(*key)?.as_object())
        .flat_map(serde_json::Map::values);
    (named.chain(listed).filter_map(serde_json::Value::as_i64))
        .max()
        .unwrap_or(0)
}

/// Creators of the room (room versions 12+ give them infinite power).
pub fn creators(
    state: &StatePdus,
    rules: &ruma::room_version_rules::RoomVersionRules,
) -> Vec<ruma::OwnedUserId> {
    let Some(create) = state.get(&(StateEventType::RoomCreate, String::new())) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if rules.authorization.use_room_create_sender {
        out.push(create.sender().to_owned());
    } else if let Ok(c) = serde_json::from_str::<serde_json::Value>(create.content().get())
        && let Some(creator) = c.get("creator").and_then(|v| v.as_str())
        && let Ok(uid) = ruma::OwnedUserId::try_from(creator)
    {
        out.push(uid);
    }
    if rules.authorization.additional_room_creators
        && let Ok(c) = serde_json::from_str::<serde_json::Value>(create.content().get())
        && let Some(extra) = c.get("additional_creators").and_then(|v| v.as_array())
    {
        for v in extra {
            if let Some(s) = v.as_str()
                && let Ok(uid) = ruma::OwnedUserId::try_from(s)
            {
                out.push(uid);
            }
        }
    }
    out
}

/// The power level of a user. Creators in v12+ rooms are reported as `i64::MAX`.
pub fn user_power_level(
    state: &StatePdus,
    user: &UserId,
    rules: &ruma::room_version_rules::RoomVersionRules,
) -> i64 {
    if rules.authorization.explicitly_privilege_room_creators
        && creators(state, rules).iter().any(|c| c == user)
    {
        return i64::MAX;
    }
    match pl_content(state) {
        Some(pl) => {
            let users = pl.get("users");
            let explicit = users.and_then(|u| u.get(user.as_str()));
            if explicit.is_some() {
                as_i64(explicit, 0)
            } else {
                as_i64(pl.get("users_default"), 0)
            }
        }
        None => {
            // No power levels event: the creator has 100, everyone else 0.
            if creators(state, rules).iter().any(|c| c == user) {
                100
            } else {
                0
            }
        }
    }
}

/// The level required for a named action (`invite`, `kick`, `ban`, `redact`).
pub fn action_level(state: &StatePdus, action: &str) -> i64 {
    let default = match action {
        "invite" => 0,
        _ => 50,
    };
    pl_content(state).map_or(default, |pl| as_i64(pl.get(action), default))
}

/// The level required to send an event type.
pub fn event_level(state: &StatePdus, event_type: &TimelineEventType, is_state: bool) -> i64 {
    let Some(pl) = pl_content(state) else {
        return if is_state { 50 } else { 0 };
    };
    if let Some(v) = pl.get("events").and_then(|e| e.get(event_type.to_string())) {
        return as_i64(Some(v), 0);
    }
    if is_state {
        as_i64(pl.get("state_default"), 50)
    } else {
        as_i64(pl.get("events_default"), 0)
    }
}

/// Whether `user` may perform `action` (invite/kick/ban/redact).
pub fn can(
    state: &StatePdus,
    user: &UserId,
    action: &str,
    rules: &ruma::room_version_rules::RoomVersionRules,
) -> bool {
    user_power_level(state, user, rules) >= action_level(state, action)
}

/// `Int` helper for building power level content.
pub fn int(v: i64) -> Int {
    Int::new(v).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::raise_tombstone;

    #[test]
    fn a_tombstone_takes_more_than_other_state_events() {
        let highest = (1_i64 << 53) - 1;
        for (state_default, tombstone, raised) in [
            (json!(50), None, json!(150)),
            (json!(50), Some(json!(50)), json!(150)),
            (json!(50), Some(json!(51)), json!(51)),
            (json!(50), Some(json!("50")), json!("50")),
            (json!(150), Some(json!(150)), json!(151)),
            (json!(-1), Some(json!(0)), json!(0)),
            (json!(highest), None, json!(highest)),
        ] {
            let mut levels = json!({ "events": {}, "state_default": state_default });
            if let Some(tombstone) = tombstone {
                levels["events"]["m.room.tombstone"] = tombstone;
            }
            raise_tombstone(&mut levels);
            assert_eq!(levels["events"]["m.room.tombstone"], raised, "{levels}");
        }
        for wrong in [json!({ "events": null }), json!({ "events": [1] })] {
            let mut levels = wrong.clone();
            raise_tombstone(&mut levels);
            assert_eq!(levels, wrong);
        }
    }
}
