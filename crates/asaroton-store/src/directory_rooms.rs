//! What the storage backends share for the entries of the public room directory.

use std::collections::HashMap;

use ruma::OwnedRoomId;
use serde_json::Value;

use crate::DirectoryRoom;

/// The state events that an entry is made of, all with an empty state key.
pub(crate) const SHOWN: [&str; 8] = [
    "m.room.create",
    "m.room.name",
    "m.room.topic",
    "m.room.canonical_alias",
    "m.room.avatar",
    "m.room.join_rules",
    "m.room.history_visibility",
    "m.room.guest_access",
];

/// A room, the type of one of its state events in [`SHOWN`], and that event.
pub(crate) type ShownRow = (String, String, String);

/// The entries of `rooms`, in that order. A room without a create event has none: it was deleted
/// just now. The JSON is parsed here and not in the database, as an event can hold a NUL
/// character, which PostgreSQL's `jsonb` refuses.
pub(crate) fn entries(
    rooms: &[OwnedRoomId],
    state: &[ShownRow],
    joined: &[(String, i64)],
) -> Vec<DirectoryRoom> {
    let state: HashMap<(&str, &str), &str> = state
        .iter()
        .map(|(room, event_type, json)| ((room.as_str(), event_type.as_str()), json.as_str()))
        .collect();
    let joined: HashMap<&str, i64> = joined.iter().map(|(r, n)| (r.as_str(), *n)).collect();
    rooms
        .iter()
        .filter(|room| state.contains_key(&(room.as_str(), "m.room.create")))
        .map(|room| {
            let text = |event_type: &str, key: &str| {
                let json = state.get(&(room.as_str(), event_type))?;
                let event: Value = asaroton_core::canonical::value_from_stored(json).ok()?;
                event.get("content")?.get(key)?.as_str().map(str::to_owned)
            };
            DirectoryRoom {
                room_id: room.clone(),
                joined_members: joined.get(room.as_str()).copied().unwrap_or(0),
                room_type: text("m.room.create", "type"),
                name: text("m.room.name", "name"),
                topic: text("m.room.topic", "topic"),
                alias: text("m.room.canonical_alias", "alias"),
                avatar_url: text("m.room.avatar", "url"),
                join_rule: text("m.room.join_rules", "join_rule"),
                history_visibility: text("m.room.history_visibility", "history_visibility"),
                guest_access: text("m.room.guest_access", "guest_access"),
            }
        })
        .collect()
}
