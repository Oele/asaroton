//! What the storage backends share for the history visibility of rooms.

use std::collections::BTreeMap;

use ruma::OwnedRoomId;

use crate::{Error, Result};

/// How many settings of a room are looked at. Someone with the power to do so can change it
/// without end; from there on the room counts as one whose events are judged one by one.
pub(crate) const MOST_SETTINGS: i64 = 100;

/// The rooms among these `(room, m.room.history_visibility event)` rows whose members could at
/// some time not see all of the history. A room has at most one row more than
/// [`MOST_SETTINGS`]. The JSON is parsed here for the reason given in
/// `user_directory::open_rooms`.
pub(crate) fn once_closed(settings: Vec<(String, String)>) -> Result<Vec<OwnedRoomId>> {
    let mut rooms: BTreeMap<String, (i64, bool)> = BTreeMap::new();
    for (room, json) in settings {
        let (count, closed) = rooms.entry(room).or_default();
        *count += 1;
        *closed |= *count > MOST_SETTINGS || !leaves_open(&json);
    }
    rooms
        .into_iter()
        .filter(|(_, (_, closed))| *closed)
        .map(|(room, _)| {
            OwnedRoomId::try_from(room).map_err(|e| Error::Corrupt(format!("room id: {e}")))
        })
        .collect()
}

/// Whether the setting lets members see everything, as they do when there is none.
fn leaves_open(json: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(json).is_ok_and(|event| {
        event["content"]["history_visibility"]
            .as_str()
            .is_none_or(|value| matches!(value, "shared" | "world_readable"))
    })
}

#[cfg(test)]
mod tests {
    use super::{MOST_SETTINGS, once_closed};

    fn setting(room: &str, content: &str) -> (String, String) {
        let json = format!(r#"{{"type":"m.room.history_visibility","content":{content}}}"#);
        (room.to_owned(), json)
    }

    #[test]
    fn one_closed_setting_is_enough() {
        let shared = r#"{"history_visibility":"shared"}"#;
        let mut settings = vec![
            setting("!open:x", shared),
            setting("!open:x", r#"{"history_visibility":"world_readable"}"#),
            setting("!open:x", "{}"),
            setting("!was_closed:x", shared),
            setting("!was_closed:x", r#"{"history_visibility":"joined"}"#),
            setting("!was_closed:x", shared),
            setting(
                "!unknown:x",
                r#"{"history_visibility":"org.example.other"}"#,
            ),
        ];
        for _ in 0..=MOST_SETTINGS {
            settings.push(setting("!restless:x", shared));
        }
        for _ in 0..MOST_SETTINGS {
            settings.push(setting("!busy:x", shared));
        }
        let closed = once_closed(settings).unwrap();
        assert_eq!(closed, ["!restless:x", "!unknown:x", "!was_closed:x"]);
        assert_eq!(once_closed(Vec::new()).unwrap(), [] as [&str; 0]);
    }
}
