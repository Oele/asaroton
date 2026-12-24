//! What the storage backends share for the user directory.

use std::collections::BTreeSet;

use ruma::{OwnedRoomId, OwnedUserId};

use crate::{DirectoryUser, Error, Result};

/// A room, the type of one of its two state events that can open it, and that event.
pub(crate) type OpeningRow = (String, String, String);

/// The rooms with an event that opens them. The JSON is parsed here and not in the database:
/// an event can hold a NUL character, which PostgreSQL's `jsonb` refuses.
pub(crate) fn open_rooms(rows: Vec<OpeningRow>) -> Result<Vec<OwnedRoomId>> {
    let open: BTreeSet<OwnedRoomId> = rows
        .into_iter()
        .filter(|(_, event_type, json)| opens_room(event_type, json))
        .map(|(room_id, ..)| {
            OwnedRoomId::try_from(room_id).map_err(|e| Error::Corrupt(format!("room id: {e}")))
        })
        .collect::<Result<_>>()?;
    Ok(open.into_iter().collect())
}

fn opens_room(event_type: &str, json: &str) -> bool {
    let (key, value) = match event_type {
        "m.room.join_rules" => ("join_rule", "public"),
        "m.room.history_visibility" => ("history_visibility", "world_readable"),
        _ => return false,
    };
    serde_json::from_str::<serde_json::Value>(json)
        .is_ok_and(|event| event["content"][key] == value)
}

#[derive(sqlx::FromRow)]
pub(crate) struct DirectoryUserRow {
    pub(crate) user_id: String,
    pub(crate) display_name: Option<String>,
    pub(crate) avatar_url: Option<String>,
}

impl TryFrom<DirectoryUserRow> for DirectoryUser {
    type Error = Error;
    fn try_from(r: DirectoryUserRow) -> Result<Self> {
        Ok(Self {
            user_id: OwnedUserId::try_from(r.user_id)
                .map_err(|e| Error::Corrupt(format!("room_memberships.user_id: {e}")))?,
            display_name: r.display_name,
            avatar_url: r.avatar_url,
        })
    }
}

/// `term` as the databases can look for it: they agree on the case of ASCII letters only.
pub(crate) fn ascii_term(term: &str) -> Option<String> {
    term.is_ascii().then(|| term.to_ascii_lowercase())
}
