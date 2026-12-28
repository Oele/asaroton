//! What the storage backends share for the user directory.

use std::collections::BTreeSet;

use futures::{Stream, StreamExt, TryStreamExt, stream::BoxStream};
use ruma::{OwnedRoomId, OwnedUserId};

use crate::{DirectoryUser, Error, Result};

/// The name and picture of a member `m` of a room: a local user `u` has those of the profile.
macro_rules! member_profile_sql {
    () => {
        concat!(
            $crate::account_rows::name_sql!(
                "CASE WHEN u.user_id IS NULL THEN m.display_name ELSE u.display_name END"
            ),
            " AS display_name, ",
            $crate::account_rows::avatar_sql!(
                "CASE WHEN u.user_id IS NULL THEN m.avatar_url ELSE u.avatar_url END"
            ),
            " AS avatar_url"
        )
    };
}
pub(crate) use member_profile_sql;

/// A room, the type of one of its two state events that can open it, and that event.
pub(crate) type OpeningRow = (String, String, String);

/// The rooms with an event that opens them. The JSON is parsed here and not in the database:
/// an event can hold a NUL character, which PostgreSQL's `jsonb` refuses.
pub(crate) async fn open_rooms(
    mut rows: impl Stream<Item = sqlx::Result<OpeningRow>> + Unpin,
) -> Result<Vec<OwnedRoomId>> {
    let mut open: BTreeSet<OwnedRoomId> = BTreeSet::new();
    // One by one: together the events of all rooms are large.
    while let Some((room_id, event_type, json)) = rows.try_next().await? {
        if opens_room(&event_type, &json) {
            let id = OwnedRoomId::try_from(room_id);
            open.insert(id.map_err(|e| Error::Corrupt(format!("room id: {e}")))?);
        }
        // The rows can come without a pause, and others have to do their work too.
        tokio::task::consume_budget().await;
    }
    Ok(open.into_iter().collect())
}

/// Of an event, what says whether it opens its room. The rest is passed over.
#[derive(serde::Deserialize)]
struct OpeningEvent {
    content: serde_json::Value,
}

fn opens_room(event_type: &str, json: &str) -> bool {
    let (key, value) = match event_type {
        "m.room.join_rules" => ("join_rule", "public"),
        "m.room.history_visibility" => ("history_visibility", "world_readable"),
        _ => return false,
    };
    serde_json::from_str::<OpeningEvent>(json).is_ok_and(|event| event.content[key] == value)
}

#[derive(sqlx::FromRow)]
pub(crate) struct DirectoryUserRow {
    pub(crate) room_id: String,
    pub(crate) user_id: String,
    pub(crate) display_name: Option<String>,
    pub(crate) avatar_url: Option<String>,
}

impl TryFrom<DirectoryUserRow> for DirectoryUser {
    type Error = Error;
    fn try_from(r: DirectoryUserRow) -> Result<Self> {
        Ok(Self {
            room_id: OwnedRoomId::try_from(r.room_id)
                .map_err(|e| Error::Corrupt(format!("room_memberships.room_id: {e}")))?,
            user_id: OwnedUserId::try_from(r.user_id)
                .map_err(|e| Error::Corrupt(format!("room_memberships.user_id: {e}")))?,
            display_name: r.display_name,
            avatar_url: r.avatar_url,
        })
    }
}

pub(crate) fn everyone(
    rows: BoxStream<'_, sqlx::Result<DirectoryUserRow>>,
) -> BoxStream<'_, Result<DirectoryUser>> {
    rows.map(|row| DirectoryUser::try_from(row?)).boxed()
}

/// The rooms and users of member events. What is not an ID names nobody.
pub(crate) fn members(rows: Vec<(String, String)>) -> Vec<(OwnedRoomId, OwnedUserId)> {
    rows.into_iter()
        .filter_map(|(room, user)| Some((room.try_into().ok()?, user.try_into().ok()?)))
        .collect()
}

/// `term` as the databases can look for it: they agree on the case of ASCII letters only.
pub(crate) fn ascii_term(term: &str) -> Option<String> {
    term.is_ascii().then(|| term.to_ascii_lowercase())
}
