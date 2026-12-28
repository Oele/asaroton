//! Room and membership rows shared by the storage backends.

use ruma::{
    OwnedEventId, OwnedRoomAliasId, OwnedRoomId, OwnedUserId, RoomVersionId,
    events::room::member::MembershipState,
};

use crate::{Error, Membership, Result, RoomAlias, RoomInfo};

/// For `room_memberships` and `current_state_events` on `PostgreSQL` and `SQLite`: of a deleted room
/// they hold rows for a while ([`RoomStore::remove_room`](crate::RoomStore::remove_room)). On
/// `MySQL` those are only found by way of `rooms`.
pub(crate) const NOT_LEAVING: &str = "room_id NOT IN (SELECT room_id FROM deleted_rooms)";

#[derive(sqlx::FromRow)]
pub(crate) struct RoomRow {
    pub(crate) room_id: String,
    pub(crate) room_version: String,
    pub(crate) creator: Option<String>,
    pub(crate) is_public: bool,
    pub(crate) created_ts: i64,
}

impl TryFrom<RoomRow> for RoomInfo {
    type Error = Error;
    fn try_from(r: RoomRow) -> Result<Self> {
        Ok(RoomInfo {
            room_id: OwnedRoomId::try_from(r.room_id)
                .map_err(|e| Error::Corrupt(format!("rooms.room_id: {e}")))?,
            room_version: RoomVersionId::try_from(r.room_version.as_str())
                .map_err(|e| Error::Corrupt(format!("rooms.room_version: {e}")))?,
            // Informational, and not always known: Synapse stores an empty string for a room
            // it first heard of through an invite, and the importer used to copy that. A
            // creator that cannot be read must not make the room unloadable.
            creator: r.creator.and_then(|c| OwnedUserId::try_from(c).ok()),
            is_public: r.is_public,
            created_ts: r.created_ts,
        })
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct MembershipRow {
    room_id: String,
    user_id: String,
    membership: String,
    event_id: String,
    sender: String,
    display_name: Option<String>,
    avatar_url: Option<String>,
    stream_ordering: i64,
    forgotten: bool,
}

impl TryFrom<MembershipRow> for Membership {
    type Error = Error;
    fn try_from(r: MembershipRow) -> Result<Self> {
        let corrupt = |field: &'static str| {
            move |e: ruma::IdParseError| Error::Corrupt(format!("room_memberships.{field}: {e}"))
        };
        Ok(Membership {
            room_id: OwnedRoomId::try_from(r.room_id).map_err(corrupt("room_id"))?,
            user_id: OwnedUserId::try_from(r.user_id).map_err(corrupt("user_id"))?,
            membership: MembershipState::from(r.membership),
            event_id: OwnedEventId::try_from(r.event_id).map_err(corrupt("event_id"))?,
            sender: OwnedUserId::try_from(r.sender).map_err(corrupt("sender"))?,
            display_name: r.display_name,
            avatar_url: r.avatar_url,
            stream_ordering: r.stream_ordering,
            forgotten: r.forgotten,
        })
    }
}

pub(crate) const ROOM_COLUMNS: &str = "room_id, room_version, creator, is_public, created_ts";

pub(crate) const MEMBERSHIP_COLUMNS: &str = "room_id, user_id, membership, event_id, sender, display_name, avatar_url, stream_ordering, forgotten";

pub(crate) fn decode_alias(
    alias: String,
    room: String,
    creator: Option<String>,
) -> Result<RoomAlias> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    Ok(RoomAlias {
        alias: OwnedRoomAliasId::try_from(alias).map_err(corrupt)?,
        room_id: OwnedRoomId::try_from(room).map_err(corrupt)?,
        creator: creator
            .map(OwnedUserId::try_from)
            .transpose()
            .map_err(corrupt)?,
    })
}
