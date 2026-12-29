//! How the rooms of a connection stand in a snapshot. Many rooms share one [`RequiredStateSpec`]:
//! it is written once, and read back shared.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use ruma::OwnedRoomId;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use super::{RequiredState, RequiredStateSpec, RoomTrack};

#[derive(Serialize)]
struct Written<'a> {
    specs: Vec<&'a RequiredStateSpec>,
    rooms: Vec<(&'a OwnedRoomId, Vec<usize>, &'a RoomTrack)>,
}

/// What [`Written`] is read as. Format 1 had the rooms themselves here, each with a copy of its own
/// of what it was asked with.
#[derive(Deserialize)]
struct SavedRooms {
    #[serde(default)]
    specs: Vec<Arc<RequiredStateSpec>>,
    /// Each with the places of its specs in `specs`.
    #[serde(default)]
    rooms: Vec<(OwnedRoomId, Vec<usize>, RoomTrack)>,
    #[serde(flatten)]
    format_1: HashMap<OwnedRoomId, RoomTrack>,
}

pub(super) fn serialize<S: Serializer>(
    rooms: &HashMap<OwnedRoomId, RoomTrack>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut specs: Vec<&RequiredStateSpec> = Vec::new();
    let mut places: HashMap<*const RequiredStateSpec, usize> = HashMap::new();
    let rooms = rooms
        .iter()
        .map(|(room_id, track)| {
            let of_room = (track.required_state.0.iter())
                .map(|spec| {
                    *places.entry(Arc::as_ptr(spec)).or_insert_with(|| {
                        specs.push(spec);
                        specs.len() - 1
                    })
                })
                .collect();
            (room_id, of_room, track)
        })
        .collect();
    Written { specs, rooms }.serialize(serializer)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<HashMap<OwnedRoomId, RoomTrack>, D::Error> {
    let saved = SavedRooms::deserialize(deserializer)?;
    let mut rooms = saved.format_1;
    for (room_id, places, mut track) in saved.rooms {
        let specs: Option<BTreeSet<_>> = (places.iter())
            .map(|place| saved.specs.get(*place).cloned())
            .collect();
        track.required_state = RequiredState(
            specs.ok_or_else(|| D::Error::custom("a room asks for a spec that is not there"))?,
        );
        rooms.insert(room_id, track);
    }
    Ok(rooms)
}
