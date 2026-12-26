//! Delta state groups, current state and the room membership projection.

use std::collections::BTreeMap;

use ruma::{EventId, RoomId, events::StateEventType};
use sqlx::MySqlConnection;

use crate::{
    CurrentStateDelta, Error, EventState, Result, StateDelta, StateGroupId, StreamOrdering,
};

mod memberships;
mod reads;

pub(super) async fn lock_room(conn: &mut MySqlConnection, room: &RoomId) -> Result<i64> {
    let identity = room.as_str().as_bytes();
    sqlx::query_scalar(
        "SELECT id FROM rooms WHERE room_hash = UNHEX(SHA2(?,256)) AND room_id = ? FOR UPDATE",
    )
    .bind(identity)
    .bind(identity)
    .fetch_optional(conn)
    .await?
    .ok_or(Error::NotFound("room"))
}

async fn known_group(
    conn: &mut MySqlConnection,
    room: i64,
    group: StateGroupId,
) -> Result<StateGroupId> {
    sqlx::query_scalar("SELECT id FROM state_groups WHERE id = ? AND room_pk = ?")
        .bind(group)
        .bind(room)
        .fetch_optional(conn)
        .await?
        .ok_or(Error::NotFound("room state group"))
}

/// Called after the event row is present and before publishing the event's ordering.
pub(super) async fn group_for_event(
    conn: &mut MySqlConnection,
    room: i64,
    state: &EventState,
) -> Result<StateGroupId> {
    match state {
        EventState::Outlier => Err(Error::Refused("outlier has no timeline state".into())),
        EventState::Existing(group) => known_group(conn, room, *group).await,
        EventState::New { prev, delta } => create_group(conn, room, *prev, delta).await,
    }
}

async fn state_event(
    conn: &mut MySqlConnection,
    room: i64,
    ty: &str,
    key: &str,
    id: &EventId,
) -> Result<i64> {
    let event = id.as_str().as_bytes();
    sqlx::query_scalar(
        "SELECT id FROM events
         WHERE event_hash = UNHEX(SHA2(?,256)) AND event_id = ? AND room_pk = ?
             AND event_type = ? AND state_key = ?",
    )
    .bind(event)
    .bind(event)
    .bind(room)
    .bind(ty.as_bytes())
    .bind(key.as_bytes())
    .fetch_optional(conn)
    .await?
    .ok_or_else(|| Error::Refused("state entry does not match a stored room event".into()))
}

async fn create_group(
    conn: &mut MySqlConnection,
    room: i64,
    prev: Option<StateGroupId>,
    delta: &StateDelta,
) -> Result<StateGroupId> {
    if let Some(parent) = prev {
        known_group(conn, room, parent).await?;
    }
    let inserted = sqlx::query("INSERT INTO state_groups (room_pk, prev_group) VALUES (?, ?)")
        .bind(room)
        .bind(prev)
        .execute(&mut *conn)
        .await?;
    let group = i64::try_from(inserted.last_insert_id())
        .map_err(|_| Error::Corrupt("state group ID exceeds signed range".into()))?;
    // The last occurrence of a tuple wins when a delta lists it multiple times.
    let entries: BTreeMap<_, _> = delta.iter().map(|(key, event)| (key, event)).collect();
    for ((ty, key), event) in entries {
        let ty = ty.to_string();
        let event_pk = state_event(conn, room, &ty, key, event).await?;
        sqlx::query(
            "INSERT INTO state_groups_state (state_group, room_pk, event_type, state_key, event_pk)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(group)
        .bind(room)
        .bind(ty.as_bytes())
        .bind(key.as_bytes())
        .bind(event_pk)
        .execute(&mut *conn)
        .await?;
    }
    Ok(group)
}

async fn remove_current(conn: &mut MySqlConnection, room: i64, ty: &str, key: &str) -> Result<()> {
    sqlx::query(
        "DELETE FROM current_state_events WHERE room_pk = ?
         AND type_hash = UNHEX(SHA2(?,256)) AND event_type = ?
         AND key_hash = UNHEX(SHA2(?,256)) AND state_key = ?",
    )
    .bind(room)
    .bind(ty.as_bytes())
    .bind(ty.as_bytes())
    .bind(key.as_bytes())
    .bind(key.as_bytes())
    .execute(conn)
    .await?;
    Ok(())
}

/// `at`: the position of the event that brings the change. A membership counts from there when its
/// own event came in earlier, as one of the state at a gap does: until then nobody was told of it.
/// In a room that is new here they keep the order of their events.
pub(super) async fn apply_state_delta(
    conn: &mut MySqlConnection,
    room: i64,
    delta: &CurrentStateDelta,
    at: Option<StreamOrdering>,
) -> Result<()> {
    let known: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM current_state_events WHERE room_pk = ?)")
            .bind(room)
            .fetch_one(&mut *conn)
            .await?;
    let at = at.filter(|_| known);
    let mut upserts: BTreeMap<_, _> = delta.upsert.iter().map(|(key, id)| (key, id)).collect();
    for key in &delta.remove {
        upserts.remove(key);
        remove_current(conn, room, &key.0.to_string(), &key.1).await?;
        if key.0 == StateEventType::RoomMember {
            memberships::remove(conn, room, &key.1).await?;
        }
    }
    for ((ty, key), id) in upserts {
        let event_type = ty.to_string();
        let event = state_event(conn, room, &event_type, key, id).await?;
        let membership = if *ty == StateEventType::RoomMember {
            memberships::project(conn, room, key, event, at).await?
        } else {
            None
        };
        // Delete only the exact tuple. If another tuple has the same pair of
        // digests, the following insertion fails and the transaction rolls back.
        remove_current(conn, room, &event_type, key).await?;
        sqlx::query(
            "INSERT INTO current_state_events (room_pk, event_type, state_key, event_pk, membership)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(room)
        .bind(event_type.as_bytes())
        .bind(key.as_bytes())
        .bind(event)
        .bind(membership)
        .execute(&mut *conn)
        .await?;
    }
    for leave in &delta.left {
        if let Some(user) = leave.state_key() {
            let event = state_event(conn, room, "m.room.member", user, leave.event_id()).await?;
            memberships::project(conn, room, user, event, None).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
