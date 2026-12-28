//! Delta state groups, current state and the room membership projection.

use ruma::{RoomId, events::StateEventType};
use sqlx::MySqlConnection;

use crate::{
    CurrentStateDelta, Error, EventState, Result, StateDelta, StateGroupId, StreamOrdering,
    state_parts::{Entry, ROWS, json_parts, last_entries},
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

/// The key of the event of each entry, in their order. Read by itself: an INSERT that selects the
/// events would lock them.
async fn state_events(
    conn: &mut MySqlConnection,
    room: i64,
    entries: &[Entry<'_>],
) -> Result<Vec<i64>> {
    let mut events: Vec<i64> = Vec::with_capacity(entries.len());
    for part in json_parts(entries)? {
        let found: Vec<i64> = sqlx::query_scalar(
            "SELECT STRAIGHT_JOIN e.id
               FROM JSON_TABLE(?, '$[*]' COLUMNS (
                        n FOR ORDINALITY,
                        event_type LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                        state_key LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]',
                        event_id LONGTEXT CHARACTER SET utf8mb4 PATH '$[2]')) entry
               JOIN events e FORCE INDEX (event_identity)
                 ON e.event_hash = UNHEX(SHA2(CAST(entry.event_id AS BINARY),256))
                AND e.event_id = CAST(entry.event_id AS BINARY)
              WHERE e.room_pk = ? AND e.event_type = CAST(entry.event_type AS BINARY)
                AND e.state_key = CAST(entry.state_key AS BINARY)
              ORDER BY entry.n",
        )
        .bind(part)
        .bind(room)
        .fetch_all(&mut *conn)
        .await?;
        events.extend(found);
    }
    if events.len() != entries.len() {
        return Err(Error::Refused(
            "state entry does not match a stored room event".into(),
        ));
    }
    Ok(events)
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
    let entries = last_entries(delta);
    let events = state_events(conn, room, &entries).await?;
    let rows: Vec<_> = (entries.iter().zip(events))
        .map(|((ty, key, _), event)| (ty, key, event))
        .collect();
    for part in json_parts(&rows)? {
        sqlx::query(
            "INSERT INTO state_groups_state (state_group, room_pk, event_type, state_key, event_pk)
             SELECT ?, ?, CAST(event_type AS BINARY), CAST(state_key AS BINARY), event_pk
               FROM JSON_TABLE(?, '$[*]' COLUMNS (
                        event_type LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                        state_key LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]',
                        event_pk BIGINT PATH '$[2]')) entry",
        )
        .bind(group)
        .bind(room)
        .bind(part)
        .execute(&mut *conn)
        .await?;
    }
    Ok(group)
}

async fn remove_current(
    conn: &mut MySqlConnection,
    room: i64,
    keys: &[(&StateEventType, &str)],
) -> Result<()> {
    for part in json_parts(keys)? {
        sqlx::query(
            "DELETE c FROM JSON_TABLE(?, '$[*]' COLUMNS (
                        event_type LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                        state_key LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]')) gone
             STRAIGHT_JOIN current_state_events c FORCE INDEX (current_state_tuple)
                ON c.room_pk = ? AND c.type_hash = UNHEX(SHA2(CAST(gone.event_type AS BINARY),256))
               AND c.key_hash = UNHEX(SHA2(CAST(gone.state_key AS BINARY),256))
             WHERE c.event_type = CAST(gone.event_type AS BINARY)
               AND c.state_key = CAST(gone.state_key AS BINARY)",
        )
        .bind(part)
        .bind(room)
        .execute(&mut *conn)
        .await?;
    }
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
    let removed: Vec<_> = (delta.remove.iter())
        .map(|(ty, key)| (ty, key.as_str()))
        .collect();
    remove_current(conn, room, &removed).await?;
    let users: Vec<_> = (removed.iter())
        .filter(|(ty, _)| **ty == StateEventType::RoomMember)
        .map(|(_, user)| *user)
        .collect();
    memberships::remove(conn, room, &users).await?;
    let kept = delta.upsert.iter();
    let upserts = last_entries(kept.filter(|(key, _)| !delta.remove.contains(key)));
    for part in upserts.chunks(ROWS) {
        let events = state_events(conn, room, part).await?;
        let members: Vec<_> = (part.iter().zip(&events))
            .filter(|((ty, ..), _)| **ty == StateEventType::RoomMember)
            .map(|(&(_, user, _), &event)| (user, event))
            .collect();
        let memberships = memberships::project(conn, room, &members, at).await?;
        // Delete only the exact tuples. If another tuple has the same pair of
        // digests, the following insertion fails and the transaction rolls back.
        let keys: Vec<_> = part.iter().map(|&(ty, key, _)| (ty, key)).collect();
        remove_current(conn, room, &keys).await?;
        let rows: Vec<_> = (keys.iter().zip(events))
            .map(|((ty, key), event)| (ty, key, event, memberships.get(&event)))
            .collect();
        for part in json_parts(&rows)? {
            sqlx::query(
                "INSERT INTO current_state_events (room_pk, event_type, state_key, event_pk, membership)
                 SELECT ?, CAST(event_type AS BINARY), CAST(state_key AS BINARY), event_pk, membership
                   FROM JSON_TABLE(?, '$[*]' COLUMNS (
                            event_type LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                            state_key LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]',
                            event_pk BIGINT PATH '$[2]',
                            membership LONGTEXT CHARACTER SET utf8mb4 PATH '$[3]')) entry",
            )
            .bind(room)
            .bind(part)
            .execute(&mut *conn)
            .await?;
        }
    }
    for leave in &delta.left {
        if let Some(user) = leave.state_key() {
            let entry = (&StateEventType::RoomMember, user, leave.event_id());
            for event in state_events(conn, room, &[entry]).await? {
                memberships::project(conn, room, &[(user, event)], None).await?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
