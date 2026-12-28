//! Delta state groups and current room state for SQLite.
use std::collections::HashMap;

use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, RoomId, events::StateEventType};
use sqlx::{SqliteConnection, SqlitePool};

use super::SqliteStore;
use crate::branches::{Branches, SetByGroup, Ways, find_branches, find_last, find_near};
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::replaced::{GroupRow, Key, StateGroups, find_replaced};
use crate::room_rows::NOT_LEAVING;
use crate::state_parts::{ROWS, json_parts, last_entries};
use crate::{
    CurrentStateDelta, CurrentStateEntry, Error, EventState, Result, StateDelta, StateGroupId,
    StateStore, StoredEvent, StreamOrdering,
};

pub(super) async fn group_for_event(
    conn: &mut SqliteConnection,
    room: &str,
    state: &EventState,
) -> Result<StateGroupId> {
    match state {
        EventState::Outlier => Err(Error::Refused("outlier has no timeline state".into())),
        EventState::Existing(id) => {
            sqlx::query_scalar("SELECT id FROM state_groups WHERE id = ? AND room_id = ?")
                .bind(id)
                .bind(room)
                .fetch_optional(conn)
                .await?
                .ok_or(Error::NotFound("room state group"))
        }
        EventState::New { prev, delta } => create_group(conn, room, *prev, delta).await,
    }
}

/// Those of the entries in `?2` whose event is stored in room `?1`, with that type and key.
const ENTRIES: &str = "json_each(?2) entry CROSS JOIN events e ON e.event_id = entry.value ->> 2
     WHERE e.room_id = ?1 AND e.event_type = entry.value ->> 0 AND e.state_key = entry.value ->> 1";

async fn create_group(
    conn: &mut SqliteConnection,
    room: &str,
    parent: Option<i64>,
    delta: &StateDelta,
) -> Result<i64> {
    let group: i64 = sqlx::query_scalar(
        "INSERT INTO state_groups (room_id, prev_group)
         SELECT ?1, ?2 WHERE EXISTS (SELECT 1 FROM rooms WHERE room_id = ?1)
           AND (?2 IS NULL OR EXISTS (SELECT 1 FROM state_groups WHERE id = ?2 AND room_id = ?1))
         RETURNING id",
    )
    .bind(room)
    .bind(parent)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or(Error::NotFound("room or parent state group"))?;

    let entries = last_entries(delta);
    let mut written = 0;
    for part in json_parts(&entries)? {
        written += sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO state_groups_state (state_group, event_type, state_key, event_id)
             SELECT ?3, e.event_type, e.state_key, e.event_id FROM {ENTRIES}"
        )))
        .bind(room)
        .bind(part)
        .bind(group)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    }
    if written != entries.len() as u64 {
        return Err(Error::Refused(
            "state group entry does not match a stored room event".into(),
        ));
    }
    Ok(group)
}

/// `at`: the position of the event that brings the change. A membership counts from there when its
/// own event came in earlier, as one of the state at a gap does: until then nobody was told of it.
/// In a room that is new here they keep the order of their events.
pub(super) async fn apply_state_delta(
    conn: &mut SqliteConnection,
    room: &str,
    delta: &CurrentStateDelta,
    at: Option<StreamOrdering>,
) -> Result<()> {
    let known: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM current_state_events WHERE room_id = ?)")
            .bind(room)
            .fetch_one(&mut *conn)
            .await?;
    let at = at.filter(|_| known);
    // Match the room-state contract: last value wins; a removed key stays removed.
    let kept = delta.upsert.iter();
    let upserts = last_entries(kept.filter(|(key, _)| !delta.remove.contains(key)));
    for part in upserts.chunks(ROWS) {
        let members: Vec<_> = (part.iter())
            .filter(|(ty, ..)| **ty == StateEventType::RoomMember)
            .map(|&(_, user, id)| (user, id))
            .collect();
        let memberships = update_memberships(conn, room, &members, at).await?;
        let rows: Vec<_> = (part.iter())
            .map(|&(ty, key, id)| (ty, key, id, memberships.get(id.as_str())))
            .collect();
        let mut written = 0;
        for part in json_parts(&rows)? {
            written += sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO current_state_events (room_id, event_type, state_key, event_id, membership)
                 SELECT e.room_id, e.event_type, e.state_key, e.event_id, entry.value ->> 3
                   FROM {ENTRIES}
                 ON CONFLICT (room_id, event_type, state_key) DO UPDATE
                 SET event_id = excluded.event_id, membership = excluded.membership"
            )))
            .bind(room)
            .bind(part)
            .execute(&mut *conn)
            .await?
            .rows_affected();
        }
        if written != rows.len() as u64 {
            return Err(Error::Refused(
                "current state does not match a stored room event".into(),
            ));
        }
    }
    for (ty, key) in &delta.remove {
        sqlx::query(
            "DELETE FROM current_state_events WHERE room_id = ? AND event_type = ? AND state_key = ?",
        )
        .bind(room)
        .bind(ty.to_string())
        .bind(key)
        .execute(&mut *conn)
        .await?;
        if *ty == ruma::events::StateEventType::RoomMember {
            sqlx::query("DELETE FROM room_memberships WHERE room_id = ? AND user_id = ?")
                .bind(room)
                .bind(key)
                .execute(&mut *conn)
                .await?;
        }
    }
    for leave in &delta.left {
        if let Some(user) = leave.state_key() {
            update_memberships(conn, room, &[(user, leave.event_id())], None).await?;
        }
    }
    Ok(())
}

/// Store what the events of these users make of their memberships, and say it by event. An event
/// that names none changes nothing.
async fn update_memberships(
    conn: &mut SqliteConnection,
    room: &str,
    members: &[(&str, &EventId)],
    at: Option<StreamOrdering>,
) -> Result<HashMap<String, String>> {
    if members.is_empty() {
        return Ok(HashMap::new());
    }
    let events: Vec<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT member.value ->> 0, e.event_id, e.json, e.sender, e.stream_ordering
           FROM json_each(?) member CROSS JOIN events e ON e.event_id = member.value ->> 1
          WHERE e.room_id = ?",
    )
    .bind(serde_json::to_string(members)?)
    .bind(room)
    .fetch_all(&mut *conn)
    .await?;
    let mut rows = Vec::new();
    let mut memberships = HashMap::new();
    for (user, id, raw, sender, ordering) in events {
        let event: serde_json::Value = asaroton_core::canonical::value_from_stored(&raw)?;
        let text = |field: &str| {
            event["content"][field]
                .as_str()
                .map(|s| s.replace('\0', ""))
        };
        let Some(membership) = text("membership") else {
            continue;
        };
        rows.push((
            user,
            membership.clone(),
            id.clone(),
            sender,
            text("displayname"),
            text("avatar_url"),
            at.map_or(ordering, |at| at.max(ordering)),
            ordering,
        ));
        memberships.insert(id, membership);
    }
    for part in json_parts(&rows)? {
        sqlx::query(
            "INSERT INTO room_memberships
                (room_id, user_id, membership, event_id, sender, display_name, avatar_url, stream_ordering)
             SELECT ?1, value ->> 0, value ->> 1, value ->> 2, value ->> 3, value ->> 4, value ->> 5,
                    CASE WHEN old.event_id = value ->> 2 THEN max(old.stream_ordering, value ->> 7)
                         ELSE value ->> 6 END
               FROM json_each(?2) LEFT JOIN room_memberships old
                 ON old.room_id = ?1 AND old.user_id = value ->> 0
              WHERE true
             ON CONFLICT (room_id, user_id) DO UPDATE SET
                stream_ordering = excluded.stream_ordering,
                membership = excluded.membership, event_id = excluded.event_id, sender = excluded.sender,
                display_name = excluded.display_name, avatar_url = excluded.avatar_url,
                forgotten = 0",
        )
        .bind(room)
        .bind(part)
        .execute(&mut *conn)
        .await?;
    }
    Ok(memberships)
}

type StateKey = (StateEventType, String);
type EntryRow = (String, String, String);

fn entries(rows: Vec<EntryRow>) -> Result<Vec<CurrentStateEntry>> {
    rows.into_iter()
        .map(|(ty, key, id)| {
            Ok(CurrentStateEntry {
                event_type: StateEventType::from(ty),
                state_key: key,
                event_id: OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?,
            })
        })
        .collect()
}

async fn read_group(
    pool: &SqlitePool,
    group: StateGroupId,
    keys: Option<&[StateKey]>,
) -> Result<Vec<CurrentStateEntry>> {
    if keys.is_some_and(<[StateKey]>::is_empty) {
        return Ok(Vec::new());
    }
    let restriction = if keys.is_some() {
        "WHERE (s.event_type, s.state_key) IN (SELECT value ->> 0, value ->> 1 FROM json_each(?2))"
    } else {
        ""
    };
    // A group holds only changes against its parent. The nearest change wins
    // independently for each (type,key). Bind the key list as one JSON array
    // so the size of a state filter is independent of SQLite's parameter limit.
    let sql = format!(
        "WITH RECURSIVE chain(id, room_id, prev_group, distance) AS (
            SELECT id, room_id, prev_group, 0 FROM state_groups WHERE id = ?1
            UNION ALL
            SELECT p.id, p.room_id, p.prev_group, c.distance + 1 FROM chain c
            JOIN state_groups p ON p.id = c.prev_group AND p.room_id = c.room_id
         ), ranked AS (
            SELECT s.event_type, s.state_key, s.event_id, ROW_NUMBER() OVER (
                PARTITION BY s.event_type, s.state_key ORDER BY c.distance
            ) AS priority
            FROM chain c JOIN state_groups_state s ON s.state_group = c.id
            {restriction}
         )
         SELECT event_type, state_key, event_id FROM ranked
         WHERE priority = 1 ORDER BY event_type, state_key"
    );
    let mut query = sqlx::query_as::<_, EntryRow>(sqlx::AssertSqlSafe(sql)).bind(group);
    if let Some(keys) = keys {
        query = query.bind(serde_json::to_string(keys)?);
    }
    entries(query.fetch_all(pool).await?)
}

/// The groups back from one, with what they set of some keys (see [`StateGroups::back`]).
const GROUPS_BACK: &str = "
    WITH RECURSIVE way (id, prev_group, distance) AS (
        SELECT id, prev_group, 1 FROM state_groups WHERE id = ?1
        UNION ALL
        SELECT w.prev_group, (SELECT g.prev_group FROM state_groups g WHERE g.id = w.prev_group), w.distance + 1
        FROM way w WHERE w.prev_group IS NOT NULL AND w.distance < ?2
    )
    SELECT w.distance, w.id, w.prev_group, s.event_type, s.state_key, s.event_id
    FROM way w LEFT JOIN state_groups_state s ON s.state_group = w.id
        AND (s.event_type, s.state_key) IN (SELECT value ->> 0, value ->> 1 FROM json_each(?3))
    WHERE s.event_id IS NOT NULL OR w.id IN (SELECT value FROM json_each(?4))
       OR w.prev_group IS NULL OR w.distance = ?2
    ORDER BY w.distance";

#[async_trait]
impl StateGroups for SqliteConnection {
    async fn back(
        &mut self,
        from: StateGroupId,
        keys: &[Key],
        waiting: &[StateGroupId],
        most: i32,
    ) -> Result<Vec<GroupRow>> {
        Ok(sqlx::query_as(GROUPS_BACK)
            .bind(from)
            .bind(most)
            .bind(serde_json::to_string(keys)?)
            .bind(serde_json::to_string(waiting)?)
            .fetch_all(self)
            .await?)
    }
}

#[async_trait]
impl Ways for SqliteConnection {
    async fn before(
        &mut self,
        from: &[StateGroupId],
        most: usize,
    ) -> Result<Vec<(StateGroupId, Option<StateGroupId>)>> {
        Ok(sqlx::query_as(
            "WITH RECURSIVE way (id, prev_group, distance) AS (
                SELECT id, prev_group, 1 FROM state_groups WHERE id IN (SELECT value FROM json_each(?1))
                UNION ALL
                SELECT w.prev_group, (SELECT g.prev_group FROM state_groups g WHERE g.id = w.prev_group), w.distance + 1
                FROM way w WHERE w.prev_group IS NOT NULL AND w.distance < ?2
             )
             SELECT id, prev_group FROM way",
        )
        .bind(serde_json::to_string(from)?)
        .bind(i64::try_from(most).unwrap_or(i64::MAX))
        .fetch_all(self)
        .await?)
    }

    async fn set_by(&mut self, groups: &[StateGroupId], most: usize) -> Result<Vec<SetByGroup>> {
        Ok(sqlx::query_as(
            "SELECT s.state_group, s.event_type, s.state_key, s.event_id
             FROM json_each(?1) picked CROSS JOIN state_groups_state s ON s.state_group = picked.value
             LIMIT ?2",
        )
        .bind(serde_json::to_string(groups)?)
        .bind(i64::try_from(most).unwrap_or(i64::MAX))
        .fetch_all(self)
        .await?)
    }
}

async fn read_current_pdus(
    pool: &SqlitePool,
    room: &RoomId,
    filter: Option<(&'static str, String)>,
) -> Result<Vec<StoredEvent>> {
    let clause = filter.as_ref().map_or("", |(clause, _)| *clause);
    let sql = format!(
        "SELECT {EVENT_COLUMNS} FROM current_state_events c
         JOIN events e ON e.event_id = c.event_id AND e.room_id = c.room_id
         JOIN rooms r ON r.room_id = e.room_id
         WHERE c.room_id = ?1 {clause} ORDER BY c.event_type, c.state_key"
    );
    let mut query = sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(sql)).bind(room.as_str());
    if let Some((_, value)) = filter {
        query = query.bind(value);
    }
    query
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(StoredEvent::try_from)
        .collect()
}

#[async_trait]
impl StateStore for SqliteStore {
    async fn state_at_group(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>> {
        read_group(&self.readers, group, None).await
    }

    async fn state_at_group_filtered(
        &self,
        group: StateGroupId,
        keys: &[StateKey],
    ) -> Result<Vec<CurrentStateEntry>> {
        read_group(&self.readers, group, Some(keys)).await
    }

    async fn branches(&self, groups: &[StateGroupId]) -> Result<Option<Branches>> {
        find_branches(&mut *self.readers.acquire().await?, groups).await
    }

    async fn state_near(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Option<Vec<CurrentStateEntry>>> {
        find_near(&mut *self.readers.acquire().await?, group, keys).await
    }

    async fn last_set(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>> {
        find_last(&mut *self.readers.acquire().await?, group).await
    }

    async fn places_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<CurrentStateEntry>> {
        let rows = sqlx::query_as(
            "SELECT event_type, state_key, event_id FROM events
             WHERE event_id IN (SELECT value FROM json_each(?1)) AND state_key IS NOT NULL",
        )
        .bind(serde_json::to_string(event_ids)?)
        .fetch_all(&self.readers)
        .await?;
        entries(rows)
    }

    async fn state_group_before(&self, id: &EventId) -> Result<Option<StateGroupId>> {
        let result: Option<Option<i64>> = sqlx::query_scalar(
            "SELECT CASE WHEN e.state_key IS NULL OR e.rejected THEN g.id ELSE g.prev_group END
             FROM events e
             LEFT JOIN state_groups g ON g.id = e.state_group AND g.room_id = e.room_id
             WHERE e.event_id = ?",
        )
        .bind(id.as_str())
        .fetch_optional(&self.readers)
        .await?;
        Ok(result.flatten())
    }

    async fn replaced_state(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, OwnedEventId>> {
        let mut conn = self.readers.acquire().await?;
        let asked = sqlx::query_as(
            "SELECT e.event_id, e.event_type, e.state_key, own.prev_group
             FROM events e JOIN state_groups own ON own.id = e.state_group
             WHERE e.event_id IN (SELECT value FROM json_each(?1)) AND e.state_key IS NOT NULL
               AND own.prev_group IS NOT NULL",
        )
        .bind(serde_json::to_string(event_ids)?)
        .fetch_all(&mut *conn)
        .await?;
        find_replaced(&mut *conn, asked).await
    }

    async fn create_state_group(
        &self,
        room: &RoomId,
        parent: Option<StateGroupId>,
        delta: &StateDelta,
    ) -> Result<StateGroupId> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let group = create_group(&mut tx, room.as_str(), parent, delta).await?;
        tx.commit().await?;
        Ok(group)
    }

    fn state_position(&self) -> Option<crate::StreamOrdering> {
        self.state_changes.now()
    }

    fn state_changed_since(
        &self,
        room: &RoomId,
        since: crate::StreamOrdering,
    ) -> Option<Vec<(StateEventType, String)>> {
        self.state_changes.since(room, since)
    }

    async fn current_state(&self, room: &RoomId) -> Result<Vec<CurrentStateEntry>> {
        entries(
            sqlx::query_as::<_, EntryRow>(sqlx::AssertSqlSafe(format!(
                "SELECT event_type, state_key, event_id FROM current_state_events
                  WHERE room_id = ?1 AND {NOT_LEAVING} ORDER BY event_type, state_key"
            )))
            .bind(room.as_str())
            .fetch_all(&self.readers)
            .await?,
        )
    }

    async fn current_state_event(
        &self,
        room: &RoomId,
        ty: &StateEventType,
        key: &str,
    ) -> Result<Option<OwnedEventId>> {
        let result: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT event_id FROM current_state_events
              WHERE room_id = ?1 AND event_type = ?2 AND state_key = ?3 AND {NOT_LEAVING}"
        )))
        .bind(room.as_str())
        .bind(ty.to_string())
        .bind(key)
        .fetch_optional(&self.readers)
        .await?;
        result
            .map(|id| OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string())))
            .transpose()
    }

    async fn current_state_size(&self, room: &RoomId, most: i64) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM
                 (SELECT 1 FROM current_state_events WHERE room_id = ?1 LIMIT ?2) s",
        )
        .bind(room.as_str())
        .bind(most)
        .fetch_one(&self.readers)
        .await?)
    }

    async fn current_state_pdus(&self, room: &RoomId) -> Result<Vec<StoredEvent>> {
        read_current_pdus(&self.readers, room, None).await
    }

    async fn current_state_pdus_but_members(&self, room: &RoomId) -> Result<Vec<StoredEvent>> {
        // Written as two ranges of the primary key: `<>` would go through every member.
        let but = "AND (c.event_type < ?2 OR c.event_type > ?2)";
        let filter = (but, StateEventType::RoomMember.to_string());
        read_current_pdus(&self.readers, room, Some(filter)).await
    }

    async fn current_state_pdus_of_type(
        &self,
        room: &RoomId,
        ty: &StateEventType,
    ) -> Result<Vec<StoredEvent>> {
        read_current_pdus(
            &self.readers,
            room,
            Some(("AND c.event_type = ?2", ty.to_string())),
        )
        .await
    }

    async fn current_state_pdus_for(
        &self,
        room: &RoomId,
        keys: &[StateKey],
    ) -> Result<Vec<StoredEvent>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        read_current_pdus(&self.readers, room, Some((
            "AND (c.event_type, c.state_key) IN (SELECT value ->> 0, value ->> 1 FROM json_each(?2))",
            serde_json::to_string(keys)?,
        ))).await
    }

    async fn apply_current_state_delta(
        &self,
        room: &RoomId,
        delta: &CurrentStateDelta,
    ) -> Result<()> {
        let noted = self.state_changes.write_all(room);
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        apply_state_delta(&mut tx, room.as_str(), delta, None).await?;
        tx.commit().await?;
        noted.done(0);
        Ok(())
    }
}
