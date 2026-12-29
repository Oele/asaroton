use std::collections::HashMap;

use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, events::StateEventType};
use sqlx::{PgConnection, Row};

use super::{EVENT_COLUMNS, EventRow, PostgresStore};
use crate::branches::{Branches, SetByGroup, Ways, find_branches, find_last, find_near};
use crate::replaced::{GroupRow, Key, StateGroups, find_replaced};
use crate::room_rows::NOT_LEAVING;
use crate::{
    CurrentStateDelta, CurrentStateEntry, Error, Result, StateDelta, StateGroupId, StateStore,
    StoredEvent, StreamOrdering,
};

/// Per-row of state as `(type, state_key, event_id)`.
fn entry_from_row(r: &sqlx::postgres::PgRow) -> Result<CurrentStateEntry> {
    Ok(CurrentStateEntry {
        event_type: StateEventType::from(r.get::<String, _>("event_type")),
        state_key: r.get("state_key"),
        event_id: OwnedEventId::try_from(r.get::<String, _>("event_id"))
            .map_err(|e| Error::Corrupt(e.to_string()))?,
    })
}

/// Recursive CTE walking a state group chain; nearest group wins per `(type, state_key)`.
const STATE_AT_GROUP: &str = "
    WITH RECURSIVE chain AS (
        SELECT id, prev_group, 0 AS dist FROM state_groups WHERE id = $1
        UNION ALL
        SELECT sg.id, sg.prev_group, c.dist + 1 FROM state_groups sg JOIN chain c ON sg.id = c.prev_group
    )
    SELECT DISTINCT ON (s.event_type, s.state_key) s.event_type, s.state_key, s.event_id
    FROM chain JOIN state_groups_state s ON s.state_group = chain.id
    ORDER BY s.event_type, s.state_key, chain.dist ASC";

/// The groups back from one, with what they set of some keys (see [`StateGroups::back`]), looked up
/// with [`SET_BY_KEY`] or [`SET_BY_GROUP`]. Each group is looked up by itself, and so is what it sets:
/// a join could read the whole table at every step.
fn groups_back(set: &str) -> String {
    format!(
        "WITH RECURSIVE way (id, prev_group, distance) AS (
            SELECT id, prev_group, 1 FROM state_groups WHERE id = $1
            UNION ALL
            SELECT w.prev_group, (SELECT g.prev_group FROM state_groups g WHERE g.id = w.prev_group), w.distance + 1
            FROM way w WHERE w.prev_group IS NOT NULL AND w.distance < $2
         )
         SELECT w.distance, w.id, w.prev_group, s.event_type, s.state_key, s.event_id
         FROM way w LEFT JOIN LATERAL ({set}) s ON TRUE
         WHERE s.event_id IS NOT NULL OR w.id = ANY($5) OR w.prev_group IS NULL OR w.distance = $2
         ORDER BY w.distance"
    )
}

/// Each key in each group: for a few keys. A group can hold every member of a large room.
const SET_BY_KEY: &str = "
    SELECT want.event_type, want.state_key, found.event_id
    FROM UNNEST($3::text[], $4::text[]) want (event_type, state_key) CROSS JOIN LATERAL (
        SELECT here.event_id FROM state_groups_state here WHERE here.state_group = w.id
            AND here.event_type = want.event_type AND here.state_key = want.state_key
        OFFSET 0
    ) found";
/// All that a group sets, which mostly is one event. `IS TRUE` keeps the keys out of the choice of an
/// index: with an array of them a small table was read whole for each group.
const SET_BY_GROUP: &str = "
    SELECT here.event_type, here.state_key, here.event_id
    FROM state_groups_state here WHERE here.state_group = w.id
        AND ((here.event_type, here.state_key) IN (SELECT * FROM UNNEST($3::text[], $4::text[]))) IS TRUE
    OFFSET 0";
/// Up to how many keys are looked up one by one.
const FEW_KEYS: usize = 4;

#[async_trait]
impl StateGroups for PgConnection {
    async fn back(
        &mut self,
        from: StateGroupId,
        keys: &[Key],
        waiting: &[StateGroupId],
        most: i32,
    ) -> Result<Vec<GroupRow>> {
        let (types, state_keys): (Vec<&str>, Vec<&str>) = keys
            .iter()
            .map(|(ty, key)| (ty.as_str(), key.as_str()))
            .unzip();
        let sql = groups_back(if keys.len() > FEW_KEYS {
            SET_BY_GROUP
        } else {
            SET_BY_KEY
        });
        Ok(sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(from)
            .bind(most)
            .bind(types)
            .bind(state_keys)
            .bind(waiting)
            .fetch_all(self)
            .await?)
    }
}

/// The state of a room holds that room's events only: refuses when `group` is of another room,
/// or one of `ids` an event of another room. An event that is not stored yet is the one being
/// stored now.
pub(crate) async fn check_room_of_state(
    conn: &mut PgConnection,
    room_id: &RoomId,
    group: Option<StateGroupId>,
    ids: &[String],
) -> Result<()> {
    // Counted, and not asked with EXISTS or LIMIT 1: for those the planner reckons with finding
    // one soon, and could read the whole table when there is none.
    let foreign: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM state_groups WHERE id = $1 AND room_id <> $2)
              + (SELECT COUNT(*) FROM events WHERE event_id = ANY($3) AND room_id <> $2)",
    )
    .bind(group)
    .bind(room_id.as_str())
    .bind(ids)
    .fetch_one(&mut *conn)
    .await?;
    if foreign > 0 {
        return Err(Error::Refused(
            "the state of a room cannot hold that of another room".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn create_state_group(
    conn: &mut PgConnection,
    room_id: &RoomId,
    prev: Option<StateGroupId>,
    delta: &StateDelta,
) -> Result<StateGroupId> {
    // One row per state key (a later entry wins).
    let delta: Vec<_> = delta
        .iter()
        .cloned()
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_iter()
        .collect();
    let types: Vec<String> = delta.iter().map(|((t, _), _)| t.to_string()).collect();
    let keys: Vec<String> = delta.iter().map(|((_, k), _)| k.clone()).collect();
    let ids: Vec<String> = delta.iter().map(|(_, id)| id.to_string()).collect();
    check_room_of_state(&mut *conn, room_id, prev, &ids).await?;
    let id: i64 = sqlx::query(
        "WITH g AS (INSERT INTO state_groups (room_id, prev_group) VALUES ($1, $2) RETURNING id),
              s AS (
                INSERT INTO state_groups_state (state_group, event_type, state_key, event_id)
                SELECT g.id, t, k, e FROM g, UNNEST($3::text[], $4::text[], $5::text[]) AS u(t, k, e)
              )
         SELECT id FROM g",
    )
    .bind(room_id.as_str())
    .bind(prev)
    .bind(&types)
    .bind(&keys)
    .bind(&ids)
    .fetch_one(&mut *conn)
    .await?
    .get(0);
    Ok(id)
}

/// Writes what changes in the current state, and the memberships that go with it. A list that is read
/// in two places is kept, and one place reads all of it for each entry of the other: with the first
/// join of a room, everybody for everybody.
const WRITE_CURRENT_STATE: &str = "WITH up AS (
        SELECT * FROM UNNEST($2::text[], $3::text[], $4::text[], $16::text[])
            AS u(event_type, state_key, event_id, membership)
     ),
     m AS (
        SELECT * FROM UNNEST($7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::bigint[], $13::text[], $15::bigint[])
            AS m(event_id, membership, sender, display_name, avatar_url, stream_ordering, user_id, counts_from)
     ),
     mem AS (
        INSERT INTO room_memberships (room_id, user_id, membership, event_id, sender, display_name, avatar_url, stream_ordering)
        SELECT $1, m.user_id, m.membership, m.event_id, m.sender, m.display_name, m.avatar_url,
               GREATEST(m.stream_ordering, CASE
                   WHEN old.event_id = m.event_id THEN old.stream_ordering
                   WHEN EXISTS (SELECT 1 FROM current_state_events WHERE room_id = $1) THEN m.counts_from
               END)
        FROM m LEFT JOIN room_memberships old ON old.room_id = $1 AND old.user_id = m.user_id
        ON CONFLICT (room_id, user_id) DO UPDATE SET membership = EXCLUDED.membership,
            event_id = EXCLUDED.event_id, sender = EXCLUDED.sender,
            display_name = EXCLUDED.display_name, avatar_url = EXCLUDED.avatar_url,
            stream_ordering = EXCLUDED.stream_ordering, forgotten = FALSE
     ),
     cur AS (
        INSERT INTO current_state_events (room_id, event_type, state_key, event_id, membership)
        SELECT $1, up.event_type, up.state_key, up.event_id, up.membership FROM up
        ON CONFLICT (room_id, event_type, state_key) DO UPDATE SET event_id = EXCLUDED.event_id,
            membership = EXCLUDED.membership
     ),
     gone AS (
        DELETE FROM current_state_events
        WHERE room_id = $1 AND (event_type, state_key) IN (SELECT t, k FROM UNNEST($5::text[], $6::text[]) AS r(t, k))
     )
     DELETE FROM room_memberships WHERE room_id = $1 AND user_id = ANY($14)";

/// How many entries of the current state are written with one statement. It holds its values twice
/// while it is sent, beside the lists that they come from and the events they were read from, and
/// the first join of a large room brings everybody.
const ROWS: usize = 1000;

/// `at`: the position of the event that brings the change. A membership counts from there when its
/// own event came in earlier, as one of the state at a gap does: until then nobody was told of it.
/// In a room that is new here they keep the order of their events.
pub(crate) async fn apply_current_state_delta(
    conn: &mut PgConnection,
    room_id: &RoomId,
    delta: &CurrentStateDelta,
    at: Option<StreamOrdering>,
) -> Result<()> {
    // One row per key, last entry wins; a key both set and removed ends up removed.
    let upserts: std::collections::BTreeMap<_, _> = (delta.upsert.iter())
        .filter(|(key, _)| !delta.remove.contains(key))
        .map(|(key, id)| (key, id))
        .collect();
    let upserts: Vec<_> = upserts.into_iter().collect();
    // The statement sees by itself whether the room is new here, but not once a part is written.
    let known = upserts.len() <= ROWS
        || sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM current_state_events WHERE room_id = $1)",
        )
        .bind(room_id.as_str())
        .fetch_one(&mut *conn)
        .await?;
    let at = at.filter(|_| known);
    let mut parts = upserts.chunks(ROWS);
    // What goes, and who left, is written with the first, also when there is nothing else.
    let first = parts.next().unwrap_or_default();
    write_part(&mut *conn, room_id, first, delta, at).await?;
    let rest = CurrentStateDelta::default();
    for part in parts {
        write_part(&mut *conn, room_id, part, &rest, at).await?;
    }
    Ok(())
}

/// `upserts` of the current state, and what else `delta` has: what goes, and who left.
async fn write_part(
    conn: &mut PgConnection,
    room_id: &RoomId,
    upserts: &[(&(StateEventType, String), &OwnedEventId)],
    delta: &CurrentStateDelta,
    at: Option<StreamOrdering>,
) -> Result<()> {
    let up_types: Vec<String> = upserts.iter().map(|((t, _), _)| t.to_string()).collect();
    let up_keys: Vec<&str> = upserts.iter().map(|((_, k), _)| k.as_str()).collect();
    let up_ids: Vec<String> = upserts.iter().map(|(_, id)| id.to_string()).collect();
    let rm_types: Vec<String> = delta.remove.iter().map(|(t, _)| t.to_string()).collect();
    let rm_keys: Vec<String> = delta.remove.iter().map(|(_, k)| k.clone()).collect();
    // Membership rows are denormalised from the member events, read here and not by casting
    // their JSON to jsonb in SQL: jsonb cannot hold a NUL character, and one anywhere in a
    // state event (a display name, a topic) made the whole statement fail and the room stall
    // (tracker issue 67). The text columns get the strings without NUL.
    let mut members: std::collections::HashMap<&str, &str> = upserts
        .iter()
        .filter(|((t, _), _)| t.to_string() == "m.room.member")
        .map(|((_, user), id)| (id.as_str(), user.as_str()))
        .collect();
    members.extend(delta.departed());
    let member_ids: Vec<&str> = members.keys().copied().collect();
    let mut entering = up_ids.clone();
    entering.extend(delta.departed().map(|(id, _)| id.to_owned()));
    if !entering.is_empty() {
        check_room_of_state(&mut *conn, room_id, None, &entering).await?;
    }
    let gone: Vec<&str> = delta
        .remove
        .iter()
        .filter(|(t, user)| {
            t.to_string() == "m.room.member" && !delta.departed().any(|(_, u)| u == user)
        })
        .map(|(_, user)| user.as_str())
        .collect();
    let rows = if member_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query(
            "SELECT event_id, json, sender, stream_ordering FROM events WHERE event_id = ANY($1)",
        )
        .bind(&member_ids)
        .fetch_all(&mut *conn)
        .await?
    };
    let no_nul = |s: &str| s.replace('\0', "");
    let (mut m_ids, mut m_memberships, mut m_senders) = (Vec::new(), Vec::new(), Vec::new());
    let (mut m_names, mut m_avatars, mut m_orderings) = (Vec::new(), Vec::new(), Vec::new());
    let mut m_users: Vec<&str> = Vec::new();
    // A leave that was made for this change was stored right before it, and counts from there.
    let mut m_from: Vec<Option<StreamOrdering>> = Vec::new();
    for row in &rows {
        let json: String = row.get("json");
        let Ok(event) = serde_json::from_str::<serde_json::Value>(&json) else {
            continue;
        };
        let content = event.get("content");
        let text = |key: &str| {
            content
                .and_then(|c| c.get(key))
                .and_then(serde_json::Value::as_str)
                .map(no_nul)
        };
        // As before: a member event whose membership is not a string has no membership row.
        let Some(membership) = text("membership") else {
            continue;
        };
        let event_id = row.get::<String, _>("event_id");
        let Some(user) = members.get(event_id.as_str()) else {
            continue;
        };
        m_users.push(user);
        m_from.push(at.filter(|_| !delta.departed().any(|(id, _)| id == event_id)));
        m_ids.push(event_id);
        m_memberships.push(membership);
        m_senders.push(row.get::<String, _>("sender"));
        m_names.push(text("displayname"));
        m_avatars.push(text("avatar_url"));
        m_orderings.push(row.get::<i64, _>("stream_ordering"));
    }
    let named: std::collections::HashMap<_, _> = m_ids.iter().zip(&m_memberships).collect();
    let up_memberships: Vec<Option<&String>> = (up_types.iter().zip(&up_ids))
        .map(|(ty, id)| named.get(id).copied().filter(|_| ty == "m.room.member"))
        .collect();
    sqlx::query(WRITE_CURRENT_STATE)
        .bind(room_id.as_str())
        .bind(&up_types)
        .bind(&up_keys)
        .bind(&up_ids)
        .bind(&rm_types)
        .bind(&rm_keys)
        .bind(&m_ids)
        .bind(&m_memberships)
        .bind(&m_senders)
        .bind(&m_names)
        .bind(&m_avatars)
        .bind(&m_orderings)
        .bind(&m_users)
        .bind(&gone)
        .bind(&m_from)
        .bind(&up_memberships)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

#[async_trait]
impl Ways for PgConnection {
    async fn before(
        &mut self,
        from: &[StateGroupId],
        most: usize,
    ) -> Result<Vec<(StateGroupId, Option<StateGroupId>)>> {
        Ok(sqlx::query_as(
            "WITH RECURSIVE way (id, prev_group, distance) AS (
                SELECT id, prev_group, 1 FROM state_groups WHERE id = ANY($1)
                UNION ALL
                SELECT w.prev_group, (SELECT g.prev_group FROM state_groups g WHERE g.id = w.prev_group), w.distance + 1
                FROM way w WHERE w.prev_group IS NOT NULL AND w.distance < $2
             )
             SELECT id, prev_group FROM way",
        )
        .bind(from)
        .bind(i32::try_from(most).unwrap_or(i32::MAX))
        .fetch_all(self)
        .await?)
    }

    async fn set_by(&mut self, groups: &[StateGroupId], most: usize) -> Result<Vec<SetByGroup>> {
        // Each group by itself, as in `groups_back`.
        Ok(sqlx::query_as(
            "SELECT s.state_group, s.event_type, s.state_key, s.event_id
             FROM UNNEST($1::bigint[]) picked (id) CROSS JOIN LATERAL (
                SELECT * FROM state_groups_state here WHERE here.state_group = picked.id OFFSET 0
             ) s LIMIT $2",
        )
        .bind(groups)
        .bind(i64::try_from(most).unwrap_or(i64::MAX))
        .fetch_all(self)
        .await?)
    }
}

#[async_trait]
impl StateStore for PostgresStore {
    async fn state_at_group(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>> {
        let rows = sqlx::query(STATE_AT_GROUP)
            .bind(group)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(entry_from_row).collect()
    }

    async fn state_at_group_filtered(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<CurrentStateEntry>> {
        let types: Vec<String> = keys.iter().map(|(t, _)| t.to_string()).collect();
        let state_keys: Vec<String> = keys.iter().map(|(_, k)| k.clone()).collect();
        let sql = STATE_AT_GROUP.replace(
                "FROM chain JOIN state_groups_state s ON s.state_group = chain.id",
                "FROM chain JOIN state_groups_state s ON s.state_group = chain.id
                 JOIN UNNEST($2::text[], $3::text[]) AS want(t, k) ON want.t = s.event_type AND want.k = s.state_key"
            );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(group)
            .bind(&types)
            .bind(&state_keys)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(entry_from_row).collect()
    }

    async fn branches(&self, groups: &[StateGroupId]) -> Result<Option<Branches>> {
        find_branches(&mut *self.pool.acquire().await?, groups).await
    }

    async fn state_near(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Option<Vec<CurrentStateEntry>>> {
        find_near(&mut *self.pool.acquire().await?, group, keys).await
    }

    async fn last_set(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>> {
        find_last(&mut *self.pool.acquire().await?, group).await
    }

    async fn places_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<CurrentStateEntry>> {
        let rows = sqlx::query(
            "SELECT event_type, state_key, event_id FROM events
             WHERE event_id = ANY($1) AND state_key IS NOT NULL",
        )
        .bind(event_ids.iter().map(|id| id.as_str()).collect::<Vec<_>>())
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(entry_from_row).collect()
    }

    async fn state_group_before(&self, event_id: &EventId) -> Result<Option<StateGroupId>> {
        let row = sqlx::query(
            "SELECT e.state_key, e.rejected, e.state_group, sg.prev_group FROM events e
             LEFT JOIN state_groups sg ON sg.id = e.state_group WHERE e.event_id = $1",
        )
        .bind(event_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.and_then(|r| {
            let group: Option<i64> = r.get("state_group");
            let is_state = r.get::<Option<String>, _>("state_key").is_some();
            if is_state && !r.get::<bool, _>("rejected") {
                r.get::<Option<i64>, _>("prev_group")
            } else {
                group
            }
        }))
    }

    async fn replaced_state(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, OwnedEventId>> {
        let ids: Vec<&str> = event_ids.iter().map(|id| id.as_str()).collect();
        let mut conn = self.pool.acquire().await?;
        let asked = sqlx::query_as(
            "SELECT e.event_id, e.event_type, e.state_key, own.prev_group
             FROM events e JOIN state_groups own ON own.id = e.state_group
             WHERE e.event_id = ANY($1) AND e.state_key IS NOT NULL AND own.prev_group IS NOT NULL",
        )
        .bind(ids)
        .fetch_all(&mut *conn)
        .await?;
        find_replaced(&mut *conn, asked).await
    }

    async fn create_state_group(
        &self,
        room_id: &RoomId,
        prev: Option<StateGroupId>,
        delta: &StateDelta,
    ) -> Result<StateGroupId> {
        let mut tx = self.begin().await?;
        let id = create_state_group(&mut tx, room_id, prev, delta).await?;
        tx.commit().await?;
        Ok(id)
    }

    async fn rooms_with_foreign_state(&self) -> Result<Vec<OwnedRoomId>> {
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT c.room_id FROM current_state_events c JOIN events e ON e.event_id = c.event_id
              WHERE c.event_type IN ('m.room.create', 'm.room.power_levels', 'm.room.join_rules')
                AND e.room_id <> c.room_id
             UNION
             SELECT f.room_id FROM forward_extremities f JOIN events e ON e.event_id = f.event_id
               JOIN state_groups g ON g.id = e.state_group
              WHERE g.room_id <> f.room_id OR e.room_id <> f.room_id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|id| OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(e.to_string())))
            .collect()
    }

    fn state_position(&self) -> Option<crate::StreamOrdering> {
        self.state_changes.now()
    }

    fn state_changed_since(
        &self,
        room_id: &RoomId,
        since: crate::StreamOrdering,
    ) -> Option<Vec<(StateEventType, String)>> {
        self.state_changes.since(room_id, since)
    }

    async fn current_state(&self, room_id: &RoomId) -> Result<Vec<CurrentStateEntry>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT event_type, state_key, event_id FROM current_state_events
              WHERE room_id = $1 AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(entry_from_row).collect()
    }

    async fn current_state_event(
        &self,
        room_id: &RoomId,
        event_type: &StateEventType,
        state_key: &str,
    ) -> Result<Option<OwnedEventId>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT event_id FROM current_state_events
              WHERE room_id = $1 AND event_type = $2 AND state_key = $3 AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .bind(event_type.to_string())
        .bind(state_key)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| {
            OwnedEventId::try_from(r.get::<String, _>(0)).map_err(|e| Error::Corrupt(e.to_string()))
        })
        .transpose()
    }

    async fn current_state_size(&self, room_id: &RoomId, most: i64) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM
                 (SELECT 1 FROM current_state_events WHERE room_id = $1 LIMIT $2) s",
        )
        .bind(room_id.as_str())
        .bind(most)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn current_state_pdus(&self, room_id: &RoomId) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM current_state_events c
             JOIN events e ON e.event_id = c.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE c.room_id = $1"
        )))
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn current_state_pdus_but_members(&self, room_id: &RoomId) -> Result<Vec<StoredEvent>> {
        // Written as two ranges of the primary key: `<>` would go through every member.
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM current_state_events c
             JOIN events e ON e.event_id = c.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE c.room_id = $1
               AND (c.event_type < 'm.room.member' OR c.event_type > 'm.room.member')"
        )))
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn current_state_pdus_of_type(
        &self,
        room_id: &RoomId,
        event_type: &StateEventType,
    ) -> Result<Vec<StoredEvent>> {
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM current_state_events c
             JOIN events e ON e.event_id = c.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE c.room_id = $1 AND c.event_type = $2"
        )))
        .bind(room_id.as_str())
        .bind(event_type.to_string())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn current_state_pdus_for(
        &self,
        room_id: &RoomId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<StoredEvent>> {
        let types: Vec<String> = keys.iter().map(|(t, _)| t.to_string()).collect();
        let state_keys: Vec<String> = keys.iter().map(|(_, k)| k.clone()).collect();
        let rows: Vec<EventRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM current_state_events c
             JOIN events e ON e.event_id = c.event_id JOIN rooms r ON r.room_id = e.room_id
             WHERE c.room_id = $1
               AND (c.event_type, c.state_key) IN (SELECT t, k FROM UNNEST($2::text[], $3::text[]) AS u(t, k))"
        )))
        .bind(room_id.as_str())
        .bind(&types)
        .bind(&state_keys)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn apply_current_state_delta(
        &self,
        room_id: &RoomId,
        delta: &CurrentStateDelta,
    ) -> Result<()> {
        let noted = self.state_changes.write_all(room_id);
        let mut tx = self.begin().await?;
        apply_current_state_delta(&mut tx, room_id, delta, None).await?;
        tx.commit().await?;
        noted.done(0);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    async fn the_current_state_is_written_in_one_pass(pool: sqlx::PgPool) -> Result<()> {
        let statement = (2..=16)
            .rev()
            .fold(WRITE_CURRENT_STATE.to_owned(), |sql, n| {
                sql.replace(&format!("${n}"), "'{}'")
            });
        let explain = format!("EXPLAIN (COSTS OFF) {}", statement.replace("$1", "''"));
        let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
            .fetch_all(&pool)
            .await?;
        let again = plan.iter().find(|step| step.contains("CTE Scan"));
        assert!(again.is_none(), "{plan:#?}");
        Ok(())
    }
}
