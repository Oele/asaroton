use std::collections::{BTreeMap, HashMap, HashSet};

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, RoomId, events::StateEventType};

use super::{apply_state_delta, create_group, lock_room};
use crate::mysql::{MySqlStore, events::EVENT_COLUMNS};
use crate::postgres::EventRow;
use crate::{
    CurrentStateDelta, CurrentStateEntry, Error, Result, StateDelta, StateGroupId, StateStore,
    StoredEvent,
};

fn event_id(id: String) -> Result<OwnedEventId> {
    OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))
}

fn entry(ty: String, key: String, id: String) -> Result<CurrentStateEntry> {
    Ok(CurrentStateEntry {
        event_type: StateEventType::from(ty),
        state_key: key,
        event_id: event_id(id)?,
    })
}

/// By the hashes, which are what the index has: without them every member of the room is read.
const KEY_FILTER: &str = "AND EXISTS (SELECT 1 FROM JSON_TABLE(?, '$[*]' COLUMNS (
        ty LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]', sk LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]'
     )) AS wanted WHERE s.type_hash = UNHEX(SHA2(CAST(wanted.ty AS BINARY),256))
       AND s.key_hash = UNHEX(SHA2(CAST(wanted.sk AS BINARY),256))
       AND s.event_type = CAST(wanted.ty AS BINARY) AND s.state_key = CAST(wanted.sk AS BINARY))";

#[derive(sqlx::FromRow)]
struct GroupRow {
    prev_group: Option<StateGroupId>,
    event_type: Option<String>,
    state_key: Option<String>,
    event_id: Option<String>,
}

async fn read_group(
    store: &MySqlStore,
    group: StateGroupId,
    keys: Option<&[(StateEventType, String)]>,
) -> Result<Vec<CurrentStateEntry>> {
    let filter = if keys.is_some() { KEY_FILTER } else { "" };
    let encoded = keys.map(serde_json::to_string).transpose()?;
    // Walk at most 128 groups per statement. Even an empty group returns its
    // parent through the LEFT JOIN, so deep sparse branches do not get truncated.
    let sql = format!(
        "WITH RECURSIVE chain (id, room_pk, prev_group, distance) AS (
           SELECT id, room_pk, prev_group, 0 FROM state_groups WHERE id = ?
           UNION ALL SELECT g.id, g.room_pk, g.prev_group, c.distance + 1
           FROM chain c JOIN state_groups g ON g.id = c.prev_group AND g.room_pk = c.room_pk
           WHERE c.distance < 127
         )
         SELECT c.prev_group, CONVERT(s.event_type USING utf8mb4) AS event_type,
                CONVERT(s.state_key USING utf8mb4) AS state_key, CONVERT(e.event_id USING utf8mb4) AS event_id
         FROM chain c LEFT JOIN state_groups_state s ON s.state_group = c.id AND s.room_pk = c.room_pk {filter}
         LEFT JOIN events e ON e.id = s.event_pk AND e.room_pk = c.room_pk ORDER BY c.distance"
    );
    let mut tx = store.pool.begin().await?;
    let mut state = BTreeMap::new();
    let mut visited = HashSet::new();
    let mut cursor = Some(group);
    while let Some(group) = cursor.take() {
        if !visited.insert(group) {
            return Err(Error::Corrupt("cyclic state group chain".into()));
        }
        let mut query =
            sqlx::query_as::<_, GroupRow>(sqlx::AssertSqlSafe(sql.as_str())).bind(group);
        if let Some(keys) = &encoded {
            query = query.bind(keys);
        }
        for row in query.fetch_all(&mut *tx).await? {
            cursor = row.prev_group;
            match (row.event_type, row.state_key, row.event_id) {
                (Some(ty), Some(key), Some(id)) => {
                    state.entry((ty, key)).or_insert(id);
                }
                (None, None, None) => (),
                _ => return Err(Error::Corrupt("incomplete state group entry".into())),
            }
        }
        if keys.is_some_and(|keys| state.len() == keys.len()) {
            break;
        }
    }
    tx.commit().await?;
    state
        .into_iter()
        .map(|((ty, key), id)| entry(ty, key, id))
        .collect()
}

/// How many groups one statement goes back: MySQL ends a recursion after 1000 steps.
const STEPS: usize = 512;

/// The state events that `events` replaced (see [`StateStore::replaced_state`]).
async fn read_replaced(
    store: &MySqlStore,
    events: &[OwnedEventId],
) -> Result<HashMap<OwnedEventId, OwnedEventId>> {
    let mut tx = store.pool.begin().await?;
    // The events with a group left to look at, as pairs of their keys.
    let mut left: Vec<(i64, StateGroupId)> = sqlx::query_as(
        "SELECT STRAIGHT_JOIN e.id, g.prev_group
         FROM JSON_TABLE(?, '$[*]' COLUMNS (id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) ids
         JOIN events e ON e.event_hash = UNHEX(SHA2(CAST(ids.id AS BINARY),256))
              AND e.event_id = CAST(ids.id AS BINARY)
         JOIN state_groups g ON g.id = e.state_group AND g.room_pk = e.room_pk
         WHERE e.state_key IS NOT NULL AND g.prev_group IS NOT NULL",
    )
    .bind(serde_json::to_string(events)?)
    .fetch_all(&mut *tx)
    .await?;
    let sql = format!(
        "WITH RECURSIVE walk (event_pk, here, found, steps) AS (
           SELECT asked.event_pk, asked.here, CAST(NULL AS SIGNED), 0
           FROM JSON_TABLE(?, '$[*]' COLUMNS (event_pk BIGINT PATH '$[0]', here BIGINT PATH '$[1]')) asked
           UNION ALL
           SELECT w.event_pk, (SELECT g.prev_group FROM state_groups g WHERE g.id = w.here),
                  (SELECT s.event_pk FROM events own JOIN state_groups_state s
                     ON s.type_hash = UNHEX(SHA2(own.event_type,256)) AND s.key_hash = UNHEX(SHA2(own.state_key,256))
                        AND s.event_type = own.event_type AND s.state_key = own.state_key
                   WHERE own.id = w.event_pk AND s.state_group = w.here),
                  w.steps + 1
           FROM walk w WHERE w.found IS NULL AND w.here IS NOT NULL AND w.steps < {STEPS}
         )
         SELECT w.event_pk, w.here, CONVERT(e.event_id USING utf8mb4), CONVERT(f.event_id USING utf8mb4)
         FROM walk w JOIN events e ON e.id = w.event_pk LEFT JOIN events f ON f.id = w.found
         WHERE w.found IS NOT NULL OR (w.steps = {STEPS} AND w.here IS NOT NULL)"
    );
    let mut replaced = HashMap::new();
    while !left.is_empty() {
        let rows: Vec<(i64, Option<StateGroupId>, String, Option<String>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(serde_json::to_string(&left)?)
                .fetch_all(&mut *tx)
                .await?;
        left.clear();
        for (key, here, event, found) in rows {
            match (found, here) {
                (Some(found), _) => {
                    let (event, found) = crate::pair_of_events((event, found))?;
                    replaced.insert(event, found);
                }
                (None, Some(here)) => left.push((key, here)),
                (None, None) => (),
            }
        }
    }
    tx.commit().await?;
    Ok(replaced)
}

enum PduFilter<'a> {
    All,
    ButMembers,
    Type(&'a StateEventType),
    Keys(&'a [(StateEventType, String)]),
}

async fn read_pdus(
    store: &MySqlStore,
    room: &RoomId,
    filter: PduFilter<'_>,
) -> Result<Vec<StoredEvent>> {
    let restriction = match filter {
        PduFilter::All => "",
        // Written as two ranges of the unique key: `<>` would go through every member.
        PduFilter::ButMembers => {
            "AND (s.type_hash < UNHEX(SHA2('m.room.member',256))
                  OR s.type_hash > UNHEX(SHA2('m.room.member',256)))"
        }
        PduFilter::Type(_) => "AND s.type_hash = UNHEX(SHA2(?,256)) AND s.event_type = ?",
        PduFilter::Keys(_) => KEY_FILTER,
    };
    let room = room.as_str().as_bytes();
    let mut query = sqlx::query_as::<_, EventRow>(sqlx::AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM rooms r JOIN current_state_events s ON s.room_pk = r.id
         JOIN events e ON e.id = s.event_pk AND e.room_pk = r.id
         WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ? {restriction}"
    )))
    .bind(room)
    .bind(room);
    match filter {
        PduFilter::All | PduFilter::ButMembers => (),
        PduFilter::Type(ty) => {
            let ty = ty.to_string().into_bytes();
            query = query.bind(ty.clone()).bind(ty);
        }
        PduFilter::Keys(keys) => query = query.bind(serde_json::to_string(keys)?),
    }
    let mut events = query
        .fetch_all(&store.pool)
        .await?
        .into_iter()
        .map(StoredEvent::try_from)
        .collect::<Result<Vec<_>>>()?;
    events.sort_by_cached_key(|event| {
        (
            event.pdu.event_type().to_string(),
            event.pdu.state_key().map(str::to_owned),
        )
    });
    Ok(events)
}

#[retry_deadlocks]
#[async_trait]
impl StateStore for MySqlStore {
    async fn create_state_group(
        &self,
        room: &RoomId,
        parent: Option<StateGroupId>,
        delta: &StateDelta,
    ) -> Result<StateGroupId> {
        let mut tx = self.pool.begin().await?;
        let room = lock_room(&mut tx, room).await?;
        let group = create_group(&mut tx, room, parent, delta).await?;
        tx.commit().await?;
        Ok(group)
    }

    async fn apply_current_state_delta(
        &self,
        room: &RoomId,
        delta: &CurrentStateDelta,
    ) -> Result<()> {
        let noted = self.state_changes.write_all(room);
        let mut tx = self.pool.begin().await?;
        let room = lock_room(&mut tx, room).await?;
        apply_state_delta(&mut tx, room, delta, None).await?;
        tx.commit().await?;
        noted.done(0);
        Ok(())
    }
    async fn state_at_group(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>> {
        read_group(self, group, None).await
    }

    async fn state_at_group_filtered(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<CurrentStateEntry>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        read_group(self, group, Some(keys)).await
    }

    async fn state_group_before(&self, id: &EventId) -> Result<Option<StateGroupId>> {
        let id = id.as_str().as_bytes();
        let before: Option<Option<i64>> = sqlx::query_scalar(
            "SELECT IF(e.state_key IS NULL, g.id, g.prev_group)
             FROM events e LEFT JOIN state_groups g ON g.id = e.state_group AND g.room_pk = e.room_pk
             WHERE e.event_hash = UNHEX(SHA2(?,256)) AND e.event_id = ?",
        )
        .bind(id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(before.flatten())
    }

    async fn replaced_state(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, OwnedEventId>> {
        read_replaced(self, event_ids).await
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
        let room = room.as_str().as_bytes();
        let mut rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT CONVERT(s.event_type USING utf8mb4), CONVERT(s.state_key USING utf8mb4),
                    CONVERT(e.event_id USING utf8mb4)
             FROM rooms r JOIN current_state_events s ON s.room_pk = r.id
             JOIN events e ON e.id = s.event_pk AND e.room_pk = r.id
             WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?",
        )
        .bind(room)
        .bind(room)
        .fetch_all(&self.pool)
        .await?;
        // A SQL filesort on a BLOB only compares its first max_sort_length bytes.
        rows.sort_unstable();
        rows.into_iter()
            .map(|(ty, key, id)| entry(ty, key, id))
            .collect()
    }

    async fn current_state_event(
        &self,
        room: &RoomId,
        ty: &StateEventType,
        key: &str,
    ) -> Result<Option<OwnedEventId>> {
        let room = room.as_str().as_bytes();
        let ty = ty.to_string();
        let event: Option<String> = sqlx::query_scalar(
            "SELECT CONVERT(e.event_id USING utf8mb4) FROM rooms r
             JOIN current_state_events s ON s.room_pk = r.id JOIN events e ON e.id = s.event_pk
             WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ?
               AND s.type_hash = UNHEX(SHA2(?,256)) AND s.event_type = ?
               AND s.key_hash = UNHEX(SHA2(?,256)) AND s.state_key = ?",
        )
        .bind(room)
        .bind(room)
        .bind(ty.as_bytes())
        .bind(ty.as_bytes())
        .bind(key.as_bytes())
        .bind(key.as_bytes())
        .fetch_optional(&self.pool)
        .await?;
        event.map(event_id).transpose()
    }

    async fn current_state_size(&self, room: &RoomId, most: i64) -> Result<i64> {
        let room = room.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM (SELECT 1 FROM rooms r
                 JOIN current_state_events s ON s.room_pk = r.id
                 WHERE r.room_hash = UNHEX(SHA2(?,256)) AND r.room_id = ? LIMIT ?) s",
        )
        .bind(room)
        .bind(room)
        .bind(most)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn current_state_pdus(&self, room: &RoomId) -> Result<Vec<StoredEvent>> {
        read_pdus(self, room, PduFilter::All).await
    }

    async fn current_state_pdus_but_members(&self, room: &RoomId) -> Result<Vec<StoredEvent>> {
        read_pdus(self, room, PduFilter::ButMembers).await
    }

    async fn current_state_pdus_of_type(
        &self,
        room: &RoomId,
        ty: &StateEventType,
    ) -> Result<Vec<StoredEvent>> {
        read_pdus(self, room, PduFilter::Type(ty)).await
    }

    async fn current_state_pdus_for(
        &self,
        room: &RoomId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<StoredEvent>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        read_pdus(self, room, PduFilter::Keys(keys)).await
    }
}
