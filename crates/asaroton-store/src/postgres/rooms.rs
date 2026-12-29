use async_trait::async_trait;
use futures::{TryStreamExt, stream::BoxStream};
use ruma::{
    OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomAliasId, RoomId, RoomVersionId,
    ServerName, UserId,
};
use serde_json::Value;
use sqlx::{PgConnection, Row};
use tokio::time::Instant;

use super::PostgresStore;
use crate::SyncStream as Stream;
use crate::room_receipts::{receipt_targets, remove_receipts};
use crate::{
    DirectoryRoom, DirectoryUser, Error, Membership, OldHistory, PublicRoomText, Result, RoomAlias,
    RoomInfo, RoomKind, RoomRemains, RoomStore, StreamOrdering, Ts, directory_rooms, now_ts,
    old_rows::rest, parse_ids,
};

use crate::room_rows::{
    MEMBERSHIP_COLUMNS, MembershipRow, NOT_LEAVING, ROOM_COLUMNS, RoomRow, decode_alias,
};
use crate::user_directory::{self, DirectoryUserRow, member_profile_sql};

/// An accepted membership event (`e`) that makes its subject joined or invited. jsonb refuses
/// the escape `\u0000`, which a remote member event may carry in a display name (tracker issue
/// 67); `�` takes its place.
const MEMBER_OR_INVITED: &str = "NOT e.rejected AND NOT e.soft_failed
    AND (replace(e.json, '\\u0000', '\\ufffd')::jsonb -> 'content' ->> 'membership') IN ('join', 'invite')";

/// The server of a user, written as in the index `room_memberships_server_idx`. The first `:` ends
/// the localpart; a server name can hold more of them.
const SERVER: &str = "(substr(user_id, strpos(user_id, ':') + 1) COLLATE \"C\")";

/// Note which event answers a client's transaction ID, and the ID to echo with that event.
pub(super) async fn record_txn(
    executor: impl sqlx::PgExecutor<'_>,
    user_id: &UserId,
    device_id: Option<&ruma::DeviceId>,
    txn_key: &str,
    event_id: &ruma::EventId,
    client_txn_id: Option<&str>,
) -> Result<()> {
    // The echo row keys the client's transaction ID by event: `event:<id> -> txn`.
    sqlx::query(
        "INSERT INTO event_txn_ids (user_id, device_id, txn_id, event_id, created_ts)
         SELECT $1, $2, k, v, $5 FROM UNNEST($3::text[], $4::text[]) AS kv(k, v)
         ON CONFLICT DO NOTHING",
    )
    .bind(user_id.as_str())
    .bind(device_id.map_or("", ruma::DeviceId::as_str))
    .bind(
        std::iter::once(txn_key.to_owned())
            .chain(client_txn_id.map(|_| format!("event:{event_id}")))
            .collect::<Vec<_>>(),
    )
    .bind(
        std::iter::once(event_id.to_string())
            .chain(client_txn_id.map(str::to_owned))
            .collect::<Vec<_>>(),
    )
    .bind(now_ts())
    .execute(executor)
    .await?;
    Ok(())
}

/// The IDs of the events that go when old history ($2 to $5) of a room ($1) is purged. Non-state
/// events only: state events are needed to authorise what remains.
const OLD_HISTORY: &str = "SELECT event_id FROM events WHERE room_id = $1 AND stream_ordering < $2
    AND origin_server_ts < $4 AND received_ts < $4
    AND ($3::text IS NULL OR substr(sender, strpos(sender,':')+1) <> $3)
    AND state_key IS NULL AND stream_ordering > $5
    AND event_id NOT IN (SELECT event_id FROM forward_extremities WHERE room_id = $1)";

impl PostgresStore {
    async fn purge_events(&self, room_id: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        let mut tx = self.begin().await?;
        let r = room_id.as_str();
        let (mut redactions, mut redacted) = (Vec::new(), Vec::new());
        {
            let mut rows = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
                "SELECT event_id, json FROM events
                  WHERE original_json IS NOT NULL AND event_id IN ({OLD_HISTORY})"
            )))
            .bind(r)
            .bind(old.before)
            .bind(old.preserve_server)
            .bind(old.older_than)
            .bind(old.after)
            .fetch(&mut *tx);
            while let Some((event, json)) = rows.try_next().await? {
                if let Some(redaction) = crate::redactions::redacted_by(&json) {
                    redactions.push(redaction);
                    redacted.push(event);
                }
            }
        }
        prune_queued_receipts(&mut tx, room_id, old).await?;
        for rows in [
            "event_edges WHERE event_id IN old",
            "event_auth WHERE event_id IN old",
            // The echo row of an event, and then the other. The transaction ID in the first is the
            // client's own, and could be the ID of any event.
            "event_txn_ids WHERE (user_id, device_id, txn_id) IN (SELECT user_id, device_id,
                'event:' || event_id FROM event_txn_ids WHERE event_id IN old)",
            "event_txn_ids WHERE txn_id NOT LIKE 'event:%' AND event_id IN old",
            "event_delay_ids WHERE event_id IN old",
            "federation_outbox WHERE event_id IN old",
            "event_relations WHERE event_id IN old",
            "event_search WHERE event_id IN old",
            // Found by their room: no index has their event.
            "missing_events WHERE room_id = $1 AND referenced_by IN old",
            "receipts WHERE room_id = $1 AND event_id IN old",
            "receipts WHERE room_id = $1 AND thread_id IN old",
            "thread_subscriptions WHERE room_id = $1 AND thread_root IN old",
            "waiting_redactions WHERE event_id IN old",
            "event_media WHERE event_id IN old",
            "events_awaiting_auth WHERE event_id IN old",
            "sticky_events WHERE event_id IN old",
            "soft_failed_sticky WHERE event_id IN old",
        ] {
            let rows = rows.replace("IN old", &format!("IN ({OLD_HISTORY})"));
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {rows}")))
                .bind(r)
                .bind(old.before)
                .bind(old.preserve_server)
                .bind(old.older_than)
                .bind(old.after)
                .execute(&mut *tx)
                .await?;
        }
        let deleted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM events WHERE event_id IN ({OLD_HISTORY})"
        )))
        .bind(r)
        .bind(old.before)
        .bind(old.preserve_server)
        .bind(old.older_than)
        .bind(old.after)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        // The redactions that are still here wait for their events again.
        sqlx::query(
            "INSERT INTO waiting_redactions (event_id, redacts, reach)
             SELECT e.event_id, gone.redacted, 'room'
               FROM unnest($2::text[], $3::text[]) AS gone(redaction, redacted)
               JOIN events e ON e.event_id = gone.redaction
              WHERE e.room_id = $1 AND NOT e.rejected
             ON CONFLICT (event_id) DO NOTHING",
        )
        .bind(r)
        .bind(redactions)
        .bind(redacted)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(deleted)
    }
}

async fn room_is_leaving(db: impl sqlx::PgExecutor<'_>, room_id: &RoomId) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM deleted_rooms WHERE room_id = $1)")
            .bind(room_id.as_str())
            .fetch_one(db)
            .await?,
    )
}

/// Takes the events that go out of the receipts that are queued for other servers. A receipt EDU can
/// have several rooms, users and events: what is left of it is queued under another ID, as the
/// answer to the one that may be on its way deletes that one.
async fn prune_queued_receipts(
    db: &mut PgConnection,
    room: &RoomId,
    old: &OldHistory<'_>,
) -> Result<()> {
    let mut after = 0;
    loop {
        let rows: Vec<(i64, Value)> = sqlx::query_as(
            "SELECT id, edu_json FROM federation_outbox
              WHERE id > $2 AND kind = 'edu' AND edu_json->>'edu_type' = 'm.receipt'
                AND edu_json->'content' ? $1
              ORDER BY id LIMIT 200",
        )
        .bind(room.as_str())
        .bind(after)
        .fetch_all(&mut *db)
        .await?;
        let Some((last, _)) = rows.last() else {
            return Ok(());
        };
        after = *last;
        for (id, mut edu) in rows {
            let Some(content) = edu.get_mut("content").and_then(Value::as_object_mut) else {
                continue;
            };
            let Some(receipts) = content.get_mut(room.as_str()) else {
                continue;
            };
            let gone: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "{OLD_HISTORY} AND event_id = ANY($6)"
            )))
            .bind(room.as_str())
            .bind(old.before)
            .bind(old.preserve_server)
            .bind(old.older_than)
            .bind(old.after)
            .bind(receipt_targets(receipts))
            .fetch_all(&mut *db)
            .await?;
            if gone.is_empty() {
                continue;
            }
            remove_receipts(receipts, &gone.into_iter().collect());
            if receipts.as_object().is_some_and(serde_json::Map::is_empty) {
                content.remove(room.as_str());
            }
            let empty = content.is_empty();
            sqlx::query(
                "WITH gone AS (
                     DELETE FROM federation_outbox WHERE id = $1 RETURNING destination, created_ts
                 )
                 INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
                 SELECT destination, 'edu', $2, created_ts FROM gone WHERE NOT $3",
            )
            .bind(id)
            .bind(edu)
            .bind(empty)
            .execute(&mut *db)
            .await?;
        }
    }
}

/// The joined members of the rooms `$1`, a local user with the name and picture of the profile.
const EVERYONE: &str = concat!(
    "SELECT m.room_id, m.user_id, m.stream_ordering, ",
    member_profile_sql!(),
    " FROM room_memberships m LEFT JOIN users u ON u.user_id = m.user_id
     WHERE m.room_id = ANY($1) AND m.membership = 'join'"
);

#[async_trait]
impl RoomStore for PostgresStore {
    async fn admin_room_counts(
        &self,
        room: &RoomId,
        server: &str,
    ) -> Result<crate::AdminRoomCounts> {
        crate::admin_room_list::pg_counts(&self.pool, room, server).await
    }

    async fn admin_rooms(
        &self,
        server: &str,
        query: &crate::AdminRoomQuery,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        crate::admin_room_list::postgres(&self.pool, server, query).await
    }

    async fn room_task(&self, id: &str) -> Result<Option<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE task_id=$1").bind(id).fetch_optional(&self.pool).await?)
    }

    async fn room_tasks_since(
        &self,
        room: &RoomId,
        action: &str,
        after: i64,
    ) -> Result<Vec<crate::AdminRoomTask>> {
        Ok(sqlx::query_as("SELECT task_id, room_id, action, status, updated_ms, outcome, failure FROM admin_room_tasks WHERE room_id=$1 AND action=$2 AND (updated_ms>=$3 OR status='active') ORDER BY updated_ms DESC,task_id")
            .bind(room.as_str()).bind(action).bind(after).fetch_all(&self.pool).await?)
    }

    async fn move_room_aliases(&self, old: &RoomId, new: &RoomId) -> Result<()> {
        sqlx::query("UPDATE room_aliases SET room_id=$1 WHERE room_id=$2")
            .bind(new.as_str())
            .bind(old.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn room_admission_closed(&self, room: &RoomId) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_room_blocks WHERE room_id=$1) OR EXISTS(SELECT 1 FROM admin_room_tasks WHERE active_room=$1 AND action='shutdown')")
            .bind(room.as_str()).fetch_one(&self.pool).await?)
    }

    async fn room_blocked_by(&self, room: &RoomId) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT operator_id FROM admin_room_blocks WHERE room_id=$1")
                .bind(room.as_str())
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    async fn set_room_block(&self, room: &RoomId, operator: Option<&ruma::UserId>) -> Result<()> {
        if let Some(operator) = operator {
            sqlx::query(
                "INSERT INTO admin_room_blocks(room_id, operator_id) VALUES($1, $2)
                         ON CONFLICT (room_id) DO NOTHING",
            )
            .bind(room.as_str())
            .bind(operator.as_str())
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query("DELETE FROM admin_room_blocks WHERE room_id=$1")
                .bind(room.as_str())
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn create_room(&self, room: RoomInfo) -> Result<bool> {
        let mut tx = self.begin().await?;
        let done = sqlx::query(
            "INSERT INTO rooms (room_id, room_version, creator, is_public, created_ts) VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (room_id) DO NOTHING",
        )
        .bind(room.room_id.as_str())
        .bind(room.room_version.as_str())
        .bind(room.creator.as_ref().map(|u| u.as_str()))
        .bind(room.is_public)
        .bind(room.created_ts)
        .execute(&mut *tx)
        .await?;
        let new = done.rows_affected() == 1;
        // Looked at after the insert, which waits for a deletion of the room.
        if new && room_is_leaving(&mut *tx, &room.room_id).await? {
            return Err(Error::RoomIsLeaving);
        }
        tx.commit().await?;
        Ok(new)
    }

    async fn get_room(&self, room_id: &RoomId) -> Result<Option<RoomInfo>> {
        let row: Option<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROOM_COLUMNS} FROM rooms WHERE room_id = $1"
        )))
        .bind(room_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(RoomInfo::try_from).transpose()
    }

    async fn room_exists(&self, room_id: &RoomId) -> Result<bool> {
        Ok(sqlx::query("SELECT 1 FROM rooms WHERE room_id = $1")
            .bind(room_id.as_str())
            .fetch_optional(&self.pool)
            .await?
            .is_some())
    }

    async fn set_room_public(&self, room_id: &RoomId, public: bool) -> Result<()> {
        sqlx::query("UPDATE rooms SET is_public = $2 WHERE room_id = $1")
            .bind(room_id.as_str())
            .bind(public)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()> {
        sqlx::query("UPDATE rooms SET room_version = $2 WHERE room_id = $1")
            .bind(room_id.as_str())
            .bind(version.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn public_room_count(&self) -> Result<i64> {
        let count = sqlx::query_scalar("SELECT count(*) FROM rooms WHERE is_public")
            .fetch_one(&self.pool)
            .await?;
        Ok(count)
    }

    async fn list_public_rooms(&self, limit: i64, offset: i64) -> Result<Vec<RoomInfo>> {
        let rows: Vec<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROOM_COLUMNS} FROM rooms WHERE is_public ORDER BY created_ts, room_id LIMIT $1 OFFSET $2"
        )))
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(RoomInfo::try_from).collect()
    }

    async fn public_rooms_text(
        &self,
        rooms: Option<&[OwnedRoomId]>,
    ) -> Result<Vec<PublicRoomText>> {
        // The event JSON is parsed here rather than with a jsonb cast, which a NUL character
        // in any of these events would turn into an error for the whole search. Two
        // statements, not one with "$1 IS NULL OR": once PostgreSQL plans that one
        // generically, a refresh of a few rooms scans every room.
        const SELECT: &str = "SELECT r.room_id, c.event_type, e.json
               FROM rooms r
               LEFT JOIN current_state_events c
                 ON c.room_id = r.room_id AND c.state_key = ''
                AND c.event_type IN ('m.room.name', 'm.room.topic', 'm.room.canonical_alias',
                                     'm.room.create')
               LEFT JOIN events e ON e.event_id = c.event_id
              WHERE ";
        const ORDER: &str = " ORDER BY r.created_ts, r.room_id";
        let rows = match rooms {
            None => {
                sqlx::query(sqlx::AssertSqlSafe(format!("{SELECT}r.is_public{ORDER}")))
                    .fetch_all(&self.pool)
                    .await?
            }
            Some(rooms) => {
                let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "{SELECT}r.room_id = ANY($1){ORDER}"
                )))
                .bind(ids)
                .fetch_all(&self.pool)
                .await?
            }
        };
        let mut out: Vec<PublicRoomText> = Vec::new();
        for row in rows {
            let room_id: String = row.get(0);
            if out.last().is_none_or(|t| t.room_id.as_str() != room_id) {
                out.push(PublicRoomText {
                    room_id: OwnedRoomId::try_from(room_id)
                        .map_err(|e| Error::Corrupt(format!("room id: {e}")))?,
                    name: None,
                    topic: None,
                    alias: None,
                    room_type: None,
                });
            }
            let (Some(event_type), Some(json)) = (
                row.get::<Option<String>, _>(1),
                row.get::<Option<String>, _>(2),
            ) else {
                continue;
            };
            let Some(last) = out.last_mut() else {
                continue;
            };
            let (field, key) = match event_type.as_str() {
                "m.room.name" => (&mut last.name, "name"),
                "m.room.topic" => (&mut last.topic, "topic"),
                "m.room.canonical_alias" => (&mut last.alias, "alias"),
                _ => (&mut last.room_type, "type"),
            };
            *field = serde_json::from_str::<serde_json::Value>(&json)
                .ok()
                .and_then(|v| v.get("content")?.get(key)?.as_str().map(str::to_owned));
        }
        Ok(out)
    }

    async fn directory_rooms(&self, rooms: &[OwnedRoomId]) -> Result<Vec<DirectoryRoom>> {
        let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
        let state: Vec<directory_rooms::ShownRow> = sqlx::query_as(
            "SELECT c.room_id, c.event_type, e.json
               FROM current_state_events c JOIN events e ON e.event_id = c.event_id
              WHERE c.room_id = ANY($1) AND c.event_type = ANY($2) AND c.state_key = ''",
        )
        .bind(&ids)
        .bind(&directory_rooms::SHOWN[..])
        .fetch_all(&self.pool)
        .await?;
        let joined: Vec<(String, i64)> = sqlx::query_as(
            "SELECT room_id, count(*) FROM room_memberships
              WHERE room_id = ANY($1) AND membership = 'join' GROUP BY room_id",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await?;
        Ok(directory_rooms::entries(rooms, &state, &joined))
    }

    async fn room_kinds(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, RoomKind>> {
        let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
        let rows: Vec<directory_rooms::KindRow> = sqlx::query_as(
            "SELECT c.room_id, c.event_type = 'm.room.encryption', e.json
               FROM current_state_events c
               LEFT JOIN events e ON e.event_id = c.event_id AND c.event_type = 'm.room.create'
              WHERE c.room_id = ANY($1) AND c.state_key = ''
                AND c.event_type IN ('m.room.create', 'm.room.encryption')",
        )
        .bind(ids)
        .fetch_all(&self.pool)
        .await?;
        directory_rooms::kinds(rows)
    }

    async fn rooms_with_events(&self, since: i64, upto: i64) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT room_id FROM events
              WHERE stream_ordering > $1 AND stream_ordering <= $2",
        )
        .bind(since)
        .bind(upto)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| OwnedRoomId::try_from(r.get::<String, _>(0)).ok())
            .collect())
    }

    async fn open_rooms(&self, rooms: Option<&[OwnedRoomId]>) -> Result<Vec<OwnedRoomId>> {
        // Two statements, for the reason given in `public_rooms_text`.
        const SELECT: &str = "SELECT r.room_id, c.event_type, e.json
             FROM rooms r
             JOIN current_state_events c ON c.room_id = r.room_id AND c.state_key = ''
              AND c.event_type IN ('m.room.join_rules', 'm.room.history_visibility')
             JOIN events e ON e.event_id = c.event_id
             WHERE EXISTS (SELECT 1 FROM room_memberships m JOIN users u ON u.user_id = m.user_id
                           WHERE m.room_id = r.room_id AND m.membership = 'join')";
        let rows = match rooms {
            None => sqlx::query_as(SELECT).fetch(&self.pool),
            Some(rooms) => {
                let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "{SELECT} AND r.room_id = ANY($1)"
                )))
                .bind(ids)
                .fetch(&self.pool)
            }
        };
        user_directory::open_rooms(rows).await
    }

    async fn directory_users(
        &self,
        rooms: &[OwnedRoomId],
        term: &str,
    ) -> Result<Vec<DirectoryUser>> {
        let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
        // The "C" collation folds ASCII letters and nothing else, whatever the database's own.
        let rows: Vec<DirectoryUserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM ({EVERYONE}) members
             WHERE $2::text IS NULL
                OR strpos(lower(user_id COLLATE \"C\"), $2) > 0
                OR strpos(lower(display_name COLLATE \"C\"), $2) > 0
             ORDER BY stream_ordering DESC, user_id",
        )))
        .bind(ids)
        .bind(user_directory::ascii_term(term))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(DirectoryUser::try_from).collect()
    }

    fn everyone_in<'a>(&'a self, rooms: &'a [OwnedRoomId]) -> BoxStream<'a, Result<DirectoryUser>> {
        let ids: Vec<&str> = rooms.iter().map(|id| id.as_str()).collect();
        user_directory::everyone(sqlx::query_as(EVERYONE).bind(ids).fetch(&self.pool))
    }

    async fn directory_members(
        &self,
        members: &[(OwnedRoomId, OwnedUserId)],
    ) -> Result<Vec<DirectoryUser>> {
        let (rooms, users): (Vec<&str>, Vec<&str>) = members
            .iter()
            .map(|(r, u)| (r.as_str(), u.as_str()))
            .unzip();
        let rows: Vec<DirectoryUserRow> = sqlx::query_as(concat!(
            "SELECT m.room_id, m.user_id, ",
            member_profile_sql!(),
            " FROM UNNEST($1::text[], $2::text[]) AS w(room_id, user_id)
             JOIN room_memberships m ON m.room_id = w.room_id AND m.user_id = w.user_id
              AND m.membership = 'join'
             LEFT JOIN users u ON u.user_id = m.user_id"
        ))
        .bind(rooms)
        .bind(users)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(DirectoryUser::try_from).collect()
    }

    async fn member_changes(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        let rows = sqlx::query_as(
            "SELECT DISTINCT room_id, state_key FROM events
              WHERE stream_ordering > $1 AND stream_ordering <= $2
                AND event_type = 'm.room.member' AND state_key IS NOT NULL",
        )
        .bind(since)
        .bind(upto)
        .fetch_all(&self.pool)
        .await?;
        Ok(user_directory::members(rows))
    }

    async fn list_rooms(
        &self,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        let pattern = search.map(|n| format!("%{n}%"));
        let where_clause = "WHERE $1::text IS NULL OR room_id ILIKE $1
              OR EXISTS (SELECT 1 FROM room_aliases a WHERE a.room_id = rooms.room_id AND a.alias ILIKE $1)
              OR EXISTS (SELECT 1 FROM current_state_events c JOIN events e ON e.event_id = c.event_id
                         WHERE c.room_id = rooms.room_id AND c.event_type = 'm.room.name'
                           AND e.json ILIKE $1)";
        let rows: Vec<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROOM_COLUMNS} FROM rooms {where_clause} ORDER BY created_ts DESC LIMIT $2 OFFSET $3"
        )))
        .bind(&pattern)
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await?;
        let total = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM rooms {where_clause}"
        )))
        .bind(&pattern)
        .fetch_one(&self.pool)
        .await?
        .get::<i64, _>(0);
        Ok((
            rows.into_iter()
                .map(RoomInfo::try_from)
                .collect::<Result<Vec<_>>>()?,
            total,
        ))
    }

    async fn rooms_with_state_type(&self, event_type: &str) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT room_id FROM current_state_events
              WHERE event_type = $1 AND state_key = '' AND {NOT_LEAVING}"
        )))
        .bind(event_type)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| OwnedRoomId::try_from(r.get::<String, _>(0)).ok())
            .collect())
    }

    async fn remove_room(&self, room_id: &RoomId) -> Result<()> {
        let noted = self.state_changes.write_all(room_id);
        let mut tx = self.begin().await?;
        let r = room_id.as_str();
        // Events that are being written are waited for, and later ones find no room (`hold_rooms`).
        sqlx::query("SELECT FROM rooms WHERE room_id = $1 FOR UPDATE")
            .bind(r)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE federation_outbox o
                SET kind = 'edu', event_id = NULL, edu_json = jsonb_build_object(
                    'edu_type', $2::text, 'content', jsonb_build_object(
                        'pdu', e.json, 'room_id', e.room_id,
                        'user_id', CASE WHEN e.event_type = 'm.room.member' THEN e.state_key END))
               FROM events e WHERE e.event_id = o.event_id AND e.room_id = $1",
        )
        .bind(r)
        .bind(crate::KEPT_PDU)
        .execute(&mut *tx)
        .await?;
        sqlx::query(crate::gone_rooms::DROP_OLD)
            .bind(r)
            .execute(&mut *tx)
            .await?;
        sqlx::query(crate::gone_rooms::KEEP)
            .bind(r)
            .bind(now_ts())
            .execute(&mut *tx)
            .await?;
        for sql in [
            "INSERT INTO deleted_rooms (room_id) VALUES ($1) ON CONFLICT DO NOTHING",
            // What a user of this server is told goes by their own rows. Those of all other members
            // are for `remove_room_part`: nobody asks for the members of a room that is not here.
            "DELETE FROM room_memberships WHERE room_id = $1 AND user_id IN (
                 SELECT m.user_id FROM room_memberships m JOIN users u ON u.user_id = m.user_id
                  WHERE m.room_id = $1)",
            "DELETE FROM receipts WHERE room_id = $1",
            "DELETE FROM missing_events WHERE room_id = $1",
            "DELETE FROM events_awaiting_auth WHERE room_id = $1",
            "DELETE FROM held_bans WHERE room_id = $1",
            "DELETE FROM sticky_events WHERE room_id = $1",
            "DELETE FROM soft_failed_sticky WHERE room_id = $1",
            "DELETE FROM forward_extremities WHERE room_id = $1",
            "DELETE FROM invite_state WHERE room_id = $1",
            "DELETE FROM thread_subscriptions WHERE room_id = $1",
            "DELETE FROM account_data WHERE room_id = $1",
            "DELETE FROM room_aliases WHERE room_id = $1",
            "DELETE FROM rooms WHERE room_id = $1",
            "DELETE FROM federation_outbox WHERE edu_json->>'edu_type' = 'm.typing'
                AND edu_json #>> '{content,room_id}' = $1",
            // A receipt EDU can have those of other rooms. They are queued under another ID, as the
            // answer to the one that may be on its way deletes that one.
            "WITH gone AS (
                 DELETE FROM federation_outbox
                  WHERE edu_json->>'edu_type' = 'm.receipt' AND edu_json->'content' ? $1
                 RETURNING id, destination, edu_json #- ARRAY['content', $1] AS edu_json, created_ts
             )
             INSERT INTO federation_outbox (destination, kind, edu_json, created_ts)
             SELECT destination, 'edu', edu_json, created_ts FROM gone
              WHERE edu_json->'content' <> '{}' ORDER BY id",
        ] {
            sqlx::query(sql).bind(r).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        noted.done(0);
        Ok(())
    }

    async fn remove_room_part(
        &self,
        room_id: &RoomId,
        at: RoomRemains,
        events: i64,
    ) -> Result<Option<RoomRemains>> {
        let mut tx = self.begin().await?;
        let r = room_id.as_str();
        // Somebody else may have taken the last of it away, and then the room can be here again.
        let marked = sqlx::query("SELECT FROM deleted_rooms WHERE room_id = $1 FOR UPDATE")
            .bind(r)
            .fetch_optional(&mut *tx)
            .await?;
        if marked.is_none() {
            return Ok(None);
        }
        let next = match at {
            RoomRemains::Members => {
                let mut more = false;
                for sql in [
                    "DELETE FROM room_memberships WHERE room_id = $1 AND user_id IN (
                         SELECT user_id FROM room_memberships WHERE room_id = $1 LIMIT $2)",
                    "DELETE FROM current_state_events
                      WHERE room_id = $1 AND (event_type, state_key) IN (
                         SELECT event_type, state_key FROM current_state_events
                          WHERE room_id = $1 LIMIT $2)",
                ] {
                    let gone = sqlx::query(sql)
                        .bind(r)
                        .bind(events)
                        .execute(&mut *tx)
                        .await?;
                    more |= i64::try_from(gone.rows_affected()).unwrap_or(i64::MAX) >= events;
                }
                Some(if more { at } else { RoomRemains::State(0) })
            }
            RoomRemains::State(_) => {
                let groups: Vec<i64> =
                    sqlx::query_scalar("SELECT id FROM state_groups WHERE room_id = $1 LIMIT $2")
                        .bind(r)
                        .bind(events)
                        .fetch_all(&mut *tx)
                        .await?;
                // One group can hold the state of a room with very many members.
                let most = events.saturating_mul(10);
                let gone = sqlx::query(
                    "DELETE FROM state_groups_state WHERE (state_group, event_type, state_key) IN (
                         SELECT state_group, event_type, state_key FROM state_groups_state
                          WHERE state_group = ANY($1) LIMIT $2)",
                )
                .bind(&groups)
                .bind(most)
                .execute(&mut *tx)
                .await?;
                if i64::try_from(gone.rows_affected()).unwrap_or(i64::MAX) < most {
                    for sql in [
                        "UPDATE state_groups SET prev_group = NULL
                          WHERE prev_group = ANY($1) AND NOT id = ANY($1)",
                        "DELETE FROM state_groups WHERE id = ANY($1)",
                    ] {
                        sqlx::query(sql).bind(&groups).execute(&mut *tx).await?;
                    }
                }
                Some(if groups.is_empty() {
                    RoomRemains::Events(StreamOrdering::MIN)
                } else {
                    at
                })
            }
            RoomRemains::Events(after) => {
                let part: Vec<(String, i64)> = sqlx::query_as(
                    "SELECT event_id, stream_ordering FROM events
                      WHERE room_id = $1 AND stream_ordering > $2
                      ORDER BY stream_ordering LIMIT $3",
                )
                .bind(r)
                .bind(after)
                .bind(events)
                .fetch_all(&mut *tx)
                .await?;
                let last = part.last().map(|(_, position)| *position);
                let ids: Vec<String> = part.into_iter().map(|(id, _)| id).collect();
                for sql in [
                    "DELETE FROM event_edges WHERE event_id = ANY($1)",
                    "DELETE FROM event_auth WHERE event_id = ANY($1)",
                    // The echo row of an event, and then the other: see `purge_events`.
                    "DELETE FROM event_txn_ids WHERE (user_id, device_id, txn_id) IN (
                        SELECT user_id, device_id, 'event:' || event_id FROM event_txn_ids
                         WHERE event_id = ANY($1))",
                    "DELETE FROM event_txn_ids
                      WHERE txn_id NOT LIKE 'event:%' AND event_id = ANY($1)",
                    "DELETE FROM event_delay_ids WHERE event_id = ANY($1)",
                    "DELETE FROM waiting_redactions WHERE event_id = ANY($1)",
                    "DELETE FROM event_media WHERE event_id = ANY($1)",
                    "DELETE FROM event_relations WHERE event_id = ANY($1)",
                    "DELETE FROM event_search WHERE event_id = ANY($1)",
                    "DELETE FROM events WHERE event_id = ANY($1)",
                ] {
                    sqlx::query(sql).bind(&ids).execute(&mut *tx).await?;
                }
                last.map(RoomRemains::Events)
            }
            RoomRemains::Groups => None,
        };
        if next.is_none() {
            for sql in [
                // Last: an event of the room can have been on its way to another server until now.
                "DELETE FROM federation_delivered_rooms WHERE room_id = $1",
                "DELETE FROM deleted_rooms WHERE room_id = $1",
            ] {
                sqlx::query(sql).bind(r).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        Ok(next)
    }

    async fn room_is_leaving(&self, room_id: &RoomId) -> Result<bool> {
        room_is_leaving(&self.pool, room_id).await
    }

    async fn rooms_left_over(&self) -> Result<Vec<OwnedRoomId>> {
        // From one room to the next in the index, and not over all events.
        let rows = sqlx::query(
            "WITH RECURSIVE known AS (
                 (SELECT room_id FROM events ORDER BY room_id LIMIT 1)
                 UNION ALL
                 SELECT (SELECT e.room_id FROM events e WHERE e.room_id > known.room_id
                          ORDER BY e.room_id LIMIT 1)
                   FROM known WHERE known.room_id IS NOT NULL
             )
             SELECT k.room_id FROM known k WHERE k.room_id IS NOT NULL
                AND NOT EXISTS (SELECT FROM rooms r WHERE r.room_id = k.room_id)
                AND NOT EXISTS (SELECT FROM current_state_events c WHERE c.room_id = k.room_id)
                AND NOT EXISTS (SELECT FROM room_memberships m WHERE m.room_id = k.room_id)
                AND NOT EXISTS (SELECT FROM forward_extremities f WHERE f.room_id = k.room_id)
             UNION SELECT room_id FROM deleted_rooms",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| OwnedRoomId::try_from(r.get::<String, _>(0)).ok())
            .collect())
    }

    async fn old_history_end(
        &self,
        room_id: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT max(stream_ordering) FROM (
                 SELECT stream_ordering FROM events WHERE event_id IN ({OLD_HISTORY})
                  ORDER BY stream_ordering LIMIT $6) AS part"
        )))
        .bind(room_id.as_str())
        .bind(old.before)
        .bind(old.preserve_server)
        .bind(old.older_than)
        .bind(old.after)
        .bind(events)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn purge_history(&self, room_id: &RoomId, old: &OldHistory<'_>) -> Result<u64> {
        self.purge_events(room_id, old).await
    }

    async fn create_alias(&self, alias: RoomAlias) -> Result<()> {
        let res = sqlx::query(
            "INSERT INTO room_aliases (alias, room_id, creator, created_ts) VALUES ($1, $2, $3, $4)",
        )
        .bind(alias.alias.as_str())
        .bind(alias.room_id.as_str())
        .bind(alias.creator.as_ref().map(|u| u.as_str()))
        .bind(now_ts())
        .execute(&self.pool)
        .await;
        match res {
            Ok(_) => Ok(()),
            Err(e) => {
                let err = Error::from(e);
                Err(if err.is_unique_violation() {
                    Error::AlreadyExists("alias")
                } else {
                    err
                })
            }
        }
    }

    async fn get_alias(&self, alias: &RoomAliasId) -> Result<Option<RoomAlias>> {
        let row = sqlx::query("SELECT alias, room_id, creator FROM room_aliases WHERE alias = $1")
            .bind(alias.as_str())
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(alias_from_row).transpose()
    }

    async fn delete_alias(&self, alias: &RoomAliasId) -> Result<()> {
        sqlx::query("DELETE FROM room_aliases WHERE alias = $1")
            .bind(alias.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn aliases_for_room(&self, room_id: &RoomId) -> Result<Vec<RoomAlias>> {
        let rows = sqlx::query("SELECT alias, room_id, creator FROM room_aliases WHERE room_id = $1 ORDER BY created_ts")
            .bind(room_id.as_str())
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(alias_from_row).collect()
    }

    async fn rooms_for_user(&self, user_id: &UserId, membership: &str) -> Result<Vec<OwnedRoomId>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT room_id FROM room_memberships
              WHERE user_id = $1 AND membership = $2 AND {NOT_LEAVING}"
        )))
        .bind(user_id.as_str())
        .bind(membership)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(
            rows.into_iter().map(|r| r.get::<String, _>(0)).collect(),
        ))
    }

    async fn get_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Membership>> {
        let row: Option<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = $1 AND user_id = $2 AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_optional(&self.pool)
        .await?;
        row.map(Membership::try_from).transpose()
    }

    async fn members(&self, room_id: &RoomId, membership: Option<&str>) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = $1 AND ($2::text IS NULL OR membership = $2) AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id"
        )))
        .bind(room_id.as_str())
        .bind(membership)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn servers_in_room(&self, room_id: &RoomId) -> Result<Vec<OwnedServerName>> {
        // From one server's first entry in the index to the next one's: a room can have a hundred
        // members of every server in it.
        let servers = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "WITH RECURSIVE hop(server) AS (
                 SELECT (SELECT {SERVER} FROM room_memberships
                          WHERE room_id = $1 AND membership = 'join' ORDER BY 1 LIMIT 1)
                  WHERE NOT EXISTS (SELECT FROM deleted_rooms WHERE room_id = $1)
                 UNION ALL
                 SELECT (SELECT {SERVER} FROM room_memberships
                          WHERE room_id = $1 AND membership = 'join' AND {SERVER} > hop.server
                          ORDER BY 1 LIMIT 1)
                   FROM hop WHERE hop.server IS NOT NULL
             )
             SELECT server FROM hop WHERE server IS NOT NULL"
        )))
        .bind(room_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(crate::parse_ids(servers))
    }

    async fn largest_servers_in_room(
        &self,
        room_id: &RoomId,
        except: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedServerName>> {
        let servers = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT server FROM (SELECT {SERVER} AS server FROM room_memberships
                                  WHERE room_id = $1 AND membership = 'join' AND {NOT_LEAVING}) joined
              WHERE server <> $2 GROUP BY server ORDER BY count(*) DESC, server LIMIT $3"
        )))
        .bind(room_id.as_str())
        .bind(except.as_str())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(crate::parse_ids(servers))
    }

    async fn server_in_room(&self, room_id: &RoomId, server: &ServerName) -> Result<bool> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM room_memberships
                             WHERE room_id = $1 AND membership = 'join' AND {SERVER} = $2
                               AND {NOT_LEAVING})"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .fetch_one(&self.pool)
        .await?)
    }

    async fn members_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = $1 AND membership = 'join' AND {SERVER} = $2 AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id LIMIT $3"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE room_id = $1 AND {SERVER} = $2 AND {NOT_LEAVING}
              ORDER BY stream_ordering, user_id"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_for_user(&self, user_id: &UserId) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE user_id = $1 AND {NOT_LEAVING} ORDER BY stream_ordering"
        )))
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn joined_memberships_of(&self, users: &[OwnedUserId]) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships WHERE user_id = ANY($1) AND membership = 'join'"
        )))
        .bind(super::strings(users))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn sharing_rooms_with_on(
        &self,
        users: &[OwnedUserId],
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedUserId>> {
        let sharing = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT user_id FROM room_memberships
              WHERE room_id IN (SELECT room_id FROM room_memberships
                                 WHERE user_id = ANY($1) AND membership = 'join')
                AND membership = 'join' AND {SERVER} = $2 LIMIT $3"
        )))
        .bind(super::strings(users))
        .bind(server.as_str())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(sharing))
    }

    async fn joined_to_any(
        &self,
        users: &[OwnedUserId],
        rooms: &[OwnedRoomId],
    ) -> Result<Vec<OwnedUserId>> {
        let joined = sqlx::query_scalar(
            "SELECT DISTINCT user_id FROM room_memberships
              WHERE user_id = ANY($1) AND membership = 'join' AND room_id = ANY($2)",
        )
        .bind(super::strings(users))
        .bind(super::strings(rooms))
        .fetch_all(&self.pool)
        .await?;
        Ok(parse_ids(joined))
    }

    async fn joined_guests(&self, room: Option<&RoomId>) -> Result<Vec<Membership>> {
        let mut sql = format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE membership = 'join' AND user_id IN (SELECT user_id FROM users WHERE is_guest)"
        );
        // Two statements, for the reason given in `public_rooms_text`.
        if room.is_some() {
            sql.push_str(" AND room_id = $1");
        }
        let mut query = sqlx::query_as::<_, MembershipRow>(sqlx::AssertSqlSafe(sql));
        if let Some(room) = room {
            query = query.bind(room.as_str());
        }
        let rows = query.fetch_all(&self.pool).await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn first_member_positions(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        if room_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT e.room_id, MIN(e.stream_ordering) FROM events e
             WHERE e.room_id = ANY($1) AND e.event_type = 'm.room.member' AND e.state_key = $2
               AND {MEMBER_OR_INVITED}
             GROUP BY e.room_id"
        )))
        .bind(super::strings(room_ids))
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for r in rows {
            let room = OwnedRoomId::try_from(r.get::<String, _>(0))
                .map_err(|e| Error::Corrupt(format!("events.room_id: {e}")))?;
            out.insert(room, r.get::<i64, _>(1));
        }
        Ok(out)
    }

    async fn rooms_once_joined(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashSet<OwnedRoomId>> {
        let rooms: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT e.room_id FROM events e
             WHERE e.room_id = ANY($1) AND e.event_type = 'm.room.member' AND e.state_key = $2
               AND NOT e.rejected AND NOT e.soft_failed
               AND replace(e.json, '\\u0000', '\\ufffd')::jsonb -> 'content' ->> 'membership' = 'join'",
        )
        .bind(super::strings(room_ids))
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        let room = |id: String| {
            OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(format!("events.room_id: {e}")))
        };
        rooms.into_iter().map(room).collect()
    }

    async fn first_server_member_position(
        &self,
        room_id: &RoomId,
        server: &ruma::ServerName,
    ) -> Result<Option<StreamOrdering>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT MIN(e.stream_ordering) FROM events e
             WHERE e.room_id = $1 AND e.event_type = 'm.room.member'
               AND right(e.state_key, length($2) + 1) = ':' || $2
               AND {MEMBER_OR_INVITED}"
        )))
        .bind(room_id.as_str())
        .bind(server.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<Option<i64>, _>(0))
    }

    async fn memberships_changed_since(
        &self,
        user_id: &UserId,
        since: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
              WHERE user_id = $1 AND stream_ordering > $2 AND {NOT_LEAVING} ORDER BY stream_ordering"
        )))
        .bind(user_id.as_str())
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn memberships_changed_in_rooms(
        &self,
        room_ids: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships WHERE room_id = ANY($1) AND stream_ordering > $2 ORDER BY stream_ordering"
        )))
        .bind(super::strings(room_ids))
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }

    async fn set_forgotten(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        forgotten: bool,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE room_memberships SET forgotten = $3
             WHERE room_id = $1 AND user_id = $2 AND membership IN ('leave', 'ban')",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .bind(forgotten)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&ruma::DeviceId>,
        txn_id: &str,
    ) -> Result<Option<OwnedEventId>> {
        let row = sqlx::query("SELECT event_id FROM event_txn_ids WHERE user_id = $1 AND device_id = $2 AND txn_id = $3")
            .bind(user_id.as_str())
            .bind(device_id.map_or("", ruma::DeviceId::as_str))
            .bind(txn_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|r| {
            OwnedEventId::try_from(r.get::<String, _>(0)).map_err(|e| Error::Corrupt(e.to_string()))
        })
        .transpose()
    }

    async fn set_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&ruma::DeviceId>,
        txn_key: &str,
        event_id: &ruma::EventId,
        client_txn_id: Option<&str>,
    ) -> Result<()> {
        record_txn(
            &self.pool,
            user_id,
            device_id,
            txn_key,
            event_id,
            client_txn_id,
        )
        .await
    }

    async fn get_event_txn_id(
        &self,
        event_id: &ruma::EventId,
        user_id: &UserId,
        device_id: Option<&ruma::DeviceId>,
    ) -> Result<Option<String>> {
        let row = sqlx::query("SELECT event_id FROM event_txn_ids WHERE user_id = $1 AND device_id = $2 AND txn_id = $3")
            .bind(user_id.as_str())
            .bind(device_id.map_or("", ruma::DeviceId::as_str))
            .bind(format!("event:{event_id}"))
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get::<String, _>(0)))
    }

    async fn get_event_txn_ids(
        &self,
        event_ids: &[OwnedEventId],
        user_id: &UserId,
        device_id: Option<&ruma::DeviceId>,
    ) -> Result<std::collections::HashMap<OwnedEventId, String>> {
        if event_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let keys: Vec<String> = event_ids.iter().map(|e| format!("event:{e}")).collect();
        let rows = sqlx::query(
            "SELECT txn_id, event_id FROM event_txn_ids WHERE user_id = $1 AND device_id = $2 AND txn_id = ANY($3)",
        )
        .bind(user_id.as_str())
        .bind(device_id.map_or("", ruma::DeviceId::as_str))
        .bind(&keys)
        .fetch_all(&self.pool)
        .await?;
        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for r in rows {
            let key: String = r.get(0);
            if let Some(id) = key.strip_prefix("event:")
                && let Ok(id) = OwnedEventId::try_from(id)
            {
                out.insert(id, r.get::<String, _>(1));
            }
        }
        Ok(out)
    }

    async fn prune_txn_ids(&self, before: Ts) -> Result<u64> {
        // Some 1000 rows. No index has their time: it would cost something at every message that is
        // sent. In the order in which they lie on the disk the table is soon read.
        const PAGES: i64 = 20;
        let pages: i64 = sqlx::query_scalar(
            "SELECT pg_relation_size('event_txn_ids') / current_setting('block_size')::int8",
        )
        .fetch_one(&self.pool)
        .await?;
        let (mut page, mut gone) = (0, 0);
        while page < pages {
            let started = Instant::now();
            // A purge may be at the same rows, in another order: those are left to it.
            gone += sqlx::query(
                "DELETE FROM event_txn_ids WHERE ctid = ANY(ARRAY(
                     SELECT ctid FROM event_txn_ids
                      WHERE ctid >= $1::text::tid AND ctid < $2::text::tid AND created_ts < $3
                        FOR UPDATE SKIP LOCKED))",
            )
            .bind(format!("({page},0)"))
            .bind(format!("({},0)", page + PAGES))
            .bind(before)
            .execute(&self.pool)
            .await?
            .rows_affected();
            page += PAGES;
            rest(started).await;
        }
        Ok(gone)
    }

    async fn set_receipt(&self, receipt: crate::Receipt) -> Result<Option<i64>> {
        self.write_to_stream(Stream::Receipts, move |conn| {
            Box::pin(async move {
                Ok(sqlx::query_scalar(
                    "INSERT INTO receipts (room_id, user_id, receipt_type, thread_id, event_id, data, stream_id)
                     VALUES ($1, $2, $3, $4, $5, $6, nextval('receipts_seq'))
                     ON CONFLICT (room_id, user_id, receipt_type, thread_id) DO UPDATE SET event_id = EXCLUDED.event_id,
                        data = EXCLUDED.data, stream_id = EXCLUDED.stream_id
                     WHERE receipts.event_id <> EXCLUDED.event_id AND NOT EXISTS (
                        SELECT 1 FROM events here JOIN events later ON later.stream_ordering > here.stream_ordering
                         WHERE here.event_id = EXCLUDED.event_id AND here.room_id = EXCLUDED.room_id AND NOT here.outlier
                           AND later.event_id = receipts.event_id AND later.room_id = receipts.room_id AND NOT later.outlier)
                     RETURNING stream_id",
                )
                .bind(receipt.room_id.as_str())
                .bind(receipt.user_id.as_str())
                .bind(&receipt.receipt_type)
                .bind(receipt.thread_id.as_deref().unwrap_or(""))
                .bind(receipt.event_id.as_str())
                .bind(&receipt.data)
                .fetch_optional(conn)
                .await?)
            })
        })
        .await
    }

    async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<crate::Receipt>> {
        let rows = sqlx::query(
            "SELECT room_id, user_id, receipt_type, thread_id, event_id, data, stream_id FROM receipts
             WHERE stream_id > $1 ORDER BY stream_id LIMIT $2",
        )
        .bind(since)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    async fn rooms_with_receipts_since(
        &self,
        room_ids: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        if room_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = room_ids.iter().map(ToString::to_string).collect();
        let rows = sqlx::query(
            "SELECT DISTINCT room_id FROM receipts WHERE room_id = ANY($1) AND stream_id > $2",
        )
        .bind(&ids)
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| OwnedRoomId::try_from(r.get::<String, _>(0)).ok())
            .collect())
    }

    async fn user_receipts(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Vec<crate::Receipt>> {
        let rows = sqlx::query(
            "SELECT room_id, user_id, receipt_type, thread_id, event_id, data, stream_id FROM receipts
             WHERE room_id = $1 AND user_id = $2",
        )
        .bind(room_id.as_str())
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    async fn user_read_positions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, crate::StreamOrdering)>> {
        let rows = sqlx::query(
            "SELECT r.room_id, NULLIF(r.thread_id, ''), e.stream_ordering FROM receipts r
             JOIN events e ON e.event_id = r.event_id AND e.room_id = r.room_id
             WHERE r.user_id = $1 AND r.receipt_type IN ('m.read', 'm.read.private')",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let room: String = r.get(0);
                Ok((
                    OwnedRoomId::try_from(room)
                        .map_err(|e| crate::Error::Corrupt(format!("receipt room ID: {e}")))?,
                    r.get(1),
                    r.get(2),
                ))
            })
            .collect()
    }

    async fn receipts_for_room(&self, room_id: &RoomId, since: i64) -> Result<Vec<crate::Receipt>> {
        let rows = sqlx::query(
            "SELECT room_id, user_id, receipt_type, thread_id, event_id, data, stream_id FROM receipts
             WHERE room_id = $1 AND stream_id > $2 ORDER BY stream_id",
        )
        .bind(room_id.as_str())
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(receipt_from_row).collect()
    }

    async fn max_receipt_stream_id(&self) -> Result<i64> {
        let row = sqlx::query("SELECT COALESCE(MAX(stream_id), 0) FROM receipts")
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn users_sharing_rooms_with(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT m2.user_id FROM room_memberships m1
             JOIN room_memberships m2 ON m2.room_id = m1.room_id AND m2.membership = 'join'
             WHERE m1.user_id = $1 AND m1.membership = 'join'",
        )
        .bind(user_id.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|r| {
                OwnedUserId::try_from(r.get::<String, _>(0))
                    .map_err(|e| Error::Corrupt(e.to_string()))
            })
            .collect()
    }

    async fn joined_member_count(&self, room_id: &RoomId) -> Result<i64> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM room_memberships
              WHERE room_id = $1 AND membership = 'join' AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get::<i64, _>(0))
    }

    async fn member_counts(&self, room_id: &RoomId) -> Result<(i64, i64)> {
        Ok(sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FILTER (WHERE membership = 'join'),
                    count(*) FILTER (WHERE membership = 'invite')
               FROM room_memberships WHERE room_id = $1 AND {NOT_LEAVING}"
        )))
        .bind(room_id.as_str())
        .fetch_one(&self.pool)
        .await?)
    }

    async fn first_members(
        &self,
        room_id: &RoomId,
        memberships: &[&str],
        except: &UserId,
        limit: i64,
    ) -> Result<Vec<Membership>> {
        let rows: Vec<MembershipRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMBERSHIP_COLUMNS} FROM room_memberships
             WHERE room_id = $1 AND membership = ANY($2) AND user_id <> $3 AND {NOT_LEAVING}
             ORDER BY stream_ordering, user_id LIMIT $4"
        )))
        .bind(room_id.as_str())
        .bind(memberships)
        .bind(except.as_str())
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Membership::try_from).collect()
    }
}

fn alias_from_row(r: &sqlx::postgres::PgRow) -> Result<RoomAlias> {
    decode_alias(r.get("alias"), r.get("room_id"), r.get("creator"))
}

fn receipt_from_row(r: &sqlx::postgres::PgRow) -> Result<crate::Receipt> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    let thread: String = r.get("thread_id");
    Ok(crate::Receipt {
        room_id: OwnedRoomId::try_from(r.get::<String, _>("room_id")).map_err(corrupt)?,
        user_id: OwnedUserId::try_from(r.get::<String, _>("user_id")).map_err(corrupt)?,
        receipt_type: r.get("receipt_type"),
        thread_id: if thread.is_empty() {
            None
        } else {
            Some(thread)
        },
        event_id: OwnedEventId::try_from(r.get::<String, _>("event_id")).map_err(corrupt)?,
        data: r.get("data"),
        stream_id: r.get("stream_id"),
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_index_is_on_what_the_queries_ask_for() {
        let mut migrations = crate::postgres::MIGRATOR.iter();
        assert!(migrations.any(|m| {
            let sql = m.sql.as_str();
            sql.contains("room_memberships_server_idx") && sql.contains(super::SERVER)
        }));
    }
}
