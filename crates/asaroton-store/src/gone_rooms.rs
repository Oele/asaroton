//! What is kept of a room that was deleted here. For each user of this server who was in it, the
//! event that ended the membership, written by [`RoomStore::purge_room`](crate::RoomStore). And
//! for each application service the events of that kind that it has not had yet.
use asaroton_core::{Pdu, room_version};
use async_trait::async_trait;
use ruma::{OwnedEventId, RoomId, RoomVersionId, UserId};

use crate::{Error, Result, StoredEvent, StreamOrdering, Ts};

#[async_trait]
pub trait GoneRoomStore: Send + Sync {
    /// The events that ended the user's memberships in deleted rooms, of those that count from a
    /// position after `since`.
    async fn gone_rooms(&self, user: &UserId, since: StreamOrdering) -> Result<Vec<StoredEvent>>;
    /// Whether there was something to forget.
    async fn forget_gone_room(&self, room: &RoomId, user: &UserId) -> Result<bool>;
    /// Keep these events for an application service, at the positions that they have, for when
    /// their room is gone.
    async fn keep_for_appservice(&self, appservice_id: &str, events: &[OwnedEventId])
    -> Result<()>;
    /// The first `limit` events that are kept for an application service after one position and
    /// up to another, in order.
    async fn kept_for_appservice(
        &self,
        appservice_id: &str,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Forget the rooms that were deleted before `before`, and what is kept for an application
    /// service that has had it; returns how many rows went.
    async fn prune_gone_rooms(&self, before: Ts) -> Result<u64>;
}

/// A room can be deleted a second time: what is known of its members now replaces what was kept.
pub(crate) const DROP_OLD: &str = "DELETE FROM gone_rooms WHERE room_id = $1
    AND user_id IN (SELECT user_id FROM room_memberships WHERE room_id = $1)";
/// Only a device can have shown the room: for an account without one, as most of a bridge's are,
/// there is nobody to tell.
pub(crate) const KEEP: &str = "INSERT INTO gone_rooms
           (user_id, room_id, room_version, event_id, json, stream_ordering, deleted_ts)
    SELECT m.user_id, m.room_id, r.room_version, m.event_id, e.json, m.stream_ordering, $2
      FROM room_memberships m
      JOIN rooms r ON r.room_id = m.room_id
      JOIN events e ON e.event_id = m.event_id
     WHERE m.room_id = $1 AND m.membership IN ('leave', 'ban') AND NOT m.forgotten
       AND EXISTS (SELECT 1 FROM devices d WHERE d.user_id = m.user_id)";

#[derive(sqlx::FromRow)]
struct GoneRow {
    event_id: String,
    room_version: String,
    json: String,
    stream_ordering: i64,
    deleted_ts: i64,
}

impl TryFrom<GoneRow> for StoredEvent {
    type Error = Error;

    fn try_from(row: GoneRow) -> Result<Self> {
        let corrupt = |e: ruma::IdParseError| Error::Corrupt(format!("gone_rooms: {e}"));
        let version = RoomVersionId::try_from(row.room_version).map_err(corrupt)?;
        let event_id = OwnedEventId::try_from(row.event_id).map_err(corrupt)?;
        let raw = asaroton_core::canonical::from_stored(&row.json)?;
        Ok(StoredEvent {
            pdu: Pdu::from_canonical_trusted(raw, &room_version::rules(&version)?, event_id)?,
            stream_ordering: row.stream_ordering,
            state_group: None,
            soft_failed: false,
            // There is no timeline that it could be in.
            outlier: true,
            redacted: false,
            redacted_thread: None,
            received_ts: row.deleted_ts,
        })
    }
}

macro_rules! gone_room_store {
    ($store:ty,$driver:ident,$read:ident,$write:ident,$event_id:literal,
     $user:literal,$room:literal,$service:literal,$event:literal,$end:literal,
     $in_room:literal,$known:literal) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait]
        impl GoneRoomStore for $store {
            async fn gone_rooms(
                &self,
                user: &UserId,
                since: StreamOrdering,
            ) -> Result<Vec<StoredEvent>> {
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "SELECT ",
                    $event_id,
                    " AS event_id, room_version, json, stream_ordering, deleted_ts
                      FROM gone_rooms WHERE ",
                    $user
                ));
                query.push_bind(user.as_str());
                query.push(concat!($end, " AND stream_ordering > "));
                query.push_bind(since);
                let rows: Vec<GoneRow> = query.build_query_as().fetch_all(&self.$read).await?;
                rows.into_iter().map(StoredEvent::try_from).collect()
            }

            async fn forget_gone_room(&self, room: &RoomId, user: &UserId) -> Result<bool> {
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "DELETE FROM gone_rooms WHERE ",
                    $user
                ));
                query.push_bind(user.as_str());
                query.push(concat!($end, " AND ", $room));
                query.push_bind(room.as_str());
                query.push($end);
                let done = query.build().execute(&self.$write).await?;
                Ok(done.rows_affected() > 0)
            }

            async fn keep_for_appservice(
                &self,
                appservice_id: &str,
                events: &[OwnedEventId],
            ) -> Result<()> {
                if events.is_empty() {
                    return Ok(());
                }
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(
                    "INSERT INTO appservice_leaves
                            (event_id, room_version, json, stream_ordering, appservice_id, kept_ts)
                     SELECT e.event_id, r.room_version, e.json, e.stream_ordering, ",
                );
                query.push_bind(appservice_id);
                query.push(", ");
                query.push_bind(crate::now_ts());
                query.push(concat!(
                    " FROM events e JOIN rooms r ON ",
                    $in_room,
                    " WHERE ("
                ));
                for (n, event_id) in events.iter().enumerate() {
                    query.push(if n > 0 { " OR " } else { "" });
                    query.push($event);
                    query.push_bind(event_id.as_str());
                    query.push($end);
                }
                // The same event again when an earlier deletion of the room was broken off.
                query.push(concat!(") ", $known));
                query.build().execute(&self.$write).await?;
                Ok(())
            }

            async fn kept_for_appservice(
                &self,
                appservice_id: &str,
                after: StreamOrdering,
                upto: StreamOrdering,
                limit: usize,
            ) -> Result<Vec<StoredEvent>> {
                let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(concat!(
                    "SELECT ",
                    $event_id,
                    " AS event_id, room_version, json, stream_ordering, kept_ts AS deleted_ts
                      FROM appservice_leaves WHERE ",
                    $service
                ));
                query.push_bind(appservice_id);
                query.push(concat!($end, " AND stream_ordering > "));
                query.push_bind(after);
                query.push(" AND stream_ordering <= ");
                query.push_bind(upto);
                query.push(" ORDER BY stream_ordering LIMIT ");
                query.push_bind(i64::try_from(limit).unwrap_or(i64::MAX));
                let rows: Vec<GoneRow> = query.build_query_as().fetch_all(&self.$read).await?;
                rows.into_iter().map(StoredEvent::try_from).collect()
            }

            async fn prune_gone_rooms(&self, before: Ts) -> Result<u64> {
                let mut pruned = 0;
                for table in [
                    "DELETE FROM gone_rooms WHERE deleted_ts < ",
                    "DELETE FROM appservice_leaves WHERE stream_ordering <=
                            (SELECT p.stream_ordering FROM appservice_positions p
                              WHERE p.appservice_id = appservice_leaves.appservice_id)
                         OR kept_ts < ",
                ] {
                    let mut query = sqlx::QueryBuilder::<sqlx::$driver>::new(table);
                    query.push_bind(before);
                    pruned += query.build().execute(&self.$write).await?.rows_affected();
                }
                Ok(pruned)
            }
        }
    };
}

gone_room_store!(
    crate::PostgresStore,
    Postgres,
    pool,
    pool,
    "event_id",
    "user_id=",
    "room_id=",
    "appservice_id=",
    "e.event_id=",
    "",
    "r.room_id=e.room_id",
    "ON CONFLICT DO NOTHING"
);
#[cfg(feature = "sqlite")]
gone_room_store!(
    crate::sqlite::SqliteStore,
    Sqlite,
    readers,
    writer,
    "event_id",
    "user_id=",
    "room_id=",
    "appservice_id=",
    "e.event_id=",
    "",
    "r.room_id=e.room_id",
    "ON CONFLICT DO NOTHING"
);
#[cfg(feature = "mysql")]
gone_room_store!(
    crate::mysql::MySqlStore,
    MySql,
    pool,
    pool,
    "CONVERT(event_id USING utf8mb4)",
    "user_hash=UNHEX(SHA2(",
    "room_hash=UNHEX(SHA2(",
    "service_hash=UNHEX(SHA2(",
    "e.event_hash=UNHEX(SHA2(",
    ",256))",
    "r.id=e.room_pk",
    "ON DUPLICATE KEY UPDATE kept_ts=appservice_leaves.kept_ts"
);
