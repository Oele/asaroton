//! Administrative queries over the persistent outbound federation queue and its delivery history.
use std::collections::BTreeMap;

use async_trait::async_trait;
use ruma::{OwnedRoomId, ServerName};
use serde::Serialize;

use crate::Result;

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct FederationDestination {
    pub destination: String,
    pub retry_last_ts: i64,
    pub retry_interval: i64,
    pub failure_ts: Option<i64>,
    pub last_successful_stream_ordering: Option<i64>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct DeliveredRoom {
    pub room_id: String,
    pub stream_ordering: i64,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct RoomFootprint {
    pub room_id: String,
    pub estimated_size: i64,
}

#[async_trait]
pub trait RoomSizeStatistics: Send + Sync {
    /// At most ten rooms in descending order of estimated storage bytes.
    async fn largest_room_footprints(&self) -> Result<Vec<RoomFootprint>>;
}

#[async_trait]
impl RoomSizeStatistics for crate::PostgresStore {
    async fn largest_room_footprints(&self) -> Result<Vec<RoomFootprint>> {
        // For each high-volume room-keyed relation, the planner's sample estimates each
        // common key's share of its heap, TOAST and indexes. This inspects catalog rows
        // only; a room can appear once ANALYZE has sampled enough repeated room IDs.
        let rooms = sqlx::query_as::<_,RoomFootprint>(
            "SELECT freq.room_id, ROUND(SUM(allocated.bytes * freq.fraction)::numeric)::bigint AS estimated_size
             FROM pg_catalog.pg_stats s
             JOIN pg_catalog.pg_namespace n ON n.nspname=s.schemaname
             JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname=s.tablename
             CROSS JOIN LATERAL (SELECT pg_catalog.pg_total_relation_size(c.oid) AS bytes) allocated
             CROSS JOIN LATERAL unnest(s.most_common_vals::text::text[],s.most_common_freqs) AS freq(room_id,fraction)
             JOIN rooms r ON r.room_id=freq.room_id
             WHERE s.schemaname=current_schema() AND s.attname='room_id' AND NOT s.inherited
               AND s.tablename IN ('events','room_memberships','current_state_events','state_groups',
                   'receipts','event_search','forward_extremities','missing_events')
             GROUP BY freq.room_id ORDER BY estimated_size DESC, freq.room_id LIMIT 10"
        ).fetch_all(self.pool()).await?;
        Ok(rooms)
    }
}

#[cfg(feature = "sqlite")]
#[async_trait]
impl RoomSizeStatistics for crate::sqlite::SqliteStore {
    async fn largest_room_footprints(&self) -> Result<Vec<RoomFootprint>> {
        // Pages in the SQLite file can hold data belonging to several rooms. Count the
        // variable-length columns in persisted event and state records as a byte estimate.
        let rooms = sqlx::query_as::<_, RoomFootprint>(
            "WITH payloads(room_id, bytes) AS (
                SELECT room_id, SUM(octet_length(json) + COALESCE(octet_length(original_json),0)
                    + octet_length(event_id) + octet_length(sender) + octet_length(room_id))
                    FROM events GROUP BY room_id
                UNION ALL SELECT room_id, SUM(octet_length(event_id) + octet_length(event_type)
                    + octet_length(state_key) + octet_length(room_id)) FROM current_state_events GROUP BY room_id
                UNION ALL SELECT g.room_id, SUM(octet_length(s.event_id) + octet_length(s.event_type)
                    + octet_length(s.state_key)) FROM state_groups g JOIN state_groups_state s
                    ON s.state_group=g.id GROUP BY g.room_id
                UNION ALL SELECT room_id, SUM(octet_length(user_id) + octet_length(event_id)
                    + octet_length(sender) + octet_length(room_id) + COALESCE(octet_length(display_name),0)
                    + COALESCE(octet_length(avatar_url),0)) FROM room_memberships GROUP BY room_id
             ) SELECT room_id, SUM(bytes) AS estimated_size FROM payloads JOIN rooms USING (room_id)
               GROUP BY room_id ORDER BY estimated_size DESC, room_id LIMIT 10"
        ).fetch_all(&self.readers).await?;
        Ok(rooms)
    }
}

#[cfg(feature = "mysql")]
#[async_trait]
impl RoomSizeStatistics for crate::mysql::MySqlStore {
    async fn largest_room_footprints(&self) -> Result<Vec<RoomFootprint>> {
        // Use the room-key index in each contributing table. InnoDB reports its allocated
        // space in pages; each room receives the proportion of rows that it owns.
        let rooms = sqlx::query_as::<_,RoomFootprint>(
            "WITH per_room AS (
                 SELECT 'events' AS tbl, room_pk, COUNT(*) AS n FROM events GROUP BY room_pk
                 UNION ALL SELECT 'state_groups',room_pk,COUNT(*) FROM state_groups GROUP BY room_pk
                 UNION ALL SELECT 'room_memberships',room_pk,COUNT(*) FROM room_memberships GROUP BY room_pk
                 UNION ALL SELECT 'current_state_events',room_pk,COUNT(*) FROM current_state_events GROUP BY room_pk
             ), shares AS (
                 SELECT tbl,room_pk,CAST(n AS DOUBLE) / SUM(n) OVER (PARTITION BY tbl) AS fraction FROM per_room
             )
             SELECT CONVERT(r.room_id USING utf8mb4) AS room_id,
                    CAST(ROUND(SUM(shares.fraction*(t.data_length+t.index_length))) AS SIGNED) AS estimated_size
             FROM shares JOIN information_schema.tables t ON t.table_schema=DATABASE() AND t.table_name=shares.tbl
             JOIN rooms r ON r.id=shares.room_pk
             GROUP BY r.id ORDER BY estimated_size DESC, r.id LIMIT 10"
        ).fetch_all(&self.pool).await?;
        Ok(rooms)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub enum DestinationOrder {
    #[default]
    Name,
    LastRetry,
    RetryInterval,
    FirstFailure,
    LastSuccessfulEvent,
}

impl DestinationOrder {
    fn column(self) -> &'static str {
        match self {
            Self::Name => "destination",
            Self::LastRetry => "retry_last_ts",
            Self::RetryInterval => "retry_interval",
            Self::FirstFailure => "failure_ts",
            Self::LastSuccessfulEvent => "last_successful_stream_ordering",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct DestinationPage {
    pub offset: i64,
    pub limit: i64,
    pub descending: bool,
}

impl DestinationPage {
    fn ordering(self) -> &'static str {
        if self.descending { " DESC" } else { " ASC" }
    }
}

#[async_trait]
pub trait FederationDiagnostics: RoomSizeStatistics + Send + Sync {
    async fn federation_destinations(
        &self,
        search: &str,
        order: DestinationOrder,
        page: DestinationPage,
    ) -> Result<(Vec<FederationDestination>, i64)>;
    async fn federation_destination(
        &self,
        name: &ServerName,
    ) -> Result<Option<FederationDestination>>;
    async fn delivered_rooms(
        &self,
        destination: &ServerName,
        page: DestinationPage,
    ) -> Result<(Vec<DeliveredRoom>, i64)>;
    async fn reset_destination_retry(&self, destination: &ServerName) -> Result<bool>;

    /// Advance delivery checkpoints and settle this transaction's rows together. Replaying a
    /// receipt never lowers a room's position, including when old history was sent afterwards.
    /// Nothing is noted of a room that was deleted here since the transaction was made.
    async fn acknowledge_transaction(
        &self,
        destination: &ServerName,
        rows: &[i64],
        rooms: &BTreeMap<OwnedRoomId, i64>,
        timestamp: i64,
    ) -> Result<()>;
}

fn contains_pattern(search: &str) -> String {
    format!(
        "%{}%",
        search
            .to_lowercase()
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_")
    )
}

// The outer queries and update transaction are identical across the three engines. The
// underlying SELECTs normalize MySQL's surrogate destination keys to protocol identifiers.
macro_rules! implement_diagnostics {
    ($store:ty, $db:ty, $read:ident, $write:ident, $dest:expr, $rooms:expr, $outbox_owner:expr, $success:expr, $checkpoint:expr,
     // How a destination is looked for: what comes before its name, and after it.
     ($named:literal, $end:literal)) => {
        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait]
        impl FederationDiagnostics for $store {
            async fn federation_destinations(
                &self,
                search: &str,
                order: DestinationOrder,
                page: DestinationPage,
            ) -> Result<(Vec<FederationDestination>, i64)> {
                let pattern = contains_pattern(search);
                let mut count = sqlx::QueryBuilder::<$db>::new("SELECT COUNT(*) FROM (");
                count
                    .push($dest)
                    .push(") entries WHERE LOWER(destination) LIKE ")
                    .push_bind(&pattern)
                    .push(" ESCAPE '!'");
                let total = count
                    .build_query_scalar::<i64>()
                    .fetch_one(&self.$read)
                    .await?;
                let mut list = sqlx::QueryBuilder::<$db>::new("SELECT * FROM (");
                list.push($dest)
                    .push(") entries WHERE LOWER(destination) LIKE ")
                    .push_bind(&pattern)
                    .push(" ESCAPE '!' ORDER BY ");
                let column = order.column();
                // Give unknown positions/dates the same ordering on all databases.
                list.push("CASE WHEN ")
                    .push(column)
                    .push(" IS NULL THEN 0 ELSE 1 END")
                    .push(page.ordering())
                    .push(", ")
                    .push(column)
                    .push(page.ordering())
                    .push(", destination")
                    .push(page.ordering())
                    .push(" LIMIT ")
                    .push_bind(page.limit)
                    .push(" OFFSET ")
                    .push_bind(page.offset);
                let entries = list
                    .build_query_as::<FederationDestination>()
                    .fetch_all(&self.$read)
                    .await?;
                Ok((entries, total))
            }

            async fn federation_destination(
                &self,
                name: &ServerName,
            ) -> Result<Option<FederationDestination>> {
                let mut query = sqlx::QueryBuilder::<$db>::new("SELECT * FROM (");
                query
                    .push($dest)
                    .push(") entries WHERE destination = ")
                    .push_bind(name.as_str());
                Ok(query
                    .build_query_as::<FederationDestination>()
                    .fetch_optional(&self.$read)
                    .await?)
            }

            async fn delivered_rooms(
                &self,
                destination: &ServerName,
                page: DestinationPage,
            ) -> Result<(Vec<DeliveredRoom>, i64)> {
                let mut count = sqlx::QueryBuilder::<$db>::new("SELECT COUNT(*) FROM (");
                count
                    .push($rooms)
                    .push(") delivered WHERE destination = ")
                    .push_bind(destination.as_str());
                let total = count
                    .build_query_scalar::<i64>()
                    .fetch_one(&self.$read)
                    .await?;
                let mut list =
                    sqlx::QueryBuilder::<$db>::new("SELECT room_id, stream_ordering FROM (");
                list.push($rooms)
                    .push(") delivered WHERE destination = ")
                    .push_bind(destination.as_str())
                    .push(" ORDER BY room_id")
                    .push(page.ordering())
                    .push(" LIMIT ")
                    .push_bind(page.limit)
                    .push(" OFFSET ")
                    .push_bind(page.offset);
                let entries = list
                    .build_query_as::<DeliveredRoom>()
                    .fetch_all(&self.$read)
                    .await?;
                Ok((entries, total))
            }

            async fn reset_destination_retry(&self, destination: &ServerName) -> Result<bool> {
                let mut update = sqlx::QueryBuilder::<$db>::new(concat!(
                    "UPDATE federation_destinations SET failure_ts=NULL, retry_last_ts=0,
                     retry_interval_ms=0, last_failure=NULL WHERE retry_last_ts > 0 AND ",
                    $named
                ));
                update.push_bind(destination.as_str()).push($end);
                Ok(update.build().execute(&self.$write).await?.rows_affected() != 0)
            }

            async fn acknowledge_transaction(
                &self,
                destination: &ServerName,
                rows: &[i64],
                rooms: &BTreeMap<OwnedRoomId, i64>,
                timestamp: i64,
            ) -> Result<()> {
                // Asked without a lock, as others write in these rooms meanwhile. What a deletion
                // at this very moment leaves behind is for `forget_deliveries`.
                let mut here = Vec::with_capacity(rooms.len());
                for (room, position) in rooms {
                    if crate::RoomStore::room_exists(self, room).await? {
                        here.push((room, position));
                    }
                }
                let mut tx = self.$write.begin().await?;
                sqlx::query($success)
                    .bind(timestamp)
                    .bind(destination.as_str())
                    .execute(&mut *tx)
                    .await?;
                for (room, position) in here {
                    sqlx::query($checkpoint)
                        .bind(destination.as_str())
                        .bind(room.as_str())
                        .bind(position)
                        .execute(&mut *tx)
                        .await?;
                }
                if !rows.is_empty() {
                    let mut remove = sqlx::QueryBuilder::<$db>::new(
                        "DELETE FROM federation_outbox WHERE id IN (",
                    );
                    let mut ids = remove.separated(", ");
                    for id in rows {
                        ids.push_bind(id);
                    }
                    remove
                        .push(") AND ")
                        .push($outbox_owner)
                        .push(" = ")
                        .push_bind(destination.as_str());
                    remove.build().execute(&mut *tx).await?;
                }
                tx.commit().await?;
                Ok(())
            }
        }
    };
}

const TEXT_DESTINATIONS: &str = "
    SELECT known.destination, COALESCE(d.retry_last_ts, 0) AS retry_last_ts,
        COALESCE(d.retry_interval_ms, 0) AS retry_interval, d.failure_ts,
        (SELECT MAX(r.stream_ordering) FROM federation_delivered_rooms r
         WHERE r.destination=known.destination) AS last_successful_stream_ordering
    FROM (SELECT destination FROM federation_destinations
          UNION SELECT destination FROM federation_outbox) known
    LEFT JOIN federation_destinations d ON known.destination=d.destination";
const TEXT_ROOMS: &str =
    "SELECT destination, room_id, stream_ordering FROM federation_delivered_rooms";

// A presence update goes to every server at once, and their answers come at once as well. If each
// of those waited for a busy disk, they would hold every connection for that long. What a crash
// of the database server takes of them is sent once more, and the other server knows it by then.
implement_diagnostics!(
    crate::PostgresStore,
    sqlx::Postgres,
    pool,
    pool,
    TEXT_DESTINATIONS,
    TEXT_ROOMS,
    "destination",
    concat!(
        "INSERT INTO federation_destinations (last_successful_ts,destination,retry_interval_ms)
     SELECT $1,$2,0 FROM ",
        crate::postgres::unflushed!(),
        "
     ON CONFLICT(destination) DO UPDATE SET last_successful_ts=excluded.last_successful_ts,
     failure_ts=NULL,retry_last_ts=NULL,retry_interval_ms=0,last_failure=NULL"
    ),
    "INSERT INTO federation_delivered_rooms (destination,room_id,stream_ordering) VALUES ($1,$2,$3)
     ON CONFLICT(destination,room_id) DO UPDATE SET stream_ordering=excluded.stream_ordering
     WHERE excluded.stream_ordering > federation_delivered_rooms.stream_ordering",
    ("destination=", "")
);

#[cfg(feature = "sqlite")]
implement_diagnostics!(crate::sqlite::SqliteStore, sqlx::Sqlite, readers, writer, TEXT_DESTINATIONS, TEXT_ROOMS, "destination",
    "INSERT INTO federation_destinations (last_successful_ts,destination,retry_interval_ms) VALUES (?,?,0)
     ON CONFLICT(destination) DO UPDATE SET last_successful_ts=excluded.last_successful_ts,
     failure_ts=NULL,retry_last_ts=NULL,retry_interval_ms=0,last_failure=NULL",
    "INSERT INTO federation_delivered_rooms (destination,room_id,stream_ordering) VALUES (?,?,?)
     ON CONFLICT(destination,room_id) DO UPDATE SET stream_ordering=excluded.stream_ordering
     WHERE excluded.stream_ordering > federation_delivered_rooms.stream_ordering",
    ("destination=", ""));

#[cfg(feature = "mysql")]
implement_diagnostics!(crate::mysql::MySqlStore, sqlx::MySql, pool, pool,
    "SELECT CONVERT(d.destination USING utf8mb4) COLLATE utf8mb4_bin AS destination,
       COALESCE(d.retry_last_ts, 0) AS retry_last_ts, d.retry_interval_ms AS retry_interval,
       d.failure_ts, (SELECT MAX(r.stream_ordering) FROM federation_delivered_rooms r
          WHERE r.destination_pk=d.id) AS last_successful_stream_ordering
     FROM federation_destinations d WHERE d.last_successful_ts IS NOT NULL OR d.failure_ts IS NOT NULL
       OR d.retry_last_ts IS NOT NULL OR EXISTS (SELECT 1 FROM federation_outbox q WHERE q.destination_pk=d.id)",
    "SELECT CONVERT(d.destination USING utf8mb4) COLLATE utf8mb4_bin AS destination,
       CONVERT(r.room_id USING utf8mb4) COLLATE utf8mb4_bin AS room_id, r.stream_ordering
     FROM federation_delivered_rooms r JOIN federation_destinations d ON r.destination_pk=d.id",
    "(SELECT d.destination FROM federation_destinations d WHERE d.id=federation_outbox.destination_pk)",
    "UPDATE federation_destinations SET last_successful_ts=?,failure_ts=NULL,retry_last_ts=NULL,
       retry_interval_ms=0,last_failure=NULL WHERE destination_hash=UNHEX(SHA2(?,256))",
    "INSERT INTO federation_delivered_rooms (destination_pk,room_id,stream_ordering)
       VALUES ((SELECT d.id FROM federation_destinations d JOIN (SELECT ? AS target) a
                ON d.destination_hash=UNHEX(SHA2(a.target,256)) AND d.destination=a.target),?,?) AS incoming
       ON DUPLICATE KEY UPDATE stream_ordering=GREATEST(federation_delivered_rooms.stream_ordering,incoming.stream_ordering)",
    ("destination_hash=UNHEX(SHA2(", ",256))"));
