//! Filter and order across the complete room directory before selecting an operator's page.
use crate::{Result, RoomInfo, room_rows::RoomRow};
use sqlx::AssertSqlSafe;

#[derive(Debug)]
pub struct AdminRoomQuery {
    pub term: Option<String>,
    pub public: Option<bool>,
    pub empty: Option<bool>,
    pub order: RoomOrder,
    pub reverse: bool,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Clone, Copy, Debug)]
pub enum RoomOrder {
    Name,
    Alias,
    Members,
    LocalMembers,
    Version,
    Creator,
    Encryption,
    Federatable,
    Public,
    Join,
    Guest,
    History,
    State,
}

#[derive(Clone, Copy)]
enum Backend {
    Postgres,
    #[cfg(feature = "sqlite")]
    Sqlite,
    #[cfg(feature = "mysql")]
    Mysql,
}

impl Backend {
    fn mysql(self) -> bool {
        match self {
            #[cfg(feature = "mysql")]
            Self::Mysql => true,
            _ => false,
        }
    }

    fn json(self, key: &str) -> String {
        match self {
            Self::Postgres => {
                format!("(replace(e.json,'\\u0000','\\ufffd')::jsonb->'content'->>'{key}')")
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite => format!("json_extract(e.json,'$.content.\"{key}\"')"),
            #[cfg(feature = "mysql")]
            Self::Mysql => format!(
                "JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(e.json),e.json,'{{}}'),'$.content.\"{key}\"'))"
            ),
        }
    }

    fn query(self, q: &AdminRoomQuery) -> String {
        let mysql = self.mysql();
        let pg = matches!(self, Self::Postgres);
        let options = if pg {
            "SELECT $1::text AS server, $2::text AS term,$3::boolean AS vis,$4::boolean AS empty_room"
        } else if mysql {
            "SELECT CAST(? AS CHAR CHARACTER SET utf8mb4) AS server, CAST(? AS CHAR CHARACTER SET utf8mb4) AS term, ? AS vis, ? AS empty_room"
        } else {
            "SELECT ?1 AS server, ?2 AS term, ?3 AS vis, ?4 AS empty_room"
        };
        let rk = if mysql { "r.id" } else { "r.room_id" };
        let room_id = if mysql {
            "CONVERT(r.room_id USING utf8mb4)"
        } else {
            "r.room_id"
        };
        let ck = if mysql { "room_pk" } else { "room_id" };
        let event_join = if mysql {
            "e.id=c.event_pk"
        } else {
            "e.event_id=c.event_id"
        };
        let domain = if pg {
            "substr(m.user_id,strpos(m.user_id,':')+1)"
        } else if mysql {
            "SUBSTRING(m.user_id,LOCATE(':',m.user_id)+1)"
        } else {
            "substr(m.user_id,instr(m.user_id,':')+1)"
        };
        let prop = |ty: &str, field: &str| {
            // Without the hashes that its index has, MySQL goes through all state of the room.
            let hashes = if mysql {
                format!(
                    " AND c.type_hash=UNHEX(SHA2('{ty}',256)) AND c.key_hash=UNHEX(SHA2('',256))"
                )
            } else {
                String::new()
            };
            format!(
                "(SELECT {} FROM current_state_events c JOIN events e ON {event_join} WHERE c.{ck}={rk} AND c.state_key='' AND c.event_type='{ty}'{hashes})",
                self.json(field)
            )
        };
        let membership = format!(
            "(SELECT COUNT(*) FROM room_memberships m WHERE m.{ck}={rk} AND m.membership='join')"
        );
        let (sort, descending) = match q.order {
            RoomOrder::Name => (format!("LOWER({})", prop("m.room.name", "name")), false),
            RoomOrder::Alias => (
                format!("LOWER({})", prop("m.room.canonical_alias", "alias")),
                false,
            ),
            RoomOrder::Members => (membership.clone(), true),
            RoomOrder::LocalMembers => (
                format!(
                    "(SELECT COUNT(*) FROM room_memberships m WHERE m.{ck}={rk} AND m.membership='join' AND {domain}=options.server)"
                ),
                true,
            ),
            RoomOrder::State => (
                format!("(SELECT COUNT(*) FROM current_state_events c WHERE c.{ck}={rk})"),
                true,
            ),
            RoomOrder::Version => (
                if mysql {
                    "CAST(r.room_version AS UNSIGNED)"
                } else if pg {
                    "CAST(substring(r.room_version FROM '^[0-9]{1,9}$') AS INTEGER)"
                } else {
                    "CAST(r.room_version AS INTEGER)"
                }
                .into(),
                true,
            ),
            RoomOrder::Creator => ("r.creator".into(), false),
            RoomOrder::Public => ("r.is_public".into(), false),
            RoomOrder::Federatable => (
                format!("COALESCE({},'true')", prop("m.room.create", "m.federate")),
                false,
            ),
            RoomOrder::Encryption => (prop("m.room.encryption", "algorithm"), false),
            RoomOrder::Join => (prop("m.room.join_rules", "join_rule"), false),
            RoomOrder::Guest => (prop("m.room.guest_access", "guest_access"), false),
            RoomOrder::History => (
                prop("m.room.history_visibility", "history_visibility"),
                false,
            ),
        };
        let term_match = |expr: &str| {
            if pg {
                format!("strpos(lower({expr}),lower(options.term))>0")
            } else {
                format!("instr(lower({expr}),lower(options.term))>0")
            }
        };
        let id_match = if pg {
            format!("strpos({room_id},options.term)>0")
        } else if mysql {
            format!("LOCATE(BINARY options.term,BINARY {room_id})>0")
        } else {
            format!("instr({room_id},options.term)>0")
        };
        let alias_room = if mysql {
            "a.room_hash=r.room_hash AND a.room_id=r.room_id"
        } else {
            "a.room_id=r.room_id"
        };
        let alias_match = if mysql {
            term_match("CONVERT(a.alias USING utf8mb4)")
        } else {
            term_match("a.alias")
        };
        let room_name = term_match(&prop("m.room.name", "name"));
        let canonical = term_match(&prop("m.room.canonical_alias", "alias"));
        let direction = if descending ^ q.reverse {
            "DESC"
        } else {
            "ASC"
        };
        let tie = if q.reverse { "DESC" } else { "ASC" };
        let paging = match self {
            Self::Postgres => "LIMIT $5 OFFSET $6",
            #[cfg(feature = "sqlite")]
            Self::Sqlite => "LIMIT ?5 OFFSET ?6",
            #[cfg(feature = "mysql")]
            Self::Mysql => "LIMIT ? OFFSET ?",
        };
        // Counting separately would risk an inconsistent total. The outer join supplies the
        // count even when the requested offset falls beyond the final row.
        format!("WITH options AS ({options}), selected AS (
                SELECT {room_id} AS room_id,r.room_version,r.creator,r.is_public,r.created_ts,{sort} AS sort_key
                FROM rooms r CROSS JOIN options
                WHERE (options.vis IS NULL OR r.is_public=options.vis)
                AND (options.empty_room IS NULL OR ({membership}=0)=options.empty_room)
                AND (options.term IS NULL OR {id_match} OR {room_name} OR {canonical}
                OR EXISTS(SELECT 1 FROM room_aliases a WHERE {alias_room} AND {alias_match}))
            ), page AS (SELECT * FROM selected ORDER BY CASE WHEN sort_key IS NULL THEN 1 ELSE 0 END,
                 sort_key {direction},room_id {tie} {paging})
            SELECT page.room_id,page.room_version,page.creator,page.is_public,page.created_ts,total.n
            FROM (SELECT COUNT(*) AS n FROM selected) total LEFT JOIN page ON 1=1
            ORDER BY CASE WHEN page.sort_key IS NULL THEN 1 ELSE 0 END,page.sort_key {direction},page.room_id {tie}")
    }
}

#[derive(sqlx::FromRow)]
struct PageRow {
    room_id: Option<String>,
    room_version: Option<String>,
    creator: Option<String>,
    is_public: Option<bool>,
    created_ts: Option<i64>,
    n: i64,
}

fn rooms(rows: Vec<PageRow>) -> Result<(Vec<RoomInfo>, i64)> {
    let count = rows.first().map_or(0, |r| r.n);
    let rooms = rows
        .into_iter()
        .filter_map(|row| {
            Some(
                RoomRow {
                    room_id: row.room_id?,
                    room_version: row.room_version?,
                    creator: row.creator,
                    is_public: row.is_public?,
                    created_ts: row.created_ts?,
                }
                .try_into(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((rooms, count))
}

macro_rules! list {
    ($fnname:ident,$pool:ty,$backend:expr) => {
        pub(crate) async fn $fnname(
            pool: &$pool,
            server: &str,
            q: &AdminRoomQuery,
        ) -> Result<(Vec<RoomInfo>, i64)> {
            let sql = $backend.query(q);
            rooms(
                sqlx::query_as::<_, PageRow>(AssertSqlSafe(sql))
                    .bind(server)
                    .bind(q.term.as_deref())
                    .bind(q.public)
                    .bind(q.empty)
                    .bind(q.limit)
                    .bind(q.offset)
                    .fetch_all(pool)
                    .await?,
            )
        }
    };
}

list!(postgres, sqlx::PgPool, Backend::Postgres);
#[cfg(feature = "sqlite")]
list!(sqlite, sqlx::SqlitePool, Backend::Sqlite);
#[cfg(feature = "mysql")]
list!(mysql, sqlx::MySqlPool, Backend::Mysql);

/// Current totals used by the room directory and its detail view.
#[derive(Debug, sqlx::FromRow)]
pub struct AdminRoomCounts {
    pub joined: i64,
    pub local: i64,
    pub devices: i64,
    pub state_events: i64,
    pub forgotten: bool,
}

macro_rules! counts {
    ($name:ident, $pool:ty, $sql:expr) => {
        pub(crate) async fn $name(
            pool: &$pool,
            room: &ruma::RoomId,
            server: &str,
        ) -> Result<AdminRoomCounts> {
            Ok(sqlx::query_as($sql)
                .bind(room.as_str())
                .bind(server)
                .fetch_one(pool)
                .await?)
        }
    };
}

counts!(
    pg_counts,
    sqlx::PgPool,
    "WITH members AS (
    SELECT user_id,membership,forgotten,substr(user_id,strpos(user_id,':')+1)=$2 AS local
    FROM room_memberships WHERE room_id=$1
) SELECT (SELECT COUNT(*) FROM members WHERE membership='join') AS joined,
         (SELECT COUNT(*) FROM members WHERE membership='join' AND local) AS local,
         (SELECT COUNT(*) FROM devices d JOIN members m USING(user_id)
           WHERE m.membership='join' AND m.local AND NOT d.hidden) AS devices,
         (SELECT COUNT(*) FROM current_state_events WHERE room_id=$1) AS state_events,
         NOT EXISTS (SELECT 1 FROM members WHERE local AND NOT forgotten) AS forgotten"
);

#[cfg(feature = "sqlite")]
counts!(
    sqlite_counts,
    sqlx::SqlitePool,
    "WITH members AS (
    SELECT user_id,membership,forgotten,substr(user_id,instr(user_id,':')+1)=?2 AS local
    FROM room_memberships WHERE room_id=?1
) SELECT (SELECT COUNT(*) FROM members WHERE membership='join') AS joined,
         (SELECT COUNT(*) FROM members WHERE membership='join' AND local) AS local,
         (SELECT COUNT(*) FROM devices d JOIN members m USING(user_id)
           WHERE m.membership='join' AND m.local AND NOT d.hidden) AS devices,
         (SELECT COUNT(*) FROM current_state_events WHERE room_id=?1) AS state_events,
         NOT EXISTS (SELECT 1 FROM members WHERE local AND NOT forgotten) AS forgotten"
);

#[cfg(feature = "mysql")]
counts!(mysql_counts, sqlx::MySqlPool, "WITH params AS (SELECT ? AS rid, ? AS server),
 room AS (SELECT r.id FROM rooms r JOIN params p ON r.room_hash=UNHEX(SHA2(p.rid,256)) AND r.room_id=p.rid),
 members AS (SELECT m.user_id,m.user_hash,m.membership,m.forgotten,
   SUBSTRING(m.user_id,LOCATE(':',m.user_id)+1)=params.server AS is_local
   FROM room_memberships m JOIN room ON m.room_pk=room.id CROSS JOIN params)
 SELECT (SELECT COUNT(*) FROM members WHERE membership='join') AS joined,
        (SELECT COUNT(*) FROM members WHERE membership='join' AND is_local) AS local,
        (SELECT COUNT(*) FROM members m JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id
         JOIN devices d ON d.user_pk=u.id WHERE m.membership='join' AND m.is_local AND NOT d.hidden) AS devices,
        (SELECT COUNT(*) FROM current_state_events c JOIN room ON room.id=c.room_pk) AS state_events,
        NOT EXISTS (SELECT 1 FROM members WHERE is_local AND NOT forgotten) AS forgotten");
