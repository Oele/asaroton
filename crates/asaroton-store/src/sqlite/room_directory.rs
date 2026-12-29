//! Directory cache invalidation and the administrator's room listing.

use std::collections::HashMap;

use super::SqliteStore;
use crate::{
    DirectoryRoom, DirectoryUser, Error, PublicRoomText, Result, RoomInfo, RoomKind,
    directory_rooms,
    room_rows::{ROOM_COLUMNS, RoomRow},
    user_directory::{self, DirectoryUserRow, member_profile_sql},
};
use futures::stream::BoxStream;
use ruma::{OwnedRoomId, OwnedUserId};
use sqlx::{Row, types::Json};

/// PostgreSQL wraps its admin query in '%' and treats '%' and '_' as ILIKE
/// wildcards. Escape every literal before handing the result to SQLite REGEXP.
/// Wrapping first matters: a trailing backslash escapes the final percent.
pub(super) fn search_pattern(term: &str) -> String {
    let source = format!("%{term}%");
    let mut chars = source.chars();
    let mut literal = String::new();
    let mut output = String::from(r"(?is)\A");
    let mut previous_percent = false;
    while let Some(c) = chars.next() {
        if c == '%' || c == '_' {
            output.push_str(&regex::escape(&literal));
            literal.clear();
            if c == '_' {
                output.push('.');
            } else if !previous_percent {
                output.push_str(".*");
            }
            previous_percent = c == '%';
        } else {
            // The final character of source is always '%', so '\' has a successor.
            literal.push(if c == '\\' {
                chars.next().unwrap_or(c)
            } else {
                c
            });
            previous_percent = false;
        }
    }
    output.push_str(&regex::escape(&literal));
    output.push_str(r"\z");
    output
}

fn directory_field(json: Option<&str>, key: &str) -> Option<String> {
    let event: serde_json::Value = asaroton_core::canonical::value_from_stored(json?).ok()?;
    event.get("content")?.get(key)?.as_str().map(str::to_owned)
}

pub(super) async fn public_rooms_text(
    store: &SqliteStore,
    rooms: Option<&[OwnedRoomId]>,
) -> Result<Vec<PublicRoomText>> {
    // Keep rooms without directory metadata. Parse the strings using serde:
    // names can contain NUL, and invalid or non-string fields are simply absent.
    let rows = sqlx::query(
        "SELECT r.room_id,
                    MAX(CASE WHEN c.event_type = 'm.room.name' THEN e.json END) AS name,
                    MAX(CASE WHEN c.event_type = 'm.room.topic' THEN e.json END) AS topic,
                    MAX(CASE WHEN c.event_type = 'm.room.canonical_alias' THEN e.json END) AS alias,
                    MAX(CASE WHEN c.event_type = 'm.room.create' THEN e.json END) AS creation
             FROM rooms r LEFT JOIN current_state_events c
               ON c.room_id = r.room_id AND c.state_key = ''
              AND c.event_type IN ('m.room.name', 'm.room.topic', 'm.room.canonical_alias',
                                   'm.room.create')
             LEFT JOIN events e ON e.event_id = c.event_id AND e.room_id = r.room_id
             WHERE CASE WHEN ?1 IS NULL THEN r.is_public
                        ELSE r.room_id IN (SELECT value FROM json_each(?1)) END
             GROUP BY r.room_id ORDER BY r.created_ts, r.room_id",
    )
    .bind(rooms.map(Json))
    .fetch_all(&store.readers)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(PublicRoomText {
                room_id: OwnedRoomId::try_from(r.try_get::<String, _>("room_id")?)
                    .map_err(|e| Error::Corrupt(format!("room id: {e}")))?,
                name: directory_field(r.try_get("name")?, "name"),
                topic: directory_field(r.try_get("topic")?, "topic"),
                alias: directory_field(r.try_get("alias")?, "alias"),
                room_type: directory_field(r.try_get("creation")?, "type"),
            })
        })
        .collect()
}

pub(super) async fn directory_rooms(
    store: &SqliteStore,
    rooms: &[OwnedRoomId],
) -> Result<Vec<DirectoryRoom>> {
    let state: Vec<directory_rooms::ShownRow> = sqlx::query_as(
        "SELECT c.room_id, c.event_type, e.json
           FROM current_state_events c JOIN events e ON e.event_id = c.event_id
          WHERE c.room_id IN (SELECT value FROM json_each(?1))
            AND c.event_type IN (SELECT value FROM json_each(?2)) AND c.state_key = ''",
    )
    .bind(Json(rooms))
    .bind(Json(directory_rooms::SHOWN))
    .fetch_all(&store.readers)
    .await?;
    let joined: Vec<(String, i64)> = sqlx::query_as(
        "SELECT room_id, count(*) FROM room_memberships
          WHERE room_id IN (SELECT value FROM json_each(?)) AND membership = 'join'
          GROUP BY room_id",
    )
    .bind(Json(rooms))
    .fetch_all(&store.readers)
    .await?;
    Ok(directory_rooms::entries(rooms, &state, &joined))
}

pub(super) async fn room_kinds(
    store: &SqliteStore,
    rooms: &[OwnedRoomId],
) -> Result<HashMap<OwnedRoomId, RoomKind>> {
    let rows: Vec<directory_rooms::KindRow> = sqlx::query_as(
        "SELECT c.room_id, c.event_type = 'm.room.encryption', e.json
           FROM current_state_events c
           LEFT JOIN events e ON e.event_id = c.event_id AND c.event_type = 'm.room.create'
          WHERE c.room_id IN (SELECT value FROM json_each(?1)) AND c.state_key = ''
            AND c.event_type IN ('m.room.create', 'm.room.encryption')",
    )
    .bind(Json(rooms))
    .fetch_all(&store.readers)
    .await?;
    directory_rooms::kinds(rows)
}

pub(super) async fn open_rooms(
    store: &SqliteStore,
    rooms: Option<&[OwnedRoomId]>,
) -> Result<Vec<OwnedRoomId>> {
    // Asked for in one query with "or all of them", the rooms are not looked up by their ID. The
    // order of the tables is given: the state of a room is mostly its members.
    let wanted = match rooms {
        Some(_) => "r.room_id IN (SELECT value FROM json_each(?1)) AND",
        None => "",
    };
    let sql = format!(
        "SELECT r.room_id, c.event_type, e.json
         FROM rooms r
         CROSS JOIN current_state_events c ON c.room_id = r.room_id AND c.state_key = ''
          AND c.event_type IN ('m.room.join_rules', 'm.room.history_visibility')
         JOIN events e ON e.event_id = c.event_id
         WHERE {wanted} EXISTS (SELECT 1 FROM room_memberships m JOIN users u ON u.user_id = m.user_id
                       WHERE m.room_id = r.room_id AND m.membership = 'join')"
    );
    let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql));
    if let Some(rooms) = rooms {
        query = query.bind(Json(rooms));
    }
    let rows = query.fetch(&store.readers);
    user_directory::open_rooms(rows).await
}

/// The joined members of the rooms in the JSON list `?1`, a local user with the name and picture of
/// the profile.
const EVERYONE: &str = concat!(
    "SELECT m.room_id, m.user_id, m.stream_ordering, ",
    member_profile_sql!(),
    " FROM room_memberships m LEFT JOIN users u ON u.user_id = m.user_id
     WHERE m.room_id IN (SELECT value FROM json_each(?1)) AND m.membership = 'join'"
);

pub(super) fn everyone_in<'a>(
    store: &'a SqliteStore,
    rooms: &'a [OwnedRoomId],
) -> BoxStream<'a, Result<DirectoryUser>> {
    let rows = sqlx::query_as(EVERYONE).bind(Json(rooms));
    user_directory::everyone(rows.fetch(&store.readers))
}

pub(super) async fn directory_users(
    store: &SqliteStore,
    rooms: &[OwnedRoomId],
    term: &str,
) -> Result<Vec<DirectoryUser>> {
    // SQLite's `lower` folds ASCII letters only.
    let rows: Vec<DirectoryUserRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM ({EVERYONE})
         WHERE ?2 IS NULL
            OR instr(lower(user_id), ?2) > 0
            OR instr(lower(display_name), ?2) > 0
         ORDER BY stream_ordering DESC, user_id",
    )))
    .bind(Json(rooms))
    .bind(user_directory::ascii_term(term))
    .fetch_all(&store.readers)
    .await?;
    rows.into_iter().map(DirectoryUser::try_from).collect()
}

pub(super) async fn directory_members(
    store: &SqliteStore,
    members: &[(OwnedRoomId, OwnedUserId)],
) -> Result<Vec<DirectoryUser>> {
    let rows: Vec<DirectoryUserRow> = sqlx::query_as(concat!(
        "SELECT m.room_id, m.user_id, ",
        member_profile_sql!(),
        " FROM json_each(?) w CROSS JOIN room_memberships m
           ON m.room_id = json_extract(w.value, '$[0]')
          AND m.user_id = json_extract(w.value, '$[1]') AND m.membership = 'join'
         LEFT JOIN users u ON u.user_id = m.user_id"
    ))
    .bind(Json(members))
    .fetch_all(&store.readers)
    .await?;
    rows.into_iter().map(DirectoryUser::try_from).collect()
}

pub(super) async fn member_changes(
    store: &SqliteStore,
    since: i64,
    upto: i64,
) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
    let rows = sqlx::query_as(
        "SELECT DISTINCT room_id, state_key FROM events
          WHERE stream_ordering > ? AND stream_ordering <= ?
            AND event_type = 'm.room.member' AND state_key IS NOT NULL",
    )
    .bind(since)
    .bind(upto)
    .fetch_all(&store.readers)
    .await?;
    Ok(user_directory::members(rows))
}

pub(super) async fn list_rooms(
    store: &SqliteStore,
    search: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<(Vec<RoomInfo>, i64)> {
    if limit < 0 || offset < 0 {
        return Err(Error::Refused("negative room page limit or offset".into()));
    }
    let pattern = search.map(search_pattern);
    // Keep the entire name event searchable to match the PostgreSQL admin API.
    let filter = "WHERE ?1 IS NULL OR room_id REGEXP ?1
                 OR EXISTS (SELECT 1 FROM room_aliases a WHERE a.room_id = rooms.room_id AND a.alias REGEXP ?1)
                 OR EXISTS (SELECT 1 FROM current_state_events c JOIN events e ON e.event_id = c.event_id
                            WHERE c.room_id = rooms.room_id AND c.event_type = 'm.room.name' AND e.json REGEXP ?1)";
    let mut tx = store.readers.begin().await?;
    let sql = format!(
        "SELECT {ROOM_COLUMNS} FROM rooms {filter} ORDER BY created_ts DESC, room_id LIMIT ?2 OFFSET ?3"
    );
    let rows: Vec<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(&pattern)
        .bind(limit)
        .bind(offset)
        .fetch_all(&mut *tx)
        .await?;
    let total = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM rooms {filter}"
    )))
    .bind(pattern)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((
        rows.into_iter()
            .map(RoomInfo::try_from)
            .collect::<Result<_>>()?,
        total,
    ))
}
