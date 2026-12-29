//! Public discovery metadata and paginated administrative room searches.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
};

use futures::stream::BoxStream;
use ruma::{OwnedRoomId, OwnedUserId};
use sqlx::types::Json;

use super::MySqlStore;
use crate::{
    DirectoryRoom, DirectoryUser, Error, PublicRoomText, Result, RoomInfo, RoomKind,
    directory_rooms,
    room_rows::RoomRow,
    user_directory::{self, DirectoryUserRow, member_profile_sql},
};

#[cfg(test)]
mod tests;

// Explicitly choose a case-insensitive, accent-sensitive collation only for the
// admin's text search. All state keys, event types and stored room IDs are binary.
const FILTER: &str = "FROM rooms r CROSS JOIN (
    SELECT ? AS public_only, CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_as_ci AS pattern
) options WHERE (NOT options.public_only OR r.is_public) AND (
    options.pattern IS NULL OR CONVERT(r.room_id USING utf8mb4) COLLATE utf8mb4_0900_as_ci LIKE options.pattern ESCAPE '='
    OR EXISTS (SELECT 1 FROM room_aliases a WHERE a.room_hash=r.room_hash AND a.room_id=r.room_id
        AND CONVERT(a.alias USING utf8mb4) COLLATE utf8mb4_0900_as_ci LIKE options.pattern ESCAPE '=')
    OR EXISTS (SELECT 1 FROM current_state_events c JOIN events e ON e.id=c.event_pk
        WHERE c.room_pk=r.id AND c.type_hash=UNHEX(SHA2('m.room.name',256))
          AND c.event_type='m.room.name'
          AND e.json COLLATE utf8mb4_0900_as_ci LIKE options.pattern ESCAPE '='))";

/// `FROM` the rooms `r` in a bound JSON list. Each is looked up by its hash: a list compared
/// with every room would be read once per room, seconds for a few thousand.
const WANTED_ROOMS: &str =
    "JSON_TABLE(?, '$[*]' COLUMNS(room_id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) w
     JOIN rooms r ON r.room_hash=UNHEX(SHA2(CAST(w.room_id AS BINARY),256))
                 AND r.room_id=CAST(w.room_id AS BINARY)";

const MEMBER_PROFILE: &str = member_profile_sql!();

/// `JOIN` to each room `r` its state events `c` of these types with an empty key. The index gives
/// each of them at once; asked for all types together it goes through the state of the whole
/// room, with an entry for every member.
fn join_state(join: &str, types: &[&str]) -> String {
    let types: Vec<_> = types.iter().map(|ty| format!("ROW('{ty}')")).collect();
    let types = types.join(",");
    format!(
        "CROSS JOIN (VALUES {types}) wanted_state (event_type)
         {join} current_state_events c ON c.room_pk=r.id
            AND c.type_hash=UNHEX(SHA2(wanted_state.event_type,256))
            AND c.event_type=CAST(wanted_state.event_type AS BINARY)
            AND c.key_hash=UNHEX(SHA2('',256)) AND c.state_key=''"
    )
}

/// Translate the PostgreSQL backslash escape to an explicit SQL LIKE escape;
/// retain '%' and '_' wildcards, including the final '%' escaped by a trailing '\'.
pub(super) fn search_pattern(term: &str) -> String {
    let source = format!("%{term}%");
    let mut chars = source.chars();
    let mut result = String::new();
    let mut last_wildcard = false;
    while let Some(c) = chars.next() {
        if c == '%' {
            if !last_wildcard {
                result.push('%');
            }
            last_wildcard = true;
        } else {
            last_wildcard = false;
            if c == '\\' {
                let literal = chars.next().unwrap_or('\\');
                if matches!(literal, '%' | '_' | '=') {
                    result.push('=');
                }
                result.push(literal);
            } else {
                if c == '=' {
                    result.push('=');
                }
                result.push(c);
            }
        }
    }
    result
}

fn decode_ids(ids: Vec<String>) -> Result<Vec<OwnedRoomId>> {
    let mut rooms: Vec<_> = ids
        .into_iter()
        .map(|id| OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(format!("room id: {e}"))))
        .collect::<Result<_>>()?;
    rooms.sort_unstable();
    Ok(rooms)
}

type Bounds = (i64, Option<i64>, Option<i64>, Option<i64>);

/// Of a member: the position, the room, the user, their name and their picture.
type MemberRow = (i64, String, String, Option<String>, Option<String>);

impl MySqlStore {
    pub async fn list_public_rooms(&self, limit: i64, offset: i64) -> Result<Vec<RoomInfo>> {
        Ok(self.room_page(true, None, limit, offset).await?.0)
    }

    pub async fn list_rooms(
        &self,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        self.room_page(false, search, limit, offset).await
    }

    async fn room_page(
        &self,
        public: bool,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)> {
        if limit < 0 || offset < 0 {
            return Err(Error::Refused("negative room page limit or offset".into()));
        }
        let pattern = search.map(search_pattern);
        let direction = if public { "ASC" } else { "DESC" };
        let mut tx = self.pool.begin().await?;
        // A MySQL filesort on LONGBLOB only compares max_sort_length bytes.
        // Pull the touched timestamp groups, including the two boundary ties,
        // and compare their full room IDs before taking the requested page.
        let bounds = format!("WITH groups_by_time AS (
              SELECT r.created_ts, COUNT(*) AS n,
                     CAST(SUM(COUNT(*)) OVER (ORDER BY r.created_ts {direction}) AS SIGNED) AS ending
              {FILTER} GROUP BY r.created_ts
            ), spanned AS (
              SELECT *, ending>? AND ending-n<? AS in_page FROM groups_by_time
            ) SELECT COALESCE(MAX(ending),0),
              MIN(CASE WHEN in_page THEN created_ts END), MAX(CASE WHEN in_page THEN created_ts END),
              MIN(CASE WHEN in_page THEN ending-n END) FROM spanned");
        let (total, lo, hi, preceding): Bounds = sqlx::query_as(sqlx::AssertSqlSafe(bounds))
            .bind(public)
            .bind(pattern.as_deref())
            .bind(offset)
            .bind(offset.saturating_add(limit))
            .fetch_one(&mut *tx)
            .await?;
        let (Some(lo), Some(hi), Some(preceding)) = (lo, hi, preceding) else {
            tx.commit().await?;
            return Ok((Vec::new(), total));
        };
        let sql = format!(
            "SELECT CONVERT(r.room_id USING utf8mb4) AS room_id, r.room_version,
            r.creator,r.is_public,r.created_ts {FILTER} AND r.created_ts BETWEEN ? AND ?"
        );
        let rows: Vec<RoomRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(public)
            .bind(pattern.as_deref())
            .bind(lo)
            .bind(hi)
            .fetch_all(&mut *tx)
            .await?;
        tx.commit().await?;
        let mut rooms = rows
            .into_iter()
            .map(RoomInfo::try_from)
            .collect::<Result<Vec<_>>>()?;
        rooms.sort_unstable_by(|a, b| {
            let time = a.created_ts.cmp(&b.created_ts);
            match time {
                Ordering::Equal => a.room_id.cmp(&b.room_id),
                _ if public => time,
                _ => time.reverse(),
            }
        });
        let page = rooms
            .into_iter()
            .skip(usize::try_from(offset - preceding).unwrap_or(usize::MAX))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .collect();
        Ok((page, total))
    }

    pub async fn open_rooms(&self, rooms: Option<&[OwnedRoomId]>) -> Result<Vec<OwnedRoomId>> {
        if rooms.is_some_and(<[_]>::is_empty) {
            return Ok(Vec::new());
        }
        let from = if rooms.is_some() {
            WANTED_ROOMS
        } else {
            "rooms r"
        };
        let state = join_state("JOIN", &["m.room.join_rules", "m.room.history_visibility"]);
        let sql = format!(
            "SELECT CONVERT(r.room_id USING utf8mb4), CONVERT(c.event_type USING utf8mb4), e.json
             FROM {from}
             {state}
             JOIN events e ON e.id=c.event_pk
             WHERE EXISTS (SELECT 1 FROM room_memberships m
                JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id
                WHERE m.room_pk=r.id AND CAST(m.membership AS BINARY)=_binary'join')"
        );
        let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql));
        if let Some(rooms) = rooms {
            query = query.bind(Json(rooms));
        }
        user_directory::open_rooms(query.fetch(&self.pool)).await
    }

    pub async fn directory_users(
        &self,
        rooms: &[OwnedRoomId],
        term: &str,
    ) -> Result<Vec<DirectoryUser>> {
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        // Compared as binary after folding: a collation would let more than ASCII case differ.
        // The rows are sorted here, not by the database: they hold long texts.
        let sql = format!(
            "SELECT stream_ordering, CONVERT(room_id USING utf8mb4) AS room_id,
                    CONVERT(user_id USING utf8mb4) AS user_id, display_name, avatar_url
             FROM (SELECT r.room_id, m.user_id, m.stream_ordering,
                          {MEMBER_PROFILE}
                   FROM {WANTED_ROOMS}
                   JOIN room_memberships m ON m.room_pk=r.id
                    AND CAST(m.membership AS BINARY)=_binary'join'
                   LEFT JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id) members
             CROSS JOIN (SELECT CAST(? AS BINARY) AS term) wanted
             WHERE wanted.term IS NULL
                OR LOCATE(wanted.term, CAST(LOWER(CONVERT(user_id USING utf8mb4)) AS BINARY)) > 0
                OR LOCATE(wanted.term, CAST(LOWER(display_name) AS BINARY)) > 0"
        );
        let mut rows: Vec<MemberRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(Json(rooms))
            .bind(user_directory::ascii_term(term))
            .fetch_all(&self.pool)
            .await?;
        rows.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.2.cmp(&b.2)));
        rows.into_iter()
            .map(|(_, room_id, user_id, display_name, avatar_url)| {
                DirectoryUserRow {
                    room_id,
                    user_id,
                    display_name,
                    avatar_url,
                }
                .try_into()
            })
            .collect()
    }

    pub fn everyone_in<'a>(
        &'a self,
        rooms: &'a [OwnedRoomId],
    ) -> BoxStream<'a, Result<DirectoryUser>> {
        let sql = format!(
            "SELECT STRAIGHT_JOIN CONVERT(r.room_id USING utf8mb4) AS room_id,
                    CONVERT(m.user_id USING utf8mb4) AS user_id,
                    {MEMBER_PROFILE}
             FROM {WANTED_ROOMS}
             JOIN room_memberships m ON m.room_pk=r.id
              AND CAST(m.membership AS BINARY)=_binary'join'
             LEFT JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id"
        );
        let rows = sqlx::query_as(sqlx::AssertSqlSafe(sql)).bind(Json(rooms));
        user_directory::everyone(rows.fetch(&self.pool))
    }

    pub async fn directory_members(
        &self,
        members: &[(OwnedRoomId, OwnedUserId)],
    ) -> Result<Vec<DirectoryUser>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT STRAIGHT_JOIN CONVERT(r.room_id USING utf8mb4) AS room_id,
                    CONVERT(m.user_id USING utf8mb4) AS user_id,
                    {MEMBER_PROFILE}
             FROM JSON_TABLE(?, '$[*]' COLUMNS(
                      room_id LONGTEXT CHARACTER SET utf8mb4 PATH '$[0]',
                      user_id LONGTEXT CHARACTER SET utf8mb4 PATH '$[1]')) w
             JOIN rooms r ON r.room_hash=UNHEX(SHA2(CAST(w.room_id AS BINARY),256))
              AND r.room_id=CAST(w.room_id AS BINARY)
             JOIN room_memberships m ON m.room_pk=r.id
              AND m.user_hash=UNHEX(SHA2(CAST(w.user_id AS BINARY),256))
              AND m.user_id=CAST(w.user_id AS BINARY)
              AND CAST(m.membership AS BINARY)=_binary'join'
             LEFT JOIN users u ON u.user_hash=m.user_hash AND u.user_id=m.user_id"
        );
        let rows: Vec<DirectoryUserRow> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(Json(members))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(DirectoryUser::try_from).collect()
    }

    pub async fn member_changes(
        &self,
        since: i64,
        upto: i64,
    ) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        let rows = sqlx::query_as(
            "SELECT CONVERT(r.room_id USING utf8mb4), CONVERT(e.state_key USING utf8mb4)
             FROM events e JOIN rooms r ON r.id=e.room_pk
             WHERE e.stream_ordering>? AND e.stream_ordering<=?
               AND e.event_type=_binary'm.room.member' AND e.state_key IS NOT NULL",
        )
        .bind(since)
        .bind(upto)
        .fetch_all(&self.pool)
        .await?;
        Ok(user_directory::members(rows))
    }

    pub async fn public_rooms_text(
        &self,
        rooms: Option<&[OwnedRoomId]>,
    ) -> Result<Vec<PublicRoomText>> {
        if rooms.is_some_and(<[_]>::is_empty) {
            return Ok(Vec::new());
        }
        let (from, filter) = if rooms.is_some() {
            (WANTED_ROOMS, "")
        } else {
            ("rooms r", "WHERE r.is_public")
        };
        let state = join_state(
            "LEFT JOIN",
            &[
                "m.room.name",
                "m.room.topic",
                "m.room.canonical_alias",
                "m.room.create",
            ],
        );
        let sql = format!(
            "SELECT r.created_ts, CONVERT(r.room_id USING utf8mb4),
                    CONVERT(c.event_type USING utf8mb4), e.json
             FROM {from}
             {state}
             LEFT JOIN events e ON e.id=c.event_pk
             {filter}"
        );
        let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql));
        if let Some(rooms) = rooms {
            query = query.bind(Json(rooms));
        }
        let rows: Vec<(i64, String, Option<String>, Option<String>)> =
            query.fetch_all(&self.pool).await?;
        let mut text = BTreeMap::new();
        for (ts, id, ty, event) in rows {
            let room_id =
                OwnedRoomId::try_from(id).map_err(|e| Error::Corrupt(format!("room id: {e}")))?;
            let entry = text
                .entry((ts, room_id.clone()))
                .or_insert_with(|| PublicRoomText {
                    room_id,
                    name: None,
                    topic: None,
                    alias: None,
                    room_type: None,
                });
            let (field, key) = match ty.as_deref() {
                Some("m.room.name") => (&mut entry.name, "name"),
                Some("m.room.topic") => (&mut entry.topic, "topic"),
                Some("m.room.canonical_alias") => (&mut entry.alias, "alias"),
                Some("m.room.create") => (&mut entry.room_type, "type"),
                _ => continue,
            };
            *field = event
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .and_then(|v| v.get("content")?.get(key)?.as_str().map(str::to_owned));
        }
        Ok(text.into_values().collect())
    }

    pub async fn directory_rooms(&self, rooms: &[OwnedRoomId]) -> Result<Vec<DirectoryRoom>> {
        let state = join_state("JOIN", &directory_rooms::SHOWN);
        let state: Vec<directory_rooms::ShownRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4), CONVERT(c.event_type USING utf8mb4), e.json
             FROM {WANTED_ROOMS}
             {state}
             JOIN events e ON e.id=c.event_pk"
        )))
        .bind(Json(rooms))
        .fetch_all(&self.pool)
        .await?;
        let joined: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4),
                    (SELECT COUNT(*) FROM room_memberships m WHERE m.room_pk=r.id
                        AND CAST(m.membership AS BINARY)=_binary'join')
             FROM {WANTED_ROOMS}"
        )))
        .bind(Json(rooms))
        .fetch_all(&self.pool)
        .await?;
        Ok(directory_rooms::entries(rooms, &state, &joined))
    }

    pub async fn room_kinds(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<HashMap<OwnedRoomId, RoomKind>> {
        let state = join_state("JOIN", &["m.room.create", "m.room.encryption"]);
        let rows: Vec<directory_rooms::KindRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT CONVERT(r.room_id USING utf8mb4), c.event_type=_binary'm.room.encryption', e.json
             FROM {WANTED_ROOMS}
             {state}
             LEFT JOIN events e ON e.id=c.event_pk AND c.event_type=_binary'm.room.create'"
        )))
        .bind(Json(rooms))
        .fetch_all(&self.pool)
        .await?;
        directory_rooms::kinds(rows)
    }

    pub async fn rooms_with_events(&self, since: i64, upto: i64) -> Result<Vec<OwnedRoomId>> {
        let ids=sqlx::query_scalar("SELECT CONVERT(r.room_id USING utf8mb4) FROM rooms r
            JOIN (SELECT DISTINCT room_pk FROM events WHERE stream_ordering>? AND stream_ordering<=?) changed ON changed.room_pk=r.id")
            .bind(since).bind(upto).fetch_all(&self.pool).await?;
        decode_ids(ids)
    }

    pub async fn rooms_with_state_type(&self, event_type: &str) -> Result<Vec<OwnedRoomId>> {
        let ids = sqlx::query_scalar(
            "SELECT CONVERT(r.room_id USING utf8mb4)
            FROM rooms r JOIN current_state_events c ON c.room_pk=r.id
            WHERE c.type_hash=UNHEX(SHA2(?,256)) AND c.event_type=? AND c.state_key=''",
        )
        .bind(event_type.as_bytes())
        .bind(event_type.as_bytes())
        .fetch_all(&self.pool)
        .await?;
        decode_ids(ids)
    }
}
