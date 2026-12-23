//! Public discovery metadata and paginated administrative room searches.

use std::{cmp::Ordering, collections::BTreeMap};

use ruma::OwnedRoomId;
use sqlx::types::Json;

use super::MySqlStore;
use crate::{Error, PublicRoomText, Result, RoomInfo, room_rows::RoomRow};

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
        WHERE c.room_pk=r.id AND c.event_type='m.room.name'
          AND e.json COLLATE utf8mb4_0900_as_ci LIKE options.pattern ESCAPE '='))";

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

    pub async fn public_rooms_text(
        &self,
        rooms: Option<&[OwnedRoomId]>,
    ) -> Result<Vec<PublicRoomText>> {
        if rooms.is_some_and(<[_]>::is_empty) {
            return Ok(Vec::new());
        }
        // Look each wanted room up by its hash: a list compared with every public room would be
        // read once per room, seconds for a few thousand.
        let from = if rooms.is_some() {
            "JSON_TABLE(?, '$[*]' COLUMNS(room_id LONGTEXT CHARACTER SET utf8mb4 PATH '$')) w
             JOIN rooms r ON r.room_hash=UNHEX(SHA2(CAST(w.room_id AS BINARY),256))
                         AND r.room_id=CAST(w.room_id AS BINARY)"
        } else {
            "rooms r"
        };
        let sql = format!(
            "SELECT r.created_ts, CONVERT(r.room_id USING utf8mb4),
                    CONVERT(c.event_type USING utf8mb4), e.json
             FROM {from}
             LEFT JOIN current_state_events c ON c.room_pk=r.id AND c.state_key=''
                AND c.event_type IN ('m.room.name','m.room.topic','m.room.canonical_alias')
             LEFT JOIN events e ON e.id=c.event_pk
             WHERE r.is_public"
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
                });
            let (field, key) = match ty.as_deref() {
                Some("m.room.name") => (&mut entry.name, "name"),
                Some("m.room.topic") => (&mut entry.topic, "topic"),
                Some("m.room.canonical_alias") => (&mut entry.alias, "alias"),
                _ => continue,
            };
            *field = event
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .and_then(|v| v.get("content")?.get(key)?.as_str().map(str::to_owned));
        }
        Ok(text.into_values().collect())
    }

    pub async fn rooms_with_state_changes(
        &self,
        since: i64,
        upto: i64,
    ) -> Result<Vec<OwnedRoomId>> {
        let ids=sqlx::query_scalar("SELECT CONVERT(r.room_id USING utf8mb4) FROM rooms r
            JOIN (SELECT DISTINCT room_pk FROM events WHERE stream_ordering>? AND stream_ordering<=?
            AND (state_key IS NOT NULL OR event_type='m.room.redaction')) changed ON changed.room_pk=r.id")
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
