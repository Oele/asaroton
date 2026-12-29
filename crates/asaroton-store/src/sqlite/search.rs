//! Filtered, paginated Matrix event search over the SQLite FTS5 index.

use ruma::{OwnedEventId, OwnedRoomId};
use sqlx::{FromRow, QueryBuilder, Row, Sqlite, sqlite::SqliteRow, types::Json};

use super::SqliteStore;
use crate::postgres::{EVENT_COLUMNS, EventRow};
use crate::{
    Result, SearchHit, SearchMode, SearchQuery, StoredEvent,
    account_rows::SENT_BEFORE_ERASURE,
    parse_ids,
    types::{SEARCH_LINK_PATTERN, SEARCH_STOP_WORDS, substring_terms},
};

// Edits show the replacement content for body and msgtype; contains_url
// tests the top-level content just as the client API requires.
const SHOWN: &str = r#"CASE WHEN json_extract(e.json,'$.content."m.relates_to".rel_type')='m.replace'
    AND json_type(e.json,'$.content."m.new_content"')='object'
    THEN '$.content."m.new_content"' ELSE '$.content' END"#;

#[derive(Default)]
struct WordGroup {
    positive: Vec<String>,
    negative: Vec<String>,
}

#[derive(Default)]
struct WordSearch {
    matches: Vec<String>,
    excluded: Vec<String>,
}

impl WordSearch {
    fn add_group(&mut self, group: &WordGroup) {
        let positive = group.positive.join(" ");
        let negative = group.negative.join(" OR ");
        match (positive.is_empty(), negative.is_empty()) {
            (false, true) => self.matches.push(format!("({positive})")),
            (false, false) => self
                .matches
                .push(format!("(({positive}) NOT ({negative}))")),
            // "-a -b OR -c" matches the complement of "(a OR b) AND c".
            (true, false) => self.excluded.push(format!("({negative})")),
            (true, true) => {}
        }
    }

    fn parse(term: &str) -> Self {
        let mut result = Self::default();
        let mut group = WordGroup::default();
        let mut chars = term.chars().peekable();
        while let Some(c) = chars.next() {
            if c.is_whitespace() {
                continue;
            }
            let negative = c == '-';
            let first = if negative { chars.next() } else { Some(c) };
            let Some(first) = first else {
                break;
            };
            let phrase = first == '"';
            let mut raw = String::new();
            if phrase {
                raw.extend(chars.by_ref().take_while(|c| *c != '"'));
            } else {
                raw.push(first);
                while chars
                    .peek()
                    .is_some_and(|c| !c.is_whitespace() && *c != '"')
                {
                    if let Some(c) = chars.next() {
                        raw.push(c);
                    }
                }
            }
            if !phrase && !negative && raw.eq_ignore_ascii_case("OR") {
                result.add_group(&group);
                group.positive.clear();
                group.negative.clear();
                continue;
            }

            // Only literal words are placed inside the FTS expression. Column filters,
            // prefix operators and punctuation in raw Matrix text carry no SQL/FTS syntax.
            let words: Vec<_> = raw
                .split(|c: char| !c.is_alphanumeric())
                .filter(|s| !s.is_empty())
                .collect();
            let significant = |w: &&str| {
                !SEARCH_STOP_WORDS
                    .split_ascii_whitespace()
                    .any(|s| w.eq_ignore_ascii_case(s))
            };
            let out = if negative {
                &mut group.negative
            } else {
                &mut group.positive
            };
            if phrase && words.iter().any(significant) {
                out.push(format!("\"{}\"", words.join(" ")));
            } else if !phrase {
                out.extend(
                    words
                        .iter()
                        .filter(|w| significant(w))
                        .map(|w| format!("\"{w}\"")),
                );
            }
        }
        result.add_group(&group);
        result
    }
}

impl SqliteStore {
    pub async fn search_events(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<(Vec<SearchHit>, usize)> {
        let rows = self.search_rows(room_ids, query, EVENT_COLUMNS).await?;
        let mut hits = Vec::new();
        let mut total = 0;
        for row in rows {
            total = row.try_get::<i64, _>("n")?;
            if let Some(rank) = row.try_get::<Option<f64>, _>("relevance")? {
                hits.push(SearchHit {
                    event: StoredEvent::try_from(EventRow::from_row(&row)?)?,
                    rank,
                });
            }
        }
        Ok((hits, usize::try_from(total).unwrap_or(0)))
    }

    /// The IDs of the events on the page that `search_events` gives, in its order.
    pub async fn search_event_ids(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<Vec<OwnedEventId>> {
        let rows = self.search_rows(room_ids, query, "e.event_id").await?;
        let ids = rows.iter().map(|row| row.try_get("event_id"));
        let ids: Vec<Option<String>> = ids.collect::<Result<_, sqlx::Error>>()?;
        Ok(parse_ids(ids.into_iter().flatten().collect()))
    }

    /// The page with these columns of the events, their rank and how many there are in all: one
    /// row without an event if the page is empty.
    async fn search_rows(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
        columns: &str,
    ) -> Result<Vec<SqliteRow>> {
        if room_ids.is_empty() {
            return Ok(vec![]);
        }
        let no_term = query.term.trim().is_empty();
        let word = if query.mode != SearchMode::Substring && !no_term {
            WordSearch::parse(query.term)
        } else {
            WordSearch::default()
        };
        let patterns: Vec<_> = if query.mode != SearchMode::Word && !no_term {
            substring_terms(query.term, query.min_length)
                .iter()
                .take(8)
                .map(|term| format!("(?i){}", regex::escape(term)))
                .collect()
        } else {
            vec![]
        };
        let has_word = !word.matches.is_empty();
        let has_exclusions = !word.excluded.is_empty();
        if !no_term && !has_word && !has_exclusions && patterns.is_empty() {
            return Ok(vec![]);
        }

        let mut sql =
            QueryBuilder::<Sqlite>::new("WITH allowed_rooms AS (SELECT value FROM json_each(");
        sql.push_bind(Json(room_ids)).push(")), ");
        if has_word {
            // Restrict the materialized ranking to the caller's rooms.
            sql.push(
                "word_matches AS MATERIALIZED (SELECT f.rowid, -f.rank AS score
                      FROM event_search_fts f JOIN event_search m ON m.stream_ordering = f.rowid
                      WHERE m.room_id IN allowed_rooms AND event_search_fts MATCH ",
            )
            .push_bind(word.matches.join(" OR "))
            .push("), ");
        }
        if has_exclusions {
            sql.push(
                "word_exclusions AS (SELECT f.rowid
                      FROM event_search_fts f JOIN event_search m ON m.stream_ordering = f.rowid
                      WHERE m.room_id IN allowed_rooms AND event_search_fts MATCH ",
            )
            .push_bind(word.excluded.join(" AND "))
            .push("), ");
        }
        let rank = if has_word {
            "COALESCE(w.score, 0.0)"
        } else {
            "0.0"
        };
        sql.push("matches AS MATERIALIZED (SELECT s.stream_ordering AS so, s.origin_server_ts AS ts, ")
            .push(rank).push(" AS relevance FROM event_search s JOIN events e ON e.stream_ordering = s.stream_ordering ");
        if has_word {
            if has_exclusions || !patterns.is_empty() {
                sql.push("LEFT ");
            }
            sql.push("JOIN word_matches w ON w.rowid = s.stream_ordering ");
        }
        // Only what the timeline shows: state that came along with a join can not be opened.
        sql.push("WHERE s.room_id IN allowed_rooms AND NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier AND e.original_json IS NULL");
        // The text of an edit is that of its message, and goes with it.
        sql.push(
            " AND NOT (e.relation_type IS 'm.replace' AND EXISTS (
                SELECT 1 FROM events edited WHERE edited.event_id = e.relation_target
                   AND edited.original_json IS NOT NULL
                   AND edited.room_id = e.room_id AND edited.sender = e.sender))",
        );
        if has_exclusions || !patterns.is_empty() {
            sql.push(" AND (");
            if has_word {
                sql.push("w.rowid IS NOT NULL OR ");
            }
            if has_exclusions {
                sql.push("s.stream_ordering NOT IN (SELECT rowid FROM word_exclusions)");
                if !patterns.is_empty() {
                    sql.push(" OR ");
                }
            }
            if !patterns.is_empty() {
                sql.push("(s.value IS NOT NULL");
                for pattern in patterns {
                    sql.push(" AND s.value REGEXP ").push_bind(pattern);
                }
                sql.push(")");
            }
            sql.push(")");
        }

        let f = query.filter;
        for (predicate, values) in [
            ("e.event_type IN", f.key_types.as_deref()),
            ("e.event_type IN", f.types.as_deref()),
            ("e.sender IN", f.senders.as_deref()),
            (
                "e.event_type NOT IN",
                (!f.not_types.is_empty()).then_some(f.not_types.as_slice()),
            ),
            (
                "e.sender NOT IN",
                (!f.not_senders.is_empty()).then_some(f.not_senders.as_slice()),
            ),
        ] {
            if let Some(values) = values {
                sql.push(" AND ")
                    .push(predicate)
                    .push(" (SELECT value FROM json_each(")
                    .push_bind(Json(values))
                    .push("))");
            }
        }
        if !f.ignored.is_empty() {
            sql.push(
                " AND (e.state_key IS NOT NULL OR e.sender NOT IN (SELECT value FROM json_each(",
            )
            .push_bind(Json(&f.ignored))
            .push(")))");
        }
        if !f.erased.is_empty() {
            sql.push(
                " AND NOT EXISTS (SELECT 1 FROM (SELECT value->>'room' AS room,
                        value->>'sender' AS sender, value->>'at' AS at, value->>'ts' AS ts
                    FROM json_each(",
            )
            .push_bind(Json(&f.erased))
            .push(")) x WHERE x.room = e.room_id AND x.sender = e.sender AND ")
            .push(SENT_BEFORE_ERASURE)
            .push(")");
        }
        if !f.parts.is_empty() {
            sql.push(" AND NOT EXISTS (SELECT 1 FROM json_each(")
                .push_bind(Json(&f.parts))
                .push(
                    ") x WHERE x.value->>'room' = e.room_id AND e.stream_ordering
                        NOT BETWEEN x.value->>'first' AND x.value->>'last')",
                );
        }
        if let Some(seen) = &f.seen {
            sql.push(" AND (s.room_id NOT IN (SELECT value FROM json_each(")
                .push_bind(Json(&seen.rooms))
                .push(")) OR s.stream_ordering IN (SELECT value FROM json_each(")
                .push_bind(Json(&seen.at))
                .push(")))");
        }
        if let Some(after) = f.after {
            sql.push(" AND s.origin_server_ts >= ").push_bind(after);
        }
        if let Some(before) = f.before {
            sql.push(" AND s.origin_server_ts < ").push_bind(before);
        }
        if let Some(want) = f.contains_url {
            sql.push(" AND (json_type(e.json,'$.content.url') IS NOT NULL) = ")
                .push_bind(want);
        }
        if let Some(types) = &f.msgtypes {
            sql.push(" AND e.event_type = 'm.room.message' AND json_extract(e.json, (")
                .push(SHOWN)
                .push(") || '.msgtype') IN (SELECT value FROM json_each(")
                .push_bind(Json(types))
                .push("))");
        }
        if let Some(want) = f.contains_link {
            sql.push(" AND (COALESCE(CAST(json_extract(e.json, (")
                .push(SHOWN)
                .push(") || '.body') AS TEXT), '') REGEXP ")
                .push_bind(SEARCH_LINK_PATTERN)
                .push(") = ")
                .push_bind(want);
        }

        // Materialize the filtered IDs once. The LEFT JOIN keeps the real total
        // on an empty page, and concurrent writes cannot change it between reads.
        let order = if query.order_recent || no_term {
            "ts DESC, so DESC"
        } else {
            "relevance DESC, so DESC"
        };
        sql.push("), page AS (SELECT * FROM matches ORDER BY ")
            .push(order)
            .push(" LIMIT ")
            .push_bind(i64::try_from(query.limit).unwrap_or(i64::MAX))
            .push(" OFFSET ")
            .push_bind(i64::try_from(query.offset).unwrap_or(i64::MAX))
            .push(") SELECT ")
            .push(columns)
            .push(
                ", page.relevance, total.n
              FROM (SELECT count(*) AS n FROM matches) total LEFT JOIN page ON TRUE
              LEFT JOIN events e ON e.stream_ordering = page.so LEFT JOIN rooms r USING (room_id)
              ORDER BY ",
            )
            .push(order);
        Ok(sql.build().fetch_all(&self.readers).await?)
    }
}
