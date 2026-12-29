//! Filtered search over positional word postings and opt-in substring text.

use ruma::{OwnedEventId, OwnedRoomId};
use sqlx::{FromRow, MySql, QueryBuilder, Row, mysql::MySqlRow, types::Json};

use super::{MySqlStore, events::EVENT_COLUMNS, search_words};
use crate::{
    Result, SearchFilter, SearchHit, SearchMode, SearchQuery, account_rows::SENT_BEFORE_ERASURE,
    parse_ids, postgres::EventRow, types::substring_terms,
};

#[cfg(test)]
mod tests;

/// A word that occurs this often in all rooms together is common.
const COMMON: i64 = 10_000;

impl MySqlStore {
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
            if let Some(rank) = row.try_get::<Option<f64>, _>("score")? {
                hits.push(SearchHit {
                    event: EventRow::from_row(&row)?.try_into()?,
                    rank,
                });
            }
        }
        Ok((hits, usize::try_from(total).unwrap_or(usize::MAX)))
    }

    /// The IDs of the events on the page that `search_events` gives, in its order.
    pub async fn search_event_ids(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<Vec<OwnedEventId>> {
        let column = "CONVERT(e.event_id USING utf8mb4) AS event_id";
        let rows = self.search_rows(room_ids, query, column).await?;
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
    ) -> Result<Vec<MySqlRow>> {
        if room_ids.is_empty() {
            return Ok(vec![]);
        }
        let without_words = query.term.trim().is_empty();
        let groups = if query.mode == SearchMode::Substring {
            Vec::new()
        } else {
            search_words::parse(query.term)
        };
        let patterns: Vec<_> = if query.mode == SearchMode::Word {
            Vec::new()
        } else {
            substring_terms(query.term, query.min_length)
                .into_iter()
                .take(8)
                .collect()
        };
        if !without_words && groups.is_empty() && patterns.is_empty() {
            return Ok(vec![]);
        }

        // The index of words is the shorter way to what is rare, also in rooms with many messages.
        // For what is common everywhere the messages of the rooms are read, which may be few.
        let mut rare = None;
        if patterns.is_empty()
            && let Some(words) = search_words::needed(&groups)
            && (1..=1000).contains(&words.len())
        {
            let mut sql = QueryBuilder::<MySql>::new(
                "SELECT COUNT(*) FROM (SELECT 1 FROM event_search_terms t WHERE t.term_hash IN (",
            );
            hashes(&mut sql, &words);
            sql.push(") LIMIT ").push_bind(COMMON).push(") found");
            let found: i64 = sql.build_query_scalar().fetch_one(&self.pool).await?;
            rare = (found < COMMON).then_some(words);
        }

        // Match, count, and page from one committed statement snapshot. The
        // working rows contain only identifiers, positions, flags, and scores.
        let mut sql = QueryBuilder::<MySql>::new(
            "WITH allowed_rooms AS (
              SELECT DISTINCT r.id FROM JSON_TABLE(",
        );
        sql.push_bind(Json(room_ids))
            .push(", '$[*]' COLUMNS(name LONGTEXT CHARACTER SET utf8mb4 PATH '$')) requested
               JOIN rooms r ON r.room_hash=UNHEX(SHA2(CAST(requested.name AS BINARY),256))
                           AND r.room_id=CAST(requested.name AS BINARY)
           ), event_scope AS (SELECT e.id AS event_pk, e.stream_ordering AS so, e.origin_server_ts AS ts, ");
        if patterns.is_empty() {
            sql.push("FALSE");
        } else {
            sql.push("s.value IS NOT NULL");
            for pattern in &patterns {
                // Both operands use lowercase UTF-8 bytes: %, _, backslashes,
                // accents and punctuation remain literal.
                sql.push(" AND LOCATE(CAST(LOWER(CONVERT(")
                    .push_bind(pattern)
                    .push(" USING utf8mb4)) AS BINARY), CAST(LOWER(s.value) AS BINARY))>0");
            }
        }
        // Only what the timeline shows: state that came along with a join can not be opened.
        sql.push(
            " AS substring_hit FROM allowed_rooms a JOIN events e ON e.room_pk=a.id
                  JOIN event_search s ON s.event_pk=e.id
                  WHERE NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier
                    AND e.original_json IS NULL",
        );
        // The text of an edit is that of its message, and goes with it.
        sql.push(
            " AND NOT EXISTS (SELECT 1 FROM event_relations edit
                JOIN events edited ON edited.event_hash=edit.target_hash AND edited.event_id=edit.target_id
               WHERE edit.event_pk=e.id AND edit.relation_type='m.replace'
                 AND edited.original_json IS NOT NULL
                 AND edited.room_pk=e.room_pk AND edited.sender=e.sender)",
        );
        filters(&mut sql, query.filter);
        if let Some(words) = rare {
            sql.push(
                " AND e.id IN (SELECT t.event_pk FROM event_search_terms t WHERE t.term_hash IN (",
            );
            hashes(&mut sql, &words);
            sql.push("))");
        }
        sql.push("), ");
        if groups.is_empty() {
            sql.push("matches AS (SELECT event_pk,so,ts,0 AS relevance FROM event_scope");
            if !without_words {
                sql.push(" WHERE substring_hit");
            }
        } else {
            word_matches(&mut sql, &groups);
            sql.push(
                ", matches AS (SELECT s.event_pk,s.so,s.ts,COALESCE(w.score,0) AS relevance
                       FROM event_scope s LEFT JOIN word_scores w ON w.event_pk=s.event_pk
                      WHERE w.event_pk IS NOT NULL OR s.substring_hit",
            );
        }
        let order = if without_words || query.order_recent {
            "ts DESC, so DESC"
        } else {
            "relevance DESC, so DESC"
        };
        sql.push("), page AS (SELECT * FROM matches ORDER BY ")
            .push(order)
            .push(" LIMIT ")
            .push_bind(u64::try_from(query.limit).unwrap_or(u64::MAX))
            .push(" OFFSET ")
            .push_bind(u64::try_from(query.offset).unwrap_or(u64::MAX))
            .push(") SELECT ")
            .push(columns)
            .push(
                ", CAST(page.relevance AS DOUBLE) AS score,total.n
                   FROM (SELECT COUNT(*) AS n FROM matches) total LEFT JOIN page ON TRUE
                   LEFT JOIN events e ON e.id=page.event_pk LEFT JOIN rooms r ON r.id=e.room_pk
                   ORDER BY ",
            )
            .push(order);
        Ok(sql.build().fetch_all(&self.pool).await?)
    }
}

fn filters(sql: &mut QueryBuilder<MySql>, f: &SearchFilter) {
    for (column, values) in [
        (" AND e.event_type IN (", f.key_types.as_deref()),
        (" AND e.event_type IN (", f.types.as_deref()),
        (" AND e.sender IN (", f.senders.as_deref()),
        (
            " AND e.event_type NOT IN (",
            (!f.not_types.is_empty()).then_some(f.not_types.as_slice()),
        ),
        (
            " AND e.sender NOT IN (",
            (!f.not_senders.is_empty()).then_some(f.not_senders.as_slice()),
        ),
        (
            " AND e.event_type='m.room.message' AND s.msgtype IN (",
            f.msgtypes.as_deref(),
        ),
    ] {
        if let Some(values) = values {
            sql.push(column);
            value_list(sql, values);
            sql.push(")");
        }
    }
    if !f.ignored.is_empty() {
        sql.push(" AND (e.state_key IS NOT NULL OR e.sender NOT IN (");
        value_list(sql, &f.ignored);
        sql.push("))");
    }
    if !f.erased.is_empty() {
        sql.push(" AND NOT EXISTS (SELECT 1 FROM JSON_TABLE(")
            .push_bind(Json(&f.erased))
            .push(", '$[*]' COLUMNS(room LONGTEXT CHARACTER SET utf8mb4 PATH '$.room',
                               sender LONGTEXT CHARACTER SET utf8mb4 PATH '$.sender',
                               at BIGINT PATH '$.at', ts BIGINT PATH '$.ts')) x
                    JOIN rooms erased_room ON erased_room.room_hash=UNHEX(SHA2(CAST(x.room AS BINARY),256))
                                     AND erased_room.room_id=CAST(x.room AS BINARY)
                   WHERE e.room_pk=erased_room.id AND e.sender=CAST(x.sender AS BINARY) AND ")
            .push(SENT_BEFORE_ERASURE)
            .push(")");
    }
    if !f.parts.is_empty() {
        sql.push(" AND NOT EXISTS (SELECT 1 FROM JSON_TABLE(")
            .push_bind(Json(&f.parts))
            .push(
                ", '$[*]' COLUMNS(room LONGTEXT CHARACTER SET utf8mb4 PATH '$.room',
                               since BIGINT PATH '$.first', until BIGINT PATH '$.last')) x
                    JOIN rooms part ON part.room_hash=UNHEX(SHA2(CAST(x.room AS BINARY),256))
                              AND part.room_id=CAST(x.room AS BINARY)
                   WHERE e.room_pk=part.id AND e.stream_ordering NOT BETWEEN x.since AND x.until)",
            );
    }
    if let Some(seen) = &f.seen {
        sql.push(" AND (e.room_pk NOT IN (SELECT known.id FROM JSON_TABLE(")
            .push_bind(Json(&seen.rooms))
            .push(
                ", '$[*]' COLUMNS(name LONGTEXT CHARACTER SET utf8mb4 PATH '$')) x
                    JOIN rooms known ON known.room_hash=UNHEX(SHA2(CAST(x.name AS BINARY),256))
                              AND known.room_id=CAST(x.name AS BINARY))
                  OR e.stream_ordering IN (SELECT x.at FROM JSON_TABLE(",
            )
            .push_bind(Json(&seen.at))
            .push(", '$[*]' COLUMNS(at BIGINT PATH '$')) x))");
    }
    if let Some(after) = f.after {
        sql.push(" AND e.origin_server_ts>=").push_bind(after);
    }
    if let Some(before) = f.before {
        sql.push(" AND e.origin_server_ts<").push_bind(before);
    }
    if let Some(has_url) = f.contains_url {
        sql.push(" AND s.has_url=").push_bind(has_url);
    }
    if let Some(has_link) = f.contains_link {
        sql.push(" AND s.has_link=").push_bind(has_link);
    }
}

fn hashes(sql: &mut QueryBuilder<MySql>, words: &[&str]) {
    let mut list = sql.separated(",");
    for word in words {
        list.push("UNHEX(SHA2(")
            .push_bind_unseparated(word.as_bytes().to_vec())
            .push_unseparated(",256))");
    }
}

fn value_list(sql: &mut QueryBuilder<MySql>, values: &[String]) {
    sql.push("SELECT CAST(x.v AS BINARY) FROM JSON_TABLE(")
        .push_bind(Json(values))
        .push(", '$[*]' COLUMNS(v LONGTEXT CHARACTER SET utf8mb4 PATH '$')) x");
}

fn word_matches(sql: &mut QueryBuilder<MySql>, groups: &[search_words::Group]) {
    // All terms of a phrase occur in sequence iff each position minus its
    // query offset gives the same start. Group by that start, so repeated terms
    // and overlapping occurrences work without a join per query token.
    sql.push("query_words AS (
        SELECT g.*, UNHEX(SHA2(CAST(g.token AS BINARY),256)) AS digest FROM JSON_TABLE(")
        .push_bind(Json(groups)).push(", '$[*]' COLUMNS (
            group_no FOR ORDINALITY, wanted BIGINT PATH '$.required',
            NESTED PATH '$.clauses[*]' COLUMNS (
              clause_no FOR ORDINALITY, veto BOOLEAN PATH '$.negative', phrase_len BIGINT PATH '$.length',
              NESTED PATH '$.terms[*]' COLUMNS (
                term_no FOR ORDINALITY, token LONGTEXT CHARACTER SET utf8mb4 PATH '$')))) g
    ), phrase_starts AS (
        SELECT t.event_pk,q.group_no,q.wanted,q.clause_no,q.veto
        FROM query_words q JOIN event_search_terms t ON t.term_hash=q.digest
        JOIN event_scope s ON s.event_pk=t.event_pk
        GROUP BY t.event_pk,q.group_no,q.wanted,q.clause_no,q.veto,q.phrase_len,
                 t.position-CAST(q.term_no AS SIGNED)
        HAVING COUNT(*)=q.phrase_len
    ), clause_hits AS (
        SELECT event_pk,group_no,wanted,clause_no,veto,COUNT(*) AS frequency
          FROM phrase_starts GROUP BY event_pk,group_no,wanted,clause_no,veto
    ), group_hits AS (
        SELECT event_pk,group_no,wanted,SUM(NOT veto) AS positives,SUM(veto) AS negatives,
               SUM(IF(veto,0,frequency)) AS frequency
          FROM clause_hits GROUP BY event_pk,group_no,wanted
    ), word_scores AS (
        SELECT event_pk, MAX(frequency) AS score FROM (
            SELECT event_pk,frequency FROM group_hits WHERE positives=wanted AND negatives=0");
    if groups.iter().any(search_words::Group::negative_only) {
        sql.push(" UNION ALL SELECT s.event_pk,0 FROM event_scope s
            WHERE EXISTS (SELECT 1 FROM query_words q WHERE q.wanted=0 AND NOT EXISTS (
                 SELECT 1 FROM group_hits h WHERE h.event_pk=s.event_pk AND h.group_no=q.group_no))");
    }
    sql.push(") matched_groups GROUP BY event_pk)");
}
