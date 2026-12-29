//! Filtered, paginated search over the words and the plain text of messages, names and topics.

use ruma::OwnedRoomId;
use sqlx::{Row, postgres::PgRow};

use super::{PostgresStore, strings};
use crate::{
    ErasedSender, Result, RoomPart, SearchMode, SearchQuery, account_rows::SENT_BEFORE_ERASURE,
    types::substring_terms,
};

/// A link in a message body, as smalt's clients show links (so a link filter agrees with
/// what the client shows): an http(s) URL (the scheme and the first character of a host), or
/// an address written from `www.` on with a dot after it (`www.example.org`, `www.example.org/a`)
/// that is not part of another word or address (`awww.example.org`, `mail@www.example.org`).
/// Bare names (`example.org`) are not links: that would need a list of top-level domains.
const LINK_PATTERN: &str = concat!(
    r#"https?://[^][:space:]/?#.,;:!"'()<>[]"#,
    r#"|(?<![A-Za-z0-9_.@/:-])www\.[^[:space:]<>"'.]+\.[^[:space:]<>"']+"#
);

/// The bind parameters of a dynamically built search query, numbered in the order pushed.
#[derive(Default)]
struct SearchArgs(Vec<SearchArg>);

enum SearchArg {
    Texts(Vec<String>),
    Text(String),
    Int(i64),
}

impl SearchArgs {
    fn push(&mut self, arg: SearchArg) -> String {
        self.0.push(arg);
        format!("${}", self.0.len())
    }
    fn texts(&mut self, v: Vec<String>) -> String {
        self.push(SearchArg::Texts(v))
    }
    fn text(&mut self, v: &str) -> String {
        self.push(SearchArg::Text(v.to_owned()))
    }
    fn int(&mut self, v: i64) -> String {
        self.push(SearchArg::Int(v))
    }
    fn bind<'q>(
        &'q self,
        mut q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
        for a in &self.0 {
            q = match a {
                SearchArg::Texts(v) => q.bind(v),
                SearchArg::Text(v) => q.bind(v),
                SearchArg::Int(v) => q.bind(*v),
            };
        }
        q
    }
}

/// Escapes `LIKE` metacharacters (the pattern uses `ESCAPE '\\'`).
fn like_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

impl PostgresStore {
    /// These columns of the events that a search finds (`e`, with their room as `r`) and their
    /// `rank`, in its order; and how many there are in all, if the query asks for that.
    pub(super) async fn search_rows(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
        columns: &str,
    ) -> Result<(Vec<PgRow>, usize)> {
        if room_ids.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let SearchQuery {
            term,
            mode,
            min_length,
            order_recent,
            offset,
            limit,
            counted,
            filter,
        } = *query;
        // Substring terms: whitespace-separated, quoted phrases kept whole, short ones dropped.
        let patterns: Vec<String> = match mode {
            SearchMode::Word => Vec::new(),
            SearchMode::Substring | SearchMode::Both => substring_terms(term, min_length)
                .into_iter()
                .take(8)
                .map(|t| format!("%{}%", like_escape(&t)))
                .collect(),
        };
        // No words (`net.oele.search_without_words`): no condition on the text, only the filter,
        // newest first. The API lets this through only with a filter that narrows the results.
        let without_words = term.trim().is_empty();
        let patterns = if without_words { Vec::new() } else { patterns };
        let word = !without_words
            && match mode {
                SearchMode::Substring => false,
                SearchMode::Word | SearchMode::Both => true,
            };
        if !without_words && !word && patterns.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let mut args = SearchArgs::default();
        let mut conds = vec![
            format!("s.room_id = ANY({})", args.texts(strings(room_ids))),
            // Only what the timeline shows: state that came along with a join can not be opened.
            "NOT e.rejected AND NOT e.soft_failed AND NOT e.outlier".to_owned(),
            // The text of an edit is that of its message, and goes with it.
            "NOT EXISTS (SELECT 1 FROM event_relations edit
                           JOIN events edited ON edited.event_id = edit.relates_to
                          WHERE edit.event_id = e.event_id AND edit.rel_type = 'm.replace'
                            AND edited.original_json IS NOT NULL
                            AND edited.room_id = e.room_id AND edited.sender = e.sender)"
                .to_owned(),
        ];
        let mut matching: Vec<String> = Vec::new();
        let mut rank = "0::real".to_owned();
        if word {
            let t = args.text(term);
            matching.push(format!("s.vector @@ websearch_to_tsquery('english', {t})"));
            rank = format!("ts_rank(s.vector, websearch_to_tsquery('english', {t}))");
        }
        if !patterns.is_empty() {
            let subs: Vec<String> = patterns
                .iter()
                .map(|p| format!("s.value ILIKE {} ESCAPE '\\'", args.text(p)))
                .collect();
            matching.push(format!("({})", subs.join(" AND ")));
        }
        if !matching.is_empty() {
            conds.push(format!("({})", matching.join(" OR ")));
        }
        if let Some(types) = &filter.key_types {
            conds.push(format!("e.event_type = ANY({})", args.texts(types.clone())));
        }
        // The filters are conditions of the query, before ORDER BY, OFFSET and LIMIT, so the
        // count, the pages and the next batch all describe the filtered set.
        if let Some(senders) = &filter.senders {
            conds.push(format!("e.sender = ANY({})", args.texts(senders.clone())));
        }
        if !filter.not_senders.is_empty() {
            conds.push(format!(
                "NOT (e.sender = ANY({}))",
                args.texts(filter.not_senders.clone())
            ));
        }
        if !filter.ignored.is_empty() {
            conds.push(format!(
                "NOT (e.state_key IS NULL AND e.sender = ANY({}))",
                args.texts(filter.ignored.clone())
            ));
        }
        if !filter.erased.is_empty() {
            let texts = |of: fn(&ErasedSender) -> String| filter.erased.iter().map(of).collect();
            conds.push(format!(
                "NOT EXISTS (SELECT 1 FROM unnest({}::text[], {}::text[], {}::text[]::bigint[],
                        {}::text[]::bigint[]) AS x(room, sender, at, ts)
                     WHERE x.room = e.room_id AND x.sender = e.sender AND {})",
                args.texts(texts(|x| x.room.clone())),
                args.texts(texts(|x| x.sender.clone())),
                args.texts(texts(|x| x.at.to_string())),
                args.texts(texts(|x| x.ts.to_string())),
                SENT_BEFORE_ERASURE
            ));
        }
        if !filter.parts.is_empty() {
            let texts = |of: fn(&RoomPart) -> String| filter.parts.iter().map(of).collect();
            conds.push(format!(
                "NOT EXISTS (SELECT 1 FROM unnest({}::text[], {}::text[]::bigint[],
                        {}::text[]::bigint[]) AS x(room, since, until)
                     WHERE x.room = e.room_id
                       AND e.stream_ordering NOT BETWEEN x.since AND x.until)",
                args.texts(texts(|x| x.room.clone())),
                args.texts(texts(|x| x.first.to_string())),
                args.texts(texts(|x| x.last.to_string())),
            ));
        }
        if let Some(seen) = &filter.seen {
            let at: Vec<String> = seen.at.iter().map(ToString::to_string).collect();
            conds.push(format!(
                "(NOT (s.room_id = ANY({})) OR e.stream_ordering = ANY({}::text[]::bigint[]))",
                args.texts(strings(&seen.rooms)),
                args.texts(at),
            ));
        }
        if let Some(types) = &filter.types {
            conds.push(format!("e.event_type = ANY({})", args.texts(types.clone())));
        }
        if !filter.not_types.is_empty() {
            conds.push(format!(
                "NOT (e.event_type = ANY({}))",
                args.texts(filter.not_types.clone())
            ));
        }
        if let Some(after) = filter.after {
            conds.push(format!("s.origin_server_ts >= {}", args.int(after)));
        }
        if let Some(before) = filter.before {
            conds.push(format!("s.origin_server_ts < {}", args.int(before)));
        }
        // Content filters read the event's content once per candidate row. An edit counts with
        // its `m.new_content` (its msgtype and body), as the message it shows. jsonb refuses the
        // escape `\u0000`, which a remote event may carry (tracker issue 67); `\ufffd` takes its
        // place: as long, also starting with the backslash, so the JSON stays valid even after
        // an escaped backslash.
        let content_filters = filter.contains_url.is_some()
            || filter.msgtypes.is_some()
            || filter.contains_link.is_some();
        let lateral = if content_filters {
            "CROSS JOIN LATERAL (SELECT c, CASE WHEN c -> 'm.relates_to' ->> 'rel_type' = 'm.replace'
                                     AND jsonb_typeof(c -> 'm.new_content') = 'object'
                                    THEN c -> 'm.new_content' ELSE c END AS shown
                                  FROM (SELECT replace(e.json, '\\u0000', '\\ufffd')::jsonb -> 'content' AS c) x) j"
        } else {
            ""
        };
        if let Some(want) = filter.contains_url {
            let has = "jsonb_typeof(j.c) = 'object' AND j.c ? 'url'";
            conds.push(if want {
                format!("({has})")
            } else {
                format!("NOT COALESCE({has}, false)")
            });
        }
        if let Some(msgtypes) = &filter.msgtypes {
            conds.push(format!(
                "e.event_type = 'm.room.message' AND j.shown ->> 'msgtype' = ANY({})",
                args.texts(msgtypes.clone())
            ));
        }
        if let Some(want) = filter.contains_link {
            let has = format!(
                "COALESCE(j.shown ->> 'body' ~ {}, false)",
                args.text(LINK_PATTERN)
            );
            conds.push(if want { has } else { format!("NOT {has}") });
        }
        let where_clause = conds.join(" AND ");
        let count: i64 = if counted {
            let count_sql = format!(
                "SELECT COUNT(*) FROM event_search s JOIN events e ON e.event_id = s.event_id {lateral}
                  WHERE {where_clause}"
            );
            args.bind(sqlx::query(sqlx::AssertSqlSafe(count_sql)))
                .fetch_one(&self.pool)
                .await?
                .get(0)
        } else {
            0
        };
        // The place is that of the event: the index can have the one from before it got its own.
        let order = if order_recent || without_words {
            "s.origin_server_ts DESC, e.stream_ordering DESC"
        } else {
            "rank DESC, e.stream_ordering DESC"
        };
        let off = args.int(i64::try_from(offset).unwrap_or(i64::MAX));
        let lim = args.int(i64::try_from(limit).unwrap_or(i64::MAX));
        let sql = format!(
            "SELECT {columns}, {rank} AS rank
               FROM event_search s JOIN events e ON e.event_id = s.event_id
               JOIN rooms r ON r.room_id = e.room_id {lateral}
              WHERE {where_clause}
              ORDER BY {order} OFFSET {off} LIMIT {lim}"
        );
        let rows = args
            .bind(sqlx::query(sqlx::AssertSqlSafe(sql)))
            .fetch_all(&self.pool)
            .await?;
        Ok((rows, usize::try_from(count).unwrap_or(0)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terms_and_escaping() {
        assert_eq!(
            substring_terms("foo \"bar baz\" qu x", 3),
            vec!["foo".to_owned(), "bar baz".to_owned()]
        );
        assert_eq!(substring_terms("  ", 3), Vec::<String>::new());
        // Words of one or two characters, in the scripts that have them.
        for term in ["北京", "猫", "ねこ", "서울", "ปี"] {
            assert_eq!(substring_terms(&format!("{term} qu"), 3), [term]);
        }
        assert_eq!(like_escape("50%_a\\b"), "50\\%\\_a\\\\b");
    }
}
