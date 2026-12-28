use std::collections::{BTreeSet, HashSet};

use ruma::OwnedEventId;
use sqlx::{AssertSqlSafe, SqlSafeStr, types::Json};

use super::{BATCH, IDS, KEYS, MySqlStore, event_id, known_keys};
use crate::{AuthCiter, Result};

/// The events that cite those of a JSON list, at most a number of them, and whether they are cited
/// themselves. The indexes are named in the inner query as well: by its estimate of how often an
/// event is cited, which a few events that all others cite drive up, MySQL can choose to read
/// every link there is for each of the citers.
pub(super) fn auth_citers_query() -> String {
    format!(
        "SELECT STRAIGHT_JOIN CONVERT(s.event_id USING utf8mb4), CONVERT(a.auth_event_id USING utf8mb4),
            EXISTS(SELECT 1 FROM event_auth x FORCE INDEX (auth_dependents)
                STRAIGHT_JOIN events c FORCE INDEX (PRIMARY) ON c.id=x.event_pk
                WHERE x.auth_hash=s.event_hash AND x.auth_event_id=s.event_id AND c.room_pk=s.room_pk)
         FROM {IDS} JOIN event_auth a FORCE INDEX (auth_dependents) ON a.auth_hash=UNHEX(SHA2(CAST(ids.id AS BINARY),256))
             AND a.auth_event_id=CAST(ids.id AS BINARY)
         JOIN events s FORCE INDEX (PRIMARY) ON s.id=a.event_pk
         LEFT JOIN events t FORCE INDEX (event_identity) ON t.event_hash=a.auth_hash AND t.event_id=a.auth_event_id
         WHERE t.id IS NULL OR t.room_pk=s.room_pk LIMIT ?"
    )
}

impl MySqlStore {
    // Visit each source once, even when two paths meet or a stored graph has a
    // cycle. An unknown target is a federation lookup leaf. A known target
    // can only be reached from its own room.
    async fn visit_auth_links(
        &self,
        ids: &[OwnedEventId],
        recursive: bool,
        mut visit: impl FnMut(String, String) -> Result<()>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let mut frontier = known_keys(&mut tx, ids, None).await?;
        let mut seen: HashSet<_> = frontier.iter().copied().collect();
        let sql = AssertSqlSafe(format!(
            "SELECT STRAIGHT_JOIN CONVERT(s.event_id USING utf8mb4), CONVERT(a.auth_event_id USING utf8mb4), t.id
             FROM {KEYS} JOIN event_auth a FORCE INDEX (event_auth_target) ON a.event_pk=keys_in.pk
             JOIN events s FORCE INDEX (PRIMARY) ON s.id=a.event_pk
             LEFT JOIN events t FORCE INDEX (event_identity) ON t.event_hash=a.auth_hash AND t.event_id=a.auth_event_id
             WHERE t.id IS NULL OR t.room_pk=s.room_pk"
        ))
        .into_sql_str();
        while !frontier.is_empty() {
            let mut next = Vec::new();
            for batch in frontier.chunks(BATCH) {
                let links = sqlx::query_as::<_, (String, String, Option<i64>)>(sql.clone())
                    .bind(Json(batch))
                    .fetch_all(&mut *tx)
                    .await?;
                for (source, target, key) in links {
                    visit(source, target)?;
                    if recursive
                        && let Some(key) = key
                        && seen.insert(key)
                    {
                        next.push(key);
                    }
                }
            }
            frontier = next;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn auth_subgraph(
        &self,
        ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedEventId)>> {
        let mut links = Vec::new();
        self.visit_auth_links(ids, true, |source, target| {
            links.push((event_id(source)?, event_id(target)?));
            Ok(())
        })
        .await?;
        Ok(links)
    }

    async fn auth_targets(
        &self,
        ids: &[OwnedEventId],
        recursive: bool,
    ) -> Result<Vec<OwnedEventId>> {
        let mut targets = BTreeSet::new();
        self.visit_auth_links(ids, recursive, |_, target| {
            targets.insert(event_id(target)?);
            Ok(())
        })
        .await?;
        Ok(targets.into_iter().collect())
    }

    pub async fn auth_chain(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        self.auth_targets(ids, true).await
    }

    pub async fn auth_events_of(&self, ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        self.auth_targets(ids, false).await
    }

    pub async fn auth_citers(
        &self,
        ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> Result<Vec<AuthCiter>> {
        let ids: Vec<_> = ids.iter().collect::<BTreeSet<_>>().into_iter().collect();
        let mut tx = self.pool.begin().await?;
        let mut result = Vec::new();
        let sql = AssertSqlSafe(auth_citers_query()).into_sql_str();
        for batch in ids.chunks(BATCH) {
            let remaining = scan_limit - result.len();
            if remaining == 0 {
                break;
            }
            let rows = sqlx::query_as::<_, (String, String, bool)>(sql.clone())
                .bind(Json(batch))
                .bind(i64::try_from(remaining).unwrap_or(i64::MAX))
                .fetch_all(&mut *tx)
                .await?;
            for (source, target, citer_is_cited) in rows {
                result.push(AuthCiter {
                    citer: event_id(source)?,
                    cited: event_id(target)?,
                    citer_is_cited,
                });
            }
        }
        tx.commit().await?;
        Ok(result)
    }
}
