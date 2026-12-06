use sqlx::AssertSqlSafe;

use super::MySqlStore;
use crate::{
    Error, Result, User, UserListQuery,
    account_rows::UserRow,
    mysql::{accounts::USER_COLUMNS, room_directory::search_pattern},
};

const FILTER: &str = "FROM users u CROSS JOIN (SELECT CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_as_ci AS pattern) q
    WHERE (? OR NOT u.is_guest) AND (? OR NOT u.is_deactivated) AND (NOT ? OR u.is_admin)
    AND (q.pattern IS NULL OR CONVERT(u.user_id USING utf8mb4) COLLATE utf8mb4_0900_as_ci LIKE q.pattern ESCAPE '='
         OR u.display_name COLLATE utf8mb4_0900_as_ci LIKE q.pattern ESCAPE '=')";
const PREFIX: &str = "CAST(LEFT(u.user_id,64) AS BINARY(64))";

#[derive(sqlx::FromRow)]
struct Bounds {
    total: i64,
    first: Option<Vec<u8>>,
    last: Option<Vec<u8>>,
    preceding: Option<i64>,
}

impl MySqlStore {
    pub async fn list_users(&self, query: &UserListQuery) -> Result<(Vec<User>, i64)> {
        if query.limit < 0 || query.offset < 0 {
            return Err(Error::Refused("negative user page limit or offset".into()));
        }
        let pattern = query.name.as_deref().map(search_pattern);
        let mut tx = self.pool.begin().await?;
        // A BLOB filesort can compare only max_sort_length bytes. Rank short,
        // fixed-width binary prefixes, then compare full IDs in the groups
        // touched by the page. Unrelated accounts' profiles need not be loaded.
        let bounds_sql = AssertSqlSafe(format!(
            "WITH filtered AS (SELECT {PREFIX} AS prefix_key {FILTER}),
             groups_by_prefix AS (SELECT prefix_key,COUNT(*) AS n,
                 CAST(SUM(COUNT(*)) OVER (ORDER BY prefix_key) AS SIGNED) AS ending
               FROM filtered GROUP BY prefix_key),
             spanned AS (SELECT *, ? > 0 AND ending>? AND ending-n<? AS in_page FROM groups_by_prefix)
             SELECT COALESCE(MAX(ending),0) AS total, MIN(IF(in_page,prefix_key,NULL)) AS first,
                    MAX(IF(in_page,prefix_key,NULL)) AS last, MIN(IF(in_page,ending-n,NULL)) AS preceding FROM spanned"
        ));
        let bounds: Bounds = sqlx::query_as(bounds_sql)
            .bind(pattern.as_deref())
            .bind(query.include_guests)
            .bind(query.include_deactivated)
            .bind(query.admins_only)
            .bind(query.limit)
            .bind(query.offset)
            .bind(query.offset.saturating_add(query.limit))
            .fetch_one(&mut *tx)
            .await?;
        let (Some(first), Some(last), Some(preceding)) =
            (bounds.first, bounds.last, bounds.preceding)
        else {
            tx.commit().await?;
            return Ok((Vec::new(), bounds.total));
        };
        let rows: Vec<UserRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {USER_COLUMNS} {FILTER} AND {PREFIX} BETWEEN ? AND ?"
        )))
        .bind(pattern)
        .bind(query.include_guests)
        .bind(query.include_deactivated)
        .bind(query.admins_only)
        .bind(first)
        .bind(last)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let mut users = rows
            .into_iter()
            .map(User::try_from)
            .collect::<Result<Vec<_>>>()?;
        users.sort_unstable_by(|a, b| a.user_id.cmp(&b.user_id));
        let page = users
            .into_iter()
            .skip(usize::try_from(query.offset - preceding).unwrap_or(usize::MAX))
            .take(usize::try_from(query.limit).unwrap_or(usize::MAX))
            .collect();
        Ok((page, bounds.total))
    }
}
