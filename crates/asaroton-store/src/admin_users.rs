//! Account summaries for the Synapse-compatible account browser.
use sqlx::AssertSqlSafe;

use crate::{
    AdminUser, AdminUserOrder, AdminUserQuery, Result,
    account_rows::{UserRow, avatar_sql, name_sql},
};

const NAME: &str = name_sql!("u.display_name");
const AVATAR: &str = avatar_sql!("u.avatar_url");

#[derive(sqlx::FromRow)]
struct SummaryRow {
    #[sqlx(flatten)]
    user: UserRow,
    last_seen_ts: Option<i64>,
    erased: i64,
    shadow_banned: i64,
    user_type: Option<String>,
    total: i64,
}

#[derive(Clone, Copy)]
enum Backend {
    Postgres,
    #[cfg(feature = "sqlite")]
    Sqlite,
    #[cfg(feature = "mysql")]
    MySql,
}

impl Backend {
    fn mysql(self) -> bool {
        match self {
            #[cfg(feature = "mysql")]
            Self::MySql => true,
            _ => false,
        }
    }

    fn parameter(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            #[cfg(feature = "sqlite")]
            Self::Sqlite => format!("?{index}"),
            #[cfg(feature = "mysql")]
            Self::MySql => "?".into(),
        }
    }
}

struct Listing {
    filter: String,
    parameters: Vec<String>,
    order: String,
    mysql: bool,
    types_join: &'static str,
}

fn substring(term: &str) -> String {
    format!(
        "%{}%",
        term.to_lowercase()
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_")
    )
}

impl Listing {
    fn new(db: Backend, query: &AdminUserQuery) -> Self {
        let mysql = db.mysql();
        let id = if mysql {
            "CONVERT(u.user_id USING utf8mb4)"
        } else {
            "u.user_id"
        };
        let mut clauses = vec![];
        let mut parameters = vec![];
        let mut bind = |value: String| {
            parameters.push(value);
            db.parameter(parameters.len())
        };
        if let Some(exact) = &query.exact_id {
            clauses.push(format!("u.user_id = {}", bind(exact.to_string())));
        }
        if let Some(name) = query.name.as_ref().filter(|n| !n.is_empty()) {
            let localpart = match db {
                Backend::Postgres => "split_part(substr(u.user_id,2), ':', 1)",
                #[cfg(feature = "sqlite")]
                Backend::Sqlite => "substr(u.user_id,2,instr(u.user_id,':')-2)",
                #[cfg(feature = "mysql")]
                Backend::MySql => {
                    "substring_index(substr(CONVERT(u.user_id USING utf8mb4),2),':',1)"
                }
            };
            let term = substring(name);
            let local = bind(term.clone());
            let display = bind(term);
            clauses.push(format!(
                "(LOWER({localpart}) LIKE {local} ESCAPE '!' OR LOWER(u.display_name) LIKE {display} ESCAPE '!')"
            ));
        } else if let Some(user) = query.user_id.as_ref().filter(|id| !id.is_empty()) {
            clauses.push(format!(
                "LOWER({id}) LIKE {} ESCAPE '!'",
                bind(substring(user))
            ));
        }
        for (field, condition) in [
            ("is_guest", (!query.guests).then_some(false)),
            ("is_locked", (!query.locked).then_some(false)),
            ("is_deactivated", query.deactivated),
            ("is_admin", query.admins),
        ] {
            if let Some(value) = condition {
                clauses.push(format!(
                    "u.{field} = {}",
                    if value { "TRUE" } else { "FALSE" }
                ));
            }
        }
        let types_join = if mysql {
            "LEFT JOIN admin_account_types t ON t.user_pk=u.id"
        } else {
            "LEFT JOIN admin_account_types t ON t.user_id=u.user_id"
        };
        if query.exclude_untyped {
            clauses.push("t.kind IS NOT NULL".to_owned());
        }
        for (excluded, value) in [
            (query.exclude_bot, "bot"),
            (query.exclude_support, "support"),
        ] {
            if excluded {
                clauses.push(format!("(t.kind IS NULL OR t.kind <> '{value}')"));
            }
        }
        let filter = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let order = match query.order {
            AdminUserOrder::Name => "u.user_id",
            AdminUserOrder::DisplayName => "u.display_name",
            AdminUserOrder::Guest => "u.is_guest",
            AdminUserOrder::Admin => "u.is_admin",
            AdminUserOrder::Disabled => "u.is_deactivated",
            AdminUserOrder::Locked => "u.is_locked",
            AdminUserOrder::Creation => "u.created_ts",
            AdminUserOrder::LastSeen => "last_seen_ts",
            AdminUserOrder::Avatar => "u.avatar_url",
            AdminUserOrder::UserType => "user_type",
            AdminUserOrder::ShadowBanned => "shadow_banned",
        };
        let order = format!(
            "{order} {}, u.user_id ASC",
            if query.reverse { "DESC" } else { "ASC" }
        );
        Self {
            filter,
            parameters,
            order,
            mysql,
            types_join,
        }
    }

    fn page_sql(&self, query: &AdminUserQuery) -> String {
        let (id, device, erased, integer) = if self.mysql {
            (
                "CONVERT(u.user_id USING utf8mb4)",
                "d.user_pk=u.id",
                "e.user_hash=u.user_hash AND e.user_id=u.user_id",
                "SIGNED",
            )
        } else {
            (
                "u.user_id",
                "d.user_id=u.user_id",
                "e.user_id=u.user_id",
                "BIGINT",
            )
        };
        let shadow = if self.mysql {
            "b.user_pk=u.id"
        } else {
            "b.user_id=u.user_id"
        };
        format!("SELECT {id} AS user_id, {NAME} AS display_name, {AVATAR} AS avatar_url,
            u.is_admin, u.is_guest, u.is_deactivated, u.is_locked, u.is_suspended,
            u.appservice_id, u.created_ts, u.credential_version, u.profile_fields, t.kind AS user_type,
            (SELECT MAX(d.last_seen_ts) FROM devices d WHERE {device} AND NOT d.hidden) AS last_seen_ts,
            CAST(CASE WHEN EXISTS (SELECT 1 FROM erased_users e WHERE {erased}) THEN 1 ELSE 0 END AS {integer}) AS erased,
            CAST(CASE WHEN EXISTS (SELECT 1 FROM admin_shadow_bans b WHERE {shadow}) THEN 1 ELSE 0 END AS {integer}) AS shadow_banned,
            CAST(COUNT(*) OVER() AS {integer}) AS total
            FROM users u {} {} ORDER BY {} LIMIT {} OFFSET {}",
            self.types_join, self.filter, self.order, query.limit, query.offset)
    }
}

macro_rules! listing {
    ($function:ident, $db:ident, $pool:ty) => {
        pub(crate) async fn $function(
            pool: &$pool,
            query: &AdminUserQuery,
        ) -> Result<(Vec<AdminUser>, i64)> {
            if query.limit < 0 || query.offset < 0 {
                return Err(crate::Error::Refused("invalid account page bounds".into()));
            }
            let listing = Listing::new(Backend::$db, query);
            let mut statement =
                sqlx::query_as::<_, SummaryRow>(AssertSqlSafe(listing.page_sql(query)));
            for v in &listing.parameters {
                statement = statement.bind(v);
            }
            let rows = statement.fetch_all(pool).await?;
            let total = if let Some(first) = rows.first() {
                first.total
            } else {
                let mut count = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM users u {} {}",
                    listing.types_join, listing.filter
                )));
                for v in &listing.parameters {
                    count = count.bind(v);
                }
                count.fetch_one(pool).await?
            };
            let users = rows
                .into_iter()
                .map(|r| {
                    Ok(AdminUser {
                        user: r.user.try_into()?,
                        last_seen_ts: r.last_seen_ts,
                        erased: r.erased != 0,
                        shadow_banned: r.shadow_banned != 0,
                        user_type: r.user_type,
                    })
                })
                .collect::<Result<_>>()?;
            Ok((users, total))
        }
    };
}

listing!(postgres, Postgres, sqlx::PgPool);
#[cfg(feature = "sqlite")]
listing!(sqlite, Sqlite, sqlx::SqlitePool);
#[cfg(feature = "mysql")]
listing!(mysql, MySql, sqlx::MySqlPool);
