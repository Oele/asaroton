use ruma::{OwnedUserId, UserId};
use serde_json::{Map, Value};
use sqlx::{MySql, QueryBuilder, types::Json};

use super::{MySqlStore, streams};
use crate::{Error, Result, SyncStream};

impl MySqlStore {
    pub async fn set_profile(
        &self,
        user: &UserId,
        display_name: Option<Option<&str>>,
        avatar_url: Option<Option<&str>>,
    ) -> Result<()> {
        if display_name.is_none() && avatar_url.is_none() {
            return Ok(());
        }
        let id = user.as_str().as_bytes();
        sqlx::query(
            "UPDATE users SET display_name=IF(?,?,display_name), avatar_url=IF(?,?,avatar_url)
            WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=?",
        )
        .bind(display_name.is_some())
        .bind(display_name.flatten())
        .bind(avatar_url.is_some())
        .bind(avatar_url.flatten())
        .bind(id)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn set_profile_field(
        &self,
        user: &UserId,
        key: &str,
        value: Option<&Value>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let id = user.as_str().as_bytes();
        // Treat every field as a literal member name, including path syntax and NULs.
        let (pk, Json(mut fields)): (i64, Json<Map<String, Value>>) = sqlx::query_as(
            "SELECT id,profile_fields FROM users WHERE user_hash=UNHEX(SHA2(?,256)) AND user_id=? FOR UPDATE",
        )
        .bind(id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound("user"))?;
        if let Some(value) = value {
            fields.insert(key.to_owned(), value.clone());
        } else {
            fields.remove(key);
        }
        sqlx::query("UPDATE users SET profile_fields=? WHERE id=?")
            .bind(serde_json::to_string(&fields)?)
            .bind(pk)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn record_profile_update(&self, user: &UserId, field: &str) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        let at = streams::advance(&mut tx, SyncStream::ProfileUpdates).await?;
        let user = user.as_str().as_bytes();
        let field = field.as_bytes();
        sqlx::query(
            "INSERT INTO profile_updates (user_id,field_id,stream_id) VALUES (?,?,?) AS new
                     ON DUPLICATE KEY UPDATE stream_id=new.stream_id",
        )
        .bind(user)
        .bind(field)
        .bind(at)
        .execute(&mut *tx)
        .await?;
        let exact: bool = sqlx::query_scalar(
            "SELECT user_id=? AND field_id=? FROM profile_updates WHERE stream_id=? FOR SHARE",
        )
        .bind(user)
        .bind(field)
        .bind(at)
        .fetch_one(&mut *tx)
        .await?;
        if !exact {
            return Err(Error::Refused(
                "profile update identity digest collision".into(),
            ));
        }
        tx.commit().await?;
        Ok(at)
    }

    pub async fn profile_updates_between(
        &self,
        since: i64,
        until: i64,
        fields: Option<&[String]>,
    ) -> Result<Vec<(OwnedUserId, String)>> {
        let mut sql = QueryBuilder::<MySql>::new(
            "SELECT CONVERT(p.user_id USING utf8mb4), CONVERT(p.field_id USING utf8mb4) FROM profile_updates p WHERE p.stream_id>",
        );
        sql.push_bind(since)
            .push(" AND p.stream_id<=")
            .push_bind(until);
        if let Some(fields) = fields {
            sql.push(" AND EXISTS (SELECT 1 FROM JSON_TABLE(").push_bind(Json(fields)).push(
                ", '$[*]' COLUMNS(name LONGTEXT CHARACTER SET utf8mb4 PATH '$')) f
                WHERE p.field_hash=UNHEX(SHA2(CAST(f.name AS BINARY),256)) AND p.field_id=CAST(f.name AS BINARY))");
        }
        sql.push(" ORDER BY p.stream_id");
        let rows: Vec<(String, String)> = sql.build_query_as().fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|(raw, field)| {
                let user = OwnedUserId::try_from(raw)
                    .map_err(|e| Error::Corrupt(format!("profile_updates.user_id: {e}")))?;
                Ok((user, field))
            })
            .collect()
    }
}
