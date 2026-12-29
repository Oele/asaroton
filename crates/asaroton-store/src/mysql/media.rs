//! Media reservations, thumbnails and remote cache accounting.

use std::collections::BTreeMap;

use asaroton_store_macros::retry_deadlocks;
use async_trait::async_trait;
use futures::TryStreamExt;
use ruma::{OwnedServerName, OwnedUserId, ServerName};
use sqlx::{AssertSqlSafe, Row, mysql::MySqlRow};

use super::MySqlStore;
use crate::{
    Error, MediaCopies, MediaInfo, MediaStore, Result, ThumbnailInfo, Ts,
    admin_media::WITHOUT_ITS_FILE,
};

#[cfg(test)]
mod tests;

const LEGACY_FROZEN_SINCE: &str = "media_legacy_frozen_since";
const KEY: &str = "server_hash=UNHEX(SHA2(?,256)) AND media_hash=UNHEX(SHA2(?,256))
                  AND server_name=? AND media_id=?";
const COLUMNS: &str = "CONVERT(server_name USING utf8mb4) AS server_name,
                      CONVERT(media_id USING utf8mb4) AS media_id, user_id,content_type,size,
                      upload_name,sha256,created_ts,uploaded_ts,quarantined";
const EVICTABLE: &str = "NOT m.quarantined AND m.uploaded_ts IS NOT NULL";

/// The condition for `copies` on `media m`, with this server's name to bind.
const fn of_kind(copies: MediaCopies) -> &'static str {
    match copies {
        MediaCopies::OtherServers => "m.server_name<>?",
        MediaCopies::Previews => "m.server_name=? AND m.user_id IS NULL",
    }
}

fn decode_media(row: &MySqlRow) -> Result<MediaInfo> {
    let corrupt = |err: ruma::IdParseError| Error::Corrupt(err.to_string());
    Ok(MediaInfo {
        server_name: OwnedServerName::try_from(row.try_get::<String, _>("server_name")?)
            .map_err(corrupt)?,
        media_id: row.try_get("media_id")?,
        user_id: row
            .try_get::<Option<String>, _>("user_id")?
            .map(OwnedUserId::try_from)
            .transpose()
            .map_err(corrupt)?,
        content_type: row.try_get("content_type")?,
        size: row.try_get("size")?,
        upload_name: row.try_get("upload_name")?,
        sha256: row.try_get("sha256")?,
        created_ts: row.try_get("created_ts")?,
        uploaded_ts: row.try_get("uploaded_ts")?,
        quarantined: row.try_get("quarantined")?,
    })
}

#[retry_deadlocks]
#[async_trait]
impl MediaStore for MySqlStore {
    async fn create_media(&self, info: &MediaInfo) -> Result<()> {
        let server = info.server_name.as_str().as_bytes();
        let media_id = info.media_id.as_bytes();
        let mut tx = self.pool.begin().await?;
        let inserted = sqlx::query(
            "INSERT INTO media (server_name,media_id,user_id,content_type,size,upload_name,sha256,
                               created_ts,uploaded_ts,quarantined) VALUES (?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(server)
        .bind(media_id)
        .bind(info.user_id.as_ref().map(|user| user.as_str()))
        .bind(&info.content_type)
        .bind(info.size)
        .bind(&info.upload_name)
        .bind(&info.sha256)
        .bind(info.created_ts)
        .bind(info.uploaded_ts)
        .bind(info.quarantined)
        .execute(&mut *tx)
        .await;
        match inserted {
            Ok(_) => tx.commit().await?,
            Err(sqlx::Error::Database(err)) if err.is_unique_violation() => {
                let exact: bool = sqlx::query_scalar(
                    "SELECT server_name=? AND media_id=? FROM media
                     WHERE server_hash=UNHEX(SHA2(?,256)) AND media_hash=UNHEX(SHA2(?,256)) FOR SHARE",
                )
                .bind(server)
                .bind(media_id)
                .bind(server)
                .bind(media_id)
                .fetch_one(&mut *tx)
                .await?;
                return Err(if exact {
                    Error::AlreadyExists("media")
                } else {
                    Error::Refused("media identity digest collision".into())
                });
            }
            Err(err) => return Err(err.into()),
        }
        Ok(())
    }

    async fn complete_media_upload(&self, info: &MediaInfo) -> Result<()> {
        let server = info.server_name.as_str().as_bytes();
        let media_id = info.media_id.as_bytes();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE media SET content_type=?,size=?,upload_name=?,sha256=?,uploaded_ts=? WHERE {KEY}"
        )))
        .bind(&info.content_type)
        .bind(info.size)
        .bind(&info.upload_name)
        .bind(&info.sha256)
        .bind(info.uploaded_ts)
        .bind(server)
        .bind(media_id)
        .bind(server)
        .bind(media_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_media(&self, server: &ServerName, media_id: &str) -> Result<Option<MediaInfo>> {
        let server = server.as_str().as_bytes();
        let media_id = media_id.as_bytes();
        sqlx::query(AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM media WHERE {KEY}"
        )))
        .bind(server)
        .bind(media_id)
        .bind(server)
        .bind(media_id)
        .fetch_optional(&self.pool)
        .await?
        .as_ref()
        .map(decode_media)
        .transpose()
    }

    async fn add_thumbnail(
        &self,
        server: &ServerName,
        media_id: &str,
        thumb: &ThumbnailInfo,
    ) -> Result<()> {
        let server = server.as_str().as_bytes();
        let media_id = media_id.as_bytes();
        let method = thumb.method.as_bytes();
        let width = i32::try_from(thumb.width).unwrap_or(i32::MAX);
        let height = i32::try_from(thumb.height).unwrap_or(i32::MAX);
        let mut tx = self.pool.begin().await?;
        let inserted = sqlx::query(
            "INSERT INTO media_thumbnails (server_name,media_id,width,height,method,content_type,size)
             VALUES (?,?,?,?,?,?,?)",
        )
        .bind(server)
        .bind(media_id)
        .bind(width)
        .bind(height)
        .bind(method)
        .bind(&thumb.content_type)
        .bind(thumb.size)
        .execute(&mut *tx)
        .await;
        match inserted {
            Ok(_) => {}
            Err(sqlx::Error::Database(err)) if err.is_unique_violation() => {
                let exact: bool = sqlx::query_scalar(
                    "SELECT server_name=? AND media_id=? AND method=? FROM media_thumbnails
                     WHERE server_hash=UNHEX(SHA2(?,256)) AND media_hash=UNHEX(SHA2(?,256))
                       AND width=? AND height=? AND method_hash=UNHEX(SHA2(?,256)) FOR UPDATE",
                )
                .bind(server)
                .bind(media_id)
                .bind(method)
                .bind(server)
                .bind(media_id)
                .bind(width)
                .bind(height)
                .bind(method)
                .fetch_one(&mut *tx)
                .await?;
                if !exact {
                    return Err(Error::Refused("thumbnail identity digest collision".into()));
                }
                sqlx::query(
                    "UPDATE media_thumbnails SET content_type=?, size=?
                     WHERE server_hash=UNHEX(SHA2(?,256)) AND media_hash=UNHEX(SHA2(?,256))
                       AND width=? AND height=? AND method_hash=UNHEX(SHA2(?,256))",
                )
                .bind(&thumb.content_type)
                .bind(thumb.size)
                .bind(server)
                .bind(media_id)
                .bind(width)
                .bind(height)
                .bind(method)
                .execute(&mut *tx)
                .await?;
            }
            Err(err) => return Err(err.into()),
        }
        tx.commit().await?;
        Ok(())
    }

    async fn thumbnails(&self, server: &ServerName, media_id: &str) -> Result<Vec<ThumbnailInfo>> {
        let server = server.as_str().as_bytes();
        let media_id = media_id.as_bytes();
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT width,height,CONVERT(method USING utf8mb4) AS method,content_type,size
             FROM media_thumbnails WHERE {KEY}"
        )))
        .bind(server)
        .bind(media_id)
        .bind(server)
        .bind(media_id)
        .fetch_all(&self.pool)
        .await?;
        let mut thumbs = Vec::with_capacity(rows.len());
        for row in rows {
            thumbs.push(ThumbnailInfo {
                width: u32::try_from(row.try_get::<i32, _>("width")?).unwrap_or(0),
                height: u32::try_from(row.try_get::<i32, _>("height")?).unwrap_or(0),
                method: row.try_get("method")?,
                content_type: row.try_get("content_type")?,
                size: row.try_get("size")?,
            });
        }
        thumbs.sort_unstable_by(|a, b| {
            (a.width, a.height, &a.method).cmp(&(b.width, b.height, &b.method))
        });
        Ok(thumbs)
    }

    async fn copied_media_bytes(&self, local: &ServerName, copies: MediaCopies) -> Result<i64> {
        let of_kind = of_kind(copies);
        let local = local.as_str().as_bytes();
        // SUM(BIGINT) is DECIMAL. Parsing the integer catches an out-of-range
        // total, which a server-side CAST AS SIGNED can truncate with a warning.
        let total: String = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT CAST(
                COALESCE((SELECT SUM(CASE WHEN m.size < 4096 THEN 4096 ELSE m.size END) FROM media m WHERE {of_kind} AND NOT m.quarantined),0)
                + COALESCE((SELECT SUM(CASE WHEN t.size < 4096 THEN 4096 ELSE t.size END) FROM media_thumbnails t JOIN media m
                    ON m.server_hash=t.server_hash AND m.media_hash=t.media_hash
                    AND m.server_name=t.server_name AND m.media_id=t.media_id
                    WHERE {of_kind} AND NOT m.quarantined),0)
             AS CHAR)",
        )))
        .bind(local)
        .bind(local)
        .fetch_one(&self.pool)
        .await?;
        total
            .parse()
            .map_err(|err| Error::Corrupt(format!("copied media byte total: {err}")))
    }

    async fn oldest_copied_media(
        &self,
        local: &ServerName,
        copies: MediaCopies,
        limit: usize,
    ) -> Result<Vec<MediaInfo>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let local = local.as_str().as_bytes();
        let of_kind = of_kind(copies);
        // MySQL's BLOB sort compares only a prefix. Stream every candidate at
        // the cutoff timestamp, keeping only the requested page by full ID.
        let mut rows = sqlx::query(AssertSqlSafe(format!(
            "WITH oldest AS (SELECT m.created_ts FROM media m WHERE {EVICTABLE} AND {of_kind}
                             ORDER BY m.created_ts LIMIT ?)
             SELECT {COLUMNS} FROM media m
             WHERE {EVICTABLE} AND {of_kind} AND m.created_ts <= (SELECT MAX(created_ts) FROM oldest)"
        )))
        .bind(local)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .bind(local)
        .fetch(&self.pool);
        let mut page = BTreeMap::new();
        while let Some(row) = rows.try_next().await? {
            let media = decode_media(&row)?;
            let key = (
                media.created_ts,
                media.server_name.clone(),
                media.media_id.clone(),
            );
            page.insert(key, media);
            if page.len() > limit {
                page.pop_last();
            }
        }
        Ok(page.into_values().collect())
    }

    async fn delete_media_record(&self, server: &ServerName, media_id: &str) -> Result<bool> {
        let uploaded_here = self.own_name.get() == Some(server);
        let server = server.as_str().as_bytes();
        let media_id = media_id.as_bytes();
        let mut tx = self.pool.begin().await?;
        // A change of its quarantine waits for this, or this for it.
        let held: Option<bool> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT quarantined FROM media WHERE {KEY} FOR UPDATE"
        )))
        .bind(server)
        .bind(media_id)
        .bind(server)
        .bind(media_id)
        .fetch_optional(&mut *tx)
        .await?;
        let change = if held == Some(true) {
            WITHOUT_ITS_FILE
        } else {
            "DELETE FROM media WHERE "
        };
        let mut removed = false;
        for change in ["DELETE FROM media_thumbnails WHERE ", change] {
            let result = sqlx::query(AssertSqlSafe(format!("{change} {KEY}")))
                .bind(server)
                .bind(media_id)
                .bind(server)
                .bind(media_id)
                .execute(&mut *tx)
                .await?;
            // The last one is that of the original.
            removed = result.rows_affected() != 0;
        }
        if uploaded_here {
            sqlx::query("DELETE FROM event_media WHERE media_id=?")
                .bind(media_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(removed)
    }

    async fn delete_unused_media_ids(&self, before: Ts) -> Result<u64> {
        // Found first: a DELETE locks every row that it looks at.
        let unused: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM media WHERE uploaded_ts IS NULL AND created_ts < ?")
                .bind(before)
                .fetch_all(&self.pool)
                .await?;
        let mut removed = 0;
        for id in unused {
            let result = sqlx::query("DELETE FROM media WHERE id = ? AND uploaded_ts IS NULL")
                .bind(id)
                .execute(&self.pool)
                .await?;
            removed += result.rows_affected();
        }
        Ok(removed)
    }

    async fn legacy_media_frozen_since(&self, now: Ts) -> Result<Ts> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO server_settings (name,value) VALUES (?,?)
             ON DUPLICATE KEY UPDATE name=server_settings.name",
        )
        .bind(LEGACY_FROZEN_SINCE.as_bytes())
        .bind(now.to_string())
        .execute(&mut *tx)
        .await?;
        let value: String = sqlx::query_scalar("SELECT value FROM server_settings WHERE name=?")
            .bind(LEGACY_FROZEN_SINCE.as_bytes())
            .fetch_one(&mut *tx)
            .await?;
        let timestamp = value.parse().map_err(|err| {
            Error::Corrupt(format!("server setting {LEGACY_FROZEN_SINCE}: {err}"))
        })?;
        tx.commit().await?;
        Ok(timestamp)
    }
}
