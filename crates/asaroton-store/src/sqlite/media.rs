//! Media repository metadata. The media service owns the files.
use async_trait::async_trait;
use ruma::{OwnedServerName, OwnedUserId, ServerName};
use sqlx::{Row, sqlite::SqliteRow};

use super::SqliteStore;
use crate::{
    Error, MediaCopies, MediaInfo, MediaStore, Result, ThumbnailInfo, Ts,
    admin_media::WITHOUT_ITS_FILE,
};

const LEGACY_FROZEN_SINCE: &str = "media_legacy_frozen_since";

/// The condition for `copies` on `media m`; `?1` is this server.
const fn of_kind(copies: MediaCopies) -> &'static str {
    match copies {
        MediaCopies::OtherServers => "m.server_name <> ?1",
        MediaCopies::Previews => "m.server_name = ?1 AND m.user_id IS NULL",
    }
}

fn media_from_row(row: &SqliteRow) -> Result<MediaInfo> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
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

#[async_trait]
impl MediaStore for SqliteStore {
    async fn create_media(&self, info: &MediaInfo) -> Result<()> {
        let written = sqlx::query(
            "INSERT INTO media (server_name, media_id, user_id, content_type, size, upload_name,
                                sha256, created_ts, uploaded_ts, quarantined)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (server_name, media_id) DO NOTHING",
        )
        .bind(info.server_name.as_str())
        .bind(&info.media_id)
        .bind(info.user_id.as_ref().map(|user| user.as_str()))
        .bind(&info.content_type)
        .bind(info.size)
        .bind(&info.upload_name)
        .bind(&info.sha256)
        .bind(info.created_ts)
        .bind(info.uploaded_ts)
        .bind(info.quarantined)
        .execute(&self.writer)
        .await?;
        if written.rows_affected() == 0 {
            return Err(Error::AlreadyExists("media"));
        }
        Ok(())
    }

    async fn complete_media_upload(&self, info: &MediaInfo) -> Result<()> {
        sqlx::query(
            "UPDATE media SET content_type = ?, size = ?, upload_name = ?, sha256 = ?, uploaded_ts = ?
             WHERE server_name = ? AND media_id = ?",
        )
        .bind(&info.content_type)
        .bind(info.size)
        .bind(&info.upload_name)
        .bind(&info.sha256)
        .bind(info.uploaded_ts)
        .bind(info.server_name.as_str())
        .bind(&info.media_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn get_media(&self, server: &ServerName, media_id: &str) -> Result<Option<MediaInfo>> {
        sqlx::query("SELECT * FROM media WHERE server_name = ? AND media_id = ?")
            .bind(server.as_str())
            .bind(media_id)
            .fetch_optional(&self.readers)
            .await?
            .as_ref()
            .map(media_from_row)
            .transpose()
    }

    async fn add_thumbnail(
        &self,
        server: &ServerName,
        media_id: &str,
        thumb: &ThumbnailInfo,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO media_thumbnails (server_name, media_id, width, height, method, content_type, size)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (server_name, media_id, width, height, method)
             DO UPDATE SET content_type = excluded.content_type, size = excluded.size",
        )
        .bind(server.as_str())
        .bind(media_id)
        .bind(i32::try_from(thumb.width).unwrap_or(i32::MAX))
        .bind(i32::try_from(thumb.height).unwrap_or(i32::MAX))
        .bind(&thumb.method)
        .bind(&thumb.content_type)
        .bind(thumb.size)
        .execute(&self.writer)
        .await?;
        Ok(())
    }

    async fn thumbnails(&self, server: &ServerName, media_id: &str) -> Result<Vec<ThumbnailInfo>> {
        let rows = sqlx::query(
            "SELECT width, height, method, content_type, size FROM media_thumbnails
             WHERE server_name = ? AND media_id = ? ORDER BY width, height, method",
        )
        .bind(server.as_str())
        .bind(media_id)
        .fetch_all(&self.readers)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(ThumbnailInfo {
                    width: u32::try_from(row.try_get::<i32, _>("width")?).unwrap_or(0),
                    height: u32::try_from(row.try_get::<i32, _>("height")?).unwrap_or(0),
                    method: row.try_get("method")?,
                    content_type: row.try_get("content_type")?,
                    size: row.try_get("size")?,
                })
            })
            .collect()
    }

    async fn copied_media_bytes(&self, local: &ServerName, copies: MediaCopies) -> Result<i64> {
        let of_kind = of_kind(copies);
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COALESCE(SUM(CASE WHEN size < 4096 THEN 4096 ELSE size END), 0) FROM (
                 SELECT m.size AS size FROM media m WHERE {of_kind} AND NOT m.quarantined
                 UNION ALL
                 SELECT t.size FROM media_thumbnails t JOIN media m USING (server_name, media_id)
                 WHERE {of_kind} AND NOT m.quarantined
             )",
        )))
        .bind(local.as_str())
        .fetch_one(&self.readers)
        .await?)
    }

    async fn oldest_copied_media(
        &self,
        local: &ServerName,
        copies: MediaCopies,
        limit: usize,
    ) -> Result<Vec<MediaInfo>> {
        let of_kind = of_kind(copies);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT * FROM media m WHERE {of_kind} AND NOT quarantined AND uploaded_ts IS NOT NULL
             ORDER BY created_ts, server_name, media_id LIMIT ?2",
        )))
        .bind(local.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.readers)
        .await?
        .iter()
        .map(media_from_row)
        .collect()
    }

    async fn delete_media_record(&self, server: &ServerName, media_id: &str) -> Result<bool> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let held: Option<bool> = sqlx::query_scalar(
            "SELECT quarantined FROM media WHERE server_name = ? AND media_id = ?",
        )
        .bind(server.as_str())
        .bind(media_id)
        .fetch_optional(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM media_thumbnails WHERE server_name = ? AND media_id = ?")
            .bind(server.as_str())
            .bind(media_id)
            .execute(&mut *tx)
            .await?;
        let change = if held == Some(true) {
            WITHOUT_ITS_FILE
        } else {
            "DELETE FROM media WHERE "
        };
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{change} server_name = ? AND media_id = ?"
        )))
        .bind(server.as_str())
        .bind(media_id)
        .execute(&mut *tx)
        .await?;
        if self.own_name.get() == Some(server) {
            sqlx::query("DELETE FROM event_media WHERE media_id = ?")
                .bind(media_id)
                .execute(&mut *tx)
                .await?;
        }
        let removed = result.rows_affected() != 0;
        tx.commit().await?;
        Ok(removed)
    }

    async fn delete_unused_media_ids(&self, before: Ts) -> Result<u64> {
        let removed = sqlx::query("DELETE FROM media WHERE uploaded_ts IS NULL AND created_ts < ?")
            .bind(before)
            .execute(&self.writer)
            .await?;
        Ok(removed.rows_affected())
    }

    async fn legacy_media_frozen_since(&self, now: Ts) -> Result<Ts> {
        sqlx::query(
            "INSERT INTO server_settings (name, value) VALUES (?, ?) ON CONFLICT (name) DO NOTHING",
        )
        .bind(LEGACY_FROZEN_SINCE)
        .bind(now.to_string())
        .execute(&self.writer)
        .await?;
        let value: String = sqlx::query_scalar("SELECT value FROM server_settings WHERE name = ?")
            .bind(LEGACY_FROZEN_SINCE)
            .fetch_one(&self.readers)
            .await?;
        value
            .parse()
            .map_err(|e| Error::Corrupt(format!("server setting {LEGACY_FROZEN_SINCE}: {e}")))
    }
}
