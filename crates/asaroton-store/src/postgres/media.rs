use async_trait::async_trait;
use ruma::{OwnedServerName, OwnedUserId, ServerName};
use sqlx::Row;

use super::PostgresStore;
use crate::{
    Error, MediaCopies, MediaInfo, MediaStore, Result, ThumbnailInfo, Ts,
    admin_media::WITHOUT_ITS_FILE,
};

/// The condition for `copies` on `media m`; `$1` is this server.
const fn of_kind(copies: MediaCopies) -> &'static str {
    match copies {
        MediaCopies::OtherServers => "m.server_name <> $1",
        MediaCopies::Previews => "m.server_name = $1 AND m.user_id IS NULL",
    }
}

fn media_from_row(r: &sqlx::postgres::PgRow) -> Result<MediaInfo> {
    let corrupt = |e: ruma::IdParseError| Error::Corrupt(e.to_string());
    Ok(MediaInfo {
        server_name: OwnedServerName::try_from(r.get::<String, _>("server_name"))
            .map_err(corrupt)?,
        media_id: r.get("media_id"),
        user_id: r
            .get::<Option<String>, _>("user_id")
            .map(OwnedUserId::try_from)
            .transpose()
            .map_err(corrupt)?,
        content_type: r.get("content_type"),
        size: r.get("size"),
        upload_name: r.get("upload_name"),
        sha256: r.get("sha256"),
        created_ts: r.get("created_ts"),
        uploaded_ts: r.get("uploaded_ts"),
        quarantined: r.get("quarantined"),
    })
}

/// The name in `server_settings` of [`MediaStore::legacy_media_frozen_since`].
const LEGACY_FROZEN_SINCE: &str = "media_legacy_frozen_since";

impl PostgresStore {
    /// Puts the time of [`MediaStore::legacy_media_frozen_since`] at `since`, unless an earlier
    /// one is recorded. Returns the one that is there then.
    pub async fn freeze_legacy_media_since(&self, since: Ts) -> Result<Ts> {
        Ok(sqlx::query_scalar(
            "INSERT INTO server_settings AS kept (name, value) VALUES ($1, $2)
             ON CONFLICT (name) DO UPDATE
                SET value = LEAST(kept.value::bigint, EXCLUDED.value::bigint)::text
             RETURNING kept.value::bigint",
        )
        .bind(LEGACY_FROZEN_SINCE)
        .bind(since.to_string())
        .fetch_one(&self.pool)
        .await?)
    }
}

const COLS: &str = "server_name, media_id, user_id, content_type, size, upload_name, sha256, created_ts, uploaded_ts, quarantined";

#[async_trait]
impl MediaStore for PostgresStore {
    async fn create_media(&self, m: &MediaInfo) -> Result<()> {
        let res = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO media ({COLS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
        )))
        .bind(m.server_name.as_str())
        .bind(&m.media_id)
        .bind(m.user_id.as_ref().map(|u| u.as_str()))
        .bind(&m.content_type)
        .bind(m.size)
        .bind(&m.upload_name)
        .bind(&m.sha256)
        .bind(m.created_ts)
        .bind(m.uploaded_ts)
        .bind(m.quarantined)
        .execute(&self.pool)
        .await;
        match res {
            Ok(_) => Ok(()),
            Err(e) => {
                let err = Error::from(e);
                Err(if err.is_unique_violation() {
                    Error::AlreadyExists("media")
                } else {
                    err
                })
            }
        }
    }

    async fn complete_media_upload(&self, m: &MediaInfo) -> Result<()> {
        sqlx::query(
            "UPDATE media SET content_type = $3, size = $4, upload_name = $5, sha256 = $6,
                uploaded_ts = $7 WHERE server_name = $1 AND media_id = $2",
        )
        .bind(m.server_name.as_str())
        .bind(&m.media_id)
        .bind(&m.content_type)
        .bind(m.size)
        .bind(&m.upload_name)
        .bind(&m.sha256)
        .bind(m.uploaded_ts)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_media(
        &self,
        server_name: &ServerName,
        media_id: &str,
    ) -> Result<Option<MediaInfo>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLS} FROM media WHERE server_name = $1 AND media_id = $2"
        )))
        .bind(server_name.as_str())
        .bind(media_id)
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(media_from_row).transpose()
    }

    async fn add_thumbnail(
        &self,
        server_name: &ServerName,
        media_id: &str,
        t: &ThumbnailInfo,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO media_thumbnails (server_name, media_id, width, height, method, content_type, size)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (server_name, media_id, width, height, method)
             DO UPDATE SET content_type = excluded.content_type, size = excluded.size",
        )
        .bind(server_name.as_str())
        .bind(media_id)
        .bind(i32::try_from(t.width).unwrap_or(i32::MAX))
        .bind(i32::try_from(t.height).unwrap_or(i32::MAX))
        .bind(&t.method)
        .bind(&t.content_type)
        .bind(t.size)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn thumbnails(
        &self,
        server_name: &ServerName,
        media_id: &str,
    ) -> Result<Vec<ThumbnailInfo>> {
        let rows = sqlx::query(
            "SELECT width, height, method, content_type, size FROM media_thumbnails WHERE server_name = $1 AND media_id = $2",
        )
        .bind(server_name.as_str())
        .bind(media_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| ThumbnailInfo {
                width: u32::try_from(r.get::<i32, _>("width")).unwrap_or(0),
                height: u32::try_from(r.get::<i32, _>("height")).unwrap_or(0),
                method: r.get("method"),
                content_type: r.get("content_type"),
                size: r.get("size"),
            })
            .collect())
    }

    async fn copied_media_bytes(&self, local: &ServerName, copies: MediaCopies) -> Result<i64> {
        let of_kind = of_kind(copies);
        let bytes: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT (SELECT COALESCE(SUM(CASE WHEN m.size < 4096 THEN 4096 ELSE m.size END), 0) FROM media m
                     WHERE {of_kind} AND NOT m.quarantined)::BIGINT
                  + (SELECT COALESCE(SUM(CASE WHEN t.size < 4096 THEN 4096 ELSE t.size END), 0) FROM media_thumbnails t
                     JOIN media m USING (server_name, media_id)
                     WHERE {of_kind} AND NOT m.quarantined)::BIGINT",
        )))
        .bind(local.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(bytes)
    }

    async fn oldest_copied_media(
        &self,
        local: &ServerName,
        copies: MediaCopies,
        limit: usize,
    ) -> Result<Vec<MediaInfo>> {
        let of_kind = of_kind(copies);
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLS} FROM media m
             WHERE {of_kind} AND NOT quarantined AND uploaded_ts IS NOT NULL
             ORDER BY created_ts, server_name, media_id LIMIT $2"
        )))
        .bind(local.as_str())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(media_from_row).collect()
    }

    async fn delete_media_record(&self, server_name: &ServerName, media_id: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        // A change of its quarantine waits for this, or this for it.
        let held: Option<bool> = sqlx::query_scalar(
            "SELECT quarantined FROM media WHERE server_name = $1 AND media_id = $2 FOR UPDATE",
        )
        .bind(server_name.as_str())
        .bind(media_id)
        .fetch_optional(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM media_thumbnails WHERE server_name = $1 AND media_id = $2")
            .bind(server_name.as_str())
            .bind(media_id)
            .execute(&mut *tx)
            .await?;
        let change = if held == Some(true) {
            WITHOUT_ITS_FILE
        } else {
            "DELETE FROM media WHERE "
        };
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{change} server_name = $1 AND media_id = $2"
        )))
        .bind(server_name.as_str())
        .bind(media_id)
        .execute(&mut *tx)
        .await?;
        if self.own_name.get() == Some(server_name) {
            sqlx::query("DELETE FROM event_media WHERE media_id = $1")
                .bind(media_id)
                .execute(&mut *tx)
                .await?;
        }
        let removed = result.rows_affected() != 0;
        tx.commit().await?;
        Ok(removed)
    }

    async fn delete_unused_media_ids(&self, before: Ts) -> Result<u64> {
        let removed =
            sqlx::query("DELETE FROM media WHERE uploaded_ts IS NULL AND created_ts < $1")
                .bind(before)
                .execute(&self.pool)
                .await?;
        Ok(removed.rows_affected())
    }

    async fn legacy_media_frozen_since(&self, now: Ts) -> Result<Ts> {
        sqlx::query(
            "INSERT INTO server_settings (name, value) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
        )
        .bind(LEGACY_FROZEN_SINCE)
        .bind(now.to_string())
        .execute(&self.pool)
        .await?;
        let value: String = sqlx::query_scalar("SELECT value FROM server_settings WHERE name = $1")
            .bind(LEGACY_FROZEN_SINCE)
            .fetch_one(&self.pool)
            .await?;
        value
            .parse()
            .map_err(|e| Error::Corrupt(format!("server setting {LEGACY_FROZEN_SINCE}: {e}")))
    }
}
