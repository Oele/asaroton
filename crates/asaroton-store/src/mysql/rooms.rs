//! Room registration, visibility and the local alias directory.

use ruma::{RoomAliasId, RoomId, RoomVersionId};
use sqlx::{MySql, Transaction, mysql::MySqlQueryResult};

use super::MySqlStore;
use crate::room_rows::{RoomRow, decode_alias};
use crate::{Error, Result, RoomAlias, RoomInfo, now_ts};

#[cfg(test)]
mod tests;

async fn inserted(
    tx: &mut Transaction<'_, MySql>,
    result: sqlx::Result<MySqlQueryResult>,
    duplicate_query: &'static str,
    identity: &[u8],
) -> Result<bool> {
    match result {
        Ok(_) => Ok(true),
        Err(sqlx::Error::Database(error)) if error.is_unique_violation() => {
            // The failed insertion holds a lock on the conflicting index entry.
            // Verify its full ID on that transaction before reporting a duplicate.
            let exact = sqlx::query_scalar::<_, bool>(duplicate_query)
                .bind(identity)
                .bind(identity)
                .fetch_optional(&mut **tx)
                .await?;
            match exact {
                Some(true) => Ok(false),
                Some(false) => Err(Error::Refused(
                    "room directory identity digest collision".into(),
                )),
                None => Err(sqlx::Error::Database(error).into()),
            }
        }
        Err(error) => Err(error.into()),
    }
}

impl MySqlStore {
    /// Register a room once. Existing metadata stays attached to its original creation.
    pub async fn create_room(&self, room: RoomInfo) -> Result<bool> {
        let identity = room.room_id.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "INSERT INTO rooms (room_id,room_version,creator,is_public,created_ts)
             VALUES (?,?,?,?,?)",
        )
        .bind(identity)
        .bind(room.room_version.as_str())
        .bind(room.creator.as_ref().map(|user| user.as_str()))
        .bind(room.is_public)
        .bind(room.created_ts)
        .execute(&mut *tx)
        .await;
        let new = inserted(
            &mut tx,
            result,
            "SELECT room_id=? FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) FOR SHARE",
            identity,
        )
        .await?;
        if new {
            // The first read here, and after the insert, which waits for a deletion of the room.
            // No lock, as there is no index: another room can be leaving.
            let leaving: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deleted_rooms WHERE room_id=?)")
                    .bind(identity)
                    .fetch_one(&mut *tx)
                    .await?;
            if leaving {
                return Err(Error::RoomIsLeaving);
            }
        }
        tx.commit().await?;
        Ok(new)
    }

    /// Look up the registered metadata by exact room ID.
    pub async fn get_room(&self, room_id: &RoomId) -> Result<Option<RoomInfo>> {
        let identity = room_id.as_str().as_bytes();
        sqlx::query_as::<_,RoomRow>(
            "SELECT CONVERT(room_id USING utf8mb4) AS room_id,room_version,creator,is_public,created_ts
             FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        ).bind(identity).bind(identity).fetch_optional(&self.pool).await?
            .map(RoomInfo::try_from).transpose()
    }

    /// Check if the room has registered metadata.
    pub async fn room_exists(&self, room_id: &RoomId) -> Result<bool> {
        let identity = room_id.as_str().as_bytes();
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?)",
        )
        .bind(identity)
        .bind(identity)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Set whether a known room is published in the local room directory.
    pub async fn set_room_public(&self, room_id: &RoomId, public: bool) -> Result<()> {
        let identity = room_id.as_str().as_bytes();
        sqlx::query(
            "UPDATE rooms SET is_public=? WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        )
        .bind(public)
        .bind(identity)
        .bind(identity)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Change the version a known room was registered with.
    pub async fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()> {
        let identity = room_id.as_str().as_bytes();
        sqlx::query(
            "UPDATE rooms SET room_version=? WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        )
        .bind(version.as_str())
        .bind(identity)
        .bind(identity)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Count registered rooms marked public.
    pub async fn public_room_count(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM rooms WHERE is_public")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// Claim one local alias, including for a room known only on a remote server.
    pub async fn create_alias(&self, alias: RoomAlias) -> Result<()> {
        let identity = alias.alias.as_str().as_bytes();
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "INSERT INTO room_aliases (alias,room_id,creator,created_ts) VALUES (?,?,?,?)",
        )
        .bind(identity)
        .bind(alias.room_id.as_str().as_bytes())
        .bind(alias.creator.as_ref().map(|user| user.as_str()))
        .bind(now_ts())
        .execute(&mut *tx)
        .await;
        let new = inserted(
            &mut tx,
            result,
            "SELECT alias=? FROM room_aliases WHERE alias_hash=UNHEX(SHA2(?,256)) FOR SHARE",
            identity,
        )
        .await?;
        tx.commit().await?;
        if new {
            Ok(())
        } else {
            Err(Error::AlreadyExists("alias"))
        }
    }

    /// Resolve the exact local alias and its optional creator.
    pub async fn get_alias(&self, alias: &RoomAliasId) -> Result<Option<RoomAlias>> {
        let identity = alias.as_str().as_bytes();
        let row: Option<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT CONVERT(alias USING utf8mb4),CONVERT(room_id USING utf8mb4),creator
             FROM room_aliases WHERE alias_hash=UNHEX(SHA2(?,256)) AND alias=?",
        )
        .bind(identity)
        .bind(identity)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(alias, room, creator)| decode_alias(alias, room, creator))
            .transpose()
    }

    /// Release an alias if it exists.
    pub async fn delete_alias(&self, alias: &RoomAliasId) -> Result<()> {
        let identity = alias.as_str().as_bytes();
        sqlx::query("DELETE FROM room_aliases WHERE alias_hash=UNHEX(SHA2(?,256)) AND alias=?")
            .bind(identity)
            .bind(identity)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// List aliases in creation order, resolving timestamp ties with the full alias ID.
    pub async fn aliases_for_room(&self, room_id: &RoomId) -> Result<Vec<RoomAlias>> {
        let identity = room_id.as_str().as_bytes();
        let mut rows: Vec<(i64, String, String, Option<String>)> = sqlx::query_as(
            "SELECT created_ts,CONVERT(alias USING utf8mb4),CONVERT(room_id USING utf8mb4),creator
             FROM room_aliases WHERE room_hash=UNHEX(SHA2(?,256)) AND room_id=?",
        )
        .bind(identity)
        .bind(identity)
        .fetch_all(&self.pool)
        .await?;
        // MySQL's BLOB sort compares at most max_sort_length bytes. Alias IDs
        // sharing an arbitrarily long prefix must still have a stable order.
        rows.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        rows.into_iter()
            .map(|(_, alias, room, creator)| decode_alias(alias, room, creator))
            .collect()
    }
}
