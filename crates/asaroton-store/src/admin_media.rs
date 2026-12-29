//! Durable moderation reports and administrative media metadata shared by all stores.
use async_trait::async_trait;
use ruma::UserId;
use serde_json::Value;

use crate::{Result, Ts};

#[derive(Clone, Debug)]
pub struct ModerationReport {
    pub kind: &'static str,
    pub reporter: String,
    pub room_id: Option<String>,
    pub target_user_id: Option<String>,
    pub received_ts: i64,
    pub payload: Value,
}

#[derive(Clone, Copy, Debug)]
pub struct ReportSelection<'a> {
    pub kind: &'static str,
    pub reporter: Option<&'a str>,
    pub room: Option<&'a str>,
    pub target: Option<&'a str>,
}

#[derive(Clone, Debug)]
pub struct AdminMediaItem {
    pub origin: String,
    pub id: String,
    pub user: Option<String>,
    pub media_type: Option<String>,
    pub size: Option<i64>,
    pub name: Option<String>,
    pub sha256: Option<String>,
    pub created: i64,
    pub uploaded: i64,
    pub accessed: Option<i64>,
    pub quarantined: bool,
    pub actor: Option<String>,
    pub protected: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MediaSelection<'a> {
    pub origin: Option<&'a str>,
    pub id: Option<&'a str>,
    pub remote_to: Option<&'a str>,
    pub owner: Option<&'a str>,
    pub before: Option<i64>,
    pub larger_than: Option<i64>,
}

#[derive(Debug)]
pub struct QuarantineChange {
    pub position: i64,
    pub origin: String,
    pub id: String,
    pub quarantined: bool,
}

/// The order key must come from this closed list; it is inserted as SQL syntax.
#[derive(Clone, Copy, Debug)]
pub enum MediaOrder {
    Id,
    Created,
    Size,
    Name,
    Type,
    Accessed,
    Actor,
    Protected,
}

#[derive(Clone, Copy, Debug)]
pub enum UsageOrder {
    User,
    DisplayName,
    Count,
    Bytes,
}
#[derive(Clone, Copy, Debug)]
pub struct UsageQuery<'a> {
    pub local: &'a str,
    pub start: i64,
    pub end: Option<i64>,
    pub term: Option<&'a str>,
    pub order: UsageOrder,
    pub asc: bool,
    pub offset: i64,
    pub limit: i64,
}

#[async_trait]
pub trait AdminMediaStore: Send + Sync {
    async fn media_usage(&self, query: UsageQuery<'_>) -> Result<(Vec<Value>, i64)>;
    /// The bytes of the files that `user` uploaded from `since` on and that are still here. A small
    /// file counts for a block of the disk.
    async fn uploaded_bytes(&self, user: &UserId, since: Ts) -> Result<u64>;
    async fn save_report(&self, report: &ModerationReport) -> Result<()>;
    async fn reports(
        &self,
        filter: ReportSelection<'_>,
        offset: i64,
        limit: i64,
        asc: bool,
    ) -> Result<(Vec<Value>, i64)>;
    async fn report(&self, kind: &str, id: i64) -> Result<Option<Value>>;
    async fn delete_report(&self, kind: &str, id: i64) -> Result<bool>;
    async fn admin_media(
        &self,
        filter: MediaSelection<'_>,
        order: MediaOrder,
        asc: bool,
        offset: i64,
        limit: i64,
    ) -> Result<(Vec<AdminMediaItem>, i64)>;
    async fn protect_media(&self, origin: &str, id: &str, protected: bool) -> Result<()>;
    /// Puts a file in quarantine, for `actor`, or takes it out of it, and with it every other
    /// file here with the same content. Files that are protected stay out of it, and nothing is
    /// done when the named one is. Of a file that is not here any more, the record goes with the
    /// quarantine. How many were changed.
    async fn quarantine_media(&self, origin: &str, id: &str, actor: Option<&str>) -> Result<u64>;
    /// Puts a file in quarantine as [`Self::quarantine_media`] does, for `room`. What is there for
    /// something else too is noted as that from then on.
    async fn quarantine_media_for_room(
        &self,
        origin: &str,
        id: &str,
        actor: &str,
        room: &str,
    ) -> Result<u64>;
    /// Takes a file out of quarantine, with every other file here with the same content, if they
    /// are there for `room` and for nothing else. How many were changed, and whether the file
    /// stays there.
    async fn lift_quarantine_for_room(
        &self,
        origin: &str,
        id: &str,
        room: &str,
    ) -> Result<(u64, bool)>;
    /// Puts a file that is new here in quarantine if one with the same content (its SHA-256) is.
    /// Whether that was so.
    async fn hold_known_content(&self, origin: &str, id: &str, content: &str) -> Result<bool>;
    /// Whether a file with this content (its SHA-256) is in quarantine.
    async fn content_in_quarantine(&self, content: &str) -> Result<bool>;
    async fn media_changes(&self, after: i64, limit: i64) -> Result<Vec<QuarantineChange>>;
    async fn media_cursor(&self) -> Result<i64>;
    async fn media_is_user_avatar(&self, mxc: &str) -> Result<bool>;
    async fn mark_media_accessed(&self, origin: &str, id: &str, ts: i64) -> Result<()>;
}

pub(crate) fn decode_report(id: i64, text: &str) -> Result<Value> {
    let mut row: Value =
        serde_json::from_str(text).map_err(|e| crate::Error::Corrupt(e.to_string()))?;
    row["id"] = Value::from(id);
    Ok(row)
}

/// One change of a quarantine goes after the other.
macro_rules! lock_changes {
    ($tx:ident) => {
        sqlx::query("UPDATE moderation_cursor SET position=position WHERE singleton=1")
            .execute(&mut *$tx)
            .await?
    };
}
pub(crate) use lock_changes;

/// What stays of the record of a file that is deleted while it is in quarantine, for a statement
/// that ends with the file.
pub(crate) const WITHOUT_ITS_FILE: &str =
    "UPDATE media SET size=NULL,user_id=NULL,content_type=NULL,upload_name=NULL
     WHERE size IS NOT NULL AND ";

/// A file, as far as its quarantine goes.
pub(crate) struct Held {
    /// Its server and its ID.
    pub file: (String, String),
    pub quarantined: bool,
    pub protected: bool,
    /// The room that it is in quarantine for, and for nothing else.
    pub room: Option<String>,
}

macro_rules! impl_admin_media {
    ($store:ident, $db:ident, $read:ident, $write:ident, $origin:literal, $media_id:literal, $cast:literal, $own:literal, $unflushed:expr,
     // How a file is looked for: its server and its ID, each before the value, and what follows it.
     ($server_is:literal, $id_is:literal, $end:literal)) => {
        impl $store {
            /// Puts these files in quarantine or takes them out of it, each with its line in the
            /// list of changes. How many that were: those that are so already, and those that are
            /// protected from it, stay as they are.
            async fn set_quarantine(
                tx: &mut sqlx::Transaction<'_, sqlx::$db>,
                files: &[(String, String)],
                value: bool,
                actor: Option<&str>,
                room: Option<&str>,
            ) -> crate::Result<u64> {
                let mut changed = 0;
                for (origin, id) in files {
                    let named = |q: &mut sqlx::QueryBuilder<sqlx::$db>| {
                        q.push(concat!(" WHERE ", $server_is))
                            .push_bind(origin)
                            .push(concat!($end, " AND ", $id_is))
                            .push_bind(id)
                            .push($end)
                            .push(" AND quarantined<>")
                            .push_bind(value);
                    };
                    let mut done = 0;
                    if !value {
                        let mut q = sqlx::QueryBuilder::<sqlx::$db>::new("DELETE FROM media");
                        named(&mut q);
                        // An ID that waits for its upload has no size either.
                        q.push(" AND size IS NULL AND uploaded_ts IS NOT NULL");
                        done = q.build().execute(&mut **tx).await?.rows_affected();
                    }
                    if done == 0 {
                        let mut q =
                            sqlx::QueryBuilder::<sqlx::$db>::new("UPDATE media SET quarantined=");
                        q.push_bind(value)
                            .push(", quarantine_actor=")
                            .push_bind(actor)
                            .push(", quarantine_room=")
                            .push_bind(room);
                        named(&mut q);
                        if value {
                            q.push(" AND NOT protected_media");
                        }
                        done = q.build().execute(&mut **tx).await?.rows_affected();
                    }
                    if done == 0 {
                        continue;
                    }
                    changed += 1;
                    sqlx::query("UPDATE moderation_cursor SET position=position+1 WHERE singleton=1")
                        .execute(&mut **tx)
                        .await?;
                    let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                        "INSERT INTO media_quarantine_changes (position,origin,media_id,quarantined) SELECT position,",
                    );
                    q.push_bind(origin)
                        .push(",")
                        .push_bind(id)
                        .push(",")
                        .push_bind(value)
                        .push(" FROM moderation_cursor WHERE singleton=1");
                    q.build().execute(&mut **tx).await?;
                }
                Ok(changed)
            }

            /// This file, and after it the others with the same content.
            async fn files_like(
                tx: &mut sqlx::Transaction<'_, sqlx::$db>,
                origin: &str,
                id: &str,
            ) -> crate::Result<Vec<crate::admin_media::Held>> {
                use sqlx::Row as _;
                const COLUMNS: &str = concat!(
                    "SELECT sha256,quarantined,protected_media,quarantine_room,",
                    $origin,
                    " AS origin_value,",
                    $media_id,
                    " AS id_value FROM media WHERE "
                );
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(COLUMNS);
                q.push($server_is)
                    .push_bind(origin)
                    .push(concat!($end, " AND ", $id_is))
                    .push_bind(id)
                    .push($end);
                let Some(named) = q.build().fetch_optional(&mut **tx).await? else {
                    return Ok(Vec::new());
                };
                let mut rows = Vec::new();
                if let Some(content) = named.try_get::<Option<String>, _>("sha256")? {
                    let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(COLUMNS);
                    q.push("sha256=").push_bind(content);
                    rows = q.build().fetch_all(&mut **tx).await?;
                }
                rows.insert(0, named);
                let mut files: Vec<crate::admin_media::Held> = Vec::with_capacity(rows.len());
                for r in rows {
                    let file = (r.try_get("origin_value")?, r.try_get("id_value")?);
                    if files.first().is_none_or(|named| named.file != file) {
                        files.push(crate::admin_media::Held {
                            file,
                            quarantined: r.try_get("quarantined")?,
                            protected: r.try_get("protected_media")?,
                            room: r.try_get("quarantine_room")?,
                        });
                    }
                }
                Ok(files)
            }

            async fn put_in_quarantine(
                &self,
                origin: &str,
                id: &str,
                actor: &str,
                room: Option<&str>,
            ) -> crate::Result<u64> {
                let mut changed = 0;
                loop {
                    let mut tx = self.$write.begin().await?;
                    crate::admin_media::lock_changes!(tx);
                    let files = Self::files_like(&mut tx, origin, id).await?;
                    if files.first().is_none_or(|named| named.protected) {
                        return Ok(changed);
                    }
                    let (held, free): (Vec<_>, Vec<_>) =
                        files.into_iter().partition(|file| file.quarantined);
                    let only_for = |room: &&str| {
                        held.iter().all(|file| file.room.as_deref() == Some(*room))
                    };
                    let room = room.filter(only_for);
                    if room.is_none() {
                        for held in held.iter().filter(|file| file.room.is_some()) {
                            let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(concat!(
                                "UPDATE media SET quarantine_room=NULL WHERE ",
                                $server_is
                            ));
                            q.push_bind(&held.file.0)
                                .push(concat!($end, " AND ", $id_is))
                                .push_bind(&held.file.1)
                                .push($end);
                            q.build().execute(&mut *tx).await?;
                        }
                    }
                    let free: Vec<_> = free.into_iter().map(|free| free.file).collect();
                    let n = Self::set_quarantine(&mut tx, &free, true, Some(actor), room).await?;
                    tx.commit().await?;
                    changed += n;
                    // One that came in just now was recorded before this could be seen.
                    if n == 0 {
                        return Ok(changed);
                    }
                }
            }

            /// With a `room` only what is in quarantine for that. How many were changed, and
            /// whether the file stays there.
            async fn take_out_of_quarantine(
                &self,
                origin: &str,
                id: &str,
                room: Option<&str>,
            ) -> crate::Result<(u64, bool)> {
                let mut tx = self.$write.begin().await?;
                crate::admin_media::lock_changes!(tx);
                let files = Self::files_like(&mut tx, origin, id).await?;
                let stays = files.first().is_some_and(|named| named.quarantined);
                let held: Vec<_> = files.into_iter().filter(|file| file.quarantined).collect();
                if room.is_some_and(|room| {
                    held.iter().any(|file| file.room.as_deref() != Some(room))
                }) {
                    return Ok((0, stays));
                }
                let held: Vec<_> = held.into_iter().map(|held| held.file).collect();
                let changed = Self::set_quarantine(&mut tx, &held, false, None, None).await?;
                tx.commit().await?;
                Ok((changed, false))
            }
        }

        #[cfg_attr(feature = "mysql", asaroton_store_macros::retry_deadlocks)]
        #[async_trait::async_trait]
        impl crate::AdminMediaStore for $store {
            async fn media_usage(
                &self,
                f: crate::UsageQuery<'_>,
            ) -> crate::Result<(Vec<serde_json::Value>, i64)> {
                use sqlx::Row as _;
                let make = |start: &'static str| {
                    let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(start);
                    q.push(" FROM media m JOIN users u ON u.user_id=m.user_id WHERE m.uploaded_ts IS NOT NULL AND m.server_name=").push_bind(f.local);
                    q.push(" AND m.created_ts>=").push_bind(f.start);
                    if let Some(end) = f.end {
                        q.push(" AND m.created_ts<").push_bind(end);
                    }
                    if let Some(term) = f.term {
                        let p = format!(
                            "%{}%",
                            term.to_lowercase()
                                .replace('!', "!!")
                                .replace('%', "!%")
                                .replace('_', "!_")
                        );
                        q.push(" AND (LOWER(m.user_id) LIKE ")
                            .push_bind(p.clone())
                            .push(" ESCAPE '!' OR LOWER(u.display_name) LIKE ")
                            .push_bind(p)
                            .push(" ESCAPE '!')");
                    }
                    q
                };
                let total: i64 = make("SELECT count(DISTINCT m.user_id)")
                    .build_query_scalar()
                    .fetch_one(&self.$read)
                    .await?;
                let mut q = make(concat!(
                    "SELECT m.user_id AS uid,",
                    $crate::account_rows::name_sql!("u.display_name"),
                    " AS dn,count(*) AS num,CAST(COALESCE(SUM(m.size),0) AS ",
                    $cast,
                    ") AS bytes"
                ));
                q.push(" GROUP BY m.user_id,u.display_name ORDER BY ")
                    .push(match f.order {
                        crate::UsageOrder::User => "uid",
                        crate::UsageOrder::DisplayName => "dn",
                        crate::UsageOrder::Count => "num",
                        crate::UsageOrder::Bytes => "bytes",
                    });
                q.push(if f.asc {
                    " ASC,m.user_id LIMIT "
                } else {
                    " DESC,m.user_id LIMIT "
                })
                .push_bind(f.limit)
                .push(" OFFSET ")
                .push_bind(f.offset);
                let mut items = Vec::new();
                for r in q.build().fetch_all(&self.$read).await? {
                    items.push(serde_json::json!({"user_id":r.try_get::<String,_>("uid")?,"displayname":r.try_get::<Option<String>,_>("dn")?, "media_count":r.try_get::<i64,_>("num")?,"media_length":r.try_get::<i64,_>("bytes")?}));
                }
                Ok((items, total))
            }
            async fn uploaded_bytes(
                &self,
                user: &ruma::UserId,
                since: crate::Ts,
            ) -> crate::Result<u64> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(concat!(
                    "SELECT CAST(COALESCE(SUM(CASE WHEN size<4096 THEN 4096 ELSE size END),0) AS ",
                    $cast,
                    ") FROM media WHERE user_id="
                ));
                q.push_bind(user.as_str())
                    .push(" AND uploaded_ts>=")
                    .push_bind(since);
                let bytes: i64 = q.build_query_scalar().fetch_one(&self.$read).await?;
                Ok(u64::try_from(bytes).unwrap_or_default())
            }
            async fn save_report(&self, r: &crate::ModerationReport) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "INSERT INTO moderation_reports (kind,reporter,room_id,target_user_id,received_ts,payload) VALUES (",
                );
                let mut b = q.separated(",");
                b.push_bind(r.kind)
                    .push_bind(&r.reporter)
                    .push_bind(&r.room_id)
                    .push_bind(&r.target_user_id)
                    .push_bind(r.received_ts)
                    .push_bind(r.payload.to_string());
                q.push(")");
                q.build().execute(&self.$write).await?;
                Ok(())
            }
            async fn reports(
                &self,
                f: crate::ReportSelection<'_>,
                offset: i64,
                limit: i64,
                asc: bool,
            ) -> crate::Result<(Vec<serde_json::Value>, i64)> {
                use sqlx::Row as _;
                let make = |start: &'static str| {
                    let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(start);
                    q.push(" WHERE kind=").push_bind(f.kind);
                    for (col, val) in [
                        ("reporter", f.reporter),
                        ("room_id", f.room),
                        ("target_user_id", f.target),
                    ] {
                        if let Some(val) = val {
                            let pat = format!(
                                "%{}%",
                                val.replace('!', "!!").replace('%', "!%").replace('_', "!_")
                            );
                            q.push(" AND ")
                                .push(col)
                                .push(" LIKE ")
                                .push_bind(pat)
                                .push(" ESCAPE '!'");
                        }
                    }
                    q
                };
                let total: i64 = make("SELECT count(*) FROM moderation_reports")
                    .build_query_scalar()
                    .fetch_one(&self.$read)
                    .await?;
                let mut q = make("SELECT id,payload FROM moderation_reports");
                q.push(if asc {
                    " ORDER BY id ASC LIMIT "
                } else {
                    " ORDER BY id DESC LIMIT "
                })
                .push_bind(limit)
                .push(" OFFSET ")
                .push_bind(offset);
                let mut rows = Vec::new();
                for row in q.build().fetch_all(&self.$read).await? {
                    rows.push(crate::admin_media::decode_report(
                        row.try_get("id")?,
                        &row.try_get::<String, _>("payload")?,
                    )?);
                }
                Ok((rows, total))
            }
            async fn report(&self, kind: &str, id: i64) -> crate::Result<Option<serde_json::Value>> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "SELECT payload FROM moderation_reports WHERE kind=",
                );
                q.push_bind(kind).push(" AND id=").push_bind(id);
                let raw: Option<String> = q
                    .build_query_scalar()
                    .fetch_optional(&self.$read)
                    .await?;
                raw.map(|s| crate::admin_media::decode_report(id, &s))
                    .transpose()
            }
            async fn delete_report(&self, kind: &str, id: i64) -> crate::Result<bool> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "DELETE FROM moderation_reports WHERE kind=",
                );
                q.push_bind(kind).push(" AND id=").push_bind(id);
                Ok(q.build()
                    .execute(&self.$write)
                    .await?
                    .rows_affected()
                    > 0)
            }
            async fn admin_media(
                &self,
                f: crate::MediaSelection<'_>,
                order: crate::MediaOrder,
                asc: bool,
                offset: i64,
                limit: i64,
            ) -> crate::Result<(Vec<crate::AdminMediaItem>, i64)> {
                use crate::MediaOrder::*;
                use sqlx::Row as _;
                let make = |start: &'static str| {
                    let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(start);
                    q.push(" FROM media WHERE uploaded_ts IS NOT NULL");
                    for (col, val, end) in [
                        ($server_is, f.origin, $end),
                        ($id_is, f.id, $end),
                        ("server_name<>", f.remote_to, ""),
                        ($own, f.owner, ""),
                    ] {
                        if let Some(v) = val {
                            q.push(" AND ").push(col).push_bind(v).push(end);
                        }
                    }
                    if let Some(v) = f.before {
                        q.push(" AND COALESCE(last_access_ts,uploaded_ts)<")
                            .push_bind(v);
                    }
                    if let Some(v) = f.larger_than {
                        q.push(" AND size>").push_bind(v);
                    }
                    q
                };
                let total: i64 = make("SELECT count(*)")
                    .build_query_scalar()
                    .fetch_one(&self.$read)
                    .await?;
                let mut q = make(concat!(
                    "SELECT ",
                    $origin,
                    " AS origin_value,",
                    $media_id,
                    " AS id_value,user_id,content_type,size,upload_name,sha256,created_ts,uploaded_ts,last_access_ts,quarantined,quarantine_actor,protected_media"
                ));
                let field = match order {
                    Id => "media_id",
                    Created => "created_ts",
                    Size => "size",
                    Name => "upload_name",
                    Type => "content_type",
                    Accessed => "last_access_ts",
                    Actor => "quarantine_actor",
                    Protected => "protected_media",
                };
                q.push(" ORDER BY ")
                    .push(field)
                    .push(if asc {
                        " ASC, server_name,media_id LIMIT "
                    } else {
                        " DESC, server_name,media_id LIMIT "
                    })
                    .push_bind(limit)
                    .push(" OFFSET ")
                    .push_bind(offset);
                let mut items = Vec::new();
                for r in q.build().fetch_all(&self.$read).await? {
                    items.push(crate::AdminMediaItem {
                        origin: r.try_get("origin_value")?,
                        id: r.try_get("id_value")?,
                        user: r.try_get("user_id")?,
                        media_type: r.try_get("content_type")?,
                        size: r.try_get("size")?,
                        name: r.try_get("upload_name")?,
                        sha256: r.try_get("sha256")?,
                        created: r.try_get("created_ts")?,
                        uploaded: r.try_get("uploaded_ts")?,
                        accessed: r.try_get("last_access_ts")?,
                        quarantined: r.try_get("quarantined")?,
                        actor: r.try_get("quarantine_actor")?,
                        protected: r.try_get("protected_media")?,
                    });
                }
                Ok((items, total))
            }
            async fn protect_media(&self, origin: &str, id: &str, protected: bool) -> crate::Result<()> {
                let mut q =
                    sqlx::QueryBuilder::<sqlx::$db>::new("UPDATE media SET protected_media=");
                q.push_bind(protected)
                    .push(concat!(" WHERE ", $server_is))
                    .push_bind(origin)
                    .push(concat!($end, " AND ", $id_is))
                    .push_bind(id)
                    .push($end);
                q.build().execute(&self.$write).await?;
                Ok(())
            }
            async fn quarantine_media(
                &self,
                origin: &str,
                id: &str,
                actor: Option<&str>,
            ) -> crate::Result<u64> {
                match actor {
                    Some(actor) => self.put_in_quarantine(origin, id, actor, None).await,
                    None => Ok(self.take_out_of_quarantine(origin, id, None).await?.0),
                }
            }
            async fn quarantine_media_for_room(
                &self,
                origin: &str,
                id: &str,
                actor: &str,
                room: &str,
            ) -> crate::Result<u64> {
                self.put_in_quarantine(origin, id, actor, Some(room)).await
            }
            async fn lift_quarantine_for_room(
                &self,
                origin: &str,
                id: &str,
                room: &str,
            ) -> crate::Result<(u64, bool)> {
                self.take_out_of_quarantine(origin, id, Some(room)).await
            }
            async fn hold_known_content(
                &self,
                origin: &str,
                id: &str,
                content: &str,
            ) -> crate::Result<bool> {
                if !self.content_in_quarantine(content).await? {
                    return Ok(false);
                }
                let mut tx = self.$write.begin().await?;
                crate::admin_media::lock_changes!(tx);
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "SELECT quarantine_actor,quarantine_room FROM media WHERE quarantined AND sha256=",
                );
                q.push_bind(content)
                    .push(" ORDER BY quarantine_room IS NOT NULL,quarantine_actor IS NULL LIMIT 1");
                let held: Option<(Option<String>, Option<String>)> =
                    q.build_query_as().fetch_optional(&mut *tx).await?;
                let Some((actor, room)) = held else {
                    return Ok(false);
                };
                let file = [(origin.to_owned(), id.to_owned())];
                Self::set_quarantine(&mut tx, &file, true, actor.as_deref(), room.as_deref())
                    .await?;
                tx.commit().await?;
                Ok(true)
            }
            async fn content_in_quarantine(&self, content: &str) -> crate::Result<bool> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "SELECT 1 FROM media WHERE quarantined AND sha256=",
                );
                q.push_bind(content).push(" LIMIT 1");
                Ok(q.build().fetch_optional(&self.$read).await?.is_some())
            }
            async fn media_changes(
                &self,
                after: i64,
                limit: i64,
            ) -> crate::Result<Vec<crate::QuarantineChange>> {
                use sqlx::Row as _;
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new(
                    "SELECT position,origin,media_id,quarantined FROM media_quarantine_changes WHERE position>",
                );
                q.push_bind(after)
                    .push(" ORDER BY position LIMIT ")
                    .push_bind(limit);
                q.build()
                    .fetch_all(&self.$read)
                    .await?
                    .into_iter()
                    .map(|r| {
                        Ok(crate::QuarantineChange {
                            position: r.try_get("position")?,
                            origin: r.try_get("origin")?,
                            id: r.try_get("media_id")?,
                            quarantined: r.try_get("quarantined")?,
                        })
                    })
                    .collect()
            }
            async fn media_is_user_avatar(&self, mxc: &str) -> crate::Result<bool> {
                let mut q =
                    sqlx::QueryBuilder::<sqlx::$db>::new("SELECT 1 FROM users WHERE avatar_url=");
                q.push_bind(mxc).push(" LIMIT 1");
                Ok(q.build()
                    .fetch_optional(&self.$read)
                    .await?
                    .is_some())
            }
            async fn media_cursor(&self) -> crate::Result<i64> {
                Ok(
                    sqlx::query_scalar("SELECT position FROM moderation_cursor WHERE singleton=1")
                        .fetch_one(&self.$read)
                        .await?,
                )
            }
            async fn mark_media_accessed(&self, origin: &str, id: &str, ts: i64) -> crate::Result<()> {
                let mut q = sqlx::QueryBuilder::<sqlx::$db>::new("UPDATE media SET last_access_ts=");
                q.push_bind(ts)
                    .push($unflushed)
                    .push(concat!(" WHERE ", $server_is))
                    .push_bind(origin)
                    .push(concat!($end, " AND ", $id_is))
                    .push_bind(id)
                    .push($end)
                    .push(" AND (last_access_ts IS NULL OR last_access_ts<")
                    .push_bind(ts)
                    .push(")");
                q.build().execute(&self.$write).await?;
                Ok(())
            }
        }
    }
}
pub(crate) use impl_admin_media;
