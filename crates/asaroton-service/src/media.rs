//! Media repository: uploads, downloads and thumbnails. Bytes live on disk under
//! `<data_dir>/media/<server>/<id>`; metadata lives in the store.

use std::{path::PathBuf, sync::Arc};

use asaroton_store::{MediaCopies, MediaHold, MediaInfo, ThumbnailInfo, now_ts};
use image::{ImageDecoder as _, metadata::Orientation};
use ruma::{OwnedMxcUri, OwnedServerName, ServerName, UserId};
use sha2::{Digest, Sha256};

use crate::{Error, Result, Services, config::LegacyMedia, keep_going::keep_going};

/// The largest file of another server that is fetched, in bytes, whatever users here may upload.
pub const MAX_REMOTE_BYTES: usize = 100 * 1024 * 1024;
/// A file of another server is fetched as a small one, up to this size. When it turns out larger,
/// it is fetched again from the beginning, in its turn among the large ones.
const SMALL_REMOTE_BYTES: usize = 4 * 1024 * 1024;
/// Fetches of small files of other servers running at once (each up to that size in memory), and
/// how many of them from one server; more wait their turn.
pub const REMOTE_FETCHES_AT_ONCE: usize = 32;
pub const REMOTE_FETCHES_AT_ONCE_PER_SERVER: usize = 8;
/// The same for large files, each up to [`MAX_REMOTE_BYTES`] in memory.
pub const LARGE_REMOTE_FETCHES_AT_ONCE: usize = 6;
pub const LARGE_REMOTE_FETCHES_AT_ONCE_PER_SERVER: usize = 3;
/// How often the remote media cache is held to its size: hourly, and after a fetch once a
/// minute or once a tenth of the limit was fetched, so that a burst does not wait an hour.
const CACHE_CHECK_EVERY: std::time::Duration = std::time::Duration::from_hours(1);
const CACHE_CHECK_AFTER_FETCH_EVERY: std::time::Duration = std::time::Duration::from_mins(1);
/// How long the removal of old copies waits for one that is being fetched.
const TRIM_WAITS: std::time::Duration = std::time::Duration::from_secs(5);
/// How long an upload may go without anything arriving.
const UPLOAD_STALL: std::time::Duration = std::time::Duration::from_mins(1);
/// What arrives of an upload is written in pieces of this size.
const UPLOAD_PIECE: usize = 256 * 1024;
/// Where files are while they arrive, under the directory of this server's media.
const ARRIVING: &str = ".arriving";
/// Files of uploads that a stop of the server broke off are removed when they are this old.
const BROKEN_OFF_AFTER: std::time::Duration = std::time::Duration::from_hours(24);
/// Bytes of a file's type and of its name that are kept.
const MAX_TYPE_BYTES: usize = 255;
const MAX_NAME_BYTES: usize = 1024;
/// Async uploads must complete within this long.
const PENDING_UPLOAD_TTL_MS: i64 = 24 * 60 * 60 * 1000;
/// The answer to whoever wants to delete a file that something here still shows. MSC2278 has none
/// for that.
const IN_USE: &str = "NET.OELE.MEDIA_IN_USE";
/// What the names of thumbnail files have between the ID and the size.
const THUMBNAIL: &str = "thumbnail";
/// Images with more pixels than this are not decoded for a thumbnail: a small file can
/// declare enormous dimensions. (Synapse's default is the same.)
const MAX_IMAGE_PIXELS: u64 = 32_000_000;
/// Memory one decode may allocate.
const MAX_DECODE_BYTES: u64 = 512 * 1024 * 1024;
/// Thumbnails generated at the same time; each holds a decoded image in memory.
static THUMBNAIL_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

/// Media to send to a client or server: a stored file is streamed from disk, not read into
/// memory first (tracker #156: each download held the whole file, up to 100 MiB, about three
/// times over).
#[derive(Debug)]
pub enum MediaBody {
    File { file: tokio::fs::File, len: u64 },
    Bytes(Vec<u8>),
}

/// Media ready to serve, see [`MediaBody`].
#[derive(Debug)]
pub struct ServedMedia {
    pub body: MediaBody,
    pub content_type: String,
    pub filename: Option<String>,
}

impl From<MediaFile> for ServedMedia {
    fn from(file: MediaFile) -> Self {
        Self {
            body: MediaBody::Bytes(file.bytes),
            content_type: file.content_type,
            filename: file.filename,
        }
    }
}

/// What a request says of the file that it uploads.
#[derive(Clone, Copy, Debug)]
pub struct Announced<'a> {
    pub content_type: Option<&'a str>,
    pub filename: Option<&'a str>,
    /// Its size, if the request says that; otherwise zero.
    pub at_least: u64,
}

/// A media file ready to serve.
#[derive(Debug)]
pub struct MediaFile {
    pub bytes: Vec<u8>,
    pub content_type: String,
    pub filename: Option<String>,
}

fn random_media_id() -> String {
    use rand::{Rng, distr::Alphanumeric};
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(24)
        .map(char::from)
        .collect()
}

/// Only safe characters end up in file names, and never a name of only dots (or none), which
/// would be the directory itself or the one above it (tracker #154). Other names map as they
/// always did, so that the files stored under them are found.
fn safe_component(s: &str) -> String {
    let name: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if name.chars().all(|c| c == '.') {
        format!("_{name}")
    } else {
        name
    }
}

/// What the copies of media may take on disk, and when they were last held to it.
#[derive(Debug)]
pub struct CopiesLimits {
    other_servers: CopiesLimit,
    previews: CopiesLimit,
    /// Wakes the worker that holds them to their sizes.
    due: tokio::sync::Notify,
}

#[derive(Debug)]
struct CopiesLimit {
    /// In bytes; `None`: no limit.
    max: Option<u64>,
    /// When a copy that was added last made the check due, and the bytes added since.
    checked: std::sync::Mutex<(Option<std::time::Instant>, u64)>,
}

impl CopiesLimits {
    pub fn new(config: &crate::config::Config) -> Self {
        let limit = |max| CopiesLimit {
            max,
            checked: std::sync::Mutex::new((None, 0)),
        };
        Self {
            other_servers: limit(config.remote_media_cache_max_bytes),
            previews: limit(config.preview_pictures_max_bytes),
            due: tokio::sync::Notify::new(),
        }
    }

    fn of(&self, copies: MediaCopies) -> &CopiesLimit {
        match copies {
            MediaCopies::OtherServers => &self.other_servers,
            MediaCopies::Previews => &self.previews,
        }
    }

    /// After a copy was stored: has its kind held to its size, when that is due.
    fn added(&self, copies: MediaCopies, bytes: i64) {
        if self.of(copies).is_due(u64::try_from(bytes).unwrap_or(0)) {
            self.due.notify_one();
        }
    }
}

impl CopiesLimit {
    /// Whether adding `bytes` should hold the copies to their size now: once a minute, or
    /// sooner when a tenth of it was added since the last time.
    fn is_due(&self, bytes: u64) -> bool {
        let (Some(max), Ok(mut checked)) = (self.max, self.checked.lock()) else {
            return false;
        };
        let (at, added) = &mut *checked;
        *added = added.saturating_add(bytes);
        let due =
            at.is_none_or(|t| t.elapsed() >= CACHE_CHECK_AFTER_FETCH_EVERY) || *added >= max / 10;
        if due {
            *at = Some(std::time::Instant::now());
            *added = 0;
        }
        due
    }
}

impl Services {
    fn media_path(&self, server_name: &ServerName, media_id: &str) -> PathBuf {
        self.config
            .media_dir
            .join(safe_component(server_name.as_str()))
            .join(safe_component(media_id))
    }

    fn thumbnail_path(
        &self,
        server_name: &ServerName,
        media_id: &str,
        t: &ThumbnailInfo,
    ) -> PathBuf {
        self.config
            .media_dir
            .join(safe_component(server_name.as_str()))
            .join(format!(
                "{}.{THUMBNAIL}.{}x{}.{}",
                safe_component(media_id),
                t.width,
                t.height,
                t.method
            ))
    }

    /// Reserve a media ID for a later upload (`/media/v1/create`). With `limited`, a user has
    /// only so many of them that wait for their file.
    pub async fn create_media_id(
        &self,
        user: &UserId,
        limited: bool,
    ) -> Result<(OwnedMxcUri, i64)> {
        let media_id = random_media_id();
        let now = now_ts();
        if limited {
            self.pending_uploads
                .add(user, &media_id, now, now + PENDING_UPLOAD_TTL_MS)?;
        }
        let reserved = self
            .store
            .create_media(&MediaInfo {
                server_name: self.config.server_name.clone(),
                media_id: media_id.clone(),
                user_id: Some(user.to_owned()),
                content_type: None,
                size: None,
                upload_name: None,
                sha256: None,
                created_ts: now,
                uploaded_ts: None,
                quarantined: false,
            })
            .await;
        if let Err(e) = reserved {
            self.pending_uploads.done(user, &media_id);
            return Err(e.into());
        }
        let uri = OwnedMxcUri::from(format!("mxc://{}/{media_id}", self.config.server_name));
        Ok((uri, now + PENDING_UPLOAD_TTL_MS))
    }

    /// The media ID that this user reserved and that nothing was uploaded for yet.
    async fn reserved_media(&self, user: &UserId, media_id: &str) -> Result<MediaInfo> {
        let server = &self.config.server_name;
        let Some(reserved) = self.store.get_media(server, media_id).await? else {
            return Err(Error::not_found("Unknown media ID."));
        };
        if reserved.user_id.as_deref() != Some(user) {
            return Err(Error::forbidden(
                "This media ID was reserved by another user.",
            ));
        }
        if reserved.uploaded_ts.is_some() {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::CannotOverwriteMedia,
                http::StatusCode::CONFLICT,
                "Media already uploaded.",
            ));
        }
        if has_expired(&reserved) {
            return Err(Error::not_found("Media ID expired."));
        }
        Ok(reserved)
    }

    /// The record of media. When its file is still to come, as its ID was reserved here, that is
    /// waited for, for `wait` at most.
    async fn media_when_uploaded(
        &self,
        server_name: &ServerName,
        media_id: &str,
        wait: std::time::Duration,
    ) -> Result<Option<MediaInfo>> {
        let mut arrivals = self.pending_uploads.arrivals(wait);
        loop {
            let found = self.store.get_media(server_name, media_id).await?;
            let to_come = (found.as_ref())
                .is_some_and(|info| info.uploaded_ts.is_none() && !has_expired(info));
            if !to_come {
                return Ok(found);
            }
            let look_again = tokio::select! {
                again = arrivals.may_have(media_id) => again,
                () = self.closing.begun() => false,
            };
            if !look_again {
                return Ok(found);
            }
        }
    }

    fn arriving_dir(&self) -> PathBuf {
        self.config
            .media_dir
            .join(safe_component(self.config.server_name.as_str()))
            .join(ARRIVING)
    }

    /// Store an upload, which is written to disk as it arrives: only a small piece of it is in
    /// memory, however long its sender takes (tracker #526). With `media_id` set, completes a
    /// previously reserved ID. With `limited`, the user can upload only so much in a day, if the server has such a limit.
    pub async fn upload_media<B, E>(
        &self,
        user: &UserId,
        media_id: Option<String>,
        said: Announced<'_>,
        limited: bool,
        file: impl futures::Stream<Item = std::result::Result<B, E>> + Send,
    ) -> Result<OwnedMxcUri>
    where
        B: AsRef<[u8]> + Send,
        E: std::fmt::Display + Send,
    {
        let Announced {
            content_type,
            filename,
            at_least,
        } = said;
        // What can be refused is refused before the file is sent.
        if at_least > self.config.max_upload {
            return Err(upload_too_large());
        }
        if let Some(id) = &media_id {
            self.reserved_media(user, id).await?;
        }
        let mut of_day = match self.config.max_upload_per_day.filter(|_| limited) {
            Some(most) => {
                let recorded =
                    |since| async move { Ok(self.store.uploaded_bytes(user, since).await?) };
                let begun = self.daily_uploads.begin(user, most, now_ts(), recorded);
                Some(begun.await?)
            }
            None => None,
        };
        let mut may_be = |size| {
            if size > self.config.max_upload {
                return Err(upload_too_large());
            }
            of_day.as_mut().map_or(Ok(()), |day| day.is_at_least(size))
        };
        may_be(at_least)?;
        let arrived = ArrivingFile::receive(&self.arriving_dir(), file, may_be).await?;
        if arrived.size < at_least {
            return Err(broken_off("The upload is shorter than announced."));
        }
        let server = self.config.server_name.clone();
        let now = now_ts();
        // Another upload for the same ID may have been first: only one completes it.
        let _turn = match &media_id {
            Some(id) => Some(self.upload_turn(id).await),
            None => None,
        };
        let (media_id, existing) = match media_id {
            Some(id) => {
                let reserved = self.reserved_media(user, &id).await?;
                (id, Some(reserved))
            }
            None => (random_media_id(), None),
        };
        let path = self.media_path(&server, &media_id);
        let (size, sha256) = arrived.store_as(&path).await?;
        let info = MediaInfo {
            server_name: server.clone(),
            media_id: media_id.clone(),
            user_id: Some(user.to_owned()),
            content_type: Some(
                content_type.map_or_else(|| "application/octet-stream".to_owned(), kept_type),
            ),
            size: Some(size),
            upload_name: filename.map(kept_name),
            sha256: Some(sha256),
            created_ts: existing.as_ref().map_or(now, |e| e.created_ts),
            uploaded_ts: Some(now),
            quarantined: false,
        };
        let recorded = if existing.is_some() {
            self.store.complete_media_upload(&info).await
        } else {
            self.store.create_media(&info).await
        };
        if let Err(e) = recorded {
            remove_unrecorded(&self.store, &server, &media_id, &path).await;
            return Err(e.into());
        }
        hold_known_content(&self.store, &info).await?;
        if let Some(day) = of_day {
            day.stored();
        }
        if existing.is_some() {
            self.pending_uploads.done(user, &media_id);
        }
        Ok(OwnedMxcUri::from(format!("mxc://{server}/{media_id}")))
    }

    /// Stores a file that this server fetched, with its record, and gives its bytes back with how
    /// that went. The one is not left without the other: a file that nobody knows of would never
    /// be removed. This has a task of its own, since a request that fetches is a GET, and those
    /// stop where they are when the client hangs up. `info` gets its size and hash here.
    async fn store_copy(
        &self,
        copies: MediaCopies,
        mut info: MediaInfo,
        bytes: Vec<u8>,
    ) -> Result<(Vec<u8>, Result<()>)> {
        let path = self.media_path(&info.server_name, &info.media_id);
        let arriving = self.arriving_dir();
        let store = Arc::clone(&self.store);
        let limits = Arc::clone(&self.copies_limits);
        let writing = self.closing.write();
        let stored = tokio::spawn(async move {
            let _writing = writing;
            let written = async {
                let arrived = ArrivingFile::whole(&arriving, &bytes).await?;
                arrived.store_as(&path).await
            };
            let stored = match written.await {
                Ok((size, sha256)) => {
                    info.size = Some(size);
                    info.sha256 = Some(sha256);
                    let recorded = match store.create_media(&info).await {
                        // One whose file was gone, or that was fetched twice at once.
                        Err(asaroton_store::Error::AlreadyExists(_)) => {
                            record_new_file(&store, &info).await
                        }
                        created => created.map_err(Error::from),
                    };
                    match recorded {
                        Ok(()) => hold_known_content(&store, &info).await,
                        failed => failed,
                    }
                }
                Err(e) => Err(e),
            };
            if stored.is_err() {
                remove_unrecorded(&store, &info.server_name, &info.media_id, &path).await;
            } else {
                limits.added(copies, info.size.unwrap_or(0));
            }
            (bytes, stored)
        });
        (stored.await).map_err(|e| Error::internal(format!("storing media: {e}")))
    }

    /// Store the picture of a link preview under a fresh ID: local media that nobody uploaded,
    /// which is how [`MediaCopies::Previews`] knows it. Together they are held to
    /// `preview_pictures_max_bytes`.
    pub async fn store_preview_picture(
        &self,
        bytes: Vec<u8>,
        content_type: &str,
    ) -> Result<OwnedMxcUri> {
        let server = self.config.server_name.clone();
        let media_id = random_media_id();
        let now = now_ts();
        let info = MediaInfo {
            server_name: server.clone(),
            media_id: media_id.clone(),
            user_id: None,
            content_type: Some(kept_type(content_type)),
            size: None,
            upload_name: None,
            sha256: None,
            created_ts: now,
            uploaded_ts: Some(now),
            quarantined: false,
        };
        let (_, stored) = self.store_copy(MediaCopies::Previews, info, bytes).await?;
        stored?;
        Ok(OwnedMxcUri::from(format!("mxc://{server}/{media_id}")))
    }

    /// Media to send on: a stored file is opened, not read. Another server's media that is not here
    /// yet is fetched over federation and cached. A file that is still to be uploaded here is
    /// waited for, for `wait` at most.
    pub async fn serve_media(
        &self,
        server_name: &ServerName,
        media_id: &str,
        wait: std::time::Duration,
    ) -> Result<ServedMedia> {
        let info = self
            .media_when_uploaded(server_name, media_id, wait)
            .await?;
        let served = match info {
            Some(info) => self.open_if_here(info).await?,
            None => None,
        };
        match served {
            Some(served) => Ok(served),
            None if server_name != self.config.server_name => {
                self.fetch_remote_media_once(server_name, media_id).await
            }
            None => Err(Error::not_found("Media not found.")),
        }
    }

    /// Media for the deprecated unauthenticated endpoints, as far as [`LegacyMedia`] allows.
    /// Frozen, nothing is fetched. A stored file is opened, not read.
    pub async fn serve_media_unauthenticated(
        &self,
        server_name: &ServerName,
        media_id: &str,
        wait: std::time::Duration,
    ) -> Result<ServedMedia> {
        match self.config.legacy_media {
            LegacyMedia::Open => self.serve_media(server_name, media_id, wait).await,
            LegacyMedia::FrozenSince(since) => {
                let info = self
                    .media_stored_before(server_name, media_id, since)
                    .await?;
                self.open_media(info).await
            }
            LegacyMedia::Off => Err(legacy_media_off()),
        }
    }

    /// Fetch another server's media, one fetch per file at a time: a request that finds one
    /// under way waits for it and is answered from the copy it made. Before, each of many
    /// requests at once for a file not here yet fetched it into memory (tracker #152).
    async fn fetch_remote_media_once(
        &self,
        server_name: &ServerName,
        media_id: &str,
    ) -> Result<ServedMedia> {
        // Held until this one is done, or its client is gone. Nobody removes the copy before it
        // is open here.
        let _turn = self.media_turn(server_name, media_id).await;
        if let Some(info) = self.store.get_media(server_name, media_id).await?
            && let Some(served) = self.open_if_here(info).await?
        {
            return Ok(served);
        }
        for (places, most) in [
            (&self.remote_media, SMALL_REMOTE_BYTES),
            (&self.large_remote_media, MAX_REMOTE_BYTES),
        ] {
            // Given back before the file waits among the large ones.
            let _place_of_server = places.of_one(server_name).await?;
            let _place = places.common().await?;
            if let Some(served) = self.fetch_remote_media(server_name, media_id, most).await? {
                return Ok(served);
            }
        }
        Err(Error::matrix(
            ruma::api::error::ErrorKind::TooLarge,
            http::StatusCode::BAD_GATEWAY,
            "The remote content is too large.",
        ))
    }

    /// Makes a record without a file for media of another server that is not here, so that an
    /// administrator can quarantine it before anybody asks for it.
    pub async fn note_remote_media(&self, server: &ServerName, media_id: &str) -> Result<()> {
        let uri = OwnedMxcUri::from(format!("mxc://{server}/{media_id}"));
        if server == self.config.server_name
            || !uri.is_valid()
            || (self.store.get_media(server, media_id).await?).is_some()
        {
            return Ok(());
        }
        let now = now_ts();
        let noted = MediaInfo {
            server_name: server.to_owned(),
            media_id: media_id.to_owned(),
            user_id: None,
            content_type: None,
            size: None,
            upload_name: None,
            sha256: None,
            created_ts: now,
            uploaded_ts: Some(now),
            quarantined: false,
        };
        match self.store.create_media(&noted).await {
            // It was fetched just now.
            Ok(()) | Err(asaroton_store::Error::AlreadyExists(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Forgets the IDs that were reserved and that no file came for in time.
    async fn forget_unused_ids(&self) {
        let now = now_ts();
        self.pending_uploads.sweep(now);
        self.daily_uploads.sweep(now);
        // An hour more: an upload may be finishing.
        let before = now - PENDING_UPLOAD_TTL_MS - 60 * 60 * 1000;
        match self.store.delete_unused_media_ids(before).await {
            Ok(0) => {}
            Ok(removed) => tracing::info!(removed, "forgot media IDs that were never used"),
            Err(e) => tracing::warn!(error = %e, "removing unused media IDs failed"),
        }
    }

    async fn trim_copies_logged(&self, copies: MediaCopies) {
        if let Err(e) = self.trim_copies(copies).await {
            tracing::warn!(error = %e, ?copies, "holding the copies of media to their size failed");
        }
    }

    /// Hold copies of media to their size: when they take more, remove those fetched longest
    /// ago until they take nine tenths of it. They are fetched again when asked for.
    async fn trim_copies(&self, copies: MediaCopies) -> Result<()> {
        let Some(max) = self.copies_limits.of(copies).max else {
            return Ok(());
        };
        let max = i64::try_from(max).unwrap_or(i64::MAX);
        let local = &self.config.server_name;
        let mut total = self.store.copied_media_bytes(local, copies).await?;
        if total <= max {
            return Ok(());
        }
        let target = max / 10 * 9;
        let (mut removed, mut freed) = (0u64, 0i64);
        loop {
            let before = removed;
            for info in self.store.oldest_copied_media(local, copies, 100).await? {
                if total <= target {
                    break;
                }
                // A fetch of the same file would lose it again, and keep its record. One that
                // takes long does not hold up the others.
                let turn = self.media_turn(&info.server_name, &info.media_id);
                let Ok(_turn) = tokio::time::timeout(TRIM_WAITS, turn).await else {
                    continue;
                };
                // An administrator may keep it by now, or it was fetched again.
                let now = self.store.get_media(&info.server_name, &info.media_id);
                if !(now.await?).is_some_and(|f| !f.quarantined && f.created_ts == info.created_ts)
                {
                    continue;
                }
                // The record and the file go together, also when the server is told to stop.
                let Some(_removing) = self.closing.own_write() else {
                    return Ok(());
                };
                let thumbs = self
                    .store
                    .thumbnails(&info.server_name, &info.media_id)
                    .await?;
                // The record first: a request after it fetches the file again.
                self.store
                    .delete_media(&info.server_name, &info.media_id)
                    .await?;
                let _ = tokio::fs::remove_file(self.media_path(&info.server_name, &info.media_id))
                    .await;
                let mut bytes = MediaCopies::on_disk(info.size.unwrap_or(0));
                for t in &thumbs {
                    let _ = tokio::fs::remove_file(self.thumbnail_path(
                        &info.server_name,
                        &info.media_id,
                        t,
                    ))
                    .await;
                    bytes += MediaCopies::on_disk(t.size);
                }
                self.remove_thumbnail_files(&info.server_name, &info.media_id)
                    .await;
                total -= bytes;
                freed += bytes;
                removed += 1;
            }
            // Where nothing could go, the next round finds the same ones.
            if total <= target || removed == before {
                break;
            }
        }
        tracing::info!(
            ?copies,
            removed,
            freed_bytes = freed,
            left_bytes = total,
            max_bytes = max,
            "the copies of media were over their size: removed those fetched longest ago"
        );
        Ok(())
    }

    /// Delete a file for the user who uploaded it (MSC2278), unless something here still shows it.
    pub async fn delete_own_media(
        &self,
        user: &UserId,
        server: &ServerName,
        id: &str,
    ) -> Result<()> {
        if server != self.server_name() {
            return Err(Error::forbidden(
                "Only the server that a file was uploaded to can delete it.",
            ));
        }
        let absent = || Error::not_found("There is no such file here.");
        // Nobody else does something with it between the look and the removal.
        let turn = self.media_turn(server, id).await;
        // An ID for which the upload has yet to come has no file, and nor has what stayed of one
        // that was deleted while it was in quarantine.
        let file = (self.store.get_media(server, id).await?)
            .filter(|file| file.uploaded_ts.is_some() && file.size.is_some())
            .ok_or_else(absent)?;
        if file.user_id.as_deref() != Some(user) {
            return Err(Error::forbidden("Someone else uploaded this file."));
        }
        let hold = self.store.media_hold(&file).await?;
        if file.quarantined || hold == Some(MediaHold::Protected) {
            return Err(Error::forbidden("An administrator keeps this file."));
        }
        let in_use = |message| Err(Error::custom(IN_USE, http::StatusCode::CONFLICT, message));
        match hold {
            Some(MediaHold::InUse) => {
                return in_use("An avatar or an event that is not redacted still shows this file.");
            }
            Some(MediaHold::NotYetKnown) => {
                return in_use(
                    "The server is still finding out where its older files are shown. Try again later.",
                );
            }
            Some(MediaHold::Protected) | None => {}
        }
        if self.remove_media(&turn, server, id).await? {
            Ok(())
        } else {
            Err(absent())
        }
    }

    /// Remove an original and its recorded thumbnails. A retry tolerates already removed
    /// files while retaining the database record until file cleanup has succeeded. When it is in
    /// quarantine, its content stays that. Whether there was a file until now.
    pub async fn delete_managed_media(&self, server: &ServerName, id: &str) -> Result<bool> {
        let turn = self.media_turn(server, id).await;
        if self.store.get_media(server, id).await?.is_none() {
            return Ok(false);
        }
        self.remove_media(&turn, server, id).await
    }

    /// As [`Self::delete_managed_media`], but not when it is quarantined by now.
    pub async fn delete_unless_quarantined(&self, server: &ServerName, id: &str) -> Result<bool> {
        let turn = self.media_turn(server, id).await;
        match self.store.get_media(server, id).await? {
            Some(file) if !file.quarantined => self.remove_media(&turn, server, id).await,
            _ => Ok(false),
        }
    }

    async fn remove_media(
        &self,
        _: &crate::txn::TxnTurn,
        server: &ServerName,
        id: &str,
    ) -> Result<bool> {
        let thumbs = self.store.thumbnails(server, id).await?;
        let mut paths: Vec<_> = thumbs
            .iter()
            .map(|t| self.thumbnail_path(server, id, t))
            .collect();
        paths.push(self.media_path(server, id));
        for path in paths {
            match tokio::fs::remove_file(path).await {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(Error::internal(format!("Cannot remove stored media: {e}"))),
            }
        }
        let removed = self.store.delete_media_record(server, id).await?;
        self.remove_thumbnail_files(server, id).await;
        Ok(removed)
    }

    /// Removes the thumbnails of a picture that is gone, also one that was made while
    /// the picture was being removed.
    async fn remove_thumbnail_files(&self, server: &ServerName, id: &str) {
        for (width, height, method) in THUMBNAIL_SIZES {
            let info = ThumbnailInfo {
                width,
                height,
                method: method.to_owned(),
                content_type: String::new(),
                size: 0,
            };
            let path = self.thumbnail_path(server, id, &info);
            let _ = tokio::fs::remove_file(old_thumbnail(&path)).await;
            let _ = tokio::fs::remove_file(path).await;
        }
    }

    /// The record of media the frozen unauthenticated endpoints may serve (see
    /// [`stored_before_freeze`]). Anything else is not found, whether it exists or not.
    async fn media_stored_before(
        &self,
        server_name: &ServerName,
        media_id: &str,
        since: i64,
    ) -> Result<MediaInfo> {
        match self.store.get_media(server_name, media_id).await? {
            Some(info) if stored_before_freeze(&info, since) => Ok(info),
            _ => Err(legacy_media_frozen()),
        }
    }

    /// Media that has a record here, opened to be streamed.
    async fn open_media(&self, info: MediaInfo) -> Result<ServedMedia> {
        (self.open_if_here(info).await?).ok_or_else(|| Error::not_found("Media not found."))
    }

    /// Whether the file of this media is here, whole.
    async fn is_here(&self, server_name: &ServerName, media_id: &str) -> bool {
        let Ok(Some(info)) = self.store.get_media(server_name, media_id).await else {
            return false;
        };
        match tokio::fs::metadata(self.media_path(server_name, media_id)).await {
            Ok(file) => is_whole(&info, file.len()),
            Err(e) => e.kind() != std::io::ErrorKind::NotFound,
        }
    }

    /// As [`Self::open_media`]; `None` when there is a record, but no file, or not all of it.
    async fn open_if_here(&self, info: MediaInfo) -> Result<Option<ServedMedia>> {
        Self::servable(&info)?;
        let path = self.media_path(&info.server_name, &info.media_id);
        let file = match tokio::fs::File::open(path).await {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(Error::not_found("Media not found.")),
        };
        let len = file
            .metadata()
            .await
            .map_err(|_| Error::not_found("Media not found."))?
            .len();
        if !is_whole(&info, len) {
            return Ok(None);
        }
        self.store
            .mark_media_accessed(info.server_name.as_str(), &info.media_id, now_ts())
            .await?;
        Ok(Some(ServedMedia {
            body: MediaBody::File { file, len },
            content_type: info
                .content_type
                .unwrap_or_else(|| "application/octet-stream".into()),
            filename: info.upload_name,
        }))
    }

    /// Whether media with this record may be served: uploaded, and not quarantined.
    fn servable(info: &MediaInfo) -> Result<()> {
        if info.uploaded_ts.is_none() {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::NotYetUploaded,
                http::StatusCode::GATEWAY_TIMEOUT,
                "Media has not been uploaded yet.",
            ));
        }
        if info.quarantined {
            return Err(Error::not_found("Media not found."));
        }
        Ok(())
    }

    /// Fetches the file and keeps it. From then on it is read from its copy: many may have waited
    /// for it, and each would hold all of it in memory. `None` when it is larger than `most`.
    async fn fetch_remote_media(
        &self,
        server_name: &ServerName,
        media_id: &str,
        most: usize,
    ) -> Result<Option<ServedMedia>> {
        let hooks = self.federation();
        let file = hooks.remote_media(server_name, media_id, most).await?;
        let Some((bytes, content_type, filename)) = file else {
            return Ok(None);
        };
        let content_type = kept_type(&content_type);
        let filename = filename.as_deref().map(kept_name);
        // Cache locally. A file that could not be written must not be recorded: the record
        // would make every later request fail instead of fetching the media again.
        let info = MediaInfo {
            server_name: server_name.to_owned(),
            media_id: media_id.to_owned(),
            user_id: None,
            content_type: Some(content_type.clone()),
            size: None,
            upload_name: filename.clone(),
            sha256: None,
            created_ts: now_ts(),
            uploaded_ts: Some(now_ts()),
            quarantined: false,
        };
        let (bytes, stored) = self
            .store_copy(MediaCopies::OtherServers, info, bytes)
            .await?;
        match stored {
            Ok(()) => {
                if let Some(info) = self.store.get_media(server_name, media_id).await?
                    && let Some(served) = self.open_if_here(info).await?
                {
                    return Ok(Some(served));
                }
            }
            Err(e) => {
                tracing::warn!(%server_name, media_id, error = %e, "could not cache remote media");
            }
        }
        let (bytes, content) = tokio::task::spawn_blocking(move || {
            let content = hex::encode(Sha256::digest(&bytes));
            (bytes, content)
        })
        .await
        .map_err(|e| Error::internal(e.to_string()))?;
        if self.store.content_in_quarantine(&content).await? {
            return Err(Error::not_found("Media not found."));
        }
        let file = MediaFile {
            bytes,
            content_type,
            filename,
        };
        Ok(Some(file.into()))
    }

    /// A thumbnail, generated on first request and cached on disk. A picture that is still to be
    /// uploaded here is waited for, for `wait` at most.
    pub async fn get_thumbnail(
        &self,
        server_name: &ServerName,
        media_id: &str,
        width: u32,
        height: u32,
        method: &str,
        wait: std::time::Duration,
    ) -> Result<MediaFile> {
        self.media_when_uploaded(server_name, media_id, wait)
            .await?;
        self.thumbnail(server_name, media_id, width, height, method, true)
            .await
    }

    /// A thumbnail for the deprecated unauthenticated endpoint, as far as [`LegacyMedia`]
    /// allows: frozen, only of media stored here before the freeze. One that was not made yet
    /// is made from the file here; nothing is fetched.
    pub async fn get_thumbnail_unauthenticated(
        &self,
        server_name: &ServerName,
        media_id: &str,
        width: u32,
        height: u32,
        method: &str,
        wait: std::time::Duration,
    ) -> Result<MediaFile> {
        match self.config.legacy_media {
            LegacyMedia::Open => {
                self.get_thumbnail(server_name, media_id, width, height, method, wait)
                    .await
            }
            LegacyMedia::FrozenSince(since) => {
                self.media_stored_before(server_name, media_id, since)
                    .await?;
                self.thumbnail(server_name, media_id, width, height, method, false)
                    .await
            }
            LegacyMedia::Off => Err(legacy_media_off()),
        }
    }

    /// A thumbnail, made on first request and kept on disk. With `fetch`, a picture of another
    /// server that is not here is fetched for it.
    async fn thumbnail(
        &self,
        server_name: &ServerName,
        media_id: &str,
        width: u32,
        height: u32,
        method: &str,
        fetch: bool,
    ) -> Result<MediaFile> {
        // Snap to the spec's suggested sizes so the cache stays small.
        let size = snap_thumbnail_size(width, height, method);
        if !fetch || server_name == self.config.server_name {
            return self.thumbnail_of_copy(server_name, media_id, size).await;
        }
        let fetched = (self.store.get_media(server_name, media_id).await?).is_none();
        if fetched {
            self.fetch_remote_media_once(server_name, media_id).await?;
        }
        match self.thumbnail_of_copy(server_name, media_id, size).await {
            // The copy was removed meanwhile, or had lost its file.
            // One that was fetched just now could not be kept, and would be lost again.
            Err(_) if !fetched && !self.is_here(server_name, media_id).await => {
                self.fetch_remote_media_once(server_name, media_id).await?;
                self.thumbnail_of_copy(server_name, media_id, size).await
            }
            made => made,
        }
    }

    /// A thumbnail of a picture that is here.
    async fn thumbnail_of_copy(
        &self,
        server_name: &ServerName,
        media_id: &str,
        size: (u32, u32, &'static str),
    ) -> Result<MediaFile> {
        if let Some(kept) = self.kept_thumbnail(server_name, media_id, size).await? {
            return Ok(kept);
        }
        let slot = THUMBNAIL_SLOTS
            .acquire()
            .await
            .map_err(|e| Error::internal(e.to_string()))?;
        // Another request may have made it while this one waited.
        if let Some(kept) = self.kept_thumbnail(server_name, media_id, size).await? {
            return Ok(kept);
        }
        self.make_thumbnail(slot, server_name, media_id, size).await
    }

    /// The thumbnail of this size if it was made before. Refuses when the picture may not be
    /// seen, or cannot have thumbnails.
    async fn kept_thumbnail(
        &self,
        server_name: &ServerName,
        media_id: &str,
        (width, height, method): (u32, u32, &str),
    ) -> Result<Option<MediaFile>> {
        let Some(original) = self.store.get_media(server_name, media_id).await? else {
            return Err(Error::not_found("Media not found."));
        };
        // A quarantined original has no thumbnails either, cached or not (tracker #123): a
        // thumbnail made before the quarantine must not keep showing it.
        Self::servable(&original)?;
        if !(original.content_type).is_some_and(|t| t.starts_with("image/")) {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::BAD_REQUEST,
                "Cannot thumbnail non-image media.",
            ));
        }
        let made = self.store.thumbnails(server_name, media_id).await?;
        let Some(kept) = (made.iter())
            .find(|t| (t.width, t.height, t.method.as_str()) == (width, height, method))
        else {
            return Ok(None);
        };
        let Ok(bytes) = tokio::fs::read(self.thumbnail_path(server_name, media_id, kept)).await
        else {
            return Ok(None);
        };
        if i64::try_from(bytes.len()) != Ok(kept.size) {
            return Ok(None);
        }
        self.store
            .mark_media_accessed(server_name.as_str(), media_id, now_ts())
            .await?;
        Ok(Some(MediaFile {
            bytes,
            content_type: kept.content_type.clone(),
            filename: None,
        }))
    }

    /// Makes a thumbnail and keeps it. This has a task of its own, which holds the `slot`: the
    /// work goes on when the client hangs up, and must count for as long as it does.
    async fn make_thumbnail(
        &self,
        slot: tokio::sync::SemaphorePermit<'static>,
        server_name: &ServerName,
        media_id: &str,
        (width, height, method): (u32, u32, &'static str),
    ) -> Result<MediaFile> {
        let mut info = ThumbnailInfo {
            width,
            height,
            method: method.to_owned(),
            content_type: "image/png".to_owned(),
            size: 0,
        };
        let original = self.media_path(server_name, media_id);
        let path = self.thumbnail_path(server_name, media_id, &info);
        let (server_name, media_id) = (server_name.to_owned(), media_id.to_owned());
        let local = server_name == self.config.server_name;
        let arriving = self.arriving_dir();
        let store = Arc::clone(&self.store);
        let limits = Arc::clone(&self.copies_limits);
        let writing = self.closing.write();
        let made = tokio::spawn(async move {
            let _held = (slot, writing);
            let src = tokio::fs::read(original)
                .await
                .map_err(|_| Error::not_found("Media not found."))?;
            let recorded = store.get_media(&server_name, &media_id).await?;
            if !recorded.is_none_or(|info| is_whole(&info, src.len() as u64)) {
                return Err(Error::not_found("Media not found."));
            }
            let bytes = tokio::task::spawn_blocking(move || {
                generate_thumbnail(&src, width, height, method, local)
            })
            .await
            .map_err(|e| Error::internal(e.to_string()))??;
            store
                .mark_media_accessed(server_name.as_str(), &media_id, now_ts())
                .await?;
            // One that cannot be kept is made again the next time.
            let kept = async {
                let arrived = ArrivingFile::whole(&arriving, &bytes).await?;
                (info.size, _) = arrived.store_as(&path).await?;
                store.add_thumbnail(&server_name, &media_id, &info).await?;
                limits.added(
                    if local {
                        MediaCopies::Previews
                    } else {
                        MediaCopies::OtherServers
                    },
                    info.size,
                );
                Ok::<_, Error>(())
            };
            if let Err(e) = kept.await {
                tracing::warn!(%server_name, media_id, error = %e, "could not keep a thumbnail");
                let _ = tokio::fs::remove_file(&path).await;
            }
            let _ = tokio::fs::remove_file(old_thumbnail(&path)).await;
            // The picture may have been removed meanwhile, and its thumbnails with it.
            if matches!(store.get_media(&server_name, &media_id).await, Ok(None)) {
                store.delete_media(&server_name, &media_id).await?;
                let _ = tokio::fs::remove_file(&path).await;
            }
            Ok::<_, Error>(bytes)
        });
        Ok(MediaFile {
            bytes: (made.await).map_err(|e| Error::internal(e.to_string()))??,
            content_type: "image/png".to_owned(),
            filename: None,
        })
    }
}

/// Whether an ID that was reserved can no longer be used.
fn has_expired(reserved: &MediaInfo) -> bool {
    now_ts() - reserved.created_ts > PENDING_UPLOAD_TTL_MS
}

/// Whether a file of `len` bytes is all of the media with this record. After a power failure
/// a file may be there without what was in it. Of one that is longer the record is wrong, as it
/// can be when it came from another server's database: nothing is missing from the file.
fn is_whole(info: &MediaInfo, len: u64) -> bool {
    let whole = (info.size).is_none_or(|size| u64::try_from(size).is_ok_and(|size| len >= size));
    if !whole {
        tracing::warn!(
            server_name = %info.server_name,
            media_id = info.media_id,
            recorded = info.size,
            found = len,
            "a media file is shorter than was recorded for it, and is not served"
        );
    }
    whole
}

/// A new file with the content of one that an administrator put in quarantine is there too, from
/// the start.
async fn hold_known_content(store: &asaroton_store::DynStore, file: &MediaInfo) -> Result<()> {
    let (server, id) = (file.server_name.as_str(), file.media_id.as_str());
    if let Some(content) = &file.sha256
        && store.hold_known_content(server, id, content).await?
    {
        tracing::info!(
            server_name = server,
            media_id = id,
            user_id = file.user_id.as_ref().map(tracing::field::display),
            "a new file is in quarantine, since it has the content of one that is"
        );
    }
    Ok(())
}

/// Records the size and the hash of a file that was fetched again, and its type and name when they
/// were not known. The rest stays as it was: the freeze of the unauthenticated endpoints goes by when
/// the first copy was made, and an administrator may have quarantined it meanwhile.
async fn record_new_file(store: &asaroton_store::DynStore, file: &MediaInfo) -> Result<()> {
    if let Some(kept) = store.get_media(&file.server_name, &file.media_id).await?
        && kept.size != file.size
    {
        let kept = MediaInfo {
            size: file.size,
            sha256: file.sha256.clone(),
            content_type: kept.content_type.or_else(|| file.content_type.clone()),
            upload_name: kept.upload_name.or_else(|| file.upload_name.clone()),
            ..kept
        };
        store.complete_media_upload(&kept).await?;
    }
    Ok(())
}

/// Where the thumbnail that is now at `path` was kept until the end of 2026. Those of photos that
/// were taken with the camera held upright lay on their side, so all are made again when they are
/// asked for.
fn old_thumbnail(path: &std::path::Path) -> PathBuf {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let (id, size) = name
        .rsplit_once(&format!(".{THUMBNAIL}."))
        .unwrap_or((&name, ""));
    path.with_file_name(format!("{id}.thumb.{size}"))
}

/// Whether the frozen unauthenticated endpoints may serve media with this record: it was
/// stored here before the freeze at `since`, as an upload completed then or as another
/// server's media cached then ("for remote media, 'newly-uploaded' is determined by the date
/// the cache was populated"), and it is not quarantined.
fn stored_before_freeze(info: &MediaInfo, since: i64) -> bool {
    !info.quarantined && info.uploaded_ts.is_some_and(|stored| stored < since)
}

/// The answer of the frozen unauthenticated endpoints for media they do not serve. The spec
/// allows 404 `M_NOT_FOUND` for media that exists, and it is the same answer for media that
/// does not, so that it tells nobody what is here.
fn legacy_media_frozen() -> Error {
    Error::not_found(
        "Media not found: unauthenticated media access is frozen here; use /_matrix/client/v1/media.",
    )
}

/// The answer of the unauthenticated endpoints when they are switched off.
fn legacy_media_off() -> Error {
    Error::not_found(
        "Media not found: this server serves media only with authentication; use /_matrix/client/v1/media.",
    )
}

/// The thumbnails that are made: the sizes that the spec recommends, and a large cropped one.
const THUMBNAIL_SIZES: [(u32, u32, &str); 6] = [
    (32, 32, "crop"),
    (96, 96, "crop"),
    (320, 240, "scale"),
    (640, 480, "scale"),
    (800, 600, "scale"),
    (800, 600, "crop"),
];

/// The smallest of [`THUMBNAIL_SIZES`] that covers the request, or else the largest.
fn snap_thumbnail_size(width: u32, height: u32, method: &str) -> (u32, u32, &'static str) {
    let method = if method == "crop" { "crop" } else { "scale" };
    (THUMBNAIL_SIZES.into_iter())
        .find(|(w, h, m)| *m == method && *w >= width && *h >= height)
        .unwrap_or((800, 600, method))
}

/// The formats that are read at all: what clients send as pictures (tracker #151: BMP, ICO
/// and TIFF were decoded too, whatever the media's declared type).
const READ_FORMATS: [image::ImageFormat; 4] = [
    image::ImageFormat::Png,
    image::ImageFormat::Jpeg,
    image::ImageFormat::Gif,
    image::ImageFormat::WebP,
];

/// A reader for an image in one of [`READ_FORMATS`], told by its first bytes.
fn image_reader(src: &[u8]) -> Option<image::ImageReader<std::io::Cursor<&[u8]>>> {
    let reader = image::ImageReader::new(std::io::Cursor::new(src))
        .with_guessed_format()
        .ok()?;
    READ_FORMATS.contains(&reader.format()?).then_some(reader)
}

/// The pixel dimensions an image declares, read from its header without decoding it.
pub fn image_dimensions(src: &[u8]) -> Option<(u32, u32)> {
    image_reader(src)?.into_dimensions().ok()
}

fn generate_thumbnail(
    src: &[u8],
    width: u32,
    height: u32,
    method: &str,
    local: bool,
) -> Result<Vec<u8>> {
    let undecodable = |e: &dyn std::fmt::Display| {
        Error::matrix(
            ruma::api::error::ErrorKind::Unknown,
            http::StatusCode::BAD_REQUEST,
            format!("Cannot decode image: {e}"),
        )
    };
    // Look at the declared size before decoding anything.
    let Some((w, h)) = image_dimensions(src) else {
        return Err(undecodable(&"unrecognised image"));
    };
    if u64::from(w) * u64::from(h) > MAX_IMAGE_PIXELS {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::TooLarge,
            if local {
                http::StatusCode::PAYLOAD_TOO_LARGE
            } else {
                http::StatusCode::BAD_GATEWAY
            },
            format!("The image is too large to thumbnail ({w}x{h} pixels)."),
        ));
    }
    let Some(mut reader) = image_reader(src) else {
        return Err(undecodable(&"unrecognised image"));
    };
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(MAX_DECODE_BYTES);
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(|e| undecodable(&e))?;
    // A camera that was held upright tells so beside the picture, and a thumbnail does not.
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let img = image::DynamicImage::from_decoder(decoder).map_err(|e| undecodable(&e))?;
    let (width, height) = match orientation {
        Orientation::Rotate90
        | Orientation::Rotate270
        | Orientation::Rotate90FlipH
        | Orientation::Rotate270FlipH => (height, width),
        _ => (width, height),
    };
    // "Servers MUST NOT upscale thumbnails under any circumstance."
    let mut thumb = if method == "crop" {
        img.resize_to_fill(
            width.min(w),
            height.min(h),
            image::imageops::FilterType::Lanczos3,
        )
    } else if w <= width && h <= height {
        img
    } else {
        img.resize(width, height, image::imageops::FilterType::Lanczos3)
    };
    thumb.apply_orientation(orientation);
    let mut out = std::io::Cursor::new(Vec::new());
    thumb
        .write_to(&mut out, image::ImageFormat::Png)
        .map_err(|e| Error::internal(format!("encoding thumbnail: {e}")))?;
    Ok(out.into_inner())
}

/// The name of a file as somebody else chose it, as it is kept: of a sensible length, and without
/// NUL characters, which the database cannot hold.
fn kept_name(name: &str) -> String {
    let name = &name[..name.floor_char_boundary(MAX_NAME_BYTES)];
    name.replace('\0', "")
}

/// The type of a file, likewise. A long one is no type.
fn kept_type(content_type: &str) -> String {
    if content_type.len() > MAX_TYPE_BYTES || content_type.contains('\0') {
        "application/octet-stream".to_owned()
    } else {
        content_type.to_owned()
    }
}

/// Removes a file whose record could not be written. Unless it is there after all, or that
/// cannot be told: a write whose answer was lost may have been done.
async fn remove_unrecorded(
    store: &asaroton_store::DynStore,
    server: &ServerName,
    media_id: &str,
    path: &std::path::Path,
) {
    let recorded = store.get_media(server, media_id).await;
    if recorded.is_ok_and(|info| info.is_none_or(|info| info.uploaded_ts.is_none())) {
        let _ = tokio::fs::remove_file(path).await;
    }
}

fn upload_too_large() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::TooLarge,
        http::StatusCode::PAYLOAD_TOO_LARGE,
        "Upload too large.",
    )
}

/// A file that arrives, under a name of its own until all of it is there. Dropped before that,
/// it is removed: its sender went away, or it was refused.
struct ArrivingFile {
    path: PathBuf,
    size: u64,
    sha256: String,
}

impl Drop for ArrivingFile {
    fn drop(&mut self) {
        // Gone already when it was stored.
        let _ = std::fs::remove_file(&self.path);
    }
}

impl ArrivingFile {
    /// A file that is here already.
    async fn whole(dir: &std::path::Path, bytes: &[u8]) -> Result<Self> {
        let whole = [Ok::<_, std::convert::Infallible>(bytes)];
        Self::receive(dir, futures::stream::iter(whole), |_| Ok(())).await
    }

    /// `may_be` is told how large the file is so far, and can refuse it.
    async fn receive<B: AsRef<[u8]>, E: std::fmt::Display>(
        dir: &std::path::Path,
        file: impl futures::Stream<Item = std::result::Result<B, E>>,
        mut may_be: impl FnMut(u64) -> Result<()>,
    ) -> Result<Self> {
        use futures::StreamExt as _;
        use tokio::io::AsyncWriteExt as _;

        let writing = |e: std::io::Error| Error::internal(format!("writing media: {e}"));
        let mut file = std::pin::pin!(file);
        tokio::fs::create_dir_all(dir)
            .await
            .map_err(|e| Error::internal(format!("media dir: {e}")))?;
        let mut arriving = Self {
            path: dir.join(random_media_id()),
            size: 0,
            sha256: String::new(),
        };
        let out = tokio::fs::File::create(&arriving.path)
            .await
            .map_err(writing)?;
        let mut out = tokio::io::BufWriter::with_capacity(UPLOAD_PIECE, out);
        let mut digest = Sha256::new();
        while let Some(piece) = tokio::time::timeout(UPLOAD_STALL, file.next())
            .await
            .map_err(|_| broken_off("The upload stopped arriving."))?
        {
            let piece = piece.map_err(|e| broken_off(&format!("The upload broke off: {e}")))?;
            let piece = piece.as_ref();
            arriving.size += u64::try_from(piece.len()).unwrap_or(u64::MAX);
            may_be(arriving.size)?;
            digest.update(piece);
            out.write_all(piece).await.map_err(writing)?;
        }
        out.flush().await.map_err(writing)?;
        // A power failure must not leave a record of a file without its bytes.
        out.get_ref().sync_all().await.map_err(writing)?;
        arriving.sha256 = hex::encode(digest.finalize());
        Ok(arriving)
    }

    /// Gives the file its place in the store; its size and its hash.
    async fn store_as(mut self, path: &std::path::Path) -> Result<(i64, String)> {
        let store = async {
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let renamed = match tokio::fs::rename(&self.path, path).await {
                // The directory of another server's media may be a link to another disk.
                Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                    let mut beside = path.as_os_str().to_owned();
                    beside.push(".arriving");
                    let stored = async {
                        tokio::fs::copy(&self.path, &beside).await?;
                        tokio::fs::File::open(&beside).await?.sync_all().await?;
                        tokio::fs::rename(&beside, path).await
                    };
                    let stored = stored.await;
                    if stored.is_err() {
                        let _ = tokio::fs::remove_file(&beside).await;
                    }
                    stored
                }
                renamed => renamed,
            };
            renamed?;
            // The new name is to be there after a power failure, too.
            if let Some(parent) = path.parent() {
                tokio::fs::File::open(parent).await?.sync_all().await?;
            }
            Ok::<_, std::io::Error>(())
        };
        store
            .await
            .map_err(|e| Error::internal(format!("storing media: {e}")))?;
        let size = i64::try_from(self.size).unwrap_or(i64::MAX);
        Ok((size, std::mem::take(&mut self.sha256)))
    }

    /// Removes what a stop of the server left half-way.
    async fn remove_broken_off(dir: &std::path::Path) -> std::io::Result<u64> {
        let mut files = match tokio::fs::read_dir(dir).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            files => files?,
        };
        let mut removed = 0;
        while let Some(file) = files.next_entry().await? {
            let changed = file.metadata().await?.modified()?;
            if changed.elapsed().is_ok_and(|age| age > BROKEN_OFF_AFTER) {
                tokio::fs::remove_file(file.path()).await?;
                removed += 1;
            }
        }
        Ok(removed)
    }
}

fn broken_off(message: &str) -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::Unknown,
        http::StatusCode::BAD_REQUEST,
        message,
    )
}

/// Hold the copies of media to their sizes, hourly, starting a few minutes after start.
pub fn start_worker(services: Arc<Services>) {
    let mib = |max: Option<u64>| {
        max.map_or_else(
            || "no limit".to_owned(),
            |max| format!("{} MiB", max / (1024 * 1024)),
        )
    };
    tracing::info!(
        other_servers = mib(services.config.remote_media_cache_max_bytes),
        preview_pictures = mib(services.config.preview_pictures_max_bytes),
        "the most that copies of media take on disk, checked hourly"
    );
    keep_going("copies of media", services, |services| async move {
        let mut hourly = tokio::time::Instant::now() + std::time::Duration::from_mins(5);
        loop {
            // Sooner when a copy that was stored made it due.
            let due = services.copies_limits.due.notified();
            if tokio::time::timeout_at(hourly, due).await.is_err() {
                hourly = tokio::time::Instant::now() + CACHE_CHECK_EVERY;
                match ArrivingFile::remove_broken_off(&services.arriving_dir()).await {
                    Ok(0) => {}
                    Ok(removed) => tracing::info!(removed, "removed uploads that never finished"),
                    Err(e) => tracing::warn!(error = %e, "looking for unfinished uploads failed"),
                }
                services.forget_unused_ids().await;
            }
            for copies in [MediaCopies::OtherServers, MediaCopies::Previews] {
                services.trim_copies_logged(copies).await;
            }
        }
    });
}

/// Parse an `mxc://server/id` URI.
pub fn parse_mxc(uri: &str) -> Option<(OwnedServerName, String)> {
    let rest = uri.strip_prefix("mxc://")?;
    let (server, id) = rest.split_once('/')?;
    Some((OwnedServerName::try_from(server).ok()?, id.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A PNG file that consists of little more than its header.
    fn png_declaring(width: u32, height: u32) -> Vec<u8> {
        fn chunk(out: &mut Vec<u8>, kind: [u8; 4], data: &[u8]) {
            let mut crc = 0xFFFF_FFFF_u32;
            for byte in kind.iter().chain(data) {
                crc ^= u32::from(*byte);
                for _ in 0..8 {
                    crc = if crc & 1 == 1 {
                        (crc >> 1) ^ 0xEDB8_8320
                    } else {
                        crc >> 1
                    };
                }
            }
            out.extend_from_slice(&u32::try_from(data.len()).unwrap_or(0).to_be_bytes());
            out.extend_from_slice(&kind);
            out.extend_from_slice(data);
            out.extend_from_slice(&(!crc).to_be_bytes());
        }
        let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
        let mut header = Vec::new();
        header.extend_from_slice(&width.to_be_bytes());
        header.extend_from_slice(&height.to_be_bytes());
        header.extend_from_slice(&[8, 2, 0, 0, 0]); // 8-bit RGB
        chunk(&mut out, *b"IHDR", &header);
        chunk(
            &mut out,
            *b"IDAT",
            &[0x78, 0x9c, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01],
        );
        chunk(&mut out, *b"IEND", &[]);
        out
    }

    fn status(e: &Error) -> Option<http::StatusCode> {
        match e {
            Error::Matrix { status, .. } => Some(*status),
            _ => None,
        }
    }

    fn real_png(width: u32, height: u32) -> Vec<u8> {
        let img = image::RgbImage::from_fn(width, height, |x, y| {
            image::Rgb([x.to_le_bytes()[0], y.to_le_bytes()[0], 128])
        });
        let mut out = std::io::Cursor::new(Vec::new());
        img.write_to(&mut out, image::ImageFormat::Png)
            .unwrap_or_else(|e| panic!("encoding: {e}"));
        out.into_inner()
    }

    fn media(uploaded_ts: Option<i64>, quarantined: bool) -> MediaInfo {
        MediaInfo {
            server_name: OwnedServerName::try_from("example.org")
                .unwrap_or_else(|e| panic!("server name: {e}")),
            media_id: "abc".to_owned(),
            user_id: None,
            content_type: Some("image/png".to_owned()),
            size: Some(1),
            upload_name: None,
            sha256: None,
            created_ts: 100,
            uploaded_ts,
            quarantined,
        }
    }

    #[test]
    fn a_type_and_a_name_are_kept_at_a_sensible_length() {
        assert_eq!(
            kept_type("text/plain; charset=utf-8"),
            "text/plain; charset=utf-8"
        );
        assert_eq!(kept_type(&"x".repeat(256)), "application/octet-stream");
        assert_eq!(kept_name("a\0b.png"), "ab.png");
        assert_eq!(kept_name(&"é".repeat(1_000)), "é".repeat(512));
    }

    #[tokio::test]
    async fn only_uploads_that_broke_off_long_ago_are_removed() {
        let dir = std::env::temp_dir().join(format!("asaroton-arriving-{}", random_media_id()));
        assert_eq!(ArrivingFile::remove_broken_off(&dir).await.unwrap(), 0);
        std::fs::create_dir(&dir).unwrap();
        for (name, age) in [("new", 0), ("under-way", 23), ("old", 25)] {
            let file = std::fs::File::create(dir.join(name)).unwrap();
            let age = std::time::Duration::from_hours(age);
            file.set_modified(std::time::SystemTime::now() - age)
                .unwrap();
        }
        assert_eq!(ArrivingFile::remove_broken_off(&dir).await.unwrap(), 1);
        assert!(dir.join("new").exists() && dir.join("under-way").exists());
        assert!(!dir.join("old").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn an_upload_that_ends_early_or_grows_too_large_leaves_no_file() {
        let dir = std::env::temp_dir().join(format!("asaroton-arriving-{}", random_media_id()));
        let count = || std::fs::read_dir(&dir).unwrap().count();
        let whole = [
            Ok::<_, std::io::Error>(b"abc".to_vec()),
            Ok(b"def".to_vec()),
        ];
        let up_to_ten = |size| {
            if size > 10 {
                Err(upload_too_large())
            } else {
                Ok(())
            }
        };
        let file = ArrivingFile::receive(&dir, futures::stream::iter(whole), up_to_ten)
            .await
            .unwrap();
        assert_eq!((file.size, count()), (6, 1));
        assert_eq!(file.sha256, hex::encode(Sha256::digest(b"abcdef")));
        drop(file);
        assert_eq!(count(), 0);

        let broken = [Ok(b"abc".to_vec()), Err(std::io::Error::other("gone"))];
        let refused = ArrivingFile::receive(&dir, futures::stream::iter(broken), up_to_ten).await;
        assert!(refused.is_err());
        let pieces = (0..3).map(|_| Ok::<_, std::io::Error>(vec![0; 4]));
        let refused = ArrivingFile::receive(&dir, futures::stream::iter(pieces), up_to_ten).await;
        assert!(refused.is_err());
        assert_eq!(count(), 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_freeze_lets_out_only_what_was_stored_before_it() {
        let since = 1_000;
        assert!(stored_before_freeze(&media(Some(999), false), since));
        assert!(stored_before_freeze(&media(Some(0), false), since));
        // "Uploaded after (or during) the freeze".
        assert!(!stored_before_freeze(&media(Some(1_000), false), since));
        assert!(!stored_before_freeze(&media(Some(1_001), false), since));
        // Reserved (`/create`) and not uploaded yet.
        assert!(!stored_before_freeze(&media(None, false), since));
        // Quarantined.
        assert!(!stored_before_freeze(&media(Some(999), true), since));
    }

    #[test]
    fn what_the_unauthenticated_endpoints_do_not_serve_is_not_found() {
        for err in [legacy_media_frozen(), legacy_media_off()] {
            assert!(matches!(
                &err,
                Error::Matrix {
                    kind: ruma::api::error::ErrorKind::NotFound,
                    status,
                    ..
                } if *status == http::StatusCode::NOT_FOUND
            ));
            assert!(
                err.to_string().contains("/_matrix/client/v1/media"),
                "{err}"
            );
        }
    }

    #[test]
    fn dimensions_come_from_the_header() {
        assert_eq!(
            image_dimensions(&png_declaring(40_000, 40_000)),
            Some((40_000, 40_000))
        );
        assert_eq!(image_dimensions(&real_png(64, 48)), Some((64, 48)));
        assert_eq!(image_dimensions(b"not an image"), None);
    }

    #[test]
    fn an_image_declaring_too_many_pixels_is_not_decoded() {
        // 1.6 billion pixels in a file of under a hundred bytes.
        let bomb = png_declaring(40_000, 40_000);
        assert!(bomb.len() < 100);
        for (local, expected) in [
            (true, http::StatusCode::PAYLOAD_TOO_LARGE),
            (false, http::StatusCode::BAD_GATEWAY),
        ] {
            let err = generate_thumbnail(&bomb, 96, 96, "crop", local)
                .err()
                .unwrap_or_else(|| panic!("the oversized image was thumbnailed"));
            assert_eq!(status(&err), Some(expected));
            assert!(err.to_string().contains("too large to thumbnail"), "{err}");
        }
        // Just under the limit it is decoded (and fails here, as the file holds no pixels).
        let err = generate_thumbnail(&png_declaring(8_000, 4_000), 96, 96, "crop", true)
            .err()
            .unwrap_or_else(|| panic!("an empty image was thumbnailed"));
        assert_eq!(status(&err), Some(http::StatusCode::BAD_REQUEST));
    }

    #[test]
    fn file_names_stay_in_their_directory() {
        assert_eq!(safe_component(".."), "_..");
        assert_eq!(safe_component("."), "_.");
        assert_eq!(safe_component(""), "_");
        assert_eq!(safe_component("../etc"), ".._etc");
        assert_eq!(safe_component("abc.DEF-1_2"), "abc.DEF-1_2");
        assert_eq!(safe_component("a/b c"), "a_b_c");
    }

    #[test]
    fn only_the_usual_formats_are_read() {
        // A 1x1 BMP (24 bits a pixel) and the start of a little-endian TIFF.
        let mut bmp = b"BM".to_vec();
        bmp.extend_from_slice(&58u32.to_le_bytes());
        bmp.extend_from_slice(&[0; 4]);
        bmp.extend_from_slice(&54u32.to_le_bytes());
        bmp.extend_from_slice(&40u32.to_le_bytes());
        bmp.extend_from_slice(&1i32.to_le_bytes());
        bmp.extend_from_slice(&1i32.to_le_bytes());
        bmp.extend_from_slice(&1u16.to_le_bytes());
        bmp.extend_from_slice(&24u16.to_le_bytes());
        bmp.extend_from_slice(&[0; 4]);
        bmp.extend_from_slice(&4u32.to_le_bytes());
        bmp.extend_from_slice(&[0; 16]);
        bmp.extend_from_slice(&[0, 0, 0xff, 0]);
        let tiff = b"II*\0\x08\0\0\0".to_vec();
        for (name, src) in [("BMP", bmp), ("TIFF", tiff)] {
            assert_eq!(image_dimensions(&src), None, "{name} was read");
            let err = generate_thumbnail(&src, 96, 96, "crop", true)
                .err()
                .unwrap_or_else(|| panic!("a {name} was thumbnailed"));
            assert_eq!(status(&err), Some(http::StatusCode::BAD_REQUEST), "{name}");
        }
        assert_eq!(image_dimensions(&real_png(2, 3)), Some((2, 3)));
    }

    #[test]
    fn ordinary_images_are_thumbnailed() {
        let src = real_png(640, 480);
        for (method, expected) in [("scale", (320, 240)), ("crop", (96, 96))] {
            let (w, h) = if method == "crop" {
                (96, 96)
            } else {
                (320, 240)
            };
            let out = generate_thumbnail(&src, w, h, method, true)
                .unwrap_or_else(|e| panic!("thumbnail failed: {e}"));
            assert_eq!(image_dimensions(&out), Some(expected));
        }
        assert_eq!(
            generate_thumbnail(b"plain text", 96, 96, "crop", true)
                .err()
                .and_then(|e| status(&e)),
            Some(http::StatusCode::BAD_REQUEST)
        );
    }

    #[test]
    fn a_thumbnail_is_never_larger_than_its_picture() {
        for (w, h, method, expected) in [
            (320, 240, "scale", (64, 48)),
            (32, 32, "scale", (32, 24)),
            (96, 96, "crop", (64, 48)),
            (32, 32, "crop", (32, 32)),
            (50, 96, "crop", (50, 48)),
        ] {
            let out = generate_thumbnail(&real_png(64, 48), w, h, method, true).unwrap();
            assert_eq!(image_dimensions(&out), Some(expected), "{method} {w}x{h}");
        }
    }

    /// A photo of 400x200 that is red on its left and blue on its right, with what a camera notes
    /// about how it was held.
    fn photo(orientation: u8) -> Vec<u8> {
        let img = image::RgbImage::from_fn(400, 200, |x, _| {
            image::Rgb(if x < 200 { [255, 0, 0] } else { [0, 0, 255] })
        });
        let mut out = std::io::Cursor::new(Vec::new());
        img.write_to(&mut out, image::ImageFormat::Jpeg).unwrap();
        let mut jpeg = out.into_inner();
        let mut exif =
            b"\xff\xe1\0\x22Exif\0\0II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0".to_vec();
        exif.extend_from_slice(&[orientation, 0, 0, 0, 0, 0, 0, 0]);
        jpeg.splice(2..2, exif);
        jpeg
    }

    #[test]
    fn a_thumbnail_stands_as_its_photo_is_shown() {
        // Per orientation: whether red is at the top left, and at the bottom right.
        for (orientation, upright, red) in [
            (1, false, (true, false)),
            (3, false, (false, true)),
            (6, true, (true, false)),
            (8, true, (false, true)),
        ] {
            for (w, h, method) in [(320, 240, "scale"), (96, 96, "crop"), (640, 480, "scale")] {
                let out = generate_thumbnail(&photo(orientation), w, h, method, true).unwrap();
                let out = image::load_from_memory(&out).unwrap().to_rgb8();
                let expected = match (w, upright) {
                    (320, false) => (320, 160),
                    (320, true) => (120, 240),
                    (640, false) => (400, 200),
                    (640, true) => (200, 400),
                    _ => (96, 96),
                };
                let what = format!("orientation {orientation}, {method} {w}x{h}");
                assert_eq!(out.dimensions(), expected, "{what}");
                let is_red = |x, y| out.get_pixel(x, y).0[0] > 128;
                let corners = (is_red(2, 2), is_red(expected.0 - 3, expected.1 - 3));
                assert_eq!(corners, red, "{what}");
            }
        }
    }

    #[test]
    fn the_old_name_of_a_thumbnail_is_known() {
        let path = std::path::Path::new("/media/example.org/a.thumbnail.b.thumbnail.96x96.crop");
        let old = "/media/example.org/a.thumbnail.b.thumb.96x96.crop";
        assert_eq!(old_thumbnail(path), std::path::Path::new(old));
    }

    #[test]
    fn a_file_is_whole_when_it_is_not_shorter_than_recorded() {
        let file = MediaInfo {
            size: Some(5),
            ..media(Some(1), false)
        };
        assert!(!is_whole(&file, 0) && !is_whole(&file, 4));
        assert!(is_whole(&file, 5) && is_whole(&file, 6));
        // Not every record from another server's database has a size.
        assert!(is_whole(&MediaInfo { size: None, ..file }, 7));
    }
}
