//! What each user uploads in a day, for `Config::max_upload_per_day`. It is counted here while the
//! files arrive, so that several at once do not pass the limit together. What was uploaded earlier
//! on the day, before the server started, comes from the database.
//!
//! A day is one of UTC, from midnight to midnight.

use asaroton_store::Ts;
use ruma::{OwnedUserId, UserId};

use crate::{Error, Result};

const DAY_MS: Ts = 24 * 60 * 60 * 1000;
/// What a smaller file counts for: about what it takes on disk.
const LEAST: u64 = 4096;

#[derive(Debug, Default)]
pub(crate) struct DailyUploads(dashmap::DashMap<OwnedUserId, Uploaded>);

#[derive(Clone, Copy, Debug)]
struct Uploaded {
    day: Ts,
    bytes: u64,
}

impl DailyUploads {
    /// A new upload of `user`, who may upload `most` bytes a day. `recorded` is asked for what the
    /// database knows they uploaded from a time on.
    pub(crate) async fn begin<'a, F: Future<Output = Result<u64>>>(
        &'a self,
        user: &'a UserId,
        most: u64,
        now: Ts,
        recorded: impl FnOnce(Ts) -> F,
    ) -> Result<Upload<'a>> {
        let day = now.div_euclid(DAY_MS);
        if (self.0.get(user)).is_none_or(|theirs| theirs.day != day) {
            let bytes = recorded(day * DAY_MS).await?;
            let mut theirs = (self.0.entry(user.to_owned())).or_insert(Uploaded { day, bytes });
            // Another upload may have been first, and is counted already.
            if theirs.day < day {
                *theirs = Uploaded { day, bytes };
            }
        }
        Ok(Upload {
            uploads: self,
            user,
            most,
            day,
            counted: 0,
            stored: false,
        })
    }

    /// Forgets the days that are over.
    pub(crate) fn sweep(&self, now: Ts) {
        let today = now.div_euclid(DAY_MS);
        self.0.retain(|_, theirs| theirs.day >= today);
    }
}

/// An upload that arrives. Unless it is stored, it does not count.
pub(crate) struct Upload<'a> {
    uploads: &'a DailyUploads,
    user: &'a UserId,
    most: u64,
    day: Ts,
    counted: u64,
    stored: bool,
}

impl Upload<'_> {
    /// Counts the upload as one of at least `size` bytes, or refuses it.
    pub(crate) fn is_at_least(&mut self, size: u64) -> Result<()> {
        let size = size.max(LEAST);
        let Some(more) = size.checked_sub(self.counted).filter(|more| *more > 0) else {
            return Ok(());
        };
        if let Some(mut theirs) = self.uploads.0.get_mut(self.user)
            && theirs.day == self.day
        {
            let bytes = theirs.bytes.saturating_add(more);
            if bytes > self.most {
                return Err(Error::forbidden(format!(
                    "You can upload {} MiB a day on this server, and this file would make it more. \
                     A new day begins at midnight UTC.",
                    self.most / (1024 * 1024)
                )));
            }
            theirs.bytes = bytes;
        }
        self.counted = size;
        Ok(())
    }

    pub(crate) fn stored(mut self) {
        self.stored = true;
    }
}

impl Drop for Upload<'_> {
    fn drop(&mut self) {
        if !self.stored
            && let Some(mut theirs) = self.uploads.0.get_mut(self.user)
            && theirs.day == self.day
        {
            theirs.bytes = theirs.bytes.saturating_sub(self.counted);
        }
    }
}

#[cfg(test)]
mod tests {
    use ruma::user_id;

    use super::*;

    const MIB: u64 = 1024 * 1024;

    #[tokio::test]
    async fn a_user_uploads_so_much_a_day() {
        let uploads = DailyUploads::default();
        let alice = user_id!("@alice:example.org");
        let noon = 5 * DAY_MS + DAY_MS / 2;
        let begin = async |user, now, recorded: u64| {
            let of_day = |since: Ts| async move {
                assert_eq!(since % DAY_MS, 0);
                Ok(recorded)
            };
            uploads.begin(user, 10 * MIB, now, of_day).await.unwrap()
        };

        // What the database knows is counted once.
        let mut first = begin(alice, noon, 4 * MIB).await;
        first.is_at_least(2 * MIB).unwrap();
        first.is_at_least(3 * MIB).unwrap();
        // Together with the first, which is still arriving, this one is too much.
        let mut second = begin(alice, noon, 99 * MIB).await;
        second.is_at_least(3 * MIB).unwrap();
        assert!(second.is_at_least(3 * MIB + 1).is_err());
        assert!(begin(alice, noon, 0).await.is_at_least(0).is_err());
        let bob = user_id!("@bob:example.org");
        begin(bob, noon, 0).await.is_at_least(10 * MIB).unwrap();

        // One that did not come through makes room, one that was stored does not.
        drop(second);
        first.stored();
        let mut third = begin(alice, noon, 0).await;
        assert!(third.is_at_least(3 * MIB + 1).is_err());
        third.is_at_least(3 * MIB).unwrap();

        // On a new day all is free, and an upload of the day before no longer counts.
        let mut fourth = begin(alice, noon + DAY_MS, 0).await;
        drop(third);
        fourth.is_at_least(10 * MIB).unwrap();
        uploads.sweep(noon + DAY_MS);
        assert_eq!(uploads.0.len(), 1);
    }
}
