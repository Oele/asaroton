//! Wake-ups for long-polling `/sync` and other listeners.
//!
//! A single broadcast channel carries small notifications; waiters filter for the rooms and
//! users they care about. This is simple and correct; sharding per user can come later.

use std::{
    hash::{BuildHasher, RandomState},
    sync::Arc,
    time::Duration,
};

use ruma::{OwnedRoomId, OwnedUserId, UserId};
use tokio::{
    sync::{OnceCell, broadcast},
    time::Instant,
};

use crate::{Error, Result, Services};

/// Who shares a room with a user is listed when the database has fewer rows of them than this.
/// The list stays in memory as long as somebody has yet to see the notification, and the channel
/// has room for thousands of those.
const MOST_NEAR: usize = 5000;

/// Something happened that a sync loop may care about.
#[derive(Clone, Debug)]
pub enum Notification {
    /// A new timeline/state event in a room (stream ordering attached).
    RoomEvent {
        room_id: OwnedRoomId,
        stream_ordering: i64,
        /// Whether devices are notified of it (see `Services::notify_missed_room_event`).
        push: bool,
    },
    /// Ephemeral or per-user data changed for a user (account data, to-device, presence...).
    User { user_id: OwnedUserId },
    /// Ephemeral room data changed (typing, receipts).
    RoomEphemeral { room_id: OwnedRoomId },
    /// A user's device list changed; everyone sharing a room may care.
    DeviceLists(UserNews),
    /// A user's presence changed.
    Presence(UserNews),
    /// A field of a user's profile changed.
    Profile { user_id: OwnedUserId },
}

/// Something changed that everyone hears of who shares a joined room with a user. What changed for
/// several users at once is one piece of news.
#[derive(Clone, Debug)]
pub struct UserNews {
    users: Vec<OwnedUserId>,
    /// This server's users in the rooms of those users, or `None` when they are too many to list.
    /// The first sync that has to know asks the database, for all that wait.
    ///
    /// It is a hash of each, sorted: a tenth of the memory of the IDs. Two users can have the same
    /// one. Then a sync wakes for nothing, and what it tells it reads for itself; nobody who is in
    /// the list can be missed.
    near: OnceCell<Option<Box<[u64]>>>,
}

impl From<Vec<OwnedUserId>> for UserNews {
    fn from(users: Vec<OwnedUserId>) -> Self {
        let near = OnceCell::new();
        Self { users, near }
    }
}

impl From<OwnedUserId> for UserNews {
    fn from(user: OwnedUserId) -> Self {
        vec![user].into()
    }
}

/// Broadcast hub.
#[derive(Clone, Debug)]
pub struct Notifier {
    tx: broadcast::Sender<Arc<Notification>>,
    /// For [`UserNews::near`].
    hasher: RandomState,
}

impl Default for Notifier {
    fn default() -> Self {
        Self::new()
    }
}

impl Notifier {
    pub fn new() -> Self {
        // `ASAROTON_NOTIFIER_CAPACITY` is for tests: a small channel lets a lab make a
        // listener fall behind on purpose (scripts/pushcatchuptest.py).
        let capacity = std::env::var("ASAROTON_NOTIFIER_CAPACITY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(4096);
        let (tx, _rx) = broadcast::channel(capacity);
        let hasher = RandomState::new();
        Self { tx, hasher }
    }

    /// Publish; dropped silently when nobody listens.
    pub fn notify(&self, n: Notification) {
        let _ = self.tx.send(Arc::new(n));
    }

    /// Subscribe. Must be called *before* checking the store for changes so no wake-up is
    /// missed between the check and the wait.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Notification>> {
        self.tx.subscribe()
    }
}

/// Wait until `interested` matches a notification or `timeout` elapses. Lagged receivers are
/// treated as "something happened".
pub async fn wait_for(
    rx: &mut broadcast::Receiver<Arc<Notification>>,
    timeout: Duration,
    mut interested: impl FnMut(&Notification) -> bool,
) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Ok(n)) => {
                if interested(&n) {
                    return true;
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => return true,
            Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return false,
        }
    }
}

impl Services {
    /// As [`wait_for`], for a sync of `user`. News of another user concerns them only when the two
    /// share a joined room. That is looked up here, so `interested` says no more than whether the
    /// sync tells of such news. A join or a leave during the wait is news by itself.
    pub(crate) async fn wait_for_news(
        &self,
        rx: &mut broadcast::Receiver<Arc<Notification>>,
        timeout: Duration,
        user: &UserId,
        interested: impl Fn(&Notification) -> bool,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let n = match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Ok(n)) => n,
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => return true,
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return false,
            };
            if !interested(&n) {
                continue;
            }
            let concerns = match &*n {
                Notification::DeviceLists(news) | Notification::Presence(news) => {
                    self.concerns(news, user).await
                }
                _ => Ok(true),
            };
            // The sync finds out for itself what an error is about.
            if concerns.unwrap_or(true) {
                return true;
            }
        }
    }

    /// Whether the news is about `user`, or about somebody in one of their rooms.
    async fn concerns(&self, news: &UserNews, user: &UserId) -> Result<bool> {
        if news.users.iter().any(|about| about == user) {
            return Ok(true);
        }
        let hash = |user: &UserId| self.notifier.hasher.hash_one(user.as_str());
        let ask = || async {
            let (store, here) = (&self.store, &self.config.server_name);
            let most = i64::try_from(MOST_NEAR).unwrap_or(i64::MAX);
            let near = store.sharing_rooms_with_on(&news.users, here, most);
            let near = near.await?;
            Ok::<_, Error>((near.len() < MOST_NEAR).then(|| {
                let mut near: Vec<u64> = near.iter().map(|user| hash(user)).collect();
                near.sort_unstable();
                near.dedup();
                near.into_boxed_slice()
            }))
        };
        if let Some(near) = news.near.get_or_try_init(ask).await? {
            return Ok(near.binary_search(&hash(user)).is_ok());
        }
        let rooms = self.store.rooms_for_user(user, "join").await?;
        let sharing = self.store.joined_to_any(&news.users, &rooms).await?;
        Ok(!sharing.is_empty())
    }
}
