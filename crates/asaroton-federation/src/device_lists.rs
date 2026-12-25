//! The device lists of users on other servers.
//!
//! The first time somebody asks for the keys of a user on another server, or when that server
//! tells of a change to them, the whole list is fetched and kept. From then on the updates the
//! server sends (`m.device_list_update`) keep it up to date, and clients get their answers from
//! here, also while the other server is away.
//!
//! A list that is wrongly taken for up to date breaks encryption without anyone noticing: a new
//! device gets no room keys, and one that was removed still does. So a list is only used while
//! all of this holds, and is fetched again when it does not:
//!
//! * The user has shared a room with someone here ever since the list was fetched
//!   ([`shared_ever_since`]). Nobody sends us updates about a user we share no room with, so
//!   leaving the last room ends it, however soon we come back. This is looked up when the list
//!   is wanted, from the memberships themselves, so that nothing which changes these can forget
//!   to say so.
//! * Every update names the ones before it, and those are held here. After any other update,
//!   clients are told that the list changed and it is no longer used ([`place`]).
//! * It was compared with the other server since this server started, and in the last day. An
//!   update that got lost would otherwise go unnoticed until the next one. This is the one
//!   condition that gives way when the other server does not answer.
//!
//! The rows are those of `device_keys` and `cross_signing_keys`, with one more of the latter for
//! what the list is based on ([`Note`]). Rows without it are left from updates and are never
//! given to anybody.
//!
//! [`shared_ever_since`]: asaroton_service::Services::shared_ever_since

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use asaroton_service::Notification;
use asaroton_store::{SyncStream, UserKeys, UserKeysChange};
use dashmap::DashMap;
use ruma::{
    OwnedServerName, OwnedUserId, ServerName, UserId,
    api::federation::{
        keys::get_keys,
        transactions::edu::{DeviceListUpdateContent, SigningKeyUpdateContent},
    },
};
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore, SemaphorePermit, watch};

use self::list::{
    Content, List, MASTER, NOTE, Note, Placed, SELF_SIGNING, Size, Update, apply, changes_keys,
    difference, kept, place, same_keys, settle, signing_key, usable,
};
use crate::{Error, Federation, Result};

mod list;

/// How long a client waits for the lists it asked for.
const ANSWER_WAIT: Duration = Duration::from_secs(30);
/// How long it waits for a list to be compared with the other server, before it gets the list
/// as it is here. Whatever the comparison still finds is reported when it is done.
const CONFIRM_WAIT: Duration = Duration::from_secs(3);
/// A list is compared with the other server again after this time.
const CONFIRMED_FOR: Duration = Duration::from_hours(24);
/// Up to this many users of one server are asked for one by one. That answer says which update
/// it includes, the answer about many users together does not.
const ONE_BY_ONE: usize = 5;
/// How often a list is fetched because of updates that came in the meantime, and how long the
/// other server is given before it is asked again.
const ROUNDS: usize = 3;
const BETWEEN_ROUNDS: Duration = Duration::from_millis(200);

/// Requests for lists at the same time: in all, to servers that did not answer the last time,
/// and to one server. The second keeps those from taking all the places of the first.
const REQUESTS: usize = 128;
const REQUESTS_IN_DOUBT: usize = 32;
const REQUESTS_PER_SERVER: usize = 8;
/// Of those, the fetches that no client waits for, in all and from one server.
const UNASKED: usize = 8;
const UNASKED_PER_SERVER: usize = 2;
/// Users waiting for such a fetch. A list beyond that is fetched when a client asks for it.
const UNASKED_WAITING: usize = 2000;
/// Such fetches for one user in [`UNASKED_WINDOW`], whatever that user's server sends.
const UNASKED_PER_USER: u32 = 5;
const UNASKED_WINDOW: Duration = Duration::from_mins(10);
/// A server that did not answer is left alone by them for this long, doubling up to the second.
const REST: (Duration, Duration) = (Duration::from_mins(1), Duration::from_hours(1));

/// The outcome of a fetch that was no longer wanted when its turn came.
const UNWANTED: &str = "nobody waits for it any more";

/// Updates remembered while a list is being fetched.
const MOST_OPEN: usize = 50;

/// The result of a fetch, for everyone who waits for it.
#[derive(Clone, Debug)]
enum Outcome {
    /// `shared` when a room was shared all the time since the list was asked for.
    Got {
        list: Arc<List>,
        shared: bool,
    },
    /// The server does not know the user.
    Unknown,
    Failed(Arc<str>),
}

impl Outcome {
    /// Whether it also answers someone who came when the fetch was under way.
    fn is_for_all(&self) -> bool {
        match self {
            Self::Got { shared, .. } => *shared,
            Self::Unknown => true,
            Self::Failed(why) => **why != *UNWANTED,
        }
    }
}

type Waiting = watch::Receiver<Option<Outcome>>;

/// Where the outcome of a fetch goes.
#[derive(Debug)]
struct Fetch {
    user: OwnedUserId,
    result: watch::Sender<Option<Outcome>>,
    /// Whether a client asked for it.
    asked: bool,
}

impl Fetch {
    /// A fetch for this user, which is under way from now on.
    fn begin(user: &UserId, following: &mut Following, asked: bool) -> (Self, Waiting) {
        let (result, waiting) = watch::channel(None);
        following.fetch = Some(waiting.clone());
        let user = user.to_owned();
        (
            Self {
                user,
                result,
                asked,
            },
            waiting,
        )
    }

    /// Whether anyone still waits. A client that asks for the users of very many servers must
    /// not keep others waiting after it got its answer.
    fn is_wanted(&self) -> bool {
        // One is that of `Following`.
        !self.asked || self.result.receiver_count() > 1
    }
}

/// What goes on around the list of one user. Whoever changes that user's rows holds this.
#[derive(Debug, Default)]
struct Following {
    /// The fetch that is under way.
    fetch: Option<Waiting>,
    /// A fetch that nobody asked for waits for its turn.
    queued: bool,
    /// When the list was last fetched and kept. Nothing after a start: the updates of the time
    /// in between can have been missed.
    confirmed: Option<Instant>,
    /// Updates that the list may not include, with whether they came before it was last asked
    /// for.
    open: Vec<(Update, bool)>,
    /// One of them may have changed something, and clients have not been told yet.
    owed: bool,
    /// Clients were told to ask again, and no fetch has ended since. So none of them has
    /// anything newer, and telling them once more would only wake them.
    told: bool,
    /// When the last window began, and the fetches in it that nobody asked for.
    unasked: Option<(Instant, u32)>,
}

impl Following {
    fn fetching(&self) -> Option<&Waiting> {
        // Without its sender the task is gone, and there will be no answer.
        self.fetch.as_ref().filter(|f| f.has_changed().is_ok())
    }

    fn is_confirmed(&self) -> bool {
        self.confirmed
            .is_some_and(|at| at.elapsed() < CONFIRMED_FOR)
    }

    fn remember(&mut self, update: Update) {
        if self.open.len() >= MOST_OPEN {
            // One that stands for all of them: no list is good that was not asked for after it.
            self.open.clear();
            let anything = Update::SigningKeys {
                master: None,
                self_signing: None,
            };
            self.open.push((anything, false));
            return;
        }
        self.open.push((update, false));
    }

    /// Whether one more fetch that nobody asked for is allowed.
    fn may_fetch_unasked(&mut self) -> bool {
        let (began, count) = match self.unasked {
            Some((began, count)) if began.elapsed() < UNASKED_WINDOW => (began, count),
            _ => (Instant::now(), 0),
        };
        self.unasked = Some((began, count + 1));
        count < UNASKED_PER_USER
    }

    fn is_idle(&self) -> bool {
        self.fetching().is_none()
            && !self.queued
            && !self.is_confirmed()
            && self
                .unasked
                .is_none_or(|(began, _)| began.elapsed() >= UNASKED_WINDOW)
    }
}

/// What is known about reaching one server.
#[derive(Debug)]
struct Reach {
    requests: Semaphore,
    unasked: Semaphore,
    /// Until when it is left alone, and for how long that is.
    rests: parking_lot::Mutex<Option<(Instant, Duration)>>,
}

impl Reach {
    fn rests(&self) -> bool {
        self.rests
            .lock()
            .is_some_and(|(until, _)| Instant::now() < until)
    }

    /// Take in how a request ended that was made at `asked`.
    fn note(&self, asked: Instant, answered: bool) {
        let mut rests = self.rests.lock();
        *rests = match *rests {
            _ if answered => None,
            // From before the rest was over, so it is about the same outage. Requests are made
            // several at a time, also during the rest when clients need them.
            Some((until, rest)) if asked < until => Some((until, rest)),
            last => {
                let rest = last.map_or(REST.0, |(_, last)| (last * 2).min(REST.1));
                Some((Instant::now() + rest, rest))
            }
        };
    }
}

#[derive(Debug)]
pub(crate) struct DeviceLists {
    users: DashMap<OwnedUserId, Arc<Mutex<Following>>>,
    servers: DashMap<OwnedServerName, Arc<Reach>>,
    requests: Semaphore,
    in_doubt: Semaphore,
    unasked: Semaphore,
    waiting: AtomicUsize,
}

impl Default for DeviceLists {
    fn default() -> Self {
        Self {
            users: DashMap::new(),
            servers: DashMap::new(),
            requests: Semaphore::new(REQUESTS),
            in_doubt: Semaphore::new(REQUESTS_IN_DOUBT),
            unasked: Semaphore::new(UNASKED),
            waiting: AtomicUsize::new(0),
        }
    }
}

impl DeviceLists {
    async fn following(&self, user: &UserId) -> OwnedMutexGuard<Following> {
        let following = Arc::clone(&*self.users.entry(user.to_owned()).or_default());
        following.lock_owned().await
    }

    /// Whether the list of this user that was read since `begun` can be given as it is.
    async fn is_confirmed(&self, user: &UserId, begun: Instant) -> bool {
        let Some(following) = self.users.get(user).map(|f| Arc::clone(&f)) else {
            return false;
        };
        let following = following.lock().await;
        // One that was fetched since then has to be read again.
        following.is_confirmed() && following.confirmed.is_some_and(|at| at <= begun)
    }

    fn reach(&self, server: &ServerName) -> Arc<Reach> {
        Arc::clone(&*self.servers.entry(server.to_owned()).or_insert_with(|| {
            Arc::new(Reach {
                requests: Semaphore::new(REQUESTS_PER_SERVER),
                unasked: Semaphore::new(UNASKED_PER_SERVER),
                rests: parking_lot::Mutex::new(None),
            })
        }))
    }

    /// Wait for a place among the requests that are under way.
    async fn place<'a>(&'a self, reach: &'a Reach) -> [Option<SemaphorePermit<'a>>; 2] {
        // They are never closed.
        let here = reach.requests.acquire().await.ok();
        let all = if reach.rests() {
            &self.in_doubt
        } else {
            &self.requests
        };
        [here, all.acquire().await.ok()]
    }

    /// Forget what no longer matters. Losing the rest of it as well would only cost requests.
    pub(crate) fn prune(&self) {
        self.users.retain(|_, following| {
            Arc::strong_count(following) > 1 || following.try_lock().is_ok_and(|f| !f.is_idle())
        });
        self.servers.retain(|_, reach| {
            Arc::strong_count(reach) > 1
                || reach
                    .rests
                    .lock()
                    .is_some_and(|(until, rest)| until.elapsed() < rest)
        });
    }
}

/// How a user's list is obtained for a client.
enum Source {
    Here(List),
    Fetch {
        waiting: Waiting,
        /// Somebody else had begun it.
        joined: bool,
    },
}

impl Federation {
    // ---- updates

    pub(crate) async fn device_list_update(
        &self,
        origin: &ServerName,
        update: DeviceListUpdateContent,
    ) -> Result<()> {
        let user = update.user_id;
        let device = update.device_id;
        // A server speaks for its own users only.
        if user.server_name() != origin
            || user.as_str().len() > crate::receive::MAX_ID_BYTES
            || device.as_str().contains('\0')
        {
            return Ok(());
        }
        let content = if update.deleted == Some(true) {
            Content::Deleted
        } else if let Some(keys) = update.keys {
            let name = update.device_display_name.as_deref();
            serde_json::from_str(keys.json().get())
                .ok()
                .and_then(|keys| usable(&user, Some(device.as_str()), name, &keys))
                .map_or(Content::Unusable, Content::Keys)
        } else {
            Content::Nothing
        };
        let update = Update::Device {
            device,
            id: update.stream_id.into(),
            prev: update.prev_id.into_iter().map(Into::into).collect(),
            content,
        };
        self.take_device_update(&user, update).await
    }

    pub(crate) async fn signing_key_update(
        &self,
        origin: &ServerName,
        update: SigningKeyUpdateContent,
    ) -> Result<()> {
        let user = update.user_id;
        if user.server_name() != origin || user.as_str().len() > crate::receive::MAX_ID_BYTES {
            return Ok(());
        }
        let read = |json: &str| {
            let key: Value = serde_json::from_str(json).ok()?;
            signing_key(&user, Some(&key))
        };
        let master = update.master_key.and_then(|k| read(k.json().get()));
        let self_signing = update.self_signing_key.and_then(|k| read(k.json().get()));
        let update = Update::SigningKeys {
            master,
            self_signing,
        };
        self.take_device_update(&user, update).await
    }

    async fn take_device_update(&self, user: &UserId, update: Update) -> Result<()> {
        let mut following = self.device_lists.following(user).await;
        let rows = self.keys_named_in(user, &update).await?;
        let held = kept(&rows);
        let placed = match (&held, &update) {
            (Some((note, list)), _) => place(note, list, &update),
            // A device without keys is in no answer to a key query, before or after. Such an
            // update comes when a user joins a room and their server announces all their
            // devices.
            (
                None,
                Update::Device {
                    content: Content::Nothing,
                    prev,
                    ..
                },
            ) if !prev.is_empty() => Placed::Known,
            (None, _) if update.says_what() || matches!(update, Update::SigningKeys { .. }) => {
                Placed::Changed
            }
            (None, _) => Placed::Unclear,
        };
        let settled = matches!(placed, Placed::Known | Placed::Next);
        if following.fetching().is_some() || following.queued || !settled {
            following.remember(update.clone());
        }
        let is_held = held.is_some();
        match (placed, held) {
            (Placed::Next, Some((mut note, mut list))) => {
                if note.size.is_none() {
                    let all = kept(&self.keys_held(user).await?);
                    note.size = all.map(|(_, all)| all.size());
                }
                let changed = apply(&mut note, &mut list, &update);
                if !note.size.is_some_and(Size::is_small) {
                    // From now on its server is asked whenever a client wants it.
                    let at = self.give_up(user, &mut following).await?;
                    self.report(at.map(|at| (at, user.to_owned())));
                    return Ok(());
                }
                let mut change = difference(&rows, &list, &note)?;
                change.report = changed;
                let at = self.services.store.change_user_keys(user, &change).await?;
                self.report(at.map(|at| (at, user.to_owned())));
                return Ok(());
            }
            (Placed::Known | Placed::Next, _) => return Ok(()),
            (Placed::Changed | Placed::Unclear, _) => {}
        }
        following.confirmed = None;
        // Nobody follows the devices of a user who is in no room with anyone here, and a list
        // of them would not be kept up to date either.
        let now = HashMap::from([(user.to_owned(), i64::MAX)]);
        if self
            .services
            .shared_ever_since(None, &now)
            .await?
            .is_empty()
        {
            following.open.clear();
            if is_held {
                let at = self.give_up(user, &mut following).await?;
                self.report(at.map(|at| (at, user.to_owned())));
            }
            return Ok(());
        }
        if placed == Placed::Changed {
            let mut change = UserKeysChange::default();
            // Until the list is there, a local user can already sign the new master key.
            if let Update::SigningKeys {
                master,
                self_signing,
            } = update
            {
                for (key_type, key) in [(MASTER, master), (SELF_SIGNING, self_signing)] {
                    if key.is_some() {
                        change.of_user.insert(key_type.to_owned(), key);
                    }
                }
            }
            let at = self.stop_using(user, &mut following, change).await?;
            self.report(at.map(|at| (at, user.to_owned())));
        }
        // The other server is asked at once, so that the list is here when a client wants it.
        // If that is not possible now, it is asked when a client does.
        if self.fetch_unasked(user, &mut following) {
            following.owed |= placed == Placed::Unclear;
        } else if placed == Placed::Unclear {
            let at = self
                .stop_using(user, &mut following, UserKeysChange::default())
                .await?;
            self.report(at.map(|at| (at, user.to_owned())));
        }
        Ok(())
    }

    // ---- what is kept

    async fn keys_held(&self, user: &UserId) -> Result<UserKeys> {
        let user = [user.to_owned()];
        let mut found = self.services.store.keys_of_users(&user).await?;
        Ok(found.remove(&user[0]).unwrap_or_default())
    }

    /// The rows that say where an update stands. There can be many of them, so not the user's
    /// other devices.
    async fn keys_named_in(&self, user: &UserId, update: &Update) -> Result<UserKeys> {
        let store = &self.services.store;
        let mut found = UserKeys::default();
        let of_user: &[&str] = match update {
            Update::Device { .. } => &[NOTE],
            Update::SigningKeys { .. } => &[NOTE, MASTER, SELF_SIGNING],
        };
        for key_type in of_user {
            if let Some(key) = store.get_cross_signing_key(user, key_type).await? {
                found.of_user.insert((*key_type).to_owned(), key);
            }
        }
        if let Update::Device { device, .. } = update
            && let Some(keys) = store.get_device_keys(user, device).await?
        {
            found.devices.insert(device.clone(), keys);
        }
        Ok(found)
    }

    /// Wake the syncs that have to tell of these changes to device lists.
    fn report(&self, changes: impl IntoIterator<Item = (i64, OwnedUserId)>) {
        let (positions, wake): (Vec<i64>, Vec<Notification>) = changes
            .into_iter()
            .map(|(at, user_id)| (at, Notification::DeviceLists { user_id }))
            .unzip();
        if let Some(newest) = positions.into_iter().max() {
            self.services
                .wake_when_reportable(SyncStream::DeviceLists, newest, wake);
        }
    }

    /// Keep no list of the user until one is fetched, and have clients ask again. Returns
    /// where that stands in the stream of device list changes, unless they know already.
    async fn stop_using(
        &self,
        user: &UserId,
        following: &mut Following,
        mut change: UserKeysChange,
    ) -> Result<Option<i64>> {
        following.confirmed = None;
        if !following.told {
            change.of_user.insert(NOTE.to_owned(), None);
            change.report = true;
        }
        let at = if change == UserKeysChange::default() {
            None
        } else {
            self.services.store.change_user_keys(user, &change).await?
        };
        following.owed = false;
        following.told = true;
        Ok(at)
    }

    /// [`Self::stop_using`], for a list that is not kept again soon either: its devices are
    /// deleted. The signing keys stay, as a local user can only sign what is here.
    async fn give_up(&self, user: &UserId, following: &mut Following) -> Result<Option<i64>> {
        let rows = self.keys_held(user).await?;
        let change = UserKeysChange {
            devices: rows.devices.into_keys().map(|d| (d, None)).collect(),
            ..UserKeysChange::default()
        };
        self.stop_using(user, following, change).await
    }

    // ---- fetching

    /// Have the list fetched although no client asks for it. Returns false when that will not
    /// happen: enough of it is going on, or the other server does not answer.
    fn fetch_unasked(&self, user: &UserId, following: &mut Following) -> bool {
        if following.fetching().is_some() || following.queued {
            return true;
        }
        let lists = &self.device_lists;
        let reach = lists.reach(user.server_name());
        if reach.rests()
            || lists.waiting.load(Ordering::Relaxed) >= UNASKED_WAITING
            || !following.may_fetch_unasked()
        {
            following.open.clear();
            return false;
        }
        lists.waiting.fetch_add(1, Ordering::Relaxed);
        following.queued = true;
        let (this, user) = (self.self_arc(), user.to_owned());
        tokio::spawn(async move {
            let lists = &this.device_lists;
            // One server at most takes a few of the places that are there for all.
            let _here = reach.unasked.acquire().await;
            let _place = lists.unasked.acquire().await;
            lists.waiting.fetch_sub(1, Ordering::Relaxed);
            let mut following = lists.following(&user).await;
            following.queued = false;
            // Fetched in the meantime, for a client.
            if following.fetching().is_some() || following.confirmed.is_some() {
                return;
            }
            if reach.rests() {
                following.open.clear();
                if following.owed {
                    let change = UserKeysChange::default();
                    match this.stop_using(&user, &mut following, change).await {
                        Ok(at) => this.report(at.map(|at| (at, user))),
                        Err(e) => {
                            tracing::warn!(%user, error = %e, "could not mark a device list of another server as out of date");
                        }
                    }
                }
                return;
            }
            let (fetch, _) = Fetch::begin(&user, &mut following, false);
            drop(following);
            Arc::clone(&this).fetch_list(fetch, 1).await;
        });
        true
    }

    /// Fetch the list of one user, again when updates come in the meantime that it may not
    /// include, and keep it.
    async fn fetch_list(self: Arc<Self>, fetch: Fetch, first_round: usize) {
        let user = &fetch.user;
        let reach = self.device_lists.reach(user.server_name());
        for round in first_round.. {
            if round > 1 {
                // The updates that make this necessary often come several at a time, and the
                // other server may have to catch up with itself.
                tokio::time::sleep(BETWEEN_ROUNDS).await;
            }
            let place = self.device_lists.place(&reach).await;
            let (since, answer) = if fetch.is_wanted() {
                match self.about_to_ask(std::slice::from_ref(user)).await {
                    Ok(since) => (since, self.ask_for_one(&reach, user).await),
                    Err(e) => (0, Err(our_fault(&e))),
                }
            } else {
                (0, Err(UNWANTED.into()))
            };
            drop(place);
            let taken = self.take_list(user, round, since, answer).await;
            self.report(taken.report.map(|at| (at, user.clone())));
            if let Some(outcome) = taken.outcome {
                let _ = fetch.result.send(Some(outcome));
                return;
            }
        }
    }

    /// Fetch the lists of many users of one server together.
    async fn fetch_lists(self: Arc<Self>, server: OwnedServerName, fetches: Vec<Fetch>) {
        let reach = self.device_lists.reach(&server);
        let place = self.device_lists.place(&reach).await;
        let users: Vec<OwnedUserId> = fetches.iter().map(|f| f.user.clone()).collect();
        let (since, mut answers) = if fetches.iter().any(Fetch::is_wanted) {
            match self.about_to_ask(&users).await {
                Ok(since) => {
                    let asked = Instant::now();
                    let lists = self.query_lists(&server, users).await;
                    (since, answered(&server, &reach, asked, lists))
                }
                Err(e) => (0, Err(our_fault(&e))),
            }
        } else {
            (0, Err(UNWANTED.into()))
        };
        drop(place);
        let mut reports = Vec::new();
        for fetch in fetches {
            let answer = match &mut answers {
                Ok(lists) => Ok(lists.remove(&fetch.user).map(|list| (None, list))),
                Err(e) => Err(Arc::clone(e)),
            };
            let taken = self.take_list(&fetch.user, 1, since, answer).await;
            reports.extend(taken.report.map(|at| (at, fetch.user.clone())));
            if let Some(outcome) = taken.outcome {
                let _ = fetch.result.send(Some(outcome));
            } else {
                tokio::spawn(Arc::clone(&self).fetch_list(fetch, 2));
            }
        }
        // Once for all of them, or a waiting sync would be answered over and over.
        self.report(reports);
    }

    /// Note that everything which came until now came before the request. Returns the position
    /// in the stream of events from before it.
    async fn about_to_ask(&self, users: &[OwnedUserId]) -> Result<i64> {
        for user in users {
            let mut following = self.device_lists.following(user).await;
            for (_, before) in &mut following.open {
                *before = true;
            }
        }
        Ok(self.services.store.stream_positions().await?.events)
    }

    /// Take in what the other server answered.
    async fn take_list(&self, user: &UserId, round: usize, since: i64, answer: Answered) -> Taken {
        let mut following = self.device_lists.following(user).await;
        let taken = self
            .settle_list(user, &mut following, round, since, answer)
            .await
            .unwrap_or_else(|e| Taken {
                outcome: Some(Outcome::Failed(our_fault(&e))),
                report: None,
            });
        if taken.outcome.is_some() {
            following.fetch = None;
            following.open.clear();
            following.told = false;
        }
        taken
    }

    async fn settle_list(
        &self,
        user: &UserId,
        following: &mut Following,
        round: usize,
        since: i64,
        answer: Answered,
    ) -> Result<Taken> {
        let (stream_id, mut list) = match answer {
            Ok(Some(answer)) => answer,
            other => {
                let outcome = other.map_or_else(Outcome::Failed, |_| Outcome::Unknown);
                // Nobody knows what the update was about that made us ask, or what the list was
                // of a user who does not exist.
                let gone = matches!(outcome, Outcome::Unknown)
                    && self.keys_held(user).await?.of_user.contains_key(NOTE);
                let report = if gone {
                    self.give_up(user, following).await?
                } else if following.owed {
                    self.stop_using(user, following, UserKeysChange::default())
                        .await?
                } else {
                    None
                };
                return Ok(Taken {
                    outcome: Some(outcome),
                    report,
                });
            }
        };
        let mut note = Note {
            stream_id,
            applied: None,
            shared_since: since,
            size: None,
        };
        let settled = settle(&mut note, &mut list, &following.open);
        if !settled && round < ROUNDS {
            return Ok(Taken::default());
        }
        let rows = self.keys_held(user).await?;
        let before = kept(&rows);
        let asked = HashMap::from([(user.to_owned(), since)]);
        let shared = !self
            .services
            .shared_ever_since(None, &asked)
            .await?
            .is_empty();
        let keep = shared && list.size().is_small();
        let report = if settled && keep {
            // An answer without a number that says the same leaves the old number right.
            if stream_id.is_none()
                && let Some((old, held)) = &before
                && same_keys(held, &list)
            {
                note.stream_id = old.stream_id;
                note.applied = old.applied;
                list = held.clone();
            }
            note.size = Some(list.size());
            let mut change = difference(&rows, &list, &note)?;
            // From here on clients are told of every change. So they are told now as well, if
            // this is not what was here: what they have can be from any time before.
            change.report = changes_keys(&change) && (before.is_some() || !following.told);
            let report = self.services.store.change_user_keys(user, &change).await?;
            following.confirmed = Some(Instant::now());
            following.owed = false;
            report
        } else if !settled
            || before.is_some()
            || following.owed
            || !(keep || rows.devices.is_empty())
        {
            // Whoever waits for this list gets it, and has to ask again when it may not include
            // everything.
            following.told &= settled;
            if keep {
                self.stop_using(user, following, UserKeysChange::default())
                    .await?
            } else {
                self.give_up(user, following).await?
            }
        } else {
            None
        };
        let list = Arc::new(list);
        Ok(Taken {
            outcome: Some(Outcome::Got { list, shared }),
            report,
        })
    }

    async fn ask_for_one(&self, reach: &Reach, user: &UserId) -> Answered {
        let server = user.server_name();
        let asked = Instant::now();
        let path = format!(
            "/_matrix/federation/v1/user/devices/{}",
            percent_encoding::utf8_percent_encode(
                user.as_str(),
                percent_encoding::NON_ALPHANUMERIC
            )
        );
        let answer = match self
            .client
            .send_signed_json(server, http::Method::GET, &path, None)
            .await
        {
            Ok(answer) => List::from_devices(user, &answer)
                .map(Some)
                .ok_or_else(|| Error::Protocol(format!("{server}: not a device list"))),
            Err(e) => Err(e),
        };
        let answer = match answer {
            // Not every server has this for every user. The other request says less, but
            // clients get their keys.
            Err(e) if refused(&e) => {
                let users = vec![user.to_owned()];
                let lists = self.query_lists(server, users).await;
                lists.map(|mut l| l.remove(user).map(|list| (None, list)))
            }
            answer => answer,
        };
        answered(server, reach, asked, answer)
    }

    /// `POST /user/keys/query`. A user whom the other server does not mention is not known there.
    async fn query_lists(
        &self,
        server: &ServerName,
        users: Vec<OwnedUserId>,
    ) -> Result<BTreeMap<OwnedUserId, List>> {
        let asked: BTreeSet<OwnedUserId> = users.iter().cloned().collect();
        let request =
            get_keys::v1::Request::new(users.into_iter().map(|u| (u, Vec::new())).collect());
        let answer = self.client.send(server, request).await?;
        // Nothing about anyone else.
        let mut lists: BTreeMap<OwnedUserId, List> = BTreeMap::new();
        for (user, devices) in answer.device_keys {
            if !asked.contains(&user) {
                continue;
            }
            let list = lists.entry(user.clone()).or_default();
            for (device, keys) in devices {
                let keys = serde_json::from_str(keys.json().get())?;
                list.add_device(&user, device.as_str(), None, &keys);
            }
        }
        for (user, key) in answer.master_keys {
            if asked.contains(&user) {
                let key = serde_json::from_str(key.json().get())?;
                lists.entry(user.clone()).or_default().master = signing_key(&user, Some(&key));
            }
        }
        for (user, key) in answer.self_signing_keys {
            if asked.contains(&user) {
                let key = serde_json::from_str(key.json().get())?;
                lists.entry(user.clone()).or_default().self_signing =
                    signing_key(&user, Some(&key));
            }
        }
        Ok(lists)
    }

    // ---- clients

    /// The keys of users on other servers, as `/keys/query` gives them to `viewer`.
    pub(crate) async fn query_keys(
        &self,
        viewer: &UserId,
        by_server: Vec<(OwnedServerName, Vec<OwnedUserId>)>,
    ) -> Result<Value> {
        let begun = Instant::now();
        let users: Vec<OwnedUserId> = by_server.iter().flat_map(|(_, u)| u).cloned().collect();
        let mut held: HashMap<OwnedUserId, (Note, List)> = self
            .services
            .store
            .keys_of_users(&users)
            .await?
            .into_iter()
            .filter_map(|(user, rows)| Some((user, kept(&rows)?)))
            .collect();
        let since = held
            .iter()
            .map(|(user, (note, _))| (user.clone(), note.shared_since))
            .collect();
        let trusted = self
            .services
            .shared_ever_since(Some(viewer), &since)
            .await?;
        held.retain(|user, _| trusted.contains(user));

        let mut answer = KeysAnswer::default();
        let mut waiting = Vec::new();
        for (server, users) in by_server {
            // What was kept while the server was allowed is not used any more either.
            if let Err(e) = crate::check_server(&self.services, &server) {
                answer.fail(&server, &e.to_string());
                continue;
            }
            let rests = self.device_lists.reach(&server).rests();
            let mut wanted = Vec::new();
            for user in users {
                match held.get(&user) {
                    Some((_, list))
                        if rests || self.device_lists.is_confirmed(&user, begun).await =>
                    {
                        answer.add(&user, list);
                    }
                    kept => wanted.push((user, kept.is_some())),
                }
            }
            waiting.extend(self.obtain(&server, wanted, begun).await?);
        }
        let waiting = waiting
            .into_iter()
            .map(|(user, source, kept)| self.wait_for_list(user, source, kept, begun));
        for (user, list) in futures::future::join_all(waiting).await {
            match list? {
                Ok(Some(list)) => answer.add(&user, &list),
                Ok(None) => {}
                Err(e) => answer.fail(user.server_name(), &e),
            }
        }
        // The viewer's own signatures, by which their devices know whom they verified. The
        // other server has never seen them.
        for (user, key) in &mut answer.master_keys {
            if let Ok(user) = <&UserId>::try_from(user.as_str()) {
                self.services
                    .add_master_key_signatures(user, Some(viewer), key)
                    .await?;
            }
        }
        Ok(answer.into_json())
    }

    /// For each of these users of one server, the fetch that is under way or a new one. With
    /// each user goes whether there is a list here that can be used.
    async fn obtain(
        &self,
        server: &ServerName,
        wanted: Vec<(OwnedUserId, bool)>,
        begun: Instant,
    ) -> Result<Vec<(OwnedUserId, Source, bool)>> {
        let mut sources = Vec::with_capacity(wanted.len());
        let mut starting = Vec::new();
        for (user, usable) in wanted {
            let mut following = self.device_lists.following(&user).await;
            let source = if let Some(waiting) = following.fetching() {
                Source::Fetch {
                    waiting: waiting.clone(),
                    joined: true,
                }
            } else if following.confirmed.is_some_and(|at| at > begun)
                && let Some((_, list)) = kept(&self.keys_held(&user).await?)
            {
                // It came just now, for somebody else.
                Source::Here(list)
            } else {
                let (fetch, waiting) = Fetch::begin(&user, &mut following, true);
                starting.push(fetch);
                Source::Fetch {
                    waiting,
                    joined: false,
                }
            };
            sources.push((user, source, usable));
        }
        // In tasks of their own: others can wait for them too, and what they keep is of use
        // also when this client goes away.
        if starting.len() > ONE_BY_ONE {
            tokio::spawn(self.self_arc().fetch_lists(server.to_owned(), starting));
        } else {
            for fetch in starting {
                tokio::spawn(self.self_arc().fetch_list(fetch, 1));
            }
        }
        Ok(sources)
    }

    /// The list of a user, if the user is known, or why there is none. `usable` when there is
    /// one here to fall back on.
    async fn wait_for_list(
        &self,
        user: OwnedUserId,
        source: Source,
        usable: bool,
        begun: Instant,
    ) -> (OwnedUserId, Result<Result<Option<Arc<List>>, Arc<str>>>) {
        let limit = if usable { CONFIRM_WAIT } else { ANSWER_WAIT };
        let left = limit.saturating_sub(begun.elapsed());
        let fetched = tokio::time::timeout(left, self.fetched_list(&user, source, begun)).await;
        let why = match fetched {
            Ok(Ok(Err(why))) => why,
            Ok(answer) => return (user, answer),
            Err(_) => "no answer in time".into(),
        };
        if !usable {
            return (user, Ok(Err(why)));
        }
        // Read again: an update can have come that made it useless after all.
        let list = self.keys_held(&user).await.map(|rows| match kept(&rows) {
            Some((_, list)) => Ok(Some(Arc::new(list))),
            None => Err(why),
        });
        (user, list)
    }

    async fn fetched_list(
        &self,
        user: &UserId,
        source: Source,
        begun: Instant,
    ) -> Result<Result<Option<Arc<List>>, Arc<str>>> {
        let (mut outcome, joined) = match source {
            Source::Here(list) => return Ok(Ok(Some(Arc::new(list)))),
            Source::Fetch { waiting, joined } => (outcome_of(waiting).await, joined),
        };
        // Whoever comes to share a room with the user while a fetch is under way has to have a
        // list from after that. And one that was given up just before this client came to wait
        // for it has to be done after all.
        if joined && !outcome.is_for_all() {
            let wanted = vec![(user.to_owned(), false)];
            match self.obtain(user.server_name(), wanted, begun).await?.pop() {
                Some((_, Source::Here(list), _)) => return Ok(Ok(Some(Arc::new(list)))),
                Some((_, Source::Fetch { waiting, .. }, _)) => outcome = outcome_of(waiting).await,
                None => {}
            }
        }
        Ok(match outcome {
            Outcome::Got { list, .. } => Ok(Some(list)),
            Outcome::Unknown => Ok(None),
            Outcome::Failed(why) => Err(why),
        })
    }
}

async fn outcome_of(mut waiting: Waiting) -> Outcome {
    let outcome = waiting.wait_for(Option::is_some).await;
    let outcome = outcome.ok().and_then(|outcome| outcome.clone());
    outcome.unwrap_or_else(|| Outcome::Failed("the request was interrupted".into()))
}

/// A list with the last update it includes, if the user is known, or why there is none.
type Answered = Result<Option<(Option<i64>, List)>, Arc<str>>;

/// What came of an answer: nothing yet when the list has to be fetched once more.
#[derive(Default)]
struct Taken {
    outcome: Option<Outcome>,
    /// Where the change stands that clients are to be told of.
    report: Option<i64>,
}

/// What clients hear when the lists cannot be read or written here. The rest is for the log.
fn our_fault(e: &Error) -> Arc<str> {
    tracing::warn!(error = %e, "could not look up or keep device lists of another server");
    "internal server error".into()
}

/// Whether the server is there and does not answer this request, or not in a usable way.
fn refused(e: &Error) -> bool {
    match e {
        Error::RemoteError { status, .. } => {
            status.is_client_error() && *status != http::StatusCode::TOO_MANY_REQUESTS
        }
        Error::TooLarge(..) | Error::Protocol(_) => true,
        _ => false,
    }
}

/// Note whether the server, which was asked at `asked`, can be reached, and give the reason for
/// the clients if not.
fn answered<T>(
    server: &ServerName,
    reach: &Reach,
    asked: Instant,
    answer: Result<T>,
) -> Result<T, Arc<str>> {
    reach.note(asked, answer.as_ref().err().is_none_or(refused));
    answer.map_err(|e| {
        crate::hooks::note_key_request_failure(server, "query", &e);
        e.to_string().into()
    })
}

/// The body of the answer to a client.
#[derive(Default)]
struct KeysAnswer {
    device_keys: Map<String, Value>,
    master_keys: Map<String, Value>,
    self_signing_keys: Map<String, Value>,
    failures: Map<String, Value>,
}

impl KeysAnswer {
    fn add(&mut self, user: &UserId, list: &List) {
        let devices = list
            .devices
            .iter()
            .map(|(d, k)| (d.to_string(), k.clone()))
            .collect();
        self.device_keys
            .insert(user.to_string(), Value::Object(devices));
        for (keys, key) in [
            (&mut self.master_keys, &list.master),
            (&mut self.self_signing_keys, &list.self_signing),
        ] {
            if let Some(key) = key {
                keys.insert(user.to_string(), key.clone());
            }
        }
    }

    fn fail(&mut self, server: &ServerName, why: &str) {
        self.failures
            .insert(server.to_string(), json!({ "error": why }));
    }

    fn into_json(self) -> Value {
        json!({
            "device_keys": self.device_keys, "master_keys": self.master_keys,
            "self_signing_keys": self.self_signing_keys, "failures": self.failures,
        })
    }
}

#[cfg(test)]
mod tests;
