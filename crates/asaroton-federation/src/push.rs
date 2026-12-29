//! Push gateway delivery: events that notify a user are sent to the user's HTTP pushers.
//!
//! One worker follows the room events as they are written and works out who is to be notified
//! of what, several events at a time. When it falls behind and notifications are lost, a
//! catch-up reads the events it missed from the database, in a task of its own, so that the
//! events after them are not held up (tracker #100). Neither waits for gateways: each pusher
//! has a queue of its own, drained by a task that runs while the queue has something in it,
//! so a slow or dead gateway delays only that pusher's notifications. A pusher gets its
//! notifications in the order of the events, except that those of a catch-up can come after
//! newer ones.
//!
//! While a gateway is away, its pushers' queues wait for it, with growing pauses, and each
//! notification until it is ten minutes old. While the database is away, the workers wait for
//! that. What cannot be read for one recipient is no loss to the others.
//!
//! A pusher that was told a number for the app's icon gets a notification with the number alone
//! when it went down (see [`asaroton_service::badges`]). It is worked out when its turn in the
//! queue comes: an older number never arrives after a newer one.
//!
//! What was dealt with and what still waits is kept in `Services::push_progress`: a stopping
//! server lets the queues run dry, and the next process begins with a catch-up over what was
//! left, also after a crash.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    hash::Hash,
    pin::pin,
    sync::Arc,
    time::Duration,
};

use asaroton_service::{
    Notification, Result as ServiceResult, Services,
    invite_filter::InviteDecision,
    keep_going::{go_on, keep_going},
    places::Places,
    push_progress::{MAX_AGE, PusherKey, Resume, time_left},
};
use asaroton_store::{PushRecipient, Pusher, StoredEvent};
use futures::StreamExt;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId, events::StateEventType,
};
use serde_json::{Value, json};
use tokio::{
    sync::{OwnedSemaphorePermit, broadcast, mpsc},
    time::Instant,
};

use crate::outbound::{self, Outbound};

pub fn start(services: Arc<Services>, outbound: Outbound) {
    keep_going(
        "notifications",
        (services, outbound),
        |(services, outbound)| worker(services, outbound),
    );
}

/// How many notifications wait for one pusher at most. When a gateway falls this far behind,
/// the oldest go: a notification is only worth something while it is new.
const MOST_QUEUED_PER_PUSHER: usize = 100;

/// How many requests to gateways are under way at once, and how many of them for one user: who
/// has slow gateways waits for those, and leaves the places to others.
const REQUESTS_AT_ONCE: usize = 200;
const REQUESTS_AT_ONCE_PER_USER: usize = 4;

/// Queues of work per key, each drained by one task at a time.
struct PerKeyQueues<K, J> {
    queues: parking_lot::Mutex<HashMap<K, VecDeque<J>>>,
    cap: usize,
}

impl<K: Eq + Hash + Clone, J> PerKeyQueues<K, J> {
    fn new(cap: usize) -> Self {
        Self {
            queues: parking_lot::Mutex::new(HashMap::new()),
            cap,
        }
    }

    /// Queues a job in the place of those waiting that it `replaces`; true when no task is
    /// draining this key's queue, so the caller starts one. Past the cap the oldest waiting job
    /// is dropped (the second value).
    fn push(&self, key: &K, job: J, replaces: impl Fn(&J) -> bool) -> (bool, Option<J>) {
        let mut queues = self.queues.lock();
        match queues.get_mut(key) {
            Some(queue) => {
                queue.retain(|waiting| !replaces(waiting));
                queue.push_back(job);
                let over = queue.len() > self.cap;
                (false, over.then(|| queue.pop_front()).flatten())
            }
            None => {
                queues.insert(key.clone(), VecDeque::from([job]));
                (true, None)
            }
        }
    }

    /// The next job for a key's draining task. The key stays known (so a push meanwhile
    /// joins the queue instead of starting a second task) until the task asks again and
    /// finds the queue empty: then the key is forgotten and `None` tells the task to end.
    fn next(&self, key: &K) -> Option<J> {
        let mut queues = self.queues.lock();
        let job = queues.get_mut(key).and_then(VecDeque::pop_front);
        if job.is_none() {
            queues.remove(key);
        }
        job
    }
}

/// A pusher, as its queue knows it.
fn key_of(pusher: &Pusher) -> PusherKey {
    (
        pusher.user_id.clone(),
        pusher.app_id.clone(),
        pusher.pushkey.clone(),
    )
}

/// Keep the stable event ID even if an outlier gets a new stream position.
struct QueuedNotification {
    event_id: OwnedEventId,
    /// The event's stream position when this was made, as `Services::push_progress` knows it.
    at: i64,
    recipient: PushRecipient,
    body: Value,
    made: Instant,
    /// It is too old after this.
    until: Instant,
}

/// Whether somebody read an event is looked at again when its notification waited this long.
const MAY_BE_READ_AFTER: Duration = Duration::from_secs(5);

impl QueuedNotification {
    /// Whether it is still to be sent. The recipient may have ignored the sender or read the
    /// event, or the account lock, membership, event or registration may have changed since it
    /// was made.
    async fn is_wanted(&self, services: &Services, pusher: &Pusher) -> ServiceResult<bool> {
        let is_current = (services.store)
            .push_is_current(pusher, &self.event_id, self.recipient)
            .await?;
        if !is_current || self.made.elapsed() < MAY_BE_READ_AFTER {
            return Ok(is_current);
        }
        let Some(ev) = services.store.get_event(&self.event_id).await? else {
            return Ok(false);
        };
        Ok(!services.has_read(&pusher.user_id, &ev).await?)
    }
}

/// What waits in a pusher's queue.
enum PushJob {
    /// Keep the registration as it was when this notification was made.
    Event(Arc<Pusher>, Arc<QueuedNotification>),
    /// To look at the number on the icon.
    Number,
}

/// The number that each pusher of a user was told last; `None` while none has arrived yet.
type Told = HashMap<OwnedUserId, HashMap<PusherKey, Option<u64>>>;

/// How many times a notification is sent to a gateway that answers and does not want it.
const ATTEMPTS: u32 = 3;

/// The pauses between the attempts at a gateway that is away: the first, and the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_mins(1);

/// What became of a notification at an attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    /// The gateway took it.
    Taken,
    /// It is not wanted any more, or cannot be sent.
    Dropped,
    /// The gateway answers and does not want it.
    Refused,
    /// The gateway is away, or this server's database. The pause that it asked for, if it did.
    Away(Option<Duration>),
}

/// The pauses at a gateway. They go on growing from one notification to the next, until it takes
/// one.
#[derive(Default)]
struct Pauses(u32);

impl Pauses {
    fn next(&mut self, asked: Option<Duration>) -> Duration {
        let own = (FIRST_PAUSE * 2_u32.pow(self.0.min(10))).min(LONGEST_PAUSE);
        self.0 += 1;
        own.max(asked.unwrap_or_default()).min(MAX_AGE)
    }

    /// Makes attempts until one is the last, as the gateway took the notification or it is not to
    /// be sent any more. False when `stop` comes first, as far as an attempt has failed.
    async fn deliver<F: Future<Output = Delivery>>(
        &mut self,
        until: Instant,
        stop: impl Future<Output = ()>,
        attempt: impl Fn() -> F,
    ) -> bool {
        let mut stop = pin!(stop);
        let mut refused = 0;
        while Instant::now() < until {
            let asked = match attempt().await {
                Delivery::Taken => {
                    self.0 = 0;
                    return true;
                }
                Delivery::Dropped => return true,
                Delivery::Refused => {
                    refused += 1;
                    if refused == ATTEMPTS {
                        self.0 = 0;
                        return true;
                    }
                    None
                }
                Delivery::Away(asked) => asked,
            };
            tokio::select! {
                () = tokio::time::sleep(self.next(asked)) => {}
                () = &mut stop => return false,
            }
        }
        true
    }
}

/// The server stops while the database is away: what was to be read is for the next process.
struct Stopping;

/// How many times something is read for a push while the database is there.
const READS: u32 = 3;
/// The longest pause between looks whether the database is back.
const LONGEST_DATABASE_PAUSE: Duration = Duration::from_secs(10);

/// What `read` gives, for an event, a recipient or the like. While the database is away this
/// waits for it, as long as a notification is worth something. `None` when it fails with the
/// database there.
async fn read<T, F: Future<Output = ServiceResult<T>>>(
    services: &Services,
    about: &str,
    read: impl Fn() -> F,
) -> Result<Option<T>, Stopping> {
    let began = Instant::now();
    for attempt in 1..=READS {
        let error = match read().await {
            Ok(found) => return Ok(Some(found)),
            Err(error) => error,
        };
        tracing::warn!(about, %error, attempt, "could not read what is to be pushed");
        if !matches!(&error, asaroton_service::Error::Store(e) if e.is_transient()) {
            break;
        }
        database_answers(services).await?;
        if began.elapsed() > MAX_AGE {
            break;
        }
    }
    Ok(None)
}

/// Returns when the database answers, with the position of the newest event.
async fn database_answers(services: &Services) -> Result<i64, Stopping> {
    let mut pause = FIRST_PAUSE;
    loop {
        tokio::select! {
            () = tokio::time::sleep(pause) => pause = (pause * 2).min(LONGEST_DATABASE_PAUSE),
            () = services.closing.begun() => return Err(Stopping),
        }
        if let Ok(positions) = services.store.stream_positions().await {
            return Ok(positions.events);
        }
    }
}

/// The position of the newest event; the push workers cannot do without.
async fn newest_event(services: &Services) -> Result<i64, Stopping> {
    match services.store.stream_positions().await {
        Ok(positions) => Ok(positions.events),
        Err(error) => {
            tracing::warn!(%error, "the push worker waits for the database");
            database_answers(services).await
        }
    }
}

/// The users who have a pusher. Most users have none; the set is kept here rather than queried
/// per member per event, read again when a pusher is set or removed, and every few seconds for
/// changes that do not announce themselves (a logout drops its pushers).
struct WithPushers {
    users: Arc<HashSet<OwnedUserId>>,
    generation: u64,
    refreshed: Option<Instant>,
}

impl WithPushers {
    async fn refresh(&mut self, services: &Services) -> Result<(), Stopping> {
        let current = services
            .pushers_generation
            .load(std::sync::atomic::Ordering::Relaxed);
        if current != self.generation
            || self
                .refreshed
                .is_none_or(|t| t.elapsed() > Duration::from_secs(10))
        {
            let users = read(services, "the users with pushers", || async {
                Ok(services.store.users_with_pushers().await?)
            });
            if let Some(users) = users.await? {
                self.users = Arc::new(users.into_iter().collect());
            }
            self.generation = current;
            self.refreshed = Some(Instant::now());
        }
        Ok(())
    }
}

/// How many events a catch-up reads from the database at a time.
const CATCH_UP_BATCH: i64 = 500;

/// How many events are worked on at once: the live ones, and those of a catch-up.
const PARALLEL: usize = 8;

/// How many of the stream positions handled live are remembered (see `Live::seen`).
const SEEN_WINDOW: usize = 2048;

/// A pusher's notification, ready for its queue.
type Push = (Pusher, Arc<QueuedNotification>);

/// What the live worker and the catch-up share: the per-pusher queues and how to fill them.
#[derive(Clone)]
struct Pushing {
    services: Arc<Services>,
    outbound: Outbound,
    queues: Arc<PerKeyQueues<PusherKey, PushJob>>,
    claims: Arc<Claims>,
    told: Arc<parking_lot::Mutex<Told>>,
    requests: Arc<Places>,
}

/// The events of catch-up ranges that the live worker or the catch-up has taken on: whichever
/// comes to an event first pushes it. A notification still in the channel when its event was
/// handed to a catch-up is then pushed live, not after every older event of the range: the
/// lag is often noticed after the newest events were written (tracker #157).
#[derive(Default)]
struct Claims {
    taken: std::sync::Mutex<HashSet<i64>>,
    /// Every position at or below this was dealt with by a finished catch-up.
    done_to: std::sync::atomic::AtomicI64,
}

impl Claims {
    /// Take the event at `at` on; false when the other side has it, or had it.
    fn take(&self, at: i64) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        if at <= self.done_to.load(SeqCst) {
            return false;
        }
        let taken = self
            .taken
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(at);
        // A claim let go by a finished catch-up is free again: `done_to` is raised before
        // claims are let go, so it tells.
        taken && at > self.done_to.load(SeqCst)
    }

    /// A catch-up up to `upto` is over: its claims are let go.
    fn done(&self, upto: i64) {
        self.done_to
            .fetch_max(upto, std::sync::atomic::Ordering::SeqCst);
        self.taken
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|&at| at > upto);
    }
}

impl Pushing {
    fn enqueue(&self, (pusher, notification): Push) {
        let key = key_of(&pusher);
        self.services.push_progress.queued(&key, notification.at);
        let mut told = self.told.lock();
        let of_user = told.entry(key.0.clone()).or_default();
        of_user.entry(key.clone()).or_default();
        drop(told);
        self.enqueue_job(key, PushJob::Event(Arc::new(pusher), notification));
    }

    fn enqueue_job(&self, key: PusherKey, job: PushJob) {
        // One look at the number is enough, after all else.
        let is_number = matches!(job, PushJob::Number);
        let replaces = |waiting: &PushJob| is_number && matches!(waiting, PushJob::Number);
        let (start, dropped) = self.queues.push(&key, job, replaces);
        if let Some(PushJob::Event(_, dropped)) = dropped {
            self.services.push_progress.delivered(&key, dropped.at);
            tracing::warn!(user = %key.0, app = %key.1, "push gateway too far behind: its oldest notification was dropped");
        }
        if start {
            let this = self.clone();
            tokio::spawn(async move { this.drain(&key).await });
        }
    }

    /// Sends what is in a pusher's queue, one after the other.
    async fn drain(&self, key: &PusherKey) {
        let (progress, closing) = (&self.services.push_progress, &self.services.closing);
        let mut pauses = Pauses::default();
        while let Some(job) = self.queues.next(key) {
            let until = match &job {
                PushJob::Event(_, notification) => notification.until,
                PushJob::Number => Instant::now() + MAX_AGE,
            };
            let attempt = || async {
                let sent = async {
                    match &job {
                PushJob::Event(pusher, notification) => {
                    let body = &notification.body;
                    let delivery = deliver(self, pusher, body, Some(notification)).await;
                    if delivery == Delivery::Taken {
                        self.was_told(key, body);
                    }
                    delivery
                }
                PushJob::Number => self.tell_lower_number(key).await.unwrap_or_else(|e| {
                    tracing::warn!(user = %key.0, app = %key.1, error = %e, "could not look at the number on the icon");
                    not_read(&e)
                }),
            }
                };
                go_on("a notification", sent)
                    .await
                    .unwrap_or(Delivery::Dropped)
            };
            if !pauses.deliver(until, closing.begun(), attempt).await {
                progress.give_up(key);
                return;
            }
            if let PushJob::Event(_, notification) = &job {
                if notification.until <= Instant::now() {
                    tracing::debug!(user = %key.0, app = %key.1, "a notification got too old for its gateway");
                }
                progress.delivered(key, notification.at);
            }
        }
    }

    /// A place for one request to a gateway of this user.
    async fn place(&self, user: &UserId) -> ServiceResult<[OwnedSemaphorePermit; 2]> {
        let own = self.requests.of_one(user).await?;
        Ok([own, self.requests.common().await?])
    }

    fn was_told(&self, key: &PusherKey, body: &Value) {
        if let Some(told) = (self.told.lock().get_mut(&key.0)).and_then(|of| of.get_mut(key)) {
            *told = body["counts"]["unread"].as_u64();
        }
    }

    /// Has the pushers of these users look at the number on the icon, as far as they were told
    /// one, or are about to be.
    fn look_at_numbers(&self, users: Vec<OwnedUserId>) {
        for user in users {
            let keys: Vec<PusherKey> = (self.told.lock().get(&user))
                .map(|of| of.keys().cloned().collect())
                .unwrap_or_default();
            for key in keys {
                self.enqueue_job(key, PushJob::Number);
            }
        }
    }

    /// Tells a pusher the number on the icon, if that is lower than what it was told last.
    async fn tell_lower_number(&self, key: &PusherKey) -> ServiceResult<Delivery> {
        let services = &self.services;
        let last = (self.told.lock().get(&key.0)).and_then(|of| *of.get(key)?);
        let Some(last) = last.filter(|n| *n > 0 && !services.closing.has_begun()) else {
            return Ok(Delivery::Dropped);
        };
        let pushers = services.store.pushers(&key.0).await?;
        let Some(pusher) = pushers
            .iter()
            .find(|p| p.kind == "http" && key_of(p) == *key)
        else {
            let mut told = self.told.lock();
            if let Some(of_user) = told.get_mut(&key.0) {
                of_user.remove(key);
                if of_user.is_empty() {
                    told.remove(&key.0);
                }
            }
            return Ok(Delivery::Dropped);
        };
        let user = services.store.get_user(&key.0).await?;
        if !pusher.enabled || user.is_none_or(|u| u.is_locked || u.is_deactivated) {
            return Ok(Delivery::Dropped);
        }
        let unread = services.badge_count(&key.0, None).await?;
        if unread >= last {
            return Ok(Delivery::Dropped);
        }
        // Also when it is zero, which the specification would leave out: without it there is
        // nothing in the notification that a gateway could act on.
        let body = json!({ "counts": { "unread": unread }, "prio": "low" });
        let delivery = deliver(self, pusher, &body, None).await;
        if delivery == Delivery::Taken {
            self.was_told(key, &body);
        }
        // The next number makes up for one that is not wanted.
        Ok(match delivery {
            Delivery::Refused => Delivery::Dropped,
            other => other,
        })
    }
}

/// A stretch of events whose notifications were lost, for the catch-up: `(from, upto]`, less
/// the positions in `skip`, which were handled live.
struct CatchUp {
    from: i64,
    upto: i64,
    skip: HashSet<i64>,
    /// What a previous process left (`from` and `skip` are its as well).
    left: Option<Resume>,
}

impl CatchUp {
    /// Whether the event at `at` is still to be pushed to everyone.
    fn is_open(&self, at: i64) -> bool {
        !self.skip.contains(&at) && self.left.as_ref().is_none_or(|left| at > left.upto)
    }

    /// The pushers that wait for the event at `at` since before the restart.
    fn waiting(&self, at: i64) -> Option<&HashSet<PusherKey>> {
        self.left.as_ref()?.waiting.get(&at)
    }

    /// Those of an event's notifications that are still to be sent: not what waited over a
    /// restart and has been read meanwhile.
    async fn still_wanted(
        &self,
        services: &Services,
        ev: &StoredEvent,
        pushes: Vec<Push>,
    ) -> Result<Vec<Push>, Stopping> {
        if self.left.is_none() {
            return Ok(pushes);
        }
        let waiting = self.waiting(ev.stream_ordering);
        let mut out = Vec::new();
        for push in pushes {
            let user = &push.0.user_id;
            let wanted = self.is_open(ev.stream_ordering)
                || waiting.is_some_and(|keys| keys.contains(&key_of(&push.0)));
            if wanted {
                let was_read = read(services, user.as_str(), || async {
                    services.has_read(user, ev).await
                });
                if was_read.await? != Some(true) {
                    out.push(push);
                }
            }
        }
        Ok(out)
    }
}

/// The live worker's place in the event stream.
struct Live {
    rx: broadcast::Receiver<Arc<Notification>>,
    services: Arc<Services>,
    with_pushers: WithPushers,
    catch_up: mpsc::UnboundedSender<CatchUp>,
    claims: Arc<Claims>,
    /// Every event at or below this position has been handled, live or by a catch-up.
    floor: i64,
    /// The positions above `floor` handled live. Events are written in parallel, so their
    /// notifications do not come in the order of their positions: one handled live may be
    /// above an event whose notification is lost afterwards. A catch-up therefore goes on
    /// from `floor`, not from the highest position seen, and passes over these. The oldest
    /// are let go when there are more than [`SEEN_WINDOW`]; an event that comes that late is
    /// not expected.
    seen: BTreeSet<i64>,
    /// Events at or below this position were handed to a catch-up; their notifications,
    /// still in the channel, are passed over.
    caught_up_to: i64,
    /// The server stops, and every event there was to be told of was taken.
    all_taken: bool,
}

impl Live {
    /// The next live event to work on, with the users who have a pusher; `None` when the
    /// server shuts down. Lost notifications are handed to the catch-up on the way.
    async fn next(&mut self) -> Option<(OwnedRoomId, i64, Arc<HashSet<OwnedUserId>>)> {
        let services = Arc::clone(&self.services);
        let progress = &services.push_progress;
        loop {
            let received = tokio::select! {
                // What the channel holds comes first.
                biased;
                received = self.rx.recv() => received,
                () = progress.winding_up(), if !self.all_taken => {
                    self.all_taken = true;
                    progress.all_taken();
                    continue;
                }
            };
            match received {
                Ok(n) => {
                    let Notification::RoomEvent {
                        room_id,
                        stream_ordering,
                        push,
                    } = &*n
                    else {
                        continue;
                    };
                    let at = *stream_ordering;
                    if at <= self.caught_up_to {
                        // Handed to a catch-up: pushed here unless the catch-up got to it.
                        if !self.claims.take(at) {
                            continue;
                        }
                    } else if !self.seen.insert(at) {
                        continue;
                    }
                    while self.seen.len() > SEEN_WINDOW {
                        if let Some(oldest) = self.seen.pop_first() {
                            self.floor = self.floor.max(oldest);
                        }
                    }
                    progress.begin(at);
                    if *push && (self.with_pushers.refresh(&self.services).await).is_err() {
                        progress.leave_rest();
                        continue;
                    }
                    if !push || self.with_pushers.users.is_empty() {
                        progress.done(at);
                        continue;
                    }
                    return Some((room_id.clone(), at, Arc::clone(&self.with_pushers.users)));
                }
                Err(broadcast::error::RecvError::Lagged(lost)) => {
                    // The channel dropped notifications this worker had no time for: the
                    // catch-up reads the events from the database instead, up to the
                    // position below which all are written, so that none goes unpushed.
                    let Ok(upto) = newest_event(&self.services).await else {
                        progress.leave_rest();
                        continue;
                    };
                    tracing::info!(
                        lost,
                        from = self.floor,
                        upto,
                        "the push worker fell behind: catching up from the database"
                    );
                    let skip: HashSet<i64> = self.seen.range(..=upto).copied().collect();
                    self.seen.retain(|&at| at > upto);
                    if upto > self.floor {
                        progress.catch_up_begins(self.floor);
                        let _ = self.catch_up.send(CatchUp {
                            from: self.floor,
                            upto,
                            skip,
                            left: None,
                        });
                    }
                    self.floor = self.floor.max(upto);
                    self.caught_up_to = self.caught_up_to.max(upto);
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

async fn worker(services: Arc<Services>, outbound: Outbound) {
    let pushing = Pushing {
        services: Arc::clone(&services),
        outbound,
        queues: Arc::new(PerKeyQueues::new(MOST_QUEUED_PER_PUSHER)),
        claims: Arc::default(),
        told: Arc::default(),
        requests: Arc::new(Places::new(REQUESTS_AT_ONCE, REQUESTS_AT_ONCE_PER_USER)),
    };
    let (catch_up, catch_ups) = mpsc::unbounded_channel();
    tokio::spawn(catch_up_worker(pushing.clone(), catch_ups));
    let numbers = async {
        loop {
            pushing.look_at_numbers(services.badges.settled().await);
        }
    };
    let rx = services.notifier.subscribe();
    let Ok(floor) = newest_event(&services).await else {
        services.push_progress.leave_rest();
        services.push_progress.all_taken();
        return;
    };
    let mut caught_up_to = 0;
    if let Some(left) = services.push_progress.start(floor) {
        tracing::info!(
            from = left.from,
            upto = floor,
            waiting = left.waiting.len(),
            "looking for the pushes that the previous process left"
        );
        caught_up_to = floor;
        let _ = catch_up.send(CatchUp {
            from: left.from,
            upto: floor,
            skip: left.seen.clone(),
            left: Some(left),
        });
    }
    let live = Live {
        rx,
        services: Arc::clone(&services),
        with_pushers: WithPushers {
            users: Arc::default(),
            generation: 0,
            refreshed: None,
        },
        catch_up,
        floor,
        seen: BTreeSet::new(),
        caught_up_to,
        all_taken: false,
        claims: Arc::clone(&pushing.claims),
    };
    // Several events at a time, their notifications queued in the order of the events.
    let events = futures::stream::unfold(live, |mut live| async move {
        let next = live.next().await?;
        Some((next, live))
    })
    .map(|(room_id, at, users)| {
        let services = Arc::clone(&services);
        async move {
            let pushes = handle_event(&services, &room_id, at, &users);
            let pushes = go_on("the notifications of an event", pushes).await;
            (at, pushes.unwrap_or_else(|| Ok(Vec::new())))
        }
    })
    .buffered(PARALLEL)
    .for_each(|(at, pushes)| {
        match pushes {
            Ok(pushes) => {
                for push in pushes {
                    pushing.enqueue(push);
                }
                services.push_progress.done(at);
            }
            Err(Stopping) => services.push_progress.leave_rest(),
        }
        std::future::ready(())
    });
    tokio::select! {
        () = events => {}
        () = numbers => {}
    }
}

/// Works through the catch-ups the live worker hands over, one after the other.
async fn catch_up_worker(pushing: Pushing, mut jobs: mpsc::UnboundedReceiver<CatchUp>) {
    let mut with_pushers = WithPushers {
        users: Arc::default(),
        generation: 0,
        refreshed: None,
    };
    while let Some(job) = jobs.recv().await {
        let caught_up = async {
            with_pushers.refresh(&pushing.services).await?;
            catch_up(&pushing, &job, &with_pushers.users).await
        };
        if go_on("catching up with notifications", caught_up)
            .await
            .is_some_and(|caught_up| caught_up.is_err())
        {
            pushing.services.push_progress.leave_rest();
            return;
        }
        pushing.claims.done(job.upto);
        pushing.services.push_progress.catch_up_ends(job.upto);
    }
}

/// Pushes for the events of a catch-up, read from the database (after the notifications of
/// some of them were lost).
async fn catch_up(
    pushing: &Pushing,
    job: &CatchUp,
    with_pushers: &Arc<HashSet<OwnedUserId>>,
) -> Result<(), Stopping> {
    if with_pushers.is_empty() {
        return Ok(());
    }
    let services = &pushing.services;
    let mut from = job.from;
    while from < job.upto {
        let batch = read(services, "the events of a catch-up", || async {
            let events = services
                .store
                .events_for_push(from, job.upto, CATCH_UP_BATCH);
            Ok(events.await?)
        });
        let Some(batch) = batch.await? else {
            return Ok(());
        };
        let Some(last) = batch.last().map(|e| e.stream_ordering) else {
            return Ok(());
        };
        let now = asaroton_store::now_ts();
        let todo = batch.into_iter().filter_map(|ev| {
            let at = ev.stream_ordering;
            let left = match &job.left {
                Some(_) => time_left(&ev, now)?,
                None => MAX_AGE,
            };
            let wanted = (job.is_open(at) || job.waiting(at).is_some())
                && (!ev.outlier || invitee_of(&ev.pdu).is_some())
                && pushing.claims.take(at);
            wanted.then(|| (ev, Instant::now() + left))
        });
        let mut found = futures::stream::iter(todo)
            .map(|(ev, until)| async move {
                let room_id = ev.pdu.room_id().to_owned();
                let pushes = async {
                    let pushes = pushes_for_event(services, &room_id, &ev, with_pushers, until);
                    job.still_wanted(services, &ev, pushes.await?).await
                };
                let pushes = go_on("the notifications of an event", pushes).await;
                Ok::<_, Stopping>((ev.stream_ordering, pushes.transpose()?.unwrap_or_default()))
            })
            .buffered(PARALLEL);
        while let Some(found) = found.next().await {
            let (at, pushes) = found?;
            for push in pushes {
                pushing.enqueue(push);
            }
            services.push_progress.done(at);
        }
        drop(found);
        from = last;
    }
    Ok(())
}

/// The notifications for the event at a stream position, for its pushers.
async fn handle_event(
    services: &Services,
    room_id: &RoomId,
    stream_ordering: i64,
    with_pushers: &HashSet<OwnedUserId>,
) -> Result<Vec<Push>, Stopping> {
    let ev = read(services, room_id.as_str(), || async {
        event_to_push(services, stream_ordering).await
    });
    let Some(ev) = ev.await?.flatten() else {
        return Ok(Vec::new());
    };
    let until = Instant::now() + MAX_AGE;
    pushes_for_event(services, room_id, &ev, with_pushers, until).await
}

/// The event at a stream position, if it is one to push.
async fn event_to_push(
    services: &Services,
    stream_ordering: i64,
) -> ServiceResult<Option<StoredEvent>> {
    let found = services
        .store
        .events_after(stream_ordering - 1, 1)
        .await?
        .into_iter()
        .find(|e| e.stream_ordering == stream_ordering);
    if found.is_some() {
        return Ok(found);
    }
    // An invitation from another server is stored as an outlier, which `events_after`
    // leaves out: it is the one outlier the push worker is told about.
    let outlier = services
        .store
        .event_at_stream_ordering(stream_ordering)
        .await?;
    Ok(outlier.filter(|ev| ev.outlier && invitee_of(&ev.pdu).is_some()))
}

/// Why somebody is told of an event.
#[derive(Clone, Copy)]
enum Recipient {
    JoinedAt(i64),
    Invitee,
}

/// Who of the room's members (and the user an invitation is for) is to be notified of `ev`:
/// the notification for each of their HTTP pushers.
async fn pushes_for_event(
    services: &Services,
    room_id: &RoomId,
    ev: &StoredEvent,
    with_pushers: &HashSet<OwnedUserId>,
    until: Instant,
) -> Result<Vec<Push>, Stopping> {
    // Who writes has read what came before.
    services.unread_may_be_lower(ev.pdu.sender());
    // A redaction can land before either worker reads the original event.
    // A rule matching only its type would still wake the device for it.
    if ev.redacted {
        return Ok(Vec::new());
    }
    let recipients = read(services, room_id.as_str(), || async {
        recipients_of(services, room_id, ev, with_pushers).await
    });
    let mut recipients = recipients.await?.unwrap_or_default();
    recipients.retain(|(user_id, _)| with_pushers.contains(user_id));
    if ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomRedaction {
        for (user_id, _) in &recipients {
            services.unread_may_be_lower(user_id);
        }
    }
    let mut out = Vec::new();
    for (user_id, recipient) in &recipients {
        if services.is_local(user_id) && user_id != ev.pdu.sender() {
            let pushes = read(services, user_id.as_str(), || async {
                pushes_for_recipient(services, room_id, ev, user_id, *recipient, until).await
            });
            out.extend(pushes.await?.unwrap_or_default());
        }
    }
    Ok(out)
}

/// The members of the room, and the user an invitation is for.
async fn recipients_of(
    services: &Services,
    room_id: &RoomId,
    ev: &StoredEvent,
    with_pushers: &HashSet<OwnedUserId>,
) -> ServiceResult<Vec<(OwnedUserId, Recipient)>> {
    let mut recipients: Vec<_> = services
        .store
        .members_of_server(room_id, &services.config.server_name, i64::MAX)
        .await?
        .into_iter()
        .map(|m| (m.user_id, Recipient::JoinedAt(m.stream_ordering)))
        .collect();
    // The invitee may already have joined by the time the worker catches up.
    // Check them separately, leaving other members' custom rules alone.
    if let Some(invitee) = invitee_of(&ev.pdu) {
        recipients.retain(|(user, _)| user != &invitee);
        if services.is_local(&invitee) && with_pushers.contains(&invitee) {
            let current = services.store.get_membership(room_id, &invitee).await?;
            if invite_is_pending(
                ev.event_id(),
                ev.stream_ordering,
                ev.outlier,
                current
                    .as_ref()
                    .map(|m| (m.event_id.as_ref(), m.stream_ordering)),
            ) && services.invite_decision(&invitee, ev.pdu.sender()).await?
                == InviteDecision::Allow
            {
                recipients.push((invitee, Recipient::Invitee));
            }
        }
    }
    Ok(recipients)
}

/// The notification of `ev` for one recipient, for each of their HTTP pushers.
async fn pushes_for_recipient(
    services: &Services,
    room_id: &RoomId,
    ev: &StoredEvent,
    user_id: &UserId,
    recipient: Recipient,
    until: Instant,
) -> ServiceResult<Vec<Push>> {
    let pushers: Vec<Pusher> = services
        .store
        .pushers(user_id)
        .await?
        .into_iter()
        .filter(|p| p.kind == "http" && p.enabled)
        .collect();
    if pushers.is_empty() {
        return Ok(Vec::new());
    }
    // A locked account (Matrix v1.12) can do nothing with a notification: every request
    // of its sessions is refused. A push would only show what was said on a device it
    // cannot use, so it gets none until the lock is lifted. The same for a deactivated one.
    if services
        .store
        .get_user(user_id)
        .await?
        .is_some_and(|u| u.is_locked || u.is_deactivated)
    {
        return Ok(Vec::new());
    }
    // Nobody is woken for an event of someone they ignore (as Synapse does; tracker
    // issue 68). State events are not exempt here: they do not push anyway unless a rule
    // says so, and a member event of an ignored user is no reason to.
    if services
        .ignored_users(user_id)
        .await?
        .contains(ev.pdu.sender())
    {
        return Ok(Vec::new());
    }
    let (ruleset, ctx) = services.push_rule_context(room_id, user_id).await?;
    let Some(tweaks) = services.push_tweaks_for(&ruleset, &ctx, ev).await else {
        return Ok(Vec::new());
    };
    // A delayed worker can see members who joined after this event.
    // A profile edit also advances the membership position, so check
    // the earlier membership in that case. An invitee need not be joined.
    if matches!(recipient, Recipient::JoinedAt(at) if at > ev.stream_ordering)
        && services
            .membership_at_events(user_id, std::slice::from_ref(ev))
            .await?
            .first()
            .is_none_or(|membership| membership != "join")
    {
        return Ok(Vec::new());
    }
    let invited_to = matches!(recipient, Recipient::Invitee).then_some(room_id);
    let unread = (services.badge_count(user_id, invited_to).await).unwrap_or(0);
    let notification = Arc::new(QueuedNotification {
        event_id: ev.event_id().to_owned(),
        at: ev.stream_ordering,
        recipient: match recipient {
            Recipient::Invitee => PushRecipient::Invitee {
                stream_ordering: ev.stream_ordering,
                outlier: ev.outlier,
            },
            Recipient::JoinedAt(_) => PushRecipient::Joined,
        },
        body: build_notification(services, room_id, ev, user_id, tweaks, unread).await?,
        made: Instant::now(),
        until,
    });
    let pushes = pushers.into_iter().map(|p| (p, Arc::clone(&notification)));
    Ok(pushes.collect())
}

/// A second invitation after a decline has its own event ID. A federated
/// `/invite` can arrive as an outlier before it enters current state in a
/// room we already participate in. Only a newer membership supersedes it.
fn invite_is_pending(
    invite_id: &EventId,
    at: i64,
    outlier: bool,
    current: Option<(&EventId, i64)>,
) -> bool {
    match current {
        Some((id, _)) if id == invite_id => true,
        Some((_, position)) => outlier && position < at,
        None => outlier,
    }
}

/// The user a membership event invites, if it is an invitation.
fn invitee_of(pdu: &asaroton_core::Pdu) -> Option<OwnedUserId> {
    if pdu.event_type() != &ruma::events::TimelineEventType::RoomMember {
        return None;
    }
    let content: Value = serde_json::from_str(pdu.content().get()).ok()?;
    if content.get("membership").and_then(Value::as_str) != Some("invite") {
        return None;
    }
    OwnedUserId::try_from(pdu.state_key()?).ok()
}

async fn build_notification(
    services: &Services,
    room_id: &RoomId,
    ev: &StoredEvent,
    user: &ruma::UserId,
    tweaks: serde_json::Map<String, Value>,
    unread: u64,
) -> ServiceResult<Value> {
    let content: Value = serde_json::from_str(ev.pdu.content().get()).unwrap_or_default();
    let (sender_name, _) = services.member_profile(room_id, ev.pdu.sender()).await?;
    let room_name = services
        .state_content(room_id, &StateEventType::RoomName, "")
        .await?
        .and_then(|c| c.get("name").and_then(Value::as_str).map(str::to_owned));
    let room_alias = services
        .state_content(room_id, &StateEventType::RoomCanonicalAlias, "")
        .await?
        .and_then(|c| c.get("alias").and_then(Value::as_str).map(str::to_owned));
    // High priority for what is to alert the user: a highlight, or a sound (a direct message,
    // a mention, a call invitation's ring). Gateways may hold low-priority pushes back to
    // save power, which would make a phone ring late.
    let alert = tweaks.get("highlight") == Some(&Value::Bool(true)) || tweaks.contains_key("sound");
    let mut n = json!({
        "room_id": room_id,
        "type": ev.pdu.event_type(),
        "sender": ev.pdu.sender(),
        "prio": if alert { "high" } else { "low" },
        "content": content,
        "counts": { "unread": unread },
        "user_is_target": ev.pdu.state_key() == Some(user.as_str()),
    });
    if let Some(name) = sender_name {
        n["sender_display_name"] = json!(name);
    }
    if let Some(name) = room_name {
        n["room_name"] = json!(name);
    }
    if let Some(alias) = room_alias {
        n["room_alias"] = json!(alias);
    }
    if let Some(key) = ev.pdu.state_key() {
        n["state_key"] = json!(key);
    }
    n["tweaks"] = Value::Object(tweaks);
    Ok(n)
}

/// POST a notification to one pusher's gateway, once: about an event, or with the number for the
/// icon alone. The gateway's reply applies to that registration.
async fn deliver(
    pushing: &Pushing,
    pusher: &Pusher,
    body: &Value,
    event: Option<&QueuedNotification>,
) -> Delivery {
    let (services, outbound) = (&pushing.services, &pushing.outbound);
    let Some(url) = pusher.data.get("url").and_then(Value::as_str) else {
        return Delivery::Dropped;
    };
    // The gateway URL is the user's choice: it may only lead to a public address (or one
    // the operator exempted).
    let target = match outbound.parse(url) {
        Ok(target) => target,
        Err(error) => {
            // The parser reports the reason without the potentially sensitive gateway URL.
            tracing::warn!(user = %pusher.user_id, app = %pusher.app_id, %error, "not pushing to this gateway");
            return Delivery::Dropped;
        }
    };
    let format = pusher.data.get("format").and_then(Value::as_str);
    let mut n = body.clone();
    if let Some(event) = event {
        n["event_id"] = json!(event.event_id);
    }
    // The tweaks go to the device whatever the format: an `event_id_only` push rings too.
    let tweaks = n
        .as_object_mut()
        .and_then(|o| o.remove("tweaks"))
        .unwrap_or_else(|| json!({}));
    if format == Some("event_id_only")
        && event.is_some()
        && let Some(o) = n.as_object_mut()
    {
        o.retain(|k, _| matches!(k.as_str(), "event_id" | "room_id" | "counts"));
    }
    let mut data = pusher.data.clone();
    if let Some(o) = data.as_object_mut() {
        // The gateway receives the chosen format and any client-specific data.
        o.remove("url");
    }
    n["devices"] = json!([{
        "app_id": pusher.app_id,
        "pushkey": pusher.pushkey,
        "pushkey_ts": 0,
        "data": data,
        "tweaks": tweaks,
    }]);
    let body = json!({ "notification": n });
    let Ok(_place) = pushing.place(&pusher.user_id).await else {
        return Delivery::Away(None);
    };
    if let Some(event) = event {
        match event.is_wanted(services, pusher).await {
            Ok(true) => {}
            Ok(false) => return Delivery::Dropped,
            Err(error) => {
                tracing::warn!(user = %pusher.user_id, app = %pusher.app_id, %error, "could not verify push before delivery");
                return not_read(&error);
            }
        }
    }
    let request = outbound.request(reqwest::Method::POST, target).json(&body);
    let resp = match outbound::send(request).await {
        Ok(resp) => resp,
        Err(error) => {
            // Its name leads where the address in a URL may not lead either.
            if let Some(why) = outbound::not_permitted(&error) {
                tracing::warn!(user = %pusher.user_id, app = %pusher.app_id, error = %why, "not pushing to this gateway");
                return Delivery::Dropped;
            }
            tracing::debug!(user = %pusher.user_id, app = %pusher.app_id, "push gateway unreachable");
            return Delivery::Away(None);
        }
    };
    let status = resp.status();
    if !status.is_success() {
        tracing::debug!(user = %pusher.user_id, app = %pusher.app_id, %status, "push gateway error");
        if status.is_server_error() || status == http::StatusCode::TOO_MANY_REQUESTS {
            return Delivery::Away(crate::client::retry_after(resp.headers()));
        }
        return Delivery::Refused;
    }
    let rejected: Vec<String> = bounded_answer(resp)
        .await
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v.get("rejected").cloned())
        .and_then(|r| serde_json::from_value(r).ok())
        .unwrap_or_default();
    if rejected.contains(&pusher.pushkey) {
        // A client can move the same pushkey to another gateway during this POST.
        match services.store.delete_pusher_if_unchanged(pusher).await {
            Ok(true) => {
                services
                    .pushers_generation
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(user = %pusher.user_id, app = %pusher.app_id, "removed rejected pusher");
            }
            Ok(false) => {
                tracing::debug!(user = %pusher.user_id, app = %pusher.app_id, "ignored stale push gateway rejection");
            }
            Err(error) => {
                tracing::warn!(user = %pusher.user_id, app = %pusher.app_id, %error, "could not remove rejected pusher");
            }
        }
    }
    Delivery::Taken
}

/// What an error of this server's own means for a notification: it waits for a database that is
/// away, and is let go of after some attempts when it is something else.
fn not_read(error: &asaroton_service::Error) -> Delivery {
    match error {
        asaroton_service::Error::Store(e) if e.is_transient() => Delivery::Away(None),
        _ => Delivery::Refused,
    }
}

/// The most of a push gateway's answer that is read: it is a short list of rejected pushkeys.
const MAX_GATEWAY_ANSWER_BYTES: usize = 64 * 1024;

/// A push gateway's answer, if it is no longer than [`MAX_GATEWAY_ANSWER_BYTES`]; a longer
/// one is not read further (tracker #154: it was read whole, whatever its size).
async fn bounded_answer(mut resp: reqwest::Response) -> Option<Vec<u8>> {
    if resp
        .content_length()
        .is_some_and(|n| n > MAX_GATEWAY_ANSWER_BYTES as u64)
    {
        return None;
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.ok()? {
        if body.len() + chunk.len() > MAX_GATEWAY_ANSWER_BYTES {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_federated_invite_can_precede_its_membership_update() {
        let invite = ruma::event_id!("$invite");
        let other = ruma::event_id!("$other");
        for outlier in [false, true] {
            let pending = |current| invite_is_pending(invite, 10, outlier, current);
            assert!(pending(Some((invite, 10))));
            assert!(pending(Some((invite, 12))));
            assert!(!pending(Some((other, 10))));
            assert!(!pending(Some((other, 11))));
            assert_eq!(pending(Some((other, 9))), outlier);
            assert_eq!(pending(None), outlier);
        }
    }

    #[test]
    fn an_event_of_a_catch_up_is_pushed_once() {
        let claims = Claims::default();
        // The live worker comes first to the newest event of a range...
        assert!(claims.take(160));
        // ...so the catch-up passes over it, and takes the others.
        assert!(!claims.take(160));
        assert!(claims.take(150));
        assert!(!claims.take(150));
        // When the catch-up is over, a late notification of its range is passed over,
        // whether claimed or not.
        claims.done(160);
        assert!(!claims.take(150));
        assert!(!claims.take(155));
        // The next range is free.
        assert!(claims.take(161));
    }

    #[test]
    fn a_queue_per_key_drained_in_order_by_one_task() {
        let q: PerKeyQueues<&str, u32> = PerKeyQueues::new(2);
        let push = |key, job| q.push(key, job, |_| false);
        // the first job of a key starts a task; more jobs join its queue
        assert_eq!(push(&"a", 1), (true, None));
        assert_eq!(push(&"a", 2), (false, None));
        assert_eq!(
            push(&"b", 10),
            (true, None),
            "another key has a task of its own"
        );
        // the task takes the jobs in order; while it works on the last one, the key stays
        // known and a new job joins the queue rather than starting a second task
        assert_eq!(q.next(&"a"), Some(1));
        assert_eq!(q.next(&"a"), Some(2));
        assert_eq!(push(&"a", 3), (false, None));
        assert_eq!(q.next(&"a"), Some(3));
        // empty: the task ends and the key is forgotten, the next job starts a new task
        assert_eq!(q.next(&"a"), None);
        assert_eq!(push(&"a", 4), (true, None));
        // past the cap the oldest waiting job goes, not the one being worked on
        assert_eq!(q.next(&"b"), Some(10));
        assert_eq!(push(&"b", 11), (false, None));
        assert_eq!(push(&"b", 12), (false, None));
        assert_eq!(push(&"b", 13), (false, Some(11)));
        assert_eq!(q.next(&"b"), Some(12));
        // a job can take the place of one that waits, but comes last
        assert_eq!(push(&"b", 14), (false, None));
        assert_eq!(q.push(&"b", 15, |job| *job == 13), (false, None));
        assert_eq!(q.next(&"b"), Some(14));
        assert_eq!(q.next(&"b"), Some(15));
        assert_eq!(q.next(&"b"), None);
    }

    /// Attempts at a gateway that answers with these, one after the other: when each was made,
    /// and what came of it.
    async fn attempts(
        pauses: &mut Pauses,
        until: u64,
        stop: Option<u64>,
        answers: &[Delivery],
    ) -> (Vec<u64>, bool) {
        let began = Instant::now();
        let made = std::cell::RefCell::new(Vec::new());
        let stop = async {
            match stop {
                Some(at) => tokio::time::sleep_until(began + Duration::from_secs(at)).await,
                None => std::future::pending().await,
            }
        };
        let attempt = || async {
            let mut made = made.borrow_mut();
            made.push(began.elapsed().as_secs());
            answers[(made.len() - 1).min(answers.len() - 1)]
        };
        let until = began + Duration::from_secs(until);
        let done = pauses.deliver(until, stop, attempt).await;
        (made.into_inner(), done)
    }

    #[tokio::test(start_paused = true)]
    async fn a_notification_waits_for_a_gateway_that_is_away() {
        use Delivery::{Away, Dropped, Refused, Taken};
        let pauses = &mut Pauses::default();
        let away = Away(None);
        let (made, done) = attempts(pauses, 600, None, &[away, away, away, away, Taken]).await;
        assert_eq!((made, done), (vec![0, 1, 3, 7, 15], true));
        // It took one, so that the next begins with short pauses. This one gets too old, and the
        // one after it goes on with the pauses as they are.
        let (made, done) = attempts(pauses, 200, None, &[away]).await;
        assert_eq!((made, done), (vec![0, 1, 3, 7, 15, 31, 63, 123, 183], true));
        let (made, done) = attempts(pauses, 200, None, &[away, Taken]).await;
        assert_eq!((made, done), (vec![0, 60], true));
        assert_eq!(attempts(pauses, 0, None, &[Taken]).await, (vec![], true));

        // The gateway says when.
        let asks = |seconds| Away(Some(Duration::from_secs(seconds)));
        let (made, _) = attempts(pauses, 600, None, &[asks(30), asks(0), Taken]).await;
        assert_eq!(made, [0, 30, 32]);
        assert_eq!(pauses.next(Some(Duration::from_hours(5))), MAX_AGE);
        pauses.0 = 0;

        // One that is not wanted is not sent for long, and has no part in the pauses.
        let (made, done) = attempts(pauses, 600, None, &[Refused]).await;
        assert_eq!((made, done), (vec![0, 1, 3], true));
        let (made, done) = attempts(pauses, 600, None, &[away, Dropped]).await;
        assert_eq!((made, done), (vec![0, 1], true));

        // A stop does not wait for a gateway that is away, and lets the others finish.
        pauses.0 = 0;
        let (made, done) = attempts(pauses, 600, Some(5), &[away]).await;
        assert_eq!((made, done), (vec![0, 1, 3], false));
        let (made, done) = attempts(pauses, 600, Some(0), &[Taken]).await;
        assert_eq!((made, done), (vec![0], true));
    }
}
