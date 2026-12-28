//! Push gateway delivery: events that notify a user are sent to the user's HTTP pushers.
//!
//! One worker follows the room events as they are written and works out who is to be notified
//! of what, several events at a time. When it falls behind and notifications are lost, a
//! catch-up reads the events it missed from the database, in a task of its own, so that the
//! events after them are not held up (tracker #100). Neither waits for gateways: each pusher
//! has a queue of its own, drained by a task that runs while the queue has something in it,
//! so a slow or dead gateway (three attempts over seven seconds) delays only that pusher's
//! notifications. A pusher gets its notifications in the order of the events, except that
//! those of a catch-up can come after newer ones.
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
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_service::{
    Notification, Result as ServiceResult, Services,
    invite_filter::InviteDecision,
    places::Places,
    push_progress::{PusherKey, Resume, too_old},
};
use asaroton_store::{PushRecipient, Pusher, StoredEvent};
use futures::StreamExt;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId, events::StateEventType,
};
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, broadcast, mpsc};

use crate::outbound::Outbound;

pub fn start(services: Arc<Services>, outbound: Outbound) {
    tokio::spawn(async move { worker(services, outbound).await });
}

/// How many notifications wait for one pusher at most. When a gateway falls this far behind
/// (it is down: each notification then takes seven seconds of attempts), the oldest go: a
/// notification is only worth something while it is new.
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

    /// Queues a job; true when no task is draining this key's queue, so the caller starts
    /// one. Past the cap the oldest waiting job is dropped (the second value).
    fn push(&self, key: &K, job: J) -> (bool, Option<J>) {
        let mut queues = self.queues.lock();
        match queues.get_mut(key) {
            Some(queue) => {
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

/// How many times a notification is tried: one that is about an event, and one with the number
/// alone, which the next one makes up for.
const ATTEMPTS: u32 = 3;
const ATTEMPTS_FOR_A_NUMBER: u32 = 2;

/// What became of a notification.
#[derive(PartialEq, Eq)]
enum Delivery {
    /// The gateway took it.
    Taken,
    /// It is not wanted any more, or the gateway fails.
    Dropped,
    /// The server stops and the gateway does not take it: the next process tries again.
    Left,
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
    async fn refresh(&mut self, services: &Services) {
        let current = services
            .pushers_generation
            .load(std::sync::atomic::Ordering::Relaxed);
        if current != self.generation
            || self
                .refreshed
                .is_none_or(|t| t.elapsed() > Duration::from_secs(10))
        {
            self.generation = current;
            match services.store.users_with_pushers().await {
                Ok(users) => self.users = Arc::new(users.into_iter().collect()),
                Err(e) => tracing::warn!(error = %e, "could not list users with pushers"),
            }
            self.refreshed = Some(Instant::now());
        }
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
        let (start, dropped) = self.queues.push(&key, job);
        if let Some(PushJob::Event(_, dropped)) = dropped {
            self.services.push_progress.delivered(&key, dropped.at);
            tracing::warn!(user = %key.0, app = %key.1, "push gateway too far behind: its oldest notification was dropped");
        }
        if start {
            let this = self.clone();
            tokio::spawn(async move {
                let progress = &this.services.push_progress;
                while let Some(job) = this.queues.next(&key) {
                    let PushJob::Event(pusher, notification) = job else {
                        if let Err(e) = this.tell_lower_number(&key).await {
                            tracing::warn!(user = %key.0, app = %key.1, error = %e, "could not look at the number on the icon");
                        }
                        continue;
                    };
                    let (body, event) = (&notification.body, Some(&*notification));
                    match deliver(&this, &pusher, body, event).await {
                        Delivery::Taken => this.was_told(&key, body),
                        Delivery::Dropped => {}
                        Delivery::Left => {
                            progress.give_up(&key);
                            return;
                        }
                    }
                    progress.delivered(&key, notification.at);
                }
            });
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
    async fn tell_lower_number(&self, key: &PusherKey) -> ServiceResult<()> {
        let services = &self.services;
        let last = (self.told.lock().get(&key.0)).and_then(|of| *of.get(key)?);
        let Some(last) = last.filter(|n| *n > 0 && !services.closing.has_begun()) else {
            return Ok(());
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
            return Ok(());
        };
        let user = services.store.get_user(&key.0).await?;
        if !pusher.enabled || user.is_none_or(|u| u.is_locked || u.is_deactivated) {
            return Ok(());
        }
        let unread = services.badge_count(&key.0, None).await?;
        if unread < last {
            // Also when it is zero, which the specification would leave out: without it there is
            // nothing in the notification that a gateway could act on.
            let body = json!({ "counts": { "unread": unread }, "prio": "low" });
            if deliver(self, pusher, &body, None).await == Delivery::Taken {
                self.was_told(key, &body);
            }
        }
        Ok(())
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
    ) -> ServiceResult<Vec<Push>> {
        if self.left.is_none() {
            return Ok(pushes);
        }
        let waiting = self.waiting(ev.stream_ordering);
        let mut out = Vec::new();
        for push in pushes {
            let wanted = self.is_open(ev.stream_ordering)
                || waiting.is_some_and(|keys| keys.contains(&key_of(&push.0)));
            if wanted && !services.has_read(&push.0.user_id, ev).await? {
                out.push(push);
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
                    if *push {
                        self.with_pushers.refresh(&self.services).await;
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
                    let upto = match self.services.store.stream_positions().await {
                        Ok(p) => p.events,
                        Err(e) => {
                            tracing::warn!(error = %e, lost, "the push worker fell behind and cannot catch up: notifications of these events are not pushed");
                            continue;
                        }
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
    let numbers = pushing.clone();
    tokio::spawn(async move {
        loop {
            let users = numbers.services.badges.settled().await;
            numbers.look_at_numbers(users);
        }
    });
    let rx = services.notifier.subscribe();
    let floor = services
        .store
        .stream_positions()
        .await
        .map_or(0, |p| p.events);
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
    futures::stream::unfold(live, |mut live| async move {
        let next = live.next().await?;
        Some((next, live))
    })
    .map(|(room_id, at, users)| {
        let services = Arc::clone(&services);
        async move {
            let pushes = handle_event(&services, &room_id, at, &users)
                .await
                .unwrap_or_else(|e| {
                    tracing::warn!(%room_id, error = %e, "push delivery failed");
                    Vec::new()
                });
            (at, pushes)
        }
    })
    .buffered(PARALLEL)
    .for_each(|(at, pushes)| {
        for push in pushes {
            pushing.enqueue(push);
        }
        services.push_progress.done(at);
        std::future::ready(())
    })
    .await;
}

/// Works through the catch-ups the live worker hands over, one after the other.
async fn catch_up_worker(pushing: Pushing, mut jobs: mpsc::UnboundedReceiver<CatchUp>) {
    let mut with_pushers = WithPushers {
        users: Arc::default(),
        generation: 0,
        refreshed: None,
    };
    while let Some(job) = jobs.recv().await {
        with_pushers.refresh(&pushing.services).await;
        catch_up(&pushing, &job, &with_pushers.users).await;
        pushing.claims.done(job.upto);
        pushing.services.push_progress.catch_up_ends(job.upto);
    }
}

/// Pushes for the events of a catch-up, read from the database (after the notifications of
/// some of them were lost).
async fn catch_up(pushing: &Pushing, job: &CatchUp, with_pushers: &Arc<HashSet<OwnedUserId>>) {
    if with_pushers.is_empty() {
        return;
    }
    let services = &pushing.services;
    let mut from = job.from;
    while from < job.upto {
        let batch = match services
            .store
            .events_for_push(from, job.upto, CATCH_UP_BATCH)
            .await
        {
            Ok(batch) => batch,
            Err(e) => {
                tracing::warn!(error = %e, from, upto = job.upto, "the push worker could not read events to catch up with");
                return;
            }
        };
        let Some(last) = batch.last().map(|e| e.stream_ordering) else {
            return;
        };
        let now = asaroton_store::now_ts();
        let todo = batch.into_iter().filter(|ev| {
            let at = ev.stream_ordering;
            (job.is_open(at) || job.waiting(at).is_some())
                && (!ev.outlier || invitee_of(&ev.pdu).is_some())
                && !(job.left.is_some() && too_old(ev, now))
                && pushing.claims.take(at)
        });
        futures::stream::iter(todo)
            .map(|ev| async move {
                let (at, room_id) = (ev.stream_ordering, ev.pdu.room_id().to_owned());
                let pushes = async {
                    let pushes = pushes_for_event(services, &room_id, &ev, with_pushers).await?;
                    job.still_wanted(services, &ev, pushes).await
                };
                let pushes = pushes.await.unwrap_or_else(|e| {
                    tracing::warn!(%room_id, error = %e, "push delivery failed");
                    Vec::new()
                });
                (at, pushes)
            })
            .buffered(PARALLEL)
            .for_each(|(at, pushes)| {
                for push in pushes {
                    pushing.enqueue(push);
                }
                services.push_progress.done(at);
                std::future::ready(())
            })
            .await;
        from = last;
    }
}

/// The notifications for the event at a stream position, for its pushers.
async fn handle_event(
    services: &Services,
    room_id: &RoomId,
    stream_ordering: i64,
    with_pushers: &HashSet<OwnedUserId>,
) -> ServiceResult<Vec<Push>> {
    let found = services
        .store
        .events_after(stream_ordering - 1, 1)
        .await?
        .into_iter()
        .find(|e| e.stream_ordering == stream_ordering);
    let ev = match found {
        Some(ev) => ev,
        // An invitation from another server is stored as an outlier, which `events_after`
        // leaves out: it is the one outlier the push worker is told about.
        None => match services
            .store
            .event_at_stream_ordering(stream_ordering)
            .await?
        {
            Some(ev) if ev.outlier && invitee_of(&ev.pdu).is_some() => ev,
            _ => return Ok(Vec::new()),
        },
    };
    pushes_for_event(services, room_id, &ev, with_pushers).await
}

/// Who of the room's members (and the user an invitation is for) is to be notified of `ev`:
/// the notification for each of their HTTP pushers.
async fn pushes_for_event(
    services: &Services,
    room_id: &RoomId,
    ev: &StoredEvent,
    with_pushers: &HashSet<OwnedUserId>,
) -> ServiceResult<Vec<Push>> {
    enum Recipient {
        JoinedAt(i64),
        Invitee,
    }

    // Who writes has read what came before.
    services.unread_may_be_lower(ev.pdu.sender());
    // A redaction can land before either worker reads the original event.
    // A rule matching only its type would still wake the device for it.
    if ev.redacted {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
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
    if ev.pdu.event_type() == &ruma::events::TimelineEventType::RoomRedaction {
        for (user_id, _) in &recipients {
            if with_pushers.contains(user_id) {
                services.unread_may_be_lower(user_id);
            }
        }
    }
    for (user_id, recipient) in recipients {
        if !services.is_local(&user_id)
            || user_id == ev.pdu.sender()
            || !with_pushers.contains(&user_id)
        {
            continue;
        }
        let pushers: Vec<Pusher> = services
            .store
            .pushers(&user_id)
            .await?
            .into_iter()
            .filter(|p| p.kind == "http" && p.enabled)
            .collect();
        if pushers.is_empty() {
            continue;
        }
        // A locked account (Matrix v1.12) can do nothing with a notification: every request
        // of its sessions is refused. A push would only show what was said on a device it
        // cannot use, so it gets none until the lock is lifted. The same for a deactivated one.
        if services
            .store
            .get_user(&user_id)
            .await?
            .is_some_and(|u| u.is_locked || u.is_deactivated)
        {
            continue;
        }
        // Nobody is woken for an event of someone they ignore (as Synapse does; tracker
        // issue 68). State events are not exempt here: they do not push anyway unless a rule
        // says so, and a member event of an ignored user is no reason to.
        if services
            .ignored_users(&user_id)
            .await?
            .contains(ev.pdu.sender())
        {
            continue;
        }
        let (ruleset, ctx) = services.push_rule_context(room_id, &user_id).await?;
        let Some(tweaks) = services.push_tweaks_for(&ruleset, &ctx, ev).await else {
            continue;
        };
        // A delayed worker can see members who joined after this event.
        // A profile edit also advances the membership position, so check
        // the earlier membership in that case. An invitee need not be joined.
        if matches!(recipient, Recipient::JoinedAt(at) if at > ev.stream_ordering)
            && services
                .membership_at_events(&user_id, std::slice::from_ref(ev))
                .await?
                .first()
                .is_none_or(|membership| membership != "join")
        {
            continue;
        }
        let invited_to = matches!(recipient, Recipient::Invitee).then_some(room_id);
        let unread = (services.badge_count(&user_id, invited_to).await).unwrap_or(0);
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
            body: build_notification(services, room_id, ev, &user_id, tweaks, unread).await?,
        });
        out.extend(pushers.into_iter().map(|p| (p, Arc::clone(&notification))));
    }
    Ok(out)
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

/// POST a notification to one pusher's gateway: about an event, or with the number for the icon
/// alone. The gateway's reply applies to that registration.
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
    let mut delay = Duration::from_secs(1);
    let attempts = event.map_or(ATTEMPTS_FOR_A_NUMBER, |_| ATTEMPTS);
    for attempt in 1..=attempts {
        let Ok(place) = pushing.place(&pusher.user_id).await else {
            return Delivery::Left;
        };
        // The recipient may have ignored the sender, or the account lock,
        // membership, event or registration may have changed since selection.
        let is_current = match event {
            Some(event) => {
                (services.store)
                    .push_is_current(pusher, &event.event_id, event.recipient)
                    .await
            }
            None => Ok(true),
        };
        let response = match is_current {
            Ok(false) => return Delivery::Dropped,
            Ok(true) => Some(
                outbound
                    .request(reqwest::Method::POST, target.clone())
                    .json(&body)
                    .send()
                    .await,
            ),
            Err(_) => None,
        };
        match response {
            Some(Ok(resp)) if resp.status().is_success() => {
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
                return Delivery::Taken;
            }
            Some(Ok(resp)) => {
                tracing::debug!(user = %pusher.user_id, app = %pusher.app_id, status = %resp.status(), attempt, "push gateway error");
            }
            Some(Err(_)) => {
                tracing::debug!(user = %pusher.user_id, app = %pusher.app_id, attempt, "push gateway unreachable");
            }
            None => {
                tracing::warn!(user = %pusher.user_id, app = %pusher.app_id, attempt, "could not verify push before delivery");
            }
        }
        drop(place);
        tokio::select! {
            () = tokio::time::sleep(delay) => delay *= 2,
            () = services.closing.begun() => {
                return if attempt < attempts { Delivery::Left } else { Delivery::Dropped };
            }
        }
    }
    Delivery::Dropped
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
    use super::{Claims, PerKeyQueues, invite_is_pending};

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
        // the first job of a key starts a task; more jobs join its queue
        assert_eq!(q.push(&"a", 1), (true, None));
        assert_eq!(q.push(&"a", 2), (false, None));
        assert_eq!(
            q.push(&"b", 10),
            (true, None),
            "another key has a task of its own"
        );
        // the task takes the jobs in order; while it works on the last one, the key stays
        // known and a new job joins the queue rather than starting a second task
        assert_eq!(q.next(&"a"), Some(1));
        assert_eq!(q.next(&"a"), Some(2));
        assert_eq!(q.push(&"a", 3), (false, None));
        assert_eq!(q.next(&"a"), Some(3));
        // empty: the task ends and the key is forgotten, the next job starts a new task
        assert_eq!(q.next(&"a"), None);
        assert_eq!(q.push(&"a", 4), (true, None));
        // past the cap the oldest waiting job goes, not the one being worked on
        assert_eq!(q.next(&"b"), Some(10));
        assert_eq!(q.push(&"b", 11), (false, None));
        assert_eq!(q.push(&"b", 12), (false, None));
        assert_eq!(q.push(&"b", 13), (false, Some(11)));
        assert_eq!(q.next(&"b"), Some(12));
        assert_eq!(q.next(&"b"), Some(13));
        assert_eq!(q.next(&"b"), None);
    }
}
