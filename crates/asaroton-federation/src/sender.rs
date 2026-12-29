//! The outbound transaction sender: one worker per destination, fed by the persistent outbox.
//!
//! Items are queued in the database (`federation_outbox`), so nothing is lost on restart. A
//! worker drains its destination's queue into transactions of at most 50 PDUs and 100 EDUs,
//! each kind in the order it was queued.
//!
//! A transaction keeps its ID and its contents until the destination gives a definite answer.
//! A destination that is still working on the first attempt, or that answered while we had
//! stopped listening, then recognises the retry instead of seeing a second transaction. Only
//! an answer of the destination itself that cannot change discards something: the whole batch
//! when it refuses us, and the item at fault when something in the batch is malformed or too
//! large. Rate limits, timeouts and server errors keep the batch and back off, as does a
//! refusal that is no Matrix error: that one comes from something in front of the destination.
//!
//! PDUs and to-device messages go out as soon as they are queued. Transactions that carry
//! nothing else (presence, typing, receipts, device lists) are paced: they wait a moment so
//! that a burst shares one transaction, each destination gets a limited number of them, and
//! all destinations together stay under a ceiling. That keeps a feedback loop in any EDU
//! source from flooding the federation, which has happened.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use asaroton_core::canonical;
use asaroton_service::keep_going::keep_going;
use asaroton_store::{DestinationState, KEPT_PDU, OutboxItem, OutboxKind, Ts, now_ts};
use dashmap::DashMap;
use parking_lot::Mutex;
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedTransactionId,
    ServerName,
    api::federation::transactions::{edu::Edu, send_transaction_message},
    serde::Raw,
};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, Semaphore};

use crate::{Federation, client::TransactionReply};

const MAX_PDUS: usize = 50;
const MAX_EDUS: usize = 100;
const MAX_ITEMS: usize = MAX_PDUS + MAX_EDUS;
const MIN_RETRY: Duration = Duration::from_secs(2);
const MAX_RETRY: Duration = Duration::from_hours(1);
/// For how long nothing gets through to a server that is gone for long.
const LONG_GONE: Duration = Duration::from_hours(24);
/// A local storage failure does not change the destination's retry interval.
pub(crate) const STORE_RETRY: Duration = Duration::from_secs(5);
/// Contact from a destination brings its next try forward at most once in this time, so a
/// server that can reach us while we cannot reach it is not tried much more often than the
/// backoff says.
const CONTACT_RESET_SPACING: Duration = Duration::from_mins(10);
/// A batch that could not be delivered is retried unchanged for this long. After that the
/// destination can no longer be busy with it, and the queue may hold fresher state.
const PENDING_MAX_AGE: Duration = Duration::from_hours(1);

/// EDU-only work waits this long after it is first seen, so a burst shares a transaction.
const COALESCE: Duration = Duration::from_millis(200);
/// Minimum time between a transaction and a following EDU-only one to the same destination.
const EDU_SPACING: Duration = Duration::from_secs(1);
/// EDU-only transactions per destination: this many at once, then one per interval.
const DESTINATION_BURST: u32 = 30;
const DESTINATION_INTERVAL: Duration = Duration::from_secs(5);
/// Default ceiling on EDU-only transactions per minute over all destinations. A server with
/// a few active users peaks around 200 a minute.
pub const DEFAULT_EDU_TRANSACTIONS_PER_MINUTE: u32 = 600;

/// How many workers are at the database at a time: of servers that answered the last time, and as
/// many of all others. One event can go to thousands of servers that do not answer; what a
/// request asks of the database, and what goes to a server that does answer, is not to wait for
/// all of those. A server is one of the others from its first failure until it answers again,
/// and after a restart until its state has been read.
const STORE_PLACES: usize = 4;

/// Wake-up signals for one destination's worker.
#[derive(Debug, Default)]
struct Wake {
    /// Something was queued.
    any: Notify,
    /// Something that must not wait was queued: a PDU or a to-device message.
    urgent: Notify,
    /// A destination in its backoff may be tried sooner: it contacted us, or an administrator
    /// cleared its retry timer. What is queued for it meanwhile does not wake the worker.
    retry: Notify,
    /// The worker waits out a backoff that contact from the destination may end.
    backing_off: AtomicBool,
}

/// The sender's shared state: the workers and the limits that span destinations.
#[derive(Debug)]
pub struct SenderHandle {
    workers: DashMap<OwnedServerName, Arc<Wake>>,
    /// When each server last made an authenticated request to us.
    contacts: DashMap<OwnedServerName, Ts>,
    /// Budget for EDU-only transactions over all destinations.
    budget: Mutex<Rate>,
    /// Transactions of any kind in the current minute, for the alarm.
    minute: Mutex<(Instant, u32)>,
    per_minute: u32,
    /// Places at the database for the workers: of servers that answer, and of the others.
    places: [Semaphore; 2],
}

impl SenderHandle {
    /// `per_minute` is the ceiling on EDU-only transactions over all destinations; zero
    /// selects the default.
    pub fn new(per_minute: u32) -> Self {
        let per_minute = if per_minute == 0 {
            DEFAULT_EDU_TRANSACTIONS_PER_MINUTE
        } else {
            per_minute
        };
        let now = Instant::now();
        Self {
            workers: DashMap::new(),
            contacts: DashMap::new(),
            budget: Mutex::new(Rate::new(
                (per_minute / 2).max(1),
                Duration::from_mins(1) / per_minute,
                now,
            )),
            minute: Mutex::new((now, 0)),
            per_minute,
            places: [Semaphore::new(STORE_PLACES), Semaphore::new(STORE_PLACES)],
        }
    }

    /// Does something at the database once there is a place for it.
    async fn in_turn<T>(&self, answers: bool, step: impl Future<Output = T>) -> T {
        let _place = self.places[usize::from(!answers)].acquire().await;
        step.await
    }

    pub(super) fn notify(&self, fed: &Arc<Federation>, destination: &ServerName, urgent: bool) {
        // Also covers pending work from an earlier configuration and admin retries.
        if !fed.services.config.allows_federation_with(destination) {
            return;
        }
        let wake = self
            .workers
            .entry(destination.to_owned())
            .or_insert_with(|| {
                let wake = Arc::new(Wake::default());
                keep_going(
                    format!("sending to {destination}"),
                    (Arc::clone(fed), destination.to_owned(), Arc::clone(&wake)),
                    |(fed, destination, wake)| worker(fed, destination, wake),
                );
                wake
            })
            .clone();
        wake.any.notify_one();
        if urgent {
            wake.urgent.notify_one();
        }
    }

    /// Note an authenticated request from `origin`. The server is evidently up again, so a
    /// worker waiting out a backoff for it may try at once instead of after the backoff.
    pub fn heard_from(&self, origin: &ServerName) {
        let now = now_ts();
        if let Some(mut last) = self.contacts.get_mut(origin) {
            *last = now;
        } else {
            self.contacts.insert(origin.to_owned(), now);
        }
        // The worker raises its flag before it reads the contact time; this writes the
        // contact time before it reads the flag. One of the two sees the other.
        if let Some(wake) = self.workers.get(origin)
            && wake.backing_off.load(Ordering::SeqCst)
        {
            wake.retry.notify_one();
        }
    }

    fn last_contact(&self, server: &ServerName) -> Option<Ts> {
        self.contacts.get(server).map(|t| *t)
    }

    /// Take one EDU-only transaction from the shared budget, or learn how long to wait.
    fn take_budget(&self, now: Instant) -> Result<(), Duration> {
        let mut budget = self.budget.lock();
        let wait = budget.wait(now);
        if wait.is_zero() {
            budget.take(now);
            Ok(())
        } else {
            Err(wait)
        }
    }

    /// Count a transaction, and raise the alarm once in a minute that sees too many. The
    /// ceiling holds back EDU-only transactions, so this can only be passed with the help of
    /// PDUs or to-device messages; either way somebody should look.
    fn count(&self, now: Instant) {
        let mut minute = self.minute.lock();
        if now.saturating_duration_since(minute.0) >= Duration::from_mins(1) {
            *minute = (now, 0);
        }
        minute.1 += 1;
        if minute.1 == self.per_minute {
            tracing::error!(
                transactions = minute.1,
                "outbound federation is unusually busy: this many transactions were sent within \
                 a minute; check for a loop in presence, typing, receipts or device lists"
            );
        }
    }
}

/// Start workers for every destination that already has queued items.
pub fn start(fed: Arc<Federation>) {
    tokio::spawn(async move {
        // A quiet destination may never get another enqueue to wake its worker.
        let destinations = loop {
            match fed.services.store.outbox_destinations().await {
                Ok(destinations) => break destinations,
                Err(error) => {
                    tracing::error!(%error, "could not read federation outbox");
                    tokio::time::sleep(STORE_RETRY).await;
                }
            }
        };
        for destination in destinations {
            fed.sender.notify(&fed, &destination, false);
        }
    });
}

impl Federation {
    /// Whether a server is known to be gone for long (see [`long_gone`]).
    pub(crate) async fn is_gone_for_long(
        &self,
        server: &ServerName,
    ) -> asaroton_store::Result<bool> {
        let state = self.services.store.destination_state(server).await?;
        Ok(long_gone(
            &state,
            self.sender.last_contact(server),
            now_ts(),
        ))
    }

    /// Wake the ordinary sender after an administrator clears a destination's retry timer.
    pub fn resume_destination(self: &Arc<Self>, destination: &ServerName) {
        self.sender.notify(self, destination, false);
        if let Some(wake) = self.sender.workers.get(destination) {
            wake.retry.notify_one();
        }
    }

    /// Queue a PDU for the given destinations and wake their workers.
    pub async fn queue_pdu(
        self: &Arc<Self>,
        destinations: Vec<OwnedServerName>,
        event_id: &ruma::EventId,
    ) {
        if let Err(e) = self.try_queue_pdu(destinations, event_id).await {
            tracing::error!(error = %e, "could not enqueue PDU");
        }
    }

    /// [`Self::queue_pdu`] for who can do something about a failure.
    pub(crate) async fn try_queue_pdu(
        self: &Arc<Self>,
        destinations: Vec<OwnedServerName>,
        event_id: &ruma::EventId,
    ) -> crate::Result<()> {
        let destinations: Vec<OwnedServerName> = destinations
            .into_iter()
            .filter(|d| {
                *d != self.services.config.server_name
                    && self.services.config.allows_federation_with(d)
            })
            .collect();
        if destinations.is_empty() {
            return Ok(());
        }
        self.services
            .store
            .enqueue_pdu(&destinations, event_id)
            .await?;
        for d in &destinations {
            self.sender.notify(self, d, true);
        }
        Ok(())
    }

    /// Queue an EDU for the given destinations.
    pub async fn queue_edu(
        self: &Arc<Self>,
        destinations: Vec<OwnedServerName>,
        edu: serde_json::Value,
    ) {
        let destinations: Vec<OwnedServerName> = destinations
            .into_iter()
            .filter(|d| {
                *d != self.services.config.server_name
                    && self.services.config.allows_federation_with(d)
            })
            .collect();
        if destinations.is_empty() {
            return;
        }
        if let Err(e) = self.services.store.enqueue_edu(&destinations, &edu).await {
            tracing::error!(error = %e, "could not enqueue EDU");
            return;
        }
        let urgent = edu
            .get("edu_type")
            .and_then(|t| t.as_str())
            .is_some_and(is_urgent_edu);
        for d in &destinations {
            self.sender.notify(self, d, urgent);
        }
    }
}

/// EDUs that must not be held back: to-device messages carry call signalling and room keys, and
/// a kept event is an event.
const URGENT_EDU_TYPES: &[&str] = &["m.direct_to_device", KEPT_PDU];

fn is_urgent_edu(edu_type: &str) -> bool {
    URGENT_EDU_TYPES.contains(&edu_type)
}

/// A rate limit: `burst` at once, then one per `interval`.
#[derive(Debug)]
struct Rate {
    interval: Duration,
    /// How far ahead of the steady schedule a burst may run.
    tolerance: Duration,
    /// When the next one is due on the steady schedule.
    next: Instant,
}

impl Rate {
    fn new(burst: u32, interval: Duration, now: Instant) -> Self {
        Self {
            interval,
            tolerance: interval.saturating_mul(burst.saturating_sub(1)),
            next: now,
        }
    }

    /// How long until one may go; zero when one may go now.
    fn wait(&self, now: Instant) -> Duration {
        self.next
            .saturating_duration_since(now)
            .saturating_sub(self.tolerance)
    }

    fn take(&mut self, now: Instant) {
        self.next = self.next.max(now) + self.interval;
    }
}

/// Holds back EDU-only transactions to one destination.
#[derive(Debug)]
struct Pace {
    /// When the EDU-only work now waiting was first seen.
    waiting_since: Option<Instant>,
    /// When the previous transaction went out.
    last_sent: Option<Instant>,
    rate: Rate,
}

impl Pace {
    fn new(now: Instant) -> Self {
        Self {
            waiting_since: None,
            last_sent: None,
            rate: Rate::new(DESTINATION_BURST, DESTINATION_INTERVAL, now),
        }
    }

    /// How long EDU-only work still has to wait, if at all.
    fn wait(&mut self, now: Instant) -> Option<Duration> {
        let since = *self.waiting_since.get_or_insert(now);
        let mut wait = (since + COALESCE).saturating_duration_since(now);
        if let Some(last) = self.last_sent {
            wait = wait.max((last + EDU_SPACING).saturating_duration_since(now));
        }
        wait = wait.max(self.rate.wait(now));
        (!wait.is_zero()).then_some(wait)
    }

    /// An EDU-only transaction is about to go.
    fn spend(&mut self, now: Instant) {
        self.rate.take(now);
    }

    /// A transaction of any kind went out.
    fn sent(&mut self, now: Instant) {
        self.last_sent = Some(now);
        self.waiting_since = None;
    }

    /// The queue is empty.
    fn idle(&mut self) {
        self.waiting_since = None;
    }
}

/// A transaction as it goes out, unchanged from one attempt to the next.
#[derive(Debug)]
struct Batch {
    txn_id: OwnedTransactionId,
    origin_server_ts: MilliSecondsSinceUnixEpoch,
    /// The outbox rows this transaction settles.
    ids: Vec<i64>,
    pdus: Vec<Box<RawValue>>,
    positions: Vec<(OwnedEventId, OwnedRoomId, i64)>,
    edus: Vec<Raw<Edu>>,
    edu_types: Vec<String>,
    /// Carries something that must not wait.
    urgent: bool,
    built: Instant,
}

impl Batch {
    fn is_empty(&self) -> bool {
        self.pdus.is_empty() && self.edus.is_empty()
    }

    fn request(&self, origin: &ServerName) -> send_transaction_message::v1::Request {
        let mut req = send_transaction_message::v1::Request::new(
            self.txn_id.clone(),
            origin.to_owned(),
            self.origin_server_ts,
        );
        req.pdus.clone_from(&self.pdus);
        req.edus.clone_from(&self.edus);
        req
    }
}

/// The transaction ID for a set of outbox rows. It is derived from the rows, not drawn at
/// random, so that the same rows get the same ID after a restart as well. The queue times
/// keep IDs from repeating should the row numbering ever start over, which would make
/// destinations take new transactions for ones they have seen.
fn transaction_id(rows: &[(i64, Ts)]) -> OwnedTransactionId {
    let mut hash = Sha256::new();
    for (id, queued) in rows {
        hash.update(id.to_be_bytes());
        hash.update(queued.to_be_bytes());
    }
    let digest = hash.finalize();
    OwnedTransactionId::from(hex::encode(&digest[..16]))
}

/// Read the next transaction's worth of a destination's queue: at most `cap` items, events
/// before EDUs. Only an empty queue puts the worker to sleep until the next enqueue.
async fn next_batch(
    store: &dyn asaroton_store::Store,
    destination: &ServerName,
    cap: usize,
) -> asaroton_store::Result<Option<Batch>> {
    let mut items = store
        .outbox_for(
            destination,
            MAX_PDUS.min(cap),
            MAX_EDUS.min(cap),
            URGENT_EDU_TYPES,
        )
        .await?;
    items.truncate(cap);
    if items.is_empty() {
        return Ok(None);
    }
    Ok(Some(build_batch(items)))
}

/// How many levels an event or EDU may have: a request of more than 127 cannot be signed, and the
/// transaction around it has two.
const MAX_ITEM_LEVELS: usize = 125;

/// The JSON of a queued item for a transaction. A transaction is signed over its canonical form:
/// an item without one is left out, and its row goes with the rest.
fn sendable(
    destination: &ServerName,
    row: i64,
    kind: &str,
    json: &serde_json::Value,
) -> Option<Box<RawValue>> {
    let checked = if json.is_object() {
        canonical::check(json, MAX_ITEM_LEVELS).map_err(|e| e.to_string())
    } else {
        Err("It cannot be read.".to_owned())
    };
    if let Err(why) = checked {
        tracing::error!(%destination, row, kind, %why, "a queued item cannot be sent and is left out");
        return None;
    }
    serde_json::value::to_raw_value(json).ok()
}

/// [`sendable`] of a queued event, from its text.
fn sendable_event(destination: &ServerName, row: i64, text: &str) -> Option<Box<RawValue>> {
    match canonical::value_from_stored(text) {
        Ok(event) => sendable(destination, row, "event", &event),
        Err(error) => {
            tracing::error!(%destination, row, %error, "decoding a queued event");
            None
        }
    }
}

/// Turn queued items into a transaction. An item that cannot be sent holds up nothing: its row
/// goes with the rest.
fn build_batch(items: Vec<OutboxItem>) -> Batch {
    let mut pdus = Vec::new();
    let mut positions = Vec::new();
    let mut edus = Vec::new();
    let mut edu_types: Vec<String> = Vec::new();
    let mut rows = Vec::new();
    let mut urgent = false;
    for item in items {
        match item.kind {
            OutboxKind::Pdu(event_id) => {
                urgent = true;
                if let Some(event) = item.event {
                    if let Some(raw) = sendable_event(&item.destination, item.id, &event.json) {
                        positions.push((event_id, event.room_id, event.stream_ordering));
                        pdus.push(raw);
                    }
                } else {
                    tracing::warn!(%event_id, "queued event vanished");
                }
            }
            OutboxKind::Edu(json) if json["edu_type"] == KEPT_PDU => {
                if pdus.len() == MAX_PDUS {
                    // It waits for the next transaction.
                    continue;
                }
                urgent = true;
                let pdu = json["content"]["pdu"].as_str().unwrap_or_default();
                pdus.extend(sendable_event(&item.destination, item.id, pdu));
            }
            OutboxKind::Edu(json) => {
                let edu_type = json.get("edu_type").and_then(|t| t.as_str());
                if let Some(raw) = sendable(
                    &item.destination,
                    item.id,
                    edu_type.unwrap_or("unknown"),
                    &json,
                ) {
                    edus.push(Raw::from_json(raw));
                    if let Some(t) = edu_type {
                        urgent |= is_urgent_edu(t);
                        edu_types.push(t.to_owned());
                    }
                }
            }
        }
        rows.push((item.id, item.created_ts));
    }
    Batch {
        txn_id: transaction_id(&rows),
        origin_server_ts: MilliSecondsSinceUnixEpoch::now(),
        ids: rows.into_iter().map(|(id, _)| id).collect(),
        pdus,
        positions,
        edus,
        edu_types,
        urgent,
        built: Instant::now(),
    }
}

/// What to do with a batch once the destination has answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// Accepted: the rows are settled.
    Delivered,
    /// Refused in a way that sending it again cannot change.
    Discard,
    /// Too large for the destination, or something in it is at fault: send fewer items at a time.
    /// A single one is discarded.
    Split,
    /// A condition that passes: keep the batch and try again later.
    Retry,
}

fn verdict(reply: &TransactionReply) -> Verdict {
    match reply.status.as_u16() {
        200..=299 => Verdict::Delivered,
        // The destination refuses to federate with us.
        403 if is_matrix_error(&reply.body) => Verdict::Discard,
        // One item can be at fault, and the others need not go with it. A destination that
        // refuses everything gets a few requests more, once: the next batch starts as small as
        // the last one ended.
        400 if is_matrix_error(&reply.body) => Verdict::Split,
        413 => Verdict::Split,
        // Everything else passes, or may: a rate limit (429), a destination that could not
        // fetch our key just now (401), a proxy without its backend (404, 5xx) or one that
        // blocks us (400, 403). A queue for a destination that never recovers is thinned out by
        // the housekeeping task.
        _ => Verdict::Retry,
    }
}

/// Whether an answer comes from a Matrix server, and not from something in front of it.
fn is_matrix_error(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body).is_ok_and(|body| {
        body.get("errcode")
            .is_some_and(serde_json::Value::is_string)
    })
}

/// How long the destination asked us to stay away: `Retry-After`, or `retry_after_ms` in
/// the body.
fn requested_delay(reply: &TransactionReply) -> Option<Duration> {
    reply.retry_after.or_else(|| {
        serde_json::from_slice::<serde_json::Value>(&reply.body)
            .ok()?
            .get("retry_after_ms")?
            .as_u64()
            .map(Duration::from_millis)
    })
}

/// How much of a failure's error is kept to compare with the next (an error page can be long).
const FAILURE_KIND_MAX: usize = 1000;

/// How a timeout reads: the connector's own deadline ("tcp connect error: deadline has
/// elapsed") and the kernel's ("operation timed out") take turns for one unreachable server.
const TIMEOUT_PHRASES: [&str; 2] = ["deadline has elapsed", "timed out"];

/// A failure's error without what differs between transactions, so that the same trouble
/// reads the same each time: the transaction ID in the URL, and the times and durations some
/// errors carry (an expired certificate is reported with the time of the check and how many
/// seconds ago it expired), which are digit runs of five or more, or a number of seconds. A
/// status code (`502`, `503`) stays. Every timeout is one kind, while connecting or after
/// (a server that took the connection and then did not answer is other trouble). At most
/// [`FAILURE_KIND_MAX`] bytes.
fn failure_kind(error: &str, txn_id: &str) -> String {
    if TIMEOUT_PHRASES.iter().any(|phrase| error.contains(phrase)) {
        return if error.contains("(Connect)") {
            "timed out while connecting"
        } else {
            "timed out"
        }
        .to_owned();
    }
    let error = if txn_id.is_empty() {
        error.to_owned()
    } else {
        error.replace(txn_id, "…")
    };
    let mut kind = String::with_capacity(error.len());
    let mut rest = error.as_str();
    while let Some(start) = rest.find(|c: char| c.is_ascii_digit()) {
        kind.push_str(&rest[..start]);
        let digits = rest[start..]
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len() - start);
        let after = &rest[start + digits..];
        if digits >= 5 || after.starts_with(" second") {
            kind.push('…');
        } else {
            kind.push_str(&rest[start..start + digits]);
        }
        rest = after;
    }
    kind.push_str(rest);
    // PostgreSQL text cannot store NUL. Keep the retry state writable even
    // when the diagnostic contains one.
    kind.retain(|c| c != '\0');
    if kind.len() > FAILURE_KIND_MAX {
        let mut end = FAILURE_KIND_MAX;
        while !kind.is_char_boundary(end) {
            end -= 1;
        }
        kind.truncate(end);
    }
    kind
}

// The stored retry interval is the longer of our backoff and the peer's
// request. Contact may shorten only our part. Keep the peer's deadline
// with the failure that set it, so it survives restart and is cleared by
// the same receipt or admin reset. Plain failure kinds remain readable.
const RETRY_AFTER_PREFIX: &str = "retry-after-v1 ";

fn stored_failure(kind: String, now: Ts, requested: Option<Duration>) -> String {
    let Some(delay) = requested.filter(|d| !d.is_zero()) else {
        return kind;
    };
    let ms = i64::try_from(delay.min(MAX_RETRY).as_millis()).unwrap_or(i64::MAX);
    let until = now.saturating_add(ms);
    format!("{RETRY_AFTER_PREFIX}{until} {kind}")
}

/// Only the kind participates in warning suppression. The absolute deadline
/// must belong to this retry interval, and is never restarted on a read.
fn previous_failure(state: &DestinationState) -> (Option<&str>, Option<Ts>) {
    let stored = state.last_failure.as_deref();
    if let Some(record) = stored.and_then(|s| s.strip_prefix(RETRY_AFTER_PREFIX))
        && let Some((timestamp, kind)) = record.split_once(' ')
        && let Ok(until) = timestamp.parse::<Ts>()
        && let Some(start) = state.retry_last_ts
        && start < until
        && until <= start.saturating_add(state.retry_interval_ms)
    {
        return (Some(kind), Some(until));
    }
    (stored, None)
}

// A failed early attempt can leave several ordinary retries inside the
// ten-minute window. Carry the remaining spacing through those failures.
// Keep Retry-After outermost so older readers still honor the peer's delay.
const CONTACT_PREFIX: &str = "contact-v1 ";

fn store_contact_limit(
    kind: String,
    allowed_at: Option<Instant>,
    now: Ts,
    clock: Instant,
) -> String {
    let Some(left) = allowed_at.and_then(|at| at.checked_duration_since(clock)) else {
        return kind;
    };
    if left.is_zero() {
        return kind;
    }
    let ms = left
        .min(CONTACT_RESET_SPACING)
        .as_nanos()
        .div_ceil(1_000_000);
    let ms = i64::try_from(ms).unwrap_or(i64::MAX);
    let until = now.saturating_add(ms);
    format!("{CONTACT_PREFIX}{until} {kind}")
}

fn restore_contact_limit(
    stored: Option<&str>,
    now: Ts,
    clock: Instant,
) -> (Option<&str>, Option<Instant>) {
    if let Some(record) = stored.and_then(|s| s.strip_prefix(CONTACT_PREFIX))
        && let Some((timestamp, kind)) = record.split_once(' ')
        && let Ok(until) = timestamp.parse::<Ts>()
    {
        let left = u64::try_from(until.saturating_sub(now)).unwrap_or_default();
        let limit =
            (left > 0).then(|| clock + Duration::from_millis(left).min(CONTACT_RESET_SPACING));
        return (Some(kind), limit);
    }
    (stored, None)
}

/// Whether a failed transaction is worth a warning. A destination that stays down would
/// otherwise warn every hour for as long as it is gone (most of the warnings on a host were
/// such repeats, hiding the rest), so the warnings are: the first failure, the backoff
/// reaching its maximum, a different error than the last, and items dropped because the batch
/// was at fault. The repeats in between are logged at debug level, and a destination that
/// answers again says so at info. A destination that refuses to federate with us (403) also
/// drops what it is sent, but each later batch is refused for the same reason: after the first
/// warning that repeats like any other failure (on cluephone.org two such servers gave ~70
/// warnings a day). The last failure is kept with the destination's state, so a restart does
/// not make every destination that is still down news again.
fn failure_is_news(
    dropped_at_fault: bool,
    state: &DestinationState,
    next: Duration,
    last: Option<&str>,
    kind: &str,
) -> bool {
    let first = state.failure_ts.is_none();
    let reached_max = next >= MAX_RETRY
        && u64::try_from(state.retry_interval_ms)
            .is_ok_and(|ms| Duration::from_millis(ms) < MAX_RETRY);
    let changed = last != Some(kind);
    dropped_at_fault || first || reached_max || changed
}

/// The wait before the next attempt: double the previous one, or what the destination
/// asked for when that is longer.
fn next_retry(previous_ms: i64, requested: Option<Duration>) -> Duration {
    let doubled = match u64::try_from(previous_ms) {
        Ok(ms) if ms > 0 => Duration::from_millis(ms).saturating_mul(2),
        _ => MIN_RETRY,
    };
    doubled.max(requested.unwrap_or_default()).min(MAX_RETRY)
}

/// How long before contact from the destination may end a backoff: not while a delay the
/// destination asked for still runs, and not within [`CONTACT_RESET_SPACING`] of the last time
/// contact ended one.
fn contact_opens_in(
    asked_until: Option<Ts>,
    allowed_at: Option<Instant>,
    now: Ts,
    now_instant: Instant,
) -> Duration {
    let asked = asked_until
        .and_then(|until| u64::try_from(until.saturating_sub(now)).ok())
        .map(Duration::from_millis)
        .unwrap_or_default();
    let spacing = allowed_at
        .map(|at| at.saturating_duration_since(now_instant))
        .unwrap_or_default();
    asked.max(spacing)
}

/// Whether the destination contacted us after the attempt that failed last.
fn contacted_since_failure(contact: Option<Ts>, state: &DestinationState) -> bool {
    matches!((contact, state.retry_last_ts), (Some(contact), Some(failed)) if contact > failed)
}

/// Whether nothing gets through to a server for a day, and it was not heard either. Of a server that
/// nothing is sent to, that is not known.
fn long_gone(state: &DestinationState, contact: Option<Ts>, now: Ts) -> bool {
    let long_ago = now - i64::try_from(LONG_GONE.as_millis()).unwrap_or(i64::MAX);
    state.failure_ts.is_some_and(|since| since < long_ago) && contact.is_none_or(|at| at < long_ago)
}

/// The time left before a failing destination may be tried again.
fn backoff_left(state: &DestinationState, now: Ts) -> Option<Duration> {
    let last = state.retry_last_ts?;
    if state.retry_interval_ms <= 0 {
        return None;
    }
    let left = u64::try_from(last.saturating_add(state.retry_interval_ms) - now).ok()?;
    (left > 0).then(|| Duration::from_millis(left))
}

/// PDUs the destination accepted the transaction for but rejected individually.
fn rejected_pdus(body: &[u8]) -> Vec<(String, String)> {
    let Ok(serde_json::Value::Object(mut reply)) = serde_json::from_slice(body) else {
        return Vec::new();
    };
    // Some servers answer `{}`; a transaction without the `pdus` key was accepted all the same.
    let Some(serde_json::Value::Object(pdus)) = reply.remove("pdus") else {
        return Vec::new();
    };
    pdus.into_iter()
        .filter_map(|(event_id, result)| {
            let reason = result.get("error")?;
            let reason = reason
                .as_str()
                .map_or_else(|| reason.to_string(), str::to_owned);
            Some((event_id, reason))
        })
        .collect()
}

/// A room's progress advances only with PDUs that this transaction actually delivered.
fn acknowledged_rooms(
    positions: &[(OwnedEventId, OwnedRoomId, i64)],
    rejected: &[(String, String)],
) -> BTreeMap<OwnedRoomId, i64> {
    let mut rooms = BTreeMap::<OwnedRoomId, i64>::new();
    for (event, room, position) in positions {
        if rejected.iter().any(|(id, _)| id == event.as_str()) {
            continue;
        }
        rooms
            .entry(room.clone())
            .and_modify(|previous| *previous = (*previous).max(*position))
            .or_insert(*position);
    }
    rooms
}

/// A response body for the log: on one line and not too long.
fn one_line(body: &[u8]) -> String {
    const LIMIT: usize = 300;
    let text = String::from_utf8_lossy(body);
    let mut line = String::new();
    for word in text.split_whitespace() {
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
        if line.len() > LIMIT {
            let mut end = LIMIT;
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            line.truncate(end);
            line.push('…');
            break;
        }
    }
    line
}

/// Retry only the local deletion. Reading the queue again could put a refused
/// item in a new transaction or spin on an empty batch of vanished events.
async fn discard_items(fed: &Federation, destination: &ServerName, answers: bool, ids: &[i64]) {
    let store = &fed.services.store;
    while let Err(error) = fed
        .sender
        .in_turn(answers, store.delete_outbox_items(ids))
        .await
    {
        tracing::error!(%destination, %error, items = ids.len(), "deleting federation outbox items");
        tokio::time::sleep(STORE_RETRY).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn worker(fed: Arc<Federation>, destination: OwnedServerName, wake: Arc<Wake>) {
    let store = &fed.services.store;
    // The batch that still awaits a definite answer.
    let mut pending: Option<Batch> = None;
    // Items per transaction; smaller after the destination called one too large.
    let mut cap = MAX_ITEMS;
    let mut pace = Pace::new(Instant::now());
    // Once restored, keep using the monotonic clock even if wall time changes.
    let mut contact_allowed_at = None;
    // What is stored of a destination that does not fail. Only this worker stores a failure, so
    // it need not be read for every event.
    let mut answering: Option<DestinationState> = None;
    let if_answering = |state: DestinationState| state.failure_ts.is_none().then_some(state);
    loop {
        // The store returns the default for a new destination. A read failure
        // leaves its deadline unknown, even when we already have a pending batch.
        let state = match answering.take() {
            Some(state) => state,
            None => match fed
                .sender
                .in_turn(false, store.destination_state(&destination))
                .await
            {
                Ok(state) => state,
                Err(error) => {
                    tracing::error!(%destination, %error, "reading federation retry state");
                    tokio::time::sleep(STORE_RETRY).await;
                    continue;
                }
            },
        };
        let answers = state.failure_ts.is_none() && state.last_successful_ts.is_some();
        let (last_kind, asked_until) = previous_failure(&state);
        let now = now_ts();
        let clock = Instant::now();
        let (last_kind, restored) = restore_contact_limit(last_kind, now, clock);
        contact_allowed_at = contact_allowed_at.or(restored);
        if let Some(wait) = backoff_left(&state, now) {
            let opens_in = contact_opens_in(asked_until, contact_allowed_at, now, clock);
            let ended = opens_in.is_zero() && {
                wake.backing_off.store(true, Ordering::SeqCst);
                contacted_since_failure(fed.sender.last_contact(&destination), &state)
            };
            if ended {
                // Only this try comes early: the interval stays, so a failure doubles it as
                // any other would. A server that reaches us while we cannot reach it gets
                // one extra try per CONTACT_RESET_SPACING, not a backoff started over.
                wake.backing_off.store(false, Ordering::SeqCst);
                tracing::info!(%destination, backoff_left = ?wait, "the destination contacted us; trying it now instead of after the backoff");
                contact_allowed_at = Some(Instant::now() + CONTACT_RESET_SPACING);
            } else {
                let wait = if opens_in.is_zero() {
                    wait
                } else {
                    wait.min(opens_in)
                };
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    () = wake.retry.notified() => {}
                }
                wake.backing_off.store(false, Ordering::SeqCst);
                continue;
            }
        }

        let batch = match pending
            .take()
            .filter(|b| b.built.elapsed() < PENDING_MAX_AGE)
        {
            Some(batch) => batch,
            None => {
                let batch = match fed
                    .sender
                    .in_turn(answers, next_batch(store.as_ref(), &destination, cap))
                    .await
                {
                    Ok(Some(batch)) => batch,
                    Ok(None) => {
                        pace.idle();
                        answering = if_answering(state);
                        wake.any.notified().await;
                        continue;
                    }
                    Err(e) => {
                        tracing::error!(error = %e, %destination, "outbox read failed");
                        tokio::time::sleep(STORE_RETRY).await;
                        continue;
                    }
                };
                if batch.is_empty() {
                    // All selected events are gone or malformed.
                    discard_items(&fed, &destination, answers, &batch.ids).await;
                    continue;
                }
                if !batch.urgent {
                    let now = Instant::now();
                    let wait = match pace.wait(now) {
                        Some(wait) => Some(wait),
                        None => fed.sender.take_budget(now).err(),
                    };
                    if let Some(wait) = wait {
                        // Read the queue again afterwards: more will have arrived to share
                        // the transaction, and something urgent ends the wait at once.
                        tokio::select! {
                            () = tokio::time::sleep(wait) => {}
                            () = wake.urgent.notified() => {}
                        }
                        answering = if_answering(state);
                        continue;
                    }
                    pace.spend(now);
                }
                batch
            }
        };

        let started = Instant::now();
        pace.sent(started);
        fed.sender.count(started);
        let reply = fed
            .client
            .send_transaction(&destination, batch.request(fed.server_name()))
            .await;
        let (verdict, requested, problem) = match &reply {
            Ok(reply) => {
                let verdict = verdict(reply);
                let problem = (verdict != Verdict::Delivered).then(|| {
                    format!(
                        "{destination} answered {}: {}",
                        reply.status,
                        one_line(&reply.body)
                    )
                });
                (verdict, requested_delay(reply), problem)
            }
            Err(e) => (Verdict::Retry, None, Some(e.to_string())),
        };
        let pdu_count = batch.pdus.len();
        let edu_count = batch.edus.len();
        let txn_id = &batch.txn_id;

        match verdict {
            Verdict::Delivered => {
                let accepted_at = now_ts();
                let rejected = reply
                    .as_ref()
                    .map(|r| rejected_pdus(&r.body))
                    .unwrap_or_default();
                for (event_id, reason) in &rejected {
                    tracing::warn!(%destination, %event_id, %reason, "remote rejected PDU");
                }
                let rooms = acknowledged_rooms(&batch.positions, &rejected);
                // The destination has accepted the transaction. Retry only the
                // local receipt, with the original time and room checkpoints.
                while let Err(error) = fed
                    .sender
                    .in_turn(
                        answers,
                        store.acknowledge_transaction(
                            &destination,
                            &batch.ids,
                            &rooms,
                            accepted_at,
                        ),
                    )
                    .await
                {
                    tracing::error!(%destination, %txn_id, %error, "saving transaction receipt");
                    tokio::time::sleep(STORE_RETRY).await;
                }
                tracing::debug!(%destination, pdu_count, edu_count, edu_types = %batch.edu_types.join(","), %txn_id, "transaction sent");
                if let Some(since) = state.failure_ts {
                    let down_for = Duration::from_millis(
                        u64::try_from(accepted_at.saturating_sub(since)).unwrap_or_default(),
                    );
                    tracing::info!(%destination, down_for = ?Duration::from_secs(down_for.as_secs()), "the destination answers again");
                }
                cap = cap.saturating_mul(2).min(MAX_ITEMS);
                answering = Some(DestinationState {
                    last_successful_ts: Some(accepted_at),
                    ..DestinationState::default()
                });
            }
            Verdict::Split if batch.ids.len() > 1 => {
                // Fewer items make a different transaction, so there is nothing to wait for.
                cap = batch.ids.len() / 2;
                let error = problem.as_deref().unwrap_or_default();
                tracing::warn!(%destination, error, pdu_count, edu_count, %txn_id, retry_with = cap, "the destination does not take the transaction; sending fewer items at a time");
            }
            Verdict::Discard | Verdict::Split | Verdict::Retry => {
                let discard = verdict != Verdict::Retry;
                let refused = matches!(&reply, Ok(r) if r.status == http::StatusCode::FORBIDDEN);
                let next = next_retry(state.retry_interval_ms, requested);
                let action = if discard { "discard" } else { "retry" };
                let error = problem.as_deref().unwrap_or_default();
                let kind = failure_kind(error, txn_id.as_str());
                let news = failure_is_news(discard && !refused, &state, next, last_kind, &kind);
                let clock = Instant::now();
                let now = now_ts();
                let kind = store_contact_limit(kind, contact_allowed_at, now, clock);
                // Save the delay before making another attempt. The deadline stays
                // relative to the original failure even if the write needs retries.
                let failed = DestinationState {
                    failure_ts: state.failure_ts.or(Some(now)),
                    retry_last_ts: Some(now),
                    retry_interval_ms: i64::try_from(next.as_millis()).unwrap_or(i64::MAX),
                    last_successful_ts: state.last_successful_ts,
                    last_failure: Some(stored_failure(kind, now, requested)),
                };
                while let Err(error) = fed
                    .sender
                    .in_turn(false, store.set_destination_state(&destination, &failed))
                    .await
                {
                    tracing::error!(%destination, %error, "saving federation retry state");
                    tokio::time::sleep(STORE_RETRY).await;
                }
                // Logged once the failure is saved: a restart right after the warning then
                // knows it was given, and the same failure again stays at debug.
                if news {
                    tracing::warn!(%destination, error, retry_in = ?next, action, pdu_count, edu_count, %txn_id, "transaction failed");
                } else {
                    tracing::debug!(%destination, error, retry_in = ?next, action, pdu_count, edu_count, %txn_id, "transaction failed");
                }
                if discard {
                    discard_items(&fed, &destination, false, &batch.ids).await;
                } else {
                    pending = Some(batch);
                }
            }
        }
    }
}

/// Group destinations for an EDU by server, dropping ourselves.
pub fn servers_except_self(
    servers: impl IntoIterator<Item = OwnedServerName>,
    me: &ServerName,
) -> Vec<OwnedServerName> {
    let mut seen: std::collections::HashSet<OwnedServerName> = std::collections::HashSet::new();
    servers
        .into_iter()
        .filter(|s| *s != me)
        .filter(|s| seen.insert(s.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use asaroton_store::{EventStore, FederationStore, RoomStore};
    use ruma::api::client::room::create_room::v3::RoomPreset;

    use super::*;
    use crate::join::resident_tests::{config, create_room, register};

    #[tokio::test(start_paused = true)]
    async fn servers_that_answer_and_the_others_do_not_wait_for_each_other() {
        let sender = SenderHandle::new(0);
        let at_once = Duration::from_millis(10);
        let waits = async |answers: bool| {
            let step = sender.in_turn(answers, std::future::ready(()));
            tokio::time::timeout(at_once, step).await.is_err()
        };
        for busy in [false, true] {
            // All places of one kind are taken, for as long as it lasts.
            let steps =
                (0..STORE_PLACES).map(|_| sender.in_turn(busy, std::future::pending::<()>()));
            let mut held = std::pin::pin!(futures::future::join_all(steps));
            assert!(futures::poll!(held.as_mut()).is_pending());
            assert!(waits(busy).await);
            assert!(!waits(!busy).await);
        }
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_failed_event_read_is_not_a_vanished_event(pool: sqlx::PgPool) {
        let store = asaroton_store::PostgresStore::from_pool(pool);
        let peer = [ruma::owned_server_name!("peer.example")];
        let batch = async || next_batch(&store, &peer[0], MAX_ITEMS).await;

        // A successful lookup found no event. Its row can be cleaned up.
        let queued = ruma::event_id!("$queued");
        store.enqueue_pdu(&peer, queued).await.unwrap();
        let empty = batch().await.unwrap().unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.ids.len(), 1);
        let edu = serde_json::json!({"edu_type": "m.typing", "content": {}});
        store.enqueue_edu(&peer, &edu).await.unwrap();
        let partial = batch().await.unwrap().unwrap();
        assert_eq!((partial.edus.len(), partial.ids.len()), (1, 2));

        // A failed one says nothing of the event: neither its row nor the EDU alone may go.
        store.pool().close().await;
        assert!(matches!(
            batch().await,
            Err(asaroton_store::Error::Database(sqlx::Error::PoolClosed))
        ));
    }

    /// Whether the queue was read before its room was deleted or after that.
    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_queued_event_is_sent_also_when_its_room_is_deleted(pool: sqlx::PgPool) {
        let store = Arc::new(asaroton_store::PostgresStore::from_pool(pool));
        let services = asaroton_service::Services::new(config(), store.clone());
        let services = services.await.unwrap();
        let alice = register(&services, "alice").await;
        let preset = RoomPreset::PublicChat;
        let room = create_room(&services, &alice, ruma::RoomVersionId::V11, preset).await;
        let event = store.forward_extremities(&room).await.unwrap().remove(0);
        let event = store.get_event(&event).await.unwrap().unwrap();
        let peer = [ruma::owned_server_name!("peer.example")];
        store
            .enqueue_pdu(&peer, event.pdu.event_id())
            .await
            .unwrap();

        let read = store.outbox_for(&peer[0], 10, 10, &[]).await.unwrap();
        store.remove_room(&room).await.unwrap();
        let before = build_batch(read);
        let after = next_batch(store.as_ref(), &peer[0], MAX_ITEMS).await;
        let after = after.unwrap().unwrap();
        let text = canonical::to_string(&event.pdu.to_federation_json());
        for batch in [&before, &after] {
            let sent: Vec<_> = batch.pdus.iter().map(|pdu| pdu.get()).collect();
            assert_eq!(sent, [&text]);
        }
        assert_eq!(before.ids, after.ids);
        let place = (event.pdu.event_id().to_owned(), room, event.stream_ordering);
        assert_eq!(before.positions, [place]);
    }

    #[test]
    fn an_event_kept_from_a_deleted_room_is_sent_as_an_event() {
        let kept = |id: i64, pdu: String| OutboxItem {
            id,
            destination: ruma::owned_server_name!("peer.example"),
            kind: OutboxKind::Edu(
                serde_json::json!({"edu_type": KEPT_PDU, "content": {"pdu": pdu}}),
            ),
            event: None,
            created_ts: 1,
        };
        let text = r#"{"depth":9007199254740991,"type":"m.room.member"}"#;
        let bad = [
            kept(2, "{".into()),
            kept(3, r#"{"depth":9007199254740992}"#.into()),
        ];
        let one = build_batch([vec![kept(1, text.into())], bad.into()].concat());
        assert_eq!(one.pdus.iter().map(|p| p.get()).collect::<Vec<_>>(), [text]);
        assert!(one.edus.is_empty() && one.urgent);
        // One that cannot be read or signed holds up nothing.
        assert_eq!(one.ids, [1, 2, 3]);

        // No more events than a transaction may have; the rest stay queued.
        let many = (1..=60)
            .map(|id| kept(id, format!("{{\"n\":{id}}}")))
            .collect();
        let many = build_batch(many);
        assert_eq!(many.pdus.len(), MAX_PDUS);
        assert_eq!(many.ids, (1..=50).collect::<Vec<i64>>());
    }

    #[test]
    fn only_what_can_be_signed_in_a_transaction_is_sent() {
        let peer = ruma::server_name!("peer.example");
        let nested =
            |levels| (1..levels).fold(serde_json::json!({}), |v, _| serde_json::json!({ "a": v }));
        let item = sendable(peer, 1, "m.test", &nested(MAX_ITEM_LEVELS)).unwrap();
        let transaction = format!(r#"{{"edus":[{item}]}}"#);
        assert!(canonical::from_str(&transaction).is_ok());
        for bad in [
            nested(MAX_ITEM_LEVELS + 1),
            serde_json::json!({ "n": 1.5 }),
            serde_json::Value::Null,
        ] {
            assert!(sendable(peer, 1, "m.test", &bad).is_none());
        }
    }

    fn reply(status: u16, retry_after: Option<u64>, body: &str) -> TransactionReply {
        TransactionReply {
            status: http::StatusCode::from_u16(status).unwrap_or_default(),
            retry_after: retry_after.map(Duration::from_secs),
            body: bytes::Bytes::copy_from_slice(body.as_bytes()),
        }
    }

    #[test]
    fn only_a_refusal_that_cannot_change_discards_something() {
        let error = r#"{"errcode": "M_UNKNOWN", "error": "no"}"#;
        let of = |status, body| verdict(&reply(status, None, body));
        for status in [200, 201, 204] {
            assert_eq!(of(status, ""), Verdict::Delivered);
        }
        assert_eq!(of(403, error), Verdict::Discard);
        assert_eq!(of(400, error), Verdict::Split);
        assert_eq!(of(413, ""), Verdict::Split);
        // Rate limits, a failed key fetch, a missing backend, overload, redirects.
        for status in [301, 401, 404, 405, 408, 429, 500, 502, 503, 504, 520] {
            assert_eq!(of(status, error), Verdict::Retry, "{status}");
        }
        // Not from the destination.
        for body in ["", "<html>403 Forbidden</html>", "[]", r#"{"errcode": 7}"#] {
            for status in [400, 403] {
                assert_eq!(of(status, body), Verdict::Retry, "{status} {body}");
            }
        }
    }

    #[test]
    fn the_destination_can_ask_for_a_longer_wait() {
        let header = reply(429, Some(30), r#"{"retry_after_ms": 5000}"#);
        assert_eq!(requested_delay(&header), Some(Duration::from_secs(30)));
        let body = reply(
            429,
            None,
            r#"{"errcode":"M_LIMIT_EXCEEDED","retry_after_ms":5000}"#,
        );
        assert_eq!(requested_delay(&body), Some(Duration::from_secs(5)));
        assert_eq!(
            requested_delay(&reply(503, None, "<html>busy</html>")),
            None
        );

        // Doubling from the minimum, never beyond the maximum.
        assert_eq!(next_retry(0, None), MIN_RETRY);
        assert_eq!(next_retry(2_000, None), Duration::from_secs(4));
        assert_eq!(next_retry(i64::MAX, None), MAX_RETRY);
        // The longer of the two wins, and the maximum bounds what a destination can ask.
        assert_eq!(
            next_retry(2_000, Some(Duration::from_secs(30))),
            Duration::from_secs(30)
        );
        assert_eq!(
            next_retry(60_000, Some(Duration::from_secs(30))),
            Duration::from_mins(2)
        );
        assert_eq!(next_retry(0, Some(Duration::from_hours(48))), MAX_RETRY);
    }

    #[test]
    fn backoff_runs_from_the_last_attempt() {
        let failing = DestinationState {
            failure_ts: Some(1_000),
            retry_last_ts: Some(10_000),
            retry_interval_ms: 4_000,
            last_successful_ts: None,
            last_failure: None,
        };
        assert_eq!(backoff_left(&failing, 11_000), Some(Duration::from_secs(3)));
        assert_eq!(backoff_left(&failing, 14_000), None);
        assert_eq!(backoff_left(&failing, 99_000), None);
        assert_eq!(backoff_left(&DestinationState::default(), 11_000), None);
    }

    #[test]
    fn only_contact_after_the_last_failure_counts() {
        let failing = DestinationState {
            failure_ts: Some(1_000),
            retry_last_ts: Some(10_000),
            retry_interval_ms: 3_600_000,
            last_successful_ts: None,
            last_failure: None,
        };
        assert!(!contacted_since_failure(None, &failing));
        assert!(!contacted_since_failure(Some(9_999), &failing));
        assert!(!contacted_since_failure(Some(10_000), &failing));
        assert!(contacted_since_failure(Some(10_001), &failing));
        assert!(!contacted_since_failure(
            Some(10_001),
            &DestinationState::default()
        ));
    }

    #[test]
    fn a_failure_warns_only_when_it_is_news() {
        let down = |interval_ms| DestinationState {
            failure_ts: Some(1),
            retry_last_ts: Some(1),
            retry_interval_ms: interval_ms,
            last_successful_ts: None,
            last_failure: None,
        };
        let refused = "connection refused";
        // The first failure.
        assert!(failure_is_news(
            false,
            &DestinationState::default(),
            MIN_RETRY,
            None,
            refused
        ));
        // Climbing the backoff with the same error: debug.
        assert!(!failure_is_news(
            false,
            &down(4_000),
            Duration::from_secs(8),
            Some(refused),
            refused
        ));
        // Reaching the maximum, and nothing more while it stays there.
        assert!(failure_is_news(
            false,
            &down(2_048_000),
            MAX_RETRY,
            Some(refused),
            refused
        ));
        assert!(!failure_is_news(
            false,
            &down(3_600_000),
            MAX_RETRY,
            Some(refused),
            refused
        ));
        // Another error, or the first one after a restart (nothing remembered).
        assert!(failure_is_news(
            false,
            &down(3_600_000),
            MAX_RETRY,
            Some(refused),
            "401 Unauthorized"
        ));
        assert!(failure_is_news(
            false,
            &down(3_600_000),
            MAX_RETRY,
            None,
            refused
        ));
        // Items dropped because the batch was at fault: every time.
        assert!(failure_is_news(
            true,
            &down(3_600_000),
            MAX_RETRY,
            Some(refused),
            refused
        ));
        // A destination that refuses to federate with us drops the items too, but the same
        // refusal again is a repeat (the caller passes false for a 403).
        let denied = "x.test answered 403 Forbidden: {\"errcode\":\"M_FORBIDDEN\",\"error\":\"Federation denied\"}";
        assert!(failure_is_news(
            false,
            &DestinationState::default(),
            MIN_RETRY,
            None,
            denied
        ));
        assert!(!failure_is_news(
            false,
            &down(3_600_000),
            MAX_RETRY,
            Some(denied),
            denied
        ));
    }

    #[test]
    fn the_transaction_id_does_not_make_an_error_new() {
        let one = "error sending request for url (https://x.test/_matrix/federation/v1/send/aaa111): refused";
        let two = "error sending request for url (https://x.test/_matrix/federation/v1/send/bbb222): refused";
        assert_eq!(failure_kind(one, "aaa111"), failure_kind(two, "bbb222"));
    }

    #[test]
    fn times_and_durations_in_an_error_do_not_make_it_new() {
        // rustls on an expired certificate, an hour apart.
        let at = |now: u64, ago: u64| {
            format!(
                "client error (Connect): invalid peer certificate: certificate expired: verification time {now} (UNIX), but certificate is not valid after 1782600613 ({ago} seconds ago)"
            )
        };
        assert_eq!(
            failure_kind(&at(1_796_296_691, 13_696_078), ""),
            failure_kind(&at(1_796_300_291, 13_699_678), "")
        );
        // Also while it expired only minutes ago.
        assert_eq!(
            failure_kind(&at(1_782_600_913, 300), ""),
            failure_kind(&at(1_782_604_513, 3_900), "")
        );
        // Another status code is another error; ports and short numbers stay.
        assert_ne!(
            failure_kind("x.test answered 502 Bad Gateway", ""),
            failure_kind("x.test answered 503 Service Unavailable", "")
        );
        assert_eq!(
            failure_kind("request to https://x.test:8448/ failed (os error 111)", ""),
            "request to https://x.test:8448/ failed (os error 111)"
        );
    }

    #[test]
    fn a_timeout_is_one_kind_however_it_is_worded() {
        // wombatx.me on cluephone.org, an hour apart.
        let error = |cause: &str| {
            format!(
                "request to wombatx.me failed: error sending request for url (https://wombatx.me/_matrix/federation/v1/send/aaa111): client error (Connect): {cause}"
            )
        };
        let deadline = failure_kind(&error("tcp connect error: deadline has elapsed"), "aaa111");
        assert_eq!(
            deadline,
            failure_kind(&error("operation timed out"), "aaa111")
        );
        assert_ne!(
            deadline,
            failure_kind(
                &error("tcp connect error: Connection refused (os error 111)"),
                "aaa111"
            )
        );
        // Connected, then no answer: other trouble.
        assert_ne!(
            deadline,
            failure_kind(
                "request to x.test failed: error sending request for url (https://x.test/): operation timed out",
                ""
            )
        );
    }

    #[test]
    fn a_long_error_is_kept_in_part_and_cut_between_characters() {
        // An error page of a proxy: kept to compare, but not whole.
        let page = format!("answered 502 Bad Gateway: {}", "é".repeat(FAILURE_KIND_MAX));
        let kind = failure_kind(&page, "");
        assert!(kind.len() <= FAILURE_KIND_MAX && kind.len() > FAILURE_KIND_MAX - 2);
        assert!(page.starts_with(&kind));
        // The same page again is the same kind, so not news.
        assert_eq!(failure_kind(&page, ""), kind);
        assert_eq!(failure_kind("short", ""), "short");
    }

    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn retry_state_round_trips_with_a_nul_in_the_diagnostic(pool: sqlx::PgPool) {
        use asaroton_store::FederationStore as _;

        let store = asaroton_store::PostgresStore::from_pool(pool);
        let peer = ruma::server_name!("peer.example");
        let state = DestinationState {
            failure_ts: Some(100),
            retry_last_ts: Some(100),
            retry_interval_ms: 10_000,
            last_failure: Some(failure_kind("temporary\0 failure", "")),
            ..DestinationState::default()
        };
        store.set_destination_state(peer, &state).await.unwrap();
        let saved = store.destination_state(peer).await.unwrap();
        assert_eq!(saved, state);
        assert_eq!(saved.last_failure.as_deref(), Some("temporary failure"));
    }

    #[test]
    fn a_server_is_long_gone_when_it_fails_for_a_day_and_is_not_heard() {
        let (now, hour) = (1_800_000_000_000, 3_600_000);
        let failing = |since: i64| DestinationState {
            failure_ts: Some(now - since * hour),
            // It is tried again every hour.
            retry_last_ts: Some(now - hour),
            last_successful_ts: Some(now - since * hour),
            ..DestinationState::default()
        };
        assert!(long_gone(&failing(25), None, now));
        assert!(long_gone(&failing(25), Some(now - 25 * hour), now));
        assert!(!long_gone(&failing(25), Some(now - hour), now));
        assert!(!long_gone(&failing(23), None, now));
        assert!(!long_gone(&DestinationState::default(), None, now));
    }

    #[test]
    fn a_requested_delay_can_end_before_our_own_backoff() {
        let kind = "peer.test answered 503: busy 雪";
        let failed = 1_800_000_000_000;
        let request = Some(Duration::from_millis(4500));
        let next = next_retry(8000, request);
        let state = DestinationState {
            retry_last_ts: Some(failed),
            failure_ts: Some(failed - 8000),
            retry_interval_ms: 16_000,
            last_failure: Some(stored_failure(kind.into(), failed, request)),
            ..DestinationState::default()
        };
        let (previous, until) = previous_failure(&state);
        assert_eq!(previous, Some(kind));
        assert!(!failure_is_news(false, &state, next, previous, kind));
        assert_eq!(until, Some(failed + 4500));
        let elapsed = failed + 4500;
        assert_eq!(
            backoff_left(&state, elapsed),
            Some(Duration::from_millis(11_500))
        );
        assert_eq!(
            contact_opens_in(until, None, elapsed, Instant::now()),
            Duration::ZERO
        );
    }

    #[test]
    fn stored_delays_are_bounded_and_plain_failures_keep_their_kind() {
        let kind = "peer.test answered 429: busy";
        let mut state = DestinationState {
            retry_last_ts: Some(100),
            retry_interval_ms: 3_600_000,
            last_failure: Some(stored_failure(kind.into(), 100, Some(Duration::MAX))),
            ..DestinationState::default()
        };
        assert_eq!(previous_failure(&state), (Some(kind), Some(3_600_100)));
        for requested in [None, Some(Duration::ZERO)] {
            state.last_failure = Some(stored_failure(kind.into(), 100, requested));
            assert_eq!(state.last_failure.as_deref(), Some(kind));
            assert_eq!(previous_failure(&state), (Some(kind), None));
        }
        for invalid in [
            "retry-after-v1 bad kind",
            "retry-after-v1 99 kind",
            "retry-after-v1 3600101 kind",
        ] {
            state.last_failure = Some(invalid.into());
            assert_eq!(previous_failure(&state), (Some(invalid), None));
        }
        assert_eq!(previous_failure(&DestinationState::default()), (None, None));
    }

    #[test]
    fn a_restart_and_a_timed_retry_keep_the_original_contact_limit() {
        let kind = "peer.test answered 503: busy";
        let clock = Instant::now();
        let allowed_at = clock + CONTACT_RESET_SPACING;
        // The early attempt took two seconds. The peer asks for ten more.
        let saved = store_contact_limit(
            kind.into(),
            Some(allowed_at),
            2000,
            clock + Duration::from_secs(2),
        );
        let state = DestinationState {
            failure_ts: Some(0),
            retry_last_ts: Some(2000),
            retry_interval_ms: 32_000,
            last_failure: Some(stored_failure(saved, 2000, Some(Duration::from_secs(10)))),
            ..DestinationState::default()
        };
        let (stored, requested) = previous_failure(&state);
        assert_eq!(requested, Some(12_000));
        let restart = clock + Duration::from_secs(20);
        let (previous, restored) = restore_contact_limit(stored, 20_000, restart);
        assert_eq!(previous, Some(kind));
        assert!(!failure_is_news(
            false,
            &state,
            next_retry(32_000, None),
            previous,
            kind
        ));
        assert_eq!(restored, Some(allowed_at));
        assert_eq!(
            contact_opens_in(requested, restored, 20_000, restart),
            Duration::from_secs(580)
        );
        assert_eq!(backoff_left(&state, 34_000), None);

        // An ordinary retry fails. A second restart must not start another ten minutes.
        let retry = clock + Duration::from_secs(34);
        let saved = store_contact_limit(kind.into(), restored, 34_000, retry);
        assert_eq!(
            restore_contact_limit(Some(&saved), 34_000, retry),
            (Some(kind), restored)
        );
        assert_eq!(
            restore_contact_limit(Some(&saved), 600_000, allowed_at),
            (Some(kind), None)
        );
        assert_eq!(
            store_contact_limit(kind.into(), restored, 600_000, allowed_at),
            kind
        );
    }

    #[test]
    fn restoring_contact_spacing_is_bounded_and_accepts_plain_failures() {
        let clock = Instant::now();
        for plain in [None, Some("timed out"), Some("contact-v1 bad kind")] {
            assert_eq!(restore_contact_limit(plain, 100, clock), (plain, None));
        }
        let future = format!("{CONTACT_PREFIX}{} busy", Ts::MAX);
        assert_eq!(
            restore_contact_limit(Some(&future), -100, clock),
            (Some("busy"), Some(clock + CONTACT_RESET_SPACING))
        );
    }

    #[test]
    fn contact_waits_for_a_requested_delay_and_the_spacing() {
        let start = Instant::now();
        let later = |d: Duration| start.checked_add(d).unwrap();
        // Nothing holds it back.
        assert_eq!(contact_opens_in(None, None, 50_000, start), Duration::ZERO);
        // The destination asked for 20 s at 40 s: 10 s are left at 50 s, none at 60 s.
        assert_eq!(
            contact_opens_in(Some(60_000), None, 50_000, start),
            Duration::from_secs(10)
        );
        assert_eq!(
            contact_opens_in(Some(60_000), None, 61_000, start),
            Duration::ZERO
        );
        // Contact ended a backoff a minute ago: nine minutes to go.
        let allowed_at = Some(later(CONTACT_RESET_SPACING));
        assert_eq!(
            contact_opens_in(None, allowed_at, 50_000, later(Duration::from_mins(1))),
            Duration::from_mins(9)
        );
        assert_eq!(
            contact_opens_in(None, allowed_at, 50_000, later(CONTACT_RESET_SPACING)),
            Duration::ZERO
        );
        // Both: the longer one counts.
        assert_eq!(
            contact_opens_in(
                Some(60_000),
                allowed_at,
                50_000,
                later(Duration::from_mins(9))
            ),
            Duration::from_mins(1)
        );
    }

    #[test]
    fn the_same_rows_give_the_same_transaction_id() {
        let rows = [(7, 1_793_000_000_000), (8, 1_793_000_000_100)];
        let id = transaction_id(&rows);
        assert_eq!(id, transaction_id(&rows));
        assert_eq!(id.as_str().len(), 32);
        // One more row, one row fewer, or the same row numbers queued at another time
        // (a database that started over) are different transactions.
        assert_ne!(
            id,
            transaction_id(&[rows[0], rows[1], (9, 1_793_000_000_200)])
        );
        assert_ne!(id, transaction_id(&rows[..1]));
        assert_ne!(id, transaction_id(&[(7, 1_793_000_000_001), rows[1]]));
    }

    #[test]
    fn a_rate_allows_its_burst_and_then_one_per_interval() {
        let start = Instant::now();
        let second = Duration::from_secs(1);
        let mut rate = Rate::new(3, second, start);
        for _ in 0..3 {
            assert_eq!(rate.wait(start), Duration::ZERO);
            rate.take(start);
        }
        assert_eq!(rate.wait(start), second);
        assert_eq!(rate.wait(start + second / 2), second / 2);
        assert_eq!(rate.wait(start + second), Duration::ZERO);
        rate.take(start + second);
        assert_eq!(rate.wait(start + second), second);
        // Idle time restores the burst, and no more than the burst.
        let later = start + Duration::from_hours(1);
        for _ in 0..3 {
            assert_eq!(rate.wait(later), Duration::ZERO);
            rate.take(later);
        }
        assert_eq!(rate.wait(later), second);
    }

    #[test]
    fn edu_only_work_is_coalesced_spaced_and_limited() {
        let start = Instant::now();
        let mut pace = Pace::new(start);
        // First sight: wait for the rest of the burst to arrive.
        assert_eq!(pace.wait(start), Some(COALESCE));
        // Looking again does not restart the clock.
        assert_eq!(pace.wait(start + COALESCE / 2), Some(COALESCE / 2));
        assert_eq!(pace.wait(start + COALESCE), None);
        pace.spend(start + COALESCE);
        pace.sent(start + COALESCE);
        // The next EDU-only transaction keeps its distance from the previous one.
        let again = start + COALESCE + Duration::from_millis(300);
        assert_eq!(
            pace.wait(again),
            Some(EDU_SPACING.saturating_sub(Duration::from_millis(300)))
        );
        // After a transaction with events in it, too.
        let mut pace = Pace::new(start);
        pace.sent(start);
        assert_eq!(pace.wait(start), Some(EDU_SPACING));

        // A destination that keeps getting EDU-only transactions runs out of its burst and
        // is then held to the steady rate.
        let mut pace = Pace::new(start);
        let mut now = start;
        let mut sent = 0;
        while now < start + Duration::from_mins(10) {
            match pace.wait(now) {
                Some(wait) => now += wait,
                None => {
                    pace.spend(now);
                    pace.sent(now);
                    sent += 1;
                }
            }
        }
        let steady =
            u32::try_from(Duration::from_mins(10).as_secs() / DESTINATION_INTERVAL.as_secs())
                .unwrap_or(u32::MAX);
        assert!(
            sent >= steady && sent <= steady + DESTINATION_BURST,
            "{sent}"
        );
    }

    #[test]
    fn the_shared_budget_bounds_a_flood() {
        let sender = SenderHandle::new(0);
        let start = Instant::now();
        // Far more demand than budget for two minutes, asked for every millisecond.
        let mut granted = 0;
        for ms in 0..120_000 {
            if sender
                .take_budget(start + Duration::from_millis(ms))
                .is_ok()
            {
                granted += 1;
            }
        }
        let ceiling = 2 * DEFAULT_EDU_TRANSACTIONS_PER_MINUTE;
        assert!(
            granted > ceiling && granted <= ceiling + DEFAULT_EDU_TRANSACTIONS_PER_MINUTE / 2,
            "{granted}"
        );
    }

    #[test]
    fn an_accepted_transaction_may_still_reject_single_events() {
        let none: Vec<(String, String)> = Vec::new();
        for accepted in ["{}", "", "OK", r#"{"pdus":{"$a":{}}}"#] {
            assert_eq!(rejected_pdus(accepted.as_bytes()), none, "{accepted}");
        }
        assert_eq!(
            rejected_pdus(br#"{"pdus":{"$a":{},"$b":{"error":"not allowed"}}}"#),
            vec![("$b".to_owned(), "not allowed".to_owned())]
        );
    }

    #[test]
    fn response_bodies_are_logged_on_one_line() {
        assert_eq!(
            one_line(b"{\n  \"errcode\": \"M_UNKNOWN\",\n\t\"error\": \"x\"\n}"),
            r#"{ "errcode": "M_UNKNOWN", "error": "x" }"#
        );
        let long = one_line("é ".repeat(400).as_bytes());
        assert!(long.chars().count() <= 301 && long.ends_with('…'), "{long}");
    }

    #[test]
    fn only_to_device_messages_are_urgent_among_edus() {
        assert!(is_urgent_edu("m.direct_to_device"));
        for t in [
            "m.presence",
            "m.typing",
            "m.receipt",
            "m.device_list_update",
            "m.signing_key_update",
        ] {
            assert!(!is_urgent_edu(t));
        }
    }
}
