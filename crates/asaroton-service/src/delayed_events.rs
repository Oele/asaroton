//! Delayed events (MSC4140): events scheduled to be sent after a timeout unless they are
//! cancelled, restarted or sent early. Element Call uses them to expire call membership state
//! when a client drops off.

use std::{collections::HashMap, sync::Arc, time::Duration};

use asaroton_store::{DelayedEvent, DueDelayedEvent, now_ts};
use ruma::{DeviceId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{
    Error, Result, Services, keep_going::keep_going, lanes::Lanes,
    rooms::pipeline::MAX_CONTENT_BYTES,
};

/// The longest delay accepted: 24 hours.
pub const MAX_DELAY_MS: i64 = 24 * 60 * 60 * 1000;
/// How many delayed events one user may have scheduled at once. A call needs one or two per
/// device; this leaves ample room and still bounds what one account can queue.
pub const MAX_SCHEDULED: usize = 100;
/// How long sent and cancelled delayed events are kept for `GET /delayed_events/{delayId}`
/// (the spec suggests 7 days), and at most how many per user (it suggests 1000).
const KEEP_FINALISED_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const KEEP_FINALISED_PER_USER: i64 = 1000;
/// How often the worker prunes them.
const PRUNE_EVERY: Duration = Duration::from_hours(1);
/// How soon the worker looks again at a due event it left to a restart still being handled,
/// if that restart has not woken it before.
const RESTART_RECHECK: Duration = Duration::from_millis(250);
/// How soon the worker tries again after a failure that may pass.
const RETRY_AFTER: Duration = Duration::from_secs(1);
/// How soon the worker looks again at a due leave whose participant is in its call.
const IN_CALL_RECHECK: Duration = Duration::from_secs(5);
/// In how many rooms the worker sends at the same time, and how many of those one user's events
/// can take up. A policy server may need seconds for each event.
const ROOMS_AT_ONCE: usize = 16;
const ROOMS_AT_ONCE_PER_USER: usize = 4;
/// How long the worker waits at most before it looks at what is due.
const LONGEST_WAIT: Duration = Duration::from_secs(60);
/// How late a delayed event may be sent: the specification allows 30 seconds.
const MAY_BE_LATE_MS: i64 = 30 * 1000;

/// Which API a request came through: the merged spec's stable endpoints (v1.20) answer some
/// cases differently from the proposal's unstable ones, which keep their old behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelayedApi {
    Unstable,
    Stable,
}

/// Scheduler state shared between the API and the worker.
///
/// A delayed state event is deliberately *not* cancelled when a state event with the same key
/// is sent in the meantime: Element Call schedules its delayed leave first and sends its join
/// membership for the same key right after, and the merged proposal (like Synapse) keeps the
/// delayed event scheduled.
#[derive(Debug, Default)]
pub struct DelayedEvents {
    /// Woken whenever the schedule changes so the worker recomputes its next deadline.
    pub(crate) wake: tokio::sync::Notify,
    /// The delayed events a restart is being handled for, and by how many requests. The worker
    /// leaves these to the restart: one that arrived before the timeout keeps the event, even
    /// when the server takes longer than the time that was left to write it (a busy disk).
    restarting: parking_lot::Mutex<HashMap<String, usize>>,
}

impl DelayedEvents {
    /// Whether a restart of this delayed event is being handled right now.
    fn restart_in_flight(&self, delay_id: &str) -> bool {
        self.restarting.lock().contains_key(delay_id)
    }
}

/// A restart in [`DelayedEvents::restarting`] for as long as this lives; wakes the worker when
/// it ends, whatever the outcome.
struct Restarting<'a>(&'a DelayedEvents, String);

impl<'a> Restarting<'a> {
    fn start(delayed: &'a DelayedEvents, delay_id: &str) -> Self {
        *delayed
            .restarting
            .lock()
            .entry(delay_id.to_owned())
            .or_default() += 1;
        Self(delayed, delay_id.to_owned())
    }
}

impl Drop for Restarting<'_> {
    fn drop(&mut self) {
        {
            let mut restarting = self.0.restarting.lock();
            if let Some(n) = restarting.get_mut(&self.1) {
                *n -= 1;
                if *n == 0 {
                    restarting.remove(&self.1);
                }
            }
        }
        self.0.wake.notify_one();
    }
}

/// What `POST /delayed_events/{delay_id}` may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateAction {
    Send,
    Cancel,
    Restart,
}

impl std::str::FromStr for UpdateAction {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, ()> {
        match s {
            "send" => Ok(Self::Send),
            "cancel" => Ok(Self::Cancel),
            "restart" => Ok(Self::Restart),
            _ => Err(()),
        }
    }
}

impl Services {
    /// Schedules an event; returns its delay ID (the same one for a repeated transaction ID).
    #[allow(clippy::too_many_arguments)]
    pub async fn schedule_delayed_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        room_id: &RoomId,
        event_type: &str,
        state_key: Option<String>,
        content: Value,
        delay_ms: i64,
        txn_id: Option<&str>,
        api: DelayedApi,
        sticky: Option<asaroton_core::sticky::Sticky>,
    ) -> Result<String> {
        if sticky.is_some() && state_key.is_some() {
            return Err(Error::invalid_param("A state event cannot be sticky."));
        }
        if delay_ms <= 0 {
            return Err(Error::invalid_param(
                "The delay must be a positive number of milliseconds.",
            ));
        }
        if delay_ms > MAX_DELAY_MS {
            // The proposal's own error code, under its unstable name while it is unstable.
            // Clients take it as the cue to read the limit from the capabilities and retry.
            return Err(Error::custom(
                match api {
                    DelayedApi::Unstable => "ORG.MATRIX.MSC4140_DELAY_TOO_LARGE",
                    DelayedApi::Stable => "M_DELAY_TOO_LARGE",
                },
                http::StatusCode::BAD_REQUEST,
                format!("The delay must not exceed {MAX_DELAY_MS} ms."),
            ));
        }
        if !content.is_object() {
            return Err(Error::bad_json("Event content must be an object."));
        }
        // The limits that it has to keep to when it is sent (`check_size_limits` in the core).
        if event_type.len() > 255
            || state_key.as_ref().is_some_and(|key| key.len() > 255)
            || content.to_string().len() > MAX_CONTENT_BYTES
        {
            return Err(Error::event_too_large());
        }
        // A transaction ID belongs to the request's path: the same one for another room or type
        // is another event.
        let txn_id = txn_id.map(|txn| format!("{room_id}:{event_type}:{txn}"));
        // A second attempt with the same transaction ID waits until the first has scheduled
        // its event, and then gets that one.
        let _turn = match &txn_id {
            Some(txn) => Some(
                self.txn_turn(user_id, device_id, &format!("delayed:{txn}"))
                    .await,
            ),
            None => None,
        };
        if let Some(txn) = &txn_id
            && let Some(existing) = self
                .store
                .delayed_event_by_txn(user_id, device_id, txn)
                .await?
        {
            return Ok(existing.delay_id);
        }
        self.require_joined(room_id, user_id).await?;
        let scheduled = self.store.delayed_events_for_user(user_id).await?;
        if scheduled.len() >= MAX_SCHEDULED {
            // Room frees up when the next of the user's events is sent.
            let next_due = scheduled
                .iter()
                .map(|e| e.running_since.saturating_add(e.delay_ms))
                .min()
                .unwrap_or_else(now_ts);
            let wait_ms = u64::try_from(next_due - now_ts()).unwrap_or(0);
            let mut limit = ruma::api::error::LimitExceededErrorData::new();
            limit.retry_after = Some(ruma::api::error::RetryAfter::Delay(Duration::from_secs(
                wait_ms.div_ceil(1000).max(1),
            )));
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::LimitExceeded(limit),
                http::StatusCode::TOO_MANY_REQUESTS,
                "The maximum number of delayed events has been reached.",
            ));
        }
        let ev = DelayedEvent {
            delay_id: asaroton_auth::generate_session_id(),
            user_id: user_id.to_owned(),
            device_id: device_id.map(ToOwned::to_owned),
            room_id: room_id.to_owned(),
            event_type: event_type.to_owned(),
            state_key,
            content,
            delay_ms,
            running_since: now_ts(),
            txn_id,
            finalised: if self.store.is_shadow_banned(user_id).await? {
                Some(asaroton_store::DelayedEventFinalised {
                    ts: now_ts(),
                    event_id: Some(Self::unpublished_event_id()?.to_string()),
                    error: None,
                })
            } else {
                None
            },
            sticky,
        };
        self.store.add_delayed_event(&ev).await?;
        self.delayed.wake.notify_one();
        Ok(ev.delay_id)
    }

    /// The user's pending delayed events as the API shows them.
    pub async fn delayed_events_for(&self, user_id: &UserId) -> Result<Vec<Value>> {
        let evs = self.store.delayed_events_for_user(user_id).await?;
        Ok(evs
            .into_iter()
            .map(|ev| {
                let mut v = json!({
                    "delay_id": ev.delay_id,
                    "room_id": ev.room_id,
                    "type": ev.event_type,
                    "delay": ev.delay_ms,
                    "running_since": ev.running_since,
                    "content": ev.content,
                });
                if let Some(k) = ev.state_key {
                    v["state_key"] = Value::String(k);
                }
                v
            })
            .collect())
    }

    /// One of the user's delayed events as `GET /v1/delayed_events/{delayId}` shows it,
    /// pending or kept after it was sent or cancelled.
    pub async fn delayed_event_view(&self, user_id: &UserId, delay_id: &str) -> Result<Value> {
        let ev = self
            .store
            .get_delayed_event_any(delay_id)
            .await?
            .filter(|ev| ev.user_id == user_id)
            .ok_or_else(|| Error::not_found("No such delayed event."))?;
        let mut v = json!({
            "delay_id": ev.delay_id,
            "room_id": ev.room_id,
            "type": ev.event_type,
            "delay_ms": ev.delay_ms,
            "delayed_since_ts": ev.running_since,
            "content": ev.content,
        });
        if let Some(k) = ev.state_key {
            v["state_key"] = Value::String(k);
        }
        if let Some(f) = ev.finalised {
            let mut fin = json!({ "finalised_ts": f.ts });
            if let Some(id) = f.event_id {
                fin["event_id"] = Value::String(id);
            }
            if let Some(err) = f.error {
                fin["error"] = err;
            }
            v["finalised"] = fin;
        }
        Ok(v)
    }

    /// Cancels, restarts or sends one of the user's delayed events.
    ///
    /// Through the unstable API an event that was already sent or cancelled is gone (404), as
    /// it always was. Through the stable one it is kept for a while: sending a sent one or
    /// cancelling a cancelled one succeeds, the opposite or a restart is a 409. A send that
    /// fails answers with the error of sending the event and leaves it scheduled.
    pub async fn update_delayed_event(
        &self,
        user_id: &UserId,
        delay_id: &str,
        action: UpdateAction,
        api: DelayedApi,
    ) -> Result<()> {
        // From here on the worker leaves the event to this restart (see `restarting`).
        let _restarting =
            (action == UpdateAction::Restart).then(|| Restarting::start(&self.delayed, delay_id));
        // One that is being sent is waited for, and then it is known how that ended.
        let _turn = self.delayed_turn(user_id, delay_id).await;
        // A second round only when something else cancelled the event between reading it and
        // acting on it.
        for _ in 0..2 {
            let ev = self
                .store
                .get_delayed_event_any(delay_id)
                .await?
                .filter(|ev| ev.user_id == user_id)
                .ok_or_else(|| Error::not_found("No such delayed event."))?;
            if let Some(fin) = &ev.finalised {
                if api == DelayedApi::Unstable {
                    return Err(Error::not_found("No such delayed event."));
                }
                let conflict = |msg: &str| {
                    Error::custom("M_UNKNOWN", http::StatusCode::CONFLICT, msg.to_owned())
                };
                return match (action, fin.event_id.is_some()) {
                    (UpdateAction::Send, true) | (UpdateAction::Cancel, false) => Ok(()),
                    (UpdateAction::Send, false) => Err(conflict(
                        "The delayed event was cancelled and cannot be sent.",
                    )),
                    (UpdateAction::Cancel, true) => Err(conflict(
                        "The delayed event was sent and cannot be cancelled.",
                    )),
                    (UpdateAction::Restart, _) => Err(conflict(
                        "The delayed event was sent or cancelled and cannot be restarted.",
                    )),
                };
            }
            let done = match action {
                UpdateAction::Cancel => {
                    self.store
                        .finalise_delayed_event(delay_id, now_ts())
                        .await?
                }
                UpdateAction::Restart => {
                    self.store.restart_delayed_event(delay_id, now_ts()).await?
                }
                UpdateAction::Send => match self.fire_delayed(ev, false).await {
                    Ok(()) => true,
                    Err(Error::Store(asaroton_store::Error::NotPending)) => false,
                    Err(e) => return Err(e),
                },
            };
            if done {
                self.delayed.wake.notify_one();
                return Ok(());
            }
        }
        Err(Error::not_found("No such delayed event."))
    }

    /// Waits until nobody else is changing or sending this delayed event.
    async fn delayed_turn(&self, user_id: &UserId, delay_id: &str) -> crate::txn::TxnTurn {
        self.txn_turn(user_id, None, &format!("delayed-event:{delay_id}"))
            .await
    }

    /// Sends the due events of one room, in the order in which they are due, up to one that
    /// cannot be sent now: the rest waits for it. Gives what to leave alone for how long.
    async fn send_due_in_room(&self, due: Vec<DueDelayedEvent>) -> Vec<(Later, Duration)> {
        let mut later = Vec::new();
        for ev in due {
            // The restart wakes the worker when it is written.
            if self.delayed.restart_in_flight(&ev.delay_id) {
                later.push((Later::Event(ev.delay_id), RESTART_RECHECK));
                continue;
            }
            // Between claiming the event and storing what it became, a stop would lose it.
            let Some(_write) = self.closing.own_write() else {
                break;
            };
            match self.send_due(&ev).await {
                Ok(None) => {}
                Ok(Some(again)) => later.push((Later::Event(ev.delay_id), again)),
                Err(e) => {
                    tracing::warn!(delay_id = ev.delay_id, error = %e, "sending a due delayed event failed");
                    later.push((Later::Room(ev.room_id), RETRY_AFTER));
                    break;
                }
            }
        }
        later
    }

    /// Sends a due event (the worker), or cancels it with the error that kept it from being
    /// sent, as the spec requires. Gives when to look at it again, if it waits for the SFU.
    async fn send_due(&self, ev: &DueDelayedEvent) -> Result<Option<Duration>> {
        let delay_id = &ev.delay_id;
        let _turn = self.delayed_turn(&ev.user_id, delay_id).await;
        // It may have been sent, cancelled or restarted since the worker read it.
        let now = now_ts();
        let due_at = |ev: &DelayedEvent| ev.running_since.saturating_add(ev.delay_ms);
        let Some(ev) =
            (self.store.get_delayed_event(delay_id).await?).filter(|ev| due_at(ev) <= now)
        else {
            return Ok(None);
        };
        let last_try = due_at(&ev).saturating_add(MAY_BE_LATE_MS) <= now;
        // A leave that this server keeps for somebody in a call may be due before the worker
        // that restarts those looks at it.
        match self.rtc_holds_leave(delay_id).await {
            Ok(false) => {}
            Ok(true) => {
                self.store.restart_delayed_event(delay_id, now).await?;
                return Ok(Some(IN_CALL_RECHECK));
            }
            Err(e) if !last_try => {
                tracing::warn!(delay_id, error = %e, "asking the SFU about a due leave failed");
                return Ok(Some(RETRY_AFTER));
            }
            Err(e) => {
                tracing::warn!(delay_id, error = %e, "sending a delegated leave without knowing whether its participant is gone");
            }
        }
        match self.fire_delayed(ev, true).await {
            Ok(()) | Err(Error::Store(asaroton_store::Error::NotPending)) => {}
            // A database that is busy or away says nothing about the event: it stays due.
            Err(Error::Store(e)) if e.is_transient() => return Err(e.into()),
            // Nor does a server that has a say in it and could not be reached, such as the
            // room's policy server. The specification sets a limit to this one: an event that
            // cannot be sent in time is cancelled.
            Err(
                e @ Error::Matrix {
                    status: http::StatusCode::BAD_GATEWAY,
                    ..
                },
            ) if !last_try => return Err(e),
            Err(e) => {
                tracing::debug!(delay_id, error = %e, "delayed event not sent: cancelled");
                self.store
                    .delayed_event_failed(delay_id, &e.to_error_json(), now_ts())
                    .await?;
            }
        }
        Ok(None)
    }

    /// Sends a delayed event, only while it is pending and, for the worker, `due`. The event
    /// and that it was sent are stored together: a server that is killed has done both or
    /// neither, and a sync that sees the event has its delay ID (tracker #471).
    async fn fire_delayed(&self, ev: DelayedEvent, due: bool) -> Result<()> {
        let delay_id = ev.delay_id.clone();
        let event_id = self.send_delayed(ev, due).await?;
        // For what `send_state_as` could not settle; otherwise this finds it done.
        self.store
            .delayed_event_sent(&delay_id, &event_id, now_ts())
            .await?;
        Ok(())
    }

    async fn send_delayed(&self, ev: DelayedEvent, due: bool) -> Result<OwnedEventId> {
        if self.store.is_shadow_banned(&ev.user_id).await? {
            return Self::unpublished_event_id();
        }
        // An account locked (v1.12) or suspended (v1.13) after it scheduled this sends only
        // what ends something: its call membership emptied, or its own leave. Anything else
        // would reach the room as if the lock or suspension were not there.
        if let Some(user) = self.store.get_user(&ev.user_id).await?
            && (user.is_locked || user.is_suspended)
            && !ends_something(&ev)
        {
            return Err(if user.is_locked {
                Error::matrix(
                    ruma::api::error::ErrorKind::UserLocked,
                    http::StatusCode::UNAUTHORIZED,
                    "This account has been locked.",
                )
            } else {
                Error::matrix(
                    ruma::api::error::ErrorKind::UserSuspended,
                    http::StatusCode::FORBIDDEN,
                    "You cannot perform this action while suspended.",
                )
            });
        }
        let sent = asaroton_store::SentAs::Delayed {
            delay_id: ev.delay_id.clone(),
            now: now_ts(),
            due,
        };
        match &ev.state_key {
            Some(key) => {
                self.send_state_as(
                    &ev.room_id,
                    &ev.user_id,
                    &ev.event_type,
                    key,
                    ev.content.clone(),
                    None,
                    Some(sent),
                )
                .await
            }
            None => self.send_delayed_message(ev, sent).await,
        }
    }
}

/// Whether a delayed event only ends something: its sender's call membership (a call's delayed
/// leave) or its own membership set to `leave`. The one kind a locked or suspended account
/// still sends.
fn ends_something(ev: &DelayedEvent) -> bool {
    let own_leave = ev.event_type == "m.room.member"
        && ev.state_key.as_deref() == Some(ev.user_id.as_str())
        && ev.content.get("membership").and_then(Value::as_str) == Some("leave");
    own_leave
        || crate::rtc::ends_own_call_membership(
            &ev.user_id,
            &ev.event_type,
            ev.state_key.as_deref(),
            &ev.content,
        )
}

/// What the worker leaves alone for a while.
#[derive(Debug, PartialEq, Eq, Hash)]
enum Later {
    Event(String),
    Room(OwnedRoomId),
}

/// The due events of one room, in their order.
type InRoom = Vec<DueDelayedEvent>;

/// The events by room, first the room that has waited longest.
fn by_room(due: Vec<DueDelayedEvent>) -> Vec<InRoom> {
    let mut rooms: Vec<InRoom> = Vec::new();
    let mut place: HashMap<OwnedRoomId, usize> = HashMap::new();
    for ev in due {
        let place = *place.entry(ev.room_id.clone()).or_insert(rooms.len());
        if place == rooms.len() {
            rooms.push(Vec::new());
        }
        rooms[place].push(ev);
    }
    rooms
}

/// Takes the rooms to begin with now out of those that wait. `busy` are the rooms that are sent to
/// already, and for which user each counts.
fn rooms_to_begin(
    waiting: &mut Vec<InRoom>,
    busy: &[&(OwnedRoomId, OwnedUserId)],
) -> Vec<(OwnedUserId, InRoom)> {
    let mut free = ROOMS_AT_ONCE.saturating_sub(busy.len());
    let mut per_user: HashMap<OwnedUserId, usize> = HashMap::new();
    for (_, user) in busy {
        *per_user.entry(user.clone()).or_default() += 1;
    }
    let mut begin = Vec::new();
    waiting.retain_mut(|events| {
        if free == 0 || busy.iter().any(|(room, _)| *room == events[0].room_id) {
            return true;
        }
        // It counts for somebody in it who has not reached the limit.
        let has_room = |user: &&OwnedUserId| {
            per_user
                .get(*user)
                .is_none_or(|n| *n < ROOMS_AT_ONCE_PER_USER)
        };
        let Some(user) = events.iter().map(|ev| &ev.user_id).find(has_room).cloned() else {
            return true;
        };
        *per_user.entry(user.clone()).or_default() += 1;
        free -= 1;
        begin.push((user, std::mem::take(events)));
        false
    });
    begin
}

/// What is due now, and how long it takes until more is.
async fn look(services: &Services) -> Result<(Vec<DueDelayedEvent>, Duration)> {
    let now = now_ts();
    let due = services.store.due_delayed_events(now).await?;
    let wait = match services.store.next_delayed_event_due(now).await? {
        Some(next) => Duration::from_millis((next - now_ts()).max(0).unsigned_abs()),
        None => LONGEST_WAIT,
    };
    Ok((due, wait.min(LONGEST_WAIT)))
}

/// Starts the worker that sends delayed events when their timeout passes, and prunes the
/// sent and cancelled ones it keeps. It sends to several rooms at the same time, and in order to
/// each.
pub fn start_worker(services: Arc<Services>) {
    keep_going("delayed events", services, |services| async move {
        let mut last_prune: Option<Instant> = None;
        let mut sending: Lanes<(OwnedRoomId, OwnedUserId), Vec<(Later, Duration)>> =
            Lanes::default();
        let mut later: HashMap<Later, Instant> = HashMap::new();
        // What was due at the last look and has not been begun with. The worker looks again when
        // more is due or something has changed, not each time that a room is done.
        let mut waiting: Vec<InRoom> = Vec::new();
        let mut look_at = Instant::now();
        while !services.closing.has_begun() {
            if look_at <= Instant::now() {
                later.retain(|_, again| *again > Instant::now());
                match look(&services).await {
                    Ok((mut due, wait)) => {
                        due.retain(|ev| {
                            !later.contains_key(&Later::Event(ev.delay_id.clone()))
                                && !later.contains_key(&Later::Room(ev.room_id.clone()))
                        });
                        waiting = by_room(due);
                        look_at = Instant::now() + wait;
                        if let Some(again) = later.values().min() {
                            look_at = look_at.min(*again);
                        }
                    }
                    // Nothing else may wake the worker for what is due.
                    Err(e) => {
                        tracing::warn!(error = %e, "loading due delayed events failed");
                        look_at = Instant::now() + RETRY_AFTER;
                    }
                }
            }
            for (user, events) in rooms_to_begin(&mut waiting, &sending.keys().collect::<Vec<_>>())
            {
                let room = events[0].room_id.clone();
                let services = Arc::clone(&services);
                sending.start((room, user), async move {
                    services.send_due_in_room(events).await
                });
            }
            if last_prune.is_none_or(|t| t.elapsed() >= PRUNE_EVERY) {
                last_prune = Some(Instant::now());
                match services
                    .store
                    .prune_finalised_delayed_events(
                        now_ts() - KEEP_FINALISED_MS,
                        KEEP_FINALISED_PER_USER,
                    )
                    .await
                {
                    Ok(0) => {}
                    Ok(n) => tracing::debug!(n, "pruned sent and cancelled delayed events"),
                    Err(e) => tracing::warn!(error = %e, "pruning delayed events failed"),
                }
            }
            tokio::select! {
                () = tokio::time::sleep_until(look_at) => {}
                () = services.delayed.wake.notified() => look_at = Instant::now(),
                ((room, _), left) = sending.next_done() => {
                    let left =
                        left.unwrap_or_else(|| vec![(Later::Room(room.clone()), RETRY_AFTER)]);
                    if !left.is_empty() {
                        // The next look tells what else is due in it by then.
                        waiting.retain(|events| events[0].room_id != room);
                        look_at = look_at.min(Instant::now() + RETRY_AFTER);
                    }
                    for (what, again) in left {
                        let again = Instant::now() + again;
                        look_at = look_at.min(again);
                        later.insert(what, again);
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use asaroton_store::{DelayedEvent, DueDelayedEvent};
    use ruma::{OwnedRoomId, OwnedUserId, owned_room_id, owned_user_id};
    use serde_json::json;

    use super::{ROOMS_AT_ONCE, ROOMS_AT_ONCE_PER_USER, by_room, rooms_to_begin};

    fn due(n: usize, room: &str, user: &str) -> DueDelayedEvent {
        DueDelayedEvent {
            delay_id: n.to_string(),
            room_id: OwnedRoomId::try_from(format!("!{room}:x")).unwrap(),
            user_id: OwnedUserId::try_from(format!("@{user}:x")).unwrap(),
        }
    }

    /// The rooms that are begun with, for whom and with which events; and how many still wait.
    fn begun(due: Vec<DueDelayedEvent>, busy: &[(&str, &str)]) -> (Vec<(String, String)>, usize) {
        let busy: Vec<_> = busy
            .iter()
            .map(|(room, user)| {
                let ev = self::due(0, room, user);
                (ev.room_id, ev.user_id)
            })
            .collect();
        let mut waiting = by_room(due);
        let begun = rooms_to_begin(&mut waiting, &busy.iter().collect::<Vec<_>>())
            .into_iter()
            .map(|(user, events)| {
                let ids: Vec<_> = events.into_iter().map(|ev| ev.delay_id).collect();
                (user.localpart().to_owned(), ids.join(" "))
            })
            .collect();
        (begun, waiting.len())
    }

    fn list(rooms: &[(&str, &str)]) -> Vec<(String, String)> {
        let owned = |(user, ids): &(&str, &str)| ((*user).to_owned(), (*ids).to_owned());
        rooms.iter().map(owned).collect()
    }

    #[test]
    fn what_is_due_is_sent_room_by_room_the_oldest_first() {
        let all = vec![
            due(1, "one", "alice"),
            due(2, "two", "alice"),
            due(3, "one", "bob"),
            due(4, "three", "bob"),
        ];
        assert_eq!(
            begun(all.clone(), &[]),
            (list(&[("alice", "1 3"), ("alice", "2"), ("bob", "4")]), 0)
        );
        // A room that is sent to is left alone until that is done.
        assert_eq!(
            begun(all, &[("one", "alice")]),
            (list(&[("alice", "2"), ("bob", "4")]), 1)
        );
    }

    #[test]
    fn one_user_does_not_take_up_all_rooms() {
        let mut all: Vec<_> = (0..20).map(|n| due(n, &n.to_string(), "alice")).collect();
        all.push(due(20, "19", "bob"));
        all.push(due(21, "last", "carol"));
        let (rooms, waiting) = begun(all, &[]);
        assert_eq!(rooms.len(), ROOMS_AT_ONCE_PER_USER + 2);
        assert_eq!(waiting, 21 - rooms.len());
        // Bob's event is behind one of alice's: that room counts for him.
        assert_eq!(rooms[4..], list(&[("bob", "19 20"), ("carol", "21")]));
        let many = (0..40).map(|n| due(n, &n.to_string(), &n.to_string()));
        assert_eq!(begun(many.collect(), &[]).0.len(), ROOMS_AT_ONCE);
        let many = (0..40).map(|n| due(n, &n.to_string(), &n.to_string()));
        assert_eq!(
            begun(many.collect(), &[("a", "a"), ("b", "b")]).0.len(),
            ROOMS_AT_ONCE - 2
        );
    }

    fn delayed(
        event_type: &str,
        state_key: Option<&str>,
        content: serde_json::Value,
    ) -> DelayedEvent {
        DelayedEvent {
            delay_id: "d".into(),
            user_id: owned_user_id!("@alice:example.org"),
            device_id: None,
            room_id: owned_room_id!("!room:example.org"),
            event_type: event_type.into(),
            state_key: state_key.map(str::to_owned),
            content,
            delay_ms: 1000,
            running_since: 0,
            txn_id: None,
            finalised: None,
            sticky: None,
        }
    }

    #[test]
    fn a_locked_or_suspended_account_still_ends_its_call_and_leaves() {
        let ends = |ev: &DelayedEvent| super::ends_something(ev);
        assert!(ends(&delayed(
            "org.matrix.msc3401.call.member",
            Some("_@alice:example.org_DEV"),
            json!({})
        )));
        assert!(ends(&delayed("m.rtc.member", None, json!({}))));
        assert!(ends(&delayed(
            "org.matrix.msc3401.call.member",
            Some("@alice:example.org_DEV"),
            json!({})
        )));
        // Emptying anything else ends no call: an empty ACL shuts every server out.
        assert!(!ends(&delayed("m.room.server_acl", Some(""), json!({}))));
        assert!(!ends(&delayed("m.room.power_levels", Some(""), json!({}))));
        // Nor does ending someone else's call membership, or one that still has content.
        assert!(!ends(&delayed(
            "org.matrix.msc3401.call.member",
            Some("_@bob:example.org_DEV"),
            json!({})
        )));
        assert!(!ends(&delayed(
            "org.matrix.msc3401.call.member",
            Some("_@alice:example.org_DEV"),
            json!({"application": "m.call"})
        )));
        assert!(ends(&delayed(
            "m.room.member",
            Some("@alice:example.org"),
            json!({"membership": "leave"})
        )));
        assert!(!ends(&delayed(
            "m.room.message",
            None,
            json!({"msgtype": "m.text", "body": "hi"})
        )));
        assert!(!ends(&delayed(
            "m.room.topic",
            Some(""),
            json!({"topic": "spam"})
        )));
        assert!(!ends(&delayed(
            "m.room.member",
            Some("@bob:example.org"),
            json!({"membership": "leave"})
        )));
        assert!(!ends(&delayed(
            "m.room.member",
            Some("@alice:example.org"),
            json!({"membership": "join"})
        )));
    }

    #[test]
    fn a_restart_being_handled_holds_its_event_until_the_last_request_is_done() {
        use futures::FutureExt as _;
        let delayed = super::DelayedEvents::default();
        let first = super::Restarting::start(&delayed, "leave");
        let second = super::Restarting::start(&delayed, "leave");
        assert!(delayed.restart_in_flight("leave"));
        assert!(!delayed.restart_in_flight("other"));
        drop(first);
        assert!(delayed.restart_in_flight("leave"));
        drop(second);
        assert!(!delayed.restart_in_flight("leave"));
        // The worker is woken to look at the event again.
        assert!(delayed.wake.notified().now_or_never().is_some());
    }
}
