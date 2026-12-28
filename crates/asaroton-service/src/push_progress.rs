//! How far the push worker is, so that a restart loses no push and repeats none.
//!
//! Notifications wait in memory: for the worker to come to their event, and in the queue of
//! their pusher. This keeps what has been dealt with and what still waits. A stopping server
//! waits for the pushes under way ([`PushProgress::run_dry`]) and saves the rest; a running one
//! saves it every time it changed, for the case that it ends without a stop. The next process
//! goes on from there ([`PushProgress::start`]).

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    time::Duration,
};

use asaroton_store::StoredEvent;
use ruma::OwnedUserId;
use tokio::sync::watch;

/// A pusher: whose, the app ID and the pushkey.
pub type PusherKey = (OwnedUserId, String, String);

/// The version of the format [`PushProgress::snapshot`] writes. Bump it whenever what the file
/// holds changes shape or meaning; a file of another version is not taken back. The test
/// `snapshot_format_is_current` fails until this and its fingerprint change together.
pub const SNAPSHOT_FORMAT: u32 = 1;

/// A notification waits no longer than this for its gateway, also over a restart: a deploy takes
/// seconds, and after a longer time a flood of old news helps nobody.
pub const MAX_AGE: Duration = Duration::from_mins(10);

/// How far back in the event stream the next process looks at most. What a stop leaves is in the
/// last few events; this is for a file that was left behind long ago.
const MOST_RESUMED: i64 = 50_000;

/// How many positions of events are kept one by one (see `State::seen`).
const SEEN_WINDOW: usize = 2048;

#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    format: u32,
    /// Every event up to this stream position was dealt with: its notifications were queued,
    /// or it has none.
    upto: i64,
    /// The events after it that were dealt with as well, from and to.
    seen: Vec<(i64, i64)>,
    /// The queued notifications that were not delivered: the positions of their events.
    waiting: Vec<(PusherKey, Vec<i64>)>,
}

#[derive(serde::Deserialize)]
struct SnapshotHead {
    format: u32,
}

/// What the previous process left, for the push worker to go on with.
#[derive(Debug, PartialEq, Eq)]
pub struct Resume {
    /// The events after this position are to be looked at.
    pub from: i64,
    /// Those that were dealt with, up to `upto` and one by one; only `waiting` counts there.
    pub upto: i64,
    pub seen: HashSet<i64>,
    /// The pushers that still wait for the notification of an event.
    pub waiting: HashMap<i64, HashSet<PusherKey>>,
}

/// See the module.
#[derive(Debug)]
pub struct PushProgress {
    state: parking_lot::Mutex<State>,
    /// Changes with every change to the state.
    changed: watch::Sender<()>,
    /// The writes of a stopping server are done: what there is to push is all there will be.
    winding_up: watch::Sender<bool>,
}

#[derive(Debug, Default)]
struct State {
    /// This goes on from what a previous process saved, or from an earlier start of the worker.
    restored: bool,
    /// Every event up to here was dealt with.
    upto: i64,
    /// The events above `upto` that were dealt with. Events are written in parallel and some
    /// positions are never told to the worker, so there are gaps; past [`SEEN_WINDOW`] the
    /// oldest are let go of and `upto` moves up.
    seen: BTreeSet<i64>,
    /// The events the worker is working on.
    open: BTreeSet<i64>,
    /// Where the catch-ups under way began, in their order: nothing after it is certain.
    catch_ups: VecDeque<i64>,
    /// The notifications that are queued or being sent.
    waiting: BTreeMap<PusherKey, BTreeSet<i64>>,
    /// What waited when the previous process ended, until the catch-up that takes it on ends.
    left_before: BTreeMap<PusherKey, BTreeSet<i64>>,
    /// The pushers whose queue is left for the next process, as their gateway fails.
    given_up: HashSet<PusherKey>,
    /// The worker has taken every event it was told of, after the last write.
    all_taken: bool,
    /// The events that are still open are left for the next process, as the database is away.
    rest_left: bool,
}

impl State {
    /// Moves `upto` up over the events dealt with, as far as nothing before them is open.
    fn advance(&mut self) {
        let certain = self.certain();
        while let Some(&next) = self.seen.first()
            && next <= certain
            && (next == self.upto + 1 || self.seen.len() > SEEN_WINDOW)
        {
            self.seen.pop_first();
            self.upto = next;
        }
    }

    /// The position up to which no event is being worked on.
    fn certain(&self) -> i64 {
        let open = self.open.first().map_or(i64::MAX, |at| at - 1);
        self.catch_ups.iter().copied().fold(open, i64::min)
    }

    /// Whether nothing is left to do that a stopping server waits for.
    fn idle(&self) -> bool {
        self.all_taken
            && (self.rest_left || self.open.is_empty() && self.catch_ups.is_empty())
            && self.waiting.keys().all(|key| self.given_up.contains(key))
    }
}

fn ranges(positions: &BTreeSet<i64>) -> Vec<(i64, i64)> {
    let mut out: Vec<(i64, i64)> = Vec::new();
    for &at in positions {
        match out.last_mut() {
            Some((_, to)) if *to + 1 == at => *to = at,
            _ => out.push((at, at)),
        }
    }
    out
}

impl Default for PushProgress {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::default(),
            changed: watch::Sender::new(()),
            winding_up: watch::Sender::new(false),
        }
    }
}

impl PushProgress {
    fn change(&self, f: impl FnOnce(&mut State)) {
        f(&mut self.state.lock());
        self.changed.send_replace(());
    }

    /// Says so every time the state has changed.
    pub fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// The state as it stands, for [`Self::restore`] in the next process.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        let state = self.state.lock();
        let mut waiting = state.waiting.clone();
        for (key, positions) in &state.left_before {
            waiting.entry(key.clone()).or_default().extend(positions);
        }
        let snapshot = Snapshot {
            format: SNAPSHOT_FORMAT,
            upto: state.upto,
            seen: ranges(&state.seen),
            waiting: waiting
                .into_iter()
                .map(|(key, positions)| (key, positions.into_iter().collect()))
                .collect(),
        };
        serde_json::to_vec(&snapshot).unwrap_or_default()
    }

    /// Takes back what a previous process saved with [`Self::snapshot`], before the worker
    /// starts. `now` is the current position of the event stream.
    ///
    /// # Errors
    ///
    /// When the file is unreadable, of another format, or ahead of the database (which is then
    /// older than the file); the worker goes on from `now` in that case.
    pub fn restore(&self, bytes: &[u8], now: i64) -> std::result::Result<(), String> {
        let head: SnapshotHead =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        if head.format != SNAPSHOT_FORMAT {
            return Err(format!(
                "format {} where this build reads {SNAPSHOT_FORMAT}",
                head.format
            ));
        }
        let snapshot: Snapshot =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        let seen = snapshot.seen.iter().map(|(_, to)| to);
        let waiting = snapshot.waiting.iter().flat_map(|(_, at)| at);
        if seen
            .chain(waiting)
            .chain([&snapshot.upto])
            .any(|at| *at > now)
        {
            return Err("the saved position is ahead of the database".into());
        }
        let oldest = now.saturating_sub(MOST_RESUMED);
        let mut state = self.state.lock();
        state.restored = true;
        state.upto = snapshot.upto.max(oldest);
        state.seen = snapshot
            .seen
            .into_iter()
            .flat_map(|(from, to)| from.max(oldest + 1)..=to)
            .collect();
        state.left_before = snapshot
            .waiting
            .into_iter()
            .map(|(key, at)| (key, at.into_iter().filter(|at| *at > oldest).collect()))
            .filter(|(_, at): &(_, BTreeSet<i64>)| !at.is_empty())
            .collect();
        Ok(())
    }

    /// The worker starts, and will be told of the events after `now`. What the previous process
    /// left up to there, or the worker itself when it begins anew after a panic, is a catch-up
    /// that begins here.
    pub fn start(&self, now: i64) -> Option<Resume> {
        let mut resume = None;
        self.change(|state| {
            if !std::mem::replace(&mut state.restored, true) {
                state.upto = now;
                return;
            }
            let mut waiting: HashMap<i64, HashSet<PusherKey>> = HashMap::new();
            for (key, positions) in &state.left_before {
                for at in positions {
                    waiting.entry(*at).or_default().insert(key.clone());
                }
            }
            let first = waiting.keys().min().map_or(i64::MAX, |at| at - 1);
            let from = state.upto.min(first);
            if from < now {
                state.catch_ups.push_back(from);
                resume = Some(Resume {
                    from,
                    upto: state.upto,
                    seen: state.seen.iter().copied().collect(),
                    waiting,
                });
            }
        });
        resume
    }

    /// The worker begins with the event at `at`.
    pub fn begin(&self, at: i64) {
        self.state.lock().open.insert(at);
    }

    /// The event at `at` was dealt with: its notifications are queued, or it has none.
    pub fn done(&self, at: i64) {
        self.change(|state| {
            state.open.remove(&at);
            // What still waits of it has been queued again.
            for positions in state.left_before.values_mut() {
                positions.remove(&at);
            }
            if at > state.upto {
                state.seen.insert(at);
            }
            state.advance();
        });
    }

    /// Events after `from` were not told to the worker; a catch-up goes over them.
    pub fn catch_up_begins(&self, from: i64) {
        self.state.lock().catch_ups.push_back(from);
    }

    /// The first catch-up under way is over: it dealt with everything up to `upto`.
    pub fn catch_up_ends(&self, upto: i64) {
        self.change(|state| {
            state.catch_ups.pop_front();
            state.left_before.clear();
            let upto = upto.min(state.certain());
            if upto > state.upto {
                state.upto = upto;
                state.seen = state.seen.split_off(&(upto + 1));
            }
            state.advance();
        });
    }

    /// A notification of the event at `at` waits for this pusher.
    pub fn queued(&self, key: &PusherKey, at: i64) {
        self.change(|state| {
            state.waiting.entry(key.clone()).or_default().insert(at);
        });
    }

    /// It was delivered, or is not to be any more.
    pub fn delivered(&self, key: &PusherKey, at: i64) {
        self.change(|state| {
            if let Some(positions) = state.waiting.get_mut(key) {
                positions.remove(&at);
                if positions.is_empty() {
                    state.waiting.remove(key);
                }
            }
        });
    }

    /// The server stops and this pusher's gateway fails: its queue is for the next process.
    pub fn give_up(&self, key: &PusherKey) {
        self.change(|state| {
            state.given_up.insert(key.clone());
        });
    }

    /// The server stops and the database is away: the events that are not done are for the next
    /// process.
    pub fn leave_rest(&self) {
        self.change(|state| state.rest_left = true);
    }

    /// Returns when a stopping server has done its writes: when the worker has nothing more to
    /// take after that, it says so with [`Self::all_taken`].
    pub async fn winding_up(&self) {
        let _ = self.winding_up.subscribe().wait_for(|done| *done).await;
    }

    pub fn all_taken(&self) {
        self.change(|state| state.all_taken = true);
    }

    /// For a stopping server, once nothing is written any more: returns when every push was
    /// made, except to gateways that fail.
    pub async fn run_dry(&self) {
        let mut changes = self.changes();
        self.winding_up.send_replace(true);
        while !self.state.lock().idle() {
            if changes.changed().await.is_err() {
                return;
            }
        }
    }

    /// How many notifications are queued or being sent.
    pub fn waiting(&self) -> usize {
        self.state.lock().waiting.values().map(BTreeSet::len).sum()
    }
}

/// How much longer an event that waited over a restart is worth pushing, if it is: by when it
/// came, or by when its sender says to have made it (older history can come at any time).
pub fn time_left(ev: &StoredEvent, now: i64) -> Option<Duration> {
    let made = i64::from(ev.pdu.origin_server_ts().get());
    let age = now.saturating_sub(ev.received_ts.min(made));
    MAX_AGE.checked_sub(Duration::from_millis(u64::try_from(age).unwrap_or(0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(pushkey: &str) -> PusherKey {
        (
            "@a:x.test".try_into().unwrap(),
            "app".to_owned(),
            pushkey.to_owned(),
        )
    }

    /// What a process that is started with the state of `old` at position `now` goes on with.
    fn next(old: &PushProgress, now: i64) -> Option<Resume> {
        let new = PushProgress::default();
        new.restore(&old.snapshot(), now).unwrap();
        new.start(now)
    }

    #[test]
    fn a_first_start_goes_on_from_now() {
        let p = PushProgress::default();
        assert_eq!(p.start(100), None);
        assert_eq!(next(&p, 100), None);
        // An event that came later and that the process never got to.
        let resume = next(&p, 101).unwrap();
        assert_eq!((resume.from, resume.upto), (100, 100));
        assert!(resume.seen.is_empty() && resume.waiting.is_empty());
    }

    #[test]
    fn a_worker_that_begins_anew_goes_on_where_it_was() {
        let p = PushProgress::default();
        p.start(100);
        for at in [101, 102] {
            p.begin(at);
        }
        p.done(102);
        let resume = p.start(103).unwrap();
        assert_eq!((resume.from, resume.upto), (100, 100));
        assert_eq!(resume.seen, HashSet::from([102]));
    }

    #[test]
    fn events_are_done_in_any_order_and_with_gaps() {
        let p = PushProgress::default();
        p.start(100);
        for at in [101, 102, 103] {
            p.begin(at);
        }
        p.done(103);
        p.done(101);
        // 102 is still being worked on; 104 is never told; 105 is done.
        p.done(105);
        let resume = next(&p, 105).unwrap();
        assert_eq!((resume.from, resume.upto), (101, 101));
        assert_eq!(resume.seen, HashSet::from([103, 105]));
        p.done(102);
        let resume = next(&p, 105).unwrap();
        assert_eq!((resume.upto, resume.seen), (103, HashSet::from([105])));
    }

    #[test]
    fn a_queue_that_did_not_run_dry_is_left_for_that_pusher_only() {
        let p = PushProgress::default();
        p.start(100);
        for at in [101, 102] {
            p.begin(at);
            p.queued(&key("slow"), at);
            p.queued(&key("quick"), at);
            p.delivered(&key("quick"), at);
            p.done(at);
        }
        p.delivered(&key("slow"), 101);
        assert_eq!(p.waiting(), 1);
        let resume = next(&p, 102).unwrap();
        assert_eq!((resume.from, resume.upto), (101, 102));
        assert_eq!(
            resume.waiting,
            HashMap::from([(102, HashSet::from([key("slow")]))])
        );
        p.delivered(&key("slow"), 102);
        assert_eq!(next(&p, 102), None);
    }

    #[test]
    fn what_was_left_is_kept_until_the_catch_up_is_over() {
        let old = PushProgress::default();
        old.start(100);
        old.queued(&key("slow"), 101);
        old.done(101);
        let new = PushProgress::default();
        new.restore(&old.snapshot(), 103).unwrap();
        assert!(new.start(103).is_some());
        // Events that come meanwhile do not move the position over the catch-up.
        new.begin(104);
        new.done(104);
        let resume = next(&new, 104).unwrap();
        assert_eq!((resume.from, resume.upto), (100, 101));
        assert_eq!(resume.seen, HashSet::from([104]));
        assert_eq!(resume.waiting.len(), 1);
        new.catch_up_ends(103);
        assert_eq!(next(&new, 104), None);
    }

    #[test]
    fn what_a_catch_up_has_dealt_with_is_not_left_again() {
        let old = PushProgress::default();
        old.start(100);
        for at in [101, 102] {
            old.queued(&key("slow"), at);
            old.done(at);
        }
        let new = PushProgress::default();
        new.restore(&old.snapshot(), 102).unwrap();
        assert!(new.start(102).is_some());
        new.queued(&key("slow"), 101);
        new.done(101);
        new.delivered(&key("slow"), 101);
        // It ends before the catch-up is over.
        let resume = next(&new, 102).unwrap();
        assert_eq!(resume.waiting.keys().collect::<Vec<_>>(), [&102]);
    }

    #[tokio::test]
    async fn a_stop_leaves_what_the_database_did_not_tell() {
        let p = PushProgress::default();
        p.start(100);
        p.begin(101);
        p.begin(102);
        p.done(102);
        p.all_taken();
        p.leave_rest();
        tokio::time::timeout(Duration::from_secs(5), p.run_dry())
            .await
            .unwrap();
        let resume = next(&p, 102).unwrap();
        assert_eq!((resume.from, resume.upto), (100, 100));
        assert_eq!(resume.seen, HashSet::from([102]));
    }

    #[test]
    fn a_catch_up_moves_the_position_up_to_the_oldest_event_under_way() {
        let p = PushProgress::default();
        p.start(100);
        p.catch_up_begins(100);
        p.catch_up_begins(200);
        // One event of the first range is with the live worker.
        p.begin(150);
        p.catch_up_ends(200);
        assert_eq!(next(&p, 300).unwrap().upto, 149);
        p.done(150);
        p.catch_up_ends(300);
        assert_eq!(next(&p, 300), None);
    }

    #[test]
    fn positions_kept_one_by_one_are_bounded() {
        let p = PushProgress::default();
        p.start(0);
        let count = i64::try_from(SEEN_WINDOW).unwrap() + 10;
        for n in 1..=count {
            p.done(n * 2);
        }
        let state = p.state.lock();
        assert_eq!(state.seen.len(), SEEN_WINDOW);
        assert_eq!(state.upto, 20);
    }

    #[test]
    fn a_file_ahead_of_the_database_or_of_another_format_is_not_taken_back() {
        let old = PushProgress::default();
        old.start(100);
        old.done(105);
        let bytes = old.snapshot();
        let new = PushProgress::default();
        assert!(new.restore(&bytes, 104).is_err());
        let mut other: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        other["format"] = serde_json::json!(SNAPSHOT_FORMAT + 1);
        let other = serde_json::to_vec(&other).unwrap();
        assert!(new.restore(&other, 105).is_err());
        assert!(new.restore(b"[]", 105).is_err());
        assert_eq!(new.start(105), None);
        // One that was left behind long ago does not go over everything since.
        let resume = next(&old, 100 + 3 * MOST_RESUMED).unwrap();
        assert_eq!(resume.from, 100 + 2 * MOST_RESUMED);
        assert!(resume.seen.is_empty());
    }

    #[tokio::test]
    async fn a_stop_waits_for_the_pushes_but_not_for_a_failing_gateway() {
        let p = std::sync::Arc::new(PushProgress::default());
        p.start(100);
        p.begin(101);
        let dry = tokio::spawn({
            let p = std::sync::Arc::clone(&p);
            async move { p.run_dry().await }
        });
        p.winding_up().await;
        p.all_taken();
        p.queued(&key("quick"), 101);
        p.queued(&key("dead"), 101);
        p.done(101);
        p.give_up(&key("dead"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!dry.is_finished(), "one is still being sent");
        p.delivered(&key("quick"), 101);
        tokio::time::timeout(Duration::from_secs(5), dry)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(p.waiting(), 1);
        assert!(next(&p, 101).unwrap().waiting[&101].contains(&key("dead")));
    }

    #[test]
    fn snapshot_format_is_current() {
        crate::snapshot_fingerprint::assert_current(
            &[include_str!("push_progress.rs")],
            &["Snapshot", "PusherKey"],
            SNAPSHOT_FORMAT,
            &[(1, "d3bcaf31a3ac7aaa")],
            "SNAPSHOT_FORMAT in push_progress.rs",
        );
    }
}
