//! Which events of this server are certain to be in the queues for the other servers.
//!
//! An event is stored first, and its sender answered; the servers it goes to are looked up and
//! written to the federation outbox after that. A server that ends in between has the event and
//! owes it to the others. So it is kept up to which position of the event stream nothing is
//! owed. The binary saves that ([`FanOuts::snapshot`]), and the next process queues the events
//! after it ([`FanOuts::left_behind`]). An event that goes out twice does no harm: the receiver
//! has it already.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use ruma::{OwnedRoomId, RoomId};
use tokio::sync::watch;

use crate::{Error, Result};

/// The version of the format [`FanOuts::snapshot`] writes. Bump it whenever what the file holds
/// changes shape or meaning; a file of another version is not taken back. The test
/// `snapshot_format_is_current` fails until this and its fingerprint change together.
pub const SNAPSHOT_FORMAT: u32 = 1;

/// How far back in the event stream the next process looks at most. What a crash leaves is among
/// the last few events; this is for a file that was left behind long ago.
const MOST_RESUMED: i64 = 50_000;

/// How long an event waits for those before it in its room to be queued. One of them that the
/// database refused is tried again within that time.
const TURN_WITHIN: Duration = Duration::from_secs(10);

/// How long the deletion of a room waits for the events of the room to be queued.
const ROOM_WITHIN: Duration = Duration::from_secs(30);

#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    format: u32,
    /// Every event of this server up to this stream position is in the queues.
    upto: i64,
}

/// See the module.
#[derive(Clone, Debug, Default)]
pub struct FanOuts {
    inner: Arc<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    state: parking_lot::Mutex<State>,
    /// Changes with every change to the state.
    changed: watch::Sender<()>,
}

#[derive(Debug, Default)]
struct State {
    /// The position of the newest event of this server that this process knows of.
    newest: i64,
    /// The events that are being stored or queued, in the order they began: `newest` at that
    /// time, which their own position is above, and their room.
    open: BTreeMap<u64, (i64, Option<OwnedRoomId>)>,
    begun: u64,
    /// What the previous process left, until somebody takes it on.
    left: Option<LeftBehind>,
}

/// The events of this server after `from` may not be in the queues: the previous process did not
/// get to say so.
#[derive(Debug)]
pub struct LeftBehind {
    pub from: i64,
    /// Held until they are.
    pub fan_out: FanOut,
}

/// An event on its way into the queues, from before it is stored until this is dropped.
#[derive(Debug)]
pub struct FanOut {
    owner: FanOuts,
    number: u64,
}

impl FanOut {
    /// The event was stored at this position.
    pub fn stored(&self, at: i64) {
        let mut state = self.owner.inner.state.lock();
        state.newest = state.newest.max(at);
    }

    /// Returns when the events of the same room that were stored before this one are in the
    /// queues, or have taken too long. A server that gets an event before those it builds on
    /// asks for them, and refuses it when the room has been deleted here in the meantime.
    pub async fn turn(&self) {
        let mut changes = self.owner.changes();
        let earlier = async {
            while self.is_after_another() {
                if changes.changed().await.is_err() {
                    return;
                }
            }
        };
        if tokio::time::timeout(TURN_WITHIN, earlier).await.is_err() {
            tracing::warn!(
                "an event goes to the other servers before one that was stored before it: that one takes too long"
            );
        }
    }

    fn is_after_another(&self) -> bool {
        let state = self.owner.inner.state.lock();
        let Some((_, Some(room))) = state.open.get(&self.number) else {
            return false;
        };
        let mut before = state.open.range(..self.number);
        before.any(|(_, (_, other))| other.as_ref() == Some(room))
    }
}

impl Drop for FanOut {
    fn drop(&mut self) {
        self.owner.inner.state.lock().open.remove(&self.number);
        self.owner.inner.changed.send_replace(());
    }
}

impl FanOuts {
    /// An event of this server is about to be stored, in this room.
    #[must_use = "the event counts as queued when this is dropped"]
    pub fn begin(&self, room_id: &RoomId) -> FanOut {
        self.open(None, Some(room_id.to_owned()))
    }

    fn open(&self, from: Option<i64>, room: Option<OwnedRoomId>) -> FanOut {
        let mut state = self.inner.state.lock();
        state.begun += 1;
        let number = state.begun;
        let from = from.unwrap_or(state.newest);
        state.open.insert(number, (from, room));
        FanOut {
            owner: self.clone(),
            number,
        }
    }

    /// Says so every time the state has changed.
    pub fn changes(&self) -> watch::Receiver<()> {
        self.inner.changed.subscribe()
    }

    /// The state as it stands, for [`Self::start`] in the next process.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        let state = self.inner.state.lock();
        let open = state.open.values().map(|(from, _)| *from).min();
        let snapshot = Snapshot {
            format: SNAPSHOT_FORMAT,
            upto: open.unwrap_or(state.newest),
        };
        serde_json::to_vec(&snapshot).unwrap_or_default()
    }

    /// The server starts, with the event stream at `now`. `saved` is what the previous process
    /// saved with [`Self::snapshot`]. Without it nothing is known to be owed, and only what
    /// comes from here on is kept track of: not all events there are would have to go out.
    ///
    /// # Errors
    ///
    /// When it is unreadable, of another format, or ahead of the database (which is then older
    /// than the file); it goes on as without it.
    pub fn start(&self, saved: Option<&[u8]>, now: i64) -> std::result::Result<(), String> {
        self.inner.state.lock().newest = now;
        let Some(saved) = saved else {
            return Ok(());
        };
        let snapshot: Snapshot =
            serde_json::from_slice(saved).map_err(|e| format!("unreadable: {e}"))?;
        if snapshot.format != SNAPSHOT_FORMAT {
            return Err(format!(
                "format {} where this build reads {SNAPSHOT_FORMAT}",
                snapshot.format
            ));
        }
        if snapshot.upto > now {
            return Err("the saved position is ahead of the database".into());
        }
        if snapshot.upto < now {
            let from = snapshot.upto.max(now.saturating_sub(MOST_RESUMED));
            let fan_out = self.open(Some(from), None);
            self.inner.state.lock().left = Some(LeftBehind { from, fan_out });
        }
        Ok(())
    }

    /// What the previous process left, for the one who queues it. A server without federation
    /// takes it too, and has nothing to queue.
    pub fn left_behind(&self) -> Option<LeftBehind> {
        self.inner.state.lock().left.take()
    }

    /// Returns when nothing that is stored of this room, so far, is still to be queued.
    ///
    /// # Errors
    ///
    /// When that takes too long: the database fails.
    pub async fn room_done(&self, room_id: &RoomId) -> Result<()> {
        let mut changes = self.changes();
        let last = self.inner.state.lock().begun;
        let deadline = Instant::now() + ROOM_WITHIN;
        while self.busy_with(room_id, last) {
            let left = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(left, changes.changed()).await {
                Ok(Ok(())) => {}
                _ => {
                    return Err(Error::internal(
                        "The room's last events could not be queued for the other servers in time. Try again later.",
                    ));
                }
            }
        }
        Ok(())
    }

    fn busy_with(&self, room_id: &RoomId, last: u64) -> bool {
        let state = self.inner.state.lock();
        // What the previous process left can be of any room.
        let mut open = state.open.range(..=last).map(|(_, (_, room))| room);
        open.any(|room| room.as_deref().is_none_or(|room| room == room_id))
    }
}

#[cfg(test)]
mod tests {
    use ruma::room_id;

    use super::*;

    /// Where a process goes on that starts with the state of `old`, the stream being at `now`.
    fn next(old: &FanOuts, now: i64) -> Option<i64> {
        let new = FanOuts::default();
        new.start(Some(&old.snapshot()), now).unwrap();
        new.left_behind().map(|left| left.from)
    }

    #[test]
    fn a_first_start_owes_nothing() {
        let fan_outs = FanOuts::default();
        fan_outs.start(None, 100).unwrap();
        assert!(fan_outs.left_behind().is_none());
        assert_eq!(next(&fan_outs, 100), None);
        // Something was stored after that, and the process ended before it could say so.
        assert_eq!(next(&fan_outs, 101), Some(100));
    }

    #[test]
    fn nothing_after_an_event_that_is_not_queued_yet_is_certain() {
        let room = room_id!("!a:x.test");
        let fan_outs = FanOuts::default();
        fan_outs.start(None, 100).unwrap();
        let slow = fan_outs.begin(room);
        let quick = fan_outs.begin(room);
        // The other one is stored first, and queued first.
        quick.stored(102);
        drop(quick);
        assert_eq!(next(&fan_outs, 102), Some(100));
        let later = fan_outs.begin(room);
        slow.stored(101);
        drop(slow);
        assert_eq!(next(&fan_outs, 103), Some(102));
        // One that is not stored after all holds up nothing.
        drop(later);
        assert_eq!(next(&fan_outs, 102), None);
    }

    #[test]
    fn what_a_process_did_not_get_to_is_left_for_the_one_after_it() {
        let old = FanOuts::default();
        old.start(None, 100).unwrap();
        let new = FanOuts::default();
        new.start(Some(&old.snapshot()), 105).unwrap();
        let event = new.begin(room_id!("!a:x.test"));
        event.stored(106);
        drop(event);
        assert_eq!(next(&new, 106), Some(100), "nobody took it on");
        let left = new.left_behind().unwrap();
        assert_eq!(next(&new, 106), Some(100), "and then it is being queued");
        drop(left);
        assert_eq!(next(&new, 106), None);
    }

    #[test]
    fn a_file_ahead_of_the_database_or_of_another_format_is_not_taken_back() {
        let old = FanOuts::default();
        old.start(None, 100).unwrap();
        let start = |saved: &[u8], now| FanOuts::default().start(Some(saved), now);
        assert!(start(&old.snapshot(), 99).is_err());
        assert!(start(b"{}", 100).is_err());
        let other = serde_json::json!({ "format": SNAPSHOT_FORMAT + 1, "upto": 1 });
        assert!(start(&serde_json::to_vec(&other).unwrap(), 100).is_err());
        // One that was left behind long ago does not go over everything since.
        assert_eq!(
            next(&old, 100 + 3 * MOST_RESUMED),
            Some(100 + 2 * MOST_RESUMED)
        );
    }

    #[tokio::test]
    async fn a_room_is_done_when_its_own_events_are_queued() {
        let (a, b) = (room_id!("!a:x.test"), room_id!("!b:x.test"));
        let fan_outs = FanOuts::default();
        let of_a = fan_outs.begin(a);
        let _of_b = fan_outs.begin(b);
        let done = tokio::spawn({
            let fan_outs = fan_outs.clone();
            async move { fan_outs.room_done(a).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!done.is_finished());
        // One that begins later is not waited for.
        let _later = fan_outs.begin(a);
        drop(of_a);
        tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn the_events_of_a_room_are_queued_in_the_order_they_were_stored() {
        let (a, b) = (room_id!("!a:x.test"), room_id!("!b:x.test"));
        let fan_outs = FanOuts::default();
        let first = fan_outs.begin(a);
        let of_b = fan_outs.begin(b);
        let (second, third) = (fan_outs.begin(a), fan_outs.begin(a));
        let at_once = Duration::from_millis(10);
        let waits = async |of: &FanOut| tokio::time::timeout(at_once, of.turn()).await.is_err();
        assert!(!waits(&first).await && !waits(&of_b).await);
        assert!(waits(&second).await && waits(&third).await);
        // One that is not stored after all does not end the wait for the one before it.
        drop(second);
        assert!(waits(&third).await);
        drop(first);
        assert!(!waits(&third).await);
        // One that hangs holds up the others for a while only.
        let start = tokio::time::Instant::now();
        let (fourth, fifth) = (fan_outs.begin(a), fan_outs.begin(a));
        tokio::join!(fourth.turn(), fifth.turn());
        assert_eq!(start.elapsed().as_secs(), TURN_WITHIN.as_secs());
    }

    #[test]
    fn snapshot_format_is_current() {
        crate::snapshot_fingerprint::assert_current(
            &[include_str!("fan_out.rs")],
            &["Snapshot"],
            SNAPSHOT_FORMAT,
            &[(1, "afa39288787b58e5")],
            "SNAPSHOT_FORMAT in fan_out.rs",
        );
    }
}
