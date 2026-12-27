//! The contexts of the rooms that were last written to, kept for the next local event in each.
//!
//! A kept context is the room's for as long as the room has the tips that were read with it:
//! every event that is taken into the room moves them. What changes a room and leaves its tips
//! as they are (a redaction of an old event, an invitation to a room that this server is not in)
//! has the context forgotten once it is stored. A context that was being read or written with
//! at that moment is not kept afterwards.

use std::{
    hash::{BuildHasher, RandomState},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use lru::LruCache;
use ruma::{OwnedRoomId, RoomId};

use super::pipeline::RoomContext;

/// How many contexts are kept.
const MAX_ROOMS: usize = 256;

/// How many state events the kept contexts have together, so that a few very large rooms cannot
/// pin hundreds of megabytes. A room with more than half of it is not kept.
const MAX_STATE_ENTRIES: usize = 200_000;

/// Over how many numbers the rooms are spread that count how often a context was forgotten. Rooms
/// that share one only have a context read once more than they need.
const COUNTERS: usize = 1024;

#[derive(Debug)]
pub(crate) struct RoomContexts(Mutex<Contexts>);

#[derive(Debug)]
struct Contexts {
    kept: LruCache<OwnedRoomId, Arc<RoomContext>>,
    /// How often a context was forgotten, of the rooms whose ID has the number's place as hash.
    forgotten: Box<[u64; COUNTERS]>,
    hasher: RandomState,
}

impl Default for RoomContexts {
    fn default() -> Self {
        let rooms = NonZeroUsize::new(MAX_ROOMS).unwrap_or(NonZeroUsize::MIN);
        Self(Mutex::new(Contexts {
            kept: LruCache::new(rooms),
            forgotten: Box::new([0; COUNTERS]),
            hasher: RandomState::new(),
        }))
    }
}

impl RoomContexts {
    fn lock(&self) -> MutexGuard<'_, Contexts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self, room_id: &RoomId) -> Option<Arc<RoomContext>> {
        self.lock().kept.get(room_id).cloned()
    }

    /// A number that is another one once the room's context is forgotten. For a new context it is
    /// asked before anything of the room is read, and goes with it as
    /// [`RoomContext::forgotten_before`].
    pub(crate) fn times_forgotten(&self, room_id: &RoomId) -> u64 {
        *self.lock().counter(room_id)
    }

    /// Keeps the context, unless the room's was forgotten after this one was read.
    pub(crate) fn keep(&self, ctx: &RoomContext) {
        if ctx.state.len() > MAX_STATE_ENTRIES / 2 {
            return;
        }
        let ctx = Arc::new(ctx.clone());
        let mut contexts = self.lock();
        if *contexts.counter(&ctx.room_id) != ctx.forgotten_before {
            return;
        }
        contexts.kept.put(ctx.room_id.clone(), ctx);
        let mut total: usize = contexts.kept.iter().map(|(_, ctx)| ctx.state.len()).sum();
        while total > MAX_STATE_ENTRIES {
            match contexts.kept.pop_lru() {
                Some((_, ctx)) => total = total.saturating_sub(ctx.state.len()),
                None => break,
            }
        }
    }

    pub(crate) fn forget(&self, room_id: &RoomId) {
        let mut contexts = self.lock();
        contexts.kept.pop(room_id);
        *contexts.counter(room_id) += 1;
    }
}

impl Contexts {
    fn counter(&mut self, room_id: &RoomId) -> &mut u64 {
        let place = self.hasher.hash_one(room_id) % COUNTERS as u64;
        &mut self.forgotten[usize::try_from(place).unwrap_or_default()]
    }
}

#[cfg(test)]
mod tests {
    use asaroton_core::room_version;
    use ruma::{RoomId, RoomVersionId, room_id};

    use super::{RoomContext, RoomContexts};

    fn read(contexts: &RoomContexts, room_id: &RoomId) -> RoomContext {
        RoomContext {
            room_id: room_id.to_owned(),
            version: RoomVersionId::V11,
            rules: room_version::rules(&RoomVersionId::V11).unwrap(),
            state: std::collections::HashMap::new(),
            state_group: None,
            extremities: Vec::new(),
            prev_refs: Vec::new(),
            next_depth: 1,
            unreferenced: Vec::new(),
            brought_in: asaroton_store::StateDelta::new(),
            forgotten_before: contexts.times_forgotten(room_id),
        }
    }

    #[test]
    fn what_was_read_before_the_room_was_forgotten_is_not_kept() {
        let contexts = RoomContexts::default();
        let room = room_id!("!one:x");
        // One that has a number of its own.
        let other = (0..100)
            .map(|n| RoomId::parse(format!("!other{n}:x")).unwrap())
            .find(|other| {
                let mut contexts = contexts.lock();
                std::ptr::from_ref(contexts.counter(room))
                    != std::ptr::from_ref(contexts.counter(other))
            })
            .unwrap();
        let kept = |room_id: &RoomId| contexts.get(room_id).is_some();
        let (before, elsewhere) = (read(&contexts, room), read(&contexts, &other));
        contexts.keep(&before);
        assert!(kept(room));

        contexts.forget(room);
        assert!(!kept(room));
        contexts.keep(&before);
        assert!(!kept(room));
        contexts.keep(&elsewhere);
        assert!(kept(&other));

        contexts.keep(&read(&contexts, room));
        assert!(kept(room) && kept(&other));
    }
}
