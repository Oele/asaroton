//! Events as the store has them, kept in memory so that the auth rules and state resolution can
//! look them up as they go. What is not here is read from the store.
//!
//! An event can change there: a redaction takes most of its content away, one that was rejected
//! passes its checks later on, it gains a signature. So only what was read from the store goes in,
//! by way of a [`Reading`], and whoever writes an event has it taken out ([`EventCache::forget`]),
//! as does who deletes events ([`EventCache::forget_room`]): what is here is in the store.
//! What an event looked like when it came in is not what counts: a redaction may have been here
//! before it, and one that was here already keeps the row it had.

use std::{
    hash::{BuildHasher, RandomState},
    sync::atomic::{AtomicU32, AtomicUsize, Ordering},
};

use asaroton_core::{Pdu, canonical::memory_of};
use dashmap::DashMap;
use ruma::{EventId, OwnedEventId, RoomId};

/// With more events than this the cache is emptied when it is looked after.
const MOST_EVENTS: usize = 50_000;
/// After this much was put in, the cache is looked through.
const LOOK_AFTER: usize = 64 * 1024 * 1024;
/// What the events may take in memory before those that take over [`BULKY_EVENT`] go: an ordinary
/// event takes some 5 KB.
const MOST_MEMORY: usize = 512 * 1024 * 1024;
const BULKY_EVENT: usize = 256 * 1024;

/// Over how many numbers the events are spread that count how often one was written. Events that
/// share one are only read from the store once more than they need.
const COUNTERS: usize = 1024;

#[derive(Debug)]
pub(crate) struct EventCache {
    events: DashMap<OwnedEventId, Pdu>,
    /// What went in since the cache was last looked through, in memory.
    added: AtomicUsize,
    /// How often an event was written, of those whose ID has the number's place as hash.
    written: Box<[AtomicU32]>,
    hasher: RandomState,
}

impl Default for EventCache {
    fn default() -> Self {
        Self {
            events: DashMap::new(),
            added: AtomicUsize::new(0),
            written: (0..COUNTERS).map(|_| AtomicU32::new(0)).collect(),
            hasher: RandomState::new(),
        }
    }
}

impl EventCache {
    pub(crate) fn get(&self, id: &EventId) -> Option<Pdu> {
        self.events.get(id).map(|event| event.clone())
    }

    pub(crate) fn holds(&self, id: &EventId) -> bool {
        self.events.contains_key(id)
    }

    /// To be called before events are read from the store, which go in through it.
    pub(crate) fn reading(&self) -> Reading<'_> {
        let written = self.written.iter();
        Reading {
            cache: self,
            written: written.map(|n| n.load(Ordering::SeqCst)).collect(),
        }
    }

    /// The event was written, or may have been: it is read anew.
    pub(crate) fn forget(&self, id: &EventId) {
        self.written[self.counter(id)].fetch_add(1, Ordering::SeqCst);
        self.events.remove(id);
    }

    /// Events of the room were deleted. Which ones is not asked: all are read anew.
    pub(crate) fn forget_room(&self, room_id: &RoomId) {
        for written in &self.written {
            written.fetch_add(1, Ordering::SeqCst);
        }
        self.events.retain(|_, event| event.room_id() != room_id);
    }

    /// To be called now and then, so that the cache stays within its bounds.
    pub(crate) fn look_after(&self) {
        if self.events.len() > MOST_EVENTS {
            self.events.clear();
        }
        self.trim();
    }

    /// Takes out the events that are large in memory when the cache holds too much.
    fn trim(&self) {
        self.added.store(0, Ordering::Relaxed);
        let held: usize = self.events.iter().map(|event| memory_of(event.raw())).sum();
        if held > MOST_MEMORY {
            (self.events).retain(|_, event| memory_of(event.raw()) <= BULKY_EVENT);
        }
    }

    fn counter(&self, id: &EventId) -> usize {
        let place = self.hasher.hash_one(id) % COUNTERS as u64;
        usize::try_from(place).unwrap_or_default()
    }
}

/// Events on their way from the store to the cache.
pub(crate) struct Reading<'a> {
    cache: &'a EventCache,
    /// How often the events had been written before this began to read.
    written: Vec<u32>,
}

impl Reading<'_> {
    pub(crate) fn cache(&self) -> &EventCache {
        self.cache
    }

    /// Puts in an event that was read. One that was written since then stays out: this may be
    /// what it was before.
    pub(crate) fn keep(&self, event: &Pdu) {
        let cache = self.cache;
        let counter = cache.counter(event.event_id());
        {
            // With the entry in hand: a write that is not counted yet has still to take it out.
            let entry = cache.events.entry(event.event_id().to_owned());
            if cache.written[counter].load(Ordering::SeqCst) != self.written[counter] {
                return;
            }
            entry.insert(event.clone());
        }
        let memory = memory_of(event.raw());
        let added = cache.added.fetch_add(memory, Ordering::Relaxed) + memory;
        if added > LOOK_AFTER {
            cache.trim();
        }
    }
}

#[cfg(test)]
mod tests {
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use ruma::{RoomId, RoomVersionId, room_id, server_name, user_id};
    use serde_json::json;

    use super::{EventCache, Pdu};

    fn message(room: &RoomId, body: &str) -> Pdu {
        PduBuilder::new(user_id!("@a:x").to_owned(), "m.room.message")
            .room_id(room.to_owned())
            .content(&json!({ "body": body }))
            .unwrap()
            .build(
                &room_version::rules(&RoomVersionId::V11).unwrap(),
                &SigningKey::generate("t").unwrap(),
                server_name!("x"),
            )
            .unwrap()
    }

    #[test]
    fn what_was_read_before_an_event_was_written_is_not_kept() {
        let cache = EventCache::default();
        let room = room_id!("!r:x");
        let event = message(room, "one");
        // One that has a number of its own.
        let other = (0..100)
            .map(|n| message(room, &n.to_string()))
            .find(|other| cache.counter(other.event_id()) != cache.counter(event.event_id()))
            .unwrap();
        let before = cache.reading();
        before.keep(&event);
        assert!(cache.holds(event.event_id()));

        cache.forget(event.event_id());
        assert!(cache.get(event.event_id()).is_none());
        before.keep(&event);
        assert!(!cache.holds(event.event_id()));
        before.keep(&other);
        assert!(cache.holds(other.event_id()));

        cache.reading().keep(&event);
        assert_eq!(cache.get(event.event_id()), Some(event));
    }

    #[test]
    fn a_room_is_forgotten_with_what_was_read_of_it_before() {
        let cache = EventCache::default();
        let event = message(room_id!("!r:x"), "one");
        let other = message(room_id!("!other:x"), "one");
        let before = cache.reading();
        before.keep(&event);
        before.keep(&other);
        cache.forget_room(event.room_id());
        before.keep(&event);
        assert!(!cache.holds(event.event_id()));
        assert!(cache.holds(other.event_id()));
    }
}
