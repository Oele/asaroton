//! Which members a session that loads them lazily was given, so that a sync leaves out the ones
//! the client has.
//!
//! This is kept in memory and only ever saves traffic: whatever is not known here is sent
//! again, which the Client-Server API allows. It must never be thought known by mistake, as
//! the client then shows a sender without a name. So what an answer carried counts only once
//! the client comes back with that answer's token; a lost answer, an older token (a client
//! that starts again from its last save) or a second sync loop starts from nothing.
//!
//! The same is kept of the unread counts that a client was told whose filter hides events, so
//! that a hidden event that does not change them makes no answer.

use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
};

use asaroton_store::StoredEvent;
use ruma::{OwnedDeviceId, OwnedRoomId, OwnedUserId, RoomId};

use super::{RoomSync, SyncRequest, SyncResult, SyncToken, member_of};

/// How many sessions are remembered; the longest quiet ones are forgotten first.
const MOST_SESSIONS: NonZeroUsize = NonZeroUsize::new(5_000).unwrap();

/// How many members are remembered per session, at some 32 bytes each. A session that gets
/// more starts from nothing.
const MOST_MEMBERS: usize = 2_000;

/// The event that was given per member of a room, and the counts per room, all as hashes.
type Members = HashMap<u64, u64>;

/// One sync loop: a session with one filter.
type Loop = (OwnedUserId, OwnedDeviceId, u64);

#[derive(Debug, Default)]
struct Given {
    /// The token the client came with last, and what it had by then.
    token: Option<SyncToken>,
    members: Arc<Members>,
    /// The token of the answer to that, and what it adds.
    next: Option<(SyncToken, Members)>,
}

#[derive(Debug)]
pub(crate) struct MembersGiven {
    keys: RandomState,
    loops: Mutex<lru::LruCache<Loop, Given>>,
}

impl Default for MembersGiven {
    fn default() -> Self {
        Self {
            keys: RandomState::new(),
            loops: Mutex::new(lru::LruCache::new(MOST_SESSIONS)),
        }
    }
}

/// The members a client has as of the token it came with.
#[derive(Debug, Default)]
pub(super) struct KnownMembers {
    keys: RandomState,
    members: Arc<Members>,
}

impl KnownMembers {
    /// Whether the client has this very member event as its latest of that member.
    pub(super) fn has(&self, ev: &StoredEvent) -> bool {
        self.has_event(
            ev.pdu.room_id(),
            ev.pdu.state_key().unwrap_or_default(),
            ev.pdu.event_id().as_str(),
        )
    }

    /// Whether the client was told these unread counts of the room last.
    pub(super) fn has_counts(&self, room_id: &RoomId, room: &RoomSync) -> bool {
        let (key, counts) = told_counts(&self.keys, room_id, room);
        self.members.get(&key) == Some(&counts)
    }

    fn has_event(&self, room: &RoomId, member: &str, event: &str) -> bool {
        self.members.get(&self.keys.hash_one((room, member))) == Some(&self.keys.hash_one(event))
    }
}

/// The key and value under which a room's unread counts are kept.
fn told_counts(keys: &RandomState, room_id: &RoomId, room: &RoomSync) -> (u64, u64) {
    let counts = (
        room.unread_notifications,
        room.unread_highlights,
        &room.unread_threads,
    );
    (keys.hash_one(("counts", room_id)), keys.hash_one(counts))
}

fn leaves_out_members(req: &SyncRequest) -> bool {
    req.filter.lazy_load_members && !req.filter.include_redundant_members
}

impl MembersGiven {
    /// The loop a request belongs to, if there is something to remember of it.
    fn of(&self, req: &SyncRequest) -> Option<Loop> {
        if !leaves_out_members(req) && !req.filter.hides_events() {
            return None;
        }
        let device = req.device_id.clone()?;
        Some((req.user_id.clone(), device, self.keys.hash_one(&req.filter)))
    }

    /// What the client of this request has.
    pub(super) fn known(&self, req: &SyncRequest) -> KnownMembers {
        let members = match (self.of(req), req.since) {
            (Some(of), Some(since)) => self.come_back(&of, since),
            _ => Arc::default(),
        };
        KnownMembers {
            keys: self.keys.clone(),
            members,
        }
    }

    /// Remembers what an answer gives, until the client shows that it has it.
    pub(super) fn answered(&self, req: &SyncRequest, answer: &SyncResult) {
        let Some(of) = self.of(req) else {
            return;
        };
        let mut given = Members::new();
        if leaves_out_members(req) {
            for (room_id, room) in answer.join.iter().chain(&answer.leave) {
                for ev in given_members(room) {
                    given.insert(
                        self.keys
                            .hash_one((&**room_id, ev.pdu.state_key().unwrap_or_default())),
                        self.keys.hash_one(ev.pdu.event_id().as_str()),
                    );
                }
            }
        }
        if req.filter.hides_events() {
            let told = |(id, room): (&OwnedRoomId, &RoomSync)| told_counts(&self.keys, id, room);
            given.extend(answer.join.iter().map(told));
        }
        self.give(of, req.since, answer.next_batch, given);
    }

    fn come_back(&self, of: &Loop, since: SyncToken) -> Arc<Members> {
        let mut loops = self.loops.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(given) = loops.get_mut(of) else {
            return Arc::default();
        };
        if let Some((_, added)) = given.next.take_if(|(token, _)| *token == since) {
            if given.members.len() + added.len() > MOST_MEMBERS {
                given.members = Arc::default();
            }
            Arc::make_mut(&mut given.members).extend(added);
            given.token = Some(since);
        } else if given.token != Some(since) {
            loops.pop(of);
            return Arc::default();
        }
        given.members.clone()
    }

    fn give(&self, of: Loop, since: Option<SyncToken>, token: SyncToken, mut added: Members) {
        // The next request would not tell whether this answer arrived.
        if since == Some(token) {
            return;
        }
        if added.len() > MOST_MEMBERS {
            added = Members::new();
        }
        let mut loops = self.loops.lock().unwrap_or_else(PoisonError::into_inner);
        let given = loops.get_or_insert_mut(of, Given::default);
        // Two answers with the same token: the client may have got either.
        if let Some((_, other)) = given.next.take_if(|(t, _)| *t == token) {
            let before = &given.members;
            added.retain(|k, event| other.get(k).or_else(|| before.get(k)) == Some(event));
        }
        if since.is_none() || given.token != since {
            given.token = since;
            given.members = Arc::default();
        }
        given.next = Some((token, added));
    }
}

/// The member events a room's part of an answer carries, the latest of each member last.
fn given_members(room: &RoomSync) -> impl Iterator<Item = &StoredEvent> {
    // With `state_after` the client takes no state from the timeline.
    let timeline = room.state_after.is_none().then_some(&room.timeline);
    room.state_after
        .iter()
        .flatten()
        .chain(&room.state)
        .chain(timeline.into_iter().flatten())
        .filter(|ev| member_of(ev).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(events: i64) -> SyncToken {
        SyncToken {
            events,
            ..SyncToken::default()
        }
    }

    fn sync_loop(filter: u64) -> Loop {
        (
            OwnedUserId::try_from("@alice:one.test").unwrap(),
            OwnedDeviceId::from("PHONE"),
            filter,
        )
    }

    fn members(of: &[(u64, u64)]) -> Members {
        of.iter().copied().collect()
    }

    #[test]
    fn an_answer_counts_when_the_client_comes_back_with_its_token() {
        let given = MembersGiven::default();
        let of = sync_loop(1);
        given.give(of.clone(), None, at(10), members(&[(1, 100)]));
        assert_eq!(*given.come_back(&of, at(10)), members(&[(1, 100)]));
        given.give(
            of.clone(),
            Some(at(10)),
            at(11),
            members(&[(1, 101), (2, 200)]),
        );
        // The answer was lost: the client asks again from the same token.
        assert_eq!(*given.come_back(&of, at(10)), members(&[(1, 100)]));
        given.give(of.clone(), Some(at(10)), at(12), members(&[(2, 200)]));
        assert_eq!(
            *given.come_back(&of, at(12)),
            members(&[(1, 100), (2, 200)])
        );
        // Another loop of the same session is another matter.
        assert!(given.come_back(&sync_loop(2), at(12)).is_empty());
    }

    #[test]
    fn an_unexpected_token_starts_from_nothing() {
        let given = MembersGiven::default();
        let of = sync_loop(1);
        given.give(of.clone(), None, at(10), members(&[(1, 100)]));
        assert_eq!(given.come_back(&of, at(10)).len(), 1);
        given.give(of.clone(), Some(at(10)), at(11), members(&[(2, 200)]));
        assert_eq!(given.come_back(&of, at(11)).len(), 2);
        // The client starts again from what it saved before the last answer.
        assert!(given.come_back(&of, at(10)).is_empty());
        given.give(of.clone(), Some(at(10)), at(12), members(&[(3, 300)]));
        assert_eq!(*given.come_back(&of, at(12)), members(&[(3, 300)]));
        // And so does a new first sync.
        given.give(of.clone(), None, at(13), members(&[(4, 400)]));
        assert_eq!(*given.come_back(&of, at(13)), members(&[(4, 400)]));
    }

    #[test]
    fn a_token_that_stands_for_two_answers_stands_for_what_both_gave() {
        let given = MembersGiven::default();
        let of = sync_loop(1);
        given.give(
            of.clone(),
            None,
            at(10),
            members(&[(1, 100), (2, 200), (3, 300)]),
        );
        given.give(
            of.clone(),
            Some(at(5)),
            at(10),
            members(&[(1, 100), (2, 201)]),
        );
        assert_eq!(*given.come_back(&of, at(10)), members(&[(1, 100)]));
        // What the client had before the first of them counts for it as well.
        given.give(of.clone(), Some(at(10)), at(12), members(&[]));
        given.give(of.clone(), None, at(12), members(&[(1, 100), (5, 500)]));
        assert_eq!(*given.come_back(&of, at(12)), members(&[(1, 100)]));
        given.give(of.clone(), None, at(10), members(&[(1, 100)]));
        assert_eq!(*given.come_back(&of, at(10)), members(&[(1, 100)]));
        // An answer that does not move the token cannot be told from none.
        given.give(of.clone(), Some(at(10)), at(10), members(&[(4, 400)]));
        assert_eq!(*given.come_back(&of, at(10)), members(&[(1, 100)]));
    }

    #[test]
    fn a_session_with_too_many_members_starts_from_nothing() {
        let given = MembersGiven::default();
        let of = sync_loop(1);
        let many = |from: u64, n: usize| (from..).take(n).map(|k| (k, k)).collect::<Members>();
        given.give(of.clone(), None, at(1), many(0, MOST_MEMBERS + 1));
        assert!(given.come_back(&of, at(1)).is_empty());
        given.give(of.clone(), Some(at(1)), at(2), many(0, MOST_MEMBERS));
        assert_eq!(given.come_back(&of, at(2)).len(), MOST_MEMBERS);
        given.give(of.clone(), Some(at(2)), at(3), many(9_000, 5));
        assert_eq!(*given.come_back(&of, at(3)), many(9_000, 5));
    }
    #[test]
    fn counts_are_known_once_the_client_comes_back_and_only_with_a_filter_that_hides_events() {
        let given = MembersGiven::default();
        let room_id = ruma::room_id!("!r:one.test");
        let unread = |n: u64| RoomSync {
            unread_notifications: n,
            ..RoomSync::default()
        };
        let request = |timeline_limit: usize, since: Option<i64>| SyncRequest {
            user_id: OwnedUserId::try_from("@alice:one.test").unwrap(),
            device_id: Some(OwnedDeviceId::from("PHONE")),
            since: since.map(at),
            timeout: std::time::Duration::ZERO,
            full_state: false,
            filter: crate::sync::SyncFilter {
                timeline_limit,
                ..crate::sync::SyncFilter::default()
            },
            set_presence: ruma::presence::PresenceState::Offline,
            use_state_after: false,
        };
        let answer = |token: i64, n: u64| SyncResult {
            next_batch: at(token),
            join: [(room_id.to_owned(), unread(n))].into(),
            ..SyncResult::default()
        };
        given.answered(&request(0, None), &answer(10, 1));
        let known = given.known(&request(0, Some(10)));
        assert!(known.has_counts(room_id, &unread(1)));
        assert!(!known.has_counts(room_id, &unread(2)));
        assert!(!known.has_counts(ruma::room_id!("!other:one.test"), &unread(1)));
        // This answer is lost: the client still has the counts from before.
        given.answered(&request(0, Some(10)), &answer(11, 2));
        let known = given.known(&request(0, Some(10)));
        assert!(known.has_counts(room_id, &unread(1)));
        // A client that is shown every event is not remembered.
        given.answered(&request(5, None), &answer(10, 1));
        let known = given.known(&request(5, Some(10)));
        assert!(!known.has_counts(room_id, &unread(1)));
    }
}
