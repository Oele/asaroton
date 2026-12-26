//! Walks through spaces that clients have not finished: what `next_batch` of `/hierarchy` stands
//! for.
//!
//! They are kept here, and not in the token: the rooms that wait and those that were seen are
//! soon too much for the address of a request. What is kept is bounded for each user and in
//! all, so that a client can take its time over the next page.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    time::{Duration, Instant},
};

use asaroton_auth::{Sweep, token::generate_session_id};
use parking_lot::Mutex;
use ruma::{OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, UserId};
use serde_json::Value;

use crate::spaces::RemoteHierarchy;

/// How long the token of a page can be used.
const LIFE: Duration = Duration::from_hours(24);
/// The most that is kept for one user, and for all. Counted in bytes, roughly.
const MOST_OF_USER: usize = 12 * 1024 * 1024;
const MOST: usize = 96 * 1024 * 1024;
/// The most rooms that wait in a walk, and the most of what is known of them already, in the
/// same measure. Rooms beyond that are not listed, or asked for again.
const MOST_WAITING: usize = 4 * 1024 * 1024;
const MOST_HEARD: usize = 4 * 1024 * 1024;
/// The most servers that are remembered for a room.
const MOST_VIA: usize = 10;

/// A room still to be visited.
#[derive(Clone, Debug)]
pub(crate) struct Pending {
    pub room: OwnedRoomId,
    pub depth: usize,
    pub via: Vec<OwnedServerName>,
}

impl Pending {
    fn weight(&self) -> usize {
        let via: usize = self.via.iter().map(|s| s.as_str().len() + 16).sum();
        // The room is remembered as seen afterwards.
        2 * self.room.as_str().len() + via + 128
    }
}

/// What other servers said of a room that is not listed yet.
#[derive(Clone, Debug)]
struct Heard {
    /// Its summary and children. `None`: nobody had something to say.
    told: Option<(Value, Vec<Value>)>,
    /// They were asked for this room. Otherwise it is what the server of a space said of a
    /// room in it: without the children.
    asked: bool,
    weight: usize,
}

impl Heard {
    fn new(told: Option<(Value, Vec<Value>)>, asked: bool) -> Self {
        // More than it is as text, for the way it is kept.
        let of = |value: &Value| 3 * value.to_string().len();
        let weight = told.as_ref().map_or(0, |(summary, children)| {
            of(summary) + children.iter().map(of).sum::<usize>()
        });
        Self {
            told,
            asked,
            weight: weight + 256,
        }
    }

    fn is_space(&self) -> bool {
        (self.told.as_ref()).is_some_and(|(summary, _)| summary["room_type"] == "m.space")
    }
}

/// A walk through a space, depth first.
#[derive(Clone, Debug)]
pub(crate) struct Walk {
    pub root: OwnedRoomId,
    pub suggested_only: bool,
    pub max_depth: Option<usize>,
    /// Servers that took their time and gave no answer. They are not asked again.
    pub silent: BTreeSet<OwnedServerName>,
    queue: VecDeque<Pending>,
    seen: BTreeSet<OwnedRoomId>,
    heard: HashMap<OwnedRoomId, Heard>,
    waiting_weight: usize,
}

impl Walk {
    pub(crate) fn new(root: OwnedRoomId, suggested_only: bool, max_depth: Option<usize>) -> Self {
        let start = Pending {
            room: root.clone(),
            depth: 0,
            via: Vec::new(),
        };
        Self {
            root,
            suggested_only,
            max_depth,
            silent: BTreeSet::new(),
            queue: VecDeque::from([start]),
            seen: BTreeSet::new(),
            heard: HashMap::new(),
            waiting_weight: 0,
        }
    }

    /// The room that comes next.
    pub(crate) fn next_room(&mut self) -> Option<Pending> {
        while let Some(next) = self.queue.front() {
            if !self.seen.contains(&next.room) {
                return Some(next.clone());
            }
            self.queue.pop_front();
        }
        None
    }

    /// The rooms that come next, as far as they are known, and what comes after them.
    pub(crate) fn upcoming(&self) -> impl Iterator<Item = &Pending> {
        let unseen = |next: &&Pending| !self.seen.contains(&next.room);
        self.queue.iter().filter(unseen)
    }

    /// Goes on past the room that came next.
    pub(crate) fn passed(&mut self) {
        if let Some(next) = self.queue.pop_front() {
            self.seen.insert(next.room);
        }
    }

    /// The children of the room that was passed last come before what was waiting already.
    pub(crate) fn visit_first(&mut self, children: Vec<Pending>) {
        let mut accepted = Vec::new();
        for mut child in children {
            child.via.truncate(MOST_VIA);
            self.waiting_weight += child.weight();
            if self.waiting_weight > MOST_WAITING {
                tracing::debug!(root = %self.root, "a space is too large to be listed whole");
                break;
            }
            accepted.push(child);
        }
        for child in accepted.into_iter().rev() {
            self.queue.push_front(child);
        }
    }

    /// Whether other servers have to be asked before `room` can be listed.
    pub(crate) fn has_to_ask(&self, room: &RoomId) -> bool {
        (self.heard.get(room)).is_none_or(|heard| !heard.asked && heard.is_space())
    }

    /// Takes in the answer to a question for `room`.
    pub(crate) fn hear(&mut self, room: OwnedRoomId, answer: Option<RemoteHierarchy>) {
        let Some(answer) = answer else {
            // What the server of the space said still holds.
            let told = self.heard.remove(&room).and_then(|heard| heard.told);
            self.heard.insert(room, Heard::new(told, true));
            return;
        };
        let links: BTreeSet<_> = (answer.children_state.iter())
            .filter_map(|link| link["state_key"].as_str())
            .collect();
        let mut room_left = MOST_HEARD.saturating_sub(self.heard_weight());
        for (child, summary) in answer.children {
            let heard = Heard::new(Some((summary, Vec::new())), false);
            if heard.weight <= room_left
                && links.contains(child.as_str())
                && !self.seen.contains(&child)
                && !self.heard.contains_key(&child)
            {
                room_left -= heard.weight;
                self.heard.insert(child, heard);
            }
        }
        let told = Some((answer.room, answer.children_state));
        self.heard.insert(room, Heard::new(told, true));
    }

    /// What was said of `room`, which is listed now: its summary and children.
    pub(crate) fn take_heard(&mut self, room: &RoomId) -> Option<(Value, Vec<Value>)> {
        self.heard.remove(room)?.told
    }

    fn heard_weight(&self) -> usize {
        self.heard.values().map(|heard| heard.weight).sum()
    }

    /// Forgets the largest answers when all together are too much. They are asked for again.
    fn trim(&mut self) {
        let mut left = self.heard_weight();
        while left > MOST_HEARD
            && let Some((room, weight)) = (self.heard.iter())
                .map(|(room, heard)| (room.clone(), heard.weight))
                .max_by_key(|(_, weight)| *weight)
        {
            self.heard.remove(&room);
            left -= weight;
        }
    }

    fn weight(&self) -> usize {
        self.waiting_weight.min(MOST_WAITING) + self.heard_weight() + 1024
    }
}

/// A walk as it was at the end of a page.
struct Kept {
    user: OwnedUserId,
    walk: Walk,
    /// The token of the page before, which the client used to get this one.
    before: Option<String>,
    weight: usize,
    at: Instant,
}

/// The walks that are kept, by token.
#[derive(Default)]
pub(crate) struct Walks {
    kept: Mutex<HashMap<String, Kept>>,
    sweep: Sweep,
}

impl Walks {
    /// The walk of `user` through `root` that goes on at `token`.
    pub(crate) fn at(&self, user: &UserId, root: &RoomId, token: &str) -> Option<Walk> {
        let now = Instant::now();
        let mut all = self.kept.lock();
        let kept = all.get_mut(token)?;
        if kept.user != user || kept.walk.root != root || !kept.is_alive(now) {
            return None;
        }
        kept.at = now;
        Some(kept.walk.clone())
    }

    /// Keeps a walk of `user` that has come this far from `before`, and gives the token to go on
    /// with. `before` stays good, for a client that did not get this answer. The one before that
    /// was used, so that nobody waits for it any more.
    pub(crate) fn keep(&self, user: &UserId, mut walk: Walk, before: Option<&str>) -> String {
        walk.trim();
        let token = generate_session_id();
        let new = Kept {
            user: user.to_owned(),
            weight: walk.weight(),
            walk,
            before: before.map(str::to_owned),
            at: Instant::now(),
        };
        let mut all = self.kept.lock();
        if self.sweep.is_due() {
            all.retain(|_, kept| kept.is_alive(new.at));
        }
        let used = before.and_then(|token| all.get(token)?.before.clone());
        if let Some(used) = used {
            all.remove(&used);
        }
        all.insert(token.clone(), new);
        make_room(&mut all, &token);
        token
    }
}

impl Kept {
    fn is_alive(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.at) < LIFE
    }
}

/// Lets go of the oldest walks of those who have too much, and then of who has most, but never of
/// `newest`.
fn make_room(all: &mut HashMap<String, Kept>, newest: &str) {
    loop {
        let mut by_user: HashMap<&UserId, usize> = HashMap::new();
        for kept in all.values() {
            *by_user.entry(&kept.user).or_default() += kept.weight;
        }
        let total: usize = by_user.values().sum();
        let Some((user, most)) = by_user.into_iter().max_by_key(|(_, weight)| *weight) else {
            return;
        };
        if most <= MOST_OF_USER && total <= MOST {
            return;
        }
        let oldest = (all.iter())
            .filter(|(token, kept)| kept.user == user && token.as_str() != newest)
            .min_by_key(|(_, kept)| kept.at)
            .map(|(token, _)| token.clone());
        let Some(oldest) = oldest else {
            return;
        };
        all.remove(&oldest);
    }
}

#[cfg(test)]
mod tests {
    use ruma::{owned_room_id, room_id, user_id};
    use serde_json::json;

    use super::*;

    fn root() -> &'static RoomId {
        room_id!("!root:here")
    }

    fn pending(room: &str) -> Pending {
        Pending {
            room: OwnedRoomId::try_from(room).unwrap(),
            depth: 1,
            via: Vec::new(),
        }
    }

    fn walk() -> Walk {
        Walk::new(root().to_owned(), false, None)
    }

    #[test]
    fn children_come_first_and_every_room_once() {
        let mut walk = walk();
        let mut order = Vec::new();
        while let Some(next) = walk.next_room() {
            walk.passed();
            walk.visit_first(match next.room.as_str() {
                "!root:here" => vec![pending("!a:here"), pending("!b:here"), pending("!c:here")],
                "!b:here" => vec![
                    pending("!d:here"),
                    pending("!root:here"),
                    pending("!c:here"),
                ],
                _ => Vec::new(),
            });
            order.push(next.room.to_string());
        }
        assert_eq!(
            order.join(" "),
            "!root:here !a:here !b:here !d:here !c:here"
        );
    }

    #[test]
    fn a_token_is_for_one_user_and_room_and_can_be_used_again() {
        let (alice, bob) = (user_id!("@alice:here"), user_id!("@bob:here"));
        let walks = Walks::default();
        let first = walks.keep(alice, walk(), None);
        assert!(walks.at(alice, root(), &first).is_some());
        assert!(walks.at(alice, root(), &first).is_some());
        assert!(walks.at(bob, root(), &first).is_none());
        assert!(walks.at(alice, room_id!("!other:here"), &first).is_none());
        assert!(walks.at(alice, root(), "another").is_none());

        // Two pages on, the client has used the second token, and so has the answer to the first.
        let second = walks.keep(alice, walk(), Some(&first));
        assert!(walks.at(alice, root(), &first).is_some());
        let third = walks.keep(alice, walk(), Some(&second));
        assert!(walks.at(alice, root(), &first).is_none());
        assert!(walks.at(alice, root(), &second).is_some());
        assert!(walks.at(alice, root(), &third).is_some());
    }

    #[test]
    fn what_is_kept_is_bounded() {
        let large = || {
            let mut walk = walk();
            let rooms = (0..100_000).map(|n| pending(&format!("!room{n}:somewhere.example")));
            walk.visit_first(rooms.collect());
            walk
        };
        assert!(large().upcoming().count() < 50_000);
        assert!(large().weight() < 2 * MOST_WAITING);

        let walks = Walks::default();
        let small = walks.keep(user_id!("@small:here"), walk(), None);
        for n in 0..40 {
            let user = OwnedUserId::try_from(format!("@large{}:here", n % 10)).unwrap();
            let token = walks.keep(&user, large(), None);
            assert!(walks.at(&user, root(), &token).is_some());
        }
        let weight = |user: &str| -> usize {
            let all = walks.kept.lock();
            let of_user = all
                .values()
                .filter(|kept| kept.user.as_str().starts_with(user));
            of_user.map(|kept| kept.weight).sum()
        };
        assert!(weight("@large1:") <= MOST_OF_USER);
        assert!(weight("@") <= MOST);
        assert!(walks.at(user_id!("@small:here"), root(), &small).is_some());
    }

    #[test]
    fn what_a_space_says_of_its_rooms_is_enough_unless_they_are_spaces() {
        let of = |rooms: &[&str]| RemoteHierarchy {
            room: json!({ "room_type": "m.space" }),
            children_state: rooms.iter().map(|r| json!({ "state_key": r })).collect(),
            children: vec![
                (owned_room_id!("!a:there"), json!({ "name": "a" })),
                (
                    owned_room_id!("!b:there"),
                    json!({ "room_type": "m.space" }),
                ),
                (owned_room_id!("!c:there"), json!({ "name": "not in it" })),
            ],
        };
        let mut walk = walk();
        walk.hear(root().to_owned(), Some(of(&["!a:there", "!b:there"])));
        let asks: Vec<_> = ["!root:here", "!a:there", "!b:there", "!c:there"]
            .into_iter()
            .filter(|room| walk.has_to_ask(&OwnedRoomId::try_from(*room).unwrap()))
            .collect();
        assert_eq!(asks, ["!b:there", "!c:there"]);
        // Nobody tells more about that space: what was said of it still holds.
        walk.hear(owned_room_id!("!b:there"), None);
        assert!(!walk.has_to_ask(room_id!("!b:there")));
        let told = walk.take_heard(room_id!("!b:there"));
        assert_eq!(told, Some((json!({ "room_type": "m.space" }), Vec::new())));
        walk.hear(owned_room_id!("!c:there"), None);
        assert!(!walk.has_to_ask(room_id!("!c:there")));
        assert_eq!(walk.take_heard(room_id!("!c:there")), None);
    }
}
