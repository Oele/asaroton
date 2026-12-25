//! `GET /notifications`: the events a user was notified about, newest first, worked out from the
//! rooms' history and the push rules as they are now. Nothing is stored for it, so it also has
//! what came before a rule was changed, which the spec allows ("has been, or would have been").

use std::collections::{BinaryHeap, HashMap, VecDeque};

use asaroton_store::{Direction, StoredEvent, StreamOrdering};
use ruma::{
    OwnedRoomId, UserId,
    events::room::member::MembershipState,
    push::{Action, PushConditionRoomCtx, Ruleset},
};

use crate::{Result, Services, notifications::ReadMarks};

/// How many events one request looks at. A user whose rules let little through gets a short or
/// empty page with a token, and goes on from there. Events that were read ahead do not count, so
/// that every request gets as far in a user's many rooms as in a few.
const MOST_SCANNED: usize = 2000;

/// How many events of a room are read at a time: few at first, as most rooms give only their
/// newest, and more once a room turns out to be where the events are.
const FIRST_PAGE: usize = 10;
const PAGE: usize = 100;

/// An event a user is notified about.
#[derive(Debug)]
pub struct Notified {
    pub event: StoredEvent,
    pub actions: Vec<Action>,
    /// A read receipt of the user covers it.
    pub read: bool,
}

/// One room of the user, read from its newest event back.
struct Room {
    /// Newest first, all older than what was given out.
    ahead: VecDeque<StoredEvent>,
    /// How many to read next.
    page: usize,
    /// Where the user first came to the room, once that has been looked up.
    first: Option<StreamOrdering>,
    rules: Option<(Ruleset, PushConditionRoomCtx)>,
}

impl Services {
    /// The events `user` is notified about that came before `before`, at most `limit`, and the
    /// position to go on from when there may be more.
    pub async fn notified_events(
        &self,
        user: &UserId,
        before: Option<StreamOrdering>,
        limit: usize,
        highlights_only: bool,
    ) -> Result<(Vec<Notified>, Option<StreamOrdering>)> {
        let ignored = self.ignored_users(user).await?;
        let mut marks: HashMap<OwnedRoomId, ReadMarks> = HashMap::new();
        for (room, thread, pos) in self.store.user_read_positions(user).await? {
            marks.entry(room).or_default().add(thread.as_deref(), pos);
        }
        let joined = self.store.rooms_for_user(user, "join").await?;
        let below = before.unwrap_or(self.store.stream_positions().await?.events + 1);
        // The rooms by where their next event is, or can be at most, so that they are read in
        // the order of the whole server and no further back than needed.
        let mut heads: BinaryHeap<(StreamOrdering, OwnedRoomId)> = self
            .store
            .latest_stream_orderings(&joined, None)
            .await?
            .into_iter()
            .map(|(room, newest)| (newest.min(below - 1), room))
            .collect();
        let mut rooms: HashMap<OwnedRoomId, Room> = HashMap::new();
        let mut found = Vec::new();
        let mut scanned = 0;
        // The last event that was looked at. The next request goes on from there and not from the
        // next head, which can still be a guess that lies too high.
        let mut reached = below;
        while let Some((at, room_id)) = heads.pop() {
            if at < 1 {
                continue;
            }
            if found.len() >= limit || scanned >= MOST_SCANNED {
                return Ok((found, Some(reached)));
            }
            let room = rooms.entry(room_id.clone()).or_insert_with(|| Room {
                ahead: VecDeque::new(),
                page: FIRST_PAGE,
                first: None,
                rules: None,
            });
            if room.first.is_some_and(|first| at < first) {
                continue;
            }
            if room.ahead.is_empty() {
                let page = self
                    .store
                    .room_events_in_range(
                        &room_id,
                        at + 1,
                        Some(1),
                        Direction::Backwards,
                        room.page,
                    )
                    .await?;
                room.page = PAGE;
                room.ahead = page.into();
            }
            if room.ahead.front().is_some_and(|ev| ev.stream_ordering < at) {
                // Its next event is older than was thought: another room may come first.
                heads.push((room.ahead[0].stream_ordering, room_id));
                continue;
            }
            let Some(event) = room.ahead.pop_front() else {
                continue;
            };
            scanned += 1;
            reached = event.stream_ordering;
            heads.push((event.stream_ordering - 1, room_id.clone()));
            if event.redacted || event.pdu.sender() == user || ignored.contains(event.pdu.sender())
            {
                continue;
            }
            if room.rules.is_none() {
                room.rules = Some(self.push_rule_context(&room_id, user).await?);
            }
            let Some((ruleset, context)) = &room.rules else {
                continue;
            };
            let Some((actions, highlight)) =
                crate::notifications::notifying_actions(ruleset, context, &event).await
            else {
                continue;
            };
            if highlights_only && !highlight {
                continue;
            }
            let membership = self.membership_at(&event, user).await?;
            if membership != Some(MembershipState::Join) {
                // No membership at all: this is probably from before the user first came to the
                // room, and then nothing older is for them either.
                if membership.is_none() && room.first.is_none() {
                    let rooms = std::slice::from_ref(&room_id);
                    let first = self.store.first_member_positions(user, rooms).await?;
                    room.first = Some(first.get(&room_id).copied().unwrap_or(1));
                }
                continue;
            }
            found.push(Notified {
                read: marks
                    .get(&room_id)
                    .is_some_and(|marks| marks.covers(&event)),
                event,
                actions,
            });
        }
        Ok((found, None))
    }
}
