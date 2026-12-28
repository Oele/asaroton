//! Event relations: `/relations`, `/threads` and bundled aggregations.

use std::collections::HashSet;

use asaroton_core::Pdu;
use asaroton_store::{Direction, RelationRow, StoredEvent, ThreadSummary};
use ruma::{CanonicalJsonObject, EventId, OwnedEventId, OwnedUserId, RoomId, UserId};
use serde_json::{Value, json};

use super::timeline::{Place, Sight, StreamToken};
use crate::{
    Error, Result, Services,
    erasure::{ErasureCheck, Moment, Viewer},
};

/// A page of related events.
#[derive(Debug)]
pub struct RelationsPage {
    pub events: Vec<StoredEvent>,
    pub next_batch: Option<StreamToken>,
    pub prev_batch: Option<StreamToken>,
}

/// An event in client format with what `unsigned` says about it at `now`: its `age`, and for
/// a sticky event that has not expired yet the time it stays sticky (MSC4354), under the name
/// that goes with its marker. Every client-facing rendering of a stored event starts here.
pub fn client_json(ev: &StoredEvent, now: i64) -> Value {
    let mut v = ev.pdu.to_client_json();
    let origin_ts = i64::try_from(u64::from(ev.pdu.origin_server_ts().0)).unwrap_or(0);
    if let Some(u) = v.as_object_mut().and_then(|o| {
        o.entry("unsigned")
            .or_insert_with(|| json!({}))
            .as_object_mut()
    }) {
        u.insert("age".into(), json!(now.saturating_sub(origin_ts)));
        if let Some((sticky, left)) = sticky_left(ev, now) {
            u.insert(sticky.marker.remaining_key().into(), json!(left));
        }
    }
    v
}

/// For a sticky event (MSC4354) that has not expired at `now`: its stickiness and the
/// milliseconds it has left. A state event or a soft-failed one is never sticky.
pub fn sticky_left(ev: &StoredEvent, now: i64) -> Option<(asaroton_core::sticky::Sticky, i64)> {
    if ev.pdu.state_key().is_some() || ev.soft_failed || ev.pdu.rejected() {
        return None;
    }
    let sticky = asaroton_core::sticky::Sticky::of_canonical(ev.pdu.raw())?;
    let origin_ts = i64::try_from(u64::from(ev.pdu.origin_server_ts().0)).unwrap_or(0);
    let left = sticky.expires_at(origin_ts, ev.received_ts) - now;
    (left > 0).then_some((sticky, left))
}

/// The state event that a state event replaced.
#[derive(Clone)]
struct PrevState {
    content: Value,
    sender: ruma::OwnedUserId,
    sent: Moment,
    event_id: ruma::OwnedEventId,
}

impl PrevState {
    /// `None` if the content cannot be read.
    fn of(ev: &StoredEvent) -> Option<Self> {
        Some(Self {
            content: serde_json::from_str(ev.pdu.content().get()).ok()?,
            sender: ev.pdu.sender().to_owned(),
            sent: Moment::of(ev),
            event_id: ev.event_id().to_owned(),
        })
    }
}

/// The event that this one annotates, and with which key. A state event is left out: it takes the
/// place of the one before it, also where both have the same key.
fn annotation(pdu: &Pdu) -> Option<(&EventId, &str)> {
    if pdu.is_state() {
        return None;
    }
    let target = relation_of_type(pdu, "m.annotation")?;
    Some((target, relation(pdu)?.get("key")?.as_str()?))
}

fn relation(pdu: &Pdu) -> Option<&CanonicalJsonObject> {
    let content = pdu.raw().get("content")?.as_object()?;
    content.get("m.relates_to")?.as_object()
}

/// The event that this one relates to, if it does so in this way.
fn relation_of_type<'a>(pdu: &'a Pdu, rel_type: &str) -> Option<&'a EventId> {
    let relation = relation(pdu)?;
    let text = |field: &str| relation.get(field)?.as_str();
    // The store cannot look for a NUL character, and has no relation to an ID with one.
    let target = text("event_id").filter(|id| !id.contains('\0'))?;
    if text("rel_type")? != rel_type {
        return None;
    }
    <&EventId>::try_from(target).ok()
}

impl Services {
    /// Refuses an event of one of our users who has annotated the same event already, with the
    /// same type and key. The caller holds the room's lock: of two at once, one is the second.
    pub(super) async fn refuse_second_annotation(&self, pdu: &Pdu) -> Result<()> {
        let Some((target, key)) = annotation(pdu) else {
            return Ok(());
        };
        let event_type = pdu.event_type().to_string();
        let keys = self
            .store
            .annotation_keys(pdu.room_id(), target, &event_type, pdu.sender())
            .await?;
        if keys.iter().any(|there| there == key) {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::DuplicateAnnotation,
                http::StatusCode::BAD_REQUEST,
                "You have already annotated this event with this key.",
            ));
        }
        Ok(())
    }

    /// Refuses an event of one of our users in a thread on an event that is itself the child of
    /// another. A plain reply is not: it has no `rel_type`.
    pub(super) async fn refuse_nested_thread(&self, pdu: &Pdu) -> Result<()> {
        let Some(root) = relation_of_type(pdu, "m.thread") else {
            return Ok(());
        };
        let root = self.store.get_event(root).await?;
        let nested = root.is_some_and(|root| {
            root.pdu.room_id() == pdu.room_id()
                && relation(&root.pdu).is_some_and(|its| its.contains_key("rel_type"))
        });
        if nested {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Unknown,
                http::StatusCode::BAD_REQUEST,
                "A thread cannot start from an event that relates to another.",
            ));
        }
        Ok(())
    }

    /// Events relating to `event_id`, paged by stream token.
    #[allow(clippy::too_many_arguments)]
    pub async fn relations(
        &self,
        room_id: &RoomId,
        user: &UserId,
        event_id: &EventId,
        rel_type: Option<&str>,
        event_type: Option<&str>,
        recurse: bool,
        from: Option<StreamToken>,
        to: Option<StreamToken>,
        direction: Direction,
        limit: usize,
    ) -> Result<RelationsPage> {
        // The target must exist in this room and be visible.
        let target = self.get_room_event(room_id, user, event_id).await?;
        if !self.event_visible_to(&target, user).await? {
            return Err(Error::not_found("This event is unavailable."));
        }
        let limit = limit.clamp(1, 1000);
        // Tokens are positions after an event (see `Services::messages`).
        let (from_pos, to_pos) = match direction {
            Direction::Backwards => (from.map(|t| t.0 + 1), to.map(|t| t.0 + 1)),
            Direction::Forwards => (from.map(|t| t.0), to.map(|t| t.0)),
        };
        let events = self
            .store
            .relations(
                room_id, event_id, rel_type, event_type, recurse, from_pos, to_pos, direction,
                limit,
            )
            .await?;
        let next_batch = if events.len() < limit {
            None
        } else {
            events.last().map(|e| match direction {
                Direction::Backwards => StreamToken(e.stream_ordering - 1),
                Direction::Forwards => StreamToken(e.stream_ordering),
            })
        };
        let prev_batch = from;
        // After the tokens, which follow the store's page as it was.
        let events = self.filter_visible(user, events).await?;
        Ok(RelationsPage {
            events,
            next_batch,
            prev_batch,
        })
    }

    /// Whether a receipt can be for `event_id` and `thread` in the room. An event that is not
    /// stored is taken: a receipt from another server can come before it. The thread is the main
    /// timeline or one that has a reply here, as one receipt is kept for each thread that is
    /// named. So a receipt from another server that comes before the first reply of its thread
    /// is left out; the reader's next one there makes up for it.
    pub async fn is_place_for_receipt(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        thread: Option<&str>,
    ) -> Result<bool> {
        let event_id = event_id.to_owned();
        let rooms = self
            .store
            .rooms_of_events(std::slice::from_ref(&event_id))
            .await?;
        if rooms.iter().any(|(_, room)| room != room_id) {
            return Ok(false);
        }
        let Some(root) = thread.filter(|thread| *thread != "main") else {
            return Ok(true);
        };
        let Ok(root) = <&EventId>::try_from(root) else {
            return Ok(false);
        };
        // An event is in the thread that it names, also when there is nothing to be seen of that
        // thread here: it counts as unread there.
        if let Some(event) = self.store.get_event(&event_id).await?
            && event.read_thread_root().is_some_and(|own| own == root)
        {
            return Ok(true);
        }
        let direction = Direction::Backwards;
        let replies = self
            .store
            .relations(
                room_id,
                root,
                Some("m.thread"),
                None,
                false,
                None,
                None,
                direction,
                1,
            )
            .await?;
        Ok(!replies.is_empty())
    }

    /// Thread roots in a room, most recently active first.
    pub async fn threads(
        &self,
        room_id: &RoomId,
        user: &UserId,
        participated_only: bool,
        from: Option<StreamToken>,
        limit: usize,
    ) -> Result<(Vec<ThreadSummary>, Option<StreamToken>)> {
        if !self.can_read_room(room_id, user).await? {
            return Err(Error::forbidden("You are not allowed to read this room."));
        }
        let limit = limit.clamp(1, 1000);
        let threads = self
            .store
            .threads(
                room_id,
                participated_only.then_some(user),
                from.map(|t| t.0),
                limit,
            )
            .await?;
        let next = if threads.len() < limit {
            None
        } else {
            threads
                .last()
                .map(|t| StreamToken(t.latest_stream_ordering))
        };
        let ignored = self.ignored_users(user).await?;
        let mut sight = Sight::default();
        let mut shown = Vec::with_capacity(threads.len());
        for thread in threads {
            if !super::timeline::sent_by_ignored(&thread.root, &ignored)
                && self.in_sight(&thread.root, user, &mut sight).await?
            {
                shown.push(thread);
            }
        }
        Ok((shown, next))
    }

    /// The `unsigned.m.relations` bundle for an event, if it has any relations, as `erasure`'s
    /// viewer is to get it.
    async fn bundled_aggregations(
        &self,
        ev: &StoredEvent,
        user: Option<&UserId>,
        erasure: &mut ErasureCheck<'_>,
    ) -> Result<Option<Value>> {
        let rows = self.store.relation_summary(ev.event_id()).await?;
        let ignored = self.ignored_by(user, !rows.is_empty()).await?;
        self.aggregations_from_rows(ev, rows, user, &ignored, erasure, &mut Sight::default())
            .await
    }

    /// The users that `user` ignores, as far as there is anything to leave out.
    async fn ignored_by(
        &self,
        user: Option<&UserId>,
        any_relations: bool,
    ) -> Result<HashSet<OwnedUserId>> {
        match user {
            Some(user) if any_relations => self.ignored_users(user).await,
            _ => Ok(HashSet::new()),
        }
    }

    /// The first of `rows` whose event `user` may see. The newest come first: what a member may
    /// not see is mostly older than what they may, and for who left the room it is all newer.
    async fn first_in_sight(
        &self,
        rows: impl Iterator<Item = &RelationRow>,
        user: Option<&UserId>,
        sight: &mut Sight,
    ) -> Result<Option<StoredEvent>> {
        /// How many are tried. Further back it is as if there were none.
        const MOST_TRIED: usize = 50;
        for row in rows.take(MOST_TRIED) {
            let Some(event) = self.store.get_event(&row.event_id).await? else {
                continue;
            };
            let shown = match user {
                Some(user) => self.in_sight(&event, user, sight).await?,
                None => true,
            };
            if shown {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// Those of `rows`, the relations to an event of the room from the oldest on, that are a
    /// reply in a thread or a reference and whose event `user` may see. `None`: all of them.
    async fn replies_in_sight(
        &self,
        room_id: &RoomId,
        rows: &[RelationRow],
        user: Option<&UserId>,
        sight: &mut Sight,
    ) -> Result<Option<HashSet<OwnedEventId>>> {
        /// How many states of the room are looked up. What is further back is left out.
        const MOST_STATES: usize = 200;
        let wanted = |r: &&RelationRow| r.rel_type == "m.thread" || r.rel_type == "m.reference";
        let Some(user) = user else {
            return Ok(None);
        };
        if !rows.iter().any(|r| wanted(&r)) {
            return Ok(None);
        }
        let room = self.room_in_sight(room_id, user, sight).await?;
        if room.sees_all {
            return Ok(None);
        }
        let mut looked_up = 0;
        let mut shown = HashSet::new();
        for row in rows.iter().rev().filter(wanted) {
            // What came in since they joined was as good as always said while they were there,
            // and for a count that is enough.
            let since_joined = room.joined_at.is_some_and(|at| row.stream_ordering > at);
            let seen = match row.state_group {
                _ if since_joined => true,
                Some(group) if looked_up < MOST_STATES || sight.knows(group) => {
                    looked_up += usize::from(!sight.knows(group));
                    let joined_after = room.joined_after(Place {
                        stream_ordering: row.stream_ordering,
                        depth: row.depth,
                    });
                    self.state_in_sight(group, joined_after, user, sight)
                        .await?
                }
                _ => false,
            };
            if seen {
                shown.insert(row.event_id.clone());
            }
        }
        Ok(Some(shown))
    }

    /// m.replace: the latest of the edits in `rows` by the original sender, of the same type. Not
    /// for a redacted event, whose edits would show what the redaction took away (also a copy
    /// redacted for an erased account: the edits are that account's too).
    async fn latest_edit(
        &self,
        ev: &StoredEvent,
        rows: &[RelationRow],
        user: Option<&UserId>,
        sight: &mut Sight,
    ) -> Result<Option<StoredEvent>> {
        if ev.redacted {
            return Ok(None);
        }
        let mut edits: Vec<&RelationRow> = rows
            .iter()
            .filter(|r| {
                r.rel_type == "m.replace"
                    && r.sender == ev.pdu.sender()
                    && r.event_type == ev.pdu.event_type().to_string()
            })
            .collect();
        edits.sort_by(|a, b| {
            a.origin_server_ts
                .cmp(&b.origin_server_ts)
                .then_with(|| a.event_id.cmp(&b.event_id))
        });
        self.first_in_sight(edits.iter().rev().copied(), user, sight)
            .await
    }

    /// `bundled_aggregations` from relation rows already fetched. Events of the users that `user`
    /// has `ignored` are not in it.
    async fn aggregations_from_rows(
        &self,
        ev: &StoredEvent,
        mut rows: Vec<RelationRow>,
        user: Option<&UserId>,
        ignored: &HashSet<OwnedUserId>,
        erasure: &mut ErasureCheck<'_>,
        sight: &mut Sight,
    ) -> Result<Option<Value>> {
        rows.retain(|r| !ignored.contains(&r.sender));
        if rows.is_empty() {
            return Ok(None);
        }
        let mut out = serde_json::Map::new();

        if let Some(edit) = self.latest_edit(ev, &rows, user, sight).await? {
            out.insert("m.replace".into(), self.client_event_plain(&edit));
        }

        let known = self
            .replies_in_sight(ev.pdu.room_id(), &rows, user, sight)
            .await?;
        let is_known =
            |r: &&RelationRow| known.as_ref().is_none_or(|ids| ids.contains(&r.event_id));
        let shown = |rel_type: &'static str| {
            let of_type = rows.iter().filter(move |r| r.rel_type == rel_type);
            of_type.filter(is_known)
        };

        // m.thread: summary of the thread rooted here.
        // Its text goes along, so for the latest one the time it came in is not enough: another
        // server can send something late that was said before the user joined.
        let latest = self
            .first_in_sight(shown("m.thread").rev(), user, sight)
            .await?;
        if let Some(latest_ev) = latest {
            let latest_ev = match erasure.copy_of(self, &latest_ev).await? {
                Some(copy) => copy,
                None => latest_ev,
            };
            let mut latest_json = self.client_event_plain(&latest_ev);
            let of_latest = self.store.relation_summary(latest_ev.event_id()).await?;
            if let Some(edit) = self
                .latest_edit(&latest_ev, &of_latest, user, sight)
                .await?
                && let Some(u) = latest_json
                    .as_object_mut()
                    .and_then(|o| o.get_mut("unsigned"))
                    .and_then(Value::as_object_mut)
            {
                let edit = json!({ "m.replace": self.client_event_plain(&edit) });
                u.insert("m.relations".into(), edit);
            }
            let mut thread = rows.iter().filter(|r| r.rel_type == "m.thread");
            let participated =
                user.is_some_and(|u| u == ev.pdu.sender() || thread.any(|r| r.sender == u));
            out.insert(
                "m.thread".into(),
                json!({
                    "latest_event": latest_json,
                    "count": shown("m.thread").count(),
                    "current_user_participated": participated,
                }),
            );
        }

        // m.reference: the IDs of referencing events.
        let refs: Vec<Value> = shown("m.reference")
            .map(|r| json!({ "event_id": r.event_id }))
            .collect();
        if !refs.is_empty() {
            out.insert("m.reference".into(), json!({ "chunk": refs }));
        }

        Ok(if out.is_empty() {
            None
        } else {
            Some(Value::Object(out))
        })
    }

    /// Client-format JSON with `unsigned.age`, without aggregations.
    pub fn client_event_plain(&self, ev: &StoredEvent) -> Value {
        client_json(ev, asaroton_store::now_ts())
    }

    /// Client-format JSON with `unsigned.age` and bundled aggregations, as `user` is to get it
    /// (an erased account's event may be a redacted copy, see [`crate::erasure`]).
    pub async fn client_event(&self, ev: &StoredEvent, user: Option<&UserId>) -> Result<Value> {
        let mut erasure = self.erasure_check(user.map(Viewer::User)).await?;
        let copy = erasure.copy_of(self, ev).await?;
        let ev = copy.as_ref().unwrap_or(ev);
        let mut v = self.client_event_plain(ev);
        if let Some(agg) = self.bundled_aggregations(ev, user, &mut erasure).await?
            && let Some(u) = v
                .as_object_mut()
                .and_then(|o| o.get_mut("unsigned"))
                .and_then(Value::as_object_mut)
        {
            u.insert("m.relations".into(), agg);
        }
        Ok(v)
    }

    /// `client_event` for a batch, with `unsigned.prev_content` and `unsigned.membership`.
    pub async fn client_events(
        &self,
        events: &[StoredEvent],
        user: Option<&UserId>,
    ) -> Result<Vec<Value>> {
        let mut erasure = self.erasure_check(user.map(Viewer::User)).await?;
        let copies;
        let events = if erasure.concerns(events) {
            copies = erasure.copies(self, events.to_vec()).await?;
            &copies[..]
        } else {
            events
        };
        let mut out = Vec::with_capacity(events.len());
        // One relations query for the whole batch.
        let ids: Vec<ruma::OwnedEventId> = events.iter().map(|e| e.event_id().to_owned()).collect();
        let mut summaries = self.store.relation_summaries(&ids).await?;
        let ignored = self.ignored_by(user, !summaries.is_empty()).await?;
        let mut sight = Sight::default();
        for e in events {
            let mut v = self.client_event_plain(e);
            let rows = summaries.remove(e.event_id()).unwrap_or_default();
            if let Some(agg) = self
                .aggregations_from_rows(e, rows, user, &ignored, &mut erasure, &mut sight)
                .await?
                && let Some(u) = v
                    .as_object_mut()
                    .and_then(|o| o.get_mut("unsigned"))
                    .and_then(Value::as_object_mut)
            {
                u.insert("m.relations".into(), agg);
            }
            out.push(v);
        }
        // `prev_content`: within a contiguous slice of one room, the previous content of a
        // state key is what the slice set it to last before the event; only the oldest
        // occurrence of each key needs the state before the slice, one lookup for them all.
        // The slice can come oldest first (`/sync`, `/messages` forwards) or newest first (a
        // `/messages` page backwards, which took one lookup per state event: seconds for a page
        // of call memberships under load); it is walked oldest first either way.
        let count = events.len();
        let one_room = events
            .windows(2)
            .all(|w| w[0].pdu.room_id() == w[1].pdu.room_id());
        let rising = events
            .windows(2)
            .all(|w| w[0].stream_ordering >= 0 && w[0].stream_ordering < w[1].stream_ordering);
        let falling = events
            .windows(2)
            .all(|w| w[1].stream_ordering >= 0 && w[0].stream_ordering > w[1].stream_ordering);
        let oldest_first: Vec<usize> = if falling && !rising {
            (0..count).rev().collect()
        } else {
            (0..count).collect()
        };
        // The state before the slice, for the keys it sets; `None` when the slice is not one
        // contiguous run of the room (a filter left events out), where what the slice set a key
        // to last may not be what came before an event, so each event has a state of its own
        // before it.
        let mut before_slice = None;
        if count > 1 && one_room && (rising || falling) {
            let mut first_keys: Vec<(ruma::events::StateEventType, String)> = Vec::new();
            for &i in &oldest_first {
                if let Some((ty, key)) = events[i].pdu.state_tuple() {
                    let slot = (ty, key.to_owned());
                    if !first_keys.contains(&slot) {
                        first_keys.push(slot);
                    }
                }
            }
            if !first_keys.is_empty() {
                let oldest = &events[oldest_first[0]];
                let newest = &events[oldest_first[count - 1]];
                before_slice = self
                    .state_contents_before(oldest, newest, count, &first_keys)
                    .await?;
            }
        }
        let replaced = match &before_slice {
            Some(_) => std::collections::HashMap::new(),
            None => self.replaced_contents(events).await?,
        };
        let mut last_seen: std::collections::HashMap<
            (ruma::events::StateEventType, String),
            PrevState,
        > = std::collections::HashMap::new();
        for &i in &oldest_first {
            let e = &events[i];
            let Some((ty, key)) = e.pdu.state_tuple() else {
                continue;
            };
            let slot = (ty.clone(), key.to_owned());
            let prev = match &before_slice {
                Some(before) => last_seen.get(&slot).or_else(|| before.get(&slot)).cloned(),
                None => replaced.get(e.event_id()).cloned(),
            };
            if let Some(prev) = prev
                && let Some(u) = out[i]
                    .as_object_mut()
                    .and_then(|o| o.get_mut("unsigned"))
                    .and_then(Value::as_object_mut)
            {
                let by = (&*prev.sender, prev.sent);
                let content = erasure
                    .prev_content(self, e.pdu.room_id(), &ty, by, prev.content)
                    .await?;
                u.insert("prev_content".into(), content);
                u.insert("prev_sender".into(), json!(prev.sender));
                // v1.19: which state event this one replaced.
                u.insert("replaces_state".into(), json!(prev.event_id));
            }
            if let Some(this) = PrevState::of(e) {
                last_seen.insert(slot, this);
            }
        }
        if let Some(user) = user {
            for (v, m) in out
                .iter_mut()
                .zip(self.membership_at_events(user, events).await?)
            {
                if let Some(u) = v
                    .as_object_mut()
                    .and_then(|o| o.get_mut("unsigned"))
                    .and_then(Value::as_object_mut)
                {
                    u.insert("membership".into(), json!(m));
                }
            }
        }
        Ok(out)
    }
}

impl Services {
    /// The contents of the given state keys as of the state before a slice of `len` events
    /// from `first` (the oldest) to `last` (the newest); `None` when the slice has gaps (see
    /// [`Self::replaced_contents`] for those).
    async fn state_contents_before(
        &self,
        first: &StoredEvent,
        last: &StoredEvent,
        len: usize,
        keys: &[(ruma::events::StateEventType, String)],
    ) -> Result<Option<std::collections::HashMap<(ruma::events::StateEventType, String), PrevState>>>
    {
        let mut out = std::collections::HashMap::new();
        let room_id = first.pdu.room_id();
        let count = self
            .store
            .room_event_count_in_range(room_id, first.stream_ordering, last.stream_ordering)
            .await?;
        if usize::try_from(count).ok() != Some(len) {
            return Ok(None);
        }
        let Some(group) = self.store.state_group_before(first.event_id()).await? else {
            // Nothing before the create event: no key has previous content.
            return Ok(Some(out));
        };
        let entries = self.store.state_at_group_filtered(group, keys).await?;
        let ids: Vec<ruma::OwnedEventId> = entries.iter().map(|e| e.event_id.clone()).collect();
        let prev: std::collections::HashMap<ruma::OwnedEventId, StoredEvent> = self
            .store
            .get_events(&ids)
            .await?
            .into_iter()
            .map(|e| (e.event_id().to_owned(), e))
            .collect();
        for e in entries {
            if let Some(p) = prev.get(&e.event_id).and_then(PrevState::of) {
                out.insert((e.event_type, e.state_key), p);
            }
        }
        Ok(Some(out))
    }

    /// What each of the state events among `events` replaced, if anything: its content, sender and
    /// event ID (`unsigned.prev_content`, `prev_sender`, `replaces_state`).
    async fn replaced_contents(
        &self,
        events: &[StoredEvent],
    ) -> Result<std::collections::HashMap<ruma::OwnedEventId, PrevState>> {
        let ids: Vec<ruma::OwnedEventId> = events
            .iter()
            .filter(|e| e.pdu.is_state())
            .map(|e| e.event_id().to_owned())
            .collect();
        if ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let replaced = self.store.replaced_state(&ids).await?;
        let mut before: Vec<ruma::OwnedEventId> = replaced.values().cloned().collect();
        before.sort_unstable();
        before.dedup();
        let before: std::collections::HashMap<ruma::OwnedEventId, PrevState> = self
            .store
            .get_events(&before)
            .await?
            .iter()
            .filter_map(|e| Some((e.event_id().to_owned(), PrevState::of(e)?)))
            .collect();
        Ok(replaced
            .into_iter()
            .filter_map(|(id, earlier)| Some((id, before.get(&earlier)?.clone())))
            .collect())
    }
}
