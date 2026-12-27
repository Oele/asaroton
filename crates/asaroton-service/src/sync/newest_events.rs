//! The newest events of a room for the timeline of a sync, classic or sliding.

use std::collections::HashSet;

use asaroton_store::{Direction, StoredEvent};
use ruma::{EventId, RoomId, events::StateEventType};

use crate::{Result, Services};

/// How many events of a room are read at most to fill a timeline.
const MOST_SCANNED: usize = 5000;

#[derive(Debug, Default)]
pub(crate) struct NewestEvents {
    /// Newest first.
    pub events: Vec<StoredEvent>,
    /// Whether some are left out, or may be: reading stopped before the start.
    pub more: bool,
    /// How many events were read for them.
    pub scanned: usize,
}

impl NewestEvents {
    /// The newest `limit` events up to `upper` that `keep` lets through. Those it stops take no
    /// places: the events before them are read too, or `more` says that there may be some.
    /// `read` gives the events before a position, newest first, as many as it is asked for; it
    /// is not asked again once `most` are read.
    async fn gather<F>(
        upper: i64,
        limit: usize,
        most: usize,
        keep: impl Fn(&StoredEvent) -> bool,
        read: impl Fn(i64, usize) -> F,
    ) -> Result<Self>
    where
        F: Future<Output = asaroton_store::Result<Vec<StoredEvent>>>,
    {
        let mut out = Self::default();
        let mut before = upper + 1;
        // Mostly everything is let through, and then one more than the limit is enough.
        let mut ask = limit + 1;
        loop {
            let batch = read(before, ask).await?;
            let all_read = batch.len() < ask;
            out.scanned += batch.len();
            before = batch.last().map_or(before, |e| e.stream_ordering);
            out.events.extend(batch.into_iter().filter(&keep));
            out.more = out.events.len() > limit || (!all_read && out.scanned >= most);
            if out.more || all_read {
                out.events.truncate(limit);
                return Ok(out);
            }
            ask = ask.max(100);
        }
    }
}

impl Services {
    /// The newest `limit` of a room's events in `(lower, upper]` that `keep` lets through.
    pub(crate) async fn newest_events(
        &self,
        room_id: &RoomId,
        lower: Option<i64>,
        upper: i64,
        limit: usize,
        keep: impl Fn(&StoredEvent) -> bool,
    ) -> Result<NewestEvents> {
        self.newest_of_at_most(room_id, lower, upper, limit, MOST_SCANNED, keep)
            .await
    }

    /// The newest `limit` of a room's events up to `upper` that `keep` lets through, for a
    /// client that has nothing of the room. In the order in which they came, as `/messages`
    /// pages back from them and a receipt covers them: what a server that was cut off sends
    /// later is not left out for being built on old events. Such a late state event gives way
    /// to newer ones of the room, though, if the client gets it `in_state`.
    pub(super) async fn first_events(
        &self,
        room_id: &RoomId,
        upper: i64,
        limit: usize,
        keep: impl Fn(&StoredEvent) -> bool,
        in_state: impl Fn(&StoredEvent) -> bool,
    ) -> Result<NewestEvents> {
        // Not many: a first sync does this for every room, also when the filter stops them all.
        let most = (limit * 3).clamp(50, 1000);
        let newest = self
            .newest_of_at_most(room_id, None, upper, limit, most, &keep)
            .await?;
        if !newest.events.iter().any(|e| e.pdu.is_state()) {
            return Ok(newest);
        }
        let mut in_order = self
            .store
            .room_events_topological(room_id, upper, most)
            .await?;
        in_order.retain(&keep);
        let further = in_order.split_off(limit.min(in_order.len()));
        let in_place: HashSet<&EventId> = in_order.iter().map(StoredEvent::event_id).collect();
        let is_late =
            |e: &StoredEvent| e.pdu.is_state() && !in_place.contains(e.event_id()) && in_state(e);
        if !newest.events.iter().any(is_late) {
            return Ok(newest);
        }
        // One that lost to another when the room's state was resolved is not in the state.
        let keys: Vec<(StateEventType, String)> = (newest.events.iter().chain(&further))
            .filter(|e| is_late(e))
            .filter_map(|e| e.pdu.state_tuple())
            .map(|(ty, key)| (ty, key.to_owned()))
            .collect();
        let current = self.store.current_state_pdus_for(room_id, &keys).await?;
        let current: HashSet<&EventId> = current.iter().map(StoredEvent::event_id).collect();
        self.newest_of_at_most(room_id, None, upper, limit, most, |e| {
            keep(e) && !(is_late(e) && current.contains(e.event_id()))
        })
        .await
    }

    /// A gap (events arrived whose history we do not have) cuts a timeline: only the events from
    /// the newest gap in `(lower, upper]` onwards are shown, and there is `more` for the client to
    /// paginate to. It is told also when the user gets nothing of what came after the gap: what is
    /// missing may well be for them.
    pub(crate) async fn cut_at_gap(
        &self,
        room_id: &RoomId,
        lower: Option<i64>,
        upper: i64,
        newest: &mut NewestEvents,
    ) -> Result<()> {
        // Without a lower bound only as far as is shown, for a first sync does this for every
        // room. What lies before that the client finds by paging back.
        let after = match (lower, newest.events.last()) {
            (Some(lower), _) => lower,
            (None, _) if !newest.more => i64::MIN,
            (None, Some(oldest)) => oldest.stream_ordering - 1,
            (None, None) => return Ok(()),
        };
        let gap = self.store.newest_gap(room_id, after, upper).await?;
        // For state that came late there is no other way to tell, except to a client that gets all
        // of the state.
        let late = lower.and_then(|lower| self.state_came_late(room_id, lower, upper));
        if let Some(gap) = gap.max(late) {
            newest.events.retain(|e| e.stream_ordering >= gap);
            newest.more = true;
        }
        Ok(())
    }

    /// Where in `(after, upto]` the room got state that it should have had from the start.
    pub(crate) fn state_came_late(&self, room_id: &RoomId, after: i64, upto: i64) -> Option<i64> {
        let at = self.late_state.get(room_id).map(|at| *at);
        at.filter(|at| after < *at && *at <= upto)
    }

    async fn newest_of_at_most(
        &self,
        room_id: &RoomId,
        lower: Option<i64>,
        upper: i64,
        limit: usize,
        most: usize,
        keep: impl Fn(&StoredEvent) -> bool,
    ) -> Result<NewestEvents> {
        // Not into history that is being stored: what is still to come would be passed over by who
        // reads on from here.
        let arriving = self.arriving_history.until(room_id);
        let cut = arriving.is_some_and(|a| a <= upper && lower.is_none_or(|l| l < a));
        let from = (if cut { arriving } else { lower }).map(|l| l + 1);
        let mut newest = NewestEvents::gather(upper, limit, most, keep, |before, ask| {
            self.store
                .room_events_in_range(room_id, before, from, Direction::Backwards, ask)
        })
        .await?;
        newest.more |= cut;
        Ok(newest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use ruma::{RoomVersionId, events::TimelineEventType, room_id, server_name, user_id};

    fn message() -> StoredEvent {
        let pdu = PduBuilder::new(
            user_id!("@a:x.test").to_owned(),
            TimelineEventType::RoomMessage,
        )
        .room_id(room_id!("!r:x.test").to_owned())
        .content(&serde_json::json!({ "body": "hello" }))
        .unwrap()
        .build(
            &room_version::rules(&RoomVersionId::V11).unwrap(),
            &SigningKey::generate("t").unwrap(),
            server_name!("x.test"),
        )
        .unwrap();
        StoredEvent {
            pdu,
            stream_ordering: 0,
            state_group: None,
            soft_failed: false,
            outlier: false,
            redacted: false,
            redacted_thread: None,
            received_ts: 0,
        }
    }

    #[tokio::test]
    async fn events_that_are_not_let_through_do_not_hide_older_ones() {
        let event = message();
        // A room of `total` events, of which only those up to `kept` are let through: their
        // positions, whether there is more, and how many were read.
        let newest = async |total: i64, kept: i64, limit: usize| {
            let found = NewestEvents::gather(
                total,
                limit,
                MOST_SCANNED,
                |e| e.stream_ordering <= kept,
                async |before, ask| {
                    Ok((1..before)
                        .rev()
                        .take(ask)
                        .map(|at| StoredEvent {
                            stream_ordering: at,
                            ..event.clone()
                        })
                        .collect())
                },
            )
            .await
            .unwrap();
            let at: Vec<i64> = found.events.iter().map(|e| e.stream_ordering).collect();
            (at, found.more, found.scanned)
        };
        assert_eq!(newest(3, 3, 3).await, (vec![3, 2, 1], false, 3));
        assert_eq!(newest(4, 4, 3).await, (vec![4, 3, 2], true, 4));
        // What is stopped takes no place, whether one event or whole batches.
        assert_eq!(newest(4, 3, 3).await, (vec![3, 2, 1], false, 4));
        assert_eq!(newest(5, 4, 3).await, (vec![4, 3, 2], true, 5));
        assert_eq!(newest(1000, 2, 3).await, (vec![2, 1], false, 1000));
        // Reading goes only so far, and then there may be more.
        let (at, more, scanned) = newest(10_000, 2, 3).await;
        assert!(at.is_empty() && more && (5000..5100).contains(&scanned));
        // Nothing is left out where the events end.
        assert_eq!(newest(0, 0, 3).await, (vec![], false, 0));
    }
}
