//! SQLite event persistence and reads used by the shared homeserver services.

use super::SqliteStore;
use crate::{
    AuthCiter, AwaitingAuth, Direction, EventStore, HeldBan, PersistEvent, PersistedEvent,
    RedactionRule, RelationRow, Result, SearchHit, SearchQuery, SentAs, StateGroupId, StoredEvent,
    StreamOrdering, StreamPositions, SyncStream, ThreadSummary, Ts,
};
use asaroton_core::Pdu;
use async_trait::async_trait;
use ruma::{EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, ServerName, UserId};

#[async_trait]
impl EventStore for SqliteStore {
    async fn sticky_events(
        &self,
        room_id: &RoomId,
        now: Ts,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::sticky_events(self, room_id, now, after, upto, limit).await
    }

    async fn sticky_events_of_server(
        &self,
        room_id: &RoomId,
        now: Ts,
        server: &ServerName,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::sticky_events_of_server(self, room_id, now, server, limit).await
    }

    async fn prune_expired_sticky(&self, now: Ts) -> Result<u64> {
        Self::prune_expired_sticky(self, now).await
    }

    async fn soft_failed_sticky_ids(&self, room_id: &RoomId, now: Ts) -> Result<Vec<OwnedEventId>> {
        Self::soft_failed_sticky_ids(self, room_id, now).await
    }

    async fn accept_soft_failed_sticky(&self, ev: &StoredEvent) -> Result<Option<StreamOrdering>> {
        Self::accept_soft_failed_sticky(self, ev).await
    }

    async fn persist_event(&self, event: PersistEvent) -> Result<PersistedEvent> {
        Self::persist_event(self, event).await
    }

    async fn persist_events(&self, events: Vec<PersistEvent>) -> Result<Vec<PersistedEvent>> {
        Self::persist_events(self, events).await
    }

    async fn persist_redaction(
        &self,
        event: PersistEvent,
        rule: RedactionRule,
    ) -> Result<PersistedEvent> {
        Self::persist_redaction(self, event, rule).await
    }

    async fn persist_sent_event(
        &self,
        event: PersistEvent,
        rule: Option<RedactionRule>,
        sent: SentAs,
    ) -> Result<PersistedEvent> {
        Self::persist_sent_event(self, event, rule, sent).await
    }

    async fn events_by_time(
        &self,
        room_id: &RoomId,
        from: (i64, StreamOrdering),
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::events_by_time(self, room_id, from, direction, limit).await
    }

    async fn events_after(&self, after: StreamOrdering, limit: usize) -> Result<Vec<StoredEvent>> {
        Self::events_after(self, after, limit).await
    }

    async fn events_of_server(
        &self,
        server: &ServerName,
        after: StreamOrdering,
        received_by: Ts,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::events_of_server(self, server, after, received_by, limit).await
    }

    async fn events_for_appservices(
        &self,
        after: StreamOrdering,
        upto: Option<StreamOrdering>,
        limit: usize,
        server: &ServerName,
    ) -> Result<Vec<StoredEvent>> {
        Self::events_for_appservices(self, after, upto, limit, server).await
    }

    async fn latest_stream_orderings(
        &self,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        Self::latest_stream_orderings(self, room_ids).await
    }

    async fn newest_of_types(
        &self,
        rooms: &[(OwnedRoomId, StreamOrdering)],
        event_types: &[&str],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>> {
        Self::newest_of_types(self, rooms, event_types).await
    }

    async fn appservice_position(&self, appservice_id: &str) -> Result<Option<StreamOrdering>> {
        Self::appservice_position(self, appservice_id).await
    }

    async fn set_appservice_position(
        &self,
        appservice_id: &str,
        position: StreamOrdering,
    ) -> Result<()> {
        Self::set_appservice_position(self, appservice_id, position).await
    }

    async fn reserve_backfill_orderings(&self, n: usize) -> Result<Vec<StreamOrdering>> {
        Self::reserve_backfill_orderings(self, n).await
    }

    async fn stream_positions(&self) -> Result<StreamPositions> {
        Self::stream_positions(self).await
    }

    fn stream_position_reportable(&self, _stream: SyncStream, _position: i64) -> bool {
        // The cursor and its row commit in the same transaction. SQLite allows only one writer,
        // so when that writer returns no earlier position can still be uncommitted.
        true
    }

    async fn stream_position_settles(&self, _stream: SyncStream, _position: i64) {
        // As soon as the caller has committed, the position is reportable on SQLite.
    }

    async fn room_event_count_in_range(&self, room_id: &RoomId, from: i64, to: i64) -> Result<i64> {
        Self::room_event_count_in_range(self, room_id, from, to).await
    }

    async fn get_event(&self, event_id: &EventId) -> Result<Option<StoredEvent>> {
        Self::get_event(self, event_id).await
    }

    async fn event_at_stream_ordering(&self, stream_ordering: i64) -> Result<Option<StoredEvent>> {
        Self::event_at_stream_ordering(self, stream_ordering).await
    }

    async fn get_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<StoredEvent>> {
        Self::get_events(self, event_ids).await
    }

    async fn event_sizes(&self, event_ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, i64)>> {
        Self::event_sizes(self, event_ids).await
    }

    async fn clear_rejected(&self, event_ids: &[OwnedEventId]) -> Result<(u64, bool)> {
        Self::clear_rejected(self, event_ids).await
    }

    async fn rejected_timeline_ids(
        &self,
        room_id: &RoomId,
        received_since: Ts,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<OwnedEventId>> {
        Self::rejected_timeline_ids(self, room_id, received_since, after, limit).await
    }

    async fn await_auth(
        &self,
        event_id: &EventId,
        room_id: &RoomId,
        origin: &ServerName,
        now: Ts,
        next_try_ts: Ts,
    ) -> Result<()> {
        Self::await_auth(self, event_id, room_id, origin, now, next_try_ts).await
    }

    async fn limit_awaiting_auth(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        Self::limit_awaiting_auth(self, room_id, origin, most).await
    }

    async fn limit_set_aside(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()> {
        Self::limit_set_aside(self, room_id, origin, most).await
    }

    async fn events_awaiting_auth_due(&self, now: Ts, limit: i64) -> Result<Vec<AwaitingAuth>> {
        Self::events_awaiting_auth_due(self, now, limit).await
    }

    async fn reschedule_awaiting_auth(&self, event_id: &EventId, next_try_ts: Ts) -> Result<()> {
        Self::reschedule_awaiting_auth(self, event_id, next_try_ts).await
    }

    async fn set_aside_ids(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        Self::set_aside_ids(self, room_id).await
    }

    async fn hasten_awaiting_auth(&self, room_id: &RoomId, now: Ts) -> Result<()> {
        Self::hasten_awaiting_auth(self, room_id, now).await
    }

    async fn forget_awaiting_auth(&self, event_id: &EventId) -> Result<()> {
        Self::forget_awaiting_auth(self, event_id).await
    }

    async fn hold_ban(&self, ban: &HeldBan, most: i64) -> Result<()> {
        Self::hold_ban(self, ban, most).await
    }

    async fn held_ban(&self, room_id: &RoomId, user_id: &UserId) -> Result<Option<HeldBan>> {
        Self::held_ban(self, room_id, user_id).await
    }

    async fn users_with_held_ban(&self) -> Result<Vec<(OwnedRoomId, OwnedUserId)>> {
        Self::users_with_held_ban(self).await
    }

    async fn let_go_of_ban(&self, ban: &HeldBan) -> Result<()> {
        Self::let_go_of_ban(self, ban).await
    }

    async fn have_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        Self::have_events(self, event_ids).await
    }

    async fn rejected_outliers(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        Self::rejected_outliers(self, event_ids).await
    }

    async fn rooms_of_events(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedRoomId)>> {
        Self::rooms_of_events(self, event_ids).await
    }

    async fn rooms_once_closed(&self, rooms: &[OwnedRoomId]) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_once_closed(self, rooms).await
    }

    async fn has_accepted_child(&self, event_id: &EventId) -> Result<bool> {
        Self::has_accepted_child(self, event_id).await
    }

    async fn redact_event(&self, event_id: &EventId, redacted: &Pdu) -> Result<()> {
        Self::redact_event(self, event_id, redacted).await
    }

    async fn de_outlier(&self, event_id: &EventId, state_group: StateGroupId) -> Result<()> {
        Self::de_outlier(self, event_id, state_group).await
    }

    async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()> {
        Self::add_event_signature(self, event_id, server, key_id, signature).await
    }

    async fn forward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        Self::forward_extremities(self, room_id).await
    }

    async fn set_forward_extremities(
        &self,
        room_id: &RoomId,
        event_ids: &[OwnedEventId],
    ) -> Result<()> {
        Self::set_forward_extremities(self, room_id, event_ids).await
    }

    async fn missing_prev_events(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        Self::missing_prev_events(self, room_id).await
    }

    async fn newest_gap(
        &self,
        room_id: &RoomId,
        after: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Option<StreamOrdering>> {
        Self::newest_gap(self, room_id, after, upto).await
    }

    async fn backward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>> {
        Self::backward_extremities(self, room_id).await
    }

    async fn backfill_points(&self, room_id: &RoomId, limit: usize) -> Result<Vec<OwnedEventId>> {
        Self::backfill_points(self, room_id, limit).await
    }

    async fn auth_chain(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        Self::auth_chain(self, event_ids).await
    }

    async fn auth_subgraph(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedEventId)>> {
        Self::auth_subgraph(self, event_ids).await
    }

    async fn auth_events_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>> {
        Self::auth_events_of(self, event_ids).await
    }

    async fn auth_citers(
        &self,
        event_ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> Result<Vec<AuthCiter>> {
        Self::auth_citers(self, event_ids, scan_limit).await
    }

    async fn backfill_from(
        &self,
        room_id: &RoomId,
        latest: &[OwnedEventId],
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::backfill_from(self, room_id, latest, limit).await
    }

    async fn relations(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        rel_type: Option<&str>,
        event_type: Option<&str>,
        recurse: bool,
        from: Option<StreamOrdering>,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::relations(
            self, room_id, event_id, rel_type, event_type, recurse, from, to, direction, limit,
        )
        .await
    }

    async fn relation_summary(&self, event_id: &EventId) -> Result<Vec<RelationRow>> {
        Self::relation_summary(self, event_id).await
    }

    async fn relation_summaries(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<std::collections::HashMap<OwnedEventId, Vec<RelationRow>>> {
        Self::relation_summaries(self, event_ids).await
    }

    async fn annotation_keys(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        event_type: &str,
        sender: &UserId,
    ) -> Result<Vec<String>> {
        Self::annotation_keys(self, room_id, event_id, event_type, sender).await
    }

    async fn threads(
        &self,
        room_id: &RoomId,
        participant: Option<&UserId>,
        before: Option<StreamOrdering>,
        limit: usize,
    ) -> Result<Vec<ThreadSummary>> {
        Self::threads(self, room_id, participant, before, limit).await
    }

    async fn search_events(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<(Vec<SearchHit>, usize)> {
        Self::search_events(self, room_ids, query).await
    }

    async fn search_event_ids(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<Vec<OwnedEventId>> {
        Self::search_event_ids(self, room_ids, query).await
    }

    fn set_search_plaintext(&self, enabled: bool) {
        Self::set_search_plaintext(self, enabled);
    }

    async fn search_backfill_batch(
        &self,
        after: i64,
        limit: usize,
    ) -> Result<(usize, Option<i64>)> {
        Self::search_backfill_batch(self, after, limit).await
    }

    async fn search_forget_step(&self) -> Result<bool> {
        Self::search_forget_step(self).await
    }

    async fn missing_events_between(
        &self,
        room_id: &RoomId,
        earliest: &[OwnedEventId],
        latest: &[OwnedEventId],
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>> {
        Self::missing_events_between(self, room_id, earliest, latest, limit, min_depth).await
    }

    async fn room_events_in_range(
        &self,
        room_id: &RoomId,
        from: StreamOrdering,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::room_events_in_range(self, room_id, from, to, direction, limit).await
    }

    async fn room_events_topological(
        &self,
        room_id: &RoomId,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>> {
        Self::room_events_topological(self, room_id, upto, limit).await
    }

    async fn max_stream_ordering(&self) -> Result<StreamOrdering> {
        Self::max_stream_ordering(self).await
    }

    async fn events_for_push(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        Self::events_for_push(self, since, upto, limit).await
    }

    async fn rooms_with_events_in_range(
        &self,
        room_ids: &[OwnedRoomId],
        from: StreamOrdering,
        to: StreamOrdering,
    ) -> Result<Vec<OwnedRoomId>> {
        Self::rooms_with_events_in_range(self, room_ids, from, to).await
    }

    async fn stream_to_topological(
        &self,
        event_id: &EventId,
    ) -> Result<Option<(i64, StreamOrdering)>> {
        Self::stream_to_topological(self, event_id).await
    }
}
