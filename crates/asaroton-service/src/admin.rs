//! Server administration: room deletion, history purging and retention.

use std::time::Duration;

use asaroton_store::{Direction, StreamOrdering};
use ruma::{OwnedRoomId, OwnedUserId, RoomId, events::StateEventType};
use serde_json::Value;

use crate::{Result, Services};

/// What deleting a room did.
#[derive(Clone, Debug, Default)]
pub struct RoomDeletion {
    pub kicked_users: Vec<OwnedUserId>,
    pub failed_to_kick_users: Vec<OwnedUserId>,
    pub local_aliases: Vec<String>,
}

impl Services {
    /// Make every local member leave, drop the room's aliases and directory listing, and
    /// (with `purge`) remove it from the database entirely.
    pub async fn delete_room(&self, room_id: &RoomId, purge: bool) -> Result<RoomDeletion> {
        let mut out = RoomDeletion::default();
        for m in self.store.members(room_id, None).await? {
            if !self.is_local(&m.user_id)
                || !matches!(
                    m.membership,
                    ruma::events::room::member::MembershipState::Join
                        | ruma::events::room::member::MembershipState::Invite
                        | ruma::events::room::member::MembershipState::Knock
                )
            {
                continue;
            }
            match self
                .leave_room(
                    room_id,
                    &m.user_id,
                    Some("room deleted by an administrator"),
                )
                .await
            {
                Ok(_) => out.kicked_users.push(m.user_id),
                Err(e) => {
                    tracing::warn!(user = %m.user_id, error = %e, "could not remove user from deleted room");
                    out.failed_to_kick_users.push(m.user_id);
                }
            }
        }
        for a in self.store.aliases_for_room(room_id).await? {
            out.local_aliases.push(a.alias.to_string());
            self.store.delete_alias(&a.alias).await?;
        }
        if self.store.room_exists(room_id).await? {
            self.store.set_room_public(room_id, false).await?;
        }
        if purge {
            self.store.purge_room(room_id).await?;
            self.forget_room_context(room_id);
        }
        Ok(out)
    }

    /// Delete the room's non-state history before a stream position.
    pub async fn purge_history_before(
        &self,
        room_id: &RoomId,
        before: StreamOrdering,
    ) -> Result<u64> {
        let _guard = self.lock_room(room_id).await;
        Ok(self.store.purge_history(room_id, before).await?)
    }

    /// Delete the room's non-state history older than `ts` (milliseconds).
    pub async fn purge_history_older_than(&self, room_id: &RoomId, ts: i64) -> Result<u64> {
        let Some(ev) = self
            .store
            .event_at_timestamp(room_id, ts, Direction::Backwards)
            .await?
        else {
            return Ok(0);
        };
        self.purge_history_before(room_id, ev.stream_ordering + 1)
            .await
    }

    /// One pass of message retention: rooms with an `m.room.retention` policy lose events
    /// older than its `max_lifetime`.
    pub async fn apply_retention_policies(&self, policy: &RetentionPolicy) -> Result<u64> {
        let default_max_lifetime_ms = policy.default_max_lifetime_ms;
        let mut total = 0;
        let mut rooms: Vec<OwnedRoomId> =
            self.store.rooms_with_state_type("m.room.retention").await?;
        if default_max_lifetime_ms.is_some() {
            // A server-wide default applies to every room we know.
            let (all, _) = self.store.list_rooms(None, i64::MAX, 0).await?;
            for r in all {
                if !rooms.contains(&r.room_id) {
                    rooms.push(r.room_id);
                }
            }
        }
        let now = asaroton_store::now_ts();
        for room_id in rooms {
            let room_policy = self
                .state_content(&room_id, &StateEventType::from("m.room.retention"), "")
                .await?;
            // A room's own lifetime is clamped into the server's allowed range (MSC1763):
            // anyone who may set `m.room.retention` on any server in the room would otherwise
            // purge our copy of its history at will (tracker #117). The server's own default is
            // the operator's choice and used as it is.
            let max_lifetime = room_policy
                .as_ref()
                .and_then(|p| p.get("max_lifetime"))
                .and_then(Value::as_i64)
                .filter(|l| *l > 0)
                .map(|l| policy.clamp_room_lifetime(l))
                .or(default_max_lifetime_ms);
            let Some(max_lifetime) = max_lifetime.filter(|l| *l > 0) else {
                continue;
            };
            match self
                .purge_history_older_than(&room_id, now - max_lifetime)
                .await
            {
                Ok(n) => total += n,
                Err(e) => tracing::warn!(%room_id, error = %e, "retention purge failed"),
            }
        }
        Ok(total)
    }
}

/// What the retention job applies: the server's default lifetime for rooms without a policy,
/// and the range a room's own `max_lifetime` is clamped into (MSC1763's
/// `allowed_lifetime_min`/`max`).
#[derive(Clone, Debug, Default)]
pub struct RetentionPolicy {
    pub default_max_lifetime_ms: Option<i64>,
    pub allowed_lifetime_min_ms: Option<i64>,
    pub allowed_lifetime_max_ms: Option<i64>,
}

impl RetentionPolicy {
    /// A room policy's `max_lifetime` within the allowed range.
    #[must_use]
    pub fn clamp_room_lifetime(&self, lifetime_ms: i64) -> i64 {
        let mut l = lifetime_ms;
        if let Some(min) = self.allowed_lifetime_min_ms {
            l = l.max(min);
        }
        if let Some(max) = self.allowed_lifetime_max_ms {
            l = l.min(max);
        }
        l
    }
}

/// Run retention periodically.
pub fn start_retention(
    services: std::sync::Arc<Services>,
    interval: Duration,
    policy: RetentionPolicy,
) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(interval).await;
            match services.apply_retention_policies(&policy).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(events = n, "retention purged old events"),
                Err(e) => tracing::warn!(error = %e, "retention pass failed"),
            }
        }
    });
}

#[cfg(test)]
mod retention_tests {
    use super::RetentionPolicy;

    #[test]
    fn a_rooms_lifetime_is_clamped_into_the_allowed_range() {
        const DAY: i64 = 86_400_000;
        let p = RetentionPolicy {
            default_max_lifetime_ms: None,
            allowed_lifetime_min_ms: Some(DAY),
            allowed_lifetime_max_ms: Some(30 * DAY),
        };
        assert_eq!(p.clamp_room_lifetime(1), DAY, "1 ms becomes a day");
        assert_eq!(p.clamp_room_lifetime(7 * DAY), 7 * DAY);
        assert_eq!(p.clamp_room_lifetime(365 * DAY), 30 * DAY);
        assert_eq!(
            RetentionPolicy::default().clamp_room_lifetime(5),
            5,
            "no bounds, as set"
        );
    }
}
