//! Getting the events of this server into the queues of the servers they go to, whatever
//! happens in between (see `asaroton_service::fan_out`).

use std::{collections::HashSet, sync::Arc, time::Duration};

use asaroton_core::Pdu;
use asaroton_service::fan_out::LeftBehind;
use asaroton_store::{StoredEvent, Ts, now_ts};
use ruma::{OwnedEventId, OwnedUserId, events::TimelineEventType};
use serde_json::Value;

use crate::{
    Federation, Result,
    sender::{STORE_RETRY, servers_except_self},
};

/// At most this many events that the previous process left are queued, the newest. A crash
/// leaves those of a second or so; the bound is for a file that says too little, as after an
/// older version ran in between.
const MOST_LEFT: usize = 1000;

/// A database can still finish a write of a process that was killed. So it is looked at a second
/// time, this much later.
const LOOK_AGAIN_AFTER: Duration = Duration::from_secs(10);

/// Queues what the previous process left.
pub(crate) fn start(fed: &Arc<Federation>) {
    let Some(left) = fed.services.fan_outs.left_behind() else {
        return;
    };
    // What this process stores is queued as it comes.
    let before = now_ts();
    let fed = Arc::clone(fed);
    tokio::spawn(async move {
        let LeftBehind { from, fan_out } = left;
        let mut queued = HashSet::new();
        fed.queue_left_behind(from, before, &mut queued).await;
        drop(fan_out);
        tokio::time::sleep(LOOK_AGAIN_AFTER).await;
        fed.queue_left_behind(from, before, &mut queued).await;
    });
}

impl Federation {
    /// Queues an event of this server for the servers it goes to. While the database fails it
    /// tries again.
    pub(crate) async fn fan_out(self: &Arc<Self>, pdu: &Pdu) {
        while let Err(error) = self.try_fan_out(pdu).await {
            let event_id = pdu.event_id();
            if !error.is_local() {
                tracing::error!(%event_id, %error, "an event could not be queued for the other servers");
                return;
            }
            tracing::error!(%event_id, %error, "an event could not be queued for the other servers; trying again");
            tokio::time::sleep(STORE_RETRY).await;
        }
    }

    async fn try_fan_out(self: &Arc<Self>, pdu: &Pdu) -> Result<()> {
        let room_id = pdu.room_id();
        let servers = self.services.store.servers_in_room(room_id).await?;
        // Servers denied by the room's ACL get nothing, except the ACL change itself.
        let is_acl_event = pdu.event_type() == &TimelineEventType::RoomServerAcl;
        let mut allowed = Vec::with_capacity(servers.len());
        for server in servers_except_self(servers, self.server_name()) {
            let allows = is_acl_event
                || match self.services.server_acl_allows(room_id, &server).await {
                    Ok(allows) => allows,
                    Err(error) => {
                        let error = crate::Error::from(error);
                        if error.is_local() {
                            return Err(error);
                        }
                        true
                    }
                };
            if allows {
                allowed.push(server);
            }
        }
        let mut servers = allowed;
        // A leave, a kick or a ban must still reach the server of the user it is about, also
        // when that server is not in the room: someone who was only invited, or the last
        // member of their server who goes. An invitation is not sent this way. It has reached
        // the invited user's server over `/invite`, and that server, not being in the room,
        // has to refuse a copy that comes as an ordinary event.
        if pdu.event_type() == &TimelineEventType::RoomMember
            && let Some(target) = pdu.state_key().and_then(|k| OwnedUserId::try_from(k).ok())
            && target.server_name() != self.server_name()
            && !servers.iter().any(|s| *s == target.server_name())
            && serde_json::from_str::<Value>(pdu.content().get())
                .ok()
                .and_then(|c| c.get("membership")?.as_str().map(str::to_owned))
                .is_some_and(|m| m == "leave" || m == "ban")
        {
            servers.push(target.server_name().to_owned());
        }
        self.try_queue_pdu(servers, pdu.event_id()).await
    }

    /// Queues the events of this server that were stored after `from`, `before` this process
    /// started, but for those that are `queued`.
    async fn queue_left_behind(
        self: &Arc<Self>,
        from: i64,
        before: Ts,
        queued: &mut HashSet<OwnedEventId>,
    ) {
        let events = loop {
            let store = &self.services.store;
            match store
                .events_of_server(self.server_name(), from, before, MOST_LEFT)
                .await
            {
                Ok(events) => break events,
                Err(error) => {
                    tracing::error!(%error, "could not look for events that the previous process did not queue for the other servers; trying again");
                    tokio::time::sleep(STORE_RETRY).await;
                }
            }
        };
        let mut count = 0;
        for event in events {
            let event_id = event.pdu.event_id();
            if !goes_out(&event) || !queued.insert(event_id.to_owned()) {
                continue;
            }
            match self.may_go_out(&event).await {
                Ok(true) => {
                    self.fan_out(&event.pdu).await;
                    count += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(%event_id, %error, "an event of the previous process is not queued for the other servers");
                }
            }
        }
        if count > 0 {
            tracing::info!(
                events = count,
                from,
                "queued the events that the previous process may not have queued for the other servers"
            );
        }
    }

    /// A join through another server is stored before the room's policy server is asked about
    /// it, every other event after that.
    async fn may_go_out(&self, event: &StoredEvent) -> Result<bool> {
        let room_id = event.pdu.room_id();
        let Some(room) = self.services.store.get_room(room_id).await? else {
            return Ok(false);
        };
        let rules = asaroton_core::room_version::rules(&room.room_version)?;
        self.policy_signed_for_fan_out(room_id, event.pdu.event_id(), &rules)
            .await
    }
}

/// Whether an event of this server that is in a room is for the other servers too. One that
/// clients do not get to see is, when it is so by what it is: a redaction that waits for its
/// event, or one that only ties up others. Any other was refused.
fn goes_out(event: &StoredEvent) -> bool {
    !event.soft_failed
        || event.pdu.event_type() == &TimelineEventType::RoomRedaction
        || asaroton_service::rooms::tips::is_tie(&event.pdu)
}
