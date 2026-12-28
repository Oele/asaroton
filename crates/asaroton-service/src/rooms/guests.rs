//! Guest access (`m.room.guest_access`): a guest may join a room only while its state says
//! `can_join`, and has to leave when that ends. No other server can tell which accounts are
//! guests, so this one sees to its own, also in rooms that others changed.

use std::{collections::HashSet, sync::Arc, time::Duration};

use asaroton_core::Pdu;
use asaroton_store::CurrentStateDelta;
use ruma::{
    OwnedRoomId, RoomId, UserId,
    events::{StateEventType, TimelineEventType},
};
use serde_json::Value;

use super::power::StatePdus;
use crate::{Error, Result, Services, keep_going::keep_going};

/// The rooms that the worker is to look at: guests may have to leave them.
#[derive(Debug, Default)]
pub(crate) struct GuestAccessChanges {
    rooms: dashmap::DashSet<OwnedRoomId>,
    wake: tokio::sync::Notify,
}

/// Whether guests may join a room with this `m.room.guest_access` event.
pub fn guests_may_join(guest_access: Option<&Pdu>) -> bool {
    guest_access
        .and_then(|event| event.content_as::<Value>().ok())
        .is_some_and(|content| content["guest_access"] == "can_join")
}

pub fn guests_not_allowed() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::GuestAccessForbidden,
        http::StatusCode::FORBIDDEN,
        "This room does not allow guests.",
    )
}

/// Whether a stored event may have changed who can join as a guest, going by the room's state
/// and what the event changed in it (`None` for nothing, or nothing but the event itself).
/// Asked for every event, so without a look at the database.
pub fn touches_guest_access(
    event: &Pdu,
    state: &StatePdus,
    delta: Option<&CurrentStateDelta>,
) -> bool {
    let key = (StateEventType::RoomGuestAccess, String::new());
    // State resolution can bring back an older one, or drop it, with any event.
    if delta.is_some_and(|delta| {
        let set = delta.upsert.iter().map(|(changed, _)| changed);
        set.chain(&delta.remove).any(|changed| *changed == key)
    }) {
        return true;
    }
    match event.event_type() {
        TimelineEventType::RoomGuestAccess => true,
        // Redacted, it allows nothing any more.
        TimelineEventType::RoomRedaction => {
            let current = state.get(&key).map(Pdu::event_id);
            current.is_some() && event.redacts() == current
        }
        _ => false,
    }
}

impl Services {
    pub async fn is_guest(&self, user: &UserId) -> Result<bool> {
        let account = self.store.get_user(user).await?;
        Ok(account.is_some_and(|account| account.is_guest))
    }

    /// Have the worker remove this server's guests from the room if it does not allow them.
    pub fn recheck_guest_access(&self, room_id: &RoomId) {
        self.guest_access.rooms.insert(room_id.to_owned());
        self.guest_access.wake.notify_one();
    }

    /// Whether no guest is left in the room, or none that has to go.
    async fn remove_barred_guests(&self, room_id: &RoomId) -> Result<bool> {
        let guests = self.store.joined_guests(Some(room_id)).await?;
        if guests.is_empty() {
            return Ok(true);
        }
        let _guard = self.lock_room(room_id).await;
        let mut ctx = self.room_context(room_id, &[]).await?;
        if guests_may_join(ctx.get(StateEventType::RoomGuestAccess, "")?) {
            return Ok(true);
        }
        let mut all_gone = true;
        for guest in guests {
            let user = &guest.user_id;
            let reason = Some("This room no longer allows guests.");
            match self.leave_locked(&mut ctx, user, reason).await {
                Ok(None) => {}
                Ok(Some(_)) => {
                    tracing::info!(%room_id, %user, "a guest left a room without guest access");
                }
                Err(error @ Error::Store(_)) => return Err(error),
                // By the room's policy server, for instance, which has to sign the leave.
                Err(error) => {
                    all_gone = false;
                    tracing::warn!(%room_id, %user, %error, "a guest could not be removed from a room without guest access; this will be retried");
                }
            }
        }
        Ok(all_gone)
    }
}

/// Removes guests from rooms that stop allowing them. At the start it looks at every room with
/// guests in it: the server may have stopped between such a change and their removal.
pub fn start_worker(services: Arc<Services>) {
    const RETRY: Duration = Duration::from_secs(5);
    const LONGEST_RETRY: Duration = Duration::from_secs(3600);
    keep_going("guests", services, |services| async move {
        loop {
            match services.store.joined_guests(None).await {
                Ok(guests) => {
                    for guest in guests {
                        services.recheck_guest_access(&guest.room_id);
                    }
                    break;
                }
                Err(error) => {
                    tracing::warn!(%error, "looking up the rooms with guests will be retried");
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
        // Rooms that a guest could not be removed from, and how long until the next attempt.
        let mut refused = HashSet::new();
        let mut delay = RETRY;
        let mut next = tokio::time::Instant::now();
        loop {
            let rooms = &services.guest_access.rooms;
            tokio::select! {
                () = services.guest_access.wake.notified() => {}
                () = tokio::time::sleep_until(next), if !refused.is_empty() => {
                    for room_id in refused.drain() {
                        rooms.insert(room_id);
                    }
                    delay = (delay * 2).min(LONGEST_RETRY);
                }
            }
            let rooms_now: Vec<_> = rooms.iter().map(|room_id| room_id.clone()).collect();
            for room_id in rooms_now {
                // First, so that a change from now on puts it back.
                rooms.remove(&room_id);
                match services.remove_barred_guests(&room_id).await {
                    Ok(true) => {
                        refused.remove(&room_id);
                    }
                    Ok(false) => {
                        if refused.is_empty() {
                            next = tokio::time::Instant::now() + delay;
                        }
                        refused.insert(room_id);
                    }
                    Err(error @ Error::Store(_)) => {
                        tracing::warn!(%room_id, %error, "removing guests from a room will be retried");
                        services.recheck_guest_access(&room_id);
                        tokio::time::sleep(RETRY).await;
                    }
                    Err(error) => {
                        tracing::warn!(%room_id, %error, "guests could not be removed from a room");
                    }
                }
            }
            if refused.is_empty() {
                delay = RETRY;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use ruma::{EventId, RoomVersionId, server_name, user_id};
    use serde_json::json;

    use super::*;

    fn event(ty: TimelineEventType, content: &Value, redacts: Option<&EventId>) -> Pdu {
        let mut event = PduBuilder::new(user_id!("@ann:here.test").to_owned(), ty)
            .room_id(RoomId::parse("!room:here.test").unwrap())
            .content(content)
            .unwrap();
        event = match redacts {
            Some(target) => event.redacts(target.to_owned()),
            None => event.state_key(""),
        };
        let signer = SigningKey::from_seed(&[7; 32], "guests").unwrap();
        let rules = room_version::rules(&RoomVersionId::V11).unwrap();
        event
            .build(&rules, &signer, server_name!("here.test"))
            .unwrap()
    }

    fn access(content: &Value) -> Pdu {
        event(TimelineEventType::RoomGuestAccess, content, None)
    }

    #[test]
    fn guests_join_only_where_the_state_says_so() {
        assert!(guests_may_join(Some(&access(
            &json!({ "guest_access": "can_join" })
        ))));
        for content in [
            json!({ "guest_access": "forbidden" }),
            json!({ "guest_access": ["can_join"] }),
            json!({}),
        ] {
            assert!(!guests_may_join(Some(&access(&content))), "{content}");
        }
        assert!(!guests_may_join(None));
    }

    #[test]
    fn only_what_can_change_guest_access_has_the_guests_looked_up() {
        let key = (StateEventType::RoomGuestAccess, String::new());
        let current = access(&json!({ "guest_access": "can_join" }));
        let state = StatePdus::from([(key.clone(), current.clone())]);
        let topic = event(TimelineEventType::RoomTopic, &json!({ "topic": "x" }), None);
        let redaction = |target: &Pdu| {
            let target = Some(target.event_id());
            event(TimelineEventType::RoomRedaction, &json!({}), target)
        };
        assert!(touches_guest_access(&current, &StatePdus::new(), None));
        assert!(touches_guest_access(&redaction(&current), &state, None));
        assert!(!touches_guest_access(&redaction(&topic), &state, None));
        assert!(!touches_guest_access(
            &redaction(&current),
            &StatePdus::new(),
            None
        ));

        // Another event, which brings a change of the state with it or not.
        let set = |ty, id: &Pdu| ((ty, String::new()), id.event_id().to_owned());
        let mut delta = CurrentStateDelta {
            upsert: vec![set(StateEventType::RoomTopic, &topic)],
            remove: vec![],
            left: vec![],
        };
        assert!(!touches_guest_access(&topic, &state, Some(&delta)));
        delta.remove.push(key);
        assert!(touches_guest_access(&topic, &state, Some(&delta)));
        delta.remove.clear();
        delta
            .upsert
            .push(set(StateEventType::RoomGuestAccess, &current));
        assert!(touches_guest_access(&topic, &state, Some(&delta)));
    }
}
