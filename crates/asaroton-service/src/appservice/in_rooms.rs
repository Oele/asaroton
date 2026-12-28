//! Who the application services have in the rooms.
//!
//! Every batch of events asks this for each service and each room that the batch is about, and
//! a room can have a hundred thousand members. So the answer is kept for each room, and follows
//! the members of whom the store noted a change since ([`asaroton_store::Store`],
//! `state_changed_since`). It is in the process only, as those notes are: the first one who asks
//! after a start reads the room. The registrations do not change while the server runs.

use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
};

use asaroton_store::{Membership, StreamOrdering};
use lru::LruCache;
use ruma::{OwnedRoomId, OwnedUserId, RoomId, UserId, events::StateEventType};

use super::{Appservice, is_in};
use crate::{Result, Services};

/// Of how many rooms it is kept.
const MOST_ROOMS: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

/// When more of the services' users changed than this, the room is read again.
const MOST_CHANGED: usize = 20;

/// Who a service has in a room.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct InRoom {
    /// One of its users who is in the room, if any is, and since when.
    pub(super) one: Option<(OwnedUserId, StreamOrdering)>,
    /// Up to where memberships of its users changed.
    pub(super) changed: StreamOrdering,
}

impl InRoom {
    /// By the memberships of this server's users in the room.
    fn of(appservice: &Appservice, memberships: &[Membership]) -> Self {
        let own = || {
            memberships
                .iter()
                .filter(|m| appservice.controls_user(&m.user_id))
        };
        // The service's own user or who has been there longest: they leave least, and answer for
        // the most events.
        let one = own()
            .filter(|m| is_in(m.membership.as_str()))
            .min_by_key(|m| (m.user_id != appservice.sender, m.stream_ordering));
        Self {
            one: one.map(|m| (m.user_id.clone(), m.stream_ordering)),
            changed: own().map(|m| m.stream_ordering).max().unwrap_or(0),
        }
    }

    /// Takes in the membership that `user`, whom the service controls, has now. `false` when all
    /// of them have to be looked at: nobody is known any more who is in the room.
    fn follow(
        &mut self,
        appservice: &Appservice,
        user: &UserId,
        membership: Option<&Membership>,
    ) -> bool {
        self.changed = membership
            .map_or(0, |m| m.stream_ordering)
            .max(self.changed);
        let is_one = self.one.as_ref().is_some_and(|(one, _)| one == user);
        let Some(m) = membership.filter(|m| is_in(m.membership.as_str())) else {
            return !is_one;
        };
        if is_one || self.one.is_none() || user == appservice.sender {
            self.one = Some((user.to_owned(), m.stream_ordering));
        }
        true
    }
}

/// What is known of a room.
#[derive(Debug)]
struct Known {
    /// As of which position ([`asaroton_store::Store::state_position`]).
    at: StreamOrdering,
    /// By service, in the order of the registry.
    of: Vec<InRoom>,
}

/// The rooms that were asked for last. Who asks holds the room's lock while it is read, so that
/// one of the services reads it for all.
#[derive(Debug)]
pub(crate) struct InRooms(Mutex<LruCache<OwnedRoomId, Arc<tokio::sync::Mutex<Option<Known>>>>>);

impl Default for InRooms {
    fn default() -> Self {
        Self(Mutex::new(LruCache::new(MOST_ROOMS)))
    }
}

impl InRooms {
    fn room(&self, room_id: &RoomId) -> Arc<tokio::sync::Mutex<Option<Known>>> {
        let mut rooms = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(rooms.get_or_insert_ref(room_id, Arc::default))
    }
}

impl Services {
    /// Who `appservice` has in a room now.
    pub(super) async fn appservice_users_in(
        &self,
        appservice: &Appservice,
        room_id: &RoomId,
    ) -> Result<InRoom> {
        let room = self.appservices_in_rooms.room(room_id);
        let mut known = room.lock().await;
        // Before anything is read: a change in between is looked at again next time.
        let at = self.store.state_position();
        let mut now = None;
        if let Some(Known { at, of }) = known.take()
            && let Some(changed) = self.store.state_changed_since(room_id, at)
        {
            now = self.follow_members(room_id, of, &changed).await?;
        }
        let services = self.appservices.all();
        let now = if let Some(now) = now {
            now
        } else {
            let server = &self.config.server_name;
            let memberships = self.store.memberships_of_server(room_id, server).await?;
            (services.iter())
                .map(|a| InRoom::of(a, &memberships))
                .collect()
        };
        let place = services.iter().position(|a| a.id == appservice.id);
        let users = place.and_then(|place| now.get(place)).cloned();
        *known = at.map(|at| Known { at, of: now });
        Ok(users.unwrap_or_default())
    }

    /// What `of` becomes after changes in the room's state. `None` when the room has to be read.
    async fn follow_members(
        &self,
        room_id: &RoomId,
        mut of: Vec<InRoom>,
        changed: &[(StateEventType, String)],
    ) -> Result<Option<Vec<InRoom>>> {
        let services = self.appservices.all();
        let who: Vec<&UserId> = (changed.iter())
            .filter(|(ty, _)| *ty == StateEventType::RoomMember)
            .filter_map(|(_, user)| <&UserId>::try_from(user.as_str()).ok())
            .filter(|user| services.iter().any(|a| a.controls_user(user)))
            .collect();
        if who.len() > MOST_CHANGED {
            return Ok(None);
        }
        for user in who {
            let membership = self.store.get_membership(room_id, user).await?;
            for (a, users) in services.iter().zip(&mut of) {
                if a.controls_user(user) && !users.follow(a, user, membership.as_ref()) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(of))
    }
}

#[cfg(test)]
mod tests {
    use ruma::{owned_event_id, owned_room_id, server_name};

    use super::{super::AppserviceRegistry, *};

    /// What follows one change after the other knows the same as what reads all memberships.
    #[test]
    fn following_the_changes_knows_what_reading_all_does() {
        let registration = serde_json::from_value(serde_json::json!({
            "id": "bridge", "as_token": "as", "hs_token": "hs", "sender_localpart": "bridge",
            "namespaces": {"users": [{"exclusive": true, "regex": "@bridged_.*"}]}
        }))
        .unwrap();
        let registry = AppserviceRegistry::new(&[registration], server_name!("x")).unwrap();
        let bridge = &*registry.by_id("bridge").unwrap();
        let names = ["@bridge:x", "@bridged_a:x", "@bridged_b:x"];
        let users = names.map(|user| OwnedUserId::try_from(user).unwrap());

        let mut all: Vec<Membership> = Vec::new();
        let mut known = InRoom::of(bridge, &all);
        assert_eq!(known, InRoom::default());
        let mut read_again = 0;
        for at in 1..2000 {
            let user = &users[rand::random_range(0..users.len())];
            let membership = ["join", "invite", "leave", "ban"][rand::random_range(0..4)];
            all.retain(|m| m.user_id != *user);
            // The membership of a user can also be taken away.
            if rand::random_range(0..10) > 0 {
                all.push(Membership {
                    room_id: owned_room_id!("!a:x"),
                    user_id: user.clone(),
                    membership: membership.into(),
                    event_id: owned_event_id!("$a"),
                    sender: user.clone(),
                    display_name: None,
                    avatar_url: None,
                    stream_ordering: at,
                    forgotten: false,
                });
            }
            let read = InRoom::of(bridge, &all);
            if !known.follow(bridge, user, all.iter().find(|m| m.user_id == *user)) {
                read_again += 1;
                known = read;
                continue;
            }
            assert_eq!(known.one.is_some(), read.one.is_some());
            assert!(known.changed >= read.changed);
            if let Some((one, since)) = &known.one {
                let of_one = all.iter().find(|m| m.user_id == *one).unwrap();
                assert!(is_in(of_one.membership.as_str()));
                assert_eq!(of_one.stream_ordering, *since);
            }
        }
        assert!(read_again > 0);
    }
}
