//! For how long this server has been in a room with a user of another server.
//!
//! The other server tells us about the user's devices for exactly as long as we share a room
//! with the user. What is known of their devices from a time before a break is worth nothing:
//! whatever changed during the break was not sent to us, and nothing that comes later says so.

use std::collections::{HashMap, HashSet, hash_map::Entry};

use asaroton_store::Membership;
use ruma::{OwnedRoomId, OwnedUserId, UserId};

use crate::{Result, Services};

/// What was found out about memberships while answering one question about many users.
#[derive(Default)]
struct Stays {
    /// The users of this server in a room.
    ours: HashMap<OwnedRoomId, Vec<Membership>>,
    /// Someone was in a room all along from the first position, and not from the second.
    known: HashMap<(OwnedRoomId, OwnedUserId), (i64, i64)>,
}

impl Services {
    /// Of these users of other servers, each with a position in the stream of events, those
    /// who have shared a room with a user of this server from that position until now without
    /// a break. `viewer` is a user of this server who is likely to be the one: only for users
    /// who do not share a room with `viewer` the other members have to be looked at.
    pub async fn shared_ever_since(
        &self,
        viewer: Option<&UserId>,
        users: &HashMap<OwnedUserId, i64>,
    ) -> Result<HashSet<OwnedUserId>> {
        let mut sharing = HashSet::new();
        if users.is_empty() {
            return Ok(sharing);
        }
        let now = self.store.stream_positions().await?.events;
        let wanted: Vec<OwnedUserId> = users
            .keys()
            .cloned()
            .chain(viewer.map(ToOwned::to_owned))
            .collect();
        let (own, theirs): (Vec<Membership>, Vec<Membership>) = self
            .store
            .joined_memberships_of(&wanted)
            .await?
            .into_iter()
            .partition(|m| viewer.is_some_and(|v| v == m.user_id));
        let own: HashMap<_, _> = own
            .iter()
            .map(|m| (&m.room_id, m.stream_ordering))
            .collect();
        // A membership that is older than the position settles it.
        for m in &theirs {
            let since = users[&m.user_id];
            if m.stream_ordering <= since && own.get(&m.room_id).is_some_and(|at| *at <= since) {
                sharing.insert(m.user_id.clone());
            }
        }
        let mut stays = Stays::default();
        for m in &theirs {
            let since = users[&m.user_id];
            if m.stream_ordering <= since
                && !sharing.contains(&m.user_id)
                && self
                    .our_members(&mut stays, m)
                    .await?
                    .iter()
                    .any(|o| o.stream_ordering <= since)
            {
                sharing.insert(m.user_id.clone());
            }
        }
        // One that is newer can be a changed name or picture on top of an older one. The
        // oldest position first: who was there since then was there since any later one.
        let mut left: Vec<_> = theirs
            .iter()
            .map(|m| (users[&m.user_id], m))
            .filter(|(_, m)| !sharing.contains(&m.user_id))
            .collect();
        left.sort_unstable_by_key(|(since, _)| *since);
        for (since, m) in left {
            if sharing.contains(&m.user_id) || !self.stayed(&mut stays, m, since, now).await? {
                continue;
            }
            for ours in self.our_members(&mut stays, m).await?.to_vec() {
                if self.stayed(&mut stays, &ours, since, now).await? {
                    sharing.insert(m.user_id.clone());
                    break;
                }
            }
        }
        Ok(sharing)
    }

    /// The users of this server who are joined to the room of `m`.
    async fn our_members<'a>(
        &self,
        stays: &'a mut Stays,
        m: &Membership,
    ) -> Result<&'a [Membership]> {
        Ok(match stays.ours.entry(m.room_id.clone()) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(slot) => {
                let members = (self.store)
                    .members_of_server(&m.room_id, &self.config.server_name, i64::MAX)
                    .await?;
                slot.insert(members)
            }
        })
    }

    /// Whether the user of `m` has been in the room ever since `since`.
    async fn stayed(
        &self,
        stays: &mut Stays,
        m: &Membership,
        since: i64,
        now: i64,
    ) -> Result<bool> {
        if m.stream_ordering <= since {
            return Ok(true);
        }
        let key = (m.room_id.clone(), m.user_id.clone());
        let (there, away) = stays.known.get(&key).copied().unwrap_or((i64::MAX, -1));
        if since >= there || since <= away {
            return Ok(since >= there);
        }
        let stayed = self.joined_all_along(m, since, now).await?;
        stays.known.insert(
            key,
            if stayed {
                (since, away)
            } else {
                (there, since)
            },
        );
        Ok(stayed)
    }
}
