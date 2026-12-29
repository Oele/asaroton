//! A ban counts before it is in the state of its room.
//!
//! A ban or a kick cites the member event that its user had by then. While that one is missing here,
//! or nobody gives the key to check it with, the ban cannot come into the state of the room. Its own
//! signature is good all the same, and its sender has the power for it and is heard here. So it is
//! held: the state stays as it is, and what that user sends is soft-failed from then on. In a room
//! with a policy server it needs the signature of that one, which is not asked for here.
//!
//! This is over when somebody else gives the user another membership in the state here, when the ban
//! is accepted, or when it is refused with all that it needs. An unban that waits after a ban takes
//! its place as a kick does: its user is out, and free to come back. After a kick a later invitation
//! ends this, as does a join that cites the kick, or a join through this server. After a ban an
//! invitation does not: where the ban is known nobody can give one. And when this server was out of
//! the room and joins it again, only what is in the state that comes with that is held any longer.
//!
//! Its sender can have lost the power for it by the time that it can be checked. Then it is
//! soft-failed, and goes on being held: the other servers took it while they had that power.
//!
//! What the state says of a user of this server is known here: for them it decides alone.

use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
};

use asaroton_core::{Pdu, auth, canonical, policy::needs_signature};
use asaroton_service::rooms::power::StatePdus;
use asaroton_store::{HeldBan, StoredEvent};
use dashmap::DashMap;
use ruma::{
    EventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType},
    room_version_rules::RoomVersionRules,
};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::{
    Error, Federation, Result,
    around::{Place, Places},
    receive::auth_event_ids,
    recheck::passes_alone,
};

/// How many are held in one room, and looked at when its state comes from another server: those with
/// the least depth go.
const MOST_HELD: usize = 500;
/// How many rejected events are looked at to see whether one of them waits for something.
const MOST_LOOKED_AT: usize = 100;

/// For whom there is a ban in the database. Those of whom it is gone are still in here at times.
pub(crate) type UsersWithHeldBan = OnceCell<DashMap<OwnedRoomId, HashSet<OwnedUserId>>>;

fn member_place(user: &str) -> Place {
    (StateEventType::RoomMember, user.to_owned())
}

fn membership_in(event: &Pdu) -> Option<String> {
    let content = event.content_as::<Value>().ok()?;
    Some(content["membership"].as_str()?.to_owned())
}

/// Whether somebody else gave the user this membership, for whom a ban or a kick is held. What the
/// user does counts for nothing: it can come into the state by a branch. Nor does an invitation of
/// somebody who is banned.
fn is_by_another(member: &Pdu, user: &UserId, is_ban: bool) -> bool {
    member.sender() != user && !(is_ban && membership_in(member).as_deref() == Some("invite"))
}

/// What a state has in the place of the user if this ban is in it.
fn state_with(ban: &HeldBan, rules: &RoomVersionRules) -> Result<StatePdus> {
    let event = json!({
        "type": "m.room.member",
        "room_id": ban.room_id,
        "sender": ban.user_id,
        "state_key": ban.user_id,
        "content": { "membership": if ban.is_ban { "ban" } else { "leave" } },
        "origin_server_ts": 0,
        "prev_events": [],
        "auth_events": [],
    });
    let event = canonical::from_json_value(event)?;
    let event = Pdu::from_canonical_trusted(event, rules, ban.event_id.clone())?;
    Ok(HashMap::from([(member_place(ban.user_id.as_str()), event)]))
}

impl Federation {
    /// The user of another server whom a member event is about, and what they are by it, if it is one
    /// that can begin or end this.
    fn puts_in_or_out(&self, event: &Pdu) -> Option<(OwnedUserId, String)> {
        if event.event_type() != &TimelineEventType::RoomMember {
            return None;
        }
        let user = OwnedUserId::try_from(event.state_key()?).ok()?;
        let membership = membership_in(event)?;
        let counts = match membership.as_str() {
            "ban" | "invite" | "join" => true,
            "leave" => event.sender() != user,
            _ => false,
        };
        (counts && !self.services.is_local(&user)).then_some((user, membership))
    }

    async fn users_with_held_ban(&self) -> Result<&DashMap<OwnedRoomId, HashSet<OwnedUserId>>> {
        let read = || async {
            let users: DashMap<OwnedRoomId, HashSet<OwnedUserId>> = DashMap::new();
            for (room, user) in self.services.store.users_with_held_ban().await? {
                users.entry(room).or_default().insert(user);
            }
            Ok::<_, Error>(users)
        };
        self.held_bans.get_or_try_init(read).await
    }

    async fn held_ban(&self, room_id: &RoomId, user: &UserId) -> Result<Option<HeldBan>> {
        // Asked for every event, and mostly there is none.
        let users = self.users_with_held_ban().await?;
        if !(users.get(room_id)).is_some_and(|users| users.contains(user)) {
            return Ok(None);
        }
        let ban = self.services.store.held_ban(room_id, user).await?;
        if ban.is_none() {
            self.has_no_held_ban(room_id, user).await?;
        }
        Ok(ban)
    }

    async fn has_no_held_ban(&self, room_id: &RoomId, user: &UserId) -> Result<()> {
        let users = self.users_with_held_ban().await?;
        if let Some(mut here) = users.get_mut(room_id) {
            here.remove(user);
        }
        users.remove_if(room_id, |_, here| here.is_empty());
        Ok(())
    }

    async fn let_go_of(&self, ban: &HeldBan, why: &str) -> Result<()> {
        self.services.store.let_go_of_ban(ban).await?;
        tracing::info!(room_id = %ban.room_id, user_id = %ban.user_id, event_id = %ban.event_id, why, "a ban or kick that was held counts no longer");
        self.has_no_held_ban(&ban.room_id, &ban.user_id).await
    }

    /// Whether what a user sends is not heard, as a ban or kick of them is held. `now` is the current
    /// state of the room. Caller holds the room lock.
    pub(crate) async fn has_held_ban(
        &self,
        room_id: &RoomId,
        user: &UserId,
        rules: &RoomVersionRules,
        now: &mut Places<'_>,
    ) -> Result<bool> {
        let Some(ban) = self.held_ban(room_id, user).await? else {
            return Ok(false);
        };
        let member = now.get(member_place(user.as_str())).await?;
        let changed = member.map(Pdu::event_id) != ban.member_event.as_deref();
        let by_another = member.is_some_and(|member| is_by_another(member, user, ban.is_ban));
        let why = if changed && by_another {
            "the state has a newer membership"
        } else {
            match self.services.store.get_event(&ban.event_id).await? {
                Some(event) if event.pdu.rejected() => {
                    if self.waits_for_member_event(&event.pdu, rules).await? {
                        return Ok(true);
                    }
                    "it was refused"
                }
                // The room was left and joined again, for one.
                Some(event) if changed && !event.soft_failed => {
                    "it was accepted, and the state is another one since"
                }
                _ => return Ok(true),
            }
        };
        self.let_go_of(&ban, why).await?;
        Ok(false)
    }

    /// A member event was accepted. If it is a ban that was held, the state of the room decides now.
    /// Should this fail, [`Self::has_held_ban`] finds that out later.
    pub(crate) async fn was_accepted(&self, event: &Pdu) {
        if let Err(error) = self.let_go_if_held(event).await {
            tracing::warn!(room_id = %event.room_id(), event_id = %event.event_id(), %error, "could not see whether a ban or kick that was accepted was held");
        }
    }

    async fn let_go_if_held(&self, event: &Pdu) -> Result<()> {
        if let Some((user, _)) = self.puts_in_or_out(event)
            && let Some(ban) = self.held_ban(event.room_id(), &user).await?
            && ban.event_id == event.event_id()
        {
            self.let_go_of(&ban, "it was accepted").await?;
        }
        Ok(())
    }

    /// A user of another server joins through this one. After a kick that is held they are heard
    /// again, if the room lets them in.
    pub(crate) async fn joins_through_us(
        &self,
        join: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<()> {
        let room_id = join.room_id();
        let _guard = self.services.lock_room(room_id).await;
        if let Some(kick) = self.held_ban(room_id, join.sender()).await?
            && !kick.is_ban
            && (Places::now(self, room_id).allow_with(&state_with(&kick, rules)?, join, rules))
                .await?
                .is_ok()
        {
            self.let_go_of(&kick, "the user came back").await?;
        }
        Ok(())
    }

    /// This server joined the room again, and the state that came with that takes the place of what
    /// was here. A ban that is held and not in it was taken back meanwhile. Caller holds the room lock.
    pub(crate) async fn keep_held_bans_of(&self, room_id: &RoomId, in_state: &HashSet<&EventId>) {
        let compared = async {
            let held = self.users_with_held_ban().await?;
            let users = held.get(room_id).map(|users| users.clone());
            for user in users.unwrap_or_default() {
                if let Some(ban) = self.held_ban(room_id, &user).await?
                    && !in_state.contains(&*ban.event_id)
                {
                    let why = "the room was joined again, and its state is without it";
                    self.let_go_of(&ban, why).await?;
                }
            }
            Ok::<_, Error>(())
        };
        if let Err(error) = compared.await {
            tracing::warn!(%room_id, %error, "could not see which bans still count after a join");
        }
    }

    /// The same as [`Self::weigh_member_event`] for those that the state of a room lacks here.
    /// Caller does not hold the room lock.
    pub(crate) async fn weigh_member_events(
        &self,
        room_id: &RoomId,
        mut events: Vec<Pdu>,
        rules: &RoomVersionRules,
    ) {
        events.retain(|event| self.puts_in_or_out(event).is_some());
        events.sort_by_key(|event| Reverse(event.depth()));
        for event in events.iter().take(MOST_HELD) {
            let _guard = self.services.lock_room(room_id).await;
            self.weigh_member_event(event, rules).await;
        }
    }

    /// A member event was refused, or waits for something. If it is a ban or a kick it may count all
    /// the same, and it may end one that does. Caller holds the room lock.
    pub(crate) async fn weigh_member_event(&self, event: &Pdu, rules: &RoomVersionRules) {
        if let Err(error) = self.weigh(event, rules).await {
            tracing::warn!(room_id = %event.room_id(), event_id = %event.event_id(), %error, "could not see whether a ban or kick is to be held");
        }
    }

    async fn weigh(&self, event: &Pdu, rules: &RoomVersionRules) -> Result<()> {
        let Some((user, membership)) = self.puts_in_or_out(event) else {
            return Ok(());
        };
        let (room_id, id) = (event.room_id(), event.event_id());
        let puts_out = matches!(membership.as_str(), "ban" | "leave");
        let held = self.held_ban(room_id, &user).await?;
        if held.is_none() && !puts_out {
            return Ok(());
        }
        let is_held = held.as_ref().is_some_and(|ban| ban.event_id == id);
        if !self.waits_for_member_event(event, rules).await? {
            if let Some(ban) = held.filter(|_| is_held) {
                self.let_go_of(&ban, "it is refused").await?;
            }
            return Ok(());
        }
        // Whether its sender has the power for it is asked once. Who loses that later had it then.
        if is_held {
            return Ok(());
        }
        // One that names an event of another room is refused for that.
        let links = self.foreign_links(room_id, std::slice::from_ref(event));
        if !links.await?.is_empty() {
            return Ok(());
        }
        let mut now = Places::now(self, room_id);
        // What somebody sends who is held themselves is not heard, but it can be their own way back.
        if event.sender() != user
            && (self.has_held_ban(room_id, event.sender(), rules, &mut now)).await?
        {
            return Ok(());
        }
        // The policy server is asked when this is judged. Until then nothing says that it signs it.
        if (now.policy().await?).is_some_and(|policy| {
            needs_signature(event.event_type(), event.state_key())
                && !policy.signed(event.raw(), rules)
        }) {
            return Ok(());
        }
        let depth_of = |event: &Pdu| i64::try_from(u64::from(event.depth())).unwrap_or(i64::MAX);
        let mut depth = depth_of(event);
        let after = (held.as_ref()).filter(|ban| event.auth_events().contains(&ban.event_id));
        if let Some(ban) = after {
            // It comes later, whatever depth they were given.
            depth = depth.max(ban.depth.saturating_add(1));
        }
        let changes = match &held {
            Some(ban) if ban.depth >= depth => return Ok(()),
            // Joining after something else says nothing of the kick. An invitation is by somebody
            // else, and it can cite a knock. The one who was banned cannot be invited.
            Some(_) if membership == "join" && after.is_none() => return Ok(()),
            Some(ban) => state_with(ban, rules)?,
            None => StatePdus::new(),
        };
        if now.allow_with(&changes, event, rules).await?.is_err() {
            return Ok(());
        }
        if !puts_out {
            return match held {
                Some(ban) => self.let_go_of(&ban, "the user came back").await,
                None => Ok(()),
            };
        }
        let is_ban = membership == "ban";
        let member = now.get(member_place(user.as_str())).await?;
        if member.is_some_and(|member| {
            is_by_another(member, &user, is_ban)
                && (depth_of(member) > depth || membership_in(member).as_deref() == Some("ban"))
        }) {
            // The state goes further than this, and so than what is held before it.
            return match held {
                Some(ban) => (self.let_go_of(&ban, "the state has a newer membership")).await,
                None => Ok(()),
            };
        }
        let ban = HeldBan {
            room_id: room_id.to_owned(),
            user_id: user,
            event_id: id.to_owned(),
            is_ban,
            depth,
            member_event: member.map(|member| member.event_id().to_owned()),
        };
        let most = i64::try_from(MOST_HELD).unwrap_or(i64::MAX);
        self.services.store.hold_ban(&ban, most).await?;
        let users = self.users_with_held_ban().await?;
        let mut here = users.entry(ban.room_id).or_default();
        here.insert(ban.user_id.clone());
        drop(here);
        tracing::info!(%room_id, event_id = %id, user_id = %ban.user_id, sender = %event.sender(), %membership, "a ban or kick cannot come into the state of the room for now. What its user sends is not shown");
        Ok(())
    }

    /// Whether nothing keeps a member event out but the one before it of the same user, which is
    /// missing here or waits for something itself, or that it was not looked at yet. Not when it was
    /// refused with all that it needs, and not when something else that it cites is not here.
    async fn waits_for_member_event(&self, event: &Pdu, rules: &RoomVersionRules) -> Result<bool> {
        if auth::check_size_limits(event).is_err() {
            return Ok(false);
        }
        let store = &self.services.store;
        let needed = auth_event_ids(event, event.room_id(), rules);
        let cited = store.get_events(&needed).await?;
        let lacking = (needed.iter())
            .filter(|id| find(&cited, id).is_none())
            .count();
        let rejected: Vec<&StoredEvent> = cited.iter().filter(|e| e.pdu.rejected()).collect();
        let theirs = member_place(event.state_key().unwrap_or_default());
        let place = |event: &StoredEvent| {
            let place = event.pdu.state_tuple();
            place.map(|(ty, key)| (ty, key.to_owned()))
        };
        match (lacking, rejected.as_slice()) {
            (0, []) => {
                let stored = store.get_event(event.event_id()).await?;
                let was_judged = stored.is_some_and(|event| !event.outlier && event.pdu.rejected());
                let lookup = |id: &EventId| find(&cited, id);
                Ok(!was_judged && passes_alone(event, rules, lookup))
            }
            // Nobody knows what is missing. All that it can cite beside that is here.
            (1, []) => {
                let mut places = auth::auth_types(event, rules)?;
                places.retain(|place| *place != theirs);
                Ok((places.iter())
                    .all(|wanted| cited.iter().any(|e| place(e).as_ref() == Some(wanted)))
                    && !cited
                        .iter()
                        .any(|event| place(event).as_ref() == Some(&theirs)))
            }
            (0, [one]) => {
                Ok(place(one).as_ref() == Some(&theirs) && !self.was_refused(one, rules).await?)
            }
            _ => Ok(false),
        }
    }

    /// Whether an event that is stored as rejected, or one that it rests on, was refused with all
    /// that it needs.
    async fn was_refused(&self, event: &StoredEvent, rules: &RoomVersionRules) -> Result<bool> {
        let mut look = vec![event.clone()];
        let mut seen = HashSet::new();
        while let Some(event) = look.pop() {
            if seen.len() >= MOST_LOOKED_AT {
                break;
            }
            if !seen.insert(event.event_id().to_owned()) {
                continue;
            }
            let needed = auth_event_ids(&event.pdu, event.pdu.room_id(), rules);
            let mut cited = self.services.store.get_events(&needed).await?;
            let lookup = |id: &EventId| find(&cited, id);
            if needed
                .iter()
                .all(|id| lookup(id).is_some_and(|event| !event.rejected()))
                && (!event.outlier || !passes_alone(&event.pdu, rules, lookup))
            {
                return Ok(true);
            }
            cited.retain(|event| event.pdu.rejected());
            look.append(&mut cited);
        }
        Ok(false)
    }
}

fn find(events: &[StoredEvent], id: &EventId) -> Option<Pdu> {
    let found = events.iter().find(|event| event.event_id() == id);
    found.map(|event| event.pdu.clone())
}
