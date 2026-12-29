//! Tying up the loose ends of a room.
//!
//! An event that no other names yet is a tip of its room (a forward extremity), and the state
//! of the room is worked out over all of them. Ordinary events tie them up: each names the
//! tips its server knows. In a room where nobody of this server writes they stay, and any
//! member's server can add them without end. When there are more than one event can name, this
//! server sends an event for no other reason than to tie them up (tracker #558).

use asaroton_core::Pdu;
use asaroton_store::SyncStream;
use ruma::{
    OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
};
use serde_json::{Value, json};

use super::{
    LocalEvent,
    membership::SERVER_SET_JOIN_FIELDS,
    pipeline::{MAX_PREV_EVENTS, RoomContext},
    power,
};
use crate::{Error, Notification, Result, Services};

/// The type of an event that only ties up others. Synapse sends the same.
const TIE: &str = "org.matrix.dummy_event";

/// Whether the event only ties up others.
pub fn is_tie(pdu: &Pdu) -> bool {
    pdu.event_type().to_string() == TIE
}

impl Services {
    /// Ties up tips of a room that has this many, when that is more than one event can name.
    /// Caller holds the room lock.
    pub async fn tie_up_tips(&self, room_id: &RoomId, tips: usize) {
        if tips <= MAX_PREV_EVENTS {
            return;
        }
        let tied = async {
            let ctx = self.room_context(room_id, &[]).await?;
            self.send_tie(ctx, tips > 2 * MAX_PREV_EVENTS).await
        };
        match tied.await {
            Ok(Some(_)) => {}
            Ok(None) => tracing::debug!(%room_id, tips, "nobody here can tie up the tips"),
            Err(error) => {
                tracing::info!(%room_id, tips, %error, "the tips of a room could not be tied up");
            }
        }
    }

    /// Brings state into a room that it should have had here before: it was left out when this
    /// server joined, or after a gap, as it could not be checked then. Unless it `replaces` what
    /// the room has by now, only that counts of it which the room has nothing in the place of.
    ///
    /// An event of ours that ties up the tips carries it. So what is built on that has it too, and
    /// the servers that are in the room by this state hear where the room is. Gives whether there
    /// was anything to bring in.
    /// Caller holds the room lock.
    pub async fn bring_in_state(
        &self,
        room_id: &RoomId,
        found: &[Pdu],
        replaces: bool,
    ) -> Result<bool> {
        let members: Vec<OwnedUserId> = (found.iter())
            .filter(|pdu| pdu.event_type() == &TimelineEventType::RoomMember)
            .filter_map(|pdu| UserId::parse(pdu.state_key()?).ok())
            .collect();
        let members: Vec<&UserId> = members.iter().map(|user| &**user).collect();
        let mut ctx = self.room_context(room_id, &members).await?;
        for pdu in found {
            let Some((kind, key)) = pdu.state_tuple() else {
                continue;
            };
            let key = (kind, key.to_owned());
            let brings = match ctx.state.get(&key) {
                Some(held) => replaces && held.event_id() != pdu.event_id(),
                None => true,
            };
            if brings {
                ctx.brought_in
                    .push((key.clone(), pdu.event_id().to_owned()));
                ctx.state.insert(key, pdu.clone());
            }
        }
        if ctx.brought_in.is_empty() {
            return Ok(false);
        }
        // Where the state has no group yet, the event gets one with all of it.
        if let Some(group) = ctx.state_group {
            let store = &self.store;
            let group = store.create_state_group(room_id, Some(group), &ctx.brought_in);
            ctx.state_group = Some(group.await?);
        }
        let Some(position) = self.send_tie(ctx, true).await? else {
            return Err(Error::internal(format!(
                "nobody here can bring state into {room_id}"
            )));
        };
        self.recheck_guest_access(room_id);
        // Who is not in the room any more by this hears nothing of the event itself.
        let mut wake = Vec::new();
        for user in members.into_iter().filter(|user| self.is_local(user)) {
            self.unread_may_be_lower(user);
            wake.push(Notification::User {
                user_id: user.to_owned(),
            });
        }
        self.wake_when_reportable(SyncStream::Events, position, wake);
        Ok(true)
    }

    /// `needed`: where nobody here may write, a membership goes out again. Gives where the event is
    /// in the stream.
    async fn send_tie(&self, mut ctx: RoomContext, needed: bool) -> Result<Option<i64>> {
        let Some(sender) = self.strongest_local_member(&mut ctx).await? else {
            return Ok(None);
        };
        let kind = TimelineEventType::from(TIE);
        let level = power::event_level(&ctx.state, &kind, false);
        if power::user_power_level(&ctx.state, &sender, &ctx.rules) >= level {
            // Clients have no use for it, so it is stored as one they do not get to see.
            let tie = LocalEvent::new(ctx.room_id.clone(), sender, kind);
            let pdu = self.build_local_event_locked(&mut ctx, tie).await?;
            let sent = self
                .persist_own_event_locked(&mut ctx, pdu, None, true)
                .await?;
            return Ok(Some(sent.stream_ordering));
        }
        // Nobody here may write. What a member may always send is their own membership, which
        // clients do get to see: only when it has to be.
        let member = ctx.member(&sender)?.filter(|_| needed);
        let Some(mut content) =
            member.and_then(|member| serde_json::from_str::<Value>(member.content().get()).ok())
        else {
            return Ok(None);
        };
        // By this event the room counts as having their profile, so it is to have it.
        let _turn = self.profile_turn(&sender).await;
        if self.awaits_profile(&sender, &ctx.room_id).await? {
            content = self.member_content_for(&sender, "join", None).await?;
        }
        if let Some(content) = content.as_object_mut() {
            content.retain(|field, _| !SERVER_SET_JOIN_FIELDS.contains(&field.as_str()));
        }
        let tie = LocalEvent::new(
            ctx.room_id.clone(),
            sender.clone(),
            TimelineEventType::RoomMember,
        )
        .state_key(sender)
        .content(&content)?;
        let sent = self.send_local_event_locked(&mut ctx, tie).await?;
        Ok(Some(sent.stream_ordering))
    }

    /// The member of this server with the most power in the room.
    async fn strongest_local_member(&self, ctx: &mut RoomContext) -> Result<Option<OwnedUserId>> {
        let levels = ctx.get(StateEventType::RoomPowerLevels, "")?;
        let levels: Value = levels
            .and_then(|levels| serde_json::from_str(levels.content().get()).ok())
            .unwrap_or_else(|| json!({}));
        let named = levels["users"].as_object().into_iter().flatten();
        let named = named.filter_map(|(user, _)| UserId::parse(user).ok());
        let mut ours: Vec<OwnedUserId> = named
            .chain(power::creators(&ctx.state, &ctx.rules))
            .filter(|user| self.is_local(user))
            .collect();
        // Whoever has no level by name has the same as all others: any one of those will do.
        let more = i64::try_from(ours.len())
            .unwrap_or(i64::MAX)
            .saturating_add(1);
        let others = (self.store)
            .members_of_server(&ctx.room_id, &self.config.server_name, more)
            .await?;
        let other = others.into_iter().find(|m| !ours.contains(&m.user_id));
        ours.extend(other.map(|m| m.user_id));
        let looked_up: Vec<&UserId> = ours.iter().map(|user| &**user).collect();
        self.look_up_members(ctx, &looked_up).await?;
        let mut strongest = None;
        for user in ours {
            if ctx.membership(&user)? == Some(MembershipState::Join) {
                let power = power::user_power_level(&ctx.state, &user, &ctx.rules);
                strongest = strongest.max(Some((power, user)));
            }
        }
        Ok(strongest.map(|(_, user)| user))
    }
}
