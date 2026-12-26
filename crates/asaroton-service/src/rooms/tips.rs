//! Tying up the loose ends of a room.
//!
//! An event that no other names yet is a tip of its room (a forward extremity), and the state
//! of the room is worked out over all of them. Ordinary events tie them up: each names the
//! tips its server knows. In a room where nobody of this server writes they stay, and any
//! member's server can add them without end. When there are more than one event can name, this
//! server sends an event for no other reason than to tie them up (tracker #558).

use asaroton_core::Pdu;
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
use crate::{Result, Services};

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
        match self.send_tie(room_id, tips).await {
            Ok(true) => {}
            Ok(false) => tracing::debug!(%room_id, tips, "nobody here can tie up the tips"),
            Err(error) => {
                tracing::info!(%room_id, tips, %error, "the tips of a room could not be tied up");
            }
        }
    }

    async fn send_tie(&self, room_id: &RoomId, tips: usize) -> Result<bool> {
        let mut ctx = self.room_context(room_id).await?;
        let Some(sender) = self.strongest_local_member(&ctx) else {
            return Ok(false);
        };
        let kind = TimelineEventType::from(TIE);
        let level = power::event_level(&ctx.state, &kind, false);
        if power::user_power_level(&ctx.state, &sender, &ctx.rules) >= level {
            // Clients have no use for it, so it is stored as one they do not get to see.
            let tie = LocalEvent::new(room_id.to_owned(), sender, kind);
            let pdu = self.build_local_event_locked(&ctx, tie)?;
            self.persist_own_event_locked(&mut ctx, pdu, None, true)
                .await?;
            return Ok(true);
        }
        // Nobody here may write. What a member may always send is their own membership, which
        // clients do get to see: only when it has to be.
        let Some(mut content) = (tips > 2 * MAX_PREV_EVENTS)
            .then(|| ctx.get(StateEventType::RoomMember, sender.as_str()))
            .flatten()
            .and_then(|member| serde_json::from_str::<Value>(member.content().get()).ok())
        else {
            return Ok(false);
        };
        if let Some(content) = content.as_object_mut() {
            content.retain(|field, _| !SERVER_SET_JOIN_FIELDS.contains(&field.as_str()));
        }
        let tie = LocalEvent::new(
            room_id.to_owned(),
            sender.clone(),
            TimelineEventType::RoomMember,
        )
        .state_key(sender)
        .content(&content)?;
        self.send_local_event_locked(&mut ctx, tie).await?;
        Ok(true)
    }

    /// The member of this server with the most power in the room.
    fn strongest_local_member(&self, ctx: &RoomContext) -> Option<OwnedUserId> {
        let here = |user: &UserId| {
            self.is_local(user) && ctx.membership(user) == Some(MembershipState::Join)
        };
        // Whoever has no level by name has the same as all others: any one of those will do.
        let levels = ctx.get(StateEventType::RoomPowerLevels, "");
        let levels: Value = levels
            .and_then(|levels| serde_json::from_str(levels.content().get()).ok())
            .unwrap_or_else(|| json!({}));
        let named = levels["users"].as_object().into_iter().flatten();
        let named = named.filter_map(|(user, _)| UserId::parse(user).ok());
        let mut named: Vec<OwnedUserId> = named
            .chain(power::creators(&ctx.state, &ctx.rules))
            .filter(|user| here(user))
            .collect();
        let other = ctx.state.keys().find_map(|(kind, user)| {
            let user =
                (*kind == StateEventType::RoomMember).then(|| UserId::parse(user).ok())??;
            (!named.contains(&user) && here(&user)).then_some(user)
        });
        named.extend(other);
        let power = |user: &OwnedUserId| power::user_power_level(&ctx.state, user, &ctx.rules);
        named.into_iter().max_by_key(power)
    }
}
