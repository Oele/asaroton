//! Room upgrades: tombstone the old room and create a successor carrying its settings.

use asaroton_core::{Pdu, builder::random_room_id, room_version};
use ruma::room_version_rules::RoomIdFormatVersion;
use ruma::{OwnedRoomId, OwnedUserId, RoomId, RoomVersionId, UserId, events::StateEventType};
use serde_json::{Value, json};

use super::{
    LocalEvent,
    create::CreateRoomRequest,
    pipeline::RoomContext,
    power::{as_i64, integer_levels},
};
use crate::{Error, Result, Services};

/// State event types copied into the new room, in the order they are sent.
const COPIED_STATE: &[(&str, StateEventType)] = &[
    ("m.room.join_rules", StateEventType::RoomJoinRules),
    (
        "m.room.history_visibility",
        StateEventType::RoomHistoryVisibility,
    ),
    ("m.room.guest_access", StateEventType::RoomGuestAccess),
    ("m.room.name", StateEventType::RoomName),
    ("m.room.topic", StateEventType::RoomTopic),
    ("m.room.avatar", StateEventType::RoomAvatar),
    ("m.room.encryption", StateEventType::RoomEncryption),
    ("m.room.server_acl", StateEventType::RoomServerAcl),
];

impl Services {
    /// Upgrade `old_room` to `new_version`, returning the replacement room ID.
    pub async fn upgrade_room(
        &self,
        user: &UserId,
        old_room: &RoomId,
        new_version: RoomVersionId,
        additional_creators: Vec<OwnedUserId>,
    ) -> Result<OwnedRoomId> {
        self.require_joined(old_room, user).await?;
        let guard = self.lock_room(old_room).await;
        let mut ctx = self.room_context(old_room).await?;
        let new_rules =
            room_version::rules(&new_version).map_err(|_| Error::unsupported_room_version())?;

        // The tombstone names the successor, and the successor's create event names the
        // tombstone, as the last event of the old room. Up to version 11 a room ID is ours to
        // choose: it is chosen here, so that the tombstone has its final form before the
        // successor is made. Since version 12 the ID is the hash of the create event, which
        // cannot name an event that names that ID: `predecessor` has no `event_id` (the spec
        // allows that since v1.16; clients look for the tombstone), and the tombstone is made
        // again once the ID is known.
        //
        // Built, not yet stored: this checks the upgrader's power to send it. The lock on the
        // old room is held until it is sent, so it stays the event that comes next there.
        let chosen_id = (new_rules.room_id_format == RoomIdFormatVersion::V1)
            .then(|| random_room_id(&self.config.server_name));
        let tombstone = self.tombstone(
            &ctx,
            user,
            chosen_id
                .as_deref()
                .map_or("!pending", ruma::RoomId::as_str),
        )?;
        // A room with a policy server (Matrix v1.18): it has to sign the tombstone, which is
        // sent only after the successor exists. Asking about it beforehand (since version 12
        // about its first form) keeps a policy server that refuses or cannot be reached from
        // leaving a successor behind without a tombstone pointing at it.
        let tombstone = self.policy_sign_local(&ctx, tombstone).await?;

        // --- the successor --------------------------------------------------------------
        let mut creation_content = json!({ "predecessor": { "room_id": old_room } });
        if chosen_id.is_some() {
            creation_content["predecessor"]["event_id"] = json!(tombstone.event_id());
        }
        if let Some(old_create) = self
            .state_content(old_room, &StateEventType::RoomCreate, "")
            .await?
        {
            if let Some(t) = old_create.get("type") {
                creation_content["type"] = t.clone();
            }
            if let Some(f) = old_create.get("m.federate") {
                creation_content["m.federate"] = f.clone();
            }
        }
        // The spec has them ignored for a version without such creators.
        if new_rules.authorization.explicitly_privilege_room_creators
            && !additional_creators.is_empty()
        {
            creation_content["additional_creators"] = json!(additional_creators);
        }
        let mut initial_state = Vec::new();
        for (ty, st) in COPIED_STATE {
            if let Some(c) = self.state_content(old_room, st, "").await? {
                initial_state.push(((*ty).to_owned(), String::new(), c));
            }
        }
        let old_pl = self
            .state_content(old_room, &StateEventType::RoomPowerLevels, "")
            .await?;
        // Rooms with privileged creators must not list them in `users`.
        let mut new_pl = old_pl.clone().map(integer_levels);
        if new_rules.authorization.explicitly_privilege_room_creators
            && let Some(pl) = new_pl.as_mut()
            && let Some(Value::Object(users)) = pl.get_mut("users")
        {
            users.remove(user.as_str());
            for c in &additional_creators {
                users.remove(c.as_str());
            }
        }
        // The other way round: a creator whose power was implicit needs an explicit level in a
        // version without privileged creators, or they could not even restore the state.
        if !new_rules.authorization.explicitly_privilege_room_creators
            && let Some(Value::Object(pl)) = new_pl.as_mut()
            && let Value::Object(users) = pl.entry("users").or_insert_with(|| json!({}))
        {
            let current = users
                .get(user.as_str())
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if current < 100 {
                users.insert(user.to_string(), json!(100));
            }
        }
        let new_room = self
            .create_room(CreateRoomRequest {
                creator: user.to_owned(),
                room_version: Some(new_version),
                visibility: None,
                preset: None,
                name: None,
                topic: None,
                room_alias_name: None,
                invite: Vec::new(),
                is_direct: false,
                creation_content: Some(creation_content),
                power_level_content_override: new_pl,
                initial_state,
                room_id: chosen_id.clone(),
            })
            .await?;
        if self
            .store
            .get_room(old_room)
            .await?
            .is_some_and(|r| r.is_public)
        {
            self.store.set_room_public(&new_room, true).await?;
        }

        // --- tombstone and lock-down of the old room ------------------------------------
        let tombstone = if chosen_id.is_some() {
            tombstone
        } else {
            self.tombstone(&ctx, user, new_room.as_str())?
        };
        self.persist_built_event_locked(&mut ctx, tombstone).await?;
        if let Some(mut pl) = old_pl {
            // Above what every member has, or the room would not be closed at all; but an event
            // cannot have a higher integer than this.
            let closed = as_i64(pl.get("users_default"), 0)
                .saturating_add(1)
                .clamp(50, ruma::Int::MAX.into());
            let bump = |pl: &mut Value, key: &str| {
                if as_i64(pl.get(key), 0) < closed {
                    pl[key] = json!(closed);
                }
            };
            bump(&mut pl, "events_default");
            bump(&mut pl, "invite");
            // Best effort: the upgrader may lack the power to change power levels.
            let _ = self
                .send_state_locked(&mut ctx, old_room, user, "m.room.power_levels", "", pl)
                .await;
        }

        // --- aliases, push rules --------------------------------------------------------
        for alias in self.store.aliases_for_room(old_room).await? {
            if alias.alias.server_name() == self.config.server_name {
                let _ = self.store.delete_alias(&alias.alias).await;
                let _ = self
                    .store
                    .create_alias(asaroton_store::RoomAlias {
                        alias: alias.alias,
                        room_id: new_room.clone(),
                        creator: alias.creator,
                    })
                    .await;
            }
        }
        if let Some(canonical) = self
            .state_content(old_room, &StateEventType::RoomCanonicalAlias, "")
            .await?
            && canonical.get("alias").is_some_and(|a| !a.is_null())
        {
            let _ = self
                .send_state_locked(
                    &mut ctx,
                    old_room,
                    user,
                    "m.room.canonical_alias",
                    "",
                    json!({}),
                )
                .await;
            let _ = self
                .send_state(
                    &new_room,
                    user,
                    "m.room.canonical_alias",
                    "",
                    canonical,
                    None,
                )
                .await;
        }
        drop(guard);
        self.copy_room_push_rules(user, old_room, &new_room).await?;
        self.copy_room_tags(user, old_room, &new_room).await?;
        Ok(new_room)
    }

    /// The user's tags on the old room (a favourite, say) go along to the new one, unless it
    /// has tags already.
    pub(crate) async fn copy_room_tags(
        &self,
        user: &UserId,
        old_room: &RoomId,
        new_room: &RoomId,
    ) -> Result<()> {
        let tags = async |room| {
            let data = self.store.get_account_data(user, Some(room), "m.tag").await;
            data.map(|d| {
                d.map(|d| d.content).filter(|c| {
                    c.get("tags")
                        .and_then(Value::as_object)
                        .is_some_and(|t| !t.is_empty())
                })
            })
        };
        if let Some(old) = tags(old_room).await?
            && tags(new_room).await?.is_none()
        {
            let at = self
                .store
                .set_account_data(user, Some(new_room), "m.tag", &old)
                .await?;
            self.wake_when_reportable(
                asaroton_store::SyncStream::AccountData,
                at,
                vec![crate::Notification::User {
                    user_id: user.to_owned(),
                }],
            );
        }
        Ok(())
    }

    /// The tombstone `user` leaves in the room of `ctx`, built and authorised, not stored.
    fn tombstone(&self, ctx: &RoomContext, user: &UserId, successor: &str) -> Result<Pdu> {
        self.build_local_event_locked(
            ctx,
            LocalEvent::new(
                ctx.room_id.clone(),
                user.to_owned(),
                ruma::events::TimelineEventType::RoomTombstone,
            )
            .state_key("")
            .content(&json!({
                "body": "Continue the conversation in the new room.",
                "replacement_room": successor,
            }))?,
        )
    }

    /// Content of a current state event, if present.
    pub async fn state_content(
        &self,
        room_id: &RoomId,
        ty: &StateEventType,
        key: &str,
    ) -> Result<Option<Value>> {
        let Some(id) = self.store.current_state_event(room_id, ty, key).await? else {
            return Ok(None);
        };
        let Some(ev) = self.store.get_event(&id).await? else {
            return Ok(None);
        };
        Ok(serde_json::from_str(ev.pdu.content().get()).ok())
    }

    /// Room-specific push rules (keyed by room ID) follow the user into the new room.
    pub(crate) async fn copy_room_push_rules(
        &self,
        user: &UserId,
        old_room: &RoomId,
        new_room: &RoomId,
    ) -> Result<()> {
        let _turn = self.push_rules_turn(user).await;
        let Some((mut rules, _)) = self.store.get_push_rules(user).await? else {
            return Ok(());
        };
        let mut changed = false;
        if let Some(Value::Array(room_rules)) = rules.get_mut("room")
            && let Some(old) = room_rules
                .iter()
                .find(|r| r.get("rule_id").and_then(Value::as_str) == Some(old_room.as_str()))
                .cloned()
        {
            let mut new = old;
            new["rule_id"] = json!(new_room);
            room_rules
                .retain(|r| r.get("rule_id").and_then(Value::as_str) != Some(new_room.as_str()));
            room_rules.insert(0, new);
            changed = true;
        }
        for kind in ["override", "underride"] {
            if let Some(Value::Array(list)) = rules.get_mut(kind) {
                let mut extra = Vec::new();
                for r in list.iter() {
                    let targets_old =
                        r.get("conditions")
                            .and_then(Value::as_array)
                            .is_some_and(|conds| {
                                conds.iter().any(|c| {
                                    c.get("kind").and_then(Value::as_str) == Some("event_match")
                                        && c.get("key").and_then(Value::as_str) == Some("room_id")
                                        && c.get("pattern").and_then(Value::as_str)
                                            == Some(old_room.as_str())
                                })
                            });
                    if targets_old {
                        let mut n = r.clone();
                        n["rule_id"] = json!(format!(
                            "{}_{}",
                            r.get("rule_id").and_then(Value::as_str).unwrap_or(""),
                            new_room
                        ));
                        if let Some(Value::Array(conds)) = n.get_mut("conditions") {
                            for c in conds.iter_mut() {
                                if c.get("key").and_then(Value::as_str) == Some("room_id") {
                                    c["pattern"] = json!(new_room);
                                }
                            }
                        }
                        extra.push(n);
                    }
                }
                if !extra.is_empty() {
                    let mut merged = extra;
                    merged.append(list);
                    *list = merged;
                    changed = true;
                }
            }
        }
        if changed {
            let at = self.store.set_push_rules(user, &rules).await?;
            // Nothing older may stay in the cache (see `remember_push_rules`); a ruleset
            // that does not parse is not cached at all.
            match serde_json::from_value::<ruma::push::Ruleset>(rules) {
                Ok(parsed) => {
                    self.remember_push_rules(user, std::sync::Arc::new((parsed, at)));
                }
                Err(_) => {
                    self.push_rules_cache.remove(user);
                }
            }
            self.wake_when_reportable(
                asaroton_store::SyncStream::AccountData,
                at,
                vec![crate::notifier::Notification::User {
                    user_id: user.to_owned(),
                }],
            );
        }
        Ok(())
    }
}

impl Error {
    /// Convenience for handlers: the error for an unknown room.
    pub fn room_not_found() -> Self {
        Self::not_found("This room is not known to this server.")
    }
}
