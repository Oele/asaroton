//! Room upgrades: tombstone the old room and create a successor carrying its settings.

use std::collections::BTreeSet;

use asaroton_core::{Pdu, builder::random_room_id, canonical, room_version};
use ruma::room_version_rules::RoomIdFormatVersion;
use ruma::{OwnedRoomId, OwnedUserId, RoomId, RoomVersionId, UserId, events::StateEventType};
use serde_json::{Value, json};

use super::{
    LocalEvent,
    create::CreateRoomRequest,
    pipeline::{MAX_CONTENT_BYTES, RoomContext},
    power::{as_i64, highest_level, integer_levels, raise_tombstone, user_power_level},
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
        let mut ctx = self.room_context(old_room, &[user]).await?;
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
        let successor = chosen_id
            .as_deref()
            .map_or("!pending", ruma::RoomId::as_str);
        let tombstone = self.tombstone(&mut ctx, user, successor).await?;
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
        initial_state.extend(self.space_links(&ctx).await?);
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
        // Whatever the old room asked for: nobody chose that for a version with such creators.
        if new_rules.authorization.explicitly_privilege_room_creators
            && let Some(pl) = new_pl.as_mut()
        {
            raise_tombstone(pl);
        }
        // The other way round: a creator whose power was implicit needs an explicit level in a
        // version without privileged creators, or they could not even restore the state. What
        // takes a level that nobody has (a tombstone in version 12), nobody could ever do again.
        if !new_rules.authorization.explicitly_privilege_room_creators
            && let Some(Value::Object(pl)) = new_pl.as_mut()
        {
            let mut least = 100;
            if user_power_level(&ctx.state, user, &ctx.rules) == i64::MAX {
                least = highest_level(pl).max(least);
            }
            if let Value::Object(users) = pl.entry("users").or_insert_with(|| json!({})) {
                let current = users
                    .get(user.as_str())
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                if current < least {
                    users.insert(user.to_string(), json!(least));
                }
            }
        }
        let privileged = new_rules.authorization.explicitly_privilege_room_creators;
        initial_state.retain(|(ty, key, _)| {
            key.is_empty() || privileged || may_send_state(new_pl.as_ref(), user, ty)
        });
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
            self.store.set_room_public(old_room, false).await?;
        }

        // --- tombstone and lock-down of the old room ------------------------------------
        let tombstone = if chosen_id.is_some() {
            tombstone
        } else {
            self.tombstone(&mut ctx, user, new_room.as_str()).await?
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
        self.store.move_room_aliases(old_room, &new_room).await?;
        let moved = self.store.aliases_for_room(&new_room).await?;
        let moved: BTreeSet<_> = moved.iter().map(|a| a.alias.to_string()).collect();
        if let Some(canonical) = self
            .state_content(old_room, &StateEventType::RoomCanonicalAlias, "")
            .await?
            && let (Some(goes), stays) = split_aliases(&canonical, &moved)
        {
            const TYPE: &str = "m.room.canonical_alias";
            let _ = self
                .send_state_locked(&mut ctx, old_room, user, TYPE, "", stays)
                .await;
            let _ = self.send_state(&new_room, user, TYPE, "", goes, None).await;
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
        let _turn = self.room_tags_turn(user, new_room).await;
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

    /// The state events with a state key that go along to a successor: the rooms of a space, the
    /// spaces that a room is in, and the slots for calls. A link without `via` is one that was
    /// taken away.
    async fn space_links(&self, ctx: &RoomContext) -> Result<Vec<(String, String, Value)>> {
        let mut found = Vec::new();
        // In their order in the space, which can be the order in which they were sent.
        for child in self.space_children(&ctx.room_id).await? {
            if let Some(key) = child["state_key"].as_str() {
                found.push(("m.space.child", key.to_owned(), child["content"].clone()));
            }
        }
        for ((ty, key), pdu) in &ctx.state {
            let ty = match ty {
                StateEventType::SpaceParent => "m.space.parent",
                ty if ty.to_string() == "m.rtc.slot" => "m.rtc.slot",
                _ => continue,
            };
            let content: Value = serde_json::from_str(pdu.content().get())?;
            let there = match ty {
                "m.space.parent" => content["via"].as_array().is_some_and(|v| !v.is_empty()),
                _ => content.as_object().is_some_and(|c| !c.is_empty()),
            };
            if there {
                found.push((ty, key.clone(), content));
            }
        }
        // What the other room took and a new one would not (from a server with other limits, or
        // in an older room version) stays behind: it is not worth the whole upgrade.
        found.retain(|(_, key, content)| {
            !key.is_empty()
                && !key.starts_with('@')
                && key.len() <= 255
                && canonical::from_json_value(content.clone()).is_ok_and(|c| {
                    let c = canonical::to_string(&c);
                    c.len() <= MAX_CONTENT_BYTES
                        && canonical::levels(c.as_bytes()) <= canonical::MAX_LEVELS
                })
        });
        Ok(found
            .into_iter()
            .map(|(ty, key, content)| (ty.to_owned(), key, content))
            .collect())
    }

    /// The tombstone `user` leaves in the room of `ctx`, built and authorised, not stored.
    async fn tombstone(
        &self,
        ctx: &mut RoomContext,
        user: &UserId,
        successor: &str,
    ) -> Result<Pdu> {
        let event = LocalEvent::new(
            ctx.room_id.clone(),
            user.to_owned(),
            ruma::events::TimelineEventType::RoomTombstone,
        )
        .state_key("")
        .content(&json!({
            "body": "Continue the conversation in the new room.",
            "replacement_room": successor,
        }))?;
        self.build_local_event_locked(ctx, event).await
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

    /// Room-specific push rules (keyed by room ID) follow the user into the new room, unless
    /// there is one for that room already: the user's choice since.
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
        let has_own = ["room", "override", "underride"].into_iter().any(|kind| {
            let rules = rules.get(kind).and_then(Value::as_array);
            rules
                .into_iter()
                .flatten()
                .any(|r| rule_is_for(kind, r, new_room))
        });
        if has_own {
            return Ok(());
        }
        let mut changed = false;
        if let Some(Value::Array(room_rules)) = rules.get_mut("room")
            && let Some(old) = room_rules
                .iter()
                .find(|r| rule_is_for("room", r, old_room))
                .cloned()
        {
            let mut new = old;
            new["rule_id"] = json!(new_room);
            room_rules.insert(0, new);
            changed = true;
        }
        for kind in ["override", "underride"] {
            if let Some(Value::Array(list)) = rules.get_mut(kind) {
                let mut extra = Vec::new();
                for r in list.iter() {
                    if rule_is_for(kind, r, old_room) {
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

/// Whether a push rule is for one room: by its ID, or by a condition in the kinds that have them.
fn rule_is_for(kind: &str, rule: &Value, room: &RoomId) -> bool {
    if kind == "room" {
        return rule["rule_id"] == room.as_str();
    }
    let conditions = rule.get("conditions").and_then(Value::as_array);
    conditions.into_iter().flatten().any(|c| {
        c["kind"] == "event_match" && c["key"] == "room_id" && c["pattern"] == room.as_str()
    })
}

/// Whether `user` may send state events of this type by these power levels.
fn may_send_state(levels: Option<&Value>, user: &UserId, ty: &str) -> bool {
    let Some(levels) = levels else {
        return true;
    };
    let default = as_i64(levels.get("state_default"), 50);
    let needed = as_i64(levels["events"].get(ty), default);
    let default = as_i64(levels.get("users_default"), 0);
    as_i64(levels["users"].get(user.as_str()), default) >= needed
}

/// The aliases in the content of `m.room.canonical_alias` that lead to the successor of the room
/// now, if there are any, and those that still lead to the room itself: other servers move their
/// aliases themselves.
fn split_aliases(canonical: &Value, moved: &BTreeSet<String>) -> (Option<Value>, Value) {
    let part = |wanted: bool| {
        let belongs = |alias: &Value| alias.as_str().is_some_and(|a| moved.contains(a) == wanted);
        let mut part = json!({});
        if let Some(alias) = canonical.get("alias").filter(|a| belongs(a)) {
            part["alias"] = alias.clone();
        }
        let others = canonical.get("alt_aliases").and_then(Value::as_array);
        let others: Vec<_> = others
            .into_iter()
            .flatten()
            .filter(|a| belongs(a))
            .collect();
        if !others.is_empty() {
            part["alt_aliases"] = json!(others);
        }
        part
    };
    let goes = part(true);
    let any = goes.as_object().is_some_and(|goes| !goes.is_empty());
    (any.then_some(goes), part(false))
}

impl Error {
    /// Convenience for handlers: the error for an unknown room.
    pub fn room_not_found() -> Self {
        Self::not_found("This room is not known to this server.")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::json;

    use super::split_aliases;

    #[test]
    fn only_moved_aliases_go_to_the_successor() {
        let ours = BTreeSet::from(["#a:here".to_owned(), "#b:here".to_owned()]);
        let split = |canonical| split_aliases(&canonical, &ours);
        assert_eq!(
            split(json!({ "alias": "#a:here", "alt_aliases": ["#b:here"] })),
            (
                Some(json!({ "alias": "#a:here", "alt_aliases": ["#b:here"] })),
                json!({})
            )
        );
        assert_eq!(
            split(json!({ "alias": "#a:here", "alt_aliases": ["#c:there", "#b:here"] })),
            (
                Some(json!({ "alias": "#a:here", "alt_aliases": ["#b:here"] })),
                json!({ "alt_aliases": ["#c:there"] })
            )
        );
        let elsewhere = json!({ "alias": "#c:there" });
        assert_eq!(split(elsewhere.clone()), (None, elsewhere));
        assert_eq!(split(json!({})), (None, json!({})));
    }
}
