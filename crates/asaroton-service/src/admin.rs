//! Server administration: room deletion, history purging and retention.

use std::{
    collections::{BTreeSet, HashSet},
    time::{Duration, Instant},
};

use asaroton_store::{OldHistory, RoomRemains};
use ruma::{
    OwnedRoomId, OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
};
use serde_json::{Value, json};

use crate::{
    Error, Result, Services,
    admin_tasks::AdminTask,
    keep_going::keep_going,
    rooms::{LocalEvent, membership::join_rule, pipeline::RoomContext, power},
};

/// How many events of a purge go at a time.
const PURGE_PART: i64 = 500;

/// The deleted rooms of which the rest is being removed right now.
pub(crate) type Removals = parking_lot::Mutex<HashSet<OwnedRoomId>>;

struct Removal<'a>(&'a Removals, OwnedRoomId);

impl Drop for Removal<'_> {
    fn drop(&mut self) {
        self.0.lock().remove(&self.1);
    }
}

/// What deleting a room did.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct RoomDeletion {
    pub kicked_users: Vec<OwnedUserId>,
    pub failed_to_kick_users: Vec<OwnedUserId>,
    pub local_aliases: Vec<String>,
    pub new_room_id: Option<OwnedRoomId>,
}

/// See [`Services::room_admin_grant`].
struct AdminGrant {
    /// Who gives it.
    actor: OwnedUserId,
    /// Whether the target needs an invitation as well.
    invite: bool,
    /// The new power levels, unless the target has that power already.
    event: Option<LocalEvent>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(default)]
pub struct ShutdownRoom {
    pub block: bool,
    pub purge: bool,
    pub force_purge: bool,
    pub new_room_user_id: Option<OwnedUserId>,
    pub room_name: Option<String>,
    pub message: Option<String>,
}

impl Default for ShutdownRoom {
    fn default() -> Self {
        Self {
            block: false,
            purge: true,
            force_purge: false,
            new_room_user_id: None,
            room_name: None,
            message: None,
        }
    }
}

impl Services {
    pub async fn account_rate(&self, user: &UserId) -> Option<(u32, u32)> {
        self.account_rates.read().await.get(user.as_str()).copied()
    }

    pub async fn set_account_rate(&self, user: &UserId, rate: Option<(u32, u32)>) -> Result<()> {
        let mut rates = self.account_rates.write().await;
        self.store.set_account_rate(user, rate).await?;
        if let Some(rate) = rate {
            rates.insert(user.to_string(), rate);
        } else {
            rates.remove(user.as_str());
        }
        Ok(())
    }

    /// Grant the target the power of the highest-ranked joined local room administrator.
    /// Reading, editing and sending the levels use the same lock as ordinary room events.
    pub async fn make_room_admin(
        &self,
        operator: &UserId,
        room_id: &RoomId,
        target: &UserId,
    ) -> Result<()> {
        // An appservice that is asked for the user answers in its own time. The room does not
        // wait for that.
        let account = self.store.get_user(target).await?;
        let exists = !self.is_local(target)
            || account.is_some()
            || self.query_appservice_user(target).await?;
        let mut guard = self.lock_room(room_id).await;
        let mut ctx = self
            .room_context(room_id, &[target])
            .await
            .map_err(|e| match e {
                Error::Matrix {
                    kind: ruma::api::error::ErrorKind::NotFound,
                    ..
                } => Error::unknown("This homeserver has no state for the requested room."),
                other => other,
            })?;
        let mut grant = self.room_admin_grant(&mut ctx, target).await?;
        if !exists {
            return Err(Error::not_found("Target user does not exist."));
        }
        if account.is_some_and(|account| account.is_deactivated) {
            return Err(Error::invalid_param("This account is deactivated."));
        }
        let build_grant = async |ctx: &mut RoomContext, event| {
            self.build_local_event_locked(ctx, event)
                .await
                .map_err(|e| match e {
                    Error::Matrix {
                        kind: ruma::api::error::ErrorKind::Forbidden,
                        ..
                    } => Error::unknown(
                        "The joined local members lack permission to change room roles.",
                    ),
                    other => other,
                })
        };
        let actor = grant.actor.clone();
        if grant.invite {
            // Check the grant before inviting anyone.
            if let Some(event) = &grant.event {
                build_grant(&mut ctx, event.clone()).await?;
            }
            drop(guard);
            // Who invites learns nothing of an invitation that is ignored. An administrator does:
            // without it there is nobody to have the role.
            self.invite_user(room_id, &actor, target, None, false)
                .await
                .map_err(|e| match e {
                    Error::InviteIgnored => Error::forbidden(
                        "The account ignores invitations from this room's administrator.",
                    ),
                    other => other,
                })?;
            // The room has changed, by the invitation and maybe by others.
            guard = self.lock_room(room_id).await;
            ctx = self.room_context(room_id, &[target]).await?;
            grant = self.room_admin_grant(&mut ctx, target).await?;
        }
        if let Some(event) = grant.event {
            let pdu = build_grant(&mut ctx, event).await?;
            self.persist_built_event_locked(&mut ctx, pdu).await?;
        }
        drop(guard);
        tracing::info!(
            target: "asaroton::admin",
            %operator, %room_id, target_user = %target, acting_user = %actor,
            "make_room_admin request handled"
        );
        Ok(())
    }

    /// What it takes to give `target` the power of the highest-ranked joined local room
    /// administrator.
    async fn room_admin_grant(&self, ctx: &mut RoomContext, target: &UserId) -> Result<AdminGrant> {
        let previous = ctx.get(StateEventType::RoomPowerLevels, "")?;
        let has_levels = previous.is_some();
        let mut content = match previous {
            Some(pdu) => serde_json::from_str::<Value>(pdu.content().get())?,
            None => json!({}),
        };
        let (actor, actor_power) = self
            .room_admin_sender(ctx, &content, has_levels)
            .await?
            .ok_or_else(|| {
                Error::unknown("No eligible member from this homeserver is joined to the room.")
            })?;
        if actor_power < power::event_level(&ctx.state, &TimelineEventType::RoomPowerLevels, true) {
            return Err(Error::unknown(
                "The joined local members lack permission to change room roles.",
            ));
        }
        let invite = match ctx.membership(target)? {
            Some(MembershipState::Ban) => {
                return Err(Error::forbidden("User is banned from the room."));
            }
            Some(MembershipState::Join | MembershipState::Invite) => false,
            _ => join_rule(ctx)? != "public",
        };
        if invite && !power::can(&ctx.state, &actor, "invite", &ctx.rules) {
            return Err(Error::forbidden(
                "The room administrator cannot invite this user.",
            ));
        }

        // The privilege of v12 creators is inherent. They can grant level 100 here.
        let grant = if actor_power == i64::MAX {
            100
        } else {
            actor_power
        };
        let grant_event = if power::user_power_level(&ctx.state, target, &ctx.rules) < grant {
            let users = content
                .as_object_mut()
                .ok_or_else(|| Error::bad_json("Invalid room power levels."))?
                .entry("users")
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .ok_or_else(|| Error::bad_json("Invalid room user power levels."))?;
            // Before the first power-level event a legacy creator has implicit PL100.
            if !has_levels && !ctx.rules.authorization.explicitly_privilege_room_creators {
                users.insert(actor.to_string(), json!(actor_power));
            }
            users.insert(target.to_string(), json!(grant));
            let event = LocalEvent::new(
                ctx.room_id.clone(),
                actor.clone(),
                TimelineEventType::RoomPowerLevels,
            )
            .state_key("")
            .content(&content)?;
            Some(event)
        } else {
            None
        };
        Ok(AdminGrant {
            actor,
            invite,
            event: grant_event,
        })
    }

    async fn room_admin_sender(
        &self,
        ctx: &mut RoomContext,
        levels: &Value,
        has_levels: bool,
    ) -> Result<Option<(OwnedUserId, i64)>> {
        let creators = power::creators(&ctx.state, &ctx.rules);
        let users = levels.get("users").and_then(Value::as_object);
        let named: Vec<(&UserId, &Value)> = (users.into_iter().flatten())
            .filter_map(|(id, level)| Some((<&UserId>::try_from(id.as_str()).ok()?, level)))
            .collect();
        let ours: Vec<&UserId> = (creators.iter().map(|id| &**id))
            .chain(named.iter().map(|(id, _)| *id))
            .filter(|id| self.is_local(id))
            .collect();
        self.look_up_members(ctx, &ours).await?;
        let mut joined = HashSet::new();
        for id in ours {
            if ctx.membership(id)? == Some(MembershipState::Join) {
                joined.insert(id);
            }
        }
        let privileged = ctx.rules.authorization.explicitly_privilege_room_creators;
        if (privileged || !has_levels)
            && let Some(id) = creators.iter().find(|id| joined.contains(&***id))
        {
            let power = if privileged { i64::MAX } else { 100 };
            return Ok(Some((id.clone(), power)));
        }
        Ok(named
            .into_iter()
            .filter(|(id, _)| joined.contains(id))
            .filter_map(|(id, level)| {
                // Older room versions permitted integer strings in power levels.
                let value = level.as_i64().or_else(|| level.as_str()?.parse().ok())?;
                Some((id, value))
            })
            .max_by_key(|(_, value)| *value)
            .map(|(id, value)| (id.to_owned(), value)))
    }

    pub async fn shutdown_room(
        &self,
        room_id: &RoomId,
        request: &ShutdownRoom,
        operator: &UserId,
        task: &AdminTask,
    ) -> Result<RoomDeletion> {
        // Wait for outbound joins that began before the shutdown task was registered.
        let admission = self.lock_room_admission(room_id).await;
        {
            let _guard = self.lock_room(room_id).await;
            if request.block {
                self.store.set_room_block(room_id, Some(operator)).await?;
            }
            if !self.store.room_exists(room_id).await? {
                if request.block {
                    return Ok(RoomDeletion::default());
                }
                return Err(Error::not_found("There is no local room record to remove."));
            }
        }
        let mut out = RoomDeletion::default();
        if let Some(owner) = &request.new_room_user_id {
            let room = self
                .create_room(crate::rooms::create::CreateRoomRequest {
                    creator: owner.clone(),
                    room_version: None,
                    visibility: None,
                    preset: None,
                    name: Some(
                        request
                            .room_name
                            .clone()
                            .unwrap_or_else(|| "Room update".into()),
                    ),
                    topic: None,
                    room_alias_name: None,
                    invite: vec![],
                    is_direct: false,
                    creation_content: None,
                    power_level_content_override: None,
                    initial_state: vec![],
                    room_id: None,
                })
                .await?;
            self.send_message(&room, owner, None, "shutdown-notice", "m.room.message",
                json!({"msgtype":"m.notice","body":request.message.as_deref().unwrap_or("A server administrator has closed the previous room.")}), None, None).await?;
            out.new_room_id = Some(room);
        }
        for m in self.store.members(room_id, None).await? {
            if !self.is_local(&m.user_id)
                || !matches!(
                    m.membership,
                    MembershipState::Join | MembershipState::Invite | MembershipState::Knock
                )
            {
                continue;
            }
            let moved = async {
                let account = self.store.get_user(&m.user_id).await?;
                if let (Some(new_room), Some(owner)) = (&out.new_room_id, &request.new_room_user_id)
                    && &m.user_id != owner
                    && !account.is_some_and(|account| account.is_deactivated)
                {
                    self.invite_user(new_room, owner, &m.user_id, None, false)
                        .await?;
                    if m.membership == MembershipState::Join {
                        self.join_local_room(new_room, &m.user_id, None).await?;
                    }
                }
                self.leave_room(
                    room_id,
                    &m.user_id,
                    Some("Closed by a homeserver administrator"),
                )
                .await
            }
            .await;
            match moved {
                Ok(_) => out.kicked_users.push(m.user_id),
                Err(e) => {
                    tracing::warn!(user=%m.user_id, error=%e, "room shutdown could not move a local member");
                    out.failed_to_kick_users.push(m.user_id);
                }
            }
        }
        // Those of other servers' users too: nobody gets a token for the room from here on.
        let in_calls = if self.has_rtc() {
            self.store.rtc_participants_in(room_id).await?
        } else {
            Vec::new()
        };
        if request.purge {
            // The other servers are only told of those leaves by what is in the queues.
            self.fan_outs.room_done(room_id).await?;
        }
        let guard = self.lock_room(room_id).await;
        self.keep_leaves_for_appservices(room_id).await?;
        for alias in self.store.aliases_for_room(room_id).await? {
            out.local_aliases.push(alias.alias.to_string());
            if out.new_room_id.is_none() {
                self.store.delete_alias(&alias.alias).await?;
            }
        }
        if let Some(new_room) = &out.new_room_id {
            self.store.move_room_aliases(room_id, new_room).await?;
        }
        self.store.set_room_public(room_id, false).await?;
        self.leave_appservice_directories(room_id).await?;
        let purges = request.purge && (out.failed_to_kick_users.is_empty() || request.force_purge);
        if purges {
            self.store.remove_room(room_id).await?;
            self.forget_room_context(room_id);
            self.people.read_again(room_id);
            self.federation().forget_room(room_id);
            // Their memberships went with the room.
            for user in &out.failed_to_kick_users {
                self.unread_may_be_lower(user);
            }
        }
        // Nobody has to wait for the rest of it.
        drop((guard, admission));
        self.remove_from_calls(&in_calls, "room deleted").await;
        if purges {
            task.note(self.store.as_ref(), &json!(out).to_string())
                .await;
            if let Err(e) = self.remove_room_remains(room_id).await {
                tracing::error!(%room_id, error = %e, "not all of a deleted room could be removed: the hourly clean-up goes on with it");
            }
        }
        Ok(out)
    }

    /// Takes away what is left of a room that was removed from the store, part by part: who writes
    /// waits for one part and not for all of it. False when somebody else is at it already.
    pub async fn remove_room_remains(&self, room_id: &RoomId) -> Result<bool> {
        if !self.removals.lock().insert(room_id.to_owned()) {
            return Ok(false);
        }
        let _removal = Removal(&self.removals, room_id.to_owned());
        let mut at = Some(RoomRemains::default());
        while let Some(part) = at {
            let started = Instant::now();
            let removed = self.store.remove_room_part(room_id, part, PURGE_PART).await;
            // Its events could still be read until now.
            self.federation().forget_room(room_id);
            self.bumps.forget();
            at = removed?;
            // Others get as much of the database as this does.
            tokio::time::sleep(started.elapsed().min(Duration::from_secs(1))).await;
        }
        Ok(true)
    }

    /// Delete old non-state history of a room, part by part: who sends a message to the room, or on
    /// SQLite writes anything, waits for one part and not for all of it. What an error or a stop
    /// leaves goes with the next purge. `task` is told how far it is.
    pub async fn purge_history(
        &self,
        room_id: &RoomId,
        mut old: OldHistory<'_>,
        task: Option<&AdminTask>,
    ) -> Result<u64> {
        // What comes during the purge is not old.
        old.before = old
            .before
            .min(self.store.max_stream_ordering().await?.saturating_add(1));
        let mut deleted = 0;
        while let Some(end) = self
            .store
            .old_history_end(room_id, &old, PURGE_PART)
            .await?
        {
            let part = OldHistory {
                before: end + 1,
                ..old
            };
            let started = Instant::now();
            {
                let _guard = self.lock_room(room_id).await;
                let purged = self.store.purge_history(room_id, &part).await;
                self.federation().forget_room(room_id);
                deleted += purged?;
            }
            old.after = end;
            let took = started.elapsed();
            if let Some(task) = task {
                let outcome = json!({"deleted_events": deleted}).to_string();
                task.note(self.store.as_ref(), &outcome).await;
            }
            // Others get as much of the database as this does.
            tokio::time::sleep(took.min(Duration::from_secs(1))).await;
        }
        Ok(deleted)
    }

    /// One pass of message retention: rooms with an `m.room.retention` policy lose events
    /// older than its `max_lifetime`.
    pub async fn apply_retention_policies(&self, policy: &RetentionPolicy) -> Result<u64> {
        let default_max_lifetime_ms = policy.default_max_lifetime_ms;
        let mut total = 0;
        let mut rooms =
            BTreeSet::from_iter(self.store.rooms_with_state_type("m.room.retention").await?);
        if default_max_lifetime_ms.is_some() {
            // A server-wide default applies to every room we know.
            let (all, _) = self.store.list_rooms(None, i64::MAX, 0).await?;
            rooms.extend(all.into_iter().map(|r| r.room_id));
        }
        let now = asaroton_store::now_ts();
        for room_id in rooms {
            let room_policy = match self
                .state_content(&room_id, &StateEventType::from("m.room.retention"), "")
                .await
            {
                Ok(content) => content,
                // The other rooms have their turn all the same.
                Err(e) => {
                    tracing::warn!(%room_id, error = %e, "could not read the retention policy");
                    continue;
                }
            };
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
                .purge_history(&room_id, OldHistory::older_than(now - max_lifetime), None)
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
    keep_going(
        "retention",
        (services, policy),
        move |(services, policy)| async move {
            loop {
                tokio::time::sleep(interval).await;
                match services.apply_retention_policies(&policy).await {
                    Ok(0) => {}
                    Ok(n) => tracing::info!(events = n, "retention purged old events"),
                    Err(e) => tracing::warn!(error = %e, "retention pass failed"),
                }
            }
        },
    );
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
