//! Spaces: room summaries and the `/hierarchy` walk, locally and over federation.

use std::{
    collections::{BTreeSet, HashMap},
    time::Duration,
};

use futures::{StreamExt as _, stream::FuturesUnordered};
use ruma::{
    OwnedRoomId, OwnedServerName, RoomId, RoomVersionId, ServerName, UserId,
    events::{StateEventType, room::member::MembershipState},
    room::{JoinRuleSummary, RoomSummary},
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use tokio::time::Instant;

use crate::{
    Error, Result, Services,
    space_walks::{Pending, Walk},
};

/// Default and maximum page size for `/hierarchy`.
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;
/// How long other servers may take together to say something of one room.
const ROOM_TIME: Duration = Duration::from_secs(10);
/// How many other servers are asked about one room at most, whoever names them.
const MOST_ASKED: usize = 10;

/// How long a page of `/hierarchy` may take before it is given as far as it is. At least one more
/// room is known by then.
const PAGE_TIME: Duration = Duration::from_secs(15);
/// How many rooms other servers are asked for at the same time for one page, and how far ahead.
const ASK_AT_ONCE: usize = 8;
const LOOK_AHEAD: usize = 32;

/// What another server says of a room and the rooms in it.
#[derive(Debug)]
pub struct RemoteHierarchy {
    /// The summary of the room, in the form that clients get.
    pub room: Value,
    /// Its `m.space.child` events.
    pub children_state: Vec<Value>,
    /// The summaries of those of its children that the server knows, by their IDs.
    pub children: Vec<(OwnedRoomId, Value)>,
}

/// What came of a question for a room.
#[derive(Debug, Default)]
pub struct RemoteAnswer {
    /// `None`: nobody had something to say.
    pub told: Option<RemoteHierarchy>,
    /// Servers that have not answered while time went by.
    pub silent: Vec<OwnedServerName>,
}

impl RemoteHierarchy {
    /// Reads the answer to a question for `room_id`. A child whose summary is not a valid one is
    /// left out, and does not take the others with it.
    pub fn read(answer: &[u8], room_id: &RoomId) -> serde_json::Result<Self> {
        #[derive(Deserialize)]
        struct Answer<'a> {
            #[serde(borrow)]
            room: &'a RawValue,
            #[serde(borrow, default)]
            children: Vec<&'a RawValue>,
        }
        #[derive(Deserialize)]
        struct Children {
            #[serde(default)]
            children_state: Vec<Value>,
        }
        let answer: Answer<'_> = serde_json::from_slice(answer)?;
        let room: RoomSummary = serde_json::from_str(answer.room.get())?;
        if room.room_id != room_id {
            return Err(serde::de::Error::custom("the answer is for another room"));
        }
        let Children { children_state } = serde_json::from_str(answer.room.get())?;
        let children = (answer.children.into_iter())
            .filter_map(|child| serde_json::from_str::<RoomSummary>(child.get()).ok())
            .map(|child| (child.room_id.clone(), summary_json(&child)))
            .collect();
        Ok(Self {
            room: summary_json(&room),
            children_state,
            children,
        })
    }
}

/// A summary from another server as clients get it. Not what serde makes of it: that leaves out
/// a join rule that is the default (`public`), and has no form for one that is not in the
/// specification.
fn summary_json(room: &RoomSummary) -> Value {
    let mut v = json!({
        "room_id": room.room_id,
        "num_joined_members": room.num_joined_members,
        "join_rule": room.join_rule.as_str(),
        "world_readable": room.world_readable,
        "guest_can_join": room.guest_can_join,
    });
    let opt = [
        ("name", room.name.as_deref()),
        ("topic", room.topic.as_deref()),
        (
            "canonical_alias",
            room.canonical_alias
                .as_deref()
                .map(ruma::RoomAliasId::as_str),
        ),
        (
            "avatar_url",
            room.avatar_url.as_deref().map(ruma::MxcUri::as_str),
        ),
        (
            "room_type",
            room.room_type.as_ref().map(ruma::room::RoomType::as_str),
        ),
        (
            "encryption",
            room.encryption
                .as_ref()
                .map(ruma::EventEncryptionAlgorithm::as_str),
        ),
        (
            "room_version",
            room.room_version.as_ref().map(RoomVersionId::as_str),
        ),
    ];
    for (key, value) in opt {
        if let Some(value) = value {
            v[key] = json!(value);
        }
    }
    if let JoinRuleSummary::Restricted(rule) | JoinRuleSummary::KnockRestricted(rule) =
        &room.join_rule
        && !rule.allowed_room_ids.is_empty()
    {
        v["allowed_room_ids"] = json!(rule.allowed_room_ids);
    }
    v
}

/// The contents of the state events that say what a room is and who may see it ([`SHOWN`]).
type Shown = HashMap<StateEventType, Value>;

/// The state events that a room's summary is made of, all with an empty state key.
const SHOWN: [StateEventType; 9] = [
    StateEventType::RoomCreate,
    StateEventType::RoomName,
    StateEventType::RoomTopic,
    StateEventType::RoomCanonicalAlias,
    StateEventType::RoomAvatar,
    StateEventType::RoomEncryption,
    StateEventType::RoomJoinRules,
    StateEventType::RoomHistoryVisibility,
    StateEventType::RoomGuestAccess,
];

/// What decides who may see a room: its join rule, the rooms that this lets people in from, and
/// whether everyone may read it.
fn openness(shown: &Shown) -> (String, Vec<OwnedRoomId>, bool) {
    let (rule, allowed) = join_rule_summary(shown.get(&StateEventType::RoomJoinRules));
    let history = shown.get(&StateEventType::RoomHistoryVisibility);
    let world_readable = history.is_some_and(|c| c["history_visibility"] == "world_readable");
    (rule, allowed, world_readable)
}

/// The join rule in this `m.room.join_rules` content, and the rooms that it lets people in from.
fn join_rule_summary(content: Option<&Value>) -> (String, Vec<OwnedRoomId>) {
    let rule = content
        .and_then(|v| v.get("join_rule")?.as_str())
        .unwrap_or("invite")
        .to_owned();
    let allowed = content
        .and_then(|v| v.get("allow")?.as_array())
        .map(|rules| {
            rules
                .iter()
                .filter(|r| r.get("type").and_then(Value::as_str) == Some("m.room_membership"))
                .filter_map(|r| r.get("room_id").and_then(Value::as_str))
                .filter_map(|r| OwnedRoomId::try_from(r).ok())
                .collect()
        })
        .unwrap_or_default();
    (rule, allowed)
}

/// The spec's room summary (name, topic, counts, join rule, ...), from the contents of the
/// room's state events.
fn summary_of(
    room_id: &RoomId,
    joined: i64,
    content: impl Fn(StateEventType) -> Option<Value>,
) -> Value {
    let text = |ty, field: &str| Some(content(ty)?.get(field)?.as_str()?.to_owned());
    let (join_rule, allowed) = join_rule_summary(content(StateEventType::RoomJoinRules).as_ref());
    let mut v = json!({
        "room_id": room_id,
        "num_joined_members": joined,
        "join_rule": join_rule,
        "world_readable": text(StateEventType::RoomHistoryVisibility, "history_visibility").as_deref() == Some("world_readable"),
        "guest_can_join": text(StateEventType::RoomGuestAccess, "guest_access").as_deref() == Some("can_join"),
    });
    let opt = [
        ("name", StateEventType::RoomName, "name"),
        ("topic", StateEventType::RoomTopic, "topic"),
        (
            "canonical_alias",
            StateEventType::RoomCanonicalAlias,
            "alias",
        ),
        ("avatar_url", StateEventType::RoomAvatar, "url"),
        ("room_type", StateEventType::RoomCreate, "type"),
        ("encryption", StateEventType::RoomEncryption, "algorithm"),
        ("room_version", StateEventType::RoomCreate, "room_version"),
    ];
    for (key, ty, field) in opt {
        if let Some(s) = text(ty, field) {
            v[key] = json!(s);
        }
    }
    if !allowed.is_empty() {
        v["allowed_room_ids"] = json!(allowed);
    }
    v
}

/// What an invitation, or the answer to a knock, tells of the room. It does not say how many
/// are in it. There is somebody, or nobody could have invited or answered.
fn summary_of_stripped(room_id: &RoomId, stripped: &[Value]) -> Value {
    let text = |event: &Value, key: &str| event.get(key)?.as_str().map(str::to_owned);
    let joined = stripped.iter().filter(|event| {
        text(event, "type").as_deref() == Some("m.room.member")
            && event["content"]["membership"].as_str() == Some("join")
    });
    let joined = i64::try_from(joined.count()).unwrap_or(i64::MAX).max(1);
    summary_of(room_id, joined, |ty| {
        let event = stripped.iter().find(|event| {
            text(event, "type").as_deref() == Some(&*ty.to_string())
                && text(event, "state_key").as_deref() == Some("")
        })?;
        event.get("content").cloned()
    })
}

impl Services {
    /// The servers that can tell `user` about a room that this server is not in, the likeliest
    /// first: those in `via`, the inviter's, the one in the room's ID, those that the
    /// invitation names, and those that were in it when the last of our users left. The first
    /// [`MOST_ASKED`] of them.
    async fn servers_to_ask(
        &self,
        user: Option<&UserId>,
        room_id: &RoomId,
        via: &[OwnedServerName],
    ) -> Result<Vec<OwnedServerName>> {
        let mut servers = via.to_vec();
        if let Some(user) = user
            && let Some(membership) = self.store.get_membership(room_id, user).await?
            && matches!(
                membership.membership,
                MembershipState::Invite | MembershipState::Knock
            )
        {
            servers.push(membership.sender.server_name().to_owned());
            servers.extend(room_id.server_name().map(ToOwned::to_owned));
            let stripped = self.store.get_invite_state(room_id, user).await?;
            let senders = stripped.iter().flatten().filter_map(|event| {
                let sender = event.get("sender")?.as_str()?;
                Some(<&UserId>::try_from(sender).ok()?.server_name().to_owned())
            });
            servers.extend(senders);
        }
        servers.extend(room_id.server_name().map(ToOwned::to_owned));
        servers.extend(self.store.servers_in_room(room_id).await?);
        Ok(first_to_ask(servers, &self.config.server_name))
    }

    /// What `user` may see of a room that this server is not in, and its children: what other
    /// servers say, or else what came with the user's invitation or knock, or else what is here
    /// from when one of our users was in it.
    async fn room_elsewhere(
        &self,
        user: Option<&UserId>,
        room_id: &RoomId,
        told: Option<(Value, Vec<Value>)>,
    ) -> Result<Option<(Value, Vec<Value>)>> {
        let answered = told.is_some();
        if let Some(told) = told
            && self.summary_accessible_to(user, &told.0).await?
        {
            return Ok(Some(told));
        }
        if let Some(user) = user
            && let Some(membership) = self.store.get_membership(room_id, user).await?
            && matches!(
                membership.membership,
                MembershipState::Invite | MembershipState::Knock
            )
            && let Some(stripped) = self.store.get_invite_state(room_id, user).await?
        {
            return Ok(Some((summary_of_stripped(room_id, &stripped), Vec::new())));
        }
        let create = StateEventType::RoomCreate;
        let was_in = (self.store.current_state_event(room_id, &create, "").await?).is_some();
        if answered || !was_in {
            return Ok(None);
        }
        self.room_here(user, room_id).await
    }

    /// The summary of a room by its state here, with its children, if `user` may see it.
    async fn room_here(
        &self,
        user: Option<&UserId>,
        room_id: &RoomId,
    ) -> Result<Option<(Value, Vec<Value>)>> {
        let accessible = match user {
            Some(user) => self.room_accessible_to_user(room_id, user).await?,
            None => true,
        };
        if !accessible {
            return Ok(None);
        }
        let summary = self.room_summary_json(room_id).await?;
        if user.is_none() && !self.summary_accessible_to(None, &summary).await? {
            return Ok(None);
        }
        // Only spaces have children worth listing or following.
        let children = if summary.get("room_type").and_then(Value::as_str) == Some("m.space") {
            self.space_children(room_id).await?
        } else {
            Vec::new()
        };
        Ok(Some((summary, children)))
    }

    /// `/room_summary`: a room's summary for `user`, or for somebody who is not logged in.
    /// `None` if there is nothing that they may see.
    pub async fn room_summary_for(
        &self,
        user: Option<&UserId>,
        room_id: &RoomId,
        via: &[OwnedServerName],
    ) -> Result<Option<Value>> {
        let found = if self.we_are_in(room_id).await? {
            self.room_here(user, room_id).await?
        } else {
            let servers = self.servers_to_ask(user, room_id, via).await?;
            let answer = self
                .federation()
                .remote_hierarchy(&servers, room_id, false, ROOM_TIME)
                .await;
            let told = answer.told;
            let told = told.map(|told| (told.room, told.children_state));
            self.room_elsewhere(user, room_id, told).await?
        };
        Ok(found.map(|(summary, _)| summary))
    }

    /// The spec's room summary for a local room.
    pub async fn room_summary_json(&self, room_id: &RoomId) -> Result<Value> {
        let shown = self.shown_state(room_id).await?;
        if !shown.contains_key(&StateEventType::RoomCreate) {
            return Err(Error::not_found("This room is not known to this server."));
        }
        let joined = self.store.joined_member_count(room_id).await?;
        Ok(summary_of(room_id, joined, |ty| shown.get(&ty).cloned()))
    }

    /// Only what a summary is made of: the whole state has an event for every member.
    async fn shown_state(&self, room_id: &RoomId) -> Result<Shown> {
        let keys = SHOWN.map(|ty| (ty, String::new()));
        let events = self.store.current_state_pdus_for(room_id, &keys).await?;
        Ok(events
            .iter()
            .filter_map(|e| {
                let content = serde_json::from_str(e.pdu.content().get()).ok()?;
                Some((e.pdu.state_tuple()?.0, content))
            })
            .collect())
    }

    /// `m.space.child` events of a room with a non-empty `via`, as stripped events, in the
    /// spec's order (`order` key, then age).
    pub async fn space_children(&self, room_id: &RoomId) -> Result<Vec<Value>> {
        let mut children: Vec<(String, u64, Value)> = Vec::new();
        let child = StateEventType::SpaceChild;
        for ev in self
            .store
            .current_state_pdus_of_type(room_id, &child)
            .await?
        {
            let content: Value = serde_json::from_str(ev.pdu.content().get()).unwrap_or_default();
            let via_ok = content
                .get("via")
                .and_then(Value::as_array)
                .is_some_and(|v| !v.is_empty());
            if !via_ok {
                continue;
            }
            let order = content
                .get("order")
                .and_then(Value::as_str)
                .filter(|o| o.len() <= 50 && o.chars().all(|c| ('\x20'..='\x7e').contains(&c)))
                .map_or_else(|| "\u{7f}".to_owned(), str::to_owned);
            let ts = u64::from(ev.pdu.origin_server_ts().0);
            children.push((
                order,
                ts,
                json!({
                    "type": "m.space.child",
                    "state_key": ev.pdu.state_key().unwrap_or(""),
                    "content": content,
                    "sender": ev.pdu.sender(),
                    "origin_server_ts": ts,
                }),
            ));
        }
        children.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        Ok(children.into_iter().map(|c| c.2).collect())
    }

    /// Whether a local user may see a room in a hierarchy: a member, or the room is public,
    /// knockable, world readable, or restricted to a room the user is in.
    pub async fn room_accessible_to_user(&self, room_id: &RoomId, user: &UserId) -> Result<bool> {
        if let Some(m) = self.store.get_membership(room_id, user).await?
            && matches!(
                m.membership,
                MembershipState::Join | MembershipState::Invite
            )
        {
            return Ok(true);
        }
        let shown = self.shown_state(room_id).await?;
        let (rule, allowed, world_readable) = openness(&shown);
        if world_readable || matches!(rule.as_str(), "public" | "knock" | "knock_restricted") {
            return Ok(true);
        }
        if rule == "restricted" {
            for r in allowed {
                if self.is_joined(&r, user).await? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Whether `user`, or somebody who is not logged in, may see a room by its summary, which
    /// may be another server's.
    async fn summary_accessible_to(&self, user: Option<&UserId>, summary: &Value) -> Result<bool> {
        if summary.get("world_readable").and_then(Value::as_bool) == Some(true) {
            return Ok(true);
        }
        let join_rule = summary.get("join_rule").and_then(Value::as_str);
        let Some(user) = user else {
            return Ok(join_rule == Some("public"));
        };
        match join_rule {
            Some("public" | "knock" | "knock_restricted") => return Ok(true),
            Some("restricted") => {
                for r in summary
                    .get("allowed_room_ids")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter_map(|r| OwnedRoomId::try_from(r).ok())
                {
                    if self.is_joined(&r, user).await? {
                        return Ok(true);
                    }
                }
            }
            _ => {}
        }
        // Already a member (or invited) as far as we know.
        if let Some(id) = summary
            .get("room_id")
            .and_then(Value::as_str)
            .and_then(|r| OwnedRoomId::try_from(r).ok())
            && let Some(m) = self.store.get_membership(&id, user).await?
        {
            return Ok(matches!(
                m.membership,
                MembershipState::Join | MembershipState::Invite
            ));
        }
        Ok(false)
    }

    /// Whether a remote server may see a room: public, knockable, world readable, or a member
    /// of that server is in it.
    pub async fn room_accessible_to_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<bool> {
        let shown = self.shown_state(room_id).await?;
        let (rule, allowed, world_readable) = openness(&shown);
        if world_readable || matches!(rule.as_str(), "public" | "knock" | "knock_restricted") {
            return Ok(true);
        }
        // Restricted rooms: a server with a member in one of the allowed rooms may see it.
        if rule == "restricted" {
            for r in &allowed {
                // Who is in a room that we have left ourselves is not known here.
                if self.store.server_in_room(r, server).await? && self.we_are_in(r).await? {
                    return Ok(true);
                }
            }
        }
        if self.store.server_in_room(room_id, server).await? {
            return Ok(true);
        }
        let invited = self.store.members(room_id, Some("invite")).await?;
        Ok(invited.iter().any(|m| m.user_id.server_name() == server))
    }

    /// `GET /rooms/{roomId}/hierarchy`: a page of the space tree, depth first. Other servers are
    /// asked for the rooms that this server is not in, for several at once; the page ends early
    /// when they take too long. The second part of the answer is the token for the next page.
    pub async fn hierarchy(
        &self,
        user: &UserId,
        root: &OwnedRoomId,
        suggested_only: bool,
        max_depth: Option<usize>,
        limit: Option<usize>,
        from: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let until = Instant::now() + PAGE_TIME;
        let limit = limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
        let mut walk = match from {
            Some(token) => (self.space_walks.at(user, root, token))
                .ok_or_else(|| Error::invalid_param("Invalid pagination token."))?,
            None => Walk::new(root.clone(), suggested_only, max_depth),
        };
        let mut rooms: Vec<Value> = Vec::new();
        let mut ours: HashMap<OwnedRoomId, bool> = HashMap::new();
        let mut asked: BTreeSet<OwnedRoomId> = BTreeSet::new();
        let mut asking = FuturesUnordered::new();
        while let Some(item) = walk.next_room() {
            if rooms.len() >= limit {
                break;
            }
            let found = if self.is_ours(&mut ours, &item.room).await? {
                self.room_here(Some(user), &item.room).await?
            } else if walk.has_to_ask(&item.room) {
                let ahead = LOOK_AHEAD.min(limit - rooms.len());
                let mut questions = Vec::new();
                for next in walk.upcoming().take(ahead) {
                    if asking.len() + questions.len() >= ASK_AT_ONCE {
                        break;
                    }
                    if walk.has_to_ask(&next.room)
                        && !asked.contains(&next.room)
                        && !self.is_ours(&mut ours, &next.room).await?
                    {
                        asked.insert(next.room.clone());
                        questions.push(next.clone());
                    }
                }
                for Pending { room, via, .. } in questions {
                    let mut servers = self.servers_to_ask(Some(user), &room, &via).await?;
                    servers.retain(|server| !walk.silent.contains(server));
                    if servers.is_empty() {
                        walk.hear(room, None);
                        continue;
                    }
                    let (hooks, suggested_only) = (self.federation(), walk.suggested_only);
                    asking.push(async move {
                        let answer = hooks
                            .remote_hierarchy(&servers, &room, suggested_only, ROOM_TIME)
                            .await;
                        (room, answer)
                    });
                }
                if !walk.has_to_ask(&item.room) {
                    continue;
                }
                match tokio::time::timeout_at(until, asking.next()).await {
                    Ok(Some((room, answer))) => {
                        walk.silent.extend(answer.silent);
                        walk.hear(room, answer.told);
                    }
                    Ok(None) => walk.hear(item.room, None),
                    Err(_) => break,
                }
                continue;
            } else {
                let told = walk.take_heard(&item.room);
                self.room_elsewhere(Some(user), &item.room, told).await?
            };
            walk.passed();
            let Some((mut entry, mut children)) = found else {
                if item.depth == 0 {
                    return Err(Error::forbidden("You are not allowed to view this room."));
                }
                continue;
            };
            // With `suggested_only`, only suggested links are reported and followed.
            if walk.suggested_only {
                children.retain(|c| c["content"]["suggested"].as_bool() == Some(true));
            }
            if walk.max_depth.is_none_or(|d| item.depth < d) {
                let pending = children.iter().filter_map(|child| {
                    let via = child["content"]["via"].as_array().into_iter().flatten();
                    let via = via.filter_map(Value::as_str);
                    Some(Pending {
                        room: OwnedRoomId::try_from(child["state_key"].as_str()?).ok()?,
                        depth: item.depth + 1,
                        via: via
                            .filter_map(|s| OwnedServerName::try_from(s).ok())
                            .collect(),
                    })
                });
                walk.visit_first(pending.collect());
            }
            entry["children_state"] = Value::Array(children);
            rooms.push(entry);
        }
        let more = walk.next_room().is_some();
        let next = more.then(|| self.space_walks.keep(user, walk, from));
        Ok((rooms, next))
    }

    /// [`Self::we_are_in`], remembered for the length of a request.
    async fn is_ours(
        &self,
        known: &mut HashMap<OwnedRoomId, bool>,
        room_id: &OwnedRoomId,
    ) -> Result<bool> {
        if let Some(ours) = known.get(room_id) {
            return Ok(*ours);
        }
        let ours = self.we_are_in(room_id).await?;
        known.insert(room_id.clone(), ours);
        Ok(ours)
    }

    /// The federation `/hierarchy/{roomId}` response: this room, the local children the
    /// origin may see, and the ones it may not.
    pub async fn federation_hierarchy(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        suggested_only: bool,
    ) -> Result<Value> {
        if !self.we_are_in(room_id).await? {
            return Err(Error::not_found("This room is not known to this server."));
        }
        if !self.room_accessible_to_server(room_id, origin).await? {
            return Err(Error::not_found("Room is not accessible."));
        }
        let mut room = self.room_summary_json(room_id).await?;
        let children_state = self.space_children(room_id).await?;
        let mut children = Vec::new();
        let mut inaccessible = Vec::new();
        for child in &children_state {
            let content = child.get("content").cloned().unwrap_or_default();
            if suggested_only && content.get("suggested").and_then(Value::as_bool) != Some(true) {
                continue;
            }
            let Some(child_id) = child
                .get("state_key")
                .and_then(Value::as_str)
                .and_then(|k| OwnedRoomId::try_from(k).ok())
            else {
                continue;
            };
            if !self.we_are_in(&child_id).await? {
                continue;
            }
            if self.room_accessible_to_server(&child_id, origin).await? {
                let mut s = self.room_summary_json(&child_id).await?;
                s["children_state"] = Value::Array(self.space_children(&child_id).await?);
                children.push(s);
            } else {
                inaccessible.push(child_id);
            }
        }
        room["children_state"] = Value::Array(children_state);
        Ok(json!({
            "room": room,
            "children": children,
            "inaccessible_children": inaccessible,
        }))
    }
}

/// Matrix server ACL glob: `*` matches any run of characters, `?` one, case-insensitively.
///
/// Iterative, going back only to the last `*`: at most (pattern length x name length) steps.
/// The recursive matcher it replaces tried every way of splitting the name between the stars,
/// so one ACL event with a pattern of many stars could stall the server (tracker #143).
fn acl_glob(pattern: &str, server: &str) -> bool {
    let pat: Vec<char> = pattern.chars().collect();
    let name: Vec<char> = server.chars().collect();
    let (mut at_pat, mut at_name) = (0, 0);
    // Where the last `*` was, and where in the name its match ends so far.
    let mut star: Option<(usize, usize)> = None;
    while at_name < name.len() {
        match pat.get(at_pat) {
            Some('*') => {
                star = Some((at_pat, at_name));
                at_pat += 1;
            }
            Some(ch) if *ch == '?' || ch.eq_ignore_ascii_case(&name[at_name]) => {
                at_pat += 1;
                at_name += 1;
            }
            _ => match star {
                // Let the last `*` take one more character and try again from after it.
                Some((star_pat, star_end)) => {
                    star = Some((star_pat, star_end + 1));
                    at_pat = star_pat + 1;
                    at_name = star_end + 1;
                }
                None => return false,
            },
        }
    }
    pat[at_pat..].iter().all(|ch| *ch == '*')
}

impl Services {
    /// Whether the room's `m.room.server_acl` lets `server` participate.
    pub async fn server_acl_allows(&self, room_id: &RoomId, server: &ServerName) -> Result<bool> {
        let Some(acl) = self
            .state_content(room_id, &StateEventType::RoomServerAcl, "")
            .await?
        else {
            return Ok(true);
        };
        Ok(acl_permits(&acl, server))
    }
}

/// Evaluate an ACL content object for a server name.
pub fn acl_permits(acl: &Value, server: &ServerName) -> bool {
    let host = server.host();
    // `127.1` and `2130706433` are addresses too: a domain name does not end in a number.
    let last = host.trim_end_matches('.').rsplit('.').next().unwrap_or("");
    let last = last.to_ascii_lowercase();
    let ends_in_number = last.starts_with(|c: char| c.is_ascii_digit())
        && (last.chars().all(|c| c.is_ascii_digit()) || last.starts_with("0x"));
    let is_ip_literal = ends_in_number
        || host.parse::<std::net::IpAddr>().is_ok()
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok();
    if is_ip_literal
        && !acl
            .get("allow_ip_literals")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    {
        return false;
    }
    let names = |key: &str| {
        let patterns = acl.get(key).and_then(Value::as_array);
        let mut patterns = patterns.into_iter().flatten().filter_map(Value::as_str);
        patterns.any(|p| acl_glob(p, host))
    };
    !names("deny") && names("allow")
}

/// The first of these servers, each once and `ours` not among them.
fn first_to_ask(mut servers: Vec<OwnedServerName>, ours: &ServerName) -> Vec<OwnedServerName> {
    let mut seen = BTreeSet::from([ours.to_owned()]);
    servers.retain(|server| seen.insert(server.clone()));
    servers.truncate(MOST_ASKED);
    servers
}

#[cfg(test)]
mod asking_tests {
    use ruma::{OwnedServerName, server_name};

    use super::{MOST_ASKED, first_to_ask};

    #[test]
    fn the_first_servers_are_asked_each_once() {
        let named = |n: usize| OwnedServerName::try_from(format!("s{n}.example")).unwrap();
        let ours = server_name!("ours.example");
        let few = vec![named(2), ours.to_owned(), named(1), named(2)];
        assert_eq!(first_to_ask(few, ours), [named(2), named(1)]);
        // The same ones, and ours, take no place away.
        let mut many = vec![ours.to_owned(), named(0), named(0)];
        many.extend((0..100).map(named));
        let asked = first_to_ask(many, ours);
        assert_eq!(asked, (0..MOST_ASKED).map(named).collect::<Vec<_>>());
    }
}

#[cfg(test)]
mod acl_tests {
    /// The matcher before tracker #143, as the reference for small cases.
    fn reference_glob(pattern: &str, server: &str) -> bool {
        fn rec(p: &[char], v: &[char]) -> bool {
            match (p.first(), v.first()) {
                (None, None) => true,
                (Some('*'), _) => rec(&p[1..], v) || (!v.is_empty() && rec(p, &v[1..])),
                (Some('?'), Some(_)) => rec(&p[1..], &v[1..]),
                (Some(a), Some(b)) if a.eq_ignore_ascii_case(b) => rec(&p[1..], &v[1..]),
                _ => false,
            }
        }
        let p: Vec<char> = pattern.chars().collect();
        let v: Vec<char> = server.chars().collect();
        rec(&p, &v)
    }

    #[test]
    fn glob_agrees_with_the_reference() {
        let patterns = [
            "",
            "*",
            "**",
            "?",
            "a",
            "A",
            "*a",
            "a*",
            "*a*",
            "a?c",
            "?b?",
            "*.example",
            "*.Example.org",
            "a*b*c",
            "*b*",
            "a**c",
            "*?",
            "?*",
            "*a?",
            "ab*cd*",
            "*x",
            "x*y*z",
            "*.*",
            "?.?",
        ];
        let names = [
            "",
            "a",
            "A",
            "b",
            "ab",
            "abc",
            "aXc",
            "acb",
            "abbc",
            "abcabc",
            "evil.example",
            "x.example.org",
            "X.EXAMPLE.ORG",
            "abxcdyz",
            "xyz",
            "xaybz",
            "a.b",
            "aa",
            "ba",
        ];
        for p in patterns {
            for n in names {
                assert_eq!(
                    super::acl_glob(p, n),
                    reference_glob(p, n),
                    "pattern {p:?}, name {n:?}"
                );
            }
        }
    }

    #[test]
    fn many_stars_take_no_time() {
        let started = std::time::Instant::now();
        let pattern = format!("{}#", "*".repeat(5000));
        assert!(!super::acl_glob(
            &pattern,
            "matrix.example.org.with.a.long.name"
        ));
        let pattern = format!("{}a", "*a".repeat(2000));
        assert!(!super::acl_glob(&pattern, &"a".repeat(200)));
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
    }

    use super::*;

    #[test]
    fn globs_and_lists() {
        let acl = json!({ "allow": ["*"], "deny": ["evil.example", "*.bad.example"], "allow_ip_literals": false });
        let ok = |s: &str| acl_permits(&acl, <&ServerName>::try_from(s).unwrap());
        assert!(ok("matrix.org"));
        assert!(!ok("evil.example"));
        // Server names compare case-insensitively (spec v1.19).
        assert!(!ok("Evil.Example"));
        assert!(!ok("SUB.bad.EXAMPLE"));
        assert!(!ok("sub.bad.example"));
        assert!(!ok("1.2.3.4"));
        assert!(!ok("1.2.3.4:8448"));
        // Other spellings of an address.
        for address in [
            "127.1",
            "2130706433:8448",
            "1.2.3.4.",
            "0x7f.0x1",
            "0X7F000001",
            "[::1]",
        ] {
            assert!(!ok(address), "{address}");
        }
        for name in ["1.example.org", "3com.example", "example.0xyz.org"] {
            assert!(ok(name), "{name}");
        }
        let strict = json!({ "allow": ["good.example"] });
        assert!(acl_permits(
            &strict,
            <&ServerName>::try_from("good.example").unwrap()
        ));
        assert!(!acl_permits(
            &strict,
            <&ServerName>::try_from("other.example").unwrap()
        ));
    }
}

#[cfg(test)]
mod summary_tests {
    use ruma::{RoomId, owned_room_id, room_id};
    use serde_json::{Value, json};

    use super::RemoteHierarchy;

    fn space() -> &'static RoomId {
        room_id!("!space:far.example")
    }

    fn summary(room: &RoomId, extra: Value) -> Value {
        let mut summary = json!({
            "room_id": room,
            "num_joined_members": 3,
            "world_readable": false,
            "guest_can_join": false,
        });
        if let (Some(summary), Value::Object(extra)) = (summary.as_object_mut(), extra) {
            summary.extend(extra);
        }
        summary
    }

    fn read(answer: &Value) -> serde_json::Result<RemoteHierarchy> {
        RemoteHierarchy::read(answer.to_string().as_bytes(), space())
    }

    #[test]
    fn a_summary_says_the_join_rule_whatever_it_is() {
        let of = |extra| summary(room_id!("!child:far.example"), extra);
        let answer = read(&json!({
            "room": summary(space(), json!({ "children_state": [{ "state_key": "!child:far.example" }] })),
            "children": [
                of(json!({})),
                of(json!({ "join_rule": "knock" })),
                of(json!({ "join_rule": "org.example.x", "name": "Odd" })),
                of(json!({ "join_rule": "restricted", "allowed_room_ids": [space()] })),
            ],
        }))
        .unwrap();
        let rule = |v: &Value| v["join_rule"].as_str().map(str::to_owned);
        assert_eq!(rule(&answer.room).as_deref(), Some("public"));
        assert_eq!(answer.children_state.len(), 1);
        assert!(answer.room.get("children_state").is_none());
        let rules: Vec<_> = answer.children.iter().filter_map(|c| rule(&c.1)).collect();
        assert_eq!(rules, ["public", "knock", "org.example.x", "restricted"]);
        assert_eq!(answer.children[2].1["name"], "Odd");
        assert_eq!(answer.children[3].1["allowed_room_ids"], json!([space()]));
    }

    #[test]
    fn a_child_that_makes_no_sense_is_left_out() {
        let good = owned_room_id!("!good:far.example");
        let answer = read(&json!({
            "room": summary(space(), json!({})),
            "children": [
                { "room_id": "no room" },
                summary(&good, json!({ "avatar_url": 7 })),
                summary(&good, json!({ "join_rule": ["public"] })),
                summary(&good, json!({})),
            ],
        }))
        .unwrap();
        let ids: Vec<_> = answer.children.iter().map(|c| &c.0).collect();
        assert_eq!(ids, [&good]);
    }

    #[test]
    fn an_answer_for_another_room_is_none() {
        let other = summary(room_id!("!other:far.example"), json!({}));
        assert!(read(&json!({ "room": other, "children": [] })).is_err());
    }
}
