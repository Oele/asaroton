//! Rooms as other servers get them: the events of a state and the auth chain, and what a join to a
//! room gets of them.

use std::collections::BTreeSet;

use asaroton_core::Pdu;
use asaroton_store::StoredEvent;
use ruma::{
    OwnedEventId, RoomId, UserId, events::TimelineEventType, room_version_rules::RoomVersionRules,
};
use serde_json::{Value, value::RawValue};

use crate::{Federation, Result, join::PduFederationJson};

/// So many events of a state are read at once. In memory an event takes several times what its text
/// does. Fewer in a build with debug assertions, so that small rooms are read in parts too.
pub(crate) const BATCH: usize = if cfg!(debug_assertions) { 3 } else { 1_000 };

/// How many members a room without a name is known by.
const HEROES: usize = 5;

/// An event as other servers get it.
#[must_use]
pub fn event_for_servers(pdu: &Pdu, rules: &RoomVersionRules) -> Option<Box<RawValue>> {
    let event = pdu.to_federation_json_with_id(rules);
    serde_json::value::to_raw_value(&asaroton_core::canonical::to_json_value(event)).ok()
}

impl Federation {
    /// The events with these IDs that are here, as other servers get them.
    pub async fn events_for_servers(
        &self,
        ids: &[OwnedEventId],
        rules: &RoomVersionRules,
    ) -> Result<Vec<Box<RawValue>>> {
        let mut events = Vec::with_capacity(ids.len());
        for ids in ids.chunks(BATCH) {
            let found = self.services.store.get_events(ids).await?;
            events.extend((found.iter()).filter_map(|e| event_for_servers(&e.pdu, rules)));
        }
        Ok(events)
    }

    /// The same for an auth chain. Says so when it is not complete: events that the chain names and
    /// this server does not hold are simply absent from the answer, and the other side then cannot
    /// check what cites them.
    pub async fn chain_for_servers(
        &self,
        room_id: &RoomId,
        request: &str,
        ids: &[OwnedEventId],
        rules: &RoomVersionRules,
    ) -> Result<Vec<Box<RawValue>>> {
        let mut events = Vec::with_capacity(ids.len());
        let (mut missing, mut example) = (0, None);
        for ids in ids.chunks(BATCH) {
            let found = self.services.store.get_events(ids).await?;
            if found.len() < ids.len() {
                missing += ids.len() - found.len();
                example = example.or_else(|| {
                    let absent = |id: &&OwnedEventId| !found.iter().any(|e| e.event_id() == *id);
                    ids.iter().find(absent)
                });
            }
            events.extend((found.iter()).filter_map(|e| event_for_servers(&e.pdu, rules)));
        }
        if missing > 0 {
            tracing::warn!(
                %room_id, request, missing, of = ids.len(), example = ?example,
                "the auth chain handed to another server is incomplete: this server does not hold all of its events"
            );
        }
        Ok(events)
    }

    /// What a `send_join` with `omit_members` returns of the state before the join, which has the
    /// events `ids`.
    pub(crate) async fn partial_join_state(
        &self,
        ids: &[OwnedEventId],
        joiner: &UserId,
    ) -> Result<PartialJoinState> {
        let mut state = PartialJoinState::default();
        for ids in ids.chunks(BATCH) {
            state.add(self.services.store.get_events(ids).await?, joiner);
        }
        Ok(state.with_heroes())
    }
}

/// The state before a join as a server gets it that does without the members (Matrix v1.6): every
/// state event but the memberships, except, in a room without a name or canonical alias, the
/// memberships of its heroes as `/sync` picks them (the first five joined or invited members by
/// stream order, the joining user left out; those who left or were banned when there are none), so
/// that the joining server can name the room before it has all members. Also the servers with joined
/// members before the join, sorted.
#[derive(Default)]
pub(crate) struct PartialJoinState {
    pub(crate) events: Vec<StoredEvent>,
    pub(crate) servers: BTreeSet<String>,
    named: bool,
    /// The first ones that are joined or invited, and that are not any more.
    here: Vec<StoredEvent>,
    gone: Vec<StoredEvent>,
}

impl PartialJoinState {
    /// Takes in a part of the state.
    fn add(&mut self, state: Vec<StoredEvent>, joiner: &UserId) {
        for event in state {
            let content = event.pdu.content().get();
            let content: Value = serde_json::from_str(content).unwrap_or(Value::Null);
            let text = |key: &str| content.get(key).and_then(Value::as_str);
            let key = event.pdu.state_key();
            if event.pdu.event_type() != &TimelineEventType::RoomMember {
                // An empty name or alias names nothing, as for the room summary of `/sync`.
                let name = match event.pdu.event_type() {
                    TimelineEventType::RoomName if key == Some("") => text("name"),
                    TimelineEventType::RoomCanonicalAlias if key == Some("") => text("alias"),
                    _ => None,
                };
                self.named |= name.is_some_and(|name| !name.is_empty());
                self.events.push(event);
                continue;
            }
            let membership = text("membership");
            if membership == Some("join")
                && let Some(user) = key.and_then(|user| UserId::parse(user).ok())
            {
                self.servers.insert(user.server_name().to_string());
            }
            let first = match membership {
                Some("join" | "invite") => &mut self.here,
                None | Some("leave" | "ban") => &mut self.gone,
                Some(_) => continue,
            };
            if key != Some(joiner.as_str()) {
                let place = first.partition_point(|e| e.stream_ordering < event.stream_ordering);
                first.insert(place, event);
                first.truncate(HEROES);
            }
        }
    }

    fn with_heroes(mut self) -> Self {
        if !self.named {
            let heroes = if self.here.is_empty() {
                &mut self.gone
            } else {
                &mut self.here
            };
            self.events.append(heroes);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::PartialJoinState;
    use asaroton_store::StoredEvent;
    use ruma::{OwnedRoomId, OwnedUserId, UserId, events::TimelineEventType};
    use serde_json::{Value, json};

    /// A state event at stream position `n`.
    fn ev(ty: &str, key: &str, content: &Value, n: i64) -> StoredEvent {
        let rules = asaroton_core::room_version::rules(&ruma::RoomVersionId::V11).unwrap();
        let key_pair = asaroton_core::SigningKey::generate("t").unwrap();
        let pdu = asaroton_core::builder::PduBuilder::new(
            OwnedUserId::try_from("@a:x.test").unwrap(),
            TimelineEventType::from(ty),
        )
        .room_id(OwnedRoomId::try_from("!r:x.test").unwrap())
        .state_key(key)
        .content(content)
        .unwrap()
        .depth(ruma::UInt::try_from(n).unwrap())
        .build(&rules, &key_pair, ruma::server_name!("x.test"))
        .unwrap();
        crate::receive::stored_from(pdu, n, None)
    }

    fn member(user: &str, membership: &str, n: i64) -> StoredEvent {
        ev(
            "m.room.member",
            user,
            &json!({ "membership": membership }),
            n,
        )
    }

    fn base() -> Vec<StoredEvent> {
        vec![
            ev("m.room.create", "", &json!({}), 1),
            ev("m.room.power_levels", "", &json!({}), 3),
            ev(
                "m.room.join_rules",
                "",
                &json!({ "join_rule": "public" }),
                4,
            ),
        ]
    }

    /// What is left of the state, which comes in parts.
    fn partial(state: &[StoredEvent]) -> (Vec<StoredEvent>, Vec<String>) {
        let mut partial = PartialJoinState::default();
        for part in state.chunks(4) {
            partial.add(part.to_vec(), joiner());
        }
        let partial = partial.with_heroes();
        (partial.events, partial.servers.into_iter().collect())
    }

    fn keys(kept: &[StoredEvent]) -> Vec<String> {
        let mut out: Vec<String> = kept
            .iter()
            .map(|e| format!("{}|{}", e.pdu.event_type(), e.pdu.state_key().unwrap_or("")))
            .collect();
        out.sort();
        out
    }

    fn joiner() -> &'static UserId {
        ruma::user_id!("@charlie:remote.test")
    }

    #[test]
    fn a_room_without_a_name_keeps_its_heroes_and_names_the_joined_servers() {
        let mut state = base();
        // Seven members, joined from three servers; one left, one is invited; the joiner was
        // invited before.
        for (i, user) in [
            "@m1:x.test",
            "@m2:y.test",
            "@m3:x.test",
            "@m4:z.test",
            "@m5:x.test",
            "@m6:x.test",
        ]
        .iter()
        .enumerate()
        {
            state.push(member(user, "join", 10 + i64::try_from(i).unwrap()));
        }
        state.push(member("@gone:w.test", "leave", 2));
        state.push(member("@inv:v.test", "invite", 30));
        state.push(member("@charlie:remote.test", "invite", 5));
        let (kept, servers) = partial(&state);
        // The first five joined or invited by stream order, the joiner left out.
        assert_eq!(
            keys(&kept),
            [
                "m.room.create|",
                "m.room.join_rules|",
                "m.room.member|@m1:x.test",
                "m.room.member|@m2:y.test",
                "m.room.member|@m3:x.test",
                "m.room.member|@m4:z.test",
                "m.room.member|@m5:x.test",
                "m.room.power_levels|",
            ]
        );
        // Joined servers only: not the one that left, the invited one or the joiner's.
        assert_eq!(servers, ["x.test", "y.test", "z.test"]);
    }

    #[test]
    fn a_named_room_keeps_no_memberships() {
        for named in [
            ev("m.room.name", "", &json!({ "name": "Lobby" }), 6),
            ev(
                "m.room.canonical_alias",
                "",
                &json!({ "alias": "#lobby:x.test" }),
                6,
            ),
        ] {
            let mut state = base();
            state.push(named);
            state.push(member("@m1:x.test", "join", 10));
            let (kept, servers) = partial(&state);
            assert!(
                kept.iter()
                    .all(|e| e.pdu.event_type() != &TimelineEventType::RoomMember)
            );
            assert_eq!(kept.len(), 4);
            assert_eq!(servers, ["x.test"]);
        }
    }

    #[test]
    fn an_empty_name_names_nothing_and_without_members_those_who_left_are_heroes() {
        let mut state = base();
        state.push(ev("m.room.name", "", &json!({ "name": "" }), 6));
        state.push(member("@left:x.test", "leave", 10));
        state.push(member("@banned:y.test", "ban", 11));
        let (kept, servers) = partial(&state);
        let members: Vec<&str> = kept
            .iter()
            .filter(|e| e.pdu.event_type() == &TimelineEventType::RoomMember)
            .filter_map(|e| e.pdu.state_key())
            .collect();
        assert_eq!(members, ["@left:x.test", "@banned:y.test"]);
        assert_eq!(servers, Vec::<String>::new());
    }
}
