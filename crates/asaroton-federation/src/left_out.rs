//! What was left out of a room when this server joined it is looked at again.
//!
//! The state of a room that is joined comes from the server it is joined through, and each of its
//! events counts by the signature of the server that sent it. Where that server does not answer
//! just then, and no notary has its keys, the event cannot be checked and is left out, with all
//! that rests on it. Its user would not be in the room here until something about them changes:
//! what they say is refused, and their server gets nothing of ours.
//!
//! So those servers are asked again for their keys, a few times, with long pauses: most of the
//! servers that do not answer are gone for good, and an old room can have thousands of them. One
//! that sends something in the room has its events looked at right away, and after ever longer
//! pauses when that was in vain, however much it sends. An event that was checked and refused is not
//! among these.
//!
//! What passes becomes part of the room's state (`Services::bring_in_state`), and what was
//! rejected meanwhile for want of it is judged again. The events themselves are kept in memory.
//! After a restart the server that the room was joined through is asked for them once more.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::{
    Pdu, canonical, room_version,
    state::{StateMap, state_map_from_pdus},
};
use asaroton_store::{AwaitingAuth, RoomInfo, StateGroupId, StoredEvent, now_ts};
use ruma::{
    CanonicalJsonObject, EventId, OwnedEventId, OwnedServerName, RoomId, ServerName,
    api::federation::event::get_room_state, room_version_rules::RoomVersionRules,
};

use crate::{
    Error, Federation, Result,
    join::{MAX_ASKING, auth_events_first, is_join},
    keys::KeySource,
    receive::{auth_event_ids, event_object, room_event_object},
    recheck::delay_after,
};

/// How often the servers are asked again. The pauses are four times as long each time: with the
/// first after two minutes, the last is after almost three hours.
const TRIES: i32 = 4;
/// What the events of one room may take in memory.
const MOST_KEPT: usize = 32 * 1024 * 1024;

/// An event that could not be checked.
#[derive(Clone)]
pub(crate) struct LeftOutEvent {
    text: Arc<str>,
    /// Whether it is part of the room's state, and not only something the state rests on.
    in_state: bool,
    /// Who did not answer for its signature. Nobody, when it only waits for others of these.
    silent: Vec<OwnedServerName>,
}

impl LeftOutEvent {
    pub(crate) fn new(event: &Pdu, in_state: bool, silent: Vec<OwnedServerName>) -> Self {
        Self {
            text: canonical::to_string(event.raw()).into(),
            in_state,
            silent,
        }
    }
}

/// What was left out of a room.
pub(crate) struct LeftOut {
    /// Our join, and where it is in the stream.
    join: OwnedEventId,
    joined_at: i64,
    /// When that was.
    since: i64,
    via: OwnedServerName,
    events: HashMap<OwnedEventId, LeftOutEvent>,
    /// All that did not answer for one of them.
    silent: HashSet<OwnedServerName>,
    /// Those that sent something in the room since.
    heard: HashMap<OwnedServerName, Heard>,
    /// One look at a time.
    turn: Arc<tokio::sync::Mutex<()>>,
}

/// The looks at what waits for one server because it sent something.
#[derive(Default)]
struct Heard {
    looks: i32,
    /// When the next may come. Unknown while one is under way.
    next: Option<Instant>,
}

impl LeftOut {
    fn new(
        join: &StoredEvent,
        via: &ServerName,
        mut events: HashMap<OwnedEventId, LeftOutEvent>,
    ) -> Self {
        let mut left = MOST_KEPT;
        events.retain(|_, event| {
            let fits = event.text.len() <= left;
            left = left.saturating_sub(event.text.len());
            fits
        });
        let mut left_out = Self {
            join: join.event_id().to_owned(),
            joined_at: join.stream_ordering,
            since: join.received_ts,
            via: via.to_owned(),
            events,
            silent: HashSet::new(),
            heard: HashMap::new(),
            turn: Arc::default(),
        };
        left_out.note_silent();
        left_out
    }

    fn note_silent(&mut self) {
        let silent = self.events.values().flat_map(|event| &event.silent);
        self.silent = silent.cloned().collect();
    }

    /// Whether to look at what waits for a server, now that it sent something: not while that is
    /// going on, nor too soon after it was in vain. If so, it is going on from now until
    /// [`Self::end_look`].
    fn begin_look(&mut self, server: &ServerName, now: Instant) -> bool {
        if !self.silent.contains(server) {
            return false;
        }
        if let Some(heard) = self.heard.get(server)
            && heard.next.is_none_or(|next| now < next)
        {
            return false;
        }
        let heard = self.heard.entry(server.to_owned()).or_default();
        heard.looks += 1;
        heard.next = None;
        true
    }

    /// The pauses are as long as those between the tries: `first`, and then four times as long
    /// each time.
    fn end_look(&mut self, server: &ServerName, first: Duration, now: Instant) {
        if let Some(heard) = self.heard.get_mut(server) {
            heard.next = Some(now + delay_after(first, 2 * (heard.looks - 1)));
        }
    }
}

/// One look at what was left out of a room.
#[derive(Default)]
struct Look {
    /// What is looked at.
    events: HashMap<OwnedEventId, LeftOutEvent>,
    /// What waits on.
    waiting: HashSet<OwnedEventId>,
    /// What is not valid, and what rests on that.
    refused: HashSet<OwnedEventId>,
}

/// State of a room that came after the join it belongs to: the events in between are stored with a
/// state that lacks it.
pub(crate) struct LateState {
    joined_at: i64,
    state: Arc<StateMap>,
    /// Their state groups, each with the one that has all of it.
    whole: HashMap<StateGroupId, StateGroupId>,
    pub(crate) since: Instant,
}

impl Federation {
    /// Notes what was left out of a room that was joined through `via`, for later. Caller holds the
    /// room lock.
    pub(crate) async fn keep_left_out(
        &self,
        room_id: &RoomId,
        join: &Pdu,
        via: &ServerName,
        events: HashMap<OwnedEventId, LeftOutEvent>,
    ) -> Result<()> {
        let store = &self.services.store;
        // What an earlier join lacked no longer matters: this one brought the state afresh.
        self.left_out.remove(room_id);
        self.late_state.remove(room_id);
        let mut set_aside = self.one_by_one(store.set_aside_ids(room_id).await?).await?;
        while let Some(listed) = set_aside.next().await? {
            if self.is_join_of_ours(&listed) {
                store.forget_awaiting_auth(listed.event_id()).await?;
            }
        }
        if events.is_empty() {
            return Ok(());
        }
        let Some(join) = store.get_event(join.event_id()).await? else {
            return Ok(());
        };
        let left_out = LeftOut::new(&join, via, events);
        tracing::info!(%room_id, events = left_out.events.len(), servers = left_out.silent.len(), "part of a joined room could not be checked, as servers do not answer. They are asked again later");
        let first = self.next_recheck_ts(0);
        store
            .await_auth(&left_out.join, room_id, via, now_ts(), first)
            .await?;
        self.left_out.insert(room_id.to_owned(), left_out);
        Ok(())
    }

    /// Whether this is with what a user of this server came into the room. On the list of events
    /// that wait it stands for what was left out then.
    pub(crate) fn is_join_of_ours(&self, event: &StoredEvent) -> bool {
        !event.outlier && self.services.is_local(event.pdu.sender()) && is_join(&event.pdu)
    }

    /// The next try for what was left out at `join` is due.
    pub(crate) async fn look_again_at_left_out(
        &self,
        row: &AwaitingAuth,
        join: StoredEvent,
    ) -> Result<()> {
        let store = &self.services.store;
        if !self.we_are_in_room(&row.room_id).await? {
            // Whoever joins again gets the state afresh.
            self.left_out.remove(&row.room_id);
            return Ok(store.forget_awaiting_auth(&row.event_id).await?);
        }
        let tried = row.tries + 1;
        let last = tried >= TRIES;
        if last {
            store.forget_awaiting_auth(&row.event_id).await?;
        } else {
            let next = self.next_recheck_ts(2 * tried);
            store.reschedule_awaiting_auth(&row.event_id, next).await?;
        }
        // Thousands of servers that do not answer take their time, one room after the other.
        let (fed, via) = (self.self_arc(), row.origin.clone());
        tokio::spawn(async move {
            let _turn = fed.left_out_turn.lock().await;
            let room_id = join.pdu.room_id();
            let looked = async {
                if !fed.left_out.contains_key(room_id) {
                    let left_out = fed.ask_for_left_out(&join, &via).await?;
                    fed.left_out.insert(room_id.to_owned(), left_out);
                }
                fed.take_in_left_out(room_id, None).await
            };
            if let Err(error) = looked.await {
                tracing::warn!(%room_id, %error, "looking again at what was left out of a joined room failed");
            }
            if last && let Some((_, left_out)) = fed.left_out.remove(room_id) {
                tracing::info!(%room_id, events = left_out.events.len(), servers = left_out.silent.len(), "part of a joined room stays out: its servers do not answer");
            }
        });
        Ok(())
    }

    /// A server sent something in a room. If it did not answer when we joined that room, what was
    /// left out for that is looked at now, and what it sent is judged again.
    pub(crate) fn heard_from(&self, room_id: &RoomId, server: &ServerName) {
        // Mostly nothing waits, and this is asked for every event.
        if !self.left_out.contains_key(room_id) {
            return;
        }
        let join = {
            let Some(mut left_out) = self.left_out.get_mut(room_id) else {
                return;
            };
            if !left_out.begin_look(server, Instant::now()) {
                return;
            }
            left_out.join.clone()
        };
        tracing::debug!(%room_id, %server, "looking again at what was left out of a joined room, as its server sent something");
        let (fed, room_id, server) = (self.self_arc(), room_id.to_owned(), server.to_owned());
        tokio::spawn(async move {
            if let Err(error) = fed.take_in_left_out(&room_id, Some(&server)).await {
                tracing::warn!(%room_id, %server, %error, "looking again at what was left out of a joined room failed");
            }
            let first = fed.first_recheck_delay();
            if let Some(mut left_out) = fed.left_out.get_mut(&room_id)
                && left_out.join == join
            {
                left_out.end_look(&server, first, Instant::now());
            }
        });
    }

    /// What this server lacks of the state at our join, from the server we joined through.
    async fn ask_for_left_out(&self, join: &StoredEvent, via: &ServerName) -> Result<LeftOut> {
        let store = &self.services.store;
        let room_id = join.pdu.room_id();
        let Some(room) = store.get_room(room_id).await? else {
            return Err(Error::Rejected("the room is gone".into()));
        };
        let rules = room_version::rules(&room.room_version)?;
        let ask = get_room_state::v1::Request::new(join.event_id().to_owned(), room_id.to_owned());
        let given = self.client.send_long(via, ask).await?;
        let mut events = HashMap::new();
        // An event of the state that others rest on is in both.
        let parts = [(given.auth_chain, false), (given.pdus, true)];
        for (raw, in_state) in parts
            .into_iter()
            .flat_map(|(part, in_state)| part.into_iter().map(move |raw| (raw, in_state)))
        {
            let read = room_event_object(raw.get(), &rules);
            let read = read.and_then(|event| Ok(Pdu::from_canonical(event, &rules)?));
            if let Ok(event) = read {
                let silent = Vec::new();
                let left_out = LeftOutEvent::new(&event, in_state, silent);
                events.insert(event.event_id().to_owned(), left_out);
            }
            tokio::task::yield_now().await;
        }
        let ids: Vec<OwnedEventId> = events.keys().cloned().collect();
        for id in store.have_events(&ids).await? {
            events.remove(&id);
        }
        Ok(LeftOut::new(join, via, events))
    }

    /// Checks what was left out of a room as far as that can be done now, and brings what passes
    /// into the room. With `from` nobody but that server is asked for anything.
    async fn take_in_left_out(&self, room_id: &RoomId, from: Option<&ServerName>) -> Result<()> {
        let store = &self.services.store;
        let Some(room) = store.get_room(room_id).await? else {
            self.left_out.remove(room_id);
            return Ok(());
        };
        let rules = room_version::rules(&room.room_version)?;
        let Some(turn) = self.left_out.get(room_id).map(|l| Arc::clone(&l.turn)) else {
            return Ok(());
        };
        let _turn = turn.lock().await;
        let mut look = Look::default();
        let (join, via) = {
            let Some(left_out) = self.left_out.get(room_id) else {
                return Ok(());
            };
            for (id, event) in &left_out.events {
                if from.is_none_or(|from| event.silent.iter().all(|server| server == from)) {
                    look.events.insert(id.clone(), event.clone());
                } else {
                    look.waiting.insert(id.clone());
                }
            }
            (left_out.join.clone(), left_out.via.clone())
        };

        let until = Instant::now() + MAX_ASKING;
        let checked = self
            .check_left_out(&room, &rules, &via, &mut look, until)
            .await?;
        let found = self
            .store_left_out(room_id, &rules, &via, checked, &mut look, until)
            .await?;
        if !found.is_empty() {
            let accepted = found.len();
            let ids: Vec<OwnedEventId> = found.iter().map(|e| e.event_id().to_owned()).collect();
            // One that came by itself meanwhile may have been rejected then.
            self.clear_rejected(&ids).await?;
            let mut state = found;
            state.retain(|event| {
                let event = look.events.get(event.event_id());
                event.is_some_and(|event| event.in_state)
            });

            let _guard = self.services.lock_room(room_id).await;
            let since = match self.left_out.get(room_id) {
                Some(left_out) if left_out.join == join => left_out.since,
                // The room was joined anew, or left.
                _ => return Ok(()),
            };
            self.note_late_state(room_id, &state);
            self.services.bring_in_state(room_id, &state).await?;
            self.recheck_rejected(room_id, &rules, since).await?;
            tracing::info!(%room_id, accepted, state = state.len(), waiting = look.waiting.len(), "what was left out of a joined room could be checked now");
        }
        if self.note_looked_at(room_id, &join, look) {
            store.forget_awaiting_auth(&join).await?;
        }
        Ok(())
    }

    /// Verifies the events of `look`, with the keys that can be had until then. Gives those that
    /// pass, and notes what waits on and what is refused.
    async fn check_left_out(
        &self,
        room: &RoomInfo,
        rules: &RoomVersionRules,
        via: &ServerName,
        look: &mut Look,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        // There can be more servers than there is time for. Those that were silent a while ago come
        // after the ones that were not asked yet.
        let mut parts = [Vec::new(), Vec::new()];
        for event in look.events.values() {
            let object = event_object(&event.text)?;
            let was_silent = |server| self.silent_servers.contains_key(server);
            parts[usize::from(event.silent.iter().any(was_silent))]
                .push((Pdu::from_canonical(object.clone(), rules)?, object));
        }
        let mut checked = Vec::new();
        for events in parts.into_iter().filter(|part| !part.is_empty()) {
            checked.extend(
                self.check_part_of_left_out(room, rules, via, look, events, until)
                    .await?,
            );
        }
        Ok(checked)
    }

    async fn check_part_of_left_out(
        &self,
        room: &RoomInfo,
        rules: &RoomVersionRules,
        via: &ServerName,
        look: &mut Look,
        events: Vec<(Pdu, CanonicalJsonObject)>,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        let room_id = &room.room_id;
        let of_all = events.iter().map(|(event, _)| event.clone());
        let keys = self.gather_keys(of_all, rules, Some(until)).await?;
        let version = Some(&room.room_version);
        let mut checked = Vec::new();
        for (event, object) in events {
            let id = event.event_id();
            let source = KeySource::Gathered(&keys);
            let verified = self
                .parse_and_verify_with(source, via, object, rules, "join_state", version)
                .await;
            let silent = match verified {
                Ok(event) if event.room_id() == room_id => {
                    checked.push(event);
                    Vec::new()
                }
                Err(e) if e.is_local() => return Err(e),
                _ => {
                    let silent = self.gave_no_answer(&keys, &event, rules);
                    if silent.is_empty() {
                        tracing::info!(%room_id, event_id = %id, sender = %event.sender(), "an event that was left out of a joined room stays out: it is not valid");
                        look.refused.insert(id.to_owned());
                    } else {
                        look.waiting.insert(id.to_owned());
                    }
                    silent
                }
            };
            if let Some(event) = look.events.get_mut(id) {
                event.silent = silent;
            }
            // Nothing in here waits, and there can be thousands of these.
            tokio::task::yield_now().await;
        }
        Ok(checked)
    }

    /// Stores those of the `checked` events that can be judged by what they rest on, for which `via`
    /// is asked until then. Gives the ones that are accepted.
    async fn store_left_out(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        via: &ServerName,
        checked: Vec<Pdu>,
        look: &mut Look,
        until: Instant,
    ) -> Result<Vec<Pdu>> {
        let mut accepted = Vec::new();
        for event in auth_events_first(checked) {
            let id = event.event_id().to_owned();
            let rests_on = |those: &HashSet<OwnedEventId>| {
                let mut cited = event.auth_events().iter();
                cited.any(|id| those.contains(id))
            };
            if rests_on(&look.refused) {
                look.refused.insert(id);
                continue;
            }
            // `via` is asked for what is not here while there is time. What needs nothing of it is
            // stored in any case, so that each look gets further than the one before.
            let in_time = Instant::now() < until;
            let needed = auth_event_ids(&event, room_id, rules);
            if rests_on(&look.waiting) || (!in_time && !self.not_stored(&needed).await?.is_empty())
            {
                look.waiting.insert(id);
                continue;
            }
            match self.keep_state_event(via, room_id, event, rules).await {
                Ok(Some(event)) if !event.rejected() => accepted.push(event),
                Ok(_) => {
                    look.refused.insert(id);
                }
                Err(e) if e.is_local() => return Err(e),
                Err(e) if e.may_pass() => {
                    look.waiting.insert(id);
                }
                Err(e) => {
                    tracing::info!(%room_id, event_id = %id, error = %e, "an event that was left out of a joined room stays out");
                    look.refused.insert(id);
                }
            }
        }
        Ok(accepted)
    }

    /// Keeps what waits on after a look at it. Whether that is nothing.
    fn note_looked_at(&self, room_id: &RoomId, join: &EventId, look: Look) -> bool {
        let Some(mut left_out) = self.left_out.get_mut(room_id) else {
            return false;
        };
        if left_out.join != *join {
            return false;
        }
        for (id, event) in look.events {
            if !look.waiting.contains(&id) {
                left_out.events.remove(&id);
            } else if let Some(kept) = left_out.events.get_mut(&id) {
                *kept = event;
            }
        }
        left_out.note_silent();
        let done = left_out.events.is_empty();
        drop(left_out);
        if done {
            self.left_out.remove(room_id);
        }
        done
    }

    fn note_late_state(&self, room_id: &RoomId, found: &[Pdu]) {
        let Some(joined_at) = self.left_out.get(room_id).map(|l| l.joined_at) else {
            return;
        };
        let earlier = self.late_state.get(room_id).map(|l| Arc::clone(&l.state));
        let mut state = earlier.map_or_else(StateMap::new, |state| (*state).clone());
        state.extend(state_map_from_pdus(found));
        let late = LateState {
            joined_at,
            state: Arc::new(state),
            whole: HashMap::new(),
            since: Instant::now(),
        };
        self.late_state.insert(room_id.to_owned(), late);
    }

    /// The state after the event at `at` in the stream, which is stored with `group`: with what was
    /// left out when we joined and came since, if the event is from after that.
    pub(crate) async fn with_late_state(
        &self,
        room_id: &RoomId,
        group: StateGroupId,
        at: i64,
    ) -> Result<StateGroupId> {
        let state = match self.late_state.get(room_id) {
            Some(late) if at >= late.joined_at => match late.whole.get(&group) {
                Some(whole) => return Ok(*whole),
                None => Arc::clone(&late.state),
            },
            _ => return Ok(group),
        };
        let store = &self.services.store;
        let keys: Vec<_> = state.keys().cloned().collect();
        let mut lacking = (*state).clone();
        for entry in store.state_at_group_filtered(group, &keys).await? {
            lacking.remove(&(entry.event_type, entry.state_key));
        }
        let whole = if lacking.is_empty() {
            group
        } else {
            let lacking = lacking.into_iter().collect();
            store
                .create_state_group(room_id, Some(group), &lacking)
                .await?
        };
        if let Some(mut late) = self.late_state.get_mut(room_id)
            && Arc::ptr_eq(&late.state, &state)
        {
            late.whole.insert(group, whole);
        }
        Ok(whole)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use asaroton_core::builder::{EventRef, PduBuilder};
    use asaroton_service::Services;
    use asaroton_store::PostgresStore;
    use ruma::{
        OwnedUserId, RoomVersionId, api::client::room::create_room::v3::RoomPreset, event_id,
        events::TimelineEventType, server_name,
    };
    use serde_json::json;

    use super::*;
    use crate::{
        FederationConfig,
        join::{
            asking_tests::silent_server,
            resident_tests::{Remote, config, create_room, join_template, register},
        },
    };

    /// A room can have more servers that are gone than there is time for. Each look at it gets
    /// further all the same (tracker #694).
    #[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
    async fn a_look_whose_time_is_over_stores_what_it_could_check(pool: sqlx::PgPool) {
        let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
            .await
            .unwrap();
        let (via, asked) = silent_server().await;
        let config = FederationConfig {
            insecure_http_servers: vec![via.clone()],
            ..Default::default()
        };
        let fed = Federation::new(Arc::clone(&services), config).unwrap();
        let remote = Remote::new(&services, "remote.test").await;
        let alice = register(&services, "alice").await;
        let version = RoomVersionId::V12;
        let rules = room_version::rules(&version).unwrap();
        let room_id = create_room(&services, &alice, version, RoomPreset::PublicChat).await;
        let mut joins = Vec::new();
        for (name, lacking) in [("bob", None), ("carol", Some("$is-not-here"))] {
            let user = OwnedUserId::try_from(format!("@{name}:remote.test")).unwrap();
            let template = join_template(&fed, &room_id, &user).await;
            let mut auth_events = template["auth_events"].as_array().unwrap().clone();
            auth_events.extend(lacking.map(|id| json!(id)));
            let join = PduBuilder::new(user.clone(), TimelineEventType::RoomMember)
                .room_id(room_id.clone())
                .state_key(user.as_str())
                .content(&json!({ "membership": "join" }))
                .unwrap()
                .prev_events(EventRef::from_template(template.get("prev_events")))
                .auth_events(EventRef::from_template(Some(&json!(auth_events))))
                .build(&rules, &remote.key, &remote.name)
                .unwrap();
            joins.push(join);
        }
        let ids: Vec<_> = joins
            .iter()
            .map(|join| join.event_id().to_owned())
            .collect();

        let mut look = Look::default();
        let over = Instant::now();
        let stored = fed
            .store_left_out(&room_id, &rules, &via, joins, &mut look, over)
            .await
            .unwrap();
        let stored: Vec<_> = stored.iter().map(Pdu::event_id).collect();
        assert_eq!(stored, [&ids[0]]);
        assert_eq!(look.waiting, HashSet::from([ids[1].clone()]));
        assert_eq!(look.refused, HashSet::new());
        assert_eq!(asked.load(Ordering::Relaxed), 0, "there is no time to ask");
    }

    #[test]
    fn a_server_that_sends_much_is_looked_at_with_pauses() {
        let (server, other) = (server_name!("talks.test"), server_name!("other.test"));
        let event = LeftOutEvent {
            text: "{}".into(),
            in_state: true,
            silent: vec![server.to_owned()],
        };
        let mut left_out = LeftOut {
            join: event_id!("$join").to_owned(),
            joined_at: 1,
            since: 1,
            via: other.to_owned(),
            events: HashMap::from([(event_id!("$left-out").to_owned(), event)]),
            silent: HashSet::new(),
            heard: HashMap::new(),
            turn: Arc::default(),
        };
        left_out.note_silent();
        let first = Duration::from_mins(2);
        let mut now = Instant::now();
        assert!(!left_out.begin_look(other, now), "nothing waits for it");
        for pause in [2, 8, 32] {
            assert!(left_out.begin_look(server, now));
            assert!(
                !left_out.begin_look(server, now + Duration::from_hours(1)),
                "one is going on"
            );
            now += Duration::from_secs(5);
            left_out.end_look(server, first, now);
            now += Duration::from_secs(pause * 60 - 1);
            assert!(!left_out.begin_look(server, now), "too soon");
            now += Duration::from_secs(1);
        }
        left_out.events.clear();
        left_out.note_silent();
        assert!(!left_out.begin_look(server, now), "nothing waits any more");
    }
}
