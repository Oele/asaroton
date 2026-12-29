//! Events that could not be checked when they arrived are looked at again.
//!
//! An event is checked against the auth events it cites. When one of those cannot be obtained
//! (the server that should hand it over is down, or it is signed with a key nobody can
//! produce right now) the event cannot be checked. That says nothing about the event. It is
//! stored as rejected so that the room can go on (`Federation::set_aside_unchecked`) and
//! listed in `events_awaiting_auth`. The worker here goes through that list. Once the auth
//! events can be had, the event goes through the normal pipeline and gets its real verdict,
//! and so do the events that were rejected meanwhile only because they cite it.
//!
//! An event that is accepted this way gets a fresh place in the stream, so clients receive it
//! as a message that arrived late, which is what it is.
//!
//! A pushed event is listed as well when the events or the state before it could not be had, or when
//! a server did not answer for the keys to check it (`Federation::come_back_to`). It is not stored,
//! as it could not be judged: the server that pushed it is asked for it again, and it goes through
//! everything as if it was pushed then.
//!
//! A join of ours on the list stands for what was left out of the room then, and the first event
//! after a gap for what was left out of the state there (see `left_out`).

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::{Pdu, auth, room_version};
use asaroton_service::keep_going::keep_going;
use asaroton_store::{AwaitingAuth, now_ts};
use ruma::{
    EventId, OwnedEventId, OwnedServerName, RoomId, ServerName,
    room_version_rules::RoomVersionRules,
};

use crate::{
    Error, Federation, Result,
    missing::{Allowance, StatesAfter},
    receive::{AUTH_UNAVAILABLE, Arrival, Outcome, auth_event_ids},
};

/// How many listed events one round looks at.
const PER_ROUND: i64 = 20;
/// The wait before the first new try when the configuration does not set one.
const DEFAULT_FIRST_DELAY: Duration = Duration::from_mins(2);
/// The waits double up to this.
const MAX_DELAY: Duration = Duration::from_hours(6);
/// After this long an event is taken off the list and stays rejected.
const GIVE_UP_AFTER: Duration = Duration::from_hours(7 * 24);
/// How long the auth events of one event may take to fetch, as the others on the list wait. What
/// was fetched by then is stored, so the next try goes on from there.
const AUTH_TIME: Duration = Duration::from_mins(1);
/// A server that has taken this long in a round is not asked for another event in it.
const SERVER_TIME: Duration = Duration::from_mins(1);
/// How far a chain of rejected auth events is followed when judging one again.
const MAX_CHAIN: u32 = 8;
/// How many rejected events of a room are looked at again after one acceptance.
const MAX_CASCADE: usize = 500;

pub(crate) fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// The wait before try number `tries + 1`: the first delay, doubling, up to [`MAX_DELAY`].
pub(crate) fn delay_after(first: Duration, tries: i32) -> Duration {
    let doublings = u32::try_from(tries).unwrap_or(0).min(20);
    first.saturating_mul(1 << doublings).min(MAX_DELAY)
}

/// What the servers cost in one round, as the events of all of them wait for one another.
#[derive(Default)]
struct Round(HashMap<OwnedServerName, Asked>);

/// What a server may still be asked, and how long it has taken.
type Asked = (Allowance, Duration);

impl Round {
    /// What may be asked of a server for another event, and since when. `None` when it did not
    /// answer in this round, or has had its share of it.
    fn ask(&mut self, server: &ServerName) -> Option<(&mut Allowance, Instant)> {
        let (allowance, took) = self.0.entry(server.to_owned()).or_default();
        if allowance.silent || *took >= SERVER_TIME || allowance.is_used_up() {
            return None;
        }
        allowance.next_event();
        Some((allowance, Instant::now()))
    }

    /// The server was asked from then on, and this came of it.
    fn note<T>(&mut self, server: &ServerName, since: Instant, came: &Result<T>) {
        let (allowance, took) = self.0.entry(server.to_owned()).or_default();
        *took += since.elapsed();
        allowance.silent |= matches!(
            came,
            Err(Error::Transport(silent, _) | Error::Discovery(silent, _)) if silent == server
        );
    }

    fn is_silent(&self, server: &ServerName) -> bool {
        (self.0.get(server)).is_some_and(|(allowance, _)| allowance.silent)
    }
}

/// Start the worker.
pub(crate) fn start(fed: &Arc<Federation>) {
    let fed = Arc::clone(fed);
    // Often enough to honour a short first delay, and no more than once a minute.
    let round =
        (fed.first_recheck_delay() / 2).clamp(Duration::from_secs(1), Duration::from_mins(1));
    keep_going("events that were set aside", fed, move |fed| async move {
        loop {
            tokio::time::sleep(round).await;
            if let Err(e) = fed.recheck_due().await {
                tracing::error!(error = %e, "looking again at the events that were set aside failed");
            }
        }
    });
}

impl Federation {
    pub(crate) fn first_recheck_delay(&self) -> Duration {
        match self.config.unchecked_event_retry_secs {
            0 => DEFAULT_FIRST_DELAY,
            secs => Duration::from_secs(u64::from(secs)),
        }
    }

    /// When an event that has been tried `tries` times is due again, counted from now.
    pub(crate) fn next_recheck_ts(&self, tries: i32) -> i64 {
        now_ts() + millis(delay_after(self.first_recheck_delay(), tries))
    }

    async fn recheck_due(&self) -> Result<()> {
        let due = self
            .services
            .store
            .events_awaiting_auth_due(now_ts(), PER_ROUND)
            .await?;
        let mut round = Round::default();
        for row in due {
            if let Err(e) = self.recheck_one(&row, &mut round).await {
                tracing::warn!(event_id = %row.event_id, room_id = %row.room_id, error = %e, "looking again at an event that was set aside failed");
                self.wait_or_give_up(&row).await?;
            }
        }
        Ok(())
    }

    /// Put a listed event back for a later try, or take it off the list when its week is
    /// over. Returns whether it was given up.
    async fn wait_or_give_up(&self, row: &AwaitingAuth) -> Result<bool> {
        let store = &self.services.store;
        if now_ts() - row.first_ts > millis(GIVE_UP_AFTER) {
            store.forget_awaiting_auth(&row.event_id).await?;
            return Ok(true);
        }
        store
            .reschedule_awaiting_auth(&row.event_id, self.next_recheck_ts(row.tries + 1))
            .await?;
        Ok(false)
    }

    /// Leave a listed event that was not tried, as its server has had its share of this round, for
    /// the next one. When its week is over, it is taken off the list.
    async fn leave_for_next_round(&self, row: &AwaitingAuth) -> Result<()> {
        if now_ts() - row.first_ts > millis(GIVE_UP_AFTER) {
            self.services
                .store
                .forget_awaiting_auth(&row.event_id)
                .await?;
        }
        Ok(())
    }

    async fn recheck_one(&self, row: &AwaitingAuth, round: &mut Round) -> Result<()> {
        let services = &self.services;
        let store = &services.store;
        let room_id = &row.room_id;
        let Some(room) = store.get_room(room_id).await? else {
            // The room has been purged.
            self.forget_left_out(room_id);
            return Ok(store.forget_awaiting_auth(&row.event_id).await?);
        };
        let Some(stored) = store.get_event(&row.event_id).await? else {
            return self.take_in_again(row, round).await;
        };
        if self.is_join_of_ours(&stored) {
            return self.look_again_at_left_out(row, stored).await;
        }
        // A restart may have taken the sender out of the private federation.
        if !services
            .config
            .allows_federation_with(stored.pdu.sender().server_name())
        {
            self.wait_or_give_up(row).await?;
            return Ok(());
        }
        if !self.we_are_in_room(room_id).await? {
            // Left, perhaps to join again in a moment (which is how a room is repaired by
            // hand). The event keeps its place on the list until its week is over.
            self.wait_or_give_up(row).await?;
            return Ok(());
        }
        let rules = room_version::rules(&room.room_version)?;
        if !stored.outlier {
            // It has been placed meanwhile: it came in once more, with a later event. Or a look at
            // what cites it was broken off: what was accepted in that is no longer rejected.
            let left_out = self.knows_left_out(room_id, &row.event_id);
            if !left_out && !stored.pdu.rejected() {
                let _guard = services.lock_room(room_id).await;
                self.recheck_rejected(room_id, &rules, row.first_ts).await?;
            }
            // Refused or not, what comes after it builds on the state that it is stored with.
            if left_out || self.may_stand_for_left_out(row) {
                return self.look_again_at_left_out(row, stored).await;
            }
            return Ok(store.forget_awaiting_auth(&row.event_id).await?);
        }

        // Can the auth events be had now? The server that delivered the event is asked, then
        // the sender's own. This is done before taking the room's lock: a server that does
        // not answer must not hold up the room.
        let pdu = stored.pdu.with_rejected(false);
        let mut servers: Vec<OwnedServerName> = vec![row.origin.clone()];
        if !servers.iter().any(|s| s == pdu.sender().server_name()) {
            servers.push(pdu.sender().server_name().to_owned());
        }
        servers.retain(|s| s != self.server_name());
        // A new try is the point of this worker, so it does ask a server again that failed
        // to hand over an event some minutes ago. Only the listed events of one round share
        // a failure: they often wait for the same event.
        let miss_ttl = (self.first_recheck_delay() / 2).min(Duration::from_secs(30));
        let mut via: Option<&OwnedServerName> = None;
        let mut last_error = String::new();
        let mut tried = false;
        for server in &servers {
            let Some((allowance, since)) = round.ask(server) else {
                last_error = format!("{server} took too long for other events, or did not answer");
                tried |= round.is_silent(server);
                continue;
            };
            tried = true;
            let ensured = async {
                // As for an event that arrives now: a server that is not in the room is not asked
                // for whatever its event names.
                if !self.may_fill_gap(server, &pdu, &rules, allowance).await? {
                    return Err(Error::Rejected(format!(
                        "{server} is not in the room, nor does the event show it was"
                    )));
                }
                let ensured = self.ensure_auth_events(server, room_id, &pdu, &rules, 0, miss_ttl);
                let ensured = tokio::time::timeout(AUTH_TIME, ensured).await;
                ensured.unwrap_or_else(|_| {
                    Err(Error::Rejected(format!(
                        "{server} takes too long to give the auth events"
                    )))
                })
            };
            let ensured = ensured.await;
            round.note(server, since, &ensured);
            match ensured {
                Ok(()) => {
                    via = Some(server);
                    break;
                }
                Err(e) => last_error = e.to_string(),
            }
        }
        let Some(via) = via else {
            if !tried {
                return self.leave_for_next_round(row).await;
            }
            // A ban can be on the list from before it was held, or the database failed then.
            self.weigh_member_events(room_id, vec![pdu.clone()], &rules)
                .await;
            if self.wait_or_give_up(row).await? {
                tracing::warn!(
                    event_id = %row.event_id, %room_id, sender = %pdu.sender(), error = %last_error,
                    "giving up on an event that was set aside a week ago: its auth events can still not be obtained. It stays rejected"
                );
            } else {
                tracing::debug!(event_id = %row.event_id, %room_id, tries = row.tries + 1, error = %last_error, "an event that was set aside can still not be checked");
            }
            return Ok(());
        };
        // The same goes for the state before it, where that has to come from there.
        let Some((allowance, since)) = round.ask(via) else {
            return self.leave_for_next_round(row).await;
        };
        let states = self
            .states_and_auth_events(via, &pdu, &rules, allowance)
            .await;
        round.note(via, since, &states);
        if states.is_err() {
            self.weigh_member_events(room_id, vec![pdu.clone()], &rules)
                .await;
        }
        let states = states?;
        let arrival = Arrival::Fetched {
            states: &states,
            quiet: false,
        };

        let _guard = services.lock_room(room_id).await;
        if store
            .get_event(&row.event_id)
            .await?
            .is_some_and(|e| !e.outlier)
        {
            // Placed while we were asking around; the next round deals with what cites it.
            return Ok(());
        }
        let outcome = self
            .process_pdu_inner(via, pdu.clone(), &rules, false, arrival, None)
            .await?;
        match outcome {
            Outcome::Rejected(reason) if reason.starts_with(AUTH_UNAVAILABLE) => {
                self.wait_or_give_up(row).await?;
            }
            Outcome::Rejected(reason) => {
                self.has_its_place(row).await?;
                tracing::info!(event_id = %row.event_id, %room_id, sender = %pdu.sender(), %reason, "an event that had been set aside could be checked now, and is rejected");
            }
            Outcome::Accepted | Outcome::SoftFailed | Outcome::AlreadyKnown => {
                tracing::info!(event_id = %row.event_id, %room_id, sender = %pdu.sender(), %via, "an event that had been set aside could be checked now, and is accepted");
                self.recheck_rejected(room_id, &rules, row.first_ts).await?;
                // Only now: until then the event is what leads back to those that cite it.
                self.has_its_place(row).await?;
            }
        }
        Ok(())
    }

    /// Takes an event off the list that is in the room now, unless it goes on to stand for what was
    /// left out of the state there.
    async fn has_its_place(&self, row: &AwaitingAuth) -> Result<()> {
        if !self.knows_left_out(&row.room_id, &row.event_id) {
            let store = &self.services.store;
            store.forget_awaiting_auth(&row.event_id).await?;
        }
        Ok(())
    }

    /// Ask for an event that was pushed and is not here, as what it builds on could not be had
    /// then, and take it in as if it was pushed now.
    async fn take_in_again(&self, row: &AwaitingAuth, round: &mut Round) -> Result<()> {
        let (services, room_id) = (&self.services, &row.room_id);
        // What goes for a transaction before its events are looked at: it comes from a server that
        // this one talks to, and waits for a join of the room. `handle_incoming_pdu` sees to the
        // rest. Nobody is asked about a room that we left, or by which they are shut out now.
        if round.is_silent(&row.origin)
            || !services.config.allows_federation_with(&row.origin)
            || !self.we_are_in_room(room_id).await?
            || (self.joins_in_progress.wait(std::iter::once(room_id)).await).is_err()
        {
            self.wait_or_give_up(row).await?;
            return Ok(());
        }
        let Some((allowance, since)) = round.ask(&row.origin) else {
            return self.leave_for_next_round(row).await;
        };
        let asked = async {
            if !services.server_acl_allows(room_id, &row.origin).await? {
                return Err(Error::FederationDenied(row.origin.clone()));
            }
            let Some(room) = services.store.get_room(room_id).await? else {
                return Err(Error::Rejected("the room is gone".into()));
            };
            let rules = room_version::rules(&room.room_version)?;
            let event = self
                .ask_for_event(&row.origin, &row.event_id, &rules)
                .await?;
            self.handle_incoming_pdu(&row.origin, room_id, event, allowance)
                .await
        };
        let asked = asked.await;
        round.note(&row.origin, since, &asked);
        let store = &services.store;
        let error = match asked {
            // It is stored now, and stays on the list for its auth events.
            Ok((_, Outcome::Rejected(reason))) if reason.starts_with(AUTH_UNAVAILABLE) => reason,
            Ok(_) => {
                tracing::info!(event_id = %row.event_id, %room_id, origin = %row.origin, "what an event builds on could be had now, and it was taken in");
                return self.has_its_place(row).await;
            }
            Err(e) if e.is_local() => return Err(e),
            Err(e) if e.may_pass() => e.to_string(),
            Err(e) => {
                tracing::info!(event_id = %row.event_id, %room_id, origin = %row.origin, error = %e, "an event that had to wait for what it builds on is refused");
                return Ok(store.forget_awaiting_auth(&row.event_id).await?);
            }
        };
        if self.wait_or_give_up(row).await? {
            tracing::warn!(event_id = %row.event_id, %room_id, origin = %row.origin, %error, "giving up on an event of a week ago: what it builds on can still not be had");
        } else {
            tracing::debug!(event_id = %row.event_id, %room_id, tries = row.tries + 1, %error, "what an event builds on can still not be had");
        }
        Ok(())
    }

    /// Send the events of a room that were rejected since `since` through the pipeline once
    /// more, oldest first: the ones rejected only for citing an event that could not be
    /// checked then pass now. An event that is rejected for a reason of its own is rejected
    /// again. The caller holds the room's lock. Returns how many events are accepted now. A failure
    /// of our own (the database did not answer) is passed on, so that the look is done again.
    pub(crate) async fn recheck_rejected(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        since: i64,
    ) -> Result<usize> {
        let store = &self.services.store;
        // Bounded: each candidate is a run of the pipeline with the room's lock held. History that
        // was fetched for a client, below position 0, keeps its place; it is not turned into an
        // event that arrives now.
        let candidates = store
            .rejected_timeline_ids(room_id, since, 0, MAX_CASCADE)
            .await?;
        // Events that are still set aside get the whole pipeline in their own turn; nothing
        // here judges them on less.
        let listed: HashSet<OwnedEventId> =
            store.set_aside_ids(room_id).await?.into_iter().collect();
        let mut restored = 0usize;
        let mut candidates = self.one_by_one(candidates).await?;
        while let Some(ev) = candidates.next().await? {
            let origin = ev.pdu.sender().server_name().to_owned();
            if origin == *self.server_name() {
                continue;
            }
            let mut stands = true;
            for id in ev.pdu.auth_events() {
                if !self.auth_event_stands(id, rules, &listed, 0).await? {
                    stands = false;
                    break;
                }
            }
            if !stands {
                continue;
            }
            let pdu = ev.pdu.with_rejected(false);
            // Nobody is asked for anything while the room is locked. Where another server gave
            // the state before the event, that is still what the event is stored with.
            let mut states = StatesAfter::default();
            if let Some(group) = ev.state_group {
                for prev in self.prevs_without_state(&pdu).await? {
                    let state = store.state_at_group(group).await?.into_iter();
                    let state = state.map(|e| ((e.event_type, e.state_key), e.event_id));
                    states.states.insert(prev, state.collect());
                }
            }
            let arrival = Arrival::Fetched {
                states: &states,
                quiet: false,
            };
            match Box::pin(self.process_pdu_inner(&origin, pdu, rules, false, arrival, None)).await
            {
                Ok(Outcome::Accepted | Outcome::SoftFailed) => restored += 1,
                Ok(_) => {}
                Err(e) if e.is_local() => return Err(e),
                Err(e) => {
                    tracing::debug!(event_id = %ev.pdu.event_id(), error = %e, "looking again at a rejected event failed");
                }
            }
        }
        if restored > 0 {
            tracing::info!(%room_id, restored, "events that were rejected for citing an event that could not be checked are accepted now");
        }
        Ok(restored)
    }

    /// Whether an event can serve as an auth event now. One that is stored as a rejected
    /// outlier is judged again: an outlier's verdict rests only on the event itself and the
    /// auth events it cites, and one of those may have been rejected then and stand now.
    async fn auth_event_stands(
        &self,
        id: &EventId,
        rules: &RoomVersionRules,
        listed: &HashSet<OwnedEventId>,
        depth: u32,
    ) -> Result<bool> {
        let Some(ev) = self.services.store.get_event(id).await? else {
            return Ok(false);
        };
        if !ev.pdu.rejected() {
            return Ok(true);
        }
        // A rejected event in the timeline has had, or gets, its own turn in the pipeline,
        // and so does one that is still set aside.
        if !ev.outlier
            || listed.contains(id)
            || depth >= MAX_CHAIN
            || !self
                .services
                .config
                .allows_federation_with(ev.pdu.sender().server_name())
        {
            return Ok(false);
        }
        for cited in ev.pdu.auth_events() {
            if !Box::pin(self.auth_event_stands(cited, rules, listed, depth + 1)).await? {
                return Ok(false);
            }
        }
        // With the create event, which newer room versions do not list among the auth events.
        let cited = self
            .events_by_id(&auth_event_ids(&ev.pdu, ev.pdu.room_id(), rules))
            .await?;
        let lookup = |i: &EventId| cited.get(i).cloned();
        if !passes_alone(&ev.pdu, rules, lookup) {
            return Ok(false);
        }
        self.clear_rejected(&[id.to_owned()]).await?;
        tracing::info!(event_id = %id, "an auth event that had been rejected passes its checks now");
        Ok(true)
    }
}

/// The checks an event gets without the room's state: its size, its form, and the auth events
/// it cites (which the caller has found to stand).
pub(crate) fn passes_alone(
    pdu: &Pdu,
    rules: &RoomVersionRules,
    lookup: impl Fn(&EventId) -> Option<Pdu> + Copy,
) -> bool {
    auth::check_size_limits(pdu).is_ok()
        && auth::check_state_independent(pdu, rules, lookup).is_ok()
        && pdu.auth_events().iter().all(|id| lookup(id).is_some())
        && auth::check_against_auth_events(pdu, rules, lookup).is_ok()
}

#[cfg(test)]
mod tests {
    use ruma::server_name;

    use super::*;

    #[test]
    fn a_server_gets_its_share_of_a_round() {
        let (slow, silent) = (server_name!("slow.test"), server_name!("silent.test"));
        let ago = |secs| Instant::now().checked_sub(Duration::from_secs(secs));
        let ago = |secs| ago(secs).unwrap();
        let no_answer = |server: &ServerName| -> Result<()> {
            Err(Error::Transport(server.to_owned(), "gone".into()))
        };
        let mut round = Round::default();
        for _ in 0..2 {
            assert!(round.ask(slow).is_some());
            round.note(slow, ago(35), &Ok(()));
        }
        assert!(round.ask(slow).is_none(), "its minute is over");
        assert!(!round.is_silent(slow));
        // It is not to blame when another one did not answer, or when it was not asked for more.
        round.note(silent, ago(0), &no_answer(slow));
        let enough: Result<()> = Err(Error::Waits("not now".into()));
        round.note(silent, ago(0), &enough);
        assert!(round.ask(silent).is_some());
        round.note(silent, ago(0), &no_answer(silent));
        assert!(round.ask(silent).is_none() && round.is_silent(silent));
        assert!(Round::default().ask(slow).is_some(), "in the next round");
    }

    #[test]
    fn the_wait_doubles_up_to_the_ceiling() {
        let first = Duration::from_mins(2);
        assert_eq!(delay_after(first, 0), Duration::from_mins(2));
        assert_eq!(delay_after(first, 1), Duration::from_mins(4));
        assert_eq!(delay_after(first, 3), Duration::from_mins(16));
        assert_eq!(delay_after(first, 7), Duration::from_mins(256));
        assert_eq!(delay_after(first, 8), MAX_DELAY);
        assert_eq!(delay_after(first, 1000), MAX_DELAY);
        assert_eq!(delay_after(first, -1), Duration::from_mins(2));
        // A short first delay, as the tests configure, grows the same way.
        assert_eq!(
            delay_after(Duration::from_secs(2), 2),
            Duration::from_secs(8)
        );
    }
}
