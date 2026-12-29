//! Joining, leaving and inviting across servers, plus serving those requests to peers.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use asaroton_core::{
    Pdu, auth,
    builder::{EventRef, PduBuilder, event_refs},
    room_version, state,
};
use asaroton_service::{
    federation_hooks::RemoteJoin,
    rooms::{
        guests::{guests_may_join, guests_not_allowed},
        pipeline::MAX_CONTENT_BYTES,
    },
    whole_states::StatePlace,
};
use asaroton_store::{CurrentStateDelta, EventState, PersistEvent, RoomInfo, now_ts};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use ruma::{
    CanonicalJsonObject, CanonicalJsonValue, OwnedEventId, OwnedServerName, OwnedUserId, RoomId,
    RoomVersionId, ServerName, UInt, UserId,
    api::federation::{
        membership::{
            create_invite, create_join_event, create_leave_event, prepare_join_event,
            prepare_leave_event,
        },
        space::get_hierarchy,
    },
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    room_version_rules::RoomVersionRules,
};
use serde_json::{Value, json};

use crate::{
    Error, Federation, Result,
    ask::{NEXT_SERVER_AFTER, first_answer, most_telling},
    departures::leave_content,
    for_servers::event_for_servers,
    keys::{GatheredKeys, KeySource},
    left_out::LeftOutEvent,
    missing::{Allowance, Prepared, StatesAfter},
    receive::{Incoming, Outcome},
};

/// How long other servers are asked, all of them together, for what the check of a joined room
/// needs. The keys of a server that is gone take up to 20 seconds to ask for, and 64 are asked at
/// the same time: this does for some 2000 of those. Who was not asked by then is asked later, as
/// is who did not answer (see `left_out`).
pub(crate) const MAX_ASKING: Duration = Duration::from_mins(10);
/// How long a join waits for others to be checked and stored. Those wait for no other server, and
/// two large ones go on at the same time. The answer of the resident is in memory meanwhile, as it
/// is while other servers are asked: some 80 MiB for a room of 130,000 members. A room has one join
/// at a time, and a user begins as many as `rate_limits.joins` lets them.
const MAX_WAITING: Duration = Duration::from_mins(10);
/// What the auth events that a join response lacks may take in memory together. They are to come
/// with it: one that lacks any lacks a few.
const MAX_LACKING_MEMORY: usize = 64 * 1024 * 1024;

/// How long taking back a join that failed may keep its user waiting for the error.
const MAX_WITHDRAWING: Duration = Duration::from_secs(90);

/// The events that a joined room goes without, and why.
type LeftOutOfJoin = HashMap<OwnedEventId, WhyLeftOut>;

pub(crate) enum WhyLeftOut {
    /// It did not check out.
    Refused,
    /// It could not be checked now. With what is needed to do so later.
    Unchecked(LeftOutEvent),
    /// The join response lacks it, and it could not be had now.
    NotHad,
}

/// A join that a server was sent, and that it did not refuse.
struct SentJoin {
    server: OwnedServerName,
    join: OwnedEventId,
    /// It said yes. Otherwise its answer did not come, or could not be read.
    accepted: bool,
}

/// What other servers had to be asked for to check a join response.
struct AskedForJoin {
    /// Our join, as the resident has it.
    join: Pdu,
    /// The number of joined members, where that matters.
    expected_joins: Option<usize>,
    keys: GatheredKeys,
    /// Where each event is in the response, with the auth chain first.
    places: HashMap<OwnedEventId, usize>,
    /// The auth events that the response lacks.
    lacking: Vec<Pdu>,
    /// Those that may be had later.
    not_had: HashSet<OwnedEventId>,
}

/// How a user may join a room this server is in (see `Federation::join_admission`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinAdmission {
    /// Banned: no join.
    Banned,
    /// Needs nobody to vouch: joined or invited already, or the room is public.
    Free,
    /// Restricted, and in a room the join rule allows: a local user vouches.
    Vouched,
    /// Restricted, and in none of the rooms it allows.
    NotQualified,
    /// Restricted, and in none of the rooms it allows as far as we know, but we are not in all
    /// of them.
    CannotTell,
    /// Invite-only (or knock): an invite first.
    NotInvited,
}

/// A policy refusal applies to the whole room, even if the caller supplied more via servers.
enum JoinAttempt {
    /// By this event.
    Joined(OwnedEventId),
    Refused(Error),
}

/// Check the *current* memberships in the full state requested in `send_join`. Inspect them
/// before verification can discard an event whose signing key we cannot fetch (in particular
/// a join from outside the private federation). Old joins in the auth chain do not count.
/// A resident can always conceal a member, so every participant must enforce the same policy.
fn private_join_members(
    state: &create_join_event::v2::RoomState,
    resident: &ServerName,
    allowed: impl Fn(&ServerName) -> bool,
) -> std::result::Result<usize, &'static str> {
    const UNKNOWN: &str = "cannot establish the room's full membership for private federation";
    if state.members_omitted {
        return Err(UNKNOWN);
    }
    let mut members = HashSet::new();
    let mut servers = HashSet::new();
    let mut joined = 0;
    for raw in &state.state {
        let event: Value = serde_json::from_str(raw.get()).map_err(|_| UNKNOWN)?;
        if event["type"].as_str().ok_or(UNKNOWN)? != "m.room.member" {
            continue;
        }
        let user =
            UserId::parse(event["state_key"].as_str().ok_or(UNKNOWN)?).map_err(|_| UNKNOWN)?;
        match event["content"]["membership"].as_str() {
            Some("join") => {
                if !allowed(user.server_name()) {
                    return Err("room includes a server outside the private federation");
                }
                servers.insert(user.server_name().to_owned());
                joined += 1;
            }
            Some("invite" | "knock" | "leave" | "ban") => {}
            _ => return Err(UNKNOWN),
        }
        if !members.insert(user) {
            return Err(UNKNOWN);
        }
    }
    if !servers.contains(resident) {
        return Err(UNKNOWN);
    }
    if let Some(reported) = &state.servers_in_room {
        let reported: HashSet<_> = reported.iter().map(String::as_str).collect();
        if reported.len() != servers.len() || servers.iter().any(|s| !reported.contains(s.as_str()))
        {
            return Err(UNKNOWN);
        }
    }
    Ok(joined)
}

/// For a join that there is no room for now.
pub(crate) fn too_busy() -> Error {
    let message = "This homeserver is busy with other large rooms. Try again later.";
    asaroton_service::Error::limit_exceeded(MAX_WAITING, message).into()
}

fn read_event(raw: &str, rules: &RoomVersionRules) -> Option<Pdu> {
    let event = crate::receive::room_event_object(raw, rules).ok()?;
    Pdu::from_canonical(event, rules).ok()
}

pub(crate) fn is_join(pdu: &Pdu) -> bool {
    pdu.event_type() == &TimelineEventType::RoomMember
        && serde_json::from_str::<Value>(pdu.content().get())
            .is_ok_and(|c| c.get("membership").and_then(Value::as_str) == Some("join"))
}

/// Remote candidates in the order they were first suggested.
fn remote_via_servers<'a>(
    via: &'a [OwnedServerName],
    local: &'a ServerName,
) -> impl Iterator<Item = &'a ServerName> {
    let mut seen = HashSet::new();
    via.iter()
        .map(AsRef::as_ref)
        .filter(move |server| *server != local && seen.insert(*server))
}

impl Federation {
    // ------------------------------------------------------------------ outbound join

    /// Join a remote room on behalf of a local user: `make_join`, which any of the servers can
    /// answer, then `send_join` to the one that did.
    ///
    /// One join per room at a time. A second one waits for the first to end and then tells the
    /// caller so: with this server in the room, there may be nothing left to ask others for.
    pub async fn join_remote_room(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
        extra: Option<&serde_json::Map<String, Value>>,
    ) -> Result<RemoteJoin> {
        let Some(_joining) = self.joins_in_progress.begin(room_id) else {
            tracing::debug!(%room_id, "waiting for another join to this room");
            self.joins_in_progress.ended(room_id).await;
            return Ok(RemoteJoin::AnotherEnded);
        };
        let services = &self.services;
        let _admission = services.lock_room_admission(room_id).await;
        services.check_room_admission(room_id).await?;
        services.check_federation_members(room_id).await?;
        let mut candidates: Vec<_> =
            remote_via_servers(via, &services.config.server_name).collect();
        if candidates.is_empty()
            && let Some(server) = room_id.server_name()
            && server != services.config.server_name
        {
            candidates.push(server);
        }
        if candidates.is_empty() {
            return Err(Error::Rejected("no servers to join through".into()));
        }

        let named = services.name_and_picture(user_id).await?;
        let content = services.join_content(user_id, reason, extra, false).await?;
        // Nobody is asked for a join that the room will not take.
        let content = asaroton_core::canonical::from_json_value(content)?;
        if asaroton_core::canonical::to_string(&content).len() > MAX_CONTENT_BYTES {
            return Err(asaroton_service::Error::event_too_large().into());
        }
        let started = Instant::now();
        let mut failed = None;
        let mut sent = Vec::new();
        candidates.retain(|server| {
            let allowed = services.config.allows_federation_with(server);
            if !allowed {
                failed = Some(Error::FederationDenied((*server).to_owned()));
            }
            allowed
        });
        let suggested = candidates.len();
        let note = |server: &ServerName, error: &Error| {
            tracing::warn!(%server, %room_id, %error, "join attempt failed");
        };
        let make_join = async |server| {
            let mut mj =
                prepare_join_event::v1::Request::new(room_id.to_owned(), user_id.to_owned());
            mj.ver = asaroton_core::SUPPORTED_ROOM_VERSIONS.to_vec();
            let answer = self.client.send(server, mj).await;
            answer.inspect_err(|error| note(server, error))
        };
        let error = loop {
            let (server, template) =
                match first_answer(&mut candidates, NEXT_SERVER_AFTER, make_join).await {
                    Ok(answer) => answer,
                    Err(error) => {
                        break most_telling(failed, error)
                            .unwrap_or_else(|| Error::Rejected("join failed".into()));
                    }
                };
            let via_attempts = suggested - candidates.len();
            match self
                .try_join_via(
                    server,
                    template,
                    user_id,
                    room_id,
                    &content,
                    started,
                    via_attempts,
                    &mut sent,
                )
                .await
            {
                Ok(JoinAttempt::Joined(join)) => {
                    (services.renew_profile_in_join(user_id, room_id, &join, &named)).await;
                    return Ok(RemoteJoin::Joined);
                }
                Ok(JoinAttempt::Refused(error)) => break error,
                Err(error) => {
                    note(server, &error);
                    failed = most_telling(failed, Some(error));
                }
            }
        };
        // Still as the only join of this room.
        let withdrawing = self.withdraw_sent_joins(user_id, room_id, sent);
        if (tokio::time::timeout(MAX_WITHDRAWING, withdrawing).await).is_err() {
            tracing::warn!(%room_id, %user_id, "a server that may have accepted a join did not take it back in time");
        }
        Err(error)
    }

    #[expect(clippy::too_many_arguments)]
    async fn try_join_via(
        &self,
        server: &ServerName,
        mj_resp: prepare_join_event::v1::Response,
        user_id: &UserId,
        room_id: &RoomId,
        content: &CanonicalJsonObject,
        started: Instant,
        via_attempts: usize,
        sent: &mut Vec<SentJoin>,
    ) -> Result<JoinAttempt> {
        let services = &self.services;

        let version = mj_resp.room_version.unwrap_or(RoomVersionId::V1);
        self.check_room_version(room_id, &version).await?;
        let rules = room_version::rules(&version)?;
        let template: Value = serde_json::from_str(mj_resp.event.get())?;

        // Only this server knows that the user is a guest. The room's state says whether guests
        // may join, but that comes with the answer to the join; so ask the resident first, and
        // spare the room a member that comes and goes.
        let is_guest = services.is_guest(user_id).await?;
        if is_guest && self.refuses_guests(server, room_id).await {
            return Ok(JoinAttempt::Refused(guests_not_allowed().into()));
        }

        // Build our join event from the template, with our profile and timestamp, signed by us.
        let mut content = content.clone();
        if let Some(v) = template["content"].get("join_authorised_via_users_server") {
            let v = CanonicalJsonValue::try_from(v.clone())
                .map_err(|e| Error::Protocol(format!("{server}: bad join template: {e}")))?;
            content.insert("join_authorised_via_users_server".into(), v);
        }
        let depth = template
            .get("depth")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let mut builder = PduBuilder::new(user_id.to_owned(), TimelineEventType::RoomMember)
            .room_id(room_id.to_owned())
            .state_key(user_id.as_str())
            .content_object(content)
            .depth(UInt::try_from(depth).unwrap_or(UInt::MAX))
            .prev_events(EventRef::from_template(template.get("prev_events")))
            .auth_events(EventRef::from_template(template.get("auth_events")));
        if let Some(ts) = template
            .get("origin_server_ts")
            .and_then(serde_json::Value::as_u64)
        {
            builder = builder.origin_server_ts(ruma::MilliSecondsSinceUnixEpoch(
                UInt::try_from(ts).unwrap_or(UInt::MAX),
            ));
        }
        let join = builder.build(&rules, &services.signing_key, &services.config.server_name)?;

        // send_join (v2)
        let pdu_json = asaroton_core::canonical::to_json_value(join.to_federation_json());
        let mut sj = create_join_event::v2::Request::new(
            room_id.to_owned(),
            join.event_id().to_owned(),
            serde_json::value::to_raw_value(&pdu_json)?,
        );
        sj.omit_members = false;
        let asked = Instant::now();
        // Until the answer is stored here, or given up.
        let mut memory = self.client.join_answers.share();
        let answer = self.client.send_shared(server, sj, &mut memory).await;
        if memory.is_refused() {
            // The resident said yes: its answer was on the way.
            tracing::warn!(%server, %room_id, "refusing a join, as there is no memory for the answer now");
            if let Some(leave) = self.withdraw_join(user_id, room_id, server).await {
                self.close_invite(user_id, &leave).await?;
            }
            return Ok(JoinAttempt::Refused(too_busy()));
        }
        let refused = match &answer {
            Err(Error::Discovery(..) | Error::FederationDenied(_)) => true,
            Err(Error::RemoteError { status, .. }) => status.is_client_error(),
            _ => false,
        };
        if !refused {
            sent.push(SentJoin {
                server: server.to_owned(),
                join: join.event_id().to_owned(),
                accepted: answer.is_ok(),
            });
        }
        let sj_resp = answer?;
        let answered = asked.elapsed();
        let room_state = sj_resp.room_state;
        let entries = room_state.auth_chain.len() + room_state.state.len();
        let checking = Instant::now();
        let mut busy = false;
        let mut response = async {
            // Whatever other servers have to be asked comes first: from here to the end of it no
            // other join waits for this one, and then this one waits for no other server.
            let until = checking + MAX_ASKING;
            let asked = self
                .ask_for_join(server, room_id, join, &version, &rules, &room_state, until)
                .await?;
            let prepared = if self.we_are_in_room(room_id).await? {
                self.fetch_missing(server, &asked.join, &rules, &mut Allowance::default())
                    .await?
            } else {
                Prepared::default()
            };
            // Before the room is locked.
            let place = services.whole_states.for_join(entries);
            let place = tokio::time::timeout(MAX_WAITING, place).await;
            busy = place.is_err();
            let place = place.map_err(|_| too_busy())??;
            let (join, auth_chain, state_events, left_out) = self
                .check_join_response(server, room_id, &version, &rules, room_state, asked)
                .await?;
            Ok(((place, prepared), join, auth_chain, state_events, left_out))
        }
        .await;
        let barred_guest = is_guest
            && matches!(&response, Ok((_, _, _, state, _)) if !guests_may_join(
                state.iter().find(|p| p.state_tuple() == Some((StateEventType::RoomGuestAccess, ""))),
            ));
        if barred_guest {
            response = Err(guests_not_allowed().into());
        }
        let ((place, prepared), join, auth_chain, state_events, left_out) = match response {
            Ok(verified) => verified,
            Err(error) if barred_guest || busy || services.config.allowed_servers.is_some() => {
                // A resident can accept our signed join before we learn who else is
                // there, or that the room does not allow guests, or that we have no place for
                // it. Withdraw on that server and do not try a different resident.
                tracing::warn!(%server, %room_id, %error, "refusing a join that the resident server accepted");
                sent.pop();
                let leave = self.withdraw_join(user_id, room_id, server).await;
                if let Some(leave) = leave.filter(|_| barred_guest || busy) {
                    self.close_invite(user_id, &leave).await?;
                }
                return Ok(JoinAttempt::Refused(error));
            }
            Err(error) => return Err(error),
        };
        let checked = checking.elapsed();
        let (state_count, chain_count) = (state_events.len(), auth_chain.len());
        let guard = services.lock_room(room_id).await;
        let storing = Instant::now();
        let join_event_id = join.event_id().to_owned();
        if self.we_are_in_room(room_id).await? {
            // Only to have the join granted (a restricted room) did it go through another
            // server. What that server knows of the room can be older than what is here, so it
            // is an event like any other, and not a new start (tracker #485).
            let taken = self
                .take_granted_join(server, join, &rules, &prepared.states)
                .await?;
            if matches!(taken, JoinAttempt::Refused(_)) {
                // Not under the lock: that server can be waiting for us to take an invitation,
                // with the room locked there.
                drop(guard);
                sent.pop();
                self.withdraw_join(user_id, room_id, server).await;
                return Ok(taken);
            }
        } else {
            self.persist_joined_room(
                room_id,
                &version,
                &rules,
                auth_chain,
                state_events,
                left_out,
                join,
                server,
            )
            .await?;
        }
        let stored = storing.elapsed();
        drop((place, memory));
        // We tell the other servers about our join ourselves (the resident server does not
        // forward events from other servers). In a room with a policy server, only with its
        // signature (Matrix v1.18): we could not ask before the join, not knowing the room.
        let servers: Vec<OwnedServerName> = services
            .remote_servers_in_room(room_id)
            .await?
            .into_iter()
            .filter(|s| s != server)
            .collect();
        if !servers.is_empty()
            && self
                .policy_signed_for_fan_out(room_id, &join_event_id, &rules)
                .await?
        {
            self.self_arc().queue_pdu(servers, &join_event_id).await;
        }
        services.after_user_joined(user_id, room_id).await;
        // The JSON log formatter records u128 fields as strings.
        let millis = |duration: Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        tracing::info!(
            %room_id,
            via = %server,
            via_attempts,
            state = state_count,
            auth_chain = chain_count,
            send_join_ms = millis(answered),
            check_ms = millis(checked),
            store_ms = millis(stored),
            total_ms = millis(started.elapsed()),
            "joined a room on another server"
        );
        Ok(JoinAttempt::Joined(join_event_id))
    }

    /// Whether a resident server says that a room does not allow guests. It need not tell, so
    /// this only spares us a join that would be withdrawn.
    async fn refuses_guests(&self, server: &ServerName, room_id: &RoomId) -> bool {
        let mut ask = get_hierarchy::v1::Request::new(room_id.to_owned());
        ask.suggested_only = true;
        let answer = self.client.send(server, ask).await;
        answer.is_ok_and(|answer| !answer.room.summary.guest_can_join)
    }

    /// Asks for what the check of a join response needs: the keys of all servers with an event
    /// in it, and the auth events that it lacks, until then.
    #[expect(clippy::too_many_arguments)]
    async fn ask_for_join(
        &self,
        server: &ServerName,
        room_id: &RoomId,
        join: Pdu,
        version: &RoomVersionId,
        rules: &RoomVersionRules,
        room_state: &create_join_event::v2::RoomState,
        until: Instant,
    ) -> Result<AskedForJoin> {
        let config = &self.services.config;
        let expected_joins = if config.allowed_servers.is_some() {
            Some(
                private_join_members(room_state, server, |s| config.allows_federation_with(s))
                    .map_err(|why| Error::Rejected(why.into()))?,
            )
        } else {
            None
        };

        // The resident server may have added its signature (restricted joins); prefer their copy.
        let join = match &room_state.event {
            Some(raw) => {
                let obj = crate::receive::event_object(raw.get())?;
                let signed = self
                    .parse_and_verify_from(server, obj, rules, "join_response", Some(version))
                    .await?;
                // Everything after this goes by what the event says, its room too.
                if signed.event_id() != join.event_id()
                    || signed.room_id() != room_id
                    || signed.sender() != join.sender()
                    || signed.state_key() != join.state_key()
                    || !is_join(&signed)
                {
                    return Err(Error::Rejected(
                        "resident returned a different join event".into(),
                    ));
                }
                signed
            }
            None => join,
        };

        let events = room_state.auth_chain.iter().chain(&room_state.state);
        let mut places = HashMap::new();
        let mut cited: HashSet<OwnedEventId> = HashSet::new();
        let keys = self
            .gather_keys(
                events.enumerate().filter_map(|(place, raw)| {
                    let event = read_event(raw.get(), rules)?;
                    places.insert(event.event_id().to_owned(), place);
                    for id in event.auth_events() {
                        if !cited.contains(id) {
                            cited.insert(id.clone());
                        }
                    }
                    Some(event)
                }),
                rules,
                Some(until),
            )
            .await?;
        cited.retain(|id| !places.contains_key(id));
        let (lacking, not_had) = self
            .ask_for_lacking(server, room_id, rules, cited, &places, until)
            .await?;
        Ok(AskedForJoin {
            join,
            expected_joins,
            keys,
            places,
            lacking,
            not_had,
        })
    }

    /// The auth events that are `wanted` for a joined room, and those they rest on, as far as they
    /// are not stored and not `given`: from the resident server, one by one, until then. And those
    /// that it may be able to give later.
    async fn ask_for_lacking(
        &self,
        via: &ServerName,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        mut wanted: HashSet<OwnedEventId>,
        given: &HashMap<OwnedEventId, usize>,
        until: Instant,
    ) -> Result<(Vec<Pdu>, HashSet<OwnedEventId>)> {
        let mut had = Vec::new();
        let mut not_had = HashSet::new();
        let mut seen = wanted.clone();
        let mut memory = MAX_LACKING_MEMORY;
        // Once it does not answer, it is not asked for the rest.
        let mut answers = true;
        for _ in 0..8 {
            if wanted.is_empty() {
                break;
            }
            let ids: Vec<OwnedEventId> = std::mem::take(&mut wanted).into_iter().collect();
            let stored = self.services.store.get_events(&ids).await?;
            let stored = stored.into_iter().map(|event| event.pdu);
            let stored: HashMap<OwnedEventId, Pdu> = stored
                .filter(|event| event.room_id() == room_id)
                .map(|event| (event.event_id().to_owned(), event))
                .collect();
            for id in ids {
                let event = if let Some(event) = stored.get(&id) {
                    event.clone()
                } else {
                    if !answers {
                        not_had.insert(id);
                        continue;
                    }
                    let asked = self.fetch_event(via, &id, rules);
                    let event = match tokio::time::timeout_at(until.into(), asked).await {
                        Ok(Ok(event)) if event.room_id() == room_id => event,
                        Ok(Ok(_)) => continue,
                        Ok(Err(error)) if error.is_local() => return Err(error),
                        Ok(Err(error)) => {
                            tracing::warn!(%room_id, event_id = %id, %via, %error, "an auth event that the join response lacks could not be obtained");
                            answers = !error.is_no_answer();
                            if error.may_pass() {
                                not_had.insert(id);
                            }
                            continue;
                        }
                        Err(_) => {
                            answers = false;
                            not_had.insert(id);
                            continue;
                        }
                    };
                    let takes = asaroton_core::canonical::memory_of(event.raw());
                    let Some(left) = memory.checked_sub(takes) else {
                        answers = false;
                        not_had.insert(id);
                        continue;
                    };
                    memory = left;
                    had.push(event.clone());
                    event
                };
                for id in event.auth_events() {
                    if !given.contains_key(id) && seen.insert(id.clone()) {
                        wanted.insert(id.clone());
                    }
                }
            }
        }
        if !not_had.is_empty() {
            tracing::warn!(%room_id, %via, had = had.len(), not_had = not_had.len(), "the join response lacks auth events that could not all be had now");
        }
        Ok((had, not_had))
    }

    /// Validate the state returned by a resident before writing anything to the room, with what
    /// others were asked for. Gives our join, the auth chain, the state, and which events did not
    /// check out or are lacking: those that could not be checked now, for want of an answer, come
    /// with what a later look needs. Nobody is asked for anything any more.
    async fn check_join_response(
        &self,
        server: &ServerName,
        room_id: &RoomId,
        version: &RoomVersionId,
        rules: &RoomVersionRules,
        room_state: create_join_event::v2::RoomState,
        asked: AskedForJoin,
    ) -> Result<(Pdu, Vec<Pdu>, Vec<Pdu>, LeftOutOfJoin)> {
        let AskedForJoin {
            join,
            expected_joins,
            keys,
            mut places,
            lacking,
            not_had,
        } = asked;
        let in_chain = room_state.auth_chain.len();
        let mut auth_chain: Vec<Pdu> = Vec::new();
        let mut state_events: Vec<Pdu> = Vec::new();
        // What the answer has of the others, and where. The rest of it goes as it is read: in a
        // large room it takes as much memory as the events do.
        let mut not_taken = Vec::new();
        let events = room_state.auth_chain.into_iter().chain(room_state.state);
        for (place, raw) in events.enumerate() {
            let (delivery, taken) = if place < in_chain {
                ("join_auth", &mut auth_chain)
            } else {
                ("join_state", &mut state_events)
            };
            match self
                .join_response_event(server, room_id, raw.get(), rules, delivery, version, &keys)
                .await
            {
                Some(event) => taken.push(event),
                None => not_taken.push((place, raw)),
            }
        }
        if let Some(count) = expected_joins
            && state_events.iter().filter(|p| is_join(p)).count() != count
        {
            return Err(Error::Rejected(
                "could not verify all joined members of a private room".into(),
            ));
        }
        let create = state_events
            .iter()
            .find(|p| p.is_create())
            .cloned()
            .ok_or_else(|| Error::Protocol("send_join response has no m.room.create".into()))?;
        if create.declared_room_version().as_ref() != Some(version) {
            return Err(Error::Protocol(
                "room version mismatch in send_join response".into(),
            ));
        }
        if create.room_id() != room_id {
            return Err(Error::Protocol(
                "send_join state is for another room".into(),
            ));
        }

        for event in auth_chain.iter().chain(&state_events) {
            places.remove(event.event_id());
        }
        let mut left_out = LeftOutOfJoin::new();
        let places: HashMap<usize, OwnedEventId> =
            places.into_iter().map(|(id, place)| (place, id)).collect();
        for (place, raw) in not_taken {
            if let Some(id) = places.get(&place) {
                let event = read_event(raw.get(), rules);
                let later = event.and_then(|event| {
                    let silent = self.gave_no_answer(&keys, &event, rules);
                    let in_state = place >= in_chain;
                    (!silent.is_empty()).then(|| LeftOutEvent::new(&event, in_state, silent))
                });
                let why = later.map_or(WhyLeftOut::Refused, WhyLeftOut::Unchecked);
                left_out.insert(id.clone(), why);
            }
        }
        auth_chain.extend(lacking);
        left_out.extend(not_had.into_iter().map(|id| (id, WhyLeftOut::NotHad)));
        Ok((join, auth_chain, state_events, left_out))
    }

    /// Refuses a room version from another server that is not the one the room has. A room never
    /// changes version, and its events cannot be read by the rules of another one.
    async fn check_room_version(&self, room_id: &RoomId, given: &RoomVersionId) -> Result<()> {
        let rules = room_version::rules(given)?;
        let id_has_server = room_id.server_name().is_some();
        let fits = id_has_server
            == (rules.room_id_format == ruma::room_version_rules::RoomIdFormatVersion::V1);
        if !fits {
            return Err(asaroton_service::Error::invalid_param(format!(
                "The room ID {room_id} is not one of room version {given}."
            ))
            .into());
        }
        match self.services.certain_room_version(room_id).await? {
            Some(known) if known != *given => Err(asaroton_service::Error::invalid_param(format!(
                "The room {room_id} has version {known}, not {given}."
            ))
            .into()),
            _ => Ok(()),
        }
    }

    /// One event of a `send_join` response, parsed and verified. An event that does not check
    /// out is left out, and that is said in the log: whatever depends on it cannot be checked
    /// either, and a silent gap here is very hard to find afterwards.
    #[allow(clippy::too_many_arguments)]
    async fn join_response_event(
        &self,
        server: &ServerName,
        room_id: &RoomId,
        raw: &str,
        rules: &RoomVersionRules,
        delivery: &'static str,
        version: &RoomVersionId,
        keys: &GatheredKeys,
    ) -> Option<Pdu> {
        // Nothing in here waits any more, and there can be tens of thousands of these.
        tokio::task::yield_now().await;
        let obj = match crate::receive::room_event_object(raw, rules) {
            Ok(obj) => obj,
            Err(e) => {
                tracing::warn!(%room_id, %server, error = %e, "leaving out a malformed event of the join response");
                return None;
            }
        };
        let described = Pdu::from_canonical(obj.clone(), rules)
            .ok()
            .map(|p| format!("{} ({} from {})", p.event_id(), p.event_type(), p.sender()));
        let checked = self
            .parse_and_verify_with(
                KeySource::Gathered(keys),
                server,
                obj,
                rules,
                delivery,
                Some(version),
            )
            .await;
        // From here on only its row is made of its JSON.
        match checked.and_then(|pdu| Ok(pdu.held_as_text()?)) {
            // An event of another room has no place in this room's state (tracker #142).
            Ok(pdu) if pdu.room_id() != room_id => {
                tracing::warn!(
                    %room_id, %server,
                    event = described.as_deref().unwrap_or("unparseable"),
                    "leaving out an event of the join response that is in another room"
                );
                None
            }
            Ok(pdu) => Some(pdu),
            Err(e) => {
                tracing::warn!(
                    %room_id, %server,
                    event = described.as_deref().unwrap_or("unparseable"),
                    error = %e,
                    "leaving out an event of the join response that could not be verified"
                );
                None
            }
        }
    }

    /// Take in a join of ours that another server granted, for a room that this server is in
    /// already. Caller holds the room lock.
    async fn take_granted_join(
        &self,
        via: &ServerName,
        join: Pdu,
        rules: &RoomVersionRules,
        states: &StatesAfter,
    ) -> Result<JoinAttempt> {
        let event_id = join.event_id().to_owned();
        let refusal = match self.process_pdu(via, join, rules, states).await? {
            Outcome::Accepted | Outcome::AlreadyKnown => return Ok(JoinAttempt::Joined(event_id)),
            Outcome::Rejected(reason) => reason,
            Outcome::SoftFailed => "the room's state here does not allow it".to_owned(),
        };
        tracing::warn!(%event_id, %via, %refusal, "a join that another server granted does not hold here");
        Ok(JoinAttempt::Refused(Error::Rejected(format!(
            "{via} granted the join, but it does not hold here: {refusal}"
        ))))
    }

    /// Take in an invitation of one of our users that was signed by the invitee's server while
    /// the room went on here. Caller holds the room lock.
    pub(crate) async fn take_in_own_event(&self, pdu: &Pdu, version: &RoomVersionId) -> Result<()> {
        let rules = room_version::rules(version)?;
        // What it builds on was the end of the room here: nothing has to be fetched.
        let states = StatesAfter::default();
        match self
            .process_pdu(self.server_name(), pdu.clone(), &rules, &states)
            .await?
        {
            Outcome::Accepted | Outcome::AlreadyKnown => Ok(()),
            Outcome::Rejected(reason) => Err(Error::Rejected(reason)),
            Outcome::SoftFailed => Err(Error::Rejected(
                "the room's current state does not allow it".into(),
            )),
        }
    }

    /// Store the auth chain and state from a join (or an invite's resolved state), compute the
    /// state group, check every event against its auth events, and make the join current.
    ///
    /// An event is rejected only when it was checked and failed. One whose auth events cannot
    /// all be had (not in the response or stored, not obtainable from `via`, or left out
    /// above because its signature could not be verified) is not stored at all: that we
    /// cannot check it today does not make it invalid, and a stored rejection is passed on to
    /// everything that cites the event later. No other server is asked for anything here.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) async fn persist_joined_room(
        &self,
        room_id: &RoomId,
        version: &RoomVersionId,
        rules: &RoomVersionRules,
        auth_chain: Vec<Pdu>,
        state_events: Vec<Pdu>,
        left_out: LeftOutOfJoin,
        join: Pdu,
        via: &ServerName,
    ) -> Result<()> {
        let services = &self.services;
        services
            .register_room_version(RoomInfo {
                room_id: room_id.to_owned(),
                room_version: version.clone(),
                creator: state_events
                    .iter()
                    .find(|p| p.is_create())
                    .map(|p| p.sender().to_owned()),
                is_public: false,
                created_ts: now_ts(),
            })
            .await?;

        // What is to be checked and stored: the response's events...
        let mut all: HashMap<OwnedEventId, Pdu> = HashMap::new();
        for p in auth_chain.iter().chain(state_events.iter()) {
            all.insert(p.event_id().to_owned(), p.clone());
        }
        let to_check: HashSet<OwnedEventId> = all.keys().cloned().collect();
        // ...plus the auth events they cite that are stored already: their stored verdict stands.
        let missing_from = |all: &HashMap<OwnedEventId, Pdu>| -> Vec<OwnedEventId> {
            let mut ids: Vec<OwnedEventId> = all
                .values()
                .flat_map(|p| p.auth_events().iter().cloned())
                .filter(|id| !all.contains_key(id))
                .collect();
            ids.sort_unstable();
            ids.dedup();
            ids
        };
        let mut unobtainable: HashSet<OwnedEventId> = HashSet::new();
        for _ in 0..8 {
            let mut wanted = missing_from(&all);
            wanted.retain(|id| !unobtainable.contains(id));
            if wanted.is_empty() {
                break;
            }
            for stored in services.store.get_events(&wanted).await? {
                if stored.pdu.room_id() == room_id {
                    all.insert(stored.pdu.event_id().to_owned(), stored.pdu);
                }
            }
            unobtainable.extend(wanted.into_iter().filter(|id| !all.contains_key(id)));
        }

        // Everything in dependency order: after the auth events it cites, not by the wire
        // depth, which the sending server chose (tracker #99).
        let ordered = to_check.iter().filter_map(|id| all.get(id).cloned());
        let ordered = auth_events_first(ordered.collect());

        // What may be had later, and what of it is here already.
        let mut later: HashSet<OwnedEventId> = HashSet::new();
        let left_out = left_out.into_iter().filter_map(|(id, why)| match why {
            WhyLeftOut::Refused => None,
            WhyLeftOut::Unchecked(event) => {
                later.insert(id.clone());
                Some((id, event))
            }
            WhyLeftOut::NotHad => {
                later.insert(id);
                None
            }
        });
        let mut left_out: HashMap<OwnedEventId, LeftOutEvent> = left_out.collect();
        let in_state: HashSet<&ruma::EventId> = state_events.iter().map(Pdu::event_id).collect();

        let mut rejected: HashSet<OwnedEventId> = HashSet::new();
        let mut unchecked: HashSet<OwnedEventId> = HashSet::new();
        let mut accepted: Vec<OwnedEventId> = Vec::new();
        let mut batch: Vec<PersistEvent> = Vec::new();
        let mut waiting = Vec::new();
        // Auth events of another room never get into `all`; prev events are looked up here,
        // at once for the whole response (tracker #142).
        let foreign = self.foreign_links(room_id, &ordered).await?;
        for p in &ordered {
            if foreign.contains(p.event_id()) {
                tracing::warn!(
                    %room_id, event_id = %p.event_id(),
                    "not storing an event of the join response: an event of another room has the same ID"
                );
                unchecked.insert(p.event_id().to_owned());
                continue;
            }
            if let Some(other) = p.prev_events().iter().find(|e| foreign.contains(*e)) {
                tracing::warn!(
                    %room_id, event_id = %p.event_id(), prev_event = %other,
                    "not storing an event of the join response: it names an event of another room"
                );
                unchecked.insert(p.event_id().to_owned());
                continue;
            }
            let mut lacking = p
                .auth_events()
                .iter()
                .filter(|a| !all.contains_key(*a) || unchecked.contains(*a))
                .peekable();
            if let Some(&lacking_one) = lacking.peek() {
                if in_state.contains(p.event_id()) {
                    waiting.push(p.clone());
                }
                tracing::warn!(
                    %room_id, event_id = %p.event_id(), sender = %p.sender(), auth_event = %lacking_one,
                    "not storing an event of the join response: an auth event it cites is unavailable, so it cannot be checked"
                );
                if lacking.all(|id| later.contains(id)) {
                    let event = LeftOutEvent::new(p, in_state.contains(p.event_id()), Vec::new());
                    left_out.insert(p.event_id().to_owned(), event);
                    later.insert(p.event_id().to_owned());
                }
                unchecked.insert(p.event_id().to_owned());
                continue;
            }
            // The state-independent rules too (tracker #148): the exact set of auth events.
            let lookup = |id: &ruma::EventId| all.get(id).cloned();
            let ok = auth::check_state_independent(p, rules, lookup).is_ok()
                && auth::check_against_auth_events(p, rules, lookup).is_ok()
                && p.auth_events().iter().all(|a| !rejected.contains(a));
            if ok {
                accepted.push(p.event_id().to_owned());
            } else {
                if in_state.contains(p.event_id()) {
                    waiting.push(p.clone());
                }
                rejected.insert(p.event_id().to_owned());
            }
            batch.push(PersistEvent {
                pdu: p.with_rejected(!ok),
                state: EventState::Outlier,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            });
        }
        services.store.persist_events(batch).await?;
        for p in &ordered {
            self.event_cache.forget(p.event_id());
        }
        // An event stored earlier keeps its row. If it had been rejected then for want of
        // something that is available now, the fresh verdict replaces the old one.
        let restored = self.clear_rejected(&accepted).await?;
        if restored > 0 {
            tracing::info!(%room_id, restored, "events rejected on an earlier join pass their checks now");
        }
        rejected.extend(unchecked);

        // The state before the join: the state events we were given, minus rejected ones.
        let state_pdus: Vec<&Pdu> = state_events
            .iter()
            .filter(|p| !rejected.contains(p.event_id()))
            .collect();
        let state_map = state::state_map_from_pdus(state_pdus.iter().copied());
        let state_hash: HashMap<(StateEventType, String), Pdu> = state_pdus
            .iter()
            .filter_map(|p| {
                p.state_tuple()
                    .map(|(t, k)| ((t, k.to_owned()), (*p).clone()))
            })
            .collect();
        auth::check_against_state(&join, rules, &state_hash)
            .map_err(|e| Error::Rejected(format!("join event not authorised: {e}")))?;

        self.known_states.forget(room_id);
        self.event_cache.meetings.forget();
        let before_group = services
            .store
            .create_state_group(
                room_id,
                None,
                &state_map.clone().into_iter().collect::<Vec<_>>(),
            )
            .await?;
        let mut after: Vec<((StateEventType, String), OwnedEventId)> = Vec::new();
        if let Some((ty, key)) = join.state_tuple() {
            after.push(((ty, key.to_owned()), join.event_id().to_owned()));
        }
        // The state and auth events stay outliers: they are not part of our timeline until
        // backfill fetches the real history around them.
        let mut delta = CurrentStateDelta {
            upsert: state_map.into_iter().collect(),
            remove: vec![],
            left: vec![],
        };
        delta.upsert.extend(after.iter().cloned());
        // What this server had of the room, from an invitation or from when it was in it, and
        // the room does not have.
        let kept: HashSet<&(StateEventType, String)> =
            delta.upsert.iter().map(|(key, _)| key).collect();
        let stale: Vec<(StateEventType, String)> = services
            .store
            .current_state(room_id)
            .await?
            .into_iter()
            .map(|entry| (entry.event_type, entry.state_key))
            .filter(|key| !kept.contains(key))
            .collect();
        delta.remove = stale;
        let departed = self.add_departures(room_id, rules, &mut delta).await;
        let persisted = services
            .store
            .persist_event(PersistEvent {
                pdu: join.clone(),
                state: EventState::New {
                    prev: Some(before_group),
                    delta: after,
                },
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: Some(delta),
                forward_extremities: Some(vec![join.event_id().to_owned()]),
            })
            .await?;
        services.state_was_replaced(room_id);
        self.event_cache.forget(join.event_id());
        services.notify_room_event(&join, persisted.stream_ordering);
        self.wake_departed(departed, persisted.stream_ordering);
        if let Err(e) = self
            .reauthorise_rejected(room_id, rules, persisted.state_group)
            .await
        {
            tracing::warn!(%room_id, error = %e, "could not look again at rejected events");
        }
        // Events of this room that are waiting for auth events they cite: the join may have
        // brought those in, so they are due now.
        if let Err(e) = services.store.hasten_awaiting_auth(room_id, now_ts()).await {
            tracing::warn!(%room_id, error = %e, "could not bring forward the events that were set aside");
        }
        // The resident's state replaces what this server had of the room, if it was in it.
        services.recheck_guest_access(room_id);
        if let Err(e) = self.keep_left_out(room_id, &join, via, left_out).await {
            tracing::warn!(%room_id, error = %e, "could not note what was left out of a joined room");
        }
        self.keep_held_bans_of(room_id, &in_state).await;
        // Once the caller lets go of the room.
        if !waiting.is_empty() {
            let (fed, room_id, rules) = (self.self_arc(), room_id.to_owned(), rules.clone());
            tokio::spawn(async move { fed.weigh_member_events(&room_id, waiting, &rules).await });
        }
        Ok(())
    }

    /// Look again at the events of a room that are stored as rejected: the ones in its
    /// timeline, and the ones set aside because an auth event they cite could not be obtained
    /// (see `recheck`). Where a rejection came from an auth event that was itself wrongly
    /// rejected, or missing, it no longer holds once the join has brought that event in.
    ///
    /// An event is restored when it passes against the auth events it cites and against the
    /// room's current state. The state before the event, which the normal checks use, is no
    /// measure here: it was put together before this join, from the same incomplete picture
    /// that made the event fail. Only events without a state key are restored: taking back
    /// the rejection of a state event would mean recomputing the state of everything after
    /// it, and state is repaired by the join itself.
    ///
    /// A timeline event keeps its place. An event that had been set aside has none yet; it
    /// is placed at the join (`joined_at`, the state group after it) and reaches the clients
    /// as an event that arrived late.
    async fn reauthorise_rejected(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        joined_at: Option<asaroton_store::StateGroupId>,
    ) -> Result<()> {
        const MOST: usize = 10_000;
        let services = &self.services;
        let store = &services.store;
        let mut rejected = store
            .rejected_timeline_ids(room_id, 0, i64::MIN, MOST)
            .await?;
        rejected.extend(store.set_aside_ids(room_id).await?);
        if rejected.is_empty() {
            return Ok(());
        }
        let current: HashMap<(StateEventType, String), Pdu> = services
            .store
            .current_state_pdus(room_id)
            .await?
            .into_iter()
            .filter_map(|e| {
                let key = e.pdu.state_tuple().map(|(t, k)| (t, k.to_owned()))?;
                Some((key, e.pdu))
            })
            .collect();
        let policy = asaroton_core::policy::in_use(&current);
        let mut restored: Vec<OwnedEventId> = Vec::new();
        let mut placed = 0usize;
        let mut kept = 0usize;
        let mut events = self.one_by_one(rejected).await?;
        while let Some(ev) = events.next().await? {
            // One that was set aside has no place in the timeline.
            let (p, aside) = (&ev.pdu, ev.outlier);
            if p.is_state()
                || !p.rejected()
                || !services
                    .config
                    .allows_federation_with(p.sender().server_name())
            {
                kept += 1;
                continue;
            }
            let cited: HashMap<OwnedEventId, Pdu> = services
                .store
                .get_events(p.auth_events())
                .await?
                .into_iter()
                .map(|e| (e.pdu.event_id().to_owned(), e.pdu))
                .collect();
            let lookup = |id: &ruma::EventId| {
                cited
                    .get(id)
                    .cloned()
                    .or_else(|| current.values().find(|c| c.event_id() == id).cloned())
            };
            // An event that was set aside never got as far as the checks of its form.
            let well_formed = !aside
                || (auth::check_size_limits(p).is_ok()
                    && auth::check_state_independent(p, rules, lookup).is_ok());
            let passes = well_formed
                && p.auth_events()
                    .iter()
                    .all(|id| lookup(id).is_some_and(|cited| !cited.rejected()))
                && auth::check_against_auth_events(p, rules, lookup).is_ok()
                && auth::check_against_state(p, rules, &current).is_ok()
                // In a room with a policy server, only with its signature (not asked for
                // here: these events never got as far as being asked about).
                && policy.as_ref().is_none_or(|policy| {
                    !asaroton_core::policy::needs_signature(p.event_type(), p.state_key())
                        || policy.signed(p.raw(), rules)
                });
            if !passes {
                kept += 1;
                continue;
            }
            // A redaction still has to be applied, so it is taken in anew, like an event that
            // was set aside.
            if !aside && p.event_type() != &TimelineEventType::RoomRedaction {
                restored.push(p.event_id().to_owned());
                continue;
            }
            let Some(group) = (if aside { joined_at } else { ev.state_group }) else {
                kept += 1;
                continue;
            };
            let accepted = p.with_rejected(false);
            let event = PersistEvent {
                pdu: accepted.clone(),
                state: EventState::Existing(group),
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            };
            let persisted = services
                .persist_checked(event, rules, &current, None)
                .await?;
            services.store.forget_awaiting_auth(p.event_id()).await?;
            if !persisted.held_back {
                services.notify_room_event(&accepted, persisted.stream_ordering);
            }
            services.notify_released(&persisted);
            placed += 1;
        }
        let cleared = self.clear_rejected(&restored).await?;
        tracing::info!(%room_id, restored = cleared, placed, still_rejected = kept, "looked again at the room's rejected events");
        Ok(())
    }

    // ------------------------------------------------------------------ outbound leave

    /// `make_leave`: how `user_id` can leave the room, says `server`.
    pub(crate) async fn leave_template(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<prepare_leave_event::v1::Response> {
        let ml = prepare_leave_event::v1::Request::new(room_id.to_owned(), user_id.to_owned());
        self.client.send(server, ml).await
    }

    /// Send the leave to one resident. Only an ordinary leave should change local state.
    async fn send_remote_leave(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        server: &ServerName,
        template: prepare_leave_event::v1::Response,
        reason: Option<&str>,
    ) -> Result<Pdu> {
        let services = &self.services;
        let version = template.room_version.unwrap_or(RoomVersionId::V1);
        let rules = room_version::rules(&version)?;
        let template: Value = serde_json::from_str(template.event.get())?;
        let depth = template
            .get("depth")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let leave = PduBuilder::new(user_id.to_owned(), TimelineEventType::RoomMember)
            .room_id(room_id.to_owned())
            .state_key(user_id.as_str())
            .content(&leave_content(reason))?
            .depth(UInt::try_from(depth).unwrap_or(UInt::MAX))
            .prev_events(EventRef::from_template(template.get("prev_events")))
            .auth_events(EventRef::from_template(template.get("auth_events")))
            .build(&rules, &services.signing_key, &services.config.server_name)?;
        let pdu_json = asaroton_core::canonical::to_json_value(leave.to_federation_json());
        let sl = create_leave_event::v2::Request::new(
            room_id.to_owned(),
            leave.event_id().to_owned(),
            serde_json::value::to_raw_value(&pdu_json)?,
        );
        self.client.send(server, sl).await?;
        Ok(leave)
    }

    /// Take back the joins that ended in nothing here, where they were accepted, one server after
    /// the other: the next one may have heard of it. Not when this server is in the room after all.
    ///
    /// A server that gave no answer may not have accepted the join, and then a leave would decline
    /// the invitation of the user. So it has to show first that the user is in the room by a join
    /// from here: a leave cites the membership it ends.
    async fn withdraw_sent_joins(&self, user_id: &UserId, room_id: &RoomId, sent: Vec<SentJoin>) {
        let ours: Vec<OwnedEventId> = sent.iter().map(|sent| sent.join.clone()).collect();
        for SentJoin {
            server, accepted, ..
        } in sent
        {
            let undo = async {
                if self.we_are_in_room(room_id).await? {
                    return Ok(());
                }
                let template = self.leave_template(user_id, room_id, &server).await?;
                let event: Value = serde_json::from_str(template.event.get())?;
                let cited = EventRef::from_template(event.get("auth_events"));
                if !accepted && !cited.iter().any(|cited| ours.contains(&cited.event_id)) {
                    return Ok(());
                }
                let leave = self
                    .send_remote_leave(user_id, room_id, &server, template, None)
                    .await?;
                tracing::info!(%server, %room_id, %user_id, "took back a join that failed here");
                self.close_invite(user_id, &leave).await
            };
            if let Err(error) = undo.await {
                tracing::warn!(%server, %room_id, %user_id, %error, "could not take back a join that failed here");
            }
        }
    }

    /// Take back a join that a resident server accepted and that is refused here, or the other
    /// servers would have a member who is not in the room here. Returns the leave.
    async fn withdraw_join(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Option<Pdu> {
        let undo = async {
            let template = self.leave_template(user_id, room_id, server).await?;
            self.send_remote_leave(user_id, room_id, server, template, None)
                .await
        };
        undo.await
            .inspect_err(|error| {
                tracing::warn!(%server, %room_id, %error, "could not undo the join on the resident server");
            })
            .ok()
    }

    /// Reject an invite, withdraw a knock (or leave) in a room where we have no other members:
    /// `make_leave` / `send_leave` through one of the given servers. An invite and a knock can
    /// always be ended: when none of them takes the leave (the server is gone, or no longer
    /// counts the user as invited), it is recorded here alone.
    pub async fn leave_remote_room(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> Result<()> {
        let mut candidates = remote_via_servers(via, &self.services.config.server_name).collect();
        let mut failed = None;
        let ask = |server| self.leave_template(user_id, room_id, server);
        loop {
            let (server, template) =
                match first_answer(&mut candidates, NEXT_SERVER_AFTER, ask).await {
                    Ok(answer) => answer,
                    Err(error) => {
                        failed = most_telling(failed, error);
                        break;
                    }
                };
            let sent = self.send_remote_leave(user_id, room_id, server, template, reason);
            match sent.await {
                Ok(leave) => {
                    self.record_remote_leave(user_id, &leave).await?;
                    self.fan_out_own_event(room_id, leave.event_id(), server)
                        .await;
                    return Ok(());
                }
                Err(e) => failed = most_telling(failed, Some(e)),
            }
        }
        let error = failed.unwrap_or_else(|| Error::Rejected("leave failed".into()));
        let leave = self.leave_after_invite_or_knock(user_id, room_id, reason);
        let Some(leave) = leave.await? else {
            return Err(error);
        };
        tracing::info!(%room_id, %user_id, %error, "no server took the rejection of an invite or the withdrawal of a knock; it is recorded here only");
        self.record_remote_leave(user_id, &leave).await
    }

    /// The leave of a user who is invited to a room, or knocks on it, of which this server has
    /// nothing else.
    async fn leave_after_invite_or_knock(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        reason: Option<&str>,
    ) -> Result<Option<Pdu>> {
        let services = &self.services;
        let Some(room) = services.store.get_room(room_id).await? else {
            return Ok(None);
        };
        let rules = room_version::rules(&room.room_version)?;
        self.leave_after_membership(user_id, room_id, &rules, reason, |m| {
            matches!(m, MembershipState::Invite | MembershipState::Knock)
        })
        .await
    }

    /// The user left a room that they had joined over an invitation, without this server ever
    /// being in it: the invitation is gone too.
    async fn close_invite(&self, user_id: &UserId, leave: &Pdu) -> Result<()> {
        let member = (self.services.store)
            .get_membership(leave.room_id(), user_id)
            .await?;
        if member.is_some_and(|m| m.membership == MembershipState::Invite) {
            self.record_remote_leave(user_id, leave).await?;
        }
        Ok(())
    }

    /// Record a leave from a room we are not in as an outlier that updates membership.
    async fn record_remote_leave(&self, user_id: &UserId, leave: &Pdu) -> Result<()> {
        let services = &self.services;
        // The wake-up waits until a sync can be told about the leave's position (see
        // `wake_when_reportable`); without a stored event there is none.
        let mut at = 0;
        if services.store.room_exists(leave.room_id()).await? {
            at = self.store_membership_alone(leave, true).await?;
        }
        services.unread_may_be_lower(user_id);
        services.wake_when_reportable(
            asaroton_store::SyncStream::Events,
            at,
            vec![asaroton_service::Notification::User {
                user_id: user_id.to_owned(),
            }],
        );
        Ok(())
    }

    /// What such an event takes of other servers, for [`Self::take_in_resident_membership`].
    async fn prepare_resident_membership(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<Incoming> {
        let raw = pdu.to_federation_json_with_id(rules);
        self.prepare_incoming_pdu(origin, room_id, raw, &mut Allowance::default())
            .await
    }

    /// Take in a membership event that another server hands us as a resident server
    /// (`send_join`, `send_knock`, `send_leave`). Only an event that takes effect may go on to
    /// be answered and passed to the other servers in the room. One that passes its own auth
    /// events but fails against the room's current state is soft-failed and stays stored, but
    /// answering it would give its sender the room's state at whatever point it chose as prev
    /// events (before an invite was withdrawn, say), and passing it on would carry a
    /// membership the room does not allow to every other server (tracker #439). The same holds
    /// for such an event that was already here (sent before over `/send`, or a second time).
    async fn take_in_resident_membership(
        &self,
        origin: &ServerName,
        incoming: Incoming,
        pdu: &Pdu,
    ) -> Result<()> {
        const SOFT_FAILED: &str = "membership event fails against the room's current state";
        let room_id = pdu.room_id();
        let (_, outcome) = self.take_in_prepared(origin, incoming).await?;
        let soft_failed = match outcome {
            Outcome::Accepted => return Ok(()),
            Outcome::Rejected(reason) => return Err(Error::Rejected(reason)),
            Outcome::SoftFailed => true,
            Outcome::AlreadyKnown => match self.services.store.get_event(pdu.event_id()).await? {
                Some(known) if known.pdu.rejected() => {
                    return Err(Error::Rejected(
                        "membership event was rejected before".into(),
                    ));
                }
                Some(known) => known.soft_failed || !self.still_holds(room_id, pdu).await?,
                None => false,
            },
        };
        if soft_failed {
            tracing::info!(%origin, %room_id, event_id = %pdu.event_id(), "refused a membership event that fails against the room's current state");
            return Err(Error::Rejected(SOFT_FAILED.into()));
        }
        Ok(())
    }

    /// Whether the membership that `pdu` gave its user is the one they have now. One that comes a
    /// second time is answered as the first time only then.
    async fn still_holds(&self, room_id: &RoomId, pdu: &Pdu) -> Result<bool> {
        let Some(user) = pdu.state_key().and_then(|k| <&UserId>::try_from(k).ok()) else {
            return Ok(false);
        };
        let content: Value = serde_json::from_str(pdu.content().get())?;
        let ctx = self.services.room_context(room_id, &[user]).await?;
        let now = ctx.membership(user)?;
        let given = content["membership"].as_str();
        // A knock has not lapsed because it was answered in the meantime.
        let answered = given == Some("knock")
            && matches!(now, Some(MembershipState::Invite | MembershipState::Join));
        Ok(answered || given == now.as_ref().map(MembershipState::as_str))
    }

    /// After a membership event of ours was accepted by a resident server, tell the other
    /// servers in the room about it (resident servers do not forward it for us).
    async fn fan_out_own_event(
        &self,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        resident: &ServerName,
    ) {
        let Ok(servers) = self.services.remote_servers_in_room(room_id).await else {
            return;
        };
        let servers: Vec<OwnedServerName> = servers.into_iter().filter(|s| s != resident).collect();
        if !servers.is_empty() {
            self.self_arc().queue_pdu(servers, event_id).await;
        }
    }

    // ------------------------------------------------------------------ knocking

    /// Knock on a remote room through one of `via`: `make_knock`, sign, `send_knock`, then
    /// record the knock and the stripped state locally.
    pub async fn knock_remote_room(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        via: &[OwnedServerName],
        reason: Option<&str>,
    ) -> Result<()> {
        use ruma::api::federation::membership::{create_knock_event, prepare_knock_event};
        let services = &self.services;
        services.check_room_admission(room_id).await?;
        let mut failed = None;
        let mut candidates = remote_via_servers(via, &services.config.server_name).collect();
        let make_knock = |server| {
            let mut mk =
                prepare_knock_event::v1::Request::new(room_id.to_owned(), user_id.to_owned());
            mk.ver = asaroton_core::SUPPORTED_ROOM_VERSIONS.to_vec();
            self.client.send(server, mk)
        };
        loop {
            let (server, mk_resp) =
                match first_answer(&mut candidates, NEXT_SERVER_AFTER, make_knock).await {
                    Ok(answer) => answer,
                    Err(error) => {
                        return Err(most_telling(failed, error)
                            .unwrap_or_else(|| Error::Rejected("knock failed".into())));
                    }
                };
            let version = mk_resp.room_version;
            if let Err(e) = self.check_room_version(room_id, &version).await {
                failed = most_telling(failed, Some(e));
                continue;
            }
            let rules = room_version::rules(&version)?;
            let template: Value = serde_json::from_str(mk_resp.event.get())?;
            let depth = template
                .get("depth")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let mut content = services
                .member_content_for(user_id, "knock", reason)
                .await?;
            content["membership"] = json!("knock");
            let knock = PduBuilder::new(user_id.to_owned(), TimelineEventType::RoomMember)
                .room_id(room_id.to_owned())
                .state_key(user_id.as_str())
                .content(&content)?
                .depth(UInt::try_from(depth).unwrap_or(UInt::MAX))
                .prev_events(EventRef::from_template(template.get("prev_events")))
                .auth_events(EventRef::from_template(template.get("auth_events")))
                .build(&rules, &services.signing_key, &services.config.server_name)?;
            let pdu_json = asaroton_core::canonical::to_json_value(knock.to_federation_json());
            let sk = create_knock_event::v1::Request::new(
                room_id.to_owned(),
                knock.event_id().to_owned(),
                serde_json::value::to_raw_value(&pdu_json)?,
            );
            match self.client.send(server, sk).await {
                Ok(resp) => {
                    // As for an invitation: not while a join of the room is being stored.
                    let _guard = services.lock_room(room_id).await;
                    if let Err(e) = self.check_room_version(room_id, &version).await {
                        failed = most_telling(failed, Some(e));
                        continue;
                    }
                    services
                        .register_room_version(RoomInfo {
                            room_id: room_id.to_owned(),
                            room_version: version.clone(),
                            creator: None,
                            is_public: false,
                            created_ts: now_ts(),
                        })
                        .await?;
                    let participating = self.we_are_in_room(room_id).await?;
                    let at = self.store_membership_alone(&knock, !participating).await?;
                    let stripped = asaroton_service::sync::received_stripped_state(
                        resp.knock_room_state
                            .iter()
                            .filter_map(|s| serde_json::to_value(s).ok())
                            .collect(),
                    );
                    services
                        .store
                        .set_invite_state(room_id, user_id, &stripped, Some(server))
                        .await?;
                    services.wake_when_reportable(
                        asaroton_store::SyncStream::Events,
                        at,
                        vec![asaroton_service::Notification::User {
                            user_id: user_id.to_owned(),
                        }],
                    );
                    self.fan_out_own_event(room_id, knock.event_id(), server)
                        .await;
                    return Ok(());
                }
                Err(e) => failed = most_telling(failed, Some(e)),
            }
        }
    }

    /// `make_knock`: a knock template for a remote user.
    pub async fn make_knock(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
        versions: &[RoomVersionId],
    ) -> Result<(RoomVersionId, Value)> {
        let services = &self.services;
        if user_id.server_name() != origin {
            return Err(Error::Rejected(
                "user is not on the requesting server".into(),
            ));
        }
        let room = self.room_to_enter(room_id).await?;
        if !versions.is_empty() && !versions.contains(&room.room_version) {
            return Err(Error::IncompatibleRoomVersion {
                room_version: room.room_version,
                message: "The joining homeserver cannot use this room version.",
            });
        }
        let mut ctx = services.room_context(room_id, &[user_id]).await?;
        if !ctx.rules.authorization.knocking {
            return Err(Error::Rejected(
                "this room version does not support knocking".into(),
            ));
        }
        let join_rule = ctx
            .get(StateEventType::RoomJoinRules, "")?
            .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
            .and_then(|v| {
                v.get("join_rule")
                    .and_then(|j| j.as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "invite".to_owned());
        if !matches!(join_rule.as_str(), "knock" | "knock_restricted") {
            return Err(Error::Rejected("this room does not allow knocking".into()));
        }
        match ctx.membership(user_id)? {
            Some(MembershipState::Ban) => return Err(Error::Rejected("user is banned".into())),
            Some(MembershipState::Join) => {
                return Err(Error::Rejected("user is already in the room".into()));
            }
            _ => {}
        }
        let content = json!({ "membership": "knock" });
        let template = self.member_template(&mut ctx, user_id, &content).await?;
        Ok((room.room_version, template))
    }

    /// `send_knock`: accept a signed knock and return the stripped room state.
    pub async fn send_knock(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        raw: CanonicalJsonObject,
    ) -> Result<Vec<Value>> {
        let services = &self.services;
        let room = self.room_to_enter(room_id).await?;
        let rules = room_version::rules(&room.room_version)?;
        let pdu = self
            .parse_and_verify_from(origin, raw, &rules, "send_knock", Some(&room.room_version))
            .await?;
        let membership = serde_json::from_str::<Value>(pdu.content().get())
            .ok()
            .and_then(|c| {
                c.get("membership")
                    .and_then(|m| m.as_str())
                    .map(str::to_owned)
            });
        if pdu.event_type() != &TimelineEventType::RoomMember
            || membership.as_deref() != Some("knock")
            || pdu.state_key() != Some(pdu.sender().as_str())
            || pdu.sender().server_name() != origin
            || pdu.room_id() != room_id
        {
            return Err(Error::Rejected("not a knock event".into()));
        }
        let pdu = self
            .policy_sign_for_resident_endpoint(origin, room_id, pdu, &rules)
            .await?;
        let incoming = self
            .prepare_resident_membership(origin, room_id, &pdu, &rules)
            .await?;
        self.take_in_resident_membership(origin, incoming, &pdu)
            .await?;
        // Like the reference implementation, the resident server sends the accepted event to
        // the other servers on the origin's behalf (the origin itself already has it).
        self.fan_out_own_event(room_id, pdu.event_id(), origin)
            .await;
        services
            .stripped_state_full(room_id)
            .await
            .map_err(Into::into)
    }

    // ------------------------------------------------------------------ outbound invite

    /// Send an invite event to the invitee's server; returns the event with their signature.
    pub async fn send_invite(
        &self,
        pdu: &Pdu,
        room_version: &RoomVersionId,
        stripped_state: Vec<Value>,
    ) -> Result<Pdu> {
        let rules = room_version::rules(room_version)?;
        let invitee = pdu
            .state_key()
            .and_then(|k| OwnedUserId::try_from(k).ok())
            .ok_or_else(|| Error::Protocol("invite without state_key".into()))?;
        let server = invitee.server_name();
        let pdu_json = asaroton_core::canonical::to_json_value(pdu.to_federation_json());
        let req = create_invite::v2::Request::new(
            pdu.room_id().to_owned(),
            pdu.event_id().to_owned(),
            room_version.clone(),
            serde_json::value::to_raw_value(&pdu_json)?,
            stripped_state
                .iter()
                .filter_map(|v| serde_json::value::to_raw_value(v).ok())
                .map(|raw| {
                    ruma::serde::Raw::<ruma::events::AnyStrippedStateEvent>::from_json(raw).into()
                })
                .collect(),
        );
        let obj = match self.client.send(server, req).await {
            Ok(resp) => crate::receive::event_object(resp.event.get())?,
            Err(refusal) if falls_back_to_v1_invite(room_version, &refusal) => {
                tracing::debug!(%server, error = %refusal, "retrying an invite over version 1 of the API");
                match self
                    .send_invite_v1(server, pdu_json, pdu, stripped_state)
                    .await
                {
                    Ok(event) => event,
                    // No such endpoint: what it said to version 2 is the server's answer.
                    Err(Error::RemoteError {
                        status: http::StatusCode::NOT_FOUND,
                        ..
                    }) => return Err(refusal),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        let signed = self
            .parse_and_verify_from(server, obj, &rules, "invite_response", Some(room_version))
            .await?;
        if signed.event_id() != pdu.event_id() {
            return Err(Error::Protocol(
                "invitee server returned a different event".into(),
            ));
        }
        Ok(signed)
    }

    /// `PUT /v1/invite`, for servers without version 2 of it: the request is the event alone,
    /// with the room's state in `unsigned`, and the answer is `[200, {"event": …}]`. Returns
    /// the event as that server signed it, unchecked. Not in ruma: its type for this request
    /// has only some of an event's fields (no hashes, no signatures).
    async fn send_invite_v1(
        &self,
        server: &ServerName,
        mut event: Value,
        pdu: &Pdu,
        stripped_state: Vec<Value>,
    ) -> Result<CanonicalJsonObject> {
        let encoded = |id: &str| utf8_percent_encode(id, NON_ALPHANUMERIC).to_string();
        let path = format!(
            "/_matrix/federation/v1/invite/{}/{}",
            encoded(pdu.room_id().as_str()),
            encoded(pdu.event_id().as_str())
        );
        event["unsigned"]["invite_room_state"] = Value::Array(stripped_state);
        let mut answer = self
            .client
            .send_signed_json(server, http::Method::PUT, &path, Some(&event))
            .await?;
        let mut signed = answer
            .get_mut(1)
            .and_then(|body| body.get_mut("event"))
            .map(Value::take)
            .ok_or_else(|| Error::Protocol(format!("{server}: no event in the invite answer")))
            .and_then(|event| Ok(asaroton_core::canonical::from_json_value(event)?))?;
        // Ours had none; the room's state does not belong in the event we keep.
        signed.remove("unsigned");
        Ok(signed)
    }

    // ------------------------------------------------------------------ serving peers

    /// `GET /make_join`: a join template for a remote user.
    pub async fn make_join(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
        versions: &[RoomVersionId],
    ) -> Result<(RoomVersionId, Value)> {
        let services = &self.services;
        if user_id.server_name() != origin {
            return Err(Error::Rejected(
                "user is not on the requesting server".into(),
            ));
        }
        services.check_federation_members(room_id).await?;
        let room = self.room_to_enter(room_id).await?;
        if !versions.is_empty() && !versions.contains(&room.room_version) {
            return Err(Error::IncompatibleRoomVersion {
                room_version: room.room_version,
                message: "The joining homeserver cannot use this room version.",
            });
        }
        let mut ctx = services.room_context(room_id, &[user_id]).await?;
        let mut content = json!({ "membership": "join" });
        match self.join_admission(&ctx, user_id).await? {
            JoinAdmission::Banned => return Err(Error::Rejected("user is banned".into())),
            JoinAdmission::Free => {}
            JoinAdmission::Vouched => {
                // Vouch with a local member that can invite.
                let authoriser = services.find_join_authoriser(&mut ctx).await?;
                let authoriser = authoriser.ok_or_else(nobody_can_vouch)?;
                content["join_authorised_via_users_server"] = json!(authoriser);
            }
            JoinAdmission::NotQualified => return Err(not_qualified()),
            JoinAdmission::CannotTell => return Err(cannot_tell()),
            JoinAdmission::NotInvited => {
                return Err(Error::Rejected("you are not invited to this room".into()));
            }
        }
        let template = self.member_template(&mut ctx, user_id, &content).await?;
        Ok((room.room_version, template))
    }

    /// `PUT /send_join`: accept a remote user's join. With `omit_members` (Matrix v1.6, "faster
    /// joins") the answer leaves out the memberships the joining server can fetch later: see
    /// [`PartialJoinState`](crate::for_servers::PartialJoinState). The state comes with its place,
    /// for as long as it is kept.
    pub async fn send_join(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        raw: CanonicalJsonObject,
        omit_members: bool,
    ) -> Result<(create_join_event::v2::RoomState, StatePlace)> {
        let services = &self.services;
        services.check_federation_members(room_id).await?;
        let room = self.room_to_enter(room_id).await?;
        let rules = room_version::rules(&room.room_version)?;
        // Restricted joins: a join we authorised must carry our signature too, so add it
        // before the signature check that requires it. Only where make_join would have
        // vouched for the joiner: the auth rules check the named user's power, not whether
        // the joiner is in a room the join rule allows, so a server that skipped make_join
        // could otherwise name one of our users and be let in. Unsigned, such a join fails
        // the auth rules.
        let mut raw_signed = raw;
        let authoriser = raw_signed
            .get("content")
            .and_then(|c| c.as_object())
            .and_then(|c| c.get("join_authorised_via_users_server"))
            .and_then(|v| v.as_str())
            .and_then(|u| OwnedUserId::try_from(u).ok())
            .filter(|u| services.is_local(u));
        let joiner = raw_signed
            .get("sender")
            .and_then(|v| v.as_str())
            .and_then(|u| OwnedUserId::try_from(u).ok());
        let vouched = authoriser.is_some();
        if let Some(authoriser) = authoriser {
            let mut ctx = services.room_context(room_id, &[]).await?;
            let admission = match &joiner {
                Some(joiner) => {
                    services.look_up_members(&mut ctx, &[joiner]).await?;
                    self.join_admission(&ctx, joiner).await?
                }
                None => JoinAdmission::NotQualified,
            };
            let refusal = match admission {
                JoinAdmission::Free => None,
                // The room may have changed since we named this user.
                JoinAdmission::Vouched => {
                    let can = services.can_authorise_joins(&mut ctx, &authoriser).await?;
                    (!can).then(nobody_can_vouch)
                }
                JoinAdmission::CannotTell => Some(cannot_tell()),
                _ => Some(not_qualified()),
            };
            if let Some(refusal) = refusal {
                tracing::info!(%origin, %room_id, %refusal, "refused to vouch for a join that names a local user");
                return Err(refusal);
            }
        }
        if vouched {
            services.signing_key.sign_event(
                &services.config.server_name,
                &mut raw_signed,
                &rules,
            )?;
        }
        let pdu = self
            .parse_and_verify_from(
                origin,
                raw_signed.clone(),
                &rules,
                "send_join",
                Some(&room.room_version),
            )
            .await?;
        if pdu.event_type() != &TimelineEventType::RoomMember
            || pdu.state_key() != Some(pdu.sender().as_str())
            || pdu.sender().server_name() != origin
            || pdu.room_id() != room_id
        {
            return Err(Error::Rejected("not a valid join event".into()));
        }
        let pdu = self
            .policy_sign_for_resident_endpoint(origin, room_id, pdu, &rules)
            .await?;

        // The join is made when its answer can be given.
        let mut incoming = self
            .prepare_resident_membership(origin, room_id, &pdu, &rules)
            .await?;
        incoming.will_wait();
        let place = services
            .state_place_for_join_of(room_id, origin, omit_members)
            .await?;
        self.joins_through_us(&pdu, &rules).await?;
        self.take_in_resident_membership(origin, incoming, &pdu)
            .await?;
        self.fan_out_own_event(room_id, pdu.event_id(), origin)
            .await;

        // Respond with the state and auth chain *before* the join: its state group's parent. A join
        // with several prev events that an earlier version stored has none; there it is the join's
        // own group without the join. Never the room's current state, which can be of any time
        // after the join.
        let group = match services.store.state_group_before(pdu.event_id()).await? {
            Some(group) => Some(group),
            None => (services.store.get_event(pdu.event_id()).await?).and_then(|e| e.state_group),
        };
        let Some(group) = group else {
            return Err(Error::Rejected("the state at the join is not known".into()));
        };
        let ids: Vec<OwnedEventId> = (services.store.state_at_group(group).await?)
            .into_iter()
            .map(|e| e.event_id)
            .filter(|id| id != pdu.event_id())
            .collect();
        let mut out = create_join_event::v2::RoomState::new();
        let state_ids = if omit_members {
            let state = self.partial_join_state(&ids, pdu.sender()).await?;
            out.members_omitted = true;
            out.servers_in_room = Some(state.servers.into_iter().collect());
            let events = state.events.iter();
            out.state = (events.clone())
                .filter_map(|e| event_for_servers(&e.pdu, &rules))
                .collect();
            events.map(|e| e.event_id().to_owned()).collect()
        } else {
            out.state = self.events_for_servers(&ids, &rules).await?;
            ids
        };
        // The auth chain of what is returned and of the join itself, whose auth events may
        // include a membership that is not in the state (an omitted one, or an invite replaced
        // since). What is in `state` already may be left out only with `omit_members`; servers
        // that do not ask for that may look for an auth event in `auth_chain` alone.
        let mut seeds: Vec<OwnedEventId> = state_ids;
        seeds.push(pdu.event_id().to_owned());
        let mut chain_ids = services.store.auth_chain(&seeds).await?;
        if omit_members {
            seeds.pop();
            let given: HashSet<OwnedEventId> = seeds.into_iter().collect();
            chain_ids.retain(|id| !given.contains(id));
        }
        out.auth_chain = self
            .chain_for_servers(room_id, "send_join", &chain_ids, &rules)
            .await?;
        out.event = event_for_servers(&pdu, &rules);
        if let Some(servers) = &out.servers_in_room {
            tracing::info!(%origin, %room_id, state = out.state.len(), auth_chain = out.auth_chain.len(), servers = servers.len(), "send_join answered with partial state");
        }
        Ok((out, place))
    }

    /// `GET /make_leave`.
    pub async fn make_leave(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<(RoomVersionId, Value)> {
        let services = &self.services;
        if user_id.server_name() != origin {
            return Err(Error::Rejected(
                "user is not on the requesting server".into(),
            ));
        }
        let room = services.store.get_room(room_id).await?.ok_or_else(|| {
            Error::Rejected("This homeserver has no local record of the room.".into())
        })?;
        let mut ctx = services.room_context(room_id, &[user_id]).await?;
        let may_leave = match ctx.membership(user_id)? {
            Some(MembershipState::Join) => self.we_are_in_room(room_id).await?,
            // Also after the last of our users left: whom they invited can decline.
            Some(MembershipState::Invite | MembershipState::Knock) => true,
            _ => false,
        };
        if !may_leave {
            return Err(Error::Rejected("user is not in the room".into()));
        }
        let content = json!({ "membership": "leave" });
        let template = self.member_template(&mut ctx, user_id, &content).await?;
        Ok((room.room_version, template))
    }

    /// `PUT /send_leave`.
    pub async fn send_leave(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        raw: CanonicalJsonObject,
    ) -> Result<()> {
        let room = self
            .services
            .store
            .get_room(room_id)
            .await?
            .ok_or_else(|| {
                Error::Rejected("This homeserver has no local record of the room.".into())
            })?;
        let rules = room_version::rules(&room.room_version)?;
        let pdu = self
            .parse_and_verify_from(origin, raw, &rules, "send_leave", Some(&room.room_version))
            .await?;
        // Everything that needs no one else before the room's policy server is asked (tracker
        // #154): an event for another room than the one named got that far.
        if pdu.event_type() != &TimelineEventType::RoomMember
            || pdu.sender().server_name() != origin
            || pdu.room_id() != room_id
        {
            return Err(Error::Rejected("not a valid leave event".into()));
        }
        let pdu = self
            .policy_sign_for_resident_endpoint(origin, room_id, pdu, &rules)
            .await?;
        let incoming = self
            .prepare_resident_membership(origin, room_id, &pdu, &rules)
            .await?;
        self.take_in_resident_membership(origin, incoming, &pdu)
            .await?;
        // Like the reference implementation, the resident server sends the accepted event to
        // the other servers on the origin's behalf (the origin itself already has it).
        self.fan_out_own_event(room_id, pdu.event_id(), origin)
            .await;
        Ok(())
    }

    /// `PUT /v1/invite`: [`Self::receive_invite`] for the older form of the request, which is
    /// the event alone. The state that describes the room is in its `unsigned`, and the room's
    /// version is not given: it is 1 or 2 (see [`v1_invite_room_version`]).
    pub async fn receive_invite_v1(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        mut raw: CanonicalJsonObject,
    ) -> Result<CanonicalJsonObject> {
        // Not part of what is signed, checked and kept; the answer has it again, as it came.
        let unsigned = raw.remove("unsigned");
        let stripped_state: Option<Vec<Value>> = unsigned
            .as_ref()
            .and_then(|u| u.as_object()?.get("invite_room_state")?.as_array())
            .map(|state| state.iter().cloned().map(Value::from).collect());
        let version = v1_invite_room_version(
            self.services.certain_room_version(room_id).await?,
            stripped_state.as_deref().unwrap_or_default(),
        )?;
        let mut signed = self
            .receive_invite(origin, room_id, &version, raw, stripped_state)
            .await?;
        if let Some(unsigned) = unsigned {
            signed.insert("unsigned".into(), unsigned);
        }
        Ok(signed)
    }

    /// `PUT /v2/invite`: a remote server invites one of our users.
    pub async fn receive_invite(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        room_version: &RoomVersionId,
        raw: CanonicalJsonObject,
        stripped_state: Option<Vec<Value>>,
    ) -> Result<CanonicalJsonObject> {
        let services = &self.services;
        let rules =
            room_version::rules(room_version).map_err(|_| Error::IncompatibleRoomVersion {
                room_version: room_version.clone(),
                message: "This homeserver cannot use this room version.",
            })?;
        let pdu = self
            .parse_and_verify_from(origin, raw.clone(), &rules, "invite", Some(room_version))
            .await?;
        let invitee = pdu
            .state_key()
            .and_then(|k| OwnedUserId::try_from(k).ok())
            .ok_or_else(|| Error::Rejected("invite without state_key".into()))?;
        if pdu.event_type() != &TimelineEventType::RoomMember
            || !services.is_local(&invitee)
            || pdu.sender().server_name() != origin
            || pdu.room_id() != room_id
        {
            return Err(Error::Rejected(
                "not a valid invite for a local user".into(),
            ));
        }
        let content: Value = serde_json::from_str(pdu.content().get())?;
        if content.get("membership").and_then(|m| m.as_str()) != Some("invite") {
            return Err(Error::Rejected("not an invite".into()));
        }
        self.check_room_version(room_id, room_version).await?;
        let stripped_state = stripped_state.map(asaroton_service::sync::received_stripped_state);
        // Rooms identified by their create event: the invite must prove which room it is.
        if rules.room_id_format == ruma::room_version_rules::RoomIdFormatVersion::V2
            && let Some(stripped) = &stripped_state
        {
            let create_ok = stripped.iter().any(|e| {
                e.get("type").and_then(Value::as_str) == Some("m.room.create")
                    && e.get("event_id")
                        .and_then(Value::as_str)
                        .is_none_or(|id| id.strip_prefix('$') == room_id.as_str().strip_prefix('!'))
            });
            if !create_ok {
                // MSC4311 made this M_MISSING_PARAM and Complement tests for that. Since v1.18
                // the specification prefers M_INVALID_PARAM, but does not mandate a code, and
                // the inviting server has to treat both alike.
                return Err(asaroton_service::Error::custom(
                    "M_MISSING_PARAM",
                    http::StatusCode::BAD_REQUEST,
                    "invite_room_state must include the room's m.room.create event",
                )
                .into());
            }
        }
        let known = match services.store.get_user(&invitee).await? {
            Some(account) => !account.is_deactivated,
            None => services
                .query_appservice_user(&invitee)
                .await
                .unwrap_or(false),
        };
        if !known {
            return Err(Error::Rejected(
                "This homeserver has no local record of that account.".into(),
            ));
        }

        // Sign and store as an outlier that sets the invitee's membership. The inviter gets its
        // event back; what is kept here is the event as it was verified, so without the content
        // if that did not match its hash.
        let sign = |mut event: CanonicalJsonObject| {
            services
                .signing_key
                .sign_event(&services.config.server_name, &mut event, &rules)
                .map(|()| event)
        };
        let signed = sign(raw)?;
        let pdu = Pdu::from_canonical(sign(pdu.to_federation_json())?, &rules)?;
        let decision = services.invite_decision(&invitee, pdu.sender()).await?;
        if let Some(errcode) = decision.errcode() {
            return Err(asaroton_service::Error::custom(
                errcode,
                http::StatusCode::FORBIDDEN,
                "The invitee does not accept invites from you.",
            )
            .into());
        }
        // The inviter sees success; the invitee never sees the invite.
        if decision == asaroton_service::invite_filter::InviteDecision::Ignore {
            return Ok(signed);
        }
        // A join of the room that is being stored holds this, and what version the room has is
        // certain when it is done. So it is looked at again.
        let _guard = services.lock_room(room_id).await;
        self.check_room_version(room_id, room_version).await?;
        services
            .register_room_version(RoomInfo {
                room_id: room_id.to_owned(),
                room_version: room_version.clone(),
                creator: None,
                is_public: false,
                created_ts: now_ts(),
            })
            .await?;
        // Only let the invite drive current state if we are not already participating.
        let participating = self.we_are_in_room(room_id).await?;
        tracing::info!(%room_id, invitee = %invitee, participating, "federation invite received");
        let at = self.store_membership_alone(&pdu, !participating).await?;
        services
            .store
            .set_invite_state(room_id, &invitee, &stripped_state.unwrap_or_default(), None)
            .await?;
        // The invitation's number is what the invited user's sync goes by: the wake-up waits
        // until a sync can be told about it.
        // The push worker hears of it as of any event of the room, and wakes the invitee's
        // pushers (`.m.rule.invite_for_me`).
        services.wake_when_reportable(
            asaroton_store::SyncStream::Events,
            at,
            vec![
                asaroton_service::Notification::User {
                    user_id: invitee.clone(),
                },
                asaroton_service::Notification::RoomEvent {
                    room_id: room_id.to_owned(),
                    stream_ordering: at,
                    push: true,
                },
            ],
        );
        Ok(signed)
    }

    /// A room that somebody on another server wants to enter through us. For one that we are not
    /// in, they have to go to another server.
    async fn room_to_enter(&self, room_id: &RoomId) -> Result<RoomInfo> {
        if let Some(room) = self.services.store.get_room(room_id).await?
            && self.we_are_in_room(room_id).await?
        {
            return Ok(room);
        }
        Err(asaroton_service::Error::not_found("This server is not in the room.").into())
    }

    /// How `user` may join, as the resident server sees it: what `make_join` answers, and
    /// whether `send_join` may add our signature to a join that names one of our users.
    async fn join_admission(
        &self,
        ctx: &asaroton_service::rooms::pipeline::RoomContext,
        user: &UserId,
    ) -> Result<JoinAdmission> {
        match ctx.membership(user)? {
            Some(MembershipState::Ban) => return Ok(JoinAdmission::Banned),
            Some(MembershipState::Join | MembershipState::Invite) => {
                return Ok(JoinAdmission::Free);
            }
            _ => {}
        }
        let join_rule = ctx
            .get(StateEventType::RoomJoinRules, "")?
            .and_then(|p| serde_json::from_str::<Value>(p.content().get()).ok())
            .and_then(|v| {
                v.get("join_rule")
                    .and_then(|j| j.as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "invite".into());
        Ok(match join_rule.as_str() {
            "public" => JoinAdmission::Free,
            "restricted" | "knock_restricted" => {
                match self.services.satisfies_restricted_allow(ctx, user).await? {
                    Some(true) => JoinAdmission::Vouched,
                    Some(false) => JoinAdmission::NotQualified,
                    None => JoinAdmission::CannotTell,
                }
            }
            _ => JoinAdmission::NotInvited,
        })
    }

    /// The unsigned template of a membership event of `user_id` (as `make_join`, `make_leave`
    /// and `make_knock` give it), built on the current state: prev events, auth events, depth and
    /// content filled in.
    async fn member_template(
        &self,
        ctx: &mut asaroton_service::rooms::pipeline::RoomContext,
        user_id: &UserId,
        content: &Value,
    ) -> Result<Value> {
        let services = &self.services;
        // At most the largest integer canonical JSON holds: past it the template would be no
        // valid event (tracker #154), as an event the room's depth had reached there.
        let depth = ctx.next_depth.min(u64::from(UInt::MAX));
        let content_obj = asaroton_core::canonical::from_json_value(content.clone())?;
        let member = &TimelineEventType::RoomMember;
        let auth_events = services
            .select_auth_events(ctx, member, user_id, Some(user_id.as_str()), &content_obj)
            .await?;
        Ok(json!({
            "type": "m.room.member",
            "sender": user_id,
            "state_key": user_id,
            "room_id": ctx.room_id,
            "content": content,
            "origin": services.config.server_name,
            "origin_server_ts": now_ts(),
            "depth": depth,
            "prev_events": event_refs(&ctx.prev_refs, &ctx.rules),
            "auth_events": event_refs(&auth_events, &ctx.rules),
        }))
    }
}

fn not_qualified() -> Error {
    Error::Rejected("user does not satisfy the restricted join rule".into())
}

/// Another server may be in the rooms that the join rule names.
fn cannot_tell() -> Error {
    asaroton_service::Error::matrix(
        ruma::api::error::ErrorKind::UnableToAuthorizeJoin,
        http::StatusCode::BAD_REQUEST,
        "This server cannot tell whether the user satisfies the restricted join rule.",
    )
    .into()
}

/// Another server may have a user who can.
fn nobody_can_vouch() -> Error {
    asaroton_service::Error::matrix(
        ruma::api::error::ErrorKind::UnableToGrantJoin,
        http::StatusCode::BAD_REQUEST,
        "No user of this server can authorise this join.",
    )
    .into()
}

/// Whether an invite that `error` refused goes out again over version 1 of the API: the spec
/// has us do so after a 400 or 404, for the room versions that API is for.
fn falls_back_to_v1_invite(room_version: &RoomVersionId, error: &Error) -> bool {
    matches!(room_version, RoomVersionId::V1 | RoomVersionId::V2)
        && matches!(
            error,
            Error::RemoteError {
                status: http::StatusCode::BAD_REQUEST | http::StatusCode::NOT_FOUND,
                ..
            }
        )
}

/// The version of the room that a v1 invite is for. The request does not give one; the spec
/// has us assume that it is 1 or 2. Which of them: the `known` one, if this server is sure of
/// it, or else what the create event in the invite's state says, or else 1, until a join tells
/// (see `Services::register_room_version`). A room that is known to be newer is refused: its
/// events have another form, and in version 1 and 2 the sender chooses an event's ID.
fn v1_invite_room_version(
    known: Option<RoomVersionId>,
    stripped_state: &[Value],
) -> Result<RoomVersionId> {
    let version = known.unwrap_or_else(|| {
        stripped_state
            .iter()
            .find(|e| e.get("type").and_then(Value::as_str) == Some("m.room.create"))
            .and_then(|create| create.get("content")?.get("room_version")?.as_str())
            .and_then(|version| RoomVersionId::try_from(version).ok())
            .unwrap_or(RoomVersionId::V1)
    });
    match version {
        RoomVersionId::V1 | RoomVersionId::V2 => Ok(version),
        newer => Err(Error::IncompatibleRoomVersion {
            room_version: newer,
            message: "Version 1 of the invite API is for rooms of version 1 and 2.",
        }),
    }
}

/// Extension used above: the federation JSON with `event_id` included for room versions 1-2.
pub trait PduFederationJson {
    fn to_federation_json_with_id(&self, rules: &RoomVersionRules) -> CanonicalJsonObject;
}

impl PduFederationJson for Pdu {
    fn to_federation_json_with_id(&self, rules: &RoomVersionRules) -> CanonicalJsonObject {
        let mut obj = self.to_federation_json();
        if rules.event_id_format == ruma::room_version_rules::EventIdFormatVersion::V1 {
            obj.insert(
                "event_id".into(),
                CanonicalJsonValue::String(self.event_id().to_string()),
            );
        }
        obj
    }
}

/// [`auth_order`] for events.
pub(crate) fn auth_events_first(events: Vec<Pdu>) -> Vec<Pdu> {
    auth_order(
        events,
        |p| p.event_id().to_string(),
        |p| p.auth_events().iter().map(ToString::to_string).collect(),
        |p| u64::from(p.depth()),
    )
}

/// Orders events so that each comes after the auth events it cites among them (Kahn's
/// algorithm), ties by depth and then ID. A sort by the wire depth alone can put an auth event
/// after an event citing it, and that event would then not inherit the auth event's rejection
/// (tracker #99). Events in a cycle, which no valid chain has, follow at the end in depth order.
pub(crate) fn auth_order<T>(
    items: Vec<T>,
    id: impl Fn(&T) -> String,
    auths: impl Fn(&T) -> Vec<String>,
    depth: impl Fn(&T) -> u64,
) -> Vec<T> {
    use std::collections::{BTreeSet, HashMap};
    let ids: Vec<String> = items.iter().map(&id).collect();
    let depths: Vec<u64> = items.iter().map(&depth).collect();
    let index: HashMap<&str, usize> = ids
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i))
        .collect();
    let n = items.len();
    let mut pending = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, item) in items.iter().enumerate() {
        let mut cited = HashSet::new();
        for a in auths(item) {
            if let Some(&j) = index.get(a.as_str())
                && j != i
                && cited.insert(j)
            {
                pending[i] += 1;
                dependents[j].push(i);
            }
        }
    }
    let mut ready: BTreeSet<(u64, &str, usize)> = (0..n)
        .filter(|&i| pending[i] == 0)
        .map(|i| (depths[i], ids[i].as_str(), i))
        .collect();
    let mut order = Vec::with_capacity(n);
    let mut placed = vec![false; n];
    while let Some((_, _, i)) = ready.pop_first() {
        order.push(i);
        placed[i] = true;
        for &d in &dependents[i] {
            pending[d] -= 1;
            if pending[d] == 0 {
                ready.insert((depths[d], ids[d].as_str(), d));
            }
        }
    }
    let mut rest: Vec<usize> = (0..n).filter(|&i| !placed[i]).collect();
    rest.sort_by_key(|&i| (depths[i], ids[i].as_str()));
    order.extend(rest);
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| slots[i].take()).collect()
}

#[cfg(test)]
pub(crate) mod resident_tests;

#[cfg(test)]
pub(crate) mod asking_tests;

#[cfg(test)]
mod shown_state_tests;

#[cfg(test)]
mod invite_v1_tests {
    use super::{falls_back_to_v1_invite, v1_invite_room_version};
    use crate::Error;
    use http::StatusCode;
    use ruma::{RoomVersionId, owned_server_name};
    use serde_json::{Value, json};

    fn create(content: &Value) -> Vec<Value> {
        vec![
            json!({ "type": "m.room.name", "content": { "room_version": "6" } }),
            json!({ "type": "m.room.create", "content": content }),
        ]
    }

    #[test]
    fn a_v1_invite_is_for_a_room_of_version_1_or_2() {
        let version = |known: Option<RoomVersionId>, state: &[Value]| {
            v1_invite_room_version(known, state).map_err(|e| match e {
                Error::IncompatibleRoomVersion { room_version, .. } => room_version,
                other => panic!("{other}"),
            })
        };
        let (one, two, eleven) = (RoomVersionId::V1, RoomVersionId::V2, RoomVersionId::V11);
        assert_eq!(version(None, &[]), Ok(one.clone()));
        // A create event without a version is of version 1.
        assert_eq!(version(None, &create(&json!({}))), Ok(one.clone()));
        let second = create(&json!({ "room_version": "2" }));
        assert_eq!(version(None, &second), Ok(two.clone()));
        // What this server knows goes before what the invite says.
        assert_eq!(version(Some(one.clone()), &second), Ok(one));
        assert_eq!(version(Some(eleven.clone()), &second), Err(eleven.clone()));
        let newer = create(&json!({ "room_version": "11" }));
        assert_eq!(version(None, &newer), Err(eleven));
        assert_eq!(version(Some(two.clone()), &newer), Ok(two));
        let unknown = RoomVersionId::try_from("org.example.x").unwrap();
        let state = create(&json!({ "room_version": "org.example.x" }));
        assert_eq!(version(None, &state), Err(unknown));
    }

    #[test]
    fn an_invite_goes_out_over_v1_after_a_400_or_404_in_version_1_and_2() {
        let refusal = |status| Error::RemoteError {
            server: owned_server_name!("old.test"),
            status,
            body: "{}".into(),
        };
        for version in [RoomVersionId::V1, RoomVersionId::V2] {
            for status in [StatusCode::BAD_REQUEST, StatusCode::NOT_FOUND] {
                assert!(falls_back_to_v1_invite(&version, &refusal(status)));
            }
            for status in [StatusCode::FORBIDDEN, StatusCode::BAD_GATEWAY] {
                assert!(!falls_back_to_v1_invite(&version, &refusal(status)));
            }
            let other = Error::Protocol("no answer".into());
            assert!(!falls_back_to_v1_invite(&version, &other));
        }
        for version in [RoomVersionId::V3, RoomVersionId::V11, RoomVersionId::V12] {
            assert!(!falls_back_to_v1_invite(
                &version,
                &refusal(StatusCode::NOT_FOUND)
            ));
        }
    }
}

#[cfg(test)]
mod private_join_tests {
    use super::{create_join_event::v2::RoomState, private_join_members};
    use serde_json::{json, value::to_raw_value};

    fn member(id: &str, membership: &str) -> Box<serde_json::value::RawValue> {
        to_raw_value(&json!({
            "type": "m.room.member", "state_key": id, "content": { "membership": membership }
        }))
        .unwrap()
    }

    fn room() -> RoomState {
        let mut room = RoomState::new();
        room.state.push(member("@a:resident.test", "join"));
        room
    }

    fn check(room: &RoomState) -> std::result::Result<usize, &'static str> {
        private_join_members(room, ruma::server_name!("resident.test"), |s| {
            matches!(s.as_str(), "resident.test" | "peer.test:443")
        })
    }

    #[test]
    fn only_current_joined_users_count() {
        let mut room = room();
        room.state.push(member("@b:peer.test:443", "join"));
        room.state.push(member("@c:peer.test:443", "join"));
        room.servers_in_room = Some(vec!["peer.test:443".into(), "resident.test".into()]);
        room.auth_chain.push(member("@old:other.test", "join"));
        for status in ["ban", "leave", "invite", "knock"] {
            room.state
                .push(member(&format!("@{status}:other.test"), status));
        }
        assert_eq!(check(&room), Ok(3));
        room.servers_in_room = None;
        assert_eq!(check(&room), Ok(3));
        // Even a member we could not verify must prevent admission.
        room.state.push(member("@d:peer.test", "join"));
        assert!(check(&room).is_err());
    }

    #[test]
    fn require_complete_unambiguous_membership() {
        assert!(check(&RoomState::new()).is_err());
        let mut omitted = room();
        omitted.servers_in_room = Some(vec!["resident.test".into()]);
        omitted.members_omitted = true;
        assert!(check(&omitted).is_err());
        let mut conflict = room();
        conflict.servers_in_room = Some(vec!["resident.test".into(), "outside.test".into()]);
        assert!(check(&conflict).is_err());
        for event in [
            member("invalid", "join"),
            member("@a:resident.test", "leave"),
            member("@d:outside.test", "unknown"),
            to_raw_value(&json!({"type": "m.room.member", "state_key": "@d:outside.test"}))
                .unwrap(),
            to_raw_value(&json!({"content": {}})).unwrap(),
        ] {
            let mut room = room();
            room.state.push(event);
            assert!(check(&room).is_err());
        }
    }
}

#[cfg(test)]
mod auth_order_tests {
    use super::auth_order;

    fn order(items: &[(&str, &[&str], u64)]) -> Vec<String> {
        auth_order(
            items.to_vec(),
            |t| t.0.to_owned(),
            |t| t.1.iter().map(|s| (*s).to_owned()).collect(),
            |t| t.2,
        )
        .into_iter()
        .map(|t| t.0.to_owned())
        .collect()
    }

    #[test]
    fn auth_events_come_first_whatever_their_depth() {
        // b cites a, c cites b, but the depths say the opposite.
        let items: &[(&str, &[&str], u64)] = &[("c", &["b"], 0), ("b", &["a"], 1), ("a", &[], 5)];
        assert_eq!(order(items), ["a", "b", "c"]);
    }

    #[test]
    fn independent_events_go_by_depth_then_id_and_outside_auth_events_are_ignored() {
        let items: &[(&str, &[&str], u64)] = &[("y", &["known"], 2), ("x", &[], 2), ("w", &[], 1)];
        assert_eq!(order(items), ["w", "x", "y"]);
    }

    #[test]
    fn a_cycle_loses_nothing() {
        let items: &[(&str, &[&str], u64)] = &[("p", &["q"], 3), ("q", &["p"], 1), ("r", &[], 9)];
        assert_eq!(order(items), ["r", "q", "p"]);
    }
}
