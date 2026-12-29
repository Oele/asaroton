//! The incoming event pipeline: everything a PDU goes through between arriving from another
//! server and being part of the room.
//!
//! Steps (spec: "Checks performed on receipt of a PDU"):
//! 1. parse for the room version, check format and size;
//! 2. verify hashes and signatures (redact on hash mismatch);
//! 3. make sure the auth events and prev events are known, fetching what is missing;
//! 4. compute the state before the event (state resolution across prev events);
//! 5. authorise against the auth events, then against that state; soft-fail against the
//!    current state;
//! 6. in a room that uses a policy server (v1.18): soft-fail without its valid signature,
//!    asking it once for one that is missing (spec step 7), if possible before step 3;
//! 7. persist with its state group, update forward extremities and the current state.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    hash::{BuildHasher, RandomState},
    sync::LazyLock,
};

use asaroton_core::{Pdu, auth, redaction, room_version, signing};
use asaroton_service::{
    Notification, Services,
    erasure::{Moment, gets_redacted},
    rooms::{guests::touches_guest_access, power::StatePdus},
    whole_states::StatePlace,
};
use asaroton_store::{
    CurrentStateDelta, EventState, Membership, PersistEvent, StateGroupId, StoredEvent,
};
use futures::{FutureExt, StreamExt};
use ruma::{
    CanonicalJsonObject, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId,
    RoomVersionId, ServerName,
    api::federation::{
        event::{get_event, get_room_state_ids},
        transactions::{
            edu::{Edu, PresenceContent},
            send_transaction_message,
        },
    },
    events::room::member::MembershipState,
    events::{StateEventType, TimelineEventType},
    room_version_rules::RoomVersionRules,
    signatures::Verified,
    state_res::StateMap,
};
use serde_json::Value;

use crate::{
    Error, Federation, Result,
    answers::AnswerShare,
    around::{Before, Place, Places, Settled, changes, differing, state_map},
    failed_txns::{self, Part},
    for_servers::BATCH,
    join::auth_events_first,
    keys::{KeySource, named_keys, signed_at},
    left_out::{self, LeftOutEvent, LeftOutEvents},
    meetings::Met,
    missing::{Allowance, Prepared, StatesAfter},
    parted::Taken,
    policy::AskedAhead,
    state_res::Shared,
    tips::{MAX_TIPS, States},
};

/// Bound on recursive auth-event fetching.
const MAX_AUTH_FETCH_DEPTH: u32 = 50;
/// The longest ID that is taken from another server in an EDU or as an event's room: what the
/// specification allows for them. The types of the IDs do not check it.
pub(crate) const MAX_ID_BYTES: usize = 255;
/// What the events of one state that is fetched, or of one auth chain, may take in memory together.
/// All of them together have a bound too ([`crate::answers`]), so none may take long: a state has
/// the time that its caller gives, of five minutes at most.
const MAX_FETCHED_MEMORY: usize = 1024 * 1024 * 1024;
/// How long the events of an auth chain may wait for the keys of their servers, all together.
const MAX_CHAIN_TIME: std::time::Duration = std::time::Duration::from_mins(5);
/// What the contents of one to-device message may take in memory together.
const MAX_TO_DEVICE_MEMORY: usize = 32 * 1024 * 1024;
/// How deep an EDU may be nested: the content of a to-device message as deep as one of our users.
const MAX_EDU_LEVELS: usize = asaroton_core::canonical::MAX_LEVELS + 4;
/// What one EDU may take in memory.
const MAX_EDU_MEMORY: usize = 64 * 1024 * 1024;
/// Users of one presence EDU that are looked up at most (see `PresenceMap::has_room_for`).
const MAX_PRESENCE_LOOKUPS: usize = 100;
/// State entries that the cached answers to `/state_ids` hold together at most.
const STATE_CACHE_ENTRIES: usize = 500_000;
/// Events of a fetched state that are fetched at once (`fetch_state_before`). Synapse, for one,
/// queues a peer's requests beyond a few at a time and refuses beyond fifty.
pub(crate) const STATE_FETCH_PARALLEL: usize = 10;
/// How many events of one state are fetched at most, and how many requests for them may go without
/// an answer before the state is given up.
const MAX_STATE_FETCHED: usize = 50_000;
const MAX_STATE_UNANSWERED: usize = 20;
/// How many events of one state that were refused before are judged again at most. If there are more:
/// how many times over it is asked what cites those that go first, and how many links are read for
/// that each time.
const MOST_JUDGED_AGAIN: usize = 1_000;
const MOST_STEPS: usize = 10;
const MOST_LINKS: usize = 10 * MOST_JUDGED_AGAIN;
/// Through how many events that were refused is looked for a gap before them (`is_beyond_gap`),
/// and how many changes in a gap an event may rest on (`passes_beyond_gap`).
const MAX_LOOK_BACK: usize = 50;
/// How many pushed events of one server in one room are kept in mind that could not be taken in yet.
/// The newest are: they bring in what came before them.
const MAX_WAITING: i64 = 20;
/// How many events of one server in a room are looked at again for want of an auth event. A busy
/// server can send this many while it cannot give that one; they are tried with it all at once.
const MAX_SET_ASIDE: i64 = 300;
/// How a rejection starts when the event could not be checked at all: an auth event it cites
/// could not be obtained. That says nothing about the event, and it is looked at again
/// (see `recheck`).
pub(crate) const AUTH_UNAVAILABLE: &str = "auth events unavailable";
/// Why an event is refused when it is for a room this server holds nothing of, or is no
/// longer in. The sender's picture is out of date (it still lists an account of ours as a
/// member, or has not processed our leave yet); nothing is wrong with the event.
const UNKNOWN_ROOM: &str = "This room is not known to this server.";
const NOT_IN_ROOM: &str = "this server is not in the room";
/// How long a server is not asked again for an auth event it could not give us, when it is
/// an incoming event that needs it.
pub(crate) const AUTH_MISS_TTL: std::time::Duration = std::time::Duration::from_mins(10);

/// What is asked of the current state for every event, besides what the checks need.
const ASKED_OF_THE_ROOM: [StateEventType; 4] = [
    StateEventType::RoomCreate,
    StateEventType::RoomPowerLevels,
    StateEventType::RoomPolicy,
    StateEventType::RoomGuestAccess,
];

/// In how many places the current state can differ from that of the group it is compared with.
const MAX_BUT: usize = 50;

/// What becomes of a room with an event that is accepted.
pub(crate) struct NextState {
    pub delta: CurrentStateDelta,
    pub tips: Vec<OwnedEventId>,
    pub settles: Option<Settles>,
}

/// The current state becomes that of a group.
pub(crate) struct Settles {
    /// `None`: the group that the event itself gets.
    group: Option<StateGroupId>,
    /// But for these places.
    but: Vec<Place>,
    /// A position that was handed out before the current state was read.
    as_of: i64,
}

impl Settles {
    /// For when it becomes `state`, which came of `states`: the one that it is nearest to.
    pub(crate) fn near(
        states: &States,
        state: &StateMap<OwnedEventId>,
        as_of: i64,
    ) -> Option<Self> {
        let but = |map: &StateMap<OwnedEventId>| {
            let new = state
                .iter()
                .filter(|(place, id)| map.get(place) != Some(id));
            let gone = map.keys().filter(|place| !state.contains_key(place));
            let but = new.map(|(place, _)| place).chain(gone).take(MAX_BUT + 1);
            let but: Vec<Place> = but.cloned().collect();
            (but.len() <= MAX_BUT).then_some(but)
        };
        let near = states.groups.iter().zip(&states.maps);
        let near = near.filter_map(|(group, map)| Some((*group, but(map)?)));
        let (group, but) = near.min_by_key(|(_, but)| but.len())?;
        Some(Self { group, but, as_of })
    }
}

/// The tips that a room keeps, where these states of theirs come together as `state` (see
/// [`States::spare`]).
pub(crate) fn without_spare(
    tips: &[OwnedEventId],
    others: &[StoredEvent],
    states: &States,
    state: &StateMap<OwnedEventId>,
    own_group: Option<StateGroupId>,
) -> Vec<OwnedEventId> {
    let mut tips = tips.to_vec();
    if tips.len() > MAX_TIPS {
        let mut old: Vec<&StoredEvent> = others.iter().collect();
        old.sort_by_key(|other| other.stream_ordering);
        let old: Vec<_> = (old.iter())
            .map(|other| (other.event_id(), other.state_group))
            .collect();
        let spare = states.spare(state, &old, own_group);
        tips.retain(|tip| !spare.contains(tip));
    }
    tips
}

/// The events that a resolution looked at, and when that began (see [`crate::meetings`]).
pub(crate) type LookedAt = (HashSet<OwnedEventId>, u64);

/// A state of its own, that builds on no other group.
fn all_new(state: &StateMap<OwnedEventId>) -> EventState {
    EventState::New {
        prev: None,
        delta: state.clone().into_iter().collect(),
    }
}

/// Outcome of processing one PDU.
#[derive(Debug)]
pub enum Outcome {
    Accepted,
    Rejected(String),
    SoftFailed,
    AlreadyKnown,
}

/// How an event came to be processed, which decides what becomes of it when something it builds
/// on is not here.
#[derive(Clone, Copy)]
pub(crate) enum Arrival<'a> {
    /// Another server pushed it. What it lacked has been asked for before the room was locked
    /// (see `missing`), and nothing is asked for now. Without its prev events it is refused.
    /// The states are those after prev events that are here without. The policy server can have been
    /// asked about it too.
    Pushed(&'a StatesAfter, Option<&'a AskedAhead>),
    /// It was fetched because a pushed event builds on it, or is looked at again. Again nothing is
    /// asked for now, but it may come after a gap, with one of the states. `quiet`: no device is
    /// notified of it.
    Fetched {
        states: &'a StatesAfter,
        quiet: bool,
    },
    /// It comes by itself: history for a client. What it lacks is asked for as it is processed,
    /// `until` the time for that is over, so the room must not be locked.
    Alone { until: std::time::Instant },
}

/// An event of another server, before its room is locked.
pub(crate) enum Incoming {
    /// It needs nothing more.
    Done(OwnedEventId, Outcome),
    /// It was verified, and what it builds on was fetched.
    Ready(Box<(Pdu, RoomVersionRules, Prepared)>),
}

impl Incoming {
    /// See [`Prepared::will_wait`].
    pub(crate) fn will_wait(&mut self) {
        if let Self::Ready(ready) = self {
            ready.2.will_wait();
        }
    }
}

/// Where the state after a prev event is.
enum After {
    Group(StateGroupId),
    /// It is stored without one, with the states after its own prev events.
    Outlier(Pdu, Vec<StateGroupId>),
    /// As another server told it.
    Told(StateMap<OwnedEventId>),
}

/// What becomes of an event in the state after a gap while its signature cannot be checked.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lacking {
    /// What comes after the gap waits for it, for some time: who came in with that event could not
    /// be heard later.
    Waits,
    /// History that a client reads goes on without it.
    IsLeftOut,
}

/// What a server gives comes too late for an event that is history ([`Arrival::Alone`]). The event
/// is left as it was.
fn out_of_time(origin: &ServerName) -> Error {
    Error::Transport(
        origin.to_owned(),
        "it takes too long to give what the event builds on".into(),
    )
}

/// What is fetched for other events takes all the memory there is for that. It says nothing about
/// the event or its server.
fn no_memory(event_id: &ruma::EventId) -> Error {
    Error::Waits(format!(
        "there is no memory now for what {event_id} builds on"
    ))
}

fn late_state(origin: &ServerName, event_id: &ruma::EventId) -> Error {
    let why = format!("it takes too long to give the state at {event_id}");
    Error::Transport(origin.to_owned(), why)
}

fn go_without(id: &ruma::EventId, why: &Error) {
    tracing::warn!(event_id = %id, error = %why, "going on without an event of the state after a gap");
}

fn go_without_citing(id: &ruma::EventId, cited: &ruma::EventId) {
    tracing::warn!(event_id = %id, auth_event = %cited, "going on without an event of the state after a gap: it cannot be checked without one that it cites");
}

/// The event, if it is one of the room.
pub(crate) fn of_room(pdu: Pdu, room_id: &RoomId) -> Result<Pdu> {
    if pdu.room_id() == room_id {
        return Ok(pdu);
    }
    let id = pdu.event_id();
    Err(Error::Rejected(format!("{id} is an event of another room")))
}

/// The events an event has to be checked against: the auth events it names, and in room
/// versions that leave the create event out of those, the create event.
pub(crate) fn auth_event_ids(
    pdu: &Pdu,
    room_id: &RoomId,
    rules: &RoomVersionRules,
) -> Vec<OwnedEventId> {
    let mut ids: Vec<OwnedEventId> = pdu.auth_events().to_vec();
    if !rules.event_format.allow_room_create_in_auth_events
        && !pdu.is_create()
        && let Ok(create_id) = asaroton_core::pdu::create_event_id_for_room(room_id)
    {
        ids.push(create_id);
    }
    ids
}

/// The events of another server's answer that were left out because they could not be
/// parsed or verified. One line per answer says so; the cause of the first is the example.
#[derive(Default)]
pub(crate) struct LeftOut {
    count: usize,
    example: Option<String>,
}

impl LeftOut {
    pub(crate) fn note(&mut self, error: &Error) {
        self.count += 1;
        if self.example.is_none() {
            self.example = Some(error.to_string());
        }
    }

    pub(crate) fn report(&self, origin: &ServerName, room_id: &RoomId, request: &str) {
        if self.count > 0 {
            tracing::info!(
                %origin, %room_id, request, left_out = self.count, example = self.example.as_deref().unwrap_or_default(),
                "events in another server's answer could not be verified and were left out"
            );
        }
    }
}

/// What became of each PDU of a transaction, as the answer to it reports it.
type PduResults = BTreeMap<OwnedEventId, std::result::Result<(), String>>;

pub(crate) type RoomPdus = BTreeMap<OwnedRoomId, Vec<Box<serde_json::value::RawValue>>>;

/// The JSON text of an event may be this long at most. The event itself is up to 64 KiB; its text
/// can be longer through escapes, and through what its server says beside it in `unsigned`.
pub const MAX_EVENT_TEXT: usize = 512 * 1024;

/// An event out of another server's request or answer. As a value it takes many times its text,
/// so what cannot be an event for its length is not read.
pub fn event_object(json: &str) -> Result<CanonicalJsonObject> {
    if json.len() > MAX_EVENT_TEXT {
        return Err(Error::Rejected(TOO_LARGE.into()));
    }
    Ok(asaroton_core::canonical::from_str(json)?)
}

/// [`event_object`] for an event of a room with these `rules`.
pub(crate) fn room_event_object(
    json: &str,
    rules: &RoomVersionRules,
) -> Result<CanonicalJsonObject> {
    if json.len() > MAX_EVENT_TEXT {
        return Err(Error::Rejected(TOO_LARGE.into()));
    }
    Ok(redaction::event_from_str(json, rules)?)
}

const TOO_LARGE: &str = "the event is too large";

/// The events of a transaction by room, in their order within each room. They stay text until
/// their turn comes.
fn group_pdus(origin: &ServerName, pdus: Vec<Box<serde_json::value::RawValue>>) -> RoomPdus {
    #[derive(serde::Deserialize)]
    struct Place {
        room_id: String,
    }
    let mut by_room = RoomPdus::new();
    let mut unparseable = 0usize;
    for raw in pdus {
        let place = (raw.get().len() <= MAX_EVENT_TEXT)
            .then(|| serde_json::from_str::<Place>(raw.get()).ok())
            .flatten()
            .filter(|place| place.room_id.len() <= MAX_ID_BYTES);
        let Some(room_id) = place.and_then(|place| OwnedRoomId::try_from(place.room_id).ok())
        else {
            unparseable += 1;
            continue;
        };
        by_room.entry(room_id).or_default().push(raw);
    }
    if unparseable > 0 {
        tracing::warn!(%origin, unparseable, "transaction contained unparseable PDUs");
    }
    by_room
}

/// Why an EDU is not taken in, whatever it is about.
fn unfit(edu: &str) -> Option<&'static str> {
    use asaroton_core::{
        as_written::reads_one_way,
        canonical::{levels, memory_as_values},
    };
    if edu.contains("\\u0000") {
        // It cannot be stored in the JSON columns EDUs end up in (tracker issue 67).
        Some("it has a NUL character")
    } else if levels(edu.as_bytes()) > MAX_EDU_LEVELS {
        Some("it is nested too deep")
    } else if memory_as_values(edu.as_bytes()) > MAX_EDU_MEMORY {
        Some("it holds too many values")
    } else if !reads_one_way(edu) {
        Some("an object in it has a key twice, or a text half a character")
    } else {
        None
    }
}

/// Takes in one event or EDU of a transaction. If that panics, only this one is not taken in: the
/// other server would get no answer, and send all of them again and again.
async fn unless_it_panics<T>(taking_in: impl Future<Output = Result<T>>) -> Result<T> {
    let done = std::panic::AssertUnwindSafe(taking_in).catch_unwind().await;
    done.unwrap_or_else(|_| Err(Error::Protocol("this server failed on it".into())))
}

/// A local error that met a transaction: where (an event ID, an EDU type) and what.
#[derive(Debug)]
struct LocalFailure {
    what: String,
    error: String,
    /// How often it was there so far, and since when transactions of this server fail. `None` when
    /// the database takes no writes at all.
    counted: Option<(u32, std::time::Duration)>,
}

/// The type of an EDU, for the log.
fn edu_type(edu: &Edu) -> &'static str {
    match edu {
        Edu::Presence(_) => "m.presence",
        Edu::Receipt(_) => "m.receipt",
        Edu::Typing(_) => "m.typing",
        Edu::DeviceListUpdate(_) => "m.device_list_update",
        Edu::DirectToDevice(_) => "m.direct_to_device",
        Edu::SigningKeyUpdate(_) => "m.signing_key_update",
        _ => "another EDU",
    }
}

// Only compare deliveries within this process. A server may relay another server's
// events. Neither the server name nor arbitrary event types belong in this diagnostic.
static DELIVERY_PEERS: LazyLock<RandomState> = LazyLock::new(RandomState::new);

fn redact_mismatch(
    pdu: &Pdu,
    rules: &RoomVersionRules,
    origin: &ServerName,
    delivery: &'static str,
    version: Option<&RoomVersionId>,
) -> Result<Pdu> {
    let (redacted, unchanged) = redaction::redact_and_check_content(pdu, rules)?;
    if unchanged {
        tracing::debug!("content hash mismatch on an event in its redacted form");
    } else {
        let event_type = match pdu.event_type() {
            TimelineEventType::RoomMember => "m.room.member",
            TimelineEventType::RoomMessage => "m.room.message",
            TimelineEventType::RoomEncrypted => "m.room.encrypted",
            TimelineEventType::RoomCreate => "m.room.create",
            TimelineEventType::RoomPowerLevels => "m.room.power_levels",
            TimelineEventType::RoomRedaction => "m.room.redaction",
            TimelineEventType::Reaction => "m.reaction",
            _ if pdu.state_key().is_some() => "other_state",
            _ => "other",
        };
        tracing::warn!(
            delivery,
            room_version = version.map(RoomVersionId::as_str),
            event_type,
            peer = DELIVERY_PEERS.hash_one(origin.as_str()),
            forwarded = origin != pdu.sender().server_name(),
            "content hash mismatch; redacting"
        );
    }
    Ok(redacted)
}

/// The most PDUs and EDUs that a transaction may have (server-server API, "Transactions").
const MAX_TRANSACTION_PDUS: usize = 50;
const MAX_TRANSACTION_EDUS: usize = 100;

/// At most this many of our sticky events are pushed to a server that joins a room.
const STICKY_PUSH_MAX: usize = 500;

impl Federation {
    // ------------------------------------------------------------------ transactions

    /// `PUT /send/{txnId}`.
    ///
    /// What is wrong with an event or EDU is reported per event, or the EDU is dropped, and
    /// the transaction is answered with 200 all the same. A local error is no such thing: it
    /// fails the whole transaction (500, nothing noted as received), and the sender sends it
    /// again. Within bounds: see `failed_txns`.
    pub async fn handle_transaction(
        &self,
        origin: &ServerName,
        req: send_transaction_message::v1::Request,
    ) -> Result<send_transaction_message::v1::Response> {
        if req.origin != origin {
            return Err(Error::Unauthorized(
                "transaction origin does not match signature".into(),
            ));
        }
        if req.pdus.len() > MAX_TRANSACTION_PDUS || req.edus.len() > MAX_TRANSACTION_EDUS {
            return Err(asaroton_service::Error::invalid_param(format!(
                "A transaction has at most {MAX_TRANSACTION_PDUS} PDUs and {MAX_TRANSACTION_EDUS} EDUs."
            ))
            .into());
        }
        let txn_id = req.transaction_id.to_string();
        // Held to the end. A server that got no answer in time sends the transaction again,
        // and this one may still be at work on it: requests that write are seen through. The
        // second waits here and is then answered with what the first found.
        let _turn = self.services.federation_txn_turn(origin, &txn_id).await;
        if let Some(prev) = self
            .services
            .store
            .received_transaction(origin, &txn_id)
            .await?
        {
            let pdus = serde_json::from_value(prev).unwrap_or_default();
            return Ok(send_transaction_message::v1::Response::new(pdus));
        }

        let by_room = group_pdus(origin, req.pdus);
        // Wait before looking up room versions or applying any part of the transaction.
        // On overload or timeout, leave it unanswered in the store even if the bounded
        // retries for ordinary local errors would otherwise have run out.
        self.joins_in_progress.wait(by_room.keys()).await?;

        let results = match self.take_in_transaction(origin, by_room, &req.edus).await {
            Ok(results) => results,
            Err(failure) => {
                let (attempts, since) = failure.counted.unzip();
                tracing::warn!(
                    %origin, txn_id, attempts, since_secs = since.map(|s| s.as_secs()), at = failure.what, error = failure.error,
                    "an incoming transaction failed on a local error and is answered with an error, so that it is sent again"
                );
                return Err(Error::Service(asaroton_service::Error::matrix(
                    ruma::api::error::ErrorKind::Unknown,
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    "This server could not take the transaction in. Please send it again.",
                )));
            }
        };
        let now = std::time::Instant::now();
        if let Some(since) = self.failed_parts.forget(origin, now) {
            tracing::info!(
                %origin, txn_id, since_secs = since.as_secs(),
                "an incoming transaction is done, after one or more that failed on a local error"
            );
        }

        let resp = send_transaction_message::v1::Response::new(results);
        let _ = self
            .services
            .store
            .store_received_transaction(
                origin,
                &txn_id,
                &serde_json::to_value(&resp.pdus).unwrap_or(Value::Null),
            )
            .await;
        Ok(resp)
    }

    /// Process the PDUs and EDUs of a transaction. `strict`: the first local error ends it
    /// (and fails the transaction). Otherwise a local error is treated like any other, and
    /// the first is kept in `swallowed`.
    async fn take_in_transaction(
        &self,
        origin: &ServerName,
        by_room: RoomPdus,
        edus: &[ruma::serde::Raw<Edu>],
    ) -> std::result::Result<PduResults, LocalFailure> {
        let mut results = PduResults::new();
        let mut allowance = Allowance::default();
        allowance.asked_ahead = self.ask_policy_servers_ahead(origin, &by_room).await;
        for (room_id, pdus) in by_room {
            allowance.next_room();
            // Failures are reported per event; older room versions carry no `event_id`
            // field, so the ID is computed from the event when the room is known.
            let rules = match self.services.store.get_room(&room_id).await {
                Ok(Some(r)) => room_version::rules(&r.room_version).ok(),
                _ => None,
            };
            for raw in pdus {
                let obj = match &rules {
                    Some(rules) => room_event_object(raw.get(), rules),
                    None => event_object(raw.get()),
                };
                let obj = match obj {
                    Ok(obj) => obj,
                    Err(e) => {
                        tracing::warn!(%origin, %room_id, error = %e, "leaving out a malformed event of a transaction");
                        continue;
                    }
                };
                let event_id_hint = rules
                    .as_ref()
                    .and_then(|r| Pdu::from_canonical(obj.clone(), r).ok())
                    .map(|p| p.event_id().to_owned())
                    .or_else(|| {
                        obj.get("event_id")
                            .and_then(|e| e.as_str())
                            .and_then(|s| OwnedEventId::try_from(s).ok())
                    });
                // In a box: it is some 17 kB, which the transaction would carry all along.
                match unless_it_panics(Box::pin(self.handle_incoming_pdu(
                    origin,
                    &room_id,
                    obj,
                    &mut allowance,
                )))
                .await
                {
                    // An event that fails the auth rules is kept as rejected, which is a
                    // normal outcome rather than a failure to process it (as in the reference
                    // implementation); only events we could not take at all are errors.
                    Ok((event_id, Outcome::Rejected(reason)))
                        if reason.starts_with("event failed authorization")
                            || reason.starts_with(AUTH_UNAVAILABLE) =>
                    {
                        results.insert(event_id, Ok(()));
                    }
                    Ok((event_id, Outcome::Rejected(reason))) => {
                        results.insert(event_id, Err(reason));
                    }
                    Ok((event_id, _)) => {
                        results.insert(event_id, Ok(()));
                    }
                    Err(e) => {
                        if e.is_local() {
                            let (what, part) = match &event_id_hint {
                                Some(id) => (id.to_string(), Part::of(id.as_str())),
                                None => (format!("a PDU in {room_id}"), Part::of(raw.get())),
                            };
                            self.leave_out_or_fail(origin, part, what, &e).await?;
                        }
                        if matches!(&e, Error::Rejected(why) if why == UNKNOWN_ROOM || why == NOT_IN_ROOM)
                        {
                            // Counted, and reported once an hour: a server that still has
                            // us down as a member sends every event of the room, for as
                            // long as that lasts.
                            tracing::debug!(%origin, %room_id, error = %e, "refusing an event for a room this server is not in");
                            self.note_event_for_foreign_room(origin, &room_id);
                        } else {
                            tracing::warn!(%origin, %room_id, error = %e, "failed to process PDU");
                        }
                        if let Some(id) = event_id_hint {
                            if matches!(e, Error::Waits(_) | Error::Unverified(..)) {
                                self.come_back_to(origin, &room_id, &id).await;
                            }
                            results.insert(id, Err(e.to_string()));
                        }
                    }
                }
            }
        }

        for edu in edus {
            let json = edu.json().get();
            if let Some(why) = unfit(json) {
                tracing::debug!(%origin, why, "leaving out an EDU");
                continue;
            }
            let edu = match edu.deserialize() {
                Ok(edu) => edu,
                Err(e) => {
                    tracing::debug!(%origin, error = %e, "ignoring unknown EDU");
                    continue;
                }
            };
            let kind = edu_type(&edu);
            let done = unless_it_panics(async {
                match crate::faults::injected(json, json) {
                    Some(e) => Err(e),
                    None => self.handle_edu(origin, edu).await,
                }
            })
            .await;
            if let Err(e) = done {
                if e.is_local() {
                    let part = Part::of(json);
                    self.leave_out_or_fail(origin, part, kind.to_owned(), &e)
                        .await?;
                }
                tracing::warn!(%origin, edu_type = kind, error = %e, "failed to process EDU");
            }
        }
        Ok(results)
    }

    /// What becomes of an event or EDU that met a local error: it is left out (`Ok`), or the
    /// transaction fails and is sent again. See `failed_txns`.
    async fn leave_out_or_fail(
        &self,
        origin: &ServerName,
        part: Part,
        what: String,
        error: &Error,
    ) -> std::result::Result<(), LocalFailure> {
        let window = match self.config.local_failure_retry_secs {
            0 => failed_txns::WINDOW,
            secs => std::time::Duration::from_secs(u64::from(secs)),
        };
        // On a full disk a smaller write may still go well.
        let counts = !error.is_full() && self.database_takes_writes().await;
        let now = std::time::Instant::now();
        if counts && self.failed_parts.is_to_blame(origin, part, window, now) {
            tracing::warn!(
                %origin, at = what, %error,
                "an event or EDU keeps failing on a local error and is left out, so that it holds up its sender no longer"
            );
            return Ok(());
        }
        Err(LocalFailure {
            what,
            error: error.to_string(),
            counted: counts.then(|| self.failed_parts.failed(origin, part, now)),
        })
    }

    /// Whether the database takes a write that has nothing to do with what other servers send, and
    /// takes it soon: the position of an application service that does not exist. That one is
    /// answered when it is on the disk, and nothing reads it.
    async fn database_takes_writes(&self) -> bool {
        const SOON: std::time::Duration = std::time::Duration::from_secs(5);
        let write = async {
            // Another value each time, or there is nothing to write.
            let now = asaroton_store::now_ts();
            let service = "asaroton: does the database take writes";
            let write = self.services.store.set_appservice_position(service, now);
            let why = match tokio::time::timeout(SOON, write).await {
                Ok(Ok(())) => return true,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "no answer within 5 seconds".to_owned(),
            };
            tracing::warn!(error = why, "the database takes no writes");
            false
        };
        self.test_write.goes_well(write).await
    }

    fn note_event_for_foreign_room(&self, origin: &ServerName, room_id: &RoomId) {
        // Bounded: a server could name any number of rooms.
        if self.foreign_room_events.len() >= 10_000
            && !self.foreign_room_events.contains_key(room_id)
        {
            return;
        }
        let mut entry = self
            .foreign_room_events
            .entry(room_id.to_owned())
            .or_insert_with(|| (0, origin.to_owned()));
        entry.0 += 1;
    }

    /// Looks once, after the start, for rooms whose state is mixed with that of another room, as
    /// earlier versions could store it in PostgreSQL. Such a room needs looking after by hand.
    ///
    /// Not in the first minutes, when the clients and the other servers come back all at once: it
    /// reads much. A debug build, which the labs use, does not wait.
    pub(crate) fn report_foreign_state(&self) {
        const AFTER: std::time::Duration = if cfg!(debug_assertions) {
            std::time::Duration::ZERO
        } else {
            std::time::Duration::from_mins(5)
        };
        let store = std::sync::Arc::clone(&self.services.store);
        tokio::spawn(async move {
            tokio::time::sleep(AFTER).await;
            match store.rooms_with_foreign_state().await {
                Ok(rooms) if rooms.is_empty() => {
                    tracing::info!("no room has the main state events of another room");
                }
                Ok(rooms) => {
                    for room_id in rooms {
                        tracing::warn!(%room_id, "the state of this room holds that of another room");
                    }
                }
                Err(e) => tracing::warn!(error = %e, "could not look for state of other rooms"),
            }
        });
    }

    /// Say, in one line, how many events were refused since the last report because they were
    /// for rooms this server is not in.
    pub(crate) fn report_events_for_foreign_rooms(&self) {
        let mut rooms = 0usize;
        let mut events = 0u64;
        let mut busiest: Option<(OwnedRoomId, u64, OwnedServerName)> = None;
        let keys: Vec<OwnedRoomId> = self
            .foreign_room_events
            .iter()
            .map(|e| e.key().clone())
            .collect();
        for room_id in keys {
            let Some((_, (count, origin))) = self.foreign_room_events.remove(&room_id) else {
                continue;
            };
            rooms += 1;
            events += count;
            if busiest.as_ref().is_none_or(|(_, most, _)| count > *most) {
                busiest = Some((room_id, count, origin));
            }
        }
        if let Some((room_id, count, origin)) = busiest {
            tracing::info!(
                events, rooms, busiest_room = %room_id, busiest_count = count, sent_by = %origin,
                "refused events for rooms this server is not in (the senders still list an account of this server as a member there)"
            );
        }
    }

    // ------------------------------------------------------------------ PDUs

    /// Process one PDU for a room we are in. Returns the event ID and what happened to it.
    /// `allowance` is what may still be fetched for it.
    pub(crate) async fn handle_incoming_pdu(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        raw: CanonicalJsonObject,
        allowance: &mut Allowance,
    ) -> Result<(OwnedEventId, Outcome)> {
        let incoming = self.prepare_incoming_pdu(origin, room_id, raw, allowance);
        self.take_in_prepared(origin, incoming.await?).await
    }

    /// The first half of [`Self::handle_incoming_pdu`]: whatever is asked of other servers.
    pub(crate) async fn prepare_incoming_pdu(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        raw: CanonicalJsonObject,
        allowance: &mut Allowance,
    ) -> Result<Incoming> {
        let services = &self.services;
        let Some(room) = services.store.get_room(room_id).await? else {
            return Err(Error::Rejected(UNKNOWN_ROOM.into()));
        };
        let rules = room_version::rules(&room.room_version)?;
        if !services.server_acl_allows(room_id, origin).await? {
            return Err(Error::Rejected(
                "origin is denied by the room's server ACL".into(),
            ));
        }
        let verified = self
            .parse_and_verify_from(origin, raw, &rules, "incoming", Some(&room.room_version))
            .await;
        let pdu = match verified {
            // Only for a server in a room that we are in too is it looked at again later.
            Err(Error::Unverified(why, _))
                if !services.store.server_in_room(room_id, origin).await?
                    || !self.we_are_in_room(room_id).await? =>
            {
                return Err(Error::Rejected(why));
            }
            verified => verified?,
        };
        if pdu.room_id() != room_id {
            return Err(Error::Rejected("event room_id does not match".into()));
        }
        let sent_from = pdu.sender().server_name();
        if sent_from != origin && !services.server_acl_allows(room_id, sent_from).await? {
            return Err(Error::Rejected(
                "sender's server is denied by the room's server ACL".into(),
            ));
        }
        // What makes an event authentic is its signatures, checked above, not who delivers it.
        // A server that is in the room passes on events of users from other servers: the join,
        // leave or knock of someone who came in through it, which that user's own server does
        // not send to the rest of the room. Refusing those left us without the new member, and
        // their next events then cited one we had thrown away. So the deliverer has to be the
        // sender's server or a server in the room.
        if pdu.sender().server_name() != origin
            && !is_join_via(&pdu, origin)
            && !services.store.server_in_room(room_id, origin).await?
        {
            return Err(Error::Rejected(format!(
                "sender {} is not on origin {origin}, and {origin} is not in the room",
                pdu.sender()
            )));
        }
        // A kick, ban or rejection of a local user who was only invited (or knocked): see
        // `pending`.
        if !self.we_are_in_room(room_id).await?
            && let Some(pending) = self.invited_local_user_leaving(room_id, &pdu).await?
            && self.end_pending(&pending, &pdu).await?
        {
            return Ok(Incoming::Done(pdu.event_id().to_owned(), Outcome::Accepted));
        }
        // A user we invited (or who knocked) may still leave after our last member left.
        let membership_change_of_known_user = pdu.event_type()
            == &ruma::events::TimelineEventType::RoomMember
            && match pdu
                .state_key()
                .and_then(|k| ruma::OwnedUserId::try_from(k).ok())
            {
                // Local users' invites arrive through /invite; a copy over /send is ignored.
                Some(target) if services.is_local(&target) => false,
                Some(target) => services
                    .store
                    .get_membership(room_id, &target)
                    .await?
                    .is_some_and(|m| {
                        matches!(
                            m.membership,
                            MembershipState::Invite
                                | MembershipState::Knock
                                | MembershipState::Join
                        )
                    }),
                None => false,
            };
        if !self.we_are_in_room(room_id).await? && !membership_change_of_known_user {
            return Err(Error::Rejected(NOT_IN_ROOM.into()));
        }
        // It would have no state to be checked against. Not to be kept for a later look either.
        if pdu.prev_events().is_empty() && !pdu.is_create() {
            return Err(Error::Rejected("event has no prev events".into()));
        }

        if self.is_placed(&pdu).await? {
            return Ok(Incoming::Done(
                pdu.event_id().to_owned(),
                Outcome::AlreadyKnown,
            ));
        }

        let mut prepared = self.fetch_missing(origin, &pdu, &rules, allowance).await?;
        prepared.asked_ahead = allowance.asked_ahead.remove(pdu.event_id());
        Ok(Incoming::Ready(Box::new((pdu, rules, prepared))))
    }

    /// The second half: what is done with the room locked.
    pub(crate) async fn take_in_prepared(
        &self,
        origin: &ServerName,
        incoming: Incoming,
    ) -> Result<(OwnedEventId, Outcome)> {
        let (pdu, rules, prepared) = match incoming {
            Incoming::Done(event_id, outcome) => return Ok((event_id, outcome)),
            Incoming::Ready(ready) => *ready,
        };
        let room_id = pdu.room_id();
        let _guard = self.services.lock_room(room_id).await;
        if prepared.asked && self.is_placed(&pdu).await? {
            return Ok((pdu.event_id().to_owned(), Outcome::AlreadyKnown));
        }
        let arrival = Arrival::Pushed(&prepared.states, prepared.asked_ahead.as_ref());
        let outcome = self
            .process_pdu_inner(origin, pdu.clone(), &rules, false, arrival, None)
            .await;
        self.heard_from(room_id, pdu.sender().server_name());
        match (outcome, prepared.waits) {
            (Err(e), Some(why)) if !e.is_local() => Err(Error::Waits(why)),
            (outcome, _) => Ok((pdu.event_id().to_owned(), outcome?)),
        }
    }

    /// Parse a PDU, check its format and verify hashes and signatures. A content-hash mismatch
    /// yields the redacted event, per spec.
    pub async fn parse_and_verify(
        &self,
        origin: &ServerName,
        raw: CanonicalJsonObject,
        rules: &RoomVersionRules,
    ) -> Result<Pdu> {
        self.parse_and_verify_from(origin, raw, rules, "unspecified", None)
            .await
    }

    /// Keep delivery context separate from the event's signed fields. Some fetches
    /// only have the rules, so leave the room version out when it is unknown.
    pub(crate) async fn parse_and_verify_from(
        &self,
        origin: &ServerName,
        raw: CanonicalJsonObject,
        rules: &RoomVersionRules,
        delivery: &'static str,
        version: Option<&RoomVersionId>,
    ) -> Result<Pdu> {
        self.parse_and_verify_with(KeySource::Ask, origin, raw, rules, delivery, version)
            .await
    }

    /// [`Self::parse_and_verify_from`] with the keys of other servers from `source`.
    pub(crate) async fn parse_and_verify_with(
        &self,
        source: KeySource<'_>,
        origin: &ServerName,
        mut raw: CanonicalJsonObject,
        rules: &RoomVersionRules,
        delivery: &'static str,
        version: Option<&RoomVersionId>,
    ) -> Result<Pdu> {
        // No signature covers it: whoever passes the event on can write anything there.
        raw.remove("unsigned");
        let pdu = Pdu::from_canonical(raw, rules)
            .map_err(|e| Error::Rejected(format!("malformed event: {e}")))?;
        // Refused, not stored as rejected: whoever passes an event on can add to it.
        let signatures = (pdu.raw().get("signatures")).map_or(0, |s| s.to_string().len());
        if signatures.max(signing::signable_string(pdu.raw()).len()) > auth::MAX_EVENT_BYTES {
            return Err(Error::Rejected(TOO_LARGE.into()));
        }
        // A permitted origin may be forwarding an event sent by another server.
        crate::check_server(&self.services, pdu.sender().server_name())?;
        auth::check_storable(&pdu).map_err(|e| Error::Rejected(format!("malformed event: {e}")))?;
        // Oversized fields are not a format error here: the event is accepted into the
        // pipeline, which rejects it (and stores it as rejected) like any auth failure.
        if auth::check_size_limits(&pdu).is_ok() {
            auth::check_received_format(&pdu, rules)
                .map_err(|e| Error::Rejected(format!("invalid event: {e}")))?;
        }
        let servers = signing::required_signing_servers(pdu.raw(), rules)
            .map_err(|e| Error::Rejected(format!("cannot determine signing servers: {e}")))?;
        let min_valid = signed_at(&pdu, rules);
        let mut keys = ruma::signatures::PublicKeyMap::new();
        self.add_public_keys(source, &mut keys, &pdu, servers, min_valid, origin)
            .await?;
        match signing::verify_event(&keys, pdu.raw(), rules) {
            Ok(Verified::All) => Ok(pdu),
            Ok(Verified::Signatures) => {
                // An event its server redacted comes in its redacted form, whose content no
                // longer matches the hash of the original: ordinary, for instance when a
                // client pages back through history. Content beyond what a redaction keeps
                // that does not match the hash is not, and only that warns.
                let redacted = redact_mismatch(&pdu, rules, origin, delivery, version)?;
                // What is used from here on is the redacted form, so the servers that must
                // have signed are the ones that form names. They can differ from the
                // received form's: an invite that came from a third-party invite needs no
                // signature from the sender's server, and redaction in room versions 1-10
                // drops `third_party_invite`, which leaves an ordinary invite in the name of
                // whoever the event says sent it. Without this check a server needed only
                // to break the hash to invite anyone in the name of a room's admin (tracker
                // #438, the same kind of hole as Synapse's GHSA-85qm-j8xp-c5c8).
                let servers = signing::required_signing_servers(redacted.raw(), rules)
                    .map_err(|e| Error::Rejected(format!("cannot determine signing servers: {e}")))?
                    .into_iter()
                    .filter(|server| !keys.contains_key(server.as_str()))
                    .collect::<Vec<_>>();
                self.add_public_keys(source, &mut keys, &redacted, servers, min_valid, origin)
                    .await?;
                match signing::verify_event(&keys, redacted.raw(), rules) {
                    Ok(_) => Ok(redacted),
                    Err(e) => Err(Error::Rejected(format!(
                        "signature verification failed: {e}"
                    ))),
                }
            }
            Err(e) => Err(Error::Rejected(format!(
                "signature verification failed: {e}"
            ))),
        }
    }

    /// Look up the public keys of `servers` that `pdu`'s signatures name, into `keys`.
    async fn add_public_keys(
        &self,
        source: KeySource<'_>,
        keys: &mut ruma::signatures::PublicKeyMap,
        pdu: &Pdu,
        servers: impl IntoIterator<Item = ruma::OwnedServerName>,
        min_valid: i64,
        origin: &ServerName,
    ) -> Result<()> {
        for server in servers {
            let key_ids = named_keys(pdu.raw(), &server);
            // A key that could not be looked up here (the database did not answer) says
            // nothing about the event: that error is passed on as it is.
            let set = self
                .public_keys_from(source, &server, &key_ids, min_valid)
                .await
                .map_err(|e| {
                    let why =
                        format!("no keys to verify signature of {server} (via {origin}): {e}");
                    // That a notary has none says nothing when the server itself was not heard. But
                    // an event that names no key of it has no signature of it, now or later.
                    let unheard = matches!(e, Error::NoKeys(_))
                        && !key_ids.is_empty()
                        && self.silent_servers.contains_key(&server);
                    if e.is_local() {
                        e
                    } else if e.may_pass() || unheard {
                        Error::Unverified(why, Some(server.clone()))
                    } else {
                        Error::Rejected(why)
                    }
                })?;
            keys.insert(server.to_string(), set);
        }
        Ok(())
    }

    /// If `pdu` sets a local, currently invited or knocking user to leave/ban, the membership
    /// that this ends.
    async fn invited_local_user_leaving(
        &self,
        room_id: &RoomId,
        pdu: &Pdu,
    ) -> Result<Option<Membership>> {
        if pdu.event_type() != &ruma::events::TimelineEventType::RoomMember {
            return Ok(None);
        }
        let Some(target) = pdu
            .state_key()
            .and_then(|k| ruma::OwnedUserId::try_from(k).ok())
        else {
            return Ok(None);
        };
        if !self.services.is_local(&target) {
            return Ok(None);
        }
        let new_membership = serde_json::from_str::<Value>(pdu.content().get())
            .ok()
            .and_then(|c| {
                c.get("membership")
                    .and_then(|m| m.as_str())
                    .map(str::to_owned)
            });
        let Some(new_membership) = new_membership else {
            return Ok(None);
        };
        if new_membership != "leave" && new_membership != "ban" {
            return Ok(None);
        }
        let current = self.services.store.get_membership(room_id, &target).await?;
        let Some(current) = current.filter(|m| {
            matches!(
                m.membership,
                MembershipState::Invite | MembershipState::Knock
            )
        }) else {
            return Ok(None);
        };
        // The sender of the knock is the user, that of the invitation who invited them.
        if pdu.sender() != target && *pdu.sender() != current.sender {
            // Only who invited the user takes an invitation back: Complement tests that it stays
            // when somebody else does ("Non-invitee user cannot rescind invite over federation").
            if current.membership == MembershipState::Invite && new_membership == "leave" {
                return Ok(None);
            }
            let ended = self.ended_by_the_room(&current, pdu).await?;
            return Ok(ended.then_some(current));
        }
        // An invitation comes straight to us and can overtake the unban before it, which goes
        // through a queue. What ends the invitation names it, or is further on in the room (it
        // may name a newer one that never got here).
        if !pdu.auth_events().contains(&current.event_id)
            && let Some(invite) = self.services.store.get_event(&current.event_id).await?
            && pdu.depth() <= invite.pdu.depth()
        {
            tracing::debug!(event_id = %pdu.event_id(), %new_membership, "older than the user's invitation: ignored");
            return Ok(None);
        }
        Ok(Some(current))
    }

    pub(crate) async fn we_are_in_room(&self, room_id: &RoomId) -> Result<bool> {
        Ok(self.services.we_are_in(room_id).await?)
    }

    /// The main pipeline for a verified PDU in a known room. The caller has called
    /// `fetch_missing` for it, whose `states` these are, and holds the room lock.
    pub(crate) async fn process_pdu(
        &self,
        origin: &ServerName,
        pdu: Pdu,
        rules: &RoomVersionRules,
        states: &StatesAfter,
    ) -> Result<Outcome> {
        let arrival = Arrival::Pushed(states, None);
        self.process_pdu_inner(origin, pdu, rules, false, arrival, None)
            .await
    }

    pub(crate) async fn process_pdu_inner(
        &self,
        origin: &ServerName,
        pdu: Pdu,
        rules: &RoomVersionRules,
        backfilled: bool,
        arrival: Arrival<'_>,
        stream_ordering: Option<i64>,
    ) -> Result<Outcome> {
        let is_member_event = pdu.event_type() == &TimelineEventType::RoomMember;
        let member_event = (is_member_event && !backfilled).then(|| pdu.clone());
        let outcome = self
            .judge_and_store(origin, pdu, rules, backfilled, arrival, stream_ordering)
            .await;
        if let Some(event) = member_event {
            match &outcome {
                Ok(Outcome::Accepted) => self.was_accepted(&event).await,
                // A join after a kick that is held is soft-failed itself.
                Ok(Outcome::Rejected(_) | Outcome::SoftFailed)
                | Err(Error::Rejected(_) | Error::Waits(_)) => {
                    self.weigh_member_event(&event, rules).await;
                }
                Ok(Outcome::AlreadyKnown) | Err(_) => {}
            }
        }
        outcome
    }

    async fn judge_and_store(
        &self,
        origin: &ServerName,
        pdu: Pdu,
        rules: &RoomVersionRules,
        backfilled: bool,
        arrival: Arrival<'_>,
        stream_ordering: Option<i64>,
    ) -> Result<Outcome> {
        let services = &self.services;
        // Rechecks of events stored under an earlier policy can skip parsing.
        crate::check_server(services, pdu.sender().server_name())?;
        let room_id = pdu.room_id().to_owned();
        if let Some(e) = crate::faults::injected(pdu.event_id().as_str(), pdu.content().get()) {
            return Err(e);
        }

        // An event whose prev or auth events are events of another room is refused, and not
        // stored: stored, it would carry that room's state and history into this one (tracker
        // #142). Events not stored yet are checked when they are fetched.
        if let Some(other) = self
            .foreign_links(&room_id, std::slice::from_ref(&pdu))
            .await?
            .into_iter()
            .next()
        {
            tracing::info!(event_id = %pdu.event_id(), %other, %origin, "refusing an event that names an event of another room");
            return Err(Error::Rejected(format!(
                "the event names {other}, an event of another room"
            )));
        }

        // Oversized fields: rejected outright, before anything is fetched on its behalf.
        if let Err(e) = auth::check_size_limits(&pdu) {
            let reason = e.to_string();
            tracing::info!(event_id = %pdu.event_id(), %reason, "rejecting event");
            services
                .store
                .persist_event(PersistEvent {
                    pdu: pdu.with_rejected(true),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await?;
            self.event_cache.forget(pdu.event_id());
            return Ok(Outcome::Rejected(reason));
        }

        // 3a. prev events. An event pushed to us must come with its history reachable;
        // otherwise it would become a forward extremity whose state we cannot trust, so like
        // the reference implementation we refuse it.
        match arrival {
            Arrival::Pushed(..) => {
                if !self.not_stored(pdu.prev_events()).await?.is_empty() {
                    return Err(Error::Rejected(
                        "The received event still has missing predecessors after backfill.".into(),
                    ));
                }
            }
            Arrival::Fetched { .. } => {}
            Arrival::Alone { .. } if pdu.is_create() => {}
            // An event whose prev events we do not have sits at a gap: the state there, with
            // its auth chain, comes from the origin.
            Arrival::Alone { until } => {
                for prev in self.not_stored(pdu.prev_events()).await? {
                    let left = until.saturating_duration_since(std::time::Instant::now());
                    let state = self.fetch_state_after(
                        origin,
                        &room_id,
                        &prev,
                        rules,
                        left,
                        Lacking::IsLeftOut,
                    );
                    match state.await {
                        Ok(_) => {}
                        Err(e) if e.is_local() => return Err(e),
                        Err(e) => {
                            tracing::warn!(%prev, error = %e, "could not fetch state at missing prev event");
                        }
                    }
                }
                if std::time::Instant::now() >= until {
                    return Err(out_of_time(origin));
                }
            }
        }

        // 3b. auth events. An event whose auth events cannot be obtained cannot be checked. It
        // is kept, as rejected, so that later events referring to it can still be processed,
        // and set aside to be looked at again.
        let unobtainable = match arrival {
            Arrival::Alone { until } => {
                let ensured =
                    self.ensure_auth_events(origin, &room_id, &pdu, rules, 0, AUTH_MISS_TTL);
                match tokio::time::timeout_at(until.into(), ensured).await {
                    Ok(ensured) => ensured.err().map(|e| e.to_string()),
                    // That says nothing about the event, which may be here as an accepted one.
                    Err(_) => return Err(out_of_time(origin)),
                }
            }
            Arrival::Pushed(..) | Arrival::Fetched { .. } => self
                .not_stored(&auth_event_ids(&pdu, &room_id, rules))
                .await?
                .into_iter()
                .next()
                .map(|id| format!("{id} could not be obtained from {origin}")),
        };
        if let Some(why) = unobtainable {
            return self
                .set_aside_unchecked(origin, &pdu, backfilled, &why)
                .await;
        }

        // 4. state before the event
        let (before, met) = self
            .state_before_event(origin, &room_id, &pdu, rules, arrival)
            .await?;
        let mut then = Places::before(self, &room_id, &before);

        // 5. authorisation. The auth events are read from the store when the cache no longer
        // holds them (it is emptied when it grows large, and working out the state above can
        // take a while): a check that cannot find them must never pass for one that succeeded.
        let auth_pdus = self
            .events_by_id(&auth_event_ids(&pdu, &room_id, rules))
            .await?;
        if let Some(lost) = pdu
            .auth_events()
            .iter()
            .find(|id| !auth_pdus.contains_key(*id))
        {
            return Err(Error::Rejected(format!(
                "auth event {lost} is no longer stored"
            )));
        }
        let fetch = |id: &ruma::EventId| {
            auth_pdus
                .get(id)
                .cloned()
                .or_else(|| self.event_cache.get(id))
        };
        let mut rejected_reason: Option<String> = None;
        if let Err(e) = auth::check_state_independent(&pdu, rules, fetch) {
            rejected_reason = Some(e.to_string());
        } else if pdu
            .auth_events()
            .iter()
            .any(|id| auth_pdus.get(id).is_some_and(Pdu::rejected))
        {
            rejected_reason = Some("event references a rejected auth event".into());
        } else if let Err(e) = auth::check_against_auth_events(&pdu, rules, fetch) {
            rejected_reason = Some(e.to_string());
        } else if let Err(e) = then.allow(&pdu, rules).await? {
            rejected_reason = Some(e.to_string());
        }

        if let Some(reason) = rejected_reason {
            tracing::info!(event_id = %pdu.event_id(), %reason, "rejecting event");
            // A rejected event leaves the state as it was; keeping that state group lets later
            // events that build on it be processed without fetching state remotely.
            let state = match &before {
                Before::Group(group) => EventState::Existing(*group),
                Before::Whole(state) if state.is_empty() => EventState::Outlier,
                Before::Whole(state) => all_new(state),
            };
            services
                .store
                .persist_event(PersistEvent {
                    pdu: pdu.with_rejected(true),
                    state,
                    soft_failed: false,
                    backfilled,
                    stream_ordering,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await?;
            // The verdict that counts is the store's, which keeps an outlier that was accepted.
            self.event_cache.forget(pdu.event_id());
            self.note_left_out(&room_id, &pdu, origin, arrival).await;
            return Ok(Outcome::Rejected(reason));
        }

        // Soft fail: passes its own history but not the current state.
        let mut now = Places::now(self, &room_id);
        // Old history fetched by backfill is not judged against today's state.
        let mut soft_failed = false;
        if !backfilled {
            // What is asked below, and the checks need: read at once.
            let mut wanted = auth::auth_types(&pdu, rules)?;
            wanted.extend(ASKED_OF_THE_ROOM.map(|ty| (ty, String::new())));
            now.read(wanted).await?;
            soft_failed = (self.has_held_ban(&room_id, pdu.sender(), rules, &mut now)).await?
                || now.allow(&pdu, rules).await?.is_err()
                    && !self
                        .passes_beyond_gap(&room_id, &pdu, rules, &before)
                        .await?;
        } else if pdu.event_type() == &TimelineEventType::RoomRedaction {
            // It can be the event that lets guests in.
            now.read([(StateEventType::RoomGuestAccess, String::new())])
                .await?;
        }

        // 7. The room's policy server (v1.18): in a room that uses one, an event needs its
        // valid signature, asked for once when missing or invalid; without one it is
        // soft-failed. A signature given now is kept with the event.
        let mut pdu = pdu;
        let mut newly_signed_by = None;
        if !soft_failed
            && !backfilled
            && let Some(policy) = now.policy().await?
        {
            // It may have been asked before the room was locked.
            let ahead = match arrival {
                Arrival::Pushed(_, Some(asked)) => asked.given_to(&pdu, &policy),
                _ => None,
            };
            let signed = match ahead {
                Some(answer) => answer.map(|signed| (signed, true)),
                None => {
                    (self.services)
                        .policy_signed(Some(&policy), pdu.clone(), rules)
                        .await
                }
            };
            match signed {
                Ok((signed, new)) => {
                    pdu = signed;
                    if new {
                        newly_signed_by = Some(policy.via().to_owned());
                    }
                }
                Err(refusal) => {
                    tracing::info!(event_id = %pdu.event_id(), %room_id, via = %policy.via(), %refusal, "soft-failing an event without a valid policy server signature");
                    soft_failed = true;
                }
            }
        }

        // persist with state group
        let state = match pdu.state_tuple() {
            Some((ty, key)) => {
                // The state before an event with several prev events has no group yet. It gets
                // one: what the event replaces, and who may see it, is asked of that state.
                let prev = match &before {
                    Before::Group(group) => Some(*group),
                    Before::Whole(state) if state.is_empty() => None,
                    Before::Whole(state) => {
                        let state = state.clone().into_iter().collect();
                        let store = &self.services.store;
                        let group = store.create_state_group(&room_id, None, &state).await?;
                        self.known_states.stored(&room_id, &before, group);
                        self.remember_meeting(&room_id, met.as_ref(), group);
                        Some(group)
                    }
                };
                EventState::New {
                    prev,
                    delta: vec![((ty, key.to_owned()), pdu.event_id().to_owned())],
                }
            }
            None => match &before {
                Before::Group(group) => EventState::Existing(*group),
                Before::Whole(state) => all_new(state),
            },
        };

        // Not in the cache before it is stored: in rooms of version 1 and 2 an event of another
        // room can take its ID in the meantime. State resolution is given the event itself.
        let next = if soft_failed || backfilled {
            None
        } else {
            self.new_current_state(&room_id, &pdu, rules, &before, arrival)
                .await?
        };
        let (mut delta, extremities, settles) = match next {
            Some(next) => (Some(next.delta), Some(next.tips), next.settles),
            None => (None, None, None),
        };
        let tips = extremities.as_ref().map_or(0, Vec::len);
        let departed = match &mut delta {
            Some(delta) => self.add_departures(&room_id, rules, delta).await,
            None => Vec::new(),
        };

        let delta_applied = delta.is_some();
        let guest_access = touches_guest_access(&pdu, now.events(), delta.as_ref());
        // Someone who has lost the power to redact since may well have redacted old history.
        let powers = if backfilled { &then } else { &now };
        let event = PersistEvent {
            pdu: pdu.clone(),
            state,
            soft_failed,
            backfilled,
            stream_ordering,
            current_state_delta: delta,
            forward_extremities: extremities,
        };
        let persisted = services
            .persist_checked(event, rules, powers.events(), None)
            .await?;
        // Not of an event that was in the timeline before: that keeps its place there, and its group.
        if let Some(group) = persisted.state_group.filter(|_| persisted.written) {
            self.remember_states(&room_id, &before, group, settles);
            // The state before a message is the one after it.
            if !pdu.is_state() && matches!(before, Before::Whole(_)) {
                self.remember_meeting(&room_id, met.as_ref(), group);
            }
        }
        self.wake_departed(departed, persisted.stream_ordering);
        // An event stored before (an outlier, or one rejected then) keeps its old JSON above:
        // the signature goes in by itself.
        if let Some(via) = newly_signed_by {
            self.keep_policy_signature(&pdu, &via).await?;
        }

        if pdu.event_type() == &ruma::events::TimelineEventType::RoomMember
            && pdu
                .state_key()
                .and_then(|k| ruma::OwnedUserId::try_from(k).ok())
                .is_some_and(|u| services.is_local(&u))
        {
            tracing::info!(event_id = %pdu.event_id(), state_key = ?pdu.state_key(), soft_failed, delta = delta_applied, "membership event for local user stored");
        }
        if persisted.held_back {
            tracing::debug!(event_id = %pdu.event_id(), %room_id, "a redaction waits for an event that it may redact");
        } else if !soft_failed {
            if matches!(arrival, Arrival::Fetched { quiet: true, .. }) {
                services.notify_missed_room_event(&pdu, persisted.stream_ordering);
            } else {
                services.notify_room_event(&pdu, persisted.stream_ordering);
            }
            // Old history says nothing about who is in a call now.
            if !backfilled {
                services.rtc_on_event(&pdu);
            }
            self.welcome_joining_server(&room_id, &pdu).await;
            if delta_applied && pdu.is_state() {
                self.recheck_soft_failed_sticky(&room_id).await;
            }
        }
        services.notify_released(&persisted);
        if guest_access {
            services.recheck_guest_access(&room_id);
        }
        self.note_left_out(&room_id, &pdu, origin, arrival).await;
        // What is taken in before a pushed event mostly gets tied up by that one.
        if matches!(arrival, Arrival::Pushed(..)) || tips >= MAX_TIPS {
            services.tie_up_tips(&room_id, tips).await;
        }
        Ok(if soft_failed {
            Outcome::SoftFailed
        } else {
            Outcome::Accepted
        })
    }

    /// What could not be checked of the states that came for an event after a gap is looked at again
    /// later. What comes next builds on the state that the event is stored with.
    async fn note_left_out(
        &self,
        room_id: &RoomId,
        first: &Pdu,
        origin: &ServerName,
        arrival: Arrival<'_>,
    ) {
        if let Arrival::Pushed(states, _) | Arrival::Fetched { states, .. } = arrival {
            let left_out = states.left_out.clone();
            let kept = self.keep_left_out_of_gap(room_id, first.event_id(), origin, left_out);
            if let Err(error) = kept.await {
                tracing::warn!(%room_id, event_id = %first.event_id(), %error, "what was left out of the state after a gap could not be noted");
            }
        }
    }

    /// After the room's state changed: soft-failed sticky events that are still sticky and
    /// pass against the current state now are accepted after all, and reach clients as if they
    /// had just arrived (MSC4354). Once accepted, an event is never soft-failed afterwards.
    pub(crate) async fn recheck_soft_failed_sticky(&self, room_id: &RoomId) {
        let store = &self.services.store;
        let failed = |e: Error| {
            tracing::warn!(error = %e, %room_id, "soft-failed sticky events: lookup failed");
        };
        let candidates = match store
            .soft_failed_sticky_ids(room_id, asaroton_store::now_ts() + 1000)
            .await
        {
            Ok(c) if c.is_empty() => return,
            Ok(c) => self.one_by_one(c).await,
            Err(e) => Err(e.into()),
        };
        let mut candidates = match candidates {
            Ok(c) => c,
            Err(e) => return failed(e),
        };
        let rules = match store.get_room(room_id).await {
            Ok(Some(room)) => match room_version::rules(&room.room_version) {
                Ok(r) => r,
                Err(_) => return,
            },
            _ => return,
        };
        let mut now = Places::now(self, room_id);
        // In a room with a policy server an event also needs its signature. Not asked for
        // here: what was soft-failed for want of it stays so.
        let policy = match now.policy().await {
            Ok(policy) => policy,
            Err(e) => {
                tracing::warn!(error = %e, %room_id, "soft-failed sticky events: no current state");
                return;
            }
        };
        loop {
            let ev = match candidates.next().await {
                Ok(Some(ev)) => ev,
                Ok(None) => return,
                Err(e) => return failed(e),
            };
            if !self
                .services
                .config
                .allows_federation_with(ev.pdu.sender().server_name())
            {
                continue;
            }
            let allowed = match now.allow(&ev.pdu, &rules).await {
                Ok(Ok(())) => {
                    let held = self.has_held_ban(room_id, ev.pdu.sender(), &rules, &mut now);
                    held.await.map(|held| !held)
                }
                refused => refused.map(|_| false),
            };
            match allowed {
                Ok(true) => {}
                Ok(false) => continue,
                Err(e) => {
                    tracing::warn!(error = %e, %room_id, "soft-failed sticky events: no current state");
                    return;
                }
            }
            if let Some(policy) = &policy
                && asaroton_core::policy::needs_signature(ev.pdu.event_type(), ev.pdu.state_key())
                && !policy.signed(ev.pdu.raw(), &rules)
            {
                continue;
            }
            match store.accept_soft_failed_sticky(&ev).await {
                Ok(Some(stream_ordering)) => {
                    tracing::info!(event_id = %ev.event_id(), %room_id, "a soft-failed sticky event passes now and is accepted");
                    self.services.notify_room_event(&ev.pdu, stream_ordering);
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(error = %e, event_id = %ev.event_id(), "accepting a soft-failed sticky event failed");
                }
            }
        }
    }

    /// When `pdu` is the join of the first member of another server, send that server the
    /// presence of our members of the room, and our own sticky events in the room that are
    /// still sticky, oldest first (MSC4354: a server that joins gets them pushed, as the
    /// room's history does not reach it by itself).
    async fn welcome_joining_server(&self, room_id: &RoomId, pdu: &Pdu) {
        if pdu.event_type() != &ruma::events::TimelineEventType::RoomMember {
            return;
        }
        let Some(joiner) = pdu
            .state_key()
            .and_then(|k| ruma::OwnedUserId::try_from(k).ok())
        else {
            return;
        };
        let server = joiner.server_name().to_owned();
        let joined = serde_json::from_str::<Value>(pdu.content().get())
            .ok()
            .and_then(|c| c.get("membership")?.as_str().map(|m| m == "join"))
            .unwrap_or(false);
        if !joined || server == self.services.config.server_name {
            return;
        }
        let store = &self.services.store;
        let first_of_its_server = match store.members_of_server(room_id, &server, 2).await {
            Ok(members) => members.len() == 1,
            Err(e) => {
                tracing::warn!(error = %e, "sticky events for a joining server: members failed");
                return;
            }
        };
        if !first_of_its_server {
            return;
        }
        self.services
            .send_presence_to_joining_server(room_id, &server)
            .await;
        // Not those of erased accounts: "servers SHOULD NOT send it to other homeservers as
        // part of catching up" (the server-server spec on sticky events).
        let erased = match self.services.erased_users().await {
            Ok(erased) => erased,
            Err(e) => {
                tracing::warn!(error = %e, "sticky events for a joining server: erased accounts unknown");
                return;
            }
        };
        let ours: Vec<OwnedEventId> = match store
            .sticky_events_of_server(
                room_id,
                asaroton_store::now_ts() + 1000,
                &self.services.config.server_name,
                STICKY_PUSH_MAX,
            )
            .await
        {
            Ok(events) => events
                .into_iter()
                .filter(|e| {
                    // The server joins after every erasure that there was.
                    let erasures = erased.get(e.pdu.sender()).map_or(&[][..], Vec::as_slice);
                    !gets_redacted(None, erasures, Moment::of(e))
                })
                .map(|e| e.event_id().to_owned())
                .collect(),
            Err(e) => {
                tracing::warn!(error = %e, "sticky events for a joining server failed");
                return;
            }
        };
        if ours.is_empty() {
            return;
        }
        tracing::debug!(%room_id, %server, count = ours.len(), "pushing sticky events to a joining server");
        let fed = self.self_arc();
        for event_id in &ours {
            fed.queue_pdu(vec![server.clone()], event_id).await;
        }
    }

    /// Load events into the cache from the store.
    async fn warm_cache(&self, ids: &[OwnedEventId]) -> Result<()> {
        let missing: Vec<OwnedEventId> = ids
            .iter()
            .filter(|id| !self.event_cache.holds(id))
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let reading = self.event_cache.reading();
        for ev in self.services.store.get_events(&missing).await? {
            reading.keep(&ev.pdu);
        }
        Ok(())
    }

    /// The events of another room among `pdus` themselves and their prev and auth events, as far
    /// as they are stored: one query for them all. That one of `pdus` is stored for another room
    /// can only be in rooms of version 1 and 2, where the sender chooses the ID.
    pub(crate) async fn foreign_links(
        &self,
        room_id: &RoomId,
        pdus: &[Pdu],
    ) -> Result<HashSet<OwnedEventId>> {
        let linked: Vec<OwnedEventId> = pdus
            .iter()
            .flat_map(|p| p.prev_events().iter().chain(p.auth_events()).cloned())
            .chain(pdus.iter().map(|p| p.event_id().to_owned()))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if linked.is_empty() {
            return Ok(HashSet::new());
        }
        Ok(self
            .services
            .store
            .rooms_of_events(&linked)
            .await?
            .into_iter()
            .filter(|(_, room)| room != room_id)
            .map(|(id, _)| id)
            .collect())
    }

    /// The verdict on an event that is kept outside the timeline (an auth or state event
    /// fetched from another server): whether it is to be stored as rejected, going by the
    /// events it has to be checked against. `Err` names one of those that is not stored, in
    /// which case there is no verdict: the event cannot be checked.
    ///
    /// The events are read from the store when the cache does not hold them, with the create
    /// event that newer room versions do not list among the auth events.
    async fn outlier_is_rejected(
        &self,
        pdu: &Pdu,
        room_id: &RoomId,
        rules: &RoomVersionRules,
    ) -> Result<std::result::Result<bool, OwnedEventId>> {
        let cited = self
            .events_by_id(&auth_event_ids(pdu, room_id, rules))
            .await?;
        if let Some(lacking) = pdu.auth_events().iter().find(|id| !cited.contains_key(*id)) {
            return Ok(Err(lacking.clone()));
        }
        // All the auth rules that its auth events decide: the state-independent ones too (the
        // exact set of auth events, in this room; tracker #148), not only the state-dependent.
        let lookup = |id: &ruma::EventId| cited.get(id).cloned();
        Ok(Ok(pdu
            .auth_events()
            .iter()
            .any(|id| cited.get(id).is_some_and(Pdu::rejected))
            || auth::check_size_limits(pdu).is_err()
            || auth::check_state_independent(pdu, rules, lookup)
                .is_err()
            || auth::check_against_auth_events(pdu, rules, lookup)
                .is_err()))
    }

    /// The given events, from the cache or else the store. Events that are not stored are
    /// left out.
    pub(crate) async fn events_by_id(
        &self,
        ids: &[OwnedEventId],
    ) -> Result<HashMap<OwnedEventId, Pdu>> {
        let mut out: HashMap<OwnedEventId, Pdu> = HashMap::new();
        let mut absent: Vec<OwnedEventId> = Vec::new();
        for id in ids {
            match self.event_cache.get(id) {
                Some(p) => {
                    out.insert(id.clone(), p);
                }
                None => absent.push(id.clone()),
            }
        }
        if !absent.is_empty() {
            let reading = self.event_cache.reading();
            for ev in self.services.store.get_events(&absent).await? {
                reading.keep(&ev.pdu);
                out.insert(ev.pdu.event_id().to_owned(), ev.pdu);
            }
        }
        Ok(out)
    }

    /// Have an event that was pushed asked for again later, as the keys to check it or what it builds
    /// on cannot be had now, and its server does not send it a second time (see `recheck`). It is not
    /// stored: it could not be judged.
    async fn come_back_to(&self, origin: &ServerName, room_id: &RoomId, id: &ruma::EventId) {
        let (now, next) = (asaroton_store::now_ts(), self.next_recheck_ts(0));
        let store = &self.services.store;
        let noted = async {
            store.await_auth(id, room_id, origin, now, next).await?;
            store
                .limit_awaiting_auth(room_id, origin, MAX_WAITING)
                .await
        };
        if let Err(e) = noted.await {
            tracing::warn!(event_id = %id, %room_id, error = %e, "an event that has to wait could not be noted");
        }
    }

    /// Keep an event that could not be checked: stored as a rejected outlier, which lets
    /// later events build on it, and listed to be tried again. History that a client asked
    /// for is not listed; the next request for it tries again by itself.
    async fn set_aside_unchecked(
        &self,
        origin: &ServerName,
        pdu: &Pdu,
        backfilled: bool,
        why: &str,
    ) -> Result<Outcome> {
        let services = &self.services;
        let reason = format!("{AUTH_UNAVAILABLE}: {why}");
        // One that was accepted before stays that: others were accepted because of it. And a
        // message out of the history is not kept, so that what is missing there is asked for again.
        let known = services.store.get_event(pdu.event_id()).await?;
        if known.is_none_or(|e| e.pdu.rejected()) && (pdu.is_state() || !backfilled) {
            services
                .store
                .persist_event(PersistEvent {
                    pdu: pdu.with_rejected(true),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await?;
            self.event_cache.forget(pdu.event_id());
        }
        if backfilled {
            tracing::info!(event_id = %pdu.event_id(), %reason, "an event of the room's history could not be checked");
        } else {
            let (now, next) = (asaroton_store::now_ts(), self.next_recheck_ts(0));
            let (store, room_id) = (&services.store, pdu.room_id());
            store
                .await_auth(pdu.event_id(), room_id, origin, now, next)
                .await?;
            store
                .limit_set_aside(room_id, origin, MAX_SET_ASIDE)
                .await?;
            tracing::warn!(
                event_id = %pdu.event_id(), room_id = %pdu.room_id(), sender = %pdu.sender(), %origin, %reason,
                "an event could not be checked and is set aside: an auth event it cites could not be obtained. It will be tried again"
            );
        }
        Ok(Outcome::Rejected(reason))
    }

    /// Make sure every auth event (transitively) is stored, fetching from `origin` if needed.
    ///
    /// A server that could not hand over an event is not asked for it again within
    /// `miss_ttl`: the events of a busy room would otherwise each start a round of requests
    /// for the same unobtainable event.
    pub(crate) async fn ensure_auth_events(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        depth: u32,
        miss_ttl: std::time::Duration,
    ) -> Result<()> {
        if depth > MAX_AUTH_FETCH_DEPTH {
            return Err(Error::Rejected("auth chain too deep".into()));
        }
        let needed = auth_event_ids(pdu, room_id, rules);
        self.warm_cache(&needed).await?;
        let mut have: HashSet<OwnedEventId> = self
            .services
            .store
            .have_events(&needed)
            .await?
            .into_iter()
            .collect();
        if depth == 0 && needed.iter().any(|id| !have.contains(id)) {
            // Ask for the whole auth chain in one go; servers that cannot serve arbitrary
            // events over /event usually can serve /event_auth.
            let fetched = self.fetch_auth_chain(origin, room_id, pdu, rules).await;
            have = self
                .services
                .store
                .have_events(&needed)
                .await?
                .into_iter()
                .collect();
            if needed.iter().any(|id| !have.contains(id)) {
                fetched?;
            }
        }
        for id in needed {
            if have.contains(&id) {
                continue;
            }
            let miss = (origin.to_owned(), id.clone());
            if self
                .auth_misses
                .get(&miss)
                .is_some_and(|at| at.elapsed() < miss_ttl)
            {
                return Err(Error::Rejected(format!(
                    "{id} could not be obtained from {origin} a moment ago"
                )));
            }
            let fetched = match self.fetch_event(origin, &id, rules).await {
                Ok(p) if p.room_id() == room_id => p,
                Ok(_) => {
                    return Err(Error::Rejected(format!(
                        "{origin} gave an event of another room for {id}"
                    )));
                }
                // Not the origin's fault: it is not passed over next time.
                Err(e) if e.is_local() => return Err(e),
                Err(e) => {
                    self.auth_misses.insert(miss, std::time::Instant::now());
                    let why = format!("{id} could not be obtained from {origin}: {e}");
                    return Err(if e.is_no_answer() {
                        Error::Transport(origin.to_owned(), why)
                    } else {
                        Error::Rejected(why)
                    });
                }
            };
            // Recurse first so its own auth events exist, then persist as an outlier.
            if let Err(e) = Box::pin(self.ensure_auth_events(
                origin,
                room_id,
                &fetched,
                rules,
                depth + 1,
                miss_ttl,
            ))
            .await
            {
                if !e.is_local() {
                    self.auth_misses.insert(miss, std::time::Instant::now());
                }
                return Err(e);
            }
            self.auth_misses.remove(&miss);
            let rejected = match self.outlier_is_rejected(&fetched, room_id, rules).await? {
                Ok(rejected) => rejected,
                Err(lost) => {
                    return Err(Error::Rejected(format!(
                        "{lost}, cited by {id}, is no longer stored"
                    )));
                }
            };
            self.services
                .store
                .persist_event(PersistEvent {
                    pdu: fetched.with_rejected(rejected),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await?;
            self.event_cache.forget(fetched.event_id());
        }
        Ok(())
    }

    /// `GET /event_auth/{room}/{event}`: store every event of the auth chain we lack, each
    /// checked against its own auth events (oldest first). Failures are logged, not fatal, but for
    /// [`Error::Waits`] when there was no memory for all of it.
    async fn fetch_auth_chain(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<()> {
        let req = ruma::api::federation::authorization::get_event_authorization::v1::Request::new(
            room_id.to_owned(),
            pdu.event_id().to_owned(),
        );
        let resp = match self.client.send(origin, req).await {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!(%origin, error = %e, "event_auth failed");
                return Ok(());
            }
        };
        let mut chain: Vec<Pdu> = Vec::new();
        let mut share = self.fetched.share();
        let until = tokio::time::Instant::now() + MAX_CHAIN_TIME;
        let mut fetched = Ok(());
        let mut memory: usize = resp.auth_chain.iter().map(|raw| raw.get().len()).sum();
        let mut left_out = LeftOut::default();
        for raw in resp.auth_chain {
            let event =
                self.verified_event_of_room(origin, raw.get(), room_id, rules, "event_auth", None);
            let Ok(event) = tokio::time::timeout_at(until, event).await else {
                tracing::debug!(%origin, event_id = %pdu.event_id(), "it takes too long to check an auth chain");
                break;
            };
            match event {
                Ok(p) => {
                    memory += asaroton_core::canonical::memory_of(p.raw());
                    if memory > MAX_FETCHED_MEMORY {
                        tracing::warn!(%origin, %room_id, event_id = %pdu.event_id(), "not taking in an auth chain that is too large");
                        return Ok(());
                    }
                    // What came before it is stored, so that less is missing the next time.
                    if !share.try_grow_to(memory) {
                        fetched = Err(no_memory(pdu.event_id()));
                        break;
                    }
                    chain.push(p);
                }
                Err(e) => left_out.note(&e),
            }
        }
        left_out.report(origin, room_id, "event_auth");
        let chain = auth_events_first(chain);
        let ids: Vec<OwnedEventId> = chain.iter().map(|p| p.event_id().to_owned()).collect();
        let mut referenced: Vec<OwnedEventId> = chain
            .iter()
            .flat_map(|p| p.auth_events().iter().cloned())
            .collect();
        referenced.extend(ids.iter().cloned());
        if self.warm_cache(&referenced).await.is_err() {
            return fetched;
        }
        let have: HashSet<OwnedEventId> = self
            .services
            .store
            .have_events(&ids)
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();
        for p in chain {
            if have.contains(p.event_id()) {
                continue;
            }
            // An event whose own auth events are not to be had cannot be checked. It is left
            // unstored: a stored rejection would be passed on to everything citing it.
            let rejected = match self.outlier_is_rejected(&p, room_id, rules).await {
                Ok(Ok(rejected)) => rejected,
                Ok(Err(lacking)) => {
                    tracing::info!(event_id = %p.event_id(), auth_event = %lacking, %origin, "not storing an auth chain event: an auth event it cites is unavailable, so it cannot be checked");
                    continue;
                }
                Err(e) => {
                    tracing::warn!(event_id = %p.event_id(), error = %e, "checking an auth chain event failed");
                    continue;
                }
            };
            tracing::info!(event_id = %p.event_id(), rejected, auth = ?p.auth_events(), "auth chain event");
            if let Err(e) = self
                .services
                .store
                .persist_event(PersistEvent {
                    pdu: p.with_rejected(rejected),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
            {
                tracing::warn!(event_id = %p.event_id(), error = %e, "storing auth chain event failed");
                continue;
            }
            self.event_cache.forget(p.event_id());
        }
        fetched
    }

    /// Has the events that were rejected and pass their checks now count as accepted. Returns how
    /// many there were.
    pub(crate) async fn clear_rejected(&self, ids: &[OwnedEventId]) -> Result<u64> {
        let cleared = self.services.store.clear_rejected(ids).await;
        for id in ids {
            self.event_cache.forget(id);
        }
        let (cleared, placed) = cleared?;
        if placed {
            self.services.read_bumps_again();
        }
        Ok(cleared)
    }

    /// One event out of another server's answer: parsed, verified, and of the room asked
    /// about.
    pub(crate) async fn verified_event_of_room(
        &self,
        origin: &ServerName,
        raw: &str,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        delivery: &'static str,
        version: Option<&RoomVersionId>,
    ) -> Result<Pdu> {
        let obj = room_event_object(raw, rules)?;
        let pdu = self
            .parse_and_verify_from(origin, obj, rules, delivery, version)
            .await?;
        of_room(pdu, room_id)
    }

    /// `GET /event/{id}` from a server, as it gives it.
    pub(crate) async fn ask_for_event(
        &self,
        origin: &ServerName,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
    ) -> Result<CanonicalJsonObject> {
        let request = get_event::v1::Request::new(event_id.to_owned());
        let answer = self.client.send_small(origin, request).await?;
        room_event_object(answer.pdu.get(), rules)
    }

    /// `GET /event/{id}` from a server, verified.
    pub async fn fetch_event(
        &self,
        origin: &ServerName,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
    ) -> Result<Pdu> {
        let obj = self.ask_for_event(origin, event_id, rules).await?;
        let pdu = self
            .parse_and_verify_from(origin, obj, rules, "event", None)
            .await?;
        if pdu.event_id() != event_id {
            return Err(Error::Protocol(format!(
                "{origin} returned {} for {event_id}",
                pdu.event_id()
            )));
        }
        Ok(pdu)
    }

    /// The room state immediately before `pdu`, resolved across its prev events: as the state
    /// group holding it if a single existing group does. If not, with what that answer rests on,
    /// for when it gets a group.
    async fn state_before_event(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        arrival: Arrival<'_>,
    ) -> Result<(Before, Option<Met>)> {
        if pdu.is_create() {
            return Ok((Before::Whole(StateMap::new()), None));
        }
        // Mostly its prev events have one state, which is not read then.
        if let Some(groups) = self.groups_before(pdu).await? {
            let mut different = HashSet::new();
            for (group, at) in groups {
                different.insert(self.with_late_state(room_id, rules, group, at).await?);
            }
            if different.len() == 1
                && let Some(&group) = different.iter().next()
            {
                return Ok((self.before_from_group(room_id, group).await?, None));
            }
            let branches: Vec<StateGroupId> = different.into_iter().collect();
            if let Some(group) = self.known_meeting(room_id, rules, &branches).await? {
                return Ok((self.before_from_group(room_id, group).await?, None));
            }
        }
        // What is not known here is asked for first, and what came late is looked at, which can take
        // a place of its own: nobody is waited for with a place.
        let mut afters = Vec::new();
        for prev_id in pdu.prev_events() {
            let stored = self.services.store.get_event(prev_id).await?;
            let after = match stored {
                // Never another room's state (tracker #142; such events are no longer stored).
                Some(prev) if prev.pdu.room_id() != pdu.room_id() => continue,
                Some(StoredEvent {
                    state_group: Some(group),
                    stream_ordering,
                    ..
                }) => After::Group(
                    self.with_late_state(room_id, rules, group, stream_ordering)
                        .await?,
                ),
                stored => {
                    let groups = match &stored {
                        Some(prev) => self.groups_before(&prev.pdu).await?,
                        None => None,
                    };
                    match stored.zip(groups) {
                        // Known but without state (rejected or outlier): the state after its own
                        // prev events tells what it was before it.
                        Some((prev, groups)) => {
                            let mut before = Vec::new();
                            for (group, at) in groups {
                                before.push(self.with_late_state(room_id, rules, group, at).await?);
                            }
                            After::Outlier(prev.pdu, before)
                        }
                        None => After::Told(
                            self.remote_state_after(origin, room_id, prev_id, rules, arrival)
                                .await?,
                        ),
                    }
                }
            };
            afters.push(after);
        }
        if afters.is_empty() {
            return Err(Error::Rejected("event has no prev events".into()));
        }
        // Mostly one of the branches had it all: its group, and not another copy of the state.
        match self.state_where_meet(room_id, afters, rules).await? {
            (Before::Group(group), met) => {
                let before = self.before_from_group(room_id, group).await?;
                self.remember_meeting(room_id, met.as_ref(), group);
                Ok((before, None))
            }
            whole => Ok(whole),
        }
    }

    /// The state of the room where events with these states after them come together.
    async fn state_where_meet(
        &self,
        room_id: &RoomId,
        afters: Vec<After>,
        rules: &RoomVersionRules,
    ) -> Result<(Before, Option<Met>)> {
        let groups: Option<Vec<StateGroupId>> = (afters.iter())
            .map(|after| match after {
                After::Group(group) => Some(*group),
                After::Outlier(..) | After::Told(_) => None,
            })
            .collect();
        if let Some(mut groups) = groups {
            let mut seen = HashSet::new();
            groups.retain(|group| seen.insert(*group));
            if let Some(parted) = self.parted(room_id, &groups).await? {
                let resolved = self.resolve_parted(room_id, rules, &parted, &[]).await?;
                let (state, looked_at) = resolved;
                let met = self.met(&parted.states, looked_at);
                if let Some(group) = parted.states.group_of(&state) {
                    return Ok((Before::Group(group), met));
                }
                let state = parted.whole(&state).await?;
                return self.before_whole(room_id, state, met).await;
            }
        }
        let mut groups: HashSet<StateGroupId> = HashSet::new();
        let mut branches = 0;
        for after in &afters {
            // Each different state once.
            branches += match after {
                After::Group(group) => usize::from(groups.insert(*group)),
                After::Outlier(..) | After::Told(_) => 1,
            };
        }
        let place = self.services.state_place_for_branches(room_id, branches);
        let place = place.await?;
        let mut states = States::default();
        for after in afters {
            match after {
                After::Group(group) => self.add_state(&place, &mut states, group).await?,
                After::Outlier(event, groups) => {
                    let mut before = States::default();
                    for group in groups {
                        self.add_state(&place, &mut before, group).await?;
                    }
                    let state = self.resolve_all(room_id, rules, &before, &[]).await?;
                    let after = self.state_with(state, &event, rules).await?;
                    let group = before.group_of(&after);
                    if !group.is_some_and(|group| states.has(group)) {
                        states.push(group, after);
                    }
                }
                After::Told(state) => states.push(None, state),
            }
        }
        let (resolved, met) = self.resolve_groups(room_id, rules, &states).await?;
        if let Some(group) = states.group_of(&resolved) {
            return Ok((Before::Group(group), met));
        }
        self.before_whole(room_id, resolved, met).await
    }

    /// The state before an event that is that of no group.
    async fn before_whole(
        &self,
        room_id: &RoomId,
        state: StateMap<OwnedEventId>,
        met: Option<Met>,
    ) -> Result<(Before, Option<Met>)> {
        let entries = state.len();
        let state = self.events_of_room(room_id, state).await?;
        // One that is not here may come in.
        let met = met.filter(|_| state.len() == entries);
        Ok((Before::Whole(state), met))
    }

    /// Adds the state of a group to `states`, unless that has it.
    async fn add_state(
        &self,
        _place: &StatePlace,
        states: &mut States,
        group: StateGroupId,
    ) -> Result<()> {
        if !states.has(group) {
            let entries = self.services.store.state_at_group(group).await?;
            states.push(Some(group), state_map(entries));
        }
        Ok(())
    }

    /// The state of the room where these come together.
    pub(crate) async fn resolve_all(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        states: &States,
        pinned: &[Pdu],
    ) -> Result<StateMap<OwnedEventId>> {
        match states.maps.as_slice() {
            [] => Ok(StateMap::new()),
            [only] => Ok(only.clone()),
            maps => {
                let resolved = self
                    .resolve_states(room_id, rules, maps, None, pinned)
                    .await?;
                Ok(resolved.0)
            }
        }
    }

    /// The state where branches with the states of these groups come together, with what that
    /// answer rests on: `None` if it cannot be remembered.
    async fn resolve_groups(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        states: &States,
    ) -> Result<(StateMap<OwnedEventId>, Option<Met>)> {
        if states.maps.len() > 1 && states.groups.iter().all(Option::is_some) {
            let resolved = self
                .resolve_states(room_id, rules, &states.maps, None, &[])
                .await?;
            let (state, looked_at) = resolved;
            return Ok((state, self.met(states, looked_at)));
        }
        Ok((self.resolve_all(room_id, rules, states, &[]).await?, None))
    }

    /// What the answer rests on where these states come together: `None` if it cannot be remembered.
    pub(crate) fn met(&self, states: &States, looked_at: Option<LookedAt>) -> Option<Met> {
        let groups: Option<Vec<StateGroupId>> = states.groups.iter().copied().collect();
        let (ids, as_of) = looked_at?;
        self.event_cache.meetings.met(groups?, &ids, as_of)
    }

    /// The state where branches with the states of these groups come together, if that was worked
    /// out before.
    async fn known_meeting(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        groups: &[StateGroupId],
    ) -> Result<Option<StateGroupId>> {
        let find = || (self.event_cache.meetings).group_of(room_id, groups.iter().copied());
        let Some(group) = find() else {
            return Ok(None);
        };
        // As for what is known of the current state (see `around`): worked out again as well.
        if cfg!(debug_assertions) {
            let place = (self.services).state_place_for_branches(room_id, groups.len());
            let place = place.await?;
            let mut states = States::default();
            for group in groups {
                self.add_state(&place, &mut states, *group).await?;
            }
            let (state, _) = self.resolve_groups(room_id, rules, &states).await?;
            let known = state_map(self.services.store.state_at_group(group).await?);
            // An event can have been written in between.
            if state != known && find() == Some(group) {
                // The labs look for this line (`scripts/fedlab.py`).
                tracing::error!(
                    %room_id, ?groups, group,
                    "what was known of the room's state does not hold"
                );
                #[cfg(test)]
                panic!("what was known of the room's state does not hold");
                #[cfg(not(test))]
                return Ok(None);
            }
        }
        Ok(Some(group))
    }

    /// A group was made of the state before an event, which was worked out from its branches.
    pub(crate) fn remember_meeting(
        &self,
        room_id: &RoomId,
        met: Option<&Met>,
        group: StateGroupId,
    ) {
        if let Some(met) = met {
            let meetings = &self.event_cache.meetings;
            meetings.remember(room_id, met.clone(), group);
        }
    }

    /// The state after the prev events of `pdu`, as groups, each with the place of that event in the
    /// stream. `None` when one of them is not here, or is here without a state.
    pub(crate) async fn groups_before(
        &self,
        pdu: &Pdu,
    ) -> Result<Option<Vec<(StateGroupId, i64)>>> {
        let prevs = pdu.prev_events();
        if prevs.is_empty() && !pdu.is_create() {
            return Ok(None);
        }
        let stored = self.services.store.get_events(prevs).await?;
        let group = |id: &OwnedEventId| {
            let prev = stored.iter().find(|e| e.event_id() == id)?;
            // One that came in after `pdu` was not checked then.
            prev.state_group
                .filter(|_| prev.pdu.room_id() == pdu.room_id())
                .map(|group| (group, prev.stream_ordering))
        };
        Ok(prevs.iter().map(group).collect())
    }

    /// The state after `event`, which has no place in the timeline here, from the state `before`
    /// it: with the event in it, if it is a state event that was allowed there.
    async fn state_with(
        &self,
        mut before: StateMap<OwnedEventId>,
        event: &Pdu,
        rules: &RoomVersionRules,
    ) -> Result<StateMap<OwnedEventId>> {
        let Some((ty, key)) = event.state_tuple().filter(|_| !event.rejected()) else {
            return Ok(before);
        };
        let mut wanted = auth::auth_types(event, rules)?;
        wanted.push((StateEventType::RoomCreate, String::new()));
        let ids: Vec<_> = (wanted.iter())
            .filter_map(|key| before.get(key).cloned())
            .collect();
        let state = self.events_by_id(&ids).await?;
        let state: HashMap<_, _> = (state.into_values())
            .filter_map(|p| Some((p.state_tuple().map(|(ty, key)| (ty, key.to_owned()))?, p)))
            .collect();
        match auth::check_against_state(event, rules, &state) {
            Ok(()) => {
                before.insert((ty, key.to_owned()), event.event_id().to_owned());
            }
            Err(e) => {
                tracing::info!(event_id = %event.event_id(), error = %e, "an event at a gap changes no state: it was not allowed there");
            }
        }
        Ok(before)
    }

    /// The state after an event as the origin tells it: from what was asked for before the room
    /// was locked, or asked for now when nothing was (see [`Arrival`]).
    async fn remote_state_after(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
        arrival: Arrival<'_>,
    ) -> Result<StateMap<OwnedEventId>> {
        match arrival {
            Arrival::Pushed(states, _) | Arrival::Fetched { states, .. } => {
                states.states.get(event_id).cloned().ok_or_else(|| {
                    Error::Rejected(format!("the state after {event_id} is not available"))
                })
            }
            Arrival::Alone { until } => {
                let left = until.saturating_duration_since(std::time::Instant::now());
                let state = self
                    .fetch_state_after(origin, room_id, event_id, rules, left, Lacking::IsLeftOut)
                    .await?;
                Ok(state.0)
            }
        }
    }

    /// The state of the room just after an event whose place in it is not known here. The origin
    /// tells the state before the event, and gives the event itself if that is not here either:
    /// what it changes counts if it passes its checks. Gives the state, and what could not be checked
    /// of it, for looking at that again. History is not.
    ///
    /// A state event that is fetched is kept as an outlier, so that it can be part of the state. A
    /// message is not: that would hide the gap (see `backfill_points`).
    pub(crate) async fn fetch_state_after(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
        time: std::time::Duration,
        lacking: Lacking,
    ) -> Result<(StateMap<OwnedEventId>, LeftOutEvents)> {
        let mut unchecked = LeftOutEvents::new();
        let key = (room_id.to_owned(), event_id.to_owned());
        if let Some(cached) = self.state_after_cache.get(&key)
            && (cached.1 || lacking == Lacking::IsLeftOut)
        {
            return Ok((cached.0.clone(), unchecked));
        }
        let until = tokio::time::Instant::now() + time;
        let too_late = |_| late_state(origin, event_id);
        let stored = self.services.store.get_event(event_id).await?;
        let known = stored.is_some();
        let mut whole = true;
        let mut left_out = HashSet::new();
        let mut without = None;
        let mut event = match stored {
            Some(stored) => Some(of_room(stored.pdu, room_id)?),
            None => {
                let given = self.state_event_at_gap(origin, room_id, event_id, rules);
                let given = tokio::time::timeout_at(until, given).await;
                match given.map_err(too_late)?? {
                    Some((event, Some(why))) => {
                        let why = self.may_go_without(room_id, event_id, why, lacking).await?;
                        without = Some((event, why));
                        None
                    }
                    given => given.map(|(event, _)| event),
                }
            }
        };
        let state = match &event {
            Some(create) if create.is_create() => StateMap::new(),
            _ => {
                let left = until.saturating_duration_since(tokio::time::Instant::now());
                let state;
                (state, left_out, unchecked) = self
                    .fetch_state_before(origin, room_id, event_id, rules, left, lacking)
                    .await?;
                whole &= left_out.is_empty();
                state
            }
        };
        // Only now is it sure that the room goes on.
        if let Some((event, why)) = &without {
            go_without(event_id, why);
            whole = false;
            let silent = match why {
                Error::Unverified(_, server) => server.iter().cloned().collect(),
                _ => Vec::new(),
            };
            unchecked.insert(event_id.to_owned(), LeftOutEvent::new(event, true, silent));
        }
        if let Some(citing) = &event
            && let Some(cited) = (citing.auth_events().iter()).find(|id| left_out.contains(*id))
        {
            go_without_citing(event_id, cited);
            if lacking == Lacking::Waits {
                let event = vec![citing.clone()];
                self.weigh_member_events(room_id, event, rules).await;
            }
            let citing = LeftOutEvent::new(citing, true, Vec::new());
            unchecked.insert(event_id.to_owned(), citing);
            event = None;
        }
        let state = match event {
            Some(event) if known => self.state_with(state, &event, rules).await?,
            Some(event) => {
                let kept = self.keep_state_event(origin, room_id, event.clone(), rules);
                let kept = tokio::time::timeout_at(until, kept).await;
                match kept.map_err(too_late)? {
                    Ok(Some(event)) => self.state_with(state, &event, rules).await?,
                    Ok(None) => state,
                    Err(e @ Error::Unverified(..)) => {
                        if lacking == Lacking::Waits {
                            let event = vec![event.clone()];
                            self.weigh_member_events(room_id, event, rules).await;
                        }
                        let why = self.may_go_without(room_id, event_id, e, lacking).await?;
                        go_without(event_id, &why);
                        whole = false;
                        let event = LeftOutEvent::new(&event, true, Vec::new());
                        unchecked.insert(event_id.to_owned(), event);
                        state
                    }
                    Err(e) => return Err(e),
                }
            }
            None => state,
        };
        let cached = self.state_after_cache.iter();
        let held: usize = cached.map(|cached| cached.0.len()).sum();
        if self.state_after_cache.len() > 5_000 || held + state.len() > STATE_CACHE_ENTRIES {
            self.state_after_cache.clear();
        }
        self.state_after_cache.insert(key, (state.clone(), whole));
        Ok((state, left_out::of_a_gap(unchecked)))
    }

    /// The event that is missing at a gap, from the origin, if it is one that can change the
    /// state, with the reason if it could not be checked. `None` for a message, and for an event that
    /// no server can have accepted.
    async fn state_event_at_gap(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
    ) -> Result<Option<(Pdu, Option<Error>)>> {
        let read = |given: CanonicalJsonObject| {
            let event = Pdu::from_canonical(given.clone(), rules)?;
            Ok((event, given))
        };
        let (event, given) = match self
            .ask_for_event(origin, event_id, rules)
            .await
            .and_then(read)
        {
            Ok(read) => read,
            Err(e @ (Error::Core(_) | Error::Rejected(_))) => {
                tracing::info!(%event_id, %origin, error = %e, "an event at a gap changes no state: it cannot be read");
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        if event.event_id() != event_id {
            return Err(Error::Protocol(format!(
                "{origin} returned {} for {event_id}",
                event.event_id()
            )));
        }
        // Whoever signed a message: it leaves the state as it was.
        let event = of_room(event, room_id)?;
        if !event.is_state() {
            return Ok(None);
        }
        match self
            .parse_and_verify_from(origin, given, rules, "event", None)
            .await
        {
            Ok(event) => Ok(Some((event, None))),
            Err(e @ Error::Unverified(..)) => Ok(Some((event, Some(e)))),
            Err(e @ (Error::Rejected(_) | Error::FederationDenied(_))) => {
                tracing::info!(%event_id, %origin, error = %e, "an event at a gap changes no state: it is not valid");
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Stores a verified state event as an outlier, with the verdict that its auth events give.
    /// `None` when it names an event of another room: that is not kept, and has no effect.
    /// [`Error::Unverified`] when one of its auth events is not to be had.
    pub(crate) async fn keep_state_event(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event: Pdu,
        rules: &RoomVersionRules,
    ) -> Result<Option<Pdu>> {
        let named = std::slice::from_ref(&event);
        if !self.foreign_links(room_id, named).await?.is_empty() {
            return Ok(None);
        }
        if let Err(e) = self
            .ensure_auth_events(origin, room_id, &event, rules, 0, AUTH_MISS_TTL)
            .await
        {
            // That we have no memory for them now is no reason to go without the event.
            return Err(if e.is_local() || matches!(e, Error::Waits(_)) {
                e
            } else {
                Error::Unverified(e.to_string(), None)
            });
        }
        let rejected = (self.outlier_is_rejected(&event, room_id, rules).await?).map_err(|id| {
            Error::Rejected(format!(
                "{id}, cited by {}, is no longer stored",
                event.event_id()
            ))
        })?;
        let event = event.with_rejected(rejected);
        self.services
            .store
            .persist_event(PersistEvent {
                pdu: event.clone(),
                state: EventState::Outlier,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await?;
        self.event_cache.forget(event.event_id());
        Ok(Some(event))
    }

    /// Whether the state after a gap may do without an event that cannot be had, for a reason that
    /// may pass: `why`, which is given back, as an error if not. Such an event holds up what comes
    /// after the gap for some time. Then the room goes on: the server of the event may be gone for
    /// good. So it does when the room has waited twice as long for one such event after another.
    ///
    /// A server that is known to be gone for long is not waited for. Large rooms have members on many
    /// of those, and after an outage of this server each of these rooms has a gap.
    async fn may_go_without(
        &self,
        room_id: &RoomId,
        id: &ruma::EventId,
        why: Error,
        lacking: Lacking,
    ) -> Result<Error> {
        let gone = match &why {
            Error::Unverified(_, Some(server)) if lacking == Lacking::Waits => {
                self.is_gone_for_long(server).await?
            }
            _ => false,
        };
        if lacking == Lacking::Waits && !gone {
            let now = std::time::Instant::now();
            let patience = self.first_recheck_delay() * 5;
            let since = *self.state_lacks.entry(id.to_owned()).or_insert(now);
            let mut room = self.state_waits.entry(room_id.to_owned()).or_insert(now);
            // Another gap, later on.
            if room.elapsed() >= patience * 6 {
                *room = now;
            }
            if since.elapsed() < patience && room.elapsed() < patience * 2 {
                return Err(why);
            }
        }
        Ok(why)
    }

    /// The state of the room just before an event: `/state_ids` from the origin, and the events
    /// that it goes without, with those of them that could not be checked. Makes sure we have all
    /// others (persisting them as outliers), or fails when one is not to be had for now, or cannot
    /// be checked; what is not valid, or what the origin does not have, is left out. What has
    /// arrived is stored all the same, so that a next try has less to ask for. What is here and was
    /// refused is judged again.
    async fn fetch_state_before(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        event_id: &ruma::EventId,
        rules: &RoomVersionRules,
        time: std::time::Duration,
        unverified: Lacking,
    ) -> Result<(StateMap<OwnedEventId>, HashSet<OwnedEventId>, LeftOutEvents)> {
        let until = tokio::time::Instant::now() + time;
        let req = get_room_state_ids::v1::Request::new(event_id.to_owned(), room_id.to_owned());
        // Event IDs only: 64 MiB holds a million of them (#156).
        let resp = self
            .client
            .send_with_timeout(
                origin,
                req,
                time.min(crate::client::LONG_TIMEOUT),
                Some(crate::client::MAX_RESPONSE_BYTES),
            )
            .await?;
        let mut all: Vec<OwnedEventId> = resp.auth_chain_ids;
        all.extend(resp.pdu_ids.iter().cloned());
        // An event of the state that another one cites is in both lists.
        let mut once = HashSet::new();
        all.retain(|id| once.insert(id.clone()));
        let have = self.services.store.have_events(&all).await?;
        let here: HashSet<&OwnedEventId> = have.iter().collect();
        // A few at a time rather than one after another: the state of a busy room can lack
        // hundreds of events (a long chain of member events), and one round trip each in a row
        // outlasted the origin's patience with the transaction that led here. The bound keeps
        // within what a server lets one peer have in flight.
        let mut missing = all;
        missing.retain(|id| !here.contains(id));
        if missing.len() > MAX_STATE_FETCHED {
            return Err(Error::Rejected(format!(
                "{} events of the state are not here, which is too many to fetch",
                missing.len()
            )));
        }
        // What was asked for in vain before comes last.
        missing.sort_by_cached_key(|id| self.state_lacks.contains_key(id));
        let mut results = futures::stream::iter(missing)
            .map(|id: OwnedEventId| async move {
                let result = self.ask_for_event(origin, &id, rules).await;
                (id, result)
            })
            .buffer_unordered(STATE_FETCH_PARALLEL);
        let mut given: Vec<(OwnedEventId, CanonicalJsonObject)> = Vec::new();
        let mut share = self.fetched.share();
        let mut memory = 0;
        let mut unanswered = 0;
        // Why an event of the state is not to be had now, when it may be later. The state would be
        // wrong without it, and kept so in `state_after_cache` and in what is stored.
        let mut lacking = None;
        // What is not to be had now, and what cites that and cannot be checked without it.
        let mut left_out: HashSet<OwnedEventId> = HashSet::new();
        // Told when the room does go on.
        let mut without: Vec<(OwnedEventId, Error)> = Vec::new();
        let mut unchecked = LeftOutEvents::new();
        let in_state: HashSet<&ruma::EventId> = resp.pdu_ids.iter().map(|id| &**id).collect();
        loop {
            let Ok(next) = tokio::time::timeout_at(until, results.next()).await else {
                lacking = Some(late_state(origin, event_id));
                break;
            };
            let Some((id, result)) = next else { break };
            match result {
                Ok(event) => {
                    memory += asaroton_core::canonical::memory_of(&event);
                    if memory > MAX_FETCHED_MEMORY {
                        return Err(Error::Rejected("the state is too large to fetch".into()));
                    }
                    // What came before it is stored, so that less is missing the next time.
                    if !share.try_grow_to(memory) {
                        lacking = Some(no_memory(event_id));
                        break;
                    }
                    given.push((id, event));
                }
                Err(e) if e.is_local() => return Err(e),
                Err(e) if e.may_pass() => {
                    left_out.insert(id.clone());
                    match self.may_go_without(room_id, &id, e, Lacking::Waits).await {
                        Ok(why) => without.push((id, why)),
                        Err(e) => {
                            lacking = Some(e);
                            unanswered += 1;
                            if unanswered > MAX_STATE_UNANSWERED {
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(%id, error = %e, "could not fetch state event");
                    self.state_lacks.remove(&id);
                }
            }
        }
        drop(results);
        // The keys for all of it at once: each server is asked once, also one that is gone.
        let events = given.iter().map(|(_, event)| event.clone());
        let events = events.filter_map(|event| Pdu::from_canonical(event, rules).ok());
        let keys = self.gather_keys(events, rules, Some(until.into_std()));
        let keys = keys.await?;
        let mut fetched: Vec<Pdu> = Vec::new();
        for (id, event) in given {
            // History is not looked at again.
            let copy = (unverified == Lacking::Waits).then(|| event.clone());
            let source = KeySource::Gathered(&keys);
            match self
                .parse_and_verify_with(source, origin, event, rules, "event", None)
                .await
            {
                Ok(p) if p.event_id() == id => fetched.push(p),
                Ok(p) => {
                    tracing::warn!(%id, given = %p.event_id(), %origin, "another event was given for one of the state");
                }
                Err(e) if e.is_local() => return Err(e),
                Err(e @ Error::Unverified(..)) => {
                    left_out.insert(id.clone());
                    let event = copy.and_then(|event| Pdu::from_canonical(event, rules).ok());
                    if let Some(event) = event.filter(|event| event.event_id() == id) {
                        let silent = self.gave_no_answer(&keys, &event, rules);
                        let event = LeftOutEvent::new(&event, in_state.contains(&*id), silent);
                        unchecked.insert(id.clone(), event);
                    }
                    match self.may_go_without(room_id, &id, e, unverified).await {
                        Ok(why) => without.push((id, why)),
                        Err(e) => lacking = Some(e),
                    }
                    continue;
                }
                Err(e) => tracing::warn!(%id, error = %e, "could not verify state event"),
            }
            self.state_lacks.remove(&id);
        }
        if lacking.is_none() {
            for (id, why) in &without {
                go_without(id, why);
            }
        }
        let refused = self.refused_before(&have, &fetched, &mut share, memory);
        fetched.extend(refused.await?);
        // Persist in dependency order (auth events first) as outliers. An event whose auth
        // events are rejected is rejected too; one whose auth events are not to be had cannot
        // be checked and is left unstored (and so out of the state map below).
        let fetched = auth_events_first(fetched);
        let foreign = self.foreign_links(room_id, &fetched).await?;
        let mut restored = 0;
        let mut waiting = Vec::new();
        for p in fetched {
            // An event of another room, or one that names events of another room, has no
            // place in this room's state (tracker #142).
            if p.room_id() != room_id
                || p.prev_events()
                    .iter()
                    .chain(p.auth_events())
                    .any(|e| foreign.contains(e))
                || foreign.contains(p.event_id())
            {
                tracing::info!(event_id = %p.event_id(), %origin, %room_id, "not storing a state event: it is in, or names events of, another room");
                continue;
            }
            let judged = self.outlier_is_rejected(&p, room_id, rules).await?;
            // Also one that is stored as rejected: what could not be checked then is kept so.
            if judged.is_err() && in_state.contains(p.event_id()) {
                waiting.push(p.clone());
            }
            let rejected = match judged {
                Ok(rejected) => rejected,
                Err(cited) if left_out.contains(&cited) => {
                    if lacking.is_none() {
                        go_without_citing(p.event_id(), &cited);
                    }
                    left_out.insert(p.event_id().to_owned());
                    let event = LeftOutEvent::new(&p, in_state.contains(p.event_id()), Vec::new());
                    unchecked.insert(p.event_id().to_owned(), event);
                    continue;
                }
                Err(_) if p.rejected() => continue,
                Err(cited) => {
                    tracing::info!(event_id = %p.event_id(), auth_event = %cited, %origin, "not storing a state event: an auth event it cites is unavailable, so it cannot be checked");
                    continue;
                }
            };
            if p.rejected() {
                // It is stored, and only the verdict can change.
                if !rejected {
                    restored += self.clear_rejected(&[p.event_id().to_owned()]).await?;
                }
                continue;
            }
            self.services
                .store
                .persist_event(PersistEvent {
                    pdu: p.with_rejected(rejected),
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await?;
            self.event_cache.forget(p.event_id());
        }
        if restored > 0 {
            tracing::info!(%room_id, %event_id, restored, "events of the state that had been rejected pass their checks now");
        }
        if unverified == Lacking::Waits {
            self.weigh_member_events(room_id, waiting, rules).await;
        }
        if let Some(why) = lacking {
            return Err(why);
        }
        let mut map = StateMap::new();
        for ids in resp.pdu_ids.chunks(BATCH) {
            let events = self.events_by_id(ids).await?;
            for id in ids {
                if let Some(p) = events.get(id)
                    && p.room_id() == room_id
                    && !p.rejected()
                    && let Some((ty, key)) = p.state_tuple()
                {
                    map.insert((ty, key.to_owned()), id.clone());
                }
            }
        }
        Ok((map, left_out, unchecked))
    }

    /// Those of the events that are `here` outside the timeline and were refused, to be judged again:
    /// what they rest on may have come since. Another server can have brought any number that were
    /// refused for good reason, so no more than [`MOST_JUDGED_AGAIN`], and than there is memory for
    /// beside what is held. What leads back to what `came` now goes first. Of the others it is chance
    /// which ones are taken, each time anew: the rest stays refused until a later gap.
    async fn refused_before(
        &self,
        here: &[OwnedEventId],
        came: &[Pdu],
        share: &mut AnswerShare,
        mut memory: usize,
    ) -> Result<Vec<Pdu>> {
        let store = &self.services.store;
        let mut ids = store.rejected_outliers(here).await?;
        if ids.len() > MOST_JUDGED_AGAIN {
            // It has another order each time.
            let mut others: HashSet<OwnedEventId> = ids.drain(..).collect();
            let mut cited: Vec<_> = came.iter().map(|p| p.event_id().to_owned()).collect();
            for _ in 0..MOST_STEPS {
                if cited.is_empty() || ids.len() >= MOST_JUDGED_AGAIN {
                    break;
                }
                let links = store.auth_citers(&cited, MOST_LINKS).await?.into_iter();
                cited = links.filter_map(|link| others.take(&link.citer)).collect();
                ids.extend(cited.iter().cloned());
            }
            ids.extend(others);
            ids.truncate(MOST_JUDGED_AGAIN);
        }
        let mut refused = Vec::new();
        for ids in ids.chunks(BATCH) {
            for event in self.events_by_id(ids).await?.into_values() {
                memory += event.memory();
                if memory > MAX_FETCHED_MEMORY || !share.try_grow_to(memory) {
                    return Ok(refused);
                }
                refused.push(event);
            }
        }
        Ok(refused)
    }

    /// State resolution over several state maps of one room. With the events that it looked at, and
    /// when that began, if it follows from them and the maps alone and found them all.
    /// `pinned`: events of the maps that are not stored yet (the event being processed); they
    /// are found whatever the event cache holds by then (tracker #127). With `shared` the maps have
    /// no more than the places in which they differ, and so has what comes out (see `state_res`).
    pub(crate) async fn resolve_states(
        &self,
        room_id: &RoomId,
        rules: &RoomVersionRules,
        maps: &[StateMap<OwnedEventId>],
        shared: Option<&dyn Shared>,
        pinned: &[Pdu],
    ) -> Result<(StateMap<OwnedEventId>, Option<LookedAt>)> {
        // The auth chains are worked out only as far as the result depends on them, and only
        // the events the resolution reads are loaded (see `state_res`).
        let started = std::time::Instant::now();
        let as_of = self.event_cache.meetings.now();
        let (resolved, stats) = crate::state_res::resolve(
            &*self.services.store,
            room_id,
            rules,
            maps,
            shared,
            &crate::state_res::Pinned {
                pinned,
                cache: &crate::state_res::Loaded::before(self.event_cache.reading()),
            },
            crate::state_res::WalkLimits::default(),
        )
        .await?;
        let elapsed_ms = started.elapsed().as_millis();
        let c = &stats.chains;
        if c.full_chain {
            // Meant to be rare (a fork far back in the room's history): worth seeing.
            tracing::info!(
                %room_id, states = maps.len(), unconflicted = c.unconflicted,
                conflicted = c.conflicted, open = c.open, walk_visited = c.walk_visited,
                walk_scanned = c.walk_scanned, loaded = stats.loaded,
                below_ms = c.below_time.as_millis(), walk_ms = c.walk_time.as_millis(),
                load_ms = stats.load_time.as_millis(), resolve_ms = stats.resolve_time.as_millis(),
                elapsed_ms,
                "state resolution read the full auth chain of the unconflicted state: the walk went past its limits"
            );
        } else {
            tracing::debug!(
                %room_id, states = maps.len(), whole = shared.is_none(), unconflicted = c.unconflicted,
                conflicted = c.conflicted, below_conflicted = c.below_conflicted, open = c.open,
                walked_for = c.walked_for, walk_visited = c.walk_visited,
                walk_scanned = c.walk_scanned, walk_read = c.walk_read,
                read_unconflicted_links = c.read_unconflicted_links,
                below_reads = c.below_reads, loaded = stats.loaded, reruns = stats.reruns,
                below_ms = c.below_time.as_millis(), walk_ms = c.walk_time.as_millis(),
                load_ms = stats.load_time.as_millis(), resolve_ms = stats.resolve_time.as_millis(),
                elapsed_ms,
                "state resolved"
            );
        }
        let found_all = pinned.is_empty() && stats.unavailable == 0;
        Ok((resolved, found_all.then_some((stats.looked_at, as_of))))
    }

    /// Whether an event that the `current` state of the room does not allow is allowed all the
    /// same, as it comes after events that are missing here: people joined in those.
    ///
    /// First our own state has to allow it once the changes that it rests on are added, in the
    /// order in which they build on one another, as if each came in now. One counts only when it is
    /// newer than what we have in its place and allowed by the state that it meets. So neither the
    /// event nor its server can bring back a power level, a join rule, a membership or an
    /// invitation that was replaced here, nor add one of somebody who may not change it any more.
    ///
    /// Then the two states resolved have to allow it, which is what the room's state becomes with
    /// it. That may not take back anything either: the resolution goes by the power of who wrote an
    /// event before its age. Who is banned in the current state stays out in any case.
    async fn passes_beyond_gap(
        &self,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        before: &Before,
    ) -> Result<bool> {
        let mut current = Places::now(self, room_id);
        let sender = (StateEventType::RoomMember, pdu.sender().to_string());
        let banned = (current.get(sender).await?)
            .and_then(|member| member.content_as::<Value>().ok())
            .is_some_and(|content| content["membership"] == "ban");
        if banned || !self.is_beyond_gap(pdu).await? {
            return Ok(false);
        }
        let place = |event: &Pdu| event.state_tuple().map(|(ty, key)| (ty, key.to_owned()));
        let is_newer = |current: &StatePdus, event: &Pdu| {
            let held = place(event).map(|key| current.get(&key));
            !event.rejected()
                && held.is_some_and(|held| {
                    held.is_none_or(|held| {
                        held.event_id() != event.event_id()
                            && held.origin_server_ts() < event.origin_server_ts()
                    })
                })
        };
        let mut missed: HashMap<OwnedEventId, Pdu> = HashMap::new();
        let mut there = Places::before(self, room_id, before);
        there.read(auth::auth_types(pdu, rules)?).await?;
        let mut look: Vec<Pdu> = there.events().values().cloned().collect();
        while !look.is_empty() {
            current.read(look.iter().filter_map(place)).await?;
            look.retain(|event| is_newer(current.events(), event));
            let mut cited: Vec<OwnedEventId> = (look.iter())
                .flat_map(|event| event.auth_events().iter().cloned())
                .collect();
            missed.extend(look.drain(..).map(|p| (p.event_id().to_owned(), p)));
            if missed.len() > MAX_LOOK_BACK {
                return Ok(false);
            }
            cited.sort_unstable();
            cited.dedup();
            cited.retain(|id| !missed.contains_key(id));
            look = self.events_by_id(&cited).await?.into_values().collect();
        }
        let mut added: HashMap<(StateEventType, String), Pdu> = HashMap::new();
        for event in auth_events_first(missed.into_values().collect()) {
            if let Some(key) = place(&event)
                && current.allow_with(&added, &event, rules).await?.is_ok()
            {
                added.insert(key, event);
            }
        }
        if current.allow_with(&added, pdu, rules).await?.is_err() {
            return Ok(false);
        }

        let place = self.services.state_place_for_event(room_id).await?;
        let now = state_map(self.services.store.current_state(room_id).await?);
        let mut states = States::default();
        states.push(None, self.whole_state(&place, room_id, before).await?);
        states.push(None, now.clone());
        let resolved = self.resolve_all(room_id, rules, &states, &[]).await?;
        // What is held here, and what would come in its place.
        let mut replaced = Vec::new();
        for (key, held) in &now {
            match resolved.get(key) {
                None => return Ok(false),
                Some(new) if new != held => replaced.push((held.clone(), new.clone())),
                Some(_) => {}
            }
        }
        let ids: Vec<OwnedEventId> = (replaced.iter())
            .flat_map(|(held, new)| [held.clone(), new.clone()])
            .collect();
        let events = self.events_by_id(&ids).await?;
        let goes_back = replaced.iter().any(|(held, new)| {
            let (held, new) = (events.get(held), events.get(new));
            let times = held.zip(new);
            times.is_none_or(|(held, new)| new.origin_server_ts() <= held.origin_server_ts())
        });
        if goes_back {
            return Ok(false);
        }
        let resolved = Before::Whole(resolved);
        let mut resolved = Places::before(self, room_id, &resolved);
        Ok(resolved.allow(pdu, rules).await?.is_ok())
    }

    /// Whether `pdu` comes after events that the room's own state here does not count: they are
    /// missing, or were fetched as history later. Seen through what was refused in between, up to
    /// [`MAX_LOOK_BACK`] events.
    async fn is_beyond_gap(&self, pdu: &Pdu) -> Result<bool> {
        let mut seen: HashSet<OwnedEventId> = HashSet::new();
        let mut look = pdu.prev_events().to_vec();
        while !look.is_empty() && seen.len() < MAX_LOOK_BACK {
            look.sort_unstable();
            look.dedup();
            let stored = self.services.store.get_events(&look).await?;
            if stored.len() < look.len() {
                return Ok(true);
            }
            seen.extend(look.drain(..));
            for prev in stored {
                if prev.pdu.rejected() || prev.soft_failed {
                    look.extend(prev.pdu.prev_events().iter().cloned());
                } else if prev.outlier || prev.stream_ordering < 0 {
                    return Ok(true);
                }
            }
            look.retain(|id| !seen.contains(id));
        }
        Ok(false)
    }

    /// What becomes of the room's state and its forward extremities after accepting `pdu`, which
    /// changes the state `before` it on its own branch. `None`: nothing changes.
    async fn new_current_state(
        &self,
        room_id: &RoomId,
        pdu: &Pdu,
        rules: &RoomVersionRules,
        before: &Before,
        arrival: Arrival<'_>,
    ) -> Result<Option<NextState>> {
        let store = &self.services.store;
        // Before anything is read: what is written from here on counts as a change after it.
        let as_of = match store.state_position() {
            Some(position) => position,
            None => store.stream_positions().await?.events,
        };
        let old_ext = store.forward_extremities(room_id).await?;
        // An event that is accepted late (it had been stored as an outlier or as rejected) may
        // have accepted events building on it already. Then it is no tip of the room. A
        // message in that position changes nothing: making it an extremity would only add a
        // loose end that no other server's events ever tie up, and a room can carry just so
        // many of those (a new event names at most twenty prev events). A state event in that
        // position does become an extremity: the events after it were given their state
        // without it, and resolving it against the other tips is what brings it into the
        // room's state.
        if !pdu.is_state()
            && store.get_event(pdu.event_id()).await?.is_some()
            && store.has_accepted_child(pdu.event_id()).await?
        {
            return Ok(None);
        }
        let mut new_ext: Vec<OwnedEventId> = old_ext
            .iter()
            .filter(|e| !pdu.prev_events().contains(e))
            .cloned()
            .collect();
        new_ext.push(pdu.event_id().to_owned());

        // A message leaves the state of its branch as it was, and so that of the room. After a
        // gap the room has two branches: hundreds of messages that are taken in there would
        // each have the same states resolved. The pushed event they lead to does it once.
        if !pdu.is_state()
            && matches!(arrival, Arrival::Fetched { .. })
            && let [prev] = pdu.prev_events()
            && old_ext.contains(prev)
        {
            return Ok(Some(NextState {
                delta: CurrentStateDelta::default(),
                tips: new_ext,
                settles: None,
            }));
        }

        let own = pdu.state_tuple();
        let own = own.map(|(ty, key)| ((ty, key.to_owned()), pdu.event_id().to_owned()));
        let own_group = match before {
            Before::Group(group) if own.is_none() => Some(*group),
            _ => None,
        };
        let mut others: Vec<StoredEvent> = if new_ext.len() == 1 {
            Vec::new()
        } else {
            store.get_events(&new_ext).await?
        };
        others.retain(|other| other.event_id() != pdu.event_id());
        // With one state for all the tips, that is the room's.
        let one_state = new_ext.len() <= MAX_TIPS
            && (others.iter())
                .all(|other| other.state_group.is_none() || other.state_group == own_group);
        // After a message they may be the branches of another event, which came together before.
        let mut branches: Vec<StateGroupId> = Vec::new();
        if !one_state && own_group.is_some() && new_ext.len() <= MAX_TIPS {
            branches.extend(own_group);
            branches.extend(others.iter().filter_map(|other| other.state_group));
        }
        let met = if branches.is_empty() {
            None
        } else {
            self.known_meeting(room_id, rules, &branches).await?
        };
        let there;
        let (before, one_state) = match met {
            Some(group) => {
                there = self.before_from_group(room_id, group).await?;
                (&there, true)
            }
            None => (before, one_state),
        };

        // Then it is the one before the event, with the event in it. Mostly the state before it was
        // the room's already, and nothing else changes.
        if one_state && let Some(delta) = self.quick_changes(room_id, before, own.as_ref()).await? {
            return Ok(Some(NextState {
                delta,
                tips: new_ext,
                settles: Some(Settles {
                    group: met,
                    but: Vec::new(),
                    as_of,
                }),
            }));
        }
        let event = Taken {
            pdu,
            own: own.as_ref(),
            tips: &new_ext,
            others: &others,
            as_of,
        };
        let mut quick = None;
        if !one_state {
            quick = self
                .next_by_differences(room_id, rules, before, event)
                .await?;
            if !cfg!(debug_assertions) && quick.is_some() {
                return Ok(quick);
            }
        }

        // State after this event along its own branch.
        let mut branches = HashSet::from([own_group]);
        if !one_state {
            branches.extend(others.iter().map(|other| other.state_group));
        }
        let place = (self.services).state_place_for_branches(room_id, branches.len());
        let place = place.await?;
        let mut after = self.whole_state(&place, room_id, before).await?;
        if let Some((place, id)) = &own {
            after.insert(place.clone(), id.clone());
        }
        let (new_state, tips, settles) = if one_state {
            let settles = Settles {
                group: met,
                but: Vec::new(),
                as_of,
            };
            (after, new_ext.clone(), Some(settles))
        } else {
            // Resolve across all extremities' states.
            let mut states = States::default();
            states.push(own_group, after);
            let groups: HashMap<&ruma::EventId, Option<StateGroupId>> = others
                .iter()
                .map(|other| (other.event_id(), other.state_group))
                .collect();
            for group in new_ext.iter().filter_map(|id| *groups.get(&**id)?) {
                self.add_state(&place, &mut states, group).await?;
            }
            // The event itself is not stored yet. A message is in none of the states.
            let (resolved, met) = if own_group.is_some() {
                self.resolve_groups(room_id, rules, &states).await?
            } else {
                let pinned = std::slice::from_ref(pdu);
                (
                    self.resolve_all(room_id, rules, &states, pinned).await?,
                    None,
                )
            };
            let tips = without_spare(&new_ext, &others, &states, &resolved, own_group);
            if let Some(group) = states.group_of(&resolved) {
                self.remember_meeting(room_id, met.as_ref(), group);
            }
            let settles = Settles::near(&states, &resolved, as_of);
            (resolved, tips, settles)
        };

        let now = state_map(store.current_state(room_id).await?);
        let next = NextState {
            delta: changes(&now, &new_state),
            tips,
            settles,
        };
        // What is read below takes a place itself.
        drop(place);
        // Only a build with debug assertions gets here with both.
        let same = |quick: &NextState| {
            differing(&quick.delta, &next.delta).is_empty() && quick.tips == next.tips
        };
        if quick.is_some_and(|quick| !same(&quick)) {
            // Something may have been written between the two.
            let quick = self
                .next_by_differences(room_id, rules, before, event)
                .await?;
            if quick.is_some_and(|quick| !same(&quick)) {
                self.differences_were_wrong(room_id, &[]);
            }
        }
        Ok(Some(next))
    }

    /// Remembers which states are known now that an event is stored, which has the state `own`, so
    /// that the next one is compared with less.
    fn remember_states(
        &self,
        room_id: &RoomId,
        before: &Before,
        own: StateGroupId,
        settles: Option<Settles>,
    ) {
        let known = &self.known_states;
        known.stored(room_id, before, own);
        if let Some(Settles { group, but, as_of }) = settles {
            let group = group.unwrap_or(own);
            known.settle(room_id, Settled { group, as_of, but });
        }
    }

    // ------------------------------------------------------------------ EDUs

    /// Takes in what another server says of the presence of its users. Those for whom it is new are
    /// added to `changed`, also when it fails halfway.
    async fn take_presence(
        &self,
        origin: &ServerName,
        presence: PresenceContent,
        changed: &mut Vec<OwnedUserId>,
    ) -> Result<()> {
        let services = &self.services;
        let mut lookups = 0;
        for update in presence.push {
            let user = &update.user_id;
            if user.server_name() != origin
                || user.as_str().len() > MAX_ID_BYTES
                || update.presence.as_str().len() > MAX_ID_BYTES
            {
                continue;
            }
            // With many users known, only those that somebody here can see are added.
            if !services.presence.has_room_for(user) {
                lookups += 1;
                if lookups > MAX_PRESENCE_LOOKUPS
                    || (services.store.rooms_for_user(user, "join").await?).is_empty()
                {
                    continue;
                }
            }
            if services
                .presence
                .set_remote(user, update.presence, update.status_msg)
            {
                changed.push(user.clone());
            }
        }
        Ok(())
    }

    async fn handle_edu(&self, origin: &ServerName, edu: Edu) -> Result<()> {
        let services: &Services = &self.services;
        match edu {
            Edu::Typing(t) => {
                if t.user_id.server_name() != origin
                    || !services.server_acl_allows(&t.room_id, origin).await?
                {
                    return Ok(());
                }
                if services.is_joined(&t.room_id, &t.user_id).await? {
                    services
                        .set_typing(
                            &t.room_id,
                            &t.user_id,
                            t.typing,
                            // A safety net for a server that never says its user stopped.
                            // Servers refresh a notice while typing goes on (Synapse every
                            // 40 seconds), so this has to be longer than that.
                            std::time::Duration::from_secs(60),
                        )
                        .await;
                }
            }
            Edu::Receipt(r) => {
                for (room_id, map) in r.receipts {
                    if !services.server_acl_allows(&room_id, origin).await? {
                        continue;
                    }
                    // The newest of the room's receipts: the wake-up waits for that one. None
                    // when all of them were where they are now.
                    let mut newest = None;
                    for (user_id, data) in map.read {
                        // Only a member's receipt, for an event of the room (tracker #145: a
                        // receipt was taken from any user of the origin, for any room). An
                        // event we do not have yet is taken: the receipt may come first.
                        if user_id.server_name() != origin
                            || !services.is_joined(&room_id, &user_id).await?
                        {
                            continue;
                        }
                        // One receipt per user and thread is kept: the last of the IDs.
                        let Some(event_id) = data.event_ids.last().cloned() else {
                            continue;
                        };
                        let thread_id = match &data.data.thread {
                            ruma::events::receipt::ReceiptThread::Main => Some("main".to_owned()),
                            ruma::events::receipt::ReceiptThread::Thread(id) => {
                                Some(id.to_string())
                            }
                            _ => None,
                        };
                        if !services
                            .is_place_for_receipt(&room_id, &event_id, thread_id.as_deref())
                            .await?
                        {
                            continue;
                        }
                        let ts = data.data.ts.map_or(0, |t| u64::from(t.0));
                        let at = services
                            .store
                            .set_receipt(asaroton_store::Receipt {
                                room_id: room_id.clone(),
                                user_id: user_id.clone(),
                                receipt_type: "m.read".into(),
                                thread_id,
                                event_id,
                                data: serde_json::json!({ "ts": ts }),
                                stream_id: 0,
                            })
                            .await?;
                        newest = newest.max(at);
                    }
                    if let Some(newest) = newest {
                        services.wake_when_reportable(
                            asaroton_store::SyncStream::Receipts,
                            newest,
                            vec![Notification::RoomEphemeral { room_id }],
                        );
                    }
                }
            }
            Edu::Presence(p) => {
                let mut changed = Vec::new();
                let taken = self.take_presence(origin, p, &mut changed).await;
                services.remote_presence_changed(changed);
                taken?;
            }
            Edu::DeviceListUpdate(d) => self.device_list_update(origin, d).await?,
            Edu::SigningKeyUpdate(s) => self.signing_key_update(origin, s).await?,
            Edu::DirectToDevice(d) => {
                if d.sender.server_name() != origin {
                    return Ok(());
                }
                // Every device gets a copy of the type and the sender as well.
                let ev_type = d.ev_type.to_string();
                let longest = [d.sender.as_str(), d.message_id.as_str(), &ev_type]
                    .map(str::len)
                    .into_iter()
                    .max();
                if longest > Some(MAX_ID_BYTES) {
                    tracing::info!(%origin, longest, "not taking in a to-device message with a type, sender or ID that is too long");
                    return Ok(());
                }
                let mut memory = 0;
                let mut messages: BTreeMap<OwnedUserId, BTreeMap<String, Value>> = BTreeMap::new();
                for (user, per_device) in d.messages {
                    if !services.is_local(&user) {
                        continue;
                    }
                    let mut m = BTreeMap::new();
                    for (dev, content) in per_device {
                        let key = match dev {
                            ruma::to_device::DeviceIdOrAllDevices::DeviceId(id) => id.to_string(),
                            ruma::to_device::DeviceIdOrAllDevices::AllDevices => "*".to_owned(),
                        };
                        // Every device of the user gets a copy of its own.
                        let size = content.json().get().len();
                        if size > auth::MAX_EVENT_BYTES {
                            tracing::info!(%origin, %user, size, "not taking in a to-device message that is larger than an event may be");
                            continue;
                        }
                        let json = content.json().get();
                        memory += asaroton_core::canonical::memory_as_values(json.as_bytes());
                        if memory > MAX_TO_DEVICE_MEMORY {
                            tracing::info!(%origin, "not taking in the rest of a to-device message that is too large");
                            break;
                        }
                        match serde_json::from_str(json) {
                            Ok(v) if asaroton_core::canonical::numbers_are_short(&v) => {
                                m.insert(key, v);
                            }
                            _ => {
                                tracing::debug!(%origin, %user, "not taking in a to-device message that cannot be stored as it is");
                            }
                        }
                    }
                    messages.insert(user, m);
                }
                // Once per message ID: a transaction that failed on a local error comes
                // again, also when its to-device messages were taken in the first time.
                let new = services
                    .receive_remote_to_device(
                        origin,
                        d.message_id.as_str(),
                        &d.sender,
                        &ev_type,
                        &messages,
                    )
                    .await?;
                if !new {
                    tracing::debug!(%origin, message_id = %d.message_id, "a to-device message that was taken in before is not taken in again");
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// A join event may arrive from the resident server that authorised it rather than from the
/// joining user's server (restricted rooms).
pub(crate) fn is_join_via(pdu: &Pdu, origin: &ServerName) -> bool {
    if pdu.event_type() != &ruma::events::TimelineEventType::RoomMember {
        return false;
    }
    let Ok(content) = serde_json::from_str::<Value>(pdu.content().get()) else {
        return false;
    };
    content
        .get("join_authorised_via_users_server")
        .and_then(|v| v.as_str())
        .and_then(|u| OwnedUserId::try_from(u).ok())
        .is_some_and(|u| u.server_name() == origin)
}

/// Helper used by callers that need a `StoredEvent` for a freshly processed PDU.
pub fn stored_from(
    pdu: Pdu,
    stream_ordering: i64,
    state_group: Option<StateGroupId>,
) -> StoredEvent {
    StoredEvent {
        pdu,
        stream_ordering,
        state_group,
        soft_failed: false,
        outlier: false,
        redacted: false,
        redacted_thread: None,
        received_ts: asaroton_store::now_ts(),
    }
}

/// Servers in a room, excluding ours.
pub async fn remote_servers_in_room(
    services: &Services,
    room_id: &RoomId,
) -> Result<Vec<OwnedServerName>> {
    Ok(services
        .store
        .servers_in_room(room_id)
        .await?
        .into_iter()
        .filter(|s| *s != services.config.server_name)
        .collect())
}

/// The room version a create event declares, for rooms we do not have yet.
pub fn room_version_of_create(create: &CanonicalJsonObject) -> Option<RoomVersionId> {
    match create.get("content")?.as_object()?.get("room_version") {
        None => Some(RoomVersionId::V1),
        Some(v) => RoomVersionId::try_from(v.as_str()?).ok(),
    }
}

#[cfg(test)]
mod beyond_gap_tests;
#[cfg(test)]
mod held_ban_tests;
#[cfg(test)]
mod known_state_tests;
#[cfg(test)]
mod late_tests;
#[cfg(test)]
mod meeting_tests;
#[cfg(test)]
mod parted_tests;
#[cfg(test)]
mod state_place_tests;
#[cfg(test)]
mod written_tests;

#[test]
fn mismatch_diagnostics_keep_private_fields_out_of_logs() {
    use asaroton_core::{SigningKey, builder::PduBuilder};
    use ruma::{room_id, server_name, user_id};

    let version = RoomVersionId::V11;
    let rules = room_version::rules(&version).unwrap();
    let peer = server_name!("relay.test");
    let sender = server_name!("author.test");
    let event = PduBuilder::new(
        user_id!("@private:author.test").to_owned(),
        TimelineEventType::from("custom.private"),
    )
    .room_id(room_id!("!private:author.test").to_owned())
    .content(&serde_json::json!({"body":"secret"}))
    .unwrap()
    .build(&rules, &SigningKey::generate("test").unwrap(), sender)
    .unwrap();

    let (reader, writer) = std::io::pipe().unwrap();
    let log = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(std::sync::Mutex::new(writer))
        .finish();
    tracing::subscriber::with_default(log, || {
        let stripped = redact_mismatch(&event, &rules, peer, "backfill", Some(&version)).unwrap();
        assert_eq!(stripped.content().get(), "{}");
        redact_mismatch(&stripped, &rules, peer, "backfill", Some(&version)).unwrap();
        redact_mismatch(&event, &rules, peer, "event", None).unwrap();
        redact_mismatch(&event, &rules, sender, "incoming", Some(&version)).unwrap();
    });
    let text = std::io::read_to_string(reader).unwrap();
    for field in [
        "secret",
        "private",
        "relay.test",
        "author.test",
        event.event_id().as_str(),
    ] {
        assert!(!text.contains(field));
    }
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["level"], "WARN");
    let fields = &rows[0]["fields"];
    assert_eq!(fields["room_version"], "11");
    assert_eq!(fields["delivery"], "backfill");
    assert_eq!(fields["event_type"], "other");
    assert_eq!(fields["forwarded"], true);
    assert!(fields["peer"].is_u64());
    assert_eq!(rows[1]["level"], "DEBUG");
    assert_eq!(rows[2]["fields"]["peer"], fields["peer"]);
    assert!(rows[2]["fields"].get("room_version").is_none());
    assert_eq!(rows[3]["fields"]["forwarded"], false);
}
