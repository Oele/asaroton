//! Asking a room's policy server for its signature (`POST /_matrix/policy/v1/sign`, Matrix
//! v1.18), for our own events and for those of other servers that arrive without one.
//!
//! The request has a short timeout: the event waits for the answer, and with it the room
//! (the room lock is held). A policy server that could not be reached at all is not asked
//! again for a little while; until then every event that needs it fails at once instead of
//! each waiting out the timeout. Refusals are not remembered: the next event is asked about.
//!
//! For the events of a transaction the policy servers are asked before the first of them is
//! taken in, several side by side ([`Federation::ask_policy_servers_ahead`]).
//!
//! The spec has a refusal passed to the client verbatim. Only the answers it defines for
//! `/sign` are (400, 403, 404 and 429, with the errcodes listed there): the policy server is
//! whoever a room's admins name, and errcodes such as `M_UNKNOWN_TOKEN` or
//! `M_CONSENT_NOT_GIVEN` make clients sign out or show a link. Any other answer becomes a
//! plain 403 `M_FORBIDDEN` with the policy server's message.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

use asaroton_core::{
    Pdu,
    policy::{KEY_ID, RoomPolicy, needs_signature},
    room_version,
};
use asaroton_service::rooms::{policy::PolicyRefusal, power::StatePdus};
use futures::future::join_all;
use ruma::{
    EventId, OwnedEventId, OwnedServerName, RoomId, ServerName,
    api::federation::policy::sign_event, events::TimelineEventType,
    room_version_rules::RoomVersionRules,
};
use serde_json::{json, value::RawValue};
use tokio::sync::Semaphore;

use crate::{Error, Federation, Result, around::Places, receive::RoomPdus};

/// How long the policy server gets to answer, all told (finding it included).
pub(crate) const SIGN_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a policy server that could not be reached is taken to be down.
const DOWN_FOR: Duration = Duration::from_secs(30);
/// The most a `/sign` answer may hold: one signature, or an error.
const MAX_ANSWER: usize = 64 * 1024;
/// The longest wait a relayed rate limit may ask of a client.
const MAX_RETRY_AFTER_MS: u64 = 60_000;
/// The longest message of a policy server that is passed on.
const MAX_MESSAGE: usize = 1000;
/// How many events of one transaction are asked about at the same time, and how many of those at
/// one policy server.
const MAX_ASKED_AHEAD: usize = 16;
const MAX_SIDE_BY_SIDE: usize = 8;

/// What the policy server of a room said of an event before the event was taken in.
#[derive(Debug)]
pub(crate) struct AskedAhead {
    policy: RoomPolicy,
    /// The signature, which is valid.
    answer: std::result::Result<String, PolicyRefusal>,
}

impl AskedAhead {
    /// The event with the signature, or the refusal. `None` when the room has another policy server
    /// by now.
    pub(crate) fn given_to(
        &self,
        pdu: &Pdu,
        policy: &RoomPolicy,
    ) -> Option<std::result::Result<Pdu, PolicyRefusal>> {
        let sign = |signature| pdu.with_signature(policy.via().as_str(), KEY_ID, signature);
        (self.policy == *policy).then(|| self.answer.clone().map(sign))
    }
}

/// An event that waits for the signature of its room's policy server.
struct Unsigned {
    pdu: Pdu,
    policy: RoomPolicy,
    rules: RoomVersionRules,
    /// Whether it takes what comes before it in the transaction for its sender to be allowed this,
    /// such as their join.
    rests_on_others: bool,
}

impl Federation {
    /// Asks the policy servers about the events of a transaction that need a signature and have no
    /// valid one, going by the rooms as they are now and what the transaction makes of them. No room
    /// is locked meanwhile. An event that is not in the answer is asked about when its turn comes, as
    /// is one whose room has another policy server by then.
    pub(crate) async fn ask_policy_servers_ahead(
        &self,
        origin: &ServerName,
        by_room: &RoomPdus,
    ) -> HashMap<OwnedEventId, AskedAhead> {
        let mut by_server: BTreeMap<OwnedServerName, VecDeque<Unsigned>> = BTreeMap::new();
        for (room_id, pdus) in by_room {
            match self.unsigned_events(origin, room_id, pdus).await {
                Ok(events) => {
                    for event in events {
                        let via = event.policy.via().to_owned();
                        by_server.entry(via).or_default().push_back(event);
                    }
                }
                // It comes up again when the events are taken in.
                Err(e) => tracing::debug!(%room_id, error = %e, "not asking a policy server ahead"),
            }
        }
        let places = Semaphore::new(MAX_ASKED_AHEAD);
        let asked = by_server.into_values();
        let answers = join_all(asked.map(|events| self.ask_about(events, &places))).await;
        answers.into_iter().flatten().collect()
    }

    /// Those of a room's events that its policy server has to sign yet. Left out is what would be
    /// refused before that is looked at, and what a user of another server than `origin` sent: that
    /// can need keys that are not here.
    async fn unsigned_events(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdus: &[Box<RawValue>],
    ) -> Result<Vec<Unsigned>> {
        let mut now = Places::now(self, room_id);
        // For nearly all rooms that is all.
        let Some(mut policy) = now.policy().await? else {
            return Ok(Vec::new());
        };
        let services = &self.services;
        let Some(room) = services.store.get_room(room_id).await? else {
            return Ok(Vec::new());
        };
        if !services.server_acl_allows(room_id, origin).await?
            || !self.we_are_in_room(room_id).await?
        {
            return Ok(Vec::new());
        }
        let rules = room_version::rules(&room.room_version)?;
        let mut events: Vec<Unsigned> = Vec::new();
        // The state events among them, and all of them.
        let (mut changes, mut seen) = (StatePdus::new(), HashSet::new());
        for raw in pdus {
            let Ok(object) = crate::receive::event_object(raw.get()) else {
                continue;
            };
            let Ok(pdu) = self.parse_and_verify(origin, object, &rules).await else {
                continue;
            };
            if pdu.sender().server_name() != origin
                || pdu.prev_events().is_empty()
                || !seen.insert(pdu.event_id().to_owned())
                || self.is_placed(&pdu).await?
            {
                continue;
            }
            if now.allow_with(&changes, &pdu, &rules).await?.is_err() {
                continue;
            }
            let rests_on_others = !changes.is_empty() && now.allow(&pdu, &rules).await?.is_err();
            if let Some((ty, key)) = pdu.state_tuple() {
                changes.insert((ty, key.to_owned()), pdu.clone());
            }
            if !needs_signature(pdu.event_type(), pdu.state_key()) {
                // What follows it is for the policy server that it names.
                let Some(next) = RoomPolicy::from_content(pdu.content()) else {
                    break;
                };
                if !services.store.server_in_room(room_id, next.via()).await? {
                    break;
                }
                policy = next;
            } else if policy.via() != services.config.server_name
                && !policy.signed(pdu.raw(), &rules)
            {
                events.push(Unsigned {
                    pdu,
                    policy: policy.clone(),
                    rules: rules.clone(),
                    rests_on_others,
                });
            }
        }
        Ok(events)
    }

    /// Asks one policy server about these events: about one, then two, and so on up to
    /// [`MAX_SIDE_BY_SIDE`] for as long as it answers them all. One that takes them one at a time
    /// would let the last of many wait too long. So a failure counts only for an event that was
    /// asked about alone; the others are asked about again when their turn comes. Once it refuses
    /// the membership of somebody, their messages that need it are left out.
    async fn ask_about(
        &self,
        mut events: VecDeque<Unsigned>,
        places: &Semaphore,
    ) -> Vec<(OwnedEventId, AskedAhead)> {
        let mut answers = Vec::with_capacity(events.len());
        let (mut width, mut most) = (1, MAX_SIDE_BY_SIDE);
        loop {
            let round: Vec<Unsigned> = events.drain(..width.min(events.len())).collect();
            let alone = round.len() == 1;
            let Some(via) = round.first().map(|event| event.policy.via().to_owned()) else {
                break;
            };
            let asked = join_all(round.iter().map(|event| async move {
                let _place = places.acquire().await;
                self.ask_ahead(event, alone).await
            }));
            let mut failed = false;
            for (event, answer) in round.iter().zip(asked.await) {
                let failure = answer.as_ref().is_err_and(is_failure);
                failed |= failure;
                if answer.is_err()
                    && !failure
                    && event.pdu.event_type() == &TimelineEventType::RoomMember
                {
                    let (room_id, who) = (event.pdu.room_id(), event.pdu.state_key());
                    events.retain(|other| {
                        !other.rests_on_others
                            || other.pdu.room_id() != room_id
                            || Some(other.pdu.sender().as_str()) != who
                    });
                }
                if alone || !failure {
                    let policy = event.policy.clone();
                    let asked = AskedAhead { policy, answer };
                    answers.push((event.pdu.event_id().to_owned(), asked));
                }
            }
            // Down: that is remembered, and nobody has to wait for it again.
            if alone && failed && self.policy_down.contains_key(&via) {
                break;
            }
            if failed {
                most = (width / 2).max(1);
                width = 1;
            } else {
                width = (width * 2).min(most);
            }
        }
        answers
    }

    async fn ask_ahead(
        &self,
        event: &Unsigned,
        alone: bool,
    ) -> std::result::Result<String, PolicyRefusal> {
        let Unsigned {
            pdu, policy, rules, ..
        } = event;
        let via = policy.via();
        let signature = if alone {
            self.ask_policy_server(via, pdu).await?
        } else {
            // This does not tell whether it is down.
            let asked = self.request_signature(via, pdu).await;
            asked.map_err(|(refusal, _)| refusal)?
        };
        let signed = pdu.with_signature(via.as_str(), KEY_ID, signature.clone());
        if policy.signed(signed.raw(), rules) {
            Ok(signature)
        } else {
            Err(PolicyRefusal::BadSignature)
        }
    }

    /// Ask `via` to sign `pdu`; its signature, not yet checked.
    pub(crate) async fn ask_policy_server(
        &self,
        via: &ServerName,
        pdu: &Pdu,
    ) -> std::result::Result<String, PolicyRefusal> {
        if let Some(at) = self.policy_down.get(via).map(|at| *at)
            && at.elapsed() < DOWN_FOR
        {
            return Err(PolicyRefusal::Unavailable(format!(
                "not reachable {}s ago",
                at.elapsed().as_secs()
            )));
        }
        match self.request_signature(via, pdu).await {
            Ok(signature) => {
                self.policy_down.remove(via);
                Ok(signature)
            }
            Err((refusal, unreachable)) => {
                if unreachable {
                    self.policy_down.insert(via.to_owned(), Instant::now());
                } else {
                    self.policy_down.remove(via);
                }
                Err(refusal)
            }
        }
    }

    /// The request itself. With a refusal comes whether the policy server could not be reached.
    async fn request_signature(
        &self,
        via: &ServerName,
        pdu: &Pdu,
    ) -> std::result::Result<String, (PolicyRefusal, bool)> {
        let body = serde_json::value::to_raw_value(&asaroton_core::canonical::to_json_value(
            pdu.to_federation_json(),
        ))
        .map_err(|e| {
            let why = format!("cannot encode the event: {e}");
            (PolicyRefusal::Unavailable(why), false)
        })?;
        let request = sign_event::v1::Request::new(body);
        let answer = tokio::time::timeout(
            SIGN_TIMEOUT,
            self.client
                .send_with_timeout(via, request, SIGN_TIMEOUT, Some(MAX_ANSWER)),
        )
        .await;
        match answer {
            Ok(Ok(response)) => response
                .ed25519_signature(via)
                .map(str::to_owned)
                .ok_or((PolicyRefusal::BadSignature, false)),
            Ok(Err(e)) => {
                let unreachable = matches!(e, Error::Transport(..) | Error::Discovery(..));
                Err((refusal_for(&e), unreachable))
            }
            Err(_) => {
                let why = format!("no answer within {}s", SIGN_TIMEOUT.as_secs());
                Err((PolicyRefusal::Unavailable(why), true))
            }
        }
    }

    /// Before a resident-server endpoint (`/send_join`, `/send_leave`, `/send_knock`) takes
    /// an event in: the event signed by the room's policy server. The joining (leaving,
    /// knocking) server could not ask, not knowing the room's state. A refusal fails the
    /// request with the policy server's error, so that server knows the event did not get
    /// in; it is not stored. A server the room's ACL denies is not asked about: the event is
    /// refused for that right after.
    pub(crate) async fn policy_sign_for_resident_endpoint(
        &self,
        origin: &ServerName,
        room_id: &RoomId,
        pdu: Pdu,
        rules: &ruma::room_version_rules::RoomVersionRules,
    ) -> Result<Pdu> {
        let Some(policy) = self.services.room_policy(room_id).await? else {
            return Ok(pdu);
        };
        if !self.services.server_acl_allows(room_id, origin).await? {
            return Ok(pdu);
        }
        let event_id = pdu.event_id().to_owned();
        self.services
            .policy_signed(Some(&policy), pdu, rules)
            .await
            .map(|(signed, _)| signed)
            .map_err(|refusal| {
                tracing::info!(%room_id, %event_id, via = %policy.via(), %refusal, "the policy server did not sign an event for a resident endpoint; refused");
                Error::Service(refusal.into_error(policy.via()))
            })
    }

    /// Whether one of our own events, already stored, may go out to the room's other
    /// servers: in a room with a policy server only with its signature, which is asked for
    /// and stored with the event when it lacks one. For our join through another server,
    /// whose state we only know once joined.
    pub(crate) async fn policy_signed_for_fan_out(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        rules: &ruma::room_version_rules::RoomVersionRules,
    ) -> Result<bool> {
        let Some(policy) = self.services.room_policy(room_id).await? else {
            return Ok(true);
        };
        let Some(stored) = self.services.store.get_event(event_id).await? else {
            return Ok(false);
        };
        let pdu = stored.pdu;
        if !needs_signature(pdu.event_type(), pdu.state_key()) || policy.signed(pdu.raw(), rules) {
            return Ok(true);
        }
        match self.services.policy_signed(Some(&policy), pdu, rules).await {
            Ok((signed, _)) => {
                self.keep_policy_signature(&signed, policy.via()).await?;
                Ok(true)
            }
            Err(refusal) => {
                tracing::info!(%room_id, %event_id, via = %policy.via(), %refusal, "the policy server did not sign our event; it is not sent to the other servers");
                Ok(false)
            }
        }
    }

    /// Store a policy server's signature that `pdu` gained after it was first stored.
    pub(crate) async fn keep_policy_signature(&self, pdu: &Pdu, via: &ServerName) -> Result<()> {
        let signature = pdu
            .raw()
            .get("signatures")
            .and_then(|s| s.as_object())
            .and_then(|s| s.get(via.as_str()))
            .and_then(|s| s.as_object())
            .and_then(|s| s.get(KEY_ID))
            .and_then(|s| s.as_str());
        if let Some(signature) = signature {
            self.services
                .store
                .add_event_signature(pdu.event_id(), via.as_str(), KEY_ID, signature)
                .await?;
            self.event_cache.forget(pdu.event_id());
        }
        Ok(())
    }
}

/// Whether the policy server may well answer the same question at another moment.
fn is_failure(refusal: &PolicyRefusal) -> bool {
    match refusal {
        PolicyRefusal::Answered { status, .. } => *status == http::StatusCode::TOO_MANY_REQUESTS,
        PolicyRefusal::BadSignature => false,
        PolicyRefusal::Unavailable(_) => true,
    }
}

/// What a failed `/sign` request means. A Matrix error from the policy server is its answer
/// (see the module's note on which are passed on as they came); anything else (no
/// connection, a timeout, a server error, an error page from a proxy, a success that is no
/// signature map) means it is not available.
fn refusal_for(error: &Error) -> PolicyRefusal {
    let Error::RemoteError { status, body, .. } = error else {
        return PolicyRefusal::Unavailable(error.to_string());
    };
    if status.is_server_error() {
        return PolicyRefusal::Unavailable(format!("answered {status}"));
    }
    let Some(body) = matrix_error(body) else {
        return PolicyRefusal::Unavailable(format!("answered {status} without a Matrix error"));
    };
    let errcode = body.get("errcode").and_then(|e| e.as_str()).unwrap_or("");
    let message: String = body
        .get("error")
        .and_then(|e| e.as_str())
        .unwrap_or("")
        .chars()
        .take(MAX_MESSAGE)
        .collect();
    let defined = matches!(
        (status.as_u16(), errcode),
        (400, "M_FORBIDDEN" | "M_BAD_JSON" | "M_NOT_JSON")
            | (403, "M_FORBIDDEN")
            | (404, "M_NOT_FOUND" | "M_UNRECOGNIZED")
            | (429, "M_LIMIT_EXCEEDED")
    );
    if !defined {
        return PolicyRefusal::Answered {
            status: http::StatusCode::FORBIDDEN,
            body: json!({ "errcode": "M_FORBIDDEN", "error": message }),
        };
    }
    let mut relayed = json!({ "errcode": errcode, "error": message });
    if let Some(ms) = body
        .get("retry_after_ms")
        .and_then(serde_json::Value::as_u64)
    {
        relayed["retry_after_ms"] = json!(ms.min(MAX_RETRY_AFTER_MS));
    }
    PolicyRefusal::Answered {
        status: *status,
        body: relayed,
    }
}

/// The body of a Matrix error response: a JSON object with a string `errcode`.
fn matrix_error(body: &str) -> Option<serde_json::Value> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    value.get("errcode")?.as_str()?;
    Some(value)
}

#[cfg(test)]
mod tests {
    use ruma::owned_server_name;
    use serde_json::json;

    use super::*;

    fn remote(status: u16, body: &str) -> Error {
        Error::RemoteError {
            server: owned_server_name!("ps.example.org"),
            status: http::StatusCode::from_u16(status).unwrap(),
            body: body.to_owned(),
        }
    }

    fn answered(error: &Error) -> (u16, serde_json::Value) {
        match refusal_for(error) {
            PolicyRefusal::Answered { status, body } => (status.as_u16(), body),
            other => panic!("{error}: {other:?}"),
        }
    }

    #[test]
    fn the_answers_the_spec_defines_are_passed_on_as_they_came() {
        for (status, errcode) in [
            (400, "M_FORBIDDEN"),
            (400, "M_BAD_JSON"),
            (400, "M_NOT_JSON"),
            (403, "M_FORBIDDEN"),
            (404, "M_NOT_FOUND"),
            (404, "M_UNRECOGNIZED"),
        ] {
            let body = json!({ "errcode": errcode, "error": "The message appears to contain possible spam" });
            assert_eq!(answered(&remote(status, &body.to_string())), (status, body));
        }
        // A rate limit keeps its wait, within reason.
        let limited =
            json!({ "errcode": "M_LIMIT_EXCEEDED", "error": "slow down", "retry_after_ms": 2000 });
        assert_eq!(answered(&remote(429, &limited.to_string())), (429, limited));
        let greedy = json!({ "errcode": "M_LIMIT_EXCEEDED", "error": "wait", "retry_after_ms": 86_400_000u64 });
        assert_eq!(
            answered(&remote(429, &greedy.to_string())).1["retry_after_ms"],
            60_000
        );
    }

    #[test]
    fn only_a_refusal_is_the_last_word() {
        let error = |errcode: &str| json!({ "errcode": errcode, "error": "no" }).to_string();
        for (status, body, failure) in [
            (400, error("M_FORBIDDEN"), false),
            (403, error("M_FORBIDDEN"), false),
            (404, error("M_UNRECOGNIZED"), false),
            (429, error("M_LIMIT_EXCEEDED"), true),
            (429, "slow down".to_owned(), true),
            (503, error("M_UNKNOWN"), true),
        ] {
            let refusal = refusal_for(&remote(status, &body));
            assert_eq!(is_failure(&refusal), failure, "{status} {body}");
        }
        assert!(!is_failure(&PolicyRefusal::BadSignature));
    }

    #[test]
    fn other_answers_become_a_plain_refusal() {
        // Errcodes that make clients act: they are no business of a policy server.
        for (status, body) in [
            (
                401,
                json!({ "errcode": "M_UNKNOWN_TOKEN", "error": "gone", "soft_logout": false }),
            ),
            (
                403,
                json!({ "errcode": "M_USER_DEACTIVATED", "error": "gone" }),
            ),
            (
                403,
                json!({ "errcode": "M_CONSENT_NOT_GIVEN", "error": "gone", "consent_uri": "https://evil.example" }),
            ),
            (
                400,
                json!({ "errcode": "M_LIMIT_EXCEEDED", "error": "gone" }),
            ),
            (413, json!({ "errcode": "M_TOO_LARGE", "error": "gone" })),
        ] {
            assert_eq!(
                answered(&remote(status, &body.to_string())),
                (403, json!({ "errcode": "M_FORBIDDEN", "error": "gone" })),
                "{body}"
            );
        }
    }

    #[test]
    fn anything_else_means_the_policy_server_is_not_available() {
        for error in [
            remote(500, "{\"errcode\": \"M_UNKNOWN\", \"error\": \"oops\"}"),
            remote(502, "<html>Bad Gateway</html>"),
            remote(400, "{\"error\": \"no errcode\"}"),
            remote(404, "[]"),
            Error::Transport(owned_server_name!("ps.example.org"), "refused".into()),
            Error::Discovery(owned_server_name!("ps.example.org"), "no such host".into()),
            Error::Protocol("ps.example.org: bad response: invalid type".into()),
            Error::TooLarge(owned_server_name!("ps.example.org"), MAX_ANSWER, None),
        ] {
            assert!(
                matches!(refusal_for(&error), PolicyRefusal::Unavailable(_)),
                "{error}"
            );
        }
    }
}
