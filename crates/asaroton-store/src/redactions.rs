//! Redactions and the events they redact, whichever of the two is stored first (tracker #461).
//!
//! Each backend files a redaction in `waiting_redactions` as it stores it, and looks there
//! whenever it stores an event. Both are judged in the transaction of that write, so that no
//! reader finds an event with its content while a valid redaction of it is known.

use asaroton_core::{Pdu, canonical, redaction::redact_pdu, room_version};
use ruma::{CanonicalJsonValue, EventId, OwnedEventId, UserId};

use crate::{Error, PersistEvent, Result, StoredEvent, StreamOrdering, postgres::EventRow};

/// What a redaction may redact. It is decided when the redaction is received, by the power its
/// sender has then: the event it names can arrive much later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedactionReach {
    /// Every event of the room.
    Room,
    /// The events of all users of the sender's server.
    Server,
    /// The sender's own events.
    Sender,
}

impl RedactionReach {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Room => "room",
            Self::Server => "server",
            Self::Sender => "sender",
        }
    }

    fn parse(stored: &str) -> Result<Self> {
        match stored {
            "room" => Ok(Self::Room),
            "server" => Ok(Self::Server),
            "sender" => Ok(Self::Sender),
            other => Err(Error::Corrupt(format!("reach of a redaction: {other}"))),
        }
    }

    /// Whether `redaction`, which reaches this far, may redact `target`.
    pub fn covers(self, redaction: &Pdu, target: &Pdu) -> bool {
        redaction.room_id() == target.room_id()
            && self.is_the_same_for(redaction.sender(), target.sender())
    }

    fn is_the_same_for(self, one: &UserId, other: &UserId) -> bool {
        match self {
            Self::Room => true,
            Self::Server => one.server_name() == other.server_name(),
            Self::Sender => one == other,
        }
    }
}

/// How a redaction is to be stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RedactionRule {
    pub reach: RedactionReach,
    /// Whether clients are not to see the redaction until it is applied (room versions 3 and
    /// up). Before that, it is stored as soft-failed.
    pub hold_back: bool,
}

impl RedactionRule {
    /// The event that this redaction is to be applied to, if it counts at all.
    pub(crate) fn target(ev: &PersistEvent) -> Option<&EventId> {
        let accepted = !ev.pdu.rejected() && !ev.soft_failed;
        // In room versions 1 and 2, where senders choose the event IDs, an event can name
        // itself. That redacts nothing.
        (ev.pdu.redacts()).filter(|target| accepted && *target != ev.pdu.event_id())
    }
}

/// Whether an event with this ID can ever be stored and looked up. Text columns cannot hold
/// NUL, and PostgreSQL indexes no very long values.
pub(crate) fn can_be_filed(target: &EventId) -> bool {
    target.as_str().len() <= 1024 && !target.as_str().contains('\0')
}

/// The reach, the room and the sender of a redaction that waits.
pub(crate) type WaitingReach = (String, String, String);

/// Whether one of the redactions that wait for an event would do all that this one could.
///
/// Any number of redactions can name an event that is not here. Of those that reach the same, only
/// the first waits: one for the room, one for each server in it and one for each of our own
/// users. Whoever sent the event, that one counts if the others do, and it never keeps out one
/// that reaches further. The others stay hidden from clients: the event is redacted without them.
pub(crate) fn is_waited_for_already(
    redaction: &Pdu,
    reach: RedactionReach,
    waiting: &[WaitingReach],
) -> Result<bool> {
    for (its_reach, room, sender) in waiting {
        let sender = <&UserId>::try_from(sender.as_str())
            .map_err(|e| Error::Corrupt(format!("sender of a redaction: {e}")))?;
        if its_reach == reach.as_str()
            && room == redaction.room_id().as_str()
            && reach.is_the_same_for(redaction.sender(), sender)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The redaction that an event was redacted by, from the JSON it is stored with since.
///
/// History that is purged can come back from another server, whole if that server knows of no
/// redaction. So a purge files the redactions that stay behind again (tracker #469).
pub(crate) fn redacted_by(json: &str) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Event {
        unsigned: Unsigned,
    }
    #[derive(serde::Deserialize)]
    struct Unsigned {
        redacted_because: Redaction,
    }
    #[derive(serde::Deserialize)]
    struct Redaction {
        event_id: String,
    }
    let event: Event = serde_json::from_str(json).ok()?;
    Some(event.unsigned.redacted_because.event_id)
}

/// The events that a stored event names as the one it redacts, from its JSON: a room version looks
/// in one of two places, and nobody checked what the other one holds.
pub(crate) fn named_targets(json: &str) -> Vec<String> {
    let Ok(event) = serde_json::from_str::<serde_json::Value>(json) else {
        return Vec::new();
    };
    if event["type"] != "m.room.redaction" {
        return Vec::new();
    }
    let mut named: Vec<String> = [&event["redacts"], &event["content"]["redacts"]]
        .into_iter()
        .filter_map(|id| id.as_str().map(str::to_owned))
        .collect();
    named.dedup();
    named
}

/// The JSON of an event that `redaction` redacted, after that was redacted itself: the copy of it
/// in `unsigned.redacted_because` loses its reason too. None if another redaction is there.
pub(crate) fn with_redacted_redaction(target: &str, redaction: &Pdu) -> Option<String> {
    let mut event = canonical::from_str(target).ok()?;
    let Some(CanonicalJsonValue::Object(unsigned)) = event.get_mut("unsigned") else {
        return None;
    };
    let by = unsigned.get("redacted_because")?.as_object()?;
    if by.get("event_id")?.as_str()? != redaction.event_id().as_str() {
        return None;
    }
    let now = canonical::from_json_value(redaction.to_client_json()).ok()?;
    unsigned.insert("redacted_because".to_owned(), now.into());
    Some(canonical::to_string(&event))
}

/// A row of `waiting_redactions` with its event.
#[derive(sqlx::FromRow)]
pub(crate) struct WaitingRow {
    #[sqlx(flatten)]
    event: EventRow,
    reach: String,
}

/// What comes of the redactions that wait for one event.
#[derive(Default)]
pub(crate) struct Verdict {
    /// The event's redacted form, unless it was redacted already or none may redact it.
    pub(crate) redacted: Option<Pdu>,
    /// The redactions that count, oldest first.
    pub(crate) done: Vec<StoredEvent>,
    /// The redactions that may not redact this event, and never will.
    void: Vec<OwnedEventId>,
}

impl Verdict {
    /// The redactions that need not wait any longer.
    pub(crate) fn settled(&self) -> impl Iterator<Item = &EventId> {
        let void = self.void.iter().map(|id| &**id);
        void.chain(self.done.iter().map(StoredEvent::event_id))
    }
}

/// Judge the redactions that wait for `target`, given oldest first. The first valid one
/// redacts it; the others have nothing left to do, and are as valid.
pub(crate) fn judge(target: EventRow, waiting: Vec<WaitingRow>) -> Result<Verdict> {
    let rules = room_version::rules(&target.version()?)?;
    let target = StoredEvent::try_from(target)?;
    let mut verdict = Verdict::default();
    for row in waiting {
        let reach = RedactionReach::parse(&row.reach)?;
        let redaction = StoredEvent::try_from(row.event)?;
        if !reach.covers(&redaction.pdu, &target.pdu) {
            verdict.void.push(redaction.event_id().to_owned());
            continue;
        }
        if !target.redacted && verdict.redacted.is_none() {
            match redact_pdu(&target.pdu, &rules, Some(&redaction.pdu)) {
                Ok(redacted) => verdict.redacted = Some(redacted),
                Err(error) => {
                    // Not worth losing the event over.
                    tracing::warn!(event = %target.event_id(), %error, "could not redact");
                    continue;
                }
            }
        }
        // A rejected event is not there for clients. It may be accepted later on.
        if !target.pdu.rejected() {
            verdict.done.push(redaction);
        }
    }
    Ok(verdict)
}

/// What a backend has done about the redactions that waited for one event.
#[derive(Default)]
pub(crate) struct Settled {
    pub(crate) redacted: Option<Pdu>,
    /// The redactions that got a new position, which waiting clients are to hear of.
    pub(crate) released: Vec<(Pdu, StreamOrdering)>,
    pub(crate) done: Vec<OwnedEventId>,
}
