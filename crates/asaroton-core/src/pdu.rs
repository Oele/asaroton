//! The persistent data unit: a room event as exchanged between servers.
//!
//! [`Pdu`] is Asaroton's own event type. It keeps the original canonical JSON (needed for
//! signatures, hashes and storage) alongside parsed copies of the fields the server reasons
//! about, and implements [`ruma::state_res::Event`] so it can be fed straight into the auth
//! rules and state resolution.

use std::{borrow::Cow, collections::BTreeSet, fmt, sync::Arc};

use ruma::{
    CanonicalJsonObject, CanonicalJsonValue, EventId, MilliSecondsSinceUnixEpoch, OwnedEventId,
    OwnedRoomId, OwnedUserId, RoomId, RoomVersionId, UInt, UserId,
    events::{StateEventType, TimelineEventType},
    room_version_rules::{
        EventIdFormatVersion, EventsReferenceFormatVersion, RoomIdFormatVersion, RoomVersionRules,
    },
    signatures::reference_hash,
    state_res::Event,
};
use serde_json::value::RawValue;

use crate::{Error, Result, canonical, event_json::EventJson, redaction::for_redaction};

/// Memory that the fields of an event take beside its JSON and its content: its type and state
/// key, the IDs, and the event itself.
const FIELDS: usize = 512;
/// The same for each event that it refers to.
const REFERENCE: usize = 64;

/// A room event in its federation form, with derived fields.
#[derive(Clone)]
pub struct Pdu {
    inner: Arc<PduInner>,
}

struct PduInner {
    event_id: OwnedEventId,
    /// The room this event belongs to. Always known: for a v12 `m.room.create` event, which
    /// carries no `room_id` field, it is derived from the event ID.
    room_id: OwnedRoomId,
    /// Whether the JSON itself carries a `room_id` field (false for v12 create events).
    has_room_id_field: bool,
    sender: OwnedUserId,
    origin_server_ts: MilliSecondsSinceUnixEpoch,
    event_type: TimelineEventType,
    state_key: Option<String>,
    content: Box<RawValue>,
    prev_events: Vec<OwnedEventId>,
    auth_events: Vec<OwnedEventId>,
    depth: UInt,
    redacts: Option<OwnedEventId>,
    rejected: bool,
    /// The event exactly as signed, including `hashes`, `signatures` and `unsigned`.
    /// For room versions 3+, this does *not* contain `event_id`.
    raw: EventJson,
}

impl fmt::Debug for Pdu {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pdu")
            .field("event_id", &self.inner.event_id)
            .field("room_id", &self.inner.room_id)
            .field("type", &self.inner.event_type)
            .field("state_key", &self.inner.state_key)
            .field("sender", &self.inner.sender)
            .field("rejected", &self.inner.rejected)
            .finish_non_exhaustive()
    }
}

/// The ID of an event as another server gives it. Room versions 3+ do not carry it on the wire:
/// any stray copy is removed, so that it never takes part in hashing or signing.
fn take_event_id(raw: &mut CanonicalJsonObject, rules: &RoomVersionRules) -> Result<OwnedEventId> {
    if rules.event_id_format == EventIdFormatVersion::V1 {
        return Ok(OwnedEventId::try_from(required_str(raw, "event_id")?)?);
    }
    raw.remove("event_id");
    let hash = reference_hash(&for_redaction(raw), rules)?;
    Ok(OwnedEventId::try_from(format!("${hash}"))?)
}

/// The ID of an event and its prev events, whatever else is wrong with it.
pub fn id_and_prev_events(
    json: &str,
    rules: &RoomVersionRules,
) -> Result<(OwnedEventId, Vec<OwnedEventId>)> {
    // The oldest room versions allow numbers that canonical JSON does not. They can only be in
    // the content, and the ID does not depend on those.
    fn no_fractions(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Number(number)
                if number.as_i64().is_none_or(|n| n.unsigned_abs() >= 1 << 53) =>
            {
                *value = 0.into();
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(no_fractions),
            serde_json::Value::Object(fields) => fields.values_mut().for_each(no_fractions),
            _ => {}
        }
    }
    let mut raw = serde_json::from_str(json)?;
    no_fractions(&mut raw);
    let mut raw = canonical::from_json_value(raw)?;
    let event_id = take_event_id(&mut raw, rules)?;
    let pairs = rules.events_reference_format == EventsReferenceFormatVersion::V1;
    Ok((event_id, event_id_list(&raw, "prev_events", pairs)?))
}

impl Pdu {
    /// Build a `Pdu` from a canonical JSON object received over federation or loaded from
    /// storage, computing the event ID according to the room version.
    ///
    /// This performs *shape* validation only (the fields exist and have the right types). Size
    /// limits and auth rules are checked separately, see [`crate::auth`].
    pub fn from_canonical(mut raw: CanonicalJsonObject, rules: &RoomVersionRules) -> Result<Self> {
        let event_id = take_event_id(&mut raw, rules)?;
        let pairs = rules.events_reference_format == EventsReferenceFormatVersion::V1;
        Self::parse(raw, rules, event_id, pairs)
    }

    /// `pairs`: whether `prev_events` and `auth_events` may have `[event_id, {hashes}]` pairs.
    fn parse(
        raw: CanonicalJsonObject,
        rules: &RoomVersionRules,
        event_id: OwnedEventId,
        pairs: bool,
    ) -> Result<Self> {
        let event_type: TimelineEventType = required_str(&raw, "type")?.into();
        let sender = OwnedUserId::try_from(required_str(&raw, "sender")?)?;

        let has_room_id_field = raw.contains_key("room_id");
        let room_id = match raw.get("room_id") {
            Some(CanonicalJsonValue::String(s)) => OwnedRoomId::try_from(s.as_str())?,
            Some(_) => return Err(Error::InvalidPdu("`room_id` must be a string".into())),
            None if event_type == TimelineEventType::RoomCreate
                && rules.room_id_format == RoomIdFormatVersion::V2 =>
            {
                // v12: the room ID is the create event's reference hash with a `!` sigil.
                OwnedRoomId::try_from(format!("!{}", event_id.localpart()))?
            }
            None => return Err(Error::InvalidPdu("missing `room_id`".into())),
        };

        let state_key = match raw.get("state_key") {
            None => None,
            Some(CanonicalJsonValue::String(s)) => Some(s.clone()),
            Some(_) => return Err(Error::InvalidPdu("`state_key` must be a string".into())),
        };

        let origin_server_ts = match raw.get("origin_server_ts") {
            Some(CanonicalJsonValue::Integer(i)) => MilliSecondsSinceUnixEpoch(
                UInt::try_from(i64::from(*i))
                    .map_err(|_| Error::InvalidPdu("`origin_server_ts` is negative".into()))?,
            ),
            _ => {
                return Err(Error::InvalidPdu(
                    "missing or invalid `origin_server_ts`".into(),
                ));
            }
        };

        let depth = match raw.get("depth") {
            Some(CanonicalJsonValue::Integer(i)) => UInt::try_from(i64::from(*i))
                .map_err(|_| Error::InvalidPdu("`depth` is negative".into()))?,
            None => UInt::from(0u32),
            Some(_) => return Err(Error::InvalidPdu("`depth` must be an integer".into())),
        };

        let content = match raw.get("content") {
            Some(CanonicalJsonValue::Object(obj)) => {
                RawValue::from_string(canonical::to_string(obj))?
            }
            _ => return Err(Error::InvalidPdu("missing or invalid `content`".into())),
        };

        let prev_events = event_id_list(&raw, "prev_events", pairs)?;
        let auth_events = event_id_list(&raw, "auth_events", pairs)?;

        let redacts = if event_type == TimelineEventType::RoomRedaction {
            let field = if rules.redaction.content_field_redacts {
                raw.get("content")
                    .and_then(|c| c.as_object())
                    .and_then(|c| c.get("redacts"))
            } else {
                raw.get("redacts")
            };
            match field {
                // What is no event ID names no event. The redaction is one like any other then, that
                // does nothing: to other servers it is part of the room.
                Some(CanonicalJsonValue::String(s)) => OwnedEventId::try_from(s.as_str()).ok(),
                _ => None,
            }
        } else {
            None
        };

        Ok(Self {
            inner: Arc::new(PduInner {
                event_id,
                room_id,
                has_room_id_field,
                sender,
                origin_server_ts,
                event_type,
                state_key,
                content,
                prev_events,
                auth_events,
                depth,
                redacts,
                rejected: false,
                raw: EventJson::Values(raw),
            }),
        })
    }

    /// Like [`Pdu::from_canonical`], but trusts `event_id` instead of recomputing the reference
    /// hash. For loading events we persisted ourselves: an invite may have been stored before
    /// the version of its room was certain, so both forms of references are read.
    pub fn from_canonical_trusted(
        mut raw: CanonicalJsonObject,
        rules: &RoomVersionRules,
        event_id: OwnedEventId,
    ) -> Result<Self> {
        if rules.event_id_format == EventIdFormatVersion::V1 {
            raw.insert("event_id".into(), event_id.as_str().into());
        } else {
            raw.remove("event_id");
        }
        Self::parse(raw, rules, event_id, true)
    }

    /// Parse a PDU from JSON bytes.
    pub fn from_slice(bytes: &[u8], rules: &RoomVersionRules) -> Result<Self> {
        Self::from_canonical(canonical::from_slice(bytes)?, rules)
    }

    /// Parse a PDU from a `serde_json::Value`.
    pub fn from_json_value(value: serde_json::Value, rules: &RoomVersionRules) -> Result<Self> {
        Self::from_canonical(canonical::from_json_value(value)?, rules)
    }

    /// A copy of this PDU with one more signature: `server`'s under `key_id`, replacing one it
    /// had under that ID. The other signatures stay. Signatures take no part in the event ID
    /// or the hashes, so the event stays the same event (a policy server's signature is added
    /// this way).
    #[must_use]
    pub fn with_signature(&self, server: &str, key_id: &str, signature: String) -> Self {
        let mut raw = self.raw().clone();
        let signatures = raw
            .entry("signatures".to_owned())
            .or_insert_with(|| CanonicalJsonValue::Object(CanonicalJsonObject::new()));
        if !matches!(signatures, CanonicalJsonValue::Object(_)) {
            *signatures = CanonicalJsonValue::Object(CanonicalJsonObject::new());
        }
        if let CanonicalJsonValue::Object(by_server) = signatures {
            let keys = by_server
                .entry(server.to_owned())
                .or_insert_with(|| CanonicalJsonValue::Object(CanonicalJsonObject::new()));
            if !matches!(keys, CanonicalJsonValue::Object(_)) {
                *keys = CanonicalJsonValue::Object(CanonicalJsonObject::new());
            }
            if let CanonicalJsonValue::Object(keys) = keys {
                keys.insert(key_id.to_owned(), CanonicalJsonValue::String(signature));
            }
        }
        Self {
            inner: Arc::new(self.inner.with_json(EventJson::Values(raw))),
        }
    }

    /// Return a copy of this PDU marked as rejected (failed auth on receipt).
    ///
    /// Rejected events are stored so they can be referenced, but never contribute to state.
    #[must_use]
    pub fn with_rejected(&self, rejected: bool) -> Self {
        if self.inner.rejected == rejected {
            return self.clone();
        }
        let mut inner = self.inner.with_json(self.inner.raw.clone());
        inner.rejected = rejected;
        Self {
            inner: Arc::new(inner),
        }
    }

    /// The event ID.
    pub fn event_id(&self) -> &EventId {
        &self.inner.event_id
    }

    /// The room ID (always known, even for v12 create events).
    pub fn room_id(&self) -> &RoomId {
        &self.inner.room_id
    }

    /// The sender.
    pub fn sender(&self) -> &UserId {
        &self.inner.sender
    }

    /// The event type.
    pub fn event_type(&self) -> &TimelineEventType {
        &self.inner.event_type
    }

    /// The state key, if this is a state event.
    pub fn state_key(&self) -> Option<&str> {
        self.inner.state_key.as_deref()
    }

    /// Whether this is a state event.
    pub fn is_state(&self) -> bool {
        self.inner.state_key.is_some()
    }

    /// The `(type, state_key)` pair for state events.
    pub fn state_tuple(&self) -> Option<(StateEventType, &str)> {
        self.inner
            .state_key
            .as_deref()
            .map(|k| (StateEventType::from(self.inner.event_type.to_string()), k))
    }

    /// The content as raw JSON.
    pub fn content(&self) -> &RawValue {
        &self.inner.content
    }

    /// Deserialize the content into a typed value.
    pub fn content_as<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_str(self.inner.content.get())?)
    }

    /// Origin server timestamp.
    pub fn origin_server_ts(&self) -> MilliSecondsSinceUnixEpoch {
        self.inner.origin_server_ts
    }

    /// The `depth` field.
    pub fn depth(&self) -> UInt {
        self.inner.depth
    }

    /// Previous events (forward extremities at the time of sending).
    pub fn prev_events(&self) -> &[OwnedEventId] {
        &self.inner.prev_events
    }

    /// Auth events.
    pub fn auth_events(&self) -> &[OwnedEventId] {
        &self.inner.auth_events
    }

    /// For `m.room.redaction` events, the redacted event ID.
    pub fn redacts(&self) -> Option<&EventId> {
        self.inner.redacts.as_deref()
    }

    /// Whether this event was rejected.
    pub fn rejected(&self) -> bool {
        self.inner.rejected
    }

    /// Whether the event is an `m.room.create` event.
    pub fn is_create(&self) -> bool {
        self.inner.event_type == TimelineEventType::RoomCreate
    }

    /// The room version this event declares, if it is an `m.room.create` event.
    ///
    /// A create event without `room_version` is version 1 (spec).
    pub fn declared_room_version(&self) -> Option<RoomVersionId> {
        if !self.is_create() {
            return None;
        }
        let content: serde_json::Value = serde_json::from_str(self.inner.content.get()).ok()?;
        match content.get("room_version") {
            None => Some(RoomVersionId::V1),
            Some(serde_json::Value::String(v)) => RoomVersionId::try_from(v.as_str()).ok(),
            Some(_) => None,
        }
    }

    /// The signed canonical JSON, exactly as it should be sent over federation.
    pub fn raw(&self) -> &CanonicalJsonObject {
        self.inner.raw.values()
    }

    /// The same event with its JSON held as text, which takes much less memory: for events that
    /// are held in large numbers. Nothing else about it changes. [`Self::raw`] and what is made of
    /// it read the text again.
    pub fn held_as_text(self) -> Result<Self> {
        let raw = self.inner.raw.to_text_form()?;
        let inner = match Arc::try_unwrap(self.inner) {
            Ok(inner) => PduInner { raw, ..inner },
            Err(shared) => shared.with_json(raw),
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// The canonical text of [`Self::raw`].
    pub fn text(&self) -> Cow<'_, str> {
        self.inner.raw.text()
    }

    /// The text that is stored: without `unsigned`, which no signature covers.
    pub fn stored_text(&self) -> Cow<'_, str> {
        self.inner.raw.text_without_unsigned()
    }

    #[cfg(test)]
    pub(crate) fn json(&self) -> &EventJson {
        &self.inner.raw
    }

    /// About what the event takes in memory.
    pub fn memory(&self) -> usize {
        let references = self.inner.prev_events.len() + self.inner.auth_events.len();
        let content = self.inner.content.get().len();
        self.inner.raw.memory() + content + references * REFERENCE + FIELDS
    }

    /// The federation wire format: the raw object, with `event_id` added for room versions 1-2.
    pub fn to_federation_json(&self) -> CanonicalJsonObject {
        self.raw().clone()
    }

    /// The `unsigned` object, if any.
    pub fn unsigned(&self) -> Option<&CanonicalJsonObject> {
        self.raw()
            .get("unsigned")
            .and_then(CanonicalJsonValue::as_object)
    }

    /// The client-server representation: `event_id` and `room_id` always present, `hashes`,
    /// `signatures`, `depth`, `prev_events` and `auth_events` removed.
    pub fn to_client_json(&self) -> serde_json::Value {
        let mut obj = self.raw().clone();
        for key in [
            "hashes",
            "signatures",
            "depth",
            "prev_events",
            "auth_events",
            "origin",
        ] {
            obj.remove(key);
        }
        obj.insert("event_id".into(), self.inner.event_id.as_str().into());
        if !self.inner.has_room_id_field {
            obj.insert("room_id".into(), self.inner.room_id.as_str().into());
        }
        // A redaction names its target at the top level in room versions up to 10 and inside
        // `content` from 11 on. Clients look in one place or the other (Element only at the
        // top level, clients on the Rust SDK in `content`), so they are given both, as the
        // specification asks of servers. Without it a deletion in a newer room is not
        // applied by the clients that look in the old place.
        // Both get the target this server went by, also where the other place holds
        // something of its own: an event from another server may name one event where its
        // room version looks and another where it does not. One that names an event only
        // where its room version does not look redacts nothing, and nobody checked whether
        // its sender may: clients are not to act on it either.
        if self.inner.event_type == TimelineEventType::RoomRedaction {
            let content = obj
                .get_mut("content")
                .and_then(CanonicalJsonValue::as_object_mut);
            if let Some(target) = &self.inner.redacts {
                if let Some(content) = content {
                    content.insert("redacts".into(), target.as_str().into());
                }
                obj.insert("redacts".into(), target.as_str().into());
            } else {
                if let Some(content) = content {
                    content.remove("redacts");
                }
                obj.remove("redacts");
            }
        }
        canonical::to_json_value(obj)
    }

    /// Whether this PDU carries an explicit `room_id` field (false only for v12 create events).
    pub fn has_room_id_field(&self) -> bool {
        self.inner.has_room_id_field
    }
}

impl PduInner {
    /// A copy with `raw` as its JSON.
    fn with_json(&self, raw: EventJson) -> Self {
        Self {
            event_id: self.event_id.clone(),
            room_id: self.room_id.clone(),
            has_room_id_field: self.has_room_id_field,
            sender: self.sender.clone(),
            origin_server_ts: self.origin_server_ts,
            event_type: self.event_type.clone(),
            state_key: self.state_key.clone(),
            content: self.content.clone(),
            prev_events: self.prev_events.clone(),
            auth_events: self.auth_events.clone(),
            depth: self.depth,
            redacts: self.redacts.clone(),
            rejected: self.rejected,
            raw,
        }
    }
}

impl Event for Pdu {
    type Id = OwnedEventId;

    fn event_id(&self) -> &Self::Id {
        &self.inner.event_id
    }

    /// What the JSON says. `None` for a v12 `m.room.create` event, which ruma's auth rules
    /// require; use [`Pdu::room_id`] for the always-known room ID.
    fn room_id(&self) -> Option<&RoomId> {
        self.inner.has_room_id_field.then_some(&self.inner.room_id)
    }

    fn sender(&self) -> &UserId {
        &self.inner.sender
    }

    fn origin_server_ts(&self) -> MilliSecondsSinceUnixEpoch {
        self.inner.origin_server_ts
    }

    fn event_type(&self) -> &TimelineEventType {
        &self.inner.event_type
    }

    fn content(&self) -> &RawValue {
        &self.inner.content
    }

    fn state_key(&self) -> Option<&str> {
        self.inner.state_key.as_deref()
    }

    fn prev_events(&self) -> Box<dyn DoubleEndedIterator<Item = &Self::Id> + '_> {
        Box::new(self.inner.prev_events.iter())
    }

    fn auth_events(&self) -> Box<dyn DoubleEndedIterator<Item = &Self::Id> + '_> {
        Box::new(self.inner.auth_events.iter())
    }

    fn redacts(&self) -> Option<&Self::Id> {
        self.inner.redacts.as_ref()
    }

    fn rejected(&self) -> bool {
        self.inner.rejected
    }
}

impl PartialEq for Pdu {
    fn eq(&self, other: &Self) -> bool {
        self.inner.event_id == other.inner.event_id
    }
}
impl Eq for Pdu {}

fn required_str<'a>(obj: &'a CanonicalJsonObject, key: &str) -> Result<&'a str> {
    match obj.get(key) {
        Some(CanonicalJsonValue::String(s)) => Ok(s),
        Some(_) => Err(Error::InvalidPdu(format!("`{key}` must be a string"))),
        None => Err(Error::InvalidPdu(format!("missing `{key}`"))),
    }
}

/// Parse `prev_events` / `auth_events`, which are plain string arrays in room versions 3+ and
/// `[event_id, {hashes}]` pairs in versions 1-2.
///
/// A prev event named twice is the same edge; the second is left out. Auth events are kept as
/// given: the auth rules reject an event with two entries for one type and state key, and an
/// event ID named twice is that (tracker #148: they were left out here, so the rule never saw
/// them, and events that other servers reject were accepted).
fn event_id_list(obj: &CanonicalJsonObject, key: &str, pairs: bool) -> Result<Vec<OwnedEventId>> {
    let Some(CanonicalJsonValue::Array(items)) = obj.get(key) else {
        return Err(Error::InvalidPdu(format!("missing or invalid `{key}`")));
    };
    let mut out = Vec::with_capacity(items.len());
    let mut seen = BTreeSet::new();
    for item in items {
        let id = match item {
            CanonicalJsonValue::String(s) => s.as_str(),
            CanonicalJsonValue::Array(pair) if pairs => match pair.first() {
                Some(CanonicalJsonValue::String(s)) => s.as_str(),
                _ => return Err(Error::InvalidPdu(format!("invalid entry in `{key}`"))),
            },
            _ => return Err(Error::InvalidPdu(format!("invalid entry in `{key}`"))),
        };
        let id = OwnedEventId::try_from(id)?;
        if key != "prev_events" || seen.insert(id.clone()) {
            out.push(id);
        }
    }
    Ok(out)
}

/// For room versions 12+, the ID of a room's `m.room.create` event is encoded in the room ID
/// itself (`!hash` ↔ `$hash`).
pub fn create_event_id_for_room(room_id: &RoomId) -> Result<OwnedEventId> {
    if room_id.server_name().is_some() {
        return Err(Error::InvalidPdu(format!(
            "room ID {room_id} has a server part and so does not encode its create event"
        )));
    }
    Ok(OwnedEventId::try_from(format!(
        "${}",
        &room_id.as_str()[1..]
    ))?)
}
