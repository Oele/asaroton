//! Constructing new, locally-originated events.

use rand::{Rng, distr::Alphanumeric};
use ruma::{
    CanonicalJsonObject, CanonicalJsonValue, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId,
    OwnedUserId, ServerName, UInt,
    events::TimelineEventType,
    room_version_rules::{
        EventIdFormatVersion, EventsReferenceFormatVersion, RoomIdFormatVersion, RoomVersionRules,
    },
    signatures::reference_hash,
};

use crate::{Error, Pdu, Result, SigningKey, canonical, sticky::Sticky};

/// A reference to a prior event: its ID plus, for room versions 1-2, its reference hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRef {
    /// The event ID.
    pub event_id: OwnedEventId,
    /// The `sha256` reference hash, only used on the wire by room versions 1-2.
    pub sha256: Option<String>,
}

impl EventRef {
    /// A reference to `pdu` for an event of the same room. In room versions 1-2 an event ID
    /// says nothing about the event it names, so the reference has the event's hash as well.
    pub fn to(pdu: &Pdu, rules: &RoomVersionRules) -> Self {
        let sha256 = match rules.events_reference_format {
            EventsReferenceFormatVersion::V1 => reference_hash(pdu.raw(), rules).ok(),
            _ => None,
        };
        Self {
            event_id: pdu.event_id().to_owned(),
            sha256,
        }
    }

    /// The references in the `prev_events` or `auth_events` of an event template from another
    /// server, as `[event_id, {hashes}]` or as a plain ID. What is neither is left out.
    pub fn from_template(refs: Option<&serde_json::Value>) -> Vec<Self> {
        let id = |v: &serde_json::Value| OwnedEventId::try_from(v.as_str()?).ok();
        let one = |v: &serde_json::Value| {
            let Some(pair) = v.as_array() else {
                return id(v).map(Self::from);
            };
            Some(Self {
                event_id: id(pair.first()?)?,
                sha256: pair
                    .get(1)
                    .and_then(|hashes| hashes.get("sha256")?.as_str())
                    .map(str::to_owned),
            })
        };
        refs.and_then(serde_json::Value::as_array)
            .map(|refs| refs.iter().filter_map(one).collect())
            .unwrap_or_default()
    }
}

impl From<OwnedEventId> for EventRef {
    fn from(event_id: OwnedEventId) -> Self {
        Self {
            event_id,
            sha256: None,
        }
    }
}

/// Builder for a new PDU. Produces a fully hashed and signed [`Pdu`].
#[derive(Debug)]
pub struct PduBuilder {
    room_id: Option<OwnedRoomId>,
    sender: OwnedUserId,
    event_type: TimelineEventType,
    state_key: Option<String>,
    content: CanonicalJsonObject,
    prev_events: Vec<EventRef>,
    auth_events: Vec<EventRef>,
    depth: UInt,
    origin_server_ts: Option<MilliSecondsSinceUnixEpoch>,
    redacts: Option<OwnedEventId>,
    unsigned: Option<CanonicalJsonObject>,
    sticky: Option<Sticky>,
}

impl PduBuilder {
    /// Start building an event of the given type from `sender`.
    pub fn new(sender: OwnedUserId, event_type: impl Into<TimelineEventType>) -> Self {
        Self {
            room_id: None,
            sender,
            event_type: event_type.into(),
            state_key: None,
            content: CanonicalJsonObject::new(),
            prev_events: Vec::new(),
            auth_events: Vec::new(),
            depth: UInt::from(0u32),
            origin_server_ts: None,
            redacts: None,
            unsigned: None,
            sticky: None,
        }
    }

    /// The room. Required for everything except a v12+ `m.room.create` event.
    #[must_use]
    pub fn room_id(mut self, room_id: OwnedRoomId) -> Self {
        self.room_id = Some(room_id);
        self
    }

    /// Make this a state event.
    #[must_use]
    pub fn state_key(mut self, key: impl Into<String>) -> Self {
        self.state_key = Some(key.into());
        self
    }

    /// Set the content from any serializable value (must serialize to an object).
    pub fn content<T: serde::Serialize>(mut self, content: &T) -> Result<Self> {
        self.content = canonical::from_serialize(content)?;
        Ok(self)
    }

    /// Set the content from a canonical object.
    #[must_use]
    pub fn content_object(mut self, content: CanonicalJsonObject) -> Self {
        self.content = content;
        self
    }

    /// Previous events.
    #[must_use]
    pub fn prev_events(mut self, prev: impl IntoIterator<Item = impl Into<EventRef>>) -> Self {
        self.prev_events = prev.into_iter().map(Into::into).collect();
        self
    }

    /// Auth events.
    #[must_use]
    pub fn auth_events(mut self, auth: impl IntoIterator<Item = impl Into<EventRef>>) -> Self {
        self.auth_events = auth.into_iter().map(Into::into).collect();
        self
    }

    /// Depth (max depth of prev events + 1).
    #[must_use]
    pub fn depth(mut self, depth: UInt) -> Self {
        self.depth = depth;
        self
    }

    /// Override the timestamp (defaults to now).
    #[must_use]
    pub fn origin_server_ts(mut self, ts: MilliSecondsSinceUnixEpoch) -> Self {
        self.origin_server_ts = Some(ts);
        self
    }

    /// For redactions: the event being redacted. Placed in `content` or at top level depending
    /// on the room version.
    #[must_use]
    pub fn redacts(mut self, event_id: OwnedEventId) -> Self {
        self.redacts = Some(event_id);
        self
    }

    /// Makes the event sticky. The marker is a top-level field, covered by the content hash but
    /// not by the signature (redaction drops it).
    #[must_use]
    pub fn sticky(mut self, sticky: Sticky) -> Self {
        self.sticky = Some(sticky);
        self
    }

    /// Unsigned data (not signed, not hashed).
    #[must_use]
    pub fn unsigned(mut self, unsigned: CanonicalJsonObject) -> Self {
        self.unsigned = Some(unsigned);
        self
    }

    /// Assemble, hash and sign the event as `server_name`.
    pub fn build(
        mut self,
        rules: &RoomVersionRules,
        key: &SigningKey,
        server_name: &ServerName,
    ) -> Result<Pdu> {
        let mut obj = CanonicalJsonObject::new();

        let is_create = self.event_type == TimelineEventType::RoomCreate;
        match (&self.room_id, is_create, &rules.room_id_format) {
            (Some(_), true, RoomIdFormatVersion::V2) => {
                return Err(Error::InvalidPdu(
                    "an m.room.create event must not have a room_id in this room version".into(),
                ));
            }
            (Some(room_id), _, _) => {
                obj.insert("room_id".into(), room_id.as_str().into());
            }
            (None, true, RoomIdFormatVersion::V2) => {}
            (None, _, _) => return Err(Error::InvalidPdu("missing room_id".into())),
        }

        obj.insert("type".into(), self.event_type.to_string().into());
        obj.insert("sender".into(), self.sender.as_str().into());
        if let Some(key) = &self.state_key {
            obj.insert("state_key".into(), key.as_str().into());
        }
        if let Some(redacts) = &self.redacts {
            if rules.redaction.content_field_redacts {
                self.content
                    .insert("redacts".into(), redacts.as_str().into());
            } else {
                obj.insert("redacts".into(), redacts.as_str().into());
            }
        }
        obj.insert("content".into(), CanonicalJsonValue::Object(self.content));
        obj.insert(
            "origin_server_ts".into(),
            CanonicalJsonValue::Integer(
                self.origin_server_ts
                    .unwrap_or_else(MilliSecondsSinceUnixEpoch::now)
                    .0
                    .into(),
            ),
        );
        obj.insert(
            "depth".into(),
            CanonicalJsonValue::Integer(self.depth.into()),
        );
        obj.insert("prev_events".into(), event_refs(&self.prev_events, rules));
        obj.insert("auth_events".into(), event_refs(&self.auth_events, rules));
        if let Some(sticky) = self.sticky {
            obj.insert(sticky.marker.key().into(), sticky.marker_object());
        }
        if let Some(unsigned) = self.unsigned {
            obj.insert("unsigned".into(), CanonicalJsonValue::Object(unsigned));
        }

        if rules.event_id_format == EventIdFormatVersion::V1 {
            obj.insert("event_id".into(), random_v1_event_id(server_name).into());
        }

        key.hash_and_sign_event(server_name, &mut obj, rules)?;
        Pdu::from_canonical(obj, rules)
    }
}

/// The value of `prev_events` or `auth_events` in this room version: `[event_id, {hashes}]`
/// pairs in versions 1-2, plain event IDs since.
pub fn event_refs(refs: &[EventRef], rules: &RoomVersionRules) -> CanonicalJsonValue {
    let items = refs
        .iter()
        .map(|r| match rules.events_reference_format {
            EventsReferenceFormatVersion::V1 => {
                let mut hashes = CanonicalJsonObject::new();
                if let Some(h) = &r.sha256 {
                    hashes.insert("sha256".into(), h.as_str().into());
                }
                CanonicalJsonValue::Array(vec![
                    r.event_id.as_str().into(),
                    CanonicalJsonValue::Object(hashes),
                ])
            }
            _ => r.event_id.as_str().into(),
        })
        .collect();
    CanonicalJsonValue::Array(items)
}

fn random_v1_event_id(server_name: &ServerName) -> String {
    let local: String = rand::rng()
        .sample_iter(&Alphanumeric)
        .take(18)
        .map(char::from)
        .collect();
    format!("${local}:{server_name}")
}

/// A random opaque room ID for room versions 1-11 (`!opaque:server`).
pub fn random_room_id(server_name: &ServerName) -> OwnedRoomId {
    let local: String = rand::rng()
        .sample_iter(&Alphanumeric)
        .take(18)
        .map(char::from)
        .collect();
    OwnedRoomId::try_from(format!("!{local}:{server_name}"))
        .unwrap_or_else(|_| unreachable!("alphanumeric localpart is always a valid room id"))
}

#[cfg(test)]
mod tests {
    use ruma::{RoomVersionId, room_id, server_name, user_id};
    use serde_json::json;

    use super::*;
    use crate::room_version;

    fn message(version: &RoomVersionId, prev: Vec<EventRef>) -> Pdu {
        PduBuilder::new(
            user_id!("@alice:a.test").to_owned(),
            TimelineEventType::RoomMessage,
        )
        .room_id(room_id!("!room:a.test").to_owned())
        .content(&json!({ "body": "hello" }))
        .unwrap()
        .prev_events(prev)
        .build(
            &room_version::rules(version).unwrap(),
            &SigningKey::generate("t").unwrap(),
            server_name!("a.test"),
        )
        .unwrap()
    }

    #[test]
    fn versions_1_and_2_refer_by_id_and_reference_hash() {
        for version in [RoomVersionId::V1, RoomVersionId::V2] {
            let rules = room_version::rules(&version).unwrap();
            let first = message(&version, Vec::new());
            let hash = reference_hash(first.raw(), &rules).unwrap();
            // Not the content hash, which covers what redaction takes away as well.
            assert_ne!(first.to_federation_json()["hashes"], json_hash(&hash));
            let second = message(&version, vec![EventRef::to(&first, &rules)]);
            assert_eq!(
                canonical::to_json_value(second.to_federation_json())["prev_events"],
                json!([[first.event_id(), { "sha256": hash }]])
            );
        }
    }

    fn json_hash(hash: &str) -> CanonicalJsonValue {
        CanonicalJsonValue::Object([("sha256".into(), hash.into())].into())
    }

    #[test]
    fn later_versions_refer_by_id() {
        for version in [RoomVersionId::V3, RoomVersionId::V11] {
            let rules = room_version::rules(&version).unwrap();
            let first = message(&version, Vec::new());
            let second = message(&version, vec![EventRef::to(&first, &rules)]);
            assert_eq!(EventRef::to(&first, &rules).sha256, None);
            assert_eq!(
                canonical::to_json_value(second.to_federation_json())["prev_events"],
                json!([first.event_id()])
            );
        }
    }

    #[test]
    fn a_template_gives_its_references_in_either_form() {
        let refs = json!([
            ["$pair:a.test", { "sha256": "aGFzaA" }],
            ["$bare_pair:a.test", {}],
            "$plain:a.test",
            [],
            [7, { "sha256": "aGFzaA" }],
            "not an event ID",
            null,
        ]);
        let hashes: Vec<_> = EventRef::from_template(Some(&refs))
            .into_iter()
            .map(|r| (r.event_id.to_string(), r.sha256))
            .collect();
        assert_eq!(
            hashes,
            [
                ("$pair:a.test".to_owned(), Some("aGFzaA".to_owned())),
                ("$bare_pair:a.test".to_owned(), None),
                ("$plain:a.test".to_owned(), None),
            ]
        );
        assert_eq!(EventRef::from_template(None), []);
        assert_eq!(EventRef::from_template(Some(&json!("$x:a.test"))), []);
    }
}
