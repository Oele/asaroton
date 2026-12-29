//! The JSON of an event, held as values or as text.

use std::{borrow::Cow, sync::OnceLock};

use ruma::CanonicalJsonObject;

use crate::{Error, Result, canonical};

/// The JSON of an event in one of two forms that say the same. The text takes about a sixth of the
/// memory that the values take, so it is the form for events that are held in large numbers.
#[derive(Clone)]
pub(crate) enum EventJson {
    Values(CanonicalJsonObject),
    Text {
        /// In canonical form.
        text: Box<str>,
        /// Whether there is an `unsigned` in it.
        unsigned: bool,
        /// Read from the text for whoever asked for them, and kept from then on.
        values: OnceLock<CanonicalJsonObject>,
    },
}

impl EventJson {
    /// The same JSON, held as text. The text is read back first: one that does not say the same
    /// is an error here, so that nobody meets it later.
    pub(crate) fn to_text_form(&self) -> Result<Self> {
        let Self::Values(values) = self else {
            return Ok(self.clone());
        };
        let text = canonical::to_string(values);
        if canonical::from_stored(&text)? != *values {
            return Err(Error::InvalidPdu(
                "its text does not say what its values do".into(),
            ));
        }
        Ok(Self::Text {
            text: text.into(),
            unsigned: values.contains_key("unsigned"),
            values: OnceLock::new(),
        })
    }

    pub(crate) fn values(&self) -> &CanonicalJsonObject {
        match self {
            Self::Values(values) => values,
            Self::Text { text, values, .. } => values.get_or_init(|| {
                canonical::from_stored(text).unwrap_or_else(|e| {
                    // It was read when the text was made, so this does not happen. Without
                    // values the event passes no check.
                    tracing::error!(error = %e, "the text of an event cannot be read again");
                    CanonicalJsonObject::new()
                })
            }),
        }
    }

    /// The canonical text.
    pub(crate) fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Values(values) => canonical::to_string(values).into(),
            Self::Text { text, .. } => Cow::Borrowed(text),
        }
    }

    /// The canonical text without `unsigned`.
    pub(crate) fn text_without_unsigned(&self) -> Cow<'_, str> {
        match self {
            Self::Text { unsigned: true, .. } => {}
            Self::Values(values) if values.contains_key("unsigned") => {}
            _ => return self.text(),
        }
        let mut values = self.values().clone();
        values.remove("unsigned");
        canonical::to_string(&values).into()
    }

    /// About what it takes in memory, at most.
    pub(crate) fn memory(&self) -> usize {
        match self {
            Self::Values(values) => canonical::memory_of(values),
            Self::Text { text, values, .. } => {
                text.len() + values.get().map_or(0, canonical::memory_of)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::{Rng, SeedableRng, rngs::StdRng, seq::IndexedRandom};
    use ruma::{CanonicalJsonValue, Int, RoomVersionId, server_name, signatures::Verified};

    use super::*;
    use crate::{
        Pdu, SigningKey,
        redaction::redact_pdu,
        room_version::{SUPPORTED_ROOM_VERSIONS, rules},
        signing,
    };

    /// What JSON writers and readers may treat differently: escapes, controls, the ends of the
    /// planes of Unicode, and what looks like JSON.
    const PIECES: [&str; 20] = [
        "",
        " ",
        "a",
        "Z9",
        "\"",
        "\\",
        "/",
        "\\u0041",
        "\n",
        "\r\t",
        "\0",
        "\u{8}\u{c}",
        "\u{1f}",
        "\u{7f}",
        "é",
        "\u{2028}",
        "日本語",
        "\u{ffff}",
        "🎉",
        "{\"a\":[1.5,",
    ];

    fn text(rng: &mut StdRng) -> String {
        let pieces = rng.random_range(0..4);
        (0..pieces)
            .filter_map(|_| PIECES.choose(rng))
            .copied()
            .collect()
    }

    fn value(rng: &mut StdRng, levels: usize) -> CanonicalJsonValue {
        let kinds = if levels == 0 { 4 } else { 6 };
        let entries = rng.random_range(0..4);
        match rng.random_range(0..kinds) {
            0 => CanonicalJsonValue::Null,
            1 => rng.random::<bool>().into(),
            2 => {
                let most = i64::from(Int::MAX);
                let near = rng.random_range(-most..=most);
                let number = [0, 1, -1, most, -most, most - 1, near];
                let number = number.choose(rng).copied().unwrap_or_default();
                CanonicalJsonValue::Integer(Int::try_from(number).unwrap())
            }
            3 => text(rng).into(),
            4 => (0..entries)
                .map(|_| value(rng, levels - 1))
                .collect::<Vec<_>>()
                .into(),
            _ => object(rng, levels - 1).into(),
        }
    }

    fn object(rng: &mut StdRng, levels: usize) -> CanonicalJsonObject {
        let entries = rng.random_range(0..4);
        (0..entries)
            .map(|_| (text(rng), value(rng, levels)))
            .collect()
    }

    /// A signed event with fields that nobody knows, in the form of the room version.
    fn event(rng: &mut StdRng, version: &RoomVersionId, key: &SigningKey) -> CanonicalJsonObject {
        let old = matches!(version, RoomVersionId::V1 | RoomVersionId::V2);
        let id = |n: u8| -> CanonicalJsonValue {
            if old {
                let hashes = CanonicalJsonObject::from([("sha256".into(), "x".into())]);
                vec![format!("${n}:x").into(), hashes.into()].into()
            } else {
                format!("${}", "a".repeat(42) + &n.to_string()).into()
            }
        };
        let mut content = object(rng, 4);
        // Without it nobody can say whose signature a member event needs.
        content.insert("membership".into(), "join".into());
        let mut event = object(rng, 3);
        let kind = [
            "m.room.message",
            "m.room.member",
            "m.room.redaction",
            "\"é\\",
        ];
        event.extend([
            ("type".into(), (*kind.choose(rng).unwrap()).into()),
            ("sender".into(), "@a:x".into()),
            ("room_id".into(), "!r:x".into()),
            ("content".into(), content.into()),
            (
                "origin_server_ts".into(),
                CanonicalJsonValue::Integer(Int::MAX),
            ),
            ("depth".into(), CanonicalJsonValue::Integer(Int::MAX)),
            ("prev_events".into(), vec![id(1), id(2)].into()),
            ("auth_events".into(), vec![id(3)].into()),
        ]);
        if rng.random() {
            event.insert("state_key".into(), text(rng).into());
        }
        if old {
            event.insert("event_id".into(), "$e:x".into());
        }
        key.hash_and_sign_event(server_name!("x"), &mut event, &rules(version).unwrap())
            .unwrap();
        if rng.random() {
            event.insert("unsigned".into(), object(rng, 3).into());
        }
        event
    }

    /// Whatever is asked of the event, both forms give the same.
    fn assert_same(values: &Pdu, text: &Pdu) {
        assert!(matches!(text.json(), EventJson::Text { .. }));
        // What does not need the values does not read them.
        assert_eq!(values.text(), text.text());
        assert_eq!(values.text(), canonical::to_string(values.raw()));
        assert_eq!(values.content().get(), text.content().get());
        assert!(text.memory() < values.memory());
        assert!(matches!(text.json(), EventJson::Text { values, .. } if values.get().is_none()));
        let mut signed = values.raw().clone();
        signed.remove("unsigned");
        assert_eq!(values.stored_text(), canonical::to_string(&signed));
        assert_eq!(values.stored_text(), text.stored_text());

        assert_eq!(values.raw(), text.raw());
        assert_eq!(values.unsigned(), text.unsigned());
        assert_eq!(values.to_federation_json(), text.to_federation_json());
        assert_eq!(values.to_client_json(), text.to_client_json());
        assert_eq!(values.event_id(), text.event_id());
        assert_eq!(values.state_key(), text.state_key());
        assert_eq!(values.prev_events(), text.prev_events());
        assert_eq!(values.auth_events(), text.auth_events());
        assert_eq!(values.redacts(), text.redacts());
        assert_eq!(values.rejected(), text.rejected());
        // The same after somebody read the values.
        assert_eq!(values.text(), text.text());
        assert_eq!(values.stored_text(), text.stored_text());
    }

    #[test]
    fn an_event_says_the_same_in_both_forms() {
        let key = SigningKey::from_seed(&[7; 32], "k").unwrap();
        let keys = key.public_key_map(server_name!("x"));
        let mut rng = StdRng::seed_from_u64(742);
        for version in &SUPPORTED_ROOM_VERSIONS {
            let rules = rules(version).unwrap();
            for _ in 0..200 {
                let values = Pdu::from_canonical(event(&mut rng, version, &key), &rules).unwrap();
                let text = values.clone().held_as_text().unwrap();
                assert_same(&values, &text);
                let verified = signing::verify_event(&keys, text.raw(), &rules);
                assert_eq!(verified.unwrap(), Verified::All);

                // What is made of either is the same too.
                let text = values.clone().held_as_text().unwrap();
                let signed = |pdu: &Pdu| pdu.with_signature("y", "ed25519:1", "s".into());
                assert_eq!(signed(&values).text(), signed(&text).text());
                let unread = values.clone().held_as_text().unwrap();
                assert_same(&values.with_rejected(true), &unread.with_rejected(true));
                let redacted = |pdu: &Pdu| redact_pdu(pdu, &rules, None).unwrap();
                assert_eq!(redacted(&values).text(), redacted(&text).text());

                // And so is what comes back from the store, for which the text was written.
                let row = text.stored_text().into_owned();
                let id = values.event_id().to_owned();
                let read = canonical::from_stored(&row).unwrap();
                let read = Pdu::from_canonical_trusted(read, &rules, id).unwrap();
                assert_eq!(read.text(), row);
                assert_eq!(read.stored_text(), row);
            }
        }
    }

    #[test]
    fn an_event_that_cannot_be_read_again_has_no_text_form() {
        let nested = |levels: usize| {
            let inside =
                (0..levels).fold(CanonicalJsonValue::Null, |inside, _| vec![inside].into());
            EventJson::Values(CanonicalJsonObject::from([("a".into(), inside)]))
        };
        // As deep as an event can come in, and as deep as it can be stored.
        for levels in [126, 199] {
            let values = nested(levels);
            let text = values.to_text_form().unwrap();
            assert_eq!(text.values(), values.values());
        }
        assert!(nested(200).to_text_form().is_err());
    }
}
