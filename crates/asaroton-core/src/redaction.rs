//! Redaction algorithm per room version.

use std::borrow::Cow;

use ruma::{
    CanonicalJsonObject, CanonicalJsonValue, canonical_json::RedactedBecause,
    room_version_rules::RoomVersionRules,
};

use crate::{Pdu, Result, canonical};

/// The client-format JSON of a redaction, for the event that it redacted. When that was redacted in
/// its turn it holds the next one, and so on: not further than an event can be read back.
pub fn shown_in_target(redaction: &Pdu) -> Result<CanonicalJsonObject> {
    let mut shown = canonical::from_json_value(redaction.to_client_json())?;
    if canonical::levels(canonical::to_string(&shown).as_bytes()) > canonical::MAX_LEVELS {
        shown.remove("unsigned");
    }
    Ok(shown)
}

const THIRD_PARTY_INVITE: &str = "third_party_invite";

/// Of a `third_party_invite` in a member event only `signed` is left (since room version 11), and
/// so nothing of one that is no object.
fn has_odd_invite(content: &CanonicalJsonObject) -> bool {
    (content.get(THIRD_PARTY_INVITE)).is_some_and(|invite| invite.as_object().is_none())
}

/// An event without what its redacted form does not have either: its ID and its signatures are those
/// of that form.
pub(crate) fn for_redaction(event: &CanonicalJsonObject) -> Cow<'_, CanonicalJsonObject> {
    let mut event = Cow::Borrowed(event);
    if event.get("type").and_then(CanonicalJsonValue::as_str) == Some("m.room.member")
        && (event.get("content").and_then(CanonicalJsonValue::as_object))
            .is_some_and(has_odd_invite)
        && let Some(CanonicalJsonValue::Object(content)) = event.to_mut().get_mut("content")
    {
        content.remove(THIRD_PARTY_INVITE);
    }
    event
}

/// Redact the content of an event of this type in place.
pub fn redact_content_in_place(
    content: &mut CanonicalJsonObject,
    rules: &RoomVersionRules,
    event_type: &str,
) {
    if event_type == "m.room.member" && has_odd_invite(content) {
        content.remove(THIRD_PARTY_INVITE);
    }
    ruma::canonical_json::redact_content_in_place(content, &rules.redaction, event_type);
}

/// Redact an event object in place according to the room version's redaction rules.
///
/// If `because` is given, its client-format JSON is placed in `unsigned.redacted_because`.
pub fn redact_in_place(
    event: &mut CanonicalJsonObject,
    rules: &RoomVersionRules,
    because: Option<&Pdu>,
) -> Result<()> {
    let because = because.map(shown_in_target).transpose()?;
    let because = because.map(RedactedBecause::from_json);
    if let Cow::Owned(for_redaction) = for_redaction(event) {
        *event = for_redaction;
    }
    ruma::canonical_json::redact_in_place(event, &rules.redaction, because)?;
    Ok(())
}

/// Redacted copy of a PDU. The event ID is unchanged (reference hashes are computed over the
/// redacted form), so this is safe to store in place of the original.
pub fn redact_pdu(pdu: &Pdu, rules: &RoomVersionRules, because: Option<&Pdu>) -> Result<Pdu> {
    let because = because.map(shown_in_target).transpose()?;
    redact_pdu_because(pdu, rules, because)
}

/// [`redact_pdu`] with the client-format JSON of the redaction given as it is: for a
/// redacted copy whose redaction exists only in what is served (account erasure), so that
/// clients, which tell a redacted event by `unsigned.redacted_because`, see it as one.
pub fn redact_pdu_because(
    pdu: &Pdu,
    rules: &RoomVersionRules,
    because: Option<CanonicalJsonObject>,
) -> Result<Pdu> {
    let mut raw = for_redaction(pdu.raw()).into_owned();
    if rules.event_id_format == ruma::room_version_rules::EventIdFormatVersion::V1 {
        raw.insert("event_id".into(), pdu.event_id().as_str().into());
    }
    ruma::canonical_json::redact_in_place(
        &mut raw,
        &rules.redaction,
        because.map(RedactedBecause::from_json),
    )?;
    let redacted = Pdu::from_canonical(raw, rules)?;
    Ok(redacted.with_rejected(pdu.rejected()))
}

/// Another server's event out of its JSON text. Rooms of versions 1 to 5 can have numbers in it that
/// have no canonical form here. Where only content that a redaction removes has them, the event is
/// taken redacted, as when its content does not match its hash: its ID and signatures are those of
/// that form, so the room goes on.
pub fn event_from_str(json: &str, rules: &RoomVersionRules) -> Result<CanonicalJsonObject> {
    let refused = match canonical::from_str(json) {
        Err(e) if !rules.authorization.strict_canonical_json => e,
        read => return read,
    };
    let mut event: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json)?;
    // Nothing goes by what another server says there.
    event.remove("unsigned");
    let mut without = Vec::new();
    if let Some(serde_json::Value::Object(content)) = event.get_mut("content") {
        for (key, value) in content {
            if canonical::check(value, usize::MAX).is_err() {
                *value = serde_json::Value::Null;
                without.push(key.clone());
            }
        }
    }
    let mut event = canonical::from_json_value(event.into())?;
    if !without.is_empty() {
        redact_in_place(&mut event, rules, None)?;
        let kept = event.get("content").and_then(|content| content.as_object());
        if kept.is_some_and(|kept| without.iter().any(|key| kept.contains_key(key))) {
            return Err(refused);
        }
    }
    Ok(event)
}

/// Whether `pdu` is already in its redacted form: redacting it leaves its content as it is.
/// A server serves an event it redacted in that form, and its content hash, which covers the
/// original content, then no longer matches although nothing is wrong with the event.
pub fn is_redacted_form(pdu: &Pdu, rules: &RoomVersionRules) -> Result<bool> {
    Ok(redact_and_check_content(pdu, rules)?.1)
}

/// Return the redacted event and whether its canonical content was already
/// unchanged by redaction. Receipt can use both results from a single pass.
pub fn redact_and_check_content(pdu: &Pdu, rules: &RoomVersionRules) -> Result<(Pdu, bool)> {
    let redacted = redact_pdu(pdu, rules, None)?;
    let unchanged = pdu.raw().get("content") == redacted.raw().get("content");
    Ok((redacted, unchanged))
}

#[cfg(test)]
mod tests {
    use ruma::{RoomVersionId, server_name, signatures::Verified};
    use serde_json::json;

    use super::*;
    use crate::{SigningKey, pdu::id_and_prev_events, room_version, signing};

    fn member(invite: &serde_json::Value) -> CanonicalJsonObject {
        let mut event = json!({
            "type": "m.room.member", "sender": "@a:x.test", "state_key": "@a:x.test",
            "room_id": "!r:x.test", "origin_server_ts": 1, "depth": 2, "prev_events": [],
            "auth_events": [], "hashes": { "sha256": "x" }, "signatures": {},
            "content": { "membership": "join", "displayname": "c", "third_party_invite": invite },
        });
        if event["content"]["third_party_invite"] == "none" {
            event["content"]
                .as_object_mut()
                .unwrap()
                .remove(THIRD_PARTY_INVITE);
        }
        canonical::from_json_value(event).unwrap()
    }

    /// The IDs are those that Synapse 1.167.1 gives these events.
    #[test]
    fn an_invite_that_is_no_object_does_not_count_in_the_id() {
        const WITHOUT: &str = "$XZMvQJC2b_DNsV6Z2lbAcGHc_-yk3NbqlbfMND5Rg3A";
        const EMPTY: &str = "$U9IWSsd6Td1XFZWOARp3NhFM2GBEZmPaSTayouV2t1o";
        const SIGNED: &str = "$5Hu7q4qvoGLVSI0EO1oyzzCS9cGd6U0Tv1ww84ZBV5w";
        for (invite, v10, v11) in [
            (json!("none"), WITHOUT, WITHOUT),
            (json!("x"), WITHOUT, WITHOUT),
            (json!(null), WITHOUT, WITHOUT),
            (json!(5), WITHOUT, WITHOUT),
            (json!([1]), WITHOUT, WITHOUT),
            (json!(true), WITHOUT, WITHOUT),
            (json!({}), WITHOUT, EMPTY),
            (json!({ "display_name": "b" }), WITHOUT, EMPTY),
            (
                json!({ "signed": { "a": 1 }, "display_name": "b" }),
                WITHOUT,
                SIGNED,
            ),
        ] {
            for (version, id) in [(RoomVersionId::V10, v10), (RoomVersionId::V11, v11)] {
                let rules = room_version::rules(&version).unwrap();
                let pdu = Pdu::from_canonical(member(&invite), &rules).unwrap();
                assert_eq!(pdu.event_id(), id, "{invite} in version {version}");
                let redacted = redact_pdu(&pdu, &rules, None).unwrap();
                assert_eq!(redacted.event_id(), id, "{invite} in version {version}");
            }
        }
    }

    #[test]
    fn a_signature_is_that_of_the_event_without_such_an_invite() {
        let rules = room_version::rules(&RoomVersionId::V11).unwrap();
        let key = SigningKey::from_seed(&[0x70; 32], "1").unwrap();
        let server = server_name!("x.test");
        let keys = key.public_key_map(server);
        let sign = |invite| {
            let mut event = member(&invite);
            key.hash_and_sign_event(server, &mut event, &rules).unwrap();
            event
        };
        let (odd, mut plain) = (sign(json!("x")), sign(json!("none")));
        assert!(matches!(
            signing::verify_event(&keys, &odd, &rules),
            Ok(Verified::All)
        ));
        assert_ne!(odd["hashes"], plain["hashes"]);
        assert_eq!(
            odd["content"].as_object().unwrap()[THIRD_PARTY_INVITE].as_str(),
            Some("x")
        );

        // The same signature, for it is made over what a redaction leaves.
        plain.insert("hashes".into(), odd["hashes"].clone());
        plain.remove("signatures");
        key.sign_event(server, &mut plain, &rules).unwrap();
        assert_eq!(plain["signatures"], odd["signatures"]);
        assert!(matches!(
            signing::verify_event(&keys, &plain, &rules),
            Ok(Verified::Signatures)
        ));
        plain.insert("content".into(), odd["content"].clone());
        assert_eq!(plain, odd);

        let mut other = odd.clone();
        let content =
            CanonicalJsonValue::Object(member(&json!("y"))["content"].as_object().unwrap().clone());
        other.insert("content".into(), content);
        assert!(matches!(
            signing::verify_event(&keys, &other, &rules),
            Ok(Verified::Signatures)
        ));
        other.insert("depth".into(), CanonicalJsonValue::Integer(3.into()));
        assert!(signing::verify_event(&keys, &other, &rules).is_err());
    }

    #[test]
    fn numbers_without_a_canonical_form_go_with_the_content_that_has_them() {
        let old = room_version::rules(&RoomVersionId::V5).unwrap();
        let key = SigningKey::generate("1").unwrap();
        let event = |kind: &str, content: &str| {
            format!(
                r#"{{"type":"{kind}","sender":"@a:example.org","room_id":"!r:example.org","state_key":"",
                "content":{content},"depth":1,"origin_server_ts":1,"prev_events":[],"auth_events":[]}}"#
            )
        };
        for (kind, content, kept) in [
            ("m.room.message", r#"{"body":"a","ratio":1.5}"#, "{}"),
            (
                "m.room.message",
                r#"{"body":"a","deep":[{"n":9007199254740992}]}"#,
                "{}",
            ),
            (
                "m.room.member",
                r#"{"membership":"join","n":1e300}"#,
                r#"{"membership":"join"}"#,
            ),
            (
                "m.room.message",
                r#"{"body":"a","n":9007199254740991}"#,
                r#"{"body":"a","n":9007199254740991}"#,
            ),
        ] {
            // What a server signs is the redacted form.
            let mut signed = canonical::from_str(&event(kind, kept)).unwrap();
            key.hash_and_sign_event(server_name!("example.org"), &mut signed, &old)
                .unwrap();
            let mut given: serde_json::Value = serde_json::from_str(&event(kind, content)).unwrap();
            for field in ["hashes", "signatures"] {
                given[field] = signed[field].clone().into();
            }
            given["unsigned"] = serde_json::json!({ "age": 1.5 });
            let given = given.to_string();
            let read = event_from_str(&given, &old).unwrap();
            assert_eq!(
                canonical::to_string(read["content"].as_object().unwrap()),
                kept
            );
            assert_eq!(
                Pdu::from_canonical(read.clone(), &old).unwrap().event_id(),
                id_and_prev_events(&given, &old).unwrap().0
            );
            let keys = key.public_key_map(server_name!("example.org"));
            assert!(matches!(
                signing::verify_event(&keys, &read, &old),
                Ok(Verified::All | Verified::Signatures)
            ));
            let strict = room_version::rules(&RoomVersionId::V6).unwrap();
            assert!(event_from_str(&given, &strict).is_err());
        }
        for (kind, content) in [
            ("m.room.power_levels", r#"{"ban":50.5}"#),
            ("m.room.message", r#"{"n":1.5},"origin":1.5"#),
            ("m.room.message", "[1.5]"),
        ] {
            assert!(
                event_from_str(&event(kind, content), &old).is_err(),
                "{content}"
            );
        }
    }
}
