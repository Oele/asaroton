//! Redaction algorithm per room version.

use ruma::{
    CanonicalJsonObject, canonical_json::RedactedBecause, room_version_rules::RoomVersionRules,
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
    let mut raw = pdu.raw().clone();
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
