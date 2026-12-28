//! Canonical JSON helpers.
//!
//! Matrix signs and hashes the *canonical* form of JSON objects: keys sorted, no insignificant
//! whitespace, integers only within the ±2^53 range, no floats. `ruma` provides the value type;
//! these helpers convert to and from `serde_json` and bytes.

use ruma::{CanonicalJsonObject, CanonicalJsonValue, canonical_json::try_from_json_map};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// Memory that an object of one key takes at least, whatever its text takes.
const OBJECT: usize = 640;
/// The same for an array of one value: it has room for four, and is there twice while a request is
/// checked.
const ARRAY: usize = 288;
/// Memory that any other value takes, or a key.
const VALUE: usize = 64;
/// ... and a text on top of that and of its length, however short it is.
const TEXT: usize = 16;

/// How many levels of arrays and objects a client's request may have, and the content of an event
/// of ours. Far more than anybody uses, and far from where readers of JSON give up (128 levels
/// here, 100 in MySQL): on its way a value is wrapped in an event or EDU and in a transaction.
pub const MAX_LEVELS: usize = 64;

/// How many levels an event may have in our own storage. Another server's may have come with 127,
/// and its redaction is put into it.
const MAX_STORED_LEVELS: usize = 200;

/// How many levels of arrays and objects the JSON text `json` has.
pub fn levels(json: &[u8]) -> usize {
    let (mut level, mut most, mut in_text, mut escaped) = (0_usize, 0, false, false);
    for byte in json {
        if in_text {
            in_text = escaped || *byte != b'"';
            escaped = !escaped && *byte == b'\\';
            continue;
        }
        match byte {
            b'"' => in_text = true,
            b'{' | b'[' => {
                level += 1;
                most = most.max(level);
            }
            b'}' | b']' => level = level.saturating_sub(1),
            _ => {}
        }
    }
    most
}

/// Whether `value` has a canonical form and at most `levels` levels: what is sent to another
/// server is signed in that form.
pub fn check(value: &serde_json::Value, levels: usize) -> Result<()> {
    use serde_json::Value;
    let inside = || {
        levels
            .checked_sub(1)
            .ok_or_else(|| Error::NoCanonicalForm("The JSON is nested too deep.".to_owned()))
    };
    match value {
        Value::Number(n) if n.as_i64().is_none_or(|n| ruma::Int::try_from(n).is_err()) => {
            Err(Error::NoCanonicalForm(format!(
                "Numbers must be integers of at most 2^53 - 1 here: {n} is not."
            )))
        }
        Value::Array(items) => {
            let inside = inside()?;
            items.iter().try_for_each(|item| check(item, inside))
        }
        Value::Object(fields) => {
            let inside = inside()?;
            fields.values().try_for_each(|field| check(field, inside))
        }
        _ => Ok(()),
    }
}

/// Whether the numbers in `value` take about as much in a database as they do here. PostgreSQL
/// writes them without an exponent: 1e300 with 301 digits.
pub fn numbers_are_short(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Number(n) => n
            .as_f64()
            .is_none_or(|n| n == 0.0 || (1e-30..1e30).contains(&n.abs())),
        Value::Array(items) => items.iter().all(numbers_are_short),
        Value::Object(fields) => fields.values().all(numbers_are_short),
        _ => true,
    }
}

/// About what the JSON text `json` takes in memory once it is read as values, at most.
pub fn memory_as_values(json: &[u8]) -> usize {
    let mut memory = json.len();
    let (mut in_text, mut escaped, mut last) = (false, false, 0);
    for byte in json {
        if in_text {
            in_text = escaped || *byte != b'"';
            escaped = !escaped && *byte == b'\\';
            continue;
        }
        match byte {
            b'"' => {
                in_text = true;
                memory += TEXT;
            }
            b'{' => memory += OBJECT,
            b'[' => memory += ARRAY,
            // An empty one takes no more than another value.
            b'}' if last == b'{' => memory -= OBJECT - VALUE,
            b']' if last == b'[' => memory -= ARRAY - VALUE,
            b',' | b':' => memory += VALUE,
            _ => {}
        }
        if !byte.is_ascii_whitespace() {
            last = *byte;
        }
    }
    memory
}

/// About what `object` takes in memory, at most.
pub fn memory_of(object: &CanonicalJsonObject) -> usize {
    fn of(value: &CanonicalJsonValue) -> usize {
        VALUE
            + match value {
                CanonicalJsonValue::String(text) => text.len(),
                CanonicalJsonValue::Array(items) => items.iter().map(of).sum(),
                CanonicalJsonValue::Object(object) => memory_of(object),
                _ => 0,
            }
    }
    if object.is_empty() {
        return 0;
    }
    let entries = object.iter().map(|(key, value)| key.len() + of(value));
    OBJECT + entries.sum::<usize>()
}

/// Parse a JSON document into a canonical JSON object.
pub fn from_slice(bytes: &[u8]) -> Result<CanonicalJsonObject> {
    let value: serde_json::Value = serde_json::from_slice(bytes)?;
    from_json_value(value)
}

/// Parse a JSON string into a canonical JSON object.
pub fn from_str(s: &str) -> Result<CanonicalJsonObject> {
    from_slice(s.as_bytes())
}

/// Parse an event as our own storage has it, which may be nested deeper than one that arrives.
pub fn from_stored(json: &str) -> Result<CanonicalJsonObject> {
    from_json_value(value_from_stored(json)?)
}

/// [`from_stored`], as a `serde_json::Value`.
pub fn value_from_stored(json: &str) -> Result<serde_json::Value> {
    match serde_json::from_str(json) {
        Err(_) if (128..=MAX_STORED_LEVELS).contains(&levels(json.as_bytes())) => {
            let mut parser = serde_json::Deserializer::from_str(json);
            parser.disable_recursion_limit();
            let value = serde_json::Value::deserialize(&mut parser)?;
            parser.end()?;
            Ok(value)
        }
        read => Ok(read?),
    }
}

/// Convert a `serde_json::Value` (which must be an object) into a canonical JSON object.
pub fn from_json_value(value: serde_json::Value) -> Result<CanonicalJsonObject> {
    match value {
        serde_json::Value::Object(map) => Ok(try_from_json_map(map)?),
        other => Err(Error::InvalidPdu(format!(
            "expected a JSON object, got {}",
            json_type_name(&other)
        ))),
    }
}

/// Serialize any value into a canonical JSON object.
pub fn from_serialize<T: Serialize>(value: &T) -> Result<CanonicalJsonObject> {
    match ruma::canonical_json::to_canonical_value(value)? {
        CanonicalJsonValue::Object(obj) => Ok(obj),
        other => Err(Error::InvalidPdu(format!(
            "expected a JSON object, got {}",
            canonical_type_name(&other)
        ))),
    }
}

/// The canonical string form of an object: sorted keys, minimal whitespace, raw UTF-8.
pub fn to_string(object: &CanonicalJsonObject) -> String {
    // `CanonicalJsonObject` is a `BTreeMap`, so key order is already sorted, and serde_json emits
    // non-ASCII characters unescaped, which is what canonical JSON requires.
    serde_json::to_string(object).unwrap_or_else(|_| "{}".to_owned())
}

/// Convert a canonical object back to a `serde_json::Value`.
pub fn to_json_value(object: CanonicalJsonObject) -> serde_json::Value {
    CanonicalJsonValue::Object(object).into()
}

fn json_type_name(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn canonical_type_name(v: &CanonicalJsonValue) -> &'static str {
    match v {
        CanonicalJsonValue::Null => "null",
        CanonicalJsonValue::Bool(_) => "boolean",
        CanonicalJsonValue::Integer(_) => "integer",
        CanonicalJsonValue::String(_) => "string",
        CanonicalJsonValue::Array(_) => "array",
        CanonicalJsonValue::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_is_estimated_from_the_values_and_not_from_the_texts() {
        let objects = format!("[{}]", vec![r#"{"":0}"#; 1000].join(","));
        assert!(memory_as_values(objects.as_bytes()) > 1000 * OBJECT);
        let arrays = objects
            .replace('{', "[")
            .replace('}', "]")
            .replace("\"\":", "");
        assert!(memory_as_values(arrays.as_bytes()) > 1000 * ARRAY);
        let texts = arrays.replace("[0]", r#""a""#);
        let memory = memory_as_values(texts.as_bytes());
        assert!(memory > texts.len() + 1000 * (VALUE + TEXT));
        for no_json in ["[}", "{]", "}", "]"] {
            assert!(
                memory_as_values(no_json.as_bytes()) < 2 * OBJECT,
                "{no_json}"
            );
        }
        // What looks like values inside a text is text, also after an escaped quote.
        let text = format!(
            r#"{{"body":"\"{}\\","n":[{{}},{{ }}]}}"#,
            "{[:,".repeat(1000)
        );
        let read = from_str(&text).unwrap();
        assert!(memory_as_values(text.as_bytes()) < text.len() + 3 * OBJECT);
        assert!(memory_of(&read) < text.len() + 2 * OBJECT);
        let nested = from_str(&format!(r#"{{"a":{objects}}}"#)).unwrap();
        assert!(memory_of(&nested) > 1000 * OBJECT);
    }

    #[test]
    fn sorts_keys_and_strips_whitespace() {
        let obj = from_str(r#"{ "b": 2, "a": { "d": [1, 2], "c": "x" } }"#).unwrap();
        assert_eq!(to_string(&obj), r#"{"a":{"c":"x","d":[1,2]},"b":2}"#);
    }

    #[test]
    fn keeps_unicode_unescaped() {
        // Spec example: non-ASCII must be emitted as UTF-8, not \u escapes.
        let obj = from_str(r#"{"a": "日本語"}"#).unwrap();
        assert_eq!(to_string(&obj), "{\"a\":\"日本語\"}");
    }

    #[test]
    fn rejects_floats() {
        assert!(from_str(r#"{"a": 1.5}"#).is_err());
    }

    /// An object with this many levels, an even number.
    fn nested(levels: usize) -> String {
        format!(
            "{}1{}",
            r#"{"a":["#.repeat(levels / 2),
            "]}".repeat(levels / 2)
        )
    }

    #[test]
    fn what_has_no_canonical_form_is_told_apart() {
        let field = |json: &str| -> serde_json::Value {
            serde_json::from_str(&format!(r#"{{"a":[{json}]}}"#)).unwrap()
        };
        for good in [
            "0",
            "9007199254740991",
            "-9007199254740991",
            r#""1.5""#,
            "null",
        ] {
            assert!(check(&field(good), 2).is_ok(), "{good}");
            assert!(from_json_value(field(good)).is_ok(), "{good}");
        }
        for bad in [
            "1.5",
            "1.0",
            "1e3",
            "9007199254740992",
            "-9007199254740992",
            "18446744073709551615",
        ] {
            assert!(check(&field(bad), 2).is_err(), "{bad}");
            assert!(from_json_value(field(bad)).is_err(), "{bad}");
        }
        let deep = serde_json::from_str(&nested(8)).unwrap();
        assert!(check(&deep, 8).is_ok() && check(&deep, 7).is_err());
    }

    #[test]
    fn a_number_that_takes_many_digits_is_seen() {
        for (json, short) in [
            (
                r#"{"a":[1.5,-0.0,9007199254740993,1e3,-1e-7,"1e300"]}"#,
                true,
            ),
            (r#"{"a":[{"b":1e300}]}"#, false),
            ("[-1e30]", false),
            ("[1e-300]", false),
        ] {
            let value = serde_json::from_str(json).unwrap();
            assert_eq!(numbers_are_short(&value), short, "{json}");
        }
    }

    #[test]
    fn levels_are_counted_outside_texts() {
        assert_eq!(levels(b"1"), 0);
        assert_eq!(levels(nested(8).as_bytes()), 8);
        assert_eq!(levels(br#"[{"[[[": "\"[[["}, [{}], "\\"]"#), 3);
    }

    #[test]
    fn a_stored_event_is_read_also_when_it_is_nested_deeper_than_one_that_arrives() {
        for deep in [126, 128, MAX_STORED_LEVELS] {
            let object = from_stored(&nested(deep)).unwrap();
            assert_eq!(to_string(&object), nested(deep));
        }
        assert!(from_str(&nested(128)).is_err());
        assert!(from_stored(&nested(MAX_STORED_LEVELS + 2)).is_err());
        assert!(from_stored(&format!("{}}}", nested(128))).is_err());
    }

    #[test]
    fn rejects_non_objects() {
        assert!(from_str("[1,2]").is_err());
    }
}
