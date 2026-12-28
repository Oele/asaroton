//! What a server signs when its request has numbers that canonical JSON does not have.
//!
//! Canonical JSON has integers of at most 2^53 - 1. A server that passes on what its users write
//! can send others, and signs those as it writes them; keys, texts and spaces are as in canonical
//! JSON.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize, de::Error as _};
use serde_json::{Error, Result, value::RawValue};

use crate::canonical::levels;

/// The levels of arrays and objects that `serde_json` reads.
const MAX_LEVELS: usize = 127;

/// The canonical form of the JSON text `json`, with every number as it stands there. An object
/// that has a key twice is refused: readers may differ in which of the two they take.
pub fn canonical(json: &str) -> Result<String> {
    if levels(json.as_bytes()) > MAX_LEVELS {
        return Err(Error::custom("nested too deep"));
    }
    let mut rest = Rest(json);
    let value = rest.value()?;
    match rest.next() {
        None => serde_json::to_string(&value),
        Some(_) => Err(Error::custom("something behind the value")),
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Written<'a> {
    Object(BTreeMap<String, Self>),
    Array(Vec<Self>),
    Text(String),
    /// A number, `true`, `false` or `null`.
    Other(&'a RawValue),
}

/// What has not been read yet.
struct Rest<'a>(&'a str);

impl<'a> Rest<'a> {
    /// The next character that is no space.
    fn next(&mut self) -> Option<u8> {
        self.0 = self.0.trim_start_matches([' ', '\n', '\r', '\t']);
        self.0.bytes().next()
    }

    /// Goes past `mark` if that is what comes next.
    fn skip(&mut self, mark: u8) -> bool {
        let is_next = self.next() == Some(mark);
        if is_next {
            self.0 = &self.0[1..];
        }
        is_next
    }

    fn expect(&mut self, mark: u8) -> Result<()> {
        let found = self.skip(mark);
        found.then_some(()).ok_or_else(|| Error::custom("no JSON"))
    }

    /// Reads a text, a number or a name.
    fn single<T: Deserialize<'a>>(&mut self) -> Result<T> {
        let mut values = serde_json::Deserializer::from_str(self.0).into_iter();
        let value = (values.next()).unwrap_or_else(|| Err(Error::custom("no JSON")))?;
        self.0 = &self.0[values.byte_offset()..];
        Ok(value)
    }

    fn value(&mut self) -> Result<Written<'a>> {
        Ok(match self.next() {
            Some(b'{') => {
                let mut fields = BTreeMap::new();
                self.expect(b'{')?;
                while !self.skip(b'}') {
                    if !fields.is_empty() {
                        self.expect(b',')?;
                    }
                    let key: String = self.single()?;
                    self.expect(b':')?;
                    if fields.insert(key, self.value()?).is_some() {
                        return Err(Error::custom("a key stands twice in an object"));
                    }
                }
                Written::Object(fields)
            }
            Some(b'[') => {
                let mut items = Vec::new();
                self.expect(b'[')?;
                while !self.skip(b']') {
                    if !items.is_empty() {
                        self.expect(b',')?;
                    }
                    items.push(self.value()?);
                }
                Written::Array(items)
            }
            Some(b'"') => Written::Text(self.single()?),
            _ => Written::Other(self.single()?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical as strict;

    #[test]
    fn numbers_stay_as_they_are() {
        for number in [
            "1.5",
            "1e3",
            "1E400",
            "-0.0",
            "-0",
            "1.0",
            "1000.0",
            "9007199254740992",
            "9223372036854775809",
            "123456789012345678901234567890",
        ] {
            let json = format!(r#" {{ "b" : [ {number} , {{"n":{number}}}], "a":{number} }} "#);
            let wanted = format!(r#"{{"a":{number},"b":[{number},{{"n":{number}}}]}}"#);
            assert_eq!(canonical(&json).unwrap(), wanted);
        }
    }

    #[test]
    fn the_rest_is_as_in_canonical_json() {
        for json in [
            "{}",
            "{ }",
            r#"{"a":[],"b":[ ],"c":{},"d":[[],[{}]]}"#,
            r#"{"b":true,"a":false,"\u0061a":null,"n":[0,-1,9007199254740991]}"#,
            // Keys in the order of code points, which UTF-16 has otherwise.
            r#"{"\ud83d\ude00":1,"\uffff":2,"é":3,"e":4,"":5,"\"":6}"#,
            r#"{"t":"\u0000\u0001\b\t\n\u000b\f\r\u001f\u007f\u0080\u2028\/ \\ \" \u00e9 é 😀 {[,:"}"#,
            "{\"a\\\"}\":\"]\",\r\n\t\"[\":\"\\\\\"}",
        ] {
            let wanted = strict::to_string(&strict::from_str(json).unwrap());
            assert_eq!(canonical(json).unwrap(), wanted, "{json}");
        }
    }

    #[test]
    fn what_is_no_json_is_refused() {
        for json in [
            "",
            "{",
            "{,}",
            r#"{"a":1,}"#,
            r#"{"a":1 "b":2}"#,
            r#"{"a"1}"#,
            r#"{"a":}"#,
            "{a:1}",
            "{1:1}",
            "[1,]",
            "[1 2]",
            "[1]]",
            "{}{}",
            "[01]",
            "[1.]",
            "[.5]",
            "[+1]",
            "[NaN]",
            "[Infinity]",
            "[nul]",
            "[truefalse]",
            r#"["\ud800"]"#,
            r#"["\x"]"#,
            "[\"\n\"]",
            r#"["a]"#,
            "\u{a0}{}",
            r#"{"a":1.5,"a":1.5}"#,
            r#"{"b":[{"a":1,"\u0061":2}]}"#,
        ] {
            assert!(canonical(json).is_err(), "{json}");
            // But for the last two all readers agree.
            assert!(
                strict::from_str(json).is_err() || json.contains("a\":1"),
                "{json}"
            );
        }
    }

    #[test]
    fn as_deep_as_other_json() {
        let nested = |levels: usize| format!("{}1.5{}", "[".repeat(levels), "]".repeat(levels));
        assert_eq!(canonical(&nested(MAX_LEVELS)).unwrap(), nested(MAX_LEVELS));
        assert!(canonical(&nested(MAX_LEVELS + 1)).is_err());
        assert!(serde_json::from_str::<serde_json::Value>(&nested(MAX_LEVELS)).is_ok());
        assert!(serde_json::from_str::<serde_json::Value>(&nested(MAX_LEVELS + 1)).is_err());
    }
}
