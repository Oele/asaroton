//! What a server signs when the body of its request is no canonical JSON as we have it.
//!
//! Canonical JSON has integers of at most 2^53 - 1, and what reads it gives up at some depth. A
//! server that passes on what its users write can send other numbers and deeper values, and signs
//! those as it writes them; keys, texts and spaces are as in canonical JSON.

use std::borrow::Cow;

use serde::de::Error as _;
use serde_json::{Error, Result, value::RawValue};

use crate::canonical::levels;

/// Each level that is open takes some memory. Synapse reads some thousands.
const MAX_LEVELS: usize = 100_000;

/// The canonical form of the JSON text `json`, with every number as it stands there and however
/// deep it is nested. An object that has a key twice is refused.
pub fn canonical(json: &str) -> Result<String> {
    let mut out = String::with_capacity(json.len());
    write(&read(json)?, &mut out)?;
    Ok(out)
}

/// Whether `json` is JSON in which no object has a key twice: readers may differ in which of the
/// two they take.
pub fn reads_one_way(json: &str) -> bool {
    read(json).is_ok()
}

/// A value. Those inside it follow it in the list of all, up to the place that is its end. This is
/// to take no more memory than [`crate::canonical::memory_as_values`] says.
enum Written<'a> {
    /// A text, number or name, as canonical JSON has it.
    Single(Cow<'a, str>),
    Array(usize),
    /// With its keys, in their order in the end, and the places of what they have.
    Object(usize, Box<[Field<'a>]>),
}

type Field<'a> = (Cow<'a, str>, usize);

/// All values in `json`, the outermost first. No value holds another, and nothing here calls
/// itself: a value may be nested deeper than the stack is.
fn read(json: &str) -> Result<Vec<Written<'_>>> {
    if levels(json.as_bytes()) > MAX_LEVELS {
        return Err(Error::custom("nested too deep"));
    }
    let mut rest = Rest(json);
    let mut all = Vec::new();
    // The places of what is not at its end yet, and its keys so far.
    let mut open: Vec<(usize, Vec<Field<'_>>)> = Vec::new();
    loop {
        let place = all.len();
        match rest.next() {
            Some(b'{') => {
                rest.expect(b'{')?;
                all.push(Written::Object(place + 1, Box::default()));
                if !rest.skip(b'}') {
                    open.push((place, vec![(rest.key()?, place + 1)]));
                    continue;
                }
            }
            Some(b'[') => {
                rest.expect(b'[')?;
                all.push(Written::Array(place + 1));
                if !rest.skip(b']') {
                    open.push((place, Vec::new()));
                    continue;
                }
            }
            Some(b'"') => all.push(Written::Single(rest.text()?)),
            _ => all.push(Written::Single(rest.single()?.into())),
        }
        // It may be the last one in what is around it, and that in turn.
        while let Some((outer, fields)) = open.last_mut() {
            let next = all.len();
            match &mut all[*outer] {
                Written::Object(end, sorted) => {
                    if rest.skip(b',') {
                        fields.push((rest.key()?, next));
                        break;
                    }
                    rest.expect(b'}')?;
                    // In the order of code points, as canonical JSON has it.
                    fields.sort_unstable();
                    if fields.windows(2).any(|two| two[0].0 == two[1].0) {
                        return Err(Error::custom("a key stands twice in an object"));
                    }
                    (*end, *sorted) = (next, std::mem::take(fields).into());
                }
                Written::Array(end) => {
                    if rest.skip(b',') {
                        break;
                    }
                    rest.expect(b']')?;
                    *end = next;
                }
                Written::Single(_) => return Err(Error::custom("no JSON")),
            }
            open.pop();
        }
        if open.is_empty() {
            let is_all = rest.next().is_none();
            let more = || Error::custom("something behind the value");
            return is_all.then_some(all).ok_or_else(more);
        }
    }
}

fn write(all: &[Written<'_>], out: &mut String) -> Result<()> {
    // The places of what is not at its end yet, and which item or field of it is next.
    let mut open = Vec::new();
    let mut place = 0;
    loop {
        match &all[place] {
            Written::Single(text) => out.push_str(text),
            Written::Array(_) => {
                out.push('[');
                open.push((place, place + 1));
            }
            Written::Object(..) => {
                out.push('{');
                open.push((place, 0));
            }
        }
        loop {
            let Some((outer, next)) = open.last_mut() else {
                return Ok(());
            };
            match &all[*outer] {
                Written::Object(_, fields) => {
                    if let Some((key, value)) = fields.get(*next) {
                        if *next > 0 {
                            out.push(',');
                        }
                        out.push_str(&serde_json::to_string(key)?);
                        out.push(':');
                        place = *value;
                        *next += 1;
                        break;
                    }
                    out.push('}');
                }
                Written::Array(end) => {
                    if *next < *end {
                        if *next > *outer + 1 {
                            out.push(',');
                        }
                        place = *next;
                        *next = match &all[place] {
                            Written::Single(_) => place + 1,
                            Written::Array(end) | Written::Object(end, _) => *end,
                        };
                        break;
                    }
                    out.push(']');
                }
                Written::Single(_) => {}
            }
            open.pop();
        }
    }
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

    /// Reads a key and gives what it says.
    fn key(&mut self) -> Result<Cow<'a, str>> {
        let written = self.single()?;
        let key = if written.contains('\\') {
            serde_json::from_str::<String>(written)?.into()
        } else {
            let inside = (written.strip_prefix('"')).and_then(|text| text.strip_suffix('"'));
            inside.ok_or_else(|| Error::custom("no JSON"))?.into()
        };
        self.expect(b':')?;
        Ok(key)
    }

    /// Reads a text and gives it as canonical JSON has it.
    fn text(&mut self) -> Result<Cow<'a, str>> {
        let written = self.single()?;
        // Without escapes there is one way to write it.
        Ok(if written.contains('\\') {
            let mut text = serde_json::to_string(&serde_json::from_str::<String>(written)?)?;
            text.shrink_to_fit();
            text.into()
        } else {
            written.into()
        })
    }

    /// Reads a text, a number or a name, and gives it as it stands there.
    fn single(&mut self) -> Result<&'a str> {
        let mut values = serde_json::Deserializer::from_str(self.0).into_iter::<&RawValue>();
        let value = (values.next()).unwrap_or_else(|| Err(Error::custom("no JSON")))?;
        self.0 = &self.0[values.byte_offset()..];
        Ok(value.get())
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
            "[1}",
            r#"{"a":1]"#,
            r#"{"a":[1}]"#,
            "}",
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
            assert!(canonical(json).is_err() && !reads_one_way(json), "{json}");
            // But for the last two all readers agree.
            assert!(
                strict::from_str(json).is_err() || json.contains("a\":1"),
                "{json}"
            );
        }
    }

    #[test]
    fn objects_and_arrays_in_each_other() {
        let json =
            r#"[1,{"b":[{"d":[],"c":{"f":[2,[3]],"e":{}}},4],"a":[[5],{},{"h":6,"g":7}]},[],8]"#;
        let wanted =
            r#"[1,{"a":[[5],{},{"g":7,"h":6}],"b":[{"c":{"e":{},"f":[2,[3]]},"d":[]},4]},[],8]"#;
        assert_eq!(canonical(json).unwrap(), wanted);
    }

    #[test]
    fn however_deep_it_is() {
        for levels in [1, 127, 128, 3000, MAX_LEVELS] {
            let nested = format!("{}1.5{}", "[".repeat(levels), "]".repeat(levels));
            assert_eq!(canonical(&nested).unwrap(), nested);
            let (open, close) = (r#"{"b":"#.repeat(levels), r#","a":2}"#.repeat(levels));
            let sorted = format!("{}1{}", r#"{"a":2,"b":"#.repeat(levels), "}".repeat(levels));
            assert_eq!(canonical(&format!("{open}1{close}")).unwrap(), sorted);
        }
        let deeper = MAX_LEVELS + 1;
        assert!(canonical(&format!("{}{}", "[".repeat(deeper), "]".repeat(deeper))).is_err());
        assert!(canonical(&"[".repeat(3000)).is_err());
    }
}
