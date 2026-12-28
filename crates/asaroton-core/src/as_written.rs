//! What a server signs when the body of its request is no canonical JSON as we have it.
//!
//! Canonical JSON has integers of at most 2^53 - 1, and what reads it gives up at some depth. A
//! server that passes on what its users write can send other numbers and deeper values, and signs
//! those as it writes them; keys, texts and spaces are as in canonical JSON.

use std::borrow::Cow;

use serde::{Deserialize, de::Error as _};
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

/// A value; those inside it are named by their places in the list of all.
enum Written<'a> {
    /// A text, number or name, as canonical JSON has it.
    Single(Cow<'a, str>),
    Array(Vec<usize>),
    /// With its keys, in their order in the end.
    Object(Vec<(String, usize)>),
}

/// All values in `json`, the outermost last. No value holds another, and nothing here calls
/// itself: a value may be nested deeper than the stack is.
fn read(json: &str) -> Result<Vec<Written<'_>>> {
    if levels(json.as_bytes()) > MAX_LEVELS {
        return Err(Error::custom("nested too deep"));
    }
    let mut rest = Rest(json);
    let mut all = Vec::new();
    let mut open = Vec::new();
    loop {
        let mut value = match rest.next() {
            Some(b'{') => {
                rest.expect(b'{')?;
                if !rest.skip(b'}') {
                    open.push(Written::Object(vec![(rest.key()?, 0)]));
                    continue;
                }
                Written::Object(Vec::new())
            }
            Some(b'[') => {
                rest.expect(b'[')?;
                if !rest.skip(b']') {
                    open.push(Written::Array(Vec::new()));
                    continue;
                }
                Written::Array(Vec::new())
            }
            Some(b'"') => Written::Single(rest.text()?),
            _ => Written::Single(rest.single::<&RawValue>()?.get().into()),
        };
        // It may be the last one in what is around it, and that in turn.
        loop {
            let place = all.len();
            all.push(value);
            match open.last_mut() {
                Some(Written::Array(items)) => {
                    items.push(place);
                    if rest.skip(b',') {
                        break;
                    }
                    rest.expect(b']')?;
                }
                Some(Written::Object(fields)) => {
                    if let Some(field) = fields.last_mut() {
                        field.1 = place;
                    }
                    if rest.skip(b',') {
                        fields.push((rest.key()?, 0));
                        break;
                    }
                    rest.expect(b'}')?;
                    // In the order of code points, as canonical JSON has it.
                    fields.sort_unstable();
                    if fields.windows(2).any(|two| two[0].0 == two[1].0) {
                        return Err(Error::custom("a key stands twice in an object"));
                    }
                }
                _ if rest.next().is_none() => return Ok(all),
                _ => return Err(Error::custom("something behind the value")),
            }
            let Some(done) = open.pop() else {
                return Err(Error::custom("no JSON"));
            };
            value = done;
        }
    }
}

fn write(all: &[Written<'_>], out: &mut String) -> Result<()> {
    enum Step<'a> {
        Mark(char),
        Key(&'a str),
        Value(usize),
    }
    let mut steps = vec![Step::Value(all.len() - 1)];
    while let Some(step) = steps.pop() {
        match step {
            Step::Mark(mark) => out.push(mark),
            Step::Key(key) => {
                out.push_str(&serde_json::to_string(key)?);
                out.push(':');
            }
            // What comes first goes last on the pile.
            Step::Value(place) => match &all[place] {
                Written::Single(text) => out.push_str(text),
                Written::Array(items) => {
                    out.push('[');
                    steps.push(Step::Mark(']'));
                    for (n, item) in items.iter().enumerate().rev() {
                        steps.push(Step::Value(*item));
                        if n > 0 {
                            steps.push(Step::Mark(','));
                        }
                    }
                }
                Written::Object(fields) => {
                    out.push('{');
                    steps.push(Step::Mark('}'));
                    for (n, (key, value)) in fields.iter().enumerate().rev() {
                        steps.extend([Step::Value(*value), Step::Key(key)]);
                        if n > 0 {
                            steps.push(Step::Mark(','));
                        }
                    }
                }
            },
        }
    }
    Ok(())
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

    fn key(&mut self) -> Result<String> {
        let key = self.single()?;
        self.expect(b':')?;
        Ok(key)
    }

    /// Reads a text and gives it as canonical JSON has it.
    fn text(&mut self) -> Result<Cow<'a, str>> {
        let from = self.0;
        let text: String = self.single()?;
        let written = &from[..from.len() - self.0.len()];
        // Without escapes there is one way to write it.
        Ok(if written.contains('\\') {
            serde_json::to_string(&text)?.into()
        } else {
            written.into()
        })
    }

    /// Reads a text, a number or a name.
    fn single<T: Deserialize<'a>>(&mut self) -> Result<T> {
        let mut values = serde_json::Deserializer::from_str(self.0).into_iter();
        let value = (values.next()).unwrap_or_else(|| Err(Error::custom("no JSON")))?;
        self.0 = &self.0[values.byte_offset()..];
        Ok(value)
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
            assert!(canonical(json).is_err() && !reads_one_way(json), "{json}");
            // But for the last two all readers agree.
            assert!(
                strict::from_str(json).is_err() || json.contains("a\":1"),
                "{json}"
            );
        }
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
