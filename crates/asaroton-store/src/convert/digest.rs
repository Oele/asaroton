//! A digest of a table that does not depend on the order of its rows.

use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use super::{Row, Value};

/// The number of rows and the sum of their hashes: equal for two databases that hold the same
/// rows, whatever order they return them in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Summary {
    pub(super) rows: u64,
    sum: [u128; 2],
}

impl Summary {
    pub(super) fn add(&mut self, row: &Row) {
        let mut hash = Sha256::new();
        for value in row {
            match value {
                Value::Null => hash.update(b"n"),
                Value::Int(number) => {
                    hash.update(b"i");
                    hash.update(number.to_le_bytes());
                }
                Value::Bool(flag) => hash.update(if *flag { b"t" } else { b"f" }),
                Value::Text(text) => part(&mut hash, b"s", text.as_bytes()),
                Value::Bytes(bytes) => part(&mut hash, b"b", bytes),
                Value::Json(text) => part(&mut hash, b"j", canonical(text).as_bytes()),
            }
        }
        let hash = hash.finalize();
        let (halves, _) = hash.as_chunks::<16>();
        for (sum, half) in self.sum.iter_mut().zip(halves) {
            *sum = sum.wrapping_add(u128::from_le_bytes(*half));
        }
        self.rows += 1;
    }
}

fn part(hash: &mut Sha256, tag: &[u8], bytes: &[u8]) {
    hash.update(tag);
    hash.update((bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}

/// JSON written in one way: PostgreSQL's jsonb sorts the keys and writes 1e2 as 100.
fn canonical(text: &str) -> String {
    let Ok(value) = serde_json::from_str::<Json>(text) else {
        return text.to_owned();
    };
    let mut out = String::with_capacity(text.len());
    write(&value, &mut out);
    out
}

fn write(value: &Json, out: &mut String) {
    use std::fmt::Write;
    match value {
        Json::Object(map) => {
            let mut keys: Vec<_> = map.iter().collect();
            keys.sort_unstable_by_key(|(key, _)| *key);
            out.push('{');
            for (key, value) in keys {
                // Debug escapes, so nothing in a key can pass for the structure around it.
                let _ = write!(out, "{key:?}:");
                write(value, out);
                out.push(',');
            }
            out.push('}');
        }
        Json::Array(items) => {
            out.push('[');
            for item in items {
                write(item, out);
                out.push(',');
            }
            out.push(']');
        }
        Json::String(text) => {
            let _ = write!(out, "{text:?}");
        }
        Json::Number(number) => {
            // Every whole number as such, whether or not it was written with a fraction.
            let whole = number
                .as_i64()
                .map(|n| n.to_string())
                .or_else(|| number.as_u64().map(|n| n.to_string()));
            match (whole, number.as_f64()) {
                (Some(whole), _) => out.push_str(&whole),
                // Display of a float writes a whole one without a fraction.
                (None, Some(float)) => {
                    let _ = write!(out, "{}", if float == 0.0 { 0.0 } else { float });
                }
                (None, None) => out.push_str(&number.to_string()),
            }
        }
        Json::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Json::Null => out.push_str("null"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_is_compared_by_value() {
        assert_eq!(
            canonical(r#"{"b":[1.0,1e2,-0.0],"a":{"x":null,"é":"\u00e9"}}"#),
            canonical(r#"{"a": {"é": "é", "x": null}, "b": [1, 100, 0]}"#)
        );
        assert_ne!(canonical(r#"{"a":"1"}"#), canonical(r#"{"a":1}"#));
        assert_ne!(canonical(r#"["a","b"]"#), canonical(r#"["a\",\"b"]"#));
        assert_ne!(canonical("[1,2]"), canonical("[2,1]"));
    }

    #[test]
    fn rows_count_in_any_order_and_as_often_as_they_occur() {
        let row = |n| vec![Value::Int(n), Value::Text("a".into())];
        let sum = |rows: &[i64]| {
            let mut summary = Summary::default();
            for &n in rows {
                summary.add(&row(n));
            }
            summary
        };
        assert_eq!(sum(&[1, 2, 3]), sum(&[3, 1, 2]));
        assert_ne!(sum(&[1, 2, 2]), sum(&[1, 2, 3]));
        assert_ne!(sum(&[1, 1]), sum(&[2, 2]));
        // Where a value ends is part of it.
        let mut split = Summary::default();
        split.add(&vec![Value::Text("ab".into()), Value::Text("c".into())]);
        let mut other = Summary::default();
        other.add(&vec![Value::Text("a".into()), Value::Text("bc".into())]);
        assert_ne!(split, other);
    }
}
