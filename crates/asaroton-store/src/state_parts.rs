//! A state is written with statements of many rows: with one for each row a room of 100,000 members
//! kept `SQLite` and `MySQL` busy for up to a minute (tracker #690).

use std::collections::BTreeMap;

use ruma::{EventId, OwnedEventId, events::StateEventType};
use serde::Serialize;

use crate::Result;

/// The rows of one statement.
pub(crate) const ROWS: usize = 1000;
/// And about how much text: a display name can be as long as an event, and `MySQL` takes nothing
/// over `max_allowed_packet`.
const TEXT: usize = 1 << 20;

/// An entry of a state: its type, its key and its event.
pub(crate) type Entry<'a> = (&'a StateEventType, &'a str, &'a EventId);

/// The entries of a delta. Of a key that is there more than once the last one counts.
pub(crate) fn last_entries<'a>(
    delta: impl IntoIterator<Item = &'a ((StateEventType, String), OwnedEventId)>,
) -> Vec<Entry<'a>> {
    let last: BTreeMap<_, _> = delta.into_iter().map(|(key, id)| (key, id)).collect();
    (last.into_iter())
        .map(|((ty, key), id)| (ty, key.as_str(), &**id))
        .collect()
}

/// `rows` as JSON arrays, one for each statement.
pub(crate) fn json_parts<T: Serialize>(rows: &[T]) -> Result<Vec<String>> {
    let mut parts = Vec::new();
    for rows in rows.chunks(ROWS) {
        let mut part = String::new();
        for row in rows {
            if part.len() > TEXT {
                parts.push(std::mem::take(&mut part) + "]");
            }
            part.push(if part.is_empty() { '[' } else { ',' });
            part.push_str(&serde_json::to_string(row)?);
        }
        parts.push(part + "]");
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_row_is_in_one_part_and_none_grows_too_large() {
        assert_eq!(json_parts::<u32>(&[]).unwrap().len(), 0);
        let long = "\u{1}".repeat(60_000);
        let mut rows: Vec<(usize, &str)> = (0..2500).map(|n| (n, "a")).collect();
        rows.extend((2500..2520).map(|n| (n, long.as_str())));
        let parts = json_parts(&rows).unwrap();
        // The long ones are 360,000 bytes each in JSON.
        assert_eq!(parts.len(), 3 + 6);
        assert!(parts.iter().all(|part| part.len() < TEXT + 400_000));
        let read: Vec<(usize, String)> = (parts.iter())
            .flat_map(|part| serde_json::from_str::<Vec<_>>(part).unwrap())
            .collect();
        assert!(read.iter().map(|(n, text)| (*n, text.as_str())).eq(rows));
    }
}
