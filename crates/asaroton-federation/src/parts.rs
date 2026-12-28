//! Many events of a room one after the other, with a part of them in memory at a time.
//!
//! An event can be 64 KB, and takes many times that once it is read as values. Of some kinds of
//! event a room can have any number: those that were rejected, or that wait for something.

use std::{collections::HashMap, vec::IntoIter};

use asaroton_store::{Store, StoredEvent};
use ruma::OwnedEventId;

use crate::{Federation, Result};

/// How many events are in memory at once, and how much JSON they are together. A larger one is
/// there by itself.
const PART_EVENTS: usize = 100;
const PART_BYTES: i64 = 1024 * 1024;

/// What [`Federation::one_by_one`] gives.
pub(crate) struct OneByOne<'a> {
    store: &'a dyn Store,
    parts: IntoIter<Vec<OwnedEventId>>,
    ready: IntoIter<StoredEvent>,
}

impl OneByOne<'_> {
    /// The next event, as it is stored by now.
    pub(crate) async fn next(&mut self) -> Result<Option<StoredEvent>> {
        loop {
            if let Some(event) = self.ready.next() {
                return Ok(Some(event));
            }
            let Some(part) = self.parts.next() else {
                return Ok(None);
            };
            let mut events = self.store.get_events(&part).await?;
            events.sort_by_key(|event| part.iter().position(|id| id == event.event_id()));
            self.ready = events.into_iter();
        }
    }
}

impl Federation {
    /// These events in this order, each once. Those that are not stored are left out.
    pub(crate) async fn one_by_one(&self, ids: Vec<OwnedEventId>) -> Result<OneByOne<'_>> {
        let store = &*self.services.store;
        let sizes = if ids.is_empty() {
            Vec::new()
        } else {
            store.event_sizes(&ids).await?
        };
        Ok(OneByOne {
            store,
            parts: in_parts(ids, sizes.into_iter().collect()).into_iter(),
            ready: Vec::new().into_iter(),
        })
    }
}

fn in_parts(
    ids: Vec<OwnedEventId>,
    mut sizes: HashMap<OwnedEventId, i64>,
) -> Vec<Vec<OwnedEventId>> {
    let mut parts: Vec<Vec<OwnedEventId>> = Vec::new();
    let mut bytes = 0;
    for id in ids {
        let Some(size) = sizes.remove(&id) else {
            continue;
        };
        bytes += size;
        match parts.last_mut() {
            Some(part) if part.len() < PART_EVENTS && bytes <= PART_BYTES => part.push(id),
            _ => {
                parts.push(vec![id]);
                bytes = size;
            }
        }
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(sizes: &[i64]) -> Vec<Vec<usize>> {
        let id = |n: usize| OwnedEventId::try_from(format!("$event{n}")).unwrap();
        let ids: Vec<_> = (0..sizes.len()).map(id).collect();
        let stored = ids.iter().cloned().zip(sizes.iter().copied());
        // An event without a size is not stored.
        let stored = stored.filter(|(_, size)| *size > 0).collect();
        let place = |part: &OwnedEventId| ids.iter().position(|id| id == part).unwrap();
        in_parts([ids.clone(), ids.clone()].concat(), stored)
            .iter()
            .map(|part| part.iter().map(place).collect())
            .collect()
    }

    #[test]
    fn a_part_ends_at_its_number_of_events_and_at_its_bytes() {
        assert_eq!(cut(&[]), Vec::<Vec<usize>>::new());
        assert_eq!(cut(&[1, 0, 1]), [vec![0, 2]]);
        let lengths = |sizes: &[i64]| cut(sizes).iter().map(Vec::len).collect::<Vec<_>>();
        assert_eq!(lengths(&[1000; 250]), [100, 100, 50]);
        assert_eq!(lengths(&[64 * 1024; 40]), [16, 16, 8]);
        // One that is larger than a part comes by itself, and the next begins anew.
        let large = PART_BYTES + 1;
        assert_eq!(cut(&[10, large, 10, 10]), [vec![0], vec![1], vec![2, 3]]);
        assert_eq!(cut(&[PART_BYTES - 1, 1, 1]), [vec![0, 1], vec![2]]);
    }
}
