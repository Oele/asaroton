//! How the states of several groups of a room differ, without reading one of them whole (tracker
//! #653, #687).
//!
//! A group holds what changed since the one before it. So groups whose ways back meet in one have
//! its state, but for what is set on their own ways: those are read, and nothing else. When that
//! would be much, or there is no such group, the whole states have to tell. That is found out for
//! less than one of them costs: it takes the whole way back to the first group of the room.

use std::collections::{BTreeSet, HashMap};

use async_trait::async_trait;
use ruma::{OwnedEventId, events::StateEventType};

use crate::replaced::{Key, StateGroups};
use crate::{CurrentStateEntry, Error, Result, StateGroupId};

/// How the states of some groups differ (see [`StateStore::branches`](crate::StateStore::branches)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Branches {
    /// Where their ways back meet: what none of them changed is as it is in the state of this one.
    pub meet: StateGroupId,
    /// What each of them changed since, in the order in which they were asked for.
    pub changed: Vec<HashMap<(StateEventType, String), OwnedEventId>>,
}

/// How many groups are read at first from each place.
const FEW: usize = 32;
/// How many groups are read in all, about, and how many entries of a state.
const MOST_GROUPS: usize = 4096;
const MOST_ENTRIES: usize = 16_384;

/// How far back a few keys are looked for: about so many groups.
const MOST_LOOKED_THROUGH: usize = 16_384;
/// How many entries tell what was set last.
const SOME_ENTRIES: usize = 64;

/// What a group sets: the type, the state key and the event.
pub(crate) type SetByGroup = (StateGroupId, String, String, String);

/// A connection to the database.
#[async_trait]
pub(crate) trait Ways: Send {
    /// How many groups one statement goes back at most.
    const AT_ONCE: usize = 4096;

    /// The groups back from each of `from`, these included and at most `most` for each, with the one
    /// before them.
    async fn before(
        &mut self,
        from: &[StateGroupId],
        most: usize,
    ) -> Result<Vec<(StateGroupId, Option<StateGroupId>)>>;

    /// What these groups set, at most `most` entries.
    async fn set_by(&mut self, groups: &[StateGroupId], most: usize) -> Result<Vec<SetByGroup>>;
}

/// `None` when they do not meet, or not near enough.
pub(crate) async fn find_branches<W: Ways>(
    store: &mut W,
    groups: &[StateGroupId],
) -> Result<Option<Branches>> {
    // Where each has come, and the groups that it passed.
    let mut at: Vec<StateGroupId> = groups.to_vec();
    let mut ways: Vec<Vec<StateGroupId>> = vec![Vec::new(); groups.len()];
    let mut before: HashMap<StateGroupId, Option<StateGroupId>> = HashMap::new();
    let mut read = 0;
    let mut meet = None;
    for _ in 0..=2 * MOST_GROUPS {
        let places: BTreeSet<StateGroupId> = at.iter().copied().collect();
        // A group is newer than the one before it: from the newest none of the others is passed by.
        // Were it otherwise, they would meet further back or not at all.
        let Some(&newest) = places.last() else {
            break;
        };
        if places.len() == 1 {
            meet = Some(newest);
            break;
        }
        if !before.contains_key(&newest) {
            if read >= MOST_GROUPS {
                break;
            }
            // At first from all of them. Later ones are mostly on the way of the newest.
            let far = (at.iter().zip(&ways))
                .filter(|(at, _)| **at == newest)
                .map(|(_, way)| way.len() * 2);
            let most = far.max().unwrap_or_default().clamp(FEW, W::AT_ONCE);
            let from = if before.is_empty() {
                places.into_iter().collect()
            } else {
                vec![newest]
            };
            let found = store.before(&from, most).await?;
            read += found.len();
            before.extend(found);
        }
        // The first group of a room, or one that is gone.
        let Some(Some(next)) = before.get(&newest) else {
            break;
        };
        for (at, way) in at.iter_mut().zip(&mut ways) {
            if *at == newest {
                way.push(newest);
                *at = *next;
            }
        }
    }
    let Some(meet) = meet else {
        return Ok(None);
    };

    let passed: BTreeSet<StateGroupId> = ways.iter().flatten().copied().collect();
    let passed: Vec<StateGroupId> = passed.into_iter().collect();
    let entries = store.set_by(&passed, MOST_ENTRIES + 1).await?;
    if entries.len() > MOST_ENTRIES {
        return Ok(None);
    }
    let mut set: HashMap<StateGroupId, Vec<_>> = HashMap::new();
    for (group, ty, key, id) in entries {
        let id = OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?;
        let entry = ((StateEventType::from(ty), key), id);
        set.entry(group).or_default().push(entry);
    }
    let changed = ways.iter().map(|way| {
        let mut changed = HashMap::new();
        // The nearest counts.
        for (key, id) in way.iter().filter_map(|group| set.get(group)).flatten() {
            changed.entry(key.clone()).or_insert_with(|| id.clone());
        }
        changed
    });
    Ok(Some(Branches {
        meet,
        changed: changed.collect(),
    }))
}

fn entry(ty: String, state_key: String, id: String) -> Result<CurrentStateEntry> {
    Ok(CurrentStateEntry {
        event_type: ty.into(),
        state_key,
        event_id: OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?,
    })
}

/// What the state of `group` has for these keys, or `None` when that takes going far back.
pub(crate) async fn find_near<Groups: StateGroups>(
    groups: &mut Groups,
    group: StateGroupId,
    keys: &[(StateEventType, String)],
) -> Result<Option<Vec<CurrentStateEntry>>> {
    let mut found = Vec::new();
    let mut keys: Vec<Key> = (keys.iter())
        .map(|(ty, key)| (ty.to_string(), key.clone()))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    let (mut next, mut most) = (Some(group), 64);
    let mut read = 0;
    while let Some(from) = next.take_if(|_| !keys.is_empty()) {
        if read >= MOST_LOOKED_THROUGH {
            return Ok(None);
        }
        // The nearest comes first.
        for row in groups.back(from, &keys, &[], most).await? {
            next = row.prev_group;
            if let (Some(ty), Some(key), Some(id)) = (row.event_type, row.state_key, row.event_id) {
                let key = (ty, key);
                if let Some(at) = keys.iter().position(|wanted| *wanted == key) {
                    keys.swap_remove(at);
                    found.push(entry(key.0, key.1, id)?);
                }
            }
        }
        read += usize::try_from(most).unwrap_or(usize::MAX);
        most = (most * 8).min(Groups::AT_ONCE);
    }
    Ok(Some(found))
}

/// Some of the state of `group`: what was set last.
pub(crate) async fn find_last<W: Ways>(
    store: &mut W,
    group: StateGroupId,
) -> Result<Vec<CurrentStateEntry>> {
    let before: HashMap<_, _> = store.before(&[group], FEW).await?.into_iter().collect();
    let mut way = Vec::new();
    let mut here = Some(group);
    while let Some(id) = here.filter(|_| way.len() < FEW) {
        way.push(id);
        here = before.get(&id).copied().flatten();
    }
    let mut entries = store.set_by(&way, SOME_ENTRIES).await?;
    // When there are more, nothing tells whether a nearer group sets the same.
    if entries.len() == SOME_ENTRIES {
        entries.retain(|(there, ..)| *there == group);
    }
    let place = |there: &StateGroupId| way.iter().position(|id| id == there);
    entries.sort_by_key(|(there, ..)| place(there));
    let mut keys = BTreeSet::new();
    entries.retain(|(_, ty, key, _)| keys.insert((ty.clone(), key.clone())));
    let entries = entries.into_iter();
    entries.map(|(_, ty, key, id)| entry(ty, key, id)).collect()
}

#[cfg(test)]
mod tests {
    use crate::replaced::GroupRow;

    use super::*;

    type State = HashMap<(StateEventType, String), OwnedEventId>;

    /// Groups in memory: the one before each, and the keys that it sets.
    #[derive(Default)]
    struct Groups {
        all: HashMap<StateGroupId, (Option<StateGroupId>, Vec<usize>)>,
        read: usize,
        entries: usize,
    }

    #[async_trait]
    impl Ways for Groups {
        const AT_ONCE: usize = 512;

        async fn before(
            &mut self,
            from: &[StateGroupId],
            most: usize,
        ) -> Result<Vec<(StateGroupId, Option<StateGroupId>)>> {
            assert!(most <= <Self as Ways>::AT_ONCE);
            let mut rows = Vec::new();
            for &from in from {
                let mut here = Some(from);
                for _ in 0..most {
                    let Some(id) = here else { break };
                    here = self.all.get(&id).and_then(|(before, _)| *before);
                    rows.push((id, here));
                }
            }
            self.read += rows.len();
            Ok(rows)
        }

        async fn set_by(
            &mut self,
            groups: &[StateGroupId],
            most: usize,
        ) -> Result<Vec<SetByGroup>> {
            let rows = groups.iter().flat_map(|group| {
                let (_, sets) = &self.all[group];
                sets.iter()
                    .map(|key| (*group, "org.example".into(), key.to_string(), event(*group)))
            });
            let rows: Vec<SetByGroup> = rows.take(most).collect();
            self.entries += rows.len();
            Ok(rows)
        }
    }

    #[async_trait]
    impl StateGroups for Groups {
        const AT_ONCE: i32 = 512;

        async fn back(
            &mut self,
            from: StateGroupId,
            keys: &[Key],
            _waiting: &[StateGroupId],
            most: i32,
        ) -> Result<Vec<GroupRow>> {
            let mut rows = Vec::new();
            let mut here = Some(from);
            for distance in 1..=most {
                let Some((id, (prev_group, sets))) =
                    here.and_then(|id| Some((id, self.all.get(&id)?)))
                else {
                    break;
                };
                self.read += 1;
                let row = |key: Option<Key>| GroupRow {
                    distance,
                    id,
                    prev_group: *prev_group,
                    event_id: key.is_some().then(|| event(id)),
                    event_type: key.clone().map(|(ty, _)| ty),
                    state_key: key.map(|(_, key)| key),
                };
                let set = sets.iter().map(|n| ("org.example".into(), n.to_string()));
                let set: BTreeSet<Key> = set.filter(|key| keys.contains(key)).collect();
                if set.is_empty() && (distance == most || prev_group.is_none()) {
                    rows.push(row(None));
                }
                rows.extend(set.into_iter().map(|key| row(Some(key))));
                here = *prev_group;
            }
            Ok(rows)
        }
    }

    fn event(group: StateGroupId) -> String {
        format!("$set-in-{group}")
    }

    fn id(n: usize) -> StateGroupId {
        StateGroupId::try_from(n).unwrap()
    }

    impl Groups {
        fn state(&self, group: StateGroupId) -> State {
            let mut state = State::new();
            let mut here = Some(group);
            while let Some(id) = here {
                let (before, sets) = &self.all[&id];
                for key in sets {
                    let event = OwnedEventId::try_from(event(id)).unwrap();
                    let key = (StateEventType::from("org.example"), key.to_string());
                    state.entry(key).or_insert(event);
                }
                here = *before;
            }
            state
        }

        fn check(&self, groups: &[StateGroupId], branches: &Branches) {
            assert_eq!(branches.changed.len(), groups.len());
            for (group, changed) in groups.iter().zip(&branches.changed) {
                let mut state = self.state(branches.meet);
                state.extend(changed.clone());
                assert_eq!(state, self.state(*group), "{group} of {groups:?}");
            }
        }

        /// The groups from `from` on, each with one key of its own, on `before`.
        fn chain(&mut self, from: usize, many: usize, before: Option<StateGroupId>) {
            for n in from..from + many {
                let before = if n == from { before } else { Some(id(n - 1)) };
                self.all.insert(id(n), (before, vec![n]));
            }
        }
    }

    #[tokio::test]
    async fn the_differences_make_the_whole_states() {
        // The same numbers each time, from a simple generator.
        let mut seed = 11_u64;
        let mut below = |n: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            usize::try_from(seed >> 33).unwrap() % n
        };
        let (mut met, mut apart) = (0, 0);
        for round in 0..60 {
            let mut groups = Groups::default();
            for n in 0..300_usize {
                let before = match below(12) {
                    _ if n == 0 => None,
                    0 => Some(below(n)),
                    1 if round % 5 == 0 => None,
                    _ => Some(n - 1 - below(n.min(4))),
                };
                let sets = (0..below(4)).map(|_| below(5 + 2 * round)).collect();
                groups.all.insert(id(n), (before.map(id), sets));
            }
            if round % 3 == 0 {
                // Numbers that say nothing about which is older, as an import can bring.
                let other = |n: StateGroupId| (n * 7) % 300;
                groups.all = (groups.all.into_iter())
                    .map(|(n, (before, sets))| (other(n), (before.map(other), sets)))
                    .collect();
            }
            for _ in 0..40 {
                let asked: Vec<StateGroupId> = (0..=below(6)).map(|_| id(below(300))).collect();
                if let Some(branches) = find_branches(&mut groups, &asked).await.unwrap() {
                    groups.check(&asked, &branches);
                    met += 1;
                } else {
                    let first = |mut group| {
                        while let Some(before) = groups.all[&group].0 {
                            group = before;
                        }
                        group
                    };
                    let roots: BTreeSet<_> = asked.iter().map(|group| first(*group)).collect();
                    assert!(roots.len() > 1 || round % 3 == 0, "{asked:?} meet");
                    apart += 1;
                }
            }
        }
        assert!(met > 1000 && apart > 100, "{met} {apart}");
    }

    #[tokio::test]
    async fn some_of_a_state_is_as_all_of_it_has_it() {
        let mut groups = Groups::default();
        for n in 0..3000_usize {
            let sets = match n {
                0 => (0..500).collect(),
                _ => vec![n * 31 % 700, n * n % 90],
            };
            let before = n.checked_sub(1 + usize::from(n % 40 == 0 && n > 40));
            groups.all.insert(id(n), (before.map(id), sets));
        }
        for n in [0, 1, 5, 20, 40, 2999] {
            let state = groups.state(id(n));
            let last = find_last(&mut groups, id(n)).await.unwrap();
            assert!(!last.is_empty(), "{n}");
            for entry in last {
                let key = (entry.event_type, entry.state_key);
                assert_eq!(state.get(&key), Some(&entry.event_id), "{n}");
            }
            for keys in [vec![], vec![3], vec![699, 3, 3, 1000], (0..60).collect()] {
                let keys: Vec<_> = (keys.iter())
                    .map(|key: &usize| (StateEventType::from("org.example"), key.to_string()))
                    .collect();
                let there: State = (state.iter())
                    .filter(|(key, _)| keys.contains(key))
                    .map(|(key, event)| (key.clone(), event.clone()))
                    .collect();
                let near = find_near(&mut groups, id(n), &keys).await.unwrap().unwrap();
                assert_eq!(near.len(), there.len());
                let near = near.into_iter();
                let near = near.map(|entry| ((entry.event_type, entry.state_key), entry.event_id));
                assert_eq!(near.collect::<State>(), there, "{n} {keys:?}");
            }
        }
        groups.chain(3000, 100_000, Some(id(2999)));
        groups.read = 0;
        let far = [(StateEventType::from("org.example"), "1".to_owned())];
        let near = find_near(&mut groups, id(102_999), &far).await.unwrap();
        assert_eq!(near, None);
        assert!(groups.read < 2 * MOST_LOOKED_THROUGH, "{}", groups.read);
    }

    #[tokio::test]
    async fn what_is_far_apart_is_given_up_early() {
        let mut groups = Groups::default();
        groups.chain(0, 200_000, None);
        // Near one another at the end of a long way.
        let near = [id(199_999), id(199_900)];
        let branches = find_branches(&mut groups, &near).await.unwrap().unwrap();
        assert_eq!(branches.meet, near[1]);
        groups.check(&near, &branches);
        assert!(groups.read < 1000, "{} groups were read", groups.read);
        assert_eq!(groups.entries, 99);

        // A long way back, on one way and on two, and with nothing in common.
        groups.chain(200_000, 20_000, Some(id(100)));
        groups.chain(220_000, 20_000, None);
        for far in [
            vec![id(199_999), id(10)],
            vec![id(199_999), id(219_999)],
            vec![id(199_999), id(239_999)],
            (0..20).map(|n| id(239_999 - n * 12_000)).collect(),
        ] {
            (groups.read, groups.entries) = (0, 0);
            assert_eq!(find_branches(&mut groups, &far).await.unwrap(), None);
            assert!(groups.read < 2 * MOST_GROUPS, "{} of {far:?}", groups.read);
            assert_eq!(groups.entries, 0);
        }

        // A group between them that sets a whole state.
        groups.all.get_mut(&id(199_950)).unwrap().1 = (0..50_000).collect();
        groups.entries = 0;
        assert_eq!(find_branches(&mut groups, &near).await.unwrap(), None);
        assert!(groups.entries <= MOST_ENTRIES + 1);

        // One that leads back to itself, and one that is gone.
        groups.all.insert(id(300_000), (Some(id(300_001)), vec![]));
        groups.all.insert(id(300_001), (Some(id(300_000)), vec![]));
        groups.all.insert(id(300_003), (Some(id(300_002)), vec![]));
        for asked in [[300_000, 5], [300_003, 5]] {
            let asked = asked.map(id);
            assert_eq!(find_branches(&mut groups, &asked).await.unwrap(), None);
        }
    }
}
