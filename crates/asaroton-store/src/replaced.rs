//! What state events replaced, for all the events of a page in one walk back along the state groups.
//!
//! A group holds what changed since the one before it. So what an event replaced is found by going
//! back to the first group that sets its key, and for a key that was never set that is the whole way.
//! The events of a page nearly always lie on one way, which is gone once for all of them.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use ruma::OwnedEventId;

use crate::{Error, Result, StateGroupId};

/// A type and a state key.
pub(crate) type Key = (String, String);

/// A state event of which is asked what it replaced, and the group from before it.
#[derive(sqlx::FromRow)]
pub(crate) struct Asked {
    event_id: String,
    event_type: String,
    state_key: String,
    prev_group: StateGroupId,
}

/// A group on the way back, with one of the wanted keys that it sets; without, if it sets none.
#[derive(sqlx::FromRow)]
pub(crate) struct GroupRow {
    /// How far back it is.
    pub(crate) distance: i32,
    pub(crate) id: StateGroupId,
    pub(crate) prev_group: Option<StateGroupId>,
    pub(crate) event_type: Option<String>,
    pub(crate) state_key: Option<String>,
    pub(crate) event_id: Option<String>,
}

/// A connection to the database.
#[async_trait]
pub(crate) trait StateGroups: Send {
    /// How many groups one statement reads at most.
    const AT_ONCE: i32 = 4096;

    /// The groups from `from` back, that one first and `most` in all, with what they set of `keys`.
    /// Given are those that set one, those of `waiting`, and the last: the others are of no use.
    async fn back(
        &mut self,
        from: StateGroupId,
        keys: &[Key],
        waiting: &[StateGroupId],
        most: i32,
    ) -> Result<Vec<GroupRow>>;
}

/// How many groups are read at first. Mostly what was replaced is near.
const FEW: i32 = 16;

/// The state event that each of `asked` replaced. One that replaced nothing is left out.
pub(crate) async fn find_replaced<Groups: StateGroups>(
    groups: &mut Groups,
    mut asked: Vec<Asked>,
) -> Result<HashMap<OwnedEventId, OwnedEventId>> {
    let mut replaced = HashMap::new();
    let mut most = FEW;
    // A group is newer than the one before it: the way from the newest passes most others.
    while let Some(from) = asked.iter().map(|a| a.prev_group).max() {
        let keys: HashSet<Key> = (asked.iter())
            .map(|a| (a.event_type.clone(), a.state_key.clone()))
            .collect();
        let keys: Vec<Key> = keys.into_iter().collect();
        let waiting: Vec<StateGroupId> = asked.iter().map(|a| a.prev_group).collect();
        let mut way: HashMap<StateGroupId, i32> = HashMap::new();
        let mut set: HashMap<Key, Vec<(i32, String)>> = HashMap::new();
        let mut further = None;
        for row in groups.back(from, &keys, &waiting, most).await? {
            way.insert(row.id, row.distance);
            further = row.prev_group;
            match (row.event_type, row.state_key, row.event_id) {
                (Some(ty), Some(key), Some(id)) => {
                    set.entry((ty, key)).or_default().push((row.distance, id));
                }
                (None, None, None) => (),
                _ => return Err(Error::Corrupt("incomplete state group entry".into())),
            }
        }
        let mut left = Vec::with_capacity(asked.len());
        for mut a in asked {
            let Some(place) = way.get(&a.prev_group) else {
                // On another way, or further back on this one. A group that is gone leads nowhere.
                if a.prev_group != from {
                    left.push(a);
                }
                continue;
            };
            let key = (a.event_type, a.state_key);
            let earlier = set.get(&key).and_then(|set| {
                // The groups come in their order on the way.
                set.iter().find(|(there, _)| there >= place)
            });
            if let Some((_, earlier)) = earlier {
                let (event, earlier) = crate::pair_of_events((a.event_id, earlier.clone()))?;
                replaced.insert(event, earlier);
            } else if let Some(further) = further {
                (a.event_type, a.state_key) = key;
                a.prev_group = further;
                left.push(a);
            }
        }
        asked = left;
        most = (most * 4).min(Groups::AT_ONCE);
    }
    Ok(replaced)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Groups in memory: the one before each, and the key that it sets.
    #[derive(Default)]
    struct Groups {
        all: HashMap<StateGroupId, (Option<StateGroupId>, Option<usize>)>,
        read: usize,
    }

    fn key(n: usize) -> Key {
        ("org.example.key".into(), n.to_string())
    }

    fn event(group: StateGroupId) -> String {
        format!("$set-in-{group}")
    }

    #[async_trait]
    impl StateGroups for Groups {
        const AT_ONCE: i32 = 512;

        async fn back(
            &mut self,
            from: StateGroupId,
            keys: &[Key],
            waiting: &[StateGroupId],
            most: i32,
        ) -> Result<Vec<GroupRow>> {
            let mut rows = Vec::new();
            let mut here = Some(from);
            for distance in 1..=most {
                let Some((id, (prev_group, sets))) =
                    here.and_then(|id| Some((id, *self.all.get(&id)?)))
                else {
                    break;
                };
                self.read += 1;
                here = prev_group;
                let set = sets.map(key).filter(|key| keys.contains(key));
                let last = distance == most || prev_group.is_none();
                if set.is_some() || waiting.contains(&id) || last {
                    rows.push(GroupRow {
                        distance,
                        id,
                        prev_group,
                        event_id: set.is_some().then(|| event(id)),
                        event_type: set.clone().map(|(ty, _)| ty),
                        state_key: set.map(|(_, key)| key),
                    });
                }
            }
            Ok(rows)
        }
    }

    impl Groups {
        /// What the event that made `group` asks, if it is a state event with a group before it.
        fn asked(&self, group: StateGroupId) -> Option<Asked> {
            let (prev_group, sets) = self.all[&group];
            let (event_type, state_key) = key(sets?);
            Some(Asked {
                event_id: event(group),
                event_type,
                state_key,
                prev_group: prev_group?,
            })
        }

        /// The same for one event, looked up group by group.
        fn replaced_by(&self, group: StateGroupId) -> Option<StateGroupId> {
            let (mut here, sets) = self.all[&group];
            while let Some(id) = here {
                let (prev_group, there) = self.all[&id];
                if there == sets {
                    return Some(id);
                }
                here = prev_group;
            }
            None
        }
    }

    #[tokio::test]
    async fn on_any_branch_the_nearest_earlier_event_is_found() {
        // The same numbers each time, from a simple generator.
        let mut seed = 7_u64;
        let mut below = |n: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            usize::try_from(seed >> 33).unwrap() % n
        };
        for round in 0..40 {
            let mut groups = Groups::default();
            for n in 0..400_usize {
                // Mostly on the last one. Not every branch begins near, and a room can have two roots.
                let prev = match below(20) {
                    _ if n == 0 => None,
                    0 => Some(below(n)),
                    1 if round % 4 == 0 => None,
                    _ => Some(n - 1),
                };
                let sets = (below(10) > 0).then(|| below(5 + 10 * round));
                let id = |n: usize| StateGroupId::try_from(n).unwrap();
                groups.all.insert(id(n), (prev.map(id), sets));
            }
            let asked: Vec<StateGroupId> = (0..400)
                .filter(|_| below(4) == 0)
                .filter(|id| groups.all[id].1.is_some())
                .collect();
            let expected: HashMap<OwnedEventId, OwnedEventId> = (asked.iter())
                .filter_map(|id| Some((event(*id), event(groups.replaced_by(*id)?))))
                .map(|pair| crate::pair_of_events(pair).unwrap())
                .collect();
            assert!(!expected.is_empty());
            let asked = asked.iter().filter_map(|id| groups.asked(*id)).collect();
            let found = find_replaced(&mut groups, asked).await.unwrap();
            assert_eq!(found, expected, "round {round}");
        }
    }

    #[tokio::test]
    async fn a_page_of_keys_that_are_new_goes_back_once() {
        let mut groups = Groups::default();
        for n in 0..3000 {
            let sets = usize::try_from(n).unwrap();
            groups.all.insert(n, ((n > 0).then(|| n - 1), Some(sets)));
        }
        let asked = |groups: &Groups| (2950..3000).filter_map(|n| groups.asked(n)).collect();
        let page = asked(&groups);
        assert!(find_replaced(&mut groups, page).await.unwrap().is_empty());
        assert!(groups.read < 3100, "{} groups were read", groups.read);

        // Nor are more than a few read when the earlier event is near. And a group that is gone
        // ends the way.
        groups.read = 0;
        groups.all.insert(2998, (Some(2997), Some(2999)));
        let near = vec![groups.asked(2999).unwrap()];
        assert_eq!(find_replaced(&mut groups, near).await.unwrap().len(), 1);
        assert_eq!(groups.read, 16);
        groups.all.remove(&2500);
        let page = asked(&groups);
        assert_eq!(find_replaced(&mut groups, page).await.unwrap().len(), 1);
    }
}
