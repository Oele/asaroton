//! A room's tips: the events that no other event names yet (its forward extremities), and
//! the states they carry.
//!
//! The state of a room is worked out over all its tips, for every event that comes in, and
//! any member's server can add tips: an event that names an old one is a new tip. So their
//! number is bounded (tracker #558). When there are many, this server ties them up with an
//! event of its own (`Services::tie_up_tips`). Should that not work out, tips are left out
//! here that the state of the room does not depend on.

use std::collections::{HashMap, HashSet};

use asaroton_core::state::StateMap;
use asaroton_store::StateGroupId;
use ruma::{EventId, OwnedEventId, events::StateEventType};

/// The most tips a room keeps, as long as others carry all of its state. More than are tied
/// up at once, so that this is for when that fails.
pub(crate) const MAX_TIPS: usize = 40;

/// The states of some branches of a room: each different one once, with the group that holds
/// it. Hundreds of tips can share one state.
#[derive(Debug, Default)]
pub(crate) struct States {
    pub maps: Vec<StateMap>,
    pub groups: Vec<Option<StateGroupId>>,
}

impl States {
    pub(crate) fn push(&mut self, group: Option<StateGroupId>, map: StateMap) {
        self.maps.push(map);
        self.groups.push(group);
    }

    /// Whether the state of `group` is here. It moves to the end, as if it had been added: in
    /// rooms of version 1 the last one counts.
    pub(crate) fn has(&mut self, group: StateGroupId) -> bool {
        let Some(at) = self.index(Some(group)) else {
            return false;
        };
        self.maps[at..].rotate_left(1);
        self.groups[at..].rotate_left(1);
        true
    }

    fn index(&self, group: Option<StateGroupId>) -> Option<usize> {
        self.groups.iter().position(|g| *g == group)
    }

    /// The group that holds exactly this state.
    pub(crate) fn group_of(&self, state: &StateMap) -> Option<StateGroupId> {
        let mut found = self.groups.iter().zip(&self.maps);
        found.find_map(|(group, map)| group.filter(|_| map == state))
    }

    /// Which of the `old` tips (oldest first, with their groups) can go to leave no more than
    /// [`MAX_TIPS`] with the `new` one: those whose part of `state`, the state of the room,
    /// another one carries as well. What an event set stays so, whoever adds tips.
    pub(crate) fn spare(
        &self,
        state: &StateMap,
        old: &[(&EventId, Option<StateGroupId>)],
        new: Option<StateGroupId>,
    ) -> HashSet<OwnedEventId> {
        let mut spare = HashSet::new();
        let mut excess = (old.len() + 1).saturating_sub(MAX_TIPS);
        if excess == 0 {
            return spare;
        }
        let mut tips = vec![0_usize; self.maps.len()];
        for group in old.iter().map(|(_, group)| *group).chain([new]) {
            if let Some(at) = self.index(group) {
                tips[at] += 1;
            }
        }
        // What of the room's state each one lacks, and how many lack it.
        let lacks: Vec<HashSet<&(StateEventType, String)>> = (self.maps.iter())
            .map(|map| {
                let lacking = state.iter().filter(|(key, id)| map.get(key) != Some(id));
                lacking.map(|(key, _)| key).collect()
            })
            .collect();
        let mut lacking: HashMap<&(StateEventType, String), usize> = HashMap::new();
        for key in lacks.iter().flatten() {
            *lacking.entry(key).or_default() += 1;
        }
        let mut left = self.maps.len();
        for (tip, group) in old {
            if excess == 0 {
                break;
            }
            let Some(at) = group.and_then(|group| self.index(Some(group))) else {
                continue;
            };
            if tips[at] == 1 {
                let alone = |key, count: &usize| *count == left - 1 && !lacks[at].contains(key);
                if left == 1 || lacking.iter().any(|(key, count)| alone(*key, count)) {
                    continue;
                }
                left -= 1;
                for key in &lacks[at] {
                    if let Some(count) = lacking.get_mut(key) {
                        *count -= 1;
                    }
                }
            }
            tips[at] -= 1;
            excess -= 1;
            spare.insert((*tip).to_owned());
        }
        spare
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A state in which each of these users has this membership event.
    fn state(members: &[(&str, &str)]) -> StateMap {
        let entry = |(user, event): &(&str, &str)| {
            let id = OwnedEventId::try_from(format!("${event}")).unwrap();
            ((StateEventType::RoomMember, (*user).to_owned()), id)
        };
        members.iter().map(entry).collect()
    }

    fn ids(count: usize) -> Vec<OwnedEventId> {
        let id = |n| OwnedEventId::try_from(format!("$tip{n:03}")).unwrap();
        (0..count).map(id).collect()
    }

    #[test]
    fn each_state_is_there_once_and_the_last_one_last() {
        let (one, two) = (state(&[("a", "1")]), state(&[("a", "2")]));
        let mut states = States::default();
        for (group, map) in [(1, &one), (2, &two), (1, &one)] {
            if !states.has(group) {
                states.push(Some(group), map.clone());
            }
        }
        assert_eq!(states.groups, [Some(2), Some(1)]);
        assert_eq!(states.maps, [two.clone(), one.clone()]);
        assert_eq!(states.group_of(&two), Some(2));
        assert_eq!(states.group_of(&state(&[("a", "3")])), None);
    }

    #[test]
    fn of_tips_with_one_state_the_oldest_go() {
        let base = state(&[("a", "1")]);
        let mut states = States::default();
        states.push(Some(1), base.clone());
        let tips = ids(MAX_TIPS + 2);
        let old: Vec<_> = tips.iter().map(|id| (&**id, Some(1))).collect();
        let spare = states.spare(&base, &old, Some(1));
        assert_eq!(spare, tips[..3].iter().cloned().collect());
        assert!(states.spare(&base, &old[3..], Some(1)).is_empty());
    }

    #[test]
    fn a_tip_that_alone_carries_a_part_of_the_state_stays() {
        // The oldest tip has the ban of mallory, whose server then adds a tip with a new name
        // for her each time; the last of those names would win if there were no ban.
        let mut states = States::default();
        states.push(Some(0), state(&[("alice", "a"), ("mallory", "ban")]));
        let names = MAX_TIPS + 10;
        for name in 1..=names {
            let own = format!("name{name}");
            let group = i64::try_from(name).unwrap();
            states.push(Some(group), state(&[("alice", "a"), ("mallory", &own)]));
        }
        let room = states.maps[0].clone();
        let tips = ids(names);
        let old = (tips.iter().zip(0..)).map(|(id, group)| (&**id, Some(group)));
        let old: Vec<_> = old.collect();
        let spare = states.spare(&room, &old, Some(i64::try_from(names).unwrap()));
        assert!(!spare.contains(&tips[0]), "the ban has to stay");
        assert_eq!(spare, tips[1..=11].iter().cloned().collect());
        // Of two that carry it one may go.
        states.push(Some(1000), room.clone());
        let twice: Vec<_> = [(&*tips[0], Some(0))].into_iter().chain(old).collect();
        let spare = states.spare(&room, &twice, Some(1000));
        assert!(spare.contains(&tips[0]));
    }

    #[test]
    fn tips_that_each_carry_a_part_stay_however_many() {
        let count = MAX_TIPS + 5;
        let users: Vec<String> = (0..=count).map(|n| format!("user{n}")).collect();
        let mut states = States::default();
        for n in 0..=count {
            let member = |(at, user)| (user, if at == n { "new" } else { "old" });
            let all: Vec<_> = (users.iter().map(String::as_str).enumerate())
                .map(member)
                .collect();
            states.push(Some(i64::try_from(n).unwrap()), state(&all));
        }
        let all: Vec<_> = users.iter().map(|user| (user.as_str(), "new")).collect();
        let tips = ids(count);
        let old = (tips.iter().zip(0..)).map(|(id, group)| (&**id, Some(group)));
        let old: Vec<_> = old.collect();
        let newest = Some(i64::try_from(count).unwrap());
        assert!(states.spare(&state(&all), &old, newest).is_empty());
    }
}
