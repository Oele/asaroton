//! What may be done a few times at once, and then once more every so often. Counted in memory:
//! after a restart everybody has the whole allowance again.

use std::{
    hash::Hash,
    time::{Duration, Instant},
};

use dashmap::DashMap;

#[derive(Clone, Copy, Debug)]
pub struct Allowance {
    pub at_once: u32,
    /// How long it takes to get one back.
    pub every: Duration,
}

#[derive(Debug)]
struct Left {
    tries: f64,
    at: Instant,
    /// From when on nothing is used of it, so that it need not be kept.
    full_at: Instant,
}

/// What is left of the allowance of each `K`.
#[derive(Debug)]
pub struct Allowances<K: Eq + Hash> {
    left: DashMap<K, Left>,
    sweep: asaroton_auth::Sweep,
}

impl<K: Eq + Hash> Default for Allowances<K> {
    fn default() -> Self {
        Self {
            left: DashMap::new(),
            sweep: asaroton_auth::Sweep::default(),
        }
    }
}

impl<K: Eq + Hash> Allowances<K> {
    /// Takes one, or says how long until there is one.
    pub fn take(&self, key: K, allowance: Allowance) -> Result<(), Duration> {
        self.take_at(key, allowance, Instant::now())
    }

    pub(crate) fn take_at(
        &self,
        key: K,
        allowance: Allowance,
        now: Instant,
    ) -> Result<(), Duration> {
        if self.sweep.is_due() {
            self.left.retain(|_, left| left.full_at > now);
        }
        let all = f64::from(allowance.at_once);
        let mut left = self.left.entry(key).or_insert(Left {
            tries: all,
            at: now,
            full_at: now,
        });
        let since = now.saturating_duration_since(left.at).as_secs_f64();
        let tries = (left.tries + since / allowance.every.as_secs_f64()).min(all);
        if tries < 1.0 {
            return Err(allowance.every.mul_f64(1.0 - tries));
        }
        *left = Left {
            tries: tries - 1.0,
            at: now,
            full_at: now + allowance.every.mul_f64(all + 1.0 - tries),
        };
        Ok(())
    }

    /// Gives back one that was taken, since nothing came of it.
    pub fn give_back(&self, key: &K) {
        if let Some(mut left) = self.left.get_mut(key) {
            left.tries += 1.0;
        }
    }

    /// The whole allowance again.
    pub fn clear(&self, key: &K) {
        self.left.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_few_at_once_and_then_one_every_so_often() {
        let of_mail = Allowance {
            at_once: 2,
            every: Duration::from_mins(1),
        };
        let counts = Allowances::default();
        let start = Instant::now();
        let after =
            |key, seconds| counts.take_at(key, of_mail, start + Duration::from_secs(seconds));
        assert_eq!([after("a", 0), after("a", 0)], [Ok(()), Ok(())]);
        assert_eq!(after("a", 0), Err(Duration::from_mins(1)));
        assert_eq!(after("b", 0), Ok(()), "another has its own");
        assert_eq!(after("a", 45), Err(Duration::from_secs(15)));
        assert_eq!(after("a", 60), Ok(()));
        assert_eq!(after("a", 60), Err(Duration::from_mins(1)));
        // One that came to nothing need not be waited for.
        counts.give_back(&"a");
        assert_eq!(after("a", 60), Ok(()));
        assert_eq!([after("a", 3600), after("a", 3600)], [Ok(()), Ok(())]);
        assert!(after("a", 3600).is_err(), "never more than two at once");
    }
}
