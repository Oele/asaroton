//! What is remembered for a while is thrown away now and then. To go over all of it at every
//! request would make each request cost more, the more there were just before.

use std::time::{Duration, Instant};

use parking_lot::Mutex;

const INTERVAL: Duration = Duration::from_secs(30);

/// When something was last gone over.
#[derive(Debug, Default)]
pub struct Sweep(Mutex<Option<Instant>>);

impl Sweep {
    /// Whether it is time to do so again. If it is, the next time is half a minute later.
    pub fn is_due(&self) -> bool {
        self.is_due_at(Instant::now())
    }

    fn is_due_at(&self, now: Instant) -> bool {
        let mut last = self.0.lock();
        let due = last.is_none_or(|at| now.saturating_duration_since(at) >= INTERVAL);
        if due {
            *last = Some(now);
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn once_in_half_a_minute() {
        let (sweep, start) = (Sweep::default(), Instant::now());
        assert!(sweep.is_due_at(start));
        assert!(!sweep.is_due_at(start + INTERVAL / 2));
        assert!(sweep.is_due_at(start + INTERVAL));
        assert!(!sweep.is_due_at(start + INTERVAL));
    }
}
