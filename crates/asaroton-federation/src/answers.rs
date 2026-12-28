//! What the answers to joins take in memory, and what is fetched for received events.
//!
//! The state of a very large room is a hundred megabytes of text and more, and it stays in memory
//! until the room is stored here. So such answers share an amount of memory. Each takes its part as
//! it comes in: what a server only announces takes nothing. One that finds nothing left is given up.
//! So do the states and auth chains that are fetched, with an amount of their own.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const MIB: usize = 1024 * 1024;
/// An answer of up to this size takes nothing of it: most rooms are far from that.
const SMALL: usize = 4 * MIB;
/// What all answers may take together, in MiB of text. Tests have less, to get there.
const TOGETHER: usize = if cfg!(debug_assertions) { 32 } else { 1024 };

/// The memory that the answers share.
#[derive(Clone)]
pub(crate) struct AnswerMemory(Arc<Semaphore>);

impl Default for AnswerMemory {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(TOGETHER)))
    }
}

impl AnswerMemory {
    /// For one answer, which has nothing yet.
    pub(crate) fn share(&self) -> AnswerShare {
        AnswerShare {
            memory: Arc::clone(&self.0),
            taken: None,
            refused: false,
        }
    }
}

/// What one answer takes, until this is dropped.
pub(crate) struct AnswerShare {
    memory: Arc<Semaphore>,
    taken: Option<OwnedSemaphorePermit>,
    refused: bool,
}

impl AnswerShare {
    /// Takes what an answer of so many bytes needs beyond what it has. Whether that was there; if
    /// not, it gives back all.
    pub(crate) fn grow_to(&mut self, bytes: usize) -> bool {
        if !self.try_grow_to(bytes) {
            self.taken = None;
            self.refused = true;
        }
        !self.refused
    }

    /// The same for something of which a part is of use too: if there is not enough left, it keeps
    /// what it has.
    pub(crate) fn try_grow_to(&mut self, bytes: usize) -> bool {
        if bytes <= SMALL {
            return true;
        }
        let has = (self.taken.as_ref()).map_or(0, OwnedSemaphorePermit::num_permits);
        let more = bytes.div_ceil(MIB).saturating_sub(has);
        let more = u32::try_from(more).unwrap_or(u32::MAX);
        match Arc::clone(&self.memory).try_acquire_many_owned(more) {
            Ok(more) => {
                match &mut self.taken {
                    Some(taken) => taken.merge(more),
                    None => self.taken = Some(more),
                }
                true
            }
            Err(_) => false,
        }
    }

    pub(crate) fn is_refused(&self) -> bool {
        self.refused
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_answers_share_the_memory_and_small_ones_need_none() {
        let memory = AnswerMemory::default();
        let mut first = memory.share();
        for part in 1..=TOGETHER {
            assert!(first.grow_to(part * MIB), "{part}");
        }
        assert_eq!(memory.0.available_permits(), 0);

        let mut second = memory.share();
        assert!(second.grow_to(SMALL));
        assert!(!second.is_refused());
        assert!(!second.grow_to(SMALL + 1));
        assert!(second.is_refused());

        drop(first);
        let mut third = memory.share();
        assert!(third.grow_to(SMALL + 1));
        assert_eq!(memory.0.available_permits(), TOGETHER - 5);
        assert!(!third.grow_to((TOGETHER + 1) * MIB));
        assert_eq!(memory.0.available_permits(), TOGETHER, "it is given up");
    }

    #[test]
    fn a_part_of_what_is_fetched_keeps_its_place() {
        let memory = AnswerMemory::default();
        let mut share = memory.share();
        assert!(share.try_grow_to(SMALL + 1));
        assert!(!share.try_grow_to((TOGETHER + 1) * MIB));
        assert_eq!(memory.0.available_permits(), TOGETHER - 5);
        assert!(share.try_grow_to(TOGETHER * MIB));
        drop(share);
        assert_eq!(memory.0.available_permits(), TOGETHER);
    }
}
