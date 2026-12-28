//! How much work that users and other servers start is done at once.

use std::{hash::Hash, sync::Arc};

use ruma::OwnedUserId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{Error, Result};

/// So many of those who start work are remembered at least, also when they do nothing now.
const REMEMBERED: usize = 1_000;

/// Places for one kind of work: a number for each user (or server), and one for all of them
/// together.
///
/// Their own place is taken first and the common one last, so that somebody whose work is slow
/// waits behind their own. The places are owned: work that goes on when the client hangs up takes
/// them along, and gives them back when it is done.
#[derive(Debug)]
pub struct Places<Who: Eq + Hash = OwnedUserId> {
    common: Arc<Semaphore>,
    of_one: dashmap::DashMap<Who, Arc<Semaphore>>,
    for_one: usize,
}

impl<Who: Eq + Hash> Places<Who> {
    #[must_use]
    pub fn new(in_all: usize, for_one: usize) -> Self {
        Self {
            common: Arc::new(Semaphore::new(in_all)),
            of_one: dashmap::DashMap::new(),
            for_one,
        }
    }

    pub async fn of_one(&self, who: impl Into<Who>) -> Result<OwnedSemaphorePermit> {
        if self.of_one.len() > REMEMBERED {
            // Who has a place, or waits for one, holds them too.
            (self.of_one).retain(|_, places| Arc::strong_count(places) > 1);
        }
        let places = Arc::clone(
            &*(self.of_one.entry(who.into()))
                .or_insert_with(|| Arc::new(Semaphore::new(self.for_one))),
        );
        take(places, 1).await
    }

    pub async fn common(&self) -> Result<OwnedSemaphorePermit> {
        take(Arc::clone(&self.common), 1).await
    }
}

/// Takes `count` places at once.
pub(crate) async fn take(places: Arc<Semaphore>, count: u32) -> Result<OwnedSemaphorePermit> {
    (places.acquire_many_owned(count).await).map_err(|e| Error::internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ruma::{UserId, user_id};
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn one_user_leaves_places_for_others_until_all_are_taken() {
        let places = Places::<OwnedUserId>::new(2, 1);
        let (ann, ben) = (user_id!("@ann:a.test"), user_id!("@ben:a.test"));
        let soon = Duration::from_millis(20);
        let first = places.of_one(ann).await.unwrap();
        assert!(timeout(soon, places.of_one(ann)).await.is_err());
        let _other = places.of_one(ben).await.unwrap();
        drop(first);
        let _again = timeout(soon, places.of_one(ann)).await.unwrap().unwrap();

        let _one = places.common().await.unwrap();
        let two = places.common().await.unwrap();
        assert!(timeout(soon, places.common()).await.is_err());
        drop(two);
        let _three = timeout(soon, places.common()).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn who_does_nothing_now_is_forgotten_when_there_are_many() {
        let places = Places::<OwnedUserId>::new(1, 1);
        let first: &UserId = user_id!("@ann:a.test");
        let held = places.of_one(first).await.unwrap();
        for n in 0..=2 * REMEMBERED {
            let user = UserId::parse(format!("@u{n}:a.test")).unwrap();
            drop(places.of_one(user).await.unwrap());
        }
        assert!(places.of_one.len() <= REMEMBERED + 1);
        let soon = Duration::from_millis(20);
        assert!(timeout(soon, places.of_one(first)).await.is_err());
        drop(held);
        let _again = timeout(soon, places.of_one(first)).await.unwrap().unwrap();
    }
}
