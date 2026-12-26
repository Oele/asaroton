//! How much work that users start is done at once.

use std::sync::Arc;

use ruma::{OwnedUserId, UserId};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{Error, Result};

/// Places for one kind of work: a number for each user, and one for all of them together.
///
/// A user's own place is taken first and the common one last, so that somebody whose work is slow
/// waits behind their own. The places are owned: work that goes on when the client hangs up takes
/// them along, and gives them back when it is done.
#[derive(Debug)]
pub struct Places {
    common: Arc<Semaphore>,
    of_user: dashmap::DashMap<OwnedUserId, Arc<Semaphore>>,
    for_one_user: usize,
}

impl Places {
    #[must_use]
    pub fn new(in_all: usize, for_one_user: usize) -> Self {
        Self {
            common: Arc::new(Semaphore::new(in_all)),
            of_user: dashmap::DashMap::new(),
            for_one_user,
        }
    }

    pub async fn of_user(&self, user: &UserId) -> Result<OwnedSemaphorePermit> {
        let places = Arc::clone(
            &*self
                .of_user
                .entry(user.to_owned())
                .or_insert_with(|| Arc::new(Semaphore::new(self.for_one_user))),
        );
        take(places).await
    }

    pub async fn common(&self) -> Result<OwnedSemaphorePermit> {
        take(Arc::clone(&self.common)).await
    }
}

async fn take(places: Arc<Semaphore>) -> Result<OwnedSemaphorePermit> {
    (places.acquire_owned().await).map_err(|e| Error::internal(e.to_string()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ruma::user_id;
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn one_user_leaves_places_for_others_until_all_are_taken() {
        let places = Places::new(2, 1);
        let (ann, ben) = (user_id!("@ann:a.test"), user_id!("@ben:a.test"));
        let soon = Duration::from_millis(20);
        let first = places.of_user(ann).await.unwrap();
        assert!(timeout(soon, places.of_user(ann)).await.is_err());
        let _other = places.of_user(ben).await.unwrap();
        drop(first);
        let _again = timeout(soon, places.of_user(ann)).await.unwrap().unwrap();

        let _one = places.common().await.unwrap();
        let two = places.common().await.unwrap();
        assert!(timeout(soon, places.common()).await.is_err());
        drop(two);
        let _three = timeout(soon, places.common()).await.unwrap().unwrap();
    }
}
