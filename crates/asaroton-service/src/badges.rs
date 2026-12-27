//! The number on an app's icon goes down when its user reads on another device. Here is whose
//! number may have gone down; the push worker tells the pushers, once it has been quiet for a
//! moment. A number that goes up needs none of this: the message or the invitation that raises it
//! brings it.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use ruma::{OwnedUserId, UserId};

use crate::Services;

/// How long nothing more has to be read, so that ten conversations in a row give one push.
const PAUSE: Duration = Duration::from_secs(5);
/// How long it takes at most when somebody goes on reading.
const LONGEST: Duration = Duration::from_secs(30);
/// How often that is looked at while there is somebody.
const LOOK_EVERY: Duration = Duration::from_millis(500);

/// See the module.
#[derive(Debug, Default)]
pub struct Badges {
    /// Since when there is something to look at for a user, and the last time that it came.
    lower: parking_lot::Mutex<HashMap<OwnedUserId, (Instant, Instant)>>,
    somebody: tokio::sync::Notify,
}

impl Badges {
    fn note(&self, user: &UserId, now: Instant) {
        let mut lower = self.lower.lock();
        if let Some((_, last)) = lower.get_mut(user) {
            *last = now;
        } else {
            lower.insert(user.to_owned(), (now, now));
            self.somebody.notify_one();
        }
    }

    fn take_settled(&self, now: Instant) -> Vec<OwnedUserId> {
        let settled = |_: &OwnedUserId, (first, last): &mut (Instant, Instant)| {
            now.duration_since(*last) >= PAUSE || now.duration_since(*first) >= LONGEST
        };
        let mut lower = self.lower.lock();
        lower.extract_if(settled).map(|(user, _)| user).collect()
    }

    /// Waits for the next users whose number is to be looked at.
    pub async fn settled(&self) -> Vec<OwnedUserId> {
        loop {
            if self.lower.lock().is_empty() {
                self.somebody.notified().await;
            }
            tokio::time::sleep(LOOK_EVERY).await;
            let settled = self.take_settled(Instant::now());
            if !settled.is_empty() {
                return settled;
            }
        }
    }
}

impl Services {
    /// Something happened by which this user may have less that is unread than before.
    pub fn unread_may_be_lower(&self, user: &UserId) {
        if self.is_local(user) {
            self.badges.note(user, Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use ruma::user_id;

    use super::*;

    #[test]
    fn a_number_is_looked_at_once_after_a_pause() {
        let badges = Badges::default();
        let (alice, bob) = (user_id!("@alice:example.org"), user_id!("@bob:example.org"));
        let none = Vec::<OwnedUserId>::new();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        badges.note(alice, at(0));
        badges.note(alice, at(4));
        badges.note(bob, at(4));
        assert_eq!(badges.take_settled(at(8)), none);
        badges.note(alice, at(8));
        assert_eq!(badges.take_settled(at(9)), [bob]);
        assert_eq!(badges.take_settled(at(13)), [alice]);
        assert_eq!(badges.take_settled(at(60)), none);
        // Who goes on reading is not left out for ever.
        for second in 100..130 {
            badges.note(alice, at(second));
            assert_eq!(badges.take_settled(at(second)), none);
        }
        badges.note(alice, at(130));
        assert_eq!(badges.take_settled(at(130)), [alice]);
    }
}
