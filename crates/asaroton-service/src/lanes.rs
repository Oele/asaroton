//! Work for many at the same time that has to be in order for each: one task per key.

use std::collections::HashMap;

use tokio::task::{Id, JoinSet};

/// The tasks under way, by what they are for. The owner starts them, and none for a key that has
/// one; how many at once is up to the owner as well. They go on to their end when this is dropped.
#[derive(Debug)]
pub struct Lanes<K, T: 'static> {
    tasks: JoinSet<T>,
    keys: HashMap<Id, K>,
}

impl<K, T: Send + 'static> Default for Lanes<K, T> {
    fn default() -> Self {
        Self {
            tasks: JoinSet::new(),
            keys: HashMap::new(),
        }
    }
}

impl<K, T: Send + 'static> Lanes<K, T> {
    pub fn start(&mut self, key: K, work: impl Future<Output = T> + Send + 'static) {
        let id = self.tasks.spawn(work).id();
        self.keys.insert(id, key);
    }

    /// What the tasks under way are for.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.keys.values()
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Waits for the next task to end, as long as it takes when there is none: what it was for
    /// and what it gave, or `None` when it panicked. Nothing is lost when this is dropped.
    pub async fn next_done(&mut self) -> (K, Option<T>) {
        loop {
            let (id, result) = match self.tasks.join_next_with_id().await {
                Some(Ok((id, result))) => (id, Some(result)),
                Some(Err(e)) => (e.id(), None),
                None => std::future::pending().await,
            };
            if let Some(key) = self.keys.remove(&id) {
                return (key, result);
            }
        }
    }
}

impl<K, T: 'static> Drop for Lanes<K, T> {
    fn drop(&mut self) {
        self.tasks.detach_all();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Lanes;

    #[tokio::test(start_paused = true)]
    async fn a_slow_or_failing_task_holds_up_no_other() {
        let mut lanes = Lanes::default();
        lanes.start("slow", async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            1
        });
        lanes.start("fast", async { 2 });
        lanes.start("broken", async { panic!("on purpose") });
        assert_eq!(lanes.len(), 3);
        let mut done = [lanes.next_done().await, lanes.next_done().await];
        done.sort_unstable();
        assert_eq!(done, [("broken", None), ("fast", Some(2))]);
        assert_eq!(lanes.keys().collect::<Vec<_>>(), [&"slow"]);
        assert_eq!(lanes.next_done().await, ("slow", Some(1)));
        assert!(lanes.is_empty());
        let nothing = tokio::time::timeout(Duration::from_secs(60), lanes.next_done()).await;
        assert!(nothing.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn what_is_under_way_goes_on_without_its_owner() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut lanes = Lanes::default();
        lanes.start((), async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            tx.send("done").ok();
        });
        drop(lanes);
        assert_eq!(rx.await, Ok("done"));
    }
}
