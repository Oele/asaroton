//! Background work that goes on after a panic. The rest of the server does not notice that a task
//! panicked, and nothing would start it again before the next start of the server.

use std::{any::Any, borrow::Cow, panic::AssertUnwindSafe, time::Duration};

use futures::FutureExt;
use tokio::{task::JoinHandle, time::Instant};

/// How long the work waits after a panic. It doubles from one to the next, up to the longest.
const PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_mins(5);

/// Runs `work` as a task until it returns. After a panic it is logged and begins anew, a little
/// later: what it keeps itself is gone, and what is in `with` is as the panic left it.
pub fn keep_going<S, F>(
    name: impl Into<Cow<'static, str>>,
    with: S,
    work: impl Fn(S) -> F + Send + 'static,
) -> JoinHandle<()>
where
    S: Clone + Send + 'static,
    F: Future<Output = ()> + Send + 'static,
{
    let name = name.into();
    tokio::spawn(async move {
        let mut pause = PAUSE;
        loop {
            let begun = Instant::now();
            if go_on(&name, work(with.clone())).await.is_some() {
                return;
            }
            if begun.elapsed() > LONGEST_PAUSE {
                pause = PAUSE;
            }
            tokio::time::sleep(pause).await;
            pause = (2 * pause).min(LONGEST_PAUSE);
        }
    })
}

/// What `step` gives, or `None` when it panicked, which is logged.
pub async fn go_on<T>(name: &str, step: impl Future<Output = T>) -> Option<T> {
    match AssertUnwindSafe(step).catch_unwind().await {
        Ok(value) => Some(value),
        Err(panic) => {
            tracing::error!(
                what = name,
                panic = text(&*panic),
                "background work panicked; it goes on"
            );
            None
        }
    }
}

fn text(panic: &(dyn Any + Send)) -> &str {
    (panic.downcast_ref::<String>().map(String::as_str))
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("not a text")
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn work_that_panics_begins_anew() {
        let done = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        let task = keep_going("counting", Arc::clone(&done), |done| async move {
            while done.fetch_add(1, Ordering::Relaxed) < 5 {
                assert_ne!(done.load(Ordering::Relaxed) % 2, 0, "an even number");
            }
        });
        task.await.unwrap();
        assert_eq!(done.load(Ordering::Relaxed), 6);
        assert_eq!(started.elapsed(), PAUSE + 2 * PAUSE);
    }

    #[tokio::test(start_paused = true)]
    async fn the_pause_grows_and_is_short_again_after_a_while() {
        let starts = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let task = keep_going("failing", Arc::clone(&starts), |starts| async move {
            let nth = {
                let mut starts = starts.lock();
                starts.push(Instant::now());
                starts.len()
            };
            if nth == 12 {
                tokio::time::sleep(2 * LONGEST_PAUSE).await;
            }
            assert!(nth >= 14, "not yet");
        });
        task.await.unwrap();
        let starts = starts.lock();
        let pauses: Vec<_> = (starts.windows(2))
            .map(|two| (two[1] - two[0]).as_secs())
            .collect();
        assert_eq!(pauses, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 601, 2]);
    }

    #[tokio::test]
    async fn the_text_of_a_panic_is_known() {
        fn plain() {
            panic!("plain")
        }
        fn made(number: u8) {
            panic!("number {number}")
        }
        let said = async |step: fn()| {
            let panic = AssertUnwindSafe(async { step() }).catch_unwind().await;
            text(&*panic.unwrap_err()).to_owned()
        };
        assert_eq!(said(plain).await, "plain");
        assert_eq!(said(|| made(5)).await, "number 5");
        assert_eq!(go_on("a step", async { plain() }).await, None);
        assert_eq!(go_on("a step", async { 5 }).await, Some(5));
    }
}
