//! What the clean-ups that go through a whole table share.
use std::time::Duration;

use tokio::time::{Instant, sleep};

/// How many rows a clean-up looks at in one go; on SQLite fewer. Who writes waits for one such part
/// at most.
pub(crate) const PART: i64 = 1000;

/// Leaves the database to others for as long as the part took that began at `started`.
pub(crate) async fn rest(started: Instant) {
    sleep(started.elapsed().min(Duration::from_secs(1))).await;
}
