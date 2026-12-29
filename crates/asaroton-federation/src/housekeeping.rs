//! Periodic cleanup of tables that otherwise only grow, and of what is left of deleted rooms.

use std::{sync::Arc, time::Duration};

use asaroton_service::{Services, keep_going::keep_going, rooms::gone::KEPT_MS};
use asaroton_store::now_ts;
use ruma::RoomId;

/// How long the stored answer to an inbound transaction is kept. It only serves to answer a
/// retransmission, and those come within minutes. The message IDs of to-device messages from
/// other servers are kept as long: they serve to recognise a message in a transaction that is
/// sent again after an attempt that failed here (tracker issue 114).
const RECEIVED_TRANSACTION_AGE: Duration = Duration::from_hours(24);
/// How long it stays known where a server was found, after the time to look again.
const OLD_DISCOVERY_AGE: Duration = Duration::from_hours(24);
/// A destination failing for this long has its queue thinned out.
const DEAD_AFTER: Duration = Duration::from_hours(7 * 24);
/// How long the transaction IDs of clients are known: a client that sends one again gets the event
/// that it stood for. Of the changes to somebody's devices the last one is kept, and the others as
/// long as this.
const KNOWN_AGE: Duration = Duration::from_hours(30 * 24);
/// Of what other servers have of rooms that are not here, so much is forgotten at once.
const DELIVERIES: i64 = 1000;
/// How often those are looked through. No index has the age of a transaction ID, so all of them are
/// read.
const OLD_ROWS_INTERVAL: Duration = Duration::from_hours(24);
const FIRST_RUN: Duration = Duration::from_mins(5);
const INTERVAL: Duration = Duration::from_hours(1);

/// How long to wait where that is `usual`: a second at most in a debug build with
/// `ASAROTON_TEST_SHORT_WAITS` in its environment, for the labs. A release build does not look.
pub(crate) fn wait(usual: Duration) -> Duration {
    if cfg!(debug_assertions) && std::env::var_os("ASAROTON_TEST_SHORT_WAITS").is_some() {
        usual.min(Duration::from_secs(1))
    } else {
        usual
    }
}

/// Start the hourly cleanup, and the daily one next to it: the first time that can take hours.
pub(crate) fn start(services: Arc<Services>) {
    keep_going("daily clean-up", Arc::clone(&services), remove_old_rows);
    keep_going("hourly clean-up", services, |services| async move {
        tokio::time::sleep(wait(FIRST_RUN)).await;
        loop {
            run(&services).await;
            tokio::time::sleep(wait(INTERVAL)).await;
        }
    });
}

async fn remove_old_rows(services: Arc<Services>) {
    // Up to where the changes of devices are thinned out. Only here: after a restart they are
    // read from the start again, once.
    let mut thinned = 0;
    tokio::time::sleep(wait(FIRST_RUN)).await;
    loop {
        let before = now_ts() - millis(KNOWN_AGE);
        let transaction_ids = match services.store.prune_txn_ids(before).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::error!(error = %e, "forgetting old transaction IDs failed");
                0
            }
        };
        let changes = services.store.thin_device_list_changes(thinned, before);
        let device_list_changes = match changes.await {
            Ok((end, rows)) => {
                thinned = end;
                rows
            }
            Err(e) => {
                tracing::error!(error = %e, "thinning out old device list changes failed");
                0
            }
        };
        if transaction_ids + device_list_changes > 0 {
            tracing::info!(
                transaction_ids,
                device_list_changes,
                "removed old transaction IDs and superseded device list changes"
            );
        }
        forget_deliveries(&services).await;
        tokio::time::sleep(wait(OLD_ROWS_INTERVAL)).await;
    }
}

/// Which events other servers have of rooms that are not here any more.
async fn forget_deliveries(services: &Services) {
    let mut forgotten = 0;
    loop {
        match services.store.forget_deliveries(DELIVERIES).await {
            Ok(0) => break,
            Ok(rows) => forgotten += rows,
            Err(e) => {
                tracing::error!(error = %e, "forgetting deliveries of deleted rooms failed");
                break;
            }
        }
    }
    if forgotten > 0 {
        tracing::info!(
            rows = forgotten,
            "forgot what was delivered of deleted rooms"
        );
    }
}

async fn run(services: &Services) {
    let now = now_ts();
    match services
        .store
        .prune_received_transactions(now - millis(RECEIVED_TRANSACTION_AGE))
        .await
    {
        Ok(0) => {}
        Ok(rows) => tracing::info!(rows, "forgot old inbound transactions"),
        Err(e) => tracing::error!(error = %e, "pruning inbound transactions failed"),
    }
    match services
        .store
        .prune_received_to_device(now - millis(RECEIVED_TRANSACTION_AGE))
        .await
    {
        Ok(0) => {}
        Ok(rows) => tracing::debug!(rows, "forgot the IDs of old inbound to-device messages"),
        Err(e) => tracing::error!(error = %e, "pruning inbound to-device message IDs failed"),
    }
    match services
        .store
        .prune_dead_outbox(now - millis(DEAD_AFTER))
        .await
    {
        Ok(0) => {}
        Ok(rows) => {
            tracing::info!(
                rows,
                "thinned out the queues of destinations that have been failing for a week"
            );
        }
        Err(e) => tracing::error!(error = %e, "pruning the federation outbox failed"),
    }
    match services.store.prune_kept_events(now - KEPT_MS).await {
        Ok(0) => {}
        Ok(rows) => tracing::info!(rows, "gave up what was queued of rooms deleted long ago"),
        Err(e) => tracing::error!(error = %e, "giving up events of deleted rooms failed"),
    }
    match services
        .store
        .prune_discovery(now - millis(OLD_DISCOVERY_AGE))
        .await
    {
        Ok(0) => {}
        Ok(rows) => tracing::debug!(rows, "forgot old results of server discovery"),
        Err(e) => tracing::error!(error = %e, "pruning the results of server discovery failed"),
    }
    match services.store.prune_expired_sticky(now).await {
        Ok(0) => {}
        Ok(rows) => tracing::debug!(rows, "forgot expired sticky events"),
        Err(e) => tracing::error!(error = %e, "pruning expired sticky events failed"),
    }
    match services.store.rooms_left_over().await {
        Ok(rooms) => {
            let mut removed = 0_usize;
            for room_id in &rooms {
                match remove_left_over(services, room_id).await {
                    Ok(done) => removed += usize::from(done),
                    Err(e) => {
                        tracing::error!(%room_id, error = %e, "removing what is left of a deleted room failed");
                    }
                }
            }
            if removed > 0 {
                tracing::info!(rooms = removed, "removed what was left of deleted rooms");
            }
        }
        Err(e) => tracing::error!(error = %e, "looking for what is left of deleted rooms failed"),
    }
}

/// Removes what is stored of a room that is not here. False when the deletion of it is still at
/// work, and when it has come back meanwhile: a room is only made known under this lock.
async fn remove_left_over(services: &Services, room_id: &RoomId) -> asaroton_service::Result<bool> {
    {
        let _guard = services.lock_room(room_id).await;
        if services.store.room_exists(room_id).await? {
            return Ok(false);
        }
        services.store.remove_room(room_id).await?;
        services.federation().forget_room(room_id);
    }
    services.remove_room_remains(room_id).await
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}
