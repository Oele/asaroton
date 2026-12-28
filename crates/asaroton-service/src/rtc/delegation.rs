//! The worker behind delegated delayed leaves: watches the SFU for the participants whose
//! leave event this server was handed, restarts the event while they stay connected and
//! sends it once they are gone. Webhooks report disconnects immediately; polling covers
//! webhooks that never arrive.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use asaroton_store::{DelegatedLeave, RtcParticipant, now_ts};

use super::{Place, admission::Known, livekit};
use crate::{Services, keep_going::keep_going, lanes::Lanes};

/// How often the SFU is asked who is connected.
const POLL_INTERVAL: Duration = Duration::from_secs(15);

/// About how many calls at once. The leaves of one call may take long, when the policy server of
/// its room is slow or away.
const CALLS_AT_ONCE: usize = 8;

/// A participant that never showed up stops being waited for after this long (or the
/// delay itself when that is shorter): the delayed event then fires on its own.
const CONNECT_WAIT_MS: i64 = 60 * 60 * 1000;

/// Expired `OpenID` tokens and stale participant records are purged this often, and whoever may not
/// be in a call is looked for.
const CLEANUP_INTERVAL: Duration = Duration::from_mins(10);

/// The first time is this long after the start: whoever was in a call has found an SFU that
/// started with the server by then ([`RECONNECT_GRACE_MS`]).
const FIRST_CLEANUP: Duration = Duration::from_secs(75);

/// Participant records older than this are dropped.
const PARTICIPANT_MAX_AGE_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Those of participants who are in a call, or who connect, are renewed from this age on. After
/// that a record is still there for a day, longer than the last token that the SFU gave is valid.
pub(super) const PARTICIPANT_RENEW_AGE_MS: i64 = 6 * 24 * 60 * 60 * 1000;

/// How long they are kept when the SFU cannot be asked who is in a call.
const PARTICIPANT_MAX_AGE_UNASKED_MS: i64 = 2 * PARTICIPANT_MAX_AGE_MS;

/// How long participants who were connected before an SFU in the process started (that is,
/// before the server restarted) are given to connect again before their leave is sent. The
/// clients reconnect by themselves within seconds; `LiveKit`'s JavaScript SDK gives up after
/// about 45 s.
const RECONNECT_GRACE_MS: i64 = 60 * 1000;

/// Starts the worker; does nothing when no SFU is configured. The cleanup goes on beside it: an
/// SFU that is slow to answer about old calls holds up no leave.
pub fn start_worker(services: Arc<Services>) {
    let cleaning = Arc::clone(&services);
    keep_going("records of calls", cleaning, |cleaning| async move {
        tokio::time::sleep(FIRST_CLEANUP).await;
        loop {
            if let Err(e) = cleanup(&cleaning).await {
                tracing::warn!(error = %e, "RTC cleanup failed");
            }
            tokio::time::sleep(CLEANUP_INTERVAL).await;
        }
    });
    keep_going("delegated leaves", services, |services| async move {
        let mut calls = Lanes::default();
        loop {
            if services.rtc.rooms().is_some()
                && let Err(e) = poll(&services, &mut calls).await
            {
                tracing::warn!(error = %e, "delegated leave poll failed");
            }
            let mut next = std::pin::pin!(tokio::time::sleep(POLL_INTERVAL));
            loop {
                tokio::select! {
                    () = &mut next => break,
                    () = services.rtc.wake.notified() => break,
                    _ = calls.next_done() => {}
                }
            }
        }
    });
}

async fn cleanup(services: &Services) -> crate::Result<()> {
    let now = now_ts();
    services.store.purge_expired_openid_tokens(now).await?;
    let all_asked = look_at_calls(services, now).await?;
    let max_age = if all_asked {
        PARTICIPANT_MAX_AGE_MS
    } else {
        PARTICIPANT_MAX_AGE_UNASKED_MS
    };
    services
        .store
        .purge_rtc_participants_before(now - max_age)
        .await?;
    Ok(())
}

/// Looks at everybody who is connected to the SFU. Whoever may not be in their call is taken out of
/// it: the SFU was away when they were barred, or nothing told this server that they were (a ban
/// that came with other state of the room). The records of who is in a call are kept: they say who
/// that is. Gives whether the SFU told of every call who is in it; a call that it does not know has
/// nobody.
async fn look_at_calls(services: &Services, now: i64) -> crate::Result<bool> {
    let Some(rooms) = services.rtc.rooms() else {
        return Ok(true);
    };
    let open = match rooms.list_rooms().await {
        Ok(open) => open,
        Err(e) => {
            tracing::warn!(error = %e, "listing the open calls failed");
            return Ok(false);
        }
    };
    let mut all_asked = true;
    for lk_room in open {
        let mut participants = match rooms.list_participants(&lk_room).await {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!(lk_room, error = %e, "listing the participants of a call failed");
                all_asked = false;
                continue;
            }
        };
        participants.retain(livekit::Participant::is_connected);
        if participants.is_empty() {
            continue;
        }
        let mut connected: HashSet<&str> =
            participants.iter().map(|p| p.identity.as_str()).collect();
        let identities: Vec<&str> = connected.iter().copied().collect();
        let known = services.rtc_known_in(&lk_room, &identities).await?;
        let mut old = Vec::new();
        for Known {
            participant: p,
            barred,
        } in &known
        {
            connected.remove(p.lk_identity.as_str());
            if now - p.issued_ts > PARTICIPANT_RENEW_AGE_MS {
                old.push(p.lk_identity.as_str());
            }
            if let Some(why) = barred {
                super::take_out(&**rooms, p, why).await;
                // Their leave is due.
                services.rtc.wake.notify_one();
            }
        }
        if !old.is_empty() {
            services
                .store
                .renew_rtc_participants(&lk_room, &old, now)
                .await?;
        }
        if !services.rtc.is_own_sfu() {
            // Another service may have given them a token.
            continue;
        }
        for identity in connected {
            tracing::info!(
                lk_room,
                identity,
                why = "no token was issued",
                "removing SFU participant"
            );
            if let Err(e) = rooms.remove_participant(&lk_room, identity).await {
                tracing::warn!(error = %e, "removing SFU participant failed");
            }
        }
    }
    Ok(all_asked)
}

/// Looks at every call in which somebody handed a leave to this server, except where the last look
/// is not done yet.
async fn poll(services: &Arc<Services>, calls: &mut Lanes<String, ()>) -> crate::Result<()> {
    let mut by_room: HashMap<String, Vec<DelegatedLeave>> = HashMap::new();
    for leave in services.store.delegated_leaves().await? {
        by_room
            .entry(leave.lk_room.clone())
            .or_default()
            .push(leave);
    }
    for (lk_room, leaves) in by_room {
        if calls.len() >= CALLS_AT_ONCE {
            calls.next_done().await;
        }
        if calls.keys().any(|call| *call == lk_room) {
            continue;
        }
        let (services, call) = (Arc::clone(services), lk_room.clone());
        calls.start(call, async move {
            if let Err(e) = poll_call(&services, &lk_room, &leaves).await {
                tracing::warn!(lk_room, error = %e, "looking at the leaves of a call failed");
            }
        });
    }
    Ok(())
}

async fn poll_call(
    services: &Services,
    lk_room: &str,
    leaves: &[DelegatedLeave],
) -> crate::Result<()> {
    let Some(rooms) = services.rtc.rooms() else {
        return Ok(());
    };
    let identities: Vec<&str> = leaves.iter().map(|l| l.lk_identity.as_str()).collect();
    let known = services.rtc_known_in(lk_room, &identities).await?;
    let barred: HashMap<&str, (&RtcParticipant, &str)> = (known.iter())
        .filter_map(|k| Some((&*k.participant.lk_identity, (&k.participant, k.barred?))))
        .collect();
    // After that: whoever may not be there and is there all the same is on the list.
    let participants = rooms
        .list_participants(lk_room)
        .await
        .map_err(|e| super::api_error(&e))?;
    let now = now_ts();
    for leave in leaves {
        let Some(ev) = services.store.get_delayed_event(&leave.delay_id).await? else {
            // Sent or cancelled by the client; the delegation went with it.
            services
                .store
                .remove_delegated_leave(&leave.delay_id)
                .await?;
            continue;
        };
        if let Some((p, why)) = barred.get(leave.lk_identity.as_str()) {
            // Out of the call, and then their leave is sent. When the SFU does not take them out, the
            // next look does.
            let is_there = participants.iter().any(|p| p.identity == leave.lk_identity);
            if is_there && !super::take_out(&**rooms, p, why).await {
                continue;
            }
            services.send_delegated_leave(leave).await;
            continue;
        }
        match services.place_in_call(leave, &participants) {
            Place::There { active } => {
                if active {
                    services
                        .store
                        .mark_delegated_leave_connected(&leave.delay_id, now)
                        .await?;
                }
                // Restart with headroom: the event never gets closer than half its delay.
                if now - ev.running_since > ev.delay_ms / 2 {
                    services
                        .store
                        .restart_delayed_event(&leave.delay_id, now)
                        .await?;
                    services.delayed.wake.notify_one();
                }
            }
            Place::Expected => {}
            Place::Gone if leave.connected_ts.is_some() => {
                services.send_delegated_leave(leave).await;
            }
            Place::Gone if now - leave.created_ts > CONNECT_WAIT_MS.min(ev.delay_ms) => {
                tracing::info!(delay_id = %leave.delay_id, "participant never connected: dropping delegation");
                services
                    .store
                    .remove_delegated_leave(&leave.delay_id)
                    .await?;
            }
            Place::Gone => {}
        }
    }
    Ok(())
}

/// Whether a participant that connected at `connected_ts` and is not in the SFU now may still
/// come back to it: the SFU started (with this server) after the participant connected, and
/// not long ago.
pub(super) fn may_be_reconnecting(connected_ts: i64, sfu_started: Option<i64>, now: i64) -> bool {
    sfu_started.is_some_and(|started| connected_ts < started && now - started < RECONNECT_GRACE_MS)
}

#[cfg(test)]
mod tests {
    use super::{RECONNECT_GRACE_MS, may_be_reconnecting};

    #[test]
    fn participants_from_before_a_restart_get_time_to_reconnect() {
        let started = 1_000_000;
        // connected before the SFU in the process started: waited for, for a while
        assert!(may_be_reconnecting(started - 5, Some(started), started + 1));
        assert!(may_be_reconnecting(
            started - 5,
            Some(started),
            started + RECONNECT_GRACE_MS - 1
        ));
        assert!(!may_be_reconnecting(
            started - 5,
            Some(started),
            started + RECONNECT_GRACE_MS
        ));
        // connected to this SFU and gone from it: gone
        assert!(!may_be_reconnecting(
            started + 5,
            Some(started),
            started + 10
        ));
        // an SFU of its own: it did not restart with this server
        assert!(!may_be_reconnecting(started - 5, None, started + 1));
    }
}
