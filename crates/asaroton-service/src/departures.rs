//! What is still to be done for an account once it is deactivated: its rooms to leave, and with
//! an erasure its data to delete.
//!
//! The deactivation is one transaction, which also notes that this is to be done. The request
//! that asked for it goes on with it at once. A worker does what is left then: the server was
//! stopped halfway, or something failed.

use std::{collections::HashMap, sync::Arc, time::Duration};

use asaroton_store::{Membership, UnfinishedDeparture, now_ts};
use ruma::{OwnedUserId, UserId, events::room::member::MembershipState};

use crate::{Result, Services, keep_going::keep_going};

/// How long the request waits for it. Longer only when other servers keep it waiting, or with
/// very many rooms: it then goes on without the request.
const ASKED_WITHIN: Duration = Duration::from_secs(20);
/// How long the worker waits before it tries again; twice as long each time.
const RETRY: Duration = Duration::from_secs(10);
const LONGEST_RETRY: Duration = Duration::from_secs(3600);
/// A room that this often and for this long could not be left stays as it is.
const TRIES: u32 = 3;
const TRIED_FOR_MS: i64 = 24 * 3600 * 1000;

impl Services {
    /// Deactivate an account: no more logins, all sessions gone, its delayed events cancelled,
    /// its rooms left, its invites rejected and its knocks withdrawn; with `erase` it is erased
    /// as well. Every way of deactivating comes here (the client API, the admin API, MAS).
    pub async fn deactivate(self: &Arc<Self>, user_id: &UserId, erase: bool) -> Result<()> {
        let turn = self.own_keys_turn(user_id).await;
        let servers = self.servers_told_of_keys(user_id).await?;
        let gone = self.close_account(user_id, erase, &servers).await?;
        drop(turn);
        tracing::info!(%user_id, erase, "account deactivated");
        self.auth.forget_user(user_id);
        if let Some(at) = gone.at {
            self.wake_for_keys(user_id, at, &servers);
        }
        self.pushers_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.rtc_remove_account(user_id, "account deactivated")
            .await;
        // Whoever asked for this can no longer log in to ask again. So what goes wrong from
        // here on is for the worker, and no reason to say that it was not done.
        let (services, user) = (Arc::clone(self), user_id.to_owned());
        let rest = tokio::spawn(async move {
            if !services.go_on_with_departure(&user).await {
                services.departures_wake.notify_one();
            }
        });
        let _ = tokio::time::timeout(ASKED_WITHIN, rest).await;
        Ok(())
    }

    /// Whether nothing is left to be done for this account.
    async fn go_on_with_departure(&self, user_id: &UserId) -> bool {
        // The request and the worker do not do the same twice.
        let _turn = self.txn_turn(user_id, None, "departure").await;
        self.finish_departure(user_id).await.unwrap_or_else(|error| {
            tracing::warn!(%user_id, %error, "a deactivation is not finished yet; this will be retried");
            false
        })
    }

    async fn finish_departure(&self, user_id: &UserId) -> Result<bool> {
        let unfinished = self.store.unfinished_departures().await?;
        let Some(departure) = unfinished.into_iter().find(|d| d.user_id == user_id) else {
            return Ok(true);
        };
        let Some(write) = self.closing.own_write() else {
            return Ok(false);
        };
        // It is out of its calls: the leaves that it handed to this server say so in their rooms.
        for leave in self.store.delegated_leaves().await? {
            if leave.user_id == user_id {
                self.send_delegated_leave(&leave).await;
            }
        }
        // An account that can no longer log in sends nothing more: not a delayed event it
        // scheduled before (tracker #107). Another delayed leave of a call is not needed either:
        // the leave from the room below ends the call membership as well. Finalising is the same
        // step a cancel takes, so a delayed event the worker is sending right now is not
        // cancelled under it.
        for ev in self.store.delayed_events_for_user(user_id).await? {
            self.store
                .finalise_delayed_event(&ev.delay_id, now_ts())
                .await?;
        }
        // Before the rooms, so that none of them holds it up; and when it fails, the rooms are
        // left all the same.
        let erased = if departure.erase {
            self.erase_data(user_id).await
        } else {
            Ok(())
        };
        drop(write);
        // It leaves its rooms, rejects its invites and withdraws its knocks (#108): the spec only
        // asks that it can no longer log in, but a member that will never come back would stay in
        // every member list, and its server among the room's destinations, for good. The rooms it
        // is in come first: for the others a server may have to be waited for.
        let mut rooms = self.open_memberships(user_id).await?;
        rooms.sort_by_key(|m| m.membership != MembershipState::Join);
        for m in rooms {
            let Some(_write) = self.closing.own_write() else {
                return Ok(false);
            };
            // An administrator can give the account back at any moment.
            let account = self.store.get_user(user_id).await?;
            if !account.is_some_and(|account| account.is_deactivated) {
                return Ok(true);
            }
            if let Err(e) = self.leave_room(&m.room_id, user_id, None).await {
                tracing::warn!(room_id = %m.room_id, error = %e, "deactivation: could not leave the room");
            }
        }
        erased?;
        if !self.open_memberships(user_id).await?.is_empty() {
            return Ok(false);
        }
        self.store.departure_finished(&departure).await?;
        Ok(true)
    }

    async fn open_memberships(&self, user_id: &UserId) -> Result<Vec<Membership>> {
        let mut rooms = self.store.memberships_for_user(user_id).await?;
        rooms.retain(|m| {
            matches!(
                m.membership,
                MembershipState::Join | MembershipState::Invite | MembershipState::Knock
            )
        });
        Ok(rooms)
    }

    /// Leaves it at the rooms that could be left.
    async fn give_up_departure(&self, departure: &UnfinishedDeparture) -> Result<()> {
        let user_id = &departure.user_id;
        if departure.erase {
            self.erase_data(user_id).await?;
            self.propagate_profile(user_id).await;
        }
        for m in self.open_memberships(user_id).await? {
            tracing::warn!(%user_id, room_id = %m.room_id, membership = %m.membership, "a deactivated account could not leave a room, which is not tried again");
        }
        Ok(self.store.departure_finished(departure).await?)
    }
}

/// Finishes the deactivations that are not, those from before the start first.
pub fn start_worker(services: Arc<Services>) {
    keep_going("deactivations", services, |services| async move {
        let mut tried: HashMap<OwnedUserId, u32> = HashMap::new();
        let mut pause = RETRY;
        loop {
            let left = match services.store.unfinished_departures().await {
                Ok(departures) => {
                    let mut left = false;
                    for departure in departures {
                        left |= !take_up(&services, &departure, &mut tried).await;
                    }
                    left
                }
                Err(error) => {
                    tracing::warn!(%error, "looking up the unfinished deactivations will be retried");
                    true
                }
            };
            if services.closing.has_begun() {
                return;
            }
            if !left {
                tried.clear();
                pause = LONGEST_RETRY;
            }
            tokio::select! {
                () = services.departures_wake.notified() => pause = RETRY,
                () = tokio::time::sleep(pause) => pause = (2 * pause).min(LONGEST_RETRY),
            }
        }
    });
}

/// Whether this one needs no further look.
async fn take_up(
    services: &Services,
    departure: &UnfinishedDeparture,
    tried: &mut HashMap<OwnedUserId, u32>,
) -> bool {
    if services.go_on_with_departure(&departure.user_id).await {
        return true;
    }
    let tries = tried.entry(departure.user_id.clone()).or_default();
    *tries += 1;
    if *tries < TRIES || now_ts() - departure.since_ts < TRIED_FOR_MS {
        return false;
    }
    match services.give_up_departure(departure).await {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(user_id = %departure.user_id, %error, "giving up on a deactivation failed");
            false
        }
    }
}
