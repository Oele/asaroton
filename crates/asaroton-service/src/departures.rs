//! What is still to be done for an account once it is deactivated: its rooms to leave, and with
//! an erasure its data to delete.
//!
//! The deactivation is one transaction, which also notes that this is to be done: see
//! `unfinished.rs`.

use std::sync::Arc;

use asaroton_store::{Membership, Ts, UnfinishedDeparture, now_ts};
use ruma::{UserId, events::room::member::MembershipState};
use tokio::sync::Notify;

use crate::{
    Result, Services,
    unfinished::{self, Unfinished},
};

impl Services {
    /// Deactivate an account: no more logins, all sessions gone, its delayed events cancelled,
    /// its rooms left, its invites rejected and its knocks withdrawn; with `erase` it is erased
    /// as well. Every way of deactivating comes here (the client API, the admin API, MAS).
    pub async fn deactivate(self: &Arc<Self>, user_id: &UserId, erase: bool) -> Result<()> {
        self.keep_servers_own(user_id).await?;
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
        self.finish_now::<UnfinishedDeparture>(user_id).await;
        Ok(())
    }

    /// Gives a deactivated account back. The rooms that it did not leave yet stay.
    pub async fn reactivate(&self, user_id: &UserId) -> Result<()> {
        self.store.set_deactivated(user_id, false).await?;
        self.profiles_wake.notify_one();
        Ok(())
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
                self.profiles_wake.notify_one();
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
        self.departure_is_over(&departure).await?;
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
        }
        for m in self.open_memberships(user_id).await? {
            tracing::warn!(%user_id, room_id = %m.room_id, membership = %m.membership, "a deactivated account could not leave a room, which is not tried again");
        }
        self.departure_is_over(departure).await
    }

    /// Rooms that it is still in are to get its name as it is now, none after an erasure. Until
    /// here nobody saw to that.
    async fn departure_is_over(&self, departure: &UnfinishedDeparture) -> Result<()> {
        self.store.departure_finished(departure).await?;
        self.profiles_wake.notify_one();
        Ok(())
    }
}

impl Unfinished for UnfinishedDeparture {
    const WHAT: &'static str = "deactivation";

    fn user_id(&self) -> &UserId {
        &self.user_id
    }

    fn since_ts(&self) -> Ts {
        self.since_ts
    }

    fn wake(services: &Services) -> &Notify {
        &services.departures_wake
    }

    async fn all(services: &Services) -> Result<Vec<Self>> {
        Ok(services.store.unfinished_departures().await?)
    }

    async fn go_on(services: &Services, user_id: &UserId) -> Result<bool> {
        services.finish_departure(user_id).await
    }

    async fn give_up(&self, services: &Services) -> Result<()> {
        services.give_up_departure(self).await
    }
}

/// Finishes the deactivations that are not.
pub fn start_worker(services: Arc<Services>) {
    unfinished::start_worker::<UnfinishedDeparture>(services);
}
