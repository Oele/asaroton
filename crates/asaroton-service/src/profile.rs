//! Profiles (display name, avatar), propagated to the user's membership events.
//!
//! A change of the name or the picture notes that the user's rooms are to have it as well: see
//! `unfinished.rs`.

use std::sync::Arc;

use asaroton_core::Pdu;
use asaroton_store::{
    MAX_AVATAR_URL_BYTES, MAX_DISPLAY_NAME_CHARS, Membership, Ts, UnfinishedProfile, User,
};
use ruma::{
    UserId,
    api::error::ErrorKind,
    events::{TimelineEventType, room::member::MembershipState},
};
use tokio::sync::Notify;

use crate::{
    Error, Result, Services,
    rooms::LocalEvent,
    txn::TxnTurn,
    unfinished::{self, Unfinished},
};

/// A whole profile stays below this, as `GET /profile/{userId}` gives it.
pub const MAX_PROFILE_BYTES: usize = 64 * 1024;

/// The error for a profile that would become too large.
pub fn profile_too_large(message: impl Into<String>) -> Error {
    Error::matrix(
        ErrorKind::ProfileTooLarge,
        http::StatusCode::BAD_REQUEST,
        message,
    )
}

fn profile_size(user: &User) -> usize {
    let mut profile = user.profile_fields.clone();
    for (key, value) in [
        ("displayname", &user.display_name),
        ("avatar_url", &user.avatar_url),
    ] {
        if let Some(value) = value {
            profile.insert(key.to_owned(), value.as_str().into());
        }
    }
    serde_json::Value::Object(profile).to_string().len()
}

/// Refuses a display name or the address of a picture that is too long for a profile. Setting them
/// does it too: this is for who first has something else to do.
pub fn check_name_and_picture(name: Option<&str>, url: Option<&str>) -> Result<()> {
    if name.is_some_and(|name| name.chars().nth(MAX_DISPLAY_NAME_CHARS).is_some()) {
        return Err(profile_too_large(format!(
            "A display name can have at most {MAX_DISPLAY_NAME_CHARS} characters."
        )));
    }
    if url.is_some_and(|url| url.len() > MAX_AVATAR_URL_BYTES) {
        return Err(profile_too_large(format!(
            "The address of a profile picture can have at most {MAX_AVATAR_URL_BYTES} bytes."
        )));
    }
    Ok(())
}

impl Services {
    /// To be held while the profile changes, and from reading it for a member event until that is
    /// stored: whether a room has the profile is told by which of the two came last. Whoever
    /// holds it takes no lock of a room any more.
    pub(crate) async fn profile_turn(&self, user_id: &UserId) -> TxnTurn {
        self.txn_turn(user_id, None, "profile").await
    }

    pub async fn set_display_name(
        self: &Arc<Self>,
        user_id: &UserId,
        name: Option<&str>,
    ) -> Result<()> {
        check_name_and_picture(name, None)?;
        {
            let _turn = self.profile_turn(user_id).await;
            self.check_profile_size(user_id, |user| user.display_name = name.map(str::to_owned))
                .await?;
            self.store.set_profile(user_id, Some(name), None).await?;
        }
        self.profile_changed(user_id, "displayname").await;
        self.finish_now::<UnfinishedProfile>(user_id).await;
        Ok(())
    }

    pub async fn set_avatar_url(
        self: &Arc<Self>,
        user_id: &UserId,
        url: Option<&str>,
    ) -> Result<()> {
        check_name_and_picture(None, url)?;
        {
            let _turn = self.profile_turn(user_id).await;
            self.check_profile_size(user_id, |user| user.avatar_url = url.map(str::to_owned))
                .await?;
            self.store.set_profile(user_id, None, Some(url)).await?;
        }
        self.profile_changed(user_id, "avatar_url").await;
        self.finish_now::<UnfinishedProfile>(user_id).await;
        Ok(())
    }

    /// Set (`Some`) or clear (`None`) a custom profile field.
    pub async fn set_profile_field(
        &self,
        user_id: &UserId,
        key: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<()> {
        {
            let _turn = self.profile_turn(user_id).await;
            if let Some(value) = value {
                self.check_profile_size(user_id, |user| {
                    user.profile_fields.insert(key.to_owned(), value.clone());
                })
                .await?;
            }
            self.store.set_profile_field(user_id, key, value).await?;
        }
        self.profile_changed(user_id, key).await;
        Ok(())
    }

    /// Refuses a change that makes the profile too large. One that makes it smaller is fine, also
    /// when it is too large after that.
    async fn check_profile_size(
        &self,
        user_id: &UserId,
        change: impl FnOnce(&mut User),
    ) -> Result<()> {
        let Some(mut user) = self.store.get_user(user_id).await? else {
            return Ok(());
        };
        let before = profile_size(&user);
        change(&mut user);
        let after = profile_size(&user);
        if after >= MAX_PROFILE_BYTES && after > before {
            return Err(profile_too_large(
                "With this change the profile would be larger than 64 KiB.",
            ));
        }
        Ok(())
    }

    /// Clear a user's whole profile (account erasure): the display name, the avatar and every
    /// custom field. Not in their rooms, which they leave.
    pub async fn clear_profile(&self, user_id: &UserId) -> Result<()> {
        let Some(user) = self.store.get_user(user_id).await? else {
            return Ok(());
        };
        // Also when there seems to be neither: an address that is too long is not read.
        {
            let _turn = self.profile_turn(user_id).await;
            self.store
                .set_profile(user_id, Some(None), Some(None))
                .await?;
        }
        if user.display_name.is_some() {
            self.profile_changed(user_id, "displayname").await;
        }
        if user.avatar_url.is_some() {
            self.profile_changed(user_id, "avatar_url").await;
        }
        for key in user.profile_fields.keys() {
            self.set_profile_field(user_id, key, None).await?;
        }
        Ok(())
    }

    /// Record a change to a profile field and wake the syncs that follow profile updates
    /// (MSC4429). A failure to record it must not fail the change itself.
    async fn profile_changed(&self, user_id: &UserId, field: &str) {
        let wake = vec![crate::Notification::Profile {
            user_id: user_id.to_owned(),
        }];
        match self.store.record_profile_update(user_id, field).await {
            Ok(at) => {
                self.wake_when_reportable(asaroton_store::SyncStream::ProfileUpdates, at, wake);
            }
            Err(e) => {
                tracing::warn!(%user_id, field, error = %e, "could not record a profile update");
                for n in wake {
                    self.notifier.notify(n);
                }
            }
        }
    }

    /// The rooms that the user is in and that do not have this profile yet.
    async fn rooms_without(&self, profile: &UnfinishedProfile) -> Result<Vec<Membership>> {
        let mut rooms = self.store.memberships_for_user(&profile.user_id).await?;
        rooms.retain(|m| {
            m.membership == MembershipState::Join && m.stream_ordering <= profile.events_at
        });
        Ok(rooms)
    }

    async fn finish_profile(&self, user_id: &UserId) -> Result<bool> {
        loop {
            let unfinished = self.store.unfinished_profiles().await?;
            let Some(profile) = unfinished.into_iter().find(|p| p.user_id == user_id) else {
                return Ok(true);
            };
            // A deactivated account leaves its rooms first, and needs no other name in those.
            let leaving = self.store.unfinished_departures().await?;
            if leaving.iter().any(|d| d.user_id == user_id) {
                return Ok(true);
            }
            let mut failed = false;
            for member in self.rooms_without(&profile).await? {
                let Some(_write) = self.closing.own_write() else {
                    return Ok(false);
                };
                let room_id = &member.room_id;
                match self.send_profile(&member).await {
                    Ok(()) => {}
                    Err(error) if error.is_refusal() => {
                        tracing::info!(%user_id, %room_id, %error, "a room does not take a new name or picture");
                    }
                    Err(error) => {
                        tracing::warn!(%user_id, %room_id, %error, "a new name or picture is not in this room yet");
                        failed = true;
                    }
                }
            }
            if failed {
                return Ok(false);
            }
            // Not when it changed again meanwhile: then the rooms get that one.
            if self.store.profile_finished(&profile).await? {
                return Ok(true);
            }
        }
    }

    /// Sends the user's profile as it is now to a room that they are in.
    async fn send_profile(&self, member: &Membership) -> Result<()> {
        let (room_id, user_id) = (&member.room_id, &*member.user_id);
        let _guard = self.lock_room(room_id).await;
        let _turn = self.profile_turn(user_id).await;
        let mut ctx = self.room_context(room_id, &[user_id]).await?;
        // They may have left since the rooms were read, and a join would put them back. Or they
        // have chosen another name for this room alone.
        if ctx.member(user_id)?.map(Pdu::event_id) != Some(&*member.event_id) {
            return Ok(());
        }
        // Sent directly: the membership logic treats a join of an already joined user as
        // idempotent and would return the existing event.
        let content = self.member_content_for(user_id, "join", None).await?;
        let ev = LocalEvent::new(
            room_id.clone(),
            user_id.to_owned(),
            TimelineEventType::RoomMember,
        )
        .state_key(user_id.as_str())
        .content(&content)?;
        self.send_local_event_locked(&mut ctx, ev).await.map(drop)
    }
}

impl Unfinished for UnfinishedProfile {
    const WHAT: &'static str = "new name or picture";

    fn user_id(&self) -> &UserId {
        &self.user_id
    }

    fn since_ts(&self) -> Ts {
        self.since_ts
    }

    fn wake(services: &Services) -> &Notify {
        &services.profiles_wake
    }

    async fn all(services: &Services) -> Result<Vec<Self>> {
        Ok(services.store.unfinished_profiles().await?)
    }

    async fn go_on(services: &Services, user_id: &UserId) -> Result<bool> {
        services.finish_profile(user_id).await
    }

    async fn give_up(&self, services: &Services) -> Result<()> {
        for m in services.rooms_without(self).await? {
            tracing::warn!(user_id = %self.user_id, room_id = %m.room_id, "a room has an old name or picture of a user, which is not tried again");
        }
        services.store.profile_finished(self).await?;
        Ok(())
    }
}

/// Finishes the changes of a name or picture that are not in all rooms yet.
pub fn start_worker(services: Arc<Services>) {
    unfinished::start_worker::<UnfinishedProfile>(services);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_size_of_a_profile_is_that_of_what_others_get() {
        let mut user = User {
            user_id: ruma::owned_user_id!("@a:x.test"),
            display_name: Some("Zoë \"Z\"".to_owned()),
            avatar_url: None,
            is_admin: false,
            is_guest: false,
            is_deactivated: false,
            is_locked: false,
            is_suspended: false,
            appservice_id: None,
            created_ts: 0,
            profile_fields: serde_json::Map::new(),
        };
        assert_eq!(profile_size(&user), r#"{"displayname":"Zoë \"Z\""}"#.len());
        user.avatar_url = Some("mxc://a/b".to_owned());
        user.profile_fields.insert("m.tz".to_owned(), "UTC".into());
        assert_eq!(
            profile_size(&user),
            r#"{"displayname":"Zoë \"Z\"","avatar_url":"mxc://a/b","m.tz":"UTC"}"#.len()
        );
    }
}
