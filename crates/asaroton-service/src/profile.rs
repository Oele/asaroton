//! Profiles (display name, avatar), propagated to the user's membership events.

use asaroton_store::{MAX_AVATAR_URL_BYTES, MAX_DISPLAY_NAME_CHARS, User};
use ruma::{UserId, api::error::ErrorKind, events::room::member::MembershipState};

use crate::{Error, Result, Services};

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
    pub async fn set_display_name(&self, user_id: &UserId, name: Option<&str>) -> Result<()> {
        check_name_and_picture(name, None)?;
        {
            let _turn = self.txn_turn(user_id, None, "profile").await;
            self.check_profile_size(user_id, |user| user.display_name = name.map(str::to_owned))
                .await?;
            self.store.set_profile(user_id, Some(name), None).await?;
        }
        self.profile_changed(user_id, "displayname").await;
        self.propagate_profile(user_id).await;
        Ok(())
    }

    pub async fn set_avatar_url(&self, user_id: &UserId, url: Option<&str>) -> Result<()> {
        check_name_and_picture(None, url)?;
        {
            let _turn = self.txn_turn(user_id, None, "profile").await;
            self.check_profile_size(user_id, |user| user.avatar_url = url.map(str::to_owned))
                .await?;
            self.store.set_profile(user_id, None, Some(url)).await?;
        }
        self.profile_changed(user_id, "avatar_url").await;
        self.propagate_profile(user_id).await;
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
            let _turn = self.txn_turn(user_id, None, "profile").await;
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
        self.store
            .set_profile(user_id, Some(None), Some(None))
            .await?;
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

    /// Send an updated join event in every joined room. Failures in one room (for example a
    /// room where the user may no longer send events) do not block the others.
    pub(crate) async fn propagate_profile(&self, user_id: &UserId) {
        let Ok(rooms) = self.store.rooms_for_user(user_id, "join").await else {
            return;
        };
        for room_id in rooms {
            // Sent directly: the membership logic treats a join of an already joined user as
            // idempotent and would return the existing event.
            let result = async {
                let content = self.member_content_for(user_id, "join", None).await?;
                let _guard = self.lock_room(&room_id).await;
                let mut ctx = self.room_context(&room_id, &[user_id]).await?;
                // They may have left since the rooms were read, and a join would put them back.
                if ctx.membership(user_id)? != Some(MembershipState::Join) {
                    return Ok(());
                }
                let ev = crate::rooms::LocalEvent::new(
                    room_id.clone(),
                    user_id.to_owned(),
                    ruma::events::TimelineEventType::RoomMember,
                )
                .state_key(user_id.as_str())
                .content(&content)?;
                self.send_local_event_locked(&mut ctx, ev).await.map(drop)
            }
            .await;
            if let Err(e) = result {
                tracing::warn!(%room_id, error = %e, "profile propagation failed");
            }
        }
    }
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
