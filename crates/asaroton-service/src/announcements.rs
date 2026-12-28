//! Local announcement rooms. Readers receive the room in sync without being added to its member list.
use std::collections::{BTreeMap, BTreeSet};

use asaroton_auth::Sender;
use asaroton_store::{Membership, NewUser};
use ruma::{OwnedMxcUri, OwnedUserId, RoomId, UserId, events::room::member::MembershipState};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    Error, Result, Services,
    rooms::{create::CreateRoomRequest, membership::OtherMembership},
    sync::SyncToken,
};

const MANAGEMENT_ACCOUNT: &str = "io.asaroton.internal.announcements";

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AnnouncementConfig {
    pub room_management_localpart: String,
    pub rooms: Vec<AnnouncementRoom>,
}
impl Default for AnnouncementConfig {
    fn default() -> Self {
        Self {
            room_management_localpart: "_server_announcements".into(),
            rooms: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnnouncementRoom {
    pub id: String,
    pub room_name: String,
    pub room_topic: Option<String>,
    pub room_avatar_url: Option<OwnedMxcUri>,
    #[serde(default)]
    pub allowed_user_ids: Vec<OwnedUserId>,
    #[serde(default)]
    pub excluded_user_ids: Vec<OwnedUserId>,
}

/// What the rules of a room refuse at the start, which goes on then. Any other failure stops it, as
/// one of the database.
fn refusal<T>(done: Result<T>) -> Result<Option<Error>> {
    match done {
        Err(error) if error.is_refusal() => Ok(Some(error)),
        done => done.map(|_| None),
    }
}

impl Services {
    pub fn announcement_manager(&self) -> Result<OwnedUserId> {
        let localpart = &self.config.server_announcements.room_management_localpart;
        if localpart.is_empty()
            || !localpart
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_-./=+".contains(&c))
        {
            return Err(Error::invalid_param(
                "Invalid announcement management localpart.",
            ));
        }
        OwnedUserId::try_from(format!("@{localpart}:{}", self.server_name()))
            .map_err(|e| Error::invalid_param(e.to_string()))
    }

    /// Reconcile configured content and speaking permissions before serving client requests.
    pub async fn prepare_announcements(&self) -> Result<()> {
        let config = &self.config.server_announcements;
        if config.rooms.is_empty() {
            return Ok(());
        }
        let manager = self.announcement_manager()?;
        let mut ids = BTreeSet::new();
        for r in &config.rooms {
            if r.id.is_empty()
                || r.id.contains('/')
                || !ids.insert(r.id.as_str())
                || r.room_name.is_empty()
                || r.room_avatar_url
                    .as_ref()
                    .is_some_and(|uri| !uri.is_valid())
                || r.allowed_user_ids
                    .iter()
                    .chain(&r.excluded_user_ids)
                    .any(|u| !self.is_local(u) || u == &manager)
                || r.excluded_user_ids
                    .iter()
                    .any(|u| r.allowed_user_ids.contains(u))
            {
                return Err(Error::invalid_param(format!(
                    "Invalid announcement room configuration for {:?}.",
                    r.id
                )));
            }
        }
        if let Some(user) = self.store.get_user(&manager).await? {
            if user.appservice_id.as_deref() != Some(MANAGEMENT_ACCOUNT) {
                return Err(Error::invalid_param(
                    "Announcement management identity already belongs to an account.",
                ));
            }
        } else {
            self.store
                .create_user(NewUser {
                    user_id: manager.clone(),
                    password_hash: None,
                    display_name: Some("Server announcements".into()),
                    is_admin: false,
                    is_guest: false,
                    appservice_id: Some(MANAGEMENT_ACCOUNT.into()),
                })
                .await?;
        }
        self.announcer
            .set(manager.clone())
            .map_err(|_| Error::internal("Announcement rooms initialized twice."))?;
        let mut rooms = BTreeMap::new();
        for r in &config.rooms {
            let tag = format!("io.asaroton.announcement.{}", r.id);
            let existing = self
                .store
                .get_account_data(&manager, None, &tag)
                .await?
                .and_then(|a| {
                    a.content
                        .get("room_id")
                        .and_then(Value::as_str)
                        .and_then(|s| RoomId::parse(s).ok())
                });
            let room = match existing {
                Some(id) if self.store.room_exists(&id).await? => id,
                _ => {
                    let room=self.create_room(CreateRoomRequest{
                        creator:manager.clone(),room_version:Some(ruma::RoomVersionId::V11),visibility:None,
                        preset:Some(ruma::api::client::room::create_room::v3::RoomPreset::PrivateChat),
                        name:Some(r.room_name.clone()),topic:r.room_topic.clone(),room_alias_name:None,invite:Vec::new(),
                        is_direct:false,creation_content:Some(json!({"m.federate":false})),
                        power_level_content_override:Some(json!({"events_default":50,"state_default":100,"invite":100,"kick":100,"ban":100,"redact":100})),
                        initial_state:vec![("m.room.history_visibility".into(),String::new(),json!({"history_visibility":"world_readable"}))],
                        room_id:None,
                    }).await?;
                    self.store
                        .set_account_data(&manager, None, &tag, &json!({"room_id":room}))
                        .await?;
                    room
                }
            };
            let mut powers = serde_json::Map::new();
            powers.insert(manager.to_string(), 100.into());
            for user in &r.allowed_user_ids {
                powers.insert(user.to_string(), 50.into());
            }
            let membership = self.store.members(&room, None).await?;
            for m in membership {
                if m.user_id != manager
                    && !r.allowed_user_ids.contains(&m.user_id)
                    && matches!(
                        m.membership,
                        MembershipState::Invite | MembershipState::Join | MembershipState::Knock
                    )
                {
                    let removed = self
                        .set_membership_of_other(
                            &room,
                            &manager,
                            &m.user_id,
                            OtherMembership::Kick,
                            None,
                        )
                        .await;
                    if let Some(error) = refusal(removed)? {
                        tracing::error!(room = %r.id, user = %m.user_id, %error, "this account cannot be taken out of the announcement room; the start goes on");
                    }
                }
            }
            for (event_type, content) in [
                (
                    "m.room.power_levels",
                    json!({"users":powers,"users_default":0,"events_default":50,"state_default":100,"events":{"m.room.name":100,"m.room.avatar":100,"m.room.topic":100,"m.room.power_levels":100,"m.room.join_rules":100,"m.room.history_visibility":100,"m.room.encryption":100,"m.room.tombstone":100},"invite":100,"kick":100,"ban":100,"redact":100}),
                ),
                ("m.room.name", json!({"name":r.room_name})),
                (
                    "m.room.topic",
                    r.room_topic
                        .as_ref()
                        .map_or_else(|| json!({}), |text| json!({"topic":text})),
                ),
                (
                    "m.room.avatar",
                    r.room_avatar_url
                        .as_ref()
                        .map_or_else(|| json!({}), |url| json!({"url":url})),
                ),
            ] {
                let sent = self
                    .send_state(&room, &manager, event_type, "", content, None)
                    .await;
                if let Some(error) = refusal(sent)? {
                    tracing::error!(room = %r.id, event_type, %error, "this cannot be set in the announcement room; the start goes on");
                }
            }
            for user in &r.allowed_user_ids {
                let added = self.add_speaker(&room, &manager, user).await;
                if let Some(error) = refusal(added)? {
                    tracing::error!(room = %r.id, %user, %error, "this account cannot be made a speaker of the announcement room; the start goes on");
                }
            }
            rooms.insert(r.id.clone(), room);
        }
        self.announcements
            .set(rooms)
            .map_err(|_| Error::internal("Announcement rooms initialized twice."))?;
        Ok(())
    }

    /// Puts a configured speaker in the room, if there is such an account.
    async fn add_speaker(&self, room: &RoomId, manager: &UserId, user: &UserId) -> Result<()> {
        let active = (self.store.get_user(user).await?).is_some_and(|u| !u.is_deactivated);
        if active && !self.is_joined(room, user).await? {
            self.invite_user(room, manager, user, None, false).await?;
            self.join_local_room(room, user, None).await?;
        }
        Ok(())
    }

    pub fn announcement_room(&self, id: &str) -> Result<&AnnouncementRoom> {
        self.config
            .server_announcements
            .rooms
            .iter()
            .find(|room| room.id == id)
            .ok_or_else(|| Error::not_found("Unknown configured announcement room."))
    }

    pub async fn announcement_info(&self, r: &AnnouncementRoom) -> Result<Value> {
        let id = self.announcements.get().and_then(|m| m.get(&r.id));
        let current = match id {
            Some(id) if self.store.room_exists(id).await? => Some(id),
            _ => None,
        };
        Ok(
            json!({"id":r.id,"room_id":current,"room_name":r.room_name,"room_topic":r.room_topic,"room_avatar_url":r.room_avatar_url,"allowed_user_ids":r.allowed_user_ids,"excluded_user_ids":r.excluded_user_ids}),
        )
    }

    /// Every membership that a sync from `since` may be about. Synthetic readership is added
    /// here and kept out of the membership tables, presence and joined-member lists.
    pub(crate) async fn memberships_for_sync(
        &self,
        user: &UserId,
        since: Option<SyncToken>,
    ) -> Result<Vec<Membership>> {
        let mut list = self.store.memberships_for_user(user).await?;
        self.add_gone_rooms(user, since, &mut list).await?;
        self.add_announcement_memberships(user, &mut list).await?;
        Ok(list)
    }

    pub(crate) async fn add_announcement_memberships(
        &self,
        user: &UserId,
        list: &mut Vec<Membership>,
    ) -> Result<()> {
        let Some(rooms) = self.announcements.get() else {
            return Ok(());
        };
        let manager = self.announcement_manager()?;
        for r in &self.config.server_announcements.rooms {
            let Some(room) = rooms.get(&r.id) else {
                continue;
            };
            if r.excluded_user_ids.iter().any(|u| u == user) {
                list.retain(|m| &m.room_id != room);
                continue;
            }
            if list
                .iter()
                .any(|m| &m.room_id == room && m.membership == MembershipState::Join)
            {
                continue;
            }
            if let Some(mut member) = self.store.get_membership(room, &manager).await? {
                list.retain(|m| &m.room_id != room);
                member.user_id = user.to_owned();
                list.push(member);
            }
        }
        Ok(())
    }

    pub async fn send_announcement(
        &self,
        admin: &Sender,
        id: &str,
        typ: &str,
        content: Value,
        txn: Option<&str>,
    ) -> Result<Value> {
        if self.config.server_announcements.rooms.is_empty() {
            return Err(Error::invalid_param(
                "Configure an announcement room before sending an announcement.",
            ));
        }
        let entry = self.announcement_room(id)?;
        let room = self
            .announcements
            .get()
            .and_then(|m| m.get(&entry.id))
            .ok_or_else(|| Error::not_found("The configured announcement room is unavailable."))?;
        if !self.store.room_exists(room).await? {
            return Err(Error::not_found(
                "The configured announcement room was removed.",
            ));
        }
        if typ == "m.room.member" {
            return Err(Error::invalid_param(
                "Announcement recipients are managed by the server.",
            ));
        }
        let manager = self.announcement_manager()?;
        let device = admin.device_id.as_deref();
        let key = txn.map(|t| json!(["admin-announcement", id, t]).to_string());
        let _turn = if let Some(key) = key.as_deref() {
            let guard = self.txn_turn(&admin.user_id, device, key).await;
            if let Some(event) = self
                .store
                .get_txn_event(&admin.user_id, device, key)
                .await?
            {
                return Ok(json!({"event_id":event,"room_id":room}));
            }
            Some(guard)
        } else {
            None
        };
        let msgtxn = key.as_ref().map_or_else(
            || format!("announcement-{:032x}", rand::random::<u128>()),
            |k| json!(["announcement", admin.user_id, device, k]).to_string(),
        );
        let event = self
            .send_message(room, &manager, None, &msgtxn, typ, content, None, None)
            .await?;
        if let Some(k) = key {
            self.store
                .set_txn_event(&admin.user_id, device, &k, &event, None)
                .await?;
        }
        Ok(json!({"room_id":room,"event_id":event}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_refusal_lets_the_start_go_on() {
        let refused = refusal::<()>(Err(Error::forbidden("Not enough power.")));
        assert_eq!(refused.unwrap().unwrap().to_string(), "Not enough power.");
        assert!(refusal(Ok(())).unwrap().is_none());
        let database = asaroton_store::Error::Interrupted("the connection is gone".into());
        assert!(refusal::<()>(Err(database.into())).is_err());
    }
}
