//! Storage trait and PostgreSQL backend for the Asaroton homeserver.
//!
//! Everything outside this crate talks to a `dyn Store` in domain types; SQL never leaks out.
//! The traits are split by area so each backend file stays readable; [`Store`] is the sum.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

/// The fixtures that every backend's tests share name this crate as those in `tests/` do.
#[cfg(all(test, feature = "mysql"))]
extern crate self as asaroton_store;

mod account_rows;
mod event_media;
pub use event_media::{EventMediaStore, MediaHold};
mod event_resign;
pub use event_resign::{EventResignStore, ResignSelection};
mod forget_redacted;
pub use forget_redacted::ForgetRedactedStore;
mod gone_rooms;
pub use gone_rooms::GoneRoomStore;
mod background;
mod branches;
pub use background::{BackgroundJob, BackgroundStore};
mod admin_maintenance;
mod directory_rooms;
pub use admin_maintenance::*;
mod admin_federation;
pub use admin_federation::*;
mod admin_media;
pub use admin_media::*;
mod admin_registration;
pub use admin_registration::{AdminRegistrationStore, RegistrationToken};
mod admin_room_list;
mod admin_users;
pub use admin_room_list::{AdminRoomCounts, AdminRoomQuery, RoomOrder};
pub mod convert;
#[cfg(feature = "mysql")]
mod deadlock;
mod error;
mod experimental;
mod highlights;
mod history;
pub use experimental::ExperimentalStore;
pub use highlights::search_highlights;
mod renewal;
pub use renewal::{RenewalMail, RenewalRequest, RenewalStore};
mod support;
pub use support::{SupportRead, SupportRequest, SupportStore, SupportUpdate};
#[cfg(feature = "mysql")]
pub mod mysql;
mod old_rows;
pub mod postgres;
mod redactions;
pub use redactions::{RedactionReach, RedactionRule};
mod replaced;
mod room_receipts;
mod room_rows;
mod server_name;
pub use server_name::{ServerNameStore, check_owner, claim_database};
#[cfg(feature = "sqlite")]
pub mod sqlite;
mod state_changes;
#[cfg(any(feature = "sqlite", feature = "mysql"))]
mod state_parts;
pub mod types;
mod user_directory;

use std::sync::Arc;

use asaroton_core::Pdu;
use async_trait::async_trait;
use ruma::{
    DeviceId, EventId, OwnedDeviceId, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId,
    RoomAliasId, RoomId, RoomVersionId, ServerName, ServerSigningKeyId, UserId,
    events::StateEventType,
};

pub use branches::Branches;
pub use error::{Error, Result};
pub use postgres::{PostgresStore, relation_of, search_text_of};
pub use types::*;

/// The name in `server_settings` that marks the target of a conversion ([`convert`]) until all
/// of it is there and has been compared with the source.
const UNFINISHED_CONVERSION: &str = "conversion_unfinished";

/// Refuse a database with the mark, given how many times it was found.
fn check_conversion_finished(marks: i64) -> Result<()> {
    if marks > 0 {
        return Err(Error::Refused(
            "this database is the target of a conversion that was not finished; remove it and \
             convert again into an empty one"
                .into(),
        ));
    }
    Ok(())
}

/// Shared handle to a store.
pub type DynStore = Arc<dyn Store>;

/// Time the pool checkout and database BEGIN together. SQLite's BEGIN IMMEDIATE
/// acquires the writer lock here. PostgreSQL may also wait for rows later in the transaction.
async fn begin_event_transaction<T, E>(
    begin: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    let start = tracing::enabled!(target: "asaroton::storage_timing", tracing::Level::TRACE)
        .then(std::time::Instant::now);
    let transaction = begin.await?;
    if let Some(start) = start {
        tracing::trace!(target: "asaroton::storage_timing", wait_us = start.elapsed().as_micros(), "event transaction acquired");
    }
    Ok(transaction)
}

/// Users, devices and tokens.
#[async_trait]
pub trait UserStore:
    AdminRegistrationStore
    + ExperimentalStore
    + SupportStore
    + RenewalStore
    + BackgroundStore
    + EventResignStore
    + ForgetRedactedStore
    + ServerNameStore
    + Send
    + Sync
{
    async fn account_rates(&self) -> Result<Vec<(String, i64, i64)>>;
    async fn set_account_rate(&self, user: &UserId, rate: Option<(u32, u32)>) -> Result<()>;

    async fn create_user(&self, user: NewUser) -> Result<User>;
    async fn create_typed_user(&self, user: NewUser, kind: AccountKind) -> Result<User>;
    async fn set_user_type(&self, user: &UserId, kind: Option<AccountKind>) -> Result<()>;
    /// Store the SHA-256 digest of a single-use invitation for a positive lifetime in
    /// milliseconds, measured from the database clock.
    async fn issue_registration_invitation(&self, digest: &str, lifetime_ms: i64) -> Result<()>;
    /// Check current availability without reserving or spending the invitation.
    async fn registration_invitation_valid(&self, digest: &str) -> Result<bool>;
    /// Create an account and spend a live invitation together. An unredeemable invitation
    /// returns None. A username conflict leaves the invitation available.
    async fn create_user_with_invitation(
        &self,
        user: NewUser,
        digest: &str,
    ) -> Result<Option<User>> {
        self.create_user_with_registration_evidence(user, Some(digest), None, None)
            .await
    }
    /// Create an account with its initial terms acceptance (version, URL), verified
    /// mailbox and invitation redemption together. An unredeemable invitation returns None.
    async fn create_user_with_registration_evidence(
        &self,
        user: NewUser,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>>;
    /// Make a guest an ordinary member with this password, and store the same evidence with it
    /// as with a new account. Devices, sessions, rooms and profile stay. `AlreadyExists` if the
    /// account is not a guest's, or may not log in.
    async fn upgrade_guest(
        &self,
        guest: &UserId,
        password_hash: &str,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>>;
    async fn get_user(&self, user_id: &UserId) -> Result<Option<User>>;
    async fn user_exists(&self, user_id: &UserId) -> Result<bool>;
    /// The accounts with this name in whatever case, that one included. Accounts from before
    /// names were in lower case can have capitals (the specification's historical user IDs).
    async fn users_in_any_case(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>>;
    async fn count_users(&self) -> Result<i64>;
    /// The hash and credential version read from the same account row.
    async fn get_password_credential(&self, user_id: &UserId) -> Result<Option<(String, i64)>>;
    /// Look up the verified mailbox's exact owner, password hash and version in one snapshot.
    async fn get_email_password_credential(
        &self,
        address: &str,
    ) -> Result<Option<(OwnedUserId, String, i64)>>;
    async fn get_password_hash(&self, user_id: &UserId) -> Result<Option<String>> {
        Ok(self
            .get_password_credential(user_id)
            .await?
            .map(|(hash, _)| hash))
    }
    async fn set_password_hash(&self, user_id: &UserId, hash: Option<&str>) -> Result<()>;
    /// Upgrade the representation of the checked password without changing its version.
    async fn upgrade_password_hash(
        &self,
        user_id: &UserId,
        old: &str,
        new: &str,
        credential_version: i64,
    ) -> Result<()>;
    /// Notes with it that the rooms of the user are to have it too, for
    /// [`unfinished_profiles`](Self::unfinished_profiles).
    async fn set_profile(
        &self,
        user_id: &UserId,
        display_name: Option<Option<&str>>,
        avatar_url: Option<Option<&str>>,
    ) -> Result<()>;
    async fn unfinished_profiles(&self) -> Result<Vec<UnfinishedProfile>>;
    /// All rooms have this one. `false` when the profile was changed again meanwhile.
    async fn profile_finished(&self, profile: &UnfinishedProfile) -> Result<bool>;
    /// Set (`Some`) or remove (`None`) one custom profile field.
    async fn set_profile_field(
        &self,
        user_id: &UserId,
        key: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<()>;
    /// Note that a profile field of a local user changed (was set or cleared), for syncs
    /// that follow profile updates. Returns the new position.
    async fn record_profile_update(&self, user_id: &UserId, field: &str) -> Result<i64>;
    /// The profile fields, among `fields` (all of them when `None`), that changed after `since`
    /// and up to `until`: user and field, each pair once.
    async fn profile_updates_between(
        &self,
        since: i64,
        until: i64,
        fields: Option<&[String]>,
    ) -> Result<Vec<(OwnedUserId, String)>>;
    /// Revoke the account's credentials, addresses, devices and pushers, tell `servers` of the
    /// devices and mark the account deactivated, atomically. It is an unfinished departure from
    /// then on.
    ///
    /// With `erase` it is marked as erased too (`erase: true` on `/account/deactivate`), at the
    /// current end of the events stream. Each erasure is kept: the account can be given back.
    async fn deactivate_account(
        &self,
        user_id: &UserId,
        erase: bool,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices>;
    /// Lifting a deactivation also drops what was still to be done for it.
    async fn set_deactivated(&self, user_id: &UserId, deactivated: bool) -> Result<()>;
    async fn unfinished_departures(&self) -> Result<Vec<UnfinishedDeparture>>;
    /// All is done for this one. It stays when more was asked for meanwhile.
    async fn departure_finished(&self, departure: &UnfinishedDeparture) -> Result<()>;
    /// Every erasure of an account.
    async fn erased_users(&self) -> Result<Vec<Erasure>>;
    /// Makes an account the server's own, with this mark for its `appservice_id`. `false` for one
    /// with a password or a mark, of an administrator or a guest, or deactivated: it stays as it is.
    async fn mark_servers_own(&self, user_id: &UserId, mark: &str) -> Result<bool>;
    async fn set_admin(&self, user_id: &UserId, admin: bool) -> Result<()>;
    /// Locks or unlocks an account (Matrix v1.12).
    async fn set_locked(&self, user_id: &UserId, locked: bool) -> Result<()>;
    /// Suspends an account or lifts its suspension (Matrix v1.13).
    async fn set_suspended(&self, user_id: &UserId, suspended: bool) -> Result<()>;
    /// A page of users (admin listing) and the total matching count.
    async fn list_users(&self, query: &UserListQuery) -> Result<(Vec<User>, i64)>;
    /// Read a consistent page including metadata maintained outside the account row.
    /// Optional, operator-specified Unix millisecond expiry for local authentication.
    async fn is_shadow_banned(&self, user: &UserId) -> Result<bool>;
    async fn set_shadow_ban(&self, user: &UserId, enabled: bool) -> Result<()>;
    /// The version and timestamp of terms this account accepted during registration.
    async fn registered_terms(&self, user: &UserId) -> Result<Option<(String, Ts)>>;
    async fn account_deadline(&self, user: &UserId) -> Result<Option<Ts>>;
    /// Count invitations sent, or distinct rooms joined, using stored membership events received since this instant.
    async fn admin_membership_count(&self, user: &UserId, since: Ts, invites: bool) -> Result<i64>;
    async fn admin_users(&self, query: &AdminUserQuery) -> Result<(Vec<AdminUser>, i64)>;

    /// Issue a device and its credentials atomically, unless the account is deactivated. Those
    /// that the device had before are revoked, and it keeps its keys. Returns the revoked access
    /// tokens to evict after commit, as do the others below.
    async fn create_device_session(&self, session: NewDeviceSession<'_>) -> Result<Vec<String>>;
    /// Issue a password login's session only while the checked credential is current
    /// and the account accepts password logins.
    async fn create_device_session_for_password(
        &self,
        session: NewDeviceSession<'_>,
        credential_version: i64,
    ) -> Result<Vec<String>>;
    /// Recheck both the verified address and the password version at session issuance.
    async fn create_device_session_for_email(
        &self,
        session: NewDeviceSession<'_>,
        address: &str,
        credential_version: i64,
    ) -> Result<Vec<String>>;
    /// Replace a device's credentials and OAuth grant together, retaining its keys.
    /// A locked or deactivated account, or a stale credential version, leaves the device
    /// unchanged. Returns the revoked access tokens to evict after commit.
    async fn create_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: i64,
    ) -> Result<Vec<String>>;
    /// Check consent eligibility for an active administrator and trusted OAuth client.
    async fn oauth_admin_client_allowed(
        &self,
        user: &UserId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<bool>;
    /// Issue only an explicitly administrative grant against current account and client policy.
    async fn create_admin_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: i64,
        trusted_clients: &[String],
    ) -> Result<Vec<String>>;
    /// Recheck the bearer and account in one snapshot. A matching session survives loss
    /// of client trust or admin eligibility. A missing or mismatched session returns None.
    async fn oauth_admin_access_token_state(
        &self,
        token: &str,
        user: &UserId,
        device: &DeviceId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<Option<OauthAdminAccessState>>;
    async fn create_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<Device>;
    async fn get_device(&self, user_id: &UserId, device_id: &DeviceId) -> Result<Option<Device>>;
    async fn list_devices(&self, user_id: &UserId) -> Result<Vec<Device>>;
    async fn update_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<()>;
    async fn touch_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        ip: Option<&str>,
        user_agent: Option<&str>,
    ) -> Result<()>;
    /// Delete those of `devices` that are there, with their tokens, HTTP pushers, inboxes and
    /// keys, and tell `servers`, in one transaction.
    async fn delete_devices(
        &self,
        user_id: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices>;
    /// End every session of the user but those of the device to keep, and delete the other
    /// devices as `delete_devices` does. A new password is set in the same transaction.
    async fn sign_out(
        &self,
        user_id: &UserId,
        how: &SignOut,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices>;

    async fn create_access_token(&self, token: AccessToken) -> Result<()>;
    async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>>;
    async fn delete_access_token(&self, token: &str) -> Result<()>;
    /// Revoke both kinds of credentials together, preserving the device itself.
    async fn delete_device_tokens(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()>;
    async fn create_refresh_token(&self, token: RefreshToken) -> Result<()>;
    async fn get_refresh_token(&self, token: &str) -> Result<Option<RefreshToken>>;
    /// The newest refresh token that begins with `line`, what the tokens that replace each other
    /// have in common.
    async fn newest_of_refresh_line(&self, line: &str) -> Result<Option<RefreshToken>>;
    /// Rotate a current refresh token for an active account, or return its existing pair.
    /// The source, successor, and predecessor revocation are checked and committed together.
    async fn rotate_refresh_token(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
    ) -> Result<RefreshRotation>;
    /// Rotate a live admin grant of this exact trusted client, checking policy on retries too.
    async fn rotate_admin_refresh_token(
        &self,
        source: &str,
        client_id: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        trusted_clients: &[String],
    ) -> Result<RefreshRotation>;
    /// The access token that was handed out with this refresh token and has not expired,
    /// the newest if there are several.
    async fn access_token_for_refresh_token(
        &self,
        refresh_token: &str,
    ) -> Result<Option<AccessToken>>;
    /// Revokes what this refresh token replaced: the refresh token before it, and the access
    /// tokens that were handed out with that one. Returns those access tokens. Called when
    /// this refresh token, or an access token handed out with it, is used.
    async fn revoke_refresh_token_predecessor(&self, refresh_token: &str) -> Result<Vec<String>>;
}

/// Rooms, aliases, and the event graph.
#[async_trait]
pub trait RoomStore: GoneRoomStore + Send + Sync {
    /// Registers a room. Returns whether it is new: a room that is known already is left as
    /// it is.
    async fn create_room(&self, room: RoomInfo) -> Result<bool>;
    async fn get_room(&self, room_id: &RoomId) -> Result<Option<RoomInfo>>;
    async fn room_exists(&self, room_id: &RoomId) -> Result<bool>;
    async fn set_room_public(&self, room_id: &RoomId, public: bool) -> Result<()>;
    /// Changes the version a known room was registered with. For the caller to judge when that
    /// is right: the stored events are read by the rules of this version.
    async fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()>;
    async fn public_room_count(&self) -> Result<i64>;
    async fn list_public_rooms(&self, limit: i64, offset: i64) -> Result<Vec<RoomInfo>>;
    /// Name, topic, canonical alias and type of every public room, or of the rooms in `rooms`,
    /// public or not, in the order of [`list_public_rooms`](Self::list_public_rooms): what a directory
    /// search matches on.
    async fn public_rooms_text(&self, rooms: Option<&[OwnedRoomId]>)
    -> Result<Vec<PublicRoomText>>;
    /// These rooms as the public room directory shows them, in this order, public or not. A room
    /// that is not there (any more) is left out.
    async fn directory_rooms(&self, rooms: &[OwnedRoomId]) -> Result<Vec<DirectoryRoom>>;
    /// Which of these rooms are encrypted, and the types they have. One that is not encrypted and
    /// has no type can be left out.
    async fn room_kinds(
        &self,
        rooms: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, RoomKind>>;
    /// Rooms with an event at a stream position after `since` and up to `upto`: those whose
    /// current state may have changed. A message can do that too: where branches of the room's
    /// history come together, the state is resolved anew, and an older event can win.
    async fn rooms_with_events(&self, since: i64, upto: i64) -> Result<Vec<OwnedRoomId>>;
    /// The rooms whose members anyone may know (join rule `public`, or `world_readable`
    /// history) and that a user of this server is in: all of them, or those in `rooms`.
    async fn open_rooms(&self, rooms: Option<&[OwnedRoomId]>) -> Result<Vec<OwnedRoomId>>;
    /// The joined members of `rooms` whose user ID or display name may contain `term`, newest
    /// membership first. Someone in several of the rooms is there several times, and with a
    /// term that is not ASCII everyone is: the caller compares. A local user has the name and
    /// picture of the profile, a remote one those of the member event, which is all we know.
    async fn directory_users(
        &self,
        rooms: &[OwnedRoomId],
        term: &str,
    ) -> Result<Vec<DirectoryUser>>;
    /// All joined members of `rooms`, in any order, as
    /// [`directory_users`](Self::directory_users) shows them. They come one by one: the members of
    /// one room alone can be more than one wants in memory.
    fn everyone_in<'a>(
        &'a self,
        rooms: &'a [OwnedRoomId],
    ) -> futures::stream::BoxStream<'a, Result<DirectoryUser>>;
    /// Of these users, each in the room it is with, those who are joined there, as
    /// [`directory_users`](Self::directory_users) shows them.
    async fn directory_members(
        &self,
        members: &[(OwnedRoomId, OwnedUserId)],
    ) -> Result<Vec<DirectoryUser>>;
    /// The users with a member event at a stream position after `since` and up to `upto`, each
    /// with the room.
    async fn member_changes(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Vec<(OwnedRoomId, OwnedUserId)>>;
    /// A page of all rooms (admin listing, optionally filtered by ID/alias/name substring
    /// via `search`), newest first, and the total count.
    async fn list_rooms(
        &self,
        search: Option<&str>,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RoomInfo>, i64)>;
    /// Room membership, visible devices and state totals without loading member PDUs.
    async fn admin_room_counts(&self, room: &RoomId, server: &str) -> Result<AdminRoomCounts>;
    /// A filtered page of rooms sorted by the selected column.
    async fn admin_rooms(
        &self,
        server: &str,
        query: &AdminRoomQuery,
    ) -> Result<(Vec<RoomInfo>, i64)>;
    async fn room_task(&self, id: &str) -> Result<Option<AdminRoomTask>>;
    async fn room_tasks_since(
        &self,
        room: &RoomId,
        action: &str,
        after: i64,
    ) -> Result<Vec<AdminRoomTask>>;
    async fn move_room_aliases(&self, old: &RoomId, new: &RoomId) -> Result<()>;
    async fn room_admission_closed(&self, room: &RoomId) -> Result<bool>;
    async fn room_blocked_by(&self, room: &RoomId) -> Result<Option<String>>;
    async fn set_room_block(&self, room: &RoomId, operator: Option<&UserId>) -> Result<()>;
    /// Rooms whose current state has an event of this type.
    async fn rooms_with_state_type(&self, event_type: &str) -> Result<Vec<OwnedRoomId>>;
    /// Remove every trace of a room: events, state, memberships, aliases, receipts...
    /// The room's events that are still queued for other servers are kept there
    /// ([`KEPT_PDU`]): its last ones say that our users left. For our own users the event that
    /// ended their membership is kept ([`GoneRoomStore`]), except for who forgot the room.
    ///
    /// All at once, for a small room: everybody who writes waits for a part, and a caller lets
    /// them go first after each one of a large room.
    async fn purge_room(&self, room_id: &RoomId) -> Result<()> {
        self.remove_room(room_id).await?;
        let mut at = Some(RoomRemains::default());
        while let Some(part) = at {
            at = self.remove_room_part(room_id, part, i64::MAX).await?;
        }
        Ok(())
    }
    /// The first step of [`Self::purge_room`]. With it the room is gone for everybody: what still
    /// refers to its events is not shown, and nothing can be written in it. That stays until the
    /// last of it is taken away by [`Self::remove_room_part`], also after a restart
    /// ([`Self::rooms_left_over`]). The ID of the room cannot be used again before that
    /// ([`Self::room_is_leaving`]).
    async fn remove_room(&self, room_id: &RoomId) -> Result<()>;
    /// Takes away some of what is left of a room that was removed: at most `events` events with what
    /// belongs to them, or as many rows of another kind. Returns where to go on, or `None` when
    /// nothing is left.
    async fn remove_room_part(
        &self,
        room_id: &RoomId,
        at: RoomRemains,
        events: i64,
    ) -> Result<Option<RoomRemains>>;
    /// Whether something is left of a deleted room, so that it cannot be made known again yet.
    async fn room_is_leaving(&self, room_id: &RoomId) -> Result<bool>;
    /// Deleted rooms of which something is left. On PostgreSQL also rooms that are not here but of
    /// which events are: what was still coming in while they were deleted, which is refused since
    /// December 2026. [`Self::purge_room`] takes that away. A room of which there is any state,
    /// member or tip is not among those.
    async fn rooms_left_over(&self) -> Result<Vec<OwnedRoomId>>;
    /// Where to stop for `old` to hold no more than `events` that go: at the position of the last
    /// of them. `None` if nothing in it goes.
    async fn old_history_end(
        &self,
        room_id: &RoomId,
        old: &OldHistory<'_>,
        events: i64,
    ) -> Result<Option<StreamOrdering>>;
    /// Delete the non-state events of a room that are in `old` (keeping forward extremities);
    /// returns how many were deleted. Redactions of them that stay are applied again if other
    /// servers give those events back. Everybody who writes waits for it, so a caller takes a
    /// large room in parts ([`old_history_end`](Self::old_history_end)).
    async fn purge_history(&self, room_id: &RoomId, old: &OldHistory<'_>) -> Result<u64>;

    async fn create_alias(&self, alias: RoomAlias) -> Result<()>;
    async fn get_alias(&self, alias: &RoomAliasId) -> Result<Option<RoomAlias>>;
    async fn delete_alias(&self, alias: &RoomAliasId) -> Result<()>;
    async fn aliases_for_room(&self, room_id: &RoomId) -> Result<Vec<RoomAlias>>;

    /// Rooms where `user_id` currently has membership `membership` ("join", "invite", ...).
    async fn rooms_for_user(&self, user_id: &UserId, membership: &str) -> Result<Vec<OwnedRoomId>>;
    async fn get_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Membership>>;
    async fn members(&self, room_id: &RoomId, membership: Option<&str>) -> Result<Vec<Membership>>;
    /// Servers with at least one joined user in the room, by name.
    async fn servers_in_room(&self, room_id: &RoomId) -> Result<Vec<ruma::OwnedServerName>>;
    /// The servers with the most joined users in the room, the largest first and without
    /// `except`.
    async fn largest_servers_in_room(
        &self,
        room_id: &RoomId,
        except: &ServerName,
        limit: i64,
    ) -> Result<Vec<ruma::OwnedServerName>>;
    /// Whether anybody of `server` is joined to the room, by the user IDs: a user of ours can be
    /// in a room without an account here, from before this server was set up anew.
    async fn server_in_room(&self, room_id: &RoomId, server: &ServerName) -> Result<bool>;
    /// Who of `server` is joined to the room, in the order of [`members`](Self::members): without
    /// reading the members of the other servers.
    async fn members_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<Membership>>;
    /// The memberships that the users of `server` have in the room, ended ones too, in the same
    /// order. Those who are joined have an index on every database. For the others `PostgreSQL` and
    /// `SQLite` go through the members of the room.
    async fn memberships_of_server(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<Vec<Membership>>;
    async fn joined_member_count(&self, room_id: &RoomId) -> Result<i64>;
    /// How many are joined to the room, and how many are invited to it.
    async fn member_counts(&self, room_id: &RoomId) -> Result<(i64, i64)>;
    /// The first `limit` members with one of these memberships, `except` left out, in the order
    /// of their memberships.
    async fn first_members(
        &self,
        room_id: &RoomId,
        memberships: &[&str],
        except: &UserId,
        limit: i64,
    ) -> Result<Vec<Membership>>;
    /// Everyone joined to a room the user is joined to (the user included).
    async fn users_sharing_rooms_with(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>>;
    /// All memberships of a user (any state), for sync.
    async fn memberships_for_user(&self, user_id: &UserId) -> Result<Vec<Membership>>;
    /// The rooms that these users are joined to, as their memberships.
    async fn joined_memberships_of(&self, users: &[OwnedUserId]) -> Result<Vec<Membership>>;
    /// The users of `server` who share a joined room with one of `users`, once for each such room,
    /// and no more than `limit` rows.
    async fn sharing_rooms_with_on(
        &self,
        users: &[OwnedUserId],
        server: &ServerName,
        limit: i64,
    ) -> Result<Vec<OwnedUserId>>;
    /// Which of `users` are joined to one of `rooms`.
    async fn joined_to_any(
        &self,
        users: &[OwnedUserId],
        rooms: &[OwnedRoomId],
    ) -> Result<Vec<OwnedUserId>>;
    /// The guests of this server that are joined to `room`, or to any room, as their
    /// memberships.
    async fn joined_guests(&self, room: Option<&RoomId>) -> Result<Vec<Membership>>;
    /// For each of `room_ids` where `user_id` was ever joined or invited: the stream position
    /// of the first such membership event (account erasure: who was there before it).
    async fn first_member_positions(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>>;
    /// Those of `room_ids` that `user_id` was ever joined to.
    async fn rooms_once_joined(
        &self,
        user_id: &UserId,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashSet<OwnedRoomId>>;
    /// The stream position of the first join or invite of any user of `server` in the room.
    async fn first_server_member_position(
        &self,
        room_id: &RoomId,
        server: &ServerName,
    ) -> Result<Option<StreamOrdering>>;
    /// Memberships of a user whose current membership event is newer than `since`.
    async fn memberships_changed_since(
        &self,
        user_id: &UserId,
        since: StreamOrdering,
    ) -> Result<Vec<Membership>>;
    /// Memberships in the given rooms whose current membership event is newer than `since`.
    async fn memberships_changed_in_rooms(
        &self,
        room_ids: &[OwnedRoomId],
        since: StreamOrdering,
    ) -> Result<Vec<Membership>>;
    /// Only of a room that the user is out of: an invitation or a join that came in between stays
    /// in sight.
    async fn set_forgotten(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        forgotten: bool,
    ) -> Result<()>;

    /// Transaction-ID de-duplication for client sends.
    async fn get_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
    ) -> Result<Option<OwnedEventId>>;
    /// Records the de-duplication key and, when given, the client's transaction ID to echo
    /// back in `unsigned` for the event.
    async fn set_txn_event(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_id: &EventId,
        client_txn_id: Option<&str>,
    ) -> Result<()>;
    async fn get_event_txn_id(
        &self,
        event_id: &EventId,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<Option<String>>;
    /// `get_event_txn_id` for several events at once: those of `event_ids` that have a
    /// transaction ID for this user and device, with it.
    async fn get_event_txn_ids(
        &self,
        event_ids: &[OwnedEventId],
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<std::collections::HashMap<OwnedEventId, String>> {
        let mut out = std::collections::HashMap::new();
        for event_id in event_ids {
            if let Some(txn) = self.get_event_txn_id(event_id, user_id, device_id).await? {
                out.insert(event_id.clone(), txn);
            }
        }
        Ok(out)
    }

    /// Forgets the transaction IDs that were noted before `before`. It reads all of them, part by
    /// part. Returns the number of rows deleted.
    async fn prune_txn_ids(&self, before: Ts) -> Result<u64>;

    /// Moves a user's receipt of this room, type and thread forward: the new position of the
    /// stream, or `None` when nothing changed. That is when it was at this event already, or at
    /// one that has a later place here. An event that has no place here (yet) says nothing about
    /// which of the two is later: then the receipt that comes last counts.
    async fn set_receipt(&self, receipt: Receipt) -> Result<Option<i64>>;
    async fn receipts_for_room(&self, room_id: &RoomId, since: i64) -> Result<Vec<Receipt>>;
    /// Receipts in any room newer than `since`, oldest first (bounded by `limit`).
    async fn receipts_since(&self, since: i64, limit: usize) -> Result<Vec<Receipt>>;
    /// Of the given rooms, those with receipts newer than `since`.
    async fn rooms_with_receipts_since(
        &self,
        room_ids: &[OwnedRoomId],
        since: i64,
    ) -> Result<Vec<OwnedRoomId>>;
    /// One user's receipts in a room (their read positions).
    async fn user_receipts(&self, room_id: &RoomId, user_id: &UserId) -> Result<Vec<Receipt>>;
    /// One user's read receipts (`m.read`, `m.read.private`) in every room, as the stream
    /// position of the event each points at: `(room, thread, position)`. Receipts for events
    /// this server does not have are left out.
    async fn user_read_positions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedRoomId, Option<String>, StreamOrdering)>>;
    async fn max_receipt_stream_id(&self) -> Result<i64>;
}

/// Events and state.
#[async_trait]
pub trait EventStore: Send + Sync {
    /// The room's sticky events (MSC4354) that are still sticky at `now`, with a stream
    /// position in `(after, upto]`, oldest first, at most `limit`.
    async fn sticky_events(
        &self,
        room_id: &RoomId,
        now: Ts,
        after: StreamOrdering,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// The sticky events of the users of `server` among them, oldest first, at most `limit`.
    async fn sticky_events_of_server(
        &self,
        room_id: &RoomId,
        now: Ts,
        server: &ServerName,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Forget the sticky events that expired before `now`; returns how many.
    async fn prune_expired_sticky(&self, now: Ts) -> Result<u64>;
    /// The room's soft-failed sticky events that are still within their sticky time, oldest
    /// first: to be checked again against the room's current state. Only so many are kept, of
    /// one sender and of the room as a whole.
    async fn soft_failed_sticky_ids(&self, room_id: &RoomId, now: Ts) -> Result<Vec<OwnedEventId>>;
    /// Accept a soft-failed sticky event after all (its authorising state changed): it gets a
    /// fresh place in the stream, as a newly arrived event would. `None` when it was no longer
    /// soft-failed.
    async fn accept_soft_failed_sticky(&self, ev: &StoredEvent) -> Result<Option<StreamOrdering>>;

    /// Persist one event with everything that goes with it, atomically.
    async fn persist_event(&self, event: PersistEvent) -> Result<PersistedEvent>;
    /// Persist several events in one transaction, in order.
    async fn persist_events(&self, events: Vec<PersistEvent>) -> Result<Vec<PersistedEvent>>;
    /// Persist a redaction and apply it, in one transaction. If it cannot be applied it waits:
    /// whichever write stores its target, or accepts it after all, applies it then.
    async fn persist_redaction(
        &self,
        event: PersistEvent,
        rule: RedactionRule,
    ) -> Result<PersistedEvent>;
    /// Persist an event together with what it was sent for: whoever has the event can tell a
    /// retry, and a delayed event is sent once. The rule is for when it is a redaction.
    async fn persist_sent_event(
        &self,
        event: PersistEvent,
        rule: Option<RedactionRule>,
        sent: SentAs,
    ) -> Result<PersistedEvent>;

    /// Up to `limit` events of the room's timeline in the order of the time that they say, and
    /// of the stream where that is the same: from the place `from` (a time and a position) on in
    /// this direction, that place included.
    async fn events_by_time(
        &self,
        room_id: &RoomId,
        from: (i64, StreamOrdering),
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// The event closest to `ts` in the given direction (forwards: the earliest event at or
    /// after `ts`; backwards: the latest at or before), ties broken by stream order.
    async fn event_at_timestamp(
        &self,
        room_id: &RoomId,
        ts: i64,
        direction: Direction,
    ) -> Result<Option<StoredEvent>> {
        let from = (ts, direction.first_position());
        let nearest = self.events_by_time(room_id, from, direction, 1).await?;
        Ok(nearest.into_iter().next())
    }
    /// Live (non-backfilled, non-outlier, non-rejected) events after a global stream position.
    async fn events_after(&self, after: StreamOrdering, limit: usize) -> Result<Vec<StoredEvent>>;
    /// The events of the users of `server` after a global stream position that were stored no
    /// later than `received_by`: the newest `limit`, oldest first. Those that clients do not get
    /// to see are among them, not those that were rejected or are in no room's timeline.
    async fn events_of_server(
        &self,
        server: &ServerName,
        after: StreamOrdering,
        received_by: Ts,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// What application services are told of: [`Self::events_after`], up to `upto` when that is
    /// given, and in between the outliers that are the present membership of a user of `server`.
    /// Those are in no room's timeline: an invitation from another server, its end, and a leave
    /// that only this server has ([`CurrentStateDelta::left`]).
    async fn events_for_appservices(
        &self,
        after: StreamOrdering,
        upto: Option<StreamOrdering>,
        limit: usize,
        server: &ServerName,
    ) -> Result<Vec<StoredEvent>>;
    /// Newest live stream ordering per room.
    async fn latest_stream_orderings(
        &self,
        room_ids: &[OwnedRoomId],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>>;
    /// The same of the events of these types alone, and in each room only of those after the
    /// position that goes with it: it reads the room's events back to there until it finds one.
    async fn newest_of_types(
        &self,
        rooms: &[(OwnedRoomId, StreamOrdering)],
        event_types: &[&str],
    ) -> Result<std::collections::HashMap<OwnedRoomId, StreamOrdering>>;
    /// The last stream position delivered to an appservice; `None` for one that is new here.
    async fn appservice_position(&self, appservice_id: &str) -> Result<Option<StreamOrdering>>;
    async fn set_appservice_position(
        &self,
        appservice_id: &str,
        position: StreamOrdering,
    ) -> Result<()>;
    /// Reserve `n` stream orderings from the backfill sequence (descending), so a batch of
    /// backfilled events can be stored oldest-first yet ordered correctly.
    async fn reserve_backfill_orderings(&self, n: usize) -> Result<Vec<StreamOrdering>>;

    /// The position of every stream that a sync can be told: the newest one below which no
    /// write is still under way.
    async fn stream_positions(&self) -> Result<StreamPositions>;
    /// Whether a sync can be told about `position` of `stream`, where the caller has just
    /// written a row, right now. It cannot while an earlier write to the stream is still
    /// under way: the stream's position is held below that write. Whoever wakes syncs for
    /// the row has to wait for this, or the syncs find nothing and go back to waiting.
    fn stream_position_reportable(&self, stream: SyncStream, position: i64) -> bool;
    /// Returns once `stream_position_reportable` holds.
    async fn stream_position_settles(&self, stream: SyncStream, position: i64);
    /// How many live, accepted events of the room have `from <= stream_ordering <= to`.
    async fn room_event_count_in_range(&self, room_id: &RoomId, from: i64, to: i64) -> Result<i64>;
    async fn get_event(&self, event_id: &EventId) -> Result<Option<StoredEvent>>;
    /// The event at a stream position, outliers included (an invitation from another server).
    async fn event_at_stream_ordering(&self, stream_ordering: i64) -> Result<Option<StoredEvent>>;
    async fn get_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<StoredEvent>>;
    /// How many bytes of JSON `get_events` would read for each of these events.
    async fn event_sizes(&self, event_ids: &[OwnedEventId]) -> Result<Vec<(OwnedEventId, i64)>>;
    /// Take back the rejection of events that turn out to pass their checks after all: they
    /// had been rejected because something they depend on could not be obtained or verified
    /// at the time. Redactions that waited for them are applied. Returns how many rows changed,
    /// and whether one of them has a place in its room (is no outlier).
    async fn clear_rejected(&self, event_ids: &[OwnedEventId]) -> Result<(u64, bool)>;
    /// The rejected events in a room's timeline (outliers are not part of it) beyond the position
    /// `after` that were received at or after `received_since`: the oldest `limit`, in order.
    async fn rejected_timeline_ids(
        &self,
        room_id: &RoomId,
        received_since: Ts,
        after: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<OwnedEventId>>;
    /// Note that an event was stored as rejected only because an auth event it cites could
    /// not be obtained, or was not stored because what it builds on could not, so that the check
    /// is tried again from `next_try_ts` on. An event that is listed already keeps its entry.
    async fn await_auth(
        &self,
        event_id: &EventId,
        room_id: &RoomId,
        origin: &ServerName,
        now: Ts,
        next_try_ts: Ts,
    ) -> Result<()>;
    /// Keep `most` of the listed events that `origin` delivered to a room and that are not stored:
    /// the ones that were listed first are taken off.
    async fn limit_awaiting_auth(
        &self,
        room_id: &RoomId,
        origin: &ServerName,
        most: i64,
    ) -> Result<()>;
    /// The listed events whose next try is due: the longest waiting of each room, then the
    /// second of each, so that one room does not hold up the others.
    async fn events_awaiting_auth_due(&self, now: Ts, limit: i64) -> Result<Vec<AwaitingAuth>>;
    /// Keep the first `most` of the listed events of a server in a room that are stored as
    /// rejected; the others are taken off the list. Later events build on the first ones.
    async fn limit_set_aside(&self, room_id: &RoomId, origin: &ServerName, most: i64)
    -> Result<()>;
    /// Count a failed try and set the time of the next one.
    async fn reschedule_awaiting_auth(&self, event_id: &EventId, next_try_ts: Ts) -> Result<()>;
    /// The listed events of a room that are stored, oldest first.
    async fn set_aside_ids(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>>;
    /// Make the listed events of a room due now: something happened that may let them pass
    /// (the room was joined again, which brings in its state afresh).
    async fn hasten_awaiting_auth(&self, room_id: &RoomId, now: Ts) -> Result<()>;
    /// Take an event off the list: it has been checked, or is given up on.
    async fn forget_awaiting_auth(&self, event_id: &EventId) -> Result<()>;
    /// Hold a ban, in the place of another one of that user in the room. The room keeps `most`:
    /// those with the least depth go.
    async fn hold_ban(&self, ban: &HeldBan, most: i64) -> Result<()>;
    async fn held_ban(&self, room_id: &RoomId, user_id: &UserId) -> Result<Option<HeldBan>>;
    /// Who has a ban that is held, and in which room.
    async fn users_with_held_ban(&self) -> Result<Vec<(OwnedRoomId, OwnedUserId)>>;
    /// Hold this ban no longer.
    async fn let_go_of_ban(&self, ban: &HeldBan) -> Result<()>;
    async fn have_events(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>>;
    /// Those of the given events that are stored as rejected, outside the timeline.
    async fn rejected_outliers(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>>;
    /// The stored ones among the given events, each with its room.
    async fn rooms_of_events(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedRoomId)>>;
    /// Which of these rooms are known to have had a history visibility that does not let every
    /// member see all of the history (anything but `shared` and `world_readable`). A room with
    /// very many settings can be among them for that alone.
    async fn rooms_once_closed(&self, rooms: &[OwnedRoomId]) -> Result<Vec<OwnedRoomId>>;
    /// Whether an accepted event in the room's timeline names this event as a prev event:
    /// then it is no tip of the room, however late it is accepted itself.
    async fn has_accepted_child(&self, event_id: &EventId) -> Result<bool>;
    /// Replace the stored JSON with its redacted form (keeps the original in `redacted_json`).
    async fn redact_event(&self, event_id: &EventId, redacted: &Pdu) -> Result<()>;
    /// Mark an outlier as a normal event with the given state group.
    async fn de_outlier(&self, event_id: &EventId, state_group: StateGroupId) -> Result<()>;
    /// Add a signature to a stored event, beside the others (in its pre-redaction copy too):
    /// a policy server's signature obtained after the event was first stored. Signatures
    /// take no part in the event ID or the hashes. Nothing happens for an unknown event.
    async fn add_event_signature(
        &self,
        event_id: &EventId,
        server: &str,
        key_id: &str,
        signature: &str,
    ) -> Result<()>;

    async fn forward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>>;
    async fn set_forward_extremities(
        &self,
        room_id: &RoomId,
        event_ids: &[OwnedEventId],
    ) -> Result<()>;
    /// Prev events that are referenced but not stored.
    async fn missing_prev_events(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>>;
    /// The newest event in `(after, upto]` whose prev events we do not have (or hold only as
    /// outliers): it comes after a gap in the timeline, and clients should paginate from it.
    async fn newest_gap(
        &self,
        room_id: &RoomId,
        after: StreamOrdering,
        upto: StreamOrdering,
    ) -> Result<Option<StreamOrdering>>;
    /// Oldest events in the room that have missing prev events (backfill points).
    async fn backward_extremities(&self, room_id: &RoomId) -> Result<Vec<OwnedEventId>>;
    /// Missing prev events of the room's *timeline*, oldest gap first: where backfill should
    /// continue. Events that were refused are part of it, and messages that are outliers because
    /// they could not be checked. Prev events of outlier state events are not history and are left
    /// out.
    async fn backfill_points(&self, room_id: &RoomId, limit: usize) -> Result<Vec<OwnedEventId>>;

    /// The full auth chain (transitive `auth_events`) of the given events, excluding them.
    async fn auth_chain(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>>;
    /// The auth graph below the given events: every stored auth link `(event, auth event)`
    /// out of them and out of every event their auth links reach.
    async fn auth_subgraph(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<Vec<(OwnedEventId, OwnedEventId)>>;
    /// The events the given events cite as auth events (one step), each once.
    async fn auth_events_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<OwnedEventId>>;
    /// The auth links into the given events, each with whether its citer is cited as an
    /// auth event itself by some stored event (only then can it lie inside a path of auth
    /// links). At most `scan_limit` of them are read: when that many come back, there may be
    /// more.
    async fn auth_citers(
        &self,
        event_ids: &[OwnedEventId],
        scan_limit: usize,
    ) -> Result<Vec<AuthCiter>>;
    /// Walk back from `latest` over `prev_events` for up to `limit` events, newest first.
    async fn backfill_from(
        &self,
        room_id: &RoomId,
        latest: &[OwnedEventId],
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Events relating to `event_id`, optionally filtered by relation and event type, paged
    /// by stream ordering. With `recurse`, relations of relations (up to depth 3) count too.
    #[allow(clippy::too_many_arguments)]
    async fn relations(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        rel_type: Option<&str>,
        event_type: Option<&str>,
        recurse: bool,
        from: Option<StreamOrdering>,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Every relation pointing at `event_id`, oldest first.
    async fn relation_summary(&self, event_id: &EventId) -> Result<Vec<RelationRow>>;
    /// `relation_summary` for many events in one query, keyed by the related-to event.
    async fn relation_summaries(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<std::collections::HashMap<OwnedEventId, Vec<RelationRow>>>;
    /// The keys with which `sender` annotated `event_id` in events of this type, apart from
    /// those that were redacted, rejected or soft-failed: of the newest hundred.
    async fn annotation_keys(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        event_type: &str,
        sender: &UserId,
    ) -> Result<Vec<String>>;
    /// Thread roots in a room ordered by latest activity (newest first), paged by the latest
    /// reply's stream ordering.
    async fn threads(
        &self,
        room_id: &RoomId,
        participant: Option<&UserId>,
        before: Option<StreamOrdering>,
        limit: usize,
    ) -> Result<Vec<ThreadSummary>>;
    /// Full-text search over message bodies, names and topics in the given rooms. Returns the
    /// page plus the total hit count, which means nothing when the query does not ask for it.
    async fn search_events(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<(Vec<SearchHit>, usize)>;
    /// The IDs of the events on the page that `search_events` gives, in its order.
    async fn search_event_ids(
        &self,
        room_ids: &[OwnedRoomId],
        query: &SearchQuery<'_>,
    ) -> Result<Vec<OwnedEventId>>;
    /// Whether newly persisted events keep their plain text for substring search.
    fn set_search_plaintext(&self, enabled: bool);
    /// Fills the plain text of up to `limit` searchable events after stream position `after`
    /// (older rows get the text they were missing). Returns how many rows were written and the
    /// last position looked at, `None` when there is nothing left.
    async fn search_backfill_batch(&self, after: i64, limit: usize)
    -> Result<(usize, Option<i64>)>;
    /// Takes at most one step in clearing the words of deleted messages out of the search index.
    /// False when there is nothing to do now. Only for a database that keeps them for a while.
    async fn search_forget_step(&self) -> Result<bool> {
        Ok(false)
    }
    /// Up to `limit` events found by walking prev events back from `latest` (exclusive)
    /// without crossing `earliest` (exclusive): breadth-first, the nearest to `latest` first,
    /// as `/get_missing_events` defines it. In no particular order.
    async fn missing_events_between(
        &self,
        room_id: &RoomId,
        earliest: &[OwnedEventId],
        latest: &[OwnedEventId],
        limit: usize,
        min_depth: i64,
    ) -> Result<Vec<StoredEvent>>;

    /// Timeline events in stream order within `(from, to]` (forwards) or `[to, from)`
    /// (backwards), newest-first when backwards. Excludes rejected events and outliers, and
    /// soft-failed events: those are kept for state resolution and for other servers, but
    /// are not shown to clients (a banned user's server can go on sending events that build
    /// on the room as it was before the ban). The same holds for every other query here that
    /// reads events for clients.
    async fn room_events_in_range(
        &self,
        room_id: &RoomId,
        from: StreamOrdering,
        to: Option<StreamOrdering>,
        direction: Direction,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// The newest events of a room at or before `upto`, in topological order (depth, then
    /// stream position), newest first. A first view of a room finds with it the state events
    /// that arrived late, which it leaves to `state`.
    async fn room_events_topological(
        &self,
        room_id: &RoomId,
        upto: StreamOrdering,
        limit: usize,
    ) -> Result<Vec<StoredEvent>>;
    /// Latest stream ordering of any event, i.e. the current sync position.
    async fn max_stream_ordering(&self) -> Result<StreamOrdering>;
    /// Events in `(since, upto]` in stream order, at most `limit`, for the push worker to
    /// catch up with: the rooms' events and the outlier member events (invitations from other
    /// servers), neither rejected nor soft-failed.
    async fn events_for_push(
        &self,
        since: StreamOrdering,
        upto: StreamOrdering,
        limit: i64,
    ) -> Result<Vec<StoredEvent>>;
    /// Rooms that had events in `(from, to]`.
    async fn rooms_with_events_in_range(
        &self,
        room_ids: &[OwnedRoomId],
        from: StreamOrdering,
        to: StreamOrdering,
    ) -> Result<Vec<OwnedRoomId>>;
    /// The event at `stream_ordering` plus its depth, for topological tokens.
    async fn stream_to_topological(
        &self,
        event_id: &EventId,
    ) -> Result<Option<(i64, StreamOrdering)>>;
}

/// State groups and current state.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Full state `(type, state_key)` -> event id at a state group.
    async fn state_at_group(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>>;
    /// Subset of the state at a group, by `(type, state_key)` keys.
    async fn state_at_group_filtered(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<CurrentStateEntry>>;
    /// State group *before* an event: for a state event the parent of its group, otherwise its own
    /// group. A state event that was rejected is stored with the state before it.
    async fn state_group_before(&self, event_id: &EventId) -> Result<Option<StateGroupId>>;
    /// The state event that each of these replaced: what the state before it has for its type
    /// and state key. One that replaced nothing is left out, as is one without a state group.
    async fn replaced_state(
        &self,
        event_ids: &[OwnedEventId],
    ) -> Result<std::collections::HashMap<OwnedEventId, OwnedEventId>>;
    /// How the states of these groups of a room differ, found without reading any of them whole.
    /// `None` when they do not all go back to one group near by: then their states have to tell.
    async fn branches(&self, groups: &[StateGroupId]) -> Result<Option<Branches>>;
    /// The same as [`Self::state_at_group_filtered`], for a few keys. `None` when that takes going
    /// very far back, which can take longer than reading all of the state.
    async fn state_near(
        &self,
        group: StateGroupId,
        keys: &[(StateEventType, String)],
    ) -> Result<Option<Vec<CurrentStateEntry>>>;
    /// Some of the state at a group: what was set last before it.
    async fn last_set(&self, group: StateGroupId) -> Result<Vec<CurrentStateEntry>>;
    /// The state events among the given ones, each with its type and state key.
    async fn places_of(&self, event_ids: &[OwnedEventId]) -> Result<Vec<CurrentStateEntry>>;
    async fn create_state_group(
        &self,
        room_id: &RoomId,
        prev: Option<StateGroupId>,
        delta: &StateDelta,
    ) -> Result<StateGroupId>;

    /// The rooms whose state holds events of another room, or goes on from another room's
    /// state. There are to be none: storing it is refused, in PostgreSQL since December 2026.
    /// The other databases always did, and answer with none.
    async fn rooms_with_foreign_state(&self) -> Result<Vec<OwnedRoomId>> {
        Ok(Vec::new())
    }

    async fn current_state(&self, room_id: &RoomId) -> Result<Vec<CurrentStateEntry>>;
    /// The position as of which the current state of a room is read from now on, for
    /// [`Self::state_changed_since`]. No query is made: `None` when it is not known here, as long as
    /// [`Self::stream_positions`] was not asked for.
    fn state_position(&self) -> Option<StreamOrdering>;
    /// The keys of the current state that may have changed for who read it as of position
    /// `since`; `None` if that is not known, and everything has to be compared. No change is
    /// missing: a key too many can be among them.
    fn state_changed_since(
        &self,
        room_id: &RoomId,
        since: StreamOrdering,
    ) -> Option<Vec<(StateEventType, String)>>;
    async fn current_state_event(
        &self,
        room_id: &RoomId,
        event_type: &StateEventType,
        state_key: &str,
    ) -> Result<Option<OwnedEventId>>;
    /// How many entries the current state of a room has, counted no further than `most`.
    async fn current_state_size(&self, room_id: &RoomId, most: i64) -> Result<i64>;
    /// Current state as full PDUs. That is an event for everybody who ever was in the room.
    async fn current_state_pdus(&self, room_id: &RoomId) -> Result<Vec<StoredEvent>>;
    /// The current state events but for the memberships (`m.room.member`).
    async fn current_state_pdus_but_members(&self, room_id: &RoomId) -> Result<Vec<StoredEvent>>;
    /// The current state events of one type.
    async fn current_state_pdus_of_type(
        &self,
        room_id: &RoomId,
        event_type: &StateEventType,
    ) -> Result<Vec<StoredEvent>>;
    /// The current state events for the given keys only.
    async fn current_state_pdus_for(
        &self,
        room_id: &RoomId,
        keys: &[(StateEventType, String)],
    ) -> Result<Vec<StoredEvent>>;
    async fn apply_current_state_delta(
        &self,
        room_id: &RoomId,
        delta: &CurrentStateDelta,
    ) -> Result<()>;
}

/// Account data and filters.
#[async_trait]
pub trait AccountDataStore: Send + Sync {
    async fn set_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
        content: &serde_json::Value,
    ) -> Result<i64>;
    async fn get_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
    ) -> Result<Option<AccountData>>;
    /// Deletes account data (MSC3391) by replacing it with empty content, which incremental
    /// syncs report; returns the new stream id when there was something to delete.
    async fn delete_account_data(
        &self,
        user_id: &UserId,
        room_id: Option<&RoomId>,
        data_type: &str,
    ) -> Result<Option<i64>>;
    /// All account data for the user with stream id > `since`.
    async fn account_data_since(&self, user_id: &UserId, since: i64) -> Result<Vec<AccountData>>;
    /// The user's account data of one type, global and in every room, without deleted entries.
    async fn account_data_of_type(
        &self,
        user_id: &UserId,
        data_type: &str,
    ) -> Result<Vec<AccountData>>;
    async fn max_account_data_stream_id(&self) -> Result<i64>;
    /// Removes all of a user's account data, global and per room, their push rules and their
    /// filters, their key backups, their cross-signing keys and the signatures by and on their
    /// keys, their receipts and thread subscriptions, and what an administrator asked them for
    /// support, for good (account erasure; nobody syncs as the user any more, so nothing is
    /// left behind to report the deletion).
    async fn erase_account_data(&self, user_id: &UserId) -> Result<()>;
    async fn create_filter(&self, user_id: &UserId, filter: &serde_json::Value) -> Result<i64>;
    async fn get_filter(
        &self,
        user_id: &UserId,
        filter_id: i64,
    ) -> Result<Option<serde_json::Value>>;
}

/// Thread subscriptions (MSC4306).
#[async_trait]
pub trait ThreadSubscriptionStore: Send + Sync {
    async fn get_thread_subscription(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread_root: &EventId,
    ) -> Result<Option<ThreadSubscription>>;
    /// Subscribes (replacing any earlier state); returns the new bump stamp.
    async fn subscribe_thread(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread_root: &EventId,
        automatic: bool,
    ) -> Result<i64>;
    /// Unsubscribes, remembering the newest event position `at`; returns the new bump stamp.
    async fn unsubscribe_thread(
        &self,
        user_id: &UserId,
        room_id: &RoomId,
        thread_root: &EventId,
        at: i64,
    ) -> Result<i64>;
    /// Subscription changes with `above < stream_id < below` (either bound optional), newest
    /// first, at most `limit`; `subscribed_only` drops unsubscriptions.
    async fn thread_subscription_changes(
        &self,
        user_id: &UserId,
        above: Option<i64>,
        below: Option<i64>,
        limit: usize,
        subscribed_only: bool,
    ) -> Result<Vec<ThreadSubscription>>;
    async fn max_thread_subscription_stream_id(&self) -> Result<i64>;
}

/// Delayed events (MSC4140).
#[async_trait]
pub trait DelayedEventStore: Send + Sync {
    async fn add_delayed_event(&self, event: &DelayedEvent) -> Result<()>;
    /// A pending delayed event (not yet sent or cancelled).
    async fn get_delayed_event(&self, delay_id: &str) -> Result<Option<DelayedEvent>>;
    /// A delayed event, pending or kept after it was sent or cancelled.
    async fn get_delayed_event_any(&self, delay_id: &str) -> Result<Option<DelayedEvent>>;
    /// The delayed event a device already scheduled under this transaction ID, if any (also
    /// one that was sent or cancelled since, so a retried request gets the same delay ID).
    async fn delayed_event_by_txn(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        txn_id: &str,
    ) -> Result<Option<DelayedEvent>>;
    /// The user's pending delayed events.
    async fn delayed_events_for_user(&self, user_id: &UserId) -> Result<Vec<DelayedEvent>>;
    /// Cancels a pending event at `now`; `false` if it was not pending.
    async fn finalise_delayed_event(&self, delay_id: &str, now: i64) -> Result<bool>;
    /// Marks a pending event as sent, and keeps for `unsigned.delay_id` which event it became;
    /// `false` if it was not pending. What is stored with [`SentAs::Delayed`] has this already.
    async fn delayed_event_sent(
        &self,
        delay_id: &str,
        event_id: &ruma::EventId,
        now: i64,
    ) -> Result<bool>;
    /// Cancels a pending event with the error that kept it from being sent; `false` if it was
    /// not pending.
    async fn delayed_event_failed(
        &self,
        delay_id: &str,
        error: &serde_json::Value,
        now: i64,
    ) -> Result<bool>;
    /// Deletes finalised events older than `before`, and beyond the newest `keep_per_user` of
    /// each user; returns how many.
    async fn prune_finalised_delayed_events(&self, before: i64, keep_per_user: i64) -> Result<u64>;
    /// The delay IDs of those of `event_ids` that `user_id` sent from a delayed event.
    async fn delay_ids_for_events(
        &self,
        user_id: &UserId,
        event_ids: &[ruma::OwnedEventId],
    ) -> Result<std::collections::HashMap<ruma::OwnedEventId, String>>;
    /// Starts the timeout of a pending event over from `now`; `false` if it is not pending.
    async fn restart_delayed_event(&self, delay_id: &str, now: i64) -> Result<bool>;
    /// Pending events whose timeout has passed at `now`, oldest first.
    async fn due_delayed_events(&self, now: i64) -> Result<Vec<DueDelayedEvent>>;
    /// When the next pending event that is not due at `now` is due (ms), if any.
    async fn next_delayed_event_due(&self, now: i64) -> Result<Option<i64>>;
    /// Cancels pending delayed state events for a state tuple; returns how many.
    async fn remove_delayed_state_events(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<u64>;
    /// How many pending delayed state events there are.
    async fn count_delayed_state_events(&self) -> Result<u64>;
}

/// `OpenID` tokens and `MatrixRTC` over `LiveKit` (MSC4195).
#[async_trait]
pub trait RtcStore: Send + Sync {
    /// `audience` is the service the token is for, if that is known.
    async fn add_openid_token(
        &self,
        token: &str,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
        audience: Option<&str>,
        expires_ts: i64,
    ) -> Result<()>;
    /// The owner of a still valid `OpenID` token. It is not valid without the device it is of.
    async fn openid_token_owner(&self, token: &str, now: i64) -> Result<Option<OpenIdOwner>>;
    async fn purge_expired_openid_tokens(&self, now: i64) -> Result<u64>;

    /// Records (or refreshes) a participant a token was issued to.
    async fn add_rtc_participant(&self, participant: &RtcParticipant) -> Result<()>;
    async fn rtc_participant(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<RtcParticipant>>;
    /// Those of these participants of a `LiveKit` room that a token was issued to, with what
    /// counts for whether they may be there now.
    async fn rtc_standings(&self, lk_room: &str, identities: &[&str]) -> Result<Vec<RtcStanding>>;
    /// Every SFU participant identity issued to a user in a room.
    async fn rtc_participants_for(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Vec<RtcParticipant>>;
    /// Every one issued to anybody in a room.
    async fn rtc_participants_in(&self, room_id: &RoomId) -> Result<Vec<RtcParticipant>>;
    /// Every one issued to a user, in any room.
    async fn rtc_participants_of(&self, user_id: &UserId) -> Result<Vec<RtcParticipant>>;
    /// Those of a user of which the device is not known count as this device's from now on.
    async fn attribute_rtc_participants(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<u64>;
    /// They are still in the call. Nothing else of them changes.
    async fn renew_rtc_participants(
        &self,
        lk_room: &str,
        identities: &[&str],
        now: i64,
    ) -> Result<()>;
    async fn remove_rtc_participant(&self, lk_room: &str, lk_identity: &str) -> Result<()>;
    /// The `LiveKit` rooms of a Matrix room for which a token was issued since `since`, and when
    /// the last one was.
    async fn rtc_slots_since(&self, room_id: &RoomId, since: i64) -> Result<Vec<(String, i64)>>;
    /// Those whose token was issued before this time.
    async fn purge_rtc_participants_before(&self, issued_before: i64) -> Result<u64>;

    /// Registers a delegated leave, replacing an earlier one for the same participant.
    /// If the delayed event no longer exists, returns `false` and retains the earlier delegation.
    async fn add_delegated_leave(&self, leave: &DelegatedLeave) -> Result<bool>;
    async fn delegated_leaves(&self) -> Result<Vec<DelegatedLeave>>;
    async fn delegated_leave_for(
        &self,
        lk_room: &str,
        lk_identity: &str,
    ) -> Result<Option<DelegatedLeave>>;
    async fn mark_delegated_leave_connected(&self, delay_id: &str, now: i64) -> Result<()>;
    async fn remove_delegated_leave(&self, delay_id: &str) -> Result<bool>;
}

/// Signing keys: ours and cached remote ones.
#[async_trait]
pub trait KeyStore: Send + Sync {
    async fn local_signing_keys(&self) -> Result<Vec<LocalSigningKey>>;
    /// Insert the first active key atomically. Returns false if an active key exists or
    /// this ID has already been used, including by an expired key.
    async fn try_initialize_local_signing_key(
        &self,
        key_id: &ServerSigningKeyId,
        seed_b64: &str,
        created_ts: Ts,
    ) -> Result<bool>;
    async fn add_local_signing_key(&self, key: LocalSigningKey) -> Result<()>;
    async fn expire_local_signing_key(&self, key_id: &str, expired_ts: Ts) -> Result<()>;
    async fn remote_verify_keys(&self, server_name: &ServerName) -> Result<Vec<RemoteVerifyKey>>;
    async fn remote_verify_keys_for(
        &self,
        server_name: &ServerName,
        key_ids: &[String],
    ) -> Result<Vec<RemoteVerifyKey>>;
    async fn store_remote_verify_keys(&self, keys: Vec<RemoteVerifyKey>) -> Result<()>;
}

/// End-to-end encryption keys, to-device messages, device list stream, push.
#[async_trait]
pub trait KeyBackupStore: Send + Sync {
    /// Create a new backup version; returns its version string.
    async fn create_backup_version(
        &self,
        user_id: &UserId,
        algorithm: &serde_json::Value,
    ) -> Result<String>;
    /// A backup version (`None` = latest), if it exists and is not deleted.
    async fn get_backup_version(
        &self,
        user_id: &UserId,
        version: Option<&str>,
    ) -> Result<Option<BackupVersion>>;
    /// Replace the algorithm/auth data of a version.
    async fn update_backup_version(
        &self,
        user_id: &UserId,
        version: &str,
        algorithm: &serde_json::Value,
    ) -> Result<bool>;
    /// Delete a version and its keys.
    async fn delete_backup_version(&self, user_id: &UserId, version: &str) -> Result<bool>;
    /// Store keys, applying the replacement rules; returns the new etag and count.
    async fn put_backup_keys(
        &self,
        user_id: &UserId,
        version: &str,
        keys: &[BackupKey],
    ) -> Result<(i64, i64)>;
    /// Keys of a version, optionally narrowed to a room and session.
    async fn get_backup_keys(
        &self,
        user_id: &UserId,
        version: &str,
        room_id: Option<&RoomId>,
        session_id: Option<&str>,
    ) -> Result<Vec<BackupKey>>;
    /// Delete keys (all, a room's, or one session's); returns the new etag and count.
    async fn delete_backup_keys(
        &self,
        user_id: &UserId,
        version: &str,
        room_id: Option<&RoomId>,
        session_id: Option<&str>,
    ) -> Result<(i64, i64)>;
}

/// The signed keys stored for a user, whatever server the user is on.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UserKeys {
    pub devices: std::collections::BTreeMap<OwnedDeviceId, serde_json::Value>,
    /// What is stored for the user rather than for a device, by type: the cross-signing keys
    /// and, for a user of another server, the note on the device list (`device_list`).
    pub of_user: std::collections::BTreeMap<String, serde_json::Value>,
}

/// A change to [`UserKeys`]: what to write and, with `None`, what to delete.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UserKeysChange {
    pub devices: std::collections::BTreeMap<OwnedDeviceId, Option<serde_json::Value>>,
    pub of_user: std::collections::BTreeMap<String, Option<serde_json::Value>>,
    /// The cross-signing keys that lose the signatures on them.
    pub unsigned: Vec<String>,
    /// Signatures that the user made.
    pub signatures: Vec<KeySignature>,
    /// Add the user to the stream of device list changes.
    pub report: bool,
    /// The same for a user of this server, with what other servers are told. It goes with the
    /// change: when a client sends the same keys again nothing changes, and nothing is told.
    pub news: Vec<KeyNews>,
}

impl UserKeysChange {
    /// Whose keys, other than `user`'s, the signatures are on.
    #[must_use]
    pub fn others_signed(&self, user: &UserId) -> std::collections::BTreeSet<&UserId> {
        (self.signatures.iter())
            .map(|s| &*s.target_user)
            .filter(|target| *target != user)
            .collect()
    }
}

/// A signature on a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeySignature {
    pub target_user: OwnedUserId,
    /// A device ID or a type of cross-signing key.
    pub target_key: String,
    pub key_id: String,
    pub signature: String,
}

/// A row for the stream of device list changes, and the EDU about it.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyNews {
    /// None: the cross-signing keys.
    pub device: Option<OwnedDeviceId>,
    pub edu: serde_json::Value,
    pub servers: Vec<OwnedServerName>,
}

impl KeyNews {
    /// For devices of `user`, of this server, that are deleted.
    #[must_use]
    pub fn of_deleted(
        user: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Vec<Self> {
        // One message to every other server, whatever the number of devices: they see that they
        // missed the changes before the last one, and fetch the list.
        let last = devices.last();
        (devices.iter())
            .map(|device| Self {
                device: Some(device.clone()),
                edu: serde_json::json!({
                    "edu_type": "m.device_list_update",
                    "content": { "user_id": user, "device_id": device, "deleted": true },
                }),
                servers: if last == Some(device) {
                    servers.to_vec()
                } else {
                    Vec::new()
                },
            })
            .collect()
    }

    /// The EDU for a change at `at`. One about a device names its place in the stream and the
    /// change to a device of this user before it.
    pub(crate) fn edu_at(&self, at: i64, before: Option<i64>) -> serde_json::Value {
        let mut edu = self.edu.clone();
        if self.device.is_some() {
            edu["content"]["stream_id"] = at.into();
            edu["content"]["prev_id"] = Vec::from_iter(before).into();
        }
        edu
    }
}

#[async_trait]
pub trait E2eeStore: Send + Sync {
    async fn set_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &serde_json::Value,
    ) -> Result<()>;
    async fn get_device_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<serde_json::Value>>;
    async fn all_device_keys(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<(OwnedDeviceId, serde_json::Value)>>;
    /// The device's own keys, its one-time and fallback keys, and the signatures on it.
    async fn delete_device_keys(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()>;
    /// Devices of accounts here that have keys and are not there any more.
    async fn keys_without_device(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>>;

    /// A key ID that is known, also one that was claimed in the last day, stays as it is.
    async fn add_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()>;
    /// Count of unclaimed one-time keys per algorithm.
    async fn count_one_time_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<(String, i64)>>;
    /// Atomically take one key of the algorithm; falls back to the fallback key (marking it used).
    async fn claim_one_time_key(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        algorithm: &str,
    ) -> Result<Option<OneTimeKeyRow>>;
    async fn set_fallback_keys(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        keys: &[OneTimeKeyRow],
    ) -> Result<()>;
    /// Algorithms that have an unused fallback key.
    async fn unused_fallback_algorithms(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Vec<String>>;

    async fn set_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
        key: &serde_json::Value,
    ) -> Result<()>;
    async fn get_cross_signing_key(
        &self,
        user_id: &UserId,
        key_type: &str,
    ) -> Result<Option<serde_json::Value>>;
    /// The keys of these users, read together; a user of whom nothing is stored is left out.
    async fn keys_of_users(
        &self,
        users: &[OwnedUserId],
    ) -> Result<std::collections::HashMap<OwnedUserId, UserKeys>>;
    /// Apply the change in one transaction. Returns the position in the stream of device list
    /// changes when the change was to be reported there. A signature on somebody else's key is
    /// reported there too, to `user_id` alone.
    async fn change_user_keys(
        &self,
        user_id: &UserId,
        change: &UserKeysChange,
    ) -> Result<Option<i64>>;
    async fn add_key_signature(
        &self,
        target_user: &UserId,
        target_key: &str,
        signing_user: &UserId,
        signing_key: &str,
        signature: &str,
    ) -> Result<()>;
    async fn key_signatures(
        &self,
        target_user: &UserId,
        target_key: &str,
    ) -> Result<Vec<(OwnedUserId, String, String)>>;

    async fn add_device_list_change(
        &self,
        user_id: &UserId,
        device_id: Option<&DeviceId>,
    ) -> Result<i64>;
    /// Whose keys changed in `(since, to]`, as far as `viewer` can see it.
    async fn device_list_changes_since(
        &self,
        viewer: &UserId,
        since: i64,
        to: i64,
    ) -> Result<Vec<OwnedUserId>>;
    /// Goes through the changes after `after` in the stream, part by part, up to the first of
    /// `before` or later. Of those of a user that are about the same device, or for the same
    /// viewer only, the last one stays: from any position a sync still hears of everybody who
    /// changed since, and each change after `before` still has the one before it. Returns how far
    /// it came, which is where the next time can start, and the number of rows deleted.
    async fn thin_device_list_changes(&self, after: i64, before: Ts) -> Result<(i64, u64)>;
    async fn max_device_list_stream_id(&self) -> Result<i64>;
    /// The newest change to one of `user_id`'s devices below `before`: what an
    /// `m.device_list_update` with stream ID `before` names as its `prev_id`. Changes that
    /// concern no device (cross-signing keys) are not part of that chain.
    async fn previous_device_change(&self, user_id: &UserId, before: i64) -> Result<Option<i64>>;
    /// A stream ID for each of `user_id`'s devices, distinct per device: the device's newest
    /// change, or a fresh number for a device that has none (devices imported from Synapse).
    async fn device_stream_ids(&self, user_id: &UserId) -> Result<Vec<(OwnedDeviceId, i64)>>;
    /// Every device that carries a signature by its owner (cross-signing), on any server.
    async fn owner_signed_devices(&self) -> Result<Vec<(OwnedUserId, OwnedDeviceId)>>;

    /// Check the device again at write time. Return the new stream position or zero
    /// if the device has disappeared since the service selected the recipients.
    async fn add_to_device_message(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        sender: &UserId,
        event_type: &str,
        content: &serde_json::Value,
    ) -> Result<i64>;
    /// Commit the client's transaction key, the inboxes of surviving local devices
    /// and one complete `m.direct_to_device` EDU per allowed destination together.
    /// Return the newest local position, `Some(0)` if no local recipients remain,
    /// or `None` without any writes if this sending device already used the key.
    async fn add_client_to_device_messages(
        &self,
        sender: &UserId,
        device_id: Option<&DeviceId>,
        txn_key: &str,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, serde_json::Value)>,
        outgoing: std::collections::BTreeMap<OwnedServerName, serde_json::Value>,
    ) -> Result<Option<i64>>;
    /// Store the `(recipient, device, content)` messages of an `m.direct_to_device` EDU
    /// for devices that still exist. Commit these messages and the origin's message ID
    /// together. Return the newest position, or `Some(0)` if no recipients remain.
    /// A duplicate ID from this origin returns `None` without writing anything until
    /// the ID is pruned.
    async fn add_remote_to_device_messages(
        &self,
        origin: &ServerName,
        message_id: &str,
        sender: &UserId,
        event_type: &str,
        messages: Vec<(OwnedUserId, OwnedDeviceId, serde_json::Value)>,
    ) -> Result<Option<i64>>;
    /// Forget the message IDs of to-device messages from other servers that were taken in
    /// before `before`. Returns the number of rows deleted.
    async fn prune_received_to_device(&self, before: Ts) -> Result<u64>;
    async fn to_device_messages(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        since: i64,
        to: i64,
        limit: usize,
    ) -> Result<Vec<ToDeviceMessage>>;
    async fn delete_to_device_messages_up_to(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        up_to: i64,
    ) -> Result<()>;
    async fn max_to_device_stream_id(&self) -> Result<i64>;
    /// Numbers the messages to devices from after `position`, if they are not that far yet. For
    /// the start of the server, before anything is written.
    async fn go_on_to_device_after(&self, position: i64) -> Result<()>;

    /// Store the device, encrypted data and all keys together, with the news of it. Retire a
    /// different old device and its inbox in the same transaction. Refreshing the same ID keeps its
    /// inbox. Return None without changes if a regular device owns the requested ID.
    async fn replace_dehydrated_device(
        &self,
        upload: DehydratedDeviceUpload,
    ) -> Result<Option<DehydratedDeviceChange>>;
    /// Delete the dehydrated device with its inbox and keys, and tell `servers`. None if there
    /// is none.
    async fn delete_dehydrated_device(
        &self,
        user_id: &UserId,
        servers: &[OwnedServerName],
    ) -> Result<Option<DehydratedDeviceChange>>;

    /// Makes `device_id`, which has to exist, the user's dehydrated device (MSC3814), in the
    /// place of any other.
    async fn set_dehydrated_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        device_data: &serde_json::Value,
    ) -> Result<()>;
    /// The user's dehydrated device and its data.
    async fn dehydrated_device(
        &self,
        user_id: &UserId,
    ) -> Result<Option<(OwnedDeviceId, serde_json::Value)>>;

    async fn get_push_rules(&self, user_id: &UserId) -> Result<Option<(serde_json::Value, i64)>>;
    /// Store the ruleset and return the account-data stream id it was published at.
    async fn set_push_rules(&self, user_id: &UserId, ruleset: &serde_json::Value) -> Result<i64>;
    /// A device-bound HTTP registration requires the device to exist at write time.
    /// A delayed write after device deletion must not recreate its pusher.
    async fn set_pusher(&self, pusher: Pusher) -> Result<()>;
    async fn delete_pusher(&self, user_id: &UserId, app_id: &str, pushkey: &str) -> Result<()>;
    /// Delete the pushers with this `app_id` and `pushkey` that are of other users.
    async fn delete_pushers_of_others(
        &self,
        user_id: &UserId,
        app_id: &str,
        pushkey: &str,
    ) -> Result<()>;
    /// Before each delivery, check the account lock, exact registration,
    /// unredacted event and room membership in one snapshot. Skip senders on
    /// the recipient's global ignore list. An invitation must match the current
    /// membership event, except that a queued outlier also qualifies if
    /// membership is absent or strictly older.
    async fn push_is_current(
        &self,
        p: &Pusher,
        event_id: &EventId,
        recipient: PushRecipient,
    ) -> Result<bool>;
    /// Atomically remove a rejected pusher only if it still matches the registration
    /// used for delivery. Return false if the registration changed or disappeared.
    async fn delete_pusher_if_unchanged(&self, p: &Pusher) -> Result<bool>;
    async fn pushers(&self, user_id: &UserId) -> Result<Vec<Pusher>>;
    /// Every user with at least one HTTP pusher.
    async fn users_with_pushers(&self) -> Result<Vec<OwnedUserId>>;
}

/// Federation queues and caches.
#[async_trait]
pub trait FederationStore: FederationDiagnostics + Send + Sync {
    /// Queue a PDU for every destination; returns the first new row id.
    async fn enqueue_pdu(&self, destinations: &[OwnedServerName], event_id: &EventId)
    -> Result<()>;
    async fn enqueue_edu(
        &self,
        destinations: &[OwnedServerName],
        edu: &serde_json::Value,
    ) -> Result<()>;
    /// Pending items for a destination: its oldest PDUs, with their events, followed by its
    /// oldest EDUs with those of the `first_edu_types` ahead of the rest. PDUs and EDUs are
    /// limited separately, so that neither kind waits behind a backlog of the other. All of it is
    /// as it was at one moment.
    async fn outbox_for(
        &self,
        destination: &ServerName,
        max_pdus: usize,
        max_edus: usize,
        first_edu_types: &[&str],
    ) -> Result<Vec<OutboxItem>>;
    async fn delete_outbox_items(&self, ids: &[i64]) -> Result<()>;
    /// Destinations that have anything queued.
    async fn outbox_destinations(&self) -> Result<Vec<OwnedServerName>>;
    /// Thin out the queues of destinations that have been failing since before `failing_since`:
    /// of their PDUs only the newest per room stays, and of their EDUs only the newest change of
    /// each user's devices and of their cross-signing keys. That is enough for a server that
    /// returns to fetch what it missed. It cannot fetch to-device messages, which carry the keys
    /// of rooms: those queued since `failing_since` stay too. Nor can it fetch anything of a room
    /// that was deleted here: of the events kept from it ([`KEPT_PDU`]) the newest membership of
    /// each user stays. As any room can be deleted, and its members leave one by one before that,
    /// the newest membership of each user of this server stays in the others too. Returns the
    /// number of rows deleted.
    async fn prune_dead_outbox(&self, failing_since: Ts) -> Result<u64>;
    /// Give up what is still queued of deleted rooms ([`KEPT_PDU`]) and was queued before `before`,
    /// for every destination. Returns the number of rows deleted.
    async fn prune_kept_events(&self, before: Ts) -> Result<u64>;
    /// Forget which events other servers have ([`FederationDiagnostics::delivered_rooms`]) of rooms
    /// that are not here: at most `rows` of it. They go with the room, but for a delivery that is
    /// noted at the same moment. Returns the number of rows deleted.
    async fn forget_deliveries(&self, rows: i64) -> Result<u64>;
    async fn destination_state(&self, destination: &ServerName) -> Result<DestinationState>;
    async fn set_destination_state(
        &self,
        destination: &ServerName,
        state: &DestinationState,
    ) -> Result<()>;

    async fn received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
    ) -> Result<Option<serde_json::Value>>;
    async fn store_received_transaction(
        &self,
        origin: &ServerName,
        txn_id: &str,
        response: &serde_json::Value,
    ) -> Result<()>;
    /// Forget inbound transactions received before `before`; their stored answers only serve
    /// to answer a retransmission. Returns the number of rows deleted.
    async fn prune_received_transactions(&self, before: Ts) -> Result<u64>;

    async fn get_discovery(&self, server_name: &ServerName) -> Result<Option<DiscoveryEntry>>;
    async fn set_discovery(&self, entry: &DiscoveryEntry) -> Result<()>;
    /// Forget where servers were found, of the results that ran out by `now`. Returns the number
    /// of rows deleted.
    async fn prune_discovery(&self, now: Ts) -> Result<u64>;

    /// Stripped state from a remote invite, or from `via`, the server that took a knock.
    async fn set_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        state: &[serde_json::Value],
        via: Option<&ServerName>,
    ) -> Result<()>;
    /// The server that took the user's knock, if that is known.
    async fn knocked_via(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<OwnedServerName>>;
    async fn get_invite_state(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<Vec<serde_json::Value>>>;
    async fn delete_invite_state(&self, room_id: &RoomId, user_id: &UserId) -> Result<()>;
}

/// Media metadata.
#[async_trait]
pub trait MediaStore: AdminMediaStore + EventMediaStore + Send + Sync {
    async fn create_media(&self, info: &MediaInfo) -> Result<()>;
    /// Record file metadata and upload time for a reservation. Its stored owner, creation
    /// time and quarantine status remain authoritative.
    async fn complete_media_upload(&self, info: &MediaInfo) -> Result<()>;
    async fn get_media(
        &self,
        server_name: &ServerName,
        media_id: &str,
    ) -> Result<Option<MediaInfo>>;
    /// Record a thumbnail, in place of what was recorded for its size and method.
    async fn add_thumbnail(
        &self,
        server_name: &ServerName,
        media_id: &str,
        thumb: &ThumbnailInfo,
    ) -> Result<()>;
    async fn thumbnails(
        &self,
        server_name: &ServerName,
        media_id: &str,
    ) -> Result<Vec<ThumbnailInfo>>;
    /// Bytes that the `copies` held here take on disk, thumbnails included, each as
    /// [`MediaCopies::on_disk`] counts it (without quarantined media, which is kept as a
    /// record). `local` is this server.
    async fn copied_media_bytes(&self, local: &ServerName, copies: MediaCopies) -> Result<i64>;
    /// The `copies` fetched longest ago, oldest first, at most `limit` (not quarantined, not
    /// pending).
    async fn oldest_copied_media(
        &self,
        local: &ServerName,
        copies: MediaCopies,
        limit: usize,
    ) -> Result<Vec<MediaInfo>>;
    /// Remove the record of media and of its thumbnails, as [`Self::delete_media_record`] does.
    async fn delete_media(&self, server_name: &ServerName, media_id: &str) -> Result<()> {
        self.delete_media_record(server_name, media_id).await?;
        Ok(())
    }
    /// Remove the record of an original that is deleted, in one transaction with those of its
    /// thumbnails. Of one in quarantine the record stays without what it says of the file, except
    /// its hash: what comes later with the same content is in quarantine for that. Whether there
    /// was a file until now.
    async fn delete_media_record(&self, server_name: &ServerName, media_id: &str) -> Result<bool>;
    /// Remove the reservations made before `before` that no file came for; how many.
    async fn delete_unused_media_ids(&self, before: Ts) -> Result<u64>;
    /// When the deprecated unauthenticated download and thumbnail endpoints were frozen (ms
    /// since the epoch): the time recorded before, or else `now`, which is recorded and kept.
    async fn legacy_media_frozen_since(&self, now: Ts) -> Result<Ts>;
}

/// Sign-in through OAuth 2.0: which client a device's tokens were granted to, and the
/// embedded authorization server's key-value state (`lithostroton_store`). Expiry is in
/// seconds since the epoch; an entry past it counts as absent everywhere.
#[async_trait]
pub trait OauthStore: Send + Sync {
    /// The OAuth client and scope of a device: `None` if there is no such device.
    async fn device_oauth(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<(Option<String>, Option<String>)>>;
    /// The user's devices, as [`UserStore::list_devices`] has them, in one read.
    async fn oauth_devices(&self, user_id: &UserId) -> Result<Vec<OauthDevice>>;
    /// Add an entry unless a live one exists; whether it was added.
    async fn oauth_kv_insert(
        &self,
        kind: &str,
        key: &str,
        value: &[u8],
        expires_at: Option<f64>,
    ) -> Result<bool>;
    async fn oauth_kv_get(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>>;
    /// Replace a live entry's value and expiry if its value is `expected`; whether it was.
    async fn oauth_kv_replace(
        &self,
        kind: &str,
        key: &str,
        expected: &[u8],
        value: &[u8],
        expires_at: Option<f64>,
    ) -> Result<bool>;
    /// Remove an entry, returning its value if it was live.
    async fn oauth_kv_take(&self, kind: &str, key: &str) -> Result<Option<Vec<u8>>>;
    async fn oauth_kv_delete(&self, kind: &str, key: &str) -> Result<()>;
    async fn oauth_kv_purge_expired(&self) -> Result<()>;
}

/// Email addresses on accounts, and their verification.
#[async_trait]
pub trait ThreepidStore: Send + Sync {
    /// Who has this address, if anyone.
    async fn threepid_owner(&self, medium: &str, address: &str) -> Result<Option<OwnedUserId>>;
    /// The email addresses on accounts that are `address` in whatever case, and whose each is. The
    /// one in the same case is first.
    async fn email_in_any_case(&self, address: &str) -> Result<Vec<(String, OwnedUserId)>>;
    /// How many email addresses are on more than one account, on each in another case. They came
    /// there before that was the same address.
    async fn emails_on_several_accounts(&self) -> Result<i64>;
    async fn user_threepids(&self, user_id: &UserId) -> Result<Vec<UserThreepid>>;
    /// Add an address to an account; `false` if another account (or this one) has it, an email
    /// address in whatever case.
    async fn add_user_threepid(&self, threepid: UserThreepid) -> Result<bool>;
    /// Bind the confirmed address and consume its proof together. A proof for an address
    /// already on this account succeeds and leaves its original timestamps in place, unless
    /// another account has that email address too, in another case.
    async fn bind_validated_threepid(
        &self,
        user: &UserId,
        sid: &str,
        client_secret: &str,
    ) -> Result<ThreepidBinding>;
    /// Remove an address from an account; whether it was there.
    async fn delete_user_threepid(
        &self,
        user_id: &UserId,
        medium: &str,
        address: &str,
    ) -> Result<bool>;
    async fn delete_user_threepids(&self, user_id: &UserId) -> Result<()>;
    /// Remove a folded mailbox alias only for accounts that retain legacy case handling.
    async fn delete_legacy_email_alias(&self, user: &UserId, lower_address: &str) -> Result<bool>;
    /// The add-address session with this client secret for this address, if any.
    async fn threepid_session_for(
        &self,
        client_secret: &str,
        medium: &str,
        address: &str,
    ) -> Result<Option<ThreepidSession>> {
        self.threepid_session_for_purpose(client_secret, medium, address, ThreepidPurpose::Add)
            .await
    }
    async fn threepid_session_for_purpose(
        &self,
        client_secret: &str,
        medium: &str,
        address: &str,
        purpose: ThreepidPurpose,
    ) -> Result<Option<ThreepidSession>>;
    async fn threepid_session(&self, sid: &str) -> Result<Option<ThreepidSession>>;
    /// Reserve an attempt to deliver a code, or reuse the current live session.
    async fn put_threepid_session(
        &self,
        session: ThreepidSession,
        min_resend_ms: i64,
    ) -> Result<ThreepidIssue>;
    /// Check the submitted digest and record confirmation or failure against that same attempt.
    async fn confirm_threepid_session(
        &self,
        sid: &str,
        client_secret: &str,
        token_hash: &str,
        max_failures: i32,
    ) -> Result<ThreepidConfirmation>;
    async fn delete_threepid_session(&self, sid: &str) -> Result<()>;
    async fn purge_expired_threepid_sessions(&self, now: Ts) -> Result<()>;
}

/// Verified email addresses, account-bound verification codes and password recovery.
#[async_trait]
pub trait AccountEmailStore: Send + Sync {
    async fn active_credential_version(&self, user: &UserId) -> Result<Option<i64>>;
    async fn verified_email_addresses(&self, user: &UserId) -> Result<Vec<String>>;
    async fn verified_email_owner(&self, address: &str) -> Result<Option<OwnedUserId>>;
    /// Return whether the caller should queue the message for delivery.
    async fn put_email_verification(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        expires_ts: Ts,
    ) -> Result<bool>;
    async fn confirm_email_address(
        &self,
        user: &UserId,
        address: &str,
        digest: &str,
        now: Ts,
    ) -> Result<bool>;
    async fn remove_email_address(&self, user: &UserId, address: &str) -> Result<()>;
    /// Delivery eligibility stays inside the host; recovery requests always get the same reply.
    async fn put_email_reset(&self, address: &str, digest: &str, expires_ts: Ts) -> Result<bool>;
    async fn claim_email_reset(&self, digest: &str, now: Ts) -> Result<Option<OwnedUserId>>;
    /// Recheck the claim, revoke the old sessions and tell `servers` of the deleted devices. On
    /// success the caller evicts the old access tokens and wakes those who follow the user.
    async fn finish_email_reset(
        &self,
        user: &UserId,
        digest: &str,
        new_password_hash: &str,
        now: Ts,
        servers: &[OwnedServerName],
    ) -> Result<Option<EmailResetResult>>;
}

/// Links from a verified upstream OIDC issuer and subject to an active local account.
#[async_trait]
pub trait ExternalIdentityStore: Send + Sync {
    async fn lookup_external_identity(
        &self,
        issuer: &str,
        subject: &str,
    ) -> Result<Option<(OwnedUserId, Option<String>, i64)>> {
        self.external_identity_owner(issuer, subject, true).await
    }
    /// The account, its display name and its credential version, in one snapshot with the link.
    /// Operator inspection includes retained bindings of locked accounts.
    async fn external_identity_owner(
        &self,
        issuer: &str,
        subject: &str,
        active_only: bool,
    ) -> Result<Option<(OwnedUserId, Option<String>, i64)>>;
    async fn linked_external_identities(&self, user: &UserId) -> Result<Vec<(String, String)>> {
        self.external_identities_for(user, true).await
    }
    async fn external_identities_for(
        &self,
        user: &UserId,
        active_only: bool,
    ) -> Result<Vec<(String, String)>>;
    /// The same verified tuple may be linked repeatedly by its current owner.
    async fn link_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool>;
    /// Remove only this user's exact tuple at the revision they authenticated.
    async fn unlink_external_identity(
        &self,
        user: &UserId,
        issuer: &str,
        subject: &str,
        expected_revision: i64,
    ) -> Result<bool>;
}

/// The full store.
pub trait Store:
    MaintenanceStore
    + UserStore
    + RoomStore
    + EventStore
    + StateStore
    + AccountDataStore
    + DelayedEventStore
    + RtcStore
    + ThreadSubscriptionStore
    + KeyStore
    + E2eeStore
    + KeyBackupStore
    + FederationStore
    + MediaStore
    + OauthStore
    + ThreepidStore
    + AccountEmailStore
    + ExternalIdentityStore
{
    /// Run pending migrations.
    fn migrate(&self) -> futures::future::BoxFuture<'_, Result<()>>;
}

/// Convenience for building a `(type, state_key)` key.
pub fn state_key(event_type: StateEventType, state_key: &str) -> (StateEventType, String) {
    (event_type, state_key.to_owned())
}

/// Helper to turn an owned user id and the Rust-side membership string into a store filter.
pub fn membership_str(m: &ruma::events::room::member::MembershipState) -> String {
    m.to_string()
}

/// What comes after every token that begins with `line`: the rest of one is letters and digits.
pub(crate) fn end_of_refresh_line(line: &str) -> String {
    format!("{line}\u{7f}")
}

/// A row of two event IDs.
pub(crate) fn pair_of_events((a, b): (String, String)) -> Result<(OwnedEventId, OwnedEventId)> {
    let id = |raw: String| OwnedEventId::try_from(raw).map_err(|e| Error::Corrupt(e.to_string()));
    Ok((id(a)?, id(b)?))
}

/// `invite_state.via`.
pub(crate) fn decode_via(raw: String) -> Result<OwnedServerName> {
    raw.try_into()
        .map_err(|e| Error::Corrupt(format!("invite_state.via: {e}")))
}

/// Event IDs, each with the size of its event.
pub(crate) fn sized(rows: Vec<(String, i64)>) -> Result<Vec<(OwnedEventId, i64)>> {
    rows.into_iter()
        .map(|(id, size)| {
            let id = OwnedEventId::try_from(id).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((id, size))
        })
        .collect()
}

/// Build an `OwnedUserId`-keyed list from raw strings, skipping corrupt rows with a warning.
pub(crate) fn parse_ids<T: TryFrom<String>>(raw: Vec<String>) -> Vec<T>
where
    T::Error: std::fmt::Display,
{
    raw.into_iter()
        .filter_map(|s| match T::try_from(s) {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::warn!(error = %e, "skipping corrupt identifier in database");
                None
            }
        })
        .collect()
}
