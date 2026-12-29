//! User storage shared by local registration, authentication, and account management.

use async_trait::async_trait;
use ruma::{DeviceId, OwnedDeviceId, OwnedServerName, OwnedUserId, UserId};

use super::SqliteStore;
use crate::types::RegisteredAccount;
use crate::{
    AccessToken, DeletedDevices, Device, Erasure, NewDeviceSession, NewUser, OauthAdminAccessState,
    RefreshRotation, RefreshToken, RegistrationEmail, Result, SignOut, UnfinishedDeparture,
    UnfinishedProfile, User, UserListQuery, UserStore,
};

#[async_trait]
impl UserStore for SqliteStore {
    async fn account_rates(&self) -> Result<Vec<(String, i64, i64)>> {
        Ok(sqlx::query_as(
            "SELECT user_id,messages_per_second,burst_count FROM admin_account_rates",
        )
        .fetch_all(&self.readers)
        .await?)
    }

    async fn set_account_rate(&self, user: &UserId, rate: Option<(u32, u32)>) -> Result<()> {
        if let Some((rate, burst)) = rate {
            sqlx::query("INSERT INTO admin_account_rates(user_id,messages_per_second,burst_count) VALUES(?,?,?) ON CONFLICT(user_id) DO UPDATE SET messages_per_second=excluded.messages_per_second,burst_count=excluded.burst_count")
                .bind(user.as_str()).bind(i64::from(rate)).bind(i64::from(burst)).execute(&self.writer).await?;
        } else {
            sqlx::query("DELETE FROM admin_account_rates WHERE user_id=?")
                .bind(user.as_str())
                .execute(&self.writer)
                .await?;
        }
        Ok(())
    }

    async fn create_typed_user(&self, user: NewUser, kind: crate::AccountKind) -> Result<User> {
        let mut tx = self.writer.begin_with("BEGIN IMMEDIATE").await?;
        let user = super::registration::insert_user(&mut tx, user).await?;
        sqlx::query("INSERT INTO admin_account_types (user_id,kind) VALUES (?,?)")
            .bind(user.user_id.as_str())
            .bind(kind.as_str())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(user)
    }

    async fn set_user_type(&self, user: &UserId, kind: Option<crate::AccountKind>) -> Result<()> {
        if let Some(kind) = kind {
            sqlx::query("INSERT INTO admin_account_types (user_id,kind) VALUES (?,?) ON CONFLICT(user_id) DO UPDATE SET kind=excluded.kind").bind(user.as_str()).bind(kind.as_str()).execute(&self.writer).await?;
        } else {
            sqlx::query("DELETE FROM admin_account_types WHERE user_id=?")
                .bind(user.as_str())
                .execute(&self.writer)
                .await?;
        }
        Ok(())
    }
    async fn create_user(&self, user: NewUser) -> Result<User> {
        Self::create_user(self, user).await
    }

    async fn issue_registration_invitation(&self, digest: &str, lifetime_ms: i64) -> Result<()> {
        Self::issue_registration_invitation(self, digest, lifetime_ms).await
    }

    async fn registration_invitation_valid(&self, digest: &str) -> Result<bool> {
        Self::registration_invitation_valid(self, digest).await
    }

    async fn create_user_with_registration_evidence(
        &self,
        user: NewUser,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        Self::create_user_with_registration_evidence(self, user, invitation, terms, email).await
    }

    async fn upgrade_guest(
        &self,
        guest: &UserId,
        password_hash: &str,
        invitation: Option<&str>,
        terms: Option<(&str, &str)>,
        email: Option<RegistrationEmail<'_>>,
    ) -> Result<Option<User>> {
        let account = RegisteredAccount::Guest {
            user_id: guest,
            password_hash,
        };
        self.store_registration(account, invitation, terms, email)
            .await
    }

    async fn get_user(&self, user_id: &UserId) -> Result<Option<User>> {
        Self::get_user(self, user_id).await
    }

    async fn user_exists(&self, user_id: &UserId) -> Result<bool> {
        Self::user_exists(self, user_id).await
    }

    async fn users_in_any_case(&self, user_id: &UserId) -> Result<Vec<OwnedUserId>> {
        Self::users_in_any_case(self, user_id).await
    }

    async fn count_users(&self) -> Result<i64> {
        Self::count_users(self).await
    }

    async fn get_password_credential(&self, user_id: &UserId) -> Result<Option<(String, i64)>> {
        Self::get_password_credential(self, user_id).await
    }

    async fn get_email_password_credential(
        &self,
        address: &str,
    ) -> Result<Option<(OwnedUserId, String, i64)>> {
        Self::get_email_password_credential(self, address).await
    }

    async fn set_password_hash(&self, user_id: &UserId, hash: Option<&str>) -> Result<()> {
        Self::set_password_hash(self, user_id, hash).await
    }

    async fn upgrade_password_hash(
        &self,
        user_id: &UserId,
        old: &str,
        new: &str,
        credential_version: i64,
    ) -> Result<()> {
        Self::upgrade_password_hash(self, user_id, old, new, credential_version).await
    }

    async fn set_profile(
        &self,
        user_id: &UserId,
        display_name: Option<Option<&str>>,
        avatar_url: Option<Option<&str>>,
    ) -> Result<()> {
        Self::set_profile(self, user_id, display_name, avatar_url).await
    }

    async fn unfinished_profiles(&self) -> Result<Vec<UnfinishedProfile>> {
        Self::unfinished_profiles(self).await
    }

    async fn profile_finished(&self, profile: &UnfinishedProfile) -> Result<bool> {
        Self::profile_finished(self, profile).await
    }

    async fn set_profile_field(
        &self,
        user_id: &UserId,
        key: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<()> {
        Self::set_profile_field(self, user_id, key, value).await
    }

    async fn record_profile_update(&self, user_id: &UserId, field: &str) -> Result<i64> {
        Self::record_profile_update(self, user_id, field).await
    }

    async fn profile_updates_between(
        &self,
        since: i64,
        until: i64,
        fields: Option<&[String]>,
    ) -> Result<Vec<(OwnedUserId, String)>> {
        Self::profile_updates_between(self, since, until, fields).await
    }

    async fn deactivate_account(
        &self,
        user_id: &UserId,
        erase: bool,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        Self::deactivate_account(self, user_id, erase, servers).await
    }

    async fn set_deactivated(&self, user_id: &UserId, deactivated: bool) -> Result<()> {
        Self::set_deactivated(self, user_id, deactivated).await
    }

    async fn unfinished_departures(&self) -> Result<Vec<UnfinishedDeparture>> {
        Self::unfinished_departures(self).await
    }

    async fn departure_finished(&self, departure: &UnfinishedDeparture) -> Result<()> {
        Self::departure_finished(self, departure).await
    }

    async fn erased_users(&self) -> Result<Vec<Erasure>> {
        Self::erased_users(self).await
    }

    async fn mark_servers_own(&self, user_id: &UserId, mark: &str) -> Result<bool> {
        Self::mark_servers_own(self, user_id, mark).await
    }

    async fn set_admin(&self, user_id: &UserId, admin: bool) -> Result<()> {
        Self::set_admin(self, user_id, admin).await
    }

    async fn set_locked(&self, user_id: &UserId, locked: bool) -> Result<()> {
        Self::set_locked(self, user_id, locked).await
    }

    async fn set_suspended(&self, user_id: &UserId, suspended: bool) -> Result<()> {
        Self::set_suspended(self, user_id, suspended).await
    }

    async fn is_shadow_banned(&self, user: &UserId) -> Result<bool> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM admin_shadow_bans WHERE user_id=?)")
                .bind(user.as_str())
                .fetch_one(&self.readers)
                .await?,
        )
    }
    async fn set_shadow_ban(&self, user: &UserId, enabled: bool) -> Result<()> {
        let sql = if enabled {
            "INSERT INTO admin_shadow_bans (user_id) VALUES (?) ON CONFLICT DO NOTHING"
        } else {
            "DELETE FROM admin_shadow_bans WHERE user_id=?"
        };
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(user.as_str())
            .execute(&self.writer)
            .await?;
        Ok(())
    }
    async fn registered_terms(&self, user: &UserId) -> Result<Option<(String, crate::Ts)>> {
        Ok(sqlx::query_as(
            "SELECT version, accepted_ts FROM registration_terms_acceptances WHERE user_id = ?",
        )
        .bind(user.as_str())
        .fetch_optional(&self.readers)
        .await?)
    }
    async fn account_deadline(&self, user: &UserId) -> Result<Option<crate::Ts>> {
        Ok(
            sqlx::query_scalar("SELECT deadline FROM admin_account_validity WHERE user_id=?")
                .bind(user.as_str())
                .fetch_optional(&self.readers)
                .await?,
        )
    }
    async fn admin_membership_count(
        &self,
        user: &UserId,
        since: crate::Ts,
        invites: bool,
    ) -> Result<i64> {
        // Who joins sends that event himself, and the index is on the sender.
        let sql = if invites {
            "SELECT COUNT(*) FROM events e JOIN rooms r USING (room_id) WHERE event_type='m.room.member' AND sender=?1 AND received_ts>=?2 AND NOT rejected AND NOT soft_failed AND json_extract(json,'$.content.membership')='invite'"
        } else {
            "SELECT COUNT(DISTINCT room_id) FROM events e JOIN rooms r USING (room_id) WHERE event_type='m.room.member' AND sender=?1 AND state_key=?1 AND received_ts>=?2 AND NOT rejected AND NOT soft_failed AND json_extract(json,'$.content.membership')='join'"
        };
        Ok(sqlx::query_scalar(sql)
            .bind(user.as_str())
            .bind(since)
            .fetch_one(&self.readers)
            .await?)
    }

    async fn admin_users(
        &self,
        query: &crate::AdminUserQuery,
    ) -> Result<(Vec<crate::AdminUser>, i64)> {
        crate::admin_users::sqlite(&self.readers, query).await
    }

    async fn list_users(&self, query: &UserListQuery) -> Result<(Vec<User>, i64)> {
        Self::list_users(self, query).await
    }

    async fn create_device_session(&self, session: NewDeviceSession<'_>) -> Result<Vec<String>> {
        Self::create_device_session(self, session).await
    }

    async fn create_device_session_for_password(
        &self,
        session: NewDeviceSession<'_>,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        Self::create_device_session_for_password(self, session, credential_version).await
    }

    async fn create_device_session_for_email(
        &self,
        session: NewDeviceSession<'_>,
        address: &str,
        credential_version: i64,
    ) -> Result<Vec<String>> {
        Self::create_device_session_for_email(self, session, address, credential_version).await
    }

    async fn create_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: Option<i64>,
    ) -> Result<Vec<String>> {
        Self::create_oauth_device_session(self, session, client_id, scope, credential_version).await
    }

    async fn oauth_admin_client_allowed(
        &self,
        user: &UserId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<bool> {
        Self::oauth_admin_client_allowed(self, user, client_id, trusted_clients).await
    }

    async fn create_admin_oauth_device_session(
        &self,
        session: NewDeviceSession<'_>,
        client_id: &str,
        scope: &str,
        credential_version: Option<i64>,
        trusted_clients: &[String],
    ) -> Result<Vec<String>> {
        Self::create_admin_oauth_device_session(
            self,
            session,
            client_id,
            scope,
            credential_version,
            trusted_clients,
        )
        .await
    }

    async fn oauth_admin_access_token_state(
        &self,
        token: &str,
        user: &UserId,
        device: &DeviceId,
        client_id: &str,
        trusted_clients: &[String],
    ) -> Result<Option<OauthAdminAccessState>> {
        Self::oauth_admin_access_token_state(self, token, user, device, client_id, trusted_clients)
            .await
    }

    async fn create_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<Device> {
        Self::create_device(self, user_id, device_id, display_name).await
    }

    async fn get_device(&self, user_id: &UserId, device_id: &DeviceId) -> Result<Option<Device>> {
        Self::get_device(self, user_id, device_id).await
    }

    async fn list_devices(&self, user_id: &UserId) -> Result<Vec<Device>> {
        Self::list_devices(self, user_id).await
    }

    async fn update_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        display_name: Option<&str>,
    ) -> Result<()> {
        Self::update_device(self, user_id, device_id, display_name).await
    }

    async fn touch_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
        ip: Option<&str>,
        user_agent: Option<&str>,
    ) -> Result<()> {
        Self::touch_device(self, user_id, device_id, ip, user_agent).await
    }

    async fn delete_devices(
        &self,
        user_id: &UserId,
        devices: &[OwnedDeviceId],
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        Self::delete_devices(self, user_id, devices, servers).await
    }

    async fn sign_out(
        &self,
        user_id: &UserId,
        how: &SignOut,
        servers: &[OwnedServerName],
    ) -> Result<DeletedDevices> {
        Self::sign_out(self, user_id, how, servers).await
    }

    async fn create_access_token(&self, token: AccessToken) -> Result<()> {
        Self::create_access_token(self, token).await
    }

    async fn get_access_token(&self, token: &str) -> Result<Option<AccessToken>> {
        Self::get_access_token(self, token).await
    }

    async fn delete_access_token(&self, token: &str) -> Result<()> {
        Self::delete_access_token(self, token).await
    }

    async fn delete_device_tokens(&self, user_id: &UserId, device_id: &DeviceId) -> Result<()> {
        Self::delete_device_tokens(self, user_id, device_id).await
    }

    async fn create_refresh_token(&self, token: RefreshToken) -> Result<()> {
        Self::create_refresh_token(self, token).await
    }

    async fn get_refresh_token(&self, token: &str) -> Result<Option<RefreshToken>> {
        Self::get_refresh_token(self, token).await
    }

    async fn newest_of_refresh_line(&self, line: &str) -> Result<Option<RefreshToken>> {
        Self::newest_of_refresh_line(self, line).await
    }

    async fn rotate_refresh_token(
        &self,
        source: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
    ) -> Result<RefreshRotation> {
        Self::rotate_refresh_token(self, source, new_access, new_refresh, access_lifetime_ms).await
    }

    async fn rotate_admin_refresh_token(
        &self,
        source: &str,
        client_id: &str,
        new_access: &str,
        new_refresh: &str,
        access_lifetime_ms: i64,
        trusted_clients: &[String],
    ) -> Result<RefreshRotation> {
        Self::rotate_admin_refresh_token(
            self,
            source,
            client_id,
            new_access,
            new_refresh,
            access_lifetime_ms,
            trusted_clients,
        )
        .await
    }

    async fn access_token_for_refresh_token(
        &self,
        refresh_token: &str,
    ) -> Result<Option<AccessToken>> {
        Self::access_token_for_refresh_token(self, refresh_token).await
    }

    async fn revoke_refresh_token_predecessor(&self, refresh_token: &str) -> Result<Vec<String>> {
        Self::revoke_refresh_token_predecessor(self, refresh_token).await
    }
}
