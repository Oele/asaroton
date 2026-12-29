//! Rows shared by the PostgreSQL and SQLite account and session queries.

use ruma::{OwnedDeviceId, OwnedUserId, UserId};

use crate::{
    AccessToken, Device, Erasure, Error, OauthDevice, Result, StreamOrdering, TokenGrant, Ts,
    UnfinishedDeparture, UnfinishedProfile, User,
};

#[derive(sqlx::FromRow)]
pub(crate) struct UserRow {
    user_id: String,
    display_name: Option<String>,
    avatar_url: Option<String>,
    is_admin: bool,
    is_guest: bool,
    is_deactivated: bool,
    is_locked: bool,
    is_suspended: bool,
    appservice_id: Option<String>,
    created_ts: i64,
    credential_version: i64,
    profile_fields: serde_json::Value,
}

impl TryFrom<UserRow> for User {
    type Error = Error;
    fn try_from(r: UserRow) -> Result<Self> {
        Ok(User {
            user_id: OwnedUserId::try_from(r.user_id).map_err(|e| Error::Corrupt(e.to_string()))?,
            display_name: r.display_name,
            avatar_url: r.avatar_url,
            is_admin: r.is_admin,
            is_guest: r.is_guest,
            is_deactivated: r.is_deactivated,
            is_locked: r.is_locked,
            is_suspended: r.is_suspended,
            appservice_id: r.appservice_id,
            created_ts: r.created_ts,
            credential_version: r.credential_version,
            profile_fields: match r.profile_fields {
                serde_json::Value::Object(m) => m,
                _ => serde_json::Map::new(),
            },
        })
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct DeviceRow {
    user_id: String,
    device_id: String,
    display_name: Option<String>,
    created_ts: i64,
    last_seen_ts: Option<i64>,
    last_seen_ip: Option<String>,
    last_seen_user_agent: Option<String>,
}

impl TryFrom<DeviceRow> for Device {
    type Error = Error;
    fn try_from(r: DeviceRow) -> Result<Self> {
        Ok(Device {
            user_id: OwnedUserId::try_from(r.user_id).map_err(|e| Error::Corrupt(e.to_string()))?,
            device_id: OwnedDeviceId::from(r.device_id),
            display_name: r.display_name,
            created_ts: r.created_ts,
            last_seen_ts: r.last_seen_ts,
            last_seen_ip: r.last_seen_ip,
            last_seen_user_agent: r.last_seen_user_agent,
        })
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct OauthDeviceRow {
    #[sqlx(flatten)]
    device: DeviceRow,
    oauth_client_id: Option<String>,
    dehydrated: bool,
}

impl TryFrom<OauthDeviceRow> for OauthDevice {
    type Error = Error;
    fn try_from(r: OauthDeviceRow) -> Result<Self> {
        Ok(OauthDevice {
            device: r.device.try_into()?,
            client_id: r.oauth_client_id,
            dehydrated: r.dehydrated,
        })
    }
}

impl TokenGrant {
    pub(crate) fn from_columns(
        client_id: Option<String>,
        scope: Option<String>,
        legacy: bool,
    ) -> Result<Self> {
        match (client_id, scope, legacy) {
            (None, None, false) => Ok(Self::Classic),
            (None, None, true) => Ok(Self::LegacyOauth),
            (Some(client_id), Some(scope), false) => Ok(Self::Oauth { client_id, scope }),
            _ => Err(Error::Corrupt("inconsistent OAuth token grant".into())),
        }
    }

    pub(crate) fn columns(&self) -> (Option<&str>, Option<&str>, bool) {
        match self {
            Self::Classic => (None, None, false),
            Self::LegacyOauth => (None, None, true),
            Self::Oauth { client_id, scope } => (Some(client_id), Some(scope), false),
        }
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct TokenRow {
    token: String,
    user_id: String,
    device_id: Option<String>,
    created_ts: i64,
    expires_ts: Option<i64>,
    refresh_token: Option<String>,
    puppets_user_id: Option<String>,
    oauth_client_id: Option<String>,
    oauth_scope: Option<String>,
    legacy_oauth: bool,
}

impl TryFrom<TokenRow> for AccessToken {
    type Error = Error;
    fn try_from(r: TokenRow) -> Result<Self> {
        Ok(AccessToken {
            grant: TokenGrant::from_columns(r.oauth_client_id, r.oauth_scope, r.legacy_oauth)?,
            token: r.token,
            user_id: OwnedUserId::try_from(r.user_id).map_err(|e| Error::Corrupt(e.to_string()))?,
            device_id: r.device_id.map(OwnedDeviceId::from),
            created_ts: r.created_ts,
            expires_ts: r.expires_ts,
            refresh_token: r.refresh_token,
            puppets_user_id: r
                .puppets_user_id
                .map(OwnedUserId::try_from)
                .transpose()
                .map_err(|e| Error::Corrupt(e.to_string()))?,
        })
    }
}

/// What is read of the name of a user or a device: the first [`crate::MAX_DISPLAY_NAME_CHARS`]
/// characters. One that was stored before there was a limit can be longer.
macro_rules! name_sql {
    ($name:literal) => {
        concat!("substr(", $name, ", 1, 512)")
    };
}
/// The same of the address of a picture: nothing when it is over [`crate::MAX_AVATAR_URL_BYTES`],
/// as half an address leads nowhere.
macro_rules! avatar_sql {
    ($url:literal) => {
        concat!(
            "CASE WHEN octet_length(",
            $url,
            ") <= 1024 THEN ",
            $url,
            " END"
        )
    };
}
pub(crate) use {avatar_sql, name_sql};

pub(crate) const USER_COLUMNS: &str = concat!(
    "user_id, ",
    name_sql!("display_name"),
    " AS display_name, ",
    avatar_sql!("avatar_url"),
    " AS avatar_url, is_admin, is_guest, is_deactivated, is_locked, is_suspended, appservice_id, created_ts, credential_version, profile_fields"
);
pub(crate) const DEVICE_COLUMNS: &str = concat!(
    "user_id, device_id, ",
    name_sql!("display_name"),
    " AS display_name, created_ts, last_seen_ts, last_seen_ip, last_seen_user_agent"
);
pub(crate) const TOKEN_COLUMNS: &str = "token, user_id, device_id, created_ts, expires_ts, refresh_token, puppets_user_id, oauth_client_id, oauth_scope, legacy_oauth";

/// Whether an event `e` was sent before the erasure `x`, as the service has it for what it reads
/// (`Moment::is_before`).
pub(crate) const SENT_BEFORE_ERASURE: &str =
    "e.stream_ordering <= x.at AND (e.stream_ordering >= 0 OR e.origin_server_ts <= x.ts)";

/// Rows of `erased_users`: the account, the position and the time.
pub(crate) fn erasures(rows: Vec<(String, StreamOrdering, Ts)>) -> Vec<Erasure> {
    rows.into_iter()
        .filter_map(|(id, at, ts)| match OwnedUserId::try_from(id) {
            Ok(user_id) => Some(Erasure { user_id, at, ts }),
            Err(e) => {
                tracing::warn!(error = %e, "skipping corrupt user ID in erased_users");
                None
            }
        })
        .collect()
}

/// A row of `unfinished_departures`: user, erase, since when.
pub(crate) fn decode_departure(
    (user, erase, since_ts): (String, bool, Ts),
) -> Result<UnfinishedDeparture> {
    Ok(UnfinishedDeparture {
        user_id: OwnedUserId::try_from(user)
            .map_err(|e| Error::Corrupt(format!("unfinished_departures.user_id: {e}")))?,
        erase,
        since_ts,
    })
}

/// A row of `unfinished_profiles`: user, where the events were, number, since when.
pub(crate) fn decode_unfinished_profile(
    (user, events_at, change_no, since_ts): (String, StreamOrdering, i64, Ts),
) -> Result<UnfinishedProfile> {
    Ok(UnfinishedProfile {
        user_id: OwnedUserId::try_from(user)
            .map_err(|e| Error::Corrupt(format!("unfinished_profiles.user_id: {e}")))?,
        events_at,
        change_no,
        since_ts,
    })
}

/// The IDs among `found` that differ from `user` in the case of ASCII letters at most, whatever
/// else a database takes for equal.
pub(crate) fn same_but_for_case(found: Vec<String>, user: &UserId) -> Result<Vec<OwnedUserId>> {
    (found.into_iter())
        .filter(|id| id.eq_ignore_ascii_case(user.as_str()))
        .map(|id| OwnedUserId::try_from(id).map_err(|e| Error::Corrupt(e.to_string())))
        .collect()
}

/// The same for email addresses, each with whose it is. The one that is `address` is first.
pub(crate) fn emails_same_but_for_case(
    mut found: Vec<(String, String)>,
    address: &str,
) -> Result<Vec<(String, OwnedUserId)>> {
    found.retain(|(stored, _)| stored.eq_ignore_ascii_case(address));
    found.sort_unstable_by(|(a, _), (b, _)| (a != address, a).cmp(&(b != address, b)));
    (found.into_iter())
        .map(|(stored, user)| {
            let user = OwnedUserId::try_from(user).map_err(|e| Error::Corrupt(e.to_string()))?;
            Ok((stored, user))
        })
        .collect()
}

#[test]
fn what_is_read_of_a_profile_is_what_it_can_have() {
    use crate::{MAX_AVATAR_URL_BYTES, MAX_DISPLAY_NAME_CHARS};
    let name = format!("substr(n, 1, {MAX_DISPLAY_NAME_CHARS})");
    assert_eq!(name_sql!("n"), name);
    let avatar = format!("CASE WHEN octet_length(a) <= {MAX_AVATAR_URL_BYTES} THEN a END");
    assert_eq!(avatar_sql!("a"), avatar);
}
