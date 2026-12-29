//! Application services: registrations, namespaces and the checks the rest of the server
//! needs (who owns a user ID, which rooms an appservice cares about).

pub(crate) mod in_rooms;

use std::sync::Arc;

use asaroton_store::{Membership, StoredEvent};
use ruma::{
    OwnedUserId, RoomId, UserId,
    events::{StateEventType, TimelineEventType},
};
use serde::Deserialize;

use crate::{Error, Result, Services, rooms::timeline::membership_of};

/// A registration file (`id`, tokens, `url`, `sender_localpart`, `namespaces`).
#[derive(Debug, Clone, Deserialize)]
pub struct Registration {
    pub id: String,
    #[serde(default)]
    pub url: Option<String>,
    pub as_token: String,
    pub hs_token: String,
    pub sender_localpart: String,
    #[serde(default)]
    pub namespaces: Namespaces,
    #[serde(default)]
    pub rate_limited: Option<bool>,
    /// Receive typing, receipts and presence (`ephemeral` in transactions).
    #[serde(default)]
    pub receive_ephemeral: Option<bool>,
    #[serde(default)]
    pub protocols: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct Namespaces {
    #[serde(default)]
    pub users: Vec<NamespaceEntry>,
    #[serde(default)]
    pub aliases: Vec<NamespaceEntry>,
    #[serde(default)]
    pub rooms: Vec<NamespaceEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NamespaceEntry {
    #[serde(default)]
    pub exclusive: bool,
    pub regex: String,
}

/// A compiled namespace.
#[derive(Debug, Clone)]
pub struct Namespace {
    pub exclusive: bool,
    pub regex: regex::Regex,
}

impl Namespace {
    fn compile(e: &NamespaceEntry) -> Result<Self> {
        let regex = regex::Regex::new(&format!("^(?:{})$", e.regex))
            .map_err(|err| Error::internal(format!("appservice namespace regex: {err}")))?;
        Ok(Self {
            exclusive: e.exclusive,
            regex,
        })
    }
}

/// A loaded application service.
#[derive(Debug)]
pub struct Appservice {
    pub id: String,
    pub url: Option<String>,
    pub as_token: String,
    pub hs_token: String,
    pub sender: OwnedUserId,
    pub users: Vec<Namespace>,
    pub aliases: Vec<Namespace>,
    pub rooms: Vec<Namespace>,
    pub rate_limited: bool,
    pub receive_ephemeral: bool,
    pub protocols: Vec<String>,
}

impl Appservice {
    /// The user namespaces that `user` is in. They are about this server's users only, whoever
    /// else their expressions match.
    fn namespaces_of(&self, user: &UserId) -> impl Iterator<Item = &Namespace> {
        let ours = user.server_name() == self.sender.server_name();
        self.users
            .iter()
            .filter(move |n| ours && n.regex.is_match(user.as_str()))
    }

    /// Whether the appservice may act as `user` (its sender, or a user in its namespaces).
    pub fn controls_user(&self, user: &UserId) -> bool {
        user == self.sender || self.namespaces_of(user).next().is_some()
    }

    /// Whether the rate limits count what the appservice does as `user`. They never count what
    /// it does as itself.
    pub fn is_rate_limited(&self, user: &UserId) -> bool {
        self.rate_limited && user != self.sender
    }

    /// Whether `user` is the appservice's sender or in one of its exclusive user namespaces.
    pub fn owns_user(&self, user: &UserId) -> bool {
        user == self.sender || self.namespaces_of(user).any(|n| n.exclusive)
    }

    pub fn matches_alias(&self, alias: &str) -> bool {
        self.aliases.iter().any(|n| n.regex.is_match(alias))
    }

    pub fn owns_alias(&self, alias: &str) -> bool {
        self.aliases
            .iter()
            .any(|n| n.exclusive && n.regex.is_match(alias))
    }

    /// The name on this server for one of the networks that the appservice bridges: the
    /// `instance_id` in `/thirdparty/protocols`, and `third_party_instance_id` in `/publicRooms`.
    pub fn instance_id(&self, network: &str) -> String {
        format!("{}|{network}", self.id)
    }

    /// The network that [`Self::instance_id`] is of, when it is one of this appservice.
    pub fn network_of_instance<'a>(&self, instance: &'a str) -> Option<&'a str> {
        instance.strip_prefix(self.id.as_str())?.strip_prefix('|')
    }

    pub fn matches_room(&self, room_id: &RoomId) -> bool {
        self.rooms
            .iter()
            .any(|n| n.regex.is_match(room_id.as_str()))
    }
}

/// All configured appservices.
#[derive(Debug, Default)]
pub struct AppserviceRegistry {
    list: Vec<Arc<Appservice>>,
}

impl AppserviceRegistry {
    pub fn new(regs: &[Registration], server_name: &ruma::ServerName) -> Result<Self> {
        let mut list = Vec::new();
        for (n, r) in regs.iter().enumerate() {
            // Who sends a request is told by its token, so one that two have, or that is empty,
            // would let one act as the other.
            let twice = |other: &&Registration| other.id == r.id || other.as_token == r.as_token;
            if let Some(other) = regs[..n].iter().find(twice) {
                return Err(Error::internal(format!(
                    "the appservices {} and {} have the same id or as_token",
                    other.id, r.id
                )));
            }
            let url = r.url.clone().filter(|u| !u.is_empty());
            // The hs_token is what this server shows to the appservice, if it has an address.
            if r.as_token.is_empty() || (url.is_some() && r.hs_token.is_empty()) {
                return Err(Error::internal(format!(
                    "the appservice {} has an empty token",
                    r.id
                )));
            }
            let sender = OwnedUserId::try_from(format!("@{}:{server_name}", r.sender_localpart))
                .map_err(|e| Error::internal(format!("appservice sender: {e}")))?;
            let compile = |v: &[NamespaceEntry]| -> Result<Vec<Namespace>> {
                v.iter().map(Namespace::compile).collect()
            };
            list.push(Arc::new(Appservice {
                id: r.id.clone(),
                url,
                as_token: r.as_token.clone(),
                hs_token: r.hs_token.clone(),
                sender,
                users: compile(&r.namespaces.users)?,
                aliases: compile(&r.namespaces.aliases)?,
                rooms: compile(&r.namespaces.rooms)?,
                rate_limited: r.rate_limited.unwrap_or(true),
                receive_ephemeral: r.receive_ephemeral.unwrap_or(false),
                protocols: r.protocols.clone().unwrap_or_default(),
            }));
        }
        Ok(Self { list })
    }

    pub fn all(&self) -> &[Arc<Appservice>] {
        &self.list
    }

    pub fn by_id(&self, id: &str) -> Option<Arc<Appservice>> {
        self.list.iter().find(|a| a.id == id).cloned()
    }

    pub fn by_token(&self, token: &str) -> Option<Arc<Appservice>> {
        let same = asaroton_auth::token::same_secret;
        self.list.iter().find(|a| same(&a.as_token, token)).cloned()
    }

    /// The appservice that reserves `user` as its sender or through an exclusive namespace.
    pub fn exclusive_owner_of_user(&self, user: &UserId) -> Option<Arc<Appservice>> {
        self.list.iter().find(|a| a.owns_user(user)).cloned()
    }

    /// Whether `appservice` may make `user`: one that is in its namespaces, and not in what
    /// another application service has to itself.
    pub fn may_make_user(&self, user: &UserId, appservice: &Appservice) -> bool {
        appservice.owns_user(user)
            || (appservice.controls_user(user) && self.exclusive_owner_of_user(user).is_none())
    }

    /// Whether `alias` is in an exclusive namespace of another application service than
    /// `appservice` (`None`: an ordinary user). Then only that one makes and deletes it.
    pub fn alias_is_reserved(&self, alias: &str, appservice: Option<&Appservice>) -> bool {
        !appservice.is_some_and(|a| a.owns_alias(alias))
            && self.list.iter().any(|a| a.owns_alias(alias))
    }

    /// Check that `appservice`, or an ordinary user when it is `None`, may make `alias`: not
    /// one that is reserved, and a service only one that is in its own namespaces.
    pub fn check_new_alias(&self, alias: &str, appservice: Option<&Appservice>) -> Result<()> {
        if self.alias_is_reserved(alias, appservice) {
            return Err(reserved_alias());
        }
        if appservice.is_some_and(|a| !a.matches_alias(alias)) {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Exclusive,
                http::StatusCode::BAD_REQUEST,
                "Room alias is not in the appservice's namespace.",
            ));
        }
        Ok(())
    }
}

/// The answer to who may not touch an alias ([`AppserviceRegistry::alias_is_reserved`]).
pub fn reserved_alias() -> Error {
    Error::matrix(
        ruma::api::error::ErrorKind::Exclusive,
        http::StatusCode::BAD_REQUEST,
        "An application service controls this room alias.",
    )
}

/// What makes an appservice interested in a room.
#[derive(Debug)]
pub struct RoomInterest {
    /// Its ID or one of its aliases, and so in everything that happens there.
    in_all: bool,
    /// Which of its users is in it.
    users: in_rooms::InRoom,
    /// The memberships of all of its users, ended ones too, once an event needed them.
    members: Option<Vec<Membership>>,
}

impl RoomInterest {
    /// Whether the appservice is interested in what happens in the room now.
    pub fn now(&self) -> bool {
        self.in_all || self.users.one.is_some()
    }
}

/// Whether a user with this membership makes its appservice interested in the room.
fn is_in(membership: &str) -> bool {
    matches!(membership, "join" | "invite")
}

impl Services {
    /// What makes an appservice interested in a room: a room namespace match, an alias match, or
    /// the members (joined or invited) it controls.
    pub async fn appservice_interest(
        &self,
        appservice: &Appservice,
        room_id: &RoomId,
    ) -> Result<RoomInterest> {
        let mut in_all = appservice.matches_room(room_id);
        if !in_all && !appservice.aliases.is_empty() {
            let aliases = self.store.aliases_for_room(room_id).await?;
            in_all = aliases
                .iter()
                .any(|a| appservice.matches_alias(a.alias.as_str()));
        }
        let mut users = in_rooms::InRoom::default();
        if !in_all {
            users = self.appservice_users_in(appservice, room_id).await?;
        }
        Ok(RoomInterest {
            in_all,
            users,
            members: None,
        })
    }

    /// Whether an appservice is interested in an event of a room. Its users count as they were
    /// in the room when the event was sent: the event can have waited, and the last of them can
    /// be gone by now. An event about one of them it always gets, so also the one that ends its
    /// interest.
    pub async fn appservice_interested_in_event(
        &self,
        appservice: &Appservice,
        interest: &mut RoomInterest,
        event: &StoredEvent,
    ) -> Result<bool> {
        if interest.in_all {
            return Ok(true);
        }
        if event.pdu.event_type() == &TimelineEventType::RoomMember
            && event
                .pdu
                .state_key()
                .and_then(|user| <&UserId>::try_from(user).ok())
                .is_some_and(|user| appservice.controls_user(user))
        {
            return Ok(true);
        }
        let at = event.stream_ordering;
        if (interest.users.one.as_ref()).is_some_and(|(_, since)| *since <= at) {
            return Ok(true);
        }
        if interest.users.changed <= at {
            return Ok(false);
        }
        // Some membership is newer than the event.
        let members = if let Some(members) = &interest.members {
            members
        } else {
            let (room_id, server) = (event.pdu.room_id(), &self.config.server_name);
            let mut members = self.store.memberships_of_server(room_id, server).await?;
            members.retain(|m| appservice.controls_user(&m.user_id));
            interest.members.insert(members)
        };
        let (same, changed): (Vec<_>, Vec<_>) =
            members.iter().partition(|m| m.stream_ordering <= at);
        if same.iter().any(|m| is_in(m.membership.as_str())) {
            return Ok(true);
        }
        if changed.is_empty() {
            return Ok(false);
        }
        // What the others were at the time, the room's state at the event tells.
        let group = if event.pdu.is_state() {
            let before = self.store.state_group_before(event.event_id()).await?;
            before.or(event.state_group)
        } else {
            event.state_group
        };
        let Some(group) = group else {
            return Ok(false);
        };
        let keys: Vec<_> = changed
            .iter()
            .map(|m| (StateEventType::RoomMember, m.user_id.to_string()))
            .collect();
        let state = self.store.state_at_group_filtered(group, &keys).await?;
        let ids: Vec<_> = state.into_iter().map(|entry| entry.event_id).collect();
        let members = self.store.get_events(&ids).await?;
        Ok(members.iter().any(|m| is_in(&membership_of(m))))
    }

    /// Make sure a user an appservice acts as exists (created on first use, no password), and
    /// return the account. An appservice may act as every user in its namespaces, but in what
    /// another one has to itself it makes no users.
    pub async fn ensure_appservice_user(
        &self,
        appservice: &Appservice,
        user: &UserId,
    ) -> Result<asaroton_store::User> {
        if !self.is_local(user) {
            return Err(Error::forbidden("User is not on this server."));
        }
        if !appservice.controls_user(user) {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Exclusive,
                http::StatusCode::FORBIDDEN,
                "User is not in the appservice's namespace.",
            ));
        }
        if let Some(account) = self.store.get_user(user).await? {
            if account.is_servers_own() {
                return Err(Error::matrix(
                    ruma::api::error::ErrorKind::Exclusive,
                    http::StatusCode::FORBIDDEN,
                    "The server uses this account itself.",
                ));
            }
            return Ok(account);
        }
        if !self.appservices.may_make_user(user, appservice) {
            return Err(Error::matrix(
                ruma::api::error::ErrorKind::Exclusive,
                http::StatusCode::FORBIDDEN,
                "Another application service controls this Matrix user ID.",
            ));
        }
        // Among its own users the case may tell them apart.
        for other in self.store.users_in_any_case(user).await? {
            let other = self.store.get_user(&other).await?;
            if other.is_some_and(|o| o.appservice_id.as_deref() != Some(appservice.id.as_str())) {
                return Err(Error::user_in_use());
            }
        }
        let created = self
            .store
            .create_user(asaroton_store::NewUser {
                user_id: user.to_owned(),
                password_hash: None,
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: Some(appservice.id.clone()),
            })
            .await;
        // Another request that needs the user can have been first.
        if matches!(created, Err(asaroton_store::Error::AlreadyExists(_)))
            && let Some(account) = self.store.get_user(user).await?
        {
            return Ok(account);
        }
        Ok(created?)
    }

    /// The account of one of this server's users. When there is no such account yet, the
    /// appservice that has the user in its namespace is asked for it.
    pub async fn local_account(&self, user: &UserId) -> Result<Option<asaroton_store::User>> {
        let found = self.store.get_user(user).await?;
        if found.is_none() && self.query_appservice_user(user).await.unwrap_or(false) {
            return Ok(self.store.get_user(user).await?);
        }
        Ok(found)
    }

    /// Refuse an invitation for a user of this server that does not exist or whose account is
    /// deactivated, as `receive_invite` does with those of other servers. An appservice that is
    /// asked for the user answers in its own time, so no room may be locked meanwhile.
    pub(crate) async fn check_invitee(&self, invitee: &UserId) -> Result<()> {
        if self.is_local(invitee)
            && self
                .local_account(invitee)
                .await?
                .is_none_or(|account| account.is_deactivated)
        {
            return Err(Error::not_found("Invitee does not exist."));
        }
        Ok(())
    }

    /// Ask the appservices that may make `user` whether it exists; the appservice is expected
    /// to register it during the query. An appservice's own user is there by its registration,
    /// without a question.
    ///
    /// The failure of one is the answer only when the user is in a namespace that it has to
    /// itself, so that no other can know. Otherwise the next one is asked.
    pub async fn query_appservice_user(&self, user: &UserId) -> Result<bool> {
        for a in self.appservices.all() {
            if a.sender == user {
                self.ensure_appservice_user(a, user).await?;
                return Ok(true);
            }
        }
        for a in self.appservices.all() {
            if a.url.is_none() || !self.appservices.may_make_user(user, a) {
                continue;
            }
            match self.federation().appservice_query_user(&a.id, user).await {
                Ok(true) => return Ok(true),
                Err(error) if a.owns_user(user) => return Err(error),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(appservice = %a.id, %user, %error, "the question for a user failed");
                }
            }
        }
        Ok(false)
    }

    /// One of this server's aliases. When there is no such alias yet, the appservice that has it
    /// in its namespace is asked for it.
    pub async fn local_alias(
        &self,
        alias: &ruma::RoomAliasId,
    ) -> Result<Option<asaroton_store::RoomAlias>> {
        let found = self.store.get_alias(alias).await?;
        if found.is_none() && self.query_appservice_alias(alias).await? {
            return Ok(self.store.get_alias(alias).await?);
        }
        Ok(found)
    }

    /// Ask the appservices that may make an alias for it; they create it during the query. The
    /// failure of one counts as in [`Self::query_appservice_user`].
    async fn query_appservice_alias(&self, alias: &ruma::RoomAliasId) -> Result<bool> {
        for a in self.appservices.all() {
            let may_make = self.appservices.check_new_alias(alias.as_str(), Some(a));
            if a.url.is_none() || may_make.is_err() {
                continue;
            }
            match self.federation().appservice_query_alias(&a.id, alias).await {
                Ok(true) => return Ok(true),
                Err(error) if a.owns_alias(alias.as_str()) => return Err(error),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(appservice = %a.id, %alias, %error, "the question for an alias failed");
                }
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sender_is_reserved_outside_the_exclusive_namespace() {
        let registration: Registration = serde_json::from_value(serde_json::json!({
            "id": "bridge", "as_token": "as", "hs_token": "hs", "sender_localpart": "bridge",
            "namespaces": {"users": [
                {"exclusive": true, "regex": "@bridged_.*:example[.]org"},
                {"exclusive": false, "regex": "@shared:example[.]org"}
            ]}
        }))
        .unwrap();
        let registry =
            AppserviceRegistry::new(&[registration], ruma::server_name!("example.org")).unwrap();
        let reserved = |id| registry.exclusive_owner_of_user(id).is_some();
        assert!(reserved(ruma::user_id!("@bridge:example.org")));
        assert!(reserved(ruma::user_id!("@bridged_alice:example.org")));
        assert!(!reserved(ruma::user_id!("@shared:example.org")));
        assert!(!reserved(ruma::user_id!("@bridge:example.com")));
    }

    #[test]
    fn a_namespace_is_about_the_users_of_this_server() {
        let registration: Registration = serde_json::from_value(serde_json::json!({
            "id": "bridge", "as_token": "as", "hs_token": "hs", "sender_localpart": "bridge",
            "namespaces": {"users": [{"exclusive": true, "regex": "@bridged_.*"}]}
        }))
        .unwrap();
        let registry =
            AppserviceRegistry::new(&[registration], ruma::server_name!("example.org")).unwrap();
        let bridge = registry.by_id("bridge").unwrap();
        for (user, its_own) in [
            (ruma::user_id!("@bridged_a:example.org"), true),
            (ruma::user_id!("@bridged_a:example.com"), false),
            (ruma::user_id!("@bridged_a:example.org:8448"), false),
            (ruma::user_id!("@other:example.org"), false),
        ] {
            assert_eq!(bridge.controls_user(user), its_own, "{user}");
            assert_eq!(bridge.owns_user(user), its_own, "{user}");
        }
    }

    #[test]
    fn a_token_belongs_to_one_appservice() {
        let registry = |of: &[(&str, &str)]| {
            let registration = |(id, token): &(&str, &str)| -> Registration {
                serde_json::from_value(serde_json::json!({
                    "id": id, "as_token": token, "hs_token": "", "sender_localpart": id
                }))
                .unwrap()
            };
            let all: Vec<_> = of.iter().map(registration).collect();
            AppserviceRegistry::new(&all, ruma::server_name!("example.org"))
        };
        let two = registry(&[("a", "one"), ("b", "two")]).unwrap();
        assert_eq!(two.by_token("two").unwrap().id, "b");
        assert!(two.by_token("tw").is_none() && two.by_token("").is_none());
        for wrong in [
            &[("a", "one"), ("b", "one")][..],
            &[("a", "one"), ("a", "two")],
            &[("a", "")],
        ] {
            assert!(registry(wrong).is_err(), "{wrong:?}");
        }
        // With an address it needs an hs_token too.
        let called = serde_json::json!({
            "id": "a", "as_token": "one", "hs_token": "", "sender_localpart": "a",
            "url": "http://localhost:1"
        });
        let called: Registration = serde_json::from_value(called).unwrap();
        assert!(AppserviceRegistry::new(&[called], ruma::server_name!("example.org")).is_err());
    }

    #[test]
    fn an_exclusive_user_is_made_by_its_owner_only() {
        let registration = |id: &str, users: serde_json::Value| -> Registration {
            serde_json::from_value(serde_json::json!({
                "id": id, "as_token": id, "hs_token": id, "sender_localpart": id,
                "namespaces": {"users": users}
            }))
            .unwrap()
        };
        let registry = AppserviceRegistry::new(
            &[
                registration(
                    "bridge",
                    serde_json::json!([
                        {"exclusive": true, "regex": "@bridged_.*"},
                        {"exclusive": false, "regex": "@shared_.*"}
                    ]),
                ),
                registration(
                    "helper",
                    serde_json::json!([{"exclusive": false, "regex": "@.*"}]),
                ),
            ],
            ruma::server_name!("example.org"),
        )
        .unwrap();
        for (localpart, bridge, helper) in [
            ("bridged_a", true, false),
            ("bridge", true, false),
            ("shared_a", true, true),
            ("helper", false, true),
            ("other", false, true),
        ] {
            let user = UserId::parse(format!("@{localpart}:example.org")).unwrap();
            for (id, may) in [("bridge", bridge), ("helper", helper)] {
                let appservice = registry.by_id(id).unwrap();
                assert_eq!(
                    registry.may_make_user(&user, &appservice),
                    may,
                    "{localpart} {id}"
                );
            }
        }
    }

    #[test]
    fn an_exclusive_alias_is_made_by_its_owner_only() {
        let registration = |id: &str, aliases: serde_json::Value| -> Registration {
            serde_json::from_value(serde_json::json!({
                "id": id, "as_token": id, "hs_token": id, "sender_localpart": id,
                "namespaces": {"aliases": aliases}
            }))
            .unwrap()
        };
        let registry = AppserviceRegistry::new(
            &[
                registration(
                    "bridge",
                    serde_json::json!([
                        {"exclusive": true, "regex": "#bridged_.*"},
                        {"exclusive": false, "regex": "#shared_.*"}
                    ]),
                ),
                registration(
                    "logger",
                    serde_json::json!([{"exclusive": false, "regex": "#.*"}]),
                ),
                registration("bot", serde_json::json!([])),
            ],
            ruma::server_name!("example.org"),
        )
        .unwrap();
        let may_make = |alias, who: Option<&str>| {
            let appservice = who.map(|id| registry.by_id(id).unwrap());
            registry
                .check_new_alias(alias, appservice.as_deref())
                .is_ok()
        };
        for (alias, makers) in [
            ("#bridged_a:example.org", [false, true, false, false]),
            ("#shared_a:example.org", [true, true, true, false]),
            ("#other:example.org", [true, false, true, false]),
        ] {
            for (who, may) in [None, Some("bridge"), Some("logger"), Some("bot")]
                .into_iter()
                .zip(makers)
            {
                assert_eq!(may_make(alias, who), may, "{alias} {who:?}");
            }
        }
    }
}
