//! The endpoints at which another server hands us a membership event (`send_join`,
//! `send_leave`) against a real store: an event that passes its own auth events but fails
//! against the room's current state is refused, and goes to no other server (tracker #439).

use std::sync::Arc;

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_service::{
    Services,
    account::Registration,
    announcements::AnnouncementConfig,
    config::{LegacyMedia, RateLimits, SearchSettings},
    rooms::{LocalEvent, create::CreateRoomRequest, membership::OtherMembership},
};
use asaroton_store::{OutboxKind, PostgresStore, RemoteVerifyKey, now_ts};
use ruma::{
    CanonicalJsonObject, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId,
    RoomVersionId, ServerName, UInt, UserId,
    api::client::room::create_room::v3::RoomPreset,
    events::{TimelineEventType, room::member::MembershipState},
    owned_server_name, user_id,
};
use serde_json::{Value, json};

use super::ids_from;
use crate::{Federation, FederationConfig};

const VERSION: RoomVersionId = RoomVersionId::V12;

fn config() -> asaroton_service::Config {
    asaroton_service::Config {
        server_name: owned_server_name!("resident.test"),
        default_room_version: VERSION,
        registration_enabled: false,
        oauth_admin_clients: Vec::new(),
        registration_shared_secret: None,
        registration_requires_token: false,
        registration_requires_email: false,
        registration_terms: None,
        account_validity: None,
        minimum_password_length: 0,
        allow_guests: false,
        federation_disabled: false,
        allowed_servers: None,
        federation_whitelist_endpoint_enabled: false,
        trusted_key_servers: Vec::new(),
        rate_limits: RateLimits::default(),
        admins: Vec::new(),
        public_base_url: "https://resident.test".into(),
        well_known_server: None,
        software_version: "test".into(),
        media_dir: "/nonexistent/asaroton-resident-tests".into(),
        url_previews: false,
        request_log_client_address: false,
        remote_media_cache_max_bytes: None,
        legacy_media: LegacyMedia::Off,
        server_notices: None,
        server_announcements: AnnouncementConfig::default(),
        appservices: Vec::new(),
        mas: None,
        search: SearchSettings {
            mode: asaroton_store::SearchMode::Word,
            min_length: 3,
        },
        rtc: None,
        email: None,
    }
}

/// Another server, whose signing key we hold already (no key is fetched over the network).
struct Remote {
    name: OwnedServerName,
    key: SigningKey,
}

impl Remote {
    async fn new(services: &Services, name: &str) -> Self {
        let name = OwnedServerName::try_from(name).unwrap();
        let key = SigningKey::generate("t").unwrap();
        services
            .store
            .store_remote_verify_keys(vec![RemoteVerifyKey {
                server_name: name.clone(),
                key_id: key.key_id().clone(),
                verify_key_b64: key.public_key_base64(),
                valid_until_ts: now_ts() + 86_400_000,
                expired_ts: None,
                fetched_ts: now_ts(),
                fetched_from: name.clone(),
                key_json: "{}".into(),
            }])
            .await
            .unwrap();
        Self { name, key }
    }

    /// The membership event this server makes from a template we gave it (`make_join`,
    /// `make_leave`), signed: its ID and its federation form.
    fn sign(&self, template: &Value, membership: &str) -> (OwnedEventId, CanonicalJsonObject) {
        let rules = room_version::rules(&VERSION).unwrap();
        let user = OwnedUserId::try_from(template["sender"].as_str().unwrap()).unwrap();
        let pdu = PduBuilder::new(user.clone(), TimelineEventType::RoomMember)
            .room_id(OwnedRoomId::try_from(template["room_id"].as_str().unwrap()).unwrap())
            .state_key(user.as_str())
            .content(&json!({ "membership": membership }))
            .unwrap()
            .depth(UInt::try_from(template["depth"].as_u64().unwrap()).unwrap())
            .prev_events(ids_from(template.get("prev_events")))
            .auth_events(ids_from(template.get("auth_events")))
            .build(&rules, &self.key, &self.name)
            .unwrap();
        (pdu.event_id().to_owned(), pdu.to_federation_json())
    }
}

async fn invite(services: &Services, room_id: &RoomId, inviter: &UserId, invitee: &UserId) {
    // Built here rather than through `invite_user`, which would ask the invitee's server to
    // sign it: the auth rules do not need that signature.
    services
        .send_local_event(
            LocalEvent::new(
                room_id.to_owned(),
                inviter.to_owned(),
                TimelineEventType::RoomMember,
            )
            .state_key(invitee.as_str())
            .content(&json!({ "membership": "invite" }))
            .unwrap(),
        )
        .await
        .unwrap();
}

async fn join_template(fed: &Federation, room_id: &RoomId, user: &UserId) -> Value {
    fed.make_join(user.server_name(), room_id, user, &[VERSION])
        .await
        .unwrap()
        .1
}

async fn membership(services: &Services, room_id: &RoomId, user: &UserId) -> MembershipState {
    services
        .store
        .get_membership(room_id, user)
        .await
        .unwrap()
        .unwrap()
        .membership
}

/// The events queued for `server`.
async fn queued(services: &Services, server: &ServerName) -> Vec<OwnedEventId> {
    services
        .store
        .outbox_for(server, 1000, 1000, &[])
        .await
        .unwrap()
        .into_iter()
        .filter_map(|item| match item.kind {
            OutboxKind::Pdu(id) => Some(id),
            OutboxKind::Edu(_) => None,
        })
        .collect()
}

/// Refused with 403 `M_FORBIDDEN`, saying why.
fn assert_refused_for_current_state(result: crate::Result<()>) {
    let error = asaroton_service::Error::from(result.expect_err("the event must be refused"));
    assert!(
        matches!(
            error,
            asaroton_service::Error::Matrix {
                status: http::StatusCode::FORBIDDEN,
                ..
            }
        ),
        "{error:?}"
    );
    let body = error.to_error_json();
    assert_eq!(body["errcode"], "M_FORBIDDEN");
    assert_eq!(
        body["error"],
        "membership event fails against the room's current state"
    );
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_membership_that_fails_the_current_state_is_refused_and_not_passed_on(
    pool: sqlx::PgPool,
) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let remote = Remote::new(&services, "remote.test").await;
    let other = Remote::new(&services, "other.test").await;
    let alice = services
        .register(Registration {
            localpart: Some("alice".into()),
            ..Registration::default()
        })
        .await
        .unwrap()
        .user_id;
    let (bob, carol) = (user_id!("@bob:remote.test"), user_id!("@carol:other.test"));
    let room_id = services
        .create_room(CreateRoomRequest {
            creator: alice.clone(),
            room_version: Some(VERSION),
            visibility: None,
            preset: Some(RoomPreset::PrivateChat),
            name: None,
            topic: None,
            room_alias_name: None,
            invite: Vec::new(),
            is_direct: false,
            creation_content: None,
            power_level_content_override: None,
            initial_state: Vec::new(),
            room_id: None,
        })
        .await
        .unwrap();

    // An invited user of another server joins as ever.
    invite(&services, &room_id, &alice, carol).await;
    let (_, join) = other.sign(&join_template(&fed, &room_id, carol).await, "join");
    fed.send_join(&other.name, &room_id, join, false)
        .await
        .unwrap();
    assert_eq!(
        membership(&services, &room_id, carol).await,
        MembershipState::Join
    );

    // bob's server takes a join template while bob is invited; the invite is withdrawn before
    // it sends the join. The join passes its own auth events (the invite among them) and the
    // state at its prev events, but not the room's current state.
    invite(&services, &room_id, &alice, bob).await;
    let template = join_template(&fed, &room_id, bob).await;
    services
        .set_membership_of_other(&room_id, &alice, bob, OtherMembership::Kick, None)
        .await
        .unwrap();
    let (stale_id, stale) = remote.sign(&template, "join");
    // Refused, with no state; sent a second time (now already known here) alike.
    for _ in 0..2 {
        assert_refused_for_current_state(
            fed.send_join(&remote.name, &room_id, stale.clone(), false)
                .await
                .map(drop),
        );
    }
    // It stays stored, soft-failed; bob is not in the room, and the room's other server
    // was not sent the join.
    let stored = services.store.get_event(&stale_id).await.unwrap().unwrap();
    assert!(stored.soft_failed);
    assert_eq!(
        membership(&services, &room_id, bob).await,
        MembershipState::Leave
    );
    assert!(!queued(&services, &other.name).await.contains(&stale_id));

    // Invited again, bob joins with a fresh template.
    invite(&services, &room_id, &alice, bob).await;
    let (_, join) = remote.sign(&join_template(&fed, &room_id, bob).await, "join");
    fed.send_join(&remote.name, &room_id, join, false)
        .await
        .unwrap();
    assert_eq!(
        membership(&services, &room_id, bob).await,
        MembershipState::Join
    );

    // A leave alike: carol's server takes a leave template, then carol is banned. Her leave
    // passes against her join, but a banned user cannot leave.
    let (_, template) = fed.make_leave(&other.name, &room_id, carol).await.unwrap();
    services
        .set_membership_of_other(&room_id, &alice, carol, OtherMembership::Ban, None)
        .await
        .unwrap();
    let (stale_id, stale) = other.sign(&template, "leave");
    assert_refused_for_current_state(fed.send_leave(&other.name, &room_id, stale).await);
    assert!(
        services
            .store
            .get_event(&stale_id)
            .await
            .unwrap()
            .unwrap()
            .soft_failed
    );
    assert_eq!(
        membership(&services, &room_id, carol).await,
        MembershipState::Ban
    );
    assert!(!queued(&services, &remote.name).await.contains(&stale_id));
}
