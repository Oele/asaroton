//! The endpoints at which another server hands us a membership event (`send_join`,
//! `send_leave`) against a real store: an event that passes its own auth events but fails
//! against the room's current state is refused, and goes to no other server (tracker #439).

use std::{sync::Arc, time::Duration};

use asaroton_core::{
    SigningKey,
    builder::{EventRef, PduBuilder},
    room_version,
};
use asaroton_service::{
    Services,
    account::Registration,
    announcements::AnnouncementConfig,
    config::{LegacyMedia, RateLimits, SearchSettings},
    rooms::{LocalEvent, create::CreateRoomRequest, membership::OtherMembership},
};
use asaroton_store::{
    CurrentStateDelta, DynStore, EventState, OutboxKind, PersistEvent, PostgresStore,
    RemoteVerifyKey, RoomInfo, now_ts,
};
use ruma::{
    CanonicalJsonObject, OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId,
    RoomVersionId, ServerName, UInt, UserId,
    api::client::room::create_room::v3::RoomPreset,
    events::{StateEventType, TimelineEventType, room::member::MembershipState},
    owned_server_name, user_id,
};
use serde_json::{Value, json};

use crate::{Federation, FederationConfig};

const VERSION: RoomVersionId = RoomVersionId::V12;

pub(crate) fn config() -> asaroton_service::Config {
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
        share_device_names: false,
        trusted_key_servers: Vec::new(),
        rate_limits: RateLimits::default(),
        admins: Vec::new(),
        public_base_url: "https://resident.test".into(),
        well_known_server: None,
        software_version: "test".into(),
        media_dir: "/nonexistent/asaroton-resident-tests".into(),
        badge: asaroton_service::config::Badge::default(),
        url_previews: false,
        request_log_client_address: false,
        max_upload: 100 * 1024 * 1024,
        max_upload_per_day: None,
        remote_media_cache_max_bytes: None,
        preview_pictures_max_bytes: None,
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
pub(crate) struct Remote {
    pub(crate) name: OwnedServerName,
    pub(crate) key: SigningKey,
}

impl Remote {
    pub(crate) async fn new(services: &Services, name: &str) -> Self {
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
            .prev_events(EventRef::from_template(template.get("prev_events")))
            .auth_events(EventRef::from_template(template.get("auth_events")))
            .build(&rules, &self.key, &self.name)
            .unwrap();
        (pdu.event_id().to_owned(), pdu.to_federation_json())
    }
}

pub(crate) async fn register(services: &Services, localpart: &str) -> OwnedUserId {
    services
        .register(Registration {
            localpart: Some(localpart.into()),
            ..Registration::default()
        })
        .await
        .unwrap()
        .user_id
}

pub(crate) async fn create_room(
    services: &Services,
    creator: &UserId,
    version: RoomVersionId,
    preset: RoomPreset,
) -> OwnedRoomId {
    services
        .create_room(CreateRoomRequest {
            creator: creator.to_owned(),
            room_version: Some(version),
            visibility: None,
            preset: Some(preset),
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
        .unwrap()
}

pub(crate) async fn invite(
    services: &Services,
    room_id: &RoomId,
    inviter: &UserId,
    invitee: &UserId,
) {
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

pub(crate) async fn join_template(fed: &Federation, room_id: &RoomId, user: &UserId) -> Value {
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
    let alice = register(&services, "alice").await;
    let (bob, carol) = (user_id!("@bob:remote.test"), user_id!("@carol:other.test"));
    let room_id = create_room(&services, &alice, VERSION, RoomPreset::PrivateChat).await;

    // An invited user of another server joins as ever.
    invite(&services, &room_id, &alice, carol).await;
    let (_, join) = other.sign(&join_template(&fed, &room_id, carol).await, "join");
    drop(
        fed.send_join(&other.name, &room_id, join, false)
            .await
            .unwrap(),
    );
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
    drop(
        fed.send_join(&remote.name, &room_id, join, false)
            .await
            .unwrap(),
    );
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

/// The place for the state in the answer is taken first: who is refused for want of one can come back
/// later, and is not in a room without knowing it.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_join_is_not_made_when_its_answer_has_to_wait_for_long(pool: sqlx::PgPool) {
    let store = Arc::new(PostgresStore::from_pool(pool));
    let mut services = Services::new(config(), store).await.unwrap();
    (Arc::get_mut(&mut services).unwrap().whole_states).patience = Duration::from_millis(100);
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let remote = Remote::new(&services, "remote.test").await;
    let alice = register(&services, "alice").await;
    let bob = user_id!("@bob:remote.test");
    let room_id = create_room(&services, &alice, VERSION, RoomPreset::PublicChat).await;
    let (join_id, join) = remote.sign(&join_template(&fed, &room_id, bob).await, "join");

    let others = [
        owned_server_name!("one.test"),
        owned_server_name!("two.test"),
    ];
    let mut taken = Vec::new();
    for server in others.iter().cycle().take(8) {
        let place = services.state_place_for_answer(&room_id, server).await;
        taken.push(place.unwrap());
    }
    let refused = fed.send_join(&remote.name, &room_id, join.clone(), false);
    let error = asaroton_service::Error::from(refused.await.map(drop).unwrap_err());
    assert_eq!(error.to_error_json()["errcode"], "M_LIMIT_EXCEEDED");
    assert!(services.store.get_event(&join_id).await.unwrap().is_none());
    let member = services.store.get_membership(&room_id, bob).await.unwrap();
    assert!(member.is_none(), "{member:?}");

    taken.pop();
    let (state, place) = (fed
        .send_join(&remote.name, &room_id, join.clone(), false)
        .await)
        .unwrap();
    assert!(!state.state.is_empty());
    assert_eq!(
        membership(&services, &room_id, bob).await,
        MembershipState::Join
    );
    // Its place is kept as long as the state is.
    let again = fed.send_join(&remote.name, &room_id, join.clone(), false);
    assert!(again.await.is_err());
    drop((state, place));
    let again = fed.send_join(&remote.name, &room_id, join, false).await;
    drop(again.unwrap());
}

/// In room versions 1 and 2 a template refers to events by ID and reference hash, since then by
/// ID alone.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn templates_refer_to_events_in_the_form_of_the_room_version(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let alice = register(&services, "alice").await;
    let bob = user_id!("@bob:remote.test");
    for version in [
        RoomVersionId::V1,
        RoomVersionId::V2,
        RoomVersionId::V3,
        RoomVersionId::V11,
    ] {
        let rules = room_version::rules(&version).unwrap();
        let room_id = create_room(&services, &alice, version.clone(), RoomPreset::PublicChat).await;
        let (_, template) = fed
            .make_join(
                bob.server_name(),
                &room_id,
                bob,
                std::slice::from_ref(&version),
            )
            .await
            .unwrap();
        for key in ["auth_events", "prev_events"] {
            let refs = template[key].as_array().unwrap();
            assert_ne!(*refs, Vec::<Value>::new());
            for given in refs {
                let id = if version == RoomVersionId::V1 || version == RoomVersionId::V2 {
                    &given[0]
                } else {
                    given
                };
                let id = OwnedEventId::try_from(id.as_str().unwrap()).unwrap();
                let named = services.store.get_event(&id).await.unwrap().unwrap();
                let expected = if version == RoomVersionId::V1 || version == RoomVersionId::V2 {
                    let hash = ruma::signatures::reference_hash(named.pdu.raw(), &rules).unwrap();
                    json!([id, { "sha256": hash }])
                } else {
                    json!(id)
                };
                assert_eq!(*given, expected, "{version} {key}");
            }
        }
    }
}

/// Any server can send an invitation with any version. A join, or a later invitation, puts it
/// right, until this server has the room's create event.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_room_keeps_its_version_only_once_it_is_certain(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let version = async |room_id: &RoomId| {
        let room = services.store.get_room(room_id).await.unwrap();
        room.map(|room| room.room_version)
    };
    let info = |room_id: &RoomId, room_version: RoomVersionId| RoomInfo {
        room_id: room_id.to_owned(),
        room_version,
        creator: None,
        is_public: false,
        created_ts: now_ts(),
    };
    let remote_room = ruma::room_id!("!old:remote.test");
    for given in [RoomVersionId::V1, RoomVersionId::V11, RoomVersionId::V2] {
        services
            .register_room_version(info(remote_room, given.clone()))
            .await
            .unwrap();
        assert_eq!(version(remote_room).await, Some(given));
        let certain = services.certain_room_version(remote_room).await.unwrap();
        assert_eq!(certain, None);
    }

    let alice = register(&services, "alice").await;
    let ours = create_room(
        &services,
        &alice,
        RoomVersionId::V10,
        RoomPreset::PrivateChat,
    )
    .await;
    services
        .register_room_version(info(&ours, RoomVersionId::V2))
        .await
        .unwrap();
    assert_eq!(version(&ours).await, Some(RoomVersionId::V10));
    let certain = services.certain_room_version(&ours).await.unwrap();
    assert_eq!(certain, Some(RoomVersionId::V10));
}

/// A join has the room locked until it is stored, and only then the version it came with is
/// certain. An invitation that comes in the meantime waits for that.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_invitation_does_not_settle_the_version_during_a_join(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let remote = Remote::new(&services, "remote.test").await;
    let bob = register(&services, "bob").await;
    let (eve, room_id) = (
        user_id!("@eve:remote.test"),
        ruma::room_id!("!busy:remote.test"),
    );
    let (real, wrong) = (RoomVersionId::V11, RoomVersionId::V10);
    let build = |event_type, state_key: &str, content: Value, version: &RoomVersionId| {
        PduBuilder::new(eve.to_owned(), event_type)
            .room_id(room_id.to_owned())
            .state_key(state_key)
            .content(&content)
            .unwrap()
            .build(
                &room_version::rules(version).unwrap(),
                &remote.key,
                &remote.name,
            )
            .unwrap()
    };
    let version = async || {
        let room = services.store.get_room(room_id).await.unwrap();
        room.map(|room| room.room_version)
    };

    // What a join does first.
    let joining = services.lock_room(room_id).await;
    services
        .register_room_version(RoomInfo {
            room_id: room_id.to_owned(),
            room_version: real.clone(),
            creator: None,
            is_public: false,
            created_ts: now_ts(),
        })
        .await
        .unwrap();
    let invite = build(
        TimelineEventType::RoomMember,
        bob.as_str(),
        json!({ "membership": "invite" }),
        &wrong,
    );
    let mut invited = std::pin::pin!(fed.receive_invite(
        &remote.name,
        room_id,
        &wrong,
        invite.to_federation_json(),
        None
    ));
    let early = tokio::time::timeout(std::time::Duration::from_secs(1), &mut invited).await;
    assert!(early.is_err(), "{early:?}");
    assert_eq!(version().await, Some(real.clone()));
    // And last.
    let create = build(
        TimelineEventType::RoomCreate,
        "",
        json!({ "room_version": real }),
        &real,
    );
    let key = create.state_tuple().map(|(t, k)| (t, k.to_owned()));
    let current = CurrentStateDelta {
        upsert: vec![(key.unwrap(), create.event_id().to_owned())],
        remove: Vec::new(),
        left: Vec::new(),
    };
    services
        .store
        .persist_event(PersistEvent {
            pdu: create,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: Some(current),
            forward_extremities: None,
        })
        .await
        .unwrap();
    drop(joining);

    let refused = asaroton_service::Error::from(invited.await.unwrap_err());
    assert_eq!(refused.to_error_json()["errcode"], "M_INVALID_PARAM");
    assert_eq!(version().await, Some(real));
    let membership = services.store.get_membership(room_id, &bob).await.unwrap();
    assert!(membership.is_none());
}

/// A room's context is read without the room's lock too. When the room changes meanwhile,
/// whichever of its tables was read by then, who asks next gets the room as it is.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_context_read_while_the_room_changes_is_not_kept(pool: sqlx::PgPool) {
    const PLACE: &str = "WITH rules AS (
            UPDATE current_state_events SET event_id = $2
            WHERE room_id = $1 AND event_type = 'm.room.join_rules')
        UPDATE forward_extremities SET event_id = $3 WHERE room_id = $1";
    const WAITING: &str = "SELECT EXISTS (SELECT 1 FROM pg_locks
        WHERE NOT granted AND relation = $1::text::regclass
          AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))";
    let store: DynStore = Arc::new(PostgresStore::from_pool(pool.clone()));
    let services = Services::new(config(), Arc::clone(&store)).await.unwrap();
    let alice = register(&services, "alice").await;
    let room_id = create_room(&services, &alice, VERSION, RoomPreset::PublicChat).await;
    let join_rules = (StateEventType::RoomJoinRules, String::new());
    let rules_and_tip = async || {
        let rules = store.current_state_pdus_for(&room_id, std::slice::from_ref(&join_rules));
        let rules = rules.await.unwrap()[0].event_id().to_owned();
        let tips = store.forward_extremities(&room_id).await.unwrap();
        assert_eq!(tips.len(), 1);
        (rules, tips[0].clone())
    };
    let place = |(rules, tip): &(OwnedEventId, OwnedEventId)| {
        sqlx::query(PLACE)
            .bind(room_id.to_string())
            .bind(rules.to_string())
            .bind(tip.to_string())
    };
    let open = rules_and_tip().await;
    let close = LocalEvent::new(room_id.clone(), alice, TimelineEventType::RoomJoinRules)
        .state_key("")
        .content(&json!({ "join_rule": "invite" }))
        .unwrap();
    services.send_local_event(close).await.unwrap();
    let closed = rules_and_tip().await;

    // The same change by hand, so that it is stored while a reader waits.
    for (table, lock) in [
        ("forward_extremities", "LOCK TABLE forward_extremities"),
        ("current_state_events", "LOCK TABLE current_state_events"),
    ] {
        place(&open).execute(&pool).await.unwrap();
        // One that has no context of the room yet.
        let services = Services::new(config(), Arc::clone(&store)).await.unwrap();
        let mut change = pool.begin().await.unwrap();
        sqlx::query(lock).execute(&mut *change).await.unwrap();
        place(&closed).execute(&mut *change).await.unwrap();
        let reader = tokio::spawn({
            let (services, room_id) = (Arc::clone(&services), room_id.clone());
            async move { services.room_context(&room_id, &[]).await.map(drop) }
        });
        let waits = async {
            while !sqlx::query_scalar::<_, bool>(WAITING)
                .bind(table)
                .fetch_one(&pool)
                .await
                .unwrap()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(20), waits)
            .await
            .unwrap();
        change.commit().await.unwrap();
        reader.await.unwrap().unwrap();

        let now = services.room_context(&room_id, &[]).await.unwrap();
        let rules = now.get(StateEventType::RoomJoinRules, "").unwrap().unwrap();
        assert_eq!(
            rules.event_id(),
            &*closed.0,
            "read while {table} was locked"
        );
    }
}

/// An invitation to a room that this server was in before, and its end, are no part of the
/// room's history here: the room keeps its tips. Its context has them all the same.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn the_context_has_a_membership_that_leaves_the_tips_alone(pool: sqlx::PgPool) {
    let version = RoomVersionId::V11;
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool)))
        .await
        .unwrap();
    let fed = Federation::new(Arc::clone(&services), FederationConfig::default()).unwrap();
    let remote = Remote::new(&services, "remote.test").await;
    let alice = register(&services, "alice").await;
    let eve = user_id!("@eve:remote.test");
    let preset = RoomPreset::PublicChat;
    let room_id = create_room(&services, &alice, version.clone(), preset).await;
    let event = |sender: &UserId, membership: &str, reason: &str| {
        let (key, server) = if sender == eve {
            (&remote.key, &remote.name)
        } else {
            (&*services.signing_key, &services.config.server_name)
        };
        PduBuilder::new(sender.to_owned(), TimelineEventType::RoomMember)
            .room_id(room_id.clone())
            .state_key(alice.as_str())
            .content(&json!({ "membership": membership, "reason": reason }))
            .unwrap()
            .build(&room_version::rules(&version).unwrap(), key, server)
            .unwrap()
    };
    let invited = async |reason: &str| {
        let invite = event(eve, "invite", reason).to_federation_json();
        fed.receive_invite(&remote.name, &room_id, &version, invite, None)
            .await
            .unwrap();
    };
    let in_context = async || {
        let ctx = services.room_context(&room_id, &[&alice]).await.unwrap();
        ctx.membership(&alice).unwrap().unwrap()
    };

    services.leave_room(&room_id, &alice, None).await.unwrap();
    assert_eq!(in_context().await, MembershipState::Leave);
    invited("once").await;
    assert_eq!(in_context().await, MembershipState::Invite);
    let member = services.store.get_membership(&room_id, &alice).await;
    let withdrawn = event(eve, "leave", "withdrawn");
    assert!(
        fed.end_pending(&member.unwrap().unwrap(), &withdrawn)
            .await
            .unwrap()
    );
    assert_eq!(in_context().await, MembershipState::Leave);
    invited("again").await;
    assert_eq!(in_context().await, MembershipState::Invite);
    let refused = event(&alice, "leave", "refused");
    fed.record_remote_leave(&alice, &refused).await.unwrap();
    assert_eq!(in_context().await, MembershipState::Leave);
}

/// What was written of a new room is kept for the next event in it, also of a room that gets its ID
/// only with its first event.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn the_context_of_a_new_room_is_kept(pool: sqlx::PgPool) {
    let services = Services::new(config(), Arc::new(PostgresStore::from_pool(pool.clone())))
        .await
        .unwrap();
    let alice = register(&services, "alice").await;
    // The ID that the context has before that.
    services.forget_room_context(&OwnedRoomId::try_from("!pending").unwrap());
    let room_id = create_room(&services, &alice, VERSION, RoomPreset::PublicChat).await;
    // Whoever reads the room anew does not find them.
    sqlx::query("DELETE FROM current_state_events WHERE event_type = 'm.room.join_rules'")
        .execute(&pool)
        .await
        .unwrap();
    let ctx = services.room_context(&room_id, &[]).await.unwrap();
    assert!(
        ctx.get(StateEventType::RoomJoinRules, "")
            .unwrap()
            .is_some()
    );
}
