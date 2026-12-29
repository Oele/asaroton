//! Integration tests for the PostgreSQL store. Each test gets a fresh database from
//! `#[sqlx::test]`, created from `DATABASE_URL` (see `.env.example`).

#![allow(clippy::pedantic, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;

use asaroton_core::{
    Pdu, SigningKey, auth,
    builder::PduBuilder,
    redaction, room_version,
    ruma::{
        OwnedEventId, OwnedRoomId, OwnedUserId, RoomVersionId, UInt, device_id,
        events::{StateEventType, TimelineEventType, room::member::MembershipState},
        room_alias_id, server_name, user_id,
    },
    state,
};
use asaroton_store::{
    AccessToken, AccountDataStore, CurrentStateDelta, Direction, EventState, EventStore, KeyStore,
    LocalSigningKey, MediaStore, NewUser, PersistEvent, PostgresStore, RemoteVerifyKey, RoomAlias,
    RoomInfo, RoomStore, SearchFilter, SearchMode, SearchQuery, SeenEvents, StateStore, Store,
    UserStore, now_ts,
};
use serde_json::json;
use sqlx::PgPool;

/// Drives a room exactly like the service layer will: build, auth-check, compute state delta,
/// persist. Keeps enough in memory to compute auth events and state groups.
struct RoomDriver {
    store: PostgresStore,
    rules: asaroton_core::ruma::room_version_rules::RoomVersionRules,
    key: SigningKey,
    room_id: Option<OwnedRoomId>,
    state: HashMap<(StateEventType, String), Pdu>,
    state_group: Option<i64>,
    last: Vec<OwnedEventId>,
    depth: u32,
    pub events: Vec<Pdu>,
}

impl RoomDriver {
    fn new(store: PostgresStore, version: &RoomVersionId) -> Self {
        Self {
            store,
            rules: room_version::rules(version).unwrap(),
            key: SigningKey::generate("k1").unwrap(),
            room_id: None,
            state: HashMap::new(),
            state_group: None,
            last: Vec::new(),
            depth: 0,
            events: Vec::new(),
        }
    }

    async fn send(
        &mut self,
        sender: &asaroton_core::ruma::UserId,
        ty: TimelineEventType,
        state_key: Option<&str>,
        content: serde_json::Value,
    ) -> Pdu {
        let server = server_name!("example.org");
        let state_map = state::state_map_from_pdus(self.state.values());
        let content_obj = asaroton_core::canonical::from_json_value(content).unwrap();
        let raw_content = serde_json::value::RawValue::from_string(
            asaroton_core::canonical::to_string(&content_obj),
        )
        .unwrap();
        let auth_ids = auth::select_auth_events(
            &ty,
            sender,
            state_key,
            &raw_content,
            &state_map,
            &self.rules,
        )
        .unwrap();
        self.depth += 1;
        let mut b = PduBuilder::new(sender.to_owned(), ty.clone())
            .content_object(content_obj)
            .depth(UInt::from(self.depth))
            .prev_events(self.last.clone())
            .auth_events(auth_ids);
        if let Some(k) = state_key {
            b = b.state_key(k);
        }
        if let Some(room_id) = &self.room_id {
            b = b.room_id(room_id.clone());
        }
        let pdu = b.build(&self.rules, &self.key, server).unwrap();
        auth::check_format(&pdu, &self.rules).unwrap();
        auth::check_against_state(&pdu, &self.rules, &self.state).unwrap();

        if pdu.is_create() {
            let room_id = pdu.room_id().to_owned();
            self.store
                .create_room(RoomInfo {
                    room_id: room_id.clone(),
                    room_version: pdu.declared_room_version().unwrap(),
                    creator: Some(sender.to_owned()),
                    is_public: false,
                    created_ts: now_ts(),
                })
                .await
                .unwrap();
            self.room_id = Some(room_id);
        }

        let (event_state, delta) = if let Some((sty, sk)) = pdu.state_tuple() {
            let d = vec![((sty, sk.to_owned()), pdu.event_id().to_owned())];
            (
                EventState::New {
                    prev: self.state_group,
                    delta: d.clone(),
                },
                Some(CurrentStateDelta {
                    upsert: d,
                    remove: vec![],
                    left: vec![],
                }),
            )
        } else {
            (EventState::Existing(self.state_group.unwrap()), None)
        };
        let persisted = self
            .store
            .persist_event(PersistEvent {
                pdu: pdu.clone(),
                state: event_state,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: delta,
                forward_extremities: Some(vec![pdu.event_id().to_owned()]),
            })
            .await
            .unwrap();
        assert!(persisted.stream_ordering > 0);
        self.state_group = persisted.state_group;
        if let Some((sty, sk)) = pdu.state_tuple() {
            self.state.insert((sty, sk.to_owned()), pdu.clone());
        }
        self.last = vec![pdu.event_id().to_owned()];
        self.events.push(pdu.clone());
        pdu
    }
}

async fn build_room(store: &PostgresStore, version: &RoomVersionId) -> RoomDriver {
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let mut d = RoomDriver::new(store.clone(), version);
    let mut create = json!({ "room_version": version.as_str() });
    if !d.rules.authorization.use_room_create_sender {
        create["creator"] = json!(alice);
    }
    if d.rules.room_id_format == asaroton_core::ruma::room_version_rules::RoomIdFormatVersion::V1 {
        d.room_id = Some(asaroton_core::builder::random_room_id(server_name!(
            "example.org"
        )));
    }
    d.send(alice, TimelineEventType::RoomCreate, Some(""), create)
        .await;
    d.send(
        alice,
        TimelineEventType::RoomMember,
        Some(alice.as_str()),
        json!({ "membership": "join", "displayname": "Alice" }),
    )
    .await;
    let mut pl =
        json!({ "users_default": 0, "state_default": 50, "events_default": 0, "invite": 0 });
    if !d.rules.authorization.explicitly_privilege_room_creators {
        pl["users"] = json!({ alice: 100 });
    }
    d.send(alice, TimelineEventType::RoomPowerLevels, Some(""), pl)
        .await;
    d.send(
        alice,
        TimelineEventType::RoomJoinRules,
        Some(""),
        json!({ "join_rule": "public" }),
    )
    .await;
    d.send(
        alice,
        TimelineEventType::RoomMessage,
        None,
        json!({ "msgtype": "m.text", "body": "hello" }),
    )
    .await;
    d.send(
        bob,
        TimelineEventType::RoomMember,
        Some(bob.as_str()),
        json!({ "membership": "join" }),
    )
    .await;
    d.send(
        bob,
        TimelineEventType::RoomMessage,
        None,
        json!({ "msgtype": "m.text", "body": "hi alice" }),
    )
    .await;
    d
}

#[sqlx::test(migrations = "./migrations")]
async fn state_with_a_nul_character_is_stored_and_the_room_goes_on(pool: PgPool) {
    // Tracker issue 67: jsonb cannot hold NUL, and current state used to be worked out by
    // casting the stored event JSON to jsonb, so one such state event stalled the room.
    let store = PostgresStore::from_pool(pool.clone());
    let mut d = build_room(&store, &RoomVersionId::V11).await;
    let bob = user_id!("@bob:example.org");
    d.send(
        bob,
        TimelineEventType::RoomMember,
        Some(bob.as_str()),
        json!({ "membership": "join", "displayname": "a\u{0}b", "avatar_url": "mxc://x/\u{0}" }),
    )
    .await;
    d.send(
        user_id!("@alice:example.org"),
        TimelineEventType::RoomTopic,
        Some(""),
        json!({ "topic": "nul \u{0} in a topic" }),
    )
    .await;
    // a relation whose type holds NUL is stored, only not indexed as a relation
    let target = d.events.last().unwrap().event_id().to_owned();
    d.send(
        bob,
        TimelineEventType::Reaction,
        None,
        json!({ "m.relates_to": { "rel_type": "m.\u{0}annotation", "event_id": target, "key": "a\u{0}b" } }),
    )
    .await;
    d.send(
        bob,
        TimelineEventType::RoomMessage,
        None,
        json!({ "msgtype": "m.text", "body": "still here" }),
    )
    .await;
    let (membership, name, avatar): (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT membership, display_name, avatar_url FROM room_memberships WHERE user_id = $1",
    )
    .bind(bob.as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(membership, "join");
    assert_eq!(
        name.as_deref(),
        Some("ab"),
        "the text column gets the name without NUL"
    );
    assert_eq!(avatar.as_deref(), Some("mxc://x/"));
    let current: (Option<String>,) = sqlx::query_as(
        "SELECT membership FROM current_state_events WHERE event_type = 'm.room.member' AND state_key = $1",
    )
    .bind(bob.as_str())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(current.0.as_deref(), Some("join"));
}

/// The reads of the auth graph that state resolution makes, against what the events say.
#[sqlx::test(migrations = "./migrations")]
async fn auth_graph_reads(pool: PgPool) {
    fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
        v.sort();
        v.dedup();
        v
    }
    let store = PostgresStore::from_pool(pool);
    for version in [RoomVersionId::V10, RoomVersionId::V12] {
        let d = build_room(&store, &version).await;
        let links: HashMap<OwnedEventId, Vec<OwnedEventId>> = d
            .events
            .iter()
            .map(|p| (p.event_id().to_owned(), p.auth_events().to_vec()))
            .collect();
        let cited_at_all: Vec<&OwnedEventId> = links.values().flatten().collect();
        let unknown = OwnedEventId::try_from("$unknown").unwrap();
        let last = d.events.last().unwrap().event_id().to_owned();

        // The links out of the last event and out of everything below it.
        let mut expected = Vec::new();
        let mut stack = vec![last.clone()];
        let mut seen = std::collections::HashSet::new();
        while let Some(id) = stack.pop() {
            for a in &links[&id] {
                expected.push((id.clone(), a.clone()));
                if seen.insert(a.clone()) {
                    stack.push(a.clone());
                }
            }
        }
        assert_eq!(
            sorted(
                store
                    .auth_subgraph(&[last.clone(), unknown.clone()])
                    .await
                    .unwrap()
            ),
            sorted(expected),
            "{version}"
        );
        assert_eq!(
            sorted(
                store
                    .auth_events_of(std::slice::from_ref(&last))
                    .await
                    .unwrap()
            ),
            sorted(links[&last].clone()),
            "{version}"
        );

        // Who cites the creator's membership, and whether each is cited in turn; then no
        // more than the limit.
        let alice = d.events[1].event_id().to_owned();
        let expected: Vec<asaroton_store::AuthCiter> = links
            .iter()
            .filter(|(_, auth)| auth.contains(&alice))
            .map(|(id, _)| asaroton_store::AuthCiter {
                citer: id.clone(),
                cited: alice.clone(),
                citer_is_cited: cited_at_all.contains(&id),
            })
            .collect();
        assert!(expected.iter().any(|c| c.citer_is_cited), "{version}");
        assert!(expected.iter().any(|c| !c.citer_is_cited), "{version}");
        let answer = store
            .auth_citers(&[alice.clone(), unknown.clone()], 1000)
            .await
            .unwrap();
        assert_eq!(sorted(answer), sorted(expected), "{version}");
        let answer = store
            .auth_citers(std::slice::from_ref(&alice), 2)
            .await
            .unwrap();
        assert_eq!(answer.len(), 2, "{version}");
        let answer = store
            .auth_citers(std::slice::from_ref(&unknown), 5)
            .await
            .unwrap();
        assert!(answer.is_empty(), "{version}");
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn deactivation_serializes_device_sessions_and_clears_all_credentials(pool: PgPool) {
    use asaroton_store::{Error, NewDeviceSession, RefreshToken};

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: Some("initial".into()),
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    let session = |device, token, refresh| NewDeviceSession {
        user_id: alice,
        device_id: device,
        display_name: None,
        access_token: token,
        access_expires_ts: None,
        refresh_token: Some(refresh),
    };
    store
        .create_device_session(session(device_id!("FIRST"), "access1", "refresh1"))
        .await
        .unwrap();
    let access = store.get_access_token("access1").await.unwrap().unwrap();
    // Even when the final write fails, neither a partial device nor its refresh token survives.
    assert!(
        store
            .create_device_session(session(device_id!("SECOND"), "access1", "refresh2"))
            .await
            .is_err()
    );
    assert!(
        store
            .get_device(alice, device_id!("SECOND"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_refresh_token("refresh2").await.unwrap().is_none());

    let (_, initial_version) = store.get_password_credential(alice).await.unwrap().unwrap();
    store
        .set_password_hash(alice, Some("changed"))
        .await
        .unwrap();
    store
        .upgrade_password_hash(alice, "initial", "stale", initial_version)
        .await
        .unwrap();
    assert_eq!(
        store.get_password_hash(alice).await.unwrap().as_deref(),
        Some("changed")
    );
    let (_, changed_version) = store.get_password_credential(alice).await.unwrap().unwrap();
    // A linked external identity is a sign-in route too: deactivation removes it.
    assert!(
        asaroton_store::ExternalIdentityStore::link_external_identity(
            &store,
            alice,
            "https://idp.example",
            "alice-subject",
            changed_version,
        )
        .await
        .unwrap()
    );
    sqlx::query("UPDATE devices SET hidden=TRUE WHERE user_id=$1")
        .bind(alice.as_str())
        .execute(&pool)
        .await
        .unwrap();
    let mut pending = pool.begin().await.unwrap();
    let blocker = sqlx::query_scalar("SELECT pg_backend_pid()::bigint")
        .fetch_one(&mut *pending)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET is_deactivated=TRUE WHERE user_id=$1")
        .bind(alice.as_str())
        .execute(&mut *pending)
        .await
        .unwrap();
    let mut issuance =
        store.create_device_session(session(device_id!("LATE"), "access3", "refresh3"));
    tokio::select! {
        result = &mut issuance => panic!("session issuance finished before deactivation: {result:?}"),
        () = until(&pool, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND $1::bigint = ANY(pg_blocking_pids(pid)))", blocker) => {}
    }
    pending.commit().await.unwrap();
    assert!(matches!(issuance.await, Err(Error::AccountDeactivated)));

    store.deactivate_account(alice, false, &[]).await.unwrap();
    assert!(store.user_exists(alice).await.unwrap());
    assert!(
        asaroton_store::ExternalIdentityStore::external_identity_owner(
            &store,
            "https://idp.example",
            "alice-subject",
            false,
        )
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        store
            .get_device(alice, device_id!("FIRST"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_access_token("access1").await.unwrap().is_none());
    assert!(matches!(
        store.create_access_token(access).await,
        Err(Error::AccountDeactivated)
    ));
    assert!(store.get_refresh_token("refresh1").await.unwrap().is_none());
    let next = RefreshToken {
        token: "next".into(),
        user_id: alice.to_owned(),
        device_id: device_id!("FIRST").to_owned(),
        created_ts: now_ts(),
        expires_ts: None,
        next_token: None,
        grant: asaroton_store::TokenGrant::Classic,
    };
    assert!(matches!(
        store.create_refresh_token(next).await,
        Err(Error::AccountDeactivated)
    ));
    store
        .upgrade_password_hash(alice, "changed", "late rehash", changed_version)
        .await
        .unwrap();
    assert!(store.get_password_hash(alice).await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn password_session_accepts_a_rehashed_credential_only_on_an_active_account(pool: PgPool) {
    use asaroton_store::{Error, NewDeviceSession};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    assert!(
        store
            .get_password_credential(alice)
            .await
            .unwrap()
            .is_none()
    );
    store
        .set_password_hash(alice, Some("legacy"))
        .await
        .unwrap();
    let (hash, version) = store.get_password_credential(alice).await.unwrap().unwrap();
    assert_eq!(hash, "legacy");
    store
        .upgrade_password_hash(alice, &hash, "rehashed", version)
        .await
        .unwrap();
    assert_eq!(
        store.get_password_credential(alice).await.unwrap(),
        Some(("rehashed".into(), version))
    );

    let session = || NewDeviceSession {
        user_id: alice,
        device_id: device_id!("LAPTOP"),
        display_name: Some("Laptop"),
        access_token: "password-access",
        access_expires_ts: None,
        refresh_token: Some("password-refresh"),
    };
    store.set_locked(alice, true).await.unwrap();
    assert!(matches!(
        store
            .create_device_session_for_password(session(), version)
            .await,
        Err(Error::AccountLocked)
    ));
    assert!(
        store
            .get_device(alice, device_id!("LAPTOP"))
            .await
            .unwrap()
            .is_none()
    );
    store.set_locked(alice, false).await.unwrap();
    store
        .create_device_session_for_password(session(), version)
        .await
        .unwrap();
    assert!(
        store
            .get_access_token("password-access")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_refresh_token("password-refresh")
            .await
            .unwrap()
            .is_some()
    );

    store.deactivate_account(alice, false, &[]).await.unwrap();
    assert!(matches!(
        store
            .create_device_session_for_password(session(), version)
            .await,
        Err(Error::AccountDeactivated)
    ));
    assert!(
        store
            .get_password_credential(alice)
            .await
            .unwrap()
            .is_none()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn password_session_observes_a_password_change_queued_before_issuance(pool: PgPool) {
    use asaroton_store::{Error, NewDeviceSession};

    let store = PostgresStore::from_pool(pool.clone());
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    store.set_password_hash(alice, Some("first")).await.unwrap();
    let (hash, version) = store.get_password_credential(alice).await.unwrap().unwrap();
    assert_eq!(hash, "first");
    let session = || NewDeviceSession {
        user_id: alice,
        device_id: device_id!("TABLET"),
        display_name: Some("Tablet"),
        access_token: "tablet-access",
        access_expires_ts: None,
        refresh_token: Some("tablet-refresh"),
    };

    // Let PostgreSQL queue both ordinary store calls before releasing the account.
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR UPDATE")
        .bind(alice.as_str())
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut change = store.set_password_hash(alice, Some("replacement"));
    tokio::select! {
        result = &mut change => panic!("password change completed before release: {result:?}"),
        () = until(&pool, LOCK_WAITERS, 1) => {}
    }
    let mut issue = store.create_device_session_for_password(session(), version);
    tokio::select! {
        result = &mut issue => panic!("session issuance completed before release: {result:?}"),
        () = until(&pool, LOCK_WAITERS, 2) => {}
    }
    gate.rollback().await.unwrap();
    let (changed, issued) = tokio::join!(change, issue);
    changed.unwrap();
    assert!(matches!(issued, Err(Error::StalePasswordCredential)));
    assert!(
        store
            .get_device(alice, device_id!("TABLET"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_access_token("tablet-access")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_refresh_token("tablet-refresh")
            .await
            .unwrap()
            .is_none()
    );

    let (hash, current) = store.get_password_credential(alice).await.unwrap().unwrap();
    assert_eq!(hash, "replacement");
    assert_ne!(current, version);
    store
        .upgrade_password_hash(alice, &hash, "late rehash", version)
        .await
        .unwrap();
    assert_eq!(
        store.get_password_credential(alice).await.unwrap(),
        Some((hash, current))
    );
    store.set_locked(alice, true).await.unwrap();
    assert!(matches!(
        store
            .create_device_session_for_password(session(), version)
            .await,
        Err(Error::StalePasswordCredential)
    ));
    store.set_locked(alice, false).await.unwrap();
    store
        .create_device_session_for_password(session(), current)
        .await
        .unwrap();
}

fn email_verification() -> asaroton_store::ThreepidSession {
    let now = now_ts();
    asaroton_store::ThreepidSession {
        purpose: asaroton_store::ThreepidPurpose::Add,
        sid: "first".into(),
        client_secret: "client".into(),
        medium: "email".into(),
        address: "alice@example.org".into(),
        token_hash: "00".repeat(32),
        send_attempt: 1,
        next_link: None,
        created_ts: now - 1_000,
        last_sent_ts: now - 1_000,
        expires_ts: now + 300_000,
        validated_at: None,
        failures: 0,
    }
}

async fn save_threepid_session(store: &PostgresStore, proof: asaroton_store::ThreepidSession) {
    use asaroton_store::{ThreepidIssue, ThreepidStore};
    let ThreepidIssue::Send(delivery) = store.put_threepid_session(proof, 0).await.unwrap() else {
        panic!("fixture should create a verification session")
    };
    delivery.commit().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn verified_threepid_binding_consumes_confirmation_for_its_owner(pool: PgPool) {
    use asaroton_store::{ThreepidBinding::*, ThreepidSession, ThreepidStore};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    store
        .create_user(NewUser {
            user_id: bob.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    let proof = email_verification();
    save_threepid_session(&store, proof.clone()).await;
    let bind = |user, sid| store.bind_validated_threepid(user, sid, "client");
    assert_eq!(bind(alice, "first").await.unwrap(), Unconfirmed);
    store
        .confirm_threepid_session("first", "client", &proof.token_hash, 5)
        .await
        .unwrap();
    let confirmed = store
        .threepid_session("first")
        .await
        .unwrap()
        .unwrap()
        .validated_at
        .unwrap();
    assert_eq!(bind(alice, "first").await.unwrap(), Bound);
    assert!(store.threepid_session("first").await.unwrap().is_none());
    let saved = store.user_threepids(alice).await.unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].address, proof.address);
    assert_eq!(saved[0].medium, proof.medium);
    assert_eq!(saved[0].validated_at, confirmed);
    assert!(saved[0].added_at >= confirmed);

    save_threepid_session(
        &store,
        ThreepidSession {
            sid: "second".into(),
            validated_at: Some(now_ts()),
            ..proof
        },
    )
    .await;
    assert_eq!(bind(bob, "second").await.unwrap(), InUse);
    assert!(store.user_threepids(bob).await.unwrap().is_empty());
    assert_eq!(bind(alice, "second").await.unwrap(), Bound);
    assert!(store.threepid_session("second").await.unwrap().is_none());
    assert_eq!(store.user_threepids(alice).await.unwrap(), saved);
}

#[sqlx::test(migrations = "./migrations")]
async fn verified_threepid_binding_requires_active_account_and_unexpired_confirmation(
    pool: PgPool,
) {
    use asaroton_store::{Error, ThreepidBinding, ThreepidSession, ThreepidStore};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let bind = |sid| store.bind_validated_threepid(alice, sid, "client");
    let live = ThreepidSession {
        validated_at: Some(now_ts() - 500),
        ..email_verification()
    };
    let expired = ThreepidSession {
        sid: "expired".into(),
        expires_ts: now_ts(),
        ..live.clone()
    };
    save_threepid_session(&store, expired.clone()).await;
    assert_eq!(
        bind("expired").await.unwrap(),
        ThreepidBinding::UnknownOrExpired
    );
    assert_eq!(
        store.threepid_session("expired").await.unwrap(),
        Some(expired)
    );

    save_threepid_session(&store, live.clone()).await;
    store.set_locked(alice, true).await.unwrap();
    assert!(matches!(bind("first").await, Err(Error::AccountLocked)));
    assert!(store.user_threepids(alice).await.unwrap().is_empty());
    store.set_locked(alice, false).await.unwrap();
    store.deactivate_account(alice, false, &[]).await.unwrap();
    assert!(matches!(
        bind("first").await,
        Err(Error::AccountDeactivated)
    ));
    assert_eq!(store.threepid_session("first").await.unwrap(), Some(live));
    assert!(store.user_threepids(alice).await.unwrap().is_empty());
}

mod account_email {
    use super::*;
    use asaroton_core::ruma::{DeviceId, UserId};
    use asaroton_store::{AccountEmailStore, NewDeviceSession};

    const ADDRESS: &str = "Alice@example.org";
    const OTHER_CASE: &str = "alice@example.org";

    fn session<'a>(
        user_id: &'a UserId,
        device_id: &'a DeviceId,
        access_token: &'a str,
        refresh: &'a str,
    ) -> NewDeviceSession<'a> {
        NewDeviceSession {
            user_id,
            device_id,
            display_name: None,
            access_token,
            access_expires_ts: None,
            refresh_token: Some(refresh),
        }
    }

    async fn accounts(pool: PgPool) -> PostgresStore {
        let store = PostgresStore::from_pool(pool);
        create_refreshable_session(&store).await;
        store
            .create_user(NewUser {
                user_id: user_id!("@bob:example.org").to_owned(),
                password_hash: Some("bob-hash".into()),
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None,
            })
            .await
            .unwrap();
        store
    }

    async fn verify(store: &PostgresStore, user: &UserId, address: &str, digest: &str) {
        let now = now_ts();
        assert!(
            store
                .put_email_verification(user, address, digest, now + 300_000)
                .await
                .unwrap()
        );
        assert!(
            store
                .confirm_email_address(user, address, digest, now)
                .await
                .unwrap()
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn classic_email_login_issues_only_for_the_current_owner_and_password(pool: PgPool) {
        use asaroton_store::Error;

        let store = accounts(pool).await;
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let tablet = device_id!("EMAILTABLET");
        let credential = |address| store.get_email_password_credential(address);
        let issue = |user, version| {
            store.create_device_session_for_email(
                session(user, tablet, "issued-access", "issued-refresh"),
                ADDRESS,
                version,
            )
        };
        verify(&store, alice, ADDRESS, "first-owner").await;
        assert!(credential(ADDRESS).await.unwrap().is_none()); // passwordless account
        store.set_password_hash(alice, Some("first")).await.unwrap();
        let (owner, hash, checked) = credential(ADDRESS).await.unwrap().unwrap();
        assert_eq!(owner.as_str(), alice.as_str());
        assert_eq!(hash, "first");
        assert!(credential(OTHER_CASE).await.unwrap().is_none());

        store
            .set_password_hash(alice, Some("updated"))
            .await
            .unwrap();
        assert!(matches!(
            issue(alice, checked).await,
            Err(Error::StalePasswordCredential)
        ));
        let (_, _, updated) = credential(ADDRESS).await.unwrap().unwrap();
        store.set_locked(alice, true).await.unwrap();
        assert!(matches!(
            issue(alice, updated).await,
            Err(Error::AccountLocked)
        ));
        store.set_locked(alice, false).await.unwrap();
        store.remove_email_address(alice, ADDRESS).await.unwrap();
        verify(&store, bob, ADDRESS, "second-owner").await;
        assert_eq!(
            store.active_credential_version(alice).await.unwrap(),
            Some(updated)
        );
        assert!(matches!(
            issue(alice, updated).await,
            Err(Error::StalePasswordCredential)
        ));
        assert!(store.get_device(alice, tablet).await.unwrap().is_none());
        assert!(
            store
                .get_access_token("issued-access")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_refresh_token("issued-refresh")
                .await
                .unwrap()
                .is_none()
        );

        let (owner, hash, valid) = credential(ADDRESS).await.unwrap().unwrap();
        assert_eq!(owner.as_str(), bob.as_str());
        assert_eq!(hash, "bob-hash");
        issue(bob, valid).await.unwrap();
        let refresh = store
            .get_refresh_token("issued-refresh")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refresh.user_id.as_str(), bob.as_str());
        assert_eq!(refresh.device_id.as_str(), tablet.as_str());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn suspension_preserves_verified_email_and_its_recovery_proof(pool: PgPool) {
        let store = accounts(pool).await;
        let bob = user_id!("@bob:example.org");
        store.set_suspended(bob, true).await.unwrap();
        verify(&store, bob, ADDRESS, "verification").await;
        let now = now_ts();
        assert!(
            store
                .put_email_reset(ADDRESS, "reset", now + 300_000)
                .await
                .unwrap()
        );

        assert!(matches!(
            store.remove_email_address(bob, ADDRESS).await,
            Err(asaroton_store::Error::Refused(_))
        ));
        assert_eq!(
            store.verified_email_addresses(bob).await.unwrap(),
            [ADDRESS]
        );
        assert_eq!(
            store
                .claim_email_reset("reset", now)
                .await
                .unwrap()
                .as_deref(),
            Some(bob)
        );

        store.set_suspended(bob, false).await.unwrap();
        store.remove_email_address(bob, ADDRESS).await.unwrap();
        assert!(
            store
                .verified_email_addresses(bob)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn verification_replaces_prior_proof_and_preserves_mailbox_case(pool: PgPool) {
        let store = accounts(pool).await;
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let now = now_ts();
        let expires = now + 300_000;
        let send = |user, digest| store.put_email_verification(user, ADDRESS, digest, expires);
        let confirm = |user, digest, when| store.confirm_email_address(user, ADDRESS, digest, when);
        assert!(send(alice, "older").await.unwrap());
        assert!(send(alice, "expired").await.unwrap());
        assert!(!confirm(alice, "older", now).await.unwrap());
        assert!(!confirm(alice, "expired", expires).await.unwrap());
        assert!(send(alice, "current").await.unwrap());
        assert!(send(bob, "cancelled").await.unwrap());
        store.remove_email_address(bob, ADDRESS).await.unwrap();
        assert!(!confirm(bob, "cancelled", now).await.unwrap());
        assert!(send(bob, "bob-pending").await.unwrap());
        assert!(confirm(alice, "current", now).await.unwrap());
        assert!(!confirm(alice, "current", now).await.unwrap());
        assert!(!confirm(bob, "bob-pending", now).await.unwrap());
        assert_eq!(
            store.verified_email_addresses(alice).await.unwrap(),
            [ADDRESS]
        );
        assert!(
            store
                .verified_email_owner(OTHER_CASE)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !store
                .put_email_verification(bob, OTHER_CASE, "other-mailbox", expires)
                .await
                .unwrap()
        );
        store.remove_email_address(alice, ADDRESS).await.unwrap();
        verify(&store, bob, OTHER_CASE, "other-mailbox").await;
        assert_eq!(
            store
                .verified_email_owner(OTHER_CASE)
                .await
                .unwrap()
                .as_deref(),
            Some(bob)
        );
        // Not in this case.
        store.remove_email_address(bob, ADDRESS).await.unwrap();
        assert_eq!(
            store.verified_email_addresses(bob).await.unwrap(),
            [OTHER_CASE]
        );
        store.remove_email_address(bob, OTHER_CASE).await.unwrap();
        verify(&store, alice, ADDRESS, "again").await;
        store.set_locked(alice, true).await.unwrap();
        assert!(store.verified_email_owner(ADDRESS).await.unwrap().is_none());
        assert!(
            store
                .active_credential_version(alice)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !store
                .put_email_reset(ADDRESS, "locked", expires)
                .await
                .unwrap()
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn reset_consumes_one_claim_and_replaces_only_the_owners_credentials(pool: PgPool) {
        use asaroton_store::{E2eeStore, Pusher};

        let store = accounts(pool).await;
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let phone = device_id!("PHONE");
        store
            .set_password_hash(alice, Some("before"))
            .await
            .unwrap();
        store
            .create_device_session(session(
                alice,
                device_id!("TABLET"),
                "tablet-access",
                "tablet-refresh",
            ))
            .await
            .unwrap();
        store
            .create_device_session(session(bob, phone, "bob-access", "bob-refresh"))
            .await
            .unwrap();
        let pusher = |user: &UserId, token: &str| Pusher {
            enabled: true,
            device_id: None,
            user_id: user.to_owned(),
            app_id: "org.example.chat".into(),
            pushkey: format!("{}-phone", user.localpart()),
            kind: "http".into(),
            app_display_name: "Chat".into(),
            device_display_name: "Phone".into(),
            profile_tag: None,
            lang: "en".into(),
            data: json!({"url": "https://push.example.org/_matrix/push/v1/notify"}),
            access_token: Some(token.into()),
        };
        let bob_pusher = pusher(bob, "bob-access");
        store.set_pusher(pusher(alice, "access0")).await.unwrap();
        store.set_pusher(bob_pusher.clone()).await.unwrap();
        let old_version = store
            .active_credential_version(alice)
            .await
            .unwrap()
            .unwrap();
        verify(&store, alice, ADDRESS, "primary").await;
        let second = "second@example.org";
        verify(&store, alice, second, "secondary").await;
        let now = now_ts();
        let expires = now + 300_000;
        let send = |address, digest| store.put_email_reset(address, digest, expires);
        let claim = |digest| store.claim_email_reset(digest, now);
        let finish = || store.finish_email_reset(alice, "new", "after", now, &[]);
        assert!(!send("unknown@example.org", "unknown").await.unwrap());
        assert!(send(ADDRESS, "old").await.unwrap());
        assert!(send(second, "new").await.unwrap());
        assert!(claim("old").await.unwrap().is_none());
        assert!(finish().await.unwrap().is_none());
        assert_eq!(claim("new").await.unwrap().as_deref(), Some(alice));
        assert!(claim("new").await.unwrap().is_none());
        assert!(
            store
                .put_email_verification(alice, "pending@example.org", "pending", expires)
                .await
                .unwrap()
        );
        let mut reset = finish().await.unwrap().unwrap();
        reset.revoked_access_tokens.sort();
        reset.deleted_devices.sort();
        assert_eq!(reset.revoked_access_tokens, ["access0", "tablet-access"]);
        assert_eq!(
            reset.deleted_devices,
            [phone.to_owned(), device_id!("TABLET").to_owned()]
        );
        assert!(finish().await.unwrap().is_none());
        assert!(
            !store
                .confirm_email_address(alice, "pending@example.org", "pending", now)
                .await
                .unwrap()
        );
        let (hash, version) = store.get_password_credential(alice).await.unwrap().unwrap();
        assert_eq!(hash, "after");
        assert_ne!(version, old_version);
        assert!(store.list_devices(alice).await.unwrap().is_empty());
        assert!(store.pushers(alice).await.unwrap().is_empty());
        assert_eq!(store.pushers(bob).await.unwrap(), [bob_pusher]);
        for token in ["access0", "tablet-access"] {
            assert!(store.get_access_token(token).await.unwrap().is_none());
        }
        for token in ["refresh0", "tablet-refresh"] {
            assert!(store.get_refresh_token(token).await.unwrap().is_none());
        }
        assert!(
            store
                .get_access_token("bob-access")
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_refresh_token("bob-refresh")
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.get_password_hash(bob).await.unwrap().as_deref(),
            Some("bob-hash")
        );
        store
            .create_device_session_for_password(
                session(alice, phone, "signed-in", "fresh"),
                version,
            )
            .await
            .unwrap();
        assert!(store.get_access_token("signed-in").await.unwrap().is_some());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn claimed_reset_rechecks_expiry_credentials_and_address_ownership(pool: PgPool) {
        let store = accounts(pool).await;
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        verify(&store, alice, ADDRESS, "initial").await;
        let now = now_ts();
        let expires = now + 300_000;
        let send = |digest| store.put_email_reset(ADDRESS, digest, expires);
        let claim = |digest, when| store.claim_email_reset(digest, when);
        let finish =
            |digest, when| store.finish_email_reset(alice, digest, "replacement", when, &[]);
        assert!(send("expired").await.unwrap());
        assert!(claim("expired", expires).await.unwrap().is_none());
        assert!(send("expires-after-claim").await.unwrap());
        assert_eq!(
            claim("expires-after-claim", now).await.unwrap().as_deref(),
            Some(alice)
        );
        assert!(
            finish("expires-after-claim", expires)
                .await
                .unwrap()
                .is_none()
        );
        assert!(send("locked-after-claim").await.unwrap());
        assert_eq!(
            claim("locked-after-claim", now).await.unwrap().as_deref(),
            Some(alice)
        );
        store.set_locked(alice, true).await.unwrap();
        assert!(finish("locked-after-claim", now).await.unwrap().is_none());
        store.set_locked(alice, false).await.unwrap();
        assert!(send("prior-version").await.unwrap());
        store
            .set_password_hash(alice, Some("intermediate"))
            .await
            .unwrap();
        assert!(claim("prior-version", now).await.unwrap().is_none());
        assert!(send("before-change").await.unwrap());
        assert_eq!(
            claim("before-change", now).await.unwrap().as_deref(),
            Some(alice)
        );
        store
            .set_password_hash(alice, Some("updated"))
            .await
            .unwrap();
        assert!(finish("before-change", now).await.unwrap().is_none());
        assert!(send("before-removal").await.unwrap());
        assert_eq!(
            claim("before-removal", now).await.unwrap().as_deref(),
            Some(alice)
        );
        store.remove_email_address(alice, ADDRESS).await.unwrap();
        verify(&store, bob, ADDRESS, "reassigned").await;
        assert!(finish("before-removal", now).await.unwrap().is_none());
        assert_eq!(
            store.get_password_hash(alice).await.unwrap().as_deref(),
            Some("updated")
        );
        assert_eq!(
            store
                .verified_email_owner(ADDRESS)
                .await
                .unwrap()
                .as_deref(),
            Some(bob)
        );
    }
}

fn account(id: &asaroton_core::ruma::UserId) -> NewUser {
    NewUser {
        user_id: id.to_owned(),
        password_hash: Some("new-hash".into()),
        display_name: Some(id.localpart().to_owned()),
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    }
}

mod external_identities {
    use super::*;
    use asaroton_store::{AccountEmailStore, ExternalIdentityStore};

    const ISSUER: &str = "https://id.example.org/People";
    const SUBJECT: &str = "Person-1";

    #[sqlx::test(migrations = "./migrations")]
    async fn external_identity_links_use_the_exact_pair_and_the_active_accounts_revision(
        pool: PgPool,
    ) {
        let store = PostgresStore::from_pool(pool);
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        store.create_user(account(alice)).await.unwrap();
        store.create_user(account(bob)).await.unwrap();
        let revision = store
            .active_credential_version(alice)
            .await
            .unwrap()
            .unwrap();
        let bob_revision = store.active_credential_version(bob).await.unwrap().unwrap();
        let link = |id, version| store.link_external_identity(id, ISSUER, SUBJECT, version);
        let unlink = |id, version| store.unlink_external_identity(id, ISSUER, SUBJECT, version);
        let lookup = || store.lookup_external_identity(ISSUER, SUBJECT);
        assert!(lookup().await.unwrap().is_none());
        assert!(link(alice, revision).await.unwrap());
        assert!(link(alice, revision).await.unwrap());
        assert!(!link(bob, bob_revision).await.unwrap());
        assert!(!unlink(bob, bob_revision).await.unwrap());
        assert_eq!(
            lookup().await.unwrap(),
            Some((alice.to_owned(), Some("alice".to_owned()), revision))
        );

        let other_issuer = "https://id.example.org/people";
        let other_subject = "person-1";
        assert!(
            store
                .lookup_external_identity(other_issuer, SUBJECT)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .lookup_external_identity(ISSUER, other_subject)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .link_external_identity(bob, other_issuer, SUBJECT, bob_revision)
                .await
                .unwrap()
        );
        assert!(
            store
                .link_external_identity(alice, ISSUER, other_subject, revision)
                .await
                .unwrap()
        );
        assert_eq!(
            store.linked_external_identities(alice).await.unwrap(),
            vec![
                (ISSUER.to_owned(), SUBJECT.to_owned()),
                (ISSUER.to_owned(), other_subject.to_owned())
            ]
        );

        store.set_locked(alice, true).await.unwrap();
        assert_eq!(
            store
                .external_identities_for(alice, false)
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            store
                .external_identity_owner(ISSUER, SUBJECT, false)
                .await
                .unwrap()
                .unwrap()
                .0,
            alice
        );
        assert!(lookup().await.unwrap().is_none());
        assert!(
            store
                .linked_external_identities(alice)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(!link(alice, revision).await.unwrap());
        assert!(!unlink(alice, revision).await.unwrap());
        assert!(!link(bob, bob_revision).await.unwrap());
        store.set_locked(alice, false).await.unwrap();
        store
            .set_password_hash(alice, Some("new password hash"))
            .await
            .unwrap();
        assert!(!link(alice, revision).await.unwrap());
        assert!(!unlink(alice, revision).await.unwrap());
        assert!(lookup().await.unwrap().is_some());
        let next_revision = store
            .active_credential_version(alice)
            .await
            .unwrap()
            .unwrap();
        assert!(unlink(alice, next_revision).await.unwrap());
        assert!(!unlink(alice, next_revision).await.unwrap());
        assert!(link(bob, bob_revision).await.unwrap());
        store.deactivate_account(bob, false, &[]).await.unwrap();
        assert!(lookup().await.unwrap().is_none());
        store.set_deactivated(bob, false).await.unwrap();
        assert!(
            store
                .linked_external_identities(bob)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(lookup().await.unwrap().is_none());
        assert!(!link(bob, bob_revision).await.unwrap());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn external_identity_competing_claims_choose_one_owner(pool: PgPool) {
        let store = PostgresStore::from_pool(pool);
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        store.create_user(account(alice)).await.unwrap();
        store.create_user(account(bob)).await.unwrap();
        let (a, b) = tokio::try_join!(
            store.link_external_identity(alice, ISSUER, SUBJECT, 0),
            store.link_external_identity(bob, ISSUER, SUBJECT, 0),
        )
        .unwrap();
        assert_ne!(a, b);
        let (winner, other) = if a { (alice, bob) } else { (bob, alice) };
        let (user, ..) = store
            .lookup_external_identity(ISSUER, SUBJECT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(user, winner);
        assert!(
            store
                .linked_external_identities(other)
                .await
                .unwrap()
                .is_empty()
        );
        let (a, b) = tokio::try_join!(
            store.unlink_external_identity(winner, ISSUER, SUBJECT, 0),
            store.unlink_external_identity(winner, ISSUER, SUBJECT, 0),
        )
        .unwrap();
        assert_ne!(a, b);
        assert!(
            store
                .lookup_external_identity(ISSUER, SUBJECT)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn external_identity_changes_check_the_revision_after_the_account_lock_is_released(
        pool: PgPool,
    ) {
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        store.create_user(account(alice)).await.unwrap();
        assert!(
            store
                .link_external_identity(alice, ISSUER, SUBJECT, 0)
                .await
                .unwrap()
        );
        let mut pending = pool.begin().await.unwrap();
        sqlx::query(
            "UPDATE users SET credential_version = credential_version + 1 WHERE user_id = $1",
        )
        .bind(alice.as_str())
        .execute(&mut *pending)
        .await
        .unwrap();
        let mut unlink = store.unlink_external_identity(alice, ISSUER, SUBJECT, 0);
        tokio::select! {
            result = &mut unlink => panic!("identity unlink finished before the revision update: {result:?}"),
            () = until(&pool, LOCK_WAITERS, 1) => {}
        }
        pending.commit().await.unwrap();
        assert!(!unlink.await.unwrap());
        assert_eq!(
            store.linked_external_identities(alice).await.unwrap(),
            [(ISSUER.to_owned(), SUBJECT.to_owned())]
        );
    }
}

mod registration_invitations {
    use super::*;
    use asaroton_core::ruma::UserId;

    const DIGEST: &str = "3623a2254730d868eee7c91dede1e31415da3decfcf3c59ed7f209d0d5c44ed4";

    async fn database_now(pool: &PgPool) -> i64 {
        sqlx::query_scalar("SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn acceptance(pool: &PgPool, id: &UserId) -> Option<(String, String, i64)> {
        sqlx::query_as(
            "SELECT version, url, accepted_ts FROM registration_terms_acceptances WHERE user_id = $1",
        )
        .bind(id.as_str())
        .fetch_optional(pool)
        .await
        .unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn registration_email_migration_preserves_existing_add_proofs_and_legacy_removal(
        pool: PgPool,
    ) {
        use asaroton_store::{ThreepidBinding, ThreepidPurpose, ThreepidStore, postgres::MIGRATOR};

        MIGRATOR.run_to(35, &pool).await.unwrap();
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        store.create_user(account(alice)).await.unwrap();
        let proof = email_verification();
        sqlx::query(
            "INSERT INTO threepid_sessions (sid, client_secret, medium, address, token_hash,
            send_attempt, created_ts, last_sent_ts, expires_ts, validated_at)
            VALUES ($1, $2, 'email', $3, $4, 1, 0, 0, $5, 123)",
        )
        .bind(&proof.sid)
        .bind(&proof.client_secret)
        .bind(&proof.address)
        .bind(&proof.token_hash)
        .bind(proof.expires_ts)
        .execute(&pool)
        .await
        .unwrap();
        MIGRATOR.run_to(36, &pool).await.unwrap();
        let original = store
            .threepid_session_for("client", "email", &proof.address)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.purpose, ThreepidPurpose::Add);
        assert_eq!(original.validated_at, Some(123));
        let registration = asaroton_store::ThreepidSession {
            purpose: ThreepidPurpose::Registration,
            sid: "register".into(),
            ..original.clone()
        };
        save_threepid_session(&store, registration.clone()).await;
        assert_eq!(
            store
                .threepid_session_for_purpose(
                    "client",
                    "email",
                    &proof.address,
                    ThreepidPurpose::Registration
                )
                .await
                .unwrap(),
            Some(registration)
        );
        assert_eq!(
            store
                .bind_validated_threepid(alice, "register", "client")
                .await
                .unwrap(),
            ThreepidBinding::UnknownOrExpired
        );
        assert_eq!(
            store
                .bind_validated_threepid(alice, &original.sid, "client")
                .await
                .unwrap(),
            ThreepidBinding::Bound
        );
        assert!(
            store
                .delete_legacy_email_alias(alice, &original.address)
                .await
                .unwrap()
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn registration_email_consumes_only_a_current_signup_proof_with_terms_and_invitation(
        pool: PgPool,
    ) {
        use asaroton_store::{
            Error, RegistrationEmail, ThreepidPurpose, ThreepidSession, ThreepidStore,
        };
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let carol = user_id!("@carol:example.org");
        let address = "Alice@example.org";
        let proof = ThreepidSession {
            address: address.into(),
            validated_at: Some(123),
            ..email_verification()
        };
        save_threepid_session(&store, proof.clone()).await;
        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        let create = |id, sid, client_secret| {
            store.create_user_with_registration_evidence(
                account(id),
                Some(DIGEST),
                Some(("v1", "https://example.org/terms")),
                Some(RegistrationEmail::ClassicSession { sid, client_secret }),
            )
        };
        assert!(matches!(
            create(alice, "first", "client").await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        let registration = ThreepidSession {
            sid: "registration".into(),
            purpose: ThreepidPurpose::Registration,
            validated_at: None,
            ..proof.clone()
        };
        save_threepid_session(&store, registration.clone()).await;
        assert!(matches!(
            create(alice, "registration", "client").await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        let expired = ThreepidSession {
            purpose: ThreepidPurpose::Registration,
            address: "expired@example.org".into(),
            sid: "expired".into(),
            expires_ts: 0,
            ..proof.clone()
        };
        save_threepid_session(&store, expired).await;
        assert!(matches!(
            create(alice, "expired", "client").await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        store
            .confirm_threepid_session("registration", "client", &registration.token_hash, 5)
            .await
            .unwrap();
        assert!(matches!(
            create(alice, "registration", "wrong").await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(!store.user_exists(alice).await.unwrap());
        assert!(acceptance(&pool, alice).await.is_none());

        store.create_user(account(bob)).await.unwrap();
        assert!(matches!(
            create(bob, "registration", "client").await,
            Err(Error::AlreadyExists("user"))
        ));
        let current = store
            .threepid_session("registration")
            .await
            .unwrap()
            .unwrap();
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(
            create(alice, "registration", "client")
                .await
                .unwrap()
                .is_some()
        );
        let bound = store.user_threepids(alice).await.unwrap();
        assert_eq!(bound.len(), 1);
        assert_eq!(bound[0].address, address);
        assert_eq!(Some(bound[0].validated_at), current.validated_at);
        assert!(acceptance(&pool, alice).await.is_some());
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(
            store
                .threepid_session("registration")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.threepid_session("first").await.unwrap(), Some(proof));

        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        assert!(matches!(
            create(carol, "registration", "client").await,
            Err(Error::InvalidRegistrationEmailProof)
        ));
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn registration_email_preserves_exact_mailbox_ownership_under_concurrent_signups(
        pool: PgPool,
    ) {
        use asaroton_store::{Error, RegistrationEmail::VerifiedAddress, ThreepidStore};
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let carol = user_id!("@carol:example.org");
        let address = "Alice@example.org";
        let folded = "alice@example.org";
        let register = |id, address| {
            store.create_user_with_registration_evidence(
                account(id),
                None,
                Some(("v1", "https://example.org/terms")),
                Some(VerifiedAddress(address)),
            )
        };
        let (a, b) = tokio::join!(register(alice, address), register(bob, address));
        let (owner, other) = match (a, b) {
            (Ok(Some(_)), Err(Error::RegistrationEmailInUse)) => (alice, bob),
            (Err(Error::RegistrationEmailInUse), Ok(Some(_))) => (bob, alice),
            other => panic!("unexpected registration results {other:?}"),
        };
        assert_eq!(
            store
                .threepid_owner("email", address)
                .await
                .unwrap()
                .as_deref(),
            Some(owner)
        );
        assert!(!store.user_exists(other).await.unwrap());
        assert!(acceptance(&pool, other).await.is_none());
        store.set_locked(owner, true).await.unwrap();
        assert!(matches!(
            register(other, address).await,
            Err(Error::RegistrationEmailInUse)
        ));
        assert!(matches!(
            register(carol, folded).await,
            Err(Error::RegistrationEmailInUse)
        ));
        assert!(
            !store
                .delete_legacy_email_alias(owner, folded)
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .threepid_owner("email", address)
                .await
                .unwrap()
                .as_deref(),
            Some(owner)
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn registration_email_confirmation_and_delivery_follow_the_winning_send_attempt(
        pool: PgPool,
    ) {
        use asaroton_store::{
            ThreepidConfirmation::*, ThreepidIssue, ThreepidPurpose, ThreepidSession, ThreepidStore,
        };
        let store = PostgresStore::from_pool(pool);
        let first = ThreepidSession {
            purpose: ThreepidPurpose::Registration,
            ..email_verification()
        };
        let simultaneous = ThreepidSession {
            sid: "parallel".into(),
            token_hash: "11".repeat(32),
            ..first.clone()
        };
        let (a, b) = tokio::try_join!(
            store.put_threepid_session(first.clone(), 0),
            store.put_threepid_session(simultaneous, 0)
        )
        .unwrap();
        let delivery = match (a, b) {
            (ThreepidIssue::Send(delivery), ThreepidIssue::InFlight)
            | (ThreepidIssue::InFlight, ThreepidIssue::Send(delivery)) => delivery,
            other => panic!("unexpected results of simultaneous mail requests {other:?}"),
        };
        let sid = delivery.sid.clone();
        assert!(store.threepid_session(&sid).await.unwrap().is_none());
        delivery.commit().await.unwrap();
        assert!(matches!(
            store.put_threepid_session(first, 0).await.unwrap(),
            ThreepidIssue::Reuse(existing) if existing == sid
        ));

        let original = store.threepid_session(&sid).await.unwrap().unwrap();
        let replacement = ThreepidSession {
            sid: "unused-proposal".into(),
            send_attempt: 2,
            token_hash: "22".repeat(32),
            ..original.clone()
        };
        assert!(matches!(
            store.put_threepid_session(replacement.clone(), 60_000).await.unwrap(),
            ThreepidIssue::RetryAfter(duration) if !duration.is_zero()
        ));
        let ThreepidIssue::Send(delivery) = store
            .put_threepid_session(replacement.clone(), 0)
            .await
            .unwrap()
        else {
            panic!("resend should deliver")
        };
        assert_eq!(delivery.sid, sid);
        delivery.commit().await.unwrap();
        assert_eq!(
            store
                .confirm_threepid_session(&sid, "wrong", &replacement.token_hash, 2)
                .await
                .unwrap(),
            UnknownOrExpired
        );
        assert_eq!(
            store
                .confirm_threepid_session(&sid, "client", &original.token_hash, 2)
                .await
                .unwrap(),
            WrongCode
        );
        assert_eq!(
            store
                .confirm_threepid_session(&sid, "client", &replacement.token_hash, 2)
                .await
                .unwrap(),
            Confirmed(None)
        );
        let confirmed = store.threepid_session(&sid).await.unwrap().unwrap();
        assert_eq!(confirmed.failures, 1);
        assert_eq!(confirmed.created_ts, original.created_ts);
        assert!(matches!(
            store.put_threepid_session(ThreepidSession { send_attempt: 3, ..replacement }, 0).await.unwrap(),
            ThreepidIssue::Reuse(existing) if existing == sid
        ));
        assert_eq!(store.threepid_session(&sid).await.unwrap(), Some(confirmed));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn registration_email_failed_delivery_preserves_the_prior_code_and_concurrent_failed_attempts(
        pool: PgPool,
    ) {
        use asaroton_store::{
            ThreepidConfirmation::*, ThreepidIssue, ThreepidSession, ThreepidStore,
        };
        let store = PostgresStore::from_pool(pool.clone());
        let original = ThreepidSession {
            next_link: Some("https://example.org/first".into()),
            ..email_verification()
        };
        let sid = &original.sid;
        let ThreepidIssue::Send(first) = store
            .put_threepid_session(original.clone(), 0)
            .await
            .unwrap()
        else {
            panic!("a new code needs delivery")
        };
        assert!(matches!(
            store
                .put_threepid_session(original.clone(), 0)
                .await
                .unwrap(),
            ThreepidIssue::InFlight
        ));
        first.rollback().await.unwrap();
        assert!(store.threepid_session(sid).await.unwrap().is_none());

        save_threepid_session(&store, original.clone()).await;
        assert_eq!(
            store
                .confirm_threepid_session(sid, "client", "wrong", 5)
                .await
                .unwrap(),
            WrongCode
        );
        let replacement = ThreepidSession {
            token_hash: "aa".repeat(32),
            send_attempt: 2,
            last_sent_ts: now_ts(),
            expires_ts: original.expires_ts + 500,
            next_link: Some("https://example.org/second".into()),
            ..original.clone()
        };
        let ThreepidIssue::Send(failed) = store
            .put_threepid_session(replacement.clone(), 0)
            .await
            .unwrap()
        else {
            panic!("a newer attempt needs delivery")
        };
        assert!(matches!(
            store
                .put_threepid_session(original.clone(), 0)
                .await
                .unwrap(),
            ThreepidIssue::InFlight
        ));

        let (waiting_store, checking_sid) = (store.clone(), original.sid.clone());
        let confirming = tokio::spawn(async move {
            waiting_store
                .confirm_threepid_session(&checking_sid, "client", "wrong", 5)
                .await
                .unwrap()
        });
        until(&pool, LOCK_WAITERS, 1).await;
        failed.rollback().await.unwrap();
        assert_eq!(confirming.await.unwrap(), WrongCode);
        assert_eq!(
            store.threepid_session(sid).await.unwrap(),
            Some(ThreepidSession {
                failures: 2,
                ..original.clone()
            })
        );

        // A cancelled request drops its transaction, releasing the reservation too.
        let ThreepidIssue::Send(interrupted) = store
            .put_threepid_session(replacement.clone(), 0)
            .await
            .unwrap()
        else {
            panic!("the failed attempt should be retryable")
        };
        drop(interrupted);
        assert_eq!(
            store
                .confirm_threepid_session(sid, "client", &replacement.token_hash, 5)
                .await
                .unwrap(),
            WrongCode
        );
        assert_eq!(
            store
                .confirm_threepid_session(sid, "client", &original.token_hash, 5)
                .await
                .unwrap(),
            Confirmed(original.next_link)
        );
        assert!(matches!(
            store.put_threepid_session(replacement, 0).await.unwrap(),
            ThreepidIssue::Reuse(_)
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn registration_terms_record_the_version_url_and_database_time_for_new_acceptances(
        pool: PgPool,
    ) {
        use asaroton_store::postgres::MIGRATOR;

        MIGRATOR.run_to(34, &pool).await.unwrap();
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let carol = user_id!("@carol:example.org");
        let previous = store.create_user(account(alice)).await.unwrap();
        MIGRATOR.run_to(35, &pool).await.unwrap();
        assert_eq!(store.get_user(alice).await.unwrap(), Some(previous));
        assert!(acceptance(&pool, alice).await.is_none());

        let terms = ("2026-12", "https://example.org/terms?revision=December");
        let before = database_now(&pool).await;
        let created = store
            .create_user_with_registration_evidence(account(bob), None, Some(terms), None)
            .await
            .unwrap()
            .unwrap();
        let after = database_now(&pool).await;
        assert_eq!(created.user_id, bob);
        let (version, url, accepted_ts) = acceptance(&pool, bob).await.unwrap();
        assert_eq!((version.as_str(), url.as_str()), terms);
        assert!((before..=after).contains(&accepted_ts));

        assert!(
            store
                .create_user_with_registration_evidence(account(carol), None, None, None)
                .await
                .unwrap()
                .is_some()
        );
        assert!(acceptance(&pool, carol).await.is_none());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn registration_terms_and_an_invitation_commit_only_with_a_new_account(pool: PgPool) {
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let carol = user_id!("@carol:example.org");
        let previous_terms = ("first", "https://example.org/first");
        let current_terms = ("second", "https://example.org/second");
        store
            .create_user_with_registration_evidence(
                account(alice),
                None,
                Some(previous_terms),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        let previous = acceptance(&pool, alice).await.unwrap();
        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        let register = |id, terms| {
            store.create_user_with_registration_evidence(
                account(id),
                Some(DIGEST),
                Some(terms),
                None,
            )
        };
        assert!(matches!(
            register(alice, current_terms).await,
            Err(asaroton_store::Error::AlreadyExists("user"))
        ));
        assert_eq!(acceptance(&pool, alice).await, Some(previous));
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());

        // An acceptance constraint failure after inserting the account rolls it back too.
        assert!(register(bob, ("", current_terms.1)).await.is_err());
        assert!(!store.user_exists(bob).await.unwrap());
        assert!(acceptance(&pool, bob).await.is_none());
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());

        assert!(register(bob, current_terms).await.unwrap().is_some());
        let (version, url, _) = acceptance(&pool, bob).await.unwrap();
        assert_eq!((version.as_str(), url.as_str()), current_terms);
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(register(carol, current_terms).await.unwrap().is_none());
        assert!(!store.user_exists(carol).await.unwrap());
        assert!(acceptance(&pool, carol).await.is_none());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn lifetime_is_positive_and_measured_from_the_database_clock(pool: PgPool) {
        let store = PostgresStore::from_pool(pool.clone());
        for lifetime_ms in [0, -1, i64::MAX] {
            assert!(matches!(
                store
                    .issue_registration_invitation(DIGEST, lifetime_ms)
                    .await,
                Err(asaroton_store::Error::Refused(_))
            ));
        }
        let before = database_now(&pool).await;
        store
            .issue_registration_invitation(DIGEST, 60_000)
            .await
            .unwrap();
        let after = database_now(&pool).await;
        let expiry: i64 =
            sqlx::query_scalar("SELECT expires_ts FROM registration_invitations WHERE digest = $1")
                .bind(DIGEST)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!((before + 60_000..=after + 60_000).contains(&expiry));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn username_conflict_preserves_the_invitation_for_a_successful_retry(pool: PgPool) {
        let store = PostgresStore::from_pool(pool);
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let carol = user_id!("@carol:example.org");
        store.create_user(account(alice)).await.unwrap();
        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        assert!(matches!(
            store
                .create_user_with_invitation(account(alice), DIGEST)
                .await,
            Err(asaroton_store::Error::AlreadyExists("user"))
        ));
        assert!(store.registration_invitation_valid(DIGEST).await.unwrap());

        let created = store
            .create_user_with_invitation(account(bob), DIGEST)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(created.user_id, bob);
        assert_eq!(store.get_user(bob).await.unwrap(), Some(created));
        assert_eq!(
            store.get_password_hash(bob).await.unwrap().as_deref(),
            Some("new-hash")
        );
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(
            store
                .create_user_with_invitation(account(carol), DIGEST)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!store.user_exists(carol).await.unwrap());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn unknown_and_expired_invitations_leave_no_account(pool: PgPool) {
        let store = PostgresStore::from_pool(pool.clone());
        let alice = user_id!("@alice:example.org");
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(
            store
                .create_user_with_invitation(account(alice), DIGEST)
                .await
                .unwrap()
                .is_none()
        );

        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        sqlx::query("UPDATE registration_invitations SET expires_ts = 0 WHERE digest = $1")
            .bind(DIGEST)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
        assert!(
            store
                .create_user_with_invitation(account(alice), DIGEST)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!store.user_exists(alice).await.unwrap());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn concurrent_registrations_create_only_one_account_per_invitation(pool: PgPool) {
        let store = PostgresStore::from_pool(pool);
        store
            .issue_registration_invitation(DIGEST, 300_000)
            .await
            .unwrap();
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");
        let (first, second) = tokio::try_join!(
            store.create_user_with_invitation(account(alice), DIGEST),
            store.create_user_with_invitation(account(bob), DIGEST),
        )
        .unwrap();
        assert_ne!(first.is_some(), second.is_some());
        assert_eq!(store.get_user(alice).await.unwrap(), first);
        assert_eq!(store.get_user(bob).await.unwrap(), second);
        assert!(!store.registration_invitation_valid(DIGEST).await.unwrap());
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn users_devices_tokens(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    let alice = user_id!("@alice:example.org");
    let user = store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: Some("$argon2$fake".into()),
            display_name: Some("Alice".into()),
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    assert_eq!(user.user_id, alice);
    assert!(matches!(
        store
            .create_user(NewUser {
                user_id: alice.to_owned(),
                password_hash: None,
                display_name: None,
                is_admin: false,
                is_guest: false,
                appservice_id: None
            })
            .await,
        Err(asaroton_store::Error::AlreadyExists("user"))
    ));
    assert_eq!(
        store.get_password_hash(alice).await.unwrap().as_deref(),
        Some("$argon2$fake")
    );
    assert_eq!(store.count_users().await.unwrap(), 1);

    let dev = store
        .create_device(alice, device_id!("DEV1"), Some("Laptop"))
        .await
        .unwrap();
    assert_eq!(dev.display_name.as_deref(), Some("Laptop"));
    store
        .touch_device(alice, device_id!("DEV1"), Some("127.0.0.1"), Some("ua"))
        .await
        .unwrap();
    let dev = store
        .get_device(alice, device_id!("DEV1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dev.last_seen_ip.as_deref(), Some("127.0.0.1"));

    let token = AccessToken {
        token: "tok1".into(),
        user_id: alice.to_owned(),
        device_id: Some(device_id!("DEV1").to_owned()),
        created_ts: now_ts(),
        expires_ts: None,
        refresh_token: None,
        puppets_user_id: None,
        grant: asaroton_store::TokenGrant::Classic,
    };
    store.create_access_token(token.clone()).await.unwrap();
    assert_eq!(
        store.get_access_token("tok1").await.unwrap().unwrap(),
        token
    );
    store
        .delete_devices(alice, &[device_id!("DEV1").to_owned()], &[])
        .await
        .unwrap();
    assert!(store.get_access_token("tok1").await.unwrap().is_none());
    assert!(store.list_devices(alice).await.unwrap().is_empty());

    store
        .set_profile(alice, Some(Some("Alice B")), Some(None))
        .await
        .unwrap();
    assert_eq!(
        store
            .get_user(alice)
            .await
            .unwrap()
            .unwrap()
            .display_name
            .as_deref(),
        Some("Alice B")
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn account_lock_and_suspension_flags(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    let alice = user_id!("@alice:example.org");
    let created = store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    assert!(!created.is_locked && !created.is_suspended);
    let flags = |u: asaroton_store::User| (u.is_locked, u.is_suspended);
    assert_eq!(
        flags(store.get_user(alice).await.unwrap().unwrap()),
        (false, false),
        "a new account is neither locked nor suspended"
    );

    store.set_locked(alice, true).await.unwrap();
    assert_eq!(
        flags(store.get_user(alice).await.unwrap().unwrap()),
        (true, false)
    );
    store.set_suspended(alice, true).await.unwrap();
    assert_eq!(
        flags(store.get_user(alice).await.unwrap().unwrap()),
        (true, true),
        "the two are independent"
    );
    store.set_locked(alice, false).await.unwrap();
    assert_eq!(
        flags(store.get_user(alice).await.unwrap().unwrap()),
        (false, true)
    );
    let (listed, _) = store
        .list_users(&asaroton_store::UserListQuery {
            name: None,
            include_guests: true,
            include_deactivated: true,
            admins_only: false,
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(
        listed.into_iter().map(flags).collect::<Vec<_>>(),
        [(false, true)],
        "the admin listing reads them too"
    );
    store.set_suspended(alice, false).await.unwrap();
    assert_eq!(
        flags(store.get_user(alice).await.unwrap().unwrap()),
        (false, false)
    );

    // No account: nothing to change, and no row appears.
    let nobody = user_id!("@nobody:example.org");
    store.set_locked(nobody, true).await.unwrap();
    store.set_suspended(nobody, true).await.unwrap();
    assert!(store.get_user(nobody).await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn persists_rooms_and_state(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    for version in [
        RoomVersionId::V1,
        RoomVersionId::V6,
        RoomVersionId::V11,
        RoomVersionId::V12,
    ] {
        let d = build_room(&store, &version).await;
        let room_id = d.room_id.clone().unwrap();
        let alice = user_id!("@alice:example.org");
        let bob = user_id!("@bob:example.org");

        // Round trip: same event ID and identical signed JSON.
        for pdu in &d.events {
            let stored = store.get_event(pdu.event_id()).await.unwrap().unwrap();
            assert_eq!(stored.pdu.event_id(), pdu.event_id(), "{version}");
            assert_eq!(stored.pdu.raw(), pdu.raw(), "{version}");
            assert_eq!(stored.pdu.room_id(), pdu.room_id());
            assert!(!stored.outlier && !stored.redacted);
        }

        // Current state and memberships.
        let cs = store.current_state(&room_id).await.unwrap();
        assert_eq!(
            cs.len(),
            5,
            "{version}: create, 2 members, power levels, join rules"
        );
        let m = store.get_membership(&room_id, bob).await.unwrap().unwrap();
        assert_eq!(m.membership, MembershipState::Join);
        let am = store
            .get_membership(&room_id, alice)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(am.display_name.as_deref(), Some("Alice"));
        assert!(
            store
                .rooms_for_user(bob, "join")
                .await
                .unwrap()
                .contains(&room_id)
        );
        assert_eq!(store.joined_member_count(&room_id).await.unwrap(), 2);
        assert_eq!(
            store.servers_in_room(&room_id).await.unwrap(),
            vec![server_name!("example.org").to_owned()]
        );

        // State groups: the state at the last event's group equals the current state.
        let last = store
            .get_event(d.events.last().unwrap().event_id())
            .await
            .unwrap()
            .unwrap();
        let at_group = store
            .state_at_group(last.state_group.unwrap())
            .await
            .unwrap();
        assert_eq!(at_group.len(), 5);
        // State before bob's join lacks bob.
        let bob_join = &d.events[5];
        let before = store
            .state_group_before(bob_join.event_id())
            .await
            .unwrap()
            .unwrap();
        let before_state = store.state_at_group(before).await.unwrap();
        assert_eq!(before_state.len(), 4);
        assert!(!before_state.iter().any(|e| e.state_key == bob.as_str()));
        let filtered = store
            .state_at_group_filtered(before, &[(StateEventType::RoomJoinRules, String::new())])
            .await
            .unwrap();
        assert_eq!(filtered.len(), 1);

        // Auth chain of the last message: the create, alice's membership chain, power levels, join rules, bob's member.
        let chain = store
            .auth_chain(&[last.event_id().to_owned()])
            .await
            .unwrap();
        assert!(chain.len() >= 3, "{version}: {chain:?}");
        assert!(!chain.contains(&last.event_id().to_owned()));

        // Extremities and graph walks.
        assert_eq!(
            store.forward_extremities(&room_id).await.unwrap(),
            vec![last.event_id().to_owned()]
        );
        assert!(
            store
                .missing_prev_events(&room_id)
                .await
                .unwrap()
                .is_empty()
        );
        let back = store
            .backfill_from(&room_id, &[last.event_id().to_owned()], 3)
            .await
            .unwrap();
        assert_eq!(back.len(), 3);
        assert_eq!(back[0].event_id(), last.event_id());
        assert!(back[0].pdu.depth() > back[2].pdu.depth());

        // Timeline ranges.
        let all = store
            .room_events_in_range(&room_id, 0, None, Direction::Forwards, 100)
            .await
            .unwrap();
        assert_eq!(all.len(), 7);
        let newest_two = store
            .room_events_in_range(&room_id, i64::MAX, None, Direction::Backwards, 2)
            .await
            .unwrap();
        assert_eq!(newest_two[0].event_id(), last.event_id());
        assert_eq!(newest_two.len(), 2);
        let rooms = store
            .rooms_with_events_in_range(std::slice::from_ref(&room_id), 0, i64::MAX)
            .await
            .unwrap();
        assert_eq!(rooms, vec![room_id.clone()]);

        // Redaction in place.
        let msg = &d.events[4];
        let redacted = redaction::redact_pdu(msg, &d.rules, None).unwrap();
        store.redact_event(msg.event_id(), &redacted).await.unwrap();
        let stored = store.get_event(msg.event_id()).await.unwrap().unwrap();
        assert!(stored.redacted);
        assert_eq!(stored.pdu.content().get(), "{}");

        // Persisting again is a no-op.
        let again = store
            .persist_event(PersistEvent {
                pdu: msg.clone(),
                state: EventState::Outlier,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await
            .unwrap();
        assert_eq!(again.stream_ordering, stored.stream_ordering);

        // Aliases.
        let alias = room_alias_id!("#room:example.org").to_owned();
        let _ = store.delete_alias(&alias).await;
        store
            .create_alias(RoomAlias {
                alias: alias.clone(),
                room_id: room_id.clone(),
                creator: Some(alice.to_owned()),
            })
            .await
            .unwrap();
        assert_eq!(
            store.get_alias(&alias).await.unwrap().unwrap().room_id,
            room_id
        );
        assert!(matches!(
            store
                .create_alias(RoomAlias {
                    alias: alias.clone(),
                    room_id: room_id.clone(),
                    creator: None
                })
                .await,
            Err(asaroton_store::Error::AlreadyExists("alias"))
        ));
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn a_signature_added_later_is_kept_with_the_stored_event(pool: PgPool) {
    // A policy server's signature, obtained after the event was first stored.
    let store = PostgresStore::from_pool(pool.clone());
    let d = build_room(&store, &RoomVersionId::V11).await;
    let (hello, hi) = (&d.events[4], &d.events[6]);
    let redacted = redaction::redact_pdu(hi, &d.rules, None).unwrap();
    store.redact_event(hi.event_id(), &redacted).await.unwrap();

    for ev in [hello, hi] {
        for _ in 0..2 {
            store
                .add_event_signature(
                    ev.event_id(),
                    "ps.example.org",
                    "ed25519:policy_server",
                    "c2ln",
                )
                .await
                .unwrap();
        }
    }
    let signatures = |json: &str| -> serde_json::Value {
        serde_json::from_str::<serde_json::Value>(json).unwrap()["signatures"].clone()
    };
    let (json, original): (String, Option<String>) =
        sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = $1")
            .bind(hello.event_id().as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(original.is_none());
    let sigs = signatures(&json);
    assert_eq!(sigs["ps.example.org"]["ed25519:policy_server"], "c2ln");
    assert!(
        sigs["example.org"].is_object(),
        "the sender's signature stays"
    );
    let stored = store.get_event(hello.event_id()).await.unwrap().unwrap();
    assert_eq!(stored.pdu.event_id(), hello.event_id());
    assert_eq!(
        stored.pdu.content().get(),
        hello.content().get(),
        "the content is untouched"
    );

    // A redacted event gets it too, and stays redacted. Its content is nowhere any more.
    let (json, original): (String, Option<String>) =
        sqlx::query_as("SELECT json, original_json FROM events WHERE event_id = $1")
            .bind(hi.event_id().as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        signatures(&json)["ps.example.org"]["ed25519:policy_server"],
        "c2ln"
    );
    assert_eq!(original.as_deref(), Some("{}"));
    assert!(
        store
            .get_event(hi.event_id())
            .await
            .unwrap()
            .unwrap()
            .redacted
    );

    // An event that is not there: nothing happens.
    let unknown: OwnedEventId = "$unknown".try_into().unwrap();
    store
        .add_event_signature(&unknown, "ps.example.org", "ed25519:policy_server", "c2ln")
        .await
        .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn tracks_missing_prev_events_and_outliers(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    let d = build_room(&store, &RoomVersionId::V10).await;
    let room_id = d.room_id.clone().unwrap();
    let alice = user_id!("@alice:example.org");
    // An event whose prev event we do not have.
    let ghost: OwnedEventId = "$ghostghostghostghostghostghostghostghostghs"
        .try_into()
        .unwrap();
    let pdu = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room_id.clone())
        .content(&json!({ "msgtype": "m.text", "body": "from the void" }))
        .unwrap()
        .prev_events(vec![ghost.clone()])
        .auth_events(
            d.events
                .iter()
                .take(3)
                .map(|e| e.event_id().to_owned())
                .collect::<Vec<_>>(),
        )
        .depth(UInt::from(99u32))
        .build(&d.rules, &d.key, server_name!("example.org"))
        .unwrap();
    store
        .persist_event(PersistEvent {
            pdu: pdu.clone(),
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();
    let stored = store.get_event(pdu.event_id()).await.unwrap().unwrap();
    assert!(stored.outlier && stored.state_group.is_none());
    assert_eq!(
        store.missing_prev_events(&room_id).await.unwrap(),
        vec![ghost.clone()]
    );
    // Outliers are not backward extremities, and not in the timeline.
    assert!(
        store
            .backward_extremities(&room_id)
            .await
            .unwrap()
            .is_empty()
    );
    let all = store
        .room_events_in_range(&room_id, 0, None, Direction::Forwards, 100)
        .await
        .unwrap();
    assert!(all.iter().all(|e| e.event_id() != pdu.event_id()));

    // De-outlier by persisting again with state.
    let again = store
        .persist_event(PersistEvent {
            pdu: pdu.clone(),
            state: EventState::Existing(d.state_group.unwrap()),
            soft_failed: true,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();
    assert_eq!(again.state_group, d.state_group);
    let stored = store.get_event(pdu.event_id()).await.unwrap().unwrap();
    assert!(!stored.outlier && stored.soft_failed);
    assert_eq!(
        store.backward_extremities(&room_id).await.unwrap(),
        vec![pdu.event_id().to_owned()]
    );

    // Backfilled events get negative stream orderings.
    let old = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room_id.clone())
        .content(&json!({ "msgtype": "m.text", "body": "ancient" }))
        .unwrap()
        .depth(UInt::from(0u32))
        .build(&d.rules, &d.key, server_name!("example.org"))
        .unwrap();
    let p = store
        .persist_event(PersistEvent {
            pdu: old,
            state: EventState::Outlier,
            soft_failed: false,
            backfilled: true,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        })
        .await
        .unwrap();
    assert!(p.stream_ordering < 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn account_data_and_filters(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    let alice = user_id!("@alice:example.org");
    let room: OwnedRoomId = "!r:example.org".try_into().unwrap();
    let s1 = store
        .set_account_data(alice, None, "m.push_rules", &json!({ "global": {} }))
        .await
        .unwrap();
    let s2 = store
        .set_account_data(
            alice,
            Some(&room),
            "m.fully_read",
            &json!({ "event_id": "$x" }),
        )
        .await
        .unwrap();
    assert!(s2 > s1);
    let s3 = store
        .set_account_data(
            alice,
            None,
            "m.push_rules",
            &json!({ "global": { "override": [] } }),
        )
        .await
        .unwrap();
    assert!(s3 > s2);
    let got = store
        .get_account_data(alice, None, "m.push_rules")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.content["global"]["override"], json!([]));
    let since = store.account_data_since(alice, s1).await.unwrap();
    assert_eq!(since.len(), 2);
    assert_eq!(since[0].room_id.as_ref(), Some(&room));
    assert_eq!(store.max_account_data_stream_id().await.unwrap(), s3);

    let f1 = store
        .create_filter(alice, &json!({ "room": {} }))
        .await
        .unwrap();
    let f2 = store
        .create_filter(alice, &json!({ "presence": {} }))
        .await
        .unwrap();
    assert_eq!((f1, f2), (1, 2));
    assert_eq!(
        store.get_filter(alice, 2).await.unwrap().unwrap(),
        json!({ "presence": {} })
    );
    assert!(store.get_filter(alice, 3).await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn concurrent_filter_creations_preserve_each_filter(pool: PgPool) {
    let alice = user_id!("@alice:example.org");
    // A migrated account can already have a saved filter with a high numeric ID.
    sqlx::query("INSERT INTO filters (user_id, filter_id, filter_json) VALUES ($1, 150, '{}')")
        .bind(alice.as_str())
        .execute(&pool)
        .await
        .unwrap();
    let store = PostgresStore::from_pool(pool);
    let calls = (1..=16).map(|limit| {
        let store = &store;
        async move {
            let filter = json!({ "room": { "timeline": { "limit": limit } } });
            let id = store.create_filter(alice, &filter).await.unwrap();
            (id, filter)
        }
    });
    let mut ids = std::collections::HashSet::new();
    for (id, filter) in futures::future::join_all(calls).await {
        assert!(id > 150 && ids.insert(id));
        assert_eq!(store.get_filter(alice, id).await.unwrap(), Some(filter));
    }
    assert_eq!(store.get_filter(alice, 150).await.unwrap(), Some(json!({})));
}

include!("fixtures/pusher_rejection.rs");

#[sqlx::test(migrations = "./migrations")]
async fn gateway_rejection_only_removes_the_unchanged_pusher(pool: PgPool) {
    check_pusher_rejection(&PostgresStore::from_pool(pool))
        .await
        .unwrap();
}

include!("fixtures/signing_keys.rs");

#[sqlx::test(migrations = "./migrations")]
async fn first_openers_choose_one_local_signing_key(pool: PgPool) {
    check_initial_signing_key(&PostgresStore::from_pool(pool)).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn signing_keys(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    let key = LocalSigningKey {
        key_id: "ed25519:a1".try_into().unwrap(),
        seed_b64: "seed".into(),
        created_ts: 1,
        expired_ts: None,
    };
    store.add_local_signing_key(key.clone()).await.unwrap();
    assert_eq!(store.local_signing_keys().await.unwrap(), vec![key.clone()]);
    store
        .expire_local_signing_key("ed25519:a1", 5)
        .await
        .unwrap();
    assert_eq!(
        store.local_signing_keys().await.unwrap()[0].expired_ts,
        Some(5)
    );

    let remote = RemoteVerifyKey {
        server_name: server_name!("matrix.org").to_owned(),
        key_id: "ed25519:auto".try_into().unwrap(),
        verify_key_b64: "abc".into(),
        valid_until_ts: 100,
        expired_ts: None,
        fetched_ts: 1,
        fetched_from: server_name!("matrix.org").to_owned(),
        key_json: "{}".into(),
    };
    store
        .store_remote_verify_keys(vec![remote.clone()])
        .await
        .unwrap();
    let mut newer = remote.clone();
    newer.valid_until_ts = 50; // older validity never shrinks the cached one
    store.store_remote_verify_keys(vec![newer]).await.unwrap();
    let got = store
        .remote_verify_keys(server_name!("matrix.org"))
        .await
        .unwrap();
    assert_eq!(got[0].valid_until_ts, 100);
    let got = store
        .remote_verify_keys_for(server_name!("matrix.org"), &["ed25519:auto".into()])
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert!(
        store
            .remote_verify_keys_for(server_name!("matrix.org"), &["ed25519:other".into()])
            .await
            .unwrap()
            .is_empty()
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn completing_media_preserves_reservation_metadata(pool: PgPool) {
    use asaroton_store::MediaInfo;

    let store = PostgresStore::from_pool(pool);
    let reservation = MediaInfo {
        server_name: server_name!("example.org").to_owned(),
        media_id: "reserved".into(),
        user_id: Some(user_id!("@alice:example.org").to_owned()),
        content_type: None,
        size: None,
        upload_name: None,
        sha256: None,
        created_ts: 100,
        uploaded_ts: None,
        quarantined: true,
    };
    store.create_media(&reservation).await.unwrap();
    let upload = MediaInfo {
        content_type: Some("text/plain".into()),
        size: Some(5),
        upload_name: Some("hello.txt".into()),
        sha256: Some("digest".into()),
        uploaded_ts: Some(200),
        user_id: None,
        created_ts: 200,
        quarantined: false,
        ..reservation.clone()
    };
    store.complete_media_upload(&upload).await.unwrap();
    let stored = store
        .get_media(&reservation.server_name, &reservation.media_id)
        .await
        .unwrap();
    assert_eq!(
        stored,
        Some(MediaInfo {
            user_id: reservation.user_id,
            created_ts: reservation.created_ts,
            quarantined: reservation.quarantined,
            ..upload
        })
    );
}

/// The freeze of the unauthenticated media endpoints is recorded once: later starts get the
/// first time back, not their own.
#[sqlx::test(migrations = "./migrations")]
async fn the_legacy_media_freeze_is_recorded_once(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    assert_eq!(store.legacy_media_frozen_since(1_000).await.unwrap(), 1_000);
    assert_eq!(store.legacy_media_frozen_since(2_000).await.unwrap(), 1_000);
    assert_eq!(store.legacy_media_frozen_since(500).await.unwrap(), 1_000);
    // An import puts it earlier, never later.
    assert_eq!(store.freeze_legacy_media_since(1_500).await.unwrap(), 1_000);
    assert_eq!(store.freeze_legacy_media_since(700).await.unwrap(), 700);
    assert_eq!(store.legacy_media_frozen_since(900).await.unwrap(), 700);
}

#[sqlx::test]
async fn migrate_is_idempotent(pool: PgPool) {
    let store = PostgresStore::from_pool(pool);
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let _: OwnedUserId = user_id!("@x:example.org").to_owned();
}

#[sqlx::test(migrations = "./migrations")]
async fn queued_presence_and_typing_edus_are_replaced(pool: PgPool) {
    use asaroton_store::FederationStore;
    let store = PostgresStore::from_pool(pool);
    let dest: ruma::OwnedServerName = "remote.example.org".try_into().unwrap();
    let presence = |state: &str| json!({"edu_type": "m.presence", "content": {"push": [{"user_id": "@a:example.org", "presence": state}]}});
    store
        .enqueue_edu(std::slice::from_ref(&dest), &presence("online"))
        .await
        .unwrap();
    store
        .enqueue_edu(std::slice::from_ref(&dest), &presence("unavailable"))
        .await
        .unwrap();
    store
        .enqueue_edu(std::slice::from_ref(&dest), &presence("online"))
        .await
        .unwrap();
    store
        .enqueue_edu(std::slice::from_ref(&dest), &json!({"edu_type": "m.presence", "content": {"push": [{"user_id": "@b:example.org", "presence": "online"}]}}))
        .await
        .unwrap();
    store
        .enqueue_edu(
            std::slice::from_ref(&dest),
            &json!({"edu_type": "m.receipt", "content": {"!r:example.org": {}}}),
        )
        .await
        .unwrap();
    store
        .enqueue_edu(
            std::slice::from_ref(&dest),
            &json!({"edu_type": "m.receipt", "content": {"!r:example.org": {}}}),
        )
        .await
        .unwrap();
    let items = store.outbox_for(&dest, 100, 100, &[]).await.unwrap();
    // one presence row per user (the latest), both receipts kept
    assert_eq!(items.len(), 4, "{items:?}");
    let latest_a = items
        .iter()
        .filter_map(|i| match &i.kind {
            asaroton_store::OutboxKind::Edu(e) => Some(e),
            asaroton_store::OutboxKind::Pdu(_) => None,
        })
        .find(|e| {
            e.pointer("/content/push/0/user_id")
                .and_then(|u| u.as_str())
                == Some("@a:example.org")
        })
        .unwrap();
    assert_eq!(
        latest_a.pointer("/content/push/0/presence").unwrap(),
        "online"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn queued_typing_replacement_is_atomic_and_survives_old_acks(pool: PgPool) {
    use asaroton_store::{FederationStore, OutboxKind};

    let store = PostgresStore::from_pool(pool.clone());
    let dest = [
        server_name!("one.test").to_owned(),
        server_name!("two.test").to_owned(),
    ];
    let typing = |active: bool| {
        json!({"edu_type": "m.typing", "content": {
            "room_id": "!r:local.test", "user_id": "@a:local.test", "typing": active
        }})
    };
    store.enqueue_edu(&dest, &typing(true)).await.unwrap();
    let mut previous = Vec::new();
    for server in &dest {
        let rows = store.outbox_for(server, 0, 10, &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
        previous.push(rows);
    }

    // NOT VALID leaves the queued rows intact but rejects a new row for two.test.
    sqlx::query(
        "ALTER TABLE federation_outbox ADD CONSTRAINT fail_second
         CHECK (destination <> 'two.test') NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();
    let stopped = typing(false);
    assert!(store.enqueue_edu(&dest, &stopped).await.is_err());
    for (server, expected) in dest.iter().zip(&previous) {
        assert_eq!(
            &store.outbox_for(server, 0, 10, &[]).await.unwrap(),
            expected
        );
    }

    sqlx::query("ALTER TABLE federation_outbox DROP CONSTRAINT fail_second")
        .execute(&pool)
        .await
        .unwrap();
    let repeated = [dest[0].clone(), dest[1].clone(), dest[0].clone()];
    store.enqueue_edu(&repeated, &stopped).await.unwrap();
    let old_ids = previous.iter().map(|rows| rows[0].id).collect::<Vec<_>>();
    store.delete_outbox_items(&old_ids).await.unwrap();
    for server in &dest {
        let rows = store.outbox_for(server, 0, 10, &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!old_ids.contains(&rows[0].id));
        assert_eq!(rows[0].kind, OutboxKind::Edu(stopped.clone()));
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn queued_presence_batches_and_single_updates_do_not_replace_each_other(pool: PgPool) {
    use asaroton_store::{FederationStore, OutboxKind};

    let store = PostgresStore::from_pool(pool);
    let dest = [
        server_name!("one.test").to_owned(),
        server_name!("two.test").to_owned(),
    ];
    let update = |user: &str, state: &str| json!({"user_id": user, "presence": state});
    let presence =
        |push: Vec<serde_json::Value>| json!({"edu_type": "m.presence", "content": {"push": push}});
    let old = presence(vec![update("@a:local.test", "online")]);
    let batch = presence(vec![
        update("@a:local.test", "unavailable"),
        update("@b:local.test", "online"),
    ]);
    let new = presence(vec![update("@a:local.test", "offline")]);
    store.enqueue_edu(&dest, &old).await.unwrap();
    store.enqueue_edu(&dest, &batch).await.unwrap();
    store.enqueue_edu(&dest[..1], &new).await.unwrap();

    for (server, expected) in dest.iter().zip([[&batch, &new], [&old, &batch]]) {
        let rows = store.outbox_for(server, 0, 10, &[]).await.unwrap();
        let queued: Vec<_> = rows.into_iter().map(|row| row.kind).collect();
        assert_eq!(queued, expected.map(|edu| OutboxKind::Edu(edu.clone())));
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn queued_presence_replacements_serialize_across_destinations(pool: PgPool) {
    use asaroton_store::{FederationStore, OutboxKind};

    let store = PostgresStore::from_pool(pool.clone());
    let dest = [
        server_name!("one.test").to_owned(),
        server_name!("two.test").to_owned(),
    ];
    let reversed = [dest[1].clone(), dest[0].clone()];
    let presence = |state: &str| {
        json!({"edu_type": "m.presence", "content": {
            "push": [{"user_id": "@a:local.test", "presence": state}]
        }})
    };
    store.enqueue_edu(&dest, &presence("online")).await.unwrap();

    // Both calls must start before either can finish deleting the previous rows.
    // Two DELETEs using the same snapshot would miss each other's inserts.
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM federation_outbox FOR UPDATE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let away = presence("unavailable");
    let offline = presence("offline");
    let mut first = store.enqueue_edu(&dest, &away);
    tokio::select! {
        r = &mut first => panic!("first replacement finished before release: {r:?}"),
        () = until(&pool, LOCK_WAITERS, 1) => {}
    }
    let mut second = store.enqueue_edu(&reversed, &offline);
    tokio::select! {
        r = &mut second => panic!("second replacement finished before release: {r:?}"),
        () = until(&pool, LOCK_WAITERS, 2) => {}
    }
    gate.rollback().await.unwrap();
    tokio::try_join!(first, second).unwrap();
    for server in &dest {
        let rows = store.outbox_for(server, 0, 10, &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, OutboxKind::Edu(offline.clone()));
    }
}

/// The service expands a wildcard before delivery. A device can disappear between the two.
#[sqlx::test(migrations = "./migrations")]
async fn to_device_delivery_skips_a_removed_target_and_keeps_its_sibling(pool: PgPool) {
    use asaroton_store::E2eeStore;

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:local.test");
    let sender = user_id!("@bob:remote.example");
    let (gone, kept) = (device_id!("A"), device_id!("B"));
    store.create_user(account(alice)).await.unwrap();
    for device in [gone, kept] {
        store.create_device(alice, device, None).await.unwrap();
    }
    let targets = store.list_devices(alice).await.unwrap();
    assert_eq!(targets.len(), 2);
    store
        .delete_devices(alice, &[gone.to_owned()], &[])
        .await
        .unwrap();

    let content = json!({"source": "local"});
    let local = |device| store.add_to_device_message(alice, device, alice, "m.test", &content);
    let skipped = local(gone).await.unwrap();
    let delivered = local(kept).await.unwrap();
    let remote = || {
        let rows = targets
            .iter()
            .map(|d| {
                (
                    alice.to_owned(),
                    d.device_id.clone(),
                    json!({"device": d.device_id}),
                )
            })
            .collect();
        store.add_remote_to_device_messages(sender.server_name(), "mixed", sender, "m.test", rows)
    };
    let newest = remote().await.unwrap().unwrap();

    // Inspect the table before re-creating the device. A reader filtering by live devices
    // could hide rows that will never be acknowledged.
    let rows: Vec<(String, i64, serde_json::Value)> = sqlx::query_as(
        "SELECT device_id, stream_id, content FROM to_device_messages ORDER BY stream_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            ("B".to_owned(), delivered, content),
            ("B".to_owned(), newest, json!({"device": "B"}))
        ]
    );
    assert_eq!(skipped, 0);
    assert!(delivered > 0 && newest > delivered);

    store.create_device(alice, gone, None).await.unwrap();
    assert_eq!(remote().await.unwrap(), None);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM to_device_messages")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

/// A plain existence check can still see the deleted device until the deletion commits.
#[sqlx::test(migrations = "./migrations")]
async fn to_device_writes_wait_for_an_uncommitted_removal(pool: PgPool) {
    use asaroton_store::E2eeStore;

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:local.test");
    let sender = user_id!("@bob:remote.example");
    let device = device_id!("A");
    store.create_user(account(alice)).await.unwrap();
    store.create_device(alice, device, None).await.unwrap();
    let mut deletion = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM devices WHERE user_id = $1 AND device_id = $2")
        .bind(alice.as_str())
        .bind(device.as_str())
        .execute(&mut *deletion)
        .await
        .unwrap();

    let content = json!({"n": 1});
    let mut local = store.add_to_device_message(alice, device, alice, "m.test", &content);
    let remote = || {
        let rows = vec![(alice.to_owned(), device.to_owned(), content.clone())];
        store.add_remote_to_device_messages(sender.server_name(), "gone", sender, "m.test", rows)
    };
    let mut incoming = remote();
    tokio::select! {
        result = &mut local => panic!("local delivery finished before deletion: {result:?}"),
        result = &mut incoming => panic!("remote delivery finished before deletion: {result:?}"),
        () = until(&pool, LOCK_WAITERS, 2) => {}
    }
    deletion.commit().await.unwrap();
    assert_eq!(local.await.unwrap(), 0);
    assert_eq!(incoming.await.unwrap(), Some(0));
    store.create_device(alice, device, None).await.unwrap();
    assert_eq!(remote().await.unwrap(), None);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM to_device_messages")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

/// A retry can reach the store while the original write is still committing.
#[sqlx::test(migrations = "./migrations")]
async fn client_to_device_claim_covers_the_entire_batch(pool: PgPool) {
    use asaroton_store::E2eeStore;

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:local.test");
    let a = device_id!("A");
    let b = device_id!("B");
    store.create_user(account(alice)).await.unwrap();
    for device in [a, b] {
        store.create_device(alice, device, None).await.unwrap();
    }
    let key = "to_device:one";
    let server = server_name!("remote.example");
    let edu = json!({"edu_type": "m.direct_to_device", "content": {"message_id": "first"}});
    let outgoing = || [(server.to_owned(), edu.clone())].into();
    let send = |device, messages, edus| {
        store.add_client_to_device_messages(alice, device, key, "m.test", messages, edus)
    };
    let batch = || {
        vec![
            (alice.to_owned(), a.to_owned(), json!({"n": 1})),
            (alice.to_owned(), b.to_owned(), json!({"n": 2})),
        ]
    };
    let retry = || send(Some(a), batch(), outgoing());
    let (left, right) = tokio::join!(retry(), retry());
    let results = [left.unwrap(), right.unwrap()];
    assert_eq!(results.iter().flatten().count(), 1);
    let newest = results.into_iter().flatten().next().unwrap();
    assert!(newest > 0);
    assert_eq!(store.max_to_device_stream_id().await.unwrap(), newest);
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT device_id, stream_id FROM to_device_messages ORDER BY stream_id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "A");
    assert_eq!(rows[1], ("B".to_owned(), newest));
    assert_eq!(
        store
            .get_txn_event(alice, Some(a), key)
            .await
            .unwrap()
            .unwrap()
            .as_str(),
        "$to_device"
    );

    // A second sending device can consume the same key with an empty delivery.
    assert_eq!(
        send(Some(b), vec![], std::collections::BTreeMap::new())
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(send(Some(b), batch(), outgoing()).await.unwrap(), None);
    assert_eq!(store.max_to_device_stream_id().await.unwrap(), newest);
    let queued: Vec<(String, serde_json::Value)> =
        sqlx::query_as("SELECT destination, edu_json FROM federation_outbox WHERE kind = 'edu'")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(queued, [(server.to_string(), edu)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM event_txn_ids")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

/// A to-device message from another server is taken in once per message ID (a transaction that
/// failed comes again, tracker issue 114), and all of it or none of it.
#[sqlx::test(migrations = "./migrations")]
async fn remote_to_device_messages_are_taken_in_once(pool: PgPool) {
    use asaroton_store::E2eeStore;

    let store = PostgresStore::from_pool(pool.clone());
    let origin = server_name!("remote.example");
    let sender = user_id!("@bob:remote.example");
    let alice = user_id!("@alice:local.test").to_owned();
    let (a, b) = (device_id!("A").to_owned(), device_id!("B").to_owned());
    store.create_user(account(&alice)).await.unwrap();
    for device in [&a, &b] {
        store.create_device(&alice, device, None).await.unwrap();
    }
    let message = |n: u32| {
        vec![
            (alice.clone(), a.clone(), json!({"n": n})),
            (alice.clone(), b.clone(), json!({"n": n})),
        ]
    };
    let ns = |device| {
        let store = store.clone();
        let alice = alice.clone();
        async move {
            store
                .to_device_messages(&alice, device, 0, i64::MAX, 100)
                .await
                .unwrap()
                .into_iter()
                .map(|m| m.content["n"].as_u64().unwrap())
                .collect::<Vec<_>>()
        }
    };

    let at = store
        .add_remote_to_device_messages(origin, "m1", sender, "m.test", message(1))
        .await
        .unwrap();
    assert!(at.is_some_and(|at| at > 0));
    assert_eq!(
        store
            .add_remote_to_device_messages(origin, "m1", sender, "m.test", message(1))
            .await
            .unwrap(),
        None,
        "the same message ID again is not taken in"
    );
    // Another server's IDs are its own.
    let later = store
        .add_remote_to_device_messages(
            server_name!("other.example"),
            "m1",
            sender,
            "m.test",
            message(2),
        )
        .await
        .unwrap();
    assert!(later > at);
    assert_eq!(ns(&a).await, [1, 2]);
    assert_eq!(ns(&b).await, [1, 2]);

    // A message that cannot be stored in part is not stored at all, and its ID stays free:
    // PostgreSQL takes no NUL character in JSON.
    let mut broken = message(3);
    broken[1].2 = json!({"n": 3, "bad": "\u{0}"});
    assert!(
        store
            .add_remote_to_device_messages(origin, "m3", sender, "m.test", broken)
            .await
            .is_err()
    );
    assert_eq!(ns(&a).await, [1, 2], "nothing of it is there");
    assert!(
        store
            .add_remote_to_device_messages(origin, "m3", sender, "m.test", message(3))
            .await
            .unwrap()
            .is_some(),
        "taken in when it comes again"
    );
    assert_eq!(ns(&b).await, [1, 2, 3]);

    // Housekeeping forgets the IDs after a while.
    let now = now_ts();
    sqlx::query(
        "UPDATE federation_received_to_device SET received_ts = $1 WHERE message_id = 'm1'",
    )
    .bind(now - 2 * 24 * 3600 * 1000)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        store
            .prune_received_to_device(now - 24 * 3600 * 1000)
            .await
            .unwrap(),
        2
    );
    assert!(
        store
            .add_remote_to_device_messages(origin, "m3", sender, "m.test", message(3))
            .await
            .unwrap()
            .is_none(),
        "a newer one is still known"
    );
}

/// Housekeeping: old inbound transactions go, and a destination that has been failing for a
/// long time keeps only the newest event per room.
#[sqlx::test(migrations = "./migrations")]
async fn prunes_federation_tables(pool: PgPool) {
    use asaroton_store::{DestinationState, FederationStore, OutboxKind};

    let store = PostgresStore::from_pool(pool.clone());
    let now = now_ts();
    let day = 24 * 3600 * 1000;

    // Inbound transactions: one from two days ago, one from just now.
    let origin = server_name!("remote.example").to_owned();
    for txn in ["old", "new"] {
        store
            .store_received_transaction(&origin, txn, &json!({"pdus": {}}))
            .await
            .unwrap();
    }
    sqlx::query(
        "UPDATE federation_received_transactions SET received_ts = $1 WHERE transaction_id = 'old'",
    )
    .bind(now - 2 * day)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        store.prune_received_transactions(now - day).await.unwrap(),
        1
    );
    assert!(
        store
            .received_transaction(&origin, "old")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .received_transaction(&origin, "new")
            .await
            .unwrap()
            .is_some()
    );

    // Two rooms with events queued for three destinations: one failing for ten days, one
    // failing since yesterday, one healthy.
    let room_a = build_room(&store, &RoomVersionId::V11).await;
    let room_b = build_room(&store, &RoomVersionId::V10).await;
    let dead = server_name!("dead.example").to_owned();
    let flaky = server_name!("flaky.example").to_owned();
    let fine = server_name!("fine.example").to_owned();
    let all = [dead.clone(), flaky.clone(), fine.clone()];
    for (dest, failing_days) in [(&dead, 10), (&flaky, 1)] {
        store
            .set_destination_state(
                dest,
                &DestinationState {
                    failure_ts: Some(now - failing_days * day),
                    retry_last_ts: Some(now),
                    retry_interval_ms: 3_600_000,
                    last_successful_ts: None,
                    last_failure: None,
                },
            )
            .await
            .unwrap();
    }
    for room in [&room_a, &room_b] {
        for event in &room.events {
            store.enqueue_pdu(&all, event.event_id()).await.unwrap();
        }
    }
    store
        .enqueue_edu(&all, &json!({"edu_type": "m.receipt", "content": {}}))
        .await
        .unwrap();
    // A queued event that no longer exists must not survive either.
    let gone: OwnedEventId = "$gone".try_into().unwrap();
    store.enqueue_pdu(&all, &gone).await.unwrap();
    let queued = room_a.events.len() + room_b.events.len() + 2;
    assert_eq!(
        store
            .outbox_for(&dead, 1000, 1000, &[])
            .await
            .unwrap()
            .len(),
        queued
    );

    let expected = u64::try_from(queued - 2).unwrap();
    assert_eq!(
        store.prune_dead_outbox(now - 7 * day).await.unwrap(),
        expected
    );
    let left: Vec<_> = store
        .outbox_for(&dead, 1000, 1000, &[])
        .await
        .unwrap()
        .into_iter()
        .map(|item| item.kind)
        .collect();
    let newest =
        |room: &RoomDriver| OutboxKind::Pdu(room.events.last().unwrap().event_id().to_owned());
    assert_eq!(left, vec![newest(&room_a), newest(&room_b)]);
    // The others are untouched, and a second run finds nothing more.
    assert_eq!(
        store
            .outbox_for(&flaky, 1000, 1000, &[])
            .await
            .unwrap()
            .len(),
        queued
    );
    assert_eq!(
        store
            .outbox_for(&fine, 1000, 1000, &[])
            .await
            .unwrap()
            .len(),
        queued
    );
    assert_eq!(store.prune_dead_outbox(now - 7 * day).await.unwrap(), 0);
}

/// The sender's view of a queue: events never wait behind EDUs, and of the EDUs the kinds
/// that must not wait come first.
#[sqlx::test(migrations = "./migrations")]
async fn outbox_puts_events_and_urgent_edus_first(pool: PgPool) {
    use asaroton_store::{FederationStore, OutboxKind};

    let store = PostgresStore::from_pool(pool);
    let room = build_room(&store, &RoomVersionId::V11).await;
    let dest = [server_name!("remote.example").to_owned()];
    let edu = |kind: &str, n: u32| json!({"edu_type": kind, "content": {"n": n}});
    // A backlog of receipts, then a to-device message, a malformed EDU and two events.
    for n in 0..5 {
        store
            .enqueue_edu(&dest, &edu("m.receipt", n))
            .await
            .unwrap();
    }
    store
        .enqueue_edu(&dest, &edu("m.direct_to_device", 5))
        .await
        .unwrap();
    store
        .enqueue_edu(&dest, &json!({"content": {"n": 6}}))
        .await
        .unwrap();
    store
        .enqueue_edu(&dest, &edu("m.direct_to_device", 7))
        .await
        .unwrap();
    for event in &room.events[..2] {
        store.enqueue_pdu(&dest, event.event_id()).await.unwrap();
    }

    let order = |items: Vec<asaroton_store::OutboxItem>| -> Vec<String> {
        items
            .into_iter()
            .map(|item| match item.kind {
                OutboxKind::Pdu(_) => "pdu".to_owned(),
                OutboxKind::Edu(e) => e["content"]["n"].to_string(),
            })
            .collect()
    };
    let first = ["m.direct_to_device"];
    let items = store.outbox_for(&dest[0], 50, 100, &first).await.unwrap();
    assert!(items.iter().all(|i| i.created_ts > 0));
    assert_eq!(
        order(items),
        ["pdu", "pdu", "5", "7", "0", "1", "2", "3", "4", "6"]
    );
    // The limits apply to each kind on its own.
    let items = store.outbox_for(&dest[0], 1, 3, &first).await.unwrap();
    assert_eq!(order(items), ["pdu", "5", "7", "0"]);
    // Without urgent kinds, plain queue order.
    let items = store.outbox_for(&dest[0], 0, 3, &[]).await.unwrap();
    assert_eq!(order(items), ["0", "1", "2"]);
}

/// A room row whose creator cannot be read (Synapse's empty string, copied by an early import)
/// still loads; the creator is simply unknown.
#[sqlx::test(migrations = "./migrations")]
async fn a_room_with_an_unreadable_creator_still_loads(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    for (room, creator) in [
        ("!empty:example.org", Some("")),
        ("!odd:example.org", Some("not a user id")),
        ("!none:example.org", None),
        ("!fine:example.org", Some("@alice:example.org")),
    ] {
        sqlx::query("INSERT INTO rooms (room_id, room_version, creator, created_ts) VALUES ($1, '11', $2, 1)")
            .bind(room)
            .bind(creator)
            .execute(&pool)
            .await
            .unwrap();
        let room_id: OwnedRoomId = room.try_into().unwrap();
        let info = store.get_room(&room_id).await.unwrap().unwrap();
        let expected =
            (room == "!fine:example.org").then(|| user_id!("@alice:example.org").to_owned());
        assert_eq!(info.creator, expected, "{room}");
    }
}

/// A queued typing notice is replaced only by a newer one about the same user in the same
/// room. Replacing per room dropped one user's "stopped typing" when another user in the room
/// started, and the other servers kept showing the first one as typing.
#[sqlx::test(migrations = "./migrations")]
async fn queued_typing_notices_are_replaced_per_user_and_room(pool: PgPool) {
    use asaroton_store::{FederationStore, OutboxKind};
    let store = PostgresStore::from_pool(pool);
    let dest = [server_name!("remote.example.org").to_owned()];
    let typing = |room: &str, user: &str, typing: bool| json!({"edu_type": "m.typing", "content": {"room_id": room, "user_id": user, "typing": typing}});
    for edu in [
        typing("!r:example.org", "@a:example.org", true),
        typing("!r:example.org", "@a:example.org", false), // replaces the line above
        typing("!r:example.org", "@b:example.org", true),  // another user: both stay
        typing("!other:example.org", "@a:example.org", true), // another room: stays
        typing("!r:example.org", "@b:example.org", false), // replaces b's "typing"
    ] {
        store.enqueue_edu(&dest, &edu).await.unwrap();
    }
    let queued: Vec<(String, String, bool)> = store
        .outbox_for(&dest[0], 100, 100, &[])
        .await
        .unwrap()
        .into_iter()
        .map(|item| match item.kind {
            OutboxKind::Edu(e) => (
                e["content"]["room_id"].as_str().unwrap().to_owned(),
                e["content"]["user_id"].as_str().unwrap().to_owned(),
                e["content"]["typing"].as_bool().unwrap(),
            ),
            OutboxKind::Pdu(_) => panic!("no events were queued"),
        })
        .collect();
    let row = |room: &str, user: &str, typing: bool| (room.to_owned(), user.to_owned(), typing);
    assert_eq!(
        queued,
        vec![
            row("!r:example.org", "@a:example.org", false),
            row("!other:example.org", "@a:example.org", true),
            row("!r:example.org", "@b:example.org", false),
        ]
    );
}

/// An event stored as rejected because it could not be checked takes its place once it passes:
/// a fresh position in the stream, its rows in the relation and search indexes, and the
/// rejection gone. The reverse never happens here: an accepted event stays accepted.
#[sqlx::test(migrations = "./migrations")]
async fn a_rejection_is_taken_back_when_the_event_passes_later(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    let d = build_room(&store, &RoomVersionId::V10).await;
    let room_id = d.room_id.clone().unwrap();
    let group = d.state_group.unwrap();
    let bob = user_id!("@bob:example.org");
    let auth_ids: Vec<OwnedEventId> = d
        .events
        .iter()
        .take(3)
        .map(|e| e.event_id().to_owned())
        .collect();
    let message = |body: &str, relates_to: Option<&OwnedEventId>| {
        let mut content = json!({ "msgtype": "m.text", "body": body });
        if let Some(target) = relates_to {
            content["m.relates_to"] = json!({ "rel_type": "m.thread", "event_id": target });
        }
        PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMessage)
            .room_id(room_id.clone())
            .content(&content)
            .unwrap()
            .prev_events(d.last.clone())
            .auth_events(auth_ids.clone())
            .depth(UInt::from(50u32))
            .build(&d.rules, &d.key, server_name!("example.org"))
            .unwrap()
    };
    let persist = |pdu: Pdu, state: EventState| {
        let store = store.clone();
        async move {
            store
                .persist_event(PersistEvent {
                    pdu,
                    state,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
                .unwrap()
        }
    };
    let count = |table: &'static str, id: OwnedEventId| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM {table} WHERE event_id = $1"
            )))
            .bind(id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };

    // Set aside: stored as a rejected outlier, and listed.
    let aside = message("could not be checked at first", None);
    persist(aside.with_rejected(true), EventState::Outlier).await;
    let now = now_ts();
    let origin = server_name!("remote.example");
    store
        .await_auth(aside.event_id(), &room_id, origin, now, now + 120_000)
        .await
        .unwrap();
    // Listing it again changes nothing.
    store
        .await_auth(aside.event_id(), &room_id, origin, now + 5, now + 5)
        .await
        .unwrap();
    assert!(
        store
            .events_awaiting_auth_due(now + 1000, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let due = store
        .events_awaiting_auth_due(now + 120_000, 10)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(
        (
            &due[0].event_id,
            &due[0].room_id,
            due[0].first_ts,
            due[0].tries
        ),
        (&aside.event_id().to_owned(), &room_id, now, 0)
    );
    assert_eq!(due[0].origin, origin);
    store
        .reschedule_awaiting_auth(aside.event_id(), now + 600_000)
        .await
        .unwrap();
    assert!(
        store
            .events_awaiting_auth_due(now + 120_000, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .events_awaiting_auth_due(now + 600_000, 10)
            .await
            .unwrap()[0]
            .tries,
        1
    );

    // An event that cites it was rejected in the timeline meanwhile.
    let reply = message("a reply in a thread", Some(&aside.event_id().to_owned()));
    let first = persist(reply.with_rejected(true), EventState::Existing(group)).await;
    let rejected = async |since| {
        let ids = store.rejected_timeline_ids(&room_id, since, i64::MIN, 10);
        ids.await.unwrap()
    };
    assert_eq!(
        rejected(0).await,
        [reply.event_id()],
        "the outlier is not part of the timeline"
    );
    assert_eq!(
        rejected(now_ts() + 60_000).await,
        Vec::<OwnedEventId>::new()
    );
    assert_eq!(
        count("event_relations", reply.event_id().to_owned()).await,
        0
    );
    assert_eq!(count("event_search", aside.event_id().to_owned()).await, 0);

    // The event that was set aside passes now.
    let placed = persist(aside.clone(), EventState::Existing(group)).await;
    let stored = store.get_event(aside.event_id()).await.unwrap().unwrap();
    assert!(!stored.outlier && !stored.pdu.rejected());
    assert!(placed.stream_ordering > first.stream_ordering);
    assert_eq!(count("event_search", aside.event_id().to_owned()).await, 1);

    // And so does the one that cited it: a new position, since sync has moved past the old.
    let again = persist(reply.clone(), EventState::Existing(group)).await;
    let stored = store.get_event(reply.event_id()).await.unwrap().unwrap();
    assert!(!stored.outlier && !stored.pdu.rejected());
    assert!(again.stream_ordering > placed.stream_ordering);
    assert_eq!(
        count("event_relations", reply.event_id().to_owned()).await,
        1
    );
    assert_eq!(rejected(0).await, Vec::<OwnedEventId>::new());
    let timeline = store
        .room_events_in_range(&room_id, 0, None, Direction::Forwards, 100)
        .await
        .unwrap();
    for pdu in [&aside, &reply] {
        assert!(timeline.iter().any(|e| e.event_id() == pdu.event_id()));
    }

    // Persisting an accepted event again as rejected does not reject it, in the timeline...
    let unchanged = persist(reply.with_rejected(true), EventState::Existing(group)).await;
    assert_eq!(unchanged.stream_ordering, again.stream_ordering);
    assert!(
        !store
            .get_event(reply.event_id())
            .await
            .unwrap()
            .unwrap()
            .pdu
            .rejected()
    );
    // ...and an accepted outlier that fails when it is to be placed stays what it was: not
    // in the timeline, and not rejected (other events may rest on it as an auth event).
    let outlier = message("an accepted outlier", None);
    persist(outlier.clone(), EventState::Outlier).await;
    persist(outlier.with_rejected(true), EventState::Existing(group)).await;
    let stored = store.get_event(outlier.event_id()).await.unwrap().unwrap();
    assert!(stored.outlier && !stored.pdu.rejected() && stored.state_group.is_none());

    // Who has an accepted event building on it is known: `reply` names the room's last
    // event as its prev event, and nothing names `reply`.
    assert!(store.has_accepted_child(&d.last[0]).await.unwrap());
    assert!(!store.has_accepted_child(reply.event_id()).await.unwrap());
    // A rejected event that builds on one does not count.
    let rejected_child = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room_id.clone())
        .content(&json!({ "msgtype": "m.text", "body": "builds on the reply" }))
        .unwrap()
        .prev_events(vec![reply.event_id().to_owned()])
        .auth_events(auth_ids.clone())
        .depth(UInt::from(51u32))
        .build(&d.rules, &d.key, server_name!("example.org"))
        .unwrap();
    persist(
        rejected_child.with_rejected(true),
        EventState::Existing(group),
    )
    .await;
    assert!(!store.has_accepted_child(reply.event_id()).await.unwrap());

    // Taking a rejection back by ID writes the index rows too.
    let third = message("another reply", Some(&aside.event_id().to_owned()));
    persist(third.with_rejected(true), EventState::Existing(group)).await;
    assert_eq!(
        count("event_relations", third.event_id().to_owned()).await,
        0
    );
    assert_eq!(
        store
            .clear_rejected(&[third.event_id().to_owned(), reply.event_id().to_owned()])
            .await
            .unwrap(),
        (1, true)
    );
    assert_eq!(
        count("event_relations", third.event_id().to_owned()).await,
        1
    );
    assert_eq!(count("event_search", third.event_id().to_owned()).await, 1);

    // The room's listed events can be read, and made due at once.
    assert_eq!(
        store.set_aside_ids(&room_id).await.unwrap(),
        [aside.event_id()]
    );
    store.hasten_awaiting_auth(&room_id, now).await.unwrap();
    assert_eq!(
        store.events_awaiting_auth_due(now, 10).await.unwrap().len(),
        1
    );

    store.forget_awaiting_auth(aside.event_id()).await.unwrap();
    assert!(
        store
            .events_awaiting_auth_due(i64::MAX, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// A stream position is not reported past a write that is still under way.
///
/// Two rooms. An event in the first has taken its number and is held up before its
/// transaction commits; an event in the second, with the next number, is committed. A sync
/// that were told the higher number now would look for events up to it, not see the first
/// room's event, and continue after it for good.
#[sqlx::test(migrations = "./migrations")]
async fn a_position_is_not_reported_past_a_write_that_is_under_way(pool: PgPool) {
    use asaroton_store::SyncStream;
    let store = PostgresStore::from_pool(pool.clone());
    let one = build_room(&store, &RoomVersionId::V10).await;
    let two = build_room(&store, &RoomVersionId::V10).await;
    let before = store.stream_positions().await.unwrap().events;

    // The first room's write stores its event, which takes a number, and then goes on to
    // replace the room's forward extremities. That table is locked here against writing
    // (reading stays possible), so it waits there.
    let lock = lock_against_writing(&pool, "forward_extremities").await;
    let held_event = message_in(&one, "held up");
    let held = write_in_a_task(
        &store,
        held_event.clone(),
        one.state_group.unwrap(),
        true,
        None,
    );
    until(
        &pool,
        "SELECT last_value > $1 FROM events_stream_seq",
        before,
    )
    .await;

    // The second room's event does not touch that table, and is committed. Its write does
    // not wait for the first one.
    let free_event = message_in(&two, "free to go");
    let free = write_in_a_task(
        &store,
        free_event.clone(),
        two.state_group.unwrap(),
        false,
        None,
    );
    let free = tokio::time::timeout(PATIENCE, free)
        .await
        .expect("a write does not wait for the one before it")
        .unwrap();

    let at = store.stream_positions().await.unwrap().events;
    assert_eq!(
        at, before,
        "the position stays below the event that is being written"
    );
    assert!(
        store.events_after(before, 10).await.unwrap().is_empty(),
        "whoever follows the stream is not handed the later event ahead of the earlier one"
    );
    // Whoever wakes syncs for the later event has to wait.
    assert!(!store.stream_position_reportable(SyncStream::Events, free.stream_ordering));
    let woken = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .stream_position_settles(SyncStream::Events, free.stream_ordering)
                .await;
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!woken.is_finished());

    lock.rollback().await.unwrap();
    let held = held.await.unwrap();
    tokio::time::timeout(PATIENCE, woken)
        .await
        .expect("the wake-up for the later event goes out when the earlier one is done")
        .unwrap();
    assert!(held.stream_ordering < free.stream_ordering);
    assert!(store.stream_position_reportable(SyncStream::Events, free.stream_ordering));
    assert_eq!(
        store.stream_positions().await.unwrap().events,
        free.stream_ordering
    );
    let fed: Vec<OwnedEventId> = store
        .events_after(before, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.pdu.event_id().to_owned())
        .collect();
    assert_eq!(
        fed,
        vec![
            held_event.event_id().to_owned(),
            free_event.event_id().to_owned()
        ]
    );
}

/// An invitation from another server is stored as an outlier, in no timeline, but the user's
/// membership carries its number and sync goes by that. Such a write holds the position too.
#[sqlx::test(migrations = "./migrations")]
async fn a_membership_stored_as_an_outlier_holds_the_position_too(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    let one = build_room(&store, &RoomVersionId::V10).await;
    let two = build_room(&store, &RoomVersionId::V10).await;
    let before = store.stream_positions().await.unwrap().events;
    let carol = user_id!("@carol:example.org");
    let invitation = PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomMember,
    )
    .room_id(one.room_id.clone().unwrap())
    .state_key(carol.as_str())
    .content(&json!({ "membership": "invite" }))
    .unwrap()
    .prev_events(one.last.clone())
    .auth_events(one.events.iter().take(3).map(|e| e.event_id().to_owned()))
    .depth(UInt::from(50u32))
    .build(&one.rules, &one.key, server_name!("example.org"))
    .unwrap();
    let delta = CurrentStateDelta {
        upsert: vec![(
            (StateEventType::RoomMember, carol.to_string()),
            invitation.event_id().to_owned(),
        )],
        remove: vec![],
        left: vec![],
    };

    // The membership is written after the event has its number; that is where it waits.
    let lock = lock_against_writing(&pool, "room_memberships").await;
    let held = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .persist_event(PersistEvent {
                    pdu: invitation,
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: Some(delta),
                    forward_extremities: None,
                })
                .await
                .unwrap()
        })
    };
    until(
        &pool,
        "SELECT last_value > $1 FROM events_stream_seq",
        before,
    )
    .await;
    let free = write_in_a_task(
        &store,
        message_in(&two, "free to go"),
        two.state_group.unwrap(),
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        store.stream_positions().await.unwrap().events,
        before,
        "the position stays below the invitation that is being written"
    );
    lock.rollback().await.unwrap();
    let held = held.await.unwrap();
    assert!(held.stream_ordering < free.stream_ordering);
    let invited = store
        .memberships_for_user(carol)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.room_id == *one.room_id.as_ref().unwrap())
        .expect("the invitation is stored");
    assert_eq!(invited.stream_ordering, held.stream_ordering);
    assert_eq!(
        store.stream_positions().await.unwrap().events,
        free.stream_ordering
    );
}

/// An event that is being written while its room is deleted goes with the room, and one that comes
/// while the room is being deleted is refused: nothing of either stays (tracker #610).
#[sqlx::test(migrations = "./migrations")]
async fn a_deleted_room_keeps_no_event_that_was_under_way(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    let left = async || -> i64 {
        sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM events) + (SELECT count(*) FROM event_edges)",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let purge = |room: &OwnedRoomId| {
        let (store, room) = (store.clone(), room.clone());
        tokio::spawn(async move { store.purge_room(&room).await.unwrap() })
    };

    let d = build_room(&store, &RoomVersionId::V10).await;
    let lock = lock_against_writing(&pool, "forward_extremities").await;
    let group = d.state_group.unwrap();
    let written = write_in_a_task(&store, message_in(&d, "just before"), group, true, None);
    until(&pool, LOCK_WAITERS, 1).await;
    let purged = purge(d.room_id.as_ref().unwrap());
    until(&pool, LOCK_WAITERS, 2).await;
    lock.rollback().await.unwrap();
    written.await.unwrap();
    purged.await.unwrap();
    assert_eq!(left().await, 0);

    let d = build_room(&store, &RoomVersionId::V10).await;
    // The last that a deletion comes to before the room itself.
    let lock = lock_against_writing(&pool, "room_aliases").await;
    let purged = purge(d.room_id.as_ref().unwrap());
    until(&pool, LOCK_WAITERS, 1).await;
    let late = {
        let (store, pdu) = (store.clone(), message_in(&d, "just after"));
        tokio::spawn(async move {
            store
                .persist_event(PersistEvent {
                    pdu,
                    state: EventState::Outlier,
                    soft_failed: false,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
        })
    };
    until(&pool, LOCK_WAITERS, 2).await;
    lock.rollback().await.unwrap();
    purged.await.unwrap();
    let refused = late.await.unwrap();
    assert!(matches!(
        refused,
        Err(asaroton_store::Error::NotFound("room"))
    ));
    assert_eq!(left().await, 0);
}

/// Events of a room that is not here are found, and go as a room does. Not those of a room that is
/// here, or of which there is more than events (tracker #611).
#[sqlx::test(migrations = "./migrations")]
async fn what_is_left_of_deleted_rooms_is_found(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    let run = async |sql: &'static str| sqlx::query(sql).execute(&pool).await.unwrap();
    let count = async |sql: &'static str| -> i64 {
        sqlx::query_scalar(sql).fetch_one(&pool).await.unwrap()
    };
    let gone = asaroton_core::ruma::room_id!("!0:a");
    assert!(store.rooms_left_over().await.unwrap().is_empty());
    let here = build_room(&store, &RoomVersionId::V10).await;
    // Before, between and after the others in the index.
    run(
        "INSERT INTO events (stream_ordering, event_id, room_id, event_type, sender,
                             origin_server_ts, depth, json, received_ts)
         SELECT -n, '$left' || n, room_id, 'm.room.message', '@bob:example.org', 1, 1, '{}', 1
           FROM unnest(ARRAY['!0:a', '!0:a', '!1:state', '!2:member', '!3:tip', '~:z'])
                WITH ORDINALITY AS r (room_id, n)",
    )
    .await;
    run("INSERT INTO event_edges (event_id, prev_event_id) VALUES ('$left1', '$left0')").await;
    run(
        "INSERT INTO current_state_events (room_id, event_type, state_key, event_id)
         VALUES ('!1:state', 'm.room.name', '', '$left3')",
    )
    .await;
    run(
        "INSERT INTO room_memberships (room_id, user_id, membership, event_id, sender, stream_ordering)
         VALUES ('!2:member', '@bob:example.org', 'leave', '$left4', '@bob:example.org', 1)",
    )
    .await;
    run("INSERT INTO forward_extremities (room_id, event_id) VALUES ('!3:tip', '$left5')").await;
    let left = store.rooms_left_over().await.unwrap();
    assert_eq!(left, [gone.to_owned()], "nor what is no room ID");
    store.purge_room(gone).await.unwrap();
    assert!(store.rooms_left_over().await.unwrap().is_empty());
    let edges = count("SELECT count(*) FROM event_edges WHERE event_id = '$left1'").await;
    assert_eq!(edges, 0);
    let others = count("SELECT count(*) FROM events WHERE event_id LIKE '$left%'").await;
    assert_eq!(others, 4);
    let room = here.room_id.as_ref().unwrap();
    assert!(!store.current_state(room).await.unwrap().is_empty());
}

/// The same for a stream that is written with single statements: account data and push rules
/// share one.
#[sqlx::test(migrations = "./migrations")]
async fn account_data_is_not_reported_past_a_write_that_is_under_way(pool: PgPool) {
    use asaroton_store::E2eeStore;
    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    store.set_push_rules(alice, &json!({})).await.unwrap();
    let before = store.stream_positions().await.unwrap().account_data;

    // A change of push rules takes its number and then has to replace the user's row, which
    // is locked here.
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM push_rules WHERE user_id = $1 FOR UPDATE")
        .bind(alice.as_str())
        .execute(&mut *lock)
        .await
        .unwrap();
    let held = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .set_push_rules(alice, &json!({ "n": 1 }))
                .await
                .unwrap()
        })
    };
    until(
        &pool,
        "SELECT last_value > $1 FROM account_data_seq",
        before,
    )
    .await;
    // Account data written meanwhile gets the next number and is committed.
    let free = store
        .set_account_data(alice, None, "m.test", &json!({ "n": 1 }))
        .await
        .unwrap();
    assert_eq!(
        store.stream_positions().await.unwrap().account_data,
        before,
        "the position waits for the push rules"
    );

    lock.rollback().await.unwrap();
    let held = held.await.unwrap();
    assert!(held < free);
    assert_eq!(store.stream_positions().await.unwrap().account_data, free);
}

/// A call that is dropped while its transaction begins leaves the connection as it found it.
///
/// With sqlx 0.9.0 it did not: a call dropped between sending BEGIN and reading the answer
/// gave its connection back to the pool inside a transaction, and whatever the next user
/// wrote on it stayed invisible to every other connection. The server's requests are such
/// calls: a client that hangs up takes its request down wherever it is. Seen from outside, a
/// device that `/login` had just handed out was not there for the next request.
///
/// The store has one connection here, so that each write gets the one the dropped call had.
#[sqlx::test(migrations = "./migrations")]
async fn a_call_dropped_while_its_transaction_begins_leaves_the_connection_clean(
    options: sqlx::postgres::PgPoolOptions,
    database: sqlx::postgres::PgConnectOptions,
) {
    let pool = options
        .clone()
        .max_connections(1)
        .connect_with(database.clone())
        .await
        .unwrap();
    let store = PostgresStore::from_pool(pool);
    let elsewhere = PostgresStore::from_pool(
        options
            .max_connections(1)
            .connect_with(database)
            .await
            .unwrap(),
    );
    let alice = user_id!("@alice:example.org");
    store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();

    // Dropped after one step, after two, and so on, with time in between for the database to
    // answer: one of them is the step that leaves BEGIN sent and not yet answered.
    for steps in 1..=8 {
        {
            let mut call = Box::pin(store.delete_device_tokens(alice, device_id!("NOSUCHDEVICE")));
            for _ in 0..steps {
                if futures::poll!(call.as_mut()).is_ready() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        let device = asaroton_core::ruma::OwnedDeviceId::from(format!("DEVICE{steps}"));
        store.create_device(alice, &device, None).await.unwrap();
        assert!(
            elsewhere
                .get_device(alice, &device)
                .await
                .unwrap()
                .is_some(),
            "a device created after a call that was dropped at step {steps} is there for another connection"
        );
        let inside: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database() AND state LIKE 'idle in transaction%'",
        )
        .fetch_one(elsewhere.pool())
        .await
        .unwrap();
        assert_eq!(
            inside, 0,
            "no connection is left inside a transaction (dropped at step {steps})"
        );
    }
}

async fn create_refreshable_session(store: &PostgresStore) {
    let alice = user_id!("@alice:example.org");
    store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    store
        .create_device_session(asaroton_store::NewDeviceSession {
            user_id: alice,
            device_id: device_id!("PHONE"),
            display_name: Some("Alice's phone"),
            access_token: "access0",
            access_expires_ts: None,
            refresh_token: Some("refresh0"),
        })
        .await
        .unwrap();
}

async fn assert_token_pair_grant(
    store: &PostgresStore,
    access: &str,
    refresh: &str,
    expected: &asaroton_store::TokenGrant,
) {
    let access = store.get_access_token(access).await.unwrap().unwrap();
    assert_eq!(access.refresh_token.as_deref(), Some(refresh));
    assert_eq!(&access.grant, expected);
    let refresh_token = store.get_refresh_token(refresh).await.unwrap().unwrap();
    assert_eq!(&refresh_token.grant, expected);
    assert_eq!(
        store
            .access_token_for_refresh_token(refresh)
            .await
            .unwrap()
            .unwrap(),
        access
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn oauth_and_classic_grants_follow_their_own_tokens(pool: PgPool) {
    use asaroton_store::{NewDeviceSession, RefreshRotation, TokenGrant};

    let store = PostgresStore::from_pool(pool.clone());
    create_refreshable_session(&store).await;
    let session = |device_id, access_token, refresh_token| NewDeviceSession {
        user_id: user_id!("@alice:example.org"),
        device_id,
        display_name: None,
        access_token,
        access_expires_ts: Some(now_ts() + 60_000),
        refresh_token: Some(refresh_token),
    };
    let scope = "openid urn:matrix:client:api:* urn:matrix:client:device:TABLET";
    let grant = TokenGrant::Oauth {
        client_id: "reader".into(),
        scope: scope.into(),
    };
    store
        .create_oauth_device_session(
            session(device_id!("TABLET"), "oauth-access", "oauth-refresh"),
            "reader",
            scope,
            0,
        )
        .await
        .unwrap();
    store
        .create_device_session(session(
            device_id!("PHONE"),
            "classic-access",
            "classic-refresh",
        ))
        .await
        .map(|revoked| assert_eq!(revoked, ["access0"], "signed in to it before"))
        .unwrap();

    for (access, refresh, next_access, next_refresh, expected) in [
        (
            "oauth-access",
            "oauth-refresh",
            "oauth-next-access",
            "oauth-next-refresh",
            &grant,
        ),
        (
            "classic-access",
            "classic-refresh",
            "classic-next-access",
            "classic-next-refresh",
            &TokenGrant::Classic,
        ),
    ] {
        assert_token_pair_grant(&store, access, refresh, expected).await;
        let RefreshRotation::Rotated(issued) = store
            .rotate_refresh_token(refresh, next_access, next_refresh, 60_000)
            .await
            .unwrap()
        else {
            panic!("the initial refresh must rotate");
        };
        assert_eq!(issued.access_token, next_access);
        assert_eq!(issued.refresh_token, next_refresh);
        let RefreshRotation::Rotated(retry) = store
            .rotate_refresh_token(refresh, "unused-access", "unused-refresh", 60_000)
            .await
            .unwrap()
        else {
            panic!("the source refresh token must remain usable for retry");
        };
        assert_eq!(issued, retry);
        assert_token_pair_grant(&store, &retry.access_token, &retry.refresh_token, expected).await;

        // A retry after its access token expires reuses the refresh successor and mints new access.
        sqlx::query("UPDATE access_tokens SET expires_ts = 0 WHERE token = $1")
            .bind(next_access)
            .execute(&pool)
            .await
            .unwrap();
        let replacement = format!("{next_access}-renewed");
        let RefreshRotation::Rotated(renewed) = store
            .rotate_refresh_token(refresh, &replacement, "unused-refresh", 60_000)
            .await
            .unwrap()
        else {
            panic!("the source refresh token should still return its successor");
        };
        assert_eq!(renewed.access_token, replacement);
        assert_eq!(renewed.refresh_token, next_refresh);
        assert_token_pair_grant(
            &store,
            &renewed.access_token,
            &renewed.refresh_token,
            expected,
        )
        .await;
    }
}

mod trusted_admin_oauth {
    use super::*;
    use asaroton_store::{Error, NewDeviceSession, OAUTH_ADMIN_SCOPE, RefreshRotation, TokenGrant};

    const CLIENT: &str = "operator";
    const SCOPE: &str =
        "urn:matrix:client:api:* urn:matrix:client:device:PHONE urn:synapse:admin:*";
    const ORDINARY: &str = "urn:matrix:client:api:* urn:matrix:client:device:PHONE";

    fn session<'a>(access_token: &'a str, refresh_token: &'a str) -> NewDeviceSession<'a> {
        NewDeviceSession {
            user_id: user_id!("@alice:example.org"),
            device_id: device_id!("PHONE"),
            display_name: None,
            access_token,
            access_expires_ts: Some(now_ts() + 300_000),
            refresh_token: Some(refresh_token),
        }
    }

    #[test]
    fn exact_admin_scope_is_a_case_sensitive_oauth_word() {
        use asaroton_store::has_oauth_admin_scope;
        assert!(has_oauth_admin_scope(OAUTH_ADMIN_SCOPE));
        assert!(has_oauth_admin_scope(SCOPE));
        assert!(!has_oauth_admin_scope(ORDINARY));
        assert!(!has_oauth_admin_scope("URN:synapse:admin:*"));
        assert!(!has_oauth_admin_scope("urn:synapse:admin:*:extra"));
        assert!(!has_oauth_admin_scope("other\turn:synapse:admin:*"));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn admin_oauth_issuance_checks_the_grant_account_client_and_revision(pool: PgPool) {
        let store = PostgresStore::from_pool(pool);
        create_refreshable_session(&store).await;
        let alice = user_id!("@alice:example.org");
        let trusted = [CLIENT.to_owned()];
        let allow = |client| store.oauth_admin_client_allowed(alice, client, &trusted);
        let issue = |client, scope, revision| {
            store.create_admin_oauth_device_session(
                session("admin-a", "admin-r"),
                client,
                scope,
                revision,
                &trusted,
            )
        };
        assert!(!allow(CLIENT).await.unwrap());
        assert!(matches!(
            issue(CLIENT, SCOPE, 0).await,
            Err(Error::AdminGrantDenied)
        ));
        store.set_admin(alice, true).await.unwrap();
        assert!(allow(CLIENT).await.unwrap());
        assert!(!allow("Operator").await.unwrap());
        assert!(matches!(
            issue("other", SCOPE, 0).await,
            Err(Error::AdminGrantDenied)
        ));
        assert!(matches!(
            issue(CLIENT, ORDINARY, 0).await,
            Err(Error::AdminGrantDenied)
        ));
        assert!(matches!(
            issue(CLIENT, SCOPE, 99).await,
            Err(Error::StalePasswordCredential)
        ));
        assert!(matches!(
            store
                .create_oauth_device_session(session("other-a", "other-r"), CLIENT, SCOPE, 0)
                .await,
            Err(Error::AdminGrantDenied)
        ));
        store.set_suspended(alice, true).await.unwrap();
        assert!(!allow(CLIENT).await.unwrap());
        assert!(matches!(
            issue(CLIENT, SCOPE, 0).await,
            Err(Error::AdminGrantDenied)
        ));
        store.set_suspended(alice, false).await.unwrap();
        store.set_locked(alice, true).await.unwrap();
        assert!(matches!(
            issue(CLIENT, SCOPE, 0).await,
            Err(Error::AdminGrantDenied)
        ));
        store.set_locked(alice, false).await.unwrap();

        let grant = TokenGrant::Oauth {
            client_id: CLIENT.to_owned(),
            scope: SCOPE.to_owned(),
        };
        let mut access = store.get_access_token("access0").await.unwrap().unwrap();
        access.grant = grant.clone();
        access.token = "unissued-a".into();
        assert!(matches!(
            store.create_access_token(access).await,
            Err(Error::AdminGrantDenied)
        ));
        let mut refresh = store.get_refresh_token("refresh0").await.unwrap().unwrap();
        refresh.grant = grant.clone();
        refresh.token = "unissued-r".into();
        assert!(matches!(
            store.create_refresh_token(refresh).await,
            Err(Error::AdminGrantDenied)
        ));

        assert_eq!(issue(CLIENT, SCOPE, 0).await.unwrap(), ["access0"]);
        assert_token_pair_grant(&store, "admin-a", "admin-r", &grant).await;
        assert!(store.get_refresh_token("refresh0").await.unwrap().is_none());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn admin_oauth_refresh_including_retries_requires_the_current_policy_and_grant(
        pool: PgPool,
    ) {
        let store = PostgresStore::from_pool(pool.clone());
        create_refreshable_session(&store).await;
        let alice = user_id!("@alice:example.org");
        store.set_admin(alice, true).await.unwrap();
        let trusted = [CLIENT.to_owned(), "other".to_owned()];
        let refresh = |source, client, a, r| {
            store.rotate_admin_refresh_token(source, client, a, r, 60_000, &trusted)
        };
        let check = |token, client| {
            store.oauth_admin_access_token_state(
                token,
                alice,
                device_id!("PHONE"),
                client,
                &trusted,
            )
        };
        assert_eq!(
            refresh("refresh0", CLIENT, "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        store
            .create_admin_oauth_device_session(
                session("admin-a", "admin-r"),
                CLIENT,
                SCOPE,
                0,
                &trusted,
            )
            .await
            .unwrap();
        assert!(
            check("admin-a", CLIENT)
                .await
                .unwrap()
                .unwrap()
                .admin_eligible
        );
        assert!(check("admin-a", "other").await.unwrap().is_none());
        assert!(
            store
                .oauth_admin_access_token_state(
                    "admin-a",
                    alice,
                    device_id!("OTHER"),
                    CLIENT,
                    &trusted
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !store
                .oauth_admin_access_token_state("admin-a", alice, device_id!("PHONE"), CLIENT, &[])
                .await
                .unwrap()
                .unwrap()
                .admin_eligible
        );

        assert_eq!(
            store
                .rotate_refresh_token("admin-r", "unused", "unused", 60_000)
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        assert_eq!(
            refresh("admin-r", "other", "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        let (first, retry) = tokio::try_join!(
            refresh("admin-r", CLIENT, "next-a", "next-r"),
            refresh("admin-r", CLIENT, "alternate-a", "alternate-r")
        )
        .unwrap();
        assert_eq!(first, retry);
        let RefreshRotation::Rotated(next) = first else {
            panic!("admin grant should rotate")
        };
        assert_token_pair_grant(
            &store,
            &next.access_token,
            &next.refresh_token,
            &TokenGrant::Oauth {
                client_id: CLIENT.into(),
                scope: SCOPE.into(),
            },
        )
        .await;

        store.set_admin(alice, false).await.unwrap();
        assert!(
            !check(&next.access_token, CLIENT)
                .await
                .unwrap()
                .unwrap()
                .admin_eligible
        );
        assert_eq!(
            refresh("admin-r", CLIENT, "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        store.set_admin(alice, true).await.unwrap();
        store.set_locked(alice, true).await.unwrap();
        assert!(
            !check(&next.access_token, CLIENT)
                .await
                .unwrap()
                .unwrap()
                .admin_eligible
        );
        assert_eq!(
            refresh("admin-r", CLIENT, "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        store.set_locked(alice, false).await.unwrap();
        store.set_suspended(alice, true).await.unwrap();
        assert_eq!(
            refresh("admin-r", CLIENT, "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        store.set_suspended(alice, false).await.unwrap();
        assert_eq!(
            store
                .rotate_admin_refresh_token("admin-r", CLIENT, "unused", "unused", 60_000, &[])
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        assert!(
            check(&next.access_token, CLIENT)
                .await
                .unwrap()
                .unwrap()
                .admin_eligible
        );
        sqlx::query("UPDATE access_tokens SET puppets_user_id = user_id WHERE token = $1")
            .bind(&next.access_token)
            .execute(&pool)
            .await
            .unwrap();
        assert!(check(&next.access_token, CLIENT).await.unwrap().is_none());
        sqlx::query("UPDATE access_tokens SET expires_ts = 0 WHERE token = 'admin-a'")
            .execute(&pool)
            .await
            .unwrap();
        assert!(check("admin-a", CLIENT).await.unwrap().unwrap().expired);
        sqlx::query("DELETE FROM devices WHERE user_id = $1 AND device_id = 'PHONE'")
            .bind(alice.as_str())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            refresh("admin-r", CLIENT, "unused", "unused")
                .await
                .unwrap(),
            RefreshRotation::Unknown
        );
        assert!(store.get_access_token("unused").await.unwrap().is_none());
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn admin_oauth_access_state_distinguishes_live_account_policy_from_revocation(
        pool: PgPool,
    ) {
        use asaroton_store::OauthAdminAccessState;
        let store = PostgresStore::from_pool(pool.clone());
        create_refreshable_session(&store).await;
        let alice = user_id!("@alice:example.org");
        let trusted = [CLIENT.to_owned()];
        store.set_admin(alice, true).await.unwrap();
        store
            .create_admin_oauth_device_session(
                session("admin-a", "admin-r"),
                CLIENT,
                SCOPE,
                0,
                &trusted,
            )
            .await
            .unwrap();
        let state = |clients| {
            store.oauth_admin_access_token_state(
                "admin-a",
                alice,
                device_id!("PHONE"),
                CLIENT,
                clients,
            )
        };
        let ordinary = OauthAdminAccessState {
            expired: false,
            refreshable: true,
            is_guest: false,
            is_deactivated: false,
            is_locked: false,
            is_suspended: false,
            admin_eligible: false,
        };
        assert_eq!(state(&[]).await.unwrap(), Some(ordinary));
        assert_eq!(
            state(&trusted).await.unwrap(),
            Some(OauthAdminAccessState {
                admin_eligible: true,
                ..ordinary
            })
        );
        store.set_admin(alice, false).await.unwrap();
        assert_eq!(state(&trusted).await.unwrap(), Some(ordinary));
        store.set_locked(alice, true).await.unwrap();
        store.set_suspended(alice, true).await.unwrap();
        assert_eq!(
            state(&trusted).await.unwrap(),
            Some(OauthAdminAccessState {
                is_locked: true,
                is_suspended: true,
                ..ordinary
            })
        );

        // The account flags travel with a retained row even if it has also expired.
        sqlx::query("UPDATE access_tokens SET expires_ts = 0 WHERE token = 'admin-a'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE users SET is_deactivated = TRUE WHERE user_id = $1")
            .bind(alice.as_str())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            state(&trusted).await.unwrap(),
            Some(OauthAdminAccessState {
                expired: true,
                is_locked: true,
                is_suspended: true,
                is_deactivated: true,
                ..ordinary
            })
        );
        store
            .delete_devices(alice, &[device_id!("PHONE").to_owned()], &[])
            .await
            .unwrap();
        assert_eq!(state(&trusted).await.unwrap(), None);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn admin_oauth_issuance_rechecks_role_after_waiting_for_the_account(pool: PgPool) {
        let store = PostgresStore::from_pool(pool.clone());
        create_refreshable_session(&store).await;
        let alice = user_id!("@alice:example.org");
        store.set_admin(alice, true).await.unwrap();
        let trusted = [CLIENT.to_owned()];
        assert!(
            store
                .oauth_admin_client_allowed(alice, CLIENT, &trusted)
                .await
                .unwrap()
        );
        let mut demote = pool.begin().await.unwrap();
        sqlx::query("UPDATE users SET is_admin = FALSE WHERE user_id = $1")
            .bind(alice.as_str())
            .execute(&mut *demote)
            .await
            .unwrap();
        let mut issue = store.create_admin_oauth_device_session(
            session("admin-a", "admin-r"),
            CLIENT,
            SCOPE,
            0,
            &trusted,
        );
        tokio::select! {
            result = &mut issue => panic!("issuance finished before the role update: {result:?}"),
            () = until(&pool, LOCK_WAITERS, 1) => {}
        }
        demote.commit().await.unwrap();
        assert!(matches!(issue.await, Err(Error::AdminGrantDenied)));
        assert!(store.get_access_token("access0").await.unwrap().is_some());
        assert!(store.get_refresh_token("admin-r").await.unwrap().is_none());
    }
}

#[sqlx::test(migrations = false)]
async fn migration_preserves_ordinary_oauth_grants_and_marks_ambiguous_historical_tokens(
    options: sqlx::postgres::PgPoolOptions,
    database: sqlx::postgres::PgConnectOptions,
) {
    use asaroton_store::{RefreshRotation, TokenGrant, postgres::MIGRATOR};

    let pool = options
        .max_connections(1)
        .connect_with(database.options([("enable_nestloop", "on")]))
        .await
        .unwrap();
    MIGRATOR.run_to(36, &pool).await.unwrap();
    // SQLx inserts its bookkeeping row in the same transaction as the migration.
    sqlx::raw_sql(
        "ALTER TABLE _sqlx_migrations ADD COLUMN observed_nestloop BOOLEAN
             DEFAULT current_setting('enable_nestloop')::boolean;
         INSERT INTO users (user_id, created_ts) VALUES ('@alice:example.org', 1);
         INSERT INTO devices (user_id, device_id, created_ts, oauth_client_id, oauth_scope) VALUES
            ('@alice:example.org', 'MATRIX', 1, NULL, NULL),
            ('@alice:example.org', 'OIDC', 1, 'reader', 'openid urn:matrix:client:api:* urn:synapse:admin:* urn:matrix:client:device:OIDC'),
            ('@alice:example.org', 'SHARED', 1, 'reader', 'urn:matrix:client:api:* urn:matrix:client:device:SHARED');
         INSERT INTO refresh_tokens (token, user_id, device_id, created_ts) VALUES
            ('matrix-r', '@alice:example.org', 'MATRIX', 1),
            ('oidc-r', '@alice:example.org', 'OIDC', 1),
            ('shared-r1', '@alice:example.org', 'SHARED', 1),
            ('shared-r2', '@alice:example.org', 'SHARED', 2);
         INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, refresh_token) VALUES
            ('matrix-a', '@alice:example.org', 'MATRIX', 1, 9000000000000, 'matrix-r'),
            ('oidc-a', '@alice:example.org', 'OIDC', 1, 9000000000000, 'oidc-r'),
            ('shared-a1', '@alice:example.org', 'SHARED', 1, 9000000000000, 'shared-r1'),
            ('shared-a2', '@alice:example.org', 'SHARED', 2, 9000000000000, 'shared-r2'),
            ('shared-access-only', '@alice:example.org', 'SHARED', 2, NULL, NULL);"
    ).execute(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool);
    store.migrate().await.unwrap();
    let plans: Vec<(i64, bool)> = sqlx::query_as(
        "SELECT version, observed_nestloop FROM _sqlx_migrations
         WHERE version IN (37, 38) ORDER BY version",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert_eq!(plans, [(37, true), (38, false)]);
    let nestloop: bool = sqlx::query_scalar("SELECT current_setting('enable_nestloop')::boolean")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(nestloop, "the pool must retain its normal planner settings");

    let grant = TokenGrant::Oauth {
        client_id: "reader".into(),
        scope: "urn:matrix:client:api:* urn:matrix:client:device:OIDC".into(),
    };
    for (access, refresh, expected) in [
        ("matrix-a", "matrix-r", &TokenGrant::Classic),
        ("oidc-a", "oidc-r", &grant),
        ("shared-a1", "shared-r1", &TokenGrant::LegacyOauth),
        ("shared-a2", "shared-r2", &TokenGrant::LegacyOauth),
    ] {
        assert_token_pair_grant(&store, access, refresh, expected).await;
        let next_access = format!("{access}-next");
        let next_refresh = format!("{refresh}-next");
        let RefreshRotation::Rotated(next) = store
            .rotate_refresh_token(refresh, &next_access, &next_refresh, 60_000)
            .await
            .unwrap()
        else {
            panic!("a migrated refresh token must remain usable");
        };
        assert_token_pair_grant(&store, &next.access_token, &next.refresh_token, expected).await;
    }
    let standalone = store
        .get_access_token("shared-access-only")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(standalone.grant, TokenGrant::LegacyOauth);
}

#[sqlx::test(migrations = false)]
async fn migration_preserves_refresh_retries_for_pairs_issued_before_upgrade(pool: PgPool) {
    use asaroton_store::{RefreshRotation, TokenGrant, postgres::MIGRATOR};

    MIGRATOR.run_to(37, &pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO users (user_id, created_ts) VALUES ('@alice:example.org', 1);
         INSERT INTO devices (user_id, device_id, created_ts, oauth_client_id, oauth_scope) VALUES
            ('@alice:example.org', 'PHONE', 1, NULL, NULL),
            ('@alice:example.org', 'OIDC', 1, 'reader', 'urn:matrix:client:api:* urn:matrix:client:device:OIDC');",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Both clients refreshed early and lost the reply. Each device still has two pairs.
    let issued = now_ts() - 1_000;
    sqlx::query(
        "INSERT INTO refresh_tokens (token, user_id, device_id, created_ts, next_token) VALUES
            ('phone-r0', '@alice:example.org', 'PHONE', $1::bigint - 60000, 'phone-r1'),
            ('phone-r1', '@alice:example.org', 'PHONE', $1, NULL),
            ('oidc-r0', '@alice:example.org', 'OIDC', $1::bigint - 60000, 'oidc-r1'),
            ('oidc-r1', '@alice:example.org', 'OIDC', $1, NULL)",
    )
    .bind(issued)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO access_tokens (token, user_id, device_id, created_ts, expires_ts, refresh_token)
         SELECT token || '-access', user_id, device_id, created_ts, created_ts + 300000, token
         FROM refresh_tokens",
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PostgresStore::from_pool(pool);
    store.migrate().await.unwrap();
    let oauth = TokenGrant::Oauth {
        client_id: "reader".into(),
        scope: "urn:matrix:client:api:* urn:matrix:client:device:OIDC".into(),
    };
    for (old, next, grant) in [
        ("phone-r0", "phone-r1", TokenGrant::Classic),
        ("oidc-r0", "oidc-r1", oauth),
    ] {
        let old_access = format!("{old}-access");
        let next_access = format!("{next}-access");
        assert_token_pair_grant(&store, &old_access, old, &grant).await;
        let RefreshRotation::Rotated(retry) = store
            .rotate_refresh_token(old, "unused-access", "unused-refresh", 60_000)
            .await
            .unwrap()
        else {
            panic!("the pre-upgrade refresh token {old} must still work");
        };
        assert_eq!(retry.refresh_token, next);
        assert_eq!(retry.access_token, next_access);
        assert_eq!(retry.access_expires_ts, Some(issued + 300_000));
        assert!(retry.revoked_access_tokens.is_empty());
        assert_token_pair_grant(&store, &next_access, next, &grant).await;

        let revoked = store.revoke_refresh_token_predecessor(next).await.unwrap();
        assert_eq!(revoked, [old_access]);
        assert!(store.get_refresh_token(old).await.unwrap().is_none());
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn refresh_rotation_retries_return_one_committed_pair(pool: PgPool) {
    use asaroton_store::RefreshRotation;

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let (a, b) = tokio::join!(
        store.rotate_refresh_token("refresh0", "accessA", "refreshA", 60_000),
        store.rotate_refresh_token("refresh0", "accessB", "refreshB", 60_000),
    );
    let (RefreshRotation::Rotated(a), RefreshRotation::Rotated(b)) = (a.unwrap(), b.unwrap())
    else {
        panic!("both requests should get the same pair");
    };
    assert_eq!(a.refresh_token, b.refresh_token);
    assert_eq!(a.access_token, b.access_token);
    assert_eq!(a.access_expires_ts, b.access_expires_ts);
    assert!(a.revoked_access_tokens.is_empty() && b.revoked_access_tokens.is_empty());

    // A conflicting final access-token write must roll back both the successor link and
    // predecessor revocation. A fresh attempt can then finish the rotation.
    assert!(
        store
            .rotate_refresh_token(&a.refresh_token, &a.access_token, "aborted", 60_000)
            .await
            .is_err()
    );
    assert!(store.get_refresh_token("aborted").await.unwrap().is_none());
    assert!(store.get_refresh_token("refresh0").await.unwrap().is_some());
    assert!(store.get_access_token("access0").await.unwrap().is_some());
    assert!(
        store
            .get_refresh_token(&a.refresh_token)
            .await
            .unwrap()
            .unwrap()
            .next_token
            .is_none()
    );
    let RefreshRotation::Rotated(next) = store
        .rotate_refresh_token(&a.refresh_token, "access2", "refresh2", 60_000)
        .await
        .unwrap()
    else {
        panic!("the next rotation should succeed");
    };
    assert_eq!(next.revoked_access_tokens, ["access0"]);
}

#[sqlx::test(migrations = "./migrations")]
async fn refresh_rotation_after_device_reuse_keeps_device_keys_and_metadata(pool: PgPool) {
    use asaroton_store::{E2eeStore, NewDeviceSession, RefreshRotation};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let phone = device_id!("PHONE");
    let device = store.get_device(alice, phone).await.unwrap().unwrap();
    let keys = json!({"keys": {"ed25519:PHONE": "fixture"}});
    store.set_device_keys(alice, phone, &keys).await.unwrap();

    store.delete_device_tokens(alice, phone).await.unwrap();
    store
        .create_device_session(NewDeviceSession {
            user_id: alice,
            device_id: phone,
            display_name: None,
            access_token: "new-access",
            access_expires_ts: None,
            refresh_token: Some("new-refresh"),
        })
        .await
        .unwrap();
    assert_eq!(store.get_device(alice, phone).await.unwrap(), Some(device));
    assert_eq!(
        store.get_device_keys(alice, phone).await.unwrap(),
        Some(keys)
    );
    assert!(store.get_access_token("access0").await.unwrap().is_none());
    assert!(matches!(
        store
            .rotate_refresh_token("refresh0", "a", "r", 60_000)
            .await
            .unwrap(),
        RefreshRotation::Unknown
    ));
    assert!(matches!(
        store.rotate_refresh_token("new-refresh", "a", "r", 60_000).await.unwrap(),
        RefreshRotation::Rotated(pair) if pair.user_id.as_str() == alice.as_str() && pair.device_id.as_str() == phone.as_str()
    ));
}

#[sqlx::test(migrations = "./migrations")]
async fn oauth_device_session_replaces_credentials_and_grant_together(pool: PgPool) {
    use asaroton_store::{E2eeStore, NewDeviceSession, OauthStore};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let tablet = device_id!("TABLET");
    let session = |display_name, access_token, refresh_token| NewDeviceSession {
        user_id: alice,
        device_id: tablet,
        display_name,
        access_token,
        access_expires_ts: None,
        refresh_token: Some(refresh_token),
    };
    let grant = |client: &str, scope: &str| Some((Some(client.to_owned()), Some(scope.to_owned())));
    let replaced = store
        .create_oauth_device_session(
            session(Some("Alice's tablet"), "first-access", "first-refresh"),
            "first-client",
            "read",
            0,
        )
        .await
        .unwrap();
    assert!(replaced.is_empty());
    assert_eq!(
        store.device_oauth(alice, tablet).await.unwrap(),
        grant("first-client", "read")
    );
    let keys = json!({"keys": {"ed25519:TABLET": "fixture"}});
    store.set_device_keys(alice, tablet, &keys).await.unwrap();
    let device = store.get_device(alice, tablet).await.unwrap().unwrap();

    // The phone already owns access0. A failed replacement leaves the whole tablet grant intact.
    assert!(
        store
            .create_oauth_device_session(
                session(Some("Renamed tablet"), "access0", "unused-refresh"),
                "next-client",
                "write",
                0,
            )
            .await
            .is_err()
    );
    assert_eq!(
        store.get_device(alice, tablet).await.unwrap().as_ref(),
        Some(&device)
    );
    assert_eq!(
        store.device_oauth(alice, tablet).await.unwrap(),
        grant("first-client", "read")
    );
    assert!(
        store
            .get_access_token("first-access")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_refresh_token("first-refresh")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_refresh_token("unused-refresh")
            .await
            .unwrap()
            .is_none()
    );

    let replaced = store
        .create_oauth_device_session(
            session(None, "next-access", "next-refresh"),
            "next-client",
            "write",
            0,
        )
        .await
        .unwrap();
    assert_eq!(replaced, ["first-access"]);
    assert_eq!(store.get_device(alice, tablet).await.unwrap(), Some(device));
    assert_eq!(
        store.get_device_keys(alice, tablet).await.unwrap(),
        Some(keys)
    );
    assert_eq!(
        store.device_oauth(alice, tablet).await.unwrap(),
        grant("next-client", "write")
    );
    assert!(
        store
            .get_access_token("first-access")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_refresh_token("first-refresh")
            .await
            .unwrap()
            .is_none()
    );
    let access = store
        .get_access_token("next-access")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(access.refresh_token.as_deref(), Some("next-refresh"));
    let refresh = store
        .get_refresh_token("next-refresh")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refresh.device_id.as_str(), tablet.as_str());
    assert!(store.get_access_token("access0").await.unwrap().is_some());
}

#[sqlx::test(migrations = "./migrations")]
async fn oauth_device_session_checks_version_for_passwordless_accounts(pool: PgPool) {
    use asaroton_store::{Error, NewDeviceSession};

    let store = PostgresStore::from_pool(pool.clone());
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let version = || {
        sqlx::query_scalar("SELECT credential_version FROM users WHERE user_id = $1")
            .bind(alice.as_str())
            .fetch_one(&pool)
    };
    let previous = version().await.unwrap();
    let grant = |checked, access, refresh| {
        store.create_oauth_device_session(
            NewDeviceSession {
                user_id: alice,
                device_id: device_id!("TABLET"),
                display_name: None,
                access_token: access,
                access_expires_ts: None,
                refresh_token: Some(refresh),
            },
            "client",
            "read",
            checked,
        )
    };
    assert!(
        store
            .get_password_credential(alice)
            .await
            .unwrap()
            .is_none()
    );
    store
        .set_password_hash(alice, Some("temporary"))
        .await
        .unwrap();
    store.set_password_hash(alice, None).await.unwrap();
    assert!(
        store
            .get_password_credential(alice)
            .await
            .unwrap()
            .is_none()
    );
    let current = version().await.unwrap();
    assert_ne!(current, previous);
    assert!(
        grant(current, "first-access", "first-refresh")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        grant(previous, "new-access", "new-refresh").await,
        Err(Error::StalePasswordCredential)
    ));
    store.set_locked(alice, true).await.unwrap();
    assert!(matches!(
        grant(current, "new-access", "new-refresh").await,
        Err(Error::AccountLocked)
    ));
    assert!(
        store
            .get_access_token("first-access")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .get_refresh_token("new-refresh")
            .await
            .unwrap()
            .is_none()
    );
    store.deactivate_account(alice, false, &[]).await.unwrap();
    assert!(matches!(
        grant(current, "new-access", "new-refresh").await,
        Err(Error::AccountDeactivated)
    ));
}

#[sqlx::test(migrations = "./migrations")]
async fn oauth_device_session_concurrent_grants_leave_one_matching_pair(pool: PgPool) {
    use asaroton_store::{NewDeviceSession, OauthStore};

    let store = PostgresStore::from_pool(pool);
    create_refreshable_session(&store).await;
    let alice = user_id!("@alice:example.org");
    let phone = device_id!("PHONE");
    let grant = |client, scope, access, refresh| {
        store.create_oauth_device_session(
            NewDeviceSession {
                user_id: alice,
                device_id: phone,
                display_name: None,
                access_token: access,
                access_expires_ts: None,
                refresh_token: Some(refresh),
            },
            client,
            scope,
            0,
        )
    };
    let (a, b) = tokio::try_join!(
        grant("client-a", "read", "a1", "r1"),
        grant("client-b", "write", "a2", "r2")
    )
    .unwrap();
    let last = if a == ["access0"] {
        assert_eq!(b, ["a1"]);
        ("client-b", "write", "a2", "r2", "a1", "r1")
    } else {
        assert_eq!(b, ["access0"]);
        assert_eq!(a, ["a2"]);
        ("client-a", "read", "a1", "r1", "a2", "r2")
    };
    let (client, scope, access, refresh, old_access, old_refresh) = last;
    assert_eq!(
        store.device_oauth(alice, phone).await.unwrap(),
        Some((Some(client.into()), Some(scope.into())))
    );
    let token = store.get_access_token(access).await.unwrap().unwrap();
    assert_eq!(token.refresh_token.as_deref(), Some(refresh));
    assert!(store.get_refresh_token(refresh).await.unwrap().is_some());
    assert!(store.get_access_token(old_access).await.unwrap().is_none());
    assert!(
        store
            .get_refresh_token(old_refresh)
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_access_token("access0").await.unwrap().is_none());
    assert!(store.get_refresh_token("refresh0").await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn refresh_rotation_handles_expired_access_and_refresh_tokens(pool: PgPool) {
    use asaroton_store::RefreshRotation;

    let store = PostgresStore::from_pool(pool.clone());
    create_refreshable_session(&store).await;
    let rotate =
        |source, access, refresh| store.rotate_refresh_token(source, access, refresh, 60_000);
    assert!(matches!(
        rotate("refresh0", "access1", "refresh1").await.unwrap(),
        RefreshRotation::Rotated(_)
    ));
    sqlx::query("UPDATE access_tokens SET expires_ts=created_ts WHERE token='access1'")
        .execute(&pool)
        .await
        .unwrap();
    let RefreshRotation::Rotated(retry) = rotate("refresh0", "access2", "unused").await.unwrap()
    else {
        panic!("retrying a live refresh token should succeed");
    };
    assert_eq!(retry.access_token, "access2");
    assert_eq!(retry.refresh_token, "refresh1");
    assert!(store.get_refresh_token("unused").await.unwrap().is_none());

    sqlx::query("UPDATE refresh_tokens SET expires_ts=created_ts WHERE token='refresh1'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        rotate("refresh1", "access3", "refresh3").await.unwrap(),
        RefreshRotation::Expired
    ));
    assert!(store.get_refresh_token("refresh0").await.unwrap().is_some());
    assert!(store.get_refresh_token("refresh3").await.unwrap().is_none());
}

#[sqlx::test(migrations = "./migrations")]
async fn refresh_rotation_queued_during_admin_deactivation_and_reactivation(pool: PgPool) {
    use asaroton_store::RefreshRotation;

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    create_refreshable_session(&store).await;

    // Queue the real administrative writes and the rotation on the same account, in that
    // order. Wait for PostgreSQL to confirm each arrival before starting the next operation.
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM users WHERE user_id = $1 FOR UPDATE")
        .bind(alice.as_str())
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut deactivate = store.deactivate_account(alice, false, &[]);
    tokio::select! {
        r = &mut deactivate => panic!("deactivation finished before the account was released: {r:?}"),
        () = until(&pool, LOCK_WAITERS, 1) => {}
    }
    let mut reactivate = store.set_deactivated(alice, false);
    tokio::select! {
        r = &mut reactivate => panic!("reactivation finished before the account was released: {r:?}"),
        () = until(&pool, LOCK_WAITERS, 2) => {}
    }
    let mut refresh = store.rotate_refresh_token("refresh0", "access1", "refresh1", 60_000);
    tokio::select! {
        r = &mut refresh => panic!("rotation finished before the account was released: {r:?}"),
        () = until(&pool, LOCK_WAITERS, 3) => {}
    }
    gate.rollback().await.unwrap();
    let (_, (), result) = tokio::try_join!(deactivate, reactivate, refresh).unwrap();
    assert!(!store.get_user(alice).await.unwrap().unwrap().is_deactivated);
    assert!(matches!(result, RefreshRotation::Unknown));
    assert!(store.get_refresh_token("refresh1").await.unwrap().is_none());
    assert!(store.get_access_token("access1").await.unwrap().is_none());
}

/// A refresh token is kept until what replaced it is used, and then goes together with the
/// access tokens that were handed out with it.
#[sqlx::test(migrations = "./migrations")]
async fn a_refresh_token_goes_when_what_replaced_it_is_used(pool: PgPool) {
    use asaroton_store::RefreshToken;
    let store = PostgresStore::from_pool(pool);
    let alice = user_id!("@alice:example.org");
    let device = device_id!("PHONE");
    store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    store.create_device(alice, device, None).await.unwrap();
    let now = now_ts();
    let refresh = |token: &str, next: Option<&str>| RefreshToken {
        token: token.into(),
        user_id: alice.to_owned(),
        device_id: device.to_owned(),
        created_ts: now,
        expires_ts: None,
        next_token: next.map(Into::into),
        grant: asaroton_store::TokenGrant::Classic,
    };
    let access = |token: &str, with: &str, created_ts: i64, expires_ts: i64| AccessToken {
        token: token.into(),
        user_id: alice.to_owned(),
        device_id: Some(device.to_owned()),
        created_ts,
        expires_ts: Some(expires_ts),
        refresh_token: Some(with.into()),
        puppets_user_id: None,
        grant: asaroton_store::TokenGrant::Classic,
    };
    // The old pair, the pair that replaced it, and a token that has nothing to do with them.
    store
        .create_refresh_token(refresh("r1", Some("r2")))
        .await
        .unwrap();
    store
        .create_refresh_token(refresh("r2", None))
        .await
        .unwrap();
    for token in [
        access("a1", "r1", now, now + 60_000),
        access("a2-expired", "r2", now - 2, now - 1),
        access("a2-older", "r2", now - 1, now + 60_000),
        access("a2", "r2", now, now + 60_000),
    ] {
        store.create_access_token(token).await.unwrap();
    }
    store
        .create_access_token(AccessToken {
            token: "plain".into(),
            user_id: alice.to_owned(),
            device_id: Some(device.to_owned()),
            created_ts: now,
            expires_ts: None,
            refresh_token: None,
            puppets_user_id: None,
            grant: asaroton_store::TokenGrant::Classic,
        })
        .await
        .unwrap();

    let handed_out = store.access_token_for_refresh_token("r2").await.unwrap();
    assert_eq!(
        handed_out.map(|t| t.token).as_deref(),
        Some("a2"),
        "the newest that has not expired"
    );
    assert!(
        store
            .access_token_for_refresh_token("none")
            .await
            .unwrap()
            .is_none()
    );

    // Nothing replaced r1, so using it revokes nothing.
    assert!(
        store
            .revoke_refresh_token_predecessor("r1")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.get_refresh_token("r1").await.unwrap().is_some());
    // Using r2, or an access token that came with it, ends r1 and a1.
    assert_eq!(
        store.revoke_refresh_token_predecessor("r2").await.unwrap(),
        vec!["a1".to_owned()]
    );
    assert!(store.get_refresh_token("r1").await.unwrap().is_none());
    assert!(store.get_access_token("a1").await.unwrap().is_none());
    assert!(store.get_refresh_token("r2").await.unwrap().is_some());
    assert!(store.get_access_token("a2").await.unwrap().is_some());
    assert!(store.get_access_token("plain").await.unwrap().is_some());
    assert!(
        store
            .revoke_refresh_token_predecessor("r2")
            .await
            .unwrap()
            .is_empty(),
        "once"
    );
}

/// A table lock that keeps writers out and lets readers in, for as long as the returned
/// transaction is open.
async fn lock_against_writing(
    pool: &PgPool,
    table: &str,
) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut lock = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"
    )))
    .execute(&mut *lock)
    .await
    .unwrap();
    lock
}

/// Waits until a query with one number as its parameter answers true.
/// How long the tests that stage concurrent writes wait for something that should happen at
/// once. Only an upper bound: they go on the moment it happens. A machine under heavy load
/// (builds and other suites beside the check, statements taking seconds) needed more than the
/// five seconds these waits once had (tracker #106).
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(30);
const LOCK_WAITERS: &str = "SELECT count(*) >= $1 FROM pg_stat_activity
    WHERE datname=current_database() AND wait_event_type='Lock'";

async fn until(pool: &PgPool, sql: &'static str, n: i64) {
    let deadline = std::time::Instant::now() + PATIENCE;
    while std::time::Instant::now() < deadline {
        if sqlx::query_scalar::<_, bool>(sql)
            .bind(n)
            .fetch_one(pool)
            .await
            .unwrap()
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out after {PATIENCE:?} waiting for: {sql}");
}

/// A message of Bob's in the room, building on its newest event.
fn message_in(d: &RoomDriver, body: &str) -> Pdu {
    PduBuilder::new(
        user_id!("@bob:example.org").to_owned(),
        TimelineEventType::RoomMessage,
    )
    .room_id(d.room_id.clone().unwrap())
    .content(&json!({ "msgtype": "m.text", "body": body }))
    .unwrap()
    .prev_events(d.last.clone())
    .auth_events(d.events.iter().take(3).map(|e| e.event_id().to_owned()))
    .depth(UInt::from(50u32))
    .build(&d.rules, &d.key, server_name!("example.org"))
    .unwrap()
}

/// Stores a timeline event from a task of its own, with or without new forward extremities.
fn write_in_a_task(
    store: &PostgresStore,
    pdu: Pdu,
    group: i64,
    with_extremities: bool,
    delta: Option<CurrentStateDelta>,
) -> tokio::task::JoinHandle<asaroton_store::PersistedEvent> {
    let store = store.clone();
    tokio::spawn(async move {
        let extremities = with_extremities.then(|| vec![pdu.event_id().to_owned()]);
        store
            .persist_event(PersistEvent {
                pdu,
                state: EventState::Existing(group),
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: delta,
                forward_extremities: extremities,
            })
            .await
            .unwrap()
    })
}

#[sqlx::test(migrations = "./migrations")]
async fn sticky_events_are_noted_capped_per_sender_and_forgotten_once_expired(pool: PgPool) {
    use asaroton_core::sticky::{MAX_STICKY_MS, Sticky, StickyMarker};
    let store = PostgresStore::from_pool(pool.clone());
    let d = build_room(&store, &RoomVersionId::V10).await;
    let room_id = d.room_id.clone().unwrap();
    let group = d.state_group.unwrap();
    let now = now_ts();
    let sticky_message = |body: &str, sender: &str, ts: i64, marker| {
        PduBuilder::new(
            OwnedUserId::try_from(sender).unwrap(),
            TimelineEventType::RoomMessage,
        )
        .room_id(room_id.clone())
        .content(&json!({ "msgtype": "m.text", "body": body }))
        .unwrap()
        .prev_events(d.last.clone())
        .auth_events(d.events.iter().take(3).map(|e| e.event_id().to_owned()))
        .depth(UInt::from(50u32))
        .origin_server_ts(asaroton_core::ruma::MilliSecondsSinceUnixEpoch(
            UInt::try_from(ts).unwrap(),
        ))
        .sticky(Sticky {
            marker,
            duration_ms: 600_000,
        })
        .build(&d.rules, &d.key, server_name!("example.org"))
        .unwrap()
    };
    let persist = |pdu: Pdu, soft_failed: bool| {
        let store = store.clone();
        async move {
            store
                .persist_event(PersistEvent {
                    pdu,
                    state: EventState::Existing(group),
                    soft_failed,
                    backfilled: false,
                    stream_ordering: None,
                    current_state_delta: None,
                    forward_extremities: None,
                })
                .await
                .unwrap()
                .stream_ordering
        }
    };

    // Noted, with its marker kept, and returned while it is sticky.
    let first = sticky_message("one", "@bob:example.org", now, StickyMarker::Unstable);
    let at = persist(first.clone(), false).await;
    let found = store
        .sticky_events(&room_id, now, 0, i64::MAX, 100)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].event_id(), first.event_id());
    assert_eq!(found[0].stream_ordering, at);
    assert!(found[0].received_ts >= now);
    assert_eq!(
        Sticky::of_canonical(found[0].pdu.raw()).map(|s| s.marker),
        Some(StickyMarker::Unstable)
    );
    // Not past its expiry, nor outside the asked window.
    assert!(
        store
            .sticky_events(&room_id, now + 600_001, 0, i64::MAX, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .sticky_events(&room_id, now, at, i64::MAX, 100)
            .await
            .unwrap()
            .is_empty()
    );

    // Sent two hours ago: expired on arrival, so never noted. Soft-failed: not noted either.
    let old = sticky_message(
        "old",
        "@bob:example.org",
        now - 2 * MAX_STICKY_MS,
        StickyMarker::Stable,
    );
    persist(old, false).await;
    let failed = sticky_message("failed", "@carol:example.org", now, StickyMarker::Stable);
    persist(failed, true).await;
    assert_eq!(
        store
            .sticky_events(&room_id, now, 0, i64::MAX, 100)
            .await
            .unwrap()
            .len(),
        1
    );

    // One sender keeps at most 50; the oldest go first. Another sender is not affected.
    let mut bobs = vec![first.event_id().to_owned()];
    for i in 0..55 {
        let pdu = sticky_message(
            &format!("m{i}"),
            "@bob:example.org",
            now,
            StickyMarker::Stable,
        );
        bobs.push(pdu.event_id().to_owned());
        persist(pdu, false).await;
    }
    let dave = sticky_message("dave's", "@dave:example.org", now, StickyMarker::Stable);
    persist(dave.clone(), false).await;
    let all = store
        .sticky_events(&room_id, now, 0, i64::MAX, 1000)
        .await
        .unwrap();
    let kept: Vec<_> = all
        .iter()
        .filter(|e| e.pdu.sender().as_str() == "@bob:example.org")
        .map(|e| e.event_id().to_owned())
        .collect();
    assert_eq!(kept, bobs[bobs.len() - 50..].to_vec());
    assert!(all.iter().any(|e| e.event_id() == dave.event_id()));

    // Expired rows are forgotten by the prune: Bob's 50, Dave's, and Carol's soft-failed one
    // (kept apart, to be checked again when the room's state changes).
    assert_eq!(store.prune_expired_sticky(now + 600_001).await.unwrap(), 52);
    assert_eq!(store.prune_expired_sticky(now + 600_001).await.unwrap(), 0);
}

#[sqlx::test(migrations = "./migrations")]
async fn erased_accounts_and_first_memberships(pool: PgPool) {
    use asaroton_store::E2eeStore;
    let store = PostgresStore::from_pool(pool);
    let mut d = build_room(&store, &RoomVersionId::V11).await;
    let room = d.room_id.clone().unwrap();
    let alice = user_id!("@alice:example.org");
    let bob = user_id!("@bob:example.org");
    let carol = user_id!("@carol:other.org");
    let position = |m: Option<asaroton_store::Membership>| m.unwrap().stream_ordering;
    let alice_join = position(store.get_membership(&room, alice).await.unwrap());
    let bob_join = position(store.get_membership(&room, bob).await.unwrap());
    let elsewhere: OwnedRoomId = "!elsewhere:example.org".try_into().unwrap();

    // The first join counts; leaving and joining again does not move it.
    let first = store
        .first_member_positions(bob, &[room.clone(), elsewhere.clone()])
        .await
        .unwrap();
    assert_eq!(first, HashMap::from([(room.clone(), bob_join)]));
    d.send(
        bob,
        TimelineEventType::RoomMember,
        Some(bob.as_str()),
        json!({ "membership": "leave" }),
    )
    .await;
    d.send(
        bob,
        TimelineEventType::RoomMember,
        Some(bob.as_str()),
        json!({ "membership": "join" }),
    )
    .await;
    let first = store
        .first_member_positions(bob, std::slice::from_ref(&room))
        .await
        .unwrap();
    assert_eq!(first.get(&room), Some(&bob_join));
    // Only who is out of a room forgets it.
    store.set_forgotten(&room, bob, true).await.unwrap();
    let there = store.get_membership(&room, bob).await.unwrap();
    assert!(!there.unwrap().forgotten);

    // An invite counts too, for the user and for their server.
    let invite = d
        .send(
            alice,
            TimelineEventType::RoomMember,
            Some(carol.as_str()),
            json!({ "membership": "invite" }),
        )
        .await;
    let invited_at = store
        .get_event(invite.event_id())
        .await
        .unwrap()
        .unwrap()
        .stream_ordering;
    let first = store
        .first_member_positions(carol, std::slice::from_ref(&room))
        .await
        .unwrap();
    assert_eq!(first.get(&room), Some(&invited_at));
    // But only a join makes it a room that the user was joined to.
    for (user, joined) in [(bob, true), (carol, false)] {
        let rooms = [room.clone(), elsewhere.clone()];
        let once = store.rooms_once_joined(user, &rooms).await.unwrap();
        assert_eq!(once.contains(&room), joined, "{user}");
        assert_eq!(once.len(), usize::from(joined), "{user}");
    }
    // A server whose name ends another's ("ther.org") is not that server.
    for (name, want) in [
        ("other.org", Some(invited_at)),
        ("example.org", Some(alice_join)),
        ("ther.org", None),
    ] {
        let server = asaroton_core::ruma::ServerName::parse(name).unwrap();
        assert_eq!(
            store
                .first_server_member_position(&room, &server)
                .await
                .unwrap(),
            want,
            "{name}"
        );
    }

    // Marking: at the end of the events stream, each time.
    store.create_user(account(alice)).await.unwrap();
    assert!(store.erased_users().await.unwrap().is_empty());
    let end = store.max_stream_ordering().await.unwrap();
    store.deactivate_account(alice, true, &[]).await.unwrap();
    let marked = async || -> Vec<_> {
        let all = store.erased_users().await.unwrap();
        let mut all: Vec<_> = all.into_iter().map(|e| (e.user_id, e.at)).collect();
        all.sort();
        all
    };
    assert_eq!(marked().await, [(alice.to_owned(), end)]);
    d.send(
        bob,
        TimelineEventType::RoomMessage,
        None,
        json!({ "msgtype": "m.text", "body": "later" }),
    )
    .await;
    let later = store.max_stream_ordering().await.unwrap();
    for _ in 0..2 {
        store.deactivate_account(alice, true, &[]).await.unwrap();
        assert_eq!(
            marked().await,
            [(alice.to_owned(), end), (alice.to_owned(), later)]
        );
    }

    // Account data, push rules and filters go; somebody else's stay.
    for user in [alice, bob] {
        store
            .set_account_data(user, None, "m.direct", &json!({ "x": 1 }))
            .await
            .unwrap();
        store
            .set_account_data(user, Some(&room), "m.tag", &json!({ "tags": {} }))
            .await
            .unwrap();
        store
            .set_push_rules(user, &json!({ "n": 1 }))
            .await
            .unwrap();
        store.create_filter(user, &json!({})).await.unwrap();
    }
    store.erase_account_data(alice).await.unwrap();
    assert!(store.account_data_since(alice, 0).await.unwrap().is_empty());
    assert!(store.get_push_rules(alice).await.unwrap().is_none());
    assert!(store.get_filter(alice, 1).await.unwrap().is_none());
    assert_eq!(store.account_data_since(bob, 0).await.unwrap().len(), 2);
    assert!(store.get_push_rules(bob).await.unwrap().is_some());
    assert!(store.get_filter(bob, 1).await.unwrap().is_some());
}

include!("fixtures/room_directory.rs");

#[sqlx::test(migrations = "./migrations")]
async fn directory_filters_state_and_pagination_match_sqlite(pool: PgPool) {
    sqlx::raw_sql(include_str!("fixtures/room_directory.sql"))
        .execute(&pool)
        .await
        .unwrap();
    check_directory(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/room_purge.rs"]
mod room_purge;

#[sqlx::test(migrations = "./migrations")]
async fn what_goes_with_the_events_of_a_purge_matches_sqlite(pool: PgPool) {
    for seed in [
        include_str!("fixtures/room_directory.sql"),
        include_str!("fixtures/room_purge.sql"),
    ] {
        sqlx::raw_sql(seed).execute(&pool).await.unwrap();
    }
    room_purge::check(&PostgresStore::from_pool(pool.clone()), async |sql| {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(&pool)
            .await
            .unwrap()
    })
    .await;
}

/// What purges of before migration 70 left behind of events that are gone.
#[sqlx::test(migrations = false)]
async fn what_purges_left_behind_goes_with_the_update(pool: PgPool) {
    use asaroton_store::postgres::MIGRATOR;
    MIGRATOR.run_to(68, &pool).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO events (stream_ordering, event_id, room_id, event_type, sender,
                             origin_server_ts, depth, json, received_ts)
         VALUES (1, '$here', '!room:x', 'm.room.message', '@a:x', 1, 1, '{}', 1),
                (2, '$lone', '!room:x', 'm.room.message', '@a:x', 1, 1, '{}', 1);
         INSERT INTO missing_events VALUES
             ('!room:x', '$unknown', '$here'), ('!room:x', '$unknown', '$gone');
         INSERT INTO event_txn_ids VALUES
             ('@a:x', 'dev', 'send:1', '$here', 0), ('@a:x', 'dev', 'event:$here', '1', 0),
             ('@a:x', 'dev', 'event:$gone', '2', 0), ('@a:x', 'dev', 'event:$lone', '3', 0);",
    )
    .execute(&pool)
    .await
    .unwrap();
    MIGRATOR.run(&pool).await.unwrap();
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT referenced_by FROM missing_events UNION ALL
         SELECT txn_id FROM event_txn_ids ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(left, ["$here", "event:$here", "event:$lone", "send:1"]);
}

include!("fixtures/deactivation.rs");

#[sqlx::test(migrations = "./migrations")]
async fn a_deactivation_notes_what_is_left_to_do(pool: PgPool) {
    check_departures(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/oauth_devices.rs"]
mod oauth_devices;

#[sqlx::test(migrations = "./migrations")]
async fn the_devices_of_an_account_come_with_their_apps(pool: PgPool) {
    oauth_devices::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/credential_version.rs"]
mod credential_version;

#[sqlx::test(migrations = "./migrations")]
async fn an_approval_holds_for_the_credentials_it_was_given_with(pool: PgPool) {
    use sqlx::{Connection, PgConnection};

    let options = pool.connect_options();
    let mut raw = PgConnection::connect_with(&options).await.unwrap();
    let other = PostgresStore::from_pool(pool.clone());
    credential_version::check(&PostgresStore::from_pool(pool), &other, async |sql| {
        sqlx::raw_sql(sql).execute(&mut raw).await.unwrap();
    })
    .await;
}

include!("fixtures/discovery.rs");

#[sqlx::test(migrations = "./migrations")]
async fn old_results_of_discovery_are_forgotten(pool: PgPool) {
    check_prune_discovery(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/old_txn_ids.rs"]
mod old_txn_ids;

#[sqlx::test(migrations = "./migrations")]
async fn old_transaction_ids_are_forgotten(pool: PgPool) {
    old_txn_ids::check(&PostgresStore::from_pool(pool)).await;
}

/// The clean-up and a purge can be at the same rows, each in its own order. The clean-up leaves
/// those to the purge: if it waited for them, each could wait for the other.
#[sqlx::test(migrations = "./migrations")]
async fn forgetting_transaction_ids_does_not_wait_for_a_purge(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    for n in ["a", "b"] {
        store
            .set_txn_event(alice, None, n, ruma::event_id!("$event"), None)
            .await
            .unwrap();
    }
    let mut purge = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM event_txn_ids WHERE txn_id = 'a'")
        .execute(&mut *purge)
        .await
        .unwrap();
    let later = asaroton_store::now_ts() + 60_000;
    let forget = store.prune_txn_ids(later);
    let gone = tokio::time::timeout(std::time::Duration::from_secs(20), forget).await;
    assert_eq!(gone.unwrap().unwrap(), 1);
    purge.rollback().await.unwrap();
    assert_eq!(store.prune_txn_ids(later).await.unwrap(), 1);
}

#[path = "fixtures/old_changes.rs"]
mod old_changes;

#[sqlx::test(migrations = "./migrations")]
async fn of_old_device_list_changes_the_last_ones_stay(pool: PgPool) {
    let open = || PostgresStore::from_pool(pool.clone());
    old_changes::check(&open(), async || open()).await;
}

include!("fixtures/user_keys.rs");

#[sqlx::test(migrations = "./migrations")]
async fn the_keys_of_users_are_read_and_changed_together(pool: PgPool) {
    check_user_keys(&PostgresStore::from_pool(pool)).await;
}

/// Two devices store the same session in the key backup at once. The second one waits for the
/// first, and then keeps the copy that can read more.
#[sqlx::test(migrations = "./migrations")]
async fn two_devices_back_up_one_session_at_once(pool: PgPool) {
    use asaroton_store::{BackupKey, KeyBackupStore};

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    let version = store
        .create_backup_version(alice, &json!({ "algorithm": "a", "auth_data": {} }))
        .await
        .unwrap();
    let mut other = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO key_backup_keys (user_id, version, room_id, session_id, first_message_index, forwarded_count, is_verified, session_data)
         VALUES ($1, $2, '!room:example.org', 'session', 0, 0, FALSE, '{\"from\":0}')",
    )
    .bind(alice.as_str())
    .bind(version.parse::<i64>().unwrap())
    .execute(&mut *other)
    .await
    .unwrap();
    let late = [BackupKey {
        room_id: ruma::room_id!("!room:example.org").to_owned(),
        session_id: "session".to_owned(),
        first_message_index: 40,
        forwarded_count: 0,
        is_verified: false,
        data: json!({ "from": 40 }),
    }];
    let upload = store.put_backup_keys(alice, &version, &late);
    let first = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        other.commit().await.unwrap();
    };
    let (uploaded, ()) = tokio::join!(upload, first);
    uploaded.unwrap();
    let kept = store
        .get_backup_keys(alice, &version, None, None)
        .await
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].first_message_index, 0);
}

/// A device stores a key while another one deletes the backup version. It waits for that, and then
/// hears that the version is gone.
#[sqlx::test(migrations = "./migrations")]
async fn a_key_for_a_backup_version_that_is_being_deleted(pool: PgPool) {
    use asaroton_store::{BackupKey, Error, KeyBackupStore};

    let store = PostgresStore::from_pool(pool.clone());
    let alice = user_id!("@alice:example.org");
    let version = store
        .create_backup_version(alice, &json!({ "algorithm": "a", "auth_data": {} }))
        .await
        .unwrap();
    let mut other = pool.begin().await.unwrap();
    sqlx::query("UPDATE key_backup_versions SET deleted = TRUE")
        .execute(&mut *other)
        .await
        .unwrap();
    let keys = [BackupKey {
        room_id: ruma::room_id!("!room:example.org").to_owned(),
        session_id: "session".to_owned(),
        first_message_index: 0,
        forwarded_count: 0,
        is_verified: false,
        data: json!({}),
    }];
    let deletion = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        other.commit().await.unwrap();
    };
    let (stored, ()) = tokio::join!(store.put_backup_keys(alice, &version, &keys), deletion);
    assert!(matches!(stored, Err(Error::NotFound(_))), "{stored:?}");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM key_backup_keys")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
    let removed = store.delete_backup_keys(alice, &version, None, None).await;
    assert!(matches!(removed, Err(Error::NotFound(_))), "{removed:?}");
}

#[path = "fixtures/waiting_redactions.rs"]
mod waiting_redactions;

#[sqlx::test(migrations = "./migrations")]
async fn an_event_and_its_redaction_meet_in_any_order(pool: PgPool) {
    let db = PostgresStore::from_pool(pool.clone());
    waiting_redactions::check_piles(&db, async |target| {
        sqlx::query_scalar("SELECT count(*) FROM waiting_redactions WHERE redacts = $1")
            .bind(target)
            .fetch_one(&pool)
            .await
            .unwrap()
    })
    .await;
    waiting_redactions::check_leftovers(&db, async |filed, named| {
        for (redaction, target, reach) in filed {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_id, redacts, reach) VALUES ($1, $2, $3)",
            )
            .bind(redaction)
            .bind(target)
            .bind(reach)
            .execute(&pool)
            .await
            .unwrap();
        }
        for (user, name, picture) in named {
            sqlx::query(
                "UPDATE room_memberships SET display_name = $1, avatar_url = $2 WHERE user_id = $3",
            )
            .bind(name)
            .bind(picture)
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        }
        let migration = (asaroton_store::postgres::MIGRATOR.iter())
            .find(|m| m.version == 55)
            .unwrap();
        for _ in 0..2 {
            let mut tx = pool.begin().await.unwrap();
            sqlx::raw_sql(migration.sql.clone())
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        sqlx::query_scalar("SELECT event_id FROM waiting_redactions")
            .fetch_all(&pool)
            .await
            .unwrap()
    })
    .await;
    waiting_redactions::check(&db).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn the_content_of_a_redacted_event_is_forgotten(pool: PgPool) {
    let db = PostgresStore::from_pool(pool.clone());
    let migration = (asaroton_store::postgres::MIGRATOR.iter())
        .find(|m| m.version == 57)
        .unwrap();
    waiting_redactions::check_forgotten(
        &db,
        migration.sql.as_str(),
        async |sql| {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        },
        async |sql| {
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_one(&pool)
                .await
                .unwrap()
        },
    )
    .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn it_is_known_which_events_name_an_uploaded_file(pool: PgPool) {
    let db = PostgresStore::from_pool(pool.clone());
    let migration = (asaroton_store::postgres::MIGRATOR.iter())
        .find(|m| m.version == 58)
        .unwrap();
    waiting_redactions::check_named_files(
        &db,
        migration.sql.as_str(),
        async |sql| {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        },
        async |sql| {
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_one(&pool)
                .await
                .unwrap()
        },
    )
    .await;
}

#[path = "fixtures/departures.rs"]
mod departures;

#[sqlx::test(migrations = "./migrations")]
async fn who_is_put_out_of_a_room_has_left_it(pool: PgPool) {
    departures::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/members_by_server.rs"]
mod members_by_server;

#[sqlx::test(migrations = "./migrations")]
async fn the_servers_of_a_room_are_those_of_its_members(pool: PgPool) {
    members_by_server::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/held_back.rs"]
mod held_back;

#[sqlx::test(migrations = "./migrations")]
async fn a_room_holds_back_so_many_events(pool: PgPool) {
    held_back::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/bounded_pages.rs"]
mod bounded_pages;

#[sqlx::test(migrations = "./migrations")]
async fn a_page_has_what_lies_between_its_ends(pool: PgPool) {
    bounded_pages::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/whole_state.rs"]
mod whole_state;

#[sqlx::test(migrations = "./migrations")]
async fn a_whole_state_is_stored_as_it_was_row_by_row(pool: PgPool) {
    whole_state::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/branches.rs"]
mod branches;

#[sqlx::test(migrations = "./migrations")]
async fn how_branches_differ_is_what_their_whole_states_have(pool: PgPool) {
    branches::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/awaiting.rs"]
mod awaiting;

#[sqlx::test(migrations = "./migrations")]
async fn no_room_or_server_takes_the_whole_list(pool: PgPool) {
    awaiting::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/receipts_forward.rs"]
mod receipts_forward;

#[sqlx::test(migrations = "./migrations")]
async fn a_receipt_only_goes_forward(pool: PgPool) {
    receipts_forward::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/gone_rooms.rs"]
mod gone_rooms;

#[sqlx::test(migrations = "./migrations")]
async fn a_deleted_room_leaves_its_users_the_event_they_left_with(pool: PgPool) {
    gone_rooms::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/leaving_room.rs"]
mod leaving_room;

#[sqlx::test(migrations = "./migrations")]
async fn a_deleted_room_is_gone_before_its_events_are(pool: PgPool) {
    leaving_room::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/own_events.rs"]
mod own_events;

#[sqlx::test(migrations = "./migrations")]
async fn what_this_server_owes_the_others(pool: PgPool) {
    own_events::check(&PostgresStore::from_pool(pool.clone()), async |sql| {
        sqlx::query(sql).execute(&pool).await.unwrap();
    })
    .await;
}

#[path = "fixtures/event_forms.rs"]
mod event_forms;

#[sqlx::test(migrations = "./migrations")]
async fn an_event_is_stored_the_same_in_both_forms(pool: PgPool) {
    event_forms::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/call_standings.rs"]
mod call_standings;

#[sqlx::test(migrations = "./migrations")]
async fn who_may_be_in_a_call(pool: PgPool) {
    call_standings::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/guest_upgrade.rs"]
mod guest_upgrade;

#[sqlx::test(migrations = "./migrations")]
async fn a_guest_becomes_an_ordinary_user(pool: PgPool) {
    guest_upgrade::check(&PostgresStore::from_pool(pool)).await;
}

include!("fixtures/user_directory.rs");

#[sqlx::test(migrations = "./migrations")]
async fn the_user_directory_has_the_members_of_open_rooms(pool: PgPool) {
    check_user_directory(&PostgresStore::from_pool(pool)).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn an_openid_token_keeps_the_service_it_is_for(pool: PgPool) {
    use asaroton_store::{OpenIdOwner, RtcStore};

    let store = PostgresStore::from_pool(pool);
    let alice = user_id!("@alice:example.org");
    let service = "https://calls.example.org/Livekit/jwt/";
    let owner = |audience: Option<&str>| OpenIdOwner {
        user_id: alice.to_owned(),
        device_id: None,
        audience: audience.map(str::to_owned),
    };
    for (token, audience) in [("any", None), ("one", Some(service))] {
        (store
            .add_openid_token(token, alice, None, audience, 25)
            .await)
            .unwrap();
        assert_eq!(
            store.openid_token_owner(token, 24).await.unwrap(),
            Some(owner(audience))
        );
        assert_eq!(store.openid_token_owner(token, 25).await.unwrap(), None);
    }
    assert!(
        store
            .add_openid_token("one", alice, None, None, 50)
            .await
            .is_err()
    );
    assert_eq!(store.purge_expired_openid_tokens(25).await.unwrap(), 2);
}

#[sqlx::test(migrations = "./migrations")]
async fn rtc_leave_replacement_preserves_the_delegation_when_the_delay_is_missing(pool: PgPool) {
    use asaroton_core::ruma::room_id;
    use asaroton_store::{DelayedEvent, DelayedEventStore, DelegatedLeave, RtcStore};

    let store = PostgresStore::from_pool(pool);
    let original = DelegatedLeave {
        delay_id: "original".into(),
        user_id: user_id!("@alice:example.org").to_owned(),
        room_id: room_id!("!call:example.org").to_owned(),
        lk_room: "call".into(),
        lk_identity: "alice-device".into(),
        created_ts: 100,
        connected_ts: Some(110),
    };
    let replacement = DelegatedLeave {
        delay_id: "replacement".into(),
        created_ts: 200,
        connected_ts: None,
        ..original.clone()
    };
    let delayed_event = |leave: &DelegatedLeave| DelayedEvent {
        delay_id: leave.delay_id.clone(),
        user_id: leave.user_id.clone(),
        device_id: None,
        room_id: leave.room_id.clone(),
        event_type: "org.matrix.msc3401.call.member".into(),
        state_key: Some(leave.user_id.to_string()),
        content: json!({}),
        delay_ms: 30_000,
        running_since: leave.created_ts,
        txn_id: None,
        finalised: None,
        sticky: None,
    };
    store
        .add_delayed_event(&delayed_event(&original))
        .await
        .unwrap();
    assert!(store.add_delegated_leave(&original).await.unwrap());

    assert!(!store.add_delegated_leave(&replacement).await.unwrap());
    assert_eq!(
        store
            .delegated_leave_for(&original.lk_room, &original.lk_identity)
            .await
            .unwrap(),
        Some(original)
    );

    store
        .add_delayed_event(&delayed_event(&replacement))
        .await
        .unwrap();
    assert!(store.add_delegated_leave(&replacement).await.unwrap());
    assert_eq!(store.delegated_leaves().await.unwrap(), [replacement]);
}

/// A call's delayed leave, restarted by its client just before the timeout while the disk is
/// slow: the restart's UPDATE holds the row while its commit waits. The worker, which read the
/// event as due before that commit, must not send it (a 1:1 call ended this way on 2026-12-23).
#[sqlx::test(migrations = "./migrations")]
async fn a_restart_still_being_committed_keeps_the_leave_from_the_worker(pool: PgPool) {
    use asaroton_core::ruma::room_id;
    use asaroton_store::{DelayedEvent, DelayedEventStore};

    let store = PostgresStore::from_pool(pool.clone());
    let leave = DelayedEvent {
        delay_id: "leave".into(),
        user_id: user_id!("@alice:example.org").to_owned(),
        device_id: None,
        room_id: room_id!("!call:example.org").to_owned(),
        event_type: "org.matrix.msc3401.call.member".into(),
        state_key: Some("_@alice:example.org_DEVICE_m.call".into()),
        content: json!({}),
        delay_ms: 8_000,
        running_since: 18_745,
        txn_id: None,
        finalised: None,
        sticky: None,
    };
    store.add_delayed_event(&leave).await.unwrap();
    let d = build_room(&store, &RoomVersionId::V10).await;
    let delayed_leave = |now: i64| {
        let event = PersistEvent {
            pdu: message_in(&d, &format!("sent at {now}")),
            state: EventState::Existing(d.state_group.unwrap()),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: None,
            forward_extremities: None,
        };
        let sent_as = asaroton_store::SentAs::Delayed {
            delay_id: "leave".into(),
            now,
            due: true,
        };
        (event, sent_as)
    };

    // The restart (as restart_delayed_event writes it), not yet committed.
    let mut restart = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE delayed_events SET running_since = $2 WHERE delay_id = $1 AND finalised_ts IS NULL",
    )
    .bind("leave")
    .bind(23_700_i64)
    .execute(&mut *restart)
    .await
    .unwrap();
    // The worker still reads the old timeout and sends the event.
    let due = store.due_delayed_events(26_745).await.unwrap();
    assert_eq!(due.len(), 1);
    let sending = tokio::spawn({
        let store = store.clone();
        let event = delayed_leave(26_760);
        async move { store.persist_sent_event(event.0, None, event.1).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !sending.is_finished(),
        "the write waits for the restart's row"
    );
    restart.commit().await.unwrap();

    let refused = sending.await.unwrap();
    assert!(
        matches!(refused, Err(asaroton_store::Error::NotPending)),
        "the restart wins: {refused:?}"
    );
    let ev = store.get_delayed_event_any("leave").await.unwrap().unwrap();
    assert_eq!((ev.running_since, ev.finalised), (23_700, None));
    // Due again at the restarted timeout, and sent once.
    for (now, sent) in [(31_699, false), (31_700, true), (40_000, false)] {
        let (event, sent_as) = delayed_leave(now);
        let id = event.pdu.event_id().to_owned();
        let stored = store.persist_sent_event(event, None, sent_as).await;
        assert_eq!(stored.is_ok(), sent, "at {now}: {stored:?}");
        assert_eq!(store.get_event(&id).await.unwrap().is_some(), sent);
    }
}

/// What may be lost in a crash of the database server is committed without waiting for the disk,
/// and nothing else is, also not on the same connection.
#[sqlx::test(migrations = "./migrations")]
async fn only_what_may_be_lost_does_not_wait_for_the_disk(pool: PgPool) {
    use asaroton_store::{
        AdminMediaStore, DestinationState, DiscoveryEntry, FederationDiagnostics, FederationStore,
    };

    // Runs as the transaction is committed, and notes how.
    sqlx::raw_sql(
        "CREATE TABLE commits (of TEXT NOT NULL, waits TEXT NOT NULL);
         CREATE FUNCTION note_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             INSERT INTO commits VALUES (TG_TABLE_NAME, current_setting('synchronous_commit'));
             RETURN NULL;
         END $$;
         DO $$ DECLARE t TEXT; BEGIN
             FOREACH t IN ARRAY ARRAY['devices', 'media', 'federation_destinations',
                 'federation_received_transactions', 'federation_server_discovery',
                 'federation_outbox'] LOOP
                 EXECUTE format('CREATE CONSTRAINT TRIGGER note AFTER INSERT OR UPDATE ON %I
                     DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION note_commit()', t);
             END LOOP;
         END $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    // scripts/check.sh has no test wait for the disk.
    let waiting = (*pool.connect_options())
        .clone()
        .options([("synchronous_commit", "on")]);
    let one = sqlx::pool::PoolOptions::new()
        .max_connections(1)
        .connect_with(waiting)
        .await
        .unwrap();
    let store = PostgresStore::from_pool(one);
    let commits = async |of: &str| {
        let waits: Vec<String> = sqlx::query_scalar(
            "WITH seen AS (DELETE FROM commits RETURNING *) SELECT waits FROM seen WHERE of = $1",
        )
        .bind(of)
        .fetch_all(&pool)
        .await
        .unwrap();
        waits
    };

    let (alice, device) = (user_id!("@alice:example.org"), device_id!("DEV"));
    store
        .create_user(NewUser {
            user_id: alice.to_owned(),
            password_hash: None,
            display_name: None,
            is_admin: false,
            is_guest: false,
            appservice_id: None,
        })
        .await
        .unwrap();
    store.create_device(alice, device, None).await.unwrap();
    assert_eq!(commits("devices").await, ["on"]);
    store
        .touch_device(alice, device, Some("127.0.0.1"), None)
        .await
        .unwrap();
    assert_eq!(commits("devices").await, ["off"]);
    store
        .update_device(alice, device, Some("Laptop"))
        .await
        .unwrap();
    assert_eq!(commits("devices").await, ["on"]);

    let other = server_name!("other.example");
    for n in 1..=2 {
        let answer = json!({ "n": n });
        store
            .store_received_transaction(other, "txn", &answer)
            .await
            .unwrap();
        assert_eq!(
            commits("federation_received_transactions").await,
            ["off"],
            "{n}"
        );
        let stored = store.received_transaction(other, "txn").await.unwrap();
        assert_eq!(stored, Some(answer));

        let state = DestinationState {
            failure_ts: Some(n),
            last_failure: (n == 2).then(|| "away".to_owned()),
            ..DestinationState::default()
        };
        store.set_destination_state(other, &state).await.unwrap();
        assert_eq!(commits("federation_destinations").await, ["off"], "{n}");
        let stored = store.destination_state(other).await.unwrap();
        assert_eq!(
            (stored.failure_ts, stored.last_failure),
            (Some(n), state.last_failure)
        );

        let entry = DiscoveryEntry {
            server_name: other.to_owned(),
            host: "host.example".into(),
            port: 8448,
            host_header: "other.example".into(),
            tls_name: "other.example".into(),
            expires_ts: n,
        };
        store.set_discovery(&entry).await.unwrap();
        assert_eq!(commits("federation_server_discovery").await, ["off"], "{n}");
        let stored = store.get_discovery(other).await.unwrap().unwrap();
        assert_eq!((stored.port, stored.expires_ts), (8448, n));
    }

    // What another server took in is off its queue; what is put on the queue has to last.
    let room = ruma::room_id!("!room:example.org");
    let typing = json!({ "edu_type": "m.typing", "content": {} });
    store
        .enqueue_edu(&[other.to_owned()], &typing)
        .await
        .unwrap();
    assert_eq!(commits("federation_outbox").await, ["on"]);
    let queued = store.outbox_for(other, 10, 10, &[]).await.unwrap();
    let rows: Vec<i64> = queued.iter().map(|item| item.id).collect();
    assert_eq!(rows.len(), 1);
    let rooms = std::collections::BTreeMap::from([(room.to_owned(), 7)]);
    store
        .acknowledge_transaction(other, &rows, &rooms, 9)
        .await
        .unwrap();
    assert_eq!(commits("federation_destinations").await, ["off"]);
    let left = store.outbox_for(other, 10, 10, &[]).await.unwrap();
    assert!(left.is_empty());
    let state = store.destination_state(other).await.unwrap();
    assert_eq!(
        (state.failure_ts, state.last_successful_ts),
        (None, Some(9))
    );
    // Not for what the same connection does next.
    store
        .enqueue_edu(&[other.to_owned()], &typing)
        .await
        .unwrap();
    assert_eq!(commits("federation_outbox").await, ["on"]);

    sqlx::query(
        "INSERT INTO media (server_name, media_id, created_ts) VALUES ('example.org', 'm', 1)",
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert_eq!(commits("media").await, ["on"]);
    store
        .mark_media_accessed("example.org", "m", 5)
        .await
        .unwrap();
    assert_eq!(commits("media").await, ["off"]);
}

#[path = "fixtures/email_in_any_case.rs"]
mod email_in_any_case;

#[sqlx::test(migrations = "./migrations")]
async fn an_address_is_the_same_in_whatever_case(pool: PgPool) {
    let store = PostgresStore::from_pool(pool.clone());
    email_in_any_case::check(&store, async |user, address| {
        sqlx::query("INSERT INTO user_threepids VALUES ($1, 'email', $2, 1, 1)")
            .bind(user.as_str())
            .bind(address)
            .execute(&pool)
            .await
            .unwrap();
    })
    .await;
}

#[path = "fixtures/media_copies.rs"]
mod media_copies;

#[sqlx::test(migrations = "./migrations")]
async fn an_upload_is_never_among_the_copies_to_remove(pool: PgPool) {
    media_copies::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/deleted_in_quarantine.rs"]
mod deleted_in_quarantine;

#[sqlx::test(migrations = "./migrations")]
async fn a_file_deleted_in_quarantine_leaves_its_content_there(pool: PgPool) {
    deleted_in_quarantine::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/quarantine_of_room.rs"]
mod quarantine_of_room;

#[sqlx::test(migrations = "./migrations")]
async fn the_quarantine_of_a_room_is_lifted_from_what_it_put_there(pool: PgPool) {
    quarantine_of_room::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/placed_outlier.rs"]
mod placed_outlier;

#[sqlx::test(migrations = "./migrations")]
async fn an_event_that_gets_its_place_later_is_found_there(pool: PgPool) {
    let db = PostgresStore::from_pool(pool.clone());
    placed_outlier::check(&db).await;

    // Until December 2026 its row in the search index kept the position from before.
    let old = sqlx::query(
        "UPDATE event_search s SET stream_ordering = 1 FROM events e
          WHERE e.event_id = s.event_id AND e.event_type = 'm.room.name'",
    );
    assert_eq!(old.execute(&pool).await.unwrap().rows_affected(), 1);
    let events: Vec<(String, i64)> = sqlx::query_as(
        "SELECT event_type, stream_ordering FROM events WHERE json LIKE '%walrus%' ORDER BY 1 DESC",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let rooms = [ruma::room_id!("!placed:here.test").to_owned()];
    for order_recent in [true, false] {
        let filter = SearchFilter {
            seen: Some(SeenEvents {
                rooms: rooms.to_vec(),
                at: events.iter().map(|(_, at)| *at).collect(),
            }),
            ..SearchFilter::default()
        };
        let query = SearchQuery {
            term: "walrus",
            mode: SearchMode::Word,
            min_length: 3,
            order_recent,
            offset: 0,
            limit: 10,
            counted: true,
            filter: &filter,
        };
        let (hits, count) = db.search_events(&rooms, &query).await.unwrap();
        let hits: Vec<(String, i64)> = (hits.iter().map(|hit| &hit.event))
            .map(|ev| (ev.pdu.event_type().to_string(), ev.stream_ordering))
            .collect();
        assert_eq!((hits, count), (events.clone(), 2));
    }
}

#[path = "fixtures/whose_database.rs"]
mod whose_database;

#[sqlx::test(migrations = "./migrations")]
async fn a_database_is_for_one_server(pool: PgPool) {
    whose_database::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/servers_own.rs"]
mod servers_own;

#[sqlx::test(migrations = "./migrations")]
async fn an_account_becomes_the_servers_own_while_nobody_has_it(pool: PgPool) {
    servers_own::check(&PostgresStore::from_pool(pool)).await;
}

#[path = "fixtures/to_device_numbers.rs"]
mod to_device_numbers;

#[sqlx::test(migrations = "./migrations")]
async fn messages_to_devices_are_numbered_from_where_the_server_says(pool: PgPool) {
    to_device_numbers::check(&PostgresStore::from_pool(pool)).await;
}

#[sqlx::test(migrations = false)]
async fn no_statement_is_compiled(
    _pool: sqlx::postgres::PgPoolOptions,
    database: sqlx::postgres::PgConnectOptions,
) {
    let url = sqlx::ConnectOptions::to_url_lossy(&database);
    let store = PostgresStore::connect(url.as_str(), 2).await.unwrap();
    // Each connection of the pool by itself.
    let mut connections = Vec::new();
    for _ in 0..2 {
        let mut connection = store.pool().acquire().await.unwrap();
        let jit: String = sqlx::query_scalar("SHOW jit")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(jit, "off");
        connections.push(connection);
    }
}
