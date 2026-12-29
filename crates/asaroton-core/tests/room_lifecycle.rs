//! End-to-end exercise of the core crate: build a room from scratch in several room versions,
//! run every receipt-time check over the events, verify signatures, redact, and resolve a
//! state conflict.

#![allow(clippy::pedantic, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;

use asaroton_core::{
    Pdu, SigningKey, auth,
    builder::{PduBuilder, random_room_id},
    canonical, redaction, room_version,
    ruma::{
        OwnedEventId, OwnedRoomId, RoomVersionId, UInt,
        events::{StateEventType, TimelineEventType},
        room_version_rules::{RoomIdFormatVersion, RoomVersionRules},
        server_name,
        signatures::Verified,
        state_res::utils::event_id_set::EventIdSet,
        user_id,
    },
    signing, state,
};
use serde_json::json;

/// A tiny in-memory room used to drive the checks the way the server will.
struct Room {
    rules: RoomVersionRules,
    key: SigningKey,
    events: HashMap<OwnedEventId, Pdu>,
    state: HashMap<(StateEventType, String), Pdu>,
    room_id: Option<OwnedRoomId>,
    last: Vec<OwnedEventId>,
    depth: u32,
}

impl Room {
    fn new(version: &RoomVersionId) -> Self {
        Self {
            rules: room_version::rules(version).unwrap(),
            key: SigningKey::generate("k1").unwrap(),
            events: HashMap::new(),
            state: HashMap::new(),
            room_id: None,
            last: Vec::new(),
            depth: 0,
        }
    }

    fn state_map(&self) -> state::StateMap {
        state::state_map_from_pdus(self.state.values())
    }

    /// Build, check and accept an event, exactly as the real pipeline will.
    fn send(&mut self, b: PduBuilder, content: serde_json::Value) -> Pdu {
        let server = server_name!("example.org");
        let content = b.content(&content).unwrap();
        let mut b = content;
        if let Some(room_id) = &self.room_id {
            b = b.room_id(room_id.clone());
        }
        self.depth += 1;
        let b = b
            .depth(UInt::from(self.depth))
            .prev_events(self.last.clone());
        // Build once to get the parsed type/sender/content, pick auth events from the current
        // state, then build the real event. The service layer does the selection up front.
        let pdu = b.build(&self.rules, &self.key, server).unwrap();
        let auth_ids = auth::select_auth_events(
            pdu.event_type(),
            pdu.sender(),
            pdu.state_key(),
            pdu.content(),
            &self.state_map(),
            &self.rules,
        )
        .unwrap();
        let mut rebuilt = PduBuilder::new(pdu.sender().to_owned(), pdu.event_type().clone())
            .content_object(asaroton_core::canonical::from_str(pdu.content().get()).unwrap())
            .depth(pdu.depth())
            .prev_events(self.last.clone())
            .auth_events(auth_ids);
        if let Some(k) = pdu.state_key() {
            rebuilt = rebuilt.state_key(k);
        }
        if let Some(room_id) = &self.room_id {
            rebuilt = rebuilt.room_id(room_id.clone());
        }
        let pdu = rebuilt.build(&self.rules, &self.key, server).unwrap();

        // --- receipt checks ---
        auth::check_format(&pdu, &self.rules).unwrap();
        let keys = self.key.public_key_map(server);
        assert_eq!(
            signing::verify_event(&keys, pdu.raw(), &self.rules).unwrap(),
            Verified::All
        );
        let events = self.events.clone();
        auth::check_state_independent(&pdu, &self.rules, |id| events.get(id).cloned()).unwrap();
        auth::check_against_auth_events(&pdu, &self.rules, |id| events.get(id).cloned()).unwrap();
        auth::check_against_state(&pdu, &self.rules, &self.state).unwrap();

        // The room goes on with it in the form that events are held in.
        let (json, pdu) = (pdu.text().into_owned(), pdu.held_as_text().unwrap());
        assert_eq!(asaroton_core::canonical::to_string(pdu.raw()), json);

        if pdu.is_create() {
            self.room_id = Some(pdu.room_id().to_owned());
        }
        if let Some((ty, key)) = pdu.state_tuple() {
            self.state.insert((ty, key.to_owned()), pdu.clone());
        }
        self.events.insert(pdu.event_id().to_owned(), pdu.clone());
        self.last = vec![pdu.event_id().to_owned()];
        pdu
    }
}

fn build_room(version: &RoomVersionId) -> Room {
    let alice = user_id!("@alice:example.org");
    let mut room = Room::new(version);

    let mut create = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate).state_key("");
    let mut create_content = json!({ "room_version": version.as_str() });
    if room.rules.room_id_format == RoomIdFormatVersion::V1 {
        room.room_id = Some(random_room_id(server_name!("example.org")));
    }
    if !room.rules.authorization.use_room_create_sender {
        create_content["creator"] = json!(alice);
    }
    if version == &RoomVersionId::V1 {
        create_content = json!({ "creator": alice });
    }
    if let Some(room_id) = &room.room_id {
        create = create.room_id(room_id.clone());
    }
    let create = room.send(create, create_content);
    assert_eq!(create.declared_room_version().as_ref(), Some(version));
    if room.rules.room_id_format == RoomIdFormatVersion::V2 {
        assert!(!create.has_room_id_field());
        assert_eq!(
            create.room_id().as_str(),
            format!("!{}", create.event_id().localpart())
        );
    }

    room.send(
        PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember).state_key(alice.as_str()),
        json!({ "membership": "join" }),
    );
    // Since room version 12 creators have infinite power and must not appear in `users`.
    let mut power_levels = json!({ "users_default": 0, "state_default": 50, "events_default": 0 });
    if !room.rules.authorization.explicitly_privilege_room_creators {
        power_levels["users"] = json!({ alice: 100 });
    }
    room.send(
        PduBuilder::new(alice.to_owned(), TimelineEventType::RoomPowerLevels).state_key(""),
        power_levels,
    );
    room.send(
        PduBuilder::new(alice.to_owned(), TimelineEventType::RoomJoinRules).state_key(""),
        json!({ "join_rule": "public" }),
    );
    room.send(
        PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMessage),
        json!({ "msgtype": "m.text", "body": "hello" }),
    );
    room
}

#[test]
fn builds_rooms_in_every_supported_version() {
    for version in &asaroton_core::SUPPORTED_ROOM_VERSIONS {
        let room = build_room(version);
        assert_eq!(room.events.len(), 5, "room version {version}");
    }
}

#[test]
fn unauthorised_sender_is_rejected() {
    let mut room = build_room(&RoomVersionId::V12);
    let bob = user_id!("@bob:elsewhere.org");
    // Bob has not joined, so a message from him must fail the state-dependent rules.
    let pdu = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMessage)
        .room_id(room.room_id.clone().unwrap())
        .content(&json!({ "msgtype": "m.text", "body": "sneaky" }))
        .unwrap()
        .prev_events(room.last.clone())
        .auth_events(
            auth::select_auth_events(
                &TimelineEventType::RoomMessage,
                bob,
                None,
                &serde_json::value::RawValue::from_string("{}".into()).unwrap(),
                &room.state_map(),
                &room.rules,
            )
            .unwrap(),
        )
        .depth(UInt::from(6u32))
        .build(&room.rules, &room.key, server_name!("elsewhere.org"))
        .unwrap();
    let err = auth::check_against_state(&pdu, &room.rules, &room.state).unwrap_err();
    assert!(err.to_string().contains("authorization"), "{err}");
    room.events
        .insert(pdu.event_id().to_owned(), pdu.with_rejected(true));
}

#[test]
fn signature_from_wrong_key_fails() {
    let room = build_room(&RoomVersionId::V10);
    let other = SigningKey::generate("k2").unwrap();
    let keys = other.public_key_map(server_name!("example.org"));
    let pdu = room.events.values().next().unwrap();
    assert!(signing::verify_event(&keys, pdu.raw(), &room.rules).is_err());
}

#[test]
fn redaction_keeps_event_id_and_strips_content() {
    for version in &asaroton_core::SUPPORTED_ROOM_VERSIONS {
        let room = build_room(version);
        let msg = room
            .events
            .values()
            .find(|p| *p.event_type() == TimelineEventType::RoomMessage)
            .unwrap();
        let redacted = redaction::redact_pdu(msg, &room.rules, None).unwrap();
        assert_eq!(
            redacted.event_id(),
            msg.event_id(),
            "room version {version}"
        );
        assert_eq!(redacted.content().get(), "{}");

        // A changed body and an already redacted copy both retain valid signatures.
        // Only the changed copy still has content to strip on a hash mismatch.
        let mut raw = msg.to_federation_json();
        let content = raw.get_mut("content").unwrap().as_object_mut().unwrap();
        content.insert("body".into(), "changed".into());
        let changed = Pdu::from_canonical(raw, &room.rules).unwrap();
        let keys = room.key.public_key_map(server_name!("example.org"));
        for (pdu, expected, already_redacted) in [
            (msg, Verified::All, false),
            (&redacted, Verified::Signatures, true),
            (&changed, Verified::Signatures, false),
        ] {
            let verified = signing::verify_event(&keys, pdu.raw(), &room.rules).unwrap();
            assert_eq!(verified, expected, "room version {version}");
            assert_eq!(
                redaction::is_redacted_form(pdu, &room.rules).unwrap(),
                already_redacted,
                "room version {version}"
            );
            let stripped = redaction::redact_pdu(pdu, &room.rules, None).unwrap();
            assert_eq!(stripped.raw(), redacted.raw(), "room version {version}");
        }

        // Power levels keep their allowed keys.
        let pl = room
            .state
            .get(&(StateEventType::RoomPowerLevels, String::new()))
            .unwrap();
        let redacted_pl = redaction::redact_pdu(pl, &room.rules, None).unwrap();
        let content: serde_json::Value = redacted_pl.content_as().unwrap();
        assert_eq!(content["users_default"], json!(0));
        assert_eq!(content["state_default"], json!(50));
        assert!(redaction::is_redacted_form(&redacted_pl, &room.rules).unwrap());
    }
}

/// Each redaction shows the one that redacted it, which must not make the event unreadable.
#[test]
fn a_long_chain_of_redactions_is_cut_off() {
    let room = build_room(&RoomVersionId::V11);
    let msg = room
        .events
        .values()
        .find(|p| *p.event_type() == TimelineEventType::RoomMessage)
        .unwrap();
    let mut last = msg.clone();
    for _ in 0..100 {
        last = redaction::redact_pdu(msg, &room.rules, Some(&last)).unwrap();
    }
    let because = last.to_client_json()["unsigned"]["redacted_because"].clone();
    assert_eq!(because["event_id"], json!(msg.event_id()));
    let json = canonical::to_string(last.raw());
    assert!(canonical::levels(json.as_bytes()) <= canonical::MAX_LEVELS + 2);
}

#[test]
fn resolves_conflicting_topics_by_power_then_timestamp() {
    for version in [RoomVersionId::V2, RoomVersionId::V10, RoomVersionId::V12] {
        let mut room = build_room(&version);
        let alice = user_id!("@alice:example.org");
        let server = server_name!("example.org");
        let base_state = room.state_map();
        let fork_point = room.last.clone();

        // Two topic events built from the same fork point: a classic conflict.
        let mk = |body: &str, ts: u64, room: &Room| {
            PduBuilder::new(alice.to_owned(), TimelineEventType::RoomTopic)
                .state_key("")
                .room_id(room.room_id.clone().unwrap())
                .content(&json!({ "topic": body }))
                .unwrap()
                .prev_events(fork_point.clone())
                .auth_events(
                    auth::select_auth_events(
                        &TimelineEventType::RoomTopic,
                        alice,
                        Some(""),
                        &serde_json::value::RawValue::from_string("{}".into()).unwrap(),
                        &base_state,
                        &room.rules,
                    )
                    .unwrap(),
                )
                .depth(UInt::from(6u32))
                .origin_server_ts(asaroton_core::ruma::MilliSecondsSinceUnixEpoch(UInt::from(
                    ts as u32,
                )))
                .build(&room.rules, &room.key, server)
                .unwrap()
        };
        let older = mk("older", 1_000, &room);
        let newer = mk("newer", 2_000, &room);
        room.events
            .insert(older.event_id().to_owned(), older.clone());
        room.events
            .insert(newer.event_id().to_owned(), newer.clone());

        let mut s1 = base_state.clone();
        s1.insert(
            (StateEventType::RoomTopic, String::new()),
            older.event_id().to_owned(),
        );
        let mut s2 = base_state.clone();
        s2.insert(
            (StateEventType::RoomTopic, String::new()),
            newer.event_id().to_owned(),
        );

        // Auth chains: everything reachable via auth_events from each state's events.
        let events = room.events.clone();
        let auth_chain = |s: &state::StateMap| {
            let mut set: EventIdSet<OwnedEventId> = EventIdSet::new();
            let mut stack: Vec<OwnedEventId> = s.values().cloned().collect();
            while let Some(id) = stack.pop() {
                if let Some(ev) = events.get(&id) {
                    for a in ev.auth_events() {
                        if set.insert(a.clone()) {
                            stack.push(a.clone());
                        }
                    }
                }
            }
            set
        };
        let chains = vec![auth_chain(&s1), auth_chain(&s2)];

        let resolved = state::resolve(
            &room.rules,
            &[s1, s2],
            chains,
            |id| events.get(id).cloned(),
            |conflicted| {
                // Both topics are in the conflicted set; nothing else is reachable from them that
                // is itself conflicted, so the subgraph is just the conflicted events.
                let mut set = EventIdSet::new();
                for ids in conflicted.values() {
                    for id in ids {
                        set.insert(id.clone());
                    }
                }
                Some(set)
            },
        )
        .unwrap();

        // Same sender and power level, so the mainline tie-break falls to origin_server_ts:
        // the later event wins.
        assert_eq!(
            resolved
                .get(&(StateEventType::RoomTopic, String::new()))
                .unwrap(),
            newer.event_id(),
            "room version {version}"
        );
        // Unconflicted state is carried through untouched.
        assert_eq!(resolved.len(), base_state.len() + 1);
    }
}

/// A redaction names its target at the top level up to room version 10 and inside `content`
/// from 11 on. Clients are given it in both places, whichever the room has.
#[test]
fn a_redaction_served_to_clients_names_its_target_in_both_places() {
    for version in [
        RoomVersionId::V6,
        RoomVersionId::V10,
        RoomVersionId::V11,
        RoomVersionId::V12,
    ] {
        let room = build_room(&version);
        let msg = room
            .events
            .values()
            .find(|p| *p.event_type() == TimelineEventType::RoomMessage)
            .unwrap();
        let redaction = PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomRedaction,
        )
        .room_id(msg.room_id().to_owned())
        .content(&json!({ "reason": "tidying up" }))
        .unwrap()
        .redacts(msg.event_id().to_owned())
        .depth(UInt::from(50u32))
        .build(&room.rules, &room.key, server_name!("example.org"))
        .unwrap();
        // As stored and as other servers get it: in the one place the room version says.
        let in_content = room.rules.redaction.content_field_redacts;
        assert_eq!(
            redaction.raw().contains_key("redacts"),
            !in_content,
            "room version {version}"
        );
        // As clients get it: in both.
        let served = redaction.to_client_json();
        let target = json!(msg.event_id());
        assert_eq!(
            served["redacts"], target,
            "room version {version}, top level"
        );
        assert_eq!(
            served["content"]["redacts"], target,
            "room version {version}, content"
        );
        assert_eq!(served["content"]["reason"], json!("tidying up"));
        // Any other event is left alone.
        assert!(msg.to_client_json().get("redacts").is_none());
    }

    // An event from another server may name one event where its room version looks and
    // another where it does not. Clients are told the one that counts, in both places.
    let room = build_room(&RoomVersionId::V10);
    let msg = room
        .events
        .values()
        .find(|p| *p.event_type() == TimelineEventType::RoomMessage)
        .unwrap();
    let two_faced = PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomRedaction,
    )
    .room_id(msg.room_id().to_owned())
    .content(&json!({ "redacts": "$somebody_elses_event" }))
    .unwrap()
    .redacts(msg.event_id().to_owned())
    .depth(UInt::from(51u32))
    .build(&room.rules, &room.key, server_name!("example.org"))
    .unwrap();
    let served = two_faced.to_client_json();
    assert_eq!(served["redacts"], json!(msg.event_id()));
    assert_eq!(served["content"]["redacts"], json!(msg.event_id()));

    // One that names an event only where its room version does not look redacts nothing, and
    // nobody checked it: clients get no target (tracker #473).
    let stray = PduBuilder::new(
        user_id!("@alice:example.org").to_owned(),
        TimelineEventType::RoomRedaction,
    )
    .room_id(msg.room_id().to_owned())
    .content(&json!({ "redacts": msg.event_id(), "reason": "none" }))
    .unwrap()
    .depth(UInt::from(52u32))
    .build(&room.rules, &room.key, server_name!("example.org"))
    .unwrap();
    assert_eq!(stray.redacts(), None);
    let served = stray.to_client_json();
    assert!(served.get("redacts").is_none(), "{served}");
    assert_eq!(served["content"], json!({ "reason": "none" }));
}

#[test]
fn a_redaction_of_what_is_no_event_id_is_an_event_without_a_target() {
    for version in [RoomVersionId::V1, RoomVersionId::V10, RoomVersionId::V12] {
        let room = build_room(&version);
        let redaction = PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomRedaction,
        )
        .room_id(room.room_id.clone().unwrap())
        .content(&json!({ "redacts": "nothing" }))
        .unwrap()
        .depth(UInt::from(50u32))
        .build(&room.rules, &room.key, server_name!("example.org"))
        .unwrap();
        let mut raw = redaction.raw().clone();
        raw.insert("redacts".into(), "nothing".into());
        let redaction = Pdu::from_canonical(raw, &room.rules).unwrap();
        assert_eq!(redaction.redacts(), None);
        let served = redaction.to_client_json();
        assert!(served.get("redacts").is_none(), "{served}");
        assert_eq!(served["content"], json!({}));
    }
}

#[test]
fn a_sticky_event_verifies_and_loses_its_marker_when_redacted() {
    use asaroton_core::sticky::{Sticky, StickyMarker};
    for marker in [StickyMarker::Stable, StickyMarker::Unstable] {
        let room = build_room(&RoomVersionId::V12);
        let server = server_name!("example.org");
        let sticky = Sticky {
            marker,
            duration_ms: 600_000,
        };
        let pdu = PduBuilder::new(
            user_id!("@alice:example.org").to_owned(),
            TimelineEventType::RoomMessage,
        )
        .content(&json!({"msgtype": "m.text", "body": "here"}))
        .unwrap()
        .room_id(room.room_id.clone().unwrap())
        .depth(UInt::from(room.depth + 1))
        .prev_events(room.last.clone())
        .sticky(sticky)
        .build(&room.rules, &room.key, server)
        .unwrap();
        let raw: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&serde_json::to_string(pdu.raw()).unwrap()).unwrap();
        assert_eq!(raw[marker.key()], json!({"duration_ms": 600_000}));
        assert_eq!(Sticky::of(&raw), Some(sticky));
        // The marker is covered by the content hash...
        let keys = room.key.public_key_map(server);
        assert_eq!(
            signing::verify_event(&keys, pdu.raw(), &room.rules).unwrap(),
            Verified::All
        );
        let mut tampered = pdu.raw().clone();
        tampered.insert(
            marker.key().into(),
            Sticky {
                marker,
                duration_ms: 1,
            }
            .marker_object(),
        );
        assert_eq!(
            signing::verify_event(&keys, &tampered, &room.rules).unwrap(),
            Verified::Signatures
        );
        // ...but not protected from redaction.
        let redacted = redaction::redact_pdu(&pdu, &room.rules, None).unwrap();
        assert_eq!(Sticky::of_canonical(redacted.raw()), None);
        assert_eq!(redacted.event_id(), pdu.event_id());
    }
}
