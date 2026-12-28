//! Metadata and indices used to look up aliases, memberships and send retries.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::RoomStore;
use asaroton_store::{
    CurrentStateDelta, Error, EventState, PersistEvent, PersistedEvent, RoomAlias, RoomInfo,
    sqlite::SqliteStore,
};
use ruma::{
    EventId, OwnedRoomId, RoomVersionId, UserId, device_id, event_id,
    events::{StateEventType, TimelineEventType},
    room_alias_id, room_id, server_name, user_id,
};
use serde_json::json;

fn room_info(id: OwnedRoomId) -> RoomInfo {
    RoomInfo {
        room_id: id,
        creator: Some(user_id!("@alice:local.test").to_owned()),
        room_version: RoomVersionId::V10,
        created_ts: 20,
        is_public: false,
    }
}

#[tokio::test]
async fn room_metadata_and_case_sensitive_aliases_remain_after_reopening() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("rooms.sqlite").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let room = room_info(room_id!("!main:local.test").to_owned());
    assert!(db.create_room(&room).await.unwrap());
    assert!(
        !db.create_room(&RoomInfo {
            created_ts: 42,
            ..room.clone()
        })
        .await
        .unwrap()
    );
    assert!(db.room_exists(&room.room_id).await.unwrap());
    assert_eq!(
        db.get_room(&room.room_id).await.unwrap(),
        Some(room.clone())
    );
    assert_eq!(db.public_room_count().await.unwrap(), 0);
    db.set_room_public(&room.room_id, true).await.unwrap();
    db.set_room_version(&room.room_id, &RoomVersionId::V2)
        .await
        .unwrap();
    db.set_room_version(room_id!("!unknown:local.test"), &RoomVersionId::V2)
        .await
        .unwrap();
    let room = RoomInfo {
        is_public: true,
        room_version: RoomVersionId::V2,
        ..room
    };
    let first = RoomAlias {
        alias: room_alias_id!("#Help:local.test").to_owned(),
        room_id: room.room_id.clone(),
        creator: room.creator.clone(),
    };
    let other = RoomAlias {
        alias: room_alias_id!("#help:local.test").to_owned(),
        creator: None,
        ..first.clone()
    };
    db.create_alias(first.clone()).await.unwrap();
    assert!(matches!(
        db.create_alias(RoomAlias {
            room_id: room_id!("!elsewhere:local.test").to_owned(),
            ..first.clone()
        })
        .await,
        Err(Error::AlreadyExists("alias"))
    ));
    db.create_alias(other.clone()).await.unwrap();
    db.close().await;
    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        db.list_public_rooms(10, 0).await.unwrap(),
        vec![room.clone()]
    );
    assert_eq!(
        db.get_alias(&first.alias).await.unwrap(),
        Some(first.clone())
    );
    let aliases = db.aliases_for_room(&room.room_id).await.unwrap();
    assert_eq!(aliases.len(), 2);
    assert!(aliases.contains(&first) && aliases.contains(&other));
    db.delete_alias(&first.alias).await.unwrap();
    assert_eq!(db.get_alias(&first.alias).await.unwrap(), None);
    assert_eq!(db.get_alias(&other.alias).await.unwrap(), Some(other));
}

async fn append_state(
    db: &SqliteStore,
    room: &RoomInfo,
    key: &SigningKey,
    sender: &UserId,
    previous: Option<&PersistedEvent>,
    state: (StateEventType, &str),
    content: serde_json::Value,
) -> PersistedEvent {
    let (event_type, state_key) = state;
    let mut builder = PduBuilder::new(
        sender.to_owned(),
        TimelineEventType::from(event_type.to_string()),
    )
    .room_id(room.room_id.clone())
    .state_key(state_key)
    .content(&content)
    .unwrap();
    if let Some(prev) = previous {
        builder = builder.prev_events(vec![prev.event_id.clone()]);
    }
    let pdu = builder
        .build(
            &room_version::rules(&room.room_version).unwrap(),
            key,
            sender.server_name(),
        )
        .unwrap();
    let delta = vec![(
        (event_type, state_key.to_owned()),
        pdu.event_id().to_owned(),
    )];
    db.persist_timeline_event(&PersistEvent {
        forward_extremities: Some(vec![pdu.event_id().to_owned()]),
        pdu,
        state: EventState::New {
            prev: previous.and_then(|p| p.state_group),
            delta: delta.clone(),
        },
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: Some(CurrentStateDelta {
            upsert: delta,
            remove: vec![],
            left: vec![],
        }),
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn clients_and_federation_see_membership_transitions_in_the_same_database() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("rooms.sqlite").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let (alice, bob) = (
        user_id!("@alice:local.test"),
        user_id!("@bob:peer.test:8448"),
    );
    let (local, remote) = (
        SigningKey::generate("local").unwrap(),
        SigningKey::generate("remote").unwrap(),
    );
    let room = room_info(room_id!("!main:local.test").to_owned());
    db.create_room(&room).await.unwrap();
    let id = &room.room_id;
    let create = append_state(
        &db,
        &room,
        &local,
        alice,
        None,
        (StateEventType::RoomCreate, ""),
        json!({"creator":alice, "room_version":"10"}),
    )
    .await;
    let first = append_state(
        &db,
        &room,
        &local,
        alice,
        Some(&create),
        (StateEventType::RoomMember, alice.as_str()),
        json!({"membership":"join"}),
    )
    .await;
    let invite = append_state(
        &db,
        &room,
        &local,
        alice,
        Some(&first),
        (StateEventType::RoomMember, bob.as_str()),
        json!({"membership":"invite"}),
    )
    .await;
    assert_eq!(
        db.rooms_for_user(bob, "invite").await.unwrap(),
        vec![id.to_owned()]
    );
    assert_eq!(
        db.servers_in_room(id).await.unwrap(),
        vec![alice.server_name().to_owned()]
    );
    let once_joined = async |db: &SqliteStore| {
        let rooms = [id.to_owned(), room_id!("!other:local.test").to_owned()];
        db.rooms_once_joined(bob, &rooms).await.unwrap()
    };
    assert!(once_joined(&db).await.is_empty());
    let join = append_state(
        &db,
        &room,
        &remote,
        bob,
        Some(&invite),
        (StateEventType::RoomMember, bob.as_str()),
        json!({"membership":"join", "displayname":"Bob"}),
    )
    .await;
    let member = db.get_membership(id, bob).await.unwrap().unwrap();
    assert_eq!(member.event_id, join.event_id);
    assert_eq!(member.display_name.as_deref(), Some("Bob"));
    assert_eq!(member.sender, bob);
    assert_eq!(db.joined_member_count(id).await.unwrap(), 2);
    assert_eq!(
        db.rooms_for_user(bob, "invite").await.unwrap(),
        Vec::<OwnedRoomId>::new()
    );
    assert_eq!(
        db.rooms_for_user(bob, "join").await.unwrap(),
        vec![id.to_owned()]
    );
    assert_eq!(db.members(id, Some("join")).await.unwrap().len(), 2);
    assert_eq!(db.users_sharing_rooms_with(alice).await.unwrap().len(), 2);
    assert_eq!(
        db.servers_in_room(id).await.unwrap(),
        vec![alice.server_name().to_owned(), bob.server_name().to_owned()]
    );
    assert_eq!(
        db.memberships_changed_since(bob, invite.stream_ordering)
            .await
            .unwrap(),
        vec![member.clone()]
    );
    assert_eq!(
        db.memberships_changed_in_rooms(std::slice::from_ref(id), invite.stream_ordering)
            .await
            .unwrap(),
        vec![member.clone()]
    );
    assert_eq!(
        db.memberships_changed_in_rooms(&[], 0).await.unwrap(),
        Vec::<asaroton_store::Membership>::new()
    );
    assert_eq!(
        db.first_member_positions(bob, std::slice::from_ref(id))
            .await
            .unwrap()
            .get(id),
        Some(&invite.stream_ordering)
    );
    assert_eq!(
        db.first_server_member_position(id, bob.server_name())
            .await
            .unwrap(),
        Some(invite.stream_ordering)
    );
    assert_eq!(
        db.first_server_member_position(id, server_name!("8448"))
            .await
            .unwrap(),
        None
    );
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(db.memberships_for_user(bob).await.unwrap(), vec![member]);
    // Only who is out of a room forgets it.
    db.set_forgotten(id, bob, true).await.unwrap();
    assert!(!db.get_membership(id, bob).await.unwrap().unwrap().forgotten);
    let leave = append_state(
        &db,
        &room,
        &remote,
        bob,
        Some(&join),
        (StateEventType::RoomMember, bob.as_str()),
        json!({"membership":"leave"}),
    )
    .await;
    db.set_forgotten(id, bob, true).await.unwrap();
    assert!(db.get_membership(id, bob).await.unwrap().unwrap().forgotten);
    let joined = once_joined(&db).await;
    assert!(joined.len() == 1 && joined.contains(id));
    assert_eq!(
        db.servers_in_room(id).await.unwrap(),
        vec![alice.server_name().to_owned()]
    );
    assert_eq!(
        db.users_sharing_rooms_with(alice).await.unwrap(),
        vec![alice.to_owned()]
    );
    append_state(
        &db,
        &room,
        &remote,
        bob,
        Some(&leave),
        (StateEventType::RoomMember, bob.as_str()),
        json!({"membership":"join"}),
    )
    .await;
    assert!(!db.get_membership(id, bob).await.unwrap().unwrap().forgotten);
}

#[tokio::test]
async fn duplicate_sends_keep_one_forward_and_reverse_mapping_per_user_and_device() {
    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", tmp.path().join("rooms.sqlite").display());
    let a = SqliteStore::connect(&url).await.unwrap();
    let b = SqliteStore::connect(&url).await.unwrap();
    let (user, device) = (user_id!("@alice:local.test"), Some(device_id!("A")));
    let one = event_id!("$one");
    let two = event_id!("$two");
    let (x, y) = tokio::join!(
        a.set_txn_event(user, device, "send:abc", one, Some("abc")),
        b.set_txn_event(user, device, "send:abc", two, Some("abc")),
    );
    x.unwrap();
    y.unwrap();
    let winner = a
        .get_txn_event(user, device, "send:abc")
        .await
        .unwrap()
        .unwrap();
    let loser: &EventId = if *winner == *one { two } else { one };
    assert_eq!(
        a.get_event_txn_id(&winner, user, device)
            .await
            .unwrap()
            .as_deref(),
        Some("abc")
    );
    assert_eq!(a.get_event_txn_id(loser, user, device).await.unwrap(), None);
    assert_eq!(a.get_txn_event(user, None, "send:abc").await.unwrap(), None);
    assert_eq!(
        a.get_event_txn_id(&winner, user_id!("@other:local.test"), device)
            .await
            .unwrap(),
        None
    );
}
