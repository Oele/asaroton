//! The file-backed store operations used by `receive_invite` and `persist_joined_room`.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::{Pdu, SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    CurrentStateDelta, CurrentStateEntry, EventState, PersistEvent, RoomInfo, RoomStore,
    StateDelta, StateStore, sqlite::SqliteStore,
};
use ruma::{
    RoomVersionId,
    events::{TimelineEventType, room::member::MembershipState},
    room_id, user_id,
};
use serde_json::json;
use tempfile::tempdir;

fn outlier(pdu: &Pdu) -> PersistEvent {
    PersistEvent {
        pdu: pdu.clone(),
        state: EventState::Outlier,
        soft_failed: false,
        backfilled: false,
        stream_ordering: None,
        current_state_delta: None,
        forward_extremities: None,
    }
}

fn state_delta<'a>(pdus: impl IntoIterator<Item = &'a Pdu>) -> StateDelta {
    pdus.into_iter()
        .map(|pdu| {
            let (ty, key) = pdu.state_tuple().unwrap();
            ((ty, key.to_owned()), pdu.event_id().to_owned())
        })
        .collect()
}

fn check_state(rows: &[CurrentStateEntry], expected: &[&Pdu]) {
    assert_eq!(rows.len(), expected.len());
    for ((event_type, state_key), event_id) in state_delta(expected.iter().copied()) {
        assert!(rows.contains(&CurrentStateEntry {
            event_type,
            state_key,
            event_id
        }));
    }
}

#[tokio::test]
async fn federated_join_preserves_the_invited_state_and_only_the_join_enters_the_timeline() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("joined.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let room = room_id!("!joined:remote.test");
    let alice = user_id!("@alice:remote.test");
    let bob = user_id!("@bob:local.test");
    let rules = room_version::rules(&RoomVersionId::V10).unwrap();
    let remote_key = SigningKey::generate("remote").unwrap();
    let local_key = SigningKey::generate("local").unwrap();
    db.create_room(&RoomInfo {
        room_id: room.to_owned(),
        room_version: RoomVersionId::V10,
        creator: Some(alice.to_owned()),
        is_public: false,
        created_ts: 1,
    })
    .await
    .unwrap();

    let create = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomCreate)
        .room_id(room.to_owned())
        .state_key("")
        .depth(1u32.into())
        .content(&json!({"creator":alice, "room_version":"10"}))
        .unwrap()
        .build(&rules, &remote_key, alice.server_name())
        .unwrap();
    let creator_join = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.to_owned())
        .state_key(alice.as_str())
        .depth(2u32.into())
        .prev_events([create.event_id().to_owned()])
        .auth_events([create.event_id().to_owned()])
        .content(&json!({"membership":"join"}))
        .unwrap()
        .build(&rules, &remote_key, alice.server_name())
        .unwrap();
    let invite = PduBuilder::new(alice.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.to_owned())
        .state_key(bob.as_str())
        .depth(3u32.into())
        .prev_events([creator_join.event_id().to_owned()])
        .auth_events([
            create.event_id().to_owned(),
            creator_join.event_id().to_owned(),
        ])
        .content(&json!({"membership":"invite"}))
        .unwrap()
        .build(&rules, &remote_key, alice.server_name())
        .unwrap();
    let join = PduBuilder::new(bob.to_owned(), TimelineEventType::RoomMember)
        .room_id(room.to_owned())
        .state_key(bob.as_str())
        .depth(4u32.into())
        .prev_events([invite.event_id().to_owned()])
        .auth_events([create.event_id().to_owned(), invite.event_id().to_owned()])
        .content(&json!({"membership":"join"}))
        .unwrap()
        .build(&rules, &local_key, bob.server_name())
        .unwrap();

    // A received invite is a sync-visible membership before the local server joins.
    let since = db.stream_positions().await.unwrap().events;
    let invitation = db
        .persist_event(PersistEvent {
            current_state_delta: Some(CurrentStateDelta {
                upsert: state_delta([&invite]),
                remove: vec![],
                left: vec![],
            }),
            ..outlier(&invite)
        })
        .await
        .unwrap();
    let invited_at = db.stream_positions().await.unwrap().events;
    assert!(invitation.stream_ordering > since);
    assert_eq!(invited_at, invitation.stream_ordering);
    let invited = db.memberships_changed_since(bob, since).await.unwrap();
    assert_eq!(invited.len(), 1);
    assert_eq!(invited[0].membership, MembershipState::Invite);
    assert_eq!(invited[0].event_id, invite.event_id());
    assert_eq!(invited[0].stream_ordering, invited_at);
    assert!(
        db.room_events_since(room, since, invited_at, 10)
            .await
            .unwrap()
            .is_empty()
    );

    // The join response brings the pre-join state. It contains Bob's previously seen invite.
    let received = [&create, &creator_join, &invite];
    let written = db
        .persist_events(received.into_iter().map(outlier).collect())
        .await
        .unwrap();
    assert!(invitation.written && written[0].written);
    assert!(!written[2].written);
    assert_eq!(written[2].event_id, invitation.event_id);
    assert_eq!(written[2].stream_ordering, invitation.stream_ordering);
    let ids: Vec<_> = written.into_iter().map(|event| event.event_id).collect();
    assert_eq!(db.clear_rejected(&ids).await.unwrap(), (0, false));
    let stored = db.get_events(&ids).await.unwrap();
    assert_eq!(stored.len(), received.len());
    assert!(
        stored
            .iter()
            .all(|event| event.outlier && event.state_group.is_none())
    );
    let mut current = state_delta(stored.iter().map(|event| &event.pdu));
    let before = db.create_state_group(room, None, &current).await.unwrap();
    let after = state_delta([&join]);
    current.extend(after.iter().cloned());
    let joined = db
        .persist_event(PersistEvent {
            state: EventState::New {
                prev: Some(before),
                delta: after,
            },
            current_state_delta: Some(CurrentStateDelta {
                upsert: current,
                remove: vec![],
                left: vec![],
            }),
            forward_extremities: Some(vec![join.event_id().to_owned()]),
            ..outlier(&join)
        })
        .await
        .unwrap();
    let accepted = [&create, &creator_join, &join];
    check_state(&db.current_state(room).await.unwrap(), &accepted);
    db.close().await;

    let db = SqliteStore::connect(&url).await.unwrap();
    let upto = db.stream_positions().await.unwrap().events;
    assert_eq!(upto, joined.stream_ordering);
    let timeline = db.room_events_since(room, since, upto, 10).await.unwrap();
    assert_eq!(timeline.len(), 1);
    assert_eq!(timeline[0].event_id(), join.event_id());
    assert_eq!(
        db.forward_extremities(room).await.unwrap(),
        [join.event_id().to_owned()]
    );
    assert_eq!(
        db.state_group_before(join.event_id()).await.unwrap(),
        Some(before)
    );
    check_state(&db.state_at_group(before).await.unwrap(), &received);
    check_state(
        &db.state_at_group(joined.state_group.unwrap())
            .await
            .unwrap(),
        &accepted,
    );
    check_state(&db.current_state(room).await.unwrap(), &accepted);
    assert_eq!(db.joined_member_count(room).await.unwrap(), 2);
    for (user, pdu) in [(alice, &creator_join), (bob, &join)] {
        let member = db.get_membership(room, user).await.unwrap().unwrap();
        assert_eq!(member.membership, MembershipState::Join);
        assert_eq!(member.event_id, pdu.event_id());
    }
    let changed = db.memberships_changed_since(bob, invited_at).await.unwrap();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].stream_ordering, joined.stream_ordering);
}

#[path = "fixtures/departures.rs"]
mod departures;

#[tokio::test]
async fn who_is_put_out_of_a_room_has_left_it() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("left.db").display());
    departures::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/members_by_server.rs"]
mod members_by_server;

#[tokio::test]
async fn the_servers_of_a_room_are_those_of_its_members() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("servers.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    members_by_server::check(&db).await;
}

#[path = "fixtures/bounded_pages.rs"]
mod bounded_pages;

#[tokio::test]
async fn a_page_has_what_lies_between_its_ends() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("pages.db").display());
    bounded_pages::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/whole_state.rs"]
mod whole_state;

#[tokio::test]
async fn a_whole_state_is_stored_as_it_was_row_by_row() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("whole.db").display());
    whole_state::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/branches.rs"]
mod branches;

#[tokio::test]
async fn how_branches_differ_is_what_their_whole_states_have() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("branches.db").display());
    branches::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
