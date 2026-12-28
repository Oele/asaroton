//! Events count as the store has them, from the moment that they are written on. A state event
//! that was redacted is that for the first event after the redaction, whoever sent that, and also
//! when it came first. What was deleted is not found any more.

use std::sync::Arc;

use asaroton_core::{Pdu, SigningKey};
use asaroton_service::admin::ShutdownRoom;
use asaroton_store::{OldHistory, StreamOrdering};
use ruma::{
    CanonicalJsonObject, OwnedEventId, RoomVersionId, UserId,
    api::client::room::create_room::v3::RoomPreset, events::StateEventType, server_name, user_id,
};
use serde_json::{Value, json};

use super::{
    Arrival, Outcome,
    beyond_gap_tests::{MEMBER, Room, is},
};
use crate::{hooks::Hooks, missing::StatesAfter};

const POWER_LEVELS: &str = "m.room.power_levels";
const THIRD_PARTY_INVITE: &str = "m.room.third_party_invite";

/// A public room that bob, of the other server, has joined, on a server with its federation in
/// place.
async fn room_with(bob: &UserId, version: RoomVersionId, pool: sqlx::PgPool) -> Room {
    let mut room = Room::of_version(version, pool, RoomPreset::PublicChat).await;
    let hooks = Hooks(Arc::clone(&room.fed));
    room.fed.services.set_federation(Arc::new(hooks));
    room.does(bob, MEMBER, bob.as_str(), &is("join")).await;
    room
}

/// Up to room version 10, redacted power levels do not say who may invite, and then everyone may.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn power_levels_count_as_redacted_at_once(pool: sqlx::PgPool) {
    let (bob, new) = (user_id!("@bob:remote.test"), user_id!("@new:remote.test"));
    let mut room = room_with(bob, RoomVersionId::V10, pool).await;
    let levels = json!({ "users": { room.alice.as_str(): 100 }, "invite": 50 });
    let levels = room.alice_sets(POWER_LEVELS, levels).await;
    let state = room.state().await;
    let place = (bob, MEMBER, Some(new.as_str()));
    let last = last_event(&room).await;
    let invite = room.event(place, &is("invite"), &last, &state);
    let outcome = room.after_gap(&invite, &state).await;
    assert!(matches!(outcome, Outcome::Rejected(_)), "{outcome:?}");

    let services = &room.fed.services;
    let redaction = services.redact(&room.id, &room.alice, None, "txn", &levels, json!({}));
    let redaction = redaction.await.unwrap();
    let invite = room.event(place, &is("invite"), &redaction, &state);
    let outcome = room.after_gap(&invite, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
}

async fn last_event(room: &Room) -> OwnedEventId {
    let last = room.fed.services.store.forward_extremities(&room.id);
    last.await.unwrap().remove(0)
}

/// What an identity server vouches for: that somebody is who was invited by e-mail.
struct Identity(SigningKey);

impl Identity {
    /// The content of the invitation by e-mail.
    fn invitation(&self) -> Value {
        let key = self.0.public_key_base64();
        json!({
            "display_name": "new",
            "key_validity_url": "https://id.test/valid",
            "public_key": key,
            "public_keys": [{ "public_key": key }],
        })
    }

    /// `user` is invited, as the one that the invitation with this token was for.
    fn invites(&self, user: &UserId, token: &str) -> Value {
        let signed = json!({ "mxid": user, "token": token });
        let mut signed: CanonicalJsonObject = serde_json::from_value(signed).unwrap();
        self.0
            .sign_json(server_name!("id.test"), &mut signed)
            .unwrap();
        json!({
            "membership": "invite",
            "third_party_invite": { "display_name": "new", "signed": signed },
        })
    }
}

/// A room where bob, of the other server, has the power to invite and to redact.
async fn room_with_admin(bob: &UserId, pool: sqlx::PgPool) -> Room {
    let mut room = room_with(bob, RoomVersionId::V11, pool).await;
    let levels = json!({ "users": { room.alice.as_str(): 100, bob.as_str(): 100 } });
    room.alice_sets(POWER_LEVELS, levels).await;
    room
}

async fn takes_in_redaction(room: &Room, redaction: Pdu, backfilled: bool) {
    let states = StatesAfter::new();
    let arrival = Arrival::Fetched {
        states: &states,
        quiet: true,
    };
    let place = backfilled.then_some(-5);
    let (from, rules) = (&room.remote.name, &room.rules);
    let taken = (room.fed).process_pdu_inner(from, redaction, rules, backfilled, arrival, place);
    let outcome = taken.await.unwrap();
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
}

/// An invitation by e-mail that was redacted has no keys any more, so it is nobody's.
#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_invitation_by_mail_counts_as_redacted_at_once(pool: sqlx::PgPool) {
    let (bob, new) = (user_id!("@bob:remote.test"), user_id!("@new:remote.test"));
    let mut room = room_with_admin(bob, pool).await;
    let identity = Identity(SigningKey::generate("0").unwrap());
    for (token, backfilled) in [("one", false), ("two", true)] {
        let by_mail = identity.invitation();
        let by_mail = room.does(bob, THIRD_PARTY_INVITE, token, &by_mail).await;
        let other = user_id!("@other:remote.test");
        let invite = identity.invites(other, token);
        let invite = room.does(bob, MEMBER, other.as_str(), &invite).await;
        let state = room.state().await;

        let content = json!({ "redacts": by_mail.event_id() });
        let place = (bob, "m.room.redaction", None);
        let redaction = room.event(place, &content, invite.event_id(), &state);
        takes_in_redaction(&room, redaction, backfilled).await;
        let last = last_event(&room).await;
        let place = (bob, MEMBER, Some(new.as_str()));
        let invite = room.event(place, &identity.invites(new, token), &last, &state);
        let outcome = room.after_gap(&invite, &state).await;
        assert!(matches!(outcome, Outcome::Rejected(_)), "{outcome:?}");
    }
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_redaction_that_was_here_first_counts_at_once(pool: sqlx::PgPool) {
    let (bob, new) = (user_id!("@bob:remote.test"), user_id!("@new:remote.test"));
    let mut room = room_with_admin(bob, pool).await;
    let identity = Identity(SigningKey::generate("0").unwrap());
    let mut state = room.state().await;
    let last = last_event(&room).await;
    let place = (bob, THIRD_PARTY_INVITE, Some("token"));
    let by_mail = room.event(place, &identity.invitation(), &last, &state);
    let content = json!({ "redacts": by_mail.event_id() });
    let redaction = room.event((bob, "m.room.redaction", None), &content, &last, &state);
    takes_in_redaction(&room, redaction, false).await;

    let outcome = room.after_gap(&by_mail, &state).await;
    assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
    let place = (StateEventType::from(THIRD_PARTY_INVITE), "token".to_owned());
    state.insert(place, by_mail.event_id().to_owned());
    let place = (bob, MEMBER, Some(new.as_str()));
    let content = identity.invites(new, "token");
    let invite = room.event(place, &content, by_mail.event_id(), &state);
    let outcome = room.after_gap(&invite, &state).await;
    assert!(matches!(outcome, Outcome::Rejected(_)), "{outcome:?}");
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn what_was_deleted_is_not_found(pool: sqlx::PgPool) {
    let bob = user_id!("@bob:remote.test");
    let mut room = room_with(bob, RoomVersionId::V11, pool).await;
    let state = room.state().await;
    let mut last = last_event(&room).await;
    let mut messages = Vec::new();
    for body in ["one", "two"] {
        let content = json!({ "msgtype": "m.text", "body": body });
        let message = room.event((bob, "m.room.message", None), &content, &last, &state);
        let outcome = room.after_gap(&message, &state).await;
        assert!(matches!(outcome, Outcome::Accepted), "{outcome:?}");
        last = message.event_id().to_owned();
        messages.push(last.clone());
    }
    let state: Vec<OwnedEventId> = state.into_values().collect();
    let found = async |ids: &[OwnedEventId]| room.fed.events_by_id(ids).await.unwrap().len();
    assert_eq!(
        (found(&messages).await, found(&state).await),
        (2, state.len())
    );

    let services = &room.fed.services;
    let old = OldHistory::before(StreamOrdering::MAX);
    services.purge_history(&room.id, old, None).await.unwrap();
    // The newest event of a room stays.
    assert_eq!(
        (found(&messages).await, found(&state).await),
        (1, state.len())
    );

    let request = ShutdownRoom::default();
    let deletion = services.shutdown_room(&room.id, &request, &room.alice);
    deletion.await.unwrap();
    assert_eq!((found(&messages).await, found(&state).await), (0, 0));
}
