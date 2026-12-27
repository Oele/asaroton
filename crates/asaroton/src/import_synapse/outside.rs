//! The rooms that nobody of this server is in: those that its users left, and those that they
//! were invited to, or knocked on, from elsewhere. Synapse keeps no current state of them, only
//! what each of its own users is there.

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use asaroton_service::sync::received_stripped_state;
use asaroton_store::{CurrentStateDelta, FederationStore, PostgresStore, StateStore};
use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId, events::StateEventType};
use serde_json::Value;

use super::{Importer, to_jsonb};

/// Of a user of this server: who it is, the event that made it so, and what they are now.
type Member = (String, String, String);

impl Importer {
    /// Here, the state of a room stays as it was when the last user left. It goes by the state
    /// after the newest event, and after that by what Synapse has each of its users down as.
    pub(super) async fn rooms_outside(&self) -> Result<()> {
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT l.room_id, l.user_id, l.event_id, l.membership FROM local_current_membership l
              WHERE l.room_id = ANY($1)
                AND NOT EXISTS (SELECT 1 FROM current_state_events c WHERE c.room_id = l.room_id)",
        )
        .bind(&self.rooms)
        .fetch_all(&self.src)
        .await?;
        let mut outside: BTreeMap<String, Vec<Member>> = BTreeMap::new();
        for (room, user, event, membership) in rows {
            let members = outside.entry(room).or_default();
            members.push((user, event, membership));
        }
        let store = PostgresStore::from_pool(self.dst.clone());
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for (room, members) in &outside {
            // On a rehearsal copy that was imported before, somebody may have joined since.
            let known: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM current_state_events WHERE room_id = $1)",
            )
            .bind(room)
            .fetch_one(&self.dst)
            .await?;
            if !known {
                self.room_outside(&store, room, members, &mut counts)
                    .await?;
            }
        }
        let count = |membership: &str| counts.get(membership).copied().unwrap_or(0);
        println!(
            "rooms that nobody of this server is in: {}, with {} open invitations, {} open knocks",
            outside.len(),
            count("invite"),
            count("knock"),
        );
        Ok(())
    }

    async fn room_outside<'a>(
        &self,
        store: &PostgresStore,
        room: &str,
        members: &'a [Member],
        counts: &mut BTreeMap<&'a str, usize>,
    ) -> Result<()> {
        let room_id = OwnedRoomId::try_from(room)?;
        let newest: Option<i64> = sqlx::query_scalar(
            "SELECT state_group FROM events
              WHERE room_id = $1 AND state_group IS NOT NULL AND NOT rejected AND NOT soft_failed
              ORDER BY stream_ordering DESC LIMIT 1",
        )
        .bind(room)
        .fetch_optional(&self.dst)
        .await?;
        let mut state = Vec::new();
        if let Some(group) = newest {
            let entries = store.state_at_group(group).await?.into_iter();
            state.extend(entries.map(|e| ((e.event_type, e.state_key), e.event_id)));
        }
        // Not the events that could not be read. An invitation or a knock that came from another
        // server, or went there, is an outlier.
        let ids: Vec<&str> = members.iter().map(|(_, event, _)| event.as_str()).collect();
        let outlier: HashMap<String, bool> =
            sqlx::query_as("SELECT event_id, outlier FROM events WHERE event_id = ANY($1)")
                .bind(&ids)
                .fetch_all(&self.dst)
                .await?
                .into_iter()
                .collect();
        for (user, event, membership) in members {
            let Some(outlier) = outlier.get(event) else {
                continue;
            };
            let key = (StateEventType::RoomMember, user.clone());
            state.push((key, OwnedEventId::try_from(event.as_str())?));
            *counts.entry(membership).or_default() += 1;
            if *outlier && matches!(membership.as_str(), "invite" | "knock") {
                let user = OwnedUserId::try_from(user.as_str())?;
                let shown = received_stripped_state(self.shown_of_the_room(event).await?);
                store
                    .set_invite_state(&room_id, &user, &shown, None)
                    .await?;
            }
        }
        let state = CurrentStateDelta {
            upsert: state,
            ..CurrentStateDelta::default()
        };
        store.apply_current_state_delta(&room_id, &state).await?;
        Ok(())
    }

    /// What the other server told of the room with an invitation or for a knock.
    async fn shown_of_the_room(&self, event: &str) -> Result<Vec<Value>> {
        let json: Option<String> =
            sqlx::query_scalar("SELECT json FROM event_json WHERE event_id = $1")
                .bind(event)
                .fetch_optional(&self.src)
                .await?;
        let mut event = json.map_or(Value::Null, |json| to_jsonb(&json));
        let shown = ["/unsigned/invite_room_state", "/unsigned/knock_room_state"]
            .iter()
            .find_map(|place| event.pointer_mut(place).map(Value::take));
        Ok(match shown {
            Some(Value::Array(shown)) => shown,
            _ => Vec::new(),
        })
    }
}
