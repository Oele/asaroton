//! A look at whether the state of the rooms here is what other servers have (tracker #611).
//!
//! Of each room that is shared with other servers, one of them is asked for the state before an
//! event that it sent itself. What it has there and this server does not have is counted, by type,
//! and logged. A server can have less than this one, or something older: that is no difference.
//!
//! It is taken once, as the migration that came with it says (`background_jobs`). One room at a
//! time, with a pause between two of them, and not in the first minutes after the start. A room is
//! tried once: when no answer comes it is passed over. Nothing in a room is changed, and what is
//! read for this is not stored. A restart halfway begins the look anew.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use asaroton_core::{Pdu, room_version, state::needs_state_res_v1};
use asaroton_store::{Direction, StateGroupId, StoredEvent};
use ruma::{
    MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedServerName, RoomId, ServerName,
    api::federation::event::get_room_state_ids,
    events::{StateEventType, TimelineEventType},
};

use crate::{
    Error, Federation, Result,
    client::{LONG_TIMEOUT, MAX_RESPONSE_BYTES},
    housekeeping::wait,
};

/// Its name in `background_jobs`.
const JOB: &str = "room_state_look";
/// After the start the clients and the other servers come first.
const AFTER: Duration = Duration::from_mins(10);
/// Between two rooms.
const PAUSE: Duration = Duration::from_secs(10);
/// While an administrator has paused the background work.
const WHILE_PAUSED: Duration = Duration::from_mins(1);
/// Among how many of the newest events of a room there has to be one of another server.
const NEWEST: usize = 50;
/// How many events that are not here are asked for, in one room.
const MOST_ASKED: usize = 50;
/// How long that may take.
const ASKING: Duration = Duration::from_mins(5);
/// How many events are read at a time.
const BATCH: usize = 500;
/// How many types are named in the log, for one room.
const MOST_TYPES: usize = 10;
const LONGEST_TYPE: usize = 100;

type Key = (StateEventType, String);

/// What came of the look at a room.
enum Outcome {
    /// There is no other server in it, or this server is not.
    NotShared,
    /// No server could be asked, or it gave no answer.
    Skipped,
    Compared(OwnedServerName, Difference),
}

/// What another server has in the state of a room.
#[derive(Debug, Default, PartialEq, Eq)]
struct Difference {
    /// What this server lacks, by type.
    lacking: BTreeMap<String, usize>,
    /// What this server has refused, by type.
    refused: BTreeMap<String, usize>,
    /// How much of it could not be read.
    unread: usize,
}

/// An event of the state that another server has.
struct Theirs {
    key: Key,
    /// When it says it was sent.
    at: MilliSecondsSinceUnixEpoch,
    what: String,
    refused: bool,
}

/// Starts the look, if it is still to be taken.
pub(crate) fn start(fed: &Arc<Federation>) {
    let fed = Arc::clone(fed);
    tokio::spawn(async move {
        tokio::time::sleep(wait(AFTER)).await;
        if let Err(error) = fed.look_at_rooms().await {
            tracing::warn!(%error, "the look at the state of the rooms was broken off: it begins anew after the next start");
        }
    });
}

impl Federation {
    async fn look_at_rooms(&self) -> Result<()> {
        let store = &self.services.store;
        let mut jobs = store.background_jobs().await?.into_iter();
        let waits = |phase: &str| phase == "queued" || phase == "active";
        let Some(mut job) = jobs.find(|job| job.job_name == JOB && waits(&job.phase)) else {
            return Ok(());
        };
        let rooms = store.rooms_with_state_type("m.room.create").await?;
        let begun = Instant::now();
        "active".clone_into(&mut job.phase);
        (job.cursor_pos, job.item_count, job.mismatches) = (0, 0, 0);
        job.end_pos = i64::try_from(rooms.len()).unwrap_or(i64::MAX);
        let (mut skipped, mut unclear) = (0_usize, 0_usize);
        for room_id in &rooms {
            while !store.background_enabled().await? {
                tokio::time::sleep(wait(WHILE_PAUSED)).await;
            }
            let outcome = self.look_at_room(room_id).await.unwrap_or_else(|error| {
                tracing::debug!(%room_id, %error, "the state of a room could not be compared");
                Outcome::Skipped
            });
            job.cursor_pos += 1;
            match outcome {
                Outcome::NotShared => continue,
                Outcome::Skipped => skipped += 1,
                Outcome::Compared(server, found) => {
                    job.item_count += 1;
                    if !found.lacking.is_empty() || !found.refused.is_empty() {
                        job.mismatches += 1;
                    } else if found.unread > 0 {
                        unclear += 1;
                    }
                    if found != Difference::default() {
                        tracing::info!(
                            %room_id, %server, lacking = ?found.lacking, refused = ?found.refused, unread = found.unread,
                            "another server has more in the state of a room than this one"
                        );
                    }
                }
            }
            job.elapsed_ms = i64::try_from(begun.elapsed().as_millis()).unwrap_or(i64::MAX);
            store.record_background_job(&job).await?;
            tokio::time::sleep(wait(PAUSE)).await;
        }
        "complete".clone_into(&mut job.phase);
        store.record_background_job(&job).await?;
        tracing::info!(
            looked_at = job.item_count,
            skipped,
            different = job.mismatches,
            unclear,
            "the state of the rooms was compared with what other servers have"
        );
        Ok(())
    }

    async fn look_at_room(&self, room_id: &RoomId) -> Result<Outcome> {
        let store = &self.services.store;
        let mut servers: HashSet<_> = store.servers_in_room(room_id).await?.into_iter().collect();
        if !servers.remove(self.server_name()) || servers.is_empty() {
            return Ok(Outcome::NotShared);
        }
        let Some(room) = store.get_room(room_id).await? else {
            return Ok(Outcome::NotShared);
        };
        let rules = room_version::rules(&room.room_version)?;
        // Of rooms of version 1 the state is approximated here.
        if needs_state_res_v1(&rules) {
            return Ok(Outcome::Skipped);
        }
        let Some((event, group)) = self.event_to_compare_at(room_id, servers).await? else {
            return Ok(Outcome::Skipped);
        };
        let server = event.pdu.sender().server_name();
        let ask =
            get_room_state_ids::v1::Request::new(event.event_id().to_owned(), room_id.to_owned());
        let answer = self
            .client
            .send_with_timeout(server, ask, LONG_TIMEOUT, Some(MAX_RESPONSE_BYTES))
            .await?;
        if answer.pdu_ids.is_empty() {
            return Ok(Outcome::Skipped);
        }

        // Later events may have changed the state here since, so both count: that of then, and
        // that of now.
        let mut not_ours: BTreeSet<OwnedEventId> = answer.pdu_ids.into_iter().collect();
        for entry in store.state_at_group(group).await? {
            not_ours.remove(&entry.event_id);
        }
        let mut ours: HashMap<Key, OwnedEventId> = HashMap::new();
        for entry in store.current_state(room_id).await? {
            not_ours.remove(&entry.event_id);
            ours.insert((entry.event_type, entry.state_key), entry.event_id);
        }

        let mut theirs = Vec::new();
        let ids: Vec<OwnedEventId> = not_ours.iter().cloned().collect();
        for ids in ids.chunks(BATCH) {
            for event in store.get_events(ids).await? {
                not_ours.remove(event.event_id());
                let refused = event.pdu.rejected() || event.soft_failed;
                theirs.extend(Theirs::new(room_id, &event.pdu, refused));
            }
        }
        let mut unread = 0;
        let until = Instant::now() + ASKING;
        for (n, id) in not_ours.iter().enumerate() {
            let rest = not_ours.len() - n;
            if n == MOST_ASKED || Instant::now() > until {
                unread += rest;
                break;
            }
            match self.fetch_event(server, id, &rules).await {
                Ok(event) => theirs.extend(Theirs::new(room_id, &event, false)),
                Err(e) if e.is_local() => return Err(e),
                Err(Error::Unverified(..)) => unread += 1,
                // The server is not to be had any more.
                Err(e) if e.may_pass() => {
                    unread += rest;
                    break;
                }
                Err(Error::RemoteError { .. }) => unread += 1,
                // It is not valid.
                Err(_) => {}
            }
        }

        let ids: BTreeSet<&OwnedEventId> = theirs.iter().filter_map(|e| ours.get(&e.key)).collect();
        let ids: Vec<OwnedEventId> = ids.into_iter().cloned().collect();
        let mut sent = HashMap::new();
        for ids in ids.chunks(BATCH) {
            for event in store.get_events(ids).await? {
                sent.insert(event.event_id().to_owned(), event.pdu.origin_server_ts());
            }
        }
        let ours = |key: &Key| ours.get(key).and_then(|id| sent.get(id)).copied();
        let mut found = compare(theirs, ours);
        found.unread = unread;
        Ok(Outcome::Compared(server.to_owned(), found))
    }

    /// The newest event of one of `servers` that this server may ask, with the state before it.
    async fn event_to_compare_at(
        &self,
        room_id: &RoomId,
        mut servers: HashSet<OwnedServerName>,
    ) -> Result<Option<(StoredEvent, StateGroupId)>> {
        let (services, store) = (&self.services, &self.services.store);
        let newest = store
            .room_events_in_range(room_id, i64::MAX, Some(0), Direction::Backwards, NEWEST)
            .await?;
        for event in newest {
            let server: &ServerName = event.pdu.sender().server_name();
            // Each server once.
            if !servers.remove(server)
                || !services.config.allows_federation_with(server)
                || !services.server_acl_allows(room_id, server).await?
            {
                continue;
            }
            if let Some(group) = store.state_group_before(event.event_id()).await? {
                return Ok(Some((event, group)));
            }
        }
        Ok(None)
    }
}

impl Theirs {
    /// `None` when it is no state of this room.
    fn new(room_id: &RoomId, event: &Pdu, refused: bool) -> Option<Self> {
        let (kind, key) = event.state_tuple()?;
        if event.room_id() != room_id {
            return None;
        }
        Some(Self {
            key: (kind, key.to_owned()),
            at: event.origin_server_ts(),
            what: what(event),
            refused,
        })
    }
}

/// The type of an event, and of a membership also which, as the log names it.
fn what(event: &Pdu) -> String {
    #[derive(serde::Deserialize)]
    struct Member {
        membership: String,
    }
    let mut what = event.event_type().to_string();
    if *event.event_type() == TimelineEventType::RoomMember
        && let Ok(member) = event.content_as::<Member>()
    {
        what = format!("{what} ({})", member.membership);
    }
    what.chars().take(LONGEST_TYPE).collect()
}

/// Counts what is newer than what this server has in the same place of the state: `ours` tells when
/// that was sent.
fn compare(
    theirs: Vec<Theirs>,
    ours: impl Fn(&Key) -> Option<MilliSecondsSinceUnixEpoch>,
) -> Difference {
    let mut found = Difference::default();
    for event in theirs {
        if ours(&event.key).is_some_and(|ours| ours >= event.at) {
            continue;
        }
        let counts = if event.refused {
            &mut found.refused
        } else {
            &mut found.lacking
        };
        let what = if counts.len() < MOST_TYPES || counts.contains_key(&event.what) {
            event.what
        } else {
            "other types".to_owned()
        };
        *counts.entry(what).or_default() += 1;
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(at: u32) -> MilliSecondsSinceUnixEpoch {
        MilliSecondsSinceUnixEpoch(at.into())
    }

    fn theirs(kind: &str, key: &str, at: u32, refused: bool) -> Theirs {
        Theirs {
            key: (kind.into(), key.to_owned()),
            at: time(at),
            what: kind.to_owned(),
            refused,
        }
    }

    #[test]
    fn what_is_newer_than_what_is_here_counts() {
        let ours = |key: &Key| match (key.0.to_string().as_str(), key.1.as_str()) {
            ("m.room.topic", "") => Some(time(10)),
            ("m.room.name", "") => Some(time(20)),
            _ => None,
        };
        let found = compare(
            vec![
                theirs("m.room.topic", "", 11, false),
                theirs("m.room.name", "", 19, false),
                theirs("m.room.name", "", 20, true),
                theirs("org.example", "one", 1, false),
                theirs("org.example", "two", 1, false),
                theirs("org.example", "three", 1, true),
            ],
            ours,
        );
        let counts = |counts: &[(&str, usize)]| -> BTreeMap<String, usize> {
            counts.iter().map(|(k, n)| ((*k).to_owned(), *n)).collect()
        };
        assert_eq!(
            found.lacking,
            counts(&[("m.room.topic", 1), ("org.example", 2)])
        );
        assert_eq!(found.refused, counts(&[("org.example", 1)]));
    }

    #[test]
    fn the_log_does_not_name_every_type_there_is() {
        let many = |n: usize| theirs(&format!("org.example.{n:03}"), "", 1, false);
        let twice = (0..100).chain(0..100).map(many).collect();
        let found = compare(twice, |_| None).lacking;
        assert_eq!(found.len(), MOST_TYPES + 1);
        assert_eq!(found["org.example.009"], 2);
        assert_eq!(found["other types"], 180);
    }
}
