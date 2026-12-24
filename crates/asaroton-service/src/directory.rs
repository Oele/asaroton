//! What a room directory search matches on: name, topic, canonical alias and type of every public
//! room, kept in memory. Each search first brings it up to date from what changed since the
//! previous one (rooms with new state events or redactions, rooms that became public or stopped
//! being public), so a search among thousands of public rooms reads only the changes.
//!
//! Filling it the first time reads the name, topic, alias and create events of every public room:
//! one read per event, under a minute for tens of thousands of rooms on a busy disk (a lab that
//! kept every test's rooms). [`start_warmup`] does that in the background at startup, so that
//! no search pays for it, nor waits on the lock while another one does.
//!
//! An application service can keep directories of its own, one for each network it bridges
//! (`PUT /directory/list/appservice/{networkId}/{roomId}`). Which of them a room is in is
//! written down as account data of the service's own user in that room.
//!
//! The user directory is here too. It has the members of the searcher's own rooms and of every
//! room that anyone may join or read; which rooms those are is kept in memory in the same way.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use asaroton_store::{DirectoryUser, PublicRoomText};
use ruma::{
    OwnedRoomId, RoomId, UserId,
    directory::{Filter, RoomNetwork},
};
use serde_json::json;
use tokio::sync::Mutex;

use crate::{Error, Result, Services, appservice::Appservice};

/// Account data in a room: `{"networks": [...]}`, the directories of the application service
/// that the room is in.
pub const APPSERVICE_DIRECTORIES: &str = "org.asaroton.appservice_directories";

/// Which rooms a listing of the directory is limited to.
#[derive(Debug, Default)]
pub struct Wanted {
    /// What the name, topic or canonical alias contains, in lower case.
    term: Option<String>,
    /// The types, `None` for rooms without one. An empty list is every type.
    types: Vec<Option<String>>,
}

impl Wanted {
    /// What `filter` asks for, or `None` when that is every room.
    pub fn from_filter(filter: &Filter) -> Option<Self> {
        let term = filter.generic_search_term.as_deref().map(str::to_lowercase);
        let types = filter.room_types.iter();
        let wanted = Self {
            term: term.filter(|term| !term.is_empty()),
            types: types.map(|t| t.as_str().map(str::to_owned)).collect(),
        };
        (wanted.term.is_some() || !wanted.types.is_empty()).then_some(wanted)
    }

    pub fn has_type(&self, room_type: Option<&str>) -> bool {
        self.types.is_empty() || self.types.iter().any(|t| t.as_deref() == room_type)
    }

    fn matches(&self, room: &PublicRoomText) -> bool {
        self.has_type(room.room_type.as_deref())
            && self.term.as_deref().is_none_or(|t| text_matches(room, t))
    }
}

/// The cached text, behind a lock that searches take in turn: each one is short.
#[derive(Debug, Default)]
pub struct DirectoryText {
    snapshot: Mutex<Option<Snapshot>>,
    open_rooms: Mutex<Option<OpenRooms>>,
}

/// The rooms that anyone may join or read, as of an event stream position.
#[derive(Debug)]
struct OpenRooms {
    upto: i64,
    rooms: BTreeSet<OwnedRoomId>,
}

#[derive(Debug)]
struct Snapshot {
    /// The event stream position the text is up to date with.
    upto: i64,
    /// Every public room, in directory order.
    rooms: Vec<PublicRoomText>,
}

/// Fill the directory text in the background, once, at startup.
pub fn start_warmup(services: Arc<Services>) {
    tokio::spawn(async move {
        let started = std::time::Instant::now();
        match services.warm_directory_text().await {
            Ok(Some(rooms)) => tracing::info!(
                rooms,
                ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "room directory text loaded"
            ),
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(error = %e, "loading the room directory text failed; the first search loads it");
            }
        }
        if let Err(e) = services.open_rooms().await {
            tracing::warn!(error = %e, "loading the open rooms failed; the first user search loads them");
        }
    });
}

impl Services {
    /// Fill the directory text unless a search already did: the number of public rooms read,
    /// `None` when there was nothing to do.
    async fn warm_directory_text(&self) -> Result<Option<usize>> {
        let mut guard = self.directory_text.snapshot.lock().await;
        if guard.is_some() {
            return Ok(None);
        }
        let now = self.store.stream_positions().await?.events;
        let rooms = self.store.public_rooms_text(None).await?;
        let count = rooms.len();
        *guard = Some(Snapshot { upto: now, rooms });
        Ok(Some(count))
    }

    /// The public rooms that are `wanted`, in directory order.
    pub async fn public_rooms_matching(&self, wanted: &Wanted) -> Result<Vec<OwnedRoomId>> {
        let mut guard = self.directory_text.snapshot.lock().await;
        let now = self.store.stream_positions().await?.events;
        let snapshot = match guard.take() {
            None => Snapshot {
                upto: now,
                rooms: self.store.public_rooms_text(None).await?,
            },
            Some(old) => self.refresh_directory_text(old, now).await?,
        };
        let matching = snapshot
            .rooms
            .iter()
            .filter(|t| wanted.matches(t))
            .map(|t| t.room_id.clone())
            .collect();
        *guard = Some(snapshot);
        Ok(matching)
    }

    /// Put a room in the directory that an application service keeps for `network`, or take it
    /// out.
    pub async fn set_appservice_directory(
        &self,
        appservice: &Appservice,
        network: &str,
        room_id: &RoomId,
        listed: bool,
    ) -> Result<()> {
        if !self.store.room_exists(room_id).await? {
            return Err(Error::not_found("This room is unavailable."));
        }
        let (user, room) = (&appservice.sender, Some(room_id));
        // The networks of a room are read and written as one.
        let _guard = self.lock_room(room_id).await;
        let known = self
            .store
            .get_account_data(user, room, APPSERVICE_DIRECTORIES)
            .await?;
        let mut networks = known.map(|d| networks_in(&d.content)).unwrap_or_default();
        let changed = if listed {
            networks.insert(network.to_owned())
        } else {
            networks.remove(network)
        };
        if !changed {
            return Ok(());
        }
        if networks.is_empty() {
            self.store
                .delete_account_data(user, room, APPSERVICE_DIRECTORIES)
                .await?;
        } else {
            self.store
                .set_account_data(
                    user,
                    room,
                    APPSERVICE_DIRECTORIES,
                    &json!({ "networks": networks }),
                )
                .await?;
        }
        Ok(())
    }

    /// Take a room out of the directories of every application service.
    pub(crate) async fn leave_appservice_directories(&self, room_id: &RoomId) -> Result<()> {
        for a in self.appservices.all() {
            self.store
                .delete_account_data(&a.sender, Some(room_id), APPSERVICE_DIRECTORIES)
                .await?;
        }
        Ok(())
    }

    /// The rooms that application services list for `network`: in all of their directories, in
    /// the one that is named, or none for the Matrix network, which is this server's own. When
    /// something is `wanted`, only the rooms that are.
    pub async fn appservice_directory(
        &self,
        network: &RoomNetwork,
        wanted: Option<&Wanted>,
    ) -> Result<Vec<OwnedRoomId>> {
        let mut rooms = BTreeSet::new();
        for a in self.appservices.all() {
            let network = match network {
                RoomNetwork::All => None,
                RoomNetwork::ThirdParty(instance) => match a.network_of_instance(instance) {
                    Some(network) => Some(network),
                    None => continue,
                },
                _ => break,
            };
            let listed = self
                .store
                .account_data_of_type(&a.sender, APPSERVICE_DIRECTORIES)
                .await?;
            rooms.extend(
                listed
                    .into_iter()
                    .filter(|d| network.is_none_or(|n| networks_in(&d.content).contains(n)))
                    .filter_map(|d| d.room_id),
            );
        }
        if rooms.is_empty() {
            return Ok(Vec::new());
        }
        let rooms: Vec<OwnedRoomId> = rooms.into_iter().collect();
        let text = self.store.public_rooms_text(Some(&rooms)).await?;
        Ok(text
            .into_iter()
            .filter(|t| wanted.is_none_or(|w| w.matches(t)))
            .map(|t| t.room_id)
            .collect())
    }

    async fn refresh_directory_text(&self, old: Snapshot, now: i64) -> Result<Snapshot> {
        let changed: HashSet<OwnedRoomId> = if now > old.upto {
            self.store
                .rooms_with_state_changes(old.upto, now)
                .await?
                .into_iter()
                .collect()
        } else {
            HashSet::new()
        };
        // Visibility is no event: the list of public rooms is asked every time.
        let public = self.store.list_public_rooms(i64::MAX, 0).await?;
        let mut cached: HashMap<OwnedRoomId, PublicRoomText> = old
            .rooms
            .into_iter()
            .map(|t| (t.room_id.clone(), t))
            .collect();
        let reload: Vec<OwnedRoomId> = public
            .iter()
            .map(|r| &r.room_id)
            .filter(|id| changed.contains(*id) || !cached.contains_key(*id))
            .cloned()
            .collect();
        if !reload.is_empty() {
            for text in self.store.public_rooms_text(Some(&reload)).await? {
                cached.insert(text.room_id.clone(), text);
            }
        }
        let rooms = public
            .into_iter()
            .filter_map(|r| cached.remove(&r.room_id))
            .collect();
        Ok(Snapshot { upto: now, rooms })
    }
}

impl Services {
    /// Users whose ID or display name contains `term`, whatever the case, and whether there are
    /// more than `limit`: those who share a room with `searcher` first, then those in a room
    /// that anyone may join or read, and in both groups the ones with a display name first. The
    /// searcher is among them only by a room of the second kind: others would find them too.
    pub async fn search_users(
        &self,
        searcher: &UserId,
        term: &str,
        limit: usize,
    ) -> Result<(Vec<DirectoryUser>, bool)> {
        let term = term.to_lowercase();
        let own = self.store.rooms_for_user(searcher, "join").await?;
        let mut open = self.open_rooms().await?;
        let mut finds_self = false;
        for room in &own {
            finds_self |= open.remove(room);
        }
        let mut seen = HashSet::new();
        let mut found = Vec::new();
        for rooms in [own, open.into_iter().collect()] {
            if found.len() > limit {
                break;
            }
            let from = found.len();
            found.extend(
                self.store
                    .directory_users(&rooms, &term)
                    .await?
                    .into_iter()
                    .filter(|u| {
                        (finds_self || u.user_id != *searcher)
                            && user_matches(u, &term)
                            && seen.insert(u.user_id.clone())
                    }),
            );
            found[from..].sort_by_key(|u| u.display_name.is_none());
        }
        let limited = found.len() > limit;
        found.truncate(limit);
        Ok((found, limited))
    }

    async fn open_rooms(&self) -> Result<BTreeSet<OwnedRoomId>> {
        let mut guard = self.directory_text.open_rooms.lock().await;
        let now = self.store.stream_positions().await?.events;
        let rooms = match guard.take() {
            None => self.store.open_rooms(None).await?.into_iter().collect(),
            Some(old) if now > old.upto => {
                let changed = self.store.rooms_with_state_changes(old.upto, now).await?;
                let mut rooms = old.rooms;
                for room in &changed {
                    rooms.remove(room);
                }
                rooms.extend(self.store.open_rooms(Some(&changed)).await?);
                rooms
            }
            Some(old) => old.rooms,
        };
        *guard = Some(OpenRooms {
            upto: now,
            rooms: rooms.clone(),
        });
        Ok(rooms)
    }
}

/// The networks in [`APPSERVICE_DIRECTORIES`].
fn networks_in(content: &serde_json::Value) -> BTreeSet<String> {
    content
        .get("networks")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|network| network.as_str().map(str::to_owned))
        .collect()
}

/// Whether a user's ID or display name contains `term` (lower case).
fn user_matches(u: &DirectoryUser, term: &str) -> bool {
    u.user_id.as_str().to_lowercase().contains(term)
        || u.display_name
            .as_deref()
            .is_some_and(|name| name.to_lowercase().contains(term))
}

/// Whether a public room's name, topic or canonical alias contains `term` (lower case).
fn text_matches(t: &PublicRoomText, term: &str) -> bool {
    let has = |s: Option<&str>| s.is_some_and(|s| s.to_lowercase().contains(term));
    has(t.name.as_deref()) || has(t.topic.as_deref()) || has(t.alias.as_deref())
}
