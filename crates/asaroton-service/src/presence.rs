//! Presence, kept in memory.
//!
//! A user's presence is the strongest state any of their recently seen devices asked for
//! (online over unavailable over offline), so two clients that disagree (a phone syncing as
//! online, a browser that went idle and syncs as unavailable) do not flip the user back and
//! forth. Before this aggregation every sync could flip the state, each flip woke the other
//! client's long poll, which flipped it back, and every flip was pushed to every server sharing
//! a room with the user: a feedback loop that flooded the federation. Devices that stop syncing
//! drop out after [`DEVICE_TTL_MS`], and pushes to other servers are limited per user to a
//! few at once and then one per [`FEDERATION_MIN_INTERVAL_MS`], the latest state winning.
//!
//! Other servers are told a user's presence when it changes, when they start sharing a room
//! with the user (the user joins a room of theirs, or their first member joins one of ours),
//! and again every [`FEDERATION_PING_INTERVAL_MS`] while the user stays present: without
//! that, a server that joined later saw everyone offline until their next change, and one that
//! forgets presence it has not heard about for a while (Synapse does after 30 minutes) showed
//! a user who stayed online as offline.
//!
//! The other way round, a user of another server whose server has said nothing about them for
//! [`REMOTE_TIMEOUT_MS`] is taken offline here, as Synapse does: a server that went away left
//! its users online here for good.
#![allow(clippy::option_option)] // `Some(None)` clears the status message, `None` keeps it

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use asaroton_store::now_ts;
use dashmap::DashMap;
use ruma::{
    DeviceId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId, presence::PresenceState,
};
use serde_json::{Value, json};

use crate::{Error, Notification, Result, Services, keep_going::keep_going};

/// A device that has not synced for this long no longer counts towards its user's presence.
pub const DEVICE_TTL_MS: i64 = 5 * 60 * 1000;
/// Long-run spacing between presence pushes to other servers for one user.
pub const FEDERATION_MIN_INTERVAL_MS: i64 = 15_000;
/// Pushes a user may make at once before the spacing applies. Ordinary use changes state a
/// couple of times in a row (coming online, then going idle); only something that keeps
/// flipping runs into the limit, and that is then held to the long-run rate.
pub const FEDERATION_BURST: i64 = 3;
/// How long a local user who stays online or unavailable may go without being pushed to other
/// servers: then the same presence is sent again. Synapse takes a user of another server
/// offline when it has heard nothing about them for 30 minutes, and repeats its own users'
/// presence every 25; this keeps below that.
pub const FEDERATION_PING_INTERVAL_MS: i64 = 25 * 60 * 1000;
/// How often the worker looks for users due a repeat, in its 5 s ticks (a minute).
const PING_SWEEP_TICKS: u32 = 12;
// Each repeat, found up to a sweep late, still lands within Synapse's 30 minutes.
const _: () =
    assert!(FEDERATION_PING_INTERVAL_MS + PING_SWEEP_TICKS as i64 * 5_000 < 30 * 60 * 1000);
/// The most users one `m.presence` EDU carries; more go in further EDUs.
const PUSHES_PER_EDU: usize = 50;
/// How long a user of another server stays online or unavailable here without word from their
/// server: then they are taken offline. The same as Synapse, whose servers (and this one, see
/// [`FEDERATION_PING_INTERVAL_MS`]) repeat a present user's presence within it.
pub const REMOTE_TIMEOUT_MS: i64 = 30 * 60 * 1000;

/// How long a user of another server who is offline is remembered without word from their server.
const REMOTE_FORGET_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Users of other servers whose presence is taken in without asking whether they share a room
/// with anyone here. Their servers can send it before their join is known here.
const MAX_UNSEEN_REMOTE: usize = 20_000;
/// The longest status message, here and from another server.
const MAX_STATUS_BYTES: usize = 4096;

/// Refuses a status message that is too long.
pub fn check_status(text: &str) -> Result<()> {
    if text.len() > MAX_STATUS_BYTES {
        return Err(Error::matrix(
            ruma::api::error::ErrorKind::TooLarge,
            http::StatusCode::BAD_REQUEST,
            format!("The status message may be at most {MAX_STATUS_BYTES} bytes."),
        ));
    }
    Ok(())
}

/// A user's allowance of presence pushes to other servers.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
struct PushSlot {
    /// When the next push is due on the steady schedule (milliseconds).
    next: i64,
    /// A change is waiting for the allowance.
    pending: bool,
}

impl PushSlot {
    fn allowed(&self, now: i64) -> bool {
        self.next - now <= FEDERATION_MIN_INTERVAL_MS * (FEDERATION_BURST - 1)
    }

    fn take(&mut self, now: i64) {
        self.next = self.next.max(now) + FEDERATION_MIN_INTERVAL_MS;
        self.pending = false;
    }
}

/// A user's presence as clients and other servers see it.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PresenceEntry {
    pub state: PresenceState,
    pub status_msg: Option<String>,
    pub last_active_ts: i64,
    /// Position of the last change, for incremental sync.
    pub stream: i64,
}

/// What one device of a local user last asked for.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct DeviceState {
    state: PresenceState,
    last_seen: i64,
}

/// All known presence.
#[derive(Debug)]
pub struct PresenceMap {
    users: DashMap<OwnedUserId, PresenceEntry>,
    /// Per local user, the state each device asked for; the key is the device ID, or an empty
    /// string for a request without one.
    devices: DashMap<OwnedUserId, HashMap<String, DeviceState>>,
    /// Each local user's allowance of pushes to other servers, and whether a change is
    /// waiting for it.
    federation: DashMap<OwnedUserId, PushSlot>,
    /// When each local user's presence last went to other servers. Not kept over a restart:
    /// a user missing here is pushed again at the next sweep, which also tells other servers
    /// what changed while this one was down.
    last_sent: DashMap<OwnedUserId, i64>,
    /// When each user of another server was last reported by their server. Not kept over a
    /// restart: the clock of a user missing here starts at the first sweep.
    remote_heard: DashMap<OwnedUserId, i64>,
    position: AtomicI64,
}

impl Default for PresenceMap {
    /// Positions start at the current time in milliseconds, so after a restart they are above
    /// anything a client's sync token still carries from the previous process (which bumped by
    /// one per change, far slower than the clock): the client then sees presence again.
    fn default() -> Self {
        Self {
            users: DashMap::new(),
            devices: DashMap::new(),
            federation: DashMap::new(),
            last_sent: DashMap::new(),
            remote_heard: DashMap::new(),
            position: AtomicI64::new(now_ts()),
        }
    }
}

/// The version of the format [`PresenceMap::snapshot`] writes. Bump it whenever what the file
/// holds changes shape or meaning; a file of another version is not taken back. The test
/// `snapshot_format_is_current` fails until this and its fingerprint change together.
pub const SNAPSHOT_FORMAT: u32 = 1;

/// A saved presence older than this is not taken back: a deploy takes seconds, and after a
/// longer stop who was online then says nothing about now.
pub const SNAPSHOT_MAX_AGE_MS: i64 = 10 * 60 * 1000;

#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    format: u32,
    saved_at: i64,
    users: Vec<(OwnedUserId, PresenceEntry)>,
    devices: Vec<(OwnedUserId, HashMap<String, DeviceState>)>,
    federation: Vec<(OwnedUserId, PushSlot)>,
}

#[derive(serde::Deserialize)]
struct SnapshotHead {
    format: u32,
    saved_at: i64,
}

fn rank(state: &PresenceState) -> u8 {
    match state {
        PresenceState::Online => 3,
        PresenceState::Unavailable => 2,
        PresenceState::Offline => 0,
        _ => 1,
    }
}

impl PresenceMap {
    /// All presence as it stands, for [`Self::restore`] in the next process: taken when the
    /// server stops, so that a restart (a deploy) keeps the status messages users set, the
    /// presence other servers sent (which they do not send again until it changes), and the
    /// pushes still held back by the spacing.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        let snapshot = Snapshot {
            format: SNAPSHOT_FORMAT,
            saved_at: now_ts(),
            users: self
                .users
                .iter()
                .map(|e| (e.key().clone(), e.value().clone()))
                .collect(),
            devices: self
                .devices
                .iter()
                .map(|e| (e.key().clone(), e.value().clone()))
                .collect(),
            federation: self
                .federation
                .iter()
                .map(|e| (e.key().clone(), *e.value()))
                .collect(),
        };
        serde_json::to_vec(&snapshot).unwrap_or_default()
    }

    /// Takes back the presence a previous process saved with [`Self::snapshot`] and returns
    /// for how many users. Each entry gets a new position, so syncing clients are told it once
    /// more; devices that have not synced since drop out as usual, after [`DEVICE_TTL_MS`].
    ///
    /// # Errors
    ///
    /// When the file is unreadable, of another format, or older than [`SNAPSHOT_MAX_AGE_MS`];
    /// nothing is taken back then.
    pub fn restore(&self, bytes: &[u8]) -> std::result::Result<usize, String> {
        self.restore_at(bytes, now_ts())
    }

    fn restore_at(&self, bytes: &[u8], now: i64) -> std::result::Result<usize, String> {
        let head: SnapshotHead =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        if head.format != SNAPSHOT_FORMAT {
            return Err(format!(
                "format {} where this build reads {SNAPSHOT_FORMAT}",
                head.format
            ));
        }
        let age = now - head.saved_at;
        if age > SNAPSHOT_MAX_AGE_MS {
            return Err(format!(
                "saved {} s ago, too long to still be true",
                age / 1000
            ));
        }
        let snapshot: Snapshot =
            serde_json::from_slice(bytes).map_err(|e| format!("unreadable: {e}"))?;
        let taken = snapshot.users.len();
        for (user, mut entry) in snapshot.users {
            entry.stream = self.bump();
            entry.status_msg = (entry.status_msg).filter(|text| text.len() <= MAX_STATUS_BYTES);
            self.users.insert(user, entry);
        }
        for (user, devices) in snapshot.devices {
            self.devices.insert(user, devices);
        }
        for (user, slot) in snapshot.federation {
            self.federation.insert(user, slot);
        }
        Ok(taken)
    }

    pub fn position(&self) -> i64 {
        self.position.load(Ordering::SeqCst)
    }

    fn bump(&self) -> i64 {
        self.position.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn get(&self, user: &UserId) -> Option<PresenceEntry> {
        self.users.get(user).map(|e| e.clone())
    }

    /// Records what one device of a local user asked for and applies the resulting user state.
    /// Returns true if the user's presence changed.
    pub fn set_device(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        state: PresenceState,
        status_msg: Option<Option<String>>,
    ) -> bool {
        let now = now_ts();
        let aggregate = {
            let mut devices = self.devices.entry(user.to_owned()).or_default();
            devices.insert(
                device.map(ToString::to_string).unwrap_or_default(),
                DeviceState {
                    state,
                    last_seen: now,
                },
            );
            devices.retain(|_, d| now - d.last_seen <= DEVICE_TTL_MS);
            strongest(&devices)
        };
        self.apply(user, aggregate, status_msg)
    }

    /// Whether a user of another server can be added without a look at who could see them. A
    /// server can name any number of users.
    pub fn has_room_for(&self, user: &UserId) -> bool {
        self.remote_heard.len() < MAX_UNSEEN_REMOTE || self.remote_heard.contains_key(user)
    }

    /// Presence of a user of another server, as that server reported it.
    pub fn set_remote(
        &self,
        user: &UserId,
        state: PresenceState,
        status_msg: Option<String>,
    ) -> bool {
        self.set_remote_at(user, state, status_msg, now_ts())
    }

    fn set_remote_at(
        &self,
        user: &UserId,
        state: PresenceState,
        status_msg: Option<String>,
        now: i64,
    ) -> bool {
        self.remote_heard.insert(user.to_owned(), now);
        let status_msg = status_msg.filter(|text| text.len() <= MAX_STATUS_BYTES);
        self.apply(user, state, Some(status_msg))
    }

    /// Takes offline the users of other servers (all but those `is_local` tells) who are
    /// online or unavailable and whose server has said nothing about them for
    /// [`REMOTE_TIMEOUT_MS`]; returns them. Forgets who has been silent for
    /// [`REMOTE_FORGET_MS`], which makes room for others (see [`Self::has_room_for`]).
    fn expire_remote_at(&self, now: i64, is_local: impl Fn(&UserId) -> bool) -> Vec<OwnedUserId> {
        let mut silent = Vec::new();
        for entry in &self.users {
            if is_local(entry.key()) {
                continue;
            }
            // After a restart the clock of who was offline goes on, or they would stay for good on
            // a server that restarts every week.
            let since = match entry.state {
                PresenceState::Offline => entry.last_active_ts.min(now),
                _ => now,
            };
            let heard = *self
                .remote_heard
                .entry(entry.key().clone())
                .or_insert(since);
            if entry.state != PresenceState::Offline && now - heard > REMOTE_TIMEOUT_MS {
                silent.push(entry.key().clone());
            }
        }
        let forget: Vec<OwnedUserId> = (self.remote_heard.iter())
            .filter(|heard| now - *heard.value() > REMOTE_FORGET_MS)
            .map(|heard| heard.key().clone())
            .collect();
        for user in forget {
            let offline =
                |_: &OwnedUserId, entry: &PresenceEntry| entry.state == PresenceState::Offline;
            self.users.remove_if(&user, offline);
            if !self.users.contains_key(&user) {
                self.remote_heard.remove(&user);
            }
        }
        // Applied once the iteration is over: `apply` writes to the map iterated above.
        silent.retain(|user| self.apply(user, PresenceState::Offline, None));
        silent
    }

    /// Sets the user's visible state; `status_msg` `None` keeps the current message. Returns
    /// true if anything changed.
    fn apply(
        &self,
        user: &UserId,
        state: PresenceState,
        status_msg: Option<Option<String>>,
    ) -> bool {
        let mut entry = self
            .users
            .entry(user.to_owned())
            .or_insert_with(|| PresenceEntry {
                state: PresenceState::Offline,
                status_msg: None,
                last_active_ts: now_ts(),
                stream: 0,
            });
        let new_msg = status_msg.unwrap_or_else(|| entry.status_msg.clone());
        let changed = entry.state != state || entry.status_msg != new_msg || entry.stream == 0;
        entry.state = state;
        entry.status_msg = new_msg;
        if changed {
            entry.last_active_ts = now_ts();
            entry.stream = self.bump();
        }
        changed
    }

    /// Drops devices that stopped syncing and returns the users whose presence changed as a
    /// result (typically to offline).
    pub fn expire_devices(&self) -> Vec<OwnedUserId> {
        let now = now_ts();
        let mut changed = Vec::new();
        for mut devices in self.devices.iter_mut() {
            let before = devices.len();
            devices.retain(|_, d| now - d.last_seen <= DEVICE_TTL_MS);
            if devices.len() == before {
                continue;
            }
            let user = devices.key().clone();
            let state = strongest(&devices);
            drop(devices);
            if self.apply(&user, state, None) {
                changed.push(user);
            }
        }
        changed
    }

    /// Users whose presence changed after `since`.
    pub fn changed_since(&self, since: i64) -> Vec<(OwnedUserId, PresenceEntry)> {
        // Mostly nothing did, and every sync asks.
        if self.position() <= since {
            return Vec::new();
        }
        self.changed_between(since, i64::MAX)
    }

    /// Users whose last change of presence came after `since` and not after `upto`.
    pub fn changed_between(&self, since: i64, upto: i64) -> Vec<(OwnedUserId, PresenceEntry)> {
        self.users
            .iter()
            .filter(|e| since < e.stream && e.stream <= upto)
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    /// Marks activity (a sync) without changing state.
    pub fn touch(&self, user: &UserId) {
        if let Some(mut e) = self.users.get_mut(user) {
            e.last_active_ts = now_ts();
        }
    }

    /// Whether a push to other servers may go out now (recorded as done if so); otherwise the
    /// push is marked pending for [`PresenceMap::due_pushes`].
    fn federation_slot(&self, user: &UserId) -> bool {
        self.federation_slot_at(user, now_ts())
    }

    fn federation_slot_at(&self, user: &UserId, now: i64) -> bool {
        let mut slot = self.federation.entry(user.to_owned()).or_default();
        if slot.allowed(now) {
            slot.take(now);
            true
        } else {
            slot.pending = true;
            false
        }
    }

    /// Users with a pending push that their allowance now covers; recorded as pushed now.
    fn due_pushes(&self) -> Vec<OwnedUserId> {
        self.due_pushes_at(now_ts())
    }

    fn due_pushes_at(&self, now: i64) -> Vec<OwnedUserId> {
        let mut due = Vec::new();
        for mut slot in self.federation.iter_mut() {
            if slot.pending && slot.allowed(now) {
                slot.take(now);
                due.push(slot.key().clone());
            }
        }
        due
    }

    /// Records that the user's presence went to other servers at `now`.
    fn note_sent(&self, user: &UserId, now: i64) {
        self.last_sent.insert(user.to_owned(), now);
    }

    /// Local users (as `is_local` tells) who are online or unavailable and whose presence has
    /// not gone to other servers for [`FEDERATION_PING_INTERVAL_MS`], or not since this
    /// process started; recorded as sent now.
    fn pings_due_at(&self, now: i64, is_local: impl Fn(&UserId) -> bool) -> Vec<OwnedUserId> {
        let mut due = Vec::new();
        for entry in &self.users {
            if entry.state == PresenceState::Offline || !is_local(entry.key()) {
                continue;
            }
            let last = self.last_sent.get(entry.key()).map(|t| *t);
            if last.is_none_or(|t| now - t >= FEDERATION_PING_INTERVAL_MS) {
                due.push(entry.key().clone());
            }
        }
        for user in &due {
            self.note_sent(user, now);
        }
        due
    }
}

fn strongest(devices: &HashMap<String, DeviceState>) -> PresenceState {
    devices
        .values()
        .max_by_key(|d| rank(&d.state))
        .map_or(PresenceState::Offline, |d| d.state.clone())
}

/// The `m.presence` event for a user.
pub fn presence_event(user: &UserId, e: &PresenceEntry) -> Value {
    let now = now_ts();
    let mut content = json!({
        "presence": e.state,
        "last_active_ago": (now - e.last_active_ts).max(0),
        "currently_active": e.state == PresenceState::Online,
    });
    if let Some(m) = &e.status_msg {
        content["status_msg"] = json!(m);
    }
    json!({ "type": "m.presence", "sender": user, "content": content })
}

impl Services {
    /// A local user's client asks for a presence state (explicitly, or through `set_presence`
    /// on a sync).
    pub async fn set_presence(
        &self,
        user: &UserId,
        device: Option<&DeviceId>,
        state: PresenceState,
        status_msg: Option<Option<String>>,
    ) {
        if self.presence.set_device(user, device, state, status_msg) {
            self.presence_changed(user).await;
        }
    }

    /// The presence of these users of other servers changed: wakes the syncs that hear of it.
    pub fn remote_presence_changed(&self, users: Vec<OwnedUserId>) {
        if !users.is_empty() {
            self.notifier.notify(Notification::Presence(users.into()));
        }
    }

    /// Takes offline the users of other servers whose servers went silent about them (see
    /// [`REMOTE_TIMEOUT_MS`]), telling the clients that see them.
    fn expire_remote_presence(&self) {
        let silent = self
            .presence
            .expire_remote_at(now_ts(), |u| self.is_local(u));
        self.remote_presence_changed(silent);
    }

    async fn presence_changed(&self, user: &UserId) {
        self.notifier
            .notify(Notification::Presence(user.to_owned().into()));
        if !self.is_local(user) {
            return;
        }
        if self.presence.federation_slot(user) {
            self.push_presence(user).await;
        }
    }

    /// Sends the user's current presence to every server sharing a room with them.
    async fn push_presence(&self, user: &UserId) {
        let Some(entry) = self.presence.get(user) else {
            return;
        };
        let Ok(servers) = self.remote_servers_sharing_rooms_with(user).await else {
            return;
        };
        let now = now_ts();
        self.presence.note_sent(user, now);
        self.send_presence_edus(&servers, &[presence_update(user, &entry, now)]);
    }

    /// Repeats the presence of the given users (online or unavailable, nothing changed) to the
    /// servers sharing a room with them: each server gets one EDU with all of its users in it,
    /// and servers that get the same users share one queueing (see [`group_pings`]).
    async fn ping_presence(&self, users: Vec<OwnedUserId>) {
        let now = now_ts();
        let mut pings = Vec::new();
        for user in users {
            let Some(entry) = self.presence.get(&user) else {
                continue;
            };
            let servers = match self.remote_servers_sharing_rooms_with(&user).await {
                Ok(servers) => servers,
                Err(e) => {
                    tracing::debug!(error = %e, %user, "presence ping: shared servers unknown");
                    continue;
                }
            };
            pings.push((presence_update(&user, &entry, now), servers));
        }
        let (users, groups) = (pings.len(), group_pings(&pings));
        let servers: usize = groups.iter().map(|(servers, _)| servers.len()).sum();
        tracing::info!(
            users,
            servers,
            queueings = groups.len(),
            "presence repeated to other servers"
        );
        for (servers, updates) in groups {
            self.send_presence_edus(&servers, &updates);
        }
    }

    /// Tells a server whose first member just joined `room_id` the presence of this server's
    /// members of the room who are online or unavailable: it shared no room with them, so it
    /// was told nothing so far and would show them offline until they next change.
    pub async fn send_presence_to_joining_server(&self, room_id: &RoomId, server: &ServerName) {
        let ours = (self.store)
            .members_of_server(room_id, &self.config.server_name, i64::MAX)
            .await;
        let ours = match ours {
            Ok(ours) => ours,
            Err(e) => {
                tracing::debug!(error = %e, %room_id, "presence for a joining server: members unknown");
                return;
            }
        };
        let now = now_ts();
        let updates: Vec<Value> = ours
            .iter()
            .filter_map(|m| {
                let entry = self.presence.get(&m.user_id)?;
                (entry.state != PresenceState::Offline)
                    .then(|| presence_update(&m.user_id, &entry, now))
            })
            .collect();
        self.send_presence_edus(&[server.to_owned()], &updates);
    }

    /// Tells servers that a local user now shares a room with for the first time the user's
    /// presence, if online or unavailable (offline is what they assume anyway).
    pub fn send_presence_to_new_servers(&self, user: &UserId, servers: &[OwnedServerName]) {
        let Some(entry) = self.presence.get(user) else {
            return;
        };
        if entry.state == PresenceState::Offline {
            return;
        }
        self.send_presence_edus(servers, &[presence_update(user, &entry, now_ts())]);
    }

    fn send_presence_edus(&self, servers: &[OwnedServerName], updates: &[Value]) {
        if servers.is_empty() {
            return;
        }
        for chunk in updates.chunks(PUSHES_PER_EDU) {
            self.send_edu_to(
                servers.to_vec(),
                json!({ "edu_type": "m.presence", "content": { "push": chunk } }),
            );
        }
    }
}

/// Groups presence repeats by the servers that get exactly the same users: each user's update
/// with the servers it goes to in, each set of updates with all the servers it goes to out.
///
/// Queueing an EDU for one server at a time made a user who is the only one present here for
/// many servers (usual on a server with few users) start one task per server, every 25 minutes.
/// All of those replace the same user's previous presence in the outbox, so they waited on one
/// lock in turn, each holding a database connection meanwhile: on Dec 21 a repeat to 92
/// servers kept the pool busy for seconds and other requests waited up to 4.6 s for a
/// connection (tracker #412).
fn group_pings(pings: &[(Value, Vec<OwnedServerName>)]) -> Vec<(Vec<OwnedServerName>, Vec<Value>)> {
    let mut per_server: HashMap<OwnedServerName, Vec<usize>> = HashMap::new();
    for (i, (_, servers)) in pings.iter().enumerate() {
        for server in servers {
            let users = per_server.entry(server.clone()).or_default();
            if users.last() != Some(&i) {
                users.push(i);
            }
        }
    }
    let mut per_users: HashMap<Vec<usize>, Vec<OwnedServerName>> = HashMap::new();
    for (server, users) in per_server {
        per_users.entry(users).or_default().push(server);
    }
    let mut groups: Vec<(Vec<OwnedServerName>, Vec<Value>)> = per_users
        .into_iter()
        .map(|(users, mut servers)| {
            servers.sort_unstable();
            (
                servers,
                users.into_iter().map(|i| pings[i].0.clone()).collect(),
            )
        })
        .collect();
    groups.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    groups
}

/// One entry of an `m.presence` EDU's `push` list.
fn presence_update(user: &UserId, entry: &PresenceEntry, now: i64) -> Value {
    let mut update = json!({
        "user_id": user,
        "presence": entry.state,
        "last_active_ago": (now - entry.last_active_ts).max(0),
        "currently_active": entry.state == PresenceState::Online,
    });
    if let Some(m) = &entry.status_msg {
        update["status_msg"] = json!(m);
    }
    update
}

/// Starts the worker that sends the presence pushes held back by the spacing interval, repeats
/// the presence of users who stay present (see [`FEDERATION_PING_INTERVAL_MS`]), takes users
/// offline once none of their devices sync any more, and users of other servers once their
/// servers went silent about them (see [`REMOTE_TIMEOUT_MS`]).
pub fn start_worker(services: Arc<Services>) {
    keep_going("presence", services, |services| async move {
        let mut tick: u32 = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            for user in services.presence.due_pushes() {
                services.push_presence(&user).await;
            }
            tick += 1;
            if tick.is_multiple_of(6) {
                for user in services.presence.expire_devices() {
                    services.presence_changed(&user).await;
                }
            }
            if tick.is_multiple_of(PING_SWEEP_TICKS) {
                let due = services
                    .presence
                    .pings_due_at(now_ts(), |u| services.is_local(u));
                if !due.is_empty() {
                    services.ping_presence(due).await;
                }
                services.expire_remote_presence();
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(id: &str) -> OwnedUserId {
        OwnedUserId::try_from(id).unwrap()
    }

    #[test]
    fn users_of_other_servers_are_added_freely_only_so_far() {
        let map = PresenceMap::default();
        for n in 0..MAX_UNSEEN_REMOTE {
            let far = user(&format!("@u{n}:y.test"));
            assert!(map.has_room_for(&far));
            map.set_remote(&far, PresenceState::Online, None);
        }
        assert!(!map.has_room_for(&user("@one-more:y.test")));
        assert!(map.has_room_for(&user("@u0:y.test")));
        let long = "x".repeat(MAX_STATUS_BYTES + 1);
        map.set_remote(&user("@u0:y.test"), PresenceState::Online, Some(long));
        assert_eq!(map.get(&user("@u0:y.test")).unwrap().status_msg, None);
    }

    #[test]
    fn a_change_after_the_position_comes_with_the_next_one() {
        let map = PresenceMap::default();
        let [ada, bob, eve] = ["@ada:x.test", "@bob:x.test", "@eve:x.test"].map(user);
        let is = |who: &UserId, state| assert!(map.set_device(who, None, state, None));
        let told = |since, upto| {
            let mut users: Vec<_> = (map.changed_between(since, upto).into_iter())
                .map(|(user, _)| user)
                .collect();
            users.sort();
            users
        };
        let before = map.position();
        is(&ada, PresenceState::Online);
        is(&bob, PresenceState::Online);
        let upto = map.position();
        // Before it is read who changed, somebody new does, and one of the others again.
        is(&eve, PresenceState::Online);
        is(&bob, PresenceState::Unavailable);
        assert_eq!(told(before, upto), [ada]);
        assert_eq!(told(upto, map.position()), [bob, eve]);
    }

    #[test]
    fn presence_survives_a_restart_through_the_snapshot() {
        let old = PresenceMap::default();
        let (ada, bob, far) = (
            user("@ada:x.test"),
            user("@bob:x.test"),
            user("@far:y.test"),
        );
        let phone: &DeviceId = "PHONE".into();
        old.set_device(
            &ada,
            Some(phone),
            PresenceState::Online,
            Some(Some("on leave".into())),
        );
        old.set_remote(&far, PresenceState::Unavailable, Some("busy".into()));
        // Bob used up his allowance: his latest change waits for the spacing.
        for state in [PresenceState::Online, PresenceState::Unavailable] {
            old.set_device(&bob, None, state, None);
            while old.federation_slot(&bob) {}
        }
        let bytes = old.snapshot();

        let new = PresenceMap::default();
        let before = new.position();
        assert_eq!(new.restore(&bytes), Ok(3));
        let ada_now = new.get(&ada).unwrap();
        assert_eq!(ada_now.state, PresenceState::Online);
        assert_eq!(ada_now.status_msg.as_deref(), Some("on leave"));
        let far_now = new.get(&far).unwrap();
        assert_eq!(
            (far_now.state, far_now.status_msg.as_deref()),
            (PresenceState::Unavailable, Some("busy"))
        );
        // Syncing clients are told once more.
        assert_eq!(new.changed_since(before).len(), 3);
        // The same device asking for the same state is no change, so no push to other servers.
        assert!(!new.set_device(&ada, Some(phone), PresenceState::Online, None));
        // Bob's held-back push is still due once the spacing allows it.
        let later = now_ts() + FEDERATION_MIN_INTERVAL_MS * FEDERATION_BURST;
        assert_eq!(new.due_pushes_at(later), vec![bob.clone()]);
    }

    #[test]
    fn a_text_that_is_too_long_is_not_taken_back() {
        let old = PresenceMap::default();
        let (ann, ben) = (user("@ann:x.test"), user("@ben:x.test"));
        let longest = "x".repeat(MAX_STATUS_BYTES);
        for (user, text) in [(&ann, longest.clone()), (&ben, longest.clone() + "y")] {
            assert_eq!(check_status(&text).is_ok(), *user == ann);
            old.set_device(user, None, PresenceState::Online, Some(Some(text)));
        }
        let new = PresenceMap::default();
        assert_eq!(new.restore(&old.snapshot()), Ok(2));
        assert_eq!(new.get(&ann).unwrap().status_msg, Some(longest));
        assert_eq!(new.get(&ben).unwrap().status_msg, None);
    }

    #[test]
    fn an_old_or_foreign_presence_snapshot_is_not_taken_back() {
        let old = PresenceMap::default();
        old.set_remote(&user("@far:y.test"), PresenceState::Online, None);
        let bytes = old.snapshot();
        let new = PresenceMap::default();
        assert!(
            new.restore_at(&bytes, now_ts() + SNAPSHOT_MAX_AGE_MS + 1000)
                .is_err()
        );
        let mut other: Value = serde_json::from_slice(&bytes).unwrap();
        other["format"] = json!(SNAPSHOT_FORMAT + 1);
        assert!(new.restore(&serde_json::to_vec(&other).unwrap()).is_err());
        assert!(new.restore(b"[]").is_err());
        assert!(new.users.is_empty());
        assert_eq!(new.restore(&bytes), Ok(1));
    }

    #[test]
    fn snapshot_format_is_current() {
        crate::snapshot_fingerprint::assert_current(
            &[include_str!("presence.rs")],
            &["Snapshot", "PresenceEntry", "DeviceState", "PushSlot"],
            SNAPSHOT_FORMAT,
            &[(1, "74b46439648cf953")],
            "SNAPSHOT_FORMAT in presence.rs",
        );
    }

    #[test]
    fn strongest_device_wins_and_disagreement_does_not_flip() {
        let map = PresenceMap::default();
        let user: OwnedUserId = "@a:example.org".try_into().unwrap();
        let phone: &DeviceId = "PHONE".into();
        let web: &DeviceId = "WEB".into();
        assert!(map.set_device(&user, Some(phone), PresenceState::Online, None));
        assert!(!map.set_device(&user, Some(web), PresenceState::Unavailable, None));
        assert!(!map.set_device(&user, Some(phone), PresenceState::Online, None));
        assert_eq!(map.get(&user).unwrap().state, PresenceState::Online);
        assert!(map.set_device(&user, Some(phone), PresenceState::Unavailable, None));
        assert_eq!(map.get(&user).unwrap().state, PresenceState::Unavailable);
        assert!(!map.set_device(&user, Some(web), PresenceState::Offline, None));
        assert!(map.set_device(&user, Some(phone), PresenceState::Offline, None));
        assert_eq!(map.get(&user).unwrap().state, PresenceState::Offline);
    }

    #[test]
    fn federation_pushes_come_in_a_small_burst_and_then_spaced() {
        let map = PresenceMap::default();
        let user: OwnedUserId = "@a:example.org".try_into().unwrap();
        let start = 1_793_000_000_000;
        // Coming online and going idle right after both go out at once.
        for _ in 0..FEDERATION_BURST {
            assert!(map.federation_slot_at(&user, start));
        }
        // The next change waits, and is delivered once, when the allowance covers it.
        assert!(!map.federation_slot_at(&user, start + 10));
        assert_eq!(map.due_pushes_at(start + 20), Vec::<OwnedUserId>::new());
        assert_eq!(
            map.due_pushes_at(start + FEDERATION_MIN_INTERVAL_MS),
            vec![user.clone()]
        );
        assert_eq!(
            map.due_pushes_at(start + FEDERATION_MIN_INTERVAL_MS + 1),
            Vec::<OwnedUserId>::new()
        );

        // Something that flips the state every 100 ms for ten minutes gets the burst and
        // then one push per interval, however fast it flips.
        let map = PresenceMap::default();
        let mut pushes = 0;
        let minutes = 10;
        for tick in 0..minutes * 600 {
            let now = start + tick * 100;
            if map.federation_slot_at(&user, now) {
                pushes += 1;
            }
            pushes += i64::try_from(map.due_pushes_at(now).len()).unwrap_or(0);
        }
        let steady = minutes * 60_000 / FEDERATION_MIN_INTERVAL_MS;
        assert!(
            pushes >= steady && pushes <= steady + FEDERATION_BURST,
            "{pushes} pushes"
        );

        // After a quiet spell the burst is available again, and no more than the burst.
        let later = start + 3_600_000;
        let map = PresenceMap::default();
        assert!(map.federation_slot_at(&user, start));
        for _ in 0..FEDERATION_BURST {
            assert!(map.federation_slot_at(&user, later));
        }
        assert!(!map.federation_slot_at(&user, later));
    }

    #[test]
    fn present_local_users_are_repeated_to_other_servers_every_interval() {
        let map = PresenceMap::default();
        let (ada, bob, cy, far) = (
            user("@ada:here.test"),
            user("@bob:here.test"),
            user("@cy:here.test"),
            user("@far:there.test"),
        );
        let local = |u: &UserId| u.server_name() == "here.test";
        map.set_device(&ada, None, PresenceState::Online, None);
        map.set_device(&bob, None, PresenceState::Unavailable, None);
        map.set_device(&cy, None, PresenceState::Offline, None);
        map.set_remote(&far, PresenceState::Online, None);
        let start = 1_793_000_000_000;
        // Ada was pushed when she came online; Bob was not pushed since this process started.
        map.note_sent(&ada, start);
        let mut due = map.pings_due_at(start + 1, local);
        due.sort();
        // Offline Cy and the other server's user are never repeated.
        assert_eq!(due, vec![bob.clone()]);
        assert_eq!(
            map.pings_due_at(start + 2, local),
            Vec::<OwnedUserId>::new()
        );
        // A change pushed in between moves Ada's repeat on.
        map.note_sent(&ada, start + 60_000);
        assert_eq!(
            map.pings_due_at(start + FEDERATION_PING_INTERVAL_MS, local),
            Vec::<OwnedUserId>::new()
        );
        let mut due = map.pings_due_at(start + 60_000 + FEDERATION_PING_INTERVAL_MS, local);
        due.sort();
        assert_eq!(due, vec![ada, bob]);
    }

    #[test]
    fn a_ping_to_many_servers_is_queued_once_per_set_of_users() {
        let server = |name: &str| OwnedServerName::try_from(name).unwrap();
        let ping = |user: &str, servers: &[&str]| {
            (
                json!({ "user_id": user }),
                servers.iter().map(|s| server(s)).collect::<Vec<_>>(),
            )
        };
        // Alice alone on 92 servers: one queueing for all of them, not 92.
        let many: Vec<String> = (0..92).map(|i| format!("s{i}.example")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        let groups = group_pings(&[ping("@alice:here", &many)]);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0.len(), 92);
        assert_eq!(groups[0].1, vec![json!({ "user_id": "@alice:here" })]);

        // Alice on a, b and c, Bob on b and c, Carol on c: each server still gets all of its
        // users, servers with the same users share a queueing.
        let groups = group_pings(&[
            ping(
                "@alice:here",
                &["a.example", "b.example", "c.example", "d.example"],
            ),
            ping("@bob:here", &["b.example", "c.example"]),
            ping("@carol:here", &["c.example"]),
        ]);
        let users = |values: &[Value]| -> Vec<String> {
            values
                .iter()
                .map(|v| v["user_id"].as_str().unwrap().to_owned())
                .collect()
        };
        let got: Vec<(Vec<String>, Vec<String>)> = groups
            .iter()
            .map(|(servers, updates)| {
                (
                    servers.iter().map(ToString::to_string).collect(),
                    users(updates),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (
                    vec!["a.example".into(), "d.example".into()],
                    vec!["@alice:here".into()]
                ),
                (
                    vec!["b.example".into()],
                    vec!["@alice:here".into(), "@bob:here".into()]
                ),
                (
                    vec!["c.example".into()],
                    vec![
                        "@alice:here".into(),
                        "@bob:here".into(),
                        "@carol:here".into()
                    ]
                ),
            ]
        );

        // A server listed twice for a user gets the user once.
        let groups = group_pings(&[ping("@alice:here", &["a.example", "a.example"])]);
        assert_eq!(
            groups,
            vec![(
                vec![server("a.example")],
                vec![json!({ "user_id": "@alice:here" })]
            )]
        );
        assert_eq!(group_pings(&[]), Vec::new());
    }

    #[test]
    fn users_of_a_silent_server_go_offline_after_the_timeout() {
        let map = PresenceMap::default();
        let (ada, far, gone, idle) = (
            user("@ada:here.test"),
            user("@far:there.test"),
            user("@gone:there.test"),
            user("@idle:there.test"),
        );
        let local = |u: &UserId| u.server_name() == "here.test";
        let start = 1_793_000_000_000;
        map.set_device(&ada, None, PresenceState::Online, None);
        map.set_remote_at(&far, PresenceState::Online, Some("away".into()), start);
        map.set_remote_at(&gone, PresenceState::Online, None, start);
        map.set_remote_at(&idle, PresenceState::Unavailable, None, start);
        let nothing = Vec::<OwnedUserId>::new();
        assert_eq!(
            map.expire_remote_at(start + REMOTE_TIMEOUT_MS, local),
            nothing
        );
        // Far's server repeats her presence (nothing changed); the others stay silent.
        let later = start + FEDERATION_PING_INTERVAL_MS;
        assert!(!map.set_remote_at(&far, PresenceState::Online, Some("away".into()), later));
        let mut expired = map.expire_remote_at(start + REMOTE_TIMEOUT_MS + 1, local);
        expired.sort();
        assert_eq!(expired, vec![gone.clone(), idle]);
        assert_eq!(map.get(&gone).unwrap().state, PresenceState::Offline);
        assert_eq!(map.get(&far).unwrap().state, PresenceState::Online);
        // Local users are never taken offline this way, and an offline user only once.
        assert_eq!(map.get(&ada).unwrap().state, PresenceState::Online);
        assert_eq!(
            map.expire_remote_at(start + REMOTE_TIMEOUT_MS + 2, local),
            nothing
        );
        // Far goes too once her server falls silent, with her status message kept.
        let expired = map.expire_remote_at(later + REMOTE_TIMEOUT_MS + 1, local);
        assert_eq!(expired, vec![far.clone()]);
        assert_eq!(map.get(&far).unwrap().status_msg.as_deref(), Some("away"));
        // A week later the three are forgotten, and Ada is not.
        assert_eq!(
            map.expire_remote_at(later + REMOTE_FORGET_MS, local),
            nothing
        );
        assert_eq!((map.users.len(), map.remote_heard.len()), (2, 1));
        assert_eq!(
            map.expire_remote_at(later + REMOTE_FORGET_MS + 1, local),
            nothing
        );
        assert_eq!((map.users.len(), map.remote_heard.len()), (1, 0));
        assert!(map.get(&ada).is_some());
        // A user restored from a snapshot, never heard of in this process, gets the full time.
        let restored = PresenceMap::default();
        restored.users.insert(
            gone.clone(),
            PresenceEntry {
                state: PresenceState::Online,
                status_msg: None,
                last_active_ts: start,
                stream: 1,
            },
        );
        let t = start + 10 * REMOTE_TIMEOUT_MS;
        assert_eq!(restored.expire_remote_at(t, local), nothing);
        assert_eq!(
            restored.expire_remote_at(t + REMOTE_TIMEOUT_MS + 1, local),
            vec![gone.clone()]
        );
        // One who was offline already when the server stopped is not kept for good either, also
        // when it is started again every few days.
        for (stopped_for, left) in [(REMOTE_FORGET_MS, 1), (REMOTE_FORGET_MS + 1, 0)] {
            let restored = PresenceMap::default();
            let entry = PresenceEntry {
                state: PresenceState::Offline,
                status_msg: None,
                last_active_ts: start,
                stream: 1,
            };
            restored.users.insert(gone.clone(), entry);
            assert_eq!(
                restored.expire_remote_at(start + stopped_for, local),
                nothing
            );
            assert_eq!(restored.users.len(), left);
        }
    }
}
