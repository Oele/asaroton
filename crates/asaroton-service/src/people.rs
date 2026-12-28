//! The user directory. A search looks through the members of the searcher's own rooms and those of
//! every open room: one that anyone may join or read.
//!
//! The members of the open rooms are kept in memory, as the text that is searched: about 30 MB for
//! 72,000 rooms with 120,000 members (docs/performance.md). Each search first has [`start_worker`]
//! bring that up to date from what changed since the previous one, member by member. So it costs
//! what changed and what is found, and reads no room as a whole, but the searcher's own that are
//! not open.
//!
//! Only a room that opened is read as a whole, and a large one takes a while. A search waits for a
//! tenth of a second at most, and then takes the text as it is.
//!
//! What is found in the text is looked up in the database before it is given out. An entry that is
//! no longer right is passed over then, and read again.
//!
//! When the server starts, all open rooms are read in, beside everything else. A search that comes
//! before that is done does wait for it: what the searcher's own rooms have would be there at once,
//! but would pass for all there is.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{Arc, PoisonError},
    time::{Duration, Instant},
};

use asaroton_store::DirectoryUser;
use futures::{StreamExt, TryStreamExt};
use ruma::{OwnedRoomId, OwnedUserId, RoomId, UserId};
use tokio::sync::{Semaphore, watch};

use crate::{Error, Result, Services, keep_going::keep_going};

/// How often the text is brought up to date when nobody searches, so that who does has little to
/// wait for.
const REFRESH_EVERY: Duration = Duration::from_secs(60);
/// How long a search waits for the text to be brought up to date, once there is one.
const WAIT: Duration = Duration::from_millis(100);
/// Searches through the text at the same time.
const SCANS_AT_ONCE: usize = 2;
/// For each result that is asked for, how many matches are kept. Some fall off when they are
/// looked up, and a user matches once for each kind of room and of name.
const MATCHES_KEPT: usize = 8;
/// The characters of a display name that count.
const NAME_CHARS: usize = asaroton_store::MAX_DISPLAY_NAME_CHARS;
/// The rooms or members that one query is about.
const BATCH: usize = 500;
/// The rooms that one query reads everyone of. Many, so that there are few queries: on PostgreSQL
/// each one with more than some hundred costs a wait (docs/performance.md).
const WHOLE_ROOMS: usize = 10_000;
/// How many members are taken in at once while whole rooms are read. One room can have more.
const MEMBERS: usize = 20_000;

/// The text of the open rooms and what keeps it up to date.
#[derive(Debug)]
pub(crate) struct People {
    /// How many searches there were. Each has the worker bring the text up to date: once for all
    /// that came while it was busy.
    asked: watch::Sender<u64>,
    given: watch::Sender<Given>,
    again: std::sync::Mutex<Vec<Again>>,
    scans: Arc<Semaphore>,
}

/// What the worker gives the searches.
#[derive(Debug, Default)]
struct Given {
    /// `None` until every open room was read.
    rooms: Option<OpenRooms>,
    /// The last search that `rooms` is up to date for, by its number in [`People::asked`].
    done: u64,
    /// The last one that this was tried for.
    tried: u64,
}

/// A room to look at again, and the users in it who are, or `None` for everyone.
type Again = (OwnedRoomId, Option<Vec<OwnedUserId>>);

impl Default for People {
    fn default() -> Self {
        Self {
            asked: watch::Sender::default(),
            given: watch::Sender::default(),
            again: std::sync::Mutex::default(),
            scans: Arc::new(Semaphore::new(SCANS_AT_ONCE)),
        }
    }
}

impl People {
    /// Have the next search find out whether this room is open, and what these users are in it:
    /// after a change that the events since the previous one do not tell.
    pub(crate) fn look_again(&self, room: &RoomId, users: Vec<OwnedUserId>) {
        self.note((room.to_owned(), Some(users)));
    }

    /// The same when anything about the room can have changed: it is read as one that was not
    /// open before, or is gone.
    pub(crate) fn read_again(&self, room: &RoomId) {
        self.note((room.to_owned(), None));
    }

    fn note(&self, again: Again) {
        self.again
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(again);
    }

    /// The text of the open rooms, and whether it is up to date. `None` when the rooms could not
    /// be read since the start.
    async fn open_rooms(&self) -> Option<(OpenRooms, bool)> {
        let mut given = self.given.subscribe();
        let mut number = 0;
        self.asked.send_modify(|asked| {
            *asked += 1;
            number = *asked;
        });
        let tried = |given: &Given| given.tried >= number;
        // The sender lives in `self`, so these cannot fail while we wait.
        let _ = given.wait_for(|g| g.rooms.is_some() || tried(g)).await;
        let _ = tokio::time::timeout(WAIT, given.wait_for(tried)).await;
        let given = given.borrow();
        let rooms = given.rooms.clone()?;
        Some((rooms, given.done >= number))
    }
}

/// What the worker has.
#[derive(Debug, Default)]
struct Kept {
    /// The positions of the event stream and of the profile updates that `rooms` is up to date
    /// with. `None` until every open room was read.
    upto: Option<(i64, i64)>,
    /// What came in with [`People::look_again`] and [`People::read_again`], until it was done.
    again: Vec<Again>,
    rooms: OpenRooms,
}

/// The open rooms, each with a line for every joined member (see [`push_line`]). In parts: a search
/// reads what it was given at its start, and a change meanwhile copies one part.
#[derive(Clone, Debug)]
struct OpenRooms(Vec<Arc<BTreeMap<OwnedRoomId, Arc<str>>>>);

impl Default for OpenRooms {
    fn default() -> Self {
        Self(vec![Arc::default(); 256])
    }
}

/// How a match is placed: first the people who share a room with the searcher, then the ones with a
/// name, and always in the same order.
type Rank = (bool, bool, OwnedUserId);

fn rank(shared: bool, name: Option<&str>, user: &UserId) -> Rank {
    (!shared, name.is_none_or(str::is_empty), user.to_owned())
}

/// `@Ann:here.test`, a space, `ann smith`, and for an ID with capitals a tab and `@ann:here.test`.
fn push_line(text: &mut String, user: &DirectoryUser) {
    let id = user.user_id.as_str();
    text.push_str(id);
    text.push(' ');
    if let Some(name) = &user.display_name {
        let end = name.char_indices().nth(NAME_CHARS);
        let name = &name[..end.map_or(name.len(), |(at, _)| at)];
        text.push_str(&name.to_lowercase().replace(['\n', '\t'], " "));
    }
    let lower = id.to_lowercase();
    if lower != id {
        text.push('\t');
        text.push_str(&lower);
    }
    text.push('\n');
}

impl OpenRooms {
    fn part(room: &RoomId) -> usize {
        let mut hasher = DefaultHasher::new();
        room.hash(&mut hasher);
        usize::from(hasher.finish().to_le_bytes()[0])
    }

    fn get(&self, room: &RoomId) -> Option<&Arc<str>> {
        self.0[Self::part(room)].get(room)
    }

    fn set(&mut self, room: &RoomId, text: Option<String>) {
        let part = &mut self.0[Self::part(room)];
        if let Some(text) = text {
            Arc::make_mut(part).insert(room.to_owned(), text.into());
        } else if part.contains_key(room) {
            Arc::make_mut(part).remove(room);
        }
    }

    /// More members of rooms that are being read: a room can come in parts.
    fn add(&mut self, members: &[DirectoryUser]) {
        let mut rooms: HashMap<&RoomId, String> = HashMap::new();
        for member in members {
            let room = &*member.room_id;
            let text = rooms
                .entry(room)
                .or_insert_with(|| self.get(room).map(ToString::to_string).unwrap_or_default());
            push_line(text, member);
        }
        for (room, text) in rooms {
            self.set(room, Some(text));
        }
    }

    /// Takes in the rooms that were read.
    fn put(&mut self, read: Self) {
        for (part, read) in self.0.iter_mut().zip(read.0) {
            if !read.is_empty() {
                Arc::make_mut(part).extend(Arc::unwrap_or_clone(read));
            }
        }
    }

    /// These users, sorted by room, are in the rooms that `members` has them in, and in no other
    /// of those that they are asked for.
    fn update(&mut self, asked: &[(OwnedRoomId, OwnedUserId)], members: &[DirectoryUser]) {
        let mut joined: HashMap<&RoomId, Vec<&DirectoryUser>> = HashMap::new();
        for member in members {
            joined.entry(&member.room_id).or_default().push(member);
        }
        for asked in asked.chunk_by(|a, b| a.0 == b.0) {
            let room = &asked[0].0;
            let Some(old) = self.get(room) else {
                continue;
            };
            let users: HashSet<&str> = asked.iter().map(|(_, user)| user.as_str()).collect();
            let mut text = String::with_capacity(old.len() + 100 * users.len());
            text.extend(
                old.split_inclusive('\n')
                    .filter(|line| !users.contains(line.split(' ').next().unwrap_or(line))),
            );
            for member in joined.remove(&**room).unwrap_or_default() {
                push_line(&mut text, member);
            }
            self.set(room, Some(text));
        }
    }

    /// The first `most` members whose ID or display name contains `term`, each with a room.
    /// `own` are the rooms that the searcher is in.
    fn search(
        &self,
        term: &str,
        own: &BTreeSet<OwnedRoomId>,
        most: usize,
    ) -> Vec<(Rank, OwnedRoomId)> {
        let mut best: BTreeMap<(bool, bool, &str), &OwnedRoomId> = BTreeMap::new();
        for (room, text) in self.0.iter().flat_map(|part| part.iter()) {
            let stranger = !own.contains(room);
            for line in text.split_terminator('\n').filter(|l| l.contains(term)) {
                let (id, rest) = line.split_once(' ').unwrap_or((line, ""));
                let rank = (stranger, rest.is_empty() || rest.starts_with('\t'), id);
                if (best.len() < most
                    || best.last_key_value().is_some_and(|(last, _)| rank < *last))
                    && (id.contains(term) || rest.contains(term))
                {
                    best.insert(rank, room);
                    if best.len() > most {
                        best.pop_last();
                    }
                }
            }
        }
        best.into_iter()
            .filter_map(|((stranger, nameless, id), room)| {
                let user = UserId::parse(id).ok()?;
                Some(((stranger, nameless, user), room.clone()))
            })
            .collect()
    }
}

/// Changes the text on a thread of its own: a room can have a hundred thousand lines.
async fn change<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| Error::internal(format!("the user directory could not be changed: {e}")))
}

/// Reads the open rooms in, and follows them: when somebody searches, and now and then.
pub fn start_worker(services: Arc<Services>) {
    keep_going("user directory", services, |services| async move {
        let started = Instant::now();
        let mut kept = Kept::default();
        let mut asked = services.people.asked.subscribe();
        loop {
            let first = kept.upto.is_none();
            let number = *asked.borrow_and_update();
            let followed = services.follow_open_rooms(&mut kept).await;
            services.people.given.send_modify(|given| {
                given.tried = number;
                if followed.is_ok() {
                    given.done = number;
                    given.rooms = Some(kept.rooms.clone());
                }
            });
            match followed {
                Ok(()) if first => tracing::info!(
                    rooms = kept.rooms.0.iter().map(|part| part.len()).sum::<usize>(),
                    ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "the members of the open rooms are read for the user directory"
                ),
                Ok(()) => {}
                Err(error) => tracing::warn!(%error, "reading the open rooms failed"),
            }
            tokio::select! {
                () = services.closing.begun() => break,
                () = tokio::time::sleep(REFRESH_EVERY) => {}
                _ = asked.changed() => {}
            }
        }
        // Who searches from here on takes what there is.
        let given = &services.people.given;
        given.send_modify(|given| given.tried = u64::MAX);
    });
}

impl Services {
    /// The room's state was replaced by another server's, members and all, which the events here
    /// do not tell. To be called once that is stored.
    pub fn state_was_replaced(&self, room_id: &RoomId) {
        self.people.read_again(room_id);
    }

    /// Users whose ID or display name contains `term`, whatever the case, and whether there are
    /// more than `limit`: those who share a room with `searcher` first, then those in an open
    /// room, and in both groups the ones with a display name first. The searcher is among them
    /// only by an open room: others would find them too.
    pub async fn search_users(
        &self,
        searcher: &UserId,
        term: &str,
        limit: usize,
    ) -> Result<(Vec<DirectoryUser>, bool)> {
        let term = term.to_lowercase();
        let own = self.store.rooms_for_user(searcher, "join").await?;
        let (open, up_to_date) = (self.people.open_rooms().await)
            .ok_or_else(|| Error::internal("the members of the open rooms could not be read"))?;
        let (mut own, mut closed): (Vec<_>, Vec<_>) =
            own.into_iter().partition(|room| open.get(room).is_some());
        if !up_to_date {
            // One that the text still has can be closed by now.
            let still = self.open_among(&own).await?;
            closed.extend(own.extract_if(.., |room| !still.contains(room)));
        }

        let mut found: BTreeMap<Rank, DirectoryUser> = BTreeMap::new();
        let mut seen = HashSet::new();
        for user in self.store.directory_users(&closed, &term).await? {
            if user.user_id != *searcher
                && user_matches(&user, &term)
                && seen.insert(user.user_id.clone())
            {
                let rank = rank(true, user.display_name.as_deref(), &user.user_id);
                found.insert(rank, user);
            }
        }

        let scan = Arc::clone(&self.people.scans).acquire_owned().await;
        let (own, wanted) = (own.into_iter().collect(), term.clone());
        let matches = tokio::task::spawn_blocking(move || {
            let _scan = scan;
            open.search(&wanted, &own, (limit + 1) * MATCHES_KEPT)
        })
        .await
        .map_err(|e| Error::internal(format!("the user directory search failed: {e}")))?;
        let mut matches = matches.as_slice();
        while let Some((next, _)) = matches.first()
            && found.range(..next).count() <= limit
        {
            let (batch, later) = matches.split_at(matches.len().min(limit + 1));
            matches = later;
            for (shared, user) in self.still_there(batch, &term).await? {
                if seen.insert(user.user_id.clone()) {
                    let rank = rank(shared, user.display_name.as_deref(), &user.user_id);
                    found.insert(rank, user);
                }
            }
        }
        let limited = found.len() > limit;
        Ok((found.into_values().take(limit).collect(), limited))
    }

    /// The matches that hold in the database: the user is joined to the room, the room is open,
    /// and the user's name as it is now is what was looked for. With whether the searcher is in
    /// that room.
    async fn still_there(
        &self,
        matches: &[(Rank, OwnedRoomId)],
        term: &str,
    ) -> Result<Vec<(bool, DirectoryUser)>> {
        let pairs: Vec<_> = matches
            .iter()
            .map(|((_, _, user), room)| (room.clone(), user.clone()))
            .collect();
        let rooms: BTreeSet<&OwnedRoomId> = pairs.iter().map(|(room, _)| room).collect();
        let rooms: Vec<OwnedRoomId> = rooms.into_iter().cloned().collect();
        let mut members: HashMap<_, _> = self
            .store
            .directory_members(&pairs)
            .await?
            .into_iter()
            .filter(|user| user_matches(user, term))
            .map(|user| ((user.room_id.clone(), user.user_id.clone()), user))
            .collect();
        let open = self.store.open_rooms(Some(&rooms)).await?;
        let mut there = Vec::new();
        for (((stranger, ..), _), pair) in matches.iter().zip(pairs) {
            match members.remove(&pair) {
                Some(user) if open.contains(&pair.0) => there.push((!stranger, user)),
                _ => self.people.look_again(&pair.0, vec![pair.1]),
            }
        }
        Ok(there)
    }

    /// The ones of `rooms` that are open.
    async fn open_among(&self, rooms: &[OwnedRoomId]) -> Result<HashSet<OwnedRoomId>> {
        let mut open = HashSet::new();
        for rooms in rooms.chunks(BATCH) {
            open.extend(self.store.open_rooms(Some(rooms)).await?);
        }
        Ok(open)
    }

    /// Brings `kept` up to date. What an error leaves undone is for the next time.
    async fn follow_open_rooms(&self, kept: &mut Kept) -> Result<()> {
        kept.again.append(
            &mut (self.people.again)
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let now = self.store.stream_positions().await?;
        let now = (now.events, now.profile_updates);
        if kept.upto == Some(now) && kept.again.is_empty() {
            return Ok(());
        }

        let opened = if let Some(upto) = kept.upto {
            let opened = self.follow_known_rooms(kept, upto, now).await?;
            if !opened.is_empty() {
                // Reading these can take a while. The searches have the rest from here on.
                let rooms = Some(kept.rooms.clone());
                (self.people.given).send_modify(|given| given.rooms = rooms);
            }
            opened
        } else {
            self.store.open_rooms(None).await?
        };
        if !opened.is_empty() {
            let read = self.read_whole(&opened).await?;
            let mut rooms = kept.rooms.clone();
            kept.rooms = change(move || {
                rooms.put(read);
                rooms
            })
            .await?;
        }
        kept.upto = Some(now);
        kept.again.clear();
        Ok(())
    }

    /// Takes the rooms that closed out of the text, and has it follow the members of the others.
    /// The rooms that are to be read as a whole are returned: everyone in them can be new.
    async fn follow_known_rooms(
        &self,
        kept: &mut Kept,
        upto: (i64, i64),
        now: (i64, i64),
    ) -> Result<Vec<OwnedRoomId>> {
        let mut changed: BTreeSet<OwnedRoomId> = BTreeSet::new();
        let mut replaced: HashSet<&OwnedRoomId> = HashSet::new();
        let mut members = BTreeSet::new();
        for (room, users) in &kept.again {
            if let Some(users) = users {
                members.extend(users.iter().map(|user| (room.clone(), user.clone())));
            } else {
                replaced.insert(room);
            }
            changed.insert(room.clone());
        }
        if now.0 > upto.0 {
            changed.extend(self.store.rooms_with_events(upto.0, now.0).await?);
            members.extend(self.store.member_changes(upto.0, now.0).await?);
        }
        if now.1 > upto.1 {
            let name = ["displayname".to_owned()];
            let renamed: Vec<OwnedUserId> = self
                .store
                .profile_updates_between(upto.1, now.1, Some(&name))
                .await?
                .into_iter()
                .map(|(user, _)| user)
                .collect();
            let rooms = self.store.joined_memberships_of(&renamed).await?;
            members.extend(rooms.into_iter().map(|m| (m.room_id, m.user_id)));
        }
        let mut opened = Vec::new();
        let changed: Vec<OwnedRoomId> = changed.into_iter().collect();
        let open = self.open_among(&changed).await?;
        for room in changed {
            if !open.contains(&room) {
                kept.rooms.set(&room, None);
            } else if replaced.contains(&room) || kept.rooms.get(&room).is_none() {
                opened.push(room);
            }
        }
        members.retain(|(room, _)| kept.rooms.get(room).is_some());
        let members: Vec<_> = members.into_iter().collect();
        for asked in members.chunks(BATCH) {
            let joined = self.store.directory_members(asked).await?;
            let (asked, mut rooms) = (asked.to_vec(), kept.rooms.clone());
            kept.rooms = change(move || {
                rooms.update(&asked, &joined);
                rooms
            })
            .await?;
        }
        Ok(opened)
    }

    /// Everyone in `rooms`, which are open. This is a while with all the rooms of a large server:
    /// what was read counts only when it is whole.
    async fn read_whole(&self, rooms: &[OwnedRoomId]) -> Result<OpenRooms> {
        let mut read = OpenRooms::default();
        for rooms in rooms.chunks(WHOLE_ROOMS) {
            let mut everyone = self.store.everyone_in(rooms).fuse();
            loop {
                let mut members = Vec::new();
                while members.len() < MEMBERS
                    && let Some(member) = everyone.try_next().await?
                {
                    members.push(member);
                    // The rows can come without a pause, and others have to do their work too.
                    tokio::task::consume_budget().await;
                }
                if members.is_empty() {
                    break;
                }
                read = change(move || {
                    read.add(&members);
                    read
                })
                .await?;
            }
        }
        Ok(read)
    }
}

/// Whether a user's ID or display name contains `term` (lower case).
fn user_matches(u: &DirectoryUser, term: &str) -> bool {
    u.user_id.as_str().to_lowercase().contains(term)
        || u.display_name
            .as_deref()
            .is_some_and(|name| name.to_lowercase().contains(term))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(room: &str, user: &str, name: Option<&str>) -> DirectoryUser {
        DirectoryUser {
            room_id: RoomId::parse(room).unwrap(),
            user_id: UserId::parse(user).unwrap(),
            display_name: name.map(str::to_owned),
            avatar_url: None,
        }
    }

    fn found(open: &OpenRooms, term: &str, own: &[&str], most: usize) -> Vec<String> {
        let own = own.iter().map(|r| RoomId::parse(r).unwrap()).collect();
        open.search(term, &own, most)
            .into_iter()
            .map(|((.., user), _)| user.to_string())
            .collect()
    }

    #[test]
    fn the_text_of_the_open_rooms_follows_the_members() {
        // As they are read: in any order, and a room in parts.
        let mut read = OpenRooms::default();
        read.add(&[
            member("!a:x", "@ann:x", Some("Émilie 100%")),
            member("!b:x", "@ann:x", Some("Émilie 100%")),
            member("!a:x", "@Ben:x", None),
        ]);
        read.add(&[
            member("!b:x", "@dot:x", Some("")),
            member("!a:x", "@cas:y", Some("Two\nlines\tand a tab")),
        ]);
        let mut open = OpenRooms::default();
        open.add(&[member("!c:x", "@eve:x", None)]);
        open.put(read);
        assert_eq!(found(&open, "@eve", &[], 9), ["@eve:x"]);
        open.set(&RoomId::parse("!c:x").unwrap(), None);
        assert_eq!(found(&open, "émil", &[], 9), ["@ann:x"]);
        // The user, not the room: and whoever shares a room comes first, then who has a name.
        assert_eq!(found(&open, "!a", &[], 9), [""; 0]);
        let all = ["@ann:x", "@dot:x", "@ann:x", "@cas:y", "@Ben:x"];
        let own = BTreeSet::from([RoomId::parse("!b:x").unwrap()]);
        let rooms = open
            .search("ann", &own, 9)
            .into_iter()
            .map(|(_, room)| room);
        assert_eq!(rooms.collect::<Vec<_>>(), ["!b:x", "!a:x"]);
        assert_eq!(found(&open, "", &["!b:x"], 9), all);
        assert_eq!(found(&open, "", &["!b:x"], 3), all[..3]);
        assert_eq!(found(&open, "ben:x", &[], 9), ["@Ben:x"]);
        assert_eq!(found(&open, "two lines and", &[], 9), ["@cas:y"]);
        // Not across the ID and the name, nor from one member to the next.
        assert_eq!(found(&open, ":x ém", &[], 9), [""; 0]);
        assert_eq!(found(&open, "\n", &[], 9), [""; 0]);

        // One left, one has another name, one is new, and of the last nothing was asked.
        let before = open.clone();
        let id = |room: &str, user: &str| {
            let m = member(room, user, None);
            (m.room_id, m.user_id)
        };
        open.update(
            &[
                id("!a:x", "@Ben:x"),
                id("!a:x", "@ann:x"),
                id("!a:x", "@new:x"),
                id("!shut:x", "@ann:x"),
            ],
            &[
                member("!a:x", "@ann:x", Some("Ann")),
                member("!a:x", "@new:x", Some("New")),
                member("!shut:x", "@ann:x", Some("Ann")),
            ],
        );
        let now = ["@ann:x", "@cas:y", "@new:x", "@dot:x"];
        assert_eq!(found(&open, "", &[], 9), now);
        assert_eq!(found(&open, "emil", &[], 9), [""; 0]);
        assert_eq!(found(&open, "émil", &[], 9), ["@ann:x"]);
        // A search that was going on has what there was.
        assert_eq!(found(&before, "ben", &[], 9), ["@Ben:x"]);

        // A room that nobody is left in is still an open one. A closed one is gone.
        let everyone = ["@ann:x", "@cas:y", "@new:x"].map(|user| id("!a:x", user));
        open.update(&everyone, &[]);
        assert!(open.get(&everyone[0].0).is_some_and(|text| text.is_empty()));
        open.set(&everyone[0].0, None);
        assert!(open.get(&everyone[0].0).is_none());
        assert_eq!(found(&open, "", &[], 9), ["@ann:x", "@dot:x"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_search_waits_for_the_first_text_and_a_moment_for_a_later_one() {
        let long = Duration::from_secs(3600);
        let people = Arc::new(People::default());
        let search = || {
            let people = Arc::clone(&people);
            tokio::spawn(async move {
                let began = tokio::time::Instant::now();
                let given = people.open_rooms().await;
                let given = given.map(|(rooms, done)| (found(&rooms, "", &[], 9), done));
                (given, began.elapsed())
            })
        };
        let give = |users: &[&str], done, tried| {
            let mut rooms = OpenRooms::default();
            rooms.add(
                &users
                    .iter()
                    .map(|u| member("!a:x", u, None))
                    .collect::<Vec<_>>(),
            );
            (people.given).send_modify(|g| (g.rooms, g.done, g.tried) = (Some(rooms), done, tried));
        };
        let ann = vec!["@ann:x".to_owned()];

        let first = search();
        tokio::time::sleep(long).await;
        assert!(!first.is_finished());
        people.given.send_modify(|given| given.tried = 1);
        assert_eq!(first.await.unwrap(), (None, long), "it could not be read");

        // The text comes, but it was begun before this search.
        let second = search();
        tokio::time::sleep(long).await;
        give(&["@ann:x"], 1, 1);
        let late = (Some((ann.clone(), false)), long + WAIT);
        assert_eq!(second.await.unwrap(), late);
        let late = (Some((ann.clone(), false)), WAIT);
        assert_eq!(search().await.unwrap(), late);

        let (fourth, fifth) = (search(), search());
        tokio::time::sleep(WAIT / 2).await;
        assert_eq!(*people.asked.borrow(), 5);
        give(&["@ann:x", "@ben:x"], 5, 5);
        let both = vec!["@ann:x".to_owned(), "@ben:x".to_owned()];
        for search in [fourth, fifth] {
            let in_time = (Some((both.clone(), true)), WAIT / 2);
            assert_eq!(search.await.unwrap(), in_time);
        }
        // An error is not waited out, and leaves what there is.
        let sixth = search();
        tokio::time::sleep(WAIT / 2).await;
        people.given.send_modify(|given| given.tried = 6);
        assert_eq!(sixth.await.unwrap(), (Some((both, false)), WAIT / 2));
    }

    #[test]
    fn a_long_name_counts_up_to_a_length() {
        let mut open = OpenRooms::default();
        let name = "É".repeat(NAME_CHARS) + "end";
        open.add(&[member("!a:x", "@ann:x", Some(&name))]);
        assert_eq!(found(&open, "éé", &[], 9).len(), 1);
        assert_eq!(found(&open, "end", &[], 9).len(), 0);
    }
}
