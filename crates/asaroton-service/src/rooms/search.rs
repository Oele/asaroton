//! `/search`: full-text search over room events.

use std::collections::{BTreeSet, HashMap};

use asaroton_store::{
    Direction, RoomPart, SearchFilter, SearchHit, SearchQuery, SeenEvents, StoredEvent,
    StreamOrdering,
};
use ruma::{
    OwnedRoomId, OwnedUserId, UserId,
    events::{StateEventType, room::member::MembershipState},
};

use super::timeline::{Sight, StreamToken, sent_by_ignored};
use crate::{Result, Services, erasure::Viewer};

/// What to search for.
#[derive(Debug)]
pub struct SearchRequest {
    pub term: String,
    pub rooms: Option<Vec<OwnedRoomId>>,
    pub not_rooms: Vec<OwnedRoomId>,
    /// Senders, types, `contains_url` and the `net.oele.search_filters` extension; the
    /// searcher's ignored users are added here.
    pub filter: SearchFilter,
    pub order_recent: bool,
    /// The events around each result, when the request asked for them.
    pub context: Option<SearchContext>,
    pub offset: usize,
    pub limit: usize,
}

/// `event_context` of a search request.
#[derive(Debug)]
pub struct SearchContext {
    pub before_limit: usize,
    pub after_limit: usize,
    pub include_profile: bool,
}

/// `(user, displayname, avatar_url)`
pub type Profile = (OwnedUserId, Option<String>, Option<String>);

/// One hit with its context.
#[derive(Debug)]
pub struct SearchResult {
    pub event: StoredEvent,
    pub rank: f64,
    pub before: Vec<StoredEvent>,
    pub after: Vec<StoredEvent>,
    pub start: StreamToken,
    pub end: StreamToken,
    /// For the senders in the result and its context, as they were in the room then.
    pub profiles: Vec<Profile>,
}

/// A page of results.
#[derive(Debug)]
pub struct SearchPage {
    pub results: Vec<SearchResult>,
    pub count: usize,
    /// The words that were found on this page.
    pub highlights: Vec<String>,
    pub next_offset: Option<usize>,
}

/// Searches at once: each may keep a connection of the database busy for long.
pub(crate) const SEARCHES_AT_ONCE: usize = 8;
/// Of which for one user.
pub(crate) const SEARCHES_AT_ONCE_PER_USER: usize = 2;
/// Events given with a result, before it and after it.
const MOST_AROUND: usize = 50;

impl Services {
    pub async fn search(&self, user: &UserId, req: SearchRequest) -> Result<SearchPage> {
        let _place_of_user = self.searches.of_one(user).await?;
        let _place = self.searches.common().await?;
        // The rooms that they are in, and of those that they left the time that they were there.
        let mut rooms: Vec<OwnedRoomId> = Vec::new();
        let mut left = Vec::new();
        for m in self.store.memberships_for_user(user).await? {
            let room = m.room_id;
            if req
                .rooms
                .as_ref()
                .is_some_and(|allow| !allow.contains(&room))
                || req.not_rooms.contains(&room)
            {
                continue;
            }
            match m.membership {
                MembershipState::Join => rooms.push(room),
                MembershipState::Leave | MembershipState::Ban if !m.forgotten => {
                    left.push((room, m.stream_ordering));
                }
                _ => {}
            }
        }
        let mut closed = self.store.rooms_once_closed(&rooms).await?;
        let parts = self.parts_of_left_rooms(user, left).await?;
        rooms.extend(parts.iter().map(|(room, _)| room.clone()));
        closed.extend(parts.iter().map(|(room, _)| room.clone()));
        let limit = req.limit.clamp(1, 100);
        let mut filter = req.filter;
        let ignored = self.ignored_users(user).await?;
        filter.ignored = ignored.iter().map(ToString::to_string).collect();
        filter.erased = self.erased_out_of_search(user, &rooms).await?;
        filter.parts = parts.into_iter().map(|(_, part)| part).collect();
        let query = SearchQuery {
            term: &req.term,
            mode: self.config.search.mode,
            min_length: self.config.search.min_length,
            order_recent: req.order_recent,
            offset: req.offset,
            limit,
            counted: true,
            filter: &filter,
        };
        let mut sight = Sight::default();
        let (hits, count) = if closed.is_empty() {
            self.store.search_events(&rooms, &query).await?
        } else {
            self.search_in_sight(user, &rooms, &closed, query, &mut sight)
                .await?
        };
        let texts: Vec<String> = hits
            .iter()
            .filter_map(|hit| asaroton_store::search_text_of(&hit.event.pdu))
            .collect();
        let highlights = asaroton_store::search_highlights(
            &req.term,
            self.config.search.mode,
            self.config.search.min_length,
            texts.iter().map(String::as_str),
        );
        let mut results = Vec::with_capacity(hits.len());
        let (before_limit, after_limit, include_profile) =
            req.context.as_ref().map_or((0, 0, false), |c| {
                (
                    c.before_limit.min(MOST_AROUND),
                    c.after_limit.min(MOST_AROUND),
                    c.include_profile,
                )
            });
        for hit in hits {
            let ev = hit.event;
            let room_id = ev.pdu.room_id().to_owned();
            let before = if before_limit > 0 {
                self.store
                    .room_events_in_range(
                        &room_id,
                        ev.stream_ordering,
                        None,
                        Direction::Backwards,
                        before_limit,
                    )
                    .await?
            } else {
                Vec::new()
            };
            let after = if after_limit > 0 {
                self.store
                    .room_events_in_range(
                        &room_id,
                        ev.stream_ordering,
                        None,
                        Direction::Forwards,
                        after_limit,
                    )
                    .await?
            } else {
                Vec::new()
            };
            let start = StreamToken(
                before
                    .last()
                    .map_or(ev.stream_ordering, |e| e.stream_ordering),
            );
            let end = StreamToken(
                after
                    .last()
                    .map_or(ev.stream_ordering, |e| e.stream_ordering),
            );
            // Without the ignored users, as in the results.
            let around = |events: Vec<StoredEvent>| {
                events
                    .into_iter()
                    .filter(|e| !sent_by_ignored(e, &ignored))
                    .collect()
            };
            let before = self
                .those_in_sight(user, around(before), &mut sight)
                .await?;
            let after = self.those_in_sight(user, around(after), &mut sight).await?;
            let mut profiles = Vec::new();
            if include_profile {
                let senders: BTreeSet<OwnedUserId> = std::iter::once(&ev)
                    .chain(before.iter())
                    .chain(after.iter())
                    .map(|e| e.pdu.sender().to_owned())
                    .collect();
                profiles = self.profiles_at(&ev, user, senders).await?;
            }
            results.push(SearchResult {
                event: ev,
                rank: hit.rank,
                before,
                after,
                start,
                end,
                profiles,
            });
        }
        // A full page has a next batch, as Synapse does and Complement expects (the next page may
        // then be empty); with the filters in the query every page but the last is full.
        let next_offset = (results.len() >= limit).then_some(req.offset + limit);
        Ok(SearchPage {
            results,
            count,
            highlights,
            next_offset,
        })
    }

    /// Of rooms that `user` left at these positions, what lies before that; where they were only
    /// invited, from the invitation on. Which of it they may see is still to be looked at.
    async fn parts_of_left_rooms(
        &self,
        user: &UserId,
        left: Vec<(OwnedRoomId, StreamOrdering)>,
    ) -> Result<Vec<(OwnedRoomId, RoomPart)>> {
        let ids: Vec<OwnedRoomId> = left.iter().map(|(room, _)| room.clone()).collect();
        let since = self.store.first_member_positions(user, &ids).await?;
        let joined = self.store.rooms_once_joined(user, &ids).await?;
        Ok(left
            .into_iter()
            .filter_map(|(id, last)| {
                let first = *since.get(&id)?;
                let part = RoomPart {
                    room: id.to_string(),
                    first: if joined.contains(&id) {
                        i64::MIN
                    } else {
                        first
                    },
                    last,
                };
                Some((id, part))
            })
            .collect())
    }

    /// The display names and avatars of these users in the room as it was at an event, as
    /// `viewer` is to see them.
    async fn profiles_at(
        &self,
        ev: &StoredEvent,
        viewer: &UserId,
        users: BTreeSet<OwnedUserId>,
    ) -> Result<Vec<Profile>> {
        let mut members = HashMap::new();
        if let Some(group) = ev.state_group {
            let keys: Vec<_> = users
                .iter()
                .map(|user| (StateEventType::RoomMember, user.to_string()))
                .collect();
            let state = self.store.state_at_group_filtered(group, &keys).await?;
            let ids: Vec<_> = state.into_iter().map(|entry| entry.event_id).collect();
            let found = self.store.get_events(&ids).await?;
            let found = self.erasure_copies(Viewer::User(viewer), found).await?;
            for member in found {
                if let Some(user) = member.pdu.state_key() {
                    members.insert(user.to_owned(), profile_of(&member));
                }
            }
        }
        Ok(users
            .into_iter()
            .map(|user| {
                let (name, avatar) = members.remove(user.as_str()).unwrap_or_default();
                (user, name, avatar)
            })
            .collect())
    }

    /// `search_events` over rooms of which some (`closed`) had a history visibility that can hide
    /// events from a member, or were left by `user`. The page, its offset and the count go by
    /// what `user` may see: a match that is left out must not show in any of them, or guessing at
    /// words would tell what was said. So the matches in those rooms are gone through first, the
    /// foremost in the order asked for, and of these rooms the search then has only the ones that
    /// `user` may see. The count takes in as many of them as this page can need.
    async fn search_in_sight(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
        closed: &[OwnedRoomId],
        page: SearchQuery<'_>,
        sight: &mut Sight,
    ) -> Result<(Vec<SearchHit>, usize)> {
        /// How many matches in the `closed` rooms are looked at for one page.
        const MOST_MATCHES: usize = 5000;
        const AT_ONCE: usize = 200;
        let mut query = SearchQuery {
            offset: 0,
            limit: AT_ONCE,
            counted: false,
            ..page.clone()
        };
        let mut seen: Vec<StreamOrdering> = Vec::new();
        // What comes after as many as this is not on the page, whatever the other rooms have. It
        // goes up in steps, so that all pages of a search with few of them have the same count.
        let enough = page.offset.saturating_add(page.limit).min(MOST_MATCHES);
        let enough = enough.next_multiple_of(AT_ONCE);
        while query.offset < MOST_MATCHES && seen.len() < enough {
            let matches = self.store.search_event_ids(closed, &query).await?;
            for ids in matches.chunks(AT_ONCE) {
                if seen.len() >= enough {
                    break;
                }
                let mut events = self.store.get_events(ids).await?;
                let place = |event: &StoredEvent| ids.iter().position(|id| id == event.event_id());
                events.sort_by_cached_key(place);
                for event in events {
                    if self.in_sight(&event, user, sight).await? {
                        seen.push(event.stream_ordering);
                    }
                }
            }
            if matches.len() < query.limit {
                break;
            }
            // Then the others at once: every search goes through all that match.
            query.offset += query.limit;
            query.limit = MOST_MATCHES - query.offset;
        }
        // How many more there are depends on what is between them that `user` may not see.
        seen.truncate(enough);
        let filter = SearchFilter {
            seen: Some(SeenEvents {
                rooms: closed.to_vec(),
                at: seen,
            }),
            ..page.filter.clone()
        };
        let page = SearchQuery {
            filter: &filter,
            ..page
        };
        Ok(self.store.search_events(rooms, &page).await?)
    }

    /// Display name and avatar from a user's current membership in a room.
    pub async fn member_profile(
        &self,
        room_id: &ruma::RoomId,
        user: &UserId,
    ) -> Result<(Option<String>, Option<String>)> {
        let Some(id) = self
            .store
            .current_state_event(
                room_id,
                &ruma::events::StateEventType::RoomMember,
                user.as_str(),
            )
            .await?
        else {
            return Ok((None, None));
        };
        let Some(ev) = self.store.get_event(&id).await? else {
            return Ok((None, None));
        };
        Ok(profile_of(&ev))
    }
}

/// The display name and avatar in a member event.
fn profile_of(ev: &StoredEvent) -> (Option<String>, Option<String>) {
    let content: serde_json::Value =
        serde_json::from_str(ev.pdu.content().get()).unwrap_or_default();
    let get = |k: &str| content.get(k).and_then(|v| v.as_str()).map(str::to_owned);
    (get("displayname"), get("avatar_url"))
}
