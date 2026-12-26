//! `/search`: full-text search over room events.

use std::collections::BTreeSet;

use asaroton_store::{Direction, SearchFilter, SearchHit, StoredEvent};
use ruma::{OwnedRoomId, OwnedUserId, UserId};

use super::timeline::{Sight, StreamToken, sent_by_ignored};
use crate::{Result, Services};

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

/// One hit with its context.
#[derive(Debug)]
pub struct SearchResult {
    pub event: StoredEvent,
    pub rank: f64,
    pub before: Vec<StoredEvent>,
    pub after: Vec<StoredEvent>,
    pub start: StreamToken,
    pub end: StreamToken,
    /// `(user, displayname, avatar_url)` for senders in the result and context.
    pub profiles: Vec<(OwnedUserId, Option<String>, Option<String>)>,
}

/// A page of results.
#[derive(Debug)]
pub struct SearchPage {
    pub results: Vec<SearchResult>,
    pub count: usize,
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
        let _place_of_user = self.searches.of_user(user).await?;
        let _place = self.searches.common().await?;
        let joined = self.store.rooms_for_user(user, "join").await?;
        let rooms: Vec<OwnedRoomId> = joined
            .into_iter()
            .filter(|r| req.rooms.as_ref().is_none_or(|allow| allow.contains(r)))
            .filter(|r| !req.not_rooms.contains(r))
            .collect();
        let limit = req.limit.clamp(1, 100);
        let mut filter = req.filter;
        let ignored = self.ignored_users(user).await?;
        filter.ignored = ignored.iter().map(ToString::to_string).collect();
        filter.erased = self
            .erased_out_of_search(user, &rooms)
            .await?
            .into_iter()
            .map(|(room, sender)| (room.to_string(), sender.to_string()))
            .collect();
        let query = asaroton_store::SearchQuery {
            term: &req.term,
            mode: self.config.search.mode,
            min_length: self.config.search.min_length,
            order_recent: req.order_recent,
            offset: req.offset,
            limit,
            filter: &filter,
        };
        let mut sight = Sight::default();
        let closed = self.store.rooms_once_closed(&rooms).await?;
        let (hits, count) = if closed.is_empty() {
            self.store.search_events(&rooms, &query).await?
        } else {
            self.search_in_sight(user, &rooms, &closed, query, &mut sight)
                .await?
        };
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
                for s in senders {
                    let (name, avatar) = self.member_profile(&room_id, &s).await?;
                    profiles.push((s, name, avatar));
                }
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
            next_offset,
        })
    }

    /// `search_events` over rooms of which some had a history visibility that can hide events
    /// from a member. The page, its offset and the count go by what `user` may see: a match
    /// that is left out must not show in any of them, or guessing at words would tell what was
    /// said. The count takes in all results from the other rooms, and of the `closed` ones
    /// those on this page.
    async fn search_in_sight(
        &self,
        user: &UserId,
        rooms: &[OwnedRoomId],
        closed: &[OwnedRoomId],
        page: asaroton_store::SearchQuery<'_>,
        sight: &mut Sight,
    ) -> Result<(Vec<SearchHit>, usize)> {
        /// How many matches are looked at for one page.
        const MOST_MATCHES: usize = 5000;
        const AT_ONCE: usize = 100;
        let open: Vec<OwnedRoomId> = rooms
            .iter()
            .filter(|room| !closed.contains(room))
            .cloned()
            .collect();
        let mut query = page.clone();
        query.offset = 0;
        query.limit = 1;
        let (_, in_open_rooms) = self.store.search_events(&open, &query).await?;
        query.limit = AT_ONCE;
        let mut to_skip = page.offset;
        let mut hits: Vec<SearchHit> = Vec::new();
        'matches: while query.offset < MOST_MATCHES {
            let (matches, _) = self.store.search_events(rooms, &query).await?;
            let last = matches.len() < AT_ONCE;
            query.offset += matches.len();
            for hit in matches {
                if !self.in_sight(&hit.event, user, sight).await? {
                    continue;
                }
                if to_skip > 0 {
                    to_skip -= 1;
                    continue;
                }
                hits.push(hit);
                if hits.len() == page.limit {
                    break 'matches;
                }
            }
            if last {
                break;
            }
        }
        let in_closed_rooms = hits
            .iter()
            .filter(|hit| closed.iter().any(|room| room == hit.event.pdu.room_id()))
            .count();
        Ok((hits, in_open_rooms + in_closed_rooms))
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
        let content: serde_json::Value =
            serde_json::from_str(ev.pdu.content().get()).unwrap_or_default();
        let get = |k: &str| content.get(k).and_then(|v| v.as_str()).map(str::to_owned);
        Ok((get("displayname"), get("avatar_url")))
    }
}
