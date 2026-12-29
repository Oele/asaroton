use super::fixture::{alice, bob, id, legacy_pdu, main_room, other_room};
use crate::mysql::MySqlStore;
use crate::{
    ErasedSender, EventStore, RoomPart, SearchFilter, SearchMode, SearchQuery, SeenEvents,
};
use ruma::{OwnedRoomId, RoomId};

pub(super) fn word<'a>(term: &'a str, filter: &'a SearchFilter) -> SearchQuery<'a> {
    SearchQuery {
        term,
        filter,
        mode: SearchMode::Word,
        min_length: 3,
        order_recent: true,
        offset: 0,
        limit: 30,
        counted: true,
    }
}

pub(super) async fn search(
    events: &dyn EventStore,
    rooms: &[OwnedRoomId],
    query: &SearchQuery<'_>,
) -> (Vec<u64>, usize) {
    let (hits, count) = events.search_events(rooms, query).await.unwrap();
    let times = hits
        .into_iter()
        .map(|h| u64::from(h.event.pdu.origin_server_ts().0))
        .collect();
    (times, count)
}

async fn check_matches(events: &dyn EventStore) {
    let room = main_room().to_owned();
    let rooms = [room.clone(), room];
    let filter = SearchFilter::default();
    let base = word("fox", &filter);
    for (term, expected) in [
        ("fox", vec![12, 11, 10]),
        ("\"red fox\" -running OR jumps", vec![12, 11]),
        ("run", vec![10]),
        ("the and", vec![]),
        ("fox OR", vec![12, 11, 10]),
        ("search", vec![18, 14]),
        ("unrelatedneedle", vec![]),
        (
            "redactedmarker OR softmarker OR rejectedmarker OR purgedmarker OR roompurgedmarker",
            vec![],
        ),
        (
            "movedmarker OR reacceptedmarker OR unretainedmarker",
            vec![30, 24, 21],
        ),
    ] {
        let q = SearchQuery { term, ..base };
        assert_eq!(
            search(events, &rooms, &q).await,
            (expected.clone(), expected.len()),
            "{term}"
        );
    }
    let narrow = SearchFilter {
        after: Some(10),
        before: Some(14),
        ..SearchFilter::default()
    };
    assert_eq!(
        search(events, &rooms, &word("-fox", &narrow)).await,
        (vec![13], 1)
    );
    assert_eq!(
        search(events, &rooms, &word("-fox OR running", &narrow)).await,
        (vec![13, 10], 2)
    );
    let recent = SearchQuery {
        offset: 1,
        limit: 1,
        ..base
    };
    assert_eq!(search(events, &rooms, &recent).await, (vec![11], 3));
    assert_eq!(
        search(
            events,
            &rooms,
            &SearchQuery {
                offset: 99,
                ..recent
            }
        )
        .await,
        (vec![], 3)
    );
    assert_eq!(
        search(events, &rooms, &SearchQuery { limit: 0, ..recent }).await,
        (vec![], 3)
    );
    assert_eq!(search(events, &[], &base).await, (vec![], 0));
    assert_eq!(
        search(events, &[other_room().to_owned()], &base).await,
        (vec![17], 1)
    );
    for (term, expected) in [
        ("fo", vec![]),
        ("aFÉ", vec![13]),
        ("10%_", vec![13]),
        ("dwoo", vec![2]),
        ("retainedmark", vec![]),
    ] {
        let q = SearchQuery {
            term,
            mode: SearchMode::Substring,
            ..base
        };
        assert_eq!(
            search(events, &rooms, &q).await,
            (expected.clone(), expected.len()),
            "{term}"
        );
    }
    let both = SearchQuery {
        term: "run",
        mode: SearchMode::Both,
        order_recent: false,
        ..base
    };
    let (hits, count) = events.search_events(&rooms, &both).await.unwrap();
    assert_eq!(count, 2);
    assert_eq!(
        hits.iter()
            .map(|h| h.event.event_id().to_owned())
            .collect::<Vec<_>>(),
        [id(10), id(13)]
    );
    assert!(hits[0].rank > hits[1].rank);
    assert!(hits[1].rank.abs() < f64::EPSILON);
    let (legacy, count) = events
        .search_events(&rooms, &word("redwood", &filter))
        .await
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(legacy[0].event.pdu.raw(), legacy_pdu().raw());
}

async fn check_filters(events: &dyn EventStore) {
    let rooms = [main_room().to_owned()];
    let erased = |room: &RoomId, at| ErasedSender {
        room: room.to_string(),
        sender: bob().to_string(),
        at,
        ts: at,
    };
    let second = events.get_event(&id(11)).await.unwrap().unwrap();
    let second = second.stream_ordering;
    let fourth = events.get_event(&id(13)).await.unwrap().unwrap();
    let fourth = fourth.stream_ordering;
    let part = |room: &RoomId, first, last| RoomPart {
        room: room.to_string(),
        first,
        last,
    };
    let seen = |room: &RoomId, at| {
        Some(SeenEvents {
            rooms: vec![room.to_owned()],
            at,
        })
    };
    let bounded = SearchFilter {
        after: Some(10),
        before: Some(17),
        ..Default::default()
    };
    for (filter, expected) in [
        (
            SearchFilter {
                senders: Some(vec![alice().to_string()]),
                not_types: vec!["m.room.topic".into()],
                ..bounded.clone()
            },
            vec![16, 15, 12, 10],
        ),
        (
            SearchFilter {
                senders: Some(vec!["@ALICE:test".into()]),
                ..bounded.clone()
            },
            vec![],
        ),
        (
            SearchFilter {
                ignored: vec![bob().to_string()],
                ..bounded.clone()
            },
            vec![16, 15, 14, 12, 10],
        ),
        (
            SearchFilter {
                erased: vec![erased(main_room(), i64::MAX)],
                ..bounded.clone()
            },
            vec![16, 15, 12, 10],
        ),
        // Only what was sent before the erasure is left out.
        (
            SearchFilter {
                erased: vec![erased(main_room(), second)],
                ..bounded.clone()
            },
            vec![16, 15, 14, 13, 12, 10],
        ),
        (
            SearchFilter {
                erased: vec![erased(other_room(), i64::MAX)],
                ..bounded.clone()
            },
            vec![16, 15, 14, 13, 12, 11, 10],
        ),
        (
            SearchFilter {
                parts: vec![part(main_room(), second, fourth), part(other_room(), 0, 0)],
                ..bounded.clone()
            },
            vec![13, 12, 11],
        ),
        // Of this room only these events; what another one would have is not asked.
        (
            SearchFilter {
                seen: seen(main_room(), vec![second, fourth]),
                ..bounded.clone()
            },
            vec![13, 11],
        ),
        (
            SearchFilter {
                seen: seen(other_room(), vec![]),
                ..bounded.clone()
            },
            vec![16, 15, 14, 13, 12, 11, 10],
        ),
        (
            SearchFilter {
                key_types: Some(vec!["m.room.topic".into()]),
                not_senders: vec![alice().to_string()],
                ..bounded.clone()
            },
            vec![14],
        ),
        (
            SearchFilter {
                contains_url: Some(true),
                ..bounded.clone()
            },
            vec![16],
        ),
        (
            SearchFilter {
                contains_url: Some(false),
                contains_link: Some(true),
                msgtypes: Some(vec!["m.video".into()]),
                ..bounded.clone()
            },
            vec![15],
        ),
        (
            SearchFilter {
                types: Some(vec![]),
                ..bounded.clone()
            },
            vec![],
        ),
        (
            SearchFilter {
                contains_link: Some(false),
                ..bounded
            },
            vec![14, 13, 12, 11, 10],
        ),
    ] {
        assert_eq!(
            search(events, &rooms, &word("", &filter)).await,
            (expected.clone(), expected.len()),
            "{filter:?}"
        );
        let foxes: Vec<_> = expected.into_iter().filter(|ts| *ts <= 12).collect();
        assert_eq!(
            search(events, &rooms, &word("fox", &filter)).await,
            (foxes.clone(), foxes.len()),
            "fox, {filter:?}"
        );
    }
}

/// How many rows a search reads, on the only connection of the pool.
async fn rows_read(db: &MySqlStore, term: &str) -> i64 {
    let read = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT CAST(SUM(variable_value) AS SIGNED) FROM performance_schema.session_status
              WHERE variable_name LIKE 'Handler_read%'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap()
    };
    let before = read().await;
    let none = read().await - before;
    let filter = SearchFilter::default();
    search(db, &[main_room().to_owned()], &word(term, &filter)).await;
    read().await - before - 2 * none
}

pub(super) async fn check(db: &MySqlStore) {
    let events: &dyn EventStore = db;
    check_matches(events).await;
    check_filters(events).await;
    // A word is looked up in the index of words. Only for what does not have a word every message
    // of the room is read (tracker #654).
    let (one, all) = (
        rows_read(db, "nowhere").await,
        rows_read(db, "-nowhere").await,
    );
    assert!(one * 3 < all, "{one} rows of {all}");
    let (hits, count) = events
        .search_events(
            &[main_room().to_owned()],
            &word("fox", &SearchFilter::default()),
        )
        .await
        .unwrap();
    assert_eq!(count, 3);
    assert_eq!(
        hits.iter()
            .map(|h| h.event.event_id().to_owned())
            .collect::<Vec<_>>(),
        [id(12), id(11), id(10)]
    );
    // Purges must remove the physical documents and their positions too.
    let orphans:i64=sqlx::query_scalar("SELECT COUNT(*) FROM event_search_terms t LEFT JOIN event_search s ON s.event_pk=t.event_pk WHERE s.event_pk IS NULL")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(orphans, 0);
    let hidden:i64=sqlx::query_scalar("SELECT COUNT(*) FROM event_search s JOIN events e ON e.id=s.event_pk WHERE e.rejected OR e.soft_failed OR e.original_json IS NOT NULL")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(hidden, 0);
}
