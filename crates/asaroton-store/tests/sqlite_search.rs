#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{
    ErasedSender, EventState, PersistEvent, RoomInfo, RoomPart, SearchFilter, SearchHit,
    SearchMode, SearchQuery, SeenEvents, sqlite::SqliteStore,
};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomId, RoomVersionId, UserId, events::TimelineEventType, room_id,
    server_name, user_id,
};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

struct Fixture {
    _dir: TempDir,
    store: SqliteStore,
    key: SigningKey,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempdir().unwrap();
        let store = SqliteStore::connect(&format!(
            "sqlite://{}",
            dir.path().join("search.db").display()
        ))
        .await
        .unwrap();
        store.set_search_plaintext(true);
        for id in [room_id!("!one:test"), room_id!("!two:test")] {
            store
                .create_room(&RoomInfo {
                    room_id: id.to_owned(),
                    room_version: RoomVersionId::V11,
                    creator: None,
                    is_public: false,
                    created_ts: 1,
                })
                .await
                .unwrap();
        }
        Self {
            _dir: dir,
            store,
            key: SigningKey::generate("k1").unwrap(),
        }
    }

    async fn write(
        &self,
        room: &RoomId,
        user: &UserId,
        ts: u32,
        kind: TimelineEventType,
        content: Value,
    ) {
        let state = kind == TimelineEventType::RoomTopic;
        let mut builder = PduBuilder::new(user.to_owned(), kind)
            .room_id(room.to_owned())
            .origin_server_ts(MilliSecondsSinceUnixEpoch(ts.into()))
            .content(&content)
            .unwrap();
        if state {
            builder = builder.state_key("");
        }
        let pdu = builder
            .build(
                &room_version::rules(&RoomVersionId::V11).unwrap(),
                &self.key,
                server_name!("test"),
            )
            .unwrap();
        self.store
            .persist_event(PersistEvent {
                pdu,
                state: EventState::New {
                    prev: None,
                    delta: vec![],
                },
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
                current_state_delta: None,
                forward_extremities: None,
            })
            .await
            .unwrap();
    }

    async fn search(&self, query: &SearchQuery<'_>) -> (Vec<SearchHit>, usize) {
        self.store
            .search_events(&[room_id!("!one:test").to_owned()], query)
            .await
            .unwrap()
    }
}

fn timestamps(hits: &[SearchHit]) -> Vec<u64> {
    hits.iter()
        .map(|h| u64::from(h.event.pdu.origin_server_ts().0))
        .collect()
}

#[tokio::test]
async fn literal_terms_phrases_exclusions_rank_and_paging() {
    let f = Fixture::new().await;
    let room = room_id!("!one:test");
    let alice = user_id!("@alice:test");
    for (ts, body) in [
        (1, "red fox running running"),
        (2, "blue fox jumps"),
        (3, "quieter red fox"),
        (4, "runner ate a sandwich"),
        (5, "Café costs 10%_ today"),
    ] {
        f.write(
            room,
            alice,
            ts,
            TimelineEventType::RoomMessage,
            json!({"msgtype":"m.text","body":body}),
        )
        .await;
    }
    f.write(
        room_id!("!two:test"),
        alice,
        6,
        TimelineEventType::RoomMessage,
        json!({"body":"fox"}),
    )
    .await;
    let filter = SearchFilter::default();
    let base = SearchQuery {
        term: "run",
        mode: SearchMode::Word,
        min_length: 3,
        order_recent: false,
        offset: 0,
        limit: 10,
        counted: true,
        filter: &filter,
    };
    let (hits, count) = f.search(&base).await;
    assert_eq!(count, 1);
    assert_eq!(timestamps(&hits), [1]);
    assert!(hits[0].rank > 0.0);
    for (term, expected) in [
        ("\"red fox\" -running OR jumps", vec![3, 2]),
        ("-fox", vec![5, 4]),
        ("-fox OR running", vec![5, 4, 1]),
        ("the and", vec![]),
        ("fox OR", vec![3, 2, 1]),
        ("f*:(", vec![]),
    ] {
        let (hits, count) = f
            .search(&SearchQuery {
                term,
                order_recent: true,
                ..base
            })
            .await;
        assert_eq!(count, expected.len(), "{term}");
        assert_eq!(timestamps(&hits), expected, "{term}");
    }
    let page = SearchQuery {
        term: "fox",
        order_recent: true,
        offset: 1,
        limit: 1,
        ..base
    };
    let (hits, count) = f.search(&page).await;
    assert_eq!((timestamps(&hits), count), (vec![2], 3));
    let (hits, count) = f.search(&SearchQuery { offset: 99, ..page }).await;
    assert!(hits.is_empty());
    assert_eq!(count, 3);
    for term in ["aFÉ", "10%_", "\"Café costs\""] {
        let (hits, count) = f
            .search(&SearchQuery {
                term,
                mode: SearchMode::Substring,
                ..base
            })
            .await;
        assert_eq!((timestamps(&hits), count), (vec![5], 1), "{term}");
    }
    let (hits, count) = f
        .search(&SearchQuery {
            term: "run",
            mode: SearchMode::Both,
            ..base
        })
        .await;
    assert_eq!((timestamps(&hits), count), (vec![1, 4], 2));
    assert_eq!(hits[1].rank, 0.0);
}

#[tokio::test]
async fn room_sender_content_and_closed_time_filters_precede_count_and_limit() {
    let f = Fixture::new().await;
    let room = room_id!("!one:test");
    let alice = user_id!("@alice:test");
    let bob = user_id!("@bob:test");
    f.write(
        room,
        alice,
        10,
        TimelineEventType::RoomMessage,
        json!({"body":"search https://site.test","msgtype":"m.image","url":null}),
    )
    .await;
    f.write(
        room,
        bob,
        11,
        TimelineEventType::RoomMessage,
        json!({"body":"search hello","msgtype":"m.text"}),
    )
    .await;
    f.write(
        room,
        bob,
        12,
        TimelineEventType::RoomTopic,
        json!({"topic":"search topic"}),
    )
    .await;
    f.write(
        room,
        alice,
        13,
        TimelineEventType::RoomMessage,
        json!({"body":"original", "msgtype":"m.text",
        "m.relates_to":{"rel_type":"m.replace","event_id":"$target"},
        "m.new_content":{"body":"search www.site.test","msgtype":"m.video","url":"nested"}}),
    )
    .await;
    f.write(
        room,
        alice,
        14,
        TimelineEventType::RoomMessage,
        json!({"body":"search mail@www.site.test","msgtype":"m.text"}),
    )
    .await;
    let erased = |at| ErasedSender {
        room: room.to_string(),
        sender: bob.to_string(),
        at,
        ts: at,
    };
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
    let filter = SearchFilter::default();
    let base = SearchQuery {
        term: "",
        mode: SearchMode::Word,
        min_length: 3,
        order_recent: false,
        offset: 0,
        limit: 20,
        counted: true,
        filter: &filter,
    };
    for (filter, expected) in [
        (
            SearchFilter {
                senders: Some(vec![alice.to_string()]),
                not_types: vec!["m.room.topic".into()],
                after: Some(10),
                before: Some(14),
                ..Default::default()
            },
            vec![13, 10],
        ),
        (
            SearchFilter {
                ignored: vec![bob.to_string()],
                ..Default::default()
            },
            vec![14, 13, 12, 10],
        ),
        (
            SearchFilter {
                erased: vec![erased(i64::MAX)],
                ..Default::default()
            },
            vec![14, 13, 10],
        ),
        // Only what was sent before the erasure is left out.
        (
            SearchFilter {
                erased: vec![erased(2)],
                ..Default::default()
            },
            vec![14, 13, 12, 10],
        ),
        // Of this room only a part, of another none of this one's business.
        (
            SearchFilter {
                parts: vec![part(room, 2, 4), part(room_id!("!elsewhere:test"), 0, 0)],
                ..Default::default()
            },
            vec![13, 12, 11],
        ),
        // Of this room only these events; what another one would have is not asked.
        (
            SearchFilter {
                seen: seen(room, vec![2, 4]),
                ..Default::default()
            },
            vec![13, 11],
        ),
        (
            SearchFilter {
                seen: seen(room, vec![]),
                ..Default::default()
            },
            vec![],
        ),
        (
            SearchFilter {
                seen: seen(room_id!("!elsewhere:test"), vec![]),
                ..Default::default()
            },
            vec![14, 13, 12, 11, 10],
        ),
        (
            SearchFilter {
                key_types: Some(vec!["m.room.topic".into()]),
                not_senders: vec![alice.to_string()],
                ..Default::default()
            },
            vec![12],
        ),
        (
            SearchFilter {
                types: Some(vec![]),
                ..Default::default()
            },
            vec![],
        ),
        (
            SearchFilter {
                contains_url: Some(true),
                ..Default::default()
            },
            vec![10],
        ),
        (
            SearchFilter {
                contains_url: Some(false),
                contains_link: Some(true),
                msgtypes: Some(vec!["m.video".into()]),
                ..Default::default()
            },
            vec![13],
        ),
        (
            SearchFilter {
                contains_link: Some(false),
                ..Default::default()
            },
            vec![14, 12, 11],
        ),
    ] {
        let (hits, count) = f
            .search(&SearchQuery {
                filter: &filter,
                ..base
            })
            .await;
        assert_eq!(
            (timestamps(&hits), count),
            (expected.clone(), expected.len()),
            "{filter:?}"
        );
    }
}
