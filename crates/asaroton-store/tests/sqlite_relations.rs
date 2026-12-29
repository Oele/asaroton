//! Relation summaries for events written before and after the index migration.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    Direction::{Backwards, Forwards},
    RoomStore, StoredEvent, ThreadSummary,
    sqlite::{MIGRATOR, SqliteStore},
};
use ruma::{event_id, room_id, user_id};
use sqlx::{Connection, SqliteConnection};

#[tokio::test]
async fn upgrade_indexes_existing_relations_and_tracks_verdicts_and_purges() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("relations.db").display()
    );
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    MIGRATOR.run_to(9, &mut conn).await.unwrap();
    sqlx::raw_sql("
        INSERT INTO rooms (room_id, room_version, created_ts) VALUES ('!a:x','10',0),('!b:x','10',0);
        WITH fixture (ordering, id, room, kind, target, rejected, soft_failed, original) AS (VALUES
            (1, '$one',     '!a:x', 'm.annotation', '$root',   0, 0, NULL),
            (2, '$two',     '!a:x', 'm.replace',    '$root',   1, 0, NULL),
            (3, '$three',   '!a:x', 'm.replace',    '$root',   0, 1, NULL),
            (4, '$four',    '!a:x', 'm.replace',    '$root',   0, 0, '{}'),
            (5, '$other',   '!b:x', 'm.thread',     '$second', 0, 0, NULL),
            (6, '$invalid', '!a:x', 42,             '$root',   0, 0, NULL),
            (7, '$nul',     '!a:x', 'bad'||char(0), '$root',   0, 0, NULL)
        )
        INSERT INTO events (stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,depth,json,
                            received_ts,rejected,soft_failed,original_json)
        SELECT ordering, id, room, 'm.reaction', '@bob:x', 100, 1,
               json_object('content', json_object('m.relates_to', json_object('rel_type',kind,'event_id',target))),
               101, rejected, soft_failed, original
        FROM fixture
    ").execute(&mut conn).await.unwrap();

    let db = SqliteStore::connect(&url).await.unwrap();
    let root = event_id!("$root");
    let other = event_id!("$second");
    let both = db
        .relation_summaries(&[root.to_owned(), other.to_owned(), root.to_owned()])
        .await
        .unwrap();
    assert_eq!(both.len(), 2);
    assert_eq!(both[root].len(), 1);
    assert_eq!(both[root][0].event_id, event_id!("$one"));
    assert_eq!(both[root][0].rel_type, "m.annotation");
    assert_eq!(both[other][0].stream_ordering, 5);

    assert_eq!(
        db.clear_rejected(&[event_id!("$two").to_owned()])
            .await
            .unwrap(),
        (1, true)
    );
    let rows = db.relation_summary(root).await.unwrap();
    assert_eq!(
        rows.iter().map(|r| r.stream_ordering).collect::<Vec<_>>(),
        [1, 2]
    );
    db.purge_room(room_id!("!a:x")).await.unwrap();
    assert!(db.relation_summary(root).await.unwrap().is_empty());
    assert_eq!(db.relation_summary(other).await.unwrap().len(), 1);
}

async fn paged_fixture() -> (tempfile::TempDir, SqliteStore) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("pages.db").display());
    let store = SqliteStore::connect(&url).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("
        INSERT INTO rooms (room_id, room_version, created_ts) VALUES ('!a:x','10',0),('!b:x','10',0);
        WITH fixture (pos, id, room, sender, target, kind, verdict) AS (VALUES
            ( 1,'$one',     '!a:x','@alice:x', NULL,       NULL,           ''),
            ( 2,'$two',     '!a:x','@dave:x',  NULL,       NULL,           'redacted'),
            ( 3,'$foreign', '!b:x','@molly:x', NULL,       NULL,           ''),
            ( 4,'$reply',   '!a:x','@bob:x',   '$one',     'm.thread',     ''),
            ( 5,'$react',   '!a:x','@carol:x', '$reply',   'm.annotation', ''),
            ( 6,'$depth3',  '!a:x','@carol:x', '$react',   'm.annotation', ''),
            ( 7,'$depth4',  '!a:x','@carol:x', '$depth3',  'm.annotation', ''),
            ( 8,'$cross',   '!b:x','@frank:x', '$one',     'm.thread',     ''),
            ( 9,'$bridge',  '!a:x','@eve:x',   '$cross',   'm.thread',     ''),
            (10,'$edit',    '!a:x','@alice:x', '$one',     'm.replace',    ''),
            (11,'$reply2',  '!a:x','@dave:x',  '$two',     'm.thread',     ''),
            (12,'$reply3',  '!a:x','@carol:x', '$one',     'm.thread',     ''),
            (13,'$removed', '!a:x','@ghost:x', '$one',     'm.thread',     'redacted'),
            (14,'$rejected','!a:x','@ghost:x', '$one',     'm.thread',     'rejected'),
            (15,'$soft',    '!a:x','@ghost:x', '$one',     'm.thread',     'soft'),
            (16,'$local',   '!a:x','@eve:x',   '$foreign', 'm.thread',     ''),
            (17,'$hidden',  '!a:x','@bob:x',   '$removed', 'm.annotation', ''),
            (18,'$orphan',  '!a:x','@eve:x',   '$unknown', 'm.thread',     ''),
            (19,'$badroot', '!a:x','@bob:x',   NULL,       NULL,           'rejected'),
            (20,'$badreply','!a:x','@carol:x', '$badroot', 'm.thread',     '')
        ), typed AS (
            SELECT *, CASE WHEN kind = 'm.annotation' THEN 'm.reaction' ELSE 'm.room.message' END AS ty
            FROM fixture
        )
        INSERT INTO events (stream_ordering,event_id,room_id,event_type,sender,origin_server_ts,
                            depth,json,received_ts,rejected,soft_failed,original_json)
        SELECT pos, id, room, ty, sender, pos, 1, json_object(
            'type', ty, 'sender', sender, 'room_id', room, 'origin_server_ts', pos, 'depth', 1,
            'auth_events', json_array(), 'prev_events', json_array(), 'content', json_object(
                'm.relates_to', json_object('rel_type',kind,'event_id',target)
            )
        ), pos, verdict = 'rejected', verdict = 'soft', CASE WHEN verdict = 'redacted' THEN '{}' END
        FROM typed"
    ).execute(&mut conn).await.unwrap();
    (dir, store)
}

fn positions(rows: Vec<StoredEvent>) -> Vec<i64> {
    rows.into_iter()
        .map(|event| event.stream_ordering)
        .collect()
}

#[tokio::test]
async fn relations_page_visible_results_and_bound_each_step_to_the_room() {
    let (_dir, store) = paged_fixture().await;
    let room = room_id!("!a:x");
    let root = event_id!("$one");
    let page = |rel, ty, recurse, from, to, dir, limit| {
        store.relations(room, root, rel, ty, recurse, from, to, dir, limit)
    };
    assert_eq!(
        positions(
            page(None, None, false, None, None, Forwards, 10)
                .await
                .unwrap()
        ),
        [4, 10, 12]
    );
    assert_eq!(
        positions(
            page(None, None, true, None, None, Forwards, 10)
                .await
                .unwrap()
        ),
        [4, 5, 6, 10, 12]
    );
    assert_eq!(
        positions(
            page(None, None, true, Some(12), Some(5), Backwards, 2)
                .await
                .unwrap()
        ),
        [10, 6]
    );
    assert_eq!(
        positions(
            page(None, None, true, Some(6), Some(5), Backwards, 2)
                .await
                .unwrap()
        ),
        [5]
    );
    assert_eq!(
        positions(
            page(
                Some("m.annotation"),
                Some("m.reaction"),
                true,
                Some(4),
                Some(6),
                Forwards,
                2
            )
            .await
            .unwrap()
        ),
        [5, 6]
    );
    assert!(
        page(
            Some("m.thread"),
            Some("m.reaction"),
            true,
            None,
            None,
            Forwards,
            10
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert!(
        store
            .relations(
                room,
                event_id!("$foreign"),
                None,
                None,
                false,
                None,
                None,
                Forwards,
                10
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .relation_summary(root)
            .await
            .unwrap()
            .iter()
            .map(|r| r.stream_ordering)
            .collect::<Vec<_>>(),
        [4, 10, 12]
    );
}

fn thread_positions(rows: Vec<ThreadSummary>) -> Vec<(i64, i64)> {
    rows.into_iter()
        .map(|t| (t.root.stream_ordering, t.latest_stream_ordering))
        .collect()
}

#[tokio::test]
async fn threads_use_latest_visible_activity_and_any_participation_in_the_same_room() {
    let (_dir, store) = paged_fixture().await;
    let room = room_id!("!a:x");
    let page = |participant, before, limit| store.threads(room, participant, before, limit);
    assert_eq!(
        thread_positions(page(None, None, 10).await.unwrap()),
        [(1, 12), (2, 11)]
    );
    assert_eq!(
        thread_positions(page(None, None, 1).await.unwrap()),
        [(1, 12)]
    );
    let second = page(None, Some(12), 1).await.unwrap();
    assert_eq!(second.len(), 1);
    assert!(second[0].root.redacted);
    assert_eq!(thread_positions(second), [(2, 11)]);
    assert!(page(None, Some(11), 1).await.unwrap().is_empty());
    for participant in [
        user_id!("@alice:x"),
        user_id!("@bob:x"),
        user_id!("@carol:x"),
    ] {
        assert_eq!(
            thread_positions(page(Some(participant), None, 10).await.unwrap()),
            [(1, 12)]
        );
    }
    for absent in [
        user_id!("@ghost:x"),
        user_id!("@eve:x"),
        user_id!("@frank:x"),
    ] {
        assert!(page(Some(absent), None, 10).await.unwrap().is_empty());
    }
    assert!(
        store
            .threads(room_id!("!b:x"), None, None, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[path = "fixtures/placed_outlier.rs"]
mod placed_outlier;

#[tokio::test]
async fn an_event_that_gets_its_place_later_is_found_there() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("placed.db").display());
    placed_outlier::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
