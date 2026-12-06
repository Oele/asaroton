//! Relation summaries for events written before and after the index migration.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    RoomStore,
    sqlite::{MIGRATOR, SqliteStore},
};
use ruma::{event_id, room_id};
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
        1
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
