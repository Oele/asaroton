use asaroton_core::{SigningKey, canonical, room_version};
use ruma::{RoomVersionId, server_name};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, MySqlConnection};

use super::Document;
use crate::mysql::{MIGRATOR, MySqlStore, migrations::CREATE_HISTORY, tests::read_only_store};

#[test]
fn deeply_nested_unrelated_fields_and_null_url_keep_the_shown_edit_filters() {
    let deep = format!("{}true{}", "[".repeat(300), "]".repeat(300));
    let event = format!(
        r#"{{"outer":{deep},"content":{{"body":"index outside","msgtype":"m.text","url":null,
        "outer":{deep},"m.relates_to":{{"deep":{deep},"rel_type":"m.replace"}},
        "m.new_content":{{"deep":{deep},"msgtype":"m.notice","body":"see www.example.org"}}}}}}"#
    );
    let doc = Document::parse(b"m.room.message", &event).unwrap().unwrap();
    assert_eq!(doc.text, "index outside");
    assert_eq!(doc.msgtype.as_deref(), Some("m.notice"));
    assert!(doc.has_url && doc.has_link);
}

const RAW_BODY: &str = "CaFÉ\0 walking 雪 the walking";
const CLEAN_BODY: &str = "CaFÉ walking 雪 the walking";

fn signed(id: &str, content: &Value) -> String {
    let mut raw = canonical::from_json_value(json!({
        "event_id":id, "sender":"@a:test", "room_id":"!index:test", "type":"m.room.message",
        "content":content,"origin":"test","origin_server_ts":123,"depth":1,"prev_events":[],"auth_events":[]
    })).unwrap();
    let rules = room_version::rules(&RoomVersionId::V1).unwrap();
    SigningKey::from_seed(&[0x35; 32], "searchindex")
        .unwrap()
        .hash_and_sign_event(server_name!("test"), &mut raw, &rules)
        .unwrap();
    canonical::to_string(&raw)
}

async fn legacy(conn: &mut MySqlConnection) {
    conn.execute(CREATE_HISTORY).await.unwrap();
    for m in MIGRATOR.iter().take_while(|m| m.version <= 15) {
        conn.execute(m.sql.clone()).await.unwrap();
        sqlx::query("INSERT INTO asaroton_mysql_migrations (version,checksum,description,success) VALUES (?,?,?,TRUE)")
            .bind(m.version).bind(m.checksum.as_ref()).bind(m.description.as_ref())
            .execute(&mut *conn).await.unwrap();
    }
    let room = sqlx::query(
        "INSERT INTO rooms (room_id,room_version,created_ts) VALUES ('!index:test','1',1)",
    )
    .execute(&mut *conn)
    .await
    .unwrap()
    .last_insert_id();
    for (pos, id, data) in [
        (
            1,
            "$invalid:test",
            signed("$invalid:test", &json!({"body":5})),
        ),
        (
            2,
            "$words:test",
            signed(
                "$words:test",
                &json!({"body":RAW_BODY,"msgtype":"m.text","url":null}),
            ),
        ),
        (
            3,
            "$empty:test",
            signed("$empty:test", &json!({"body":"","msgtype":"m.notice"})),
        ),
        (4, "$corrupt:test", "{".to_owned()),
    ] {
        sqlx::query("INSERT INTO events
            (room_pk,event_id,stream_ordering,event_type,sender,origin_server_ts,depth,topo,received_ts,json,outlier)
            VALUES (?,?,?,'m.room.message','@a:test',123,1,1,124,?,TRUE)")
            .bind(room).bind(id.as_bytes()).bind(pos).bind(data).execute(&mut *conn).await.unwrap();
    }
    sqlx::query("UPDATE sync_stream_positions SET position=4 WHERE name='events'")
        .execute(conn)
        .await
        .unwrap();
}

async fn check_digests(store: &MySqlStore) {
    let columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT column_name,column_type FROM information_schema.columns WHERE table_schema=DATABASE()
         AND table_name='event_search_terms' ORDER BY ordinal_position",
    ).fetch_all(&store.pool).await.unwrap();
    assert_eq!(
        columns,
        [
            ("event_pk".into(), "bigint".into()),
            ("position".into(), "bigint".into()),
            ("term_hash".into(), "binary(32)".into())
        ]
    );
    // Derive the expected hashes in MySQL independently from the Rust tokenizer.
    // Unicode UTF-8 bytes, repeated terms and a stopword occupy distinct exact positions.
    let actual: Vec<i64> = sqlx::query_scalar(
        "SELECT t.position FROM event_search_terms t JOIN events e ON e.id=t.event_pk
         WHERE e.event_id='$words:test' AND t.term_hash=UNHEX(SHA2(CASE t.position
             WHEN 0 THEN _binary'cafe' WHEN 1 THEN _binary'walk' WHEN 2 THEN X'E99BAA'
             WHEN 3 THEN _binary'the' WHEN 4 THEN _binary'walk' END,256)) ORDER BY t.position",
    )
    .fetch_all(&store.pool)
    .await
    .unwrap();
    assert_eq!(actual, [0, 1, 2, 3, 4]);
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM event_search),(SELECT COUNT(*) FROM event_search_terms)",
    )
    .fetch_one(&store.pool)
    .await
    .unwrap();
    assert_eq!(counts, (2, 5));
}

type ProjectedFilters = (i64, Option<String>, Vec<u8>, bool, bool);

async fn verify_recovered(store: &MySqlStore) {
    check_digests(store).await;
    let rows: Vec<ProjectedFilters> = sqlx::query_as(
        "SELECT e.stream_ordering,s.value,s.msgtype,s.has_url,s.has_link FROM event_search s
         JOIN events e ON e.id=s.event_pk ORDER BY e.stream_ordering",
    )
    .fetch_all(&store.pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            (
                2,
                Some(CLEAN_BODY.to_owned()),
                b"m.text".to_vec(),
                true,
                false
            ),
            (3, None, b"m.notice".to_vec(), false, false)
        ]
    );
    let original: String =
        sqlx::query_scalar("SELECT json FROM events WHERE event_id='$words:test'")
            .fetch_one(&store.pool)
            .await
            .unwrap();
    assert_eq!(
        original,
        signed(
            "$words:test",
            &json!({"body":RAW_BODY,"msgtype":"m.text","url":null})
        )
    );
}

async fn failed_upgrade_and_retry(url: &str, conn: &mut MySqlConnection) {
    legacy(conn).await;
    assert!(matches!(
        MySqlStore::connect(url, 1).await,
        Err(crate::Error::Json(_))
    ));
    let failed: (bool,i64,i64) = sqlx::query_as(
        "SELECT success,(SELECT COUNT(*) FROM event_search),(SELECT COUNT(*) FROM event_search_terms)
         FROM asaroton_mysql_migrations WHERE version=16",
    ).fetch_one(&mut *conn).await.unwrap();
    assert_eq!(failed, (false, 0, 0));
    sqlx::query("DELETE FROM events WHERE event_id='$corrupt:test'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let writer = MySqlStore::connect(url, 1).await.unwrap();
    check_digests(&writer).await;
    let plaintext: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM event_search WHERE value IS NOT NULL")
            .fetch_one(&writer.pool)
            .await
            .unwrap();
    assert_eq!(plaintext, 0);
    assert_eq!(writer.search_backfill_batch(0, 0).await.unwrap(), (0, None));
    assert_eq!(
        writer.search_backfill_batch(0, 1).await.unwrap(),
        (0, Some(1))
    );
    assert_eq!(
        writer.search_backfill_batch(1, 1).await.unwrap(),
        (1, Some(2))
    );
    // A repeat of the default (word-only) projection after data repair keeps
    // previously retained text. The empty body remains word-only in this fixture.
    super::backfill(conn).await.unwrap();
    verify_recovered(&writer).await;
    writer.close().await;
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 search index migration fixture"]
async fn legacy_search_documents_and_backfill_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (db,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_SEARCH_INDEX").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_search_index_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_search_index_test", 0));
            failed_upgrade_and_retry(&url, &mut conn).await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_SEARCH_INDEX value"),
    };
    conn.close().await.unwrap();
    verify_recovered(&reader).await;
    reader.close().await;
}
