use sqlx::{Connection, MySqlConnection};

use crate::mysql::MySqlStore;

mod fixture;
mod queries;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_search_test"]
async fn event_search_survives_upgrade_and_restore() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut conn).await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_SEARCH").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_search_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_search_test", 0));
            fixture::legacy(&mut conn).await;
            let writer = MySqlStore::connect(&url, 1).await.unwrap();
            fixture::upgrade_and_write(&writer).await;
            writer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_SEARCH value"),
    };
    conn.close().await.unwrap();
    queries::check(&reader).await;
    reader.close().await;
}
