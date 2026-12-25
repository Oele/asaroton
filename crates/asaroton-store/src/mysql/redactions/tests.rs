use crate::mysql::MySqlStore;

#[path = "../../../tests/fixtures/waiting_redactions.rs"]
mod waiting_redactions;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_redactions_test"]
async fn an_event_and_its_redaction_meet_in_any_order() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    waiting_redactions::check_piles(&db, async |target| {
        sqlx::query_scalar("SELECT COUNT(*) FROM waiting_redactions WHERE redacts=?")
            .bind(target.into_bytes())
            .fetch_one(&db.pool)
            .await
            .unwrap()
    })
    .await;
    waiting_redactions::check(&db).await;
    db.close().await;
}
