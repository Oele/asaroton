use asaroton_store::{PostgresStore, ServerNameStore as _};
use sqlx::PgPool;

use super::{begin_on, copy_of};

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_import_goes_over_nothing_but_an_import(pool: PgPool) -> anyhow::Result<()> {
    let store = PostgresStore::from_pool(pool);
    let refusal_of = async |copy, force| {
        let refused = begin_on(&store, 3, copy, force).await;
        refused.err().map_or_else(String::new, |e| e.to_string())
    };
    let refusal = async |force| refusal_of("this", force).await;
    // One of a server, or of before the mark.
    for force in [false, true] {
        let why = refusal(force).await;
        assert!(why.contains("into a fresh database"), "{why}");
        assert!(!why.contains("--force"), "{why}");
    }
    // A server can have been started before the import, without any accounts.
    store.put_to_use().await?;
    begin_on(&store, 0, "this", false).await?;
    assert!(refusal(false).await.contains("--force"));
    assert_eq!(refusal(true).await, "");
    for force in [false, true] {
        let why = refusal_of("a later one", force).await;
        assert!(
            why.contains("another copy") && why.contains("into a fresh database"),
            "{why}"
        );
        assert!(!why.contains("--force"), "{why}");
    }
    assert_eq!(refusal(true).await, "");

    store.put_to_use().await?;
    assert!(refusal(true).await.contains("into a fresh database"));
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn a_copy_is_told_from_a_later_one(pool: PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        "CREATE TABLE access_tokens (id BIGINT);
         CREATE TABLE events (stream_ordering BIGINT);
         CREATE SEQUENCE to_device; CREATE SEQUENCE unused;",
    )
    .execute(&pool)
    .await?;
    let mut last = copy_of(&pool).await?;
    assert_eq!(last, "access_tokens=0 to_device=- unused=-");
    for change in [
        "INSERT INTO access_tokens VALUES (1), (2)",
        "DELETE FROM access_tokens WHERE id = 1",
        "INSERT INTO events VALUES (7)",
        "SELECT nextval('to_device')",
    ] {
        sqlx::raw_sql(change).execute(&pool).await?;
        let copy = copy_of(&pool).await?;
        assert_ne!(copy, last, "{change}");
        assert_eq!(copy, copy_of(&pool).await?);
        last = copy;
    }
    assert_eq!(last, "access_tokens=1 events=7 to_device=1 unused=-");
    Ok(())
}
