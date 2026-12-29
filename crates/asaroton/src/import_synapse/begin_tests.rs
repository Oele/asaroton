use asaroton_store::{NewUser, PostgresStore, ServerNameStore as _, UserStore as _};
use sqlx::PgPool;

use super::{ImportArgs, UNFINISHED, check_destination, check_sequences, copy_of};

fn asked(force: bool, staging: bool) -> ImportArgs {
    ImportArgs {
        from: String::new(),
        signing_key: None,
        media_src: None,
        force,
        only_server_keys: false,
        staging: staging.then(String::new),
    }
}

/// Why the import of the copy "this" is refused; nothing when it is not.
async fn refusal(store: &PostgresStore, args: &ImportArgs) -> String {
    let name = <&ruma::ServerName>::try_from("example.org").unwrap();
    let refused = check_destination(store, name, "this", args).await;
    refused.err().map_or_else(String::new, |e| e.to_string())
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn an_import_goes_over_nothing_but_a_finished_one(pool: PgPool) -> anyhow::Result<()> {
    let store = PostgresStore::from_pool(pool);
    // A server can have been started before the import, without any accounts.
    store.put_to_use().await?;
    assert_eq!(refusal(&store, &asked(false, false)).await, "");
    // Nor did an import get far that wrote no accounts.
    store.note_import(UNFINISHED).await?;
    assert_eq!(refusal(&store, &asked(false, false)).await, "");

    let user = NewUser {
        user_id: "@alice:example.org".try_into()?,
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    };
    store.create_user(user).await?;
    for (noted, expected) in [
        // One of a server, or of before the mark.
        (None, "more than an import has written to it"),
        (Some(UNFINISHED), "was cut short"),
        (Some("a later one"), "another copy"),
    ] {
        store.put_to_use().await?;
        if let Some(noted) = noted {
            store.note_import(noted).await?;
        }
        for force in [false, true] {
            let why = refusal(&store, &asked(force, false)).await;
            assert!(
                why.contains(expected) && why.contains("into a fresh database"),
                "{why}"
            );
            assert!(!why.contains("--force"), "{why}");
        }
    }
    store.note_import("this").await?;
    let why = refusal(&store, &asked(false, false)).await;
    assert!(why.contains("--force"), "{why}");
    assert_eq!(refusal(&store, &asked(true, false)).await, "");
    // There --force cannot be used.
    let why = refusal(&store, &asked(false, true)).await;
    assert!(why.contains("staging") && !why.contains("--force"), "{why}");
    Ok(())
}

/// The names of the tables, and how many migrations there were.
async fn schema(pool: &PgPool) -> sqlx::Result<(Vec<String>, i64)> {
    let tables = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
    )
    .fetch_all(pool)
    .await?;
    let applied = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
        .fetch_one(pool)
        .await?;
    Ok((tables, applied))
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn a_database_of_an_older_version_stays_that(pool: PgPool) -> anyhow::Result<()> {
    // The last migration did not run yet, and nor did the one of the settings.
    sqlx::raw_sql(
        "DELETE FROM _sqlx_migrations WHERE version = (SELECT max(version) FROM _sqlx_migrations);
         INSERT INTO users (user_id, created_ts) VALUES ('@alice:elsewhere.example', 0);",
    )
    .execute(&pool)
    .await?;
    let store = PostgresStore::from_pool(pool.clone());
    let before = schema(&pool).await?;
    let why = refusal(&store, &asked(true, false)).await;
    assert!(why.contains("elsewhere.example"), "{why}");
    sqlx::query("DROP TABLE server_settings")
        .execute(&pool)
        .await?;
    let why = refusal(&store, &asked(true, false)).await;
    assert!(why.contains("into a fresh database"), "{why}");
    let (tables, applied) = schema(&pool).await?;
    assert_eq!(applied, before.1);
    assert_eq!(tables.len() + 1, before.0.len());
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn an_empty_database_is_there_for_an_import(pool: PgPool) -> anyhow::Result<()> {
    let store = PostgresStore::from_pool(pool.clone());
    assert_eq!(refusal(&store, &asked(false, false)).await, "");
    let tables: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&pool)
            .await?;
    assert_eq!(tables, 0);
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn the_sequences_have_to_be_there_to_read(pool: PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql("CREATE SEQUENCE device_inbox_sequence")
        .execute(&pool)
        .await?;
    let why = check_sequences(&pool).await.unwrap_err();
    assert!(why.to_string().contains("device_lists_sequence"), "{why}");
    sqlx::raw_sql("CREATE SEQUENCE device_lists_sequence")
        .execute(&pool)
        .await?;
    check_sequences(&pool).await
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
