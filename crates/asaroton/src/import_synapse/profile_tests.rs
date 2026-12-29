use std::{collections::HashMap, path::PathBuf};

use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};

use super::Importer;

async fn profile(
    pool: &PgPool,
    user: &str,
) -> sqlx::Result<(Option<String>, Option<String>, Value)> {
    sqlx::query_as("SELECT display_name, avatar_url, profile_fields FROM users WHERE user_id = $1")
        .bind(user)
        .fetch_one(pool)
        .await
}

async fn imported_credential_versions(pool: &PgPool) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar(
        "SELECT credential_version FROM users
         WHERE user_id IN ('@alice:test', '@bob:test', '@null:test') ORDER BY user_id",
    )
    .fetch_all(pool)
    .await
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn import_profiles_and_replace_changed_fields(pool: PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        r#"CREATE SCHEMA synapse;
           CREATE TABLE synapse.users (
               name text PRIMARY KEY, password_hash text, creation_ts bigint, admin smallint,
               is_guest smallint, appservice_id text, deactivated smallint NOT NULL DEFAULT 0
           );
           CREATE TABLE synapse.profiles (full_user_id text PRIMARY KEY, displayname text, avatar_url text, fields jsonb);
           INSERT INTO synapse.users (name) VALUES ('@alice:test'), ('@bob:test'), ('@null:test'), ('@absent:test');
           INSERT INTO synapse.profiles VALUES
               ('@alice:test', 'Alice', 'mxc://test/photo', '{
                    "displayname":"obsolete", "avatar_url":"obsolete", "m.tz":"Europe/Amsterdam",
                    "org.example.info":{"flags":[true,2,null]}, "org.example.null":null
                }'),
               ('@bob:test', 'Bob', NULL, '{"m.status":{"status":"away"}}'),
               ('@null:test', NULL, NULL, NULL);
           WITH batch AS (
               INSERT INTO synapse.users (name)
               SELECT '@batch' || n || ':test' FROM generate_series(1, 1001) AS n
               RETURNING name
           )
           INSERT INTO synapse.profiles (full_user_id, fields)
           SELECT name, jsonb_build_object('owner', name, 'reading', 1.000000000000000000000000001)
           FROM batch;"#,
    )
    .execute(&pool)
    .await?;
    // Both databases have a users table. Isolate the source using its own schema.
    let src_options = (*pool.connect_options())
        .clone()
        .options([("search_path", "synapse")]);
    let importer = Importer {
        src: PgPoolOptions::new()
            .max_connections(1)
            .connect_with(src_options)
            .await?,
        dst: pool.clone(),
        server_name: "test".into(),
        media_dir: PathBuf::new(),
        now: 0,
        active_users: Vec::new(),
        rooms: Vec::new(),
        unknown_rooms: Vec::new(),
        rules: HashMap::new(),
    };

    importer.users().await?;
    assert_eq!(imported_credential_versions(&pool).await?, [0, 0, 0]);
    // Compare in PostgreSQL so rounding during import cannot be hidden by decoding the test result.
    let matching: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM users u JOIN synapse.profiles p ON p.full_user_id = u.user_id
         WHERE u.user_id LIKE '@batch%:test' AND u.profile_fields = p.fields",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(matching, 1001);
    let (name, avatar, extras) = profile(&pool, "@alice:test").await?;
    assert_eq!(name.as_deref(), Some("Alice"));
    assert_eq!(avatar.as_deref(), Some("mxc://test/photo"));
    assert_eq!(
        extras,
        json!({
            "displayname":"obsolete", "avatar_url":"obsolete", "m.tz":"Europe/Amsterdam",
            "org.example.info":{"flags":[true,2,null]}, "org.example.null":null
        })
    );
    assert_eq!(
        profile(&pool, "@bob:test").await?.2,
        json!({"m.status":{"status":"away"}})
    );
    for user in ["@null:test", "@absent:test"] {
        assert_eq!(profile(&pool, user).await?, (None, None, json!({})));
    }

    sqlx::raw_sql(
        r#"INSERT INTO users (user_id, created_ts, is_deactivated) VALUES ('@local:test', 0, TRUE);
           INSERT INTO user_threepids (user_id, medium, address, validated_at, added_at) VALUES
               ('@alice:test', 'email', 'alice@example.org', 11, 12),
               ('@bob:test', 'email', 'bob@example.org', 21, 22),
               ('@local:test', 'email', 'local@example.org', 31, 32);
           UPDATE synapse.profiles SET fields = '{"m.tz":"UTC"}' WHERE full_user_id = '@alice:test';
           UPDATE synapse.users SET deactivated = 1 WHERE name = '@bob:test';
           UPDATE synapse.users SET password_hash = 'changed' WHERE name = '@null:test';"#,
    )
    .execute(&pool)
    .await?;
    importer.users().await?;
    assert_eq!(
        profile(&pool, "@alice:test").await?.2,
        json!({"m.tz":"UTC"})
    );
    assert_eq!(profile(&pool, "@bob:test").await?, (None, None, json!({})));

    // Bob was deactivated by this import. Alice and a destination-only account retain
    // their verified addresses and original timestamps.
    let retained: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT address, validated_at, added_at FROM user_threepids ORDER BY address",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        retained,
        [
            ("alice@example.org".to_owned(), 11, 12),
            ("local@example.org".to_owned(), 31, 32)
        ]
    );
    assert_eq!(imported_credential_versions(&pool).await?, [0, 1, 1]);

    // Synapse databases before schema delta 88 only have the two standard fields.
    sqlx::query("ALTER TABLE synapse.profiles DROP COLUMN fields")
        .execute(&pool)
        .await?;
    importer.users().await?;
    assert_eq!(
        profile(&pool, "@alice:test").await?,
        (name, avatar, json!({}))
    );
    // Re-importing the same credentials and account state preserves their versions.
    assert_eq!(imported_credential_versions(&pool).await?, [0, 1, 1]);
    importer.src.close().await;
    Ok(())
}
