use std::{collections::HashMap, path::PathBuf};

use sqlx::PgPool;

use super::Importer;

async fn metadata(pool: &PgPool, id: &str) -> sqlx::Result<(i64, Option<i64>, Option<i64>)> {
    sqlx::query_as("SELECT created_ts, uploaded_ts, size FROM media WHERE media_id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
}

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn reservations_and_empty_uploads_survive_import_and_rerun(
    pool: PgPool,
) -> anyhow::Result<()> {
    sqlx::raw_sql(
        "CREATE TABLE local_media_repository (
             media_id text, media_type text, media_length integer, created_ts bigint,
             upload_name text, user_id text, quarantined_by text, sha256 text
         );
         INSERT INTO local_media_repository (user_id, media_id, created_ts, media_length) VALUES
             ('@alice:example.org', 'reserved', 11, NULL),
             ('@alice:example.org', 'empty', 22, 0),
             ('@alice:example.org', 'completed_later', 33, NULL),
             ('@alice:example.org', 'undated', NULL, NULL);",
    )
    .execute(&pool)
    .await?;
    let importer = Importer {
        src: pool.clone(),
        dst: pool.clone(),
        server_name: "example.org".into(),
        media_dir: PathBuf::new(),
        now: 1000,
        active_users: vec!["@alice:example.org".into()],
        rooms: Vec::new(),
        unknown_rooms: Vec::new(),
        rules: HashMap::new(),
    };
    importer.media(None).await?;
    assert_eq!(metadata(&pool, "reserved").await?, (11, None, None));
    assert_eq!(metadata(&pool, "empty").await?, (22, Some(22), Some(0)));
    assert_eq!(metadata(&pool, "undated").await?, (0, None, None));

    // Older imports stamped reservations as uploaded, using import time for undated rows.
    // A real upload can also complete in the millisecond in which its ID was reserved.
    sqlx::raw_sql(
        "UPDATE media SET uploaded_ts = created_ts WHERE media_id = 'reserved';
         UPDATE media SET created_ts = 1000, uploaded_ts = 1000 WHERE media_id = 'undated';
         UPDATE media SET size = 0, uploaded_ts = created_ts WHERE media_id = 'completed_later';",
    )
    .execute(&pool)
    .await?;
    importer.media(None).await?;
    assert_eq!(metadata(&pool, "reserved").await?, (11, None, None));
    assert_eq!(metadata(&pool, "undated").await?, (0, None, None));
    assert_eq!(
        metadata(&pool, "completed_later").await?,
        (33, Some(33), Some(0))
    );
    Ok(())
}
