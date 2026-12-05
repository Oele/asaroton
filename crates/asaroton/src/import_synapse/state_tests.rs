use std::{collections::HashMap, path::PathBuf, time::Duration};

use sqlx::{PgPool, postgres::PgPoolOptions};

use super::Importer;

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn import_state_groups_at_and_beyond_batch_size(pool: PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        "CREATE SCHEMA synapse;
         CREATE TABLE synapse.state_groups (id bigint PRIMARY KEY, room_id text NOT NULL);
         CREATE TABLE synapse.state_group_edges (state_group bigint, prev_state_group bigint);
         CREATE TABLE synapse.state_groups_state (
             state_group bigint, room_id text, type text, state_key text, event_id text NOT NULL
         );
         INSERT INTO synapse.state_groups VALUES
             (1, '!selected:test'), (2, '!selected:test'), (3, '!selected:test'), (4, '!excluded:test');
         INSERT INTO synapse.state_group_edges VALUES (2, 1), (3, 2);
         INSERT INTO synapse.state_groups_state
         SELECT g.id, g.room_id, CASE WHEN i % 2 = 0 THEN 'm.room.member' ELSE 'example.flag' END,
                (i / 2)::text, '$event-' || g.id || '-' || i
         FROM synapse.state_groups g JOIN (VALUES (1, 20000), (2, 20003), (3, 4), (4, 2)) AS sizes(id, n)
           ON sizes.id = g.id CROSS JOIN LATERAL generate_series(1, sizes.n) AS i;",
    )
    .execute(&pool)
    .await?;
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
        rooms: vec!["!selected:test".into()],
        rules: HashMap::new(),
    };

    for _ in 0..2 {
        // A group filling a whole batch used to make the import reread that batch forever.
        tokio::time::timeout(Duration::from_secs(30), importer.state()).await??;
        let groups: Vec<(i64, Option<i64>)> =
            sqlx::query_as("SELECT id, prev_group FROM state_groups ORDER BY id")
                .fetch_all(&pool)
                .await?;
        assert_eq!(groups, [(1, None), (2, Some(1)), (3, Some(2))]);
        let differences: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT state_group, type AS event_type, state_key, event_id
                 FROM synapse.state_groups_state WHERE room_id = '!selected:test'
             ) src FULL JOIN state_groups_state dst USING (state_group, event_type, state_key)
             WHERE src.event_id IS DISTINCT FROM dst.event_id",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(differences, 0);
    }
    importer.src.close().await;
    Ok(())
}
