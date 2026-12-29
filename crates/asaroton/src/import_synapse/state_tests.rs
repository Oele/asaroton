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
         INSERT INTO synapse.state_groups
             SELECT id, '!other:test' FROM generate_series(6, 10006, 2) AS id;
         -- The second batch starts at 10000. Its four parents are respectively in the
         -- first batch, in the other selected room, in the excluded room, and absent.
         INSERT INTO synapse.state_group_edges VALUES (2, 1), (3, 2),
             (10000, 6), (10002, 2), (10004, 4), (10006, 5);
         INSERT INTO synapse.state_groups_state
         SELECT g.id, g.room_id, CASE WHEN i % 2 = 0 THEN 'm.room.member' ELSE 'example.flag' END,
                (i / 2)::text, '$event-' || g.id || '-' || i
         FROM synapse.state_groups g JOIN (VALUES (1, 20000), (2, 20003), (3, 4), (4, 2), (6, 1)) AS sizes(id, n)
           ON sizes.id = g.id CROSS JOIN LATERAL generate_series(1, sizes.n) AS i;
         -- Two of the events could not be read.
         INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender,
                             origin_server_ts, depth, json, received_ts)
         SELECT row_number() OVER (), event_id, room_id, type, state_key, '@a:test', 0, 1, '{}', 0
         FROM synapse.state_groups_state WHERE event_id NOT IN ('$event-2-7', '$event-3-4');",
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
        rooms: vec!["!selected:test".into(), "!other:test".into()],
        unknown_rooms: Vec::new(),
        rules: HashMap::new(),
    };

    for _ in 0..2 {
        // A group filling a whole batch used to make the import reread that batch forever.
        let left_out = tokio::time::timeout(Duration::from_secs(30), importer.state()).await??;
        assert_eq!(left_out, 2);
        let wrong_groups: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM (
                 SELECT id, room_id, CASE id WHEN 2 THEN 1 WHEN 3 THEN 2
                                             WHEN 10000 THEN 6 WHEN 10002 THEN 2 END AS expected_parent
                 FROM synapse.state_groups WHERE room_id IN ('!selected:test', '!other:test')
             ) src FULL JOIN state_groups dst USING (id)
             WHERE src.room_id IS DISTINCT FROM dst.room_id
                OR src.expected_parent IS DISTINCT FROM dst.prev_group
             ORDER BY id LIMIT 10",
        )
        .fetch_all(&pool)
        .await?;
        assert!(
            wrong_groups.is_empty(),
            "mismatched groups: {wrong_groups:?}"
        );
        let differences: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
                 SELECT state_group, type AS event_type, state_key, event_id
                 FROM synapse.state_groups_state WHERE room_id IN ('!selected:test', '!other:test')
                  AND event_id NOT IN ('$event-2-7', '$event-3-4')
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
