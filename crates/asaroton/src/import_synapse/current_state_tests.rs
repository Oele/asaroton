use std::{collections::HashMap, path::PathBuf};

use sqlx::{PgPool, postgres::PgPoolOptions};

use super::Importer;

#[sqlx::test(migrator = "asaroton_store::postgres::MIGRATOR")]
async fn import_current_state_and_room_pairs_across_batches(pool: PgPool) -> anyhow::Result<()> {
    sqlx::raw_sql(
        r#"CREATE SCHEMA synapse;
           CREATE TABLE synapse.current_state_events
               (room_id text, type text, state_key text, event_id text, membership text);
           CREATE TABLE synapse.room_memberships (room_id text, user_id text, event_id text, forgotten integer);
           CREATE TABLE synapse.local_current_membership
               (room_id text, user_id text, event_id text, membership text);
           CREATE TABLE synapse.event_forward_extremities (room_id text, event_id text);

           INSERT INTO synapse.current_state_events
               SELECT CASE WHEN i % 2 = 1 THEN '!a:test' ELSE '!b:test' END,
                      'm.room.member', '@u' || i || ':test', '$e' || i, 'leave'
               FROM generate_series(1, 5002) AS i;
           INSERT INTO synapse.current_state_events VALUES
               ('!a:test', 'm.room.member', '@inactive:test', '$inactive', 'join'),
               ('!a:test', 'm.room.member', '@unknown:test', '$unknown', NULL),
               ('!a:test', 'm.room.name', '', '$name', NULL),
               ('!excluded:test', 'm.room.member', '@u1:test', '$excluded', 'leave');
           INSERT INTO synapse.room_memberships
               SELECT room_id, state_key, event_id, 1 FROM synapse.current_state_events WHERE membership IS NOT NULL;
           INSERT INTO synapse.room_memberships VALUES
               ('!a:test', '@u1:test', '$e1', 1), ('!b:test', '@u1:test', '$cross1', 0);
           INSERT INTO synapse.local_current_membership
               SELECT room_id, state_key, event_id, membership FROM synapse.current_state_events
               WHERE membership IS NOT NULL;
           -- One came back after forgetting the room.
           UPDATE synapse.room_memberships SET forgotten = 0 WHERE event_id = '$e3';
           INSERT INTO synapse.room_memberships VALUES ('!a:test', '@u3:test', '$before3', 1);
           INSERT INTO synapse.event_forward_extremities SELECT room_id, event_id FROM synapse.current_state_events;
           INSERT INTO synapse.event_forward_extremities VALUES ('!a:test', '$e1');
           -- An event that could not be read is the only one that the next can come after.
           INSERT INTO synapse.event_forward_extremities VALUES ('!c:test', '$unreadable');

           -- Most memberships already exist. Of one entry of the state the event could not be read.
           INSERT INTO events (stream_ordering, event_id, room_id, event_type, state_key, sender,
                               origin_server_ts, depth, json, received_ts)
               SELECT row_number() OVER (ORDER BY event_id), event_id, room_id, type, state_key,
                      '@sender:test', 0, 1, '{"content":{"displayname":"One\u0000","avatar_url":"mxc://test/one"}}', 0
               FROM synapse.current_state_events WHERE event_id <> '$e6' AND room_id <> '!excluded:test';
           INSERT INTO events (stream_ordering, event_id, room_id, event_type, sender, origin_server_ts,
                               depth, json, received_ts, state_group, rejected, outlier)
               VALUES (9001, '$c1', '!c:test', 'm.room.message', '@a:test', 0, 1, '{}', 0, 1, FALSE, FALSE),
                      (9002, '$c2', '!c:test', 'm.room.message', '@a:test', 0, 2, '{}', 0, 1, FALSE, FALSE),
                      (9003, '$c3', '!c:test', 'm.room.message', '@a:test', 0, 3, '{}', 0, 1, TRUE, FALSE),
                      (9004, '$c4', '!c:test', 'm.room.message', '@a:test', 0, 3, '{}', 0, NULL, FALSE, TRUE);
           INSERT INTO room_memberships (room_id, user_id, event_id, membership, sender, stream_ordering)
               SELECT room_id, state_key, event_id, membership, state_key, 1 FROM synapse.current_state_events
               WHERE membership IS NOT NULL AND event_id <> '$e1';
           -- The opposite pair for each of two forgotten members must stay unforgotten.
           INSERT INTO room_memberships (room_id, user_id, event_id, membership, sender, stream_ordering) VALUES
               ('!a:test', '@u2:test', '$cross2', 'join', '@u2:test', 1),
               ('!b:test', '@u1:test', '$cross1', 'join', '@u1:test', 1);
           INSERT INTO forward_extremities VALUES ('!a:test', '$e1');"#,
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
        active_users: (1..=5002).map(|i| format!("@u{i}:test")).collect(),
        rooms: vec!["!a:test".into(), "!b:test".into(), "!c:test".into()],
        unknown_rooms: Vec::new(),
        rules: HashMap::new(),
    };

    for _ in 0..2 {
        assert_eq!(importer.memberships_and_extremities().await?, 1);
        let state_differences: i64 = sqlx::query_scalar(
            "WITH expected AS (SELECT room_id, type AS event_type, state_key, event_id, membership
                               FROM synapse.current_state_events
                               WHERE room_id <> '!excluded:test' AND event_id <> '$e6')
             SELECT count(*) FROM expected s FULL JOIN current_state_events d USING (room_id, event_type, state_key)
             WHERE s.event_id IS DISTINCT FROM d.event_id OR s.membership IS DISTINCT FROM d.membership",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(state_differences, 0, "current state");

        let forgotten_differences: i64 = sqlx::query_scalar(
            "WITH expected AS (SELECT DISTINCT room_id, user_id FROM synapse.room_memberships
                               WHERE forgotten = 1 AND room_id <> '!excluded:test'
                                 AND user_id NOT IN ('@inactive:test', '@u3:test')),
                  actual AS (SELECT room_id, user_id FROM room_memberships WHERE forgotten)
             SELECT count(*) FROM expected s FULL JOIN actual d USING (room_id, user_id)
             WHERE s.user_id IS NULL OR d.user_id IS NULL",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(forgotten_differences, 0, "forgotten room/user pairs");

        let extremity_differences: i64 = sqlx::query_scalar(
            "WITH expected AS (SELECT DISTINCT room_id, event_id FROM synapse.event_forward_extremities
                               WHERE room_id <> '!excluded:test' AND event_id NOT IN ('$e6', '$unreadable')
                               UNION ALL VALUES ('!c:test', '$c2'))
             SELECT count(*) FROM expected s FULL JOIN forward_extremities d USING (room_id, event_id)
             WHERE s.event_id IS NULL OR d.event_id IS NULL",
        )
        .fetch_one(&pool)
        .await?;
        assert_eq!(extremity_differences, 0, "forward extremities");

        let derived: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM room_memberships WHERE (room_id, user_id) = ('!a:test', '@u1:test')
                            AND membership = 'leave' AND event_id = '$e1' AND sender = '@sender:test'
                            AND display_name = 'One' || chr(65533) AND avatar_url = 'mxc://test/one' AND stream_ordering = 1)
                AND NOT EXISTS (SELECT FROM room_memberships WHERE user_id = '@unknown:test')",
        )
        .fetch_one(&pool)
        .await?;
        assert!(
            derived,
            "membership and profile from the current member event"
        );
    }
    importer.src.close().await;
    Ok(())
}
