use crate::mysql::{MIGRATOR, MySqlStore};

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
    waiting_redactions::check_leftovers(&db, async |filed, named| {
        for (redaction, target, reach) in filed {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_pk,redacts,reach)
                 SELECT id,?,? FROM events WHERE event_id=?",
            )
            .bind(target.into_bytes())
            .bind(reach)
            .bind(redaction.into_bytes())
            .execute(&db.pool)
            .await
            .unwrap();
        }
        for (user, name, picture) in named {
            sqlx::query("UPDATE room_memberships SET display_name=?,avatar_url=? WHERE user_id=?")
                .bind(name)
                .bind(picture)
                .bind(user.into_bytes())
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let migration = MIGRATOR.iter().find(|m| m.version == 49).unwrap();
        for _ in 0..2 {
            sqlx::raw_sql(migration.sql.clone())
                .execute(&db.pool)
                .await
                .unwrap();
        }
        sqlx::query_scalar(
            "SELECT CONVERT(e.event_id USING utf8mb4) FROM waiting_redactions w
             JOIN events e ON e.id=w.event_pk",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap()
    })
    .await;
    waiting_redactions::check(&db).await;
    let run = async |sql: String| {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&db.pool)
            .await
            .unwrap();
    };
    let read = async |sql: String| -> Option<String> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(&db.pool)
            .await
            .unwrap()
    };
    let migration = |version| {
        let migration = MIGRATOR.iter().find(|m| m.version == version).unwrap();
        migration.sql.as_str()
    };
    waiting_redactions::check_forgotten(&db, migration(51), run, read).await;
    waiting_redactions::check_named_files(&db, migration(52), run, read).await;
    db.close().await;
}
