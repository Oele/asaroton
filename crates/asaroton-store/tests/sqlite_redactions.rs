//! Redactions that are stored before or after the event they redact.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use asaroton_store::sqlite::{MIGRATOR, SqliteStore};
use tempfile::tempdir;

#[path = "fixtures/waiting_redactions.rs"]
mod waiting_redactions;

#[tokio::test]
async fn an_event_and_its_redaction_meet_in_any_order() {
    let dir = tempdir().unwrap();
    let url = format!(
        "sqlite://{}",
        dir.path().join("redactions.sqlite").display()
    );
    let db = SqliteStore::connect(&url).await.unwrap();
    let sql = sqlx::SqlitePool::connect(&url).await.unwrap();
    waiting_redactions::check_piles(&db, async |target| {
        sqlx::query_scalar("SELECT count(*) FROM waiting_redactions WHERE redacts = ?")
            .bind(target)
            .fetch_one(&sql)
            .await
            .unwrap()
    })
    .await;
    waiting_redactions::check_leftovers(&db, async |filed, named| {
        for (redaction, target, reach) in filed {
            sqlx::query(
                "INSERT INTO waiting_redactions (event_id, redacts, reach) VALUES (?, ?, ?)",
            )
            .bind(redaction)
            .bind(target)
            .bind(reach)
            .execute(&sql)
            .await
            .unwrap();
        }
        for (user, name, picture) in named {
            sqlx::query(
                "UPDATE room_memberships SET display_name = ?, avatar_url = ? WHERE user_id = ?",
            )
            .bind(name)
            .bind(picture)
            .bind(user)
            .execute(&sql)
            .await
            .unwrap();
        }
        let migration = MIGRATOR.iter().find(|m| m.version == 41).unwrap();
        for _ in 0..2 {
            let mut tx = sql.begin().await.unwrap();
            sqlx::raw_sql(migration.sql.clone())
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        sqlx::query_scalar("SELECT event_id FROM waiting_redactions")
            .fetch_all(&sql)
            .await
            .unwrap()
    })
    .await;
    waiting_redactions::check(&db).await;
}

#[tokio::test]
async fn the_content_of_a_redacted_event_is_forgotten() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("forgotten.sqlite").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let migration = MIGRATOR.iter().find(|m| m.version == 43).unwrap();
    waiting_redactions::check_forgotten(
        &db,
        migration.sql.as_str(),
        async |sql| {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        },
        async |sql| {
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_one(&pool)
                .await
                .unwrap()
        },
    )
    .await;
}

#[tokio::test]
async fn it_is_known_which_events_name_an_uploaded_file() {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("files.sqlite").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let migration = MIGRATOR.iter().find(|m| m.version == 45).unwrap();
    waiting_redactions::check_named_files(
        &db,
        migration.sql.as_str(),
        async |sql| {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        },
        async |sql| {
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_one(&pool)
                .await
                .unwrap()
        },
    )
    .await;
}
