use ruma::{device_id, event_id, user_id};
use sqlx::{Connection, MySqlConnection};

use super::*;

fn long_key(suffix: &str) -> String {
    format!("send:{}{suffix}", "雪".repeat(1500))
}

async fn check_mappings(db: &dyn crate::RoomStore) {
    let user = user_id!("@alice:local.test");
    let device = Some(device_id!("A"));
    let key = long_key("x");
    let winner = db.get_txn_event(user, device, &key).await.unwrap().unwrap();
    let one = event_id!("$one");
    let two = event_id!("$two");
    assert!(winner == one || winner == two);
    let loser = if winner == one { two } else { one };
    assert_eq!(
        db.get_event_txn_id(&winner, user, device)
            .await
            .unwrap()
            .as_deref(),
        Some("Client雪 ")
    );
    assert_eq!(
        db.get_event_txn_id(loser, user, device).await.unwrap(),
        None
    );
    assert_eq!(
        db.get_txn_event(user, device, &long_key("X"))
            .await
            .unwrap()
            .as_deref(),
        Some(event_id!("$upper"))
    );
    assert_eq!(
        db.get_txn_event(user, device, &long_key("x "))
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_txn_event(user, Some(device_id!("a")), &key)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_txn_event(user_id!("@Alice:local.test"), device, &key)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_event_txn_id(&winner, user_id!("@Alice:local.test"), device)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_txn_event(user, None, &key).await.unwrap().as_deref(),
        Some(event_id!("$device-less"))
    );
    assert_eq!(
        db.get_event_txn_id(event_id!("$upper"), user, device)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        db.get_txn_event(user, device, "$upper")
            .await
            .unwrap()
            .as_deref(),
        Some(event_id!("$collision"))
    );
    assert_eq!(
        db.get_event_txn_id(event_id!("$collision"), user, device)
            .await
            .unwrap()
            .as_deref(),
        Some("$upper")
    );
    assert_eq!(
        db.get_txn_event(user, device, "rollback").await.unwrap(),
        None
    );
}

async fn write_mappings(db: &MySqlStore, peer: &MySqlStore) {
    let user = user_id!("@alice:local.test");
    let device = Some(device_id!("A"));
    let key = long_key("x");
    let (a, b) = tokio::join!(
        db.set_txn_event(user, device, &key, event_id!("$one"), Some("Client雪 ")),
        peer.set_txn_event(user, device, &key, event_id!("$two"), Some("Client雪 ")),
    );
    a.unwrap();
    b.unwrap();
    let winning_event = db.get_txn_event(user, device, &key).await.unwrap().unwrap();
    db.set_txn_event(user, device, &key, &winning_event, Some("different echo"))
        .await
        .unwrap();
    db.set_txn_event(user, device, &long_key("X"), event_id!("$upper"), None)
        .await
        .unwrap();
    db.set_txn_event(user, None, &key, event_id!("$device-less"), None)
        .await
        .unwrap();
    db.set_txn_event(
        user,
        device,
        "$upper",
        event_id!("$collision"),
        Some("$upper"),
    )
    .await
    .unwrap();

    sqlx::raw_sql("CREATE TRIGGER reject_echo BEFORE INSERT ON event_txn_ids FOR EACH ROW
        BEGIN IF NEW.is_echo THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rollback'; END IF; END")
        .execute(&db.pool).await.unwrap();
    let failure = db
        .set_txn_event(
            user,
            device,
            "rollback",
            event_id!("$rollback"),
            Some("rollback"),
        )
        .await
        .unwrap_err();
    assert!(
        failure.to_string().contains("fixture rollback"),
        "{failure}"
    );
    sqlx::raw_sql("DROP TRIGGER reject_echo")
        .execute(&db.pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires a private Oracle MySQL 8.4 transaction ID fixture"]
async fn transaction_mappings_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut raw = MySqlConnection::connect(&url).await.unwrap();
    let (db, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    ).fetch_one(&mut raw).await.unwrap();
    raw.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_TXNS").as_deref() {
        Ok("1") => {
            assert_eq!(db, "asaroton_txns_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((db.as_str(), tables), ("asaroton_txns_test", 0));
            let store = MySqlStore::connect(&url, 1).await.unwrap();
            let peer = MySqlStore::connect(&url, 1).await.unwrap();
            write_mappings(&store, &peer).await;
            store.close().await;
            peer.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_TXNS value"),
    };
    check_mappings(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/old_txn_ids.rs"]
mod old_txn_ids;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_old_txns_test"]
async fn old_transaction_ids_are_forgotten() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 2).await.unwrap();
    old_txn_ids::check(&db).await;
    // Rows that came from another database need not be in the order of their time: an old one is
    // found after more than a part of new ones too.
    sqlx::query("UPDATE event_txn_ids SET created_ts=1 ORDER BY id DESC LIMIT 1")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(db.prune_txn_ids(2).await.unwrap(), 1);
    db.close().await;
}
