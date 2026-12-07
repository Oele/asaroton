use ruma::{DeviceId, OwnedDeviceId, UserId, device_id, user_id};
use serde_json::json;
use sqlx::{Connection, MySqlConnection};

use super::{MySqlStore, OneTimeKeyRow};

fn key(algorithm: &str, id: &str, payload: &str) -> OneTimeKeyRow {
    OneTimeKeyRow {
        algorithm: algorithm.to_owned(),
        key_id: id.to_owned(),
        key: json!({"key": payload, "signatures": {"@Test:example": {"ed25519:Ab": "A+/b"}},
                    "nested": [9_007_199_254_740_991_i64, "雪\u{0}💬", null]}),
    }
}

async fn check_competing_claims(a: &MySqlStore, b: &MySqlStore) {
    let user = user_id!("@Alice:example.org");
    let device = device_id!("Device");
    let algorithm = "signed_curve25519";
    let original = key(algorithm, "single", "original");
    a.add_one_time_keys(user, device, std::slice::from_ref(&original))
        .await
        .unwrap();
    b.add_one_time_keys(user, device, &[key(algorithm, "single", "duplicate")])
        .await
        .unwrap();
    assert_eq!(
        b.count_one_time_keys(user, device).await.unwrap(),
        [(algorithm.into(), 1)]
    );
    let (left, right) = tokio::try_join!(
        a.claim_one_time_key(user, device, algorithm),
        b.claim_one_time_key(user, device, algorithm),
    )
    .unwrap();
    assert_eq!(
        [left, right].into_iter().flatten().collect::<Vec<_>>(),
        [original]
    );

    let fallback = key(algorithm, "fallback", "first");
    a.set_fallback_keys(user, device, std::slice::from_ref(&fallback))
        .await
        .unwrap();
    assert_eq!(
        b.unused_fallback_algorithms(user, device).await.unwrap(),
        [algorithm]
    );
    let once = key(algorithm, "next", "before fallback");
    b.add_one_time_keys(user, device, std::slice::from_ref(&once))
        .await
        .unwrap();
    let (left, right) = tokio::try_join!(
        a.claim_one_time_key(user, device, algorithm),
        b.claim_one_time_key(user, device, algorithm),
    )
    .unwrap();
    let claimed = [left.unwrap(), right.unwrap()];
    assert!(claimed.contains(&once));
    assert!(claimed.contains(&fallback));
    assert_eq!(
        a.unused_fallback_algorithms(user, device).await.unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        b.claim_one_time_key(user, device, algorithm).await.unwrap(),
        Some(fallback.clone())
    );
    let replacement = key(algorithm, "fallback", "replacement");
    a.set_fallback_keys(user, device, &[fallback, replacement.clone()])
        .await
        .unwrap();
    assert_eq!(
        b.unused_fallback_algorithms(user, device).await.unwrap(),
        [algorithm]
    );
    assert_eq!(
        b.claim_one_time_key(user, device, algorithm).await.unwrap(),
        Some(replacement)
    );
}

async fn check_long_ids(store: &MySqlStore, sql: &mut MySqlConnection) {
    let user = user_id!("@long:example.org");
    let device = OwnedDeviceId::from("接".repeat(1500));
    let algorithm = "長".repeat(1600);
    let sibling_algorithm = format!("{algorithm} ");
    let prefix = "鍵".repeat(1800);
    let first = key(&algorithm, &format!("{prefix}A"), "first");
    let second = key(&algorithm, &format!("{prefix}a"), "second");
    let third = key(&algorithm, &format!("{prefix}a "), "third");
    let other = key(
        &sibling_algorithm,
        &format!("{prefix}A"),
        "different algorithm",
    );
    store
        .add_one_time_keys(
            user,
            &device,
            &[third.clone(), second.clone(), other.clone(), first.clone()],
        )
        .await
        .unwrap();
    sqlx::query("UPDATE one_time_keys SET created_ts = 10")
        .execute(&mut *sql)
        .await
        .unwrap();
    let mut counts = store.count_one_time_keys(user, &device).await.unwrap();
    counts.sort();
    assert_eq!(
        counts,
        [(algorithm.clone(), 3), (sibling_algorithm.clone(), 1)]
    );
    for expected in [first, second, third] {
        assert_eq!(
            store
                .claim_one_time_key(user, &device, &algorithm)
                .await
                .unwrap(),
            Some(expected)
        );
    }
    let sibling_device = OwnedDeviceId::from(format!("{} ", device.as_str()));
    assert_eq!(
        store
            .claim_one_time_key(user, &sibling_device, &sibling_algorithm)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .claim_one_time_key(user_id!("@Long:example.org"), &device, &sibling_algorithm)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .claim_one_time_key(user, &device, &sibling_algorithm)
            .await
            .unwrap(),
        Some(other)
    );
}

async fn check_rollback(
    store: &MySqlStore,
    sql: &mut MySqlConnection,
    user: &UserId,
    device: &DeviceId,
) {
    sqlx::raw_sql("CREATE TRIGGER reject_test_otk BEFORE INSERT ON one_time_keys FOR EACH ROW
        BEGIN IF NEW.key_id = _binary'rejected' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'rejected test row'; END IF; END")
        .execute(&mut *sql).await.unwrap();
    let batch = [
        key("batch", "first", "first"),
        key("batch", "rejected", "second"),
    ];
    assert!(store.add_one_time_keys(user, device, &batch).await.is_err());
    sqlx::raw_sql("DROP TRIGGER reject_test_otk")
        .execute(&mut *sql)
        .await
        .unwrap();
    assert_eq!(
        store
            .claim_one_time_key(user, device, "batch")
            .await
            .unwrap(),
        None
    );

    let one = key("rollback", "one", "retry");
    store
        .add_one_time_keys(user, device, std::slice::from_ref(&one))
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TRIGGER reject_test_claim BEFORE DELETE ON one_time_keys FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'claim interrupted'")
        .execute(&mut *sql).await.unwrap();
    assert!(
        store
            .claim_one_time_key(user, device, "rollback")
            .await
            .is_err()
    );
    sqlx::raw_sql("DROP TRIGGER reject_test_claim")
        .execute(&mut *sql)
        .await
        .unwrap();
    assert_eq!(
        store
            .claim_one_time_key(user, device, "rollback")
            .await
            .unwrap(),
        Some(one)
    );
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_test"]
async fn claims_and_fallback_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut sql = MySqlConnection::connect(&url).await.unwrap();
    let (database, table_count): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE())",
    ).fetch_one(&mut sql).await.unwrap();
    assert_eq!((database.as_str(), table_count), ("asaroton_test", 0));
    let a = MySqlStore::connect(&url, 1).await.unwrap();
    let b = MySqlStore::connect(&url, 1).await.unwrap();
    check_competing_claims(&a, &b).await;
    check_long_ids(&a, &mut sql).await;
    check_rollback(
        &a,
        &mut sql,
        user_id!("@rollback:example.org"),
        device_id!("D"),
    )
    .await;
    a.close().await;
    b.close().await;

    let reopened = MySqlStore::connect(&url, 1).await.unwrap();
    let user = user_id!("@Alice:example.org");
    let device = device_id!("Device");
    assert_eq!(
        reopened.count_one_time_keys(user, device).await.unwrap(),
        Vec::<(String, i64)>::new()
    );
    assert_eq!(
        reopened
            .unused_fallback_algorithms(user, device)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        reopened
            .claim_one_time_key(user, device, "signed_curve25519")
            .await
            .unwrap(),
        Some(key("signed_curve25519", "fallback", "replacement"))
    );
    reopened.close().await;
}
