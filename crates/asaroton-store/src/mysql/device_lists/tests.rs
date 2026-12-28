use std::time::Duration;

use ruma::{OwnedDeviceId, OwnedUserId, device_id};
use sqlx::{Connection, MySqlConnection};

use super::{MySqlStore, record_change};
use crate::NewUser;

fn user(suffix: char) -> OwnedUserId {
    format!("@{}{suffix}:test", "u".repeat(3400))
        .try_into()
        .unwrap()
}

fn devices() -> [OwnedDeviceId; 3] {
    ["A", "a", "a "].map(|suffix| OwnedDeviceId::from(format!("{}{suffix}", "雪".repeat(1100))))
}

async fn imported(db: &MySqlStore, peer: &MySqlStore) {
    let owner = user('a');
    let remote = user('A');
    let ids = devices();
    db.create_user(NewUser {
        user_id: owner.clone(),
        password_hash: None,
        display_name: None,
        is_admin: false,
        is_guest: false,
        appservice_id: None,
    })
    .await
    .unwrap();
    for device in ids.iter().rev() {
        db.create_device(&owner, device, None).await.unwrap();
    }
    assert_eq!(
        db.add_device_list_change(&owner, Some(&ids[0]))
            .await
            .unwrap(),
        1
    );
    assert_eq!(db.add_device_list_change(&owner, None).await.unwrap(), 2);
    assert_eq!(db.add_device_list_change(&remote, None).await.unwrap(), 3);

    // Independent untracked-device queries get disjoint private ranges.
    let (a, b) = tokio::join!(db.device_stream_ids(&owner), peer.device_stream_ids(&owner));
    let mut replies = [a.unwrap(), b.unwrap()];
    replies.sort_by_key(|list| list[1].1);
    for (reply, first) in replies.into_iter().zip([4, 6]) {
        assert_eq!(
            reply,
            [
                (ids[0].clone(), 1),
                (ids[1].clone(), first),
                (ids[2].clone(), first + 1)
            ]
        );
    }
    assert_eq!(db.max_device_list_stream_id().await.unwrap(), 3);
    assert_eq!(db.stream_positions().await.unwrap().device_lists, 3);
    assert_eq!(
        db.device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 3, 7)
            .await
            .unwrap(),
        Vec::<OwnedUserId>::new()
    );
}

async fn overlapping(db: &MySqlStore, peer: &MySqlStore) {
    let owner = user('a');
    let remote = user('A');
    let ids = devices();
    let mut snapshot = peer.pool.begin().await.unwrap();
    let max = "SELECT MAX(stream_id) FROM device_list_changes";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(max)
            .fetch_one(&mut *snapshot)
            .await
            .unwrap(),
        3
    );

    let mut earlier = db.pool.begin().await.unwrap();
    assert_eq!(
        record_change(&mut earlier, &owner, Some(&ids[1]), None)
            .await
            .unwrap(),
        8
    );
    let later = db.add_device_list_change(&owner, Some(&ids[2]));
    tokio::pin!(later);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut later)
            .await
            .is_err()
    );
    assert_eq!(peer.stream_positions().await.unwrap().device_lists, 3);
    assert_eq!(peer.max_device_list_stream_id().await.unwrap(), 3);
    earlier.rollback().await.unwrap();
    assert_eq!(later.await.unwrap(), 8);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(max)
            .fetch_one(&mut *snapshot)
            .await
            .unwrap(),
        3
    );
    snapshot.commit().await.unwrap();
    assert_eq!(peer.stream_positions().await.unwrap().device_lists, 8);

    // The optimistic device lookup initially sees an imported device. Once
    // the in-flight change commits, the re-read uses its published position.
    let mut accepted = db.pool.begin().await.unwrap();
    assert_eq!(
        record_change(&mut accepted, &owner, Some(&ids[1]), None)
            .await
            .unwrap(),
        9
    );
    let waiting_lookup = peer.device_stream_ids(&owner);
    tokio::pin!(waiting_lookup);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut waiting_lookup)
            .await
            .is_err()
    );
    accepted.commit().await.unwrap();
    assert_eq!(
        waiting_lookup.await.unwrap(),
        [
            (ids[0].clone(), 1),
            (ids[1].clone(), 9),
            (ids[2].clone(), 8)
        ]
    );
    assert_eq!(
        peer.add_device_list_change(&remote, Some(device_id!("Gone")))
            .await
            .unwrap(),
        10
    );
}

async fn verify(db: &MySqlStore) {
    let store: &dyn crate::E2eeStore = db;
    let owner = user('a');
    let remote = user('A');
    let ids = devices();
    assert_eq!(db.stream_positions().await.unwrap().device_lists, 10);
    assert_eq!(store.max_device_list_stream_id().await.unwrap(), 10);
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 0, 10)
            .await
            .unwrap(),
        [owner.clone(), remote.clone()]
    );
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 2, 9)
            .await
            .unwrap(),
        [remote.clone(), owner.clone()]
    );
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 1, 2)
            .await
            .unwrap(),
        std::slice::from_ref(&owner)
    );
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 3, 7)
            .await
            .unwrap(),
        Vec::<OwnedUserId>::new()
    );
    assert_eq!(
        store
            .device_list_changes_since(ruma::user_id!("@viewer:lab.test"), 9, 8)
            .await
            .unwrap(),
        Vec::<OwnedUserId>::new()
    );
    assert_eq!(store.previous_device_change(&owner, 1).await.unwrap(), None);
    assert_eq!(
        store.previous_device_change(&owner, 8).await.unwrap(),
        Some(1)
    );
    assert_eq!(
        store.previous_device_change(&owner, 9).await.unwrap(),
        Some(8)
    );
    assert_eq!(
        store.previous_device_change(&owner, 10).await.unwrap(),
        Some(9)
    );
    assert_eq!(
        store.previous_device_change(&remote, 10).await.unwrap(),
        None
    );
    assert_eq!(
        store.previous_device_change(&remote, 11).await.unwrap(),
        Some(10)
    );
    assert_eq!(
        store.device_stream_ids(&owner).await.unwrap(),
        [
            (ids[0].clone(), 1),
            (ids[1].clone(), 9),
            (ids[2].clone(), 8)
        ]
    );
    assert_eq!(
        store.device_stream_ids(&remote).await.unwrap(),
        Vec::<(OwnedDeviceId, i64)>::new()
    );
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM device_list_changes), position
              FROM device_list_reservations WHERE singleton=1",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(counts, (6, 7));
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_device_lists_test"]
async fn device_lists_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(),
        (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_DEVICE_LISTS").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_device_lists_restored_test");
            crate::mysql::tests::read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_device_lists_test", 0));
            let db = MySqlStore::connect(&url, 3).await.unwrap();
            let peer = MySqlStore::connect(&url, 3).await.unwrap();
            imported(&db, &peer).await;
            // The allocator is now ahead of the published cursor. Both pools
            // reopen before the next change, which must skip the reserved IDs.
            peer.close().await;
            db.close().await;
            let db = MySqlStore::connect(&url, 3).await.unwrap();
            let peer = MySqlStore::connect(&url, 3).await.unwrap();
            overlapping(&db, &peer).await;
            peer.close().await;
            db.close().await;
            MySqlStore::connect(&url, 1).await.unwrap()
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_DEVICE_LISTS value"),
    };
    verify(&reader).await;
    reader.close().await;
}

#[path = "../../../tests/fixtures/old_changes.rs"]
mod old_changes;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_old_changes_test"]
async fn of_old_device_list_changes_the_last_ones_stay() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let open = async || MySqlStore::connect(&url, 2).await.unwrap();
    old_changes::check(&open().await, open).await;
}
