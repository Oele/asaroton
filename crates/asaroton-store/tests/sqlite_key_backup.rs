//! Backup version allocation, quality selection and atomic key mutations.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{BackupKey, Error, KeyBackupStore, sqlite::SqliteStore};
use ruma::{RoomId, room_id, user_id};
use serde_json::json;
use sqlx::{Connection, SqliteConnection};

fn key(room: &RoomId, session: &str, quality: (bool, i64, i64), text: &str) -> BackupKey {
    BackupKey {
        room_id: room.to_owned(),
        session_id: session.to_owned(),
        is_verified: quality.0,
        first_message_index: quality.1,
        forwarded_count: quality.2,
        data: json!({"ciphertext":text}),
    }
}

#[tokio::test]
async fn simultaneous_creations_and_tombstones_keep_versions_per_user() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("versions.db").display());
    let a = SqliteStore::connect(&url).await.unwrap();
    let b = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let algo = json!({"algorithm":"test","auth_data":{"public_key":"example"}});
    let (one, two) = tokio::join!(
        a.create_backup_version(alice, &algo),
        b.create_backup_version(alice, &algo)
    );
    let mut created = [one.unwrap(), two.unwrap()];
    created.sort();
    assert_eq!(created, ["1", "2"]);
    assert_eq!(a.create_backup_version(bob, &algo).await.unwrap(), "1");
    let latest = b.get_backup_version(alice, None).await.unwrap().unwrap();
    assert_eq!(
        (latest.version.as_str(), latest.etag, latest.count),
        ("2", 0, 0)
    );
    let amended = json!({"algorithm":"test","auth_data":{"key":"new"}});
    assert!(a.update_backup_version(alice, "2", &amended).await.unwrap());
    assert_eq!(
        b.get_backup_version(alice, Some("2"))
            .await
            .unwrap()
            .unwrap()
            .algorithm,
        amended
    );
    assert!(a.delete_backup_version(alice, "2").await.unwrap());
    assert!(!a.delete_backup_version(alice, "2").await.unwrap());
    assert!(!a.update_backup_version(alice, "2", &algo).await.unwrap());
    assert_eq!(
        b.get_backup_version(alice, None)
            .await
            .unwrap()
            .unwrap()
            .version,
        "1"
    );
    assert_eq!(b.create_backup_version(alice, &algo).await.unwrap(), "3");
    for bad in ["-1", "0", "future"] {
        assert!(
            b.get_backup_version(alice, Some(bad))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            a.delete_backup_keys(alice, bad, None, None).await,
            Err(Error::NotFound("backup version"))
        ));
    }
    a.close().await;
    b.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        reopened
            .get_backup_version(alice, None)
            .await
            .unwrap()
            .unwrap()
            .version,
        "3"
    );
    assert_eq!(
        reopened
            .get_backup_version(bob, None)
            .await
            .unwrap()
            .unwrap()
            .version,
        "1"
    );
}

#[tokio::test]
async fn quality_rule_keeps_the_best_ciphertext_and_scopes_keys_to_version_and_owner() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("keys.db").display());
    let a = SqliteStore::connect(&url).await.unwrap();
    let b = SqliteStore::connect(&url).await.unwrap();
    let alice = user_id!("@alice:x");
    let bob = user_id!("@bob:x");
    let room = room_id!("!a:x");
    let other = room_id!("!b:x");
    for user in [alice, bob] {
        a.create_backup_version(user, &json!({})).await.unwrap();
    }
    let mut best = key(room, "s", (false, 8, 2), "first");
    assert_eq!(
        a.put_backup_keys(alice, "1", std::slice::from_ref(&best))
            .await
            .unwrap(),
        (1, 1)
    );
    for (quality, text) in [
        ((false, 8, 3), "worse-count"),
        ((false, 8, 1), "lower-count"),
        ((false, 5, 9), "lower-index"),
        ((true, 10, 9), "verified"),
        ((true, 11, 0), "worse-index"),
        ((false, 0, 0), "unverified"),
        ((true, 10, 9), "tied"),
    ] {
        let next = key(room, "s", quality, text);
        a.put_backup_keys(alice, "1", std::slice::from_ref(&next))
            .await
            .unwrap();
        if best.should_be_replaced_by(&next) {
            best = next;
        }
        let rows = b
            .get_backup_keys(alice, "1", Some(room), Some("s"))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].data, best.data);
    }
    let better = [key(room, "s", (true, 2, 2), "best")];
    let worse = [key(room, "s", (true, 4, 0), "runner-up")];
    let (x, y) = tokio::join!(
        a.put_backup_keys(alice, "1", &better),
        b.put_backup_keys(alice, "1", &worse)
    );
    let mut outcomes = [x.unwrap(), y.unwrap()];
    outcomes.sort_unstable();
    assert_eq!(outcomes, [(9, 1), (10, 1)]);
    assert_eq!(
        a.get_backup_keys(alice, "1", None, None).await.unwrap()[0].data,
        better[0].data
    );
    let extra = [
        key(other, "s", (false, 1, 1), "other"),
        key(room, "t", (false, 0, 0), "second"),
    ];
    assert_eq!(
        a.put_backup_keys(alice, "1", &extra).await.unwrap(),
        (11, 3)
    );
    assert_eq!(a.put_backup_keys(bob, "1", &better).await.unwrap(), (1, 1));
    let rows = b.get_backup_keys(alice, "1", None, None).await.unwrap();
    let pairs: Vec<_> = rows
        .iter()
        .map(|k| (k.room_id.as_str(), k.session_id.as_str()))
        .collect();
    assert_eq!(pairs, [("!a:x", "s"), ("!a:x", "t"), ("!b:x", "s")]);
    assert_eq!(
        b.delete_backup_keys(alice, "1", Some(room), Some("t"))
            .await
            .unwrap(),
        (12, 2)
    );
    assert_eq!(
        b.delete_backup_keys(alice, "1", Some(room), None)
            .await
            .unwrap(),
        (13, 1)
    );
    assert!(a.delete_backup_version(alice, "1").await.unwrap());
    assert!(matches!(
        b.put_backup_keys(alice, "1", &better).await,
        Err(Error::NotFound("backup version"))
    ));
    assert!(
        a.get_backup_keys(alice, "1", None, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        a.get_backup_keys(bob, "1", None, None).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_failed_batch_rolls_back_both_keys_and_etag() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("rollback.db").display());
    let db = SqliteStore::connect(&url).await.unwrap();
    let user = user_id!("@alice:x");
    let room = room_id!("!a:x");
    db.create_backup_version(user, &json!({})).await.unwrap();
    let mut conn = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_test_key BEFORE INSERT ON key_backup_keys
        WHEN NEW.session_id = 'broken' BEGIN SELECT RAISE(ABORT,'test failure'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let batch = [
        key(room, "ok", (true, 1, 1), "a"),
        key(room, "broken", (true, 0, 0), "b"),
    ];
    assert!(db.put_backup_keys(user, "1", &batch).await.is_err());
    let version = db.get_backup_version(user, None).await.unwrap().unwrap();
    assert_eq!((version.etag, version.count), (0, 0));
    assert_eq!(db.put_backup_keys(user, "1", &[]).await.unwrap(), (1, 0));
}
