use ruma::{OwnedRoomId, RoomId, UserId, user_id};
use serde_json::{Value, json};
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{BackupKey, Error, KeyBackupStore, Result};

// These two opaque backup envelopes were encrypted with a disposable Curve25519
// recipient. Only ciphertext, MACs, ephemeral public keys and public auth data are kept.
const PUBLIC_KEY: &str = "VCXAXqYcdoesmw3Qi818cLrdRtYTubbzsBTiGQEqbnE";
const SIGNATURE: &str =
    "b0DRUQIyb67HVOK4BwvTjURB4OsLpsKwT9XsDe128f0BVo4k0Op1lz0pmT/lxCNPi/CFHS1D92GJYiTwL6+SBg";
const ENVELOPES: [(&str, &str, &str); 2] = [
    (
        "Dkr5ZOP8lJa3PhjTjyRcFe/z9C78tHKVL6YUO96NCTyilOENQqAdukAsU8uHvGflfCKOjOQQvktyfbQ4wK+uuftKa074CP/zM5rTHk8Obmk0BOT/McNtitrxo8d6ih+A2E3odeLepzeb5KX/5pUZypPMXd9EBfWD7aPc2gUqMfo",
        "c9WRsQgnEUCPYgnjg6awzpo6ixRBea4OSgZwnBEe5W4",
        "mC9jSmP4ZUQ",
    ),
    (
        "M71WbQEP0KTB2SBmxoWK+Zo1pvn0Bb5HKQiwhaiaqv8GEGbzyUXG7/Dib/e1RSw2bwvrF1zCD2seyK1dVOMPisIT33CFyzLQJuaSuVvwHHbAZ6d4QYSgm0Cs+IMtTp4IMXvIE7FU9AcM7WccQd1Bbnm5q8w1h/D/61ezcjVZ32U",
        "JoSUTvFbe6PTdKmGyC3vFitnZkQxRMy0dWZP2KxKGwQ",
        "knuO3amrMZQ",
    ),
];

const ORIGINAL: usize = 0;
const ALTERNATE: usize = 1;

fn alice() -> &'static UserId {
    user_id!("@alice:backup.test")
}
fn bob() -> &'static UserId {
    user_id!("@bob:backup.test")
}

// Identifiers that compare differently only beyond InnoDB's BLOB sort prefix.
fn room(suffix: &str) -> OwnedRoomId {
    OwnedRoomId::try_from(format!("!{}{suffix}:backup.test", "room".repeat(840))).unwrap()
}
fn session(suffix: &str) -> String {
    format!("{}{suffix}", "aQ7z".repeat(840))
}

fn algorithm(signed: bool) -> Value {
    let mut auth = json!({"public_key":PUBLIC_KEY});
    if signed {
        auth["signatures"] = json!({"@alice:backup.test":{"ed25519:fixture":SIGNATURE}});
    }
    json!({"algorithm":"m.megolm_backup.v1.curve25519-aes-sha2","auth_data":auth})
}

fn key(room: &RoomId, session: &str, quality: (bool, i64, i64), envelope: usize) -> BackupKey {
    let (ciphertext, ephemeral, mac) = ENVELOPES[envelope];
    let (is_verified, first_message_index, forwarded_count) = quality;
    BackupKey {
        room_id: room.to_owned(),
        session_id: session.to_owned(),
        first_message_index,
        forwarded_count,
        is_verified,
        data: json!({"first_message_index":first_message_index,"forwarded_count":forwarded_count,
            "is_verified":is_verified,"session_data":{"ciphertext":ciphertext,"ephemeral":ephemeral,"mac":mac}}),
    }
}

fn assert_key(actual: &BackupKey, expected: &BackupKey) {
    assert_eq!(actual.room_id, expected.room_id);
    assert_eq!(actual.session_id, expected.session_id);
    assert_eq!(
        (
            actual.is_verified,
            actual.first_message_index,
            actual.forwarded_count
        ),
        (
            expected.is_verified,
            expected.first_message_index,
            expected.forwarded_count
        )
    );
    assert_eq!(actual.data, expected.data);
}

async fn assert_one(
    store: &dyn KeyBackupStore,
    user: &UserId,
    version: &str,
    expected: &BackupKey,
) -> Result<()> {
    let records = store
        .get_backup_keys(
            user,
            version,
            Some(&expected.room_id),
            Some(&expected.session_id),
        )
        .await?;
    assert_eq!(records.len(), 1);
    assert_key(&records[0], expected);
    Ok(())
}

async fn assert_version(
    store: &dyn KeyBackupStore,
    user: &UserId,
    requested: Option<&str>,
    version: &str,
    etag: i64,
    count: i64,
    auth: &Value,
) -> Result<()> {
    let row = store.get_backup_version(user, requested).await?.unwrap();
    assert_eq!(
        (row.version.as_str(), row.etag, row.count),
        (version, etag, count)
    );
    assert_eq!(&row.algorithm, auth);
    Ok(())
}

async fn versions(store: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let auth = algorithm(false);
    let (a, b) = tokio::join!(
        store.create_backup_version(alice(), &auth),
        peer.create_backup_version(alice(), &auth)
    );
    let mut assigned = [a?, b?];
    assigned.sort();
    assert_eq!(assigned, ["1", "2"]);
    assert_eq!(store.create_backup_version(bob(), &auth).await?, "1");
    assert_version(peer, alice(), None, "2", 0, 0, &auth).await?;
    let archived = key(&room("A"), &session("A"), (false, 22, 6), ORIGINAL);
    assert_eq!(
        store
            .put_backup_keys(alice(), "2", std::slice::from_ref(&archived))
            .await?,
        (1, 1)
    );
    sqlx::raw_sql(
        "CREATE TRIGGER fail_version_cleanup BEFORE DELETE ON key_backup_keys
                   FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture version cleanup'",
    )
    .execute(&store.pool)
    .await?;
    assert!(store.delete_backup_version(alice(), "2").await.is_err());
    assert_version(peer, alice(), None, "2", 1, 1, &auth).await?;
    assert_one(peer, alice(), "2", &archived).await?;
    sqlx::raw_sql("DROP TRIGGER fail_version_cleanup")
        .execute(&store.pool)
        .await?;
    assert!(store.delete_backup_version(alice(), "2").await?);
    assert!(!peer.delete_backup_version(alice(), "2").await?);
    assert!(!store.update_backup_version(alice(), "2", &auth).await?);
    assert_version(peer, alice(), None, "1", 0, 0, &auth).await?;
    assert_eq!(peer.create_backup_version(alice(), &auth).await?, "3");
    assert!(
        store
            .update_backup_version(alice(), "3", &algorithm(true))
            .await?
    );
    for unavailable in ["2", "0", "future", "999"] {
        assert!(
            peer.get_backup_version(alice(), Some(unavailable))
                .await?
                .is_none()
        );
        assert!(matches!(
            store.put_backup_keys(alice(), unavailable, &[]).await,
            Err(Error::NotFound("backup version"))
        ));
        assert!(matches!(
            peer.delete_backup_keys(alice(), unavailable, None, None)
                .await,
            Err(Error::NotFound("backup version"))
        ));
    }
    Ok(())
}

async fn quality(store: &dyn KeyBackupStore, peer: &dyn KeyBackupStore) -> Result<()> {
    let r = room("A");
    let s = session("A");
    let first = key(&r, &s, (false, 8, 2), ORIGINAL);
    assert_eq!(
        store
            .put_backup_keys(alice(), "1", std::slice::from_ref(&first))
            .await?,
        (1, 1)
    );
    let mut best = first;
    // The expected outcomes are independent of the store's replacement helper.
    for (etag, (q, body, replace)) in (2..).zip([
        ((false, 8, 3), ALTERNATE, false),
        ((false, 8, 1), ALTERNATE, true),
        ((false, 5, 9), ORIGINAL, true),
        ((true, 20, 9), ALTERNATE, true),
        ((false, 0, 0), ORIGINAL, false),
        ((true, 21, 0), ORIGINAL, false),
        ((true, 20, 9), ORIGINAL, false),
    ]) {
        let candidate = key(&r, &s, q, body);
        assert_eq!(
            store
                .put_backup_keys(alice(), "1", std::slice::from_ref(&candidate))
                .await?,
            (etag, 1)
        );
        if replace {
            best = candidate;
        }
        assert_one(peer, alice(), "1", &best).await?;
    }

    // Both connections race for a new session and also add a distinct key. Each
    // observed etag/count pair must describe its own committed batch.
    let better = [
        key(&r, "contest", (true, 2, 2), ORIGINAL),
        key(&r, &session("a"), (false, 6, 2), ALTERNATE),
    ];
    let weaker = [
        key(&r, "contest", (true, 4, 0), ALTERNATE),
        key(&room("a"), &s, (true, 6, 1), ORIGINAL),
    ];
    let (a, b) = tokio::join!(
        store.put_backup_keys(alice(), "1", &better),
        peer.put_backup_keys(alice(), "1", &weaker)
    );
    let mut results = [a?, b?];
    results.sort_unstable();
    assert_eq!(results, [(9, 3), (10, 4)]);
    assert_one(peer, alice(), "1", &better[0]).await?;
    let records = peer.get_backup_keys(alice(), "1", None, None).await?;
    assert_eq!(records.len(), 4);
    for (actual, expected) in records
        .iter()
        .zip([&best, &better[1], &better[0], &weaker[1]])
    {
        assert_key(actual, expected);
    }
    let scoped = peer.get_backup_keys(alice(), "1", None, Some(&s)).await?;
    assert_eq!(scoped.len(), 2);
    assert_key(&scoped[0], &best);
    assert_key(&scoped[1], &weaker[1]);
    Ok(())
}

async fn rollback_and_delete(store: &MySqlStore, peer: &MySqlStore) -> Result<()> {
    let r = room("A");
    let s = session("A");
    let batch = [
        key(&r, &s, (true, 1, 2), ORIGINAL),
        key(&r, "rollback-first", (false, 5, 1), ALTERNATE),
        key(&r, "rollback-last", (false, 5, 0), ORIGINAL),
    ];
    sqlx::raw_sql("CREATE TRIGGER fail_last_backup BEFORE INSERT ON key_backup_keys FOR EACH ROW
        BEGIN IF NEW.session_id=_binary'rollback-last' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture batch rollback'; END IF; END")
        .execute(&store.pool).await?;
    assert!(store.put_backup_keys(alice(), "1", &batch).await.is_err());
    assert_version(peer, alice(), Some("1"), "1", 10, 4, &algorithm(false)).await?;
    assert_one(peer, alice(), "1", &key(&r, &s, (true, 20, 9), ALTERNATE)).await?;
    assert_eq!(
        peer.get_backup_keys(alice(), "1", Some(&r), Some("rollback-first"))
            .await?
            .len(),
        0
    );
    sqlx::raw_sql("DROP TRIGGER fail_last_backup")
        .execute(&store.pool)
        .await?;
    assert_eq!(peer.put_backup_keys(alice(), "1", &batch).await?, (11, 6));

    // The identical room/session keys in another version and another account
    // remain visible throughout deletes on Alice's version one.
    let other_version = key(&r, &s, (false, 4, 4), ALTERNATE);
    let other_owner = key(&r, &s, (false, 7, 7), ORIGINAL);
    assert_eq!(
        peer.put_backup_keys(bob(), "1", std::slice::from_ref(&other_owner))
            .await?,
        (1, 1)
    );
    assert_eq!(
        peer.put_backup_keys(alice(), "3", std::slice::from_ref(&other_version))
            .await?,
        (1, 1)
    );
    assert_eq!(
        peer.delete_backup_keys(alice(), "3", None, None).await?,
        (2, 0)
    );
    assert_eq!(
        peer.put_backup_keys(alice(), "3", std::slice::from_ref(&other_version))
            .await?,
        (3, 1)
    );
    for (scope, session, expected) in [
        (Some(r.as_ref()), Some("rollback-first"), (12, 5)),
        (None, Some("rollback-last"), (13, 4)),
        (Some(room("a").as_ref()), None, (14, 3)),
    ] {
        assert_eq!(
            store
                .delete_backup_keys(alice(), "1", scope, session)
                .await?,
            expected
        );
    }
    assert_eq!(store.put_backup_keys(alice(), "1", &[]).await?, (15, 3));
    assert_eq!(
        store
            .delete_backup_keys(alice(), "1", Some(&r), Some("missing"))
            .await?,
        (16, 3)
    );
    Ok(())
}

async fn verify(store: &dyn KeyBackupStore) -> Result<()> {
    let r = room("A");
    let s = session("A");
    assert_version(store, alice(), None, "3", 3, 1, &algorithm(true)).await?;
    assert_version(store, alice(), Some("1"), "1", 16, 3, &algorithm(false)).await?;
    assert_version(store, bob(), None, "1", 1, 1, &algorithm(false)).await?;
    assert!(
        store
            .get_backup_version(alice(), Some("2"))
            .await?
            .is_none()
    );
    assert_eq!(
        store.get_backup_keys(alice(), "2", None, None).await?.len(),
        0
    );
    assert_eq!(
        store
            .get_backup_keys(alice(), "1", Some(&room("a")), None)
            .await?
            .len(),
        0
    );
    let records = store.get_backup_keys(alice(), "1", Some(&r), None).await?;
    assert_eq!(records.len(), 3);
    for (actual, expected) in records.iter().zip([
        key(&r, &s, (true, 1, 2), ORIGINAL),
        key(&r, &session("a"), (false, 6, 2), ALTERNATE),
        key(&r, "contest", (true, 2, 2), ORIGINAL),
    ]) {
        assert_key(actual, &expected);
    }
    assert_one(store, alice(), "3", &key(&r, &s, (false, 4, 4), ALTERNATE)).await?;
    assert_one(store, bob(), "1", &key(&r, &s, (false, 7, 7), ORIGINAL)).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_key_backup_test"]
async fn key_backup_survives_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await?;
    let reader = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_KEY_BACKUP").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_key_backup_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_key_backup_test", 0));
            let store = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            versions(&store, &peer).await?;
            quality(&store, &peer).await?;
            rollback_and_delete(&store, &peer).await?;
            peer.close().await;
            store.close().await;
            MySqlStore::connect(&url, 1).await?
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_KEY_BACKUP value"),
    };
    conn.close().await?;
    verify(&reader).await?;
    // The public reads hide tombstones. Also verify the retained version and the
    // physical removal of its encrypted sessions in both the fresh and restored store.
    let rows: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM key_backup_users),
                (SELECT COUNT(*) FROM key_backup_versions),
                (SELECT COUNT(*) FROM key_backup_versions WHERE deleted),
                (SELECT COUNT(*) FROM key_backup_keys)",
    )
    .fetch_one(&reader.pool)
    .await?;
    assert_eq!(rows, (2, 4, 1, 5));
    reader.close().await;
    Ok(())
}
