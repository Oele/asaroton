use std::time::Duration;

use ruma::{OwnedEventId, OwnedRoomId, OwnedUserId};
use sqlx::{Connection, MySqlConnection};

use super::{MySqlStore, ThreadSubscription, ThreadSubscriptionStore, write_subscription};

struct Ids {
    owner: OwnedUserId,
    other: OwnedUserId,
    room: OwnedRoomId,
    other_room: OwnedRoomId,
    root: OwnedEventId,
    other_root: OwnedEventId,
}

impl Ids {
    fn new() -> Self {
        let prefix = "a".repeat(3300);
        Self {
            owner: format!("@{prefix}A:test").try_into().unwrap(),
            other: format!("@{prefix}a:test").try_into().unwrap(),
            room: format!("!{prefix}A:test").try_into().unwrap(),
            other_room: format!("!{prefix}a:test").try_into().unwrap(),
            root: format!("${prefix}A:test").try_into().unwrap(),
            other_root: format!("${prefix}a:test").try_into().unwrap(),
        }
    }
}

async fn populate(store: &dyn ThreadSubscriptionStore, ids: &Ids) {
    assert_eq!(store.max_thread_subscription_stream_id().await.unwrap(), 0);
    assert_eq!(
        store
            .get_thread_subscription(&ids.owner, &ids.room, &ids.root)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .subscribe_thread(&ids.owner, &ids.room, &ids.root, true)
            .await
            .unwrap(),
        1
    );
    let initial = store
        .get_thread_subscription(&ids.owner, &ids.room, &ids.root)
        .await
        .unwrap()
        .unwrap();
    assert!(initial.subscribed && initial.automatic && initial.unsubscribed_at.is_none());
    assert_eq!(
        store
            .subscribe_thread(&ids.other, &ids.room, &ids.root, true)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .subscribe_thread(&ids.owner, &ids.other_room, &ids.root, false)
            .await
            .unwrap(),
        3
    );
    // The first change for a thread can be an explicit unsubscription.
    assert_eq!(
        store
            .unsubscribe_thread(&ids.owner, &ids.room, &ids.other_root, 80)
            .await
            .unwrap(),
        4
    );
}

async fn overlapping(db: &MySqlStore, peer: &MySqlStore, ids: &Ids) {
    let owner = &ids.owner;
    let room = &ids.room;
    let root = &ids.root;
    let mut pending = db.pool.begin().await.unwrap();
    assert_eq!(
        write_subscription(&mut pending, owner, room, root, false, Some(300))
            .await
            .unwrap(),
        5
    );
    let next = peer.unsubscribe_thread(owner, room, root, 125);
    tokio::pin!(next);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut next)
            .await
            .is_err()
    );
    assert_eq!(
        peer.stream_positions().await.unwrap().thread_subscriptions,
        4
    );
    let visible = peer
        .get_thread_subscription(owner, room, root)
        .await
        .unwrap()
        .unwrap();
    assert!(visible.automatic && visible.subscribed);
    assert_eq!(visible.stream_id, 1);
    pending.rollback().await.unwrap();
    assert_eq!(next.await.unwrap(), 5);
    let tombstone = peer
        .get_thread_subscription(owner, room, root)
        .await
        .unwrap()
        .unwrap();
    assert!(!tombstone.automatic && !tombstone.subscribed);
    assert_eq!(
        (tombstone.stream_id, tombstone.unsubscribed_at),
        (5, Some(125))
    );

    let mut snapshot = peer.pool.begin().await.unwrap();
    let max = "SELECT MAX(stream_id) FROM thread_subscriptions";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(max)
            .fetch_one(&mut *snapshot)
            .await
            .unwrap(),
        5
    );
    let mut pending = db.pool.begin().await.unwrap();
    assert_eq!(
        write_subscription(&mut pending, owner, room, root, false, None)
            .await
            .unwrap(),
        6
    );
    let next = peer.subscribe_thread(owner, room, root, false);
    tokio::pin!(next);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut next)
            .await
            .is_err()
    );
    assert_eq!(db.max_thread_subscription_stream_id().await.unwrap(), 5);
    pending.commit().await.unwrap();
    assert_eq!(next.await.unwrap(), 7);
    // Even an identical subscription bumps its stamp. An existing snapshot
    // continues to see the last committed unsubscription.
    assert_eq!(
        sqlx::query_scalar::<_, i64>(max)
            .fetch_one(&mut *snapshot)
            .await
            .unwrap(),
        5
    );
    snapshot.commit().await.unwrap();
}

async fn verify(db: &MySqlStore, ids: &Ids) {
    let store: &dyn ThreadSubscriptionStore = db;
    assert_eq!(db.stream_positions().await.unwrap().thread_subscriptions, 7);
    assert_eq!(store.max_thread_subscription_stream_id().await.unwrap(), 7);
    let sub = ThreadSubscription {
        room_id: ids.room.clone(),
        thread_root: ids.root.clone(),
        subscribed: true,
        automatic: false,
        stream_id: 7,
        unsubscribed_at: None,
    };
    let unsub = ThreadSubscription {
        thread_root: ids.other_root.clone(),
        subscribed: false,
        stream_id: 4,
        unsubscribed_at: Some(80),
        ..sub.clone()
    };
    let other_room = ThreadSubscription {
        room_id: ids.other_room.clone(),
        stream_id: 3,
        ..sub.clone()
    };
    let other_user = ThreadSubscription {
        automatic: true,
        stream_id: 2,
        ..sub.clone()
    };
    assert_eq!(
        store
            .get_thread_subscription(&ids.owner, &ids.room, &ids.root)
            .await
            .unwrap(),
        Some(sub.clone())
    );
    assert_eq!(
        store
            .get_thread_subscription(&ids.other, &ids.room, &ids.other_root)
            .await
            .unwrap(),
        None
    );
    let changes = |user, above, below, limit, subscribed| {
        store.thread_subscription_changes(user, above, below, limit, subscribed)
    };
    assert_eq!(
        changes(&ids.owner, None, None, usize::MAX, false)
            .await
            .unwrap(),
        [sub.clone(), unsub.clone(), other_room.clone()]
    );
    assert_eq!(
        changes(&ids.owner, None, None, usize::MAX, true)
            .await
            .unwrap(),
        [sub.clone(), other_room]
    );
    assert_eq!(
        changes(&ids.owner, None, None, 1, false).await.unwrap(),
        [sub]
    );
    assert_eq!(
        changes(&ids.owner, Some(3), Some(7), 6, false)
            .await
            .unwrap(),
        [unsub]
    );
    assert_eq!(
        changes(&ids.other, None, Some(3), 6, false).await.unwrap(),
        [other_user]
    );
    for (above, below, limit) in [
        (Some(4), Some(4), 10),
        (Some(7), None, 10),
        (Some(7), Some(3), 10),
        (None, None, 0),
    ] {
        assert_eq!(
            changes(&ids.owner, above, below, limit, false)
                .await
                .unwrap(),
            Vec::<ThreadSubscription>::new()
        );
    }
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_thread_subscriptions_test"]
async fn thread_subscriptions_survive_reopen() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await.unwrap();
    let (name,tables):(String,i64)=sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())"
    ).fetch_one(&mut conn).await.unwrap();
    conn.close().await.unwrap();
    let ids = Ids::new();
    let reader =
        match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_THREAD_SUBSCRIPTIONS").as_deref() {
            Ok("1") => {
                assert_eq!(name, "asaroton_thread_subscriptions_restored_test");
                crate::mysql::tests::read_only_store(&url).await
            }
            Err(std::env::VarError::NotPresent) => {
                assert_eq!(
                    (name.as_str(), tables),
                    ("asaroton_thread_subscriptions_test", 0)
                );
                let db = MySqlStore::connect(&url, 3).await.unwrap();
                let peer = MySqlStore::connect(&url, 3).await.unwrap();
                populate(&db, &ids).await;
                overlapping(&db, &peer, &ids).await;
                peer.close().await;
                db.close().await;
                MySqlStore::connect(&url, 1).await.unwrap()
            }
            _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_THREAD_SUBSCRIPTIONS value"),
        };
    verify(&reader, &ids).await;
    reader.close().await;
}
