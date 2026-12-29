//! File-backed tests for the media metadata used at startup, upload and cache eviction.
#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use asaroton_store::{
    Error, MediaCopies, MediaInfo, MediaStore, ThumbnailInfo, sqlite::SqliteStore,
};
use ruma::{ServerName, server_name, user_id};
use tempfile::{TempDir, tempdir};

fn database() -> (TempDir, String) {
    let dir = tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("media.db").display());
    (dir, url)
}

fn reservation(server: &ServerName, id: &str, created: i64) -> MediaInfo {
    MediaInfo {
        server_name: server.to_owned(),
        media_id: id.to_owned(),
        user_id: None,
        content_type: None,
        size: None,
        upload_name: None,
        sha256: None,
        created_ts: created,
        uploaded_ts: None,
        quarantined: false,
    }
}

#[tokio::test]
async fn both_openers_and_later_starts_use_the_first_freeze_time() {
    let (_dir, url) = database();
    let first = SqliteStore::connect(&url).await.unwrap();
    let second = SqliteStore::connect(&url).await.unwrap();
    let (a, b) = tokio::try_join!(
        first.legacy_media_frozen_since(1_000),
        second.legacy_media_frozen_since(2_000),
    )
    .unwrap();
    assert!([1_000, 2_000].contains(&a));
    assert_eq!(a, b);
    first.close().await;
    second.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(reopened.legacy_media_frozen_since(500).await.unwrap(), a);
    assert_eq!(reopened.legacy_media_frozen_since(3_000).await.unwrap(), a);
}

#[tokio::test]
async fn completing_a_reservation_preserves_its_owner_creation_time_and_quarantine() {
    let (_dir, url) = database();
    let store = SqliteStore::connect(&url).await.unwrap();
    let local = server_name!("local.test");
    let pending = MediaInfo {
        user_id: Some(user_id!("@uploader:local.test").to_owned()),
        quarantined: true,
        ..reservation(local, "reserved", 100)
    };
    store.create_media(&pending).await.unwrap();
    assert!(matches!(
        store.create_media(&pending).await,
        Err(Error::AlreadyExists("media"))
    ));
    assert_eq!(
        store.get_media(local, "reserved").await.unwrap(),
        Some(pending.clone())
    );
    let upload = MediaInfo {
        content_type: Some("image/png".into()),
        size: Some(81),
        upload_name: Some("résumé.png".into()),
        sha256: Some("digest".into()),
        uploaded_ts: Some(200),
        ..reservation(local, "reserved", 200)
    };
    store.complete_media_upload(&upload).await.unwrap();
    store.close().await;
    let reopened = SqliteStore::connect(&url).await.unwrap();
    assert_eq!(
        reopened.get_media(local, "reserved").await.unwrap(),
        Some(MediaInfo {
            user_id: pending.user_id,
            created_ts: pending.created_ts,
            quarantined: pending.quarantined,
            ..upload
        })
    );
}

#[tokio::test]
async fn eviction_orders_completed_remote_uploads_and_deletes_only_the_selected_origin() {
    let (_dir, url) = database();
    let store = SqliteStore::connect(&url).await.unwrap();
    let local = server_name!("local.test");
    let a = server_name!("a.test");
    let b = server_name!("b.test");
    let uploaded = |server: &ServerName, id: &str, created| MediaInfo {
        uploaded_ts: Some(100 - created),
        size: Some(10),
        ..reservation(server, id, created)
    };
    let first = uploaded(b, "old", 2);
    let a_copy = uploaded(a, "shared", 5);
    let later_id = uploaded(a, "zzz", 5);
    let b_copy = uploaded(b, "shared", 5);
    let pending = reservation(b, "pending", 1);
    let quarantine = MediaInfo {
        quarantined: true,
        ..uploaded(b, "quarantine", 1)
    };
    let local_copy = uploaded(local, "shared", 1);
    for m in [
        &b_copy,
        &later_id,
        &a_copy,
        &first,
        &pending,
        &quarantine,
        &local_copy,
    ] {
        store.create_media(m).await.unwrap();
    }
    let thumbnail = ThumbnailInfo {
        width: 64,
        height: 48,
        method: "scale".into(),
        content_type: "image/png".into(),
        size: 3,
    };
    for (server, id) in [
        (a, "shared"),
        (b, "shared"),
        (b, "quarantine"),
        (local, "shared"),
    ] {
        store.add_thumbnail(server, id, &thumbnail).await.unwrap();
    }
    // One that is made again takes the place of the first.
    let again = ThumbnailInfo {
        size: 99,
        ..thumbnail.clone()
    };
    store.add_thumbnail(a, "shared", &again).await.unwrap();
    assert_eq!(store.thumbnails(a, "shared").await.unwrap(), [again]);
    assert_eq!(
        store
            .copied_media_bytes(local, MediaCopies::OtherServers)
            .await
            .unwrap(),
        6 * 4096
    );
    assert_eq!(
        store
            .oldest_copied_media(local, MediaCopies::OtherServers, 10)
            .await
            .unwrap(),
        [first.clone(), a_copy.clone(), later_id, b_copy.clone()]
    );
    assert_eq!(
        store
            .oldest_copied_media(local, MediaCopies::OtherServers, 2)
            .await
            .unwrap(),
        [first, a_copy]
    );

    store.delete_media(a, "shared").await.unwrap();
    assert_eq!(store.get_media(a, "shared").await.unwrap(), None);
    assert_eq!(
        store.thumbnails(a, "shared").await.unwrap(),
        Vec::<ThumbnailInfo>::new()
    );
    assert_eq!(store.get_media(b, "shared").await.unwrap(), Some(b_copy));
    assert_eq!(store.thumbnails(b, "shared").await.unwrap(), [thumbnail]);
    assert_eq!(
        store
            .copied_media_bytes(local, MediaCopies::OtherServers)
            .await
            .unwrap(),
        4 * 4096
    );
}

#[path = "fixtures/media_copies.rs"]
mod media_copies;

#[tokio::test]
async fn an_upload_is_never_among_the_copies_to_remove() {
    let (_dir, url) = database();
    media_copies::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/deleted_in_quarantine.rs"]
mod deleted_in_quarantine;

#[tokio::test]
async fn a_file_deleted_in_quarantine_leaves_its_content_there() {
    let (_dir, url) = database();
    deleted_in_quarantine::check(&SqliteStore::connect(&url).await.unwrap()).await;
}

#[path = "fixtures/quarantine_of_room.rs"]
mod quarantine_of_room;

#[tokio::test]
async fn the_quarantine_of_a_room_is_lifted_from_what_it_put_there() {
    let (_dir, url) = database();
    quarantine_of_room::check(&SqliteStore::connect(&url).await.unwrap()).await;
}
